"""Worker-ID leases in a SQL table (DB-API 2.0), with a SQLite dialect.

Each slot is one row of ``<table>(namespace, slot, owner, expires_at,
last_ts)``. The **database clock decides expiry**: every comparison and every
new deadline uses the dialect's ``now`` expression, never the client's clock.
The local :attr:`Lease.expires_at` is ``clock.monotonic()`` read before the
request plus ``ttl_s``, so it is never later than the row's deadline.

Claiming a slot (:meth:`SqlLeaseProvider.acquire`):

1. One query reads the slot numbers in use for the namespace, with a flag
   that says whether each row is free (released or expired, by the DB clock).
2. For each free row, lowest first: a conditional ``UPDATE ... WHERE
   namespace = ? AND slot = ? AND (owner IS NULL OR expires_at < now)``. A
   row count of 1 means this caller won the row; it then reads ``last_ts`` in
   the same transaction (the ``UPDATE`` holds the row lock).
3. Otherwise, for the lowest slot numbers with no row: an insert that ignores
   a primary-key conflict. A row count of 1 means the slot is ours; 0 means
   another process inserted it first, so the next slot is tried.
4. If every candidate was lost to a concurrent acquirer, read again (a few
   rounds), then raise :class:`~snowflakekit.errors.NoWorkerIdAvailableError`.

The ``slot`` column is a 32-bit ``INTEGER`` on every dialect, so at most
``2**31 - 1`` slots (0 to ``2**31 - 2``) are used even when the layout has
more (``bits96`` with ``target="combined"`` has ``2**32``). Nobody keeps two
billion rows in a lease table, and the bound of ``slot < ?`` then fits the
column type on every driver.

Every operation runs in its own short transaction on a fresh connection from
``connect()``, which is closed afterwards. No connection is shared between
threads (``sqlite3`` forbids it by default) or across ``fork()``.

Dialects
--------
:class:`SqlDialect` is a **frozen dataclass of SQL fragments**, not a
protocol. The engine builds every statement from them in
:meth:`SqlDialect.statements`, so a dialect never writes a whole query and
all values are bound parameters. Only the table name is interpolated, and it
is validated against ``^[A-Za-z_][A-Za-z0-9_]{0,62}$``. A dialect sets:

- ``paramstyle``: ``"qmark"`` (``?``) or ``"format"``/``"pyformat"``
  (``%s``). With ``%s`` styles a literal ``%`` in a fragment must be ``%%``.
- ``text_type``, ``timestamp_type``: column types (MySQL needs a
  ``VARCHAR(n)`` for the primary key).
- ``now``: SQL expression for the DB's current time, comparable with
  ``expires_at``.
- ``expires``: SQL expression for "now plus N seconds"; it contains the
  marker ``{ttl}`` exactly once, which becomes the bound ``ttl_s`` (a float).
- ``begin``: statement that opens a transaction, or None if the driver opens
  one implicitly (the engine always ends it with ``commit()``/``rollback()``).
- ``insert_prefix``/``insert_suffix``: the insert that ignores a primary-key
  conflict and reports it as row count 0 (``INSERT OR IGNORE INTO`` /
  ``INSERT INTO ... ON CONFLICT DO NOTHING`` / ``INSERT IGNORE INTO``).
- ``table_options``: text after the ``CREATE TABLE`` column list.
- ``max_text_len``: longest ``namespace``/``owner`` the column holds, or
  None for no limit. Longer values are refused at construction, since some
  databases (MySQL's ``INSERT IGNORE``) would truncate them silently.

The driver must report the number of matched rows in ``cursor.rowcount`` for
``UPDATE`` (MySQL reports *changed* rows unless the client sets
``CLIENT.FOUND_ROWS``).
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import math
import os
import re
import socket
import threading
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, TypeVar, cast

from ..errors import (
    ConfigError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
    SnowflakeError,
)
from ..runtime import fork as _fork
from ..runtime.clock import SystemClock
from .base import Lease, SlotTarget, slot_capacity, split_slot

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock

__all__ = [
    "SQLITE",
    "DBAPIConnection",
    "SqlDialect",
    "SqlLeaseProvider",
    "SqlStatements",
]

_T = TypeVar("_T")
_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_TTL_MARKER = "{ttl}"
_PLACEHOLDERS = {"qmark": "?", "format": "%s", "pyformat": "%s"}
_TARGETS = ("worker", "node", "combined")
# Read-and-claim rounds before giving up under heavy contention.
_ACQUIRE_ROUNDS = 8
# Slots used at most: the ``slot`` column is a signed 32-bit INTEGER, so this
# is also the largest bound ``slot < ?`` can carry.
_SLOT_LIMIT = 2**31 - 1


class DBAPIConnection(Protocol):
    """The subset of a DB-API 2.0 connection the SQL provider uses."""

    def cursor(self) -> object:
        """Return a new cursor."""
        ...

    def commit(self) -> None:
        """Commit the current transaction."""
        ...

    def rollback(self) -> None:
        """Roll back the current transaction."""
        ...

    def close(self) -> None:
        """Close the connection."""
        ...


class _Cursor(Protocol):
    """The subset of a DB-API 2.0 cursor the engine uses."""

    rowcount: int

    def execute(
        self, operation: str, parameters: Sequence[object] = ..., /
    ) -> object: ...
    def fetchall(self) -> Sequence[Sequence[object]]: ...
    def fetchone(self) -> Sequence[object] | None: ...
    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class SqlStatements:
    """The SQL text the engine runs, with the parameter order of each.

    Attributes:
        create_table: DDL; no parameters.
        select_slots: ``(namespace, capacity)`` -> rows ``(slot, free)``,
            ``free`` is 1 if the row is released or expired by the DB clock.
        take_over: ``(owner, ttl_s, namespace, slot)``; claims a free row.
        read_last_ts: ``(namespace, slot, owner)`` -> one row ``(last_ts,)``.
        insert: ``(namespace, slot, owner, ttl_s)``; row count 0 on conflict.
        renew: ``(ttl_s, ts, ts, namespace, slot, owner)``.
        release: ``(ts, ts, namespace, slot, owner)``.
        abandon: ``(namespace, slot, owner)``; frees a row whose claim may
            or may not have committed, leaving ``last_ts`` as it is.
    """

    create_table: str
    select_slots: str
    take_over: str
    read_last_ts: str
    insert: str
    renew: str
    release: str
    abandon: str


@dataclass(frozen=True, slots=True)
class SqlDialect:
    """SQL fragments and quirks of one database; see the module docstring.

    Attributes:
        name: Dialect name.
        paramstyle: DB-API parameter style: ``"qmark"``, ``"format"`` or
            ``"pyformat"``.
        text_type: Column type of ``namespace`` and ``owner``.
        timestamp_type: Column type of ``expires_at``.
        now: SQL expression for the DB's current time.
        expires: SQL expression for now plus ``{ttl}`` seconds; ``{ttl}``
            (exactly once) becomes a bound float parameter.
        begin: Statement that opens a transaction; None if the driver opens
            one implicitly.
        insert_prefix: Start of the conflict-ignoring insert, up to the table
            name (e.g. ``"INSERT OR IGNORE INTO"``).
        insert_suffix: Text after ``VALUES (...)`` (e.g.
            ``" ON CONFLICT DO NOTHING"``).
        table_options: Text after the ``CREATE TABLE`` column list.
        max_text_len: Longest ``namespace``/``owner`` (in characters) the
            ``text_type`` column holds; None for no limit.
    """

    name: str
    paramstyle: str
    text_type: str = "TEXT"
    timestamp_type: str = "TIMESTAMP"
    now: str = "CURRENT_TIMESTAMP"
    expires: str = "CURRENT_TIMESTAMP + {ttl} * INTERVAL '1' SECOND"
    begin: str | None = "BEGIN"
    insert_prefix: str = "INSERT INTO"
    insert_suffix: str = " ON CONFLICT DO NOTHING"
    table_options: str = ""
    max_text_len: int | None = None

    def statements(self, table: str) -> SqlStatements:
        """Build every statement for ``table``.

        Args:
            table: Table name; validated, since it is interpolated.

        Returns:
            The statements, with this dialect's placeholders.

        Raises:
            ConfigError: ``table`` is not a plain identifier, the paramstyle
                is unsupported, or ``expires`` does not contain ``{ttl}``
                exactly once.
        """
        _check_table(table)
        p = _PLACEHOLDERS.get(self.paramstyle)
        if p is None:
            raise ConfigError(
                f"dialect {self.name!r}: unsupported paramstyle "
                f"{self.paramstyle!r}; use one of {sorted(_PLACEHOLDERS)}",
                field="paramstyle",
            )
        if self.expires.count(_TTL_MARKER) != 1:
            raise ConfigError(
                f"dialect {self.name!r}: expires must contain {_TTL_MARKER} once",
                field="expires",
            )
        now = self.now
        expires = self.expires.replace(_TTL_MARKER, p)
        free = f"owner IS NULL OR expires_at < {now}"
        max_ts = f"CASE WHEN last_ts IS NULL OR last_ts < {p} THEN {p} ELSE last_ts END"
        mine = f"namespace = {p} AND slot = {p} AND owner = {p}"
        return SqlStatements(
            create_table=(
                f"CREATE TABLE IF NOT EXISTS {table} ("
                f"namespace {self.text_type} NOT NULL, "
                "slot INTEGER NOT NULL, "
                f"owner {self.text_type} NULL, "
                f"expires_at {self.timestamp_type} NOT NULL, "
                "last_ts BIGINT NULL, "
                f"PRIMARY KEY (namespace, slot)){self.table_options}"
            ),
            select_slots=(
                f"SELECT slot, CASE WHEN {free} THEN 1 ELSE 0 END FROM {table} "
                f"WHERE namespace = {p} AND slot < {p} ORDER BY slot"
            ),
            take_over=(
                f"UPDATE {table} SET owner = {p}, expires_at = {expires} "
                f"WHERE namespace = {p} AND slot = {p} AND ({free})"
            ),
            read_last_ts=f"SELECT last_ts FROM {table} WHERE {mine}",
            insert=(
                f"{self.insert_prefix} {table} "
                "(namespace, slot, owner, expires_at, last_ts) "
                f"VALUES ({p}, {p}, {p}, {expires}, NULL){self.insert_suffix}"
            ),
            renew=(
                f"UPDATE {table} SET expires_at = {expires}, last_ts = {max_ts} "
                f"WHERE {mine}"
            ),
            release=(
                f"UPDATE {table} SET owner = NULL, expires_at = {now}, "
                f"last_ts = {max_ts} WHERE {mine}"
            ),
            abandon=(
                f"UPDATE {table} SET owner = NULL, expires_at = {now} WHERE {mine}"
            ),
        )


_SQLITE_TS = "'%Y-%m-%d %H:%M:%f'"

#: SQLite: ``expires_at`` is UTC text ``YYYY-MM-DD HH:MM:SS.SSS`` (it sorts
#: like the time it names); ``BEGIN IMMEDIATE`` takes the write lock up front,
#: so concurrent claims wait on the busy timeout instead of deadlocking.
SQLITE = SqlDialect(
    name="sqlite",
    paramstyle="qmark",
    text_type="TEXT",
    timestamp_type="TEXT",
    now=f"strftime({_SQLITE_TS}, 'now')",
    expires=f"strftime({_SQLITE_TS}, julianday('now') + {_TTL_MARKER} / 86400.0)",
    begin="BEGIN IMMEDIATE",
    insert_prefix="INSERT OR IGNORE INTO",
    insert_suffix="",
)


@dataclass(frozen=True, slots=True)
class _SqlToken:
    """Provider-private part of a :class:`Lease`."""

    namespace: str
    slot: int
    owner: str


def _check_table(table: str) -> None:
    if not isinstance(table, str) or not _TABLE_RE.fullmatch(table):
        raise ConfigError(
            f"table name {table!r} must match {_TABLE_RE.pattern}", field="table"
        )


def _check_text_len(dialect: SqlDialect, **values: str | None) -> None:
    limit = dialect.max_text_len
    if limit is None:
        return
    for name, value in values.items():
        if value is not None and len(value) > limit:
            raise ConfigError(
                f"{name} is {len(value)} characters; the {dialect.name} column "
                f"holds at most {limit}",
                field=name,
            )


def _default_owner() -> str:
    return f"{socket.gethostname()[:64]}:{os.getpid()}:{uuid.uuid4()}"


class SqlLeaseProvider:
    """Leases worker-ID slots as rows of a table; the DB clock decides expiry.

    Safe under concurrent acquirers in many processes and threads: claims are
    conditional ``UPDATE`` statements and conflict-ignoring inserts checked by row
    count. Each call opens a connection with ``connect()``, runs one short
    transaction and closes it, so one provider may be used from any thread.

    Args:
        connect: Returns a new DB-API connection. For SQLite use
            ``lambda: sqlite3.connect(path, isolation_level=None)``.
        dialect: SQL dialect.
        table: Table name (validated; it is interpolated into SQL).
        namespace: Separates independent ID spaces in one table.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        owner: Owner token stored in the row; it must be unique per holder.
            Defaults to a fresh ``"<hostname>:<pid>:<uuid4>"`` per acquire.
        create_table: Create the table if it does not exist (on first use).
        clock: Clock for local deadlines.

    Raises:
        ConfigError: Invalid table name, dialect, ``ttl_s``, ``target``,
            ``namespace`` or ``owner`` (including one longer than the
            dialect's ``max_text_len``).
    """

    def __init__(
        self,
        connect: Callable[[], DBAPIConnection],
        *,
        dialect: SqlDialect = SQLITE,
        table: str = "snowflakekit_workers",
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        owner: str | None = None,
        create_table: bool = True,
        clock: Clock | None = None,
    ) -> None:
        self._sql = dialect.statements(table)
        if isinstance(ttl_s, bool) or not (
            isinstance(ttl_s, int | float) and math.isfinite(ttl_s) and ttl_s > 0
        ):
            raise ConfigError(f"ttl_s must be > 0, got {ttl_s!r}", field="ttl_s")
        if target not in _TARGETS:
            raise ConfigError(
                f"target must be one of {_TARGETS}, got {target!r}", field="target"
            )
        if not isinstance(namespace, str):
            raise ConfigError("namespace must be a str", field="namespace")
        if owner is not None and (not isinstance(owner, str) or not owner):
            raise ConfigError("owner must be a non-empty str", field="owner")
        _check_text_len(dialect, namespace=namespace, owner=owner)
        self._connect = connect
        self.dialect = dialect
        self.table = table
        self.namespace = namespace
        self.ttl_s = float(ttl_s)
        self.target: SlotTarget = target
        self.owner = owner
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._need_table = create_table
        self._table_lock = threading.Lock()
        _fork.register(self)

    def _after_fork_in_child(self) -> None:
        """Replace the table lock: a parent thread may have held it at fork."""
        self._table_lock = threading.Lock()

    def __repr__(self) -> str:
        return (
            f"SqlLeaseProvider(dialect={self.dialect.name!r}, table={self.table!r}, "
            f"namespace={self.namespace!r}, ttl_s={self.ttl_s}, "
            f"target={self.target!r})"
        )

    # -- public API -----------------------------------------------------------

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Claim the lowest free slot.

        Args:
            config: The generator's config; it sets the number of slots.

        Returns:
            A lease whose ``last_timestamp_ms`` is the largest timestamp ever
            stored for the slot (None if never used).

        Raises:
            NoWorkerIdAvailableError: Every slot is held.
            ProviderError: The database failed.
        """
        capacity = min(slot_capacity(config, self.target), _SLOT_LIMIT)
        owner = self.owner if self.owner is not None else _default_owner()
        ns = self.namespace
        for _ in range(_ACQUIRE_ROUNDS):
            rows = self._run(functools.partial(self._select_slots, capacity))
            used = {slot for slot, _ in rows}
            free = [slot for slot, is_free in rows if is_free]
            missing = (s for s in range(capacity) if s not in used)
            if not free and len(used) >= capacity:
                break
            for slot in free:
                before = self._clock.monotonic()
                won, last_ts = self._run(
                    functools.partial(self._take_over, owner, slot)
                )
                if won:
                    return self._lease(config, slot, owner, before, last_ts)
            for slot in missing:
                before = self._clock.monotonic()
                params = (ns, slot, owner, self.ttl_s)
                if self._run(functools.partial(self._insert, params)):
                    return self._lease(config, slot, owner, before, None)
        raise NoWorkerIdAvailableError(
            f"all {capacity} slots of namespace {ns!r} in table {self.table!r} are held"
        )

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease`` by ``ttl_s`` and store ``max(stored, last)``.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Returns:
            The lease with a new ``expires_at``.

        Raises:
            LeaseLostError: The row is owned by someone else (or released).
            ProviderError: The database failed.
        """
        token = self._token(lease)
        ts = int(last_timestamp_ms)
        before = self._clock.monotonic()
        params = (self.ttl_s, ts, ts, token.namespace, token.slot, token.owner)
        count = self._run(lambda cur: self._execute(cur, self._sql.renew, params))
        if count != 1:
            raise LeaseLostError(
                f"slot {token.slot} of namespace {token.namespace!r} is no longer "
                f"owned by {token.owner!r}"
            )
        return dataclasses.replace(
            lease, expires_at=before + self.ttl_s, ttl_s=self.ttl_s
        )

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Free the slot if this lease still owns it; store ``max(stored, last)``.

        Idempotent: releasing a lost or already released lease does nothing.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Raises:
            ProviderError: The database failed.
        """
        token = self._token(lease)
        ts = int(last_timestamp_ms)
        params = (ts, ts, token.namespace, token.slot, token.owner)
        self._run(lambda cur: self._execute(cur, self._sql.release, params))

    # -- internals ------------------------------------------------------------

    def _lease(
        self,
        config: SnowflakeConfig,
        slot: int,
        owner: str,
        before: float,
        last_ts: int | None,
    ) -> Lease:
        node_id, worker_id = split_slot(slot, config, self.target)
        return Lease(
            node_id=node_id,
            worker_id=worker_id,
            expires_at=before + self.ttl_s,
            ttl_s=self.ttl_s,
            last_timestamp_ms=last_ts,
            token=_SqlToken(self.namespace, slot, owner),
        )

    @staticmethod
    def _token(lease: Lease) -> _SqlToken:
        token = lease.token
        if not isinstance(token, _SqlToken):
            raise TypeError(f"lease {lease!r} was not issued by a SqlLeaseProvider")
        return token

    @staticmethod
    def _execute(cur: _Cursor, sql: str, params: Sequence[object]) -> int:
        cur.execute(sql, params)
        return cur.rowcount

    def _select_slots(self, capacity: int, cur: _Cursor) -> list[tuple[int, bool]]:
        cur.execute(self._sql.select_slots, (self.namespace, capacity))
        return [(int(cast("int", s)), bool(f)) for s, f in cur.fetchall()]

    def _insert(self, params: Sequence[object], cur: _Cursor) -> bool:
        return self._execute(cur, self._sql.insert, params) == 1

    def _take_over(
        self, owner: str, slot: int, cur: _Cursor
    ) -> tuple[bool, int | None]:
        ns = self.namespace
        if self._execute(cur, self._sql.take_over, (owner, self.ttl_s, ns, slot)) != 1:
            return False, None
        cur.execute(self._sql.read_last_ts, (ns, slot, owner))
        row = cur.fetchone()
        value = None if row is None else row[0]
        return True, None if value is None else int(cast("int", value))

    def _ensure_table(self) -> None:
        if not self._need_table:
            return
        with self._table_lock:
            if not self._need_table:
                return
            try:
                self._transaction(
                    lambda cur: cur.execute(self._sql.create_table), begin=False
                )
            except ProviderError:
                # Concurrent CREATE TABLE IF NOT EXISTS can race on some
                # databases (Postgres); the table exists after one retry.
                self._transaction(
                    lambda cur: cur.execute(self._sql.create_table), begin=False
                )
            self._need_table = False

    def _run(self, op: Callable[[_Cursor], _T]) -> _T:
        self._ensure_table()
        return self._transaction(op, begin=True)

    def _transaction(self, op: Callable[[_Cursor], _T], *, begin: bool) -> _T:
        """Run ``op`` in one transaction on a fresh connection.

        Driver errors are rolled back and raised as ``ProviderError``.
        """
        try:
            conn = self._connect()
        except Exception as exc:
            raise ProviderError(f"{self.dialect.name}: connect failed: {exc}") from exc
        try:
            cur = cast("_Cursor", conn.cursor())
            try:
                if begin and self.dialect.begin is not None:
                    cur.execute(self.dialect.begin)
                result = op(cur)
                conn.commit()
                return result
            finally:
                with contextlib.suppress(Exception):
                    cur.close()
        except SnowflakeError:
            with contextlib.suppress(Exception):
                conn.rollback()
            raise
        except Exception as exc:
            with contextlib.suppress(Exception):
                conn.rollback()
            raise ProviderError(f"{self.dialect.name}: {exc}") from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()
