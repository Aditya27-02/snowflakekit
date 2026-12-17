"""Async PostgreSQL worker-ID leases over asyncpg (extra ``[asyncpg]``).

:class:`AsyncPostgresProvider` is the async twin of
:func:`~snowflakekit.providers.postgres.PostgresProvider`. It runs the same
statements on the same table, built by
:meth:`POSTGRES.statements() <snowflakekit.providers.sql.SqlDialect.statements>`,
with the same claim order (free rows, then missing slot numbers, each walked
from a random start), compare-owner renew and release, and ``last_ts`` stored as a
maximum. See :mod:`snowflakekit.providers.sql` for the algorithm.

Differences from the DB-API engine:

- asyncpg uses ``$1..$n`` placeholders, so each ``%s`` of the shared SQL is
  rewritten to ``$n`` in order (and ``%%`` to ``%``). Every value is a bound
  parameter; only the validated table name is interpolated.
- asyncpg reports affected rows in the command status (``"UPDATE 1"``,
  ``"INSERT 0 1"``), which replaces ``cursor.rowcount``.
- Each operation is one short ``READ COMMITTED`` transaction on a
  connection opened from ``dsn`` and closed afterwards. No connection
  outlives a call, so nothing is tied to one event loop or process: the
  provider works from the library's I/O loop thread and in a forked child.
- If an ``acquire`` is cancelled while a claim is in flight (for example
  while its ``COMMIT`` is on the wire, or while the connection closes after
  it), the claim may have committed with no lease to show for it. The
  provider then frees that row in a shielded, best-effort transaction
  (compare-owner, so it never touches a row someone else holds) and
  re-raises :class:`asyncio.CancelledError`; otherwise the slot would stay
  held until its TTL ran out.

The database clock decides expiry (``now()``); the local
:attr:`~snowflakekit.providers.base.Lease.expires_at` is ``clock.monotonic()``
read before the request plus ``ttl_s``. asyncpg is imported when the provider
is constructed, so this module imports without it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import math
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Any, Protocol, TypeVar, cast

from ..errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
    SnowflakeError,
)
from ..runtime.clock import SystemClock
from .base import Lease, SlotTarget, slot_capacity, split_slot
from .postgres import POSTGRES
from .sql import (
    _ACQUIRE_ROUNDS,
    _SLOT_LIMIT,
    _claim_order,
    _default_owner,
    _SqlToken,
)

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock

__all__ = [
    "AsyncPostgresProvider",
    "AsyncpgConnection",
    "to_dollar_params",
]

_T = TypeVar("_T")
_TARGETS = ("worker", "node", "combined")
_PERCENT = re.compile(r"%(.?)", re.DOTALL)
_STATUS_COUNT = re.compile(r"(\d+)\s*$")
# Pinned for the same reason as the POSTGRES dialect's BEGIN: a stricter
# server default would turn a lost claim race into a serialization error.
_ISOLATION = "read_committed"


class AsyncpgConnection(Protocol):
    """The subset of ``asyncpg.Connection`` the provider uses."""

    async def execute(self, query: str, *args: object) -> str:
        """Run a statement; return its command status."""
        ...

    async def fetch(self, query: str, *args: object) -> Sequence[Sequence[object]]:
        """Run a query; return all rows."""
        ...

    async def fetchrow(self, query: str, *args: object) -> Sequence[object] | None:
        """Run a query; return the first row or None."""
        ...

    def transaction(
        self, *, isolation: str | None = ...
    ) -> AbstractAsyncContextManager[object]:
        """Return a transaction context manager."""
        ...

    async def close(self) -> None:
        """Close the connection gracefully."""
        ...

    def terminate(self) -> None:
        """Close the connection at once, without waiting."""
        ...


def to_dollar_params(sql: str) -> str:
    """Rewrite ``%s`` placeholders to asyncpg's ``$1..$n`` (and ``%%`` to ``%``).

    Args:
        sql: SQL in the ``format`` parameter style.

    Returns:
        The same SQL with numbered placeholders.

    Raises:
        ValueError: ``sql`` contains a ``%`` that is neither ``%s`` nor ``%%``.
    """
    n = 0

    def sub(m: re.Match[str]) -> str:
        nonlocal n
        if m.group(1) == "%":
            return "%"
        if m.group(1) == "s":
            n += 1
            return f"${n}"
        raise ValueError(f"unsupported placeholder %{m.group(1)} in {sql!r}")

    return _PERCENT.sub(sub, sql)


def _rowcount(status: str) -> int:
    """Affected rows from an asyncpg command status (``"UPDATE 1"``)."""
    m = _STATUS_COUNT.search(status or "")
    return int(m.group(1)) if m else 0


@dataclasses.dataclass(frozen=True, slots=True)
class _Statements:
    create_table: str
    select_slots: str
    take_over: str
    read_last_ts: str
    insert: str
    renew: str
    release: str
    abandon: str
    list_slots: str
    reset: str


class AsyncPostgresProvider:
    """Leases worker-ID slots as rows of a Postgres table, over asyncpg.

    Each operation opens a connection with
    ``asyncpg.connect(dsn, **connect_kwargs)`` (or ``connect()``), runs one
    short transaction and closes it. A pool is not accepted: an ``asyncpg``
    pool belongs to the event loop that created it, and a generator runs
    async providers on the library's own I/O loop thread (so a blocked
    application loop cannot stop lease renewals).

    PgBouncer: point ``dsn`` at PgBouncer. No client-side pool is needed:
    each lease operation is one short transaction on its own connection
    (about one every ``ttl_s / 3`` seconds per generator), and the provider
    keeps no session state (no ``SET``, advisory locks, ``LISTEN`` or
    temporary tables; the isolation level is set per transaction). With
    transaction pooling, pass ``connect_kwargs={"statement_cache_size": 0}``
    so asyncpg does not reuse named prepared statements.

    Args:
        dsn: libpq connection URL or DSN. Give exactly one of ``dsn`` and
            ``connect``.
        connect: Zero-argument async factory returning an asyncpg
            connection, for full control (rotating passwords, custom SSL
            contexts). It is called on the library's I/O loop for each
            operation, must finish within ``ttl_s / 6`` seconds, and the
            provider closes the connection afterwards.
        connect_kwargs: Keyword arguments for ``asyncpg.connect`` with
            ``dsn``, for example ``statement_cache_size=0``, ``ssl=`` or
            ``server_settings=``. ``timeout`` defaults to ``ttl_s / 6``.
        pool: Removed; passing it raises ``TypeError``.
        table: Table name (validated; it is interpolated into SQL).
        namespace: Separates independent ID spaces in one table.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        owner: Owner token stored in the row; it must be unique per holder.
            Defaults to a fresh ``"<hostname>:<pid>:<uuid4>"`` per acquire.
        create_table: Create the table if it does not exist (on first use).
        clock: Clock for local deadlines.

    Raises:
        TypeError: ``pool`` was given, or ``dsn`` is a pool.
        MissingExtraError: asyncpg is not installed.
        ConfigError: Not exactly one of ``dsn`` and ``connect``,
            ``connect_kwargs`` with ``connect``, or an invalid ``dsn``, table
            name, ``ttl_s``, ``target``, ``namespace`` or ``owner``.
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        connect: Callable[[], Awaitable[AsyncpgConnection]] | None = None,
        connect_kwargs: Mapping[str, Any] | None = None,
        pool: object = None,
        table: str = "snowflakekit_workers",
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        owner: str | None = None,
        create_table: bool = True,
        clock: Clock | None = None,
    ) -> None:
        if pool is not None or hasattr(dsn, "acquire"):
            raise TypeError(
                "AsyncPostgresProvider takes a dsn, not a pool: an asyncpg pool "
                "is bound to the event loop that created it, and lease I/O runs "
                "on snowflakekit's own loop thread. Pass the dsn (with "
                "connect_kwargs= for driver options such as "
                "statement_cache_size=0 behind PgBouncer) or connect=, an "
                "async factory that opens a connection; no client pool is "
                "needed, each lease call is one short transaction"
            )
        try:
            import asyncpg
        except ImportError as exc:
            raise MissingExtraError("asyncpg", "asyncpg") from exc
        if (dsn is None) == (connect is None):
            raise ConfigError("give exactly one of dsn or connect", field="dsn")
        if dsn is not None and not isinstance(dsn, str):
            raise ConfigError("dsn must be a str", field="dsn")
        if connect is not None and not callable(connect):
            raise ConfigError("connect must be a callable", field="connect")
        if connect is not None and connect_kwargs is not None:
            raise ConfigError(
                "connect_kwargs go with dsn; connect= opens the connection itself",
                field="connect_kwargs",
            )
        sql = POSTGRES.statements(table)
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
        self._sql = _Statements(
            **{
                f.name: to_dollar_params(getattr(sql, f.name))
                for f in dataclasses.fields(sql)
            }
        )
        self._connect = cast(
            "Callable[..., Awaitable[AsyncpgConnection]]", asyncpg.connect
        )
        self._connect_factory = connect
        # A connect that hangs must not outlive the lease operation.
        self._connect_timeout = float(ttl_s) / 6
        self.connect_kwargs: dict[str, Any] = {
            "timeout": self._connect_timeout,
            **(connect_kwargs or {}),
        }
        self.dsn = dsn
        self.table = table
        self.namespace = namespace
        self.ttl_s = float(ttl_s)
        self.target: SlotTarget = target
        self.owner = owner
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._need_table = create_table

    def __repr__(self) -> str:
        return (
            f"AsyncPostgresProvider(table={self.table!r}, "
            f"namespace={self.namespace!r}, ttl_s={self.ttl_s}, "
            f"target={self.target!r})"
        )

    # -- public API -----------------------------------------------------------

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        """Claim a free slot, walking the slots from a random start.

        Released or expired rows are tried before slot numbers with no row.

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
            rows = await self._run(
                lambda c: c.fetch(self._sql.select_slots, ns, capacity)
            )
            slots = [(int(cast("int", r[0])), bool(r[1])) for r in rows]
            if len(slots) >= capacity and not any(f for _, f in slots):
                break
            free, missing = _claim_order(slots, capacity)
            for slot in free:
                before = self._clock.monotonic()
                won, last_ts = await self._claim(
                    self._take_over(owner, slot), slot, owner
                )
                if won:
                    return self._lease(config, slot, owner, before, last_ts)
            for slot in missing:
                before = self._clock.monotonic()
                args = (ns, slot, owner, self.ttl_s)
                status = await self._claim(
                    self._execute(self._sql.insert, args), slot, owner
                )
                if _rowcount(status) == 1:
                    return self._lease(config, slot, owner, before, None)
        raise NoWorkerIdAvailableError(
            f"all {capacity} slots of namespace {ns!r} in table {self.table!r} are held"
        )

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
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
        args = (self.ttl_s, ts, ts, token.namespace, token.slot, token.owner)
        before = self._clock.monotonic()
        status = await self._run(self._execute(self._sql.renew, args))
        if _rowcount(status) != 1:
            raise LeaseLostError(
                f"slot {token.slot} of namespace {token.namespace!r} is no longer "
                "owned by this lease"
            )
        return dataclasses.replace(
            lease, expires_at=before + self.ttl_s, ttl_s=self.ttl_s
        )

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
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
        args = (ts, ts, token.namespace, token.slot, token.owner)
        await self._run(self._execute(self._sql.release, args))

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
            raise TypeError(
                f"lease {lease!r} was not issued by a Postgres lease provider"
            )
        return token

    @staticmethod
    def _execute(
        sql: str, args: Sequence[object]
    ) -> Callable[[AsyncpgConnection], Awaitable[str]]:
        async def op(conn: AsyncpgConnection) -> str:
            return await conn.execute(sql, *args)

        return op

    def _take_over(
        self, owner: str, slot: int
    ) -> Callable[[AsyncpgConnection], Awaitable[tuple[bool, int | None]]]:
        ns = self.namespace
        ttl_s = self.ttl_s
        sql = self._sql

        async def op(conn: AsyncpgConnection) -> tuple[bool, int | None]:
            status = await conn.execute(sql.take_over, owner, ttl_s, ns, slot)
            if _rowcount(status) != 1:
                return False, None
            # The UPDATE holds the row lock until commit.
            row = await conn.fetchrow(sql.read_last_ts, ns, slot, owner)
            value = None if row is None else row[0]
            return True, None if value is None else int(cast("int", value))

        return op

    async def _claim(
        self, op: Callable[[AsyncpgConnection], Awaitable[_T]], slot: int, owner: str
    ) -> _T:
        """Run a claim; if cancelled, free the row it may have committed."""
        try:
            return await self._run(op)
        except asyncio.CancelledError:
            # The COMMIT may have reached the server (cancelled while its
            # reply was in flight, or while closing the connection after
            # it). Nobody would hold that lease, so free the row now rather
            # than leave it held until the TTL. Compare-owner: a row that was
            # never claimed, or that someone else holds, is left alone.
            args = (self.namespace, slot, owner)
            abandon = self._transaction(self._execute(self._sql.abandon, args))
            with contextlib.suppress(Exception):
                await asyncio.shield(abandon)
            raise

    async def _ensure_table(self) -> None:
        if not self._need_table:
            return
        op = self._execute(self._sql.create_table, ())
        try:
            await self._transaction(op)
        except ProviderError:
            # Concurrent CREATE TABLE IF NOT EXISTS can race on Postgres (a
            # unique violation on pg_type); the table exists after one retry.
            await self._transaction(op)
        self._need_table = False

    async def _run(self, op: Callable[[AsyncpgConnection], Awaitable[_T]]) -> _T:
        await self._ensure_table()
        return await self._transaction(op)

    async def _transaction(
        self, op: Callable[[AsyncpgConnection], Awaitable[_T]]
    ) -> _T:
        """Run ``op`` in one transaction; driver errors become ``ProviderError``."""
        try:
            return await self._on_own_connection(op)
        except SnowflakeError:
            raise
        except Exception as exc:
            raise ProviderError(f"postgres (asyncpg): {exc}") from exc

    async def _on_own_connection(
        self, op: Callable[[AsyncpgConnection], Awaitable[_T]]
    ) -> _T:
        if self._connect_factory is not None:
            conn = await asyncio.wait_for(
                self._connect_factory(), self._connect_timeout
            )
        else:
            conn = await self._connect(self.dsn, **self.connect_kwargs)
        try:
            async with conn.transaction(isolation=_ISOLATION):
                result = await op(conn)
        except BaseException:
            # Failed or cancelled: drop the connection without awaiting.
            conn.terminate()
            raise
        try:
            await conn.close()
        except Exception:
            # The transaction is committed; a failed close must not turn the
            # result into an error (an acquired slot would stay held).
            conn.terminate()
        except BaseException:
            conn.terminate()
            raise
        return result
