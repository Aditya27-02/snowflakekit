"""AsyncPostgresProvider over asyncpg (S4.12).

Unit tests drive the provider through a fake asyncpg connection that records
every statement, its bound arguments and the transaction shape. The
``integration`` tests run against ``SNOWFLAKEKIT_TEST_POSTGRES_URL``.
"""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
import types
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from unittest import mock

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.presets import bits96
from snowflakekit.providers.asyncpg import AsyncPostgresProvider, to_dollar_params
from snowflakekit.providers.base import (
    Lease,
    SlotTarget,
    is_async_provider,
    slot_capacity,
)
from snowflakekit.providers.postgres import POSTGRES
from snowflakekit.providers.sql import _SLOT_LIMIT
from snowflakekit.testing import FakeClock, aprovider_conformance

TABLE = "snowflakekit_workers"
HOSTILE_NS = "ns'); DROP TABLE x; --%s $1"
HOSTILE_OWNER = "own'er%%; DELETE FROM y $2"
SQL = POSTGRES.statements(TABLE)


# -- fake asyncpg ----------------------------------------------------------------

Reply = str | list[tuple[object, ...]] | tuple[object, ...] | None | BaseException
Responder = Callable[[str, tuple[object, ...]], Reply]


def kind(sql: str) -> str:
    """Name the shared statement ``sql`` was built from."""
    for name in (
        "create_table",
        "select_slots",
        "take_over",
        "read_last_ts",
        "insert",
        "renew",
        "release",
        "abandon",
    ):
        if sql == to_dollar_params(getattr(SQL, name)):
            return name
    raise AssertionError(f"unknown statement {sql!r}")


def default_responder(sql: str, args: tuple[object, ...]) -> Reply:
    k = kind(sql)
    if k == "create_table":
        return "CREATE TABLE"
    if k == "select_slots":
        return []
    if k == "insert":
        return "INSERT 0 1"
    if k == "read_last_ts":
        return (None,)
    return "UPDATE 1"


@dataclass
class FakeDB:
    responder: Responder = default_responder
    log: list[tuple[str, object]] = field(default_factory=list)
    connect_error: BaseException | None = None
    close_error: BaseException | None = None

    def calls(self) -> list[tuple[str, tuple[object, ...]]]:
        return [e for e in self.log if e[0] not in _EVENTS]  # type: ignore[misc]

    def kinds(self) -> list[str]:
        return [kind(sql) for sql, _ in self.calls()]

    def events(self) -> list[str]:
        return [e[0] for e in self.log if e[0] in _EVENTS]

    async def connect(self, dsn: str, **kwargs: object) -> FakeConn:
        self.connect_kwargs = kwargs
        self.log.append(("connect", dsn))
        if self.connect_error is not None:
            raise self.connect_error
        return FakeConn(self)


_EVENTS = {"connect", "begin", "commit", "rollback", "close", "terminate"}


class FakeConn:
    def __init__(self, db: FakeDB) -> None:
        self.db = db
        self.in_tx = False

    def _reply(self, sql: str, args: tuple[object, ...]) -> Reply:
        assert self.in_tx, "statement outside a transaction"
        assert "%" not in sql, sql
        numbers = {int(n) for n in re.findall(r"\$(\d+)", sql)}
        assert numbers == set(range(1, len(args) + 1)), (sql, args)
        self.db.log.append((sql, args))
        reply = self.db.responder(sql, args)
        if isinstance(reply, BaseException):
            raise reply
        return reply

    async def execute(self, query: str, *args: object) -> str:
        reply = self._reply(query, args)
        assert isinstance(reply, str), reply
        return reply

    async def fetch(self, query: str, *args: object) -> list[tuple[object, ...]]:
        reply = self._reply(query, args)
        assert isinstance(reply, list), reply
        return reply

    async def fetchrow(self, query: str, *args: object) -> tuple[object, ...] | None:
        reply = self._reply(query, args)
        assert reply is None or isinstance(reply, tuple), reply
        return reply

    @asynccontextmanager
    async def transaction(self, *, isolation: str | None = None) -> AsyncIterator[None]:
        self.db.log.append(("begin", isolation))
        self.in_tx = True
        try:
            yield
        except BaseException:
            self.db.log.append(("rollback", None))
            raise
        finally:
            self.in_tx = False
        self.db.log.append(("commit", None))

    async def close(self) -> None:
        self.db.log.append(("close", None))
        if self.db.close_error is not None:
            raise self.db.close_error

    def terminate(self) -> None:
        self.db.log.append(("terminate", None))


class FakePool:
    def __init__(self, db: FakeDB) -> None:
        self.db = db
        self.borrowed = 0
        self.returned = 0

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[FakeConn]:
        self.borrowed += 1
        try:
            yield FakeConn(self.db)
        finally:
            self.returned += 1


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> FakeDB:
    fake = FakeDB()
    module = types.ModuleType("asyncpg")
    module.connect = fake.connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "asyncpg", module)
    return fake


@pytest.fixture
def config() -> SnowflakeConfig:
    return SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)


def make(db: FakeDB, **kw: Any) -> AsyncPostgresProvider:
    kw.setdefault("clock", FakeClock())
    return AsyncPostgresProvider("postgresql://u:p@h/db", **kw)


def respond(**replies: Reply | Callable[[tuple[object, ...]], Reply]) -> Responder:
    def responder(sql: str, args: tuple[object, ...]) -> Reply:
        k = kind(sql)
        if k in replies:
            r = replies[k]
            return r(args) if callable(r) else r
        return default_responder(sql, args)

    return responder


# -- placeholder rewrite ----------------------------------------------------------


def test_to_dollar_params() -> None:
    assert to_dollar_params("a = %s AND b = %s") == "a = $1 AND b = $2"
    assert to_dollar_params("x LIKE 'a%%' AND y = %s") == "x LIKE 'a%' AND y = $1"
    assert to_dollar_params("no params") == "no params"


@pytest.mark.parametrize("sql", ["a = %d", "a = %", "100%x"])
def test_to_dollar_params_rejects_other_percent(sql: str) -> None:
    with pytest.raises(ValueError):
        to_dollar_params(sql)


def test_statements_match_postgres_dialect() -> None:
    sql = POSTGRES.statements(TABLE)
    assert to_dollar_params(sql.take_over) == (
        f"UPDATE {TABLE} SET owner = $1, expires_at = now() + $2 * interval "
        "'1 second' WHERE namespace = $3 AND slot = $4 AND "
        "(owner IS NULL OR expires_at < now())"
    )
    assert to_dollar_params(sql.renew) == (
        f"UPDATE {TABLE} SET expires_at = now() + $1 * interval '1 second', "
        "last_ts = CASE WHEN last_ts IS NULL OR last_ts < $2 THEN $3 ELSE last_ts "
        "END WHERE namespace = $4 AND slot = $5 AND owner = $6"
    )
    assert to_dollar_params(sql.release) == (
        f"UPDATE {TABLE} SET owner = NULL, expires_at = now(), "
        "last_ts = CASE WHEN last_ts IS NULL OR last_ts < $1 THEN $2 ELSE last_ts "
        "END WHERE namespace = $3 AND slot = $4 AND owner = $5"
    )
    assert to_dollar_params(sql.insert) == (
        f"INSERT INTO {TABLE} (namespace, slot, owner, expires_at, last_ts) "
        "VALUES ($1, $2, $3, now() + $4 * interval '1 second', NULL) "
        "ON CONFLICT DO NOTHING"
    )


# -- construction -------------------------------------------------------------------


def test_is_async_provider(db: FakeDB) -> None:
    assert is_async_provider(make(db))


def test_without_asyncpg_raises_missing_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "asyncpg", None)
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[asyncpg\]") as info:
        AsyncPostgresProvider("postgresql://x")
    assert info.value.extra == "asyncpg"
    assert info.value.package == "asyncpg"


def test_importing_providers_does_not_import_asyncpg() -> None:
    code = (
        "import sys, snowflakekit, snowflakekit.providers, "
        "snowflakekit.providers.asyncpg; "
        "assert 'asyncpg' not in sys.modules, 'asyncpg imported'"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.parametrize(
    "kw",
    [
        {"table": "t; DROP TABLE t"},
        {"ttl_s": 0},
        {"ttl_s": True},
        {"ttl_s": float("nan")},
        {"target": "everything"},
        {"owner": ""},
        {"namespace": 3},
    ],
)
def test_bad_arguments_rejected(db: FakeDB, kw: dict[str, object]) -> None:
    with pytest.raises(ConfigError):
        make(db, **kw)


def test_dsn_required_and_pool_rejected(db: FakeDB) -> None:
    with pytest.raises(ConfigError):
        AsyncPostgresProvider()
    # A pool is bound to the event loop that made it: refused with a reason.
    with pytest.raises(TypeError, match="bound to the event loop"):
        AsyncPostgresProvider("postgresql://x", pool=FakePool(db))
    with pytest.raises(TypeError, match="not a pool"):
        AsyncPostgresProvider(FakePool(db))  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="str"):
        AsyncPostgresProvider(3)  # type: ignore[arg-type]


async def test_construction_does_no_io(db: FakeDB) -> None:
    make(db)
    assert db.log == []


# -- operation flow -----------------------------------------------------------------


async def test_acquire_on_empty_table(db: FakeDB, config: SnowflakeConfig) -> None:
    clock = FakeClock()
    p = make(db, ttl_s=5.0, owner="me", namespace="ns", target="worker", clock=clock)
    lease = await p.acquire(config)
    assert (lease.node_id, lease.worker_id) == (1, 0)
    assert lease.expires_at == clock.monotonic() + 5.0
    assert lease.ttl_s == 5.0
    assert lease.last_timestamp_ms is None
    assert db.kinds() == ["create_table", "select_slots", "insert"]
    calls = db.calls()
    assert calls[1][1] == ("ns", 4)
    assert calls[2][1] == ("ns", 0, "me", 5.0)
    # One short transaction per operation, each on its own connection.
    assert db.events() == ["connect", "begin", "commit", "close"] * 3


async def test_table_created_once(db: FakeDB, config: SnowflakeConfig) -> None:
    p = make(db)
    await p.acquire(config)
    await p.acquire(config)
    assert db.kinds().count("create_table") == 1


async def test_create_table_false_skips_ddl(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    await make(db, create_table=False).acquire(config)
    assert "create_table" not in db.kinds()


async def test_create_table_race_is_retried_once(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    failures = [RuntimeError("duplicate key value violates pg_type")]

    def create(args: tuple[object, ...]) -> Reply:
        return failures.pop() if failures else "CREATE TABLE"

    db.responder = respond(create_table=create)
    await make(db).acquire(config)
    assert db.kinds()[:2] == ["create_table", "create_table"]


async def test_acquire_takes_over_a_free_row(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.responder = respond(
        select_slots=[(0, 0), (1, 1), (2, 1)], read_last_ts=(1_700_000_000_123,)
    )
    lease = await make(db, owner="me", target="worker").acquire(config)
    assert lease.worker_id == 1
    assert lease.last_timestamp_ms == 1_700_000_000_123
    calls = db.calls()
    assert [kind(s) for s, _ in calls] == [
        "create_table",
        "select_slots",
        "take_over",
        "read_last_ts",
    ]
    assert calls[2][1] == ("me", 30.0, "default", 1)
    assert calls[3][1] == ("default", 1, "me")
    # take_over and read_last_ts share one transaction.
    assert db.events()[-4:] == ["connect", "begin", "commit", "close"]


async def test_lost_take_over_falls_back_to_insert(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.responder = respond(select_slots=[(0, 1)], take_over="UPDATE 0")
    lease = await make(db, target="worker").acquire(config)
    assert lease.worker_id == 1
    assert db.kinds()[-2:] == ["take_over", "insert"]


async def test_insert_conflict_tries_next_slot(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.responder = respond(
        insert=lambda args: "INSERT 0 0" if args[1] == 0 else "INSERT 0 1"
    )
    lease = await make(db, target="worker").acquire(config)
    assert lease.worker_id == 1
    assert [a[1] for s, a in db.calls() if kind(s) == "insert"] == [0, 1]


async def test_full_table_raises(db: FakeDB, config: SnowflakeConfig) -> None:
    db.responder = respond(select_slots=[(s, 0) for s in range(4)])
    with pytest.raises(NoWorkerIdAvailableError):
        await make(db, target="worker").acquire(config)
    assert db.kinds() == ["create_table", "select_slots"]


async def test_contention_gives_up_after_a_few_rounds(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.responder = respond(
        select_slots=[(0, 1)], take_over="UPDATE 0", insert="INSERT 0 0"
    )
    with pytest.raises(NoWorkerIdAvailableError):
        await make(db, target="worker").acquire(config)
    assert 1 < db.kinds().count("select_slots") <= 16


async def test_renew_and_release_parameter_order(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    clock = FakeClock()
    p = make(db, owner="me", target="worker", ttl_s=9.0, clock=clock)
    lease = await p.acquire(config)
    clock.advance(2.0)
    renewed = await p.renew(lease, 1_800_000_000_000)
    assert renewed.expires_at == clock.monotonic() + 9.0
    assert (renewed.node_id, renewed.worker_id) == (lease.node_id, lease.worker_id)
    await p.release(renewed, 1_800_000_000_001)
    calls = db.calls()
    assert calls[-2] == (
        to_dollar_params(SQL.renew),
        (9.0, 1_800_000_000_000, 1_800_000_000_000, "default", 0, "me"),
    )
    assert calls[-1] == (
        to_dollar_params(SQL.release),
        (1_800_000_000_001, 1_800_000_000_001, "default", 0, "me"),
    )


async def test_renew_of_lost_row_raises(db: FakeDB, config: SnowflakeConfig) -> None:
    p = make(db)
    lease = await p.acquire(config)
    db.responder = respond(renew="UPDATE 0", release="UPDATE 0")
    with pytest.raises(LeaseLostError):
        await p.renew(lease, 1)
    await p.release(lease, 1)  # idempotent, never LeaseLostError


async def test_renew_lost_message_has_no_owner_token(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    p = make(db, owner="host-a:1234:secret")
    lease = await p.acquire(config)
    db.responder = respond(renew="UPDATE 0")
    with pytest.raises(LeaseLostError) as info:
        await p.renew(lease, 1)
    assert "secret" not in str(info.value)


async def test_acquire_walks_from_a_random_start(db: FakeDB) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=3)  # 8 worker slots
    db.responder = respond(select_slots=[(0, 0), (1, 1), (2, 1), (3, 0)])
    p = make(db, owner="me", target="worker")
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=2):
        assert (await p.acquire(config)).worker_id == 2
    db.responder = respond(select_slots=[(0, 0), (1, 1), (2, 0), (3, 0)])
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=3):
        assert (await p.acquire(config)).worker_id == 1  # free row, wrapped
    db.responder = respond(
        select_slots=[(0, 0), (1, 0), (2, 0), (3, 0)], insert="INSERT 0 1"
    )
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=6):
        assert (await p.acquire(config)).worker_id == 6
    db.responder = respond(
        select_slots=[(0, 0), (1, 0), (2, 0), (3, 0)],
        insert=lambda args: "INSERT 0 1" if args[1] == 4 else "INSERT 0 0",
    )
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=6):
        # 6 and 7 lost to others, then the walk wraps past the rows 0..3.
        assert (await p.acquire(config)).worker_id == 4


async def test_foreign_lease_rejected(db: FakeDB) -> None:
    with pytest.raises(TypeError):
        await make(db).renew(Lease(0, 0), 1)


async def test_values_are_bound_never_interpolated(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    p = make(db, namespace=HOSTILE_NS, owner=HOSTILE_OWNER)
    lease = await p.acquire(config)
    await p.renew(lease, 5)
    await p.release(lease, 5)
    for sql, args in db.calls():
        assert HOSTILE_NS not in sql
        assert HOSTILE_OWNER not in sql
        assert all(isinstance(a, int | float | str) for a in args)
    assert any(HOSTILE_NS in a for _, a in db.calls())
    assert any(HOSTILE_OWNER in a for _, a in db.calls())


# -- errors and connection handling ------------------------------------------------


async def test_driver_error_rolls_back_and_raises_provider_error(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    boom = RuntimeError("connection reset")
    db.responder = respond(select_slots=boom)
    with pytest.raises(ProviderError) as info:
        await make(db).acquire(config)
    assert info.value.__cause__ is boom
    assert db.events()[-4:] == ["connect", "begin", "rollback", "terminate"]


async def test_connect_error_raises_provider_error(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.connect_error = OSError("refused")
    with pytest.raises(ProviderError):
        await make(db).acquire(config)


async def test_close_error_after_commit_keeps_result(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.close_error = OSError("gone")
    lease = await make(db).acquire(config)
    assert lease.worker_id == 0
    assert db.events()[-4:] == ["begin", "commit", "close", "terminate"]


async def test_cancellation_terminates_the_connection(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    started = asyncio.Event()

    class SlowConn(FakeConn):
        async def fetch(self, query: str, *args: object) -> list[tuple[object, ...]]:
            started.set()
            await asyncio.sleep(3600)
            raise AssertionError("not cancelled")

    async def connect(dsn: str, **kwargs: object) -> FakeConn:
        db.log.append(("connect", dsn))
        return SlowConn(db)

    setattr(sys.modules["asyncpg"], "connect", connect)  # noqa: B010
    task = asyncio.create_task(make(db, create_table=False).acquire(config))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert db.events() == ["connect", "begin", "rollback", "terminate"]


async def test_driver_error_raises_provider_error(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    db.responder = respond(insert=RuntimeError("boom"))
    with pytest.raises(ProviderError):
        await make(db).acquire(config)
    assert db.events()[-1] == "terminate"


async def test_transactions_pin_read_committed(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    p = make(db)
    lease = await p.acquire(config)
    await p.renew(lease, 1)
    await p.release(lease, 1)
    begins = [arg for event, arg in db.log if event == "begin"]
    assert len(begins) == 5
    assert set(begins) == {"read_committed"}


async def test_select_slots_bound_fits_the_integer_slot_column(db: FakeDB) -> None:
    # bits96 + target="combined" has 2**32 slots; asyncpg encodes the bound of
    # ``slot < $2`` as int4 and raises OverflowError for 2**32.
    cfg = bits96()
    assert slot_capacity(cfg, "combined") == 2**32
    await make(db, create_table=False).acquire(cfg)
    selects = [args for sql, args in db.calls() if kind(sql) == "select_slots"]
    assert selects == [("default", _SLOT_LIMIT)]
    assert _SLOT_LIMIT <= 2**31 - 1


class HangingCommitConn(FakeConn):
    """COMMIT of a transaction that inserted a row never answers."""

    reached = asyncio.Event()

    @asynccontextmanager
    async def transaction(self, *, isolation: str | None = None) -> AsyncIterator[None]:
        async with super().transaction(isolation=isolation):
            yield
        if any(kind(sql) == "insert" for sql, _ in self.db.calls()[-1:]):
            # The server committed; the reply is still in flight.
            HangingCommitConn.reached.set()
            await asyncio.sleep(3600)


async def test_cancel_during_commit_frees_the_claimed_row(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    HangingCommitConn.reached = asyncio.Event()

    async def connect(dsn: str, **kwargs: object) -> FakeConn:
        return HangingCommitConn(db)

    setattr(sys.modules["asyncpg"], "connect", connect)  # noqa: B010
    p = make(db, owner="me", create_table=False)
    task = asyncio.create_task(p.acquire(config))
    await HangingCommitConn.reached.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert db.kinds()[-2:] == ["insert", "abandon"]
    assert db.calls()[-1][1] == ("default", 0, "me")


async def test_cancel_while_closing_after_commit_frees_the_claimed_row(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    reached = asyncio.Event()

    class SlowCloseConn(FakeConn):
        async def close(self) -> None:
            await super().close()
            if any(kind(sql) == "insert" for sql, _ in self.db.calls()[-1:]):
                reached.set()
                await asyncio.sleep(3600)

    async def connect(dsn: str, **kwargs: object) -> FakeConn:
        db.log.append(("connect", dsn))
        return SlowCloseConn(db)

    setattr(sys.modules["asyncpg"], "connect", connect)  # noqa: B010
    task = asyncio.create_task(make(db, owner="me", create_table=False).acquire(config))
    await reached.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert db.kinds()[-2:] == ["insert", "abandon"]
    assert db.calls()[-1][1] == ("default", 0, "me")


async def test_cancel_before_any_claim_does_not_touch_rows(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    started = asyncio.Event()

    class SlowConn(FakeConn):
        async def fetch(self, query: str, *args: object) -> list[tuple[object, ...]]:
            started.set()
            await asyncio.sleep(3600)
            raise AssertionError("not cancelled")

    async def connect(dsn: str, **kwargs: object) -> FakeConn:
        return SlowConn(db)

    setattr(sys.modules["asyncpg"], "connect", connect)  # noqa: B010
    task = asyncio.create_task(make(db, create_table=False).acquire(config))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert "abandon" not in db.kinds()


async def test_dsn_provider_works_across_fork(
    db: FakeDB, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = make(db)
    parent = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: parent + 1)
    lease = await p.acquire(config)
    assert lease.worker_id == 0


# -- integration ----------------------------------------------------------------

POSTGRES_URL = os.environ.get("SNOWFLAKEKIT_TEST_POSTGRES_URL")
needs_postgres = pytest.mark.skipif(
    not POSTGRES_URL, reason="SNOWFLAKEKIT_TEST_POSTGRES_URL is not set"
)


@pytest.fixture
async def pg_table() -> AsyncIterator[str]:
    """A fresh table name; the table is dropped afterwards."""
    import asyncpg

    assert POSTGRES_URL
    name = f"sfk_test_{uuid.uuid4().hex[:12]}"
    yield name
    conn = await asyncpg.connect(POSTGRES_URL)
    try:
        await conn.execute(f"DROP TABLE IF EXISTS {name}")
    finally:
        await conn.close()


def pg_force_expire(table: str) -> Callable[[Lease], Awaitable[None]]:
    async def expire(lease: Lease) -> None:
        import asyncpg

        assert POSTGRES_URL
        token = lease.token
        conn = await asyncpg.connect(POSTGRES_URL)
        try:
            await conn.execute(
                f"UPDATE {table} SET expires_at = now() - interval '1 hour' "
                "WHERE namespace = $1 AND slot = $2",
                token.namespace,  # type: ignore[attr-defined]
                token.slot,  # type: ignore[attr-defined]
            )
        finally:
            await conn.close()

    return expire


def slot_of(lease: Lease) -> int:
    return lease.token.slot  # type: ignore[attr-defined, no-any-return]


@pytest.mark.integration
@needs_postgres
@pytest.mark.parametrize("target", ["combined", "worker", "node"])
async def test_integration_conformance(
    pg_table: str, config: SnowflakeConfig, target: SlotTarget
) -> None:
    assert POSTGRES_URL
    url = POSTGRES_URL
    await aprovider_conformance(
        lambda: AsyncPostgresProvider(url, table=pg_table, target=target),
        config=config,
        force_expire=pg_force_expire(pg_table),
        capacity=slot_capacity(config, target),
    )


@pytest.mark.integration
@needs_postgres
async def test_integration_concurrent_acquire_gets_distinct_slots(
    pg_table: str,
) -> None:
    assert POSTGRES_URL
    url = POSTGRES_URL
    config = SnowflakeConfig()
    n = 16
    # Each task has its own provider, so they race on table creation too.
    providers = [AsyncPostgresProvider(url, table=pg_table) for _ in range(n)]
    leases = await asyncio.gather(*(p.acquire(config) for p in providers))
    assert len({(le.node_id, le.worker_id) for le in leases}) == n
    assert sorted(slot_of(le) for le in leases) == list(range(n))
    await asyncio.gather(
        *(p.release(le, 1) for p, le in zip(providers, leases, strict=True))
    )


@pytest.mark.integration
@needs_postgres
async def test_integration_concurrent_acquire_on_a_full_table(pg_table: str) -> None:
    assert POSTGRES_URL
    url = POSTGRES_URL
    config = SnowflakeConfig(node_bits=0, worker_bits=3)  # 8 slots
    providers = [AsyncPostgresProvider(url, table=pg_table) for _ in range(12)]
    results = await asyncio.gather(
        *(p.acquire(config) for p in providers), return_exceptions=True
    )
    leases = [r for r in results if isinstance(r, Lease)]
    errors = [r for r in results if not isinstance(r, Lease)]
    assert len(leases) == 8
    assert len({slot_of(le) for le in leases}) == 8
    assert len(errors) == 4
    assert all(isinstance(e, NoWorkerIdAvailableError) for e in errors), errors


@pytest.mark.integration
@needs_postgres
async def test_integration_release_keeps_max_last_ts(
    pg_table: str, config: SnowflakeConfig
) -> None:
    assert POSTGRES_URL
    p = AsyncPostgresProvider(POSTGRES_URL, table=pg_table, target="worker", owner="a")
    lease = await p.acquire(config)
    await p.renew(lease, 1_800_000_000_000)
    await p.release(lease, 1_700_000_000_000)
    again = await AsyncPostgresProvider(
        POSTGRES_URL, table=pg_table, target="worker"
    ).acquire(config)
    assert slot_of(again) == slot_of(lease)
    assert again.last_timestamp_ms == 1_800_000_000_000
    with pytest.raises(LeaseLostError):
        await p.renew(lease, 1)


@pytest.mark.integration
@needs_postgres
async def test_integration_generator_anext_id(pg_table: str) -> None:
    assert POSTGRES_URL
    config = SnowflakeConfig()
    provider = AsyncPostgresProvider(POSTGRES_URL, table=pg_table)
    async with SnowflakeGenerator(config, worker_ids=provider) as gen:
        ids = [await gen.anext_id() for _ in range(100)]
    assert ids == sorted(ids)
    assert len(set(ids)) == 100


# -- connect_kwargs and connect= (PgBouncer, rotating credentials) ----------------


async def test_connect_kwargs_reach_asyncpg_connect(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    p = make(db, ttl_s=6.0, connect_kwargs={"statement_cache_size": 0, "ssl": "x"})
    await p.acquire(config)
    assert db.connect_kwargs == {"timeout": 1.0, "statement_cache_size": 0, "ssl": "x"}
    custom = make(db, connect_kwargs={"timeout": 0.5})
    await custom.acquire(config)
    assert db.connect_kwargs == {"timeout": 0.5}


async def test_default_connect_timeout_is_a_sixth_of_ttl(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    await make(db, ttl_s=3.0).acquire(config)
    assert db.connect_kwargs == {"timeout": 0.5}


async def test_connect_factory_is_used_and_its_connection_closed(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    calls: list[int] = []

    async def connect() -> FakeConn:
        calls.append(1)
        return FakeConn(db)

    p = AsyncPostgresProvider(connect=connect, clock=FakeClock())
    lease = await p.acquire(config)
    await p.release(lease, 1)
    assert len(calls) == 4  # create table, select, insert, release
    assert "connect" not in db.events()  # asyncpg.connect was never called
    assert db.events().count("close") == 4


async def test_hanging_connect_factory_times_out(
    db: FakeDB, config: SnowflakeConfig
) -> None:
    async def hang() -> FakeConn:
        await asyncio.sleep(60)
        raise AssertionError("not cancelled")

    p = AsyncPostgresProvider(connect=hang, ttl_s=0.06, create_table=False)
    with pytest.raises(ProviderError):
        await p.acquire(config)


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"dsn": "postgresql://x", "connect": lambda: None}, "dsn"),
        ({"connect": "not callable"}, "connect"),
        ({"connect": lambda: None, "connect_kwargs": {"ssl": True}}, "connect_kwargs"),
    ],
)
def test_connect_options_rejected(
    db: FakeDB, kwargs: dict[str, Any], field: str
) -> None:
    with pytest.raises(ConfigError) as info:
        AsyncPostgresProvider(**kwargs)
    assert info.value.field == field


def test_pool_error_points_at_the_alternatives(db: FakeDB) -> None:
    with pytest.raises(TypeError, match=r"connect_kwargs=.*connect="):
        AsyncPostgresProvider("postgresql://x", pool=FakePool(db))
