"""PostgreSQL dialect and PostgresProvider (S3.03).

Unit tests check the SQL text through a recording fake DB-API connection; the
``integration`` tests run against ``SNOWFLAKEKIT_TEST_POSTGRES_URL``.
"""

from __future__ import annotations

import os
import re
import sys
import threading
import types
import uuid
from collections.abc import Callable, Iterator

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    ProviderError,
)
from snowflakekit.presets import bits96
from snowflakekit.providers.base import Lease, SlotTarget, slot_capacity
from snowflakekit.providers.postgres import POSTGRES, PostgresProvider
from snowflakekit.providers.sql import _SLOT_LIMIT, SqlLeaseProvider
from snowflakekit.testing import FakeClock, provider_conformance
from tests.fakes.recording_dbapi import RecordingDB, Result

TABLE = "snowflakekit_workers"
BEGIN = "BEGIN ISOLATION LEVEL READ COMMITTED"
# Values that must only ever travel as bound parameters.
HOSTILE_NS = "ns'); DROP TABLE x; --%s"
HOSTILE_OWNER = "own'er%%; DELETE FROM y"


def placeholders(sql: str) -> int:
    return sql.count("%s")


def assert_clean(sql: str) -> None:
    """Every ``%`` is part of a ``%s`` placeholder or a ``%%`` escape."""
    stray = re.sub(r"%[s%]", "", sql)
    assert "%" not in stray, sql


@pytest.fixture
def config() -> SnowflakeConfig:
    return SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)


def provider(db: RecordingDB, **kw: object) -> SqlLeaseProvider:
    return SqlLeaseProvider(db.connect, dialect=POSTGRES, **kw)  # type: ignore[arg-type]


# -- dialect -------------------------------------------------------------------


def test_dialect_fields() -> None:
    assert POSTGRES.name == "postgres"
    assert POSTGRES.paramstyle == "format"
    assert POSTGRES.timestamp_type.lower() == "timestamptz"
    assert POSTGRES.now == "now()"
    assert POSTGRES.expires == "now() + {ttl} * interval '1 second'"
    assert POSTGRES.begin == BEGIN
    assert POSTGRES.insert_prefix == "INSERT INTO"
    assert POSTGRES.insert_suffix == " ON CONFLICT DO NOTHING"


def test_statements_text() -> None:
    sql = POSTGRES.statements(TABLE)
    assert sql.create_table == (
        f"CREATE TABLE IF NOT EXISTS {TABLE} (namespace TEXT NOT NULL, "
        "slot INTEGER NOT NULL, owner TEXT NULL, expires_at TIMESTAMPTZ NOT NULL, "
        "last_ts BIGINT NULL, PRIMARY KEY (namespace, slot))"
    )
    assert sql.select_slots == (
        "SELECT slot, CASE WHEN owner IS NULL OR expires_at < now() THEN 1 ELSE 0 "
        f"END FROM {TABLE} WHERE namespace = %s AND slot < %s ORDER BY slot"
    )
    assert sql.take_over == (
        f"UPDATE {TABLE} SET owner = %s, "
        "expires_at = now() + %s * interval '1 second' "
        "WHERE namespace = %s AND slot = %s AND "
        "(owner IS NULL OR expires_at < now())"
    )
    assert sql.insert == (
        f"INSERT INTO {TABLE} (namespace, slot, owner, expires_at, last_ts) "
        "VALUES (%s, %s, %s, now() + %s * interval '1 second', NULL) "
        "ON CONFLICT DO NOTHING"
    )
    assert sql.read_last_ts == (
        f"SELECT last_ts FROM {TABLE} WHERE namespace = %s AND slot = %s AND owner = %s"
    )
    max_ts = "CASE WHEN last_ts IS NULL OR last_ts < %s THEN %s ELSE last_ts END"
    mine = "namespace = %s AND slot = %s AND owner = %s"
    assert sql.renew == (
        f"UPDATE {TABLE} SET expires_at = now() + %s * interval '1 second', "
        f"last_ts = {max_ts} WHERE {mine}"
    )
    assert sql.release == (
        f"UPDATE {TABLE} SET owner = NULL, expires_at = now(), "
        f"last_ts = {max_ts} WHERE {mine}"
    )


def test_statements_have_no_stray_percent_and_no_qmarks() -> None:
    sql = POSTGRES.statements(TABLE)
    for text in (
        sql.create_table,
        sql.select_slots,
        sql.take_over,
        sql.read_last_ts,
        sql.insert,
        sql.renew,
        sql.release,
    ):
        assert_clean(text)
        assert "?" not in text


@pytest.mark.parametrize("table", ["x; DROP TABLE y", "a-b", "1abc", "t" * 64, ""])
def test_bad_table_rejected(table: str) -> None:
    with pytest.raises(ConfigError):
        POSTGRES.statements(table)


# -- statements run by the engine -----------------------------------------------


def test_acquire_on_empty_table(config: SnowflakeConfig) -> None:
    db = RecordingDB()
    p = provider(db, owner="me", ttl_s=12.5)
    lease = p.acquire(config)
    sql = POSTGRES.statements(TABLE)

    assert (lease.node_id, lease.worker_id) == (0, 0)
    assert lease.last_timestamp_ms is None
    assert db.statements() == [
        (sql.create_table, ()),
        (BEGIN, ()),
        (sql.select_slots, ("default", 8)),
        (BEGIN, ()),
        (sql.insert, ("default", 0, "me", 12.5)),
    ]
    # Table creation runs alone; each operation is BEGIN ... commit on a
    # fresh connection that is closed afterwards.
    assert db.events() == [
        *("connect", "CREATE", "commit", "close"),
        *("connect", "BEGIN", "SELECT", "commit", "close"),
        *("connect", "BEGIN", "INSERT", "commit", "close"),
    ]


def test_acquire_takes_over_a_free_row(config: SnowflakeConfig) -> None:
    sql = POSTGRES.statements(TABLE)

    def respond(text: str, params: tuple[object, ...]) -> Result:
        if text == sql.select_slots:
            return Result(rows=[(0, 0), (1, 1)])
        if text == sql.read_last_ts:
            return Result(rows=[(1_700_000_000_123,)])
        return Result(rowcount=1)

    db = RecordingDB(responder=respond)
    lease = provider(db, owner="me", create_table=False).acquire(config)

    assert lease.last_timestamp_ms == 1_700_000_000_123
    assert db.statements() == [
        (BEGIN, ()),
        (sql.select_slots, ("default", 8)),
        (BEGIN, ()),
        (sql.take_over, ("me", 30.0, "default", 1)),
        (sql.read_last_ts, ("default", 1, "me")),
    ]


def test_insert_conflict_tries_next_slot(config: SnowflakeConfig) -> None:
    sql = POSTGRES.statements(TABLE)

    def respond(text: str, params: tuple[object, ...]) -> Result:
        if text == sql.select_slots:
            return Result(rows=[])
        if text == sql.insert:
            # ON CONFLICT DO NOTHING reports 0 rows for slot 0.
            return Result(rowcount=0 if params[1] == 0 else 1)
        return Result()

    db = RecordingDB(responder=respond)
    lease = provider(db, owner="me", create_table=False).acquire(config)
    inserts = [p for s, p in db.statements() if s == sql.insert]
    assert inserts == [("default", 0, "me", 30.0), ("default", 1, "me", 30.0)]
    assert slot_of(lease) == 1


def slot_of(lease: Lease) -> int:
    return lease.token.slot  # type: ignore[attr-defined, no-any-return]


def test_renew_and_release_parameter_order(config: SnowflakeConfig) -> None:
    db = RecordingDB()
    p = provider(db, owner="me", ttl_s=7.0, create_table=False)
    lease = p.acquire(config)
    db.clear()
    sql = POSTGRES.statements(TABLE)

    p.renew(lease, 1_000)
    p.release(lease, 2_000)
    assert db.statements() == [
        (BEGIN, ()),
        (sql.renew, (7.0, 1_000, 1_000, "default", 0, "me")),
        (BEGIN, ()),
        (sql.release, (2_000, 2_000, "default", 0, "me")),
    ]


def test_renew_of_lost_row_raises(config: SnowflakeConfig) -> None:
    sql = POSTGRES.statements(TABLE)
    lost = False

    def respond(text: str, params: tuple[object, ...]) -> Result:
        return Result(rowcount=0 if lost and text == sql.renew else 1)

    db = RecordingDB(responder=respond)
    p = provider(db, create_table=False)
    lease = p.acquire(config)
    lost = True
    with pytest.raises(LeaseLostError):
        p.renew(lease, 1)


def test_driver_error_rolls_back_and_raises_provider_error(
    config: SnowflakeConfig,
) -> None:
    db = RecordingDB(fail_on="SELECT slot", error=RuntimeError("boom"))
    with pytest.raises(ProviderError, match="postgres: boom"):
        provider(db, create_table=False).acquire(config)
    assert db.events()[-2:] == ["rollback", "close"]
    assert "commit" not in db.events()


def test_values_are_bound_never_interpolated(config: SnowflakeConfig) -> None:
    db = RecordingDB()
    p = provider(db, namespace=HOSTILE_NS, owner=HOSTILE_OWNER, ttl_s=3.25)
    lease = p.acquire(config)
    p.renew(lease, 1_234_567)
    p.release(lease, 7_654_321)

    executed = db.executed()
    assert executed
    for e in executed:
        assert placeholders(e.sql) == len(e.params), e.sql
        assert_clean(e.sql)
        for value in (HOSTILE_NS, HOSTILE_OWNER, "3.25", "1234567", "7654321"):
            assert value not in e.sql
        # The only identifier interpolated is the validated table name.
        if e.sql != BEGIN:
            assert TABLE in e.sql
    assert any(HOSTILE_NS in e.params for e in executed)
    assert any(HOSTILE_OWNER in e.params for e in executed)


def test_select_slots_bound_fits_the_integer_slot_column() -> None:
    # bits96 with target="combined" has 2**32 slots; the bound of
    # ``slot < %s`` must fit the INTEGER column or the driver rejects it.
    cfg = bits96()
    assert slot_capacity(cfg, "combined") == 2**32
    db = RecordingDB()
    provider(db, owner="me", create_table=False).acquire(cfg)
    selects = [e.params for e in db.executed() if e.sql.startswith("SELECT slot")]
    assert selects == [("default", _SLOT_LIMIT)]
    assert _SLOT_LIMIT == 2**31 - 1


# -- PostgresProvider factory ---------------------------------------------------


@pytest.fixture
def fake_psycopg(monkeypatch: pytest.MonkeyPatch) -> tuple[RecordingDB, list[object]]:
    db = RecordingDB()
    calls: list[object] = []

    def connect(conninfo: str, **kw: object) -> object:
        calls.append((conninfo, kw))
        return db.connect()

    module = types.ModuleType("psycopg")
    module.connect = connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", module)
    return db, calls


def test_factory_connects_with_autocommit(
    fake_psycopg: tuple[RecordingDB, list[object]], config: SnowflakeConfig
) -> None:
    db, calls = fake_psycopg
    clock = FakeClock()
    p = PostgresProvider(
        "postgresql://u:p@h/db",
        table="leases",
        namespace="ns",
        ttl_s=5.0,
        target="worker",
        owner="me",
        clock=clock,
    )
    assert isinstance(p, SqlLeaseProvider)
    assert p.dialect is POSTGRES
    assert (p.table, p.namespace, p.ttl_s, p.target, p.owner) == (
        "leases",
        "ns",
        5.0,
        "worker",
        "me",
    )
    assert calls == []  # connects lazily
    lease = p.acquire(config)
    assert lease.expires_at == clock.monotonic() + 5.0
    expected = (
        "postgresql://u:p@h/db",
        # ttl_s=5: connect ceil(5/6)=1 s, statement 5/3 s = 1667 ms.
        {
            "autocommit": True,
            "connect_timeout": 1,
            "options": "-c statement_timeout=1667",
        },
    )
    assert calls
    assert all(c == expected for c in calls)
    assert db.events().count("connect") == len(calls)


def test_factory_rejects_bad_table(
    fake_psycopg: tuple[RecordingDB, list[object]],
) -> None:
    with pytest.raises(ConfigError):
        PostgresProvider("dbname=x", table="t; DROP TABLE t")


def test_factory_without_psycopg_raises_missing_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[postgres\]") as info:
        PostgresProvider("dbname=x")
    assert info.value.extra == "postgres"
    assert info.value.package == "psycopg"


def test_module_imports_without_psycopg(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    monkeypatch.delitem(sys.modules, "snowflakekit.providers.postgres")
    import snowflakekit.providers.postgres as mod

    assert mod.POSTGRES.name == "postgres"


# -- integration ----------------------------------------------------------------

POSTGRES_URL = os.environ.get("SNOWFLAKEKIT_TEST_POSTGRES_URL")
needs_postgres = pytest.mark.skipif(
    not POSTGRES_URL, reason="SNOWFLAKEKIT_TEST_POSTGRES_URL is not set"
)


@pytest.fixture
def pg_table() -> Iterator[str]:
    """A fresh table name; the table is dropped afterwards."""
    assert POSTGRES_URL
    import psycopg

    name = f"sfk_test_{uuid.uuid4().hex[:12]}"
    yield name
    with psycopg.connect(POSTGRES_URL, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {name}")


def pg_force_expire(table: str) -> Callable[[Lease], None]:
    def expire(lease: Lease) -> None:
        import psycopg

        assert POSTGRES_URL
        token = lease.token
        with psycopg.connect(POSTGRES_URL, autocommit=True) as conn:
            conn.execute(
                f"UPDATE {table} SET expires_at = now() - interval '1 hour' "
                "WHERE namespace = %s AND slot = %s",
                (token.namespace, token.slot),  # type: ignore[attr-defined]
            )

    return expire


@pytest.mark.integration
@needs_postgres
@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_integration_conformance(
    pg_table: str, config: SnowflakeConfig, target: SlotTarget
) -> None:
    assert POSTGRES_URL
    provider_conformance(
        lambda: PostgresProvider(POSTGRES_URL, table=pg_table, target=target),
        config=config,
        force_expire=pg_force_expire(pg_table),
        capacity=slot_capacity(config, target),
    )


@pytest.mark.integration
@needs_postgres
def test_integration_sixteen_threads_get_distinct_slots(pg_table: str) -> None:
    assert POSTGRES_URL
    url = POSTGRES_URL
    config = SnowflakeConfig()
    start = threading.Barrier(16)
    leases: list[Lease] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        # Each thread has its own provider and so its own connections.
        p = PostgresProvider(url, table=pg_table)
        try:
            start.wait()
            lease = p.acquire(config)
        except BaseException as exc:
            with lock:
                errors.append(exc)
            return
        with lock:
            leases.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert not errors, errors
    assert len(leases) == 16
    assert len({(le.node_id, le.worker_id) for le in leases}) == 16
    assert sorted(slot_of(le) for le in leases) == list(range(16))
    for le in leases:
        PostgresProvider(url, table=pg_table).release(le, 1)


@pytest.mark.integration
@needs_postgres
def test_integration_release_keeps_max_last_ts(
    pg_table: str, config: SnowflakeConfig
) -> None:
    assert POSTGRES_URL
    p = PostgresProvider(POSTGRES_URL, table=pg_table, target="worker", owner="a")
    lease = p.acquire(config)
    p.renew(lease, 1_800_000_000_000)
    p.release(lease, 1_700_000_000_000)
    again = PostgresProvider(POSTGRES_URL, table=pg_table, target="worker").acquire(
        config
    )
    assert slot_of(again) == slot_of(lease)
    assert again.last_timestamp_ms == 1_800_000_000_000
    with pytest.raises(LeaseLostError):
        p.renew(lease, 1)


@pytest.mark.integration
@needs_postgres
def test_integration_bits32_max_id_fits_integer_column(pg_table: str) -> None:
    """The largest bits32 ID is accepted by a Postgres INTEGER column."""
    assert POSTGRES_URL
    import psycopg

    from snowflakekit.presets import bits32

    epoch_ms = 1_700_000_000_000
    cfg = bits32(epoch_ms=epoch_ms)
    biggest = cfg.compose(
        timestamp_ms=epoch_ms + ((1 << cfg.time_bits) - 1) * cfg.time_unit_ms,
        worker_id=cfg.max_worker_id,
        sequence=cfg.ids_per_unit - 1,
    )
    with psycopg.connect(POSTGRES_URL, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {pg_table} (id INTEGER PRIMARY KEY)")
        conn.execute(f"INSERT INTO {pg_table} VALUES (%s)", (biggest,))
        row = conn.execute(f"SELECT id FROM {pg_table}").fetchone()
    assert row == (2**31 - 1,)


def test_factory_timeout_defaults_scale_with_ttl(
    fake_psycopg: tuple[RecordingDB, list[object]], config: SnowflakeConfig
) -> None:
    _, calls = fake_psycopg
    PostgresProvider("postgresql://h/db", ttl_s=60.0).acquire(config)
    _, kw = calls[0]  # type: ignore[misc]
    assert kw["connect_timeout"] == 10
    assert kw["options"] == "-c statement_timeout=20000"


def test_factory_explicit_timeouts_and_opt_out(
    fake_psycopg: tuple[RecordingDB, list[object]], config: SnowflakeConfig
) -> None:
    _, calls = fake_psycopg
    PostgresProvider(
        "postgresql://h/db", connect_timeout=3, statement_timeout_s=0.5
    ).acquire(config)
    PostgresProvider(
        "postgresql://h/db", connect_timeout=0, statement_timeout_s=0
    ).acquire(config)
    assert calls[0][1] == {  # type: ignore[index]
        "autocommit": True,
        "connect_timeout": 3,
        "options": "-c statement_timeout=500",
    }
    assert calls[-1][1] == {"autocommit": True}  # type: ignore[index]


@pytest.mark.parametrize("name", ["connect_timeout", "statement_timeout_s"])
def test_factory_rejects_negative_timeout(
    fake_psycopg: tuple[RecordingDB, list[object]], name: str
) -> None:
    with pytest.raises(ConfigError):
        PostgresProvider("postgresql://h/db", **{name: -1})  # type: ignore[arg-type]
