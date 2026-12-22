"""SqlLeaseProvider with the SQLite dialect (S2.08)."""

from __future__ import annotations

import os
import socket
import sqlite3
import threading
import time
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from unittest import mock

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    ConfigError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease, SlotTarget, slot_capacity
from snowflakekit.providers.sql import (
    SQLITE,
    DBAPIConnection,
    SlotRow,
    SqlDialect,
    SqlLeaseProvider,
    _random_start,
)
from snowflakekit.testing import FakeClock, provider_conformance

TABLE = "snowflakekit_workers"
PAST = "2000-01-01 00:00:00.000"


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return tmp_path / "leases.sqlite3"


def connector(path: Path) -> Callable[[], DBAPIConnection]:
    return lambda: sqlite3.connect(path, isolation_level=None)


def rows(path: Path) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute(
            f"SELECT namespace, slot, owner, last_ts FROM {TABLE} ORDER BY slot"
        ).fetchall()


def force_expire(path: Path) -> Callable[[Lease], None]:
    def expire(lease: Lease) -> None:
        token = lease.token
        conn = sqlite3.connect(path, isolation_level=None)
        try:
            conn.execute(
                f"UPDATE {TABLE} SET expires_at = ? WHERE namespace = ? AND slot = ?",
                (PAST, token.namespace, token.slot),  # type: ignore[attr-defined]
            )
        finally:
            conn.close()

    return expire


@pytest.fixture
def small_config() -> SnowflakeConfig:
    return SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)


# -- conformance ---------------------------------------------------------------


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_conformance(
    db: Path, small_config: SnowflakeConfig, fake_clock: FakeClock, target: SlotTarget
) -> None:
    provider_conformance(
        lambda: SqlLeaseProvider(
            connector(db), ttl_s=30.0, target=target, clock=fake_clock
        ),
        config=small_config,
        force_expire=force_expire(db),
        capacity=slot_capacity(small_config, target),
        clock=fake_clock,
    )


def test_conformance_real_clock_legacy_transactions(
    db: Path, small_config: SnowflakeConfig
) -> None:
    # sqlite3's default (legacy) transaction mode works too.
    provider_conformance(
        lambda: SqlLeaseProvider(lambda: sqlite3.connect(db), target="worker"),
        config=small_config,
        force_expire=force_expire(db),
        capacity=4,
    )


# -- concurrency ---------------------------------------------------------------


def test_eight_threads_get_distinct_slots(db: Path) -> None:
    config = SnowflakeConfig()
    start = threading.Barrier(8)
    leases: list[Lease] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        provider = SqlLeaseProvider(connector(db))
        try:
            start.wait()
            lease = provider.acquire(config)
        except BaseException as exc:
            with lock:
                errors.append(exc)
            return
        with lock:
            leases.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    pairs = {(lease.node_id, lease.worker_id) for lease in leases}
    assert len(pairs) == 8
    assert len({r[1] for r in rows(db)}) == 8


def test_threads_compete_for_fewer_slots(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=2)  # 4 slots, 8 acquirers
    start = threading.Barrier(8)
    won: list[Lease] = []
    full = 0
    lock = threading.Lock()

    def worker() -> None:
        nonlocal full
        provider = SqlLeaseProvider(connector(db), target="worker")
        start.wait()
        try:
            lease = provider.acquire(config)
        except NoWorkerIdAvailableError:
            with lock:
                full += 1
            return
        with lock:
            won.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(lease.worker_id for lease in won) == [0, 1, 2, 3]
    assert full == 4


def test_one_provider_shared_across_threads(db: Path) -> None:
    # A connection per operation: no sqlite3 same-thread errors.
    config = SnowflakeConfig()
    provider = SqlLeaseProvider(connector(db))
    lease = provider.acquire(config)
    result: list[Lease] = []
    t = threading.Thread(target=lambda: result.append(provider.renew(lease, 5)))
    t.start()
    t.join()
    assert result and result[0].worker_id == lease.worker_id


# -- table name validation -----------------------------------------------------


@pytest.mark.parametrize(
    "table",
    [
        "workers; DROP TABLE snowflakekit_workers; --",
        "workers--",
        'workers"',
        "work ers",
        "1workers",
        "",
        "a" * 64,
        "schema.workers",
        "workers\n",
    ],
)
def test_table_name_injection_rejected(db: Path, table: str) -> None:
    with pytest.raises(ConfigError, match="table name") as info:
        SqlLeaseProvider(connector(db), table=table)
    assert info.value.field == "table"
    assert not db.exists()


def test_valid_table_name(db: Path) -> None:
    name = "_A" + "b" * 61
    provider = SqlLeaseProvider(connector(db), table=name)
    provider.acquire(SnowflakeConfig())
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone() == (1,)


# -- lease semantics -----------------------------------------------------------


def test_db_clock_decides_expiry(db: Path, fake_clock: FakeClock) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=1)
    a = SqlLeaseProvider(connector(db), ttl_s=30.0, target="worker", clock=fake_clock)
    b = SqlLeaseProvider(connector(db), ttl_s=30.0, target="worker", clock=fake_clock)
    a.acquire(config)
    a.acquire(config)
    fake_clock.advance(10_000_000)  # the local clock does not expire rows
    with pytest.raises(NoWorkerIdAvailableError):
        b.acquire(config)


def test_local_deadline_from_clock_before_request(
    db: Path, fake_clock: FakeClock
) -> None:
    provider = SqlLeaseProvider(connector(db), ttl_s=12.0, clock=fake_clock)
    now = fake_clock.monotonic()
    lease = provider.acquire(SnowflakeConfig())
    assert lease.expires_at == now + 12.0
    assert lease.ttl_s == 12.0
    fake_clock.advance(5_000)
    renewed = provider.renew(lease, 1)
    assert renewed.expires_at == now + 17.0


@pytest.mark.slow
def test_real_ttl_expiry_allows_takeover(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)  # one slot
    a = SqlLeaseProvider(connector(db), ttl_s=1.0, target="worker")
    b = SqlLeaseProvider(connector(db), ttl_s=1.0, target="worker")
    old = a.acquire(config)
    a.renew(old, 1_000)
    with pytest.raises(NoWorkerIdAvailableError):
        b.acquire(config)
    # Poll until the real TTL expires instead of assuming a fixed sleep
    # is long enough on a slow or loaded runner.
    deadline = time.monotonic() + 10.0
    while True:
        try:
            new = b.acquire(config)
            break
        except NoWorkerIdAvailableError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)
    assert new.last_timestamp_ms == 1_000
    with pytest.raises(LeaseLostError):
        a.renew(old, 2_000)


def test_last_ts_is_max_and_survives_release(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    provider = SqlLeaseProvider(connector(db), target="worker")
    lease = provider.acquire(config)
    assert lease.last_timestamp_ms is None
    provider.renew(lease, 500)
    provider.renew(lease, 300)
    assert rows(db)[0][3] == 500
    provider.release(lease, 400)
    assert rows(db)[0][2] is None
    again = provider.acquire(config)
    assert again.last_timestamp_ms == 500


def test_renew_after_release_is_lost_and_release_idempotent(db: Path) -> None:
    provider = SqlLeaseProvider(connector(db))
    lease = provider.acquire(SnowflakeConfig())
    provider.release(lease, 1)
    provider.release(lease, 1)
    with pytest.raises(LeaseLostError):
        provider.renew(lease, 2)


def test_lowest_slot_first_and_reuse(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=3)
    provider = SqlLeaseProvider(connector(db), target="worker")
    leases = [provider.acquire(config) for _ in range(3)]
    assert [lease.worker_id for lease in leases] == [0, 1, 2]
    provider.release(leases[1], 7)
    again = provider.acquire(config)
    assert again.worker_id == 1
    assert again.last_timestamp_ms == 7


def test_walk_starts_at_a_random_slot_and_wraps(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=3)  # 8 slots
    provider = SqlLeaseProvider(connector(db), target="worker")
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=5):
        # No rows: the missing slots are walked from the start.
        assert provider.acquire(config).worker_id == 5
        assert provider.acquire(config).worker_id == 6
        assert provider.acquire(config).worker_id == 7
        assert provider.acquire(config).worker_id == 0  # wrapped
    taken = [provider.acquire(config) for _ in range(4)]
    assert sorted(lease.worker_id for lease in taken) == [1, 2, 3, 4]
    for lease in taken:
        if lease.worker_id in (1, 3):
            provider.release(lease, 1)
    with mock.patch("snowflakekit.providers.sql._random_start", return_value=2):
        # Free rows first, from the start: 3 before 1.
        assert provider.acquire(config).worker_id == 3
        assert provider.acquire(config).worker_id == 1


def test_random_start_spreads_concurrent_acquirers(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=6)
    with mock.patch("snowflakekit.providers.sql._random_start", new=_random_start):
        provider = SqlLeaseProvider(connector(db), target="worker")
        first = {provider.acquire(config).worker_id for _ in range(8)}
    assert len(first) == 8
    assert first != set(range(8))  # not the lowest slots (p = 1 / C(64, 8))


def test_renew_lost_message_has_no_owner_token(db: Path) -> None:
    provider = SqlLeaseProvider(connector(db), owner="host-a:1234:secret")
    lease = provider.acquire(SnowflakeConfig())
    provider.release(lease, 1)
    with pytest.raises(LeaseLostError) as info:
        provider.renew(lease, 2)
    assert "host-a" not in str(info.value)
    assert "secret" not in str(info.value)


def test_slots_lists_rows_and_reset_deletes_only_free_ones(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=2)
    provider = SqlLeaseProvider(connector(db), target="worker", owner="me")
    a = provider.acquire(config)
    b = provider.acquire(config)
    provider.release(b, 9_000)
    listed = provider.slots()
    assert [(r.slot, r.owner, r.last_ts, r.held) for r in listed] == [
        (0, "me", None, True),
        (1, None, 9_000, False),
    ]
    assert all(isinstance(r, SlotRow) and r.expires_at for r in listed)
    assert provider.reset_slot(0) is False  # held
    assert provider.reset_slot(1) is True
    assert provider.reset_slot(1) is False  # gone
    assert [r.slot for r in provider.slots()] == [0]
    again = provider.acquire(config)
    assert again.worker_id == 1 and again.last_timestamp_ms is None
    provider.release(a, 1)


def test_namespaces_are_independent(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = SqlLeaseProvider(connector(db), namespace="a", target="worker")
    b = SqlLeaseProvider(connector(db), namespace="b", target="worker")
    assert a.acquire(config).worker_id == 0
    assert b.acquire(config).worker_id == 0
    with pytest.raises(NoWorkerIdAvailableError):
        a.acquire(config)


def test_rows_beyond_capacity_are_ignored(db: Path) -> None:
    wide = SnowflakeConfig(node_bits=0, worker_bits=3)
    narrow = SnowflakeConfig(node_bits=0, worker_bits=1)
    provider = SqlLeaseProvider(connector(db), target="worker")
    for _ in range(4):
        provider.acquire(wide)
    with pytest.raises(NoWorkerIdAvailableError, match="all 2 slots"):
        provider.acquire(narrow)


def test_owner_tokens(db: Path) -> None:
    config = SnowflakeConfig()
    SqlLeaseProvider(connector(db)).acquire(config)
    SqlLeaseProvider(connector(db), owner="me").acquire(config)
    owners = [r[2] for r in rows(db)]
    host, pid, uid = str(owners[0]).split(":")
    assert host == socket.gethostname()[:64]
    assert pid == str(os.getpid())
    assert len(uid) == 36
    assert owners[1] == "me"


def test_foreign_lease_token_rejected(db: Path) -> None:
    provider = SqlLeaseProvider(connector(db))
    with pytest.raises(TypeError):
        provider.renew(Lease(node_id=0, worker_id=0), 1)
    with pytest.raises(TypeError):
        provider.release(Lease(node_id=0, worker_id=0), 1)


# -- errors --------------------------------------------------------------------


def test_connect_failure_is_provider_error() -> None:
    def broken() -> DBAPIConnection:
        raise sqlite3.OperationalError("unable to open database file")

    provider = SqlLeaseProvider(broken)
    with pytest.raises(ProviderError, match="connect failed") as info:
        provider.acquire(SnowflakeConfig())
    assert isinstance(info.value.__cause__, sqlite3.OperationalError)


def test_missing_table_without_create_is_provider_error(db: Path) -> None:
    provider = SqlLeaseProvider(connector(db), create_table=False)
    with pytest.raises(ProviderError, match="no such table") as info:
        provider.acquire(SnowflakeConfig())
    assert isinstance(info.value.__cause__, sqlite3.OperationalError)


def test_failed_operation_rolls_back_and_closes(db: Path) -> None:
    closed: list[bool] = []

    class Conn:
        def __init__(self) -> None:
            self.inner = sqlite3.connect(db, isolation_level=None)

        def cursor(self) -> object:
            return self.inner.cursor()

        def commit(self) -> None:
            raise sqlite3.OperationalError("disk I/O error")

        def rollback(self) -> None:
            self.inner.rollback()

        def close(self) -> None:
            closed.append(True)
            self.inner.close()

    provider = SqlLeaseProvider(Conn, create_table=False)
    SqlLeaseProvider(connector(db)).acquire(SnowflakeConfig(node_bits=0))
    with pytest.raises(ProviderError, match="disk I/O error"):
        provider.acquire(SnowflakeConfig())
    assert closed
    assert len(rows(db)) == 1


# -- construction and dialect --------------------------------------------------


@pytest.mark.parametrize("ttl", [0, -1.0, float("nan"), float("inf"), True])
def test_bad_ttl(db: Path, ttl: float) -> None:
    with pytest.raises(ConfigError) as info:
        SqlLeaseProvider(connector(db), ttl_s=ttl)
    assert info.value.field == "ttl_s"


def test_bad_target_and_owner(db: Path) -> None:
    with pytest.raises(ConfigError):
        SqlLeaseProvider(connector(db), target="pod")  # type: ignore[arg-type]
    with pytest.raises(ConfigError):
        SqlLeaseProvider(connector(db), owner="")


def test_statements_are_parameterized() -> None:
    sql = SQLITE.statements("t")
    assert sql.take_over.count("?") == 4
    assert sql.insert.count("?") == 4
    assert sql.renew.count("?") == 6
    assert sql.release.count("?") == 5
    assert sql.select_slots.count("?") == 2
    assert sql.read_last_ts.count("?") == 3
    assert "?" not in sql.create_table
    assert sql.insert.startswith("INSERT OR IGNORE INTO t ")


def test_format_paramstyle_and_defaults() -> None:
    dialect = SqlDialect(name="generic", paramstyle="format")
    sql = dialect.statements("t")
    assert "?" not in sql.renew
    assert sql.renew.count("%s") == 6
    assert sql.insert.endswith("ON CONFLICT DO NOTHING")
    assert "expires_at TIMESTAMP" in sql.create_table


def test_bad_dialects() -> None:
    with pytest.raises(ConfigError, match="paramstyle"):
        SqlDialect(name="x", paramstyle="named").statements("t")
    with pytest.raises(ConfigError, match="expires"):
        SqlDialect(name="x", paramstyle="qmark", expires="now()").statements("t")


def test_repr(db: Path) -> None:
    assert "sqlite" in repr(SqlLeaseProvider(connector(db)))


def test_reset_slot_with_min_last_ts_is_atomic(db: Path) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=2)
    provider = SqlLeaseProvider(connector(db), target="worker")
    a, b = provider.acquire(config), provider.acquire(config)
    provider.release(a, 1_000)
    provider.release(b, 5_000)
    assert provider.reset_slot(0, min_last_ts=1_000) is False  # not above
    assert provider.reset_slot(1, min_last_ts=1_000) is True
    assert provider.reset_slot(0, min_last_ts=999) is True
    c = provider.acquire(config)  # never used; released with last_ts 0
    provider.release(c, 0)
    assert provider.reset_slot(c.worker_id, min_last_ts=0) is False


def test_random_start_ignores_random_seed() -> None:
    import random

    starts = set()
    for _ in range(20):
        random.seed(42)  # an app reseeding in every worker
        starts.add(_random_start(2**20))
    assert len(starts) > 1
