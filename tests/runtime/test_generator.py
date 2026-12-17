"""Unit tests for SnowflakeGenerator (FakeClock; no real sleeping)."""

from __future__ import annotations

import asyncio
import itertools
import threading
import time
import warnings
from collections.abc import Callable, Iterator

import pytest

import snowflakekit.runtime.generator as gen_mod
from snowflakekit import (
    DEFAULT_EPOCH_MS,
    ClockMovedBackwardsError,
    ConfigError,
    EpochInFutureError,
    ForkedGeneratorError,
    GeneratorStats,
    SnowflakeConfig,
    SnowflakeGenerator,
    TimeExhaustedError,
    presets,
)
from snowflakekit.errors import LeaseLostError
from snowflakekit.providers.base import Lease
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.testing import FakeClock, MemoryRegistry

# These tests exercise the generator, not worker-ID policy.
pytestmark = pytest.mark.filterwarnings(
    "ignore:no worker ID was set:snowflakekit.errors.InsecureWorkerIdWarning"
)

T0 = 1_767_225_600_000  # FakeClock default, 2026-01-01 UTC
REAL_NOW_MS = time.time_ns() // 1_000_000


def small_seq(**kwargs: object) -> SnowflakeConfig:
    """Default layout with a 2-bit sequence (4 IDs per ms)."""
    params: dict[str, object] = {"time_bits": 51, "sequence_bits": 2}
    params.update(kwargs)
    return SnowflakeConfig(**params)  # type: ignore[arg-type]


def assert_increasing(ids: list[int]) -> None:
    assert all(a < b for a, b in itertools.pairwise(ids))


# -- basics -------------------------------------------------------------------


def test_default_generator_works() -> None:
    gen = SnowflakeGenerator()
    first = gen.next_id()
    assert first > 0
    assert first < 2**63
    info = gen.parse(first)
    assert info.node_id == 0
    assert info.worker_id == 0
    assert abs(info.timestamp_ms - time.time_ns() // 1_000_000) < 5_000
    assert gen.config == SnowflakeConfig()
    assert isinstance(gen._clock, SystemClock)


def test_config_clock_monotonic_is_used() -> None:
    gen = SnowflakeGenerator(SnowflakeConfig(clock="monotonic"))
    assert type(gen._clock).__name__ == "MonotonicClock"
    assert gen.next_id() > 0


def test_ids_strictly_increasing(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    ids = []
    for i in range(5_000):
        ids.append(gen.next_id())
        if i % 7 == 0:
            fake_clock.advance(1)
    assert_increasing(ids)
    assert len(set(ids)) == len(ids)


def test_parse_round_trip(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(node_id=3, worker_id=17)
    gen = SnowflakeGenerator(cfg, clock=fake_clock)
    first, second = gen.next_id(), gen.next_id()
    info = gen.parse(second)
    assert (info.node_id, info.worker_id, info.sequence) == (3, 17, 1)
    assert info.timestamp_ms == T0
    assert gen.parse(first).sequence == 0
    assert gen.node_id == 3
    assert gen.worker_id == 17


def test_worker_ids_int_and_tuple(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(node_id=2)
    by_int = SnowflakeGenerator(cfg, worker_ids=9, clock=fake_clock)
    info = by_int.parse(by_int.next_id())
    assert (info.node_id, info.worker_id) == (2, 9)
    by_tuple = SnowflakeGenerator(cfg, worker_ids=(4, 5), clock=fake_clock)
    info = by_tuple.parse(by_tuple.next_id())
    assert (info.node_id, info.worker_id) == (4, 5)
    by_fn = SnowflakeGenerator(cfg, worker_ids=lambda: (1, 30), clock=fake_clock)
    assert (by_fn.node_id, by_fn.worker_id) == (1, 30)


@pytest.mark.parametrize("worker_ids", [32, (0, -1), (32, 0)])
def test_out_of_range_static_ids_rejected(worker_ids: int | tuple[int, int]) -> None:
    with pytest.raises(ConfigError):
        SnowflakeGenerator(worker_ids=worker_ids)


def test_non_default_order_packs_correctly(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(order=("time", "sequence", "worker", "node"))
    gen = SnowflakeGenerator(cfg, worker_ids=(7, 21), clock=fake_clock)
    ids = [gen.next_id() for _ in range(3)]
    for seq, snowflake_id in enumerate(ids):
        info = gen.parse(snowflake_id)
        assert (info.node_id, info.worker_id, info.sequence) == (7, 21, seq)
    assert_increasing(ids)


# -- sequence exhaustion, overflow, epoch -------------------------------------


def test_sequence_exhaustion_sleeps_then_continues(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), clock=fake_clock)
    ids = [gen.next_id() for _ in range(10)]
    assert_increasing(ids)
    assert fake_clock.sleeps  # waited for the next unit at least twice
    assert len(fake_clock.sleeps) == 2
    infos = [gen.parse(i) for i in ids]
    assert [i.sequence for i in infos] == [0, 1, 2, 3, 0, 1, 2, 3, 0, 1]
    assert infos[4].timestamp_ms == T0 + 1
    assert gen.stats().sequence_waits == 2


def test_time_bits_exhausted(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig()
    gen = SnowflakeGenerator(cfg, clock=fake_clock)
    fake_clock.set_ms(cfg.epoch_ms + (1 << 41))
    with pytest.raises(TimeExhaustedError, match="Time bits exhausted"):
        gen.next_id()
    with pytest.raises(TimeExhaustedError, match="Time bits exhausted"):
        gen.next_ids(3)


def test_expired_layout_raises_on_next_id() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cfg = SnowflakeConfig(epoch_ms=0, time_bits=30)  # ran out in 1970
    gen = SnowflakeGenerator(cfg)
    with pytest.raises(TimeExhaustedError, match="Time bits exhausted"):
        gen.next_id()


def test_epoch_in_future(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    fake_clock.set_ms(DEFAULT_EPOCH_MS - 1)
    with pytest.raises(EpochInFutureError, match="before the configured epoch"):
        gen.next_id()
    with pytest.raises(EpochInFutureError, match="before the configured epoch"):
        gen.next_ids(2)


def test_failed_call_leaves_generator_usable(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    fake_clock.set_ms(DEFAULT_EPOCH_MS - 1)
    with pytest.raises(EpochInFutureError):
        gen.next_id()
    assert not gen._lock.locked()
    fake_clock.set_ms(T0)
    first = gen.next_id()
    assert gen.next_id() > first
    assert gen.stats().ids_generated == 2


# -- clock policies and on_clock_skew -----------------------------------------


def test_backwards_wait_policy_sleeps_and_reports(fake_clock: FakeClock) -> None:
    seen: list[int] = []
    gen = SnowflakeGenerator(clock=fake_clock, on_clock_skew=seen.append)
    first = gen.next_id()
    fake_clock.set_ms(T0 - 5)
    second = gen.next_id()
    assert second > first
    assert seen == [5]
    assert fake_clock.sleeps == [0.005]
    assert gen.stats().clock_backwards_events == 1


def test_backwards_beyond_limit_raises_and_recovers(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    first = gen.next_id()
    fake_clock.set_ms(T0 - 50)
    with pytest.raises(ClockMovedBackwardsError):
        gen.next_id()
    assert not gen._lock.locked()
    fake_clock.set_ms(T0 + 1)
    assert gen.next_id() > first


def test_raise_policy(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(SnowflakeConfig(clock_backwards="raise"), clock=fake_clock)
    gen.next_id()
    fake_clock.set_ms(T0 - 1)
    with pytest.raises(ClockMovedBackwardsError):
        gen.next_id()


def test_logical_policy_reports_skew_without_sleeping(fake_clock: FakeClock) -> None:
    seen: list[int] = []
    gen = SnowflakeGenerator(
        SnowflakeConfig(clock_backwards="logical"),
        clock=fake_clock,
        on_clock_skew=seen.append,
    )
    first = gen.next_id()
    fake_clock.set_ms(T0 - 3)
    second = gen.next_id()
    assert second > first
    assert seen == [3]
    assert fake_clock.sleeps == []
    assert gen.stats().clock_backwards_events == 1


def test_logical_policy_batch_reports_skew(fake_clock: FakeClock) -> None:
    seen: list[int] = []
    gen = SnowflakeGenerator(
        SnowflakeConfig(clock_backwards="logical"),
        clock=fake_clock,
        on_clock_skew=seen.append,
    )
    first = gen.next_id()
    fake_clock.set_ms(T0 - 4)
    ids = gen.next_ids(5)
    assert ids[0] > first
    assert_increasing(ids)
    assert seen == [4]


def test_skew_callback_errors_propagate(fake_clock: FakeClock) -> None:
    def boom(behind_ms: int) -> None:
        raise RuntimeError(f"skew {behind_ms}")

    gen = SnowflakeGenerator(clock=fake_clock, on_clock_skew=boom)
    first = gen.next_id()
    fake_clock.set_ms(T0 - 2)
    with pytest.raises(RuntimeError, match="skew 2"):
        gen.next_id()
    assert not gen._lock.locked()
    fake_clock.set_ms(T0 + 1)
    assert gen.next_id() > first


# -- the lock is never held across sleep, await, callbacks --------------------


class LockCheckingClock(FakeClock):
    """FakeClock that asserts the generator lock is free while sleeping."""

    gen: SnowflakeGenerator | None = None

    def sleep(self, seconds: float) -> None:
        assert self.gen is not None
        assert not self.gen._lock.locked(), "lock held across sleep"
        super().sleep(seconds)

    async def asleep(self, seconds: float) -> None:
        assert self.gen is not None
        assert not self.gen._lock.locked(), "lock held across await"
        await super().asleep(seconds)


def test_lock_free_during_sleep_and_callback() -> None:
    clock = LockCheckingClock()

    def on_skew(_: int) -> None:
        assert not gen._lock.locked(), "lock held during callback"

    gen = SnowflakeGenerator(small_seq(), clock=clock, on_clock_skew=on_skew)
    clock.gen = gen
    gen.next_ids(20)
    for _ in range(20):
        gen.next_id()
    clock.set_ms(clock.now_ms() - 3)
    gen.next_id()
    assert len(clock.sleeps) > 5


async def test_lock_free_during_asleep() -> None:
    clock = LockCheckingClock()
    gen = SnowflakeGenerator(small_seq(), clock=clock)
    clock.gen = gen
    await gen.anext_ids(20)
    for _ in range(20):
        await gen.anext_id()
    assert len(clock.sleeps) > 5


# -- batches ------------------------------------------------------------------


def test_next_ids_validates_n() -> None:
    gen = SnowflakeGenerator()
    for bad in (0, -1):
        with pytest.raises(ValueError, match="n must be >= 1"):
            gen.next_ids(bad)


async def test_anext_ids_validates_n() -> None:
    with pytest.raises(ValueError, match="n must be >= 1"):
        await SnowflakeGenerator().anext_ids(0)


def test_next_ids_crosses_units(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), clock=fake_clock)
    ids = gen.next_ids(10)
    assert len(ids) == 10
    assert_increasing(ids)
    assert len(fake_clock.sleeps) == 2
    more = [gen.next_id(), *gen.next_ids(3)]
    assert_increasing(ids + more)
    assert gen.stats().ids_generated == 14


def test_next_ids_one_lock_per_run(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    calls = 0
    real = fake_clock.now_ms

    def counting() -> int:
        nonlocal calls
        calls += 1
        return real()

    fake_clock.now_ms = counting  # type: ignore[method-assign]
    ids = gen.next_ids(4096)  # exactly one unit of a 12-bit sequence
    assert len(ids) == 4096
    assert calls == 1


def test_is_async_reflects_provider() -> None:
    class AsyncProv:
        async def acquire(self, config: object) -> Lease: ...

        async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease: ...

        async def release(self, lease: Lease, last_timestamp_ms: int) -> None: ...

    assert SnowflakeGenerator(worker_ids=1).is_async is False
    assert SnowflakeGenerator(worker_ids=AsyncProv()).is_async is True


async def test_async_paths(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), clock=fake_clock)
    single = [await gen.anext_id() for _ in range(6)]
    batch = await gen.anext_ids(9)
    assert_increasing(single + batch)
    assert fake_clock.sleeps


# -- stats --------------------------------------------------------------------


def test_stats_counters(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), clock=fake_clock)
    assert gen.stats() == GeneratorStats(lease_acquisitions=1)
    gen.next_ids(6)  # one sequence wait
    fake_clock.set_ms(fake_clock.now_ms() - 2)
    gen.next_id()  # one backwards wait
    stats = gen.stats()
    assert stats.ids_generated == 7
    assert stats.sequence_waits == 1
    assert stats.clock_backwards_events == 1
    assert stats.lease_acquisitions == 1
    assert stats.lease_renew_failures == 0


# -- lifecycle ----------------------------------------------------------------


def test_close_is_idempotent_and_blocks_ids(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    gen.next_id()
    gen.close()
    gen.close()
    with pytest.raises(RuntimeError, match="closed"):
        gen.next_id()
    with pytest.raises(RuntimeError, match="closed"):
        gen.next_ids(2)
    with pytest.raises(RuntimeError, match="closed"):
        gen.start()


async def test_aclose_blocks_async_ids(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    await gen.aclose()
    await gen.aclose()
    with pytest.raises(RuntimeError, match="closed"):
        await gen.anext_id()
    with pytest.raises(RuntimeError, match="closed"):
        await gen.anext_ids(1)
    with pytest.raises(RuntimeError, match="closed"):
        await gen.astart()


def test_context_manager(fake_clock: FakeClock) -> None:
    with SnowflakeGenerator(clock=fake_clock) as gen:
        assert gen.next_id() > 0
    with pytest.raises(RuntimeError):
        gen.next_id()


async def test_async_context_manager(fake_clock: FakeClock) -> None:
    async with SnowflakeGenerator(clock=fake_clock) as gen:
        assert await gen.anext_id() > 0
    with pytest.raises(RuntimeError):
        await gen.anext_id()


def test_registers_for_fork(monkeypatch: pytest.MonkeyPatch) -> None:
    registered: list[object] = []
    monkeypatch.setattr(gen_mod._fork, "register", registered.append)
    gen = SnowflakeGenerator()
    assert registered == [gen]


def test_static_generator_refuses_after_fork(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=3, clock=fake_clock)
    gen.next_id()
    old_lock = gen._lock
    gen._after_fork_in_child()
    assert gen._lock is not old_lock
    with pytest.raises(ForkedGeneratorError, match="new generator"):
        gen.next_id()
    with pytest.raises(ForkedGeneratorError):
        gen.next_ids(2)


async def test_static_generator_refuses_after_fork_async(
    fake_clock: FakeClock,
) -> None:
    gen = SnowflakeGenerator(clock=fake_clock)
    gen._after_fork_in_child()
    with pytest.raises(ForkedGeneratorError):
        await gen.anext_id()


def test_fork_replaces_a_held_lock(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=(1, 1), clock=fake_clock)
    gen._lock.acquire()  # a parent thread held it at fork time
    gen._after_fork_in_child()
    with pytest.raises(ForkedGeneratorError):
        gen.next_id()  # does not deadlock


# -- lease holders (fake LeaseHolder; LeaseManager is S2.03) ------------------


class FakeHolder:
    """A scriptable LeaseHolder that records calls."""

    def __init__(self, lease: Lease | None = None) -> None:
        self.lease = lease
        self.generation = 1 if lease is not None else 0
        self.next_lease: Lease | None = None
        self.calls: list[str] = []
        self.noted: list[int] = []
        self.ensure_threads: list[int] = []
        self.check_lock: Callable[[], None] = lambda: None

    def install(self, lease: Lease) -> None:
        self.lease = lease
        self.generation += 1

    def peek(self) -> Lease | None:
        return self.lease

    def ensure(self) -> Lease:
        self.check_lock()
        self.calls.append("ensure")
        self.ensure_threads.append(threading.get_ident())
        if self.lease is None:
            assert self.next_lease is not None
            self.install(self.next_lease)
        assert self.lease is not None
        return self.lease

    async def aensure(self) -> Lease:
        self.check_lock()
        self.calls.append("aensure")
        if self.lease is None:
            assert self.next_lease is not None
            self.install(self.next_lease)
        assert self.lease is not None
        return self.lease

    def note_issued(self, timestamp_ms: int) -> None:
        self.noted.append(timestamp_ms)

    def after_fork_in_child(self) -> None:
        self.calls.append("after_fork")
        self.lease = None

    def close(self) -> None:
        self.calls.append("close")

    async def aclose(self) -> None:
        self.calls.append("aclose")

    def stats(self) -> tuple[int, int]:
        return self.generation, 2


class SyncLeaseProvider:
    def acquire(self, config: SnowflakeConfig) -> Lease:
        raise AssertionError("not called; the holder is faked")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        raise AssertionError

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        raise AssertionError


class AsyncLeaseProvider:
    async def acquire(self, config: SnowflakeConfig) -> Lease:
        raise AssertionError("not called; the holder is faked")

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        raise AssertionError

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        raise AssertionError


@pytest.fixture
def holder(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeHolder]:
    fake = FakeHolder()
    fake.next_lease = Lease(node_id=1, worker_id=2)

    def make(*_: object) -> tuple[FakeHolder, bool]:
        return fake, False

    monkeypatch.setattr(gen_mod, "make_lease_holder", make)
    yield fake


def test_lease_acquired_lazily_outside_lock(
    holder: FakeHolder, fake_clock: FakeClock
) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider(), clock=fake_clock)

    def check() -> None:
        assert not gen._lock.locked(), "ensure() called under the generator lock"

    holder.check_lock = check
    with pytest.raises(RuntimeError, match="no worker-ID lease"):
        _ = gen.node_id
    snowflake_id = gen.next_id()
    assert holder.calls == ["ensure"]
    info = gen.parse(snowflake_id)
    assert (info.node_id, info.worker_id) == (1, 2)
    assert (gen.node_id, gen.worker_id) == (1, 2)
    assert holder.noted == [T0]
    assert gen.stats().lease_acquisitions == 1
    assert gen.stats().lease_renew_failures == 2


def test_start_acquires_eagerly(holder: FakeHolder) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider())
    gen.start()
    assert holder.calls == ["ensure"]
    assert gen.worker_id == 2


def test_lease_switch_applies_floor(holder: FakeHolder, fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider(), clock=fake_clock)
    first = gen.next_id()
    # A new lease whose previous holder issued IDs up to T0 + 3 ms.
    holder.install(Lease(node_id=4, worker_id=5, last_timestamp_ms=T0 + 3))
    fake_clock.advance(10)
    second = gen.next_id()
    info = gen.parse(second)
    assert (info.node_id, info.worker_id) == (4, 5)
    assert info.timestamp_ms == T0 + 10
    assert second > first


def test_lease_floor_ahead_of_clock_waits(
    holder: FakeHolder, fake_clock: FakeClock
) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider(), clock=fake_clock)
    gen.next_id()
    holder.install(Lease(node_id=0, worker_id=7, last_timestamp_ms=T0 + 4))
    snowflake_id = gen.next_id()
    info = gen.parse(snowflake_id)
    assert info.worker_id == 7
    assert info.timestamp_ms >= T0 + 5  # strictly after the previous holder
    assert fake_clock.sleeps  # waited for the clock to catch up


def test_lease_out_of_range_rejected(holder: FakeHolder) -> None:
    holder.next_lease = Lease(node_id=0, worker_id=99)
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider())
    with pytest.raises(ConfigError, match="worker_id 99"):
        gen.next_id()
    assert not gen._lock.locked()


async def test_sync_provider_async_path_uses_thread(
    holder: FakeHolder, fake_clock: FakeClock
) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider(), clock=fake_clock)
    ids = await gen.anext_ids(3)
    assert len(ids) == 3
    assert holder.calls == ["ensure"]
    assert holder.ensure_threads != [threading.get_ident()]
    await gen.aclose()
    assert holder.calls[-1] == "close"


async def test_async_provider(holder: FakeHolder, fake_clock: FakeClock) -> None:
    # Sync and async methods both work; the holder is only called sync, the
    # async methods from a worker thread.
    gen = SnowflakeGenerator(worker_ids=AsyncLeaseProvider(), clock=fake_clock)
    assert gen.is_async
    async with gen:
        assert holder.calls == ["ensure"]
        assert holder.ensure_threads != [threading.get_ident()]
        snowflake_id = await gen.anext_id()
        assert gen.parse(snowflake_id).worker_id == 2
        assert gen.parse(gen.next_id()).worker_id == 2
        assert len(gen.next_ids(2)) == 2
        assert len(await gen.anext_ids(2)) == 2
    assert holder.calls == ["ensure", "close"]
    assert gen.closed


def test_async_provider_from_plain_sync_code(
    holder: FakeHolder, fake_clock: FakeClock
) -> None:
    gen = SnowflakeGenerator(worker_ids=AsyncLeaseProvider(), clock=fake_clock)
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # no loop here: nothing to warn about
        with gen:
            gen.next_id()
            gen.next_ids(3)
    assert holder.calls == ["ensure", "close"]


def test_lease_renews_in_a_second_event_loop() -> None:
    registry = MemoryRegistry(SystemClock())

    class Renews:
        def __init__(self) -> None:
            self.inner = registry.provider(target="worker", ttl_s=0.6)
            self.renews = 0

        async def acquire(self, config: SnowflakeConfig) -> Lease:
            return self.inner.acquire(config)

        async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            self.renews += 1
            return self.inner.renew(lease, last_timestamp_ms)

        async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            self.inner.release(lease, last_timestamp_ms)

    provider = Renews()
    gen = SnowflakeGenerator(worker_ids=provider)

    async def first() -> None:
        await gen.anext_id()
        await asyncio.sleep(0.3)

    asyncio.run(first())
    before = provider.renews

    async def second() -> None:
        await gen.anext_id()  # lease still unfenced: no aensure on this path
        await asyncio.sleep(0.8)
        await gen.aclose()

    asyncio.run(second())
    # The heartbeat (every ttl/3 = 0.2 s) runs in the second loop too.
    assert provider.renews - before >= 2


def test_lease_generator_after_fork_reacquires(
    holder: FakeHolder, fake_clock: FakeClock
) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider(), clock=fake_clock)
    gen.next_id()
    gen._after_fork_in_child()
    holder.next_lease = Lease(node_id=3, worker_id=9)
    snowflake_id = gen.next_id()
    assert holder.calls == ["ensure", "after_fork", "ensure"]
    assert gen.parse(snowflake_id).worker_id == 9
    gen.next_id()
    assert holder.calls.count("after_fork") == 1


def test_close_closes_holder_once(holder: FakeHolder) -> None:
    gen = SnowflakeGenerator(worker_ids=SyncLeaseProvider())
    gen.close()
    gen.close()
    assert holder.calls == ["close"]


# -- ported 0.1.x: small and wide layouts -------------------------------------


def test_32_bit_layout_unique(fake_clock: FakeClock) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # a ~24-day lifespan warns
        cfg = SnowflakeConfig(
            epoch_ms=REAL_NOW_MS - 1_000,
            time_bits=21,
            node_bits=2,
            worker_bits=2,
            sequence_bits=7,
            time_unit_ms=1_000,
            signed=False,
        )
    assert cfg.total_bits == 32
    clock = FakeClock(now_ms=REAL_NOW_MS)
    gen = SnowflakeGenerator(cfg, worker_ids=(1, 2), clock=clock)
    ids = [gen.next_id() for _ in range(1_000)]
    assert len(set(ids)) == 1_000
    assert_increasing(ids)
    assert all(0 <= i < 2**32 for i in ids)


@pytest.mark.parametrize(
    ("cfg", "bits"),
    [
        (presets.bits48(), 48),
        (presets.discord(), 64),
    ],
)
async def test_wide_layouts_unique_under_gather(
    cfg: SnowflakeConfig, bits: int, fake_clock: FakeClock
) -> None:
    assert cfg.total_bits == bits
    gen = SnowflakeGenerator(cfg, clock=fake_clock)

    async def one() -> int:
        await asyncio.sleep(0)
        return await gen.anext_id()

    ids = await asyncio.gather(*(one() for _ in range(5_000)))
    assert len(set(ids)) == 5_000
    assert all(0 <= i < 2**bits for i in ids)


# -- host suspend and handover floor -------------------------------------------


class _OneSlotBackend:
    """A provider whose slot expires on the backend's own (wall) time."""

    def __init__(self, clock: FakeClock, *, last_ms: int | None = None) -> None:
        self.clock = clock
        self.last_ms = last_ms
        self.expires_ms: int | None = None
        self.acquires = 0

    def acquire(self, config: object) -> Lease:
        now = self.clock.now_ms()
        if self.expires_ms is not None and now < self.expires_ms:
            raise RuntimeError("slot held")
        if self.expires_ms is not None:
            raise RuntimeError("slot given to another process")
        self.acquires += 1
        self.expires_ms = now + 30_000
        return Lease(
            0,
            1,
            expires_at=self.clock.monotonic() + 30,
            ttl_s=30,
            last_timestamp_ms=self.last_ms,
        )

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        if self.expires_ms is None or self.clock.now_ms() >= self.expires_ms:
            self.expires_ms = -1  # expired on the backend: given away
            raise LeaseLostError("slot expired on the backend")
        self.expires_ms = self.clock.now_ms() + 30_000
        return Lease(0, 1, expires_at=self.clock.monotonic() + 30, ttl_s=30)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        pass


def _leased(backend: _OneSlotBackend, clock: FakeClock) -> SnowflakeGenerator:
    g = SnowflakeGenerator(worker_ids=backend, clock=clock)
    g._holder._heartbeat = False  # type: ignore[attr-defined]
    return g


def test_suspend_past_ttl_fences_the_lease() -> None:
    # SystemClock.monotonic() counts suspended time (CLOCK_BOOTTIME on
    # Linux), so a suspend moves the wall clock and the monotonic clock
    # together, which FakeClock.advance models.
    clock = FakeClock()
    backend = _OneSlotBackend(clock)
    g = _leased(backend, clock)
    g.next_id()
    clock.advance(120_000)
    with pytest.raises(RuntimeError, match="another process"):
        g.next_id()
    assert backend.acquires == 1


def test_handover_floor_ahead_of_clock_names_cross_host_skew() -> None:
    clock = FakeClock()
    g = _leased(_OneSlotBackend(clock, last_ms=clock.now_ms() + 50), clock)
    with pytest.raises(ClockMovedBackwardsError, match="previous holder") as info:
        g.next_id()
    assert "50 ms ahead of this host's clock" in str(info.value)
    assert "NTP" in str(info.value)


# -- async callers share one ensure() call per loop -----------------------------


class _GatedProvider:
    """Sync provider whose acquire blocks until ``gate`` is set."""

    def __init__(self, fail: BaseException | None = None) -> None:
        self.gate = threading.Event()
        self.fail = fail

    def acquire(self, config: SnowflakeConfig) -> Lease:
        assert self.gate.wait(10)
        if self.fail is not None:
            raise self.fail
        return Lease(node_id=1, worker_id=2)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        pass


class _EnsureCounter:
    """Wraps ``holder.ensure`` and counts calls running at the same time."""

    def __init__(self, gen: SnowflakeGenerator) -> None:
        self.calls = 0
        self.running = 0
        self.max_running = 0
        self._lock = threading.Lock()
        real = gen._holder.ensure

        def ensure() -> Lease:
            with self._lock:
                self.calls += 1
                self.running += 1
                self.max_running = max(self.max_running, self.running)
            try:
                return real()
            finally:
                with self._lock:
                    self.running -= 1

        gen._holder.ensure = ensure  # type: ignore[method-assign]


async def _until(predicate: Callable[[], bool]) -> None:
    for _ in range(500):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


async def test_concurrent_async_callers_share_one_ensure_thread() -> None:
    provider = _GatedProvider()
    gen = SnowflakeGenerator(worker_ids=provider)
    counter = _EnsureCounter(gen)
    tasks: list[asyncio.Task[object]] = [
        asyncio.create_task(gen.anext_id()) for _ in range(48)
    ]
    tasks.append(asyncio.create_task(gen.anext_ids(3)))
    tasks.append(asyncio.create_task(gen.astart()))
    await _until(lambda: counter.calls >= 1)
    await asyncio.sleep(0.1)  # give any extra executor threads time to enter
    assert counter.max_running == 1
    provider.gate.set()
    results = await asyncio.wait_for(asyncio.gather(*tasks), 10)
    ids = [r for r in results[:48]] + list(results[48])  # type: ignore[call-overload]
    assert len(set(ids)) == 51
    assert counter.max_running == 1
    await gen.aclose()


async def test_failed_shared_ensure_raises_in_every_waiter() -> None:
    provider = _GatedProvider(fail=OSError("backend down"))
    gen = SnowflakeGenerator(worker_ids=provider)
    counter = _EnsureCounter(gen)
    tasks = [asyncio.create_task(gen.anext_id()) for _ in range(20)]
    await _until(lambda: counter.calls >= 1)
    provider.gate.set()
    results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 10)
    assert all(isinstance(r, Exception) for r in results)
    assert len({id(r) for r in results}) == 1
    assert counter.calls == 1
    await gen.aclose()


async def test_cancelled_waiter_leaves_the_others_and_the_call_running() -> None:
    provider = _GatedProvider()
    gen = SnowflakeGenerator(worker_ids=provider)
    counter = _EnsureCounter(gen)
    tasks = [asyncio.create_task(gen.anext_id()) for _ in range(10)]
    await _until(lambda: counter.calls >= 1)
    tasks[0].cancel()
    with pytest.raises(asyncio.CancelledError):
        await tasks[0]
    provider.gate.set()
    ids = await asyncio.wait_for(asyncio.gather(*tasks[1:]), 10)
    assert len(set(ids)) == 9
    assert counter.calls == 1
    await gen.aclose()


def test_failed_ensure_with_all_waiters_cancelled_is_retrieved() -> None:
    import gc

    provider = _GatedProvider(fail=OSError("backend down"))
    gen = SnowflakeGenerator(worker_ids=provider)
    counter = _EnsureCounter(gen)
    contexts: list[dict[str, object]] = []

    async def main() -> None:
        asyncio.get_running_loop().set_exception_handler(
            lambda _loop, context: contexts.append(context)
        )
        tasks = [asyncio.create_task(gen.anext_id()) for _ in range(5)]
        await _until(lambda: counter.calls >= 1)
        flight = gen._ensure_flight
        assert flight is not None
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        provider.gate.set()
        await asyncio.wait_for(asyncio.wait([flight[1]]), 10)
        del flight, tasks
        gen._ensure_flight = None
        gc.collect()

    asyncio.run(main())
    gen.close()
    assert not [c for c in contexts if "never retrieved" in str(c.get("message"))]


def test_async_ensure_works_across_event_loops() -> None:
    provider = _GatedProvider()
    provider.gate.set()
    gen = SnowflakeGenerator(worker_ids=provider)
    counter = _EnsureCounter(gen)
    first = asyncio.run(gen.anext_id())
    asyncio.run(gen.astart())  # the first loop's finished call is not reused
    second = asyncio.run(gen.anext_id())
    assert second > first
    assert counter.calls == 2
    gen._after_fork_in_child()
    assert gen._ensure_flight is None
    gen.close()
