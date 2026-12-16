"""Tests for LeaseManager: heartbeat, self-fencing, shutdown (S2.03)."""

from __future__ import annotations

import asyncio
import gc
import threading
import time
import warnings
from collections.abc import Callable

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    LeaseExpiredError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import lease as lease_mod
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.runtime.lease import LeaseManager, make_lease_holder
from snowflakekit.testing import FakeClock, MemoryProvider, MemoryRegistry

TTL = 30.0  # heartbeat every 10 s, fence 6 s before expiry
HEARTBEAT_NAME = "snowflakekit-lease-heartbeat"


@pytest.fixture
def config() -> SnowflakeConfig:
    return SnowflakeConfig()


@pytest.fixture
def registry(fake_clock: FakeClock) -> MemoryRegistry:
    return MemoryRegistry(fake_clock)


def _manager(
    provider: object,
    config: SnowflakeConfig,
    clock: FakeClock,
    *,
    on_renew_failure: Callable[[BaseException], None] | None = None,
    heartbeat: bool = False,
) -> LeaseManager:
    return LeaseManager(
        provider,  # type: ignore[arg-type]
        config,
        clock,
        heartbeat=heartbeat,
        on_renew_failure=on_renew_failure,
    )


def _slot(lease: Lease) -> int:
    token = lease.token
    return int(token.slot)  # type: ignore[attr-defined]


def _heartbeat_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == HEARTBEAT_NAME]


class CountingProvider:
    """Sync wrapper around a MemoryProvider that counts calls and can be slow.

    ``renew_latency_s``/``acquire_latency_s`` advance the FakeClock *after*
    the backend answered (a slow response), so the backend's deadline is
    computed from the request start, as the provider contract requires.
    """

    def __init__(self, inner: MemoryProvider, clock: FakeClock) -> None:
        self.inner = inner
        self.clock = clock
        self.acquires = 0
        self.renews = 0
        self.releases: list[int] = []
        self.renew_latency_s = 0.0
        self.acquire_latency_s = 0.0
        self.renew_gate: threading.Event | None = None
        self.renew_started = threading.Event()
        self.acquire_gate: threading.Event | None = None
        self.renew_error: BaseException | None = None

    def acquire(self, config: SnowflakeConfig) -> Lease:
        self.acquires += 1
        if self.acquire_gate is not None:
            assert self.acquire_gate.wait(5)
        lease = self.inner.acquire(config)
        self.clock.advance(self.acquire_latency_s * 1000)
        return lease

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        self.renews += 1
        self.renew_started.set()
        if self.renew_gate is not None:
            assert self.renew_gate.wait(5)
        if self.renew_error is not None:
            raise self.renew_error
        renewed = self.inner.renew(lease, last_timestamp_ms)
        self.clock.advance(self.renew_latency_s * 1000)
        return renewed

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.releases.append(last_timestamp_ms)
        self.inner.release(lease, last_timestamp_ms)


class AsyncMemoryProvider:
    """Async wrapper around a MemoryProvider."""

    def __init__(self, inner: MemoryProvider) -> None:
        self.inner = inner
        self.renews = 0
        self.releases = 0

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        await asyncio.sleep(0)
        return self.inner.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        self.renews += 1
        await asyncio.sleep(0)
        return self.inner.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.releases += 1
        await asyncio.sleep(0)
        self.inner.release(lease, last_timestamp_ms)


# -- peek / ensure ---------------------------------------------------------------


def test_make_lease_holder_builds_lease_manager(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    holder, static = make_lease_holder(registry.provider(ttl_s=TTL), config, fake_clock)
    assert static is False
    assert isinstance(holder, LeaseManager)
    holder.close()


def test_peek_is_none_before_first_acquire(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    assert m.peek() is None
    assert m.generation == 0
    assert provider.acquires == 0  # peek does no I/O


def test_ensure_acquires_once_and_reuses(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()
    assert m.generation == 1
    assert m.stats() == (1, 0)
    assert m.peek() is lease
    assert m.ensure() is lease
    assert provider.acquires == 1 and provider.renews == 0
    m.close()


def test_peek_fences_ttl_over_5_before_expiry(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    lease = m.ensure()
    assert lease.expires_at == fake_clock.monotonic() + TTL
    fake_clock.advance((TTL * 4 / 5) * 1000 - 1)
    assert m.peek() is lease
    fake_clock.advance(1)  # now == expires_at - ttl/5
    assert m.peek() is None
    m.close()


def test_acquire_errors_propagate(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=1, sequence_bits=21)
    a = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    b = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    c = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    a.ensure()
    b.ensure()
    with pytest.raises(NoWorkerIdAvailableError):
        c.ensure()
    assert c.generation == 0 and c.peek() is None
    a.close()
    assert c.ensure() is not None
    b.close()
    c.close()


def test_non_expiring_lease_never_fences_and_starts_no_heartbeat(
    config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    class Forever:
        def acquire(self, config: SnowflakeConfig) -> Lease:
            return Lease(node_id=1, worker_id=2)

        def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            raise AssertionError("never renewed")

        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            return None

    m = _manager(Forever(), config, fake_clock, heartbeat=True)
    lease = m.ensure()
    fake_clock.advance(10**9)
    assert m.peek() is lease
    m.tick()
    assert m._thread is None
    m.close()


# -- heartbeat step (tick) ---------------------------------------------------------


def test_tick_renews_only_when_due_and_stores_last_timestamp(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()
    m.note_issued(1_000)
    m.note_issued(900)  # never goes backwards
    fake_clock.advance(TTL / 3 * 1000 - 1)
    m.tick()
    assert provider.renews == 0
    fake_clock.advance(1)
    m.tick()
    assert provider.renews == 1
    renewed = m.peek()
    assert renewed is not None and renewed is not lease
    assert renewed.expires_at == fake_clock.monotonic() + TTL
    assert registry.last_timestamp(_slot(lease)) == 1_000
    assert m.generation == 1  # a renewal is not a new lease
    m.close()


def test_renew_failure_fences_before_backend_expiry(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    """The safety core: with every renewal failing, IDs stop before the slot frees."""
    inner = registry.provider(ttl_s=TTL)
    errors: list[BaseException] = []
    m = _manager(inner, config, fake_clock, on_renew_failure=errors.append)
    lease = m.ensure()
    assert lease.expires_at is not None
    inner.fail_renew = True

    other = registry.provider(ttl_s=TTL)
    last_usable = None
    first_steal = None
    for _ in range(400):  # 40 s in 100 ms steps
        fake_clock.advance(100)
        m.tick()
        now = fake_clock.monotonic()
        if m.peek() is not None:
            last_usable = now
        if first_steal is None and registry.holder(_slot(lease)) is None:
            first_steal = now
            stolen = other.acquire(config)
            assert _slot(stolen) == _slot(lease)
    assert last_usable is not None and first_steal is not None
    # Never usable at or after the backend frees the slot; margin is ttl/5.
    assert last_usable < first_steal - TTL / 5 + 0.1
    assert last_usable < lease.expires_at - TTL / 5
    assert m.stats()[1] == len(errors) > 0
    assert all(isinstance(e, ProviderError) for e in errors)


def test_ensure_raises_lease_expired_while_renew_fails(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    errors: list[BaseException] = []
    m = _manager(inner, config, fake_clock, on_renew_failure=errors.append)
    m.ensure()
    inner.fail_renew = True
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()  # heartbeat fails, the old lease is kept
    assert m.peek() is not None
    fake_clock.advance((TTL * 4 / 5 - TTL / 3) * 1000)
    assert m.peek() is None
    with pytest.raises(LeaseExpiredError) as info:
        m.ensure()
    assert isinstance(info.value.__cause__, ProviderError)
    assert m.peek() is None  # never hands out a fenced lease
    assert m.stats() == (1, 2)
    assert len(errors) == 2


def test_recovery_after_short_outage_keeps_the_same_lease(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    m = _manager(inner, config, fake_clock)
    lease = m.ensure()
    inner.fail_renew = True
    fake_clock.advance(25_000)  # in the fence window, before expiry
    with pytest.raises(LeaseExpiredError):
        m.ensure()
    inner.fail_renew = False
    renewed = m.ensure()
    assert _slot(renewed) == _slot(lease)
    assert m.generation == 1
    assert m.peek() is renewed
    m.close()


def test_recovery_after_long_outage_acquires_a_new_lease(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    m = _manager(inner, config, fake_clock)
    m.ensure()
    m.note_issued(5_000)
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()  # stores 5_000 in the registry
    inner.fail_renew = True
    fake_clock.advance(TTL * 1000)  # past the backend deadline
    with pytest.raises(LeaseExpiredError):
        m.ensure()
    inner.fail_renew = False
    fresh = m.ensure()  # renew -> LeaseLostError -> acquire
    assert m.generation == 2
    assert fresh.last_timestamp_ms == 5_000
    assert m.stats() == (2, 2)
    m.close()


def test_lost_lease_in_tick_drops_it_immediately(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    errors: list[BaseException] = []
    m = _manager(
        registry.provider(ttl_s=TTL), config, fake_clock, on_renew_failure=errors.append
    )
    lease = m.ensure()
    m.note_issued(7_000)
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()  # stores 7_000
    registry.expire(lease)
    thief = registry.provider(ttl_s=TTL).acquire(config)
    assert _slot(thief) == _slot(lease)
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    assert m.peek() is None  # well before its own fence deadline
    assert isinstance(errors[-1], LeaseLostError)

    fresh = m.ensure()
    assert m.generation == 2
    assert _slot(fresh) != _slot(lease)
    assert m.stats() == (2, 1)
    m.close()


def test_lost_lease_in_ensure_reacquires_with_last_timestamp(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    lease = m.ensure()
    m.note_issued(9_000)
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    registry.expire(lease)
    fake_clock.advance(25_000)  # into the fence window of the renewed lease
    assert m.peek() is None
    fresh = m.ensure()
    assert m.generation == 2
    assert _slot(fresh) == _slot(lease)  # slot was free again
    assert fresh.last_timestamp_ms == 9_000  # carried over through the registry
    m.close()
    assert registry.last_timestamp(_slot(lease)) == 9_000


def test_slow_renew_in_tick_moves_deadline_from_request_start(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    fake_clock.advance(TTL / 3 * 1000)
    started = fake_clock.monotonic()
    provider.renew_latency_s = 5.0
    m.tick()
    renewed = m.peek()
    assert renewed is not None
    assert renewed.expires_at == started + TTL
    # Next heartbeat is due ttl/3 after the request start, not after the reply.
    provider.renew_latency_s = 0.0
    fake_clock.advance((TTL / 3 - 5.0) * 1000)
    m.tick()
    assert provider.renews == 2
    m.close()


def test_renew_slower_than_fence_window_is_never_handed_out(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    fake_clock.advance(25_000)  # fence window
    provider.renew_latency_s = TTL * 4 / 5  # reply arrives already fenced
    with pytest.raises(LeaseExpiredError, match="fence window"):
        m.ensure()
    assert m.peek() is None
    provider.renew_latency_s = 0.0
    assert m.ensure() is m.peek() is not None
    assert m.generation == 1
    m.close()


def test_slow_acquire_is_never_handed_out(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    provider.acquire_latency_s = TTL
    m = _manager(provider, config, fake_clock)
    with pytest.raises(LeaseExpiredError):
        m.ensure()
    assert m.peek() is None
    m.close()


def test_on_renew_failure_errors_become_warnings(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    def boom(exc: BaseException) -> None:
        raise ValueError("callback broke")

    inner = registry.provider(ttl_s=TTL, fail_renew=True)
    m = _manager(inner, config, fake_clock, on_renew_failure=boom)
    m.ensure()
    fake_clock.advance(TTL / 3 * 1000)
    with pytest.warns(RuntimeWarning, match="callback broke"):
        m.tick()
    assert m.peek() is not None


def test_non_provider_error_in_renew_counts_as_failure(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    provider.renew_error = ConnectionError("socket closed")
    m = _manager(provider, config, fake_clock)
    m.ensure()
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    assert m.stats() == (1, 1)
    fake_clock.advance(15_000)
    with pytest.raises(LeaseExpiredError) as info:
        m.ensure()
    assert isinstance(info.value.__cause__, ConnectionError)


# -- concurrency and shutdown ---------------------------------------------------


def test_ensure_is_serialised_and_waiters_reuse_the_result(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    provider.acquire_gate = threading.Event()
    m = _manager(provider, config, fake_clock)
    results: list[Lease] = []
    threads = [
        threading.Thread(target=lambda: results.append(m.ensure())) for _ in range(8)
    ]
    for t in threads:
        t.start()
    time.sleep(0.05)
    provider.acquire_gate.set()
    for t in threads:
        t.join(5)
    assert len(results) == 8
    assert all(r is results[0] for r in results)
    assert provider.acquires == 1
    assert m.generation == 1
    m.close()


def test_close_releases_with_last_timestamp_and_is_idempotent(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()
    m.note_issued(12_345)
    m.close()
    m.close()
    assert provider.releases == [12_345]
    assert registry.holder(_slot(lease)) is None
    assert registry.last_timestamp(_slot(lease)) == 12_345
    assert m.peek() is None
    with pytest.raises(RuntimeError, match="closed"):
        m.ensure()
    m.tick()  # no-op after close


def test_close_without_lease_does_nothing(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.close()
    assert provider.releases == []


def test_close_waits_for_inflight_renew_then_releases(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    """Shutdown race: a renewal in flight must not re-own the slot after close."""
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()
    fake_clock.advance(TTL / 3 * 1000)
    provider.renew_gate = threading.Event()
    ticker = threading.Thread(target=m.tick)
    ticker.start()
    assert provider.renew_started.wait(5)
    closer = threading.Thread(target=m.close)
    closer.start()
    closer.join(0.1)
    assert closer.is_alive()  # blocked behind the in-flight renewal
    assert provider.releases == []
    provider.renew_gate.set()
    ticker.join(5)
    closer.join(5)
    assert not closer.is_alive()
    assert provider.releases == [0]
    assert registry.holder(_slot(lease)) is None
    assert m.peek() is None


def test_close_from_renew_failure_callback_does_not_deadlock(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    holder: list[LeaseManager] = []
    inner = registry.provider(ttl_s=TTL, fail_renew=True)
    m = _manager(
        inner, config, fake_clock, on_renew_failure=lambda e: holder[0].close()
    )
    holder.append(m)
    lease = m.ensure()
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    assert registry.holder(_slot(lease)) is None


def test_heartbeat_thread_lifecycle(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    before = set(_heartbeat_threads())
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock, heartbeat=True)
    assert set(_heartbeat_threads()) == before  # not before the first acquire
    m.ensure()
    thread = m._thread
    assert thread is not None and thread.daemon and thread.is_alive()
    m.ensure()
    assert m._thread is thread  # started once
    m.close()
    assert not thread.is_alive()
    assert set(_heartbeat_threads()) == before


def test_no_heartbeat_thread_when_disabled(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    before = set(_heartbeat_threads())
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock, heartbeat=False)
    m.ensure()
    assert m._thread is None
    assert set(_heartbeat_threads()) == before
    m.close()


def test_heartbeat_thread_exits_when_manager_is_collected(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(registry.provider(ttl_s=0.03), config, fake_clock, heartbeat=True)
    m.ensure()
    thread = m._thread
    assert thread is not None
    del m
    gc.collect()
    thread.join(2)
    assert not thread.is_alive()


def test_atexit_hook_releases_live_managers(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    lease = m.ensure()
    lease_mod._close_all_at_exit()
    assert registry.holder(_slot(lease)) is None
    assert m not in lease_mod._live_managers


def test_after_fork_in_child_drops_without_release(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    parent = m.ensure()
    m._lock.acquire()  # a lock held by another thread at fork time
    m.after_fork_in_child()
    assert m.peek() is None
    assert registry.holder(_slot(parent)) is parent.token  # parent still owns it
    child = m.ensure()  # fresh lock: no deadlock
    assert _slot(child) != _slot(parent)
    assert m.generation == 2
    m.close()
    assert provider.releases == [0]  # only the child's lease
    assert registry.holder(_slot(parent)) is parent.token


# -- async providers ----------------------------------------------------------------


async def test_async_provider_path(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    provider = AsyncMemoryProvider(inner)
    errors: list[BaseException] = []
    m = _manager(provider, config, fake_clock, on_renew_failure=errors.append)
    with pytest.raises(TypeError, match="aensure"):
        m.ensure()
    with pytest.raises(TypeError, match="atick"):
        m.tick()

    lease = await m.aensure()
    assert m.generation == 1 and m.peek() is lease
    m.note_issued(4_000)
    fake_clock.advance(TTL / 3 * 1000)
    await m.atick()
    assert provider.renews == 1
    assert registry.last_timestamp(_slot(lease)) == 4_000

    inner.fail_renew = True
    fake_clock.advance(TTL / 3 * 1000)
    await m.atick()
    assert m.peek() is not None
    fake_clock.advance((TTL * 4 / 5 - TTL / 3) * 1000)
    assert m.peek() is None
    with pytest.raises(LeaseExpiredError):
        await m.aensure()

    inner.fail_renew = False
    registry.expire(lease)
    fresh = await m.aensure()  # renew -> LeaseLostError -> acquire
    assert m.generation == 2
    assert fresh.last_timestamp_ms == 4_000
    assert m.stats() == (2, 3)
    assert len(errors) == 3

    await m.aclose()
    await m.aclose()
    # One best-effort release of the lost lease (a no-op), one by aclose.
    assert provider.releases == 2
    assert registry.holder(_slot(fresh)) is None


async def test_async_lost_lease_in_atick(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(AsyncMemoryProvider(registry.provider(ttl_s=TTL)), config, fake_clock)
    lease = await m.aensure()
    registry.expire(lease)
    fake_clock.advance(TTL / 3 * 1000)
    await m.atick()
    assert m.peek() is None
    await m.aclose()


async def test_async_heartbeat_task_lifecycle(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock, heartbeat=True)
    assert m._task is None
    await m.aensure()
    task = m._task
    assert task is not None and not task.done()
    await m.aensure()
    assert m._task is task
    await m.aclose()
    assert task.done()
    assert m._task is None


async def test_async_no_heartbeat_task_when_disabled(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(AsyncMemoryProvider(registry.provider(ttl_s=TTL)), config, fake_clock)
    await m.aensure()
    assert m._task is None
    await m.aclose()


async def test_sync_close_with_async_provider_inside_loop_refuses(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(AsyncMemoryProvider(registry.provider(ttl_s=TTL)), config, fake_clock)
    await m.aensure()
    with pytest.raises(RuntimeError, match="aclose"):
        m.close()
    await m.aclose()


def test_sync_close_with_async_provider_outside_loop_releases(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock)
    lease = asyncio.run(m.aensure())
    m.close()
    assert provider.releases == 1
    assert registry.holder(_slot(lease)) is None


async def test_sync_provider_through_async_api(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = await m.aensure()
    fake_clock.advance(TTL / 3 * 1000)
    await m.atick()
    assert provider.renews == 1
    await m.aclose()
    assert provider.releases == [0]
    assert registry.holder(_slot(lease)) is None


# -- real-time heartbeat smoke test -----------------------------------------------


@pytest.mark.slow
def test_real_heartbeat_keeps_lease_alive_and_stops_cleanly(
    config: SnowflakeConfig,
) -> None:
    clock = SystemClock()
    registry = MemoryRegistry(clock)
    inner = registry.provider(ttl_s=0.3)
    before = set(_heartbeat_threads())
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        m = LeaseManager(inner, config, clock, heartbeat=True)
        lease = m.ensure()
        deadline = time.monotonic() + 0.9  # three TTLs
        while time.monotonic() < deadline:
            assert m.peek() is not None, "heartbeat let the lease fence"
            time.sleep(0.01)
        assert registry.holder(_slot(lease)) is lease.token
        assert m.stats() == (1, 0)
        m.close()
    assert set(_heartbeat_threads()) == before
    assert registry.holder(_slot(lease)) is None


# -- S5.12 -----------------------------------------------------------------------


def test_provider_deadline_clamped_to_manager_clock(config: SnowflakeConfig) -> None:
    """expires_at from another clock domain is never trusted past before + ttl."""
    backend = FakeClock(monotonic=1e7)  # provider clock, far ahead
    mine = FakeClock()
    reg = MemoryRegistry(backend)
    m = _manager(reg.provider(target="worker", ttl_s=TTL), config, mine)
    m.ensure()
    mine.advance((TTL - TTL / 5) * 1000 + 1)
    assert m.peek() is None
    m.close()


def test_provider_deadline_earlier_than_ttl_is_kept(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    class Short:
        def __init__(self) -> None:
            self.inner = registry.provider(ttl_s=TTL)

        def acquire(self, c: SnowflakeConfig) -> Lease:
            lease = self.inner.acquire(c)
            assert lease.expires_at is not None
            return Lease(
                lease.node_id,
                lease.worker_id,
                expires_at=lease.expires_at - 10,
                ttl_s=TTL,
                token=lease.token,
            )

        def renew(self, lease: Lease, ts: int) -> Lease:
            return self.inner.renew(lease, ts)

        def release(self, lease: Lease, ts: int) -> None:
            self.inner.release(lease, ts)

    m = _manager(Short(), config, fake_clock)
    m.ensure()
    fake_clock.advance((TTL - 10 - TTL / 5) * 1000 + 1)
    assert m.peek() is None
    m.close()


def test_wall_clock_jump_fences(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    """Host suspend: wall time runs on, CLOCK_MONOTONIC does not."""
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    lease = m.ensure()
    fake_clock.set_ms(fake_clock.now_ms() + int((TTL - TTL / 5) * 1000) - 1)
    assert m.peek() is lease
    fake_clock.set_ms(fake_clock.now_ms() + 1)
    assert m.peek() is None
    # A renew re-anchors both clocks.
    assert m.ensure() is not None
    assert m.peek() is not None
    m.close()


def test_backwards_wall_jump_does_not_break_fencing(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    lease = m.ensure()
    fake_clock.set_ms(fake_clock.now_ms() - 3_600_000)
    assert m.peek() is lease
    fake_clock.advance((TTL - TTL / 5) * 1000)  # the monotonic fence still holds
    assert m.peek() is None
    m.close()


class _WallBackend:
    """Redis-like backend: expiry runs on the backend's own wall time."""

    def __init__(self) -> None:
        self.owner: str | None = None
        self.exp = 0.0
        self.last: int | None = None
        self.now = 0.0


class _WallProvider:
    def __init__(self, be: _WallBackend, clock: FakeClock, name: str) -> None:
        self.be, self.clock, self.name = be, clock, name

    def acquire(self, config: SnowflakeConfig) -> Lease:
        be = self.be
        before = self.clock.monotonic()
        if be.owner is not None and be.now < be.exp:
            raise NoWorkerIdAvailableError("held")
        be.owner, be.exp = self.name, be.now + TTL
        return Lease(
            0, 1, expires_at=before + TTL, ttl_s=TTL, last_timestamp_ms=be.last
        )

    def renew(self, lease: Lease, ts: int) -> Lease:
        before = self.clock.monotonic()
        if self.be.owner != self.name:
            raise LeaseLostError("lost")
        self.be.exp = self.be.now + TTL
        self.be.last = ts
        return Lease(0, 1, expires_at=before + TTL, ttl_s=TTL, last_timestamp_ms=ts)

    def release(self, lease: Lease, ts: int) -> None:
        pass


def test_host_suspend_does_not_duplicate_ids(config: SnowflakeConfig) -> None:
    from snowflakekit import SnowflakeGenerator

    be = _WallBackend()
    ca, cb = FakeClock(), FakeClock()
    a = SnowflakeGenerator(config, worker_ids=_WallProvider(be, ca, "A"), clock=ca)
    a._holder._heartbeat = False  # type: ignore[attr-defined]
    ids_a = {a.next_id()}
    # A's host sleeps for 120 s: wall time and the backend move, monotonic not.
    ca.set_ms(ca.now_ms() + 120_000)
    be.now += 120
    cb.set_ms(ca.now_ms())
    b = SnowflakeGenerator(config, worker_ids=_WallProvider(be, cb, "B"), clock=cb)
    b._holder._heartbeat = False  # type: ignore[attr-defined]
    ids_b = set(b.next_ids(50))
    assert a._holder.peek() is None
    with pytest.raises(NoWorkerIdAvailableError):
        ids_a |= set(a.next_ids(50))
    assert not ids_a & ids_b
    b.close()


def test_lost_lease_is_released_best_effort(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()
    m.note_issued(4_000)
    provider.renew_error = LeaseLostError("gone")
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    assert provider.releases == [4_000]
    assert registry.holder(_slot(lease)) is None
    provider.renew_error = None
    m.close()


def test_lost_lease_release_errors_are_swallowed(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    class BadRelease(CountingProvider):
        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            super().release(lease, last_timestamp_ms)
            raise ProviderError("backend down")

    provider = BadRelease(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    provider.renew_error = LeaseLostError("gone")
    fake_clock.advance(25_000)
    fresh = m.ensure()  # lost -> release raises (swallowed) -> acquire
    assert m.generation == 2
    assert provider.acquires == 2
    provider.renew_error = None
    with pytest.raises(ProviderError):
        m.close()
    assert registry.holder(_slot(fresh)) is None


def test_lost_lease_in_ensure_released_before_reacquire(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    events: list[str] = []

    class Ordered(CountingProvider):
        def acquire(self, config: SnowflakeConfig) -> Lease:
            events.append("acquire")
            return super().acquire(config)

        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            events.append("release")
            super().release(lease, last_timestamp_ms)

    provider = Ordered(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    provider.renew_error = LeaseLostError("gone")
    fake_clock.advance(25_000)
    m.ensure()
    assert events == ["acquire", "release", "acquire"]
    provider.renew_error = None
    m.close()


def test_async_heartbeat_restarts_in_a_new_event_loop(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    m = LeaseManager(provider, config, fake_clock)

    async def run() -> tuple[bool, bool]:
        await m.aensure()
        task = m._task
        assert task is not None
        return task.get_loop() is asyncio.get_running_loop(), task.done()

    assert asyncio.run(run()) == (True, False)
    first = m._task
    assert first is not None and first.done()  # asyncio.run cancelled it
    assert asyncio.run(run()) == (True, False)
    assert m._task is not first

    async def renew_in_loop() -> None:
        await m.aensure()
        fake_clock.advance(TTL / 3 * 1000)
        await m.atick()  # uses a lock bound to this loop

    asyncio.run(renew_in_loop())
    assert provider.renews == 1
    m.close()


class _LoopBound:
    """Async provider whose release only works on the loop that acquired."""

    def __init__(self, inner: MemoryProvider) -> None:
        self.inner = inner
        self.loop: asyncio.AbstractEventLoop | None = None
        self.released_on: asyncio.AbstractEventLoop | None = None

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        self.loop = asyncio.get_running_loop()
        return self.inner.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return self.inner.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("pool is attached to a different loop")
        self.released_on = self.loop
        self.inner.release(lease, last_timestamp_ms)


def test_sync_close_async_provider_warns_when_release_fails(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = _LoopBound(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock)
    asyncio.run(m.aensure())
    with pytest.warns(RuntimeWarning, match="aclose"):
        m.close()


def test_sync_close_async_provider_uses_running_loop_in_other_thread(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = _LoopBound(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock)
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        lease = asyncio.run_coroutine_threadsafe(m.aensure(), loop).result(5)
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            m.close()
        assert provider.released_on is loop
        assert registry.holder(_slot(lease)) is None
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(5)
        loop.close()


def test_close_join_timeout_warns_and_still_releases(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lease_mod, "_CLOSE_TIMEOUT_MIN_S", 0.05)
    ttl = 0.06  # heartbeat wakes every 20 ms of real time
    provider = CountingProvider(registry.provider(ttl_s=ttl), fake_clock)
    m = LeaseManager(provider, config, fake_clock)
    lease = m.ensure()
    provider.renew_gate = threading.Event()
    fake_clock.advance(ttl / 3 * 1000 + 1)
    assert provider.renew_started.wait(5)  # heartbeat stuck inside renew
    try:
        with pytest.warns(RuntimeWarning, match="heartbeat"):
            m.close()
        assert provider.releases == [0]
        assert registry.holder(_slot(lease)) is None
    finally:
        provider.renew_gate.set()
