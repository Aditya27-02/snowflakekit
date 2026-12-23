"""Tests for LeaseManager: heartbeat, self-fencing, shutdown (S2.03)."""

from __future__ import annotations

import asyncio
import gc
import logging
import threading
import time
import warnings
from collections.abc import Callable
from unittest import mock

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    LeaseExpiredError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import _iothread
from snowflakekit.runtime import lease as lease_mod
from snowflakekit.runtime._iothread import SyncProviderAdapter
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.runtime.lease import LeaseManager, make_lease_holder
from snowflakekit.testing import FakeClock, MemoryProvider, MemoryRegistry

TTL = 30.0  # heartbeat every 10 s, fence 6 s before expiry
HEARTBEAT_NAME = "snowflakekit-lease-heartbeat"
# ensure() does not retry a failed renewal for a quarter of the renew interval.
BACKOFF_MS = TTL / 3 / 4 * 1000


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
    with pytest.raises(NoWorkerIdAvailableError, match="moments ago"):
        c.ensure()  # backoff after the failed acquire, no request
    fake_clock.advance(250)  # a quarter of the 1 s interval before any lease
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
    with pytest.raises(LeaseExpiredError, match="moments ago"):
        m.ensure()  # inside the backoff: no second request
    inner.fail_renew = False
    fake_clock.advance(BACKOFF_MS)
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
    fake_clock.advance(BACKOFF_MS)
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
    with pytest.raises(LeaseExpiredError, match="moments ago"):
        m.ensure()  # the fenced arrival started the backoff
    assert provider.renews == 1
    fake_clock.advance(BACKOFF_MS)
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
    assert isinstance(m._provider, SyncProviderAdapter)  # only sync calls inside
    assert repr(provider) in repr(m)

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
    fake_clock.advance(BACKOFF_MS)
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


async def test_async_provider_heartbeat_is_a_thread(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock, heartbeat=True)
    assert m._thread is None
    await m.aensure()
    thread = m._thread
    assert thread is not None and thread.is_alive()
    await m.aensure()
    assert m._thread is thread
    await m.aclose()
    thread.join(5)
    assert not thread.is_alive()
    assert m._thread is None


async def test_async_no_heartbeat_thread_when_disabled(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m = _manager(AsyncMemoryProvider(registry.provider(ttl_s=TTL)), config, fake_clock)
    await m.aensure()
    assert m._thread is None
    await m.aclose()


async def test_sync_calls_with_async_provider_inside_a_loop(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock)
    lease = m.ensure()  # blocks this loop briefly; the I/O runs elsewhere
    fake_clock.advance(TTL / 3 * 1000)
    m.tick()
    assert provider.renews == 1
    m.close()
    assert provider.releases == 1
    assert registry.holder(_slot(lease)) is None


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


def test_async_lease_outlives_the_event_loop_that_acquired_it(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = _LoopBound(registry.provider(ttl_s=TTL))
    m = LeaseManager(provider, config, fake_clock)  # type: ignore[arg-type]
    lease = asyncio.run(m.aensure())
    thread = m._thread
    assert thread is not None and thread.is_alive()  # not tied to that loop

    async def renew_in_another_loop() -> None:
        fake_clock.advance(TTL / 3 * 1000)
        await m.atick()

    asyncio.run(renew_in_another_loop())
    assert m.peek() is not None and m.generation == 1
    # Every provider call ran on the library's I/O loop, whoever called.
    assert provider.loop is _iothread.io_loop()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        m.close()
    assert provider.released_on is provider.loop
    assert registry.holder(_slot(lease)) is None


class _LoopBound:
    """Async provider whose calls only work on the loop that acquired."""

    def __init__(self, inner: MemoryProvider) -> None:
        self.inner = inner
        self.loop: asyncio.AbstractEventLoop | None = None
        self.released_on: asyncio.AbstractEventLoop | None = None

    def _check(self) -> None:
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("pool is attached to a different loop")

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        self.loop = asyncio.get_running_loop()
        return self.inner.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        self._check()
        return self.inner.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self._check()
        self.released_on = self.loop
        self.inner.release(lease, last_timestamp_ms)


def test_sync_close_async_provider_from_a_loop_in_another_thread(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = _LoopBound(registry.provider(ttl_s=TTL))
    m = _manager(provider, config, fake_clock)
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        lease = asyncio.run_coroutine_threadsafe(m.aensure(), loop).result(5)
        loop.call_soon_threadsafe(loop.stop)
        thread.join(5)
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            m.close()  # the acquiring loop is stopped: no matter
        assert provider.released_on is _iothread.io_loop()
        assert registry.holder(_slot(lease)) is None
    finally:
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


# -- suspect floors (a stored last_ts far ahead of the local clock) --------------

TEN_YEARS_MS = 10 * 365 * 86_400_000


def _poison(registry: MemoryRegistry, config: SnowflakeConfig, ahead_ms: int) -> int:
    """Store a last_ts ``ahead_ms`` in the future for the lowest free slot."""
    provider = registry.provider(ttl_s=TTL)
    lease = provider.acquire(config)
    provider.release(lease, registry.clock.now_ms() + ahead_ms)
    return _slot(lease)


def test_suspect_floor_is_skipped_for_another_slot(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    bad = _poison(registry, config, TEN_YEARS_MS)
    stored = registry.last_timestamp(bad)
    seen: list[tuple[Lease, int]] = []
    m = LeaseManager(
        registry.provider(ttl_s=TTL),
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: seen.append((lease, ahead)),
    )
    lease = m.ensure()
    assert _slot(lease) != bad
    assert m.generation == 1 and m.peek() is lease
    assert [(_slot(s), a) for s, a in seen] == [(bad, TEN_YEARS_MS)]
    # The skipped slot is free again and keeps its floor.
    assert registry.holder(bad) is None
    assert registry.last_timestamp(bad) == stored
    m.close()


def test_suspect_floor_warns_without_a_callback(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    _poison(registry, config, TEN_YEARS_MS)
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    with pytest.warns(RuntimeWarning, match="ahead of this host's clock"):
        m.ensure()
    m.close()


def test_suspect_floor_callback_errors_become_warnings(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    _poison(registry, config, TEN_YEARS_MS)

    def boom(lease: Lease, ahead: int) -> None:
        raise ValueError("boom")

    m = LeaseManager(
        registry.provider(ttl_s=TTL),
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=boom,
    )
    with pytest.warns(RuntimeWarning, match="on_suspect_floor raised"):
        m.ensure()
    m.close()


def test_floor_within_the_bound_is_kept(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    near = _poison(registry, config, lease_mod.DEFAULT_MAX_FLOOR_AHEAD_MS)
    m = _manager(registry.provider(ttl_s=TTL), config, fake_clock)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        lease = m.ensure()
    assert _slot(lease) == near
    m.close()


def test_too_many_suspect_slots_raises_and_releases_them(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=2)  # 4 slots
    poisoner = registry.provider(ttl_s=TTL)
    leases = [poisoner.acquire(config) for _ in range(2)]
    for lease in leases:
        poisoner.release(lease, fake_clock.now_ms() + TEN_YEARS_MS)
    bad = [_slot(lease) for lease in leases]
    m = LeaseManager(
        registry.provider(ttl_s=TTL),
        config,
        fake_clock,
        heartbeat=False,
        max_floor_skips=1,
        on_suspect_floor=lambda lease, ahead: None,
    )
    with pytest.raises(NoWorkerIdAvailableError, match="skipped 2"):
        m.ensure()
    assert m.peek() is None and m.generation == 0
    for slot in bad:
        assert registry.holder(slot) is None
        assert registry.last_timestamp(slot) is not None
    m.close()


def test_suspect_slots_released_when_the_next_acquire_fails(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=1)  # 2 slots
    bad = _poison(registry, config, TEN_YEARS_MS)
    first = registry.provider(ttl_s=TTL)
    held_bad = first.acquire(config)  # the poisoned slot (lowest free)
    registry.provider(ttl_s=TTL).acquire(config)  # holds the other slot
    first.release(held_bad, 0)
    m = LeaseManager(
        registry.provider(ttl_s=TTL),
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: None,
    )
    with pytest.raises(NoWorkerIdAvailableError, match="are held"):
        m.ensure()  # skips the poisoned slot, then nothing is left
    assert registry.holder(bad) is None
    m.close()


def test_generator_skips_a_poisoned_slot_instead_of_failing(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    """The review's reproduction: a floor ten years ahead bricked the slot."""
    from snowflakekit import SnowflakeGenerator
    from snowflakekit.runtime import generator as gen_mod

    bad = _poison(registry, config, TEN_YEARS_MS)
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = LeaseManager(
        provider,
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: None,
    )
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (m, False)):
        gen = SnowflakeGenerator(config, worker_ids=provider, clock=fake_clock)  # type: ignore[arg-type]
    try:
        first, second = gen.next_id(), gen.next_id()
        assert second > first
        info = gen.parse(first)
        assert info.timestamp_ms == fake_clock.now_ms()  # not floored ahead
        assert (info.node_id << config.worker_bits) | info.worker_id != bad
        assert provider.acquires == 2
    finally:
        gen.close()


async def test_async_suspect_floor_is_skipped(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    bad = _poison(registry, config, TEN_YEARS_MS)
    provider = AsyncMemoryProvider(registry.provider(ttl_s=TTL))
    seen: list[int] = []
    m = LeaseManager(
        provider,  # type: ignore[arg-type]
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: seen.append(_slot(lease)),
    )
    lease = await m.aensure()
    assert _slot(lease) != bad and seen == [bad]
    assert registry.holder(bad) is None
    with pytest.raises(NoWorkerIdAvailableError):
        await LeaseManager(
            provider,  # type: ignore[arg-type]
            SnowflakeConfig(node_bits=0, worker_bits=0),
            fake_clock,
            heartbeat=False,
            max_floor_skips=0,
            on_suspect_floor=lambda lease, ahead: None,
        ).aensure()
    await m.aclose()


@pytest.mark.parametrize(
    "kwargs", [{"max_floor_ahead_ms": -1}, {"max_floor_skips": -1}]
)
def test_suspect_floor_settings_are_validated(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    kwargs: dict[str, int],
) -> None:
    with pytest.raises(ValueError):
        LeaseManager(registry.provider(ttl_s=TTL), config, fake_clock, **kwargs)  # type: ignore[arg-type]


# -- renewal backoff (no renew herd during an outage) ----------------------------


def _fenced_failing(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> tuple[LeaseManager, CountingProvider]:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    provider.renew_error = ProviderError("backend down")
    fake_clock.advance(TTL * 4 / 5 * 1000)  # in the fence window
    assert m.peek() is None
    return m, provider


def test_failed_renewal_backs_off_instead_of_a_request_per_caller(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m, provider = _fenced_failing(registry, config, fake_clock)
    errors: list[BaseException] = []

    def call() -> None:
        try:
            m.ensure()
        except LeaseExpiredError as exc:
            errors.append(exc)

    threads = [threading.Thread(target=call) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5)
    assert len(errors) == 20
    assert provider.renews == 1
    assert m.stats() == (1, 1)
    fake_clock.advance(BACKOFF_MS - 1)
    with pytest.raises(LeaseExpiredError, match="moments ago"):
        m.ensure()
    assert provider.renews == 1
    fake_clock.advance(1)  # the first caller after the backoff retries
    provider.renew_error = None
    assert m.ensure() is m.peek()  # renewed before the backend deadline
    assert provider.renews == 2
    m.close()


def test_backoff_retry_that_fails_again_backs_off_again(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m, provider = _fenced_failing(registry, config, fake_clock)
    for _ in range(3):
        with pytest.raises(LeaseExpiredError):
            m.ensure()
        with pytest.raises(LeaseExpiredError, match="moments ago"):
            m.ensure()
        fake_clock.advance(BACKOFF_MS)
    assert provider.renews == 3
    m.close()


def test_heartbeat_success_clears_the_backoff(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    m.ensure()
    provider.renew_error = ProviderError("backend down")
    fake_clock.advance(TTL * 4 / 5 * 1000 - 1000)  # just before the fence
    with pytest.raises(LeaseExpiredError):
        fake_clock.advance(1000)
        m.ensure()
    provider.renew_error = None
    m.tick()  # renewal due: succeeds and installs a fresh lease
    fake_clock.advance(TTL * 4 / 5 * 1000)  # fenced again, backoff long over
    lease = m.ensure()
    assert lease is m.peek()
    m.close()


def test_backoff_is_reset_in_a_forked_child(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    m, provider = _fenced_failing(registry, config, fake_clock)
    with pytest.raises(LeaseExpiredError):
        m.ensure()
    m.after_fork_in_child()
    provider.renew_error = None
    assert m.ensure() is m.peek()  # acquires at once, no backoff
    m.close()


async def test_async_failed_renewal_backs_off(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    provider = AsyncMemoryProvider(inner)
    m = _manager(provider, config, fake_clock)
    await m.aensure()
    inner.fail_renew = True
    fake_clock.advance(TTL * 4 / 5 * 1000)
    results = await asyncio.gather(
        *(m.aensure() for _ in range(20)), return_exceptions=True
    )
    assert all(isinstance(r, LeaseExpiredError) for r in results)
    assert provider.renews == 1
    fake_clock.advance(BACKOFF_MS)
    inner.fail_renew = False
    lease = await m.aensure()
    assert provider.renews == 2 and lease is m.peek()
    await m.aclose()


# -- review 2: close during acquire, interrupted releases, more backoff ---------


def test_close_during_a_slow_skip_loop_leaks_no_lease(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    poisoner = registry.provider(ttl_s=TTL)
    poisoned = [poisoner.acquire(config) for _ in range(3)]
    for lease in poisoned:
        poisoner.release(lease, fake_clock.now_ms() + TEN_YEARS_MS)
    inner = registry.provider(ttl_s=TTL)

    class Slow:
        def acquire(self, c: SnowflakeConfig) -> Lease:
            time.sleep(0.25)
            return inner.acquire(c)

        def renew(self, lease: Lease, ts: int) -> Lease:
            return inner.renew(lease, ts)

        def release(self, lease: Lease, ts: int) -> None:
            inner.release(lease, ts)

    m = LeaseManager(
        Slow(),  # type: ignore[arg-type]
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: None,
    )
    monkeypatch.setattr(lease_mod, "_CLOSE_TIMEOUT_MIN_S", 0.3)
    out: list[BaseException | Lease] = []

    def run() -> None:
        try:
            out.append(m.ensure())
        except BaseException as exc:
            out.append(exc)

    t = threading.Thread(target=run)
    t.start()
    time.sleep(0.05)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        m.close()
    t.join(5)
    assert len(out) == 1 and isinstance(out[0], RuntimeError)
    assert m.peek() is None
    assert not any(registry.holder(slot) for slot in range(8))


def test_close_while_acquiring_releases_the_new_lease(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    provider.acquire_gate = threading.Event()
    m = _manager(provider, config, fake_clock)
    monkeypatch.setattr(lease_mod, "_CLOSE_TIMEOUT_MIN_S", 0.05)
    out: list[BaseException | Lease] = []

    def run() -> None:
        try:
            out.append(m.ensure())
        except BaseException as exc:
            out.append(exc)

    t = threading.Thread(target=run)
    t.start()
    time.sleep(0.05)
    with pytest.warns(RuntimeWarning, match="releasing the lease anyway"):
        m.close()  # gives up waiting for the acquire
    provider.acquire_gate.set()
    t.join(5)
    assert len(out) == 1 and isinstance(out[0], RuntimeError)
    assert registry.holder(0) is None and m.peek() is None


def test_interrupted_release_still_releases_the_other_suspect_leases(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=2)  # 4 slots
    poisoner = registry.provider(ttl_s=TTL)
    leases = [poisoner.acquire(config) for _ in range(4)]
    for lease in leases:
        poisoner.release(lease, fake_clock.now_ms() + TEN_YEARS_MS)
    inner = registry.provider(ttl_s=TTL)
    calls: list[int] = []

    class Interrupting:
        def acquire(self, c: SnowflakeConfig) -> Lease:
            return inner.acquire(c)

        def renew(self, lease: Lease, ts: int) -> Lease:
            return inner.renew(lease, ts)

        def release(self, lease: Lease, ts: int) -> None:
            calls.append(_slot(lease))
            if len(calls) == 1:
                raise KeyboardInterrupt
            inner.release(lease, ts)

    m = LeaseManager(
        Interrupting(),  # type: ignore[arg-type]
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: None,
    )
    with pytest.raises(KeyboardInterrupt):
        m.ensure()
    assert len(calls) == 4  # every held suspect lease got its release
    assert [registry.holder(s) is None for s in range(4)].count(False) == 1


async def test_async_double_cancel_still_releases_suspect_leases(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    poisoner = registry.provider(ttl_s=TTL)
    leases = [poisoner.acquire(config) for _ in range(2)]
    for lease in leases:
        poisoner.release(lease, fake_clock.now_ms() + TEN_YEARS_MS)
    bad = {_slot(lease) for lease in leases}
    inner = registry.provider(ttl_s=TTL)
    blocked = threading.Event()
    gate = threading.Event()

    class Slow:
        async def acquire(self, c: SnowflakeConfig) -> Lease:
            lease = inner.acquire(c)
            if _slot(lease) not in bad:
                blocked.set()
                while not gate.is_set():
                    await asyncio.sleep(0.005)
            return lease

        async def renew(self, lease: Lease, ts: int) -> Lease:
            return inner.renew(lease, ts)

        async def release(self, lease: Lease, ts: int) -> None:
            await asyncio.sleep(0.01)
            inner.release(lease, ts)

    m = LeaseManager(
        Slow(),  # type: ignore[arg-type]
        config,
        fake_clock,
        heartbeat=False,
        on_suspect_floor=lambda lease, ahead: None,
    )
    task = asyncio.create_task(m.aensure())
    assert await asyncio.to_thread(blocked.wait, 5)
    task.cancel()  # the caller goes away; the acquire runs on
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    gate.set()
    deadline = time.monotonic() + 5
    while m.peek() is None and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    # The clean lease was installed (close releases it); suspects released.
    held = m.peek()
    assert held is not None and _slot(held) not in bad
    assert all(registry.holder(slot) is None for slot in bad)
    await m.aclose()
    assert registry.holder(_slot(held)) is None


async def test_async_close_after_acquire_releases_the_new_lease(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    inner = registry.provider(ttl_s=TTL)
    started = threading.Event()
    gate = threading.Event()

    class Gated:
        async def acquire(self, c: SnowflakeConfig) -> Lease:
            started.set()
            while not gate.is_set():
                await asyncio.sleep(0.005)
            return inner.acquire(c)

        async def renew(self, lease: Lease, ts: int) -> Lease:
            return inner.renew(lease, ts)

        async def release(self, lease: Lease, ts: int) -> None:
            inner.release(lease, ts)

    m = _manager(Gated(), config, fake_clock)
    task = asyncio.create_task(m.aensure())
    assert await asyncio.to_thread(started.wait, 5)
    m._closed = True  # what close() from another thread does first
    gate.set()
    with pytest.raises(RuntimeError, match="closed"):
        await task
    assert registry.holder(0) is None and m.peek() is None


def test_failed_acquire_backs_off(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)  # one slot
    registry.provider(ttl_s=TTL).acquire(config)
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    for _ in range(20):
        with pytest.raises(NoWorkerIdAvailableError):
            m.ensure()
    assert provider.acquires == 1
    with pytest.raises(NoWorkerIdAvailableError) as info:
        m.ensure()
    assert isinstance(info.value.__cause__, NoWorkerIdAvailableError)
    fake_clock.advance(250)
    with pytest.raises(NoWorkerIdAvailableError):
        m.ensure()
    assert provider.acquires == 2


def test_failed_acquire_backoff_keeps_provider_error_type(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    class Down:
        def acquire(self, c: SnowflakeConfig) -> Lease:
            raise ProviderError("backend down")

    m = _manager(Down(), config, fake_clock)
    with pytest.raises(ProviderError, match="backend down"):
        m.ensure()
    with pytest.raises(ProviderError, match="moments ago"):
        m.ensure()


async def test_async_failed_acquire_backs_off(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    registry.provider(ttl_s=TTL).acquire(config)
    calls: list[int] = []

    class Full:
        async def acquire(self, c: SnowflakeConfig) -> Lease:
            calls.append(1)
            raise NoWorkerIdAvailableError("full")

    m = _manager(Full(), config, fake_clock)
    for _ in range(5):
        with pytest.raises(NoWorkerIdAvailableError):
            await m.aensure()
    assert len(calls) == 1


def test_generator_passes_suspect_floor_options(
    registry: MemoryRegistry, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    from snowflakekit import SnowflakeGenerator

    bad = _poison(registry, config, 60_000)  # within a 120 s bound
    seen: list[int] = []
    gen = SnowflakeGenerator(
        config,
        worker_ids=registry.provider(ttl_s=TTL),
        clock=fake_clock,
        max_floor_ahead_ms=120_000,
        max_floor_skips=0,
        on_suspect_floor=lambda lease, ahead: seen.append(ahead),
    )
    try:
        manager = gen._holder
        assert isinstance(manager, LeaseManager)
        assert manager._max_floor_skips == 0
        assert manager._on_suspect_floor is not None
        gen.start()
        assert gen.worker_id == bad and seen == []  # 60 s ahead is accepted
    finally:
        gen.close()
    with pytest.raises(ValueError):
        SnowflakeGenerator(
            config, worker_ids=registry.provider(ttl_s=TTL), max_floor_skips=-1
        )


# -- logging ----------------------------------------------------------------------


def _levels(caplog: pytest.LogCaptureFixture) -> list[int]:
    return [r.levelno for r in caplog.records if r.name == "snowflakekit"]


def _logged(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> tuple[LeaseManager, CountingProvider]:
    caplog.set_level(logging.DEBUG, logger="snowflakekit")
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    return _manager(provider, config, fake_clock), provider


def test_logger_has_a_null_handler() -> None:
    handlers = logging.getLogger("snowflakekit").handlers
    assert any(isinstance(h, logging.NullHandler) for h in handlers)


def test_healthy_lifecycle_logs_nothing(
    registry: MemoryRegistry,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="snowflakekit")
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    gen = SnowflakeGenerator(worker_ids=provider, clock=fake_clock)
    manager = gen._holder
    assert isinstance(manager, LeaseManager)
    gen.next_id()
    for _ in range(3):
        fake_clock.advance(10_000)
        manager.tick()
        for _ in range(100):
            gen.next_id()
        gen.next_ids(1000)
    gen.close()
    assert provider.renews >= 3
    assert _levels(caplog) == []


def test_outage_logs_one_warning_one_error_one_info(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    lease = m.ensure()
    for outage in (1, 2):
        caplog.clear()
        provider.renew_error = ProviderError("backend down")
        fake_clock.advance(10_000)
        m.tick()
        fake_clock.advance(5_000)
        m.tick()
        assert _levels(caplog) == [logging.WARNING], outage
        fake_clock.advance(10_000)  # 25 s: fenced
        m.tick()
        m.tick()
        with pytest.raises(LeaseExpiredError):
            m.ensure()
        with pytest.raises(LeaseExpiredError):
            m.ensure()  # backing off
        assert _levels(caplog) == [logging.WARNING, logging.ERROR], outage
        provider.renew_error = None
        m.tick()
        m.tick()
        expected = [logging.WARNING, logging.ERROR, logging.INFO]
        assert _levels(caplog) == expected, outage
        warning, error, info = [r.getMessage() for r in caplog.records]
        for message in (warning, error):
            assert f"node {lease.node_id}" in message
            assert f"worker {lease.worker_id}" in message
            assert "ProviderError: backend down" in message
        assert "until the lease is fenced" in warning and "retrying" in warning
        assert f"worker {lease.worker_id}" in info
        for record in caplog.records:
            assert repr(lease.token) not in record.getMessage()
            assert lease.token not in record.args  # type: ignore[operator]
    m.close()


def test_lost_lease_in_tick_logs_error_then_info(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    m.ensure()
    provider.renew_error = LeaseLostError("taken over")
    fake_clock.advance(10_000)
    m.tick()
    m.tick()
    assert _levels(caplog) == [logging.ERROR]
    assert "LeaseLostError: taken over" in caplog.records[0].getMessage()
    m.ensure()
    assert _levels(caplog) == [logging.ERROR, logging.INFO]
    m.close()


def test_lost_lease_in_ensure_logs_error_then_info(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    m.ensure()
    provider.renew_error = LeaseLostError("taken over")
    fake_clock.advance(25_000)
    m.ensure()
    assert _levels(caplog) == [logging.ERROR, logging.INFO]
    m.close()


def test_failed_reacquire_adds_no_second_error(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    m.ensure()
    provider.renew_error = LeaseLostError("taken over")
    with monkeypatch.context() as patch:
        patch.setattr(provider, "acquire", mock.Mock(side_effect=ProviderError("no")))
        fake_clock.advance(25_000)
        with pytest.raises(ProviderError):
            m.ensure()
        fake_clock.advance(BACKOFF_MS)
        with pytest.raises(ProviderError):
            m.ensure()
    assert _levels(caplog) == [logging.ERROR]
    fake_clock.advance(BACKOFF_MS)
    m.ensure()
    assert _levels(caplog) == [logging.ERROR, logging.INFO]
    m.close()


def test_failed_first_acquire_logs_nothing(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    with monkeypatch.context() as patch:
        patch.setattr(provider, "acquire", mock.Mock(side_effect=ProviderError("no")))
        with pytest.raises(ProviderError):
            m.ensure()
    fake_clock.advance(BACKOFF_MS)
    m.ensure()
    assert _levels(caplog) == []
    m.close()


@pytest.mark.parametrize("path", ["tick", "ensure", "acquire"])
def test_lease_arriving_fenced_logs_error_then_info(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
    path: str,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    if path == "acquire":
        provider.acquire_latency_s = 25.0
        with pytest.raises(LeaseExpiredError):
            m.ensure()
    else:
        m.ensure()
        provider.renew_latency_s = 25.0
        if path == "tick":
            fake_clock.advance(10_000)
            m.tick()
        else:
            fake_clock.advance(25_000)
            with pytest.raises(LeaseExpiredError):
                m.ensure()
    assert _levels(caplog) == [logging.ERROR]
    provider.renew_latency_s = 0.0
    fake_clock.advance(BACKOFF_MS)
    m.ensure()
    assert _levels(caplog) == [logging.ERROR, logging.INFO]
    m.close()


def test_close_during_a_failing_renewal_logs_nothing(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lease_mod, "_CLOSE_TIMEOUT_MIN_S", 0.05)
    m, provider = _logged(registry, config, fake_clock, caplog)
    m.ensure()

    def renew(lease: Lease, last_timestamp_ms: int) -> Lease:
        m._closed = True  # what close() from another thread does first
        raise ProviderError("backend down")

    monkeypatch.setattr(provider, "renew", renew)
    fake_clock.advance(10_000)
    m.tick()
    assert _levels(caplog) == []
    m.close()
    assert _levels(caplog) == []


class _Handler(logging.Handler):
    def __init__(self, on_record: Callable[[], None]) -> None:
        super().__init__()
        self.on_record = on_record

    def emit(self, record: logging.LogRecord) -> None:
        self.on_record()


@pytest.fixture
def add_handler(caplog: pytest.LogCaptureFixture):  # type: ignore[no-untyped-def]
    logger = logging.getLogger("snowflakekit")
    caplog.set_level(logging.DEBUG, logger="snowflakekit")
    added: list[logging.Handler] = []

    def add(on_record: Callable[[], None]) -> None:
        added.append(_Handler(on_record))
        logger.addHandler(added[-1])

    yield add
    for handler in added:
        logger.removeHandler(handler)


def test_records_are_emitted_without_the_lock(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    add_handler: Callable[[Callable[[], None]], None],
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    m = _manager(provider, config, fake_clock)
    locked: list[bool] = []
    add_handler(lambda: locked.append(m._lock.locked()))
    m.ensure()
    provider.renew_error = ProviderError("down")
    fake_clock.advance(10_000)
    m.tick()  # WARNING
    fake_clock.advance(15_000)
    with pytest.raises(LeaseExpiredError):
        m.ensure()  # ERROR
    provider.renew_error = None
    fake_clock.advance(BACKOFF_MS)
    m.ensure()  # INFO
    provider.renew_error = LeaseLostError("lost")
    fake_clock.advance(25_000)
    m.ensure()  # ERROR, INFO
    assert locked == [False] * 5
    m.close()


def test_raising_log_handler_breaks_nothing(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    add_handler: Callable[[Callable[[], None]], None],
) -> None:
    provider = CountingProvider(registry.provider(ttl_s=TTL), fake_clock)
    failures: list[BaseException] = []
    m = _manager(provider, config, fake_clock, on_renew_failure=failures.append)
    calls: list[int] = []

    def boom() -> None:
        calls.append(1)
        raise ValueError("broken handler")

    add_handler(boom)
    m.ensure()
    provider.renew_error = ProviderError("down")
    fake_clock.advance(10_000)
    assert m._tick() is False
    assert len(failures) == 1
    provider.renew_error = LeaseLostError("lost")
    fake_clock.advance(15_000)
    assert m.ensure() is m.peek()
    assert len(failures) == 2
    assert len(calls) == 3  # WARNING, ERROR, INFO
    m.close()


def test_fork_resets_the_outage_state(
    registry: MemoryRegistry,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    m, provider = _logged(registry, config, fake_clock, caplog)
    m.ensure()
    provider.renew_error = ProviderError("down")
    fake_clock.advance(10_000)
    m.tick()
    m.after_fork_in_child()
    caplog.clear()
    provider.renew_error = None
    m.ensure()
    assert _levels(caplog) == []
    provider.renew_error = ProviderError("down")
    fake_clock.advance(10_000)
    m.tick()
    assert _levels(caplog) == [logging.WARNING]
    m.close()
