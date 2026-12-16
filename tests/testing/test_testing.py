"""Tests for MemoryRegistry, MemoryProvider and the provider conformance suite."""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import replace

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import (
    AsyncWorkerIdProvider,
    Lease,
    SlotTarget,
    WorkerIdProvider,
    slot_capacity,
)
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.testing import (
    FakeClock,
    MemoryProvider,
    MemoryRegistry,
    aprovider_conformance,
    provider_conformance,
)

# 2 nodes x 4 workers = 8 combined slots.
SMALL = SnowflakeConfig(
    time_bits=41, node_bits=1, worker_bits=2, sequence_bits=19, node_id=1, worker_id=3
)


@pytest.fixture
def registry(fake_clock: FakeClock) -> MemoryRegistry:
    return MemoryRegistry(fake_clock)


# --- MemoryRegistry / MemoryProvider ---------------------------------------


def test_provider_implements_protocol(registry: MemoryRegistry) -> None:
    assert isinstance(registry.provider(), WorkerIdProvider)


def test_acquire_takes_lowest_free_slot(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    p = registry.provider(ttl_s=10.0)
    a = p.acquire(SMALL)
    b = p.acquire(SMALL)
    assert (a.node_id, a.worker_id) == (0, 0)
    assert (b.node_id, b.worker_id) == (0, 1)
    assert a.ttl_s == 10.0
    assert a.expires_at == fake_clock.monotonic() + 10.0
    assert a.last_timestamp_ms is None
    assert registry.holder(0) is a.token
    assert registry.holder(1) is b.token
    assert registry.holder(2) is None


@pytest.mark.parametrize(
    ("target", "expected"),
    [("worker", [(1, 0), (1, 1)]), ("node", [(0, 3), (1, 3)])],
)
def test_targets_split_slots(
    registry: MemoryRegistry, target: SlotTarget, expected: list[tuple[int, int]]
) -> None:
    p = registry.provider(target=target)
    got = [
        (lease.node_id, lease.worker_id)
        for lease in (p.acquire(SMALL), p.acquire(SMALL))
    ]
    assert got == expected


def test_full_raises(registry: MemoryRegistry) -> None:
    p = registry.provider(target="node")
    p.acquire(SMALL)
    p.acquire(SMALL)
    with pytest.raises(NoWorkerIdAvailableError):
        p.acquire(SMALL)


def test_targets_are_independent(registry: MemoryRegistry) -> None:
    node = registry.provider(target="node").acquire(SMALL)
    worker = registry.provider(target="worker").acquire(SMALL)
    assert registry.holder(0, target="node") is node.token
    assert registry.holder(0, target="worker") is worker.token
    with pytest.raises(ValueError, match="several targets"):
        registry.holder(0)


def test_ttl_expiry_frees_slot(registry: MemoryRegistry, fake_clock: FakeClock) -> None:
    p = registry.provider(ttl_s=5.0, target="node")
    a = p.acquire(SMALL)
    p.acquire(SMALL)
    fake_clock.advance(4_999)
    with pytest.raises(NoWorkerIdAvailableError):
        p.acquire(SMALL)
    fake_clock.advance(1)
    assert registry.holder(0) is None
    c = p.acquire(SMALL)
    assert (c.node_id, c.worker_id) == (a.node_id, a.worker_id)
    with pytest.raises(LeaseLostError):
        p.renew(a, 1)


def test_renew_extends_and_stores_max(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    p = registry.provider(ttl_s=5.0)
    a = p.acquire(SMALL)
    fake_clock.advance(3_000)
    b = p.renew(a, 100)
    assert b.expires_at == fake_clock.monotonic() + 5.0
    assert b.token is a.token
    p.renew(b, 50)
    assert registry.last_timestamp(0) == 100
    fake_clock.advance(4_000)  # past a's original deadline, within b's
    p.renew(b, 200)
    assert registry.last_timestamp(0) == 200


def test_fail_renew_raises_provider_error(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    p = registry.provider(ttl_s=5.0, fail_renew=True)
    a = p.acquire(SMALL)
    with pytest.raises(ProviderError):
        p.renew(a, 100)
    assert registry.last_timestamp(0) is None
    p.fail_renew = False
    assert p.renew(a, 100).expires_at == fake_clock.monotonic() + 5.0


def test_expire_then_takeover(registry: MemoryRegistry) -> None:
    p = registry.provider()
    a = p.acquire(SMALL)
    p.renew(a, 123)
    registry.expire(a)
    assert registry.holder(0) is None
    b = registry.provider().acquire(SMALL)
    assert b.last_timestamp_ms == 123
    with pytest.raises(LeaseLostError):
        p.renew(a, 1)
    registry.expire(a)  # no longer the owner: no effect
    p.release(a, 500)  # compare-owner: b keeps the slot
    assert registry.holder(0) is b.token
    assert registry.last_timestamp(0) == 500


def test_release_is_idempotent(registry: MemoryRegistry) -> None:
    p = registry.provider()
    a = p.acquire(SMALL)
    p.release(a, 10)
    p.release(a, 5)
    assert registry.holder(0) is None
    assert registry.last_timestamp(0) == 10
    assert p.acquire(SMALL).last_timestamp_ms == 10


def test_foreign_lease_rejected(registry: MemoryRegistry) -> None:
    with pytest.raises(TypeError):
        registry.provider().renew(Lease(node_id=0, worker_id=0), 1)
    with pytest.raises(TypeError):
        registry.expire(Lease(node_id=0, worker_id=0))


def test_provider_args_validated(registry: MemoryRegistry) -> None:
    with pytest.raises(ValueError, match="ttl_s"):
        registry.provider(ttl_s=0)
    with pytest.raises(ValueError, match="target"):
        registry.provider(target="bogus")  # type: ignore[arg-type]


def test_concurrent_acquire_distinct(registry: MemoryRegistry) -> None:
    config = SnowflakeConfig()  # 1024 combined slots
    leases: list[Lease] = []
    lock = threading.Lock()

    def worker() -> None:
        p = registry.provider()
        got = [p.acquire(config) for _ in range(64)]
        with lock:
            leases.extend(got)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    pairs = {(lease.node_id, lease.worker_id) for lease in leases}
    assert len(pairs) == len(leases) == slot_capacity(config, "combined")
    with pytest.raises(NoWorkerIdAvailableError):
        registry.provider().acquire(config)


# --- conformance: MemoryProvider passes -----------------------------------


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_memory_provider_conforms(
    registry: MemoryRegistry, fake_clock: FakeClock, target: SlotTarget
) -> None:
    provider_conformance(
        lambda: registry.provider(target=target),
        config=SMALL,
        force_expire=registry.expire,
        capacity=slot_capacity(SMALL, target),
        clock=fake_clock,
    )
    # The suite released everything it held.
    assert all(registry.holder(s, target=target) is None for s in range(8))


def test_memory_provider_conforms_system_clock() -> None:
    registry = MemoryRegistry(SystemClock())
    provider_conformance(
        registry.provider, config=SMALL, force_expire=registry.expire, capacity=8
    )


# --- conformance: async ----------------------------------------------------


class AsyncMemoryProvider:
    """Async wrapper around a MemoryProvider."""

    def __init__(self, inner: MemoryProvider) -> None:
        self.inner = inner

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        return self.inner.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return self.inner.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.inner.release(lease, last_timestamp_ms)


async def test_async_conformance_sync_expire(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    assert isinstance(AsyncMemoryProvider(registry.provider()), AsyncWorkerIdProvider)
    await aprovider_conformance(
        lambda: AsyncMemoryProvider(registry.provider()),
        config=SMALL,
        force_expire=registry.expire,
        capacity=8,
        clock=fake_clock,
    )


async def test_async_conformance_async_expire(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    calls: list[Lease] = []

    async def expire(lease: Lease) -> None:
        calls.append(lease)
        registry.expire(lease)

    await aprovider_conformance(
        lambda: AsyncMemoryProvider(registry.provider(target="worker")),
        config=SMALL,
        force_expire=expire,
        capacity=4,
        clock=fake_clock,
    )
    assert len(calls) == 1


async def test_async_conformance_detects_broken(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    with pytest.raises(AssertionError, match="already held"):
        await aprovider_conformance(
            lambda: AsyncMemoryProvider(Broken(registry, duplicates=True)),
            config=SMALL,
            force_expire=registry.expire,
            capacity=8,
            clock=fake_clock,
        )


# --- conformance: broken providers fail -------------------------------------


class Broken(MemoryProvider):
    """A MemoryProvider with one deliberate contract violation."""

    def __init__(self, registry: MemoryRegistry, **faults: bool) -> None:
        super().__init__(registry, ttl_s=30.0, target="combined")
        self.faults = faults

    def acquire(self, config: SnowflakeConfig) -> Lease:
        lease = super().acquire(config)
        if self.faults.get("duplicates"):
            return replace(lease, node_id=0, worker_id=0)
        if self.faults.get("out_of_range"):
            return replace(lease, worker_id=config.max_worker_id + 1)
        if self.faults.get("late_deadline"):
            assert lease.expires_at is not None
            return replace(lease, expires_at=lease.expires_at + 1)
        if self.faults.get("no_ttl"):
            return replace(lease, ttl_s=None)
        if self.faults.get("forgets_last_ts"):
            return replace(lease, last_timestamp_ms=None)
        return lease

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        if self.faults.get("renew_ignores_owner"):
            try:
                return super().renew(lease, last_timestamp_ms)
            except LeaseLostError:
                return lease
        if self.faults.get("renew_other_error"):
            try:
                return super().renew(lease, last_timestamp_ms)
            except LeaseLostError as exc:
                raise ProviderError("boom") from exc
        renewed = super().renew(lease, last_timestamp_ms)
        if self.faults.get("renew_changes_ids"):
            return replace(renewed, worker_id=renewed.worker_id ^ 1)
        return renewed

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        reg = self.registry
        key = (self.target, _slot_of(lease))
        if self.faults.get("release_ignores_owner"):
            with reg._lock:
                reg._held.pop(key, None)
            return
        if self.faults.get("release_overwrites_ts"):
            super().release(lease, last_timestamp_ms)
            with reg._lock:
                reg._last_ts[key] = last_timestamp_ms
            return
        if self.faults.get("release_not_idempotent") and reg.holder(key[1]) is None:
            raise ProviderError("already released")
        super().release(lease, last_timestamp_ms)


def _slot_of(lease: Lease) -> int:
    slot = getattr(lease.token, "slot", None)
    assert isinstance(slot, int)
    return slot


class NeverFull(MemoryProvider):
    """Hands out a fresh lease beyond capacity instead of raising."""

    def __init__(self, registry: MemoryRegistry) -> None:
        super().__init__(registry, ttl_s=30.0, target="combined")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        try:
            return super().acquire(config)
        except NoWorkerIdAvailableError:
            return Lease(node_id=0, worker_id=0, token=None)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        if lease.token is not None:
            super().release(lease, last_timestamp_ms)


@pytest.mark.parametrize(
    ("fault", "match"),
    [
        ("duplicates", "already held"),
        ("out_of_range", "worker_id=.*outside"),
        ("late_deadline", "later than monotonic"),
        ("no_ttl", "ttl_s=None"),
        ("forgets_last_ts", "takeover last_timestamp_ms=None"),
        ("renew_ignores_owner", "renew of a taken-over lease succeeded"),
        ("renew_other_error", "expected LeaseLostError"),
        ("renew_changes_ids", "renew changed the IDs"),
        ("release_ignores_owner", "after the old holder released"),
        ("release_overwrites_ts", "lowered last_timestamp_ms"),
        ("release_not_idempotent", "second release"),
    ],
)
def test_conformance_detects(
    registry: MemoryRegistry, fake_clock: FakeClock, fault: str, match: str
) -> None:
    with pytest.raises(AssertionError, match=match):
        provider_conformance(
            lambda: Broken(registry, **{fault: True}),
            config=SMALL,
            force_expire=registry.expire,
            capacity=8,
            clock=fake_clock,
        )


def test_conformance_detects_never_full(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    with pytest.raises(AssertionError, match="expected NoWorkerIdAvailableError"):
        provider_conformance(
            lambda: NeverFull(registry),
            config=SMALL,
            force_expire=registry.expire,
            capacity=8,
            clock=fake_clock,
        )
    # The suite released the leases it held, including the bogus extra one.
    assert all(registry.holder(s) is None for s in range(8))


def test_conformance_detects_wrong_capacity(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    with pytest.raises(AssertionError, match="expected NoWorkerIdAvailableError"):
        provider_conformance(
            registry.provider,
            config=SMALL,
            force_expire=registry.expire,
            capacity=7,
            clock=fake_clock,
        )


def test_conformance_detects_ineffective_force_expire(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    with pytest.raises(AssertionError, match="after force_expire found every slot"):
        provider_conformance(
            registry.provider,
            config=SMALL,
            force_expire=lambda lease: None,
            capacity=8,
            clock=fake_clock,
        )


def test_conformance_wrong_clock_fails(registry: MemoryRegistry) -> None:
    # The registry runs on a FakeClock; checking against the real clock
    # shows the deadline check is live.
    with pytest.raises(AssertionError, match="expires_at"):
        provider_conformance(
            registry.provider,
            config=SMALL,
            force_expire=registry.expire,
            capacity=8,
        )


def test_conformance_argument_errors(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    with pytest.raises(ValueError, match="capacity"):
        provider_conformance(
            registry.provider,
            config=SMALL,
            force_expire=registry.expire,
            capacity=0,
            clock=fake_clock,
        )

    async def async_expire(lease: Lease) -> None:
        registry.expire(lease)

    with pytest.raises(TypeError, match="must be sync"):
        provider_conformance(
            registry.provider,
            config=SMALL,
            force_expire=async_expire,  # type: ignore[arg-type]
            capacity=8,
            clock=fake_clock,
        )


# --- conformance: advance (S5.12) -------------------------------------------


class EarlyFree(MemoryProvider):
    """Reports expires_at = before + ttl_s but its backend frees at ttl_s / 2."""

    def __init__(self, registry: MemoryRegistry) -> None:
        super().__init__(registry, ttl_s=10.0, target="worker")

    def _shorten(self, lease: Lease) -> None:
        token = lease.token
        entry = self.registry._held[("worker", token.slot)]  # type: ignore[attr-defined]
        entry.expires_at -= 5

    def acquire(self, config: SnowflakeConfig) -> Lease:
        lease = super().acquire(config)
        self._shorten(lease)
        return lease

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        renewed = super().renew(lease, last_timestamp_ms)
        self._shorten(renewed)
        return renewed


def test_conformance_advance_catches_early_free(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    def run(advance: Callable[[float], None] | None) -> None:
        provider_conformance(
            lambda: EarlyFree(registry),
            config=SMALL,
            force_expire=registry.expire,
            capacity=4,
            clock=fake_clock,
            advance=advance,
        )

    run(None)  # without advance the bug goes unnoticed
    with pytest.raises(AssertionError, match="just before the deadline"):
        run(lambda s: fake_clock.advance(s * 1000))


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_memory_provider_conforms_with_advance(
    registry: MemoryRegistry, fake_clock: FakeClock, target: SlotTarget
) -> None:
    provider_conformance(
        lambda: registry.provider(target=target),
        config=SMALL,
        force_expire=registry.expire,
        capacity=slot_capacity(SMALL, target),
        clock=fake_clock,
        advance=lambda s: fake_clock.advance(s * 1000),
    )


async def test_async_conformance_with_advance(
    registry: MemoryRegistry, fake_clock: FakeClock
) -> None:
    await aprovider_conformance(
        lambda: AsyncMemoryProvider(registry.provider()),
        config=SMALL,
        force_expire=registry.expire,
        capacity=8,
        clock=fake_clock,
        advance=lambda s: fake_clock.advance(s * 1000),
    )
    with pytest.raises(AssertionError, match="just before the deadline"):
        await aprovider_conformance(
            lambda: AsyncMemoryProvider(EarlyFree(registry)),
            config=SMALL,
            force_expire=registry.expire,
            capacity=4,
            clock=fake_clock,
            advance=lambda s: fake_clock.advance(s * 1000),
        )
