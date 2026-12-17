"""End to end: generator + LeaseManager + registry across failover (S3.01).

Every test uses a FakeClock, a MemoryRegistry and ``heartbeat=False`` with
manual ``tick()`` calls, so the timeline is fully scripted. The invariant
under test: two generators never issue IDs with the same
``(time unit, node_id, worker_id)``, so no ID is ever issued twice.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from unittest import mock

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    LeaseExpiredError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import generator as gen_mod
from snowflakekit.runtime.lease import LeaseManager
from snowflakekit.testing import FakeClock, MemoryProvider, MemoryRegistry

TTL = 30.0  # renew every 10 s, fence 6 s before expiry
CFG = SnowflakeConfig(node_id=1)


def _gen(
    provider: object, clock: FakeClock, config: SnowflakeConfig = CFG
) -> tuple[SnowflakeGenerator, LeaseManager]:
    """A generator whose LeaseManager has no heartbeat thread."""
    manager = LeaseManager(provider, config, clock, heartbeat=False)  # type: ignore[arg-type]
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (manager, False)):
        gen = SnowflakeGenerator(config, worker_ids=provider, clock=clock)  # type: ignore[arg-type]
    return gen, manager


def _key(gen: SnowflakeGenerator, snowflake_id: int) -> tuple[int, int, int]:
    info = gen.parse(snowflake_id)
    return info.timestamp_ms, info.node_id, info.worker_id


def _units(gen: SnowflakeGenerator, ids: list[int]) -> set[tuple[int, int, int]]:
    return {_key(gen, i) for i in ids}


def _current(manager: LeaseManager) -> Lease:
    lease = manager.peek()
    assert lease is not None
    return lease


# -- scripted failover --------------------------------------------------------


def test_failover_fences_before_expiry_and_never_overlaps(
    fake_clock: FakeClock,
) -> None:
    registry = MemoryRegistry(fake_clock)
    prov_a = registry.provider(ttl_s=TTL, target="worker")
    prov_b = registry.provider(ttl_s=TTL, target="worker")
    gen_a, man_a = _gen(prov_a, fake_clock)
    gen_b, _ = _gen(prov_b, fake_clock)
    a_ids: list[int] = []
    b_ids: list[int] = []

    # t = 0: A takes slot 0.
    a_ids += gen_a.next_ids(500)
    lease_a = _current(man_a)
    assert gen_a.worker_id == 0

    # t = 10 s: a successful renew stores A's last timestamp.
    fake_clock.advance(10_000)
    a_ids += [gen_a.next_id() for _ in range(100)]
    man_a.tick()
    stored = registry.last_timestamp(0, target="worker")
    assert stored == gen_a.parse(a_ids[-1]).timestamp_ms

    # The backend stops answering A. Deadline: 10 + 30 = 40 s; fence at 34 s.
    prov_a.fail_renew = True
    fake_clock.advance(10_000)  # t = 20 s
    man_a.tick()
    assert gen_a.stats().lease_renew_failures == 1
    a_ids += gen_a.next_ids(300)  # still before the fence
    fake_clock.advance(13_999)  # t = 33.999 s
    a_ids += [gen_a.next_id()]
    fake_clock.advance(1)  # t = 34 s: fenced

    # A stops issuing while the registry still says A owns the slot.
    with pytest.raises(LeaseExpiredError):
        gen_a.next_id()
    with pytest.raises(LeaseExpiredError):
        gen_a.next_ids(5)
    assert registry.holder(0, target="worker") is lease_a.token

    # B cannot have slot 0 yet: it gets slot 1.
    fake_clock.advance(1_000)  # t = 35 s
    b_ids += gen_b.next_ids(100)
    assert gen_b.worker_id == 1
    gen_b.close()

    # t = 40 s: the registry expires A's slot; a new B takes slot 0 and
    # inherits the last timestamp A stored.
    fake_clock.advance(5_000)
    assert registry.holder(0, target="worker") is None
    gen_b2, man_b2 = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    b_ids += [gen_b2.next_id() for _ in range(200)]
    lease_b2 = _current(man_b2)
    assert gen_b2.worker_id == 0
    assert lease_b2.last_timestamp_ms == stored

    # The backend is back: A learns it lost slot 0 and moves to slot 1.
    prov_a.fail_renew = False
    a_ids += gen_a.next_ids(200)
    assert gen_a.worker_id == 1
    assert gen_a.stats().lease_acquisitions == 2
    with pytest.raises(LeaseLostError):
        prov_a.renew(lease_a, 0)

    # No (unit, node, worker) is shared, so every ID is unique.
    a_keys = _units(gen_a, a_ids)
    b_keys = _units(gen_a, b_ids)
    assert a_keys.isdisjoint(b_keys)
    assert len(set(a_ids) | set(b_ids)) == len(a_ids) + len(b_ids)
    assert a_ids == sorted(a_ids)  # the switch to slot 1 kept A increasing
    a_on_0 = [i for i in a_ids if gen_a.parse(i).worker_id == 0]
    b_on_0 = [i for i in b_ids if gen_a.parse(i).worker_id == 0]
    assert max(a_on_0) < min(b_on_0)
    gen_a.close()
    gen_b2.close()


def test_inherited_timestamp_ahead_of_clock_is_respected(
    fake_clock: FakeClock,
) -> None:
    """B's wall clock is behind A's: B waits until past A's last ID."""
    registry = MemoryRegistry(fake_clock)
    gen_a, _ = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    fake_clock.advance(100)
    a_ids = gen_a.next_ids(1_000)
    gen_a.close()  # release stores A's last timestamp
    last_a = gen_a.parse(a_ids[-1]).timestamp_ms
    assert registry.last_timestamp(0, target="worker") == last_a

    fake_clock.set_ms(fake_clock.now_ms() - 8)  # within max_backwards_ms
    gen_b, man_b = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    b_id = gen_b.next_id()
    assert _current(man_b).last_timestamp_ms == last_a
    assert gen_b.worker_id == 0
    assert gen_b.parse(b_id).timestamp_ms > last_a
    assert fake_clock.sleeps  # B waited for its clock to pass the floor
    gen_b.close()


def test_coarse_time_unit_widens_the_fence() -> None:
    """ttl_s / 5 shorter than one time unit must not let A and B share a unit.

    With 1 s units and ttl_s = 3, ttl_s / 5 = 0.6 s: a lease fenced only
    0.6 s before expiry would let A issue at 2.35 s and B (after expiry at
    3 s) in the same second, with B's floor stale, i.e. the same IDs.
    """
    epoch = 1_700_000_000_000
    clock = FakeClock(now_ms=1_767_225_600_000)
    cfg = SnowflakeConfig(epoch_ms=epoch, time_unit_ms=1_000, node_id=1)
    registry = MemoryRegistry(clock)
    prov_a = registry.provider(ttl_s=3.0, target="worker")
    clock.advance(700)
    gen_a, _ = _gen(prov_a, clock, cfg)
    a_ids = [gen_a.next_id()]  # t = 0, wall offset 700 ms in the second
    prov_a.fail_renew = True
    clock.advance(1_999)  # t = 1.999 s: before the 1 s fence
    a_ids.append(gen_a.next_id())
    clock.advance(351)  # t = 2.35 s
    with pytest.raises(LeaseExpiredError):
        gen_a.next_id()
    clock.advance(650)  # t = 3 s: the registry expires A's slot
    gen_b, _ = _gen(registry.provider(ttl_s=3.0, target="worker"), clock, cfg)
    b_ids = [gen_b.next_id() for _ in range(5)]
    assert gen_b.worker_id == 0
    assert _units(gen_a, a_ids).isdisjoint(_units(gen_b, b_ids))
    assert set(a_ids).isdisjoint(b_ids)


def test_ttl_shorter_than_a_time_unit_fences_at_once(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(time_unit_ms=1_000)
    gen, _ = _gen(
        MemoryRegistry(fake_clock).provider(ttl_s=1.0, target="worker"),
        fake_clock,
        cfg,
    )
    with pytest.raises(LeaseExpiredError, match="time unit"):
        gen.next_id()


def test_logical_lead_widens_the_fence(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(clock_backwards="logical", max_backwards_ms=2_000)
    gen, man = _gen(
        MemoryRegistry(fake_clock).provider(ttl_s=5.0, target="worker"),
        fake_clock,
        cfg,
    )
    gen.next_id()
    # ttl_s / 5 = 1 s, but the logical lead is 2 s (+ 1 ms unit).
    fake_clock.advance(2_990)
    assert man.peek() is not None
    fake_clock.advance(10)
    assert man.peek() is None


# -- randomized timeline -------------------------------------------------------

_OPS = st.lists(
    st.one_of(
        st.tuples(st.just("issue"), st.integers(0, 2), st.integers(1, 300)),
        st.tuples(st.just("advance"), st.integers(0, 15_000)),
        st.tuples(st.just("advance"), st.integers(0, 400)),
        st.tuples(st.just("tick"), st.integers(0, 2)),
        st.tuples(st.just("fail"), st.integers(0, 2), st.booleans()),
        st.tuples(st.just("restart"), st.integers(0, 2)),
    ),
    max_size=40,
)


@dataclass
class _Actor:
    provider: MemoryProvider
    gen: SnowflakeGenerator
    manager: LeaseManager
    keys: set[tuple[int, int, int]] = field(default_factory=set)


@settings(
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    ops=_OPS,
    policy=st.sampled_from(["wait", "logical"]),
    unit_ms=st.sampled_from([1, 1_000]),
    ttl_s=st.sampled_from([3.0, TTL]),
)
def test_random_timeline_never_reuses_an_id(
    ops: list[tuple[object, ...]], policy: str, unit_ms: int, ttl_s: float
) -> None:
    """Three generators compete for two worker slots on a scripted timeline.

    Slots change hands only the honest way: a holder whose renewals fail is
    fenced, the registry expires its slot at the deadline, and the holder
    learns of the loss (``LeaseLostError``) when the backend answers again.
    A backend that frees a slot early, while the holder still issues IDs,
    is outside the contract and is not modelled here.
    """
    clock = FakeClock()
    cfg = SnowflakeConfig(
        worker_bits=1,
        node_bits=0,
        time_bits=41,
        sequence_bits=4,
        time_unit_ms=unit_ms,
        clock_backwards=policy,  # type: ignore[arg-type]
    )
    registry = MemoryRegistry(clock)

    def new_actor() -> _Actor:
        provider = registry.provider(ttl_s=ttl_s, target="worker")
        gen, manager = _gen(provider, clock, cfg)
        return _Actor(provider, gen, manager)

    actors = [new_actor() for _ in range(3)]
    retired: list[_Actor] = []
    seen: set[int] = set()
    for op in ops:
        kind = op[0]
        if kind == "advance":
            clock.advance(int(op[1]))  # type: ignore[call-overload]
            continue
        actor = actors[int(op[1])]  # type: ignore[call-overload]
        if kind == "issue":
            try:
                ids = actor.gen.next_ids(int(op[2]))  # type: ignore[call-overload]
            except (LeaseExpiredError, NoWorkerIdAvailableError, ProviderError):
                continue
            assert ids == sorted(ids)
            for snowflake_id in ids:
                assert snowflake_id not in seen
                seen.add(snowflake_id)
            actor.keys |= _units(actor.gen, ids)
        elif kind == "tick":
            actor.manager.tick()
        elif kind == "fail":
            actor.provider.fail_renew = bool(op[2])
        else:  # restart
            actor.gen.close()
            retired.append(actor)
            actors[int(op[1])] = new_actor()  # type: ignore[call-overload]

    everyone = actors + retired
    for i, one in enumerate(everyone):
        for other in everyone[i + 1 :]:
            assert one.keys.isdisjoint(other.keys)
    for actor in actors:
        actor.gen.close()


# -- atomic worker switch -----------------------------------------------------


def test_worker_switch_is_atomic_under_threads(fake_clock: FakeClock) -> None:
    """4 threads issue IDs while the lease is lost and re-acquired."""
    registry = MemoryRegistry(fake_clock)
    gen, man = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    gen.start()
    first = _current(man)
    per_thread: list[list[int]] = [[] for _ in range(4)]
    started = threading.Barrier(5)
    switched = threading.Event()
    errors: list[BaseException] = []

    def work(out: list[int]) -> None:
        try:
            started.wait(5)
            # A generous wall-clock deadline, not an ID count: on a slow or
            # busy runner the main thread can be starved of the GIL for a while.
            deadline = time.monotonic() + 60
            while not switched.is_set() or len(out) < 2_000:
                out.append(gen.next_id())
                if time.monotonic() > deadline:
                    raise AssertionError("switch never happened")
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=work, args=(out,)) for out in per_thread]
    for t in threads:
        t.start()
    started.wait(5)
    while sum(map(len, per_thread)) < 4_000 and not errors:
        time.sleep(0.001)  # yield the GIL to the issuing threads
    # Another process takes slot 0 after an early expiry; A's next renew
    # finds out, drops the lease, and the threads re-acquire slot 1.
    registry.expire(first)
    intruder = registry.provider(ttl_s=TTL, target="worker").acquire(CFG)
    assert intruder.worker_id == 0
    fake_clock.advance(10_000)
    man.tick()
    switched.set()
    for t in threads:
        t.join(10)
        assert not t.is_alive()
    assert not errors, errors

    assert gen.worker_id == 1
    assert gen.stats().lease_acquisitions == 2
    all_ids = [i for out in per_thread for i in out]
    assert len(set(all_ids)) == len(all_ids)
    old = [i for i in all_ids if gen.parse(i).worker_id == 0]
    new = [i for i in all_ids if gen.parse(i).worker_id == 1]
    assert old
    assert new
    assert len(old) + len(new) == len(all_ids)
    assert max(old) < min(new)  # nothing issued with worker 0 after the switch
    for out in per_thread:
        assert out == sorted(out)
        workers = [gen.parse(i).worker_id for i in out]
        assert workers == sorted(workers)  # 0 ... 0 1 ... 1
    gen.close()


class _SwapHolder:
    """A holder that swaps in a new lease without bumping ``generation``."""

    def __init__(self) -> None:
        self.lease = Lease(node_id=1, worker_id=3)
        self.generation = 1

    def peek(self) -> Lease | None:
        return self.lease

    def ensure(self) -> Lease:
        return self.lease

    async def aensure(self) -> Lease:
        return self.lease

    def note_issued(self, timestamp_ms: int) -> None:
        pass

    def after_fork_in_child(self) -> None:
        pass

    def close(self) -> None:
        pass

    async def aclose(self) -> None:
        pass

    def stats(self) -> tuple[int, int]:
        return 1, 0


def test_generator_follows_the_peeked_lease_not_the_counter(
    fake_clock: FakeClock,
) -> None:
    """A lease swap seen by ``peek()`` is used at once, whatever ``generation`` says."""
    holder = _SwapHolder()
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (holder, False)):
        gen = SnowflakeGenerator(CFG, worker_ids=_dummy_provider(), clock=fake_clock)
    first = gen.next_id()
    holder.lease = Lease(node_id=1, worker_id=0)  # generation still 1
    second = gen.next_id()
    assert gen.parse(second).worker_id == 0
    assert second > first  # moved to the next unit: still increasing
    assert fake_clock.sleeps


def test_renewed_lease_with_own_timestamp_does_not_skip_a_unit(
    fake_clock: FakeClock,
) -> None:
    holder = _SwapHolder()
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (holder, False)):
        gen = SnowflakeGenerator(CFG, worker_ids=_dummy_provider(), clock=fake_clock)
    first = gen.parse(gen.next_id())
    # A renewal: a new object, same IDs, carrying our own last timestamp.
    holder.lease = Lease(node_id=1, worker_id=3, last_timestamp_ms=first.timestamp_ms)
    second = gen.parse(gen.next_id())
    assert second.timestamp_ms == first.timestamp_ms
    assert second.sequence == first.sequence + 1
    assert not fake_clock.sleeps
    # The same slot again after someone else used it: their later time counts.
    holder.lease = Lease(
        node_id=1, worker_id=3, last_timestamp_ms=first.timestamp_ms + 2
    )
    third = gen.parse(gen.next_id())
    assert third.timestamp_ms > first.timestamp_ms + 2


def _dummy_provider() -> object:
    class _P:
        def acquire(self, config: SnowflakeConfig) -> Lease:
            raise AssertionError

        def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            raise AssertionError

        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            raise AssertionError

    return _P()


# -- close, context managers, async provider ----------------------------------


def test_close_releases_and_stores_last_timestamp(fake_clock: FakeClock) -> None:
    registry = MemoryRegistry(fake_clock)
    gen, man = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    ids = gen.next_ids(5_000)  # spans several ms of sequence waits
    lease = _current(man)
    gen.close()
    gen.close()
    assert registry.holder(lease.worker_id, target="worker") is None
    assert registry.last_timestamp(lease.worker_id, target="worker") == (
        gen.parse(ids[-1]).timestamp_ms
    )
    with pytest.raises(RuntimeError, match="closed"):
        gen.next_id()


def test_with_block_acquires_and_releases(fake_clock: FakeClock) -> None:
    registry = MemoryRegistry(fake_clock)
    gen, man = _gen(registry.provider(ttl_s=TTL, target="worker"), fake_clock)
    with gen as g:
        assert registry.holder(0, target="worker") is _current(man).token
        g.next_id()
    assert registry.holder(0, target="worker") is None
    assert registry.last_timestamp(0, target="worker") is not None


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


@pytest.fixture
def async_setup(
    fake_clock: FakeClock,
) -> Iterator[tuple[MemoryRegistry, MemoryProvider, AsyncMemoryProvider]]:
    registry = MemoryRegistry(fake_clock)
    inner = registry.provider(ttl_s=TTL, target="worker")
    yield registry, inner, AsyncMemoryProvider(inner)


async def test_async_provider_failover(
    fake_clock: FakeClock,
    async_setup: tuple[MemoryRegistry, MemoryProvider, AsyncMemoryProvider],
) -> None:
    registry, inner, provider = async_setup
    gen, man = _gen(provider, fake_clock)
    async with gen:
        a_ids = [await gen.anext_id() for _ in range(100)]
        a_ids += await gen.anext_ids(100)
        lease = _current(man)
        assert gen.worker_id == 0
        # Renewals fail until the fence: A stops before the registry expires it.
        inner.fail_renew = True
        fake_clock.advance(24_000)
        with pytest.raises(LeaseExpiredError):
            await gen.anext_id()
        assert registry.holder(0, target="worker") is lease.token
        # After expiry someone else holds slot 0; A recovers on slot 1.
        fake_clock.advance(6_000)
        other = registry.provider(ttl_s=TTL, target="worker").acquire(CFG)
        assert other.worker_id == 0
        inner.fail_renew = False
        a_ids += await gen.anext_ids(50)
        assert gen.worker_id == 1
    assert registry.holder(1, target="worker") is None  # aclose released it
    assert len(set(a_ids)) == len(a_ids)
    assert a_ids == sorted(a_ids)
