"""The inline fast path of next_id/anext_id, batch runs, fencing and waits."""

from __future__ import annotations

import asyncio
import itertools
import os
import select
import signal
import threading
import time
import warnings
from collections.abc import Callable, Sequence
from unittest import mock

import pytest

from snowflakekit import (
    ClockMovedBackwardsError,
    ForkedGeneratorError,
    SnowflakeConfig,
    SnowflakeGenerator,
)
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import generator as gen_mod
from snowflakekit.runtime.clock import MonotonicClock, SystemClock, sub_ms_reader
from snowflakekit.runtime.lease import LeaseManager
from snowflakekit.testing import FakeClock, MemoryRegistry

# These tests exercise the generator, not worker-ID policy.
pytestmark = pytest.mark.filterwarnings(
    "ignore:no worker ID was set:snowflakekit.errors.InsecureWorkerIdWarning"
)

T0 = 1_767_225_600_000  # FakeClock default, 2026-01-01 UTC
TTL = 30.0  # fence 6 s before expiry
FENCE_MS = 24_000


def small_seq(**kwargs: object) -> SnowflakeConfig:
    """Default layout with a 2-bit sequence (4 IDs per ms)."""
    params: dict[str, object] = {"time_bits": 51, "sequence_bits": 2}
    params.update(kwargs)
    return SnowflakeConfig(**params)  # type: ignore[arg-type]


def assert_increasing(ids: Sequence[int]) -> None:
    assert all(a < b for a, b in itertools.pairwise(ids))


def seq_of(gen: SnowflakeGenerator, snowflake_id: int) -> tuple[int, int]:
    info = gen.parse(snowflake_id)
    return info.timestamp_ms, info.sequence


# -- same unit, rollover, exhaustion ------------------------------------------


def test_same_unit_bumps_the_sequence(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=3, clock=fake_clock)
    assert not gen._fast
    ids = [gen.next_id() for _ in range(5)]
    assert gen._fast  # the first ID went through the checked path
    assert [seq_of(gen, i) for i in ids] == [(T0, s) for s in range(5)]
    assert all(gen.parse(i).worker_id == 3 for i in ids)
    assert gen.stats().ids_generated == 5


def test_unit_rollover_resets_sequence_and_notes_once(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=3, clock=fake_clock)
    gen.next_id()
    noted: list[int] = []
    gen._holder.note_issued = noted.append  # type: ignore[assignment]
    a = gen.next_id()
    fake_clock.advance(1)
    b = gen.next_id()
    c = gen.next_id()
    fake_clock.advance(5)
    d = gen.next_id()
    assert [seq_of(gen, i) for i in (a, b, c, d)] == [
        (T0, 1),
        (T0 + 1, 0),
        (T0 + 1, 1),
        (T0 + 6, 0),
    ]
    assert noted == [T0 + 1, T0 + 6]  # only when the unit changes
    assert gen.stats().ids_generated == 5


def test_time_unit_larger_than_one_ms(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(time_unit_ms=10)
    fake_clock.set_ms(T0 - (T0 - cfg.epoch_ms) % 10)  # start of a unit
    gen = SnowflakeGenerator(cfg, worker_ids=1, clock=fake_clock)
    ids = [gen.next_id() for _ in range(3)]
    fake_clock.advance(9)  # same 10 ms unit
    ids.append(gen.next_id())
    fake_clock.advance(1)  # next unit
    ids.append(gen.next_id())
    assert_increasing(ids)
    assert [gen.parse(i).sequence for i in ids] == [0, 1, 2, 3, 0]


def test_exhaustion_falls_back_and_waits(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), worker_ids=1, clock=fake_clock)
    ids = [gen.next_id() for _ in range(4)]
    assert fake_clock.sleeps == []
    ids.append(gen.next_id())  # sequence used up: checked path, one wait
    assert len(fake_clock.sleeps) == 1
    assert seq_of(gen, ids[-1]) == (T0 + 1, 0)
    assert_increasing(ids)
    stats = gen.stats()
    assert (stats.ids_generated, stats.sequence_waits) == (5, 1)


async def test_async_fast_path_matches_sync(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(small_seq(), worker_ids=1, clock=fake_clock)
    ids = [await gen.anext_id() for _ in range(9)]
    assert_increasing(ids)
    assert gen.stats().sequence_waits == 2
    assert gen.stats().ids_generated == 9


@pytest.mark.filterwarnings("ignore:layout is expired")
def test_time_bits_overflow_is_not_skipped_by_fast_path(
    fake_clock: FakeClock,
) -> None:
    from snowflakekit import TimeExhaustedError

    cfg = SnowflakeConfig(
        epoch_ms=T0, time_bits=3, node_bits=0, worker_bits=0, sequence_bits=5
    )
    gen = SnowflakeGenerator(cfg, clock=fake_clock)
    gen.next_id()
    fake_clock.advance(7)  # unit 7: the last one that fits 3 bits
    gen.next_id()
    fake_clock.advance(1)
    with pytest.raises(TimeExhaustedError):
        gen.next_id()


# -- clock backwards under each policy ----------------------------------------


def test_backwards_raise_policy(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(
        SnowflakeConfig(clock_backwards="raise"), worker_ids=1, clock=fake_clock
    )
    first = gen.next_id()
    gen.next_id()
    fake_clock.set_ms(T0 - 3)
    with pytest.raises(ClockMovedBackwardsError):
        gen.next_id()
    fake_clock.set_ms(T0 + 1)
    assert gen.next_id() > first
    assert gen.stats().ids_generated == 3


def test_backwards_wait_policy(fake_clock: FakeClock) -> None:
    skews: list[int] = []
    gen = SnowflakeGenerator(
        SnowflakeConfig(clock_backwards="wait", max_backwards_ms=50),
        worker_ids=1,
        clock=fake_clock,
        on_clock_skew=skews.append,
    )
    first = gen.next_id()
    fake_clock.set_ms(T0 - 5)
    second = gen.next_id()
    assert second > first
    assert fake_clock.sleeps == [0.005]
    assert skews == [5]
    assert gen.stats().clock_backwards_events == 1


@pytest.mark.parametrize("batch", [False, True])
def test_backwards_logical_policy(fake_clock: FakeClock, batch: bool) -> None:
    skews: list[int] = []
    gen = SnowflakeGenerator(
        SnowflakeConfig(clock_backwards="logical", max_backwards_ms=50),
        worker_ids=1,
        clock=fake_clock,
        on_clock_skew=skews.append,
    )
    first = gen.next_id()
    fake_clock.set_ms(T0 - 5)
    later = gen.next_ids(3) if batch else [gen.next_id()]
    assert later[0] > first
    assert_increasing([first, *later])
    assert gen.parse(later[0]).timestamp_ms == T0  # issued in the last unit
    assert fake_clock.sleeps == []
    assert skews == [5]
    assert gen.stats().clock_backwards_events == 1


# -- close and fork -----------------------------------------------------------


def test_close_disables_the_fast_path(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=1, clock=fake_clock)
    gen.next_id()
    assert gen._fast
    gen.close()
    assert not gen._fast
    with pytest.raises(RuntimeError, match="closed"):
        gen.next_id()
    with pytest.raises(RuntimeError, match="closed"):
        asyncio.run(gen.anext_id())
    with pytest.raises(RuntimeError, match="closed"):
        gen.next_ids(1)
    assert gen.stats().ids_generated == 1


def test_fork_hook_disables_the_fast_path(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=1, clock=fake_clock)
    gen.next_id()
    old_lock = gen._lock
    old_lock.acquire()  # held by a parent thread at fork time
    try:
        gen._after_fork_in_child()
        assert gen._lock is not old_lock and not gen._fast
        with pytest.raises(ForkedGeneratorError):
            gen.next_id()  # uses the new lock: no deadlock
    finally:
        old_lock.release()


CHILD_ALARM_S = 20


def _run_in_child(child: Callable[[], str]) -> str:
    """Fork; return what ``child()`` printed (or its error) in the parent."""
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        try:
            signal.alarm(CHILD_ALARM_S)
            os.close(read_fd)
            try:
                out = child()
            except BaseException as exc:
                out = f"error {exc!r}"
            os.write(write_fd, out.encode())
        finally:
            os._exit(0)
    os.close(write_fd)
    chunks = []
    deadline = time.monotonic() + 30
    try:
        while True:
            ready, _, _ = select.select([read_fd], [], [], 1.0)
            if ready:
                chunk = os.read(read_fd, 65536)
                if not chunk:
                    break
                chunks.append(chunk)
            elif time.monotonic() > deadline:
                os.kill(pid, signal.SIGKILL)
                pytest.fail("child timed out")
    finally:
        os.close(read_fd)
        os.waitpid(pid, 0)
    return b"".join(chunks).decode()


@pytest.mark.posix
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_os_fork_static_child_refuses_after_fast_path() -> None:
    gen = SnowflakeGenerator(worker_ids=1)
    gen.next_id()
    assert gen._fast
    hold = threading.Event()
    release = threading.Event()

    def holder() -> None:
        with gen._lock:
            hold.set()
            release.wait(10)

    t = threading.Thread(target=holder)
    t.start()
    hold.wait(5)
    try:

        def child() -> str:
            out = []
            for call in (gen.next_id, lambda: gen.next_ids(1), gen.next_id):
                try:
                    call()
                    out.append("issued")
                except ForkedGeneratorError:
                    out.append("forked")
            return " ".join(out)

        assert _run_in_child(child) == "forked forked forked"
    finally:
        release.set()
        t.join()
    gen.next_id()  # the parent is unaffected


@pytest.mark.posix
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_os_fork_leased_child_reacquires() -> None:
    registry = MemoryRegistry(SystemClock())
    gen = SnowflakeGenerator(worker_ids=registry.provider(ttl_s=TTL, target="worker"))
    try:
        parent_ids = [gen.next_id() for _ in range(100)]
        assert gen._fast
        parent_worker = gen.worker_id

        def child() -> str:
            ids = [gen.next_id() for _ in range(100)]
            workers = {gen.parse(i).worker_id for i in ids}
            return f"{sorted(workers)} {gen.stats().lease_acquisitions}"

        out = _run_in_child(child)
        assert not out.startswith("error"), out
        workers, acquisitions = out.rsplit(" ", 1)
        assert workers != f"[{parent_worker}]"  # another slot: no collision
        assert int(acquisitions) == 2  # the child acquired its own lease
        assert gen.next_id() > parent_ids[-1]
    finally:
        gen.close()


# -- threads ------------------------------------------------------------------


def test_threads_unique_and_per_thread_increasing() -> None:
    gen = SnowflakeGenerator(worker_ids=1)
    threads_n, per_thread = 8, 50_000
    results: list[list[int]] = [[] for _ in range(threads_n)]
    barrier = threading.Barrier(threads_n)

    def work(k: int) -> None:
        out = results[k]
        barrier.wait()
        if k % 2:
            while len(out) < per_thread:
                out.extend(gen.next_ids(min(37, per_thread - len(out))))
        else:
            for _ in range(per_thread):
                out.append(gen.next_id())

    threads = [threading.Thread(target=work, args=(k,)) for k in range(threads_n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for ids in results:
        assert len(ids) == per_thread
        assert_increasing(ids)
    every = [i for ids in results for i in ids]
    assert len(set(every)) == len(every)
    assert gen.stats().ids_generated == len(every)


# -- batches ------------------------------------------------------------------


@pytest.mark.parametrize(
    "config",
    [
        SnowflakeConfig(),
        small_seq(),
        SnowflakeConfig(order=("time", "sequence", "node", "worker")),
        SnowflakeConfig(node_bits=0, worker_bits=4, sequence_bits=18),
    ],
)
def test_batch_equals_single_ids(config: SnowflakeConfig) -> None:
    a_clock, b_clock = FakeClock(), FakeClock()
    a = SnowflakeGenerator(config, worker_ids=1, clock=a_clock)
    b = SnowflakeGenerator(config, worker_ids=1, clock=b_clock)
    batch = a.next_ids(10_000)
    single = [b.next_id() for _ in range(10_000)]
    assert batch == single
    assert a.stats() == b.stats()


def test_next_ids_one_uses_the_single_path(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(worker_ids=1, clock=fake_clock)
    with mock.patch.object(gen, "_attempt_batch") as batch:
        ids = gen.next_ids(1)
        ids += asyncio.run(gen.anext_ids(1))
    batch.assert_not_called()
    assert_increasing(ids)
    with pytest.raises(ValueError, match="n must be"):
        gen.next_ids(0)


@pytest.mark.filterwarnings("ignore:layout is expired")
def test_batch_restores_state_when_a_step_raises(fake_clock: FakeClock) -> None:
    from snowflakekit import TimeExhaustedError

    # logical policy borrows the next units on exhaustion until time runs out.
    cfg = SnowflakeConfig(
        epoch_ms=T0,
        time_bits=2,
        node_bits=0,
        worker_bits=4,
        sequence_bits=2,
        clock_backwards="logical",
        max_backwards_ms=100,
    )
    gen = SnowflakeGenerator(cfg, clock=fake_clock)
    fake_clock.advance(2)
    with pytest.raises(TimeExhaustedError):
        gen.next_ids(20)
    assert gen.stats().ids_generated == 0
    assert gen._state.last_unit == -1


# -- sub-millisecond sequence waits -------------------------------------------


class SubMsClock(FakeClock):
    """A FakeClock that also reads nanoseconds."""

    def now_ms(self) -> int:
        return super().now_ms()

    def now_ns(self) -> int:
        with self._lock:
            return int(self._wall_ms * 1_000_000)


def test_sequence_wait_ends_at_the_unit_boundary() -> None:
    clock = SubMsClock()
    clock.advance(0.75)
    gen = SnowflakeGenerator(small_seq(), worker_ids=1, clock=clock)
    ids = [gen.next_id() for _ in range(5)]
    assert len(clock.sleeps) == 1
    assert clock.sleeps[0] == pytest.approx(0.00025, abs=1e-6)
    assert seq_of(gen, ids[-1]) == (T0 + 1, 0)
    batch = gen.next_ids(4)  # 3 left in this unit, then wait to the next
    assert clock.sleeps[1] == pytest.approx(0.001, abs=1e-6)
    assert_increasing(ids + batch)


def test_sequence_wait_keeps_whole_ms_when_reading_is_ahead() -> None:
    clock = SubMsClock()
    gen = SnowflakeGenerator(small_seq(), worker_ids=1, clock=clock)
    for _ in range(4):
        gen.next_id()
    with mock.patch.object(clock, "now_ns", lambda: (T0 + 2) * 1_000_000):
        gen.next_id()  # the sub-ms reading says the boundary passed
    assert clock.sleeps == [0.001]  # no zero-length busy retry
    assert gen.stats().sequence_waits == 1


def test_sub_ms_reader_only_for_matching_clocks() -> None:
    assert sub_ms_reader(SystemClock()) is not None
    assert sub_ms_reader(MonotonicClock()) is not None
    assert sub_ms_reader(FakeClock()) is None
    assert sub_ms_reader(SubMsClock()) is not None

    class Shifted(SystemClock):
        def now_ms(self) -> int:
            return super().now_ms() + 5_000

    assert sub_ms_reader(Shifted()) is None
    patched = SystemClock()
    patched.now_ms = lambda: 0  # type: ignore[method-assign]
    assert sub_ms_reader(patched) is None
    sys_ms = SystemClock().now_ms()
    assert abs(SystemClock().now_ns() // 1_000_000 - sys_ms) < 1_000
    mono = MonotonicClock()
    assert abs(mono.now_ns() // 1_000_000 - mono.now_ms()) <= 1


# -- lease fencing: one clock reading for the fence and the ID ----------------


class PausingManager(LeaseManager):
    """Simulates a process pause (SIGSTOP, VM pause) right after the fence check."""

    pause_ms = 0.0

    def peek_at(self, now_ms: int) -> Lease | None:
        lease = super().peek_at(now_ms)
        clock = self._clock
        assert isinstance(clock, FakeClock)
        clock.advance(self.pause_ms)
        return lease


def _paused_gen(clock: FakeClock) -> tuple[SnowflakeGenerator, PausingManager]:
    registry = MemoryRegistry(clock)
    provider = registry.provider(ttl_s=TTL, target="worker")
    cfg = SnowflakeConfig()
    manager = PausingManager(provider, cfg, clock, heartbeat=False)
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (manager, False)):
        gen = SnowflakeGenerator(cfg, worker_ids=provider, clock=clock)
    return gen, manager


@pytest.mark.parametrize("call", ["next_id", "fast_next_id", "next_ids", "anext_id"])
def test_pause_after_fence_check_never_stamps_past_the_fence(
    fake_clock: FakeClock, call: str
) -> None:
    gen, manager = _paused_gen(fake_clock)
    gen.start()  # lease obtained at T0: fence at T0 + 24 s
    if call == "fast_next_id":
        gen.next_id()  # prime the fast path
        assert gen._fast
    fake_clock.advance(FENCE_MS - 100)
    manager.pause_ms = 500  # wakes up 400 ms past the fence
    if call in ("next_id", "fast_next_id"):
        ids = [gen.next_id()]
    elif call == "next_ids":
        ids = gen.next_ids(5)
    else:
        ids = [asyncio.run(gen.anext_id())]
    for snowflake_id in ids:
        assert gen.parse(snowflake_id).timestamp_ms < T0 + FENCE_MS
    assert manager.peek() is None  # the lease is fenced now
    gen.close()


def test_fast_path_follows_a_fenced_lease_to_the_checked_path(
    fake_clock: FakeClock,
) -> None:
    gen, manager = _paused_gen(fake_clock)
    first = gen.next_id()
    fake_clock.advance(FENCE_MS)  # fenced: the fast path must not issue
    second = gen.next_id()  # checked path: ensure() renews, then issues
    assert second > first
    assert manager.stats() == (1, 0)
    assert manager.peek() is not None
    gen.close()


def test_peek_at_uses_the_given_wall_reading(fake_clock: FakeClock) -> None:
    registry = MemoryRegistry(fake_clock)
    manager = LeaseManager(
        registry.provider(ttl_s=TTL, target="worker"),
        SnowflakeConfig(),
        fake_clock,
        heartbeat=False,
    )
    lease = manager.ensure()
    assert manager.peek_at(T0 + FENCE_MS - 1) is lease
    assert manager.peek_at(T0 + FENCE_MS) is None  # wall budget used up
    assert manager.peek() is lease
    manager.close()


# -- clock patches after construction are honoured ----------------------------


def test_time_ns_patched_after_construction_is_honoured() -> None:
    gen = SnowflakeGenerator(worker_ids=1)
    gen.next_id()  # fast path primed on the real clock
    fixed_ms = time.time_ns() // 1_000_000 + 60_000
    with mock.patch("time.time_ns", return_value=fixed_ms * 1_000_000):
        ids = [gen.next_id(), gen.next_id(), *gen.next_ids(3)]
    assert {gen.parse(i).timestamp_ms for i in ids} == {fixed_ms}
    assert_increasing(ids)


def test_generator_built_under_a_patch_recovers_after_it() -> None:
    past_ms = time.time_ns() // 1_000_000 - 60_000
    with mock.patch("time.time_ns", return_value=past_ms * 1_000_000):
        gen = SnowflakeGenerator(small_seq(), worker_ids=1)
        first = gen.next_id()
    assert gen.parse(first).timestamp_ms == past_ms
    # A frozen clock bound at construction would hang here once the
    # 4-ID sequence is used up; the real clock moves on.
    ids = [gen.next_id() for _ in range(20)]
    assert gen.parse(ids[-1]).timestamp_ms > past_ms
    assert_increasing([first, *ids])


def test_instance_now_ms_replaced_after_construction_is_honoured(
    fake_clock: FakeClock,
) -> None:
    gen = SnowflakeGenerator(worker_ids=1, clock=fake_clock)
    gen.next_id()
    fake_clock.now_ms = lambda: T0 + 500  # type: ignore[method-assign]
    assert gen.parse(gen.next_id()).timestamp_ms == T0 + 500
    assert gen.parse(gen.next_ids(2)[-1]).timestamp_ms == T0 + 500


def test_holder_peek_at_replaced_after_construction_is_honoured(
    fake_clock: FakeClock,
) -> None:
    gen, manager = _paused_gen(fake_clock)
    gen.next_id()
    calls: list[int] = []
    real = manager.peek_at

    def spy(now_ms: int) -> Lease | None:
        calls.append(now_ms)
        return real(now_ms)

    manager.peek_at = spy  # type: ignore[method-assign]
    gen.next_id()
    assert calls == [T0]
    gen.close()


def test_sub_ms_reader_needs_both_methods_from_one_class() -> None:
    class OnlyNs(SystemClock):
        def now_ns(self) -> int:
            return super().now_ns() + 5_000_000_000

    class Both(SystemClock):
        def now_ms(self) -> int:
            return 0

        def now_ns(self) -> int:
            return 0

    assert sub_ms_reader(OnlyNs()) is None
    assert sub_ms_reader(Both()) is not None
    patched = SystemClock()
    patched.now_ns = lambda: 0  # type: ignore[method-assign]
    assert sub_ms_reader(patched) is None


class _PeekOnlyHolder:
    """An expiring-style holder without peek_at(): never on the fast path."""

    def __init__(self) -> None:
        self.lease = Lease(node_id=0, worker_id=1)
        self.peeks = 0

    def peek(self) -> Lease | None:
        self.peeks += 1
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

    def stats(self) -> tuple[int, int]:
        return 1, 0


def test_holder_without_peek_at_uses_the_checked_path(fake_clock: FakeClock) -> None:
    holder = _PeekOnlyHolder()
    with mock.patch.object(gen_mod, "make_lease_holder", lambda *_: (holder, False)):
        gen = SnowflakeGenerator(worker_ids=1, clock=fake_clock)
    ids = [gen.next_id() for _ in range(3)]
    assert_increasing(ids)
    assert holder.peeks == 3  # one checked attempt per ID
