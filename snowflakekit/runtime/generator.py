"""The Snowflake ID generator (sync and async, one lock)."""

from __future__ import annotations

import asyncio
import contextvars
import threading
import time
import warnings
from collections.abc import Callable
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

from ..core.config import SnowflakeConfig
from ..core.info import SnowflakeID, parse_with
from ..errors import ConfigError, ForkedGeneratorError, InsecureWorkerIdWarning
from ..providers.base import is_async_provider
from . import fork as _fork
from .clock import SystemClock, make_clock, sub_ms_reader
from .lease import make_lease_holder
from .sequencer import (
    SequencerState,
    StepConfig,
    Wait,
    apply_floor,
    step,
)
from .stats import GeneratorStats

if TYPE_CHECKING:
    from ..core.info import SnowflakeInfo
    from ..providers.base import Lease, WorkerIds
    from .clock import Clock
    from .lease import LeaseHolder

__all__ = ["SnowflakeGenerator"]


def _on_event_loop() -> bool:
    """True if an asyncio event loop is running on this thread."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


# (loop, executor future) of a shared holder.ensure() call; see _aensure.
_Flight = tuple[asyncio.AbstractEventLoop, "asyncio.Future[Any]"]


def _retrieve(future: asyncio.Future[Any]) -> None:
    if not future.cancelled():
        future.exception()


_LOOP_ACQUIRE_MSG = (
    "next_id() is acquiring a worker-ID lease on an event loop thread, which "
    "blocks the event loop until the backend answers. Call 'await gen.astart()' "
    "(or gen.start()) once at startup, for example in the app's lifespan, or "
    "use anext_id()"
)
_LOOP_SLEEP_MSG = (
    "next_id() is sleeping {ms:.0f} ms on an event loop thread to wait for the "
    "sequence or the clock, which blocks the event loop. Use anext_id() in "
    "async code, or a layout with more sequence bits"
)
# A sync sequence/clock wait longer than this on an event loop thread warns.
_LOOP_SLEEP_WARN_S = 0.010
_FORKED_MSG = (
    "this generator has a static worker ID and was inherited by a forked child "
    "process; create a new generator with a new worker ID in the child"
)
_DEFAULT_IDS_MSG = (
    "no worker ID was set (worker_ids=None and the config's node_id and "
    "worker_id are at their defaults), so this generator uses worker ID 0. "
    "Every process that does this produces duplicate IDs. Pass worker_ids=, "
    "set SNOWFLAKEKIT_WORKER_ID per process, or use a lease provider "
    "(see docs/worker-ids.md)"
)
_CLOSED_MSG = "the generator is closed"

# Results of one locked attempt (see SnowflakeGenerator._attempt).
_NEED_LEASE = object()


class SnowflakeGenerator:
    """Issues unique, time-ordered integer IDs.

    One ``threading.Lock`` guards all mutable state (sequencer state, the
    current node and worker IDs, the lease generation and the counters). It
    is shared by the sync and async methods, so one generator can be used
    from many threads and event loops at once. The lock is never held across
    a sleep, an ``await``, provider I/O or the ``on_clock_skew`` callback.

    Args:
        config: Layout and clock settings; defaults to ``SnowflakeConfig()``.
        worker_ids: None (use the config's IDs), a worker ID, a
            ``(node_id, worker_id)`` tuple, a callable, or a provider.
        clock: Time source; defaults to the clock named by ``config.clock``.
        on_clock_skew: Called with ``behind_ms`` when the clock moves backwards.
            It runs outside the lock; its exceptions propagate to the caller.
        max_floor_ahead_ms: Lease providers only: a slot whose stored last
            timestamp is further ahead of this host's clock (plus the
            ``logical`` lead and one time unit) is skipped for another one.
            None uses the default, 10 s.
        max_floor_skips: Lease providers only: suspect slots skipped per
            acquire before ``NoWorkerIdAvailableError``; None uses 3.
        on_suspect_floor: Lease providers only: called with
            ``(lease, ahead_ms)`` for each skipped slot, outside every lock;
            None issues a ``RuntimeWarning`` instead.

    Raises:
        ConfigError: Static worker IDs are out of range for the layout.
        TypeError: ``worker_ids`` has an unsupported type.
        ValueError: ``max_floor_ahead_ms`` or ``max_floor_skips`` is negative.

    Warns:
        InsecureWorkerIdWarning: ``worker_ids`` is None and the config's
            ``node_id`` and ``worker_id`` were both left at their defaults:
            every process then uses worker ID 0 and issues duplicate IDs.
    """

    def __init__(
        self,
        config: SnowflakeConfig | None = None,
        *,
        worker_ids: WorkerIds = None,
        clock: Clock | None = None,
        on_clock_skew: Callable[[int], None] | None = None,
        max_floor_ahead_ms: int | None = None,
        max_floor_skips: int | None = None,
        on_suspect_floor: Callable[[Lease, int], None] | None = None,
    ) -> None:
        cfg = config if config is not None else SnowflakeConfig()
        if worker_ids is None and cfg.ids_defaulted:
            warnings.warn(_DEFAULT_IDS_MSG, InsecureWorkerIdWarning, stacklevel=2)
        self._config = cfg
        self._clock: Clock = clock if clock is not None else make_clock(cfg.clock)
        self._on_clock_skew = on_clock_skew
        self._step_cfg = StepConfig.from_config(cfg)
        layout = cfg.layout
        self._time_shift = layout.shift("time")
        self._node_shift = layout.shift("node")
        self._worker_shift = layout.shift("worker")
        self._seq_shift = layout.shift("sequence")
        self._max_node = layout.max_value("node")
        self._max_worker = layout.max_value("worker")
        self._epoch_ms = cfg.epoch_ms
        self._unit_ms = cfg.time_unit_ms
        self._max_sequence = self._step_cfg.max_sequence
        self._max_unit = self._step_cfg.max_unit
        # Informational only: every provider works with sync and async calls.
        self._async_provider = is_async_provider(worker_ids)
        # For the system clock the hot path calls time.time_ns() itself, not
        # the now_ms() wrapper. Both are looked up on every call (never bound
        # here), so mock.patch("time.time_ns"), freezegun or a replaced
        # clock.now_ms take effect on an existing generator.
        self._system_clock = type(self._clock) is SystemClock

        # Only the options given are passed, so a replaced make_lease_holder
        # with the plain (worker_ids, config, clock) signature still works.
        lease_options: dict[str, Any] = {
            name: value
            for name, value in (
                ("max_floor_ahead_ms", max_floor_ahead_ms),
                ("max_floor_skips", max_floor_skips),
                ("on_suspect_floor", on_suspect_floor),
            )
            if value is not None
        }
        holder, is_static = make_lease_holder(
            worker_ids, cfg, self._clock, **lease_options
        )
        self._holder: LeaseHolder = holder
        self._static = is_static
        # A holder without peek_at() (a third-party LeaseHolder) is checked
        # with peek(), which reads the clock itself: for an expiring lease
        # that reopens the gap between the fence check and the ID's
        # timestamp, so such holders never take the fast path and must
        # implement peek_at() to be fenced exactly (see LeaseHolder).
        self._has_peek_at = callable(getattr(holder, "peek_at", None))

        # Everything below is guarded by self._lock.
        self._lock = threading.Lock()
        self._state = SequencerState()
        # The installed lease. Compared by identity with ``holder.peek()``, so
        # the IDs in use always belong to the lease the holder hands out now.
        self._lease: Lease | None = None
        self._node_id = 0
        self._worker_id = 0
        self._base = 0  # (node << node_shift) | (worker << worker_shift)
        self._closed = False
        self._forked = False
        # True once an ID was issued through the checked path and the
        # generator is neither closed nor forked since: next_id()/anext_id()
        # may then try the inline fast path. Cleared by close() and the fork
        # hook; set again by the next successful checked attempt.
        self._fast = False
        self._ids_generated = 0
        self._sequence_waits = 0
        self._clock_backwards_events = 0
        # One-time warnings of the sync slow path on an event loop thread.
        self._warned_loop_acquire = False
        self._warned_loop_sleep = False
        # (loop, future) of the executor call running holder.ensure() for
        # async callers; see _aensure. Replaced whole, never mutated.
        self._ensure_flight: _Flight | None = None

        if is_static:
            # Static leases are known now: validate the IDs at construction.
            lease = holder.peek()
            if lease is not None:
                self._install(lease)
        _fork.register(self)

    def __repr__(self) -> str:
        return (
            f"SnowflakeGenerator(node_id={self._node_id}, "
            f"worker_id={self._worker_id}, closed={self._closed})"
        )

    # -- properties ----------------------------------------------------------

    @property
    def config(self) -> SnowflakeConfig:
        """The generator's config."""
        return self._config

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` or :meth:`aclose` was called."""
        return self._closed

    @property
    def is_async(self) -> bool:
        """Whether the worker-ID provider is async.

        Informational: sync and async methods work with every provider (an
        async provider's I/O runs on the library's own loop thread).
        """
        return self._async_provider

    @property
    def node_id(self) -> int:
        """The node ID currently in use.

        Raises:
            RuntimeError: No worker-ID lease is held yet; call :meth:`start`.
        """
        self._ensure_installed()
        return self._node_id

    @property
    def worker_id(self) -> int:
        """The worker ID currently in use.

        Raises:
            RuntimeError: No worker-ID lease is held yet; call :meth:`start`.
        """
        self._ensure_installed()
        return self._worker_id

    def _ensure_installed(self) -> None:
        with self._lock:
            self._check_usable()
            if self._lease is not None:
                return
            if not self._sync_lease(self._now_ms()):
                raise RuntimeError(
                    "no worker-ID lease yet; call start() or issue an ID first"
                )

    # -- internals (all called with self._lock held) --------------------------

    def _install(self, lease: Lease) -> None:
        """Switch to ``lease``'s IDs and floor the sequencer at its last time.

        When the node or worker ID changes, the next ID also moves to a later
        time unit than every ID issued so far, so IDs stay strictly increasing
        across the switch (a lower worker ID in the same unit would sort
        before IDs already issued).
        """
        node, worker = lease.node_id, lease.worker_id
        if not 0 <= node <= self._max_node:
            raise ConfigError(
                f"node_id {node} out of range 0..{self._max_node}", field="node_id"
            )
        if not 0 <= worker <= self._max_worker:
            raise ConfigError(
                f"worker_id {worker} out of range 0..{self._max_worker}",
                field="worker_id",
            )
        state = self._state
        same_ids = self._lease is not None and (node, worker) == (
            self._node_id,
            self._worker_id,
        )
        if self._lease is not None and not same_ids:
            apply_floor(state, state.last_unit, self._step_cfg, handover=False)
        last_ts = lease.last_timestamp_ms
        if last_ts is not None and last_ts >= self._epoch_ms:
            unit = (last_ts - self._epoch_ms) // self._unit_ms
            # Same IDs (a renewal, or the same slot again): a floor equal to
            # our own last unit is our own timestamp, so only a later one
            # moves us. Otherwise every renewal would skip the rest of a unit.
            if not same_ids or unit > state.last_unit:
                apply_floor(state, unit, self._step_cfg)
        self._node_id = node
        self._worker_id = worker
        self._base = (node << self._node_shift) | (worker << self._worker_shift)
        self._lease = lease

    def _check_usable(self) -> None:
        if self._closed:
            raise RuntimeError(_CLOSED_MSG)
        if self._forked:
            if self._static:
                raise ForkedGeneratorError(_FORKED_MSG)
            self._holder.after_fork_in_child()
            self._forked = False

    def _now_ms(self) -> int:
        """Read the wall clock in Unix ms (looked up on every call)."""
        if self._system_clock:
            return time.time_ns() // 1_000_000
        return self._clock.now_ms()

    def _sync_lease(self, now_ms: int) -> bool:
        """Install the holder's current lease if it is not the installed one.

        The lease object returned by the holder decides, not the holder's
        ``generation``: a counter read next to the lease can pair an old
        number with a new lease (the holder bumps one, then swaps the other),
        and the generator would keep issuing with the previous lease's IDs.
        A renewal hands out a new object with the same IDs; reinstalling it
        costs a range check and a no-op floor.

        Args:
            now_ms: The wall time the next ID will be stamped with. The fence
                is checked against this same reading (see
                ``LeaseManager.peek_at``), never a later one.

        Returns:
            False if the holder has no usable lease (call ``ensure`` outside
            the lock and retry).
        """
        holder = self._holder
        lease = holder.peek_at(now_ms) if self._has_peek_at else holder.peek()  # type: ignore[attr-defined]
        if lease is None:
            return False
        if lease is not self._lease:
            self._install(lease)
        return True

    def _until_next_unit(self, wait: Wait) -> Wait:
        """Shorten a sequence wait to the start of the next time unit.

        ``step`` only knows whole milliseconds, so its wait is from the start
        of the current millisecond. With a sub-millisecond clock reading, the
        wait ends at the unit boundary instead. A reading that is off only
        makes the wait shorter or longer: the caller checks the clock again.
        If the reading says the boundary has passed, the original wait is
        kept, so a sub-ms reading that runs ahead of ``now_ms`` can never
        turn the retry loop into a busy loop.
        """
        now_ns = sub_ms_reader(self._clock)
        if now_ns is None:
            return wait
        boundary_ms = self._epoch_ms + (self._state.last_unit + 1) * self._unit_ms
        left_ns = boundary_ms * 1_000_000 - now_ns()
        if left_ns <= 0:
            return wait
        return Wait(min(left_ns / 1e9, wait.seconds), "sequence")

    def _attempt(self) -> int | Wait | object:
        """One locked, fully checked attempt at issuing an ID.

        The wall clock is read once: the lease fence is checked against that
        reading and the ID is stamped with it.

        Returns:
            The ID, a :class:`Wait`, or ``_NEED_LEASE``.
        """
        with self._lock:
            self._check_usable()
            now = self._now_ms()
            if not self._sync_lease(now):
                return _NEED_LEASE
            result = step(self._state, now, self._step_cfg)
            if isinstance(result, Wait):
                if result.reason == "backwards":
                    self._clock_backwards_events += 1
                else:
                    self._sequence_waits += 1
                    if result.reason == "sequence":
                        result = self._until_next_unit(result)
                return result
            unit = result.unit
            self._ids_generated += 1
            if result.backwards_ms:
                self._clock_backwards_events += 1
            self._holder.note_issued(self._epoch_ms + unit * self._unit_ms)
            new_id = (
                (unit << self._time_shift)
                | self._base
                | (result.sequence << self._seq_shift)
            )
            self._fast = True
        if result.backwards_ms and self._on_clock_skew is not None:
            self._on_clock_skew(result.backwards_ms)
        return new_id

    def _attempt_batch(self, out: list[int], want: int) -> Wait | object | None:
        """One locked attempt at issuing up to ``want`` IDs into ``out``.

        Every run of IDs starts with one checked :func:`step` at a single
        clock reading (also used for the lease fence); the rest of the run is
        the same unit with the next sequence numbers, emitted with ``range``
        arithmetic. If a step raises, the state is restored and nothing is
        added to ``out``.

        Returns:
            None if IDs were issued and no wait is needed, a :class:`Wait`,
            or ``_NEED_LEASE``.
        """
        skew = 0
        with self._lock:
            self._check_usable()
            now = self._now_ms()
            if not self._sync_lease(now):
                return _NEED_LEASE
            cfg = self._step_cfg
            state = self._state
            saved = (state.last_unit, state.sequence, state.high_water_ms)
            ts, base, ss = self._time_shift, self._base, self._seq_shift
            max_seq = cfg.max_sequence
            runs: list[range] = []
            got = 0
            wait: Wait | None = None
            try:
                while got < want:
                    result = step(state, now, cfg)
                    if isinstance(result, Wait):
                        wait = result
                        break
                    if not runs:
                        # All steps share one reading, so the first carries
                        # the batch's skew (as the logical policy reports it).
                        skew = result.backwards_ms
                    seq = result.sequence
                    # At a fixed reading every further step in this unit is
                    # sequence + 1 until the unit is full: take that at once.
                    last_seq = seq + min(max_seq - seq, want - got - 1)
                    first = (result.unit << ts) | base
                    runs.append(
                        range(
                            first + (seq << ss), first + ((last_seq + 1) << ss), 1 << ss
                        )
                    )
                    state.sequence = last_seq
                    got += last_seq - seq + 1
            except BaseException:
                state.last_unit, state.sequence, state.high_water_ms = saved
                raise
            if got:
                for run in runs:
                    out.extend(run)
                self._ids_generated += got
                self._holder.note_issued(
                    self._epoch_ms + state.last_unit * self._unit_ms
                )
                if skew:
                    self._clock_backwards_events += 1
                self._fast = True
            else:
                skew = 0
            if wait is not None:
                if wait.reason == "backwards":
                    self._clock_backwards_events += 1
                else:
                    self._sequence_waits += 1
                    if wait.reason == "sequence":
                        wait = self._until_next_unit(wait)
        if skew and self._on_clock_skew is not None:
            self._on_clock_skew(skew)
        return wait

    def _report_wait(self, wait: Wait) -> None:
        if wait.reason == "backwards" and self._on_clock_skew is not None:
            self._on_clock_skew(wait.backwards_ms)

    def _sync_ensure(self, stacklevel: int) -> None:
        """Sync slow path: get a lease, warning once if on an event loop."""
        if (
            not self._warned_loop_acquire
            and self._holder.generation == 0
            and _on_event_loop()
        ):
            self._warned_loop_acquire = True
            warnings.warn(_LOOP_ACQUIRE_MSG, RuntimeWarning, stacklevel=stacklevel + 1)
        self._holder.ensure()

    def _sync_sleep(self, wait: Wait, stacklevel: int) -> None:
        """Sync slow path: sleep out ``wait``, warning once if on an event loop."""
        self._report_wait(wait)
        seconds = wait.seconds
        if (
            seconds > _LOOP_SLEEP_WARN_S
            and not self._warned_loop_sleep
            and _on_event_loop()
        ):
            self._warned_loop_sleep = True
            warnings.warn(
                _LOOP_SLEEP_MSG.format(ms=seconds * 1000),
                RuntimeWarning,
                stacklevel=stacklevel + 1,
            )
        self._clock.sleep(seconds)

    async def _aensure(self) -> None:
        """Run ``holder.ensure()`` in the default executor, once per loop.

        While a renew or acquire is slow, every coroutine of the same loop
        waits for the one call in flight instead of parking its own executor
        thread on the lease manager's lock. Waiters go through ``shield``, so
        a cancelled waiter cancels neither the call nor the other waiters,
        and all of them get its result or exception.
        """
        loop = asyncio.get_running_loop()
        flight = self._ensure_flight
        if flight is None or flight[0] is not loop or flight[1].done():
            ctx = contextvars.copy_context()
            future = loop.run_in_executor(None, ctx.run, self._holder.ensure)
            # Marks the exception retrieved even if every waiter was cancelled.
            future.add_done_callback(_retrieve)
            flight = (loop, future)
            self._ensure_flight = flight
        await asyncio.shield(flight[1])

    # -- issuing IDs ---------------------------------------------------------

    # next_id() and anext_id() share the same inline fast path; keep the two
    # copies identical. It runs under the lock and handles only the common
    # case: the generator was already checked (self._fast), the lease is the
    # installed one at this clock reading, and the clock is in the last
    # issued unit with sequence room left, or in a later unit within the time
    # bits. It updates the state exactly as ``step`` would. Anything else
    # (clock behind, sequence exhausted, epoch or time-bit errors, lease
    # change or fence, closed, forked) falls through to the checked path
    # unchanged. self._lock is read on every call: the fork hook replaces it.

    def next_id(self) -> SnowflakeID:
        """Return the next ID, blocking if the sequence is exhausted.

        Works with every provider, also inside an event loop. There, prefer
        :meth:`anext_id`: a first lease acquire or a long sequence wait
        blocks the loop, and each is reported once as a ``RuntimeWarning``.

        Raises:
            RuntimeError: The generator is closed.
            ForkedGeneratorError: Static worker IDs used in a forked child.
            EpochInFutureError: The clock is before the configured epoch.
            TimeExhaustedError: The time bits are exhausted.
            ClockMovedBackwardsError: The clock moved back beyond the policy.
        """
        with self._lock:
            if self._fast:
                if self._system_clock:
                    now = time.time_ns() // 1_000_000
                else:
                    now = self._clock.now_ms()
                if self._static or (
                    self._has_peek_at and self._holder.peek_at(now) is self._lease  # type: ignore[attr-defined]
                ):
                    state = self._state
                    elapsed = now - self._epoch_ms
                    unit = elapsed // self._unit_ms
                    last = state.last_unit
                    if unit == last:
                        seq = state.sequence
                        if seq < self._max_sequence:
                            state.sequence = seq = seq + 1
                            if elapsed > state.high_water_ms:
                                state.high_water_ms = elapsed
                            self._ids_generated += 1
                            new_id = (
                                (unit << self._time_shift)
                                | self._base
                                | (seq << self._seq_shift)
                            )
                            return new_id  # type: ignore[return-value]
                    elif last < unit <= self._max_unit:
                        state.last_unit = unit
                        state.sequence = 0
                        if elapsed > state.high_water_ms:
                            state.high_water_ms = elapsed
                        self._ids_generated += 1
                        self._holder.note_issued(self._epoch_ms + unit * self._unit_ms)
                        return (unit << self._time_shift) | self._base  # type: ignore[return-value]
        return self._next_id_checked()

    def _next_id_checked(self) -> SnowflakeID:
        while True:
            result = self._attempt()
            if isinstance(result, int):
                # SnowflakeID is a NewType over int: no wrapper call per ID.
                return result  # type: ignore[return-value]
            if isinstance(result, Wait):
                self._sync_sleep(result, stacklevel=3)
            else:
                self._sync_ensure(stacklevel=3)

    async def anext_id(self) -> SnowflakeID:
        """Return the next ID without blocking the event loop.

        Raises:
            RuntimeError: The generator is closed.
            ForkedGeneratorError: Static worker IDs used in a forked child.
            EpochInFutureError: The clock is before the configured epoch.
            TimeExhaustedError: The time bits are exhausted.
            ClockMovedBackwardsError: The clock moved back beyond the policy.
        """
        with self._lock:
            if self._fast:
                if self._system_clock:
                    now = time.time_ns() // 1_000_000
                else:
                    now = self._clock.now_ms()
                if self._static or (
                    self._has_peek_at and self._holder.peek_at(now) is self._lease  # type: ignore[attr-defined]
                ):
                    state = self._state
                    elapsed = now - self._epoch_ms
                    unit = elapsed // self._unit_ms
                    last = state.last_unit
                    if unit == last:
                        seq = state.sequence
                        if seq < self._max_sequence:
                            state.sequence = seq = seq + 1
                            if elapsed > state.high_water_ms:
                                state.high_water_ms = elapsed
                            self._ids_generated += 1
                            new_id = (
                                (unit << self._time_shift)
                                | self._base
                                | (seq << self._seq_shift)
                            )
                            return new_id  # type: ignore[return-value]
                    elif last < unit <= self._max_unit:
                        state.last_unit = unit
                        state.sequence = 0
                        if elapsed > state.high_water_ms:
                            state.high_water_ms = elapsed
                        self._ids_generated += 1
                        self._holder.note_issued(self._epoch_ms + unit * self._unit_ms)
                        return (unit << self._time_shift) | self._base  # type: ignore[return-value]
        return await self._anext_id_checked()

    async def _anext_id_checked(self) -> SnowflakeID:
        while True:
            result = self._attempt()
            if isinstance(result, int):
                # SnowflakeID is a NewType over int: no wrapper call per ID.
                return result  # type: ignore[return-value]
            if isinstance(result, Wait):
                self._report_wait(result)
                await self._clock.asleep(result.seconds)
            else:
                await self._aensure()

    def next_ids(self, n: int) -> list[SnowflakeID]:
        """Return ``n`` strictly increasing IDs.

        Takes the lock once per run of IDs that fits the current time unit
        (and sequence space), not once per ID. ``next_ids(1)`` is
        :meth:`next_id` in a list.

        Raises:
            ValueError: ``n`` is less than 1.
        """
        if n == 1:
            return [self.next_id()]
        if n < 1:
            raise ValueError(f"n must be >= 1, got {n}")
        out: list[int] = []
        while len(out) < n:
            result = self._attempt_batch(out, n - len(out))
            if isinstance(result, Wait):
                self._sync_sleep(result, stacklevel=2)
            elif result is _NEED_LEASE:
                self._sync_ensure(stacklevel=2)
        return cast("list[SnowflakeID]", out)

    async def anext_ids(self, n: int) -> list[SnowflakeID]:
        """Async :meth:`next_ids`.

        Raises:
            ValueError: ``n`` is less than 1.
        """
        if n == 1:
            return [await self.anext_id()]
        if n < 1:
            raise ValueError(f"n must be >= 1, got {n}")
        out: list[int] = []
        while len(out) < n:
            result = self._attempt_batch(out, n - len(out))
            if isinstance(result, Wait):
                self._report_wait(result)
                await self._clock.asleep(result.seconds)
            elif result is _NEED_LEASE:
                await self._aensure()
        return cast("list[SnowflakeID]", out)

    def parse(self, snowflake_id: int) -> SnowflakeInfo:
        """Decode an ID with this generator's config."""
        return parse_with(self._config, snowflake_id)

    # -- lifecycle -----------------------------------------------------------

    def start(self) -> None:
        """Acquire the worker-ID lease now instead of on first use.

        Blocks until the backend answers; in async code use :meth:`astart`.

        Raises:
            RuntimeError: The generator is closed.
        """
        with self._lock:
            self._check_usable()
        self._holder.ensure()

    async def astart(self) -> None:
        """Async :meth:`start`.

        Raises:
            RuntimeError: The generator is closed.
        """
        with self._lock:
            self._check_usable()
        await self._aensure()

    def _mark_closed(self) -> bool:
        with self._lock:
            if self._closed:
                return False
            self._closed = True
            self._fast = False
            return True

    def close(self) -> None:
        """Release the lease; idempotent. IDs after close raise RuntimeError."""
        if self._mark_closed():
            self._holder.close()

    async def aclose(self) -> None:
        """Async :meth:`close`."""
        if not self._mark_closed():
            return
        if self._static:
            self._holder.close()
        else:
            await asyncio.to_thread(self._holder.close)

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    async def __aenter__(self) -> Self:
        await self.astart()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    def stats(self) -> GeneratorStats:
        """Return a snapshot of the counters."""
        acquisitions, renew_failures = self._holder.stats()
        with self._lock:
            return GeneratorStats(
                ids_generated=self._ids_generated,
                sequence_waits=self._sequence_waits,
                clock_backwards_events=self._clock_backwards_events,
                lease_acquisitions=acquisitions,
                lease_renew_failures=renew_failures,
            )

    def _after_fork_in_child(self) -> None:
        """Reset the lock and drop the parent's lease.

        Runs in the child right after ``os.fork()``. The parent's lock may
        have been held by a thread that does not exist in the child, so it is
        replaced, not acquired. For static IDs the next call raises
        :class:`ForkedGeneratorError`. For lease providers the holder drops
        the parent's lease here, without releasing it (the parent still owns
        it), so neither an ID nor ``close()`` in the child can use it; the
        next call acquires a new lease. If that reset fails, it is retried
        before the next ID.
        """
        self._lock = threading.Lock()
        self._ensure_flight = None
        self._fast = False
        self._forked = True
        if not self._static:
            self._lease = None
            self._holder.after_fork_in_child()
            self._forked = False
