"""The Snowflake ID generator (sync and async, one lock)."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from types import TracebackType
from typing import TYPE_CHECKING, Self, cast

from ..core.config import SnowflakeConfig
from ..core.info import SnowflakeID, parse_with
from ..errors import ConfigError, ForkedGeneratorError
from ..providers.base import is_async_provider
from . import fork as _fork
from .clock import make_clock
from .lease import make_lease_holder
from .sequencer import (
    SequencerState,
    StepConfig,
    Wait,
    apply_floor,
    skew_ms,
    step,
    step_batch,
)
from .stats import GeneratorStats

if TYPE_CHECKING:
    from ..core.info import SnowflakeInfo
    from ..providers.base import Lease, WorkerIds
    from .clock import Clock
    from .lease import LeaseHolder

__all__ = ["SnowflakeGenerator"]

_ASYNC_ONLY_MSG = (
    "this generator uses an async worker-ID provider; use anext_id()/anext_ids() "
    "and astart()/aclose() instead of the sync methods"
)
_FORKED_MSG = (
    "this generator has a static worker ID and was inherited by a forked child "
    "process; create a new generator with a new worker ID in the child"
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

    Raises:
        ConfigError: Static worker IDs are out of range for the layout.
        TypeError: ``worker_ids`` has an unsupported type.
    """

    def __init__(
        self,
        config: SnowflakeConfig | None = None,
        *,
        worker_ids: WorkerIds = None,
        clock: Clock | None = None,
        on_clock_skew: Callable[[int], None] | None = None,
    ) -> None:
        cfg = config if config is not None else SnowflakeConfig()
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
        self._async_provider = is_async_provider(worker_ids)

        holder, is_static = make_lease_holder(worker_ids, cfg, self._clock)
        self._holder: LeaseHolder = holder
        self._static = is_static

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
        self._ids_generated = 0
        self._sequence_waits = 0
        self._clock_backwards_events = 0
        # The event loop the async methods last ran on (async providers).
        self._bound_loop: asyncio.AbstractEventLoop | None = None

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
    def is_async(self) -> bool:
        """Whether the worker-ID provider is async (use ``anext_id``)."""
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
            if not self._sync_lease():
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

    def _sync_lease(self) -> bool:
        """Install the holder's current lease if it is not the installed one.

        The lease object returned by ``peek()`` decides, not the holder's
        ``generation``: a counter read next to the lease can pair an old
        number with a new lease (the holder bumps one, then swaps the other),
        and the generator would keep issuing with the previous lease's IDs.
        A renewal hands out a new object with the same IDs; reinstalling it
        costs a range check and a no-op floor.

        Returns:
            False if the holder has no usable lease (call ``ensure`` outside
            the lock and retry).
        """
        lease = self._holder.peek()
        if lease is None:
            return False
        if lease is not self._lease:
            self._install(lease)
        return True

    def _attempt(self) -> int | Wait | object:
        """One locked attempt at issuing an ID.

        Returns:
            The ID, a :class:`Wait`, or ``_NEED_LEASE``.
        """
        with self._lock:
            self._check_usable()
            if not self._sync_lease():
                return _NEED_LEASE
            result = step(self._state, self._clock.now_ms(), self._step_cfg)
            if isinstance(result, Wait):
                if result.reason == "backwards":
                    self._clock_backwards_events += 1
                else:
                    self._sequence_waits += 1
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
        if result.backwards_ms and self._on_clock_skew is not None:
            self._on_clock_skew(result.backwards_ms)
        return new_id

    def _attempt_batch(self, out: list[int], want: int) -> Wait | object | None:
        """One locked attempt at issuing up to ``want`` IDs into ``out``.

        Returns:
            None if IDs were issued and no wait is needed, a :class:`Wait`,
            or ``_NEED_LEASE``.
        """
        skew = 0
        with self._lock:
            self._check_usable()
            if not self._sync_lease():
                return _NEED_LEASE
            now = self._clock.now_ms()
            cfg = self._step_cfg
            if cfg.policy == "logical":
                skew = skew_ms(self._state, now, cfg)
            pairs, wait = step_batch(self._state, now, want, cfg)
            if pairs:
                ts, base, ss = self._time_shift, self._base, self._seq_shift
                out.extend([(u << ts) | base | (s << ss) for u, s in pairs])
                self._ids_generated += len(pairs)
                last_unit = pairs[-1][0]
                self._holder.note_issued(self._epoch_ms + last_unit * self._unit_ms)
                if skew:
                    self._clock_backwards_events += 1
            else:
                skew = 0
            if wait is not None:
                if wait.reason == "backwards":
                    self._clock_backwards_events += 1
                else:
                    self._sequence_waits += 1
        if skew and self._on_clock_skew is not None:
            self._on_clock_skew(skew)
        return wait

    def _report_wait(self, wait: Wait) -> None:
        if wait.reason == "backwards" and self._on_clock_skew is not None:
            self._on_clock_skew(wait.backwards_ms)

    def _check_sync_allowed(self) -> None:
        if self._async_provider:
            raise TypeError(_ASYNC_ONLY_MSG)

    def _check_loop(self) -> None:
        """Move the lease heartbeat to the running loop if the loop changed.

        One identity compare per call; the holder is touched only on a change.
        """
        loop = asyncio.get_running_loop()
        if loop is not self._bound_loop:
            self._bound_loop = loop
            self._holder.bind_loop()

    async def _aensure(self) -> None:
        if self._async_provider:
            await self._holder.aensure()
            # aensure started the heartbeat on this loop.
            self._bound_loop = asyncio.get_running_loop()
        else:
            await asyncio.to_thread(self._holder.ensure)

    # -- issuing IDs ---------------------------------------------------------

    def next_id(self) -> SnowflakeID:
        """Return the next ID, blocking if the sequence is exhausted.

        Raises:
            TypeError: The provider is async-only; use :meth:`anext_id`.
            RuntimeError: The generator is closed.
            ForkedGeneratorError: Static worker IDs used in a forked child.
            EpochInFutureError: The clock is before the configured epoch.
            TimeExhaustedError: The time bits are exhausted.
            ClockMovedBackwardsError: The clock moved back beyond the policy.
        """
        self._check_sync_allowed()
        while True:
            result = self._attempt()
            if isinstance(result, int):
                # SnowflakeID is a NewType over int: no wrapper call per ID.
                return result  # type: ignore[return-value]
            if isinstance(result, Wait):
                self._report_wait(result)
                self._clock.sleep(result.seconds)
            else:
                self._holder.ensure()

    async def anext_id(self) -> SnowflakeID:
        """Return the next ID without blocking the event loop.

        Raises:
            RuntimeError: The generator is closed.
            ForkedGeneratorError: Static worker IDs used in a forked child.
            EpochInFutureError: The clock is before the configured epoch.
            TimeExhaustedError: The time bits are exhausted.
            ClockMovedBackwardsError: The clock moved back beyond the policy.
        """
        if self._async_provider:
            self._check_loop()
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
        (and sequence space), not once per ID.

        Raises:
            ValueError: ``n`` is less than 1.
            TypeError: The provider is async-only; use :meth:`anext_ids`.
        """
        if n < 1:
            raise ValueError(f"n must be >= 1, got {n}")
        self._check_sync_allowed()
        out: list[int] = []
        while len(out) < n:
            result = self._attempt_batch(out, n - len(out))
            if isinstance(result, Wait):
                self._report_wait(result)
                self._clock.sleep(result.seconds)
            elif result is _NEED_LEASE:
                self._holder.ensure()
        return cast("list[SnowflakeID]", out)

    async def anext_ids(self, n: int) -> list[SnowflakeID]:
        """Async :meth:`next_ids`.

        Raises:
            ValueError: ``n`` is less than 1.
        """
        if n < 1:
            raise ValueError(f"n must be >= 1, got {n}")
        if self._async_provider:
            self._check_loop()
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

        Raises:
            TypeError: The provider is async-only; use :meth:`astart`.
            RuntimeError: The generator is closed.
        """
        self._check_sync_allowed()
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
        elif self._async_provider:
            await self._holder.aclose()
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
        self._forked = True
        if not self._static:
            self._lease = None
            self._holder.after_fork_in_child()
            self._forked = False
