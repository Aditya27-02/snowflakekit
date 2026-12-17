"""Lease holders: what the generator asks for its current worker ID."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import os
import threading
import warnings
import weakref
from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol, cast

from ..errors import (
    LeaseExpiredError,
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from ..providers.base import (
    Lease,
    WorkerIdProvider,
    WorkerIds,
    as_provider,
    is_async_provider,
)
from .clock import SystemClock, _monotonic

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..providers.base import AsyncWorkerIdProvider
    from .clock import Clock

__all__ = ["LeaseHolder", "LeaseManager", "StaticLeaseManager", "make_lease_holder"]


class LeaseHolder(Protocol):
    """What the generator calls to get and track its lease."""

    @property
    def generation(self) -> int:
        """Incremented every time a new lease is installed."""
        ...

    def peek(self) -> Lease | None:
        """Return the lease if usable now; no I/O, no blocking."""
        ...

    # Optional, but required for a holder whose leases expire:
    #
    #     def peek_at(self, now_ms: int) -> Lease | None
    #
    # Like peek(), fenced against the wall time ``now_ms`` that the caller
    # already read and stamps its ID with (read any monotonic fence after
    # it). Without it the generator falls back to peek(), which reads the
    # clock on its own: a pause between that check and the ID's timestamp
    # can then issue an ID stamped after the fence. Such holders also never
    # take the generator's fast path. It is not a protocol member so that
    # existing non-expiring holders still match.

    def ensure(self) -> Lease:
        """Return a usable lease, acquiring or renewing as needed."""
        ...

    async def aensure(self) -> Lease:
        """Async :meth:`ensure`."""
        ...

    def note_issued(self, timestamp_ms: int) -> None:
        """Record the time of an issued ID; O(1), called under the generator lock."""
        ...

    def bind_loop(self) -> None:
        """Run the async heartbeat on the running event loop; no I/O.

        Called by the generator when its async methods see a different event
        loop than last time, so a lease carried into a new loop keeps renewing.
        """
        ...

    def after_fork_in_child(self) -> None:
        """Reset state in a forked child."""
        ...

    def close(self) -> None:
        """Release the lease."""
        ...

    async def aclose(self) -> None:
        """Async :meth:`close`."""
        ...

    def stats(self) -> tuple[int, int]:
        """Return ``(acquisitions, renew_failures)``."""
        ...


class StaticLeaseManager:
    """Holds one non-expiring lease from a static provider (generation 1).

    Args:
        provider: A static provider; ``acquire`` is called once, here.
        config: The generator's config.
    """

    def __init__(self, provider: WorkerIdProvider, config: SnowflakeConfig) -> None:
        self._provider = provider
        self._lease = provider.acquire(config)
        self._last_ts = -1

    @property
    def generation(self) -> int:
        """Always 1."""
        return 1

    def peek(self) -> Lease | None:
        """Return the lease."""
        return self._lease

    def ensure(self) -> Lease:
        """Return the lease."""
        return self._lease

    async def aensure(self) -> Lease:
        """Return the lease."""
        return self._lease

    def note_issued(self, timestamp_ms: int) -> None:
        """Remember the largest issued timestamp."""
        if timestamp_ms > self._last_ts:
            self._last_ts = timestamp_ms

    def bind_loop(self) -> None:
        """Do nothing; a static lease has no heartbeat."""

    def after_fork_in_child(self) -> None:
        """Do nothing; the generator refuses static IDs after fork."""

    def close(self) -> None:
        """Do nothing."""

    async def aclose(self) -> None:
        """Do nothing."""

    def stats(self) -> tuple[int, int]:
        """Return ``(1, 0)``."""
        return 1, 0


def _min_fence_s(config: SnowflakeConfig) -> float:
    """Smallest safe fence margin for ``config``, in seconds.

    The last ID before the fence can carry a timestamp up to one time unit
    (plus the ``logical`` policy's lead) past the fence. The next holder
    starts after the backend deadline, so the margin must cover that span,
    or both holders could issue IDs in the same time unit.
    """
    lead_ms = config.max_backwards_ms if config.clock_backwards == "logical" else 0
    return (config.time_unit_ms + lead_ms) / 1000


class _Current:
    """One installed lease plus its fence and heartbeat timing (immutable).

    The manager swaps the whole object in one assignment, so :meth:`LeaseManager.peek`
    always sees a consistent lease/deadline pair without taking a lock.

    ``obtained_at`` and ``obtained_wall_ms`` are the manager clock's
    ``monotonic()`` and ``now_ms()`` read before the acquire/renew request.
    The deadline is never trusted past ``obtained_at + ttl_s``, so a provider
    reading another clock cannot push the fence out. ``wall_budget_ms`` is
    the fence distance in wall ms: :meth:`LeaseManager.peek` also fences once
    the wall clock moved that far since ``obtained_wall_ms``, which catches a
    host suspend that stopped the monotonic clock.
    """

    __slots__ = (
        "fence_at",
        "lease",
        "obtained_wall_ms",
        "renew_every",
        "renewed_at",
        "wall_budget_ms",
    )

    def __init__(
        self,
        lease: Lease,
        obtained_at: float,
        obtained_wall_ms: int,
        min_fence_s: float,
    ) -> None:
        self.lease = lease
        self.renewed_at = obtained_at
        self.obtained_wall_ms = obtained_wall_ms
        if lease.expires_at is None:
            self.fence_at: float | None = None
            self.renew_every: float | None = None
            self.wall_budget_ms: float | None = None
        else:
            expires_at = lease.expires_at
            ttl = lease.ttl_s
            if ttl is None:
                ttl = max(expires_at - obtained_at, 0.0)
            else:
                expires_at = min(expires_at, obtained_at + ttl)
            self.fence_at = expires_at - max(ttl / 5, min_fence_s)
            self.renew_every = ttl / 3
            self.wall_budget_ms = (self.fence_at - obtained_at) * 1000


_live_managers: weakref.WeakSet[LeaseManager] = weakref.WeakSet()
# Shielded releases still running after their caller was cancelled.
_background: set[asyncio.Future[None]] = set()


def _forget_release(task: asyncio.Future[None]) -> None:
    """Drop a finished background release and consume its error."""
    _background.discard(task)
    if not task.cancelled():
        task.exception()


# close() waits at least this long (or ttl_s, if longer) for the heartbeat.
_CLOSE_TIMEOUT_MIN_S = 5.0

# A slot whose stored last timestamp is further ahead of the local wall clock
# than this (plus the config's logical lead and one time unit) is skipped at
# acquire. Hosts kept in sync by NTP differ by milliseconds; a floor 10 s in
# the future means a broken clock or a bad write, and installing it would
# stop ID generation until the clock caught up (forever, for a far-future
# value). Skipping the slot costs one extra acquire.
DEFAULT_MAX_FLOOR_AHEAD_MS = 10_000
# Suspect slots skipped per acquire before giving up.
DEFAULT_MAX_FLOOR_SKIPS = 3


def _close_all_at_exit() -> None:
    """Release every live manager's lease at interpreter exit (best effort)."""
    for manager in list(_live_managers):
        with contextlib.suppress(Exception):
            manager.close()


atexit.register(_close_all_at_exit)


def _heartbeat_thread(
    ref: weakref.ReferenceType[LeaseManager], stop: threading.Event
) -> None:
    """Heartbeat loop of a sync provider; holds only a weak reference."""
    while not stop.is_set():
        manager = ref()
        if manager is None:
            return
        try:
            ok = manager._tick()
        except Exception:
            ok = False
        wait = manager._heartbeat_wait(ok)
        del manager
        if stop.wait(wait):
            return


def _cancel_task(task: asyncio.Task[None]) -> None:
    """Cancel ``task`` from any thread; a task of a closed loop is left alone."""
    loop = task.get_loop()
    if task.done() or loop.is_closed():
        return
    with contextlib.suppress(RuntimeError):
        loop.call_soon_threadsafe(task.cancel)


async def _heartbeat_task(ref: weakref.ReferenceType[LeaseManager]) -> None:
    """Heartbeat loop of an async provider; holds only a weak reference."""
    while True:
        manager = ref()
        if manager is None or manager._closed:
            return
        try:
            ok = await manager._atick()
        except Exception:
            ok = False
        wait = manager._heartbeat_wait(ok)
        del manager
        await asyncio.sleep(wait)


class LeaseManager:
    """Heartbeat and self-fencing lease engine for expiring providers.

    Self-fencing: :meth:`peek` stops handing out the lease ``ttl_s / 5``
    seconds (at least one time unit, plus the ``logical`` lead) before its
    local deadline (``Lease.expires_at``, measured on
    ``clock.monotonic()`` and never later than the backend's deadline). So the
    generator stops issuing IDs before another process can take the slot, even
    if every renewal fails. The local deadline is capped at the manager's
    ``clock.monotonic()`` read before the request plus ``ttl_s``, whatever
    clock the provider used. :meth:`peek` also fences when the wall clock
    (``clock.now_ms()``) moved past the fence distance since the last
    acquire/renew, as after a host suspend that stopped the monotonic clock;
    a forward wall jump then only causes an early renewal.

    A provider may also define ``lease_fenced(lease) -> bool``: a check with
    no I/O and no blocking that :meth:`peek` calls on every ID. Returning
    True fences the lease at once, before its deadline. The ZooKeeper
    provider uses it to stop IDs as soon as its connection is suspended or
    its session is lost, since the server may have negotiated a shorter
    session than the local deadline assumes.

    The heartbeat renews every ``ttl_s / 3``. For a sync provider it is a
    daemon thread; for an async provider it is an asyncio task created by
    :meth:`aensure`. It starts after the first successful acquire of an
    expiring lease, never when ``heartbeat=False``, and holds only a weak
    reference to the manager. A failed renewal keeps the old lease (it still
    fences at its deadline); a :class:`~snowflakekit.errors.LeaseLostError`
    drops it at once. When :meth:`ensure` finds the lease fenced and its own
    renewal fails, later calls raise
    :class:`~snowflakekit.errors.LeaseExpiredError` without contacting the
    backend for a short backoff (a quarter of the renew interval); the first
    call after it tries again. So an outage costs the backend one request per
    backoff, not one per ID request.

    Suspect floors: a newly acquired lease whose ``last_timestamp_ms`` is more
    than ``max_floor_ahead_ms`` (plus the ``logical`` lead and one time unit)
    ahead of ``clock.now_ms()`` is not installed, since its floor would stop
    every ID until the wall clock got there. The manager keeps holding it
    while it acquires again, so the provider cannot hand back the same slot,
    then releases every skipped lease (``last_ts`` is stored as a maximum, so
    the floor stays). Each skip is reported to ``on_suspect_floor``, or as a
    ``RuntimeWarning`` without one. After ``max_floor_skips`` suspect slots
    in a row it raises :class:`~snowflakekit.errors.NoWorkerIdAvailableError`.
    IDs are never issued below a stored floor: the slot is skipped instead.

    Args:
        provider: The worker-ID provider.
        config: The generator's config.
        clock: Clock for deadlines and heartbeat timing.
        heartbeat: Start a background heartbeat after the first acquire.
        on_renew_failure: Called with the error of each failed renewal,
            outside the manager's lock. Errors it raises are turned into a
            ``RuntimeWarning``.
        max_floor_ahead_ms: Clock skew tolerated between the stored floor of
            a slot and the local wall clock before the slot is skipped.
        max_floor_skips: Suspect slots skipped per acquire before giving up.
        on_suspect_floor: Called with ``(lease, ahead_ms)`` for each skipped
            slot, outside the manager's lock; None issues a
            ``RuntimeWarning``. Errors it raises become a ``RuntimeWarning``.

    Raises:
        ValueError: ``max_floor_ahead_ms`` or ``max_floor_skips`` is negative.
    """

    def __init__(
        self,
        provider: WorkerIdProvider | AsyncWorkerIdProvider,
        config: SnowflakeConfig,
        clock: Clock,
        *,
        heartbeat: bool = True,
        on_renew_failure: Callable[[BaseException], None] | None = None,
        max_floor_ahead_ms: int = DEFAULT_MAX_FLOOR_AHEAD_MS,
        max_floor_skips: int = DEFAULT_MAX_FLOOR_SKIPS,
        on_suspect_floor: Callable[[Lease, int], None] | None = None,
    ) -> None:
        if max_floor_ahead_ms < 0:
            raise ValueError("max_floor_ahead_ms must be >= 0")
        if max_floor_skips < 0:
            raise ValueError("max_floor_skips must be >= 0")
        self._provider = provider
        self._config = config
        self._clock = clock
        # SystemClock.monotonic() only forwards to _monotonic: peek_at()
        # calls that directly (both looked up per call, never bound here).
        self._system_clock = type(clock) is SystemClock
        self._heartbeat = heartbeat
        self._on_renew_failure = on_renew_failure
        self._on_suspect_floor = on_suspect_floor
        self._max_floor_skips = max_floor_skips
        lead_ms = config.max_backwards_ms if config.clock_backwards == "logical" else 0
        self._floor_bound_ms = max_floor_ahead_ms + lead_ms + config.time_unit_ms
        self._is_async = is_async_provider(provider)
        fenced = getattr(provider, "lease_fenced", None)
        self._lease_fenced: Callable[[Lease], bool] | None = (
            fenced if callable(fenced) else None
        )
        self._cur: _Current | None = None
        self._generation = 0
        self._last_ts = -1
        self._acquisitions = 0
        self._renew_failures = 0
        self._closed = False
        # Set when close() stopped waiting for a hanging renewal.
        self._abandoned = False
        self._min_fence_s = _min_fence_s(config)
        self._pid = os.getpid()
        self._interval: float = 1.0
        # clock.monotonic() before which ensure() does not retry a renewal
        # or acquire that just failed (guarded by the lock of the sync or
        # async path).
        self._renew_retry_at = 0.0
        # The acquire error that started the backoff while no lease is held.
        self._acquire_error: BaseException | None = None
        self._lock = threading.Lock()
        self._alock: asyncio.Lock | None = None
        self._alock_loop: asyncio.AbstractEventLoop | None = None
        # The event loop of the last aensure(); sync close() releases there.
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._task: asyncio.Task[None] | None = None
        _live_managers.add(self)

    def __repr__(self) -> str:
        return (
            f"LeaseManager(provider={self._provider!r}, "
            f"generation={self._generation}, closed={self._closed})"
        )

    @property
    def generation(self) -> int:
        """Incremented every time a new lease is installed."""
        return self._generation

    def peek(self) -> Lease | None:
        """Return the lease if outside the fence margin; no I/O.

        Returns:
            The lease, or None if there is none, the provider's
            ``lease_fenced(lease)`` is True, or
            ``clock.monotonic() >= expires_at - max(ttl_s / 5, time unit)``,
            or the wall clock advanced as far since the last acquire/renew.
        """
        return self.peek_at(self._clock.now_ms())

    def peek_at(self, now_ms: int) -> Lease | None:
        """Like :meth:`peek`, for an ID stamped with the wall time ``now_ms``.

        The caller reads the wall clock once, passes the reading here and
        stamps its ID with the same reading. The monotonic fence is read
        after ``now_ms`` was taken, so a lease that passes was still outside
        its fence at a moment no earlier than the ID's timestamp: a pause
        (SIGSTOP, VM pause) between this check and the ID cannot move the
        ID's timestamp past the fence.
        """
        cur = self._cur
        if cur is None:
            return None
        fence_at = cur.fence_at
        if fence_at is not None:
            mono = _monotonic() if self._system_clock else self._clock.monotonic()
            if mono >= fence_at:
                return None
            budget = cur.wall_budget_ms
            if budget is not None and now_ms - cur.obtained_wall_ms >= budget:
                return None
        fenced = self._lease_fenced
        if fenced is not None and fenced(cur.lease):
            return None
        return cur.lease

    def note_issued(self, timestamp_ms: int) -> None:
        """Record the time of an issued ID (O(1); no lock, no I/O)."""
        if timestamp_ms > self._last_ts:
            self._last_ts = timestamp_ms

    def stats(self) -> tuple[int, int]:
        """Return ``(acquisitions, renew_failures)``."""
        return self._acquisitions, self._renew_failures

    # -- shared helpers ------------------------------------------------------

    def _backend_ts(self) -> int:
        """Last timestamp to store on renew/release (never negative)."""
        return max(self._last_ts, 0)

    def _before(self) -> tuple[float, int]:
        """Read monotonic and wall time before a backend request."""
        clock = self._clock
        return clock.monotonic(), clock.now_ms()

    def _install(self, lease: Lease, before: tuple[float, int], *, new: bool) -> None:
        """Install ``lease`` (caller holds the lock)."""
        if new:
            self._generation += 1
            self._acquisitions += 1
        if lease.last_timestamp_ms is not None:
            self.note_issued(lease.last_timestamp_ms)
        cur = _Current(lease, before[0], before[1], self._min_fence_s)
        if cur.renew_every is not None and cur.renew_every > 0:
            self._interval = cur.renew_every
        self._renew_retry_at = 0.0
        self._acquire_error = None
        self._cur = cur

    def _floor_ahead(self, lease: Lease) -> int | None:
        """How far ``lease``'s floor is ahead of the wall clock, if suspect."""
        last_ts = lease.last_timestamp_ms
        if last_ts is None:
            return None
        ahead = last_ts - self._clock.now_ms()
        return ahead if ahead > self._floor_bound_ms else None

    def _too_many_skips(self) -> NoWorkerIdAvailableError:
        return NoWorkerIdAvailableError(
            f"skipped {self._max_floor_skips + 1} worker-ID slots whose stored "
            "last timestamp is far ahead of this host's clock; check the "
            "clocks, or reset the slots (see 'snowflakekit slots')"
        )

    def _report_skips(self, skipped: list[tuple[Lease, int]]) -> None:
        """Report skipped suspect slots (caller holds no lock)."""
        for lease, ahead in skipped:
            if self._on_suspect_floor is None:
                warnings.warn(
                    f"skipped worker-ID slot (node {lease.node_id}, worker "
                    f"{lease.worker_id}): its stored last timestamp is {ahead} ms "
                    "ahead of this host's clock",
                    RuntimeWarning,
                    stacklevel=4,
                )
                continue
            try:
                self._on_suspect_floor(lease, ahead)
            except Exception as exc:
                warnings.warn(
                    f"on_suspect_floor raised {exc!r}", RuntimeWarning, stacklevel=4
                )

    def _backing_off(self) -> bool:
        """True while ensure() must not contact the backend (lock held)."""
        return self._clock.monotonic() < self._renew_retry_at

    def _back_off(self) -> None:
        """Start the backoff after a failed request (lock held).

        Set after a failed renewal, a renewal or acquire that arrived
        already fenced, and a failed acquire; cleared by any lease install.
        """
        self._renew_retry_at = self._clock.monotonic() + self._interval / 4

    def _backoff_error(self) -> Exception:
        """The error ensure() raises inside the backoff, with no I/O."""
        if self._cur is not None:
            return LeaseExpiredError(
                "worker-ID lease is fenced and its last renewal failed moments "
                "ago; no IDs until the backend answers"
            )
        cause = self._acquire_error
        cls = (
            NoWorkerIdAvailableError
            if isinstance(cause, NoWorkerIdAvailableError)
            else ProviderError
        )
        error = cls(
            f"worker-ID acquire failed moments ago ({cause}); retrying after a "
            "short backoff"
        )
        error.__cause__ = cause
        return error

    def _closed_after_acquire(self, lease: Lease) -> RuntimeError:
        """Release ``lease`` acquired while close() ran (lock held)."""
        self._release_all([lease])
        return RuntimeError("LeaseManager is closed")

    async def _aclosed_after_acquire(self, lease: Lease) -> RuntimeError:
        """Async :meth:`_closed_after_acquire`."""
        await self._arelease_all([lease])
        return RuntimeError("LeaseManager is closed")

    def _release_all(self, leases: list[Lease]) -> None:
        """Best-effort release of every lease, even if one is interrupted.

        Provider errors are swallowed; the first ``BaseException`` (for
        example ``KeyboardInterrupt``) is raised after the loop.
        """
        provider = cast("WorkerIdProvider", self._provider)
        interrupted: BaseException | None = None
        for lease in leases:
            try:
                provider.release(lease, self._backend_ts())
            except Exception:
                pass
            except BaseException as exc:
                if interrupted is None:
                    interrupted = exc
        if interrupted is not None:
            raise interrupted

    async def _arelease_all(self, leases: list[Lease]) -> None:
        """Async :meth:`_release_all`; each release is shielded.

        A cancelled release keeps running in the background, so a second
        cancellation cannot leave a slot held until its TTL.
        """
        provider = cast("AsyncWorkerIdProvider", self._provider)
        interrupted: BaseException | None = None
        for lease in leases:
            task = asyncio.ensure_future(provider.release(lease, self._backend_ts()))
            _background.add(task)
            task.add_done_callback(_forget_release)
            try:
                await asyncio.shield(task)
            except Exception:
                pass
            except BaseException as exc:
                if interrupted is None:
                    interrupted = exc
        if interrupted is not None:
            raise interrupted

    def _fenced_lease(self) -> Lease | None:
        """Like :meth:`peek` but also None when closed."""
        return None if self._closed else self.peek()

    def _release_lost(self, lease: Lease) -> None:
        """Best-effort release of a lost lease (caller holds the lock).

        Release is compare-owner, so this frees only what the lease still
        holds (for example the surviving half of a composite lease). Errors
        are swallowed: the lease is gone either way.
        """
        provider = cast("WorkerIdProvider", self._provider)
        with contextlib.suppress(Exception):
            provider.release(lease, self._backend_ts())

    async def _arelease_lost(self, lease: Lease) -> None:
        """Async :meth:`_release_lost` (caller holds the async lock)."""
        provider = cast("AsyncWorkerIdProvider", self._provider)
        with contextlib.suppress(Exception):
            await provider.release(lease, self._backend_ts())

    def _report_failure(self, error: BaseException) -> None:
        """Call ``on_renew_failure`` (caller holds no lock)."""
        if self._on_renew_failure is None:
            return
        try:
            self._on_renew_failure(error)
        except Exception as exc:
            warnings.warn(
                f"on_renew_failure raised {exc!r}", RuntimeWarning, stacklevel=2
            )

    def _heartbeat_wait(self, ok: bool) -> float:
        """Seconds until the next heartbeat step; retry sooner after a failure."""
        return self._interval if ok else self._interval / 4

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("LeaseManager is closed")

    def _check_fork(self) -> None:
        """Drop an inherited lease if this is a forked child.

        Covers managers whose generator's after-fork hook did not run (or that
        are used without a generator): a child must never renew or release
        the parent's lease, and ``atexit`` runs ``close()`` in children too.
        Called before taking any lock, since the parent's may be held.
        """
        if os.getpid() != self._pid:
            self.after_fork_in_child()

    # -- sync path -----------------------------------------------------------

    def ensure(self) -> Lease:
        """Return a usable lease, acquiring or renewing as needed.

        Serialised by an internal lock; threads that wait reuse the result.

        Raises:
            LeaseExpiredError: The lease is in its fence window and the renew
                failed, or the new lease arrived already fenced (slow backend).
            NoWorkerIdAvailableError: Every slot is held.
            ProviderError: The acquire failed.
            TypeError: The provider is async; use :meth:`aensure`.
            RuntimeError: The manager is closed.
        """
        if self._is_async:
            raise TypeError("async worker-ID provider: use aensure()")
        provider = cast("WorkerIdProvider", self._provider)
        self._check_fork()
        failure: BaseException | None = None
        skipped: list[tuple[Lease, int]] = []
        try:
            with self._lock:
                self._check_open()
                lease = self.peek()
                if lease is not None:
                    return lease
                cur = self._cur
                if cur is not None:
                    if self._backing_off():
                        raise self._backoff_error()
                    before = self._before()
                    try:
                        renewed = provider.renew(cur.lease, self._backend_ts())
                    except LeaseLostError as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._cur = None
                        self._release_lost(cur.lease)
                    except Exception as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._back_off()
                        raise LeaseExpiredError(
                            "worker-ID lease is fenced and its renewal failed; "
                            "no IDs until the backend answers"
                        ) from exc
                    else:
                        self._install(renewed, before, new=False)
                        return self._checked()
                elif self._backing_off():
                    raise self._backoff_error()
                try:
                    acquired, before = self._acquire(provider, skipped)
                except Exception as exc:
                    if not isinstance(exc, RuntimeError):
                        self._acquire_error = exc
                        self._back_off()
                    raise
                if self._closed or self._abandoned:
                    raise self._closed_after_acquire(acquired)
                self._install(acquired, before, new=True)
                self._start_thread()
                return self._checked()
        finally:
            if failure is not None:
                self._report_failure(failure)
            if skipped:
                self._report_skips(skipped)

    def _acquire(
        self, provider: WorkerIdProvider, skipped: list[tuple[Lease, int]]
    ) -> tuple[Lease, tuple[float, int]]:
        """Acquire a lease whose floor is plausible (caller holds the lock).

        A suspect lease is held while the next acquire runs, so the provider
        cannot return its slot again; all of them are released at the end.
        Each one is appended to ``skipped`` for the caller to report.
        """
        held: list[Lease] = []
        try:
            for _ in range(self._max_floor_skips + 1):
                if held and (self._closed or self._abandoned):
                    raise RuntimeError("LeaseManager is closed")
                before = self._before()
                lease = provider.acquire(self._config)
                ahead = self._floor_ahead(lease)
                if ahead is None:
                    return lease, before
                held.append(lease)
                skipped.append((lease, ahead))
            raise self._too_many_skips()
        finally:
            self._release_all(held)

    def _checked(self) -> Lease:
        """Return the installed lease, or raise if it is already fenced.

        A lease that arrives fenced starts the backoff, so a slow backend
        gets one request per backoff rather than one per caller.
        """
        lease = self.peek()
        if lease is None:
            self._back_off()
            raise LeaseExpiredError(
                "worker-ID lease arrived inside its fence window (backend too "
                "slow for ttl_s, or ttl_s / 5 shorter than one time unit)"
            )
        return lease

    def _start_thread(self) -> None:
        """Start the heartbeat thread once (caller holds the lock)."""
        cur = self._cur
        if (
            not self._heartbeat
            or self._thread is not None
            or self._closed
            or cur is None
            or cur.renew_every is None
        ):
            return
        thread = threading.Thread(
            target=_heartbeat_thread,
            args=(weakref.ref(self), self._stop),
            name="snowflakekit-lease-heartbeat",
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def tick(self) -> None:
        """Run one heartbeat step (sync provider).

        Renews if ``ttl_s / 3`` has passed since the last renewal. A failure
        is counted and reported to ``on_renew_failure``; the old lease is kept
        (it fences at its deadline), except on ``LeaseLostError``, which drops
        it at once.

        Raises:
            TypeError: The provider is async; use :meth:`atick`.
        """
        if self._is_async:
            raise TypeError("async worker-ID provider: use atick()")
        self._tick()

    def _tick(self) -> bool:
        """One heartbeat step; return False if a renewal failed."""
        provider = cast("WorkerIdProvider", self._provider)
        self._check_fork()
        failure: BaseException | None = None
        with self._lock:
            cur = self._cur
            if self._closed or cur is None or cur.renew_every is None:
                return True
            before = self._before()
            if before[0] < cur.renewed_at + cur.renew_every:
                return True
            try:
                renewed = provider.renew(cur.lease, self._backend_ts())
            except LeaseLostError as exc:
                self._renew_failures += 1
                self._cur = None
                failure = exc
                self._release_lost(cur.lease)
            except Exception as exc:
                self._renew_failures += 1
                failure = exc
            else:
                if self._abandoned:
                    # close() gave up waiting for this renewal and released.
                    self._release_lost(renewed)
                else:
                    self._install(renewed, before, new=False)
        if failure is not None:
            self._report_failure(failure)
            return False
        return True

    def close(self) -> None:
        """Stop the heartbeat and release the lease; idempotent.

        Waits for an in-flight renewal to finish, then releases with the last
        noted timestamp. The wait is bounded by ``max(5 s, ttl_s)``; after
        that a ``RuntimeWarning`` is issued and the lease is released anyway.

        With an async provider, the release runs on the event loop of the
        last :meth:`aensure` if that loop is running in another thread, else
        in a new event loop. If that fails (for example a connection pool
        bound to a closed loop), a ``RuntimeWarning`` says so and the lease
        is left to expire; use :meth:`aclose` on the owning loop instead.

        Raises:
            RuntimeError: Called inside a running event loop with an async
                provider holding a lease; use :meth:`aclose`.
        """
        self._check_fork()
        if self._is_async and self._cur is not None:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                raise RuntimeError("async worker-ID provider: use aclose()")
        timeout = self._close_timeout()
        # Plain assignments: an in-flight renewal may hold the lock for long.
        self._closed = True
        self._stop.set()
        thread, self._thread = self._thread, None
        task, self._task = self._task, None
        if task is not None:
            _cancel_task(task)
        stuck = False
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout)
            stuck = thread.is_alive()
        locked = self._lock.acquire(timeout=0 if stuck else timeout)
        try:
            cur = self._cur
            self._cur = None
        finally:
            if locked:
                self._lock.release()
        if stuck or not locked:
            self._abandoned = True
            warnings.warn(
                "LeaseManager.close(): the lease heartbeat or another call "
                f"did not finish within {timeout:g} s (a backend request is "
                "hanging); releasing the lease anyway",
                RuntimeWarning,
                stacklevel=2,
            )
        _live_managers.discard(self)
        if cur is None:
            return
        if self._is_async:
            self._release_async_from_sync(cur.lease, timeout)
        else:
            cast("WorkerIdProvider", self._provider).release(
                cur.lease, self._backend_ts()
            )

    def _close_timeout(self) -> float:
        """How long close() waits for the heartbeat and the lock."""
        cur = self._cur
        ttl = cur.lease.ttl_s if cur is not None else None
        return max(_CLOSE_TIMEOUT_MIN_S, ttl or 0.0)

    def _release_async_from_sync(self, lease: Lease, timeout: float) -> None:
        """Release an async provider's lease from sync code (no running loop)."""
        aprovider = cast("AsyncWorkerIdProvider", self._provider)
        ts = self._backend_ts()
        loop = self._loop
        try:
            if loop is not None and loop.is_running() and not loop.is_closed():
                future = asyncio.run_coroutine_threadsafe(
                    aprovider.release(lease, ts), loop
                )
                try:
                    future.result(timeout)
                except BaseException:
                    future.cancel()
                    raise
            else:
                asyncio.run(aprovider.release(lease, ts))
        except Exception as exc:
            warnings.warn(
                "LeaseManager.close() could not release the async worker-ID "
                f"lease ({exc!r}); call 'await aclose()' (or the generator's "
                "aclose()) on the event loop that acquired it. The lease is "
                "freed when its TTL runs out.",
                RuntimeWarning,
                stacklevel=3,
            )

    def after_fork_in_child(self) -> None:
        """Drop the lease without releasing it and reset locks.

        The parent still owns the lease. The heartbeat thread or task does not
        exist in the child, so it is forgotten; the next :meth:`ensure`
        acquires a new lease (generation + 1) and starts a new heartbeat.
        """
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._alock = None
        self._alock_loop = None
        self._loop = None
        self._stop = threading.Event()
        self._thread = None
        self._task = None
        self._cur = None
        self._renew_retry_at = 0.0
        self._acquire_error = None

    # -- async path ----------------------------------------------------------

    def _async_lock(self) -> asyncio.Lock:
        """The async lock of the running loop; a new loop gets a new lock.

        An ``asyncio.Lock`` binds to the first loop that waits on it, so a
        manager used by consecutive ``asyncio.run`` calls needs a fresh one.
        Concurrent use from two loops at once is not serialised.
        """
        loop = asyncio.get_running_loop()
        if self._alock is None or self._alock_loop is not loop:
            self._alock = asyncio.Lock()
            self._alock_loop = loop
        return self._alock

    async def aensure(self) -> Lease:
        """Async :meth:`ensure`; a sync provider runs in a worker thread.

        Raises:
            LeaseExpiredError: As for :meth:`ensure`.
            NoWorkerIdAvailableError: Every slot is held.
            ProviderError: The acquire failed.
            RuntimeError: The manager is closed.
        """
        if not self._is_async:
            return await asyncio.to_thread(self.ensure)
        provider = cast("AsyncWorkerIdProvider", self._provider)
        self._check_fork()
        self._loop = asyncio.get_running_loop()
        failure: BaseException | None = None
        skipped: list[tuple[Lease, int]] = []
        try:
            async with self._async_lock():
                self._check_open()
                lease = self.peek()
                if lease is not None:
                    self._start_task()
                    return lease
                cur = self._cur
                if cur is not None:
                    if self._backing_off():
                        raise self._backoff_error()
                    before = self._before()
                    try:
                        renewed = await provider.renew(cur.lease, self._backend_ts())
                    except LeaseLostError as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._cur = None
                        await self._arelease_lost(cur.lease)
                    except Exception as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._back_off()
                        raise LeaseExpiredError(
                            "worker-ID lease is fenced and its renewal failed; "
                            "no IDs until the backend answers"
                        ) from exc
                    else:
                        self._install(renewed, before, new=False)
                        self._start_task()
                        return self._checked()
                elif self._backing_off():
                    raise self._backoff_error()
                try:
                    acquired, before = await self._aacquire(provider, skipped)
                except Exception as exc:
                    if not isinstance(exc, RuntimeError):
                        self._acquire_error = exc
                        self._back_off()
                    raise
                if self._closed or self._abandoned:
                    raise await self._aclosed_after_acquire(acquired)
                self._install(acquired, before, new=True)
                self._start_task()
                return self._checked()
        finally:
            if failure is not None:
                self._report_failure(failure)
            if skipped:
                self._report_skips(skipped)

    async def _aacquire(
        self, provider: AsyncWorkerIdProvider, skipped: list[tuple[Lease, int]]
    ) -> tuple[Lease, tuple[float, int]]:
        """Async :meth:`_acquire` (caller holds the async lock)."""
        held: list[Lease] = []
        try:
            for _ in range(self._max_floor_skips + 1):
                if held and (self._closed or self._abandoned):
                    raise RuntimeError("LeaseManager is closed")
                before = self._before()
                lease = await provider.acquire(self._config)
                ahead = self._floor_ahead(lease)
                if ahead is None:
                    return lease, before
                held.append(lease)
                skipped.append((lease, ahead))
            raise self._too_many_skips()
        finally:
            await self._arelease_all(held)

    def bind_loop(self) -> None:
        """Restart the async heartbeat on the running loop if it runs elsewhere.

        A lease acquired in one ``asyncio.run`` and used in the next keeps
        passing :meth:`peek` until its fence, but its heartbeat task died with
        the first loop. The generator calls this when its async methods run
        on a new loop, so renewals resume at once rather than after a fence.
        No I/O; does nothing for a sync provider or without a running loop.
        """
        if not self._is_async or self._closed:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._loop = loop
        # Synchronous on the loop thread: no other coroutine of this loop can
        # run between the check and the create_task in _start_task.
        self._start_task()

    def _start_task(self) -> None:
        """Start the heartbeat task if none runs (caller holds the async lock).

        A task left over from an earlier event loop (finished, cancelled by
        ``asyncio.run``, or on a loop that is stopped or closed) is replaced
        by one on the running loop.
        """
        cur = self._cur
        if (
            not self._heartbeat
            or self._closed
            or cur is None
            or cur.renew_every is None
        ):
            return
        loop = asyncio.get_running_loop()
        task = self._task
        if task is not None and not task.done():
            owner = task.get_loop()
            if owner is loop or (owner.is_running() and not owner.is_closed()):
                return
        self._task = loop.create_task(
            _heartbeat_task(weakref.ref(self)), name="snowflakekit-lease-heartbeat"
        )

    async def atick(self) -> None:
        """Async :meth:`tick`; a sync provider runs in a worker thread."""
        if not self._is_async:
            await asyncio.to_thread(self._tick)
            return
        await self._atick()

    async def _atick(self) -> bool:
        """One async heartbeat step; return False if a renewal failed."""
        provider = cast("AsyncWorkerIdProvider", self._provider)
        self._check_fork()
        failure: BaseException | None = None
        async with self._async_lock():
            cur = self._cur
            if self._closed or cur is None or cur.renew_every is None:
                return True
            before = self._before()
            if before[0] < cur.renewed_at + cur.renew_every:
                return True
            try:
                renewed = await provider.renew(cur.lease, self._backend_ts())
            except LeaseLostError as exc:
                self._renew_failures += 1
                self._cur = None
                failure = exc
                await self._arelease_lost(cur.lease)
            except Exception as exc:
                self._renew_failures += 1
                failure = exc
            else:
                self._install(renewed, before, new=False)
        if failure is not None:
            self._report_failure(failure)
            return False
        return True

    async def aclose(self) -> None:
        """Async :meth:`close`; a sync provider runs in a worker thread."""
        if not self._is_async:
            await asyncio.to_thread(self.close)
            return
        self._check_fork()
        self._closed = True
        self._stop.set()
        task = self._task
        self._task = None
        if task is not None and task is not asyncio.current_task():
            if task.get_loop() is asyncio.get_running_loop():
                task.cancel()
                await asyncio.wait({task})
            else:
                _cancel_task(task)
        async with self._async_lock():
            cur = self._cur
            self._cur = None
        _live_managers.discard(self)
        if cur is not None:
            aprovider = cast("AsyncWorkerIdProvider", self._provider)
            await aprovider.release(cur.lease, self._backend_ts())


def make_lease_holder(
    worker_ids: WorkerIds,
    config: SnowflakeConfig,
    clock: Clock,
    *,
    max_floor_ahead_ms: int = DEFAULT_MAX_FLOOR_AHEAD_MS,
    max_floor_skips: int = DEFAULT_MAX_FLOOR_SKIPS,
    on_suspect_floor: Callable[[Lease, int], None] | None = None,
) -> tuple[LeaseHolder, bool]:
    """Build the lease holder for a generator's ``worker_ids`` argument.

    The keyword arguments go to :class:`LeaseManager`; static IDs ignore them.

    Returns:
        ``(holder, is_static)``: a :class:`StaticLeaseManager` for static IDs,
        else a :class:`LeaseManager`.
    """
    provider, is_static = as_provider(worker_ids, config)
    if is_static:
        if not isinstance(provider, WorkerIdProvider):  # pragma: no cover
            raise TypeError("static worker IDs need a synchronous provider")
        return StaticLeaseManager(provider, config), True
    manager = LeaseManager(
        provider,
        config,
        clock,
        max_floor_ahead_ms=max_floor_ahead_ms,
        max_floor_skips=max_floor_skips,
        on_suspect_floor=on_suspect_floor,
    )
    return manager, False
