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

from ..errors import LeaseExpiredError, LeaseLostError
from ..providers.base import (
    Lease,
    WorkerIdProvider,
    WorkerIds,
    as_provider,
    is_async_provider,
)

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

    def ensure(self) -> Lease:
        """Return a usable lease, acquiring or renewing as needed."""
        ...

    async def aensure(self) -> Lease:
        """Async :meth:`ensure`."""
        ...

    def note_issued(self, timestamp_ms: int) -> None:
        """Record the time of an issued ID; O(1), called under the generator lock."""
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
    """

    __slots__ = ("fence_at", "lease", "renew_every", "renewed_at")

    def __init__(self, lease: Lease, obtained_at: float, min_fence_s: float) -> None:
        self.lease = lease
        self.renewed_at = obtained_at
        if lease.expires_at is None:
            self.fence_at: float | None = None
            self.renew_every: float | None = None
        else:
            ttl = lease.ttl_s
            if ttl is None:
                ttl = max(lease.expires_at - obtained_at, 0.0)
            self.fence_at = lease.expires_at - max(ttl / 5, min_fence_s)
            self.renew_every = ttl / 3


_live_managers: weakref.WeakSet[LeaseManager] = weakref.WeakSet()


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
    if every renewal fails.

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
    drops it at once.

    Args:
        provider: The worker-ID provider.
        config: The generator's config.
        clock: Clock for deadlines and heartbeat timing.
        heartbeat: Start a background heartbeat after the first acquire.
        on_renew_failure: Called with the error of each failed renewal,
            outside the manager's lock. Errors it raises are turned into a
            ``RuntimeWarning``.
    """

    def __init__(
        self,
        provider: WorkerIdProvider | AsyncWorkerIdProvider,
        config: SnowflakeConfig,
        clock: Clock,
        *,
        heartbeat: bool = True,
        on_renew_failure: Callable[[BaseException], None] | None = None,
    ) -> None:
        self._provider = provider
        self._config = config
        self._clock = clock
        self._heartbeat = heartbeat
        self._on_renew_failure = on_renew_failure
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
        self._min_fence_s = _min_fence_s(config)
        self._pid = os.getpid()
        self._interval: float = 1.0
        self._lock = threading.Lock()
        self._alock: asyncio.Lock | None = None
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
            ``clock.monotonic() >= expires_at - max(ttl_s / 5, time unit)``.
        """
        cur = self._cur
        if cur is None:
            return None
        if cur.fence_at is not None and self._clock.monotonic() >= cur.fence_at:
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

    def _install(self, lease: Lease, obtained_at: float, *, new: bool) -> None:
        """Install ``lease`` (caller holds the lock)."""
        if new:
            self._generation += 1
            self._acquisitions += 1
        if lease.last_timestamp_ms is not None:
            self.note_issued(lease.last_timestamp_ms)
        cur = _Current(lease, obtained_at, self._min_fence_s)
        if cur.renew_every is not None and cur.renew_every > 0:
            self._interval = cur.renew_every
        self._cur = cur

    def _fenced_lease(self) -> Lease | None:
        """Like :meth:`peek` but also None when closed."""
        return None if self._closed else self.peek()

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
        try:
            with self._lock:
                self._check_open()
                lease = self.peek()
                if lease is not None:
                    return lease
                cur = self._cur
                if cur is not None:
                    before = self._clock.monotonic()
                    try:
                        renewed = provider.renew(cur.lease, self._backend_ts())
                    except LeaseLostError as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._cur = None
                    except Exception as exc:
                        self._renew_failures += 1
                        failure = exc
                        raise LeaseExpiredError(
                            "worker-ID lease is fenced and its renewal failed; "
                            "no IDs until the backend answers"
                        ) from exc
                    else:
                        self._install(renewed, before, new=False)
                        return self._checked()
                before = self._clock.monotonic()
                acquired = provider.acquire(self._config)
                self._install(acquired, before, new=True)
                self._start_thread()
                return self._checked()
        finally:
            if failure is not None:
                self._report_failure(failure)

    def _checked(self) -> Lease:
        """Return the installed lease, or raise if it is already fenced."""
        lease = self.peek()
        if lease is None:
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
            before = self._clock.monotonic()
            if before < cur.renewed_at + cur.renew_every:
                return True
            try:
                renewed = provider.renew(cur.lease, self._backend_ts())
            except LeaseLostError as exc:
                self._renew_failures += 1
                self._cur = None
                failure = exc
            except Exception as exc:
                self._renew_failures += 1
                failure = exc
            else:
                self._install(renewed, before, new=False)
        if failure is not None:
            self._report_failure(failure)
            return False
        return True

    def close(self) -> None:
        """Stop the heartbeat and release the lease; idempotent.

        Waits for an in-flight renewal to finish, then releases with the last
        noted timestamp.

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
        with self._lock:
            self._closed = True
            thread = self._thread
            self._thread = None
            task = self._task
            self._task = None
        self._stop.set()
        if task is not None:
            task.cancel()
        if thread is not None and thread is not threading.current_thread():
            thread.join()
        with self._lock:
            cur = self._cur
            self._cur = None
        _live_managers.discard(self)
        if cur is None:
            return
        if self._is_async:
            aprovider = cast("AsyncWorkerIdProvider", self._provider)
            asyncio.run(aprovider.release(cur.lease, self._backend_ts()))
        else:
            cast("WorkerIdProvider", self._provider).release(
                cur.lease, self._backend_ts()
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
        self._stop = threading.Event()
        self._thread = None
        self._task = None
        self._cur = None

    # -- async path ----------------------------------------------------------

    def _async_lock(self) -> asyncio.Lock:
        if self._alock is None:
            self._alock = asyncio.Lock()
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
        failure: BaseException | None = None
        try:
            async with self._async_lock():
                self._check_open()
                lease = self.peek()
                if lease is not None:
                    return lease
                cur = self._cur
                if cur is not None:
                    before = self._clock.monotonic()
                    try:
                        renewed = await provider.renew(cur.lease, self._backend_ts())
                    except LeaseLostError as exc:
                        self._renew_failures += 1
                        failure = exc
                        self._cur = None
                    except Exception as exc:
                        self._renew_failures += 1
                        failure = exc
                        raise LeaseExpiredError(
                            "worker-ID lease is fenced and its renewal failed; "
                            "no IDs until the backend answers"
                        ) from exc
                    else:
                        self._install(renewed, before, new=False)
                        return self._checked()
                before = self._clock.monotonic()
                acquired = await provider.acquire(self._config)
                self._install(acquired, before, new=True)
                self._start_task()
                return self._checked()
        finally:
            if failure is not None:
                self._report_failure(failure)

    def _start_task(self) -> None:
        """Start the heartbeat task once (caller holds the async lock)."""
        cur = self._cur
        if (
            not self._heartbeat
            or self._task is not None
            or self._closed
            or cur is None
            or cur.renew_every is None
        ):
            return
        self._task = asyncio.get_running_loop().create_task(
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
            before = self._clock.monotonic()
            if before < cur.renewed_at + cur.renew_every:
                return True
            try:
                renewed = await provider.renew(cur.lease, self._backend_ts())
            except LeaseLostError as exc:
                self._renew_failures += 1
                self._cur = None
                failure = exc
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
            task.cancel()
            await asyncio.wait({task})
        async with self._async_lock():
            cur = self._cur
            self._cur = None
        _live_managers.discard(self)
        if cur is not None:
            aprovider = cast("AsyncWorkerIdProvider", self._provider)
            await aprovider.release(cur.lease, self._backend_ts())


def make_lease_holder(
    worker_ids: WorkerIds, config: SnowflakeConfig, clock: Clock
) -> tuple[LeaseHolder, bool]:
    """Build the lease holder for a generator's ``worker_ids`` argument.

    Returns:
        ``(holder, is_static)``: a :class:`StaticLeaseManager` for static IDs,
        else a :class:`LeaseManager`.
    """
    provider, is_static = as_provider(worker_ids, config)
    if is_static:
        if not isinstance(provider, WorkerIdProvider):  # pragma: no cover
            raise TypeError("static worker IDs need a synchronous provider")
        return StaticLeaseManager(provider, config), True
    return LeaseManager(provider, config, clock), False
