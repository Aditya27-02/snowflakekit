"""A private event loop on a daemon thread, for async worker-ID providers.

Async providers do their I/O here, never on the application's event loop. A
blocked application loop (CPU work, a sync call) then cannot stop a lease
from being renewed: the heartbeat thread of the ``LeaseManager`` calls the
sync :class:`SyncProviderAdapter`, which runs the provider's coroutine on this
loop and waits for it with a timeout.

One loop thread serves the whole process. It starts on first use. After
``fork()`` the child forgets the parent's thread and loop (they do not exist
in the child) and starts a new one on first use.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import math
import threading
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any, TypeVar

from ..errors import ProviderError
from . import fork as _fork

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..providers.base import AsyncWorkerIdProvider, Lease

__all__ = ["SyncProviderAdapter", "io_loop", "run"]

_T = TypeVar("_T")

# Wait for one provider call when the provider has no usable ``ttl_s``.
_DEFAULT_TIMEOUT_S = 30.0


class _ThreadPerCallExecutor(concurrent.futures.ThreadPoolExecutor):
    """Default executor of the I/O loop: one short-lived thread per call.

    asyncio resolves host names with ``run_in_executor(None, ...)``. The
    stock ``ThreadPoolExecutor`` refuses new work once interpreter shutdown
    has begun, but ``atexit`` releases leases after that point, and an
    async provider that opens a connection per call must still resolve its
    host then. A plain thread per call has no such switch; the calls are
    rare (one per connection).
    """

    def submit(
        self, fn: Callable[..., _T], /, *args: Any, **kwargs: Any
    ) -> concurrent.futures.Future[_T]:
        future: concurrent.futures.Future[_T] = concurrent.futures.Future()

        def work() -> None:
            if not future.set_running_or_notify_cancel():
                return
            try:
                result = fn(*args, **kwargs)
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(result)

        threading.Thread(target=work, name="snowflakekit-io-call", daemon=True).start()
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        """Nothing to stop: every call has its own thread."""


class _IoLoop:
    """The process-wide loop thread (see the module docstring)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        _fork.register(self)

    def get(self) -> asyncio.AbstractEventLoop:
        """Return the running I/O loop, starting its thread on first use."""
        loop = self._loop
        if loop is not None:
            return loop
        with self._lock:
            if self._loop is None:
                loop = asyncio.new_event_loop()
                loop.set_default_executor(_ThreadPerCallExecutor())
                ready = threading.Event()
                thread = threading.Thread(
                    target=_serve,
                    args=(loop, ready),
                    name="snowflakekit-io",
                    daemon=True,
                )
                thread.start()
                ready.wait()
                self._thread = thread
                self._loop = loop
            return self._loop

    def in_loop_thread(self) -> bool:
        """True when called on the I/O loop's own thread."""
        return self._thread is threading.current_thread()

    def _after_fork_in_child(self) -> None:
        """Forget the parent's loop and thread; the next call starts new ones.

        The old loop is not closed: its thread does not exist here, so it
        still counts as running, and its file descriptors are left alone.
        """
        self._lock = threading.Lock()
        self._loop = None
        self._thread = None


def _serve(loop: asyncio.AbstractEventLoop, ready: threading.Event) -> None:
    loop.call_soon(ready.set)
    loop.run_forever()  # until the process exits; the thread is a daemon


_io = _IoLoop()


def io_loop() -> asyncio.AbstractEventLoop:
    """Return the private I/O event loop, starting it if needed."""
    return _io.get()


class _Call:
    """Hand-off between a blocked caller and its coroutine on the I/O loop.

    ``lock`` makes "the coroutine finished" and "the caller gave up"
    mutually exclusive, so a result is either delivered to the caller or
    passed to ``on_abandon``, never lost in between.
    """

    __slots__ = ("abandoned", "done", "error", "finished", "lock", "result", "task")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.finished = False
        self.abandoned = False
        self.result: Any = None
        self.error: BaseException | None = None
        self.task: asyncio.Task[Any] | None = None


async def _drive(
    call: _Call,
    coro: Coroutine[Any, Any, Any],
    on_abandon: Callable[[Any], Awaitable[None]] | None,
) -> None:
    try:
        task = asyncio.ensure_future(coro)
        with call.lock:
            call.task = task
            if call.abandoned:
                task.cancel()
        result = await task
    except BaseException as exc:
        with call.lock:
            call.error = exc
            call.finished = True
        call.done.set()
        return
    with call.lock:
        call.result = result
        call.finished = True
        abandoned = call.abandoned
    call.done.set()
    if abandoned and on_abandon is not None:
        await _quietly(on_abandon(result))


async def _quietly(coro: Awaitable[None]) -> None:
    with contextlib.suppress(Exception):  # best effort: the caller is gone
        await coro


def run(
    coro: Coroutine[Any, Any, _T],
    timeout: float,
    *,
    what: str = "call",
    on_abandon: Callable[[_T], Awaitable[None]] | None = None,
) -> _T:
    """Run ``coro`` on the I/O loop and block until it finishes.

    Args:
        coro: The coroutine. It is closed unrun if it cannot be scheduled.
        timeout: Seconds to wait. On timeout the coroutine is cancelled and
            :class:`~snowflakekit.errors.ProviderError` is raised.
        what: Names the call in the timeout error.
        on_abandon: Runs on the I/O loop with the result if the coroutine
            finished after the caller gave up (timeout, ``KeyboardInterrupt``),
            for example to release a lease nobody will hold.

    Returns:
        The coroutine's result; its exception is raised as is.

    Raises:
        RuntimeError: Called on the I/O loop's own thread (it would wait for
            itself forever).
        ProviderError: ``timeout`` passed.
    """
    if _io.in_loop_thread():
        coro.close()
        raise RuntimeError(
            "snowflakekit: a blocking worker-ID provider call was made on the "
            "library's own I/O thread (an async provider called back into a "
            "sync generator method); use the async methods there"
        )
    loop = _io.get()
    call = _Call()
    asyncio.run_coroutine_threadsafe(_drive(call, coro, on_abandon), loop)
    try:
        finished = call.done.wait(timeout)
    except BaseException:
        # Interrupted (KeyboardInterrupt): a result that was already there
        # is handed to on_abandon here, since nobody will return it.
        if _abandon(call, loop) and call.error is None and on_abandon is not None:
            asyncio.run_coroutine_threadsafe(_quietly(on_abandon(call.result)), loop)
        raise
    if not finished and not _abandon(call, loop):
        raise ProviderError(f"{what} did not finish within {timeout:g} s")
    error = call.error
    if isinstance(error, asyncio.CancelledError):
        # Not cancelled by this caller: never let a CancelledError escape
        # into a sync thread (the heartbeat catches Exception only).
        raise ProviderError(f"{what} was cancelled") from error
    if error is not None:
        raise error
    result: _T = call.result
    return result


def _abandon(call: _Call, loop: asyncio.AbstractEventLoop) -> bool:
    """Give up on ``call``; True if it had finished first (use its result)."""
    with call.lock:
        if call.finished:
            return True
        call.abandoned = True
        task = call.task
    if task is not None:
        loop.call_soon_threadsafe(task.cancel)
    return False


def _timeout_from(provider: object) -> float:
    """Seconds to wait for one provider call: its ``ttl_s``, else 30 s.

    A renewal that takes longer than the lease is useless: the lease has
    fenced by then.
    """
    ttl = getattr(provider, "ttl_s", None)
    if (
        isinstance(ttl, int | float)
        and not isinstance(ttl, bool)
        and math.isfinite(ttl)
        and ttl > 0
    ):
        return float(ttl)
    return _DEFAULT_TIMEOUT_S


class SyncProviderAdapter:
    """A sync worker-ID provider that runs an async one on the I/O loop.

    Each call runs the provider's coroutine on the library's I/O loop thread
    and blocks the caller until it finishes, for at most ``timeout_s``
    seconds (acquire: ``max(timeout_s, 30 s)``, since it may probe many
    slots). A timed-out call is cancelled and raises
    :class:`~snowflakekit.errors.ProviderError`; a lease acquired after its
    caller gave up is released at once.

    Other attributes (``ttl_s``, ``namespace``, ``lease_fenced`` and so on)
    are read from the wrapped provider.

    Args:
        provider: The async provider.
        timeout_s: Wait per call; None uses the provider's ``ttl_s``
            (30 s without one).
    """

    def __init__(
        self, provider: AsyncWorkerIdProvider, *, timeout_s: float | None = None
    ) -> None:
        self.provider = provider
        self.timeout_s = _timeout_from(provider) if timeout_s is None else timeout_s

    def __repr__(self) -> str:
        return repr(self.provider)

    def __getattr__(self, name: str) -> Any:
        if name == "provider":  # not set yet (copy, unpickle): no recursion
            raise AttributeError(name)
        return getattr(self.provider, name)

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease (blocks; see the class docstring)."""
        provider = self.provider

        async def release_unheld(lease: Lease) -> None:
            await provider.release(lease, lease.last_timestamp_ms or 0)

        return run(
            provider.acquire(config),
            max(self.timeout_s, _DEFAULT_TIMEOUT_S),
            what=f"acquire on {provider!r}",
            on_abandon=release_unheld,
        )

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease`` (blocks; see the class docstring)."""
        return run(
            self.provider.renew(lease, last_timestamp_ms),
            self.timeout_s,
            what=f"renew on {self.provider!r}",
        )

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease`` (blocks; see the class docstring)."""
        run(
            self.provider.release(lease, last_timestamp_ms),
            self.timeout_s,
            what=f"release on {self.provider!r}",
        )
