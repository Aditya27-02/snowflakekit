"""Async providers on the library's own I/O loop thread.

A blocked application event loop must not stop lease renewal (so ID
generation keeps working), while a lease still fences when nothing renews it.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import subprocess
import sys
import textwrap
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import LeaseExpiredError, ProviderError
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import _iothread
from snowflakekit.runtime._iothread import SyncProviderAdapter, run
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.runtime.lease import LeaseManager
from snowflakekit.testing import FakeClock, MemoryRegistry

# Short real-time lease: heartbeat every 0.2 s, fence 0.12 s before expiry.
TTL = 0.6


class CountingAsync:
    """Async provider over a sync or async inner provider; counts calls."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.acquires = 0
        self.renews = 0
        self.releases = 0

    @property
    def ttl_s(self) -> float:
        return float(self.inner.ttl_s)

    @staticmethod
    async def _result(value: Any) -> Any:
        return await value if inspect.isawaitable(value) else value

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        self.acquires += 1
        lease: Lease = await self._result(self.inner.acquire(config))
        return lease

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        self.renews += 1
        renewed: Lease = await self._result(self.inner.renew(lease, last_timestamp_ms))
        return renewed

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.releases += 1
        await self._result(self.inner.release(lease, last_timestamp_ms))


# -- the I/O loop and run() ------------------------------------------------------


def test_run_returns_the_result_and_raises_the_error() -> None:
    async def ok() -> tuple[int, bool]:
        return 7, asyncio.get_running_loop() is _iothread.io_loop()

    assert run(ok(), 5) == (7, True)

    async def boom() -> None:
        raise ValueError("x")

    with pytest.raises(ValueError, match="x"):
        run(boom(), 5)
    assert _iothread._io._thread is not None
    assert _iothread._io._thread.name == "snowflakekit-io"
    assert _iothread._io._thread.daemon


def test_run_timeout_cancels_and_raises_provider_error() -> None:
    cancelled = threading.Event()

    async def hang() -> None:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    with pytest.raises(ProviderError, match=r"hang did not finish within 0\.05 s"):
        run(hang(), 0.05, what="hang")
    assert cancelled.wait(5)


def test_result_after_the_caller_gave_up_goes_to_on_abandon() -> None:
    gate = threading.Event()
    abandoned: list[int] = []
    done = threading.Event()

    async def slow() -> int:
        # Finishes even when cancelled: like a reply already in flight.
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.to_thread(gate.wait, 5)
        gate.wait(5)
        return 42

    async def on_abandon(value: int) -> None:
        abandoned.append(value)
        done.set()

    # The caller gives up; the result arrives later and is handed over.
    call = _iothread._Call()
    loop = _iothread.io_loop()
    asyncio.run_coroutine_threadsafe(_iothread._drive(call, slow(), on_abandon), loop)
    assert not call.done.wait(0.05)
    assert _iothread._abandon(call, loop) is False
    gate.set()
    assert done.wait(5)
    assert abandoned == [42]


def test_abandon_after_finish_keeps_the_result() -> None:
    async def quick() -> int:
        return 1

    call = _iothread._Call()
    loop = _iothread.io_loop()
    asyncio.run_coroutine_threadsafe(_iothread._drive(call, quick(), None), loop)
    assert call.done.wait(5)
    assert _iothread._abandon(call, loop) is True  # finished first: use it
    assert call.result == 1


def test_abandon_before_the_task_starts_cancels_it() -> None:
    call = _iothread._Call()
    call.abandoned = True
    ran: list[int] = []

    async def body() -> None:
        ran.append(1)

    loop = _iothread.io_loop()
    asyncio.run_coroutine_threadsafe(_iothread._drive(call, body(), None), loop).result(
        5
    )
    assert ran == [] and isinstance(call.error, asyncio.CancelledError)


def test_interrupted_caller_abandons_the_call(monkeypatch: pytest.MonkeyPatch) -> None:
    started = threading.Event()
    cancelled = threading.Event()

    async def hang() -> None:
        started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    def interrupted_wait(self: threading.Event, timeout: float | None = None) -> bool:
        assert started.wait(5)
        raise KeyboardInterrupt

    monkeypatch.setattr(_iothread._Call, "__init__", _call_init_with(interrupted_wait))
    with pytest.raises(KeyboardInterrupt):
        run(hang(), 5)
    assert cancelled.wait(5)


def _call_init_with(wait: Callable[..., bool]) -> Callable[[_iothread._Call], None]:
    original = _iothread._Call.__init__

    def init(self: _iothread._Call) -> None:
        original(self)
        event = self.done

        class Done(threading.Event):
            def wait(self, timeout: float | None = None) -> bool:
                return wait(self, timeout)

            def set(self) -> None:
                event.set()

        self.done = Done()

    return init


def test_a_cancelled_error_from_the_provider_becomes_provider_error() -> None:
    async def cancels() -> None:
        raise asyncio.CancelledError

    with pytest.raises(ProviderError, match="cancelled"):
        run(cancels(), 5)


def test_run_on_the_io_thread_itself_refuses() -> None:
    async def nested() -> str:
        coro = asyncio.sleep(0)
        try:
            run(coro, 1)
        except RuntimeError as exc:
            return str(exc)
        return "no error"

    assert "own I/O thread" in run(nested(), 5)


def test_default_executor_runs_after_executor_shutdown() -> None:
    # asyncio resolves host names in the default executor; ours keeps
    # working when the stock ThreadPoolExecutor refuses new work at exit.
    async def resolve() -> bool:
        loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo("localhost", 80)
        value = await loop.run_in_executor(None, lambda: 5)
        return bool(infos) and value == 5

    assert run(resolve(), 10)

    async def raises() -> None:
        def fail() -> None:
            raise OSError("x")

        await asyncio.get_running_loop().run_in_executor(None, fail)

    with pytest.raises(OSError):
        run(raises(), 5)
    executor = _iothread._ThreadPerCallExecutor()
    executor.shutdown()  # nothing to stop
    future = executor.submit(lambda: 1)
    assert future.result(5) == 1
    future = executor.submit(lambda: 1)
    future.cancel()


def test_after_fork_hook_forgets_the_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    io = _iothread._IoLoop()
    first = io.get()
    assert io.get() is first
    io._after_fork_in_child()
    second = io.get()
    assert second is not first
    for loop in (first, second):
        loop.call_soon_threadsafe(loop.stop)


# -- the adapter -----------------------------------------------------------------


class _WithHooks:
    ttl_s = 2.0
    namespace = "ns"

    def __repr__(self) -> str:
        return "WithHooks()"

    def lease_fenced(self, lease: Lease) -> bool:
        return lease.worker_id == 9

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(0, 1)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return lease

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        return None


def test_adapter_forwards_attributes_and_hooks() -> None:
    inner = _WithHooks()
    adapter = SyncProviderAdapter(inner)
    assert repr(adapter) == "WithHooks()"
    assert adapter.timeout_s == 2.0
    assert adapter.namespace == "ns"
    assert adapter.lease_fenced(Lease(0, 9)) is True
    with pytest.raises(AttributeError):
        _ = adapter.nothing_here
    lease = adapter.acquire(SnowflakeConfig())
    assert adapter.renew(lease, 1) is lease
    adapter.release(lease, 1)
    assert SyncProviderAdapter(inner, timeout_s=0.5).timeout_s == 0.5

    bare = SyncProviderAdapter.__new__(SyncProviderAdapter)
    with pytest.raises(AttributeError):
        _ = bare.provider  # no recursion before __init__ ran

    class NoTtl:
        ttl_s = float("nan")

    assert _iothread._timeout_from(NoTtl()) == _iothread._DEFAULT_TIMEOUT_S
    assert _iothread._timeout_from(object()) == _iothread._DEFAULT_TIMEOUT_S


def test_lease_fenced_hook_reaches_the_manager(fake_clock: FakeClock) -> None:
    class Fenced(_WithHooks):
        async def acquire(self, config: SnowflakeConfig) -> Lease:
            return Lease(0, 9, expires_at=fake_clock.monotonic() + 30, ttl_s=30)

    m = LeaseManager(Fenced(), SnowflakeConfig(), fake_clock, heartbeat=False)
    with pytest.raises(LeaseExpiredError):
        m.ensure()  # installed, but the hook fences it at once
    m.close()


def test_adapter_acquire_timeout_releases_the_late_lease() -> None:
    registry = MemoryRegistry(SystemClock())
    inner = registry.provider(ttl_s=30.0)
    released = threading.Event()

    class Late:
        ttl_s = 30.0

        async def acquire(self, config: SnowflakeConfig) -> Lease:
            # The claim is on the wire: it completes even if cancelled.
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(0.2)
            return inner.acquire(config)

        async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            return lease

        async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            inner.release(lease, last_timestamp_ms)
            released.set()

    adapter = SyncProviderAdapter(Late())
    monkey = pytest.MonkeyPatch()
    monkey.setattr(_iothread, "_DEFAULT_TIMEOUT_S", 0.05)
    adapter.timeout_s = 0.05
    try:
        with pytest.raises(ProviderError, match="acquire"):
            adapter.acquire(SnowflakeConfig(node_bits=0, worker_bits=0))
    finally:
        monkey.undo()
    assert released.wait(5)
    assert registry.holder(0) is None  # nobody is left holding it


# -- generator: sync calls with an async provider ----------------------------------


@pytest.fixture
def mem() -> Iterator[MemoryRegistry]:
    yield MemoryRegistry(SystemClock())


def test_sync_next_id_with_async_provider_without_a_loop(mem: MemoryRegistry) -> None:
    provider = CountingAsync(mem.provider(ttl_s=30.0))
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        gen = SnowflakeGenerator(worker_ids=provider)
        ids = [gen.next_id() for _ in range(10)] + gen.next_ids(10)
        gen.close()
    assert len(set(ids)) == 20
    assert (provider.acquires, provider.releases) == (1, 1)


async def test_sync_next_id_inside_a_loop_warns_once_to_start_first(
    mem: MemoryRegistry,
) -> None:
    provider = CountingAsync(mem.provider(ttl_s=30.0))
    gen = SnowflakeGenerator(worker_ids=provider)
    with pytest.warns(RuntimeWarning, match=r"await gen\.astart\(\)") as record:
        first = gen.next_id()  # acquires on this loop's thread: blocks it
    assert [w.filename for w in record] == [__file__]
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert gen.next_id() > first
        assert len(gen.next_ids(5)) == 5
    gen.close()  # sync close inside a loop works too
    assert provider.releases == 1

    batch = SnowflakeGenerator(worker_ids=CountingAsync(mem.provider(ttl_s=30.0)))
    with pytest.warns(RuntimeWarning, match="astart"):
        batch.next_ids(3)
    await batch.aclose()


async def test_started_generator_does_not_warn_inside_a_loop(
    mem: MemoryRegistry,
) -> None:
    gen = SnowflakeGenerator(worker_ids=CountingAsync(mem.provider(ttl_s=30.0)))
    await gen.astart()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        gen.next_id()
        gen.next_ids(3)
    await gen.aclose()


async def test_long_sync_wait_on_a_loop_warns_once(fake_clock: FakeClock) -> None:
    # 100 ms time unit, 1-bit sequence: the third ID waits for the next unit.
    cfg = SnowflakeConfig(time_unit_ms=100, sequence_bits=1, time_bits=40)
    gen = SnowflakeGenerator(cfg, worker_ids=3, clock=fake_clock)
    with pytest.warns(RuntimeWarning, match=r"sleeping \d+ ms on an event loop"):
        ids = [gen.next_id() for _ in range(3)]
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        ids += [gen.next_id() for _ in range(4)]  # waits again: no new warning
    assert ids == sorted(ids) and len(set(ids)) == 7

    batch = SnowflakeGenerator(cfg, worker_ids=4, clock=fake_clock)
    with pytest.warns(RuntimeWarning, match="anext_id"):
        batch.next_ids(5)
    # The async path never warns: it does not block the loop.
    quiet = SnowflakeGenerator(cfg, worker_ids=5, clock=fake_clock)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await quiet.anext_ids(5)
        for _ in range(3):
            await quiet.anext_id()


def test_long_sync_wait_without_a_loop_does_not_warn(fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(time_unit_ms=100, sequence_bits=1, time_bits=40)
    gen = SnowflakeGenerator(cfg, worker_ids=3, clock=fake_clock)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        gen.next_ids(5)
        assert fake_clock.sleeps


async def test_close_and_aclose_release_through_the_adapter(
    mem: MemoryRegistry,
) -> None:
    for closer in ("close", "aclose"):
        provider = CountingAsync(mem.provider(ttl_s=30.0))
        gen = SnowflakeGenerator(worker_ids=provider)
        await gen.astart()
        slot = gen.worker_id
        if closer == "close":
            gen.close()
        else:
            await gen.aclose()
        assert provider.releases == 1
        assert gen.closed
        assert mem.holder(slot) is None


async def test_cancelled_astart_leaks_no_lease(mem: MemoryRegistry) -> None:
    inner = mem.provider(ttl_s=30.0)
    started = threading.Event()
    gate = threading.Event()

    class Slow(CountingAsync):
        async def acquire(self, config: SnowflakeConfig) -> Lease:
            started.set()
            await asyncio.to_thread(gate.wait, 5)
            return await super().acquire(config)

    provider = Slow(inner)
    gen = SnowflakeGenerator(worker_ids=provider)
    task = asyncio.create_task(gen.astart())
    assert await asyncio.to_thread(started.wait, 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    gate.set()
    # The acquire finishes in the background and the generator keeps it, so
    # close() releases it; nothing is left held.
    deadline = time.monotonic() + 5
    while provider.acquires == 0 and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    await gen.aclose()
    assert provider.acquires == provider.releases == 1
    assert all(mem.holder(slot) is None for slot in range(8))


def test_freeze_without_heartbeat_still_fences(fake_clock: FakeClock) -> None:
    registry = MemoryRegistry(fake_clock)
    provider = CountingAsync(registry.provider(ttl_s=30.0))
    m = LeaseManager(provider, SnowflakeConfig(), fake_clock, heartbeat=False)
    lease = m.ensure()
    assert m.peek() is lease
    fake_clock.advance(24_000)  # past the fence: nothing renewed it
    assert m.peek() is None
    m.close()


# -- the key test: a blocked application loop -----------------------------------


def _sleep_block(seconds: float) -> None:
    time.sleep(seconds)


def _busy_block(seconds: float) -> None:
    end = time.monotonic() + seconds
    n = 0
    while time.monotonic() < end:  # pure-Python CPU work holding the loop
        n += 1


def _memory_backend() -> Callable[[], Any]:
    registry = MemoryRegistry(SystemClock())
    return lambda: registry.provider(ttl_s=TTL)


def _fakeredis_backend() -> Callable[[], Any]:
    fakeredis = pytest.importorskip("fakeredis")
    from snowflakekit.providers import AsyncRedisProvider

    server = fakeredis.FakeServer()
    return lambda: AsyncRedisProvider(
        client_factory=lambda: fakeredis.FakeAsyncRedis(server=server),
        ttl_s=TTL,
        namespace="blocked-loop",
    )


@pytest.mark.slow
@pytest.mark.parametrize("block", [_sleep_block, _busy_block], ids=["sleep", "busy"])
@pytest.mark.parametrize(
    "backend", [_memory_backend, _fakeredis_backend], ids=["memory", "fakeredis"]
)
async def test_blocked_event_loop_does_not_stop_renewal(
    block: Callable[[float], None], backend: Callable[[], Callable[[], Any]]
) -> None:
    make = backend()
    provider = CountingAsync(make())
    other_provider = CountingAsync(make())
    gen = SnowflakeGenerator(worker_ids=provider)
    other = SnowflakeGenerator(worker_ids=other_provider)
    await gen.astart()
    await other.astart()
    ids = [await gen.anext_id() for _ in range(50)]
    renews_before = provider.renews

    # A second generator on the same backend issues IDs the whole time.
    other_ids: list[int] = []
    stop = threading.Event()

    def run_other() -> None:
        while not stop.is_set():
            other_ids.extend(other.next_ids(20))
            time.sleep(0.002)

    thread = threading.Thread(target=run_other)
    thread.start()
    try:
        block(3 * TTL)  # the app's loop is stuck for three lease lengths
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            ids.append(gen.next_id())  # sync, on the loop thread
            ids.extend(gen.next_ids(5))
        ids.append(await gen.anext_id())
        ids.extend(await gen.anext_ids(5))
    finally:
        stop.set()
        thread.join(10)

    assert provider.acquires == 1, "the lease was lost and acquired again"
    assert provider.renews - renews_before >= 3, "no renewals during the block"
    stats = gen.stats()
    assert (stats.lease_acquisitions, stats.lease_renew_failures) == (1, 0)
    assert other_provider.acquires == 1
    # target="combined": a slot is a (node, worker) pair.
    assert (gen.node_id, gen.worker_id) != (other.node_id, other.worker_id)
    assert other_ids
    assert not set(ids) & set(other_ids)
    assert len(set(ids)) == len(ids)
    await gen.aclose()
    await other.aclose()
    assert provider.releases == other_provider.releases == 1


# -- interpreter exit ----------------------------------------------------------------


def test_atexit_releases_an_async_providers_lease(tmp_path: Path) -> None:
    marker = tmp_path / "released"
    code = textwrap.dedent(
        f"""
        import asyncio
        from snowflakekit import SnowflakeGenerator
        from snowflakekit.providers.base import Lease

        class P:
            ttl_s = 30.0
            async def acquire(self, config):
                return Lease(0, 1, expires_at=1e12, ttl_s=30.0)
            async def renew(self, lease, ts):
                return lease
            async def release(self, lease, ts):
                # Resolving a host needs the loop's executor, at exit too.
                await asyncio.get_running_loop().getaddrinfo("localhost", 80)
                open({str(marker)!r}, "w").write(f"released {{ts}}")

        gen = SnowflakeGenerator(worker_ids=P())
        gen.next_id()
        # No close(): the atexit hook releases the lease.
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stderr
    assert marker.read_text().startswith("released ")


def test_interrupt_after_the_result_arrived_hands_it_to_on_abandon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    abandoned: list[int] = []
    done = threading.Event()

    async def quick() -> int:
        return 5

    async def on_abandon(value: int) -> None:
        abandoned.append(value)
        done.set()

    def finished_then_interrupted(
        event: threading.Event, timeout: float | None = None
    ) -> bool:
        deadline = time.monotonic() + 5
        while not event._snowflake_done.is_set():  # type: ignore[attr-defined]
            assert time.monotonic() < deadline
            time.sleep(0.001)
        raise KeyboardInterrupt

    original = _iothread._Call.__init__

    def init(self: _iothread._Call) -> None:
        original(self)
        inner = self.done

        class Done(threading.Event):
            _snowflake_done = inner

            def wait(self, timeout: float | None = None) -> bool:
                return finished_then_interrupted(self, timeout)

            def set(self) -> None:
                inner.set()

        self.done = Done()

    monkeypatch.setattr(_iothread._Call, "__init__", init)
    with pytest.raises(KeyboardInterrupt):
        run(quick(), 5, on_abandon=on_abandon)
    assert done.wait(5)
    assert abandoned == [5]


def test_a_non_awaitable_is_reported_not_hung() -> None:
    with pytest.raises(TypeError):
        run(object(), 5)  # type: ignore[arg-type]
