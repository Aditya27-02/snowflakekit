"""End to end: real ``os.fork()`` with static and lease generators (S3.01).

``tests/test_integration_b2.py`` already covers env/k8s/ip/composite children
and a fork while another thread holds the generator lock. These tests add:
static IDs on every API path, parent and child IDs being disjoint for the
SQL and slot providers, a child that never touches the parent's lease (not
on ``close()``, not at exit), and a fork while another thread is inside the
lease manager.

Every child arms ``signal.alarm`` and the parent waits with a deadline, so a
deadlock fails the test instead of hanging it.
"""

from __future__ import annotations

import asyncio
import os
import select
import signal
import sqlite3
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path

import pytest

from snowflakekit import ForkedGeneratorError, SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers import EnvProvider, SlotProvider, SqlLeaseProvider
from snowflakekit.providers.base import Lease
from snowflakekit.runtime import lease as lease_mod
from snowflakekit.runtime.clock import SystemClock

pytestmark = [
    pytest.mark.posix,
    pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork"),
]

CFG = SnowflakeConfig(node_id=1)
CHILD_ALARM_S = 20
PARENT_DEADLINE_S = 30.0
N = 10_000


def _fork(child: Callable[[], str]) -> tuple[int, int]:
    """Fork; the child runs ``child()`` and writes its result to a pipe.

    Returns:
        ``(pid, read_fd)`` in the parent.
    """
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns when forking a multi-threaded process.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        code = 0
        try:
            signal.alarm(CHILD_ALARM_S)  # a deadlock kills the child
            os.close(read_fd)
            try:
                out = child()
            except BaseException as exc:
                out = f"error {exc!r}"
                code = 3
            data = out.encode()
            while data:
                data = data[os.write(write_fd, data) :]
        finally:
            os._exit(code)
    os.close(write_fd)
    return pid, read_fd


def _collect(pid: int, read_fd: int) -> str:
    """Read the child's output and reap it, failing after a deadline."""
    deadline = time.monotonic() + PARENT_DEADLINE_S
    chunks: list[bytes] = []
    try:
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
                pytest.fail("forked child timed out (deadlock?)")
            ready, _, _ = select.select([read_fd], [], [], left)
            if not ready:
                continue
            chunk = os.read(read_fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
    finally:
        os.close(read_fd)
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            break
        if time.monotonic() > deadline:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            pytest.fail("forked child did not exit")
        time.sleep(0.01)
    out = b"".join(chunks).decode()
    code = os.waitstatus_to_exitcode(status)
    assert code == 0, f"child exited with {code}: {out}"
    return out


def _in_child(child: Callable[[], str]) -> str:
    return _collect(*_fork(child))


def _ids_text(ids: list[int]) -> str:
    return " ".join(map(str, ids))


def _parse_ids(text: str) -> list[int]:
    return [int(x) for x in text.split()]


# -- static IDs ----------------------------------------------------------------


def _static_child(gen: SnowflakeGenerator) -> str:
    results = []
    for call in (
        gen.next_id,
        lambda: gen.next_ids(3),
        lambda: asyncio.run(gen.anext_id()),
        lambda: asyncio.run(gen.anext_ids(3)),
        lambda: gen.node_id,
        gen.start,
    ):
        try:
            call()
            results.append("issued")
        except ForkedGeneratorError:
            results.append("forked")
    gen.close()  # allowed: nothing to release
    return " ".join(results)


@pytest.mark.parametrize(
    "worker_ids",
    [5, (2, 7), EnvProvider(environ={"SNOWFLAKEKIT_WORKER_ID": "7"})],
    ids=["int", "tuple", "env"],
)
def test_static_child_refuses_every_call(worker_ids: object) -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=worker_ids)  # type: ignore[arg-type]
    before = gen.next_ids(100)
    out = _in_child(lambda: _static_child(gen))
    assert out == " ".join(["forked"] * 6)
    after = gen.next_ids(100)  # the parent keeps working
    assert after[0] > before[-1]
    assert len(set(before + after)) == 200


# -- lease providers: disjoint parent and child --------------------------------


def _sql_provider(path: Path) -> SqlLeaseProvider:
    return SqlLeaseProvider(
        lambda: sqlite3.connect(path, isolation_level=None, timeout=10),
        ttl_s=30.0,
        target="worker",
    )


@pytest.fixture(params=["sql", "slots"])
def lease_provider(request: pytest.FixtureRequest, tmp_path: Path) -> object:
    if request.param == "sql":
        return _sql_provider(tmp_path / "workers.db")
    return SlotProvider(tmp_path / "slots", max_slots=4)


def test_lease_child_gets_another_worker_and_disjoint_ids(
    lease_provider: object,
) -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=lease_provider)  # type: ignore[arg-type]
    try:
        parent_ids = gen.next_ids(N // 2)
        parent_worker = gen.worker_id

        def child() -> str:
            ids = [gen.next_id() for _ in range(N // 2)] + gen.next_ids(N // 2)
            assert ids == sorted(ids)
            worker = gen.worker_id
            gen.close()
            return f"{worker} {_ids_text(ids)}"

        pid, read_fd = _fork(child)
        # The parent keeps issuing while the child runs.
        parent_ids += gen.next_ids(N // 2)
        parent_ids += [gen.next_id() for _ in range(N // 2)]
        out = _collect(pid, read_fd)
        child_worker, *rest = out.split(" ", 1)
        child_ids = _parse_ids(rest[0])

        assert int(child_worker) != parent_worker
        assert len(child_ids) == N
        assert len(parent_ids) == N + N // 2
        assert parent_ids == sorted(parent_ids)
        assert len(set(parent_ids)) == len(parent_ids)
        assert set(parent_ids).isdisjoint(child_ids)
        assert {gen.parse(i).worker_id for i in parent_ids} == {parent_worker}
        assert {gen.parse(i).worker_id for i in child_ids} == {int(child_worker)}
        assert gen.worker_id == parent_worker
    finally:
        gen.close()


# -- the child never releases or renews the parent's lease ---------------------


def _slot_owner(path: Path, slot: int) -> object:
    with closing(sqlite3.connect(path)) as conn:
        row = conn.execute(
            "SELECT owner FROM snowflakekit_workers WHERE slot = ?", (slot,)
        ).fetchone()
    return None if row is None else row[0]


@pytest.mark.parametrize("how", ["close", "atexit", "heartbeat"])
def test_child_never_touches_the_parents_lease(tmp_path: Path, how: str) -> None:
    db = tmp_path / "workers.db"
    gen = SnowflakeGenerator(CFG, worker_ids=_sql_provider(db))
    try:
        gen.next_id()
        slot = gen.worker_id
        owner = _slot_owner(db, slot)
        assert owner is not None

        def child() -> str:
            # No ID first: the child goes straight to shutdown paths.
            if how == "close":
                gen.close()
            elif how == "atexit":
                lease_mod._close_all_at_exit()
            else:
                manager = gen._holder
                assert isinstance(manager, lease_mod.LeaseManager)
                manager.tick()
                manager.close()
            return "ok"

        assert _in_child(child) == "ok"
        assert _slot_owner(db, slot) == owner  # still the parent's
        # Nobody else can take the parent's slot.
        other = _sql_provider(db).acquire(CFG)
        assert other.worker_id != slot
        assert gen.parse(gen.next_id()).worker_id == slot
    finally:
        gen.close()


def test_standalone_manager_in_child_does_not_release(tmp_path: Path) -> None:
    """A LeaseManager used without a generator is also fork-safe."""
    db = tmp_path / "workers.db"
    manager = lease_mod.LeaseManager(
        _sql_provider(db), CFG, SystemClock(), heartbeat=False
    )
    try:
        lease = manager.ensure()
        owner = _slot_owner(db, lease.worker_id)

        def child() -> str:
            manager.close()  # the child's close must not release
            return "ok"

        assert _in_child(child) == "ok"
        assert _slot_owner(db, lease.worker_id) == owner
        assert manager.peek() is lease
    finally:
        manager.close()
    assert _slot_owner(db, lease.worker_id) != owner


# -- fork while another thread is inside the lease manager ---------------------


class _BlockingProvider:
    """Wraps a provider; ``acquire`` blocks in one chosen thread."""

    def __init__(self, inner: SqlLeaseProvider) -> None:
        self.inner = inner
        self.blocked_thread: int | None = None
        self.entered = threading.Event()
        self.go = threading.Event()

    def acquire(self, config: SnowflakeConfig) -> Lease:
        if threading.get_ident() == self.blocked_thread:
            self.entered.set()
            assert self.go.wait(10)
        return self.inner.acquire(config)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return self.inner.renew(lease, last_timestamp_ms)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.inner.release(lease, last_timestamp_ms)


@pytest.fixture
def blocking(tmp_path: Path) -> Iterator[_BlockingProvider]:
    yield _BlockingProvider(_sql_provider(tmp_path / "workers.db"))


def test_fork_while_a_thread_holds_the_lease_manager_lock(
    blocking: _BlockingProvider,
) -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=blocking)  # type: ignore[arg-type]
    parent_ids: list[int] = []

    def first_call() -> None:
        blocking.blocked_thread = threading.get_ident()
        parent_ids.extend(gen.next_ids(N))

    thread = threading.Thread(target=first_call)
    thread.start()
    try:
        # The thread is inside LeaseManager.ensure(), holding its lock.
        assert blocking.entered.wait(10)
        manager = gen._holder
        assert isinstance(manager, lease_mod.LeaseManager)
        assert manager._lock.locked()

        def child() -> str:
            ids = gen.next_ids(N)
            return f"{gen.worker_id} {_ids_text(ids)}"

        out = _in_child(child)
    finally:
        blocking.go.set()
        thread.join(10)
    assert not thread.is_alive()
    child_worker, rest = out.split(" ", 1)
    child_ids = _parse_ids(rest)
    try:
        assert len(parent_ids) == N
        assert int(child_worker) != gen.worker_id
        assert set(parent_ids).isdisjoint(child_ids)
    finally:
        gen.close()


def test_fork_during_create_table_does_not_deadlock_child(tmp_path: Path) -> None:
    # A parent thread is inside SqlLeaseProvider._ensure_table (holding the
    # table lock) when the process forks. The child must get a fresh lock.
    path = tmp_path / "workers.db"
    entered = threading.Event()
    go = threading.Event()
    blocked: list[int] = []

    def connect() -> sqlite3.Connection:
        if blocked and threading.get_ident() == blocked[0]:
            entered.set()
            go.wait(20)
        return sqlite3.connect(path, isolation_level=None, timeout=10)

    provider = SqlLeaseProvider(connect, ttl_s=30.0)

    def first() -> None:
        blocked.append(threading.get_ident())
        provider.acquire(CFG)

    thread = threading.Thread(target=first)
    thread.start()
    try:
        assert entered.wait(10)
        assert provider._table_lock.locked()

        def child() -> str:
            lease = provider.acquire(CFG)
            return str(lease.worker_id)

        out = _in_child(child)
    finally:
        go.set()
        thread.join(10)
    assert not thread.is_alive()
    assert out.isdigit()


# -- async providers: the child gets a fresh I/O loop thread --------------------


class _AsyncSql:
    """An async provider over the shared SQLite file (so parent and child
    contend for the same slots), noting the loop each call runs on."""

    def __init__(self, inner: SqlLeaseProvider) -> None:
        self.inner = inner
        self.loops: list[asyncio.AbstractEventLoop] = []

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        self.loops.append(asyncio.get_running_loop())
        return self.inner.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        self.loops.append(asyncio.get_running_loop())
        return self.inner.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.loops.append(asyncio.get_running_loop())
        self.inner.release(lease, last_timestamp_ms)


def test_async_provider_child_reacquires_on_a_fresh_io_thread(
    tmp_path: Path,
) -> None:
    from snowflakekit.runtime import _iothread

    db = tmp_path / "workers.db"
    provider = _AsyncSql(_sql_provider(db))
    gen = SnowflakeGenerator(CFG, worker_ids=provider)  # type: ignore[arg-type]
    try:
        parent_ids = gen.next_ids(N // 2)
        parent_worker = gen.worker_id
        parent_loop = _iothread.io_loop()
        parent_thread = _iothread._io._thread
        assert provider.loops == [parent_loop]

        def child() -> str:
            ids = gen.next_ids(N // 4) + [gen.next_id() for _ in range(10)]
            ids.append(asyncio.run(gen.anext_id()))
            thread = _iothread._io._thread
            assert thread is not None and thread is not parent_thread
            assert thread.is_alive()
            assert provider.loops[-1] is _iothread.io_loop()
            assert provider.loops[-1] is not parent_loop
            worker = gen.worker_id
            gen.close()  # releases the child's own lease on the new thread
            return f"{worker} {_ids_text(ids)}"

        out = _in_child(child)
        child_worker, rest = out.split(" ", 1)
        child_ids = _parse_ids(rest)
        assert int(child_worker) != parent_worker
        parent_ids += gen.next_ids(N // 2)
        assert not set(parent_ids) & set(child_ids)
        assert gen.worker_id == parent_worker  # the parent's lease is intact
        assert _slot_owner(db, int(child_worker)) is None  # child released
    finally:
        gen.close()
