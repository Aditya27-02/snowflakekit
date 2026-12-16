"""Tests for the at-fork registry in snowflakekit.runtime.fork."""

from __future__ import annotations

import gc
import multiprocessing
import os
import threading
import warnings
import weakref
from collections.abc import Iterator
from pathlib import Path

import pytest

from snowflakekit.runtime import fork


class Recorder:
    """ForkAware test double that records its hook calls."""

    def __init__(self, calls: list[str], name: str = "ok") -> None:
        self.calls = calls
        self.name = name

    def _after_fork_in_child(self) -> None:
        self.calls.append(self.name)


class Failing:
    """ForkAware test double whose hook raises."""

    def _after_fork_in_child(self) -> None:
        raise ValueError("boom")


class FileMarker:
    """ForkAware test double that creates a file when its hook runs."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _after_fork_in_child(self) -> None:
        self.path.write_text(str(os.getpid()))


@pytest.fixture(autouse=True)
def _isolated_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Give each test an empty registry, restored afterwards."""
    monkeypatch.setattr(fork, "_registry", weakref.WeakSet())
    monkeypatch.setattr(fork, "_lock", threading.Lock())
    yield


def test_register_runs_hook_and_dedups() -> None:
    calls: list[str] = []
    obj = Recorder(calls)
    fork.register(obj)
    fork.register(obj)
    fork._run_child_hooks()
    assert calls == ["ok"]


def test_registry_does_not_keep_objects_alive() -> None:
    calls: list[str] = []
    obj = Recorder(calls)
    ref = weakref.ref(obj)
    fork.register(obj)
    del obj
    gc.collect()
    assert ref() is None
    assert len(fork._registry) == 0
    fork._run_child_hooks()
    assert calls == []


def test_failing_hook_warns_and_others_still_run() -> None:
    calls: list[str] = []
    good_a, bad, good_b = Recorder(calls, "a"), Failing(), Recorder(calls, "b")
    for obj in (good_a, bad, good_b):
        fork.register(obj)
    with pytest.warns(RuntimeWarning, match="Failing"):
        fork._run_child_hooks()
    assert sorted(calls) == ["a", "b"]


def test_failing_hook_with_error_filter_does_not_stop_others() -> None:
    calls: list[str] = []
    bad, good = Failing(), Recorder(calls)
    fork.register(bad)
    fork.register(good)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        fork._run_child_hooks()
    assert calls == ["ok"]


def test_child_hook_replaces_held_lock() -> None:
    calls: list[str] = []
    obj = Recorder(calls)
    fork.register(obj)
    held = fork._lock
    held.acquire()  # simulate another thread holding the lock at fork time
    try:
        fork._run_child_hooks()
    finally:
        held.release()
    assert calls == ["ok"]
    assert fork._lock is not held


def test_register_rejects_non_weakrefable() -> None:
    class Slotted:
        __slots__ = ()

        def _after_fork_in_child(self) -> None:
            pass

    with pytest.raises(TypeError):
        fork.register(Slotted())


def _fork_and_report(obj: Recorder) -> str:
    """Fork; in the child, report the recorded hook calls through a pipe."""
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns when forking a multi-threaded process.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        try:
            os.close(read_fd)
            os.write(write_fd, ",".join(obj.calls).encode() or b"-")
        finally:
            os._exit(0)
    os.close(write_fd)
    with os.fdopen(read_fd, "rb") as reader:
        data = reader.read().decode()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    return data


@pytest.mark.posix
def test_real_fork_runs_hook_in_child_only() -> None:
    if not hasattr(os, "fork"):
        pytest.skip("os.fork not available")
    calls: list[str] = []
    obj = Recorder(calls, "child")
    fork.register(obj)
    assert _fork_and_report(obj) == "child"
    assert calls == []  # the parent's hook did not run


@pytest.mark.posix
def test_real_fork_skips_collected_objects() -> None:
    if not hasattr(os, "fork"):
        pytest.skip("os.fork not available")
    calls: list[str] = []
    dead = Recorder(calls, "dead")
    fork.register(dead)
    del dead
    gc.collect()
    probe = Recorder(calls, "probe")
    fork.register(probe)
    assert _fork_and_report(probe) == "probe"


@pytest.mark.posix
@pytest.mark.slow
def test_spawn_context_does_not_run_hooks(tmp_path: Path) -> None:
    marker = tmp_path / "hook-ran"
    obj = FileMarker(marker)
    fork.register(obj)
    ctx = multiprocessing.get_context("spawn")
    proc = ctx.Process(target=os.getpid)
    proc.start()
    proc.join(timeout=30)
    assert proc.exitcode == 0
    assert not marker.exists()
