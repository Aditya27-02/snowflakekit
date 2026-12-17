from __future__ import annotations

import os
import signal
import threading
import time
import warnings

import pytest

from snowflakekit import (
    InsecureWorkerIdWarning,
    SnowflakeGenerator,
    get_generator,
    id_factory,
    new_id,
    override_generator,
    reset_generators,
    set_default_generator,
)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "0")
    reset_generators()
    yield
    reset_generators()


def _gen(worker: int = 1) -> SnowflakeGenerator:
    return SnowflakeGenerator(worker_ids=worker)


def test_set_once_and_get():
    a, b = _gen(1), _gen(2)
    set_default_generator(a)
    assert get_generator() is a
    with pytest.raises(RuntimeError, match="already registered"):
        set_default_generator(b)
    assert get_generator() is a


def test_same_object_is_noop():
    a = _gen()
    set_default_generator(a)
    set_default_generator(a)
    assert get_generator() is a


def test_replace():
    a, b = _gen(1), _gen(2)
    set_default_generator(a)
    set_default_generator(b, replace=True)
    assert get_generator() is b


def test_closed_generator_can_be_replaced():
    a, b = _gen(1), _gen(2)
    set_default_generator(a)
    a.close()
    set_default_generator(b)
    assert get_generator() is b
    # the same closed object registers again too
    b.close()
    set_default_generator(b)


def test_fallback_from_env_is_shared():
    g = get_generator()
    assert g is get_generator()
    assert g.worker_id == 0
    assert new_id() > 0


def test_reset_with_nothing_registered():
    reset_generators()


def test_fallback_warns_without_worker_id(monkeypatch):
    monkeypatch.delenv("SNOWFLAKEKIT_WORKER_ID")
    with pytest.warns(InsecureWorkerIdWarning):
        get_generator()


def test_fallback_does_not_warn_with_worker_id():
    with warnings.catch_warnings():
        warnings.simplefilter("error", InsecureWorkerIdWarning)
        get_generator()


def test_latch_after_fallback_use():
    fallback = get_generator()
    real = _gen(4)
    with pytest.raises(RuntimeError, match="already handed out"):
        set_default_generator(real)
    set_default_generator(real, replace=True)
    assert get_generator() is real
    assert not fallback.closed


def test_latch_not_for_named():
    get_generator()
    g = _gen()
    set_default_generator(g, name="other")
    assert get_generator("other") is g


def test_named_and_lookup_error():
    g = _gen(6)
    with pytest.raises(LookupError, match="'orders'"):
        get_generator("orders")
    set_default_generator(g, name="orders")
    assert get_generator("orders") is g
    assert g.parse(id_factory("orders")()).worker_id == 6


def test_override_nesting_and_restore():
    base, a, b = _gen(1), _gen(2), _gen(3)
    set_default_generator(base)
    with override_generator(a) as got:
        assert got is a
        assert get_generator() is a
        with override_generator(b):
            assert get_generator() is b
            assert b.parse(new_id()).worker_id == 3
        assert get_generator() is a
    assert get_generator() is base
    assert not a.closed


def test_override_named_and_no_fallback_built():
    a = _gen(2)
    with override_generator(a, name="x"):
        assert get_generator("x") is a
        with pytest.raises(LookupError):
            get_generator("y")
    with override_generator(a):
        assert get_generator() is a
    # the override never built the fallback, so no latch
    set_default_generator(_gen(9))


def test_override_restored_on_error():
    a = _gen()
    with pytest.raises(ValueError), override_generator(a):
        raise ValueError
    set_default_generator(_gen(5))
    assert get_generator() is not a


def test_override_exit_out_of_order():
    a, b = _gen(2), _gen(3)
    first, second = override_generator(a), override_generator(b)
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert get_generator() is b
    second.__exit__(None, None, None)


def test_reset_clears_everything():
    a = _gen()
    set_default_generator(a)
    set_default_generator(a, name="n")
    reset_generators()
    with pytest.raises(LookupError):
        get_generator("n")
    assert not a.closed
    fallback = get_generator()
    assert fallback is not a
    reset_generators()
    assert fallback.closed
    set_default_generator(a)  # latch cleared


def test_new_id_uses_default():
    with _gen(7) as g:
        set_default_generator(g)
        assert g.parse(new_id()).worker_id == 7


def test_concurrent_first_get_builds_one_fallback():
    n = 16
    barrier = threading.Barrier(n)
    seen: list[SnowflakeGenerator] = []

    def worker() -> None:
        barrier.wait()
        seen.append(get_generator())

    threads = [threading.Thread(target=worker) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(seen) == n
    assert len({id(g) for g in seen}) == 1


def test_registered_while_fallback_waits_for_lock():
    # A registration that lands between the unlocked miss and the lock wins.
    from snowflakekit import registry

    g = _gen(8)
    registry._registered["default"] = g
    registry._fallback = None
    assert registry._get_fallback() is g


@pytest.mark.posix
@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_fork_while_another_thread_holds_the_registry_lock():
    # The child must not inherit a lock held by a thread that is gone there.
    from snowflakekit import registry

    held, done = threading.Event(), threading.Event()

    def hold() -> None:
        with registry._lock:
            held.set()
            done.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    assert held.wait(5)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # pragma: no cover - runs in the child
            code = 1
            try:
                signal.alarm(10)  # a deadlock kills the child
                fallback = get_generator()
                assert fallback.next_id() > 0
                set_default_generator(_gen(2), replace=True)
                with override_generator(_gen(3)):
                    pass
                code = 0
            finally:
                os._exit(code)
    finally:
        done.set()
        holder.join()
    deadline = time.monotonic() + 30
    while True:
        reaped, status = os.waitpid(pid, os.WNOHANG)
        if reaped:
            break
        if time.monotonic() > deadline:  # pragma: no cover - deadlock
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            pytest.fail("child deadlocked on the registry lock")
        time.sleep(0.01)
    assert os.waitstatus_to_exitcode(status) == 0
