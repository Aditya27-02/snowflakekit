"""Batch 2 integration: the generator with every core provider, and fork safety."""

from __future__ import annotations

import os
import signal
import sqlite3
import threading
import typing
import warnings
import weakref
from collections.abc import Callable
from pathlib import Path

import pytest

import snowflakekit
from snowflakekit import (
    ForkedGeneratorError,
    InsecureWorkerIdWarning,
    SnowflakeConfig,
    SnowflakeGenerator,
    SnowflakeID,
    SnowflakeInfo,
)
from snowflakekit.providers import (
    CompositeProvider,
    EnvProvider,
    HostnameHashProvider,
    K8sOrdinalProvider,
    PrivateIPProvider,
    SlotProvider,
    SqlLeaseProvider,
    StaticProvider,
    WorkerIdProvider,
    as_provider,
)
from snowflakekit.runtime import fork as fork_registry
from snowflakekit.runtime.lease import LeaseManager, StaticLeaseManager
from snowflakekit.testing import FakeClock, MemoryRegistry

HAS_FORK = hasattr(os, "fork")
CFG = SnowflakeConfig(node_id=1, worker_id=2)
ENV = {"SNOWFLAKEKIT_WORKER_ID": "7", "SNOWFLAKEKIT_NODE_ID": "3"}


def _ids(gen: SnowflakeGenerator, n: int = 50) -> list[SnowflakeInfo]:
    ids = [gen.next_id() for _ in range(n)] + gen.next_ids(n)
    assert ids == sorted(ids)
    assert len(set(ids)) == len(ids)
    return [gen.parse(i) for i in ids]


def _assert_carries(gen: SnowflakeGenerator, node: int, worker: int) -> None:
    for info in _ids(gen):
        assert (info.node_id, info.worker_id) == (node, worker)
    assert (gen.node_id, gen.worker_id) == (node, worker)


@pytest.fixture
def sqlite_connect(tmp_path: Path) -> Callable[[], sqlite3.Connection]:
    path = tmp_path / "workers.db"
    return lambda: sqlite3.connect(path, isolation_level=None)


# -- each core provider drives a generator -----------------------------------


def test_env_provider() -> None:
    with SnowflakeGenerator(CFG, worker_ids=EnvProvider(environ=ENV)) as gen:
        _assert_carries(gen, 3, 7)


def test_k8s_provider_with_fake_environ() -> None:
    provider = K8sOrdinalProvider(environ={"POD_NAME": "api-4"})
    with SnowflakeGenerator(CFG, worker_ids=provider) as gen:
        _assert_carries(gen, CFG.node_id, 4)


def test_private_ip_provider() -> None:
    # node target: 5 node bits -> slot = int(ip) & 31 = 5
    provider = PrivateIPProvider(ip="10.0.1.5")
    with SnowflakeGenerator(CFG, worker_ids=provider) as gen:
        _assert_carries(gen, 5, CFG.worker_id)


def test_hostname_hash_provider() -> None:
    provider = HostnameHashProvider(hostname="web-1.internal")
    with pytest.warns(InsecureWorkerIdWarning):
        expected = provider.acquire(CFG)
    with pytest.warns(InsecureWorkerIdWarning):
        gen = SnowflakeGenerator(CFG, worker_ids=provider)
    with gen:
        _assert_carries(gen, expected.node_id, expected.worker_id)


@pytest.mark.posix
def test_slot_provider_gives_each_generator_its_own_worker(tmp_path: Path) -> None:
    gens = [
        SnowflakeGenerator(CFG, worker_ids=SlotProvider(tmp_path, max_slots=4))
        for _ in range(3)
    ]
    try:
        for expected_worker, gen in enumerate(gens):
            _assert_carries(gen, CFG.node_id, expected_worker)
    finally:
        for gen in gens:
            gen.close()


def test_sqlite_lease_provider(
    sqlite_connect: Callable[[], sqlite3.Connection],
) -> None:
    cfg = SnowflakeConfig(node_bits=2, worker_bits=2)
    gens = [
        SnowflakeGenerator(cfg, worker_ids=SqlLeaseProvider(sqlite_connect))
        for _ in range(3)
    ]
    try:
        seen = set()
        for gen in gens:
            infos = _ids(gen)
            pairs = {(i.node_id, i.worker_id) for i in infos}
            assert len(pairs) == 1
            seen |= pairs
        assert len(seen) == 3  # every generator holds a distinct combined slot
    finally:
        for gen in gens:
            gen.close()


@pytest.mark.posix
def test_composite_ip_node_and_slot_worker(tmp_path: Path) -> None:
    composite = CompositeProvider(
        node=PrivateIPProvider(ip="192.168.7.9"),
        worker=SlotProvider(tmp_path, max_slots=4),
    )
    assert not composite.is_static
    with SnowflakeGenerator(CFG, worker_ids=composite) as gen:
        _assert_carries(gen, 9, 0)


def test_core_providers_importable_from_package() -> None:
    from snowflakekit import providers

    for name in (
        "CompositeProvider",
        "EnvProvider",
        "HostnameHashProvider",
        "K8sOrdinalProvider",
        "PrivateIPProvider",
        "SlotProvider",
        "SqlLeaseProvider",
        "SqlDialect",
        "SQLITE",
        "StaticProvider",
        "CallableProvider",
    ):
        assert name in providers.__all__
        assert getattr(providers, name) is not None


# -- fork classification (owner decision 4) ----------------------------------


@pytest.mark.parametrize(
    "provider",
    [
        EnvProvider(environ=ENV),
        HostnameHashProvider(hostname="h"),
        K8sOrdinalProvider(environ={"POD_INDEX": "1"}),
        PrivateIPProvider(ip="10.0.0.1"),
        CompositeProvider(
            node=PrivateIPProvider(ip="10.0.0.1"),
            worker=K8sOrdinalProvider(environ={"POD_INDEX": "1"}),
        ),
        CompositeProvider(node=StaticProvider(1, 0), worker=EnvProvider(environ=ENV)),
    ],
    ids=["env", "hostname", "k8s", "ip", "composite-ip-k8s", "composite-static-env"],
)
def test_inherited_state_providers_are_static(provider: WorkerIdProvider) -> None:
    assert as_provider(provider, CFG) == (provider, True)


def test_composite_with_a_lease_part_is_not_static(tmp_path: Path) -> None:
    registry = MemoryRegistry(FakeClock())
    composite = CompositeProvider(
        node=K8sOrdinalProvider(environ={"POD_INDEX": "1"}, target="node"),
        worker=registry.provider(target="worker"),
    )
    assert as_provider(composite, CFG) == (composite, False)


# -- weak references and the at-fork registry --------------------------------


def test_generator_and_lease_manager_support_weakrefs(fake_clock: FakeClock) -> None:
    gen = SnowflakeGenerator(CFG)
    assert weakref.ref(gen)() is gen
    assert gen in fork_registry._registry
    manager = LeaseManager(
        MemoryRegistry(fake_clock).provider(), CFG, fake_clock, heartbeat=False
    )
    try:
        assert weakref.ref(manager)() is manager
    finally:
        manager.close()
    static = StaticLeaseManager(StaticProvider(0, 0), CFG)
    assert weakref.ref(static)() is static


def test_after_fork_hook_replaces_the_generator_lock() -> None:
    gen = SnowflakeGenerator(CFG)
    old = gen._lock
    old.acquire()  # as if another thread held it at fork time
    try:
        gen._after_fork_in_child()
        assert gen._lock is not old
        assert not gen._lock.locked()
    finally:
        old.release()


# -- real fork() -------------------------------------------------------------


def _run_in_child(gen: SnowflakeGenerator) -> str:
    """Fork; the child calls ``gen.next_id()`` and reports the outcome."""
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns when forking a multi-threaded process.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        try:
            signal.alarm(10)  # a deadlock kills the child instead of hanging
            os.close(read_fd)
            try:
                info = gen.parse(gen.next_id())
                out = f"id {info.node_id} {info.worker_id}"
            except ForkedGeneratorError:
                out = "forked"
            except BaseException as exc:
                out = f"error {exc!r}"
            os.write(write_fd, out.encode())
        finally:
            os._exit(0)
    os.close(write_fd)
    with os.fdopen(read_fd, "rb") as reader:
        data = reader.read().decode()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0, data
    return data


@pytest.mark.posix
@pytest.mark.skipif(not HAS_FORK, reason="needs os.fork")
@pytest.mark.parametrize(
    "provider",
    [
        EnvProvider(environ=ENV),
        K8sOrdinalProvider(environ={"POD_INDEX": "3"}),
        PrivateIPProvider(ip="10.0.0.9"),
        CompositeProvider(
            node=PrivateIPProvider(ip="10.0.0.9"),
            worker=K8sOrdinalProvider(environ={"POD_INDEX": "3"}),
        ),
    ],
    ids=["env", "k8s", "ip", "composite"],
)
def test_fork_child_with_inherited_provider_raises(provider: WorkerIdProvider) -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=provider)
    before = gen.next_id()
    assert _run_in_child(gen) == "forked"
    assert gen.next_id() > before  # the parent keeps working


def _fork_while_lock_held(gen: SnowflakeGenerator) -> str:
    held = threading.Event()
    done = threading.Event()

    def hold() -> None:
        with gen._lock:
            held.set()
            done.wait(5)

    thread = threading.Thread(target=hold)
    thread.start()
    try:
        assert held.wait(5)
        return _run_in_child(gen)
    finally:
        done.set()
        thread.join()


@pytest.mark.posix
@pytest.mark.skipif(not HAS_FORK, reason="needs os.fork")
def test_fork_with_lock_held_static_child_raises() -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=EnvProvider(environ=ENV))
    gen.next_id()
    assert _fork_while_lock_held(gen) == "forked"
    gen.next_id()


@pytest.mark.posix
@pytest.mark.skipif(not HAS_FORK, reason="needs os.fork")
def test_fork_with_lock_held_lease_child_reacquires(tmp_path: Path) -> None:
    gen = SnowflakeGenerator(CFG, worker_ids=SlotProvider(tmp_path, max_slots=4))
    try:
        gen.next_id()
        assert gen.worker_id == 0
        out = _fork_while_lock_held(gen)
        kind, node, worker = out.split()
        assert kind == "id", out
        assert int(node) == CFG.node_id
        assert int(worker) != 0  # the child took another slot
        assert gen.parse(gen.next_id()).worker_id == 0
    finally:
        gen.close()


# -- SnowflakeID ---------------------------------------------------------------


async def test_snowflake_id_type() -> None:
    assert snowflakekit.SnowflakeID is SnowflakeID
    assert "SnowflakeID" in snowflakekit.__all__
    assert SnowflakeID(5) == 5
    assert type(SnowflakeID(5)) is int

    gen = SnowflakeGenerator(CFG)
    new_id = gen.next_id()
    assert type(new_id) is int
    assert type(await gen.anext_id()) is int
    assert all(type(i) is int for i in gen.next_ids(3))
    assert gen.parse(new_id).id == new_id

    hints = typing.get_type_hints(SnowflakeGenerator.next_id)
    assert hints["return"] is SnowflakeID
    assert typing.get_type_hints(SnowflakeGenerator.anext_id)["return"] is SnowflakeID
    assert (
        typing.get_type_hints(SnowflakeGenerator.next_ids)["return"]
        == list[SnowflakeID]
    )
    assert (
        typing.get_type_hints(SnowflakeGenerator.anext_ids)["return"]
        == list[SnowflakeID]
    )
    assert typing.get_type_hints(SnowflakeInfo)["id"] is SnowflakeID
