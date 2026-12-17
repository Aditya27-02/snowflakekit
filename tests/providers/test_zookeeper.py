"""ZooKeeperProvider (S3.05): unit tests on a fake kazoo, plus integration."""

from __future__ import annotations

import os
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator

import pytest

pytest.importorskip("kazoo")

from kazoo.exceptions import ConnectionLoss

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    ConfigError,
    InsecureWorkerIdWarning,
    LeaseError,
    LeaseExpiredError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease
from snowflakekit.providers.zookeeper import ZooKeeperProvider
from snowflakekit.runtime.lease import LeaseManager
from snowflakekit.testing import FakeClock, provider_conformance
from tests.fakes.fake_kazoo import FakeKazooClient, FakeZooKeeper

# 2 node bits x 1 worker bit: 8 combined slots, 2 worker slots.
SMALL = {"node_bits": 2, "worker_bits": 1, "sequence_bits": 19}
TS = 1_767_225_600_000


@pytest.fixture
def server() -> FakeZooKeeper:
    return FakeZooKeeper()


@pytest.fixture
def config() -> SnowflakeConfig:
    return SnowflakeConfig(**SMALL)  # type: ignore[arg-type]


def started(server: FakeZooKeeper, timeout: float = 10.0) -> FakeKazooClient:
    client = FakeKazooClient(server, timeout=timeout)
    client.start()
    return client


def session_of(lease: Lease) -> int:
    return lease.token.session_id  # type: ignore[attr-defined, no-any-return]


def path_of(lease: Lease) -> str:
    return lease.token.path  # type: ignore[attr-defined, no-any-return]


# -- conformance ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("target", "capacity"), [("combined", 8), ("worker", 2), ("node", 4)]
)
def test_conformance_on_fake(
    server: FakeZooKeeper,
    config: SnowflakeConfig,
    fake_clock: FakeClock,
    target: str,
    capacity: int,
) -> None:
    clients: dict[int, FakeKazooClient] = {}

    def make() -> ZooKeeperProvider:
        client = started(server)
        assert client.client_id is not None
        clients[client.client_id[0]] = client
        return ZooKeeperProvider(client, target=target, clock=fake_clock)  # type: ignore[arg-type]

    def force_expire(lease: Lease) -> None:
        clients[session_of(lease)].expire_session()

    provider_conformance(
        make,
        config=config,
        force_expire=force_expire,
        capacity=capacity,
        clock=fake_clock,
    )


# -- acquire --------------------------------------------------------------------


def test_acquire_creates_ephemeral_znode_and_deadline(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    client = started(server, timeout=6.0)
    provider = ZooKeeperProvider(client, namespace="ns1", clock=fake_clock)  # type: ignore[arg-type]
    before = fake_clock.monotonic()
    lease = provider.acquire(config)
    assert lease.ttl_s == 6.0
    assert lease.expires_at == pytest.approx(before + 6.0)
    assert lease.last_timestamp_ms is None
    assert path_of(lease).startswith("/snowflakekit/ns1/workers/")
    stat = client.exists(path_of(lease))
    assert stat is not None
    assert stat.ephemeralOwner == session_of(lease) == client.client_id[0]  # type: ignore[index]


def test_acquire_full_raises(server: FakeZooKeeper, config: SnowflakeConfig) -> None:
    providers = [
        ZooKeeperProvider(started(server), target="worker")  # type: ignore[arg-type]
        for _ in range(3)
    ]
    providers[0].acquire(config)
    providers[1].acquire(config)
    with pytest.raises(NoWorkerIdAvailableError, match="all 2 worker-ID slots"):
        providers[2].acquire(config)


def test_acquire_retries_when_create_races(
    server: FakeZooKeeper, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Another process creates the chosen slot between get_children and create.
    rival = started(server)
    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]
    real_create = client.create
    raced: list[str] = []

    def racing_create(path: str, *args: object, **kwargs: object) -> object:
        if "/workers/" in path and not raced:
            raced.append(path)
            rival.create(path, b"rival", ephemeral=True)
        return real_create(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(client, "create", racing_create)
    lease = provider.acquire(config)
    assert path_of(lease) != raced[0]


def test_acquire_reads_last_ts_of_slot(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    first = ZooKeeperProvider(started(server), target="worker")  # type: ignore[arg-type]
    lease = first.acquire(config)
    first.release(lease, TS)
    for _ in range(2):  # both slots, so the released one is among them
        p = ZooKeeperProvider(started(server), target="worker")  # type: ignore[arg-type]
        got = p.acquire(config)
        if got.worker_id == lease.worker_id:
            assert got.last_timestamp_ms == TS
        else:
            assert got.last_timestamp_ms is None


def test_acquire_while_suspended_or_disconnected(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    client.suspend()
    with pytest.raises(ProviderError, match="suspended"):
        provider.acquire(config)
    client.resume()
    provider.acquire(config)
    idle = FakeKazooClient(server)  # never started
    with pytest.raises(ProviderError, match="not connected"):
        ZooKeeperProvider(idle).acquire(config)  # type: ignore[arg-type]


def test_backend_errors_become_provider_error(
    server: FakeZooKeeper, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)

    def boom(*args: object, **kwargs: object) -> object:
        raise ConnectionLoss()

    monkeypatch.setattr(client, "exists", boom)
    with pytest.raises(ProviderError) as info:
        provider.renew(lease, TS)
    assert isinstance(info.value.__cause__, ConnectionLoss)
    monkeypatch.setattr(client, "get_children", boom)
    with pytest.raises(ProviderError):
        ZooKeeperProvider(client, namespace="other").acquire(config)  # type: ignore[arg-type]


def test_failed_last_ts_read_frees_the_slot(
    server: FakeZooKeeper, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]

    def boom(*args: object, **kwargs: object) -> object:
        raise ConnectionLoss()

    monkeypatch.setattr(client, "get", boom)
    with pytest.raises(ProviderError):
        provider.acquire(config)
    assert client.get_children("/snowflakekit/default/workers") == []


# -- renew / connection states ----------------------------------------------------


def test_renew_stores_max_and_extends(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client, clock=fake_clock)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    fake_clock.advance(3_000)
    renewed = provider.renew(lease, TS)
    assert renewed.expires_at == pytest.approx(lease.expires_at + 3.0)  # type: ignore[operator]
    provider.renew(renewed, TS - 10)  # lower value is ignored
    slot = lease.token.slot  # type: ignore[attr-defined]
    data, _ = client.get(f"/snowflakekit/default/last_ts/{slot}")
    assert int(data) == TS


def test_suspended_renew_is_provider_error_then_recovers(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    client.suspend()
    with pytest.raises(ProviderError, match="suspended"):
        provider.renew(lease, TS)
    with pytest.raises(ProviderError, match="suspended"):
        provider.release(lease, TS)
    client.resume()  # same session: the znode survived
    provider.renew(lease, TS)


def test_lost_session_renew_is_lease_lost(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    client.expire_session(reconnect=False)
    with pytest.raises(LeaseLostError, match="lost"):
        provider.renew(lease, TS)
    assert path_of(lease) not in server.nodes


def test_lost_then_reconnected_renew_is_lease_lost(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    client.expire_session()  # new session, old ephemeral znode gone
    assert client.exists(path_of(lease)) is None
    with pytest.raises(LeaseLostError):
        provider.renew(lease, TS)
    # A fresh acquire on the new session works and is renewable.
    again = provider.acquire(config)
    assert session_of(again) == client.client_id[0]  # type: ignore[index]
    provider.renew(again, TS)


def test_renew_checks_ephemeral_owner(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    # The znode is replaced by another session without this client seeing LOST.
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    server.close_session(session_of(lease))
    other = started(server)
    other.create(path_of(lease), b"other", ephemeral=True)
    with pytest.raises(LeaseLostError, match="owned by another session"):
        provider.renew(lease, TS)
    provider.release(lease, TS)  # must not delete the other owner's znode
    stat = other.exists(path_of(lease))
    assert stat is not None and stat.ephemeralOwner == other.client_id[0]  # type: ignore[index]


def test_stopped_client_renew_is_lease_lost(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    client.stop()
    with pytest.raises(LeaseLostError):
        provider.renew(lease, TS)


def test_release_writes_last_ts_before_delete(
    server: FakeZooKeeper, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    order: list[str] = []
    real_create, real_delete = client.create, client.delete

    def create(path: str, *args: object, **kwargs: object) -> object:
        order.append(f"create {path}")
        return real_create(path, *args, **kwargs)  # type: ignore[arg-type]

    def delete(path: str, *args: object, **kwargs: object) -> object:
        order.append(f"delete {path}")
        return real_delete(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(client, "create", create)
    monkeypatch.setattr(client, "delete", delete)
    provider.release(lease, TS)
    assert [o.split()[0] for o in order] == ["create", "delete"]
    assert "/last_ts/" in order[0] and order[1] == f"delete {path_of(lease)}"
    provider.release(lease, TS)  # idempotent


def test_store_last_retries_on_bad_version(
    server: FakeZooKeeper, config: SnowflakeConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    client = started(server)
    rival = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    provider.renew(lease, TS)
    path = f"/snowflakekit/default/last_ts/{lease.token.slot}"  # type: ignore[attr-defined]
    real_get = client.get
    bumped: list[bool] = []

    def get(p: str) -> object:
        result = real_get(p)
        if p == path and not bumped:  # a rival raises the value in between
            bumped.append(True)
            rival.set(path, str(TS + 50).encode())
        return result

    monkeypatch.setattr(client, "get", get)
    provider.renew(lease, TS + 10)  # lower than the rival's: keep the rival's
    assert int(client.get(path)[0]) == TS + 50
    provider.renew(lease, TS + 100)
    assert int(client.get(path)[0]) == TS + 100


def test_listener_is_registered_and_never_removed(server: FakeZooKeeper) -> None:
    client = started(server)
    ZooKeeperProvider(client)  # type: ignore[arg-type]
    assert len(client._listeners) == 1
    client.suspend()
    client.resume()
    client.expire_session()
    assert len(client._listeners) == 1


# -- validation, extras ---------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"root": "snowflakekit"}, "root"),
        ({"root": "/a/"}, "root"),
        ({"root": "/a b"}, "root"),
        ({"namespace": "a/b"}, "namespace"),
        ({"namespace": ""}, "namespace"),
        ({"target": "slot"}, "target"),
    ],
)
def test_invalid_arguments(
    server: FakeZooKeeper, kwargs: dict[str, object], field: str
) -> None:
    with pytest.raises(ConfigError) as info:
        ZooKeeperProvider(started(server), **kwargs)  # type: ignore[arg-type]
    assert info.value.field == field


def test_wrong_token_is_type_error(
    server: FakeZooKeeper, config: SnowflakeConfig
) -> None:
    provider = ZooKeeperProvider(started(server))  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        provider.renew(Lease(node_id=0, worker_id=0), TS)


def test_missing_kazoo_raises_missing_extra(
    server: FakeZooKeeper, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in list(sys.modules):
        if name == "kazoo" or name.startswith("kazoo."):
            monkeypatch.setitem(sys.modules, name, None)  # type: ignore[arg-type]
    monkeypatch.setitem(sys.modules, "kazoo", None)  # type: ignore[arg-type]
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[zookeeper\]"):
        ZooKeeperProvider(FakeKazooClient(server))  # type: ignore[arg-type]


# -- fencing through LeaseManager and the generator ----------------------------


def test_lease_manager_fences_while_suspended(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    client = started(server, timeout=10.0)
    provider = ZooKeeperProvider(client, clock=fake_clock)  # type: ignore[arg-type]
    manager = LeaseManager(provider, config, fake_clock, heartbeat=False)
    lease = manager.ensure()
    client.suspend()
    assert manager.peek() is None  # fenced at once, not at the deadline
    with pytest.raises(LeaseExpiredError):
        manager.ensure()
    fake_clock.advance(4_000)
    manager.tick()  # renew fails; the old lease is kept
    client.resume()  # same session: usable again until its deadline
    assert manager.peek() is lease
    client.suspend()
    fake_clock.advance(8_500)  # past expires_at
    with pytest.raises(LeaseExpiredError):
        manager.ensure()
    client.resume()  # session survived the blip: same slot again
    fake_clock.advance(1_000)  # past the backoff after the failed renewal
    again = manager.ensure()
    assert (again.node_id, again.worker_id) == (lease.node_id, lease.worker_id)
    manager.close()


def test_lease_fenced_tracks_connection_state(server: FakeZooKeeper) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(SnowflakeConfig(**SMALL))  # type: ignore[arg-type]
    assert provider.lease_fenced(lease) is False
    client.suspend()
    assert provider.lease_fenced(lease) is True
    client.resume()
    assert provider.lease_fenced(lease) is False
    client.expire_session()  # LOST, then CONNECTED with a new session
    assert provider.lease_fenced(lease) is True
    fresh = provider.acquire(SnowflakeConfig(**SMALL))  # type: ignore[arg-type]
    assert provider.lease_fenced(fresh) is False
    foreign = Lease(node_id=0, worker_id=0, token=object())
    assert provider.lease_fenced(foreign) is True


def test_generator_stops_on_suspend_before_any_deadline(
    server: FakeZooKeeper, fake_clock: FakeClock
) -> None:
    # The server may negotiate a session much shorter than the requested
    # 120 s, so the local deadline alone is too late: a SUSPENDED connection
    # must stop IDs at once, with no clock movement at all.
    config = SnowflakeConfig(node_bits=0, worker_bits=0, sequence_bits=22)
    with pytest.warns(InsecureWorkerIdWarning, match="maxSessionTimeout"):
        provider = ZooKeeperProvider(started(server, timeout=120.0), clock=fake_clock)  # type: ignore[arg-type]
    client = provider._client
    gen = SnowflakeGenerator(config, worker_ids=provider, clock=fake_clock)
    try:
        gen.next_id()
        client.suspend()
        with pytest.raises(LeaseExpiredError):
            gen.next_id()
        client.resume()
        gen.next_id()
        fake_clock.advance(10_001)  # past the backoff after the failed renewal
        # The server expired the (short) session: a rival takes the only slot.
        client.expire_session(reconnect=False)
        ZooKeeperProvider(started(server), clock=fake_clock).acquire(config)  # type: ignore[arg-type]
        with pytest.raises(LeaseError):
            gen.next_id()
    finally:
        gen.close()


def test_session_timeout_warning_threshold(server: FakeZooKeeper) -> None:
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        ZooKeeperProvider(started(server, timeout=40.0))  # type: ignore[arg-type]
    with pytest.warns(InsecureWorkerIdWarning):
        ZooKeeperProvider(started(server, timeout=40.5))  # type: ignore[arg-type]


def test_lease_manager_reacquires_after_session_loss(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    client = started(server)
    provider = ZooKeeperProvider(client, clock=fake_clock)  # type: ignore[arg-type]
    manager = LeaseManager(provider, config, fake_clock, heartbeat=False)
    manager.ensure()
    manager.note_issued(TS)
    generation = manager.generation
    fake_clock.advance(4_000)
    manager.tick()  # stores TS
    client.expire_session()
    fake_clock.advance(4_000)
    manager.tick()  # LeaseLostError: the lease is dropped at once
    assert manager.peek() is None
    lease = manager.ensure()
    assert manager.generation == generation + 1
    assert session_of(lease) == client.client_id[0]  # type: ignore[index]
    manager.close()


def test_generator_issues_no_ids_after_session_is_gone(
    server: FakeZooKeeper, fake_clock: FakeClock
) -> None:
    # Only one combined slot exists and a rival holds it after our session
    # expires: the generator must stop issuing IDs, not reuse the slot.
    config = SnowflakeConfig(node_bits=0, worker_bits=0, sequence_bits=22)
    client = started(server)
    provider = ZooKeeperProvider(client, clock=fake_clock)  # type: ignore[arg-type]
    gen = SnowflakeGenerator(config, worker_ids=provider, clock=fake_clock)
    try:
        gen.next_id()
        client.expire_session(reconnect=False)
        rival = ZooKeeperProvider(started(server), clock=fake_clock)  # type: ignore[arg-type]
        rival.acquire(config)
        fake_clock.advance(10_000)
        with pytest.raises(LeaseError):
            gen.next_id()
        client.start()  # new session; the only slot is the rival's
        fake_clock.advance(1_000)  # past the backoff after the failed acquire
        with pytest.raises(NoWorkerIdAvailableError):
            gen.next_id()
    finally:
        gen.close()


# -- integration ------------------------------------------------------------------

ZK_HOSTS = os.environ.get("SNOWFLAKEKIT_TEST_ZK_HOSTS")


@pytest.fixture
def zk_hosts() -> str:
    if not ZK_HOSTS:
        pytest.skip("SNOWFLAKEKIT_TEST_ZK_HOSTS is not set")
    return ZK_HOSTS


@pytest.fixture
def real_clients(zk_hosts: str) -> Iterator[Callable[[], object]]:
    from kazoo.client import KazooClient

    made: list[KazooClient] = []

    def make() -> KazooClient:
        client = KazooClient(hosts=zk_hosts, timeout=10.0)
        client.start(timeout=15)
        made.append(client)
        return client

    yield make
    for client in made:
        try:
            client.stop()
        finally:
            client.close()


def _expire_real_session(client: object, zk_hosts: str) -> None:
    """Close ``client``'s session from a twin client, then wait for LOST.

    The twin attaches to the same session and closes it. The original client
    may win the session back before the close lands, so retry until it sees
    LOST, then wait until it runs a new session.
    """
    from kazoo.client import KazooClient
    from kazoo.protocol.states import KazooState

    old = client.client_id  # type: ignore[attr-defined]
    lost = threading.Event()

    def listener(state: str) -> None:
        if state == KazooState.LOST:
            lost.set()

    client.add_listener(listener)  # type: ignore[attr-defined]
    deadline = time.monotonic() + 30
    while not lost.is_set():
        if time.monotonic() > deadline:
            raise AssertionError("the client did not see its session expire")
        twin = KazooClient(hosts=zk_hosts, client_id=old, timeout=10.0)
        try:
            twin.start(timeout=5)
            twin.stop()  # closes the shared session; the server drops ephemerals
        finally:
            twin.close()
        lost.wait(1.0)
    while True:
        cid = client.client_id  # type: ignore[attr-defined]
        if cid is not None and cid[0] != old[0]:
            break
        if time.monotonic() > deadline:
            raise AssertionError("the client did not start a new session")
        time.sleep(0.05)
    client.remove_listener(listener)  # type: ignore[attr-defined]


@pytest.mark.integration
@pytest.mark.parametrize(("target", "capacity"), [("worker", 2), ("combined", 8)])
def test_conformance_real_zookeeper(
    zk_hosts: str,
    real_clients: Callable[[], object],
    config: SnowflakeConfig,
    target: str,
    capacity: int,
) -> None:
    namespace = f"it-{uuid.uuid4().hex}"
    by_session: dict[int, object] = {}

    def make() -> ZooKeeperProvider:
        client = real_clients()
        by_session[client.client_id[0]] = client  # type: ignore[attr-defined]
        return ZooKeeperProvider(client, namespace=namespace, target=target)  # type: ignore[arg-type]

    def force_expire(lease: Lease) -> None:
        _expire_real_session(by_session[session_of(lease)], zk_hosts)

    provider_conformance(
        make, config=config, force_expire=force_expire, capacity=capacity
    )


@pytest.mark.integration
def test_generator_on_real_zookeeper(
    real_clients: Callable[[], object], config: SnowflakeConfig
) -> None:
    namespace = f"it-{uuid.uuid4().hex}"
    provider = ZooKeeperProvider(real_clients(), namespace=namespace)  # type: ignore[arg-type]
    with SnowflakeGenerator(config, worker_ids=provider) as gen:
        ids = gen.next_ids(1_000)
    assert len(set(ids)) == 1_000


# -- review fixes (S5.14) -------------------------------------------------------

FOUR_WORKERS = {"node_bits": 0, "worker_bits": 2, "node_id": 0, "worker_id": 0}


def _lossy_create(client: FakeKazooClient) -> Callable[[], None]:
    """Make ephemeral creates apply on the server but lose the reply."""
    orig = client.create

    def lossy(*args: object, **kwargs: object) -> object:
        if kwargs.get("ephemeral"):
            orig(*args, **kwargs)  # type: ignore[arg-type]
            raise ConnectionLoss()
        return orig(*args, **kwargs)  # type: ignore[arg-type]

    client.create = lossy  # type: ignore[method-assign]

    def restore() -> None:
        client.create = orig  # type: ignore[method-assign]

    return restore


def test_lost_create_reply_does_not_leak_slots(server: FakeZooKeeper) -> None:
    config = SnowflakeConfig(**FOUR_WORKERS)  # type: ignore[arg-type]
    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]
    restore = _lossy_create(client)
    with pytest.raises(ProviderError):
        provider.acquire(config)
    orphans = client.get_children(provider._workers)
    assert len(orphans) == 1
    # Lossy again: the orphan is reused, so no second create is attempted.
    lease = provider.acquire(config)
    restore()
    assert client.get_children(provider._workers) == orphans
    assert str(lease.worker_id) == orphans[0]
    provider.renew(lease, TS)
    others = [provider.acquire(config) for _ in range(3)]
    assert len({lease.worker_id, *(o.worker_id for o in others)}) == 4
    with pytest.raises(NoWorkerIdAvailableError):
        provider.acquire(config)


def test_orphan_outside_capacity_is_deleted(
    server: FakeZooKeeper, monkeypatch: pytest.MonkeyPatch
) -> None:
    from snowflakekit.providers import zookeeper as zk_mod

    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]
    monkeypatch.setattr(zk_mod.random, "randrange", lambda n: n - 1)
    restore = _lossy_create(client)
    with pytest.raises(ProviderError):
        provider.acquire(SnowflakeConfig(**FOUR_WORKERS))  # type: ignore[arg-type]
    restore()
    assert client.get_children(provider._workers) == ["3"]
    two = SnowflakeConfig(node_bits=0, worker_bits=1, node_id=0, worker_id=0)
    lease = provider.acquire(two)
    assert lease.worker_id == 1
    assert client.get_children(provider._workers) == ["1"]


def test_orphan_reclaim_never_touches_live_leases(server: FakeZooKeeper) -> None:
    config = SnowflakeConfig(**FOUR_WORKERS)  # type: ignore[arg-type]
    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]
    first = provider.acquire(config)
    second = provider.acquire(config)
    assert first.worker_id != second.worker_id
    assert client.exists(path_of(first)) is not None
    provider.renew(first, TS)
    provider.release(second, TS)
    third = provider.acquire(config)
    assert third.worker_id != first.worker_id
    provider.renew(first, TS)


def test_orphans_of_other_owners_or_sessions_are_left_alone(
    server: FakeZooKeeper,
) -> None:
    config = SnowflakeConfig(**FOUR_WORKERS)  # type: ignore[arg-type]
    rival_client = started(server)
    rival = ZooKeeperProvider(rival_client, target="worker")  # type: ignore[arg-type]
    held = rival.acquire(config)
    client = started(server)
    provider = ZooKeeperProvider(client, target="worker")  # type: ignore[arg-type]
    for _ in range(3):
        provider.acquire(config)
    with pytest.raises(NoWorkerIdAvailableError):
        provider.acquire(config)
    rival.renew(held, TS)


def test_release_deletes_znode_created_after_a_lost_event(
    server: FakeZooKeeper,
) -> None:
    # The LOST event bumps the epoch, but the znode was created in the
    # session the client runs now: release must still delete it.
    from kazoo.protocol.states import KazooState

    client = started(server)
    provider = ZooKeeperProvider(client)  # type: ignore[arg-type]
    lease = provider.acquire(SnowflakeConfig(**SMALL))  # type: ignore[arg-type]
    provider._on_state(KazooState.LOST)
    provider._on_state(KazooState.CONNECTED)
    provider.release(lease, TS)
    assert client.exists(path_of(lease)) is None


def test_lease_ttl_is_capped_by_max_session_timeout(
    server: FakeZooKeeper, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(**SMALL)  # type: ignore[arg-type]
    with pytest.warns(InsecureWorkerIdWarning, match="maxSessionTimeout"):
        provider = ZooKeeperProvider(started(server, timeout=120.0), clock=fake_clock)  # type: ignore[arg-type]
    before = fake_clock.monotonic()
    lease = provider.acquire(config)
    assert lease.ttl_s == 40.0
    assert lease.expires_at == pytest.approx(before + 40.0)
    assert provider.renew(lease, TS).ttl_s == 40.0

    with pytest.warns(InsecureWorkerIdWarning, match="max_session_timeout_s"):
        tight = ZooKeeperProvider(
            started(server, timeout=30.0),  # type: ignore[arg-type]
            clock=fake_clock,
            max_session_timeout_s=20.0,
        )
    assert tight.acquire(config).ttl_s == 20.0


def test_raised_max_session_timeout_silences_warning(
    server: FakeZooKeeper, fake_clock: FakeClock
) -> None:
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        provider = ZooKeeperProvider(
            started(server, timeout=60.0),  # type: ignore[arg-type]
            clock=fake_clock,
            max_session_timeout_s=90.0,
        )
    assert provider.acquire(SnowflakeConfig(**SMALL)).ttl_s == 60.0  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [0, -1.0, float("nan"), float("inf"), True, "40"])
def test_invalid_max_session_timeout(server: FakeZooKeeper, bad: object) -> None:
    with pytest.raises(ConfigError) as info:
        ZooKeeperProvider(started(server), max_session_timeout_s=bad)  # type: ignore[arg-type]
    assert info.value.field == "max_session_timeout_s"


def test_read_only_client_is_rejected(server: FakeZooKeeper) -> None:
    client = started(server)
    client.read_only = True  # type: ignore[attr-defined]
    with pytest.raises(ConfigError) as info:
        ZooKeeperProvider(client)  # type: ignore[arg-type]
    assert info.value.field == "client"


# -- acl (S7) and token repr (S8) -----------------------------------------------


def test_acl_is_applied_to_every_created_znode(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    acl = ["acl-sentinel"]
    client = started(server)
    provider = ZooKeeperProvider(client, acl=acl, clock=fake_clock)  # type: ignore[arg-type, list-item]
    lease = provider.acquire(config)
    provider.release(lease, 1234)
    created = {p: a for p, a in server.acls.items()}
    assert created  # workers, last_ts, the slot znode and its last_ts
    assert any(p.endswith("/last_ts/" + str(lease.token.slot)) for p in created)  # type: ignore[attr-defined]
    assert all(a == acl for a in created.values())


def test_default_acl_is_none(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = ZooKeeperProvider(started(server), clock=fake_clock)  # type: ignore[arg-type]
    provider.acquire(config)
    assert all(a is None for a in server.acls.values())


def test_owner_kept_out_of_lease_repr(
    server: FakeZooKeeper, config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = ZooKeeperProvider(started(server), clock=fake_clock)  # type: ignore[arg-type]
    lease = provider.acquire(config)
    assert provider._owner not in repr(lease)
