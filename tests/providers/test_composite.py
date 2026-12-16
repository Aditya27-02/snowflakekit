"""CompositeProvider: node from one provider, worker from another."""

from __future__ import annotations

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import LeaseLostError, NoWorkerIdAvailableError, ProviderError
from snowflakekit.providers.base import (
    CallableProvider,
    Lease,
    StaticProvider,
    WorkerIdProvider,
    as_provider,
)
from snowflakekit.providers.composite import CompositeProvider
from snowflakekit.providers.env import EnvProvider
from snowflakekit.providers.hostname import HostnameHashProvider
from snowflakekit.testing import FakeClock, MemoryRegistry

CONFIG = SnowflakeConfig()


def _make(
    node_ttl: float = 30.0, worker_ttl: float = 30.0
) -> tuple[MemoryRegistry, CompositeProvider, FakeClock]:
    clock = FakeClock()
    reg = MemoryRegistry(clock)
    comp = CompositeProvider(
        node=reg.provider(ttl_s=node_ttl, target="node"),
        worker=reg.provider(ttl_s=worker_ttl, target="worker"),
    )
    return reg, comp, clock


def test_acquire_combines_parts() -> None:
    _, comp, clock = _make(node_ttl=20.0, worker_ttl=30.0)
    lease = comp.acquire(CONFIG)
    assert lease.node_id == 0
    assert lease.worker_id == 0
    assert lease.ttl_s == 20.0
    assert lease.expires_at == clock.monotonic() + 20.0
    second = comp.acquire(CONFIG)
    assert (second.node_id, second.worker_id) == (1, 1)


def test_node_from_one_worker_from_other() -> None:
    comp = CompositeProvider(node=StaticProvider(3, 99), worker=StaticProvider(77, 5))
    lease = comp.acquire(SnowflakeConfig())
    assert (lease.node_id, lease.worker_id) == (3, 5)
    assert lease.expires_at is None
    assert lease.ttl_s is None
    assert lease.last_timestamp_ms is None


def test_min_expiry_max_timestamp() -> None:
    reg = MemoryRegistry(FakeClock())
    node_p = reg.provider(ttl_s=10.0, target="node")
    worker_p = reg.provider(ttl_s=40.0, target="worker")
    nl = node_p.acquire(CONFIG)
    wl = worker_p.acquire(CONFIG)
    node_p.release(nl, 5_000)
    worker_p.release(wl, 9_000)
    lease = CompositeProvider(node=node_p, worker=worker_p).acquire(CONFIG)
    assert lease.last_timestamp_ms == 9_000
    assert lease.ttl_s == 10.0


def test_worker_acquire_failure_releases_node() -> None:
    clock = FakeClock()
    reg = MemoryRegistry(clock)
    node_p = reg.provider(target="node")
    worker_p = reg.provider(target="worker")
    config = SnowflakeConfig(worker_bits=1, node_bits=5, sequence_bits=12)
    # exhaust workers
    for _ in range(2):
        worker_p.acquire(config)
    comp = CompositeProvider(node=node_p, worker=worker_p)
    with pytest.raises(NoWorkerIdAvailableError):
        comp.acquire(config)
    assert reg.holder(0, target="node") is None


def test_renew_extends_both() -> None:
    reg, comp, clock = _make(node_ttl=10.0, worker_ttl=20.0)
    lease = comp.acquire(CONFIG)
    clock.advance(5_000)
    renewed = comp.renew(lease, 123)
    assert renewed.expires_at == clock.monotonic() + 10.0
    assert (renewed.node_id, renewed.worker_id) == (lease.node_id, lease.worker_id)
    assert reg.last_timestamp(0, target="node") == 123
    assert reg.last_timestamp(0, target="worker") == 123
    clock.advance(9_000)
    comp.renew(renewed, 124)


@pytest.mark.parametrize("lost", ["node", "worker"])
def test_renew_lease_lost_propagates(lost: str) -> None:
    reg, comp, _ = _make()
    lease = comp.acquire(CONFIG)
    token = lease.token
    part = token.node if lost == "node" else token.worker  # type: ignore[attr-defined]
    reg.expire(part)
    with pytest.raises(LeaseLostError):
        comp.renew(lease, 1)


def test_release_frees_both_and_is_idempotent() -> None:
    reg, comp, _ = _make()
    lease = comp.acquire(CONFIG)
    comp.release(lease, 500)
    assert reg.holder(0, target="node") is None
    assert reg.holder(0, target="worker") is None
    comp.release(lease, 500)
    again = comp.acquire(CONFIG)
    assert again.last_timestamp_ms == 500


class _BoomRelease:
    def __init__(self) -> None:
        self.released = False

    def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(node_id=1, worker_id=1)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.released = True
        raise ProviderError("boom")


def test_release_both_even_if_first_raises() -> None:
    reg = MemoryRegistry(FakeClock())
    boom = _BoomRelease()
    worker_p = reg.provider(target="worker")
    comp = CompositeProvider(node=boom, worker=worker_p)
    lease = comp.acquire(CONFIG)
    with pytest.raises(ProviderError, match="boom"):
        comp.release(lease, 1)
    assert boom.released
    assert reg.holder(0, target="worker") is None


def test_release_reraises_first_error() -> None:
    a, b = _BoomRelease(), _BoomRelease()
    comp = CompositeProvider(node=a, worker=b)
    lease = comp.acquire(CONFIG)
    with pytest.raises(ProviderError):
        comp.release(lease, 1)
    assert a.released
    assert b.released


class _AsyncProvider:
    async def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(node_id=0, worker_id=0)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return lease

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        return None


def test_async_provider_rejected() -> None:
    sync = StaticProvider(0, 0)
    async_p: object = _AsyncProvider()
    with pytest.raises(TypeError):
        CompositeProvider(node=async_p, worker=sync)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        CompositeProvider(node=sync, worker=async_p)  # type: ignore[arg-type]


def test_foreign_lease_rejected() -> None:
    _, comp, _ = _make()
    with pytest.raises(TypeError):
        comp.renew(Lease(node_id=0, worker_id=0), 1)


def test_is_conforming_provider() -> None:
    _, comp, _ = _make()
    assert isinstance(comp, WorkerIdProvider)
    assert "CompositeProvider" in repr(comp)


def _env() -> EnvProvider:
    return EnvProvider.__new__(EnvProvider)


def _host() -> HostnameHashProvider:
    return HostnameHashProvider.__new__(HostnameHashProvider)


def test_is_static_when_all_parts_static() -> None:
    assert CompositeProvider(node=_env(), worker=_host()).is_static
    assert CompositeProvider(node=StaticProvider(1, 1), worker=_env()).is_static
    assert CompositeProvider(node=CallableProvider(lambda: 1), worker=_env()).is_static
    nested = CompositeProvider(
        node=CompositeProvider(node=_env(), worker=_host()), worker=_env()
    )
    assert nested.is_static


def test_not_static_with_a_lease_part() -> None:
    reg = MemoryRegistry(FakeClock())
    assert not CompositeProvider(node=_env(), worker=reg.provider()).is_static
    assert not CompositeProvider(node=reg.provider(), worker=_env()).is_static
    _, comp, _ = _make()
    assert not comp.is_static
    nested = CompositeProvider(node=comp, worker=_env())
    assert not nested.is_static


def test_as_provider_accepts_composite() -> None:
    # Whether as_provider classifies an all-static composite as static is a
    # base.py concern (see hand-off); here it only has to be accepted.
    _, comp, _ = _make()
    provider, is_static = as_provider(comp, CONFIG)
    assert provider is comp
    assert is_static is False
