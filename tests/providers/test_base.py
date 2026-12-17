"""Fork classification: env- and hostname-derived IDs count as static.

A forked child shares its parent's environment and hostname, so re-acquiring
from these providers would return the parent's IDs. ``as_provider`` marks them
static, which makes the generator raise ``ForkedGeneratorError`` in the child.
"""

from __future__ import annotations

from snowflakekit import SnowflakeConfig
from snowflakekit.providers.base import Lease, as_provider
from snowflakekit.providers.env import EnvProvider
from snowflakekit.providers.hostname import HostnameHashProvider
from snowflakekit.runtime.lease import StaticLeaseManager, make_lease_holder
from snowflakekit.testing import FakeClock

# The real classes land in S2.04; these subclasses stand in for them and also
# show that subclasses keep the static classification.


class _Env(EnvProvider):
    def __init__(self) -> None:
        pass

    def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(node_id=config.node_id, worker_id=7)


class _Hostname(HostnameHashProvider):
    def __init__(self) -> None:
        pass

    def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(node_id=2, worker_id=3)


class _LeaseProvider:
    def acquire(self, config: SnowflakeConfig) -> Lease:
        return Lease(node_id=0, worker_id=0)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        return None


def test_env_provider_is_static() -> None:
    provider = _Env()
    assert as_provider(provider, SnowflakeConfig()) == (provider, True)


def test_hostname_provider_is_static() -> None:
    provider = _Hostname()
    assert as_provider(provider, SnowflakeConfig()) == (provider, True)


def test_other_providers_stay_dynamic() -> None:
    provider = _LeaseProvider()
    assert as_provider(provider, SnowflakeConfig()) == (provider, False)


def test_env_and_hostname_get_static_lease_manager(fake_clock: FakeClock) -> None:
    config = SnowflakeConfig(node_id=4)
    holder, static = make_lease_holder(_Env(), config, fake_clock)
    assert static
    assert isinstance(holder, StaticLeaseManager)
    lease = holder.ensure()
    assert (lease.node_id, lease.worker_id) == (4, 7)

    holder, static = make_lease_holder(_Hostname(), config, fake_clock)
    assert static
    assert isinstance(holder, StaticLeaseManager)
    lease = holder.ensure()
    assert (lease.node_id, lease.worker_id) == (2, 3)
