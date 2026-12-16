"""K8sOrdinalProvider."""

from __future__ import annotations

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import ConfigError, ProviderError
from snowflakekit.providers.k8s import K8sOrdinalProvider

CFG = SnowflakeConfig()  # 5 node bits, 5 worker bits


def test_index_var_wins() -> None:
    env = {"POD_INDEX": "3", "POD_NAME": "app-9", "HOSTNAME": "app-8"}
    lease = K8sOrdinalProvider(environ=env).acquire(CFG)
    assert (lease.node_id, lease.worker_id) == (CFG.node_id, 3)
    assert lease.expires_at is None


def test_pod_name_then_hostname() -> None:
    env = {"POD_NAME": "app-9", "HOSTNAME": "app-8"}
    assert K8sOrdinalProvider(environ=env).acquire(CFG).worker_id == 9
    assert (
        K8sOrdinalProvider(environ={"HOSTNAME": "my-app-12"}).acquire(CFG).worker_id
        == 12
    )


def test_offset_and_targets() -> None:
    env = {"POD_INDEX": "2"}
    assert K8sOrdinalProvider(offset=5, environ=env).acquire(CFG).worker_id == 7
    lease = K8sOrdinalProvider(target="node", environ=env).acquire(CFG)
    assert (lease.node_id, lease.worker_id) == (2, CFG.worker_id)
    lease = K8sOrdinalProvider(target="combined", environ={"POD_INDEX": "35"}).acquire(
        CFG
    )
    assert (lease.node_id, lease.worker_id) == (1, 3)


def test_over_capacity() -> None:
    with pytest.raises(ConfigError, match="32"):
        K8sOrdinalProvider(environ={"POD_INDEX": "32"}).acquire(CFG)
    with pytest.raises(ConfigError):
        K8sOrdinalProvider(offset=-1, environ={"POD_INDEX": "0"}).acquire(CFG)


def test_nothing_found() -> None:
    with pytest.raises(ProviderError, match="downward API"):
        K8sOrdinalProvider(environ={"HOSTNAME": "plain"}).acquire(CFG)


def test_bad_index() -> None:
    with pytest.raises(ConfigError, match="POD_INDEX"):
        K8sOrdinalProvider(environ={"POD_INDEX": "x"}).acquire(CFG)


def test_custom_var_and_noop_renew_release() -> None:
    p = K8sOrdinalProvider(index_var="IDX", environ={"IDX": "4"})
    lease = p.acquire(CFG)
    assert lease.worker_id == 4
    assert p.renew(lease, 1) is lease
    p.release(lease, 1)


def test_default_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POD_INDEX", "6")
    assert K8sOrdinalProvider().acquire(CFG).worker_id == 6
