"""EnvProvider."""

from __future__ import annotations

import pytest

from snowflakekit import ConfigError, ProviderError, SnowflakeConfig
from snowflakekit.providers.env import EnvProvider

CFG = SnowflakeConfig(node_id=3, worker_id=0)


def test_reads_worker_and_node() -> None:
    p = EnvProvider(
        environ={"SNOWFLAKEKIT_WORKER_ID": "7", "SNOWFLAKEKIT_NODE_ID": "2"}
    )
    lease = p.acquire(CFG)
    assert (lease.node_id, lease.worker_id) == (2, 7)
    assert lease.expires_at is None


def test_missing_node_uses_config() -> None:
    lease = EnvProvider(environ={"SNOWFLAKEKIT_WORKER_ID": "7"}).acquire(CFG)
    assert (lease.node_id, lease.worker_id) == (3, 7)


def test_node_var_none_ignores_node() -> None:
    p = EnvProvider(
        node_var=None,
        environ={"SNOWFLAKEKIT_WORKER_ID": "1", "SNOWFLAKEKIT_NODE_ID": "9"},
    )
    assert p.acquire(CFG).node_id == 3


def test_missing_worker_raises() -> None:
    with pytest.raises(ProviderError, match="SNOWFLAKEKIT_WORKER_ID"):
        EnvProvider(environ={}).acquire(CFG)


@pytest.mark.parametrize("value", ["abc", "", "1.5", "-1", "32"])
def test_bad_values_name_the_variable(value: str) -> None:
    with pytest.raises(ConfigError, match="MY_W"):
        EnvProvider("MY_W", environ={"MY_W": value}).acquire(CFG)


def test_bad_node_value() -> None:
    p = EnvProvider("W", "N", environ={"W": "1", "N": "99"})
    with pytest.raises(ConfigError, match="N"):
        p.acquire(CFG)


def test_defaults_to_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKEKIT_WORKER_ID", "5")
    monkeypatch.delenv("SNOWFLAKEKIT_NODE_ID", raising=False)
    assert EnvProvider().acquire(CFG).worker_id == 5


def test_renew_release_noop() -> None:
    p = EnvProvider(environ={"SNOWFLAKEKIT_WORKER_ID": "1"})
    lease = p.acquire(CFG)
    assert p.renew(lease, 5) is lease
    p.release(lease, 5)
