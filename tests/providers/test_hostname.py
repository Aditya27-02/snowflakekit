"""HostnameHashProvider."""

from __future__ import annotations

import pytest

from snowflakekit import InsecureWorkerIdWarning, SnowflakeConfig
from snowflakekit.providers.base import slot_capacity
from snowflakekit.providers.hostname import HostnameHashProvider

CFG = SnowflakeConfig()


def test_deterministic_and_warns() -> None:
    p = HostnameHashProvider(hostname="pod-a")
    with pytest.warns(InsecureWorkerIdWarning):
        a = p.acquire(CFG)
    with pytest.warns(InsecureWorkerIdWarning):
        b = p.acquire(CFG)
    assert (a.node_id, a.worker_id) == (b.node_id, b.worker_id)
    assert a.expires_at is None


@pytest.mark.parametrize("target", ["worker", "node", "combined"])
def test_in_range(target: str) -> None:
    for i in range(50):
        p = HostnameHashProvider(target=target, hostname=f"host-{i}")  # type: ignore[arg-type]
        with pytest.warns(InsecureWorkerIdWarning):
            lease = p.acquire(CFG)
        assert 0 <= lease.node_id <= CFG.max_node_id
        assert 0 <= lease.worker_id <= CFG.max_worker_id


def test_target_worker_keeps_config_node() -> None:
    cfg = SnowflakeConfig(node_id=4)
    with pytest.warns(InsecureWorkerIdWarning):
        lease = HostnameHashProvider(target="worker", hostname="x").acquire(cfg)
    assert lease.node_id == 4


def test_spreads_over_slots() -> None:
    seen = set()
    for i in range(200):
        with pytest.warns(InsecureWorkerIdWarning):
            lease = HostnameHashProvider(hostname=f"h{i}").acquire(CFG)
        seen.add((lease.node_id, lease.worker_id))
    assert len(seen) > 100
    assert slot_capacity(CFG, "combined") == 1024


def test_default_hostname(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("socket.gethostname", lambda: "from-socket")
    with pytest.warns(InsecureWorkerIdWarning):
        a = HostnameHashProvider().acquire(CFG)
    with pytest.warns(InsecureWorkerIdWarning):
        b = HostnameHashProvider(hostname="from-socket").acquire(CFG)
    assert (a.node_id, a.worker_id) == (b.node_id, b.worker_id)


def test_renew_release_noop() -> None:
    p = HostnameHashProvider(hostname="h")
    with pytest.warns(InsecureWorkerIdWarning):
        lease = p.acquire(CFG)
    assert p.renew(lease, 1) is lease
    p.release(lease, 1)
