"""PrivateIPProvider."""

from __future__ import annotations

import socket

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import ConfigError, ProviderError
from snowflakekit.providers.base import WorkerIdProvider
from snowflakekit.providers.ip import PrivateIPProvider


def test_node_slot_low_bits(default_config: SnowflakeConfig) -> None:
    lease = PrivateIPProvider(ip="192.168.1.77").acquire(default_config)
    assert lease.node_id == 77 & 31 and lease.worker_id == default_config.worker_id
    assert lease.expires_at is None
    assert isinstance(PrivateIPProvider(ip="10.0.0.1"), WorkerIdProvider)


def test_wraps_to_capacity(default_config: SnowflakeConfig) -> None:
    cap = default_config.max_node_id + 1
    lease = PrivateIPProvider(ip="10.0.3.255").acquire(default_config)
    assert lease.node_id == ((10 << 24) | (3 << 8) | 255) & (cap - 1)


def test_worker_and_combined(default_config: SnowflakeConfig) -> None:
    w = PrivateIPProvider(target="worker", ip="10.0.0.5").acquire(default_config)
    assert w.worker_id == 5 and w.node_id == default_config.node_id
    c = PrivateIPProvider(target="combined", ip="10.0.1.2").acquire(default_config)
    assert 0 <= c.node_id <= default_config.max_node_id
    assert 0 <= c.worker_id <= default_config.max_worker_id


def test_renew_release_noop(default_config: SnowflakeConfig) -> None:
    p = PrivateIPProvider(ip="10.0.0.9")
    lease = p.acquire(default_config)
    assert p.renew(lease, 1) is lease
    p.release(lease, 1)
    p.release(lease, 1)


def test_invalid_ip() -> None:
    with pytest.raises(ConfigError):
        PrivateIPProvider(ip="not-an-ip")


class _Sock:
    def __init__(self, addr: str | None) -> None:
        self.addr = addr

    def __enter__(self) -> _Sock:
        return self

    def __exit__(self, *a: object) -> None:
        return None

    def connect(self, target: object) -> None:
        if self.addr is None:
            raise OSError("no route")

    def getsockname(self) -> tuple[str, int]:
        assert self.addr is not None
        return (self.addr, 0)


def _patch(
    monkeypatch: pytest.MonkeyPatch, udp: str | None, infos: list[str] | None
) -> None:
    monkeypatch.setattr(socket, "socket", lambda *a, **k: _Sock(udp))

    def gai(*a: object, **k: object) -> list[tuple[object, ...]]:
        if infos is None:
            raise OSError("fail")
        return [(socket.AF_INET, 0, 0, "", (i, 0)) for i in infos]

    monkeypatch.setattr(socket, "getaddrinfo", gai)


def test_discover_via_udp(
    monkeypatch: pytest.MonkeyPatch, default_config: SnowflakeConfig
) -> None:
    _patch(monkeypatch, "172.16.0.42", None)
    assert PrivateIPProvider().acquire(default_config).node_id == 42 & 31


def test_discover_falls_back_to_hostname(
    monkeypatch: pytest.MonkeyPatch, default_config: SnowflakeConfig
) -> None:
    _patch(monkeypatch, None, ["127.0.0.1", "8.8.8.8", "192.168.5.7"])
    assert PrivateIPProvider().acquire(default_config).node_id == 7


def test_skips_loopback_and_public(
    monkeypatch: pytest.MonkeyPatch, default_config: SnowflakeConfig
) -> None:
    _patch(monkeypatch, "127.0.0.1", ["8.8.8.8", "10.1.1.3"])
    assert PrivateIPProvider().acquire(default_config).node_id == 3


def test_no_private_address(
    monkeypatch: pytest.MonkeyPatch, default_config: SnowflakeConfig
) -> None:
    _patch(monkeypatch, None, ["127.0.0.1", "8.8.8.8"])
    with pytest.raises(ProviderError):
        PrivateIPProvider().acquire(default_config)
    _patch(monkeypatch, None, None)
    with pytest.raises(ProviderError):
        PrivateIPProvider().acquire(default_config)
