"""Tests for snowflakekit.core.sources."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from snowflakekit import presets
from snowflakekit.core.config import DEFAULT_EPOCH_MS, SnowflakeConfig
from snowflakekit.core.sources import from_env, from_mapping
from snowflakekit.errors import ConfigError

P = "SNOWFLAKEKIT_"


def test_empty_env_is_default() -> None:
    assert from_env(environ={}) == SnowflakeConfig()


def test_default_environ_is_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(P + "NODE_ID", "3")
    assert from_env().node_id == 3


def test_all_fields() -> None:
    env = {
        P + "EPOCH_MS": "1000",
        P + "TIME_UNIT_MS": "10",
        P + "TIME_BITS": "40",
        P + "NODE_BITS": "4",
        P + "WORKER_BITS": "6",
        P + "SEQUENCE_BITS": "12",
        P + "NODE_ID": "2",
        P + "WORKER_ID": "5",
        P + "SIGNED": "No",
        P + "ORDER": "time, worker,node,sequence",
        P + "CLOCK_BACKWARDS": "logical",
        P + "MAX_BACKWARDS_MS": "25",
        P + "CLOCK": "monotonic",
    }
    cfg = from_env(environ=env)
    assert (cfg.epoch_ms, cfg.time_unit_ms, cfg.time_bits) == (1000, 10, 40)
    assert (cfg.node_bits, cfg.worker_bits, cfg.sequence_bits) == (4, 6, 12)
    assert (cfg.node_id, cfg.worker_id, cfg.signed) == (2, 5, False)
    assert cfg.order == ("time", "worker", "node", "sequence")
    assert cfg.clock_backwards == "logical"
    assert cfg.max_backwards_ms == 25
    assert cfg.clock == "monotonic"


@pytest.mark.parametrize("text", ["1", "true", "YES", "On", "TRUE"])
def test_bool_true(text: str) -> None:
    assert from_env(environ={P + "SIGNED": text}, node_bits=5).signed is True


@pytest.mark.parametrize("text", ["0", "false", "No", "OFF"])
def test_bool_false(text: str) -> None:
    assert from_env(environ={P + "SIGNED": text}).signed is False


def test_bad_bool() -> None:
    with pytest.raises(ConfigError) as exc:
        from_env(environ={P + "SIGNED": "maybe"})
    assert exc.value.field == P + "SIGNED"


def test_bad_int() -> None:
    with pytest.raises(ConfigError) as exc:
        from_env(environ={P + "NODE_ID": "x"})
    assert exc.value.field == P + "NODE_ID"


def test_custom_prefix_and_unknown_ignored() -> None:
    env = {"APP_NODE_ID": "4", "APP_WHATEVER": "1", P + "NODE_ID": "9"}
    assert from_env("APP_", env).node_id == 4


def test_overrides_win() -> None:
    cfg = from_env(environ={P + "NODE_ID": "4"}, node_id=7)
    assert cfg.node_id == 7


def test_unknown_override() -> None:
    with pytest.raises(ConfigError, match="bogus"):
        from_env(environ={}, bogus=1)


def test_preset_then_env_then_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, object]]] = []
    base = SnowflakeConfig(node_id=1, worker_id=1, epoch_ms=5)

    def fake(name: str, **kw: object) -> SnowflakeConfig:
        calls.append((name, kw))
        return base

    monkeypatch.setattr(presets, "get_preset", fake)
    cfg = from_env(environ={P + "PRESET": "twitter", P + "WORKER_ID": "2"}, node_id=3)
    assert calls == [("twitter", {})]
    assert (cfg.epoch_ms, cfg.node_id, cfg.worker_id) == (5, 3, 2)


def test_preset_receives_epoch(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def fake(name: str, **kw: object) -> SnowflakeConfig:
        seen.update(kw)
        return SnowflakeConfig()

    monkeypatch.setattr(presets, "get_preset", fake)
    from_env(environ={P + "PRESET": "instagram", P + "EPOCH_MS": "42"})
    assert seen == {"epoch_ms": 42}


def test_preset_override_kwarg(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        presets, "get_preset", lambda name, **kw: SnowflakeConfig(node_id=1)
    )
    assert from_env(environ={}, preset="x").node_id == 1


def test_mapping() -> None:
    cfg = from_mapping({"node_id": 3, "order": ["time", "node", "worker", "sequence"]})
    assert cfg.node_id == 3
    assert cfg.epoch_ms == DEFAULT_EPOCH_MS
    assert cfg.order == ("time", "node", "worker", "sequence")


def test_mapping_unknown_keys() -> None:
    with pytest.raises(ConfigError, match=r"foo, zed"):
        from_mapping({"zed": 1, "foo": 2, "node_id": 1})


def test_mapping_preset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        presets, "get_preset", lambda name, **kw: SnowflakeConfig(worker_id=2)
    )
    cfg = from_mapping({"preset": "twitter", "node_id": 4})
    assert (cfg.worker_id, cfg.node_id) == (2, 4)


def test_object_skips_none_and_unknown() -> None:
    obj = SimpleNamespace(node_id=6, worker_id=None, other="x", preset=None)
    cfg = from_mapping(obj)
    assert cfg.node_id == 6
    assert cfg.worker_id == 0


def test_object_preset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        presets, "get_preset", lambda name, **kw: SnowflakeConfig(worker_id=3)
    )
    assert from_mapping(SimpleNamespace(preset="twitter")).worker_id == 3
