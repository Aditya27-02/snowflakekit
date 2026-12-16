"""Tests for SnowflakeConfig validation and derived properties."""

from __future__ import annotations

import dataclasses
import time
import warnings
from datetime import UTC, datetime

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.core.layout import Layout
from snowflakekit.errors import ConfigError, SnowflakeLayoutWarning

NOW_MS = time.time_ns() // 1_000_000


def _field(exc: pytest.ExceptionInfo[ConfigError]) -> str | None:
    return exc.value.field


def test_default_is_valid() -> None:
    cfg = SnowflakeConfig()
    assert cfg.total_bits == 63
    assert cfg.end_of_life.date().isoformat() == "2094-04-17"


def test_lifetime() -> None:
    cfg = SnowflakeConfig()
    assert cfg.lifetime.total_seconds() * 1000 == 2**41


def test_lifetime_with_time_unit() -> None:
    cfg = SnowflakeConfig(
        time_unit_ms=10,
        time_bits=39,
        node_bits=16,
        worker_bits=0,
        sequence_bits=8,
        epoch_ms=1735689600000,
    )
    assert cfg.lifetime.total_seconds() * 1000 == 2**39 * 10


@pytest.mark.parametrize(
    ("kwargs", "name"),
    [
        ({"node_id": -1}, "node_id"),
        ({"node_id": 32}, "node_id"),
        ({"worker_id": -1}, "worker_id"),
        ({"worker_id": 32}, "worker_id"),
        ({"clock_backwards": "nope"}, "clock_backwards"),
        ({"max_backwards_ms": -1}, "max_backwards_ms"),
        ({"clock": "nope"}, "clock"),
        ({"epoch_ms": -1}, "epoch_ms"),
        ({"epoch_ms": NOW_MS + 10**9}, "epoch_ms"),
        ({"node_id": True}, "node_id"),
        ({"worker_id": True}, "worker_id"),
        ({"epoch_ms": True}, "epoch_ms"),
        ({"max_backwards_ms": False}, "max_backwards_ms"),
        ({"node_bits": True}, "node_bits"),
        ({"signed": 1}, "signed"),
    ],
)
def test_invalid(kwargs: dict[str, object], name: str) -> None:
    with pytest.raises(ConfigError) as exc:
        SnowflakeConfig(**kwargs)  # type: ignore[arg-type]
    assert _field(exc) == name


def test_sequence_bits_at_least_one() -> None:
    with pytest.raises(ConfigError) as exc:
        SnowflakeConfig(sequence_bits=0)
    assert _field(exc) == "sequence_bits"


def test_node_id_on_layout_without_node() -> None:
    with pytest.raises(ConfigError) as exc:
        SnowflakeConfig(node_bits=0, node_id=1)
    assert _field(exc) == "node_id"


def test_max_ids_accepted() -> None:
    cfg = SnowflakeConfig(node_id=31, worker_id=31, max_backwards_ms=0)
    assert cfg.node_id == 31


def test_layout_error_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    # Layout validation lands in S1.01; here we only check it is not wrapped.
    def boom(*args: object, **kwargs: object) -> None:
        raise ConfigError("bad layout", field="time_bits")

    monkeypatch.setattr(Layout, "from_bits", boom)
    with pytest.raises(ConfigError, match="bad layout") as exc:
        SnowflakeConfig()
    assert exc.value.field == "time_bits"


def test_replace_revalidates() -> None:
    cfg = SnowflakeConfig()
    assert dataclasses.replace(cfg, worker_id=3).worker_id == 3
    with pytest.raises(ConfigError):
        dataclasses.replace(cfg, worker_id=99)


def test_warns_when_less_than_a_year_left() -> None:
    # 21 time bits at 1 s units = ~24 days from the epoch.
    epoch = NOW_MS - 10 * 86_400_000
    with pytest.warns(SnowflakeLayoutWarning):
        SnowflakeConfig(
            epoch_ms=epoch,
            time_unit_ms=1000,
            time_bits=21,
            node_bits=0,
            worker_bits=3,
            sequence_bits=8,
        )


def test_expired_layout_constructs_with_warning() -> None:
    with pytest.warns(SnowflakeLayoutWarning, match="expired"):
        cfg = SnowflakeConfig(
            epoch_ms=0,
            time_bits=30,
            node_bits=5,
            worker_bits=5,
            sequence_bits=12,
        )
    assert cfg.end_of_life.year == 1970


def test_no_warning_for_default() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        SnowflakeConfig()


@pytest.mark.parametrize("name", ["mastodon", "bits96"])
def test_end_of_life_clamped_beyond_year_9999(name: str) -> None:
    from snowflakekit.presets import get_preset

    cfg = get_preset(name)
    assert cfg.end_of_life == datetime.max.replace(tzinfo=UTC)
    assert cfg.describe().end_of_life == cfg.end_of_life


def test_order_list_becomes_tuple() -> None:
    order = ["time", "node", "worker", "sequence"]
    cfg = SnowflakeConfig(order=order)  # type: ignore[arg-type]
    assert cfg.order == ("time", "node", "worker", "sequence")
    assert isinstance(cfg.order, tuple)
    assert cfg == SnowflakeConfig()
    assert hash(cfg) == hash(SnowflakeConfig())
