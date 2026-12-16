"""Preset layouts and golden vectors."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from snowflakekit.core.config import DEFAULT_EPOCH_MS, SnowflakeConfig
from snowflakekit.core.info import parse_with
from snowflakekit.errors import ConfigError
from snowflakekit.presets import (
    DISCORD_EPOCH_MS,
    PRESETS,
    SONYFLAKE_EPOCH_MS,
    TWITTER_EPOCH_MS,
    get_preset,
)

# bits32 is expired by design; it constructs with a SnowflakeLayoutWarning.
pytestmark = pytest.mark.filterwarnings(
    "ignore:layout is expired:snowflakekit.errors.SnowflakeLayoutWarning"
)

GOLDEN: list[dict[str, Any]] = json.loads(
    (Path(__file__).parent / "golden_vectors.json").read_text()
)

# preset: (time, unit_ms, node, worker, seq, order, signed, default epoch or None)
TABLE: dict[str, tuple[Any, ...]] = {
    "twitter": (
        41,
        1,
        5,
        5,
        12,
        ("time", "node", "worker", "sequence"),
        True,
        TWITTER_EPOCH_MS,
    ),
    "sonyflake": (
        39,
        10,
        16,
        0,
        8,
        ("time", "sequence", "node"),
        True,
        SONYFLAKE_EPOCH_MS,
    ),
    "discord": (
        42,
        1,
        5,
        5,
        12,
        ("time", "node", "worker", "sequence"),
        False,
        DISCORD_EPOCH_MS,
    ),
    "instagram": (41, 1, 13, 0, 10, ("time", "node", "sequence"), False, None),
    "mastodon": (48, 1, 0, 0, 16, ("time", "sequence"), False, 0),
    "js_safe": (41, 1, 0, 4, 8, ("time", "worker", "sequence"), True, DEFAULT_EPOCH_MS),
    "bits32": (21, 1000, 0, 3, 8, ("time", "worker", "sequence"), True, None),
    "bits48": (
        31,
        1000,
        3,
        3,
        11,
        ("time", "node", "worker", "sequence"),
        True,
        DEFAULT_EPOCH_MS,
    ),
    "bits96": (
        48,
        1,
        16,
        16,
        16,
        ("time", "node", "worker", "sequence"),
        False,
        DEFAULT_EPOCH_MS,
    ),
}


def _make(name: str, epoch_ms: int | None = None, **kw: int) -> SnowflakeConfig:
    if epoch_ms is not None:
        kw["epoch_ms"] = epoch_ms
    elif TABLE[name][7] is None:
        kw["epoch_ms"] = 1_700_000_000_000
    return PRESETS[name](**kw)  # type: ignore[arg-type]


@pytest.mark.parametrize("name", list(TABLE))
def test_layout_table(name: str) -> None:
    time, unit, node, worker, seq, order, signed, epoch = TABLE[name]
    cfg = _make(name)
    assert (cfg.time_bits, cfg.time_unit_ms) == (time, unit)
    assert (cfg.node_bits, cfg.worker_bits, cfg.sequence_bits) == (node, worker, seq)
    assert cfg.order == order
    assert cfg.signed is signed
    if epoch is not None:
        assert cfg.epoch_ms == epoch


def test_total_bits() -> None:
    expected = {
        "twitter": 63, "sonyflake": 63, "discord": 64, "instagram": 64,
        "mastodon": 64, "js_safe": 53, "bits32": 32, "bits48": 48, "bits96": 96,
    }  # fmt: skip
    for name, bits in expected.items():
        assert _make(name).total_bits == bits


@pytest.mark.parametrize("name", ["instagram", "bits32"])
def test_epoch_required(name: str) -> None:
    with pytest.raises(TypeError):
        PRESETS[name]()


def test_ids_and_policy_passthrough() -> None:
    cfg = PRESETS["twitter"](
        node_id=3,
        worker_id=4,
        clock_backwards="raise",
        max_backwards_ms=5,
        clock="monotonic",
    )
    assert (cfg.node_id, cfg.worker_id) == (3, 4)
    assert (cfg.clock_backwards, cfg.max_backwards_ms, cfg.clock) == (
        "raise",
        5,
        "monotonic",
    )


def test_classmethods_match_presets() -> None:
    assert SnowflakeConfig.twitter() == PRESETS["twitter"]()
    assert SnowflakeConfig.discord(node_id=2) == PRESETS["discord"](node_id=2)


def test_get_preset() -> None:
    assert get_preset(" Discord ") == PRESETS["discord"]()
    assert get_preset("js_safe", worker_id=2).worker_id == 2
    with pytest.raises(ConfigError) as exc:
        get_preset("nope")
    assert exc.value.field == "preset"
    assert "twitter" in str(exc.value)


def test_presets_cover_all_names() -> None:
    assert set(PRESETS) == set(TABLE)


def test_golden_covers_every_preset() -> None:
    assert {v["preset"] for v in GOLDEN} == set(TABLE)


def test_golden_includes_discord_docs_vector() -> None:
    match = [v for v in GOLDEN if v["id"] == 175928847299117063]
    assert match
    assert (match[0]["timestamp_ms"], match[0]["node_id"]) == (1462015105796, 1)
    assert (match[0]["worker_id"], match[0]["sequence"]) == (0, 7)


@pytest.mark.parametrize("vec", GOLDEN, ids=lambda v: f"{v['preset']}-{v['id']}")
def test_golden_parse_and_pack(vec: dict[str, Any]) -> None:
    cfg = _make(vec["preset"], epoch_ms=vec["epoch_ms"])
    info = parse_with(cfg, vec["id"])
    assert info.timestamp_ms == vec["timestamp_ms"]
    assert (info.node_id, info.worker_id, info.sequence) == (
        vec["node_id"],
        vec["worker_id"],
        vec["sequence"],
    )
    time_units = (vec["timestamp_ms"] - vec["epoch_ms"]) // cfg.time_unit_ms
    packed = cfg.layout.pack(
        time=time_units,
        node=vec["node_id"],
        worker=vec["worker_id"],
        sequence=vec["sequence"],
    )
    assert packed == vec["id"]
