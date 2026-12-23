"""Preset layouts and golden vectors."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from snowflakekit.core.config import DEFAULT_EPOCH_MS, SnowflakeConfig
from snowflakekit.core.info import parse_with
from snowflakekit.errors import ConfigError
from snowflakekit.presets import (
    DISCORD_EPOCH_MS,
    INSTAGRAM_EPOCH_MS,
    PRESETS,
    SONYFLAKE_EPOCH_MS,
    SONYFLAKE_V1_EPOCH_MS,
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
    "instagram": (
        41,
        1,
        13,
        0,
        10,
        ("time", "node", "sequence"),
        False,
        INSTAGRAM_EPOCH_MS,
    ),
    "mastodon": (48, 1, 0, 0, 16, ("time", "sequence"), False, 0),
    "js_safe": (41, 1, 0, 4, 8, ("time", "worker", "sequence"), True, DEFAULT_EPOCH_MS),
    "bits32": (21, 1000, 0, 2, 8, ("time", "worker", "sequence"), True, None),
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
        "mastodon": 64, "js_safe": 53, "bits32": 31, "bits48": 48, "bits96": 96,
    }  # fmt: skip
    for name, bits in expected.items():
        assert _make(name).total_bits == bits


def test_epoch_required() -> None:
    with pytest.raises(TypeError):
        PRESETS["bits32"]()


def test_epoch_constants() -> None:
    assert SONYFLAKE_EPOCH_MS == 1735689600000  # Sonyflake v2: 2025-01-01
    assert SONYFLAKE_V1_EPOCH_MS == 1409529600000  # Sonyflake v1: 2014-09-01
    assert INSTAGRAM_EPOCH_MS == 1314220021721
    assert SnowflakeConfig.instagram() == PRESETS["instagram"]()
    assert PRESETS["instagram"](epoch_ms=1).epoch_ms == 1


def test_instagram_docstring_matches_describe() -> None:
    report = PRESETS["instagram"]().describe(now_ms=INSTAGRAM_EPOCH_MS)
    assert report.int64_safe_until is not None
    assert report.int64_safe_until.year == 2046
    doc = PRESETS["instagram"].__doc__ or ""
    assert "34.8 years" in doc
    assert "2046" in doc


def _vector(id_: int) -> dict[str, Any]:
    match = [v for v in GOLDEN if v["id"] == id_]
    assert len(match) == 1
    return match[0]


def test_golden_includes_real_world_vectors() -> None:
    tweet = _vector(1888944671579078978)
    assert tweet["preset"] == "twitter"
    assert (tweet["timestamp_ms"], tweet["node_id"], tweet["worker_id"]) == (
        1739194479256,
        11,
        8,
    )
    assert tweet["sequence"] == 322
    ig = _vector(2715604631366879010)
    assert (ig["preset"], ig["epoch_ms"]) == ("instagram", INSTAGRAM_EPOCH_MS)
    assert (ig["timestamp_ms"], ig["node_id"], ig["sequence"]) == (
        1637945320527,
        465,
        802,
    )
    sony_v1 = [
        v
        for v in GOLDEN
        if v["preset"] == "sonyflake" and v["epoch_ms"] == SONYFLAKE_V1_EPOCH_MS
    ]
    assert sony_v1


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


def test_default_preset() -> None:
    assert get_preset(" Default ", epoch_ms=0) == SnowflakeConfig(epoch_ms=0)


def test_get_preset() -> None:
    assert get_preset(" Discord ") == PRESETS["discord"]()
    assert get_preset("js_safe", worker_id=2).worker_id == 2
    with pytest.raises(ConfigError) as exc:
        get_preset("nope")
    assert exc.value.field == "preset"
    assert "twitter" in str(exc.value)
    assert "default" in str(exc.value)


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


# -- bits32: fits a signed 32-bit INT ------------------------------------------

INT32_MAX = 2**31 - 1
BITS32_EPOCH_MS = 1_700_000_000_000


def test_bits32_is_31_bits_and_capped() -> None:
    cfg = _make("bits32")
    assert cfg.total_bits == 31
    assert cfg.max_bits == 31
    assert (cfg.time_bits, cfg.worker_bits, cfg.sequence_bits) == (21, 2, 8)
    assert cfg.max_worker_id == 3
    assert cfg.ids_per_unit == 256


def test_bits32_largest_id_fits_int32() -> None:
    cfg = _make("bits32", epoch_ms=BITS32_EPOCH_MS)
    last_unit = (1 << 21) - 1
    biggest = cfg.compose(
        timestamp_ms=BITS32_EPOCH_MS + last_unit * 1000,
        worker_id=cfg.max_worker_id,
        sequence=cfg.ids_per_unit - 1,
    )
    assert biggest == INT32_MAX
    assert biggest.bit_length() == 31


def test_bits32_parse_round_trip() -> None:
    cfg = _make("bits32", epoch_ms=BITS32_EPOCH_MS)
    ts = BITS32_EPOCH_MS + 123_456 * 1000
    value = cfg.compose(timestamp_ms=ts, worker_id=3, sequence=200)
    info = cfg.parse(value)
    assert (info.timestamp_ms, info.worker_id, info.sequence) == (ts, 3, 200)


def test_bits32_describe_fits_int32_and_twitter_does_not() -> None:
    report = _make("bits32").describe()
    assert report.fits_int32_signed is True
    assert report.int32_safe_until is None
    assert "fits int32 (signed)  yes" in str(report)
    twitter = _make("twitter").describe()
    assert twitter.fits_int32_signed is False
    assert twitter.int32_safe_until is not None
    assert "fits int32 (signed)  no" in str(twitter)
    assert "int32 safe until" in str(twitter)


def test_bits32_rejects_a_fifth_generator() -> None:
    with pytest.raises(ConfigError):
        PRESETS["bits32"](epoch_ms=BITS32_EPOCH_MS, worker_id=4)


def test_max_bits_rejects_wider_layout() -> None:
    with pytest.raises(ConfigError, match="max_bits") as exc:
        dataclasses.replace(_make("bits32"), worker_bits=3)
    assert exc.value.field == "max_bits"
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig(max_bits=31)  # the 63-bit default


def test_max_bits_accepts_exact_fit_and_validates_itself() -> None:
    assert (
        SnowflakeConfig(
            time_bits=21, node_bits=0, worker_bits=2, sequence_bits=8, max_bits=31
        ).total_bits
        == 31
    )
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig(max_bits=0)
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig(max_bits="31")  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig(max_bits=True)


def test_max_bits_from_env_mapping_and_layout() -> None:
    small = {"time_bits": 21, "node_bits": 0, "worker_bits": 2, "sequence_bits": 8}
    env = {f"SNOWFLAKEKIT_{k.upper()}": str(v) for k, v in small.items()}
    assert (
        SnowflakeConfig.from_env(
            environ={**env, "SNOWFLAKEKIT_MAX_BITS": "31"}
        ).max_bits
        == 31
    )
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig.from_env(environ={**env, "SNOWFLAKEKIT_MAX_BITS": "30"})
    assert SnowflakeConfig.from_mapping({**small, "max_bits": 31}).max_bits == 31
    layout = SnowflakeConfig(**small).layout
    with pytest.raises(ConfigError, match="max_bits"):
        SnowflakeConfig.from_layout(layout, max_bits=30)
