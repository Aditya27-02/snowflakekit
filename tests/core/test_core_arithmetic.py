"""S0.02: Layout pack/unpack, config -> layout, parse."""

from __future__ import annotations

import dataclasses
import datetime as dt

import pytest

from snowflakekit import (
    DEFAULT_EPOCH_MS,
    ConfigError,
    DecodeError,
    Layout,
    Segment,
    SnowflakeConfig,
)
from snowflakekit.core.info import SnowflakeInfo, parse_with
from snowflakekit.core.layout import SEGMENT_KINDS, SegmentKind

DISCORD_EPOCH_MS = 1420070400000


def discord_config() -> SnowflakeConfig:
    """Hand-built Discord layout (no preset; S1.04 owns presets)."""
    return SnowflakeConfig(
        epoch_ms=DISCORD_EPOCH_MS,
        time_bits=42,
        node_bits=5,
        worker_bits=5,
        sequence_bits=12,
        signed=False,
    )


# -- Layout ------------------------------------------------------------------


def test_default_layout_is_twitter_63_bits() -> None:
    layout = SnowflakeConfig().layout
    assert layout.segments == (
        Segment("time", 41),
        Segment("node", 5),
        Segment("worker", 5),
        Segment("sequence", 12),
    )
    assert layout.total_bits == 63
    assert layout.signed is True
    assert layout.time_unit_ms == 1
    assert [layout.shift(k) for k in SEGMENT_KINDS] == [22, 17, 12, 0]
    assert [layout.bits(k) for k in SEGMENT_KINDS] == [41, 5, 5, 12]
    assert [layout.max_value(k) for k in SEGMENT_KINDS] == [
        2**41 - 1,
        31,
        31,
        4095,
    ]


def test_sonyflake_like_order_puts_sequence_above_node() -> None:
    layout = Layout.from_bits(
        time_bits=39,
        node_bits=16,
        worker_bits=0,
        sequence_bits=8,
        order=("time", "sequence", "node"),
        time_unit_ms=10,
    )
    assert [s.kind for s in layout.segments] == ["time", "sequence", "node"]
    assert layout.shift("node") == 0
    assert layout.shift("sequence") == 16
    assert layout.shift("time") == 24
    assert layout.shift("sequence") > layout.shift("node")
    assert layout.total_bits == 63
    value = layout.pack(time=5, node=0xABCD, sequence=0x12)
    assert value == (5 << 24) | (0x12 << 16) | 0xABCD


def test_zero_bit_node_is_dropped() -> None:
    layout = Layout.from_bits(
        time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12
    )
    assert [s.kind for s in layout.segments] == ["time", "worker", "sequence"]
    assert layout.bits("node") == 0
    assert layout.shift("node") == 0
    assert layout.max_value("node") == 0
    assert layout.total_bits == 63


def test_zero_bit_worker_is_dropped_from_config() -> None:
    config = SnowflakeConfig(node_bits=10, worker_bits=0)
    assert [s.kind for s in config.layout.segments] == ["time", "node", "sequence"]
    assert config.max_worker_id == 0
    assert config.max_node_id == 1023


def test_absent_kind_unpacks_as_zero() -> None:
    layout = Layout.from_bits(
        time_bits=48, node_bits=0, worker_bits=0, sequence_bits=16, signed=False
    )
    assert layout.unpack(layout.pack(time=7, sequence=3)) == {
        "time": 7,
        "node": 0,
        "worker": 0,
        "sequence": 3,
    }


ROUND_TRIP_LAYOUTS = [
    Layout.from_bits(time_bits=41, node_bits=5, worker_bits=5, sequence_bits=12),
    Layout.from_bits(
        time_bits=39,
        node_bits=16,
        worker_bits=0,
        sequence_bits=8,
        order=("time", "sequence", "node"),
        time_unit_ms=10,
    ),
    Layout.from_bits(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    ),
    Layout.from_bits(
        time_bits=48, node_bits=16, worker_bits=16, sequence_bits=16, signed=False
    ),
]


@pytest.mark.parametrize("layout", ROUND_TRIP_LAYOUTS, ids=lambda x: str(x.total_bits))
def test_unpack_pack_round_trip(layout: Layout) -> None:
    maxes = {k: layout.max_value(k) for k in SEGMENT_KINDS}
    cases: list[dict[SegmentKind, int]] = [
        {"time": 0, "node": 0, "worker": 0, "sequence": 0},
        dict(maxes),
        {k: v // 2 for k, v in maxes.items()},
        {k: 1 if v else 0 for k, v in maxes.items()},
        {"time": maxes["time"], "node": 0, "worker": 0, "sequence": 0},
        {"time": 0, "node": 0, "worker": 0, "sequence": maxes["sequence"]},
    ]
    for fields in cases:
        value = layout.pack(**fields)
        assert 0 <= value < 2**layout.total_bits
        assert layout.unpack(value) == fields


def test_all_ones_is_largest_value() -> None:
    layout = ROUND_TRIP_LAYOUTS[0]
    top = layout.pack(**{k: layout.max_value(k) for k in SEGMENT_KINDS})
    assert top == 2**63 - 1


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"time": -1}, "time"),
        ({"time": 2**41}, "time"),
        ({"time": 0, "node": 32}, "node"),
        ({"time": 0, "worker": -1}, "worker"),
        ({"time": 0, "sequence": 4096}, "sequence"),
    ],
)
def test_pack_out_of_range_raises_config_error(
    kwargs: dict[str, int], field: str
) -> None:
    layout = SnowflakeConfig().layout
    with pytest.raises(ConfigError) as info:
        layout.pack(**kwargs)  # type: ignore[arg-type]
    assert info.value.field == field


def test_pack_nonzero_absent_kind_raises() -> None:
    layout = Layout.from_bits(
        time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12
    )
    with pytest.raises(ConfigError) as info:
        layout.pack(time=0, node=1)
    assert info.value.field == "node"


@pytest.mark.parametrize("value", [-1, 2**63, 2**64])
def test_unpack_out_of_range_raises_decode_error(value: int) -> None:
    with pytest.raises(DecodeError):
        SnowflakeConfig().layout.unpack(value)


def test_layout_equality_ignores_private_fields() -> None:
    a = Layout.from_bits(time_bits=41, node_bits=5, worker_bits=5, sequence_bits=12)
    b = Layout(
        (
            Segment("time", 41),
            Segment("node", 5),
            Segment("worker", 5),
            Segment("sequence", 12),
        )
    )
    assert a == b
    assert hash(a) == hash(b)


# -- SnowflakeConfig ---------------------------------------------------------


def test_config_derived_properties() -> None:
    config = SnowflakeConfig()
    assert config.total_bits == 63
    assert config.max_node_id == 31
    assert config.max_worker_id == 31
    assert config.ids_per_unit == 4096
    assert config.epoch_ms == DEFAULT_EPOCH_MS


def test_config_layout_follows_fields() -> None:
    config = SnowflakeConfig(
        time_bits=39, node_bits=16, worker_bits=0, sequence_bits=8,
        order=("time", "sequence", "node"), time_unit_ms=10,
    )  # fmt: skip
    assert config.layout == ROUND_TRIP_LAYOUTS[1]


def test_replace_rebuilds_layout() -> None:
    config = dataclasses.replace(SnowflakeConfig(), sequence_bits=10)
    assert config.layout.bits("sequence") == 10
    assert config.total_bits == 61


def test_config_equality_and_hash() -> None:
    assert SnowflakeConfig() == SnowflakeConfig()
    assert hash(SnowflakeConfig()) == hash(SnowflakeConfig())


@pytest.mark.parametrize("layout", ROUND_TRIP_LAYOUTS, ids=lambda x: str(x.total_bits))
def test_from_layout_round_trip(layout: Layout) -> None:
    config = SnowflakeConfig.from_layout(
        layout, epoch_ms=1000, node_id=1, worker_id=0, max_backwards_ms=5
    )
    assert config.layout == layout
    assert config.epoch_ms == 1000
    assert config.node_id == 1
    assert config.max_backwards_ms == 5
    assert config.signed == layout.signed
    assert config.time_unit_ms == layout.time_unit_ms


def test_describe_delegates_to_layout(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[Layout, int, int | None]] = []

    def fake_build_report(
        layout: Layout, epoch_ms: int, *, now_ms: int | None = None, warn: bool = False
    ) -> str:
        calls.append((layout, epoch_ms, now_ms))
        return "report"

    monkeypatch.setattr("snowflakekit.core.report.build_report", fake_build_report)
    config = SnowflakeConfig()
    assert config.describe(now_ms=123) == "report"  # type: ignore[comparison-overlap]
    assert calls == [(config.layout, DEFAULT_EPOCH_MS, 123)]


# -- parse -------------------------------------------------------------------


def test_discord_golden_vector() -> None:
    config = discord_config()
    info = config.parse(175928847299117063)
    assert isinstance(info, SnowflakeInfo)
    assert info.id == 175928847299117063
    assert info.timestamp_ms == 1462015105796
    assert info.node_id == 1
    assert info.worker_id == 0
    assert info.sequence == 7
    assert info.datetime == dt.datetime(2016, 4, 30, 11, 18, 25, 796000, tzinfo=dt.UTC)
    assert info.config is config
    assert (
        config.layout.pack(
            time=(1462015105796 - DISCORD_EPOCH_MS), node=1, worker=0, sequence=7
        )
        == 175928847299117063
    )


def test_parse_with_uses_time_unit() -> None:
    config = SnowflakeConfig(
        epoch_ms=1_000_000, time_unit_ms=10, time_bits=39, node_bits=16,
        worker_bits=0, sequence_bits=8, order=("time", "sequence", "node"),
    )  # fmt: skip
    value = config.layout.pack(time=123, node=9, sequence=4)
    info = parse_with(config, value)
    assert info.timestamp_ms == 1_000_000 + 123 * 10
    assert (info.node_id, info.worker_id, info.sequence) == (9, 0, 4)


def test_parse_rejects_out_of_range() -> None:
    with pytest.raises(DecodeError):
        discord_config().parse(2**64)
    with pytest.raises(DecodeError):
        SnowflakeConfig().parse(-5)


def test_info_datetime_is_utc_aware() -> None:
    info = SnowflakeConfig(epoch_ms=0).parse(0)
    assert info.datetime == dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
    assert info.datetime.tzinfo is dt.UTC
