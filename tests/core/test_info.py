"""Tests for parse(), compose() and SnowflakeInfo.as_dict()."""

from __future__ import annotations

import json

import pytest
from hypothesis import given
from hypothesis import strategies as st

import snowflakekit.core.info as info_mod
from snowflakekit.core.config import SnowflakeConfig
from snowflakekit.core.info import compose, parse
from snowflakekit.errors import ConfigError, DecodeError

CFG = SnowflakeConfig(epoch_ms=1_000_000)


def test_parse_requires_exactly_one_source() -> None:
    with pytest.raises(TypeError, match="pass preset= or config="):
        parse(5)
    with pytest.raises(TypeError, match="only one"):
        parse(5, preset="twitter", config=CFG)


def test_parse_default_preset() -> None:
    cfg = SnowflakeConfig()
    value = compose(
        cfg, timestamp_ms=cfg.epoch_ms + 123, node_id=3, worker_id=4, sequence=5
    )
    assert parse(value, preset="default") == parse(value, config=cfg)


def test_parse_str_and_int_agree() -> None:
    value = compose(CFG, timestamp_ms=1_005_000, node_id=3, worker_id=4, sequence=5)
    assert parse(str(value), config=CFG) == parse(value, config=CFG)


@pytest.mark.parametrize("bad", ["", "abc", "-5", " 5", "5.0", "+5", "٣"])
def test_parse_bad_string(bad: str) -> None:
    with pytest.raises(DecodeError):
        parse(bad, config=CFG)


def test_parse_out_of_range() -> None:
    with pytest.raises(DecodeError):
        parse(-1, config=CFG)
    with pytest.raises(DecodeError):
        parse(1 << CFG.total_bits, config=CFG)


def test_parse_preset_uses_get_preset(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def fake(name: str, **_: int | str) -> SnowflakeConfig:
        seen.append(name)
        return CFG

    monkeypatch.setattr(info_mod, "get_preset", fake)
    result = parse(0, preset="whatever")
    assert seen == ["whatever"]
    assert result.timestamp_ms == CFG.epoch_ms


def test_compose_smallest_id_and_floor() -> None:
    cfg = SnowflakeConfig(epoch_ms=1000, time_unit_ms=10)
    a = compose(cfg, timestamp_ms=1019)
    assert a == compose(cfg, timestamp_ms=1010)
    assert parse(a, config=cfg).timestamp_ms == 1010
    assert parse(a, config=cfg).sequence == 0


def test_compose_time_bounds() -> None:
    with pytest.raises(ConfigError):
        compose(CFG, timestamp_ms=CFG.epoch_ms - 1)
    max_unit = CFG.layout.max_value("time")
    last = CFG.epoch_ms + max_unit * CFG.time_unit_ms
    assert parse(compose(CFG, timestamp_ms=last), config=CFG).timestamp_ms == last
    with pytest.raises(ConfigError):
        compose(CFG, timestamp_ms=last + CFG.time_unit_ms)


def test_compose_field_out_of_range() -> None:
    with pytest.raises(ConfigError):
        compose(CFG, timestamp_ms=CFG.epoch_ms, node_id=CFG.max_node_id + 1)
    with pytest.raises(ConfigError):
        compose(CFG, timestamp_ms=CFG.epoch_ms, worker_id=-1)
    with pytest.raises(ConfigError):
        compose(CFG, timestamp_ms=CFG.epoch_ms, sequence=1 << 12)


def test_as_dict_is_json_serialisable_with_fixed_keys() -> None:
    value = compose(CFG, timestamp_ms=1_234_567, node_id=1, worker_id=2, sequence=3)
    d = parse(value, config=CFG).as_dict()
    assert list(d) == [
        "id",
        "timestamp_ms",
        "datetime",
        "node_id",
        "worker_id",
        "sequence",
    ]
    assert d["id"] == str(value)
    assert d["datetime"] == "1970-01-01T00:20:34.567000+00:00"
    assert json.loads(json.dumps(d)) == d


@given(
    offset=st.integers(0, 10**12),
    node=st.integers(0, 31),
    worker=st.integers(0, 31),
    seq=st.integers(0, 4095),
)
def test_round_trip(offset: int, node: int, worker: int, seq: int) -> None:
    ts = CFG.epoch_ms + offset
    value = compose(CFG, timestamp_ms=ts, node_id=node, worker_id=worker, sequence=seq)
    got = parse(value, config=CFG)
    assert got.timestamp_ms == ts
    assert (got.node_id, got.worker_id, got.sequence) == (node, worker, seq)
    again = CFG.compose(timestamp_ms=ts, node_id=node, worker_id=worker, sequence=seq)
    assert again == value


@given(offset=st.integers(0, 10**10), unit=st.sampled_from([1, 10, 1000]))
def test_round_trip_floors_to_unit(offset: int, unit: int) -> None:
    cfg = SnowflakeConfig(epoch_ms=5000, time_unit_ms=unit)
    got = parse(compose(cfg, timestamp_ms=5000 + offset), config=cfg)
    assert got.timestamp_ms == 5000 + offset // unit * unit


def test_parse_preset_with_default_epoch() -> None:
    info = parse(2715604631366879010, preset="instagram")
    assert (info.timestamp_ms, info.node_id, info.sequence) == (1637945320527, 465, 802)


@pytest.mark.filterwarnings("ignore:layout is expired")
def test_parse_preset_epoch_ms_kwarg() -> None:
    cfg = SnowflakeConfig.bits32(epoch_ms=1_700_000_000_000)
    value = cfg.compose(timestamp_ms=1_700_000_005_000, worker_id=2, sequence=9)
    info = parse(value, preset="bits32", epoch_ms=1_700_000_000_000)
    assert (info.timestamp_ms, info.worker_id, info.sequence) == (
        1_700_000_005_000,
        2,
        9,
    )
    other = parse(value, preset="twitter", epoch_ms=0)
    assert other.config.epoch_ms == 0


def test_parse_preset_without_needed_epoch_is_config_error() -> None:
    with pytest.raises(ConfigError, match="epoch_ms=") as exc:
        parse(5, preset="bits32")
    assert exc.value.field == "epoch_ms"


def test_parse_epoch_ms_with_config_is_type_error() -> None:
    with pytest.raises(TypeError, match="epoch_ms="):
        parse(5, config=CFG, epoch_ms=0)


@pytest.mark.parametrize("bad", [1_000_000.0, 1_000_000.5, True, "1000000"])
def test_compose_rejects_non_int_timestamp(bad: object) -> None:
    with pytest.raises(ConfigError, match="timestamp_ms must be an int") as exc:
        compose(CFG, timestamp_ms=bad)  # type: ignore[arg-type]
    assert exc.value.field == "timestamp_ms"


def test_parse_overlong_decimal_string_is_decode_error() -> None:
    for text in ("1" * 5000, "1" * 40, "0" * 5000):
        with pytest.raises(DecodeError, match="characters"):
            parse(text, preset="twitter")
