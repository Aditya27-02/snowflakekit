"""Inclusive time queries across layouts and time units."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import ConfigError
from snowflakekit.presets import PRESETS, PresetName
from snowflakekit.testing import FakeClock


@pytest.mark.parametrize("name", PRESETS)
@pytest.mark.filterwarnings(
    "ignore:layout is expired:snowflakekit.errors.SnowflakeLayoutWarning"
)
def test_preset_bounds_cover_every_field(name: PresetName) -> None:
    cfg = PRESETS[name](epoch_ms=1_700_000_000_000)
    first = cfg.epoch_ms
    step = cfg.time_unit_ms
    last = first + (1 << cfg.time_bits) * step - 1
    assert cfg.id_range(first, last) == (0, (1 << cfg.total_bits) - 1)
    assert cfg.max_id_at(first + step - 1) + 1 == cfg.min_id_at(first + step)
    with pytest.raises(ConfigError):
        cfg.min_id_at(first - 1)
    with pytest.raises(ConfigError):
        cfg.max_id_at(last + 1)


def test_generated_ids_inside_and_outside_endpoint_units() -> None:
    cfg = SnowflakeConfig(time_unit_ms=10, node_id=3, worker_id=4)
    clock = FakeClock(cfg.epoch_ms)
    gen = SnowflakeGenerator(cfg, clock=clock)
    lo, hi = cfg.id_range(cfg.epoch_ms + 13, cfg.epoch_ms + 27)
    for offset in range(40):
        clock.set_ms(cfg.epoch_ms + offset)
        for value in gen.next_ids(2):
            assert (lo <= value <= hi) == (10 <= offset < 30)


def test_aware_datetimes_and_mixed_endpoints() -> None:
    cfg = SnowflakeConfig()
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    ms = 1_767_225_600_000
    local = instant.astimezone(timezone(timedelta(hours=5, minutes=30)))
    end = local + timedelta(microseconds=999)
    assert cfg.id_range(ms, end) == cfg.id_range(local, instant)
    assert cfg.id_range(local, end) == (cfg.min_id_at(ms), cfg.max_id_at(ms))
    with pytest.raises(ConfigError, match="precede"):
        cfg.id_range(end, instant)
    with pytest.raises(ConfigError, match="timezone-aware"):
        cfg.min_id_at(instant.replace(tzinfo=None))
    with pytest.raises(ConfigError):
        cfg.max_id_at(True)
