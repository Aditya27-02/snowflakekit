"""Batch 1 integration: pieces from different sprints work together."""

from __future__ import annotations

import pytest

import snowflakekit
from snowflakekit import (
    SnowflakeConfig,
    SnowflakeInfo,
    SnowflakeLayoutWarning,
    parse,
    presets,
)

pytestmark = pytest.mark.filterwarnings(
    "ignore:layout is expired:snowflakekit.errors.SnowflakeLayoutWarning"
)


@pytest.mark.parametrize("name", sorted(presets.PRESETS))
def test_every_preset_constructs_and_describes(name: str) -> None:
    cfg = presets.get_preset(name, epoch_ms=1_700_000_000_000)
    assert cfg.describe().total_bits == cfg.layout.total_bits


def test_expired_preset_warns_but_parses() -> None:
    with pytest.warns(SnowflakeLayoutWarning, match="expired"):
        cfg = presets.get_preset("bits32", epoch_ms=1_700_000_000_000)
    assert isinstance(parse(0, config=cfg), SnowflakeInfo)


def test_from_env_discord() -> None:
    cfg = SnowflakeConfig.from_env(
        environ={"SNOWFLAKEKIT_PRESET": "discord", "SNOWFLAKEKIT_WORKER_ID": "3"}
    )
    assert cfg.worker_id == 3
    assert cfg.epoch_ms == presets.DISCORD_EPOCH_MS


def test_parse_with_preset_name() -> None:
    info = parse(0, preset="discord")
    assert info.sequence == 0
    assert info.timestamp_ms == presets.DISCORD_EPOCH_MS


def test_default_describe_numbers() -> None:
    report = SnowflakeConfig().describe()
    assert report.total_bits == 63
    text = str(report)
    assert "time:41 | node:5 | worker:5 | sequence:12" in text
    assert "1,024" in text
    assert "4,096" in text


def test_public_exports() -> None:
    for name in snowflakekit.__all__:
        assert hasattr(snowflakekit, name), name
    for name in ("SnowflakeGenerator", "SnowflakeConfig", "parse", "Layout"):
        assert name in snowflakekit.__all__
