"""Named layouts of well-known Snowflake-style ID formats."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Literal

from .config import (
    DEFAULT_EPOCH_MS,
    DISCORD_EPOCH_MS,
    MASTODON_EPOCH_MS,
    SONYFLAKE_EPOCH_MS,
    TWITTER_EPOCH_MS,
    ClockKind,
    ClockPolicy,
    SnowflakeConfig,
)
from .errors import ConfigError

__all__ = [
    "DISCORD_EPOCH_MS",
    "PRESETS",
    "SONYFLAKE_EPOCH_MS",
    "TWITTER_EPOCH_MS",
    "PresetName",
    "bits32",
    "bits48",
    "bits96",
    "discord",
    "get_preset",
    "instagram",
    "js_safe",
    "mastodon",
    "sonyflake",
    "twitter",
]

PresetName = Literal[
    "twitter",
    "sonyflake",
    "discord",
    "instagram",
    "mastodon",
    "js_safe",
    "bits32",
    "bits48",
    "bits96",
]


def twitter(
    *,
    epoch_ms: int = TWITTER_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Twitter Snowflake: 41 time / 5 node / 5 worker / 12 sequence, 1 ms."""
    raise NotImplementedError("S1.04")


def sonyflake(
    *,
    epoch_ms: int = SONYFLAKE_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Sonyflake: 39 time (10 ms) / 8 sequence / 16 node."""
    raise NotImplementedError("S1.04")


def discord(
    *,
    epoch_ms: int = DISCORD_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Discord: 42 time / 5 node / 5 worker / 12 sequence, unsigned 64-bit."""
    raise NotImplementedError("S1.04")


def instagram(
    *,
    epoch_ms: int,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Instagram: 41 time / 13 shard / 10 sequence, unsigned 64-bit."""
    raise NotImplementedError("S1.04")


def mastodon(
    *,
    epoch_ms: int = MASTODON_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Mastodon: 48 time / 16 sequence, unsigned 64-bit."""
    raise NotImplementedError("S1.04")


def js_safe(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """53-bit JavaScript-safe: 41 time / 4 worker / 8 sequence."""
    raise NotImplementedError("S1.04")


def bits32(
    *,
    epoch_ms: int,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """32-bit demo layout: 21 time (1 s) / 3 worker / 8 sequence."""
    raise NotImplementedError("S1.04")


def bits48(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """48-bit layout: 31 time (1 s) / 3 node / 3 worker / 11 sequence."""
    raise NotImplementedError("S1.04")


def bits96(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = 0,
    worker_id: int = 0,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """96-bit layout: 48 time / 16 node / 16 worker / 16 sequence."""
    raise NotImplementedError("S1.04")


PRESETS: Mapping[PresetName, Callable[..., SnowflakeConfig]] = {
    "twitter": twitter,
    "sonyflake": sonyflake,
    "discord": discord,
    "instagram": instagram,
    "mastodon": mastodon,
    "js_safe": js_safe,
    "bits32": bits32,
    "bits48": bits48,
    "bits96": bits96,
}


def get_preset(name: str, **overrides: int | str) -> SnowflakeConfig:
    """Build the config of a named preset.

    Args:
        name: One of :data:`PRESETS` (case-insensitive).
        **overrides: Keyword arguments passed to the preset function.

    Returns:
        The preset's config.

    Raises:
        ConfigError: ``name`` is not a preset (``field="preset"``).
    """
    key = name.strip().lower()
    for preset_name, factory in PRESETS.items():
        if preset_name == key:
            return factory(**overrides)
    valid = ", ".join(PRESETS)
    raise ConfigError(
        f"Unknown preset {name!r}; valid presets: {valid}", field="preset"
    )
