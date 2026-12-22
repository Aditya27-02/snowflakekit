"""Named layouts of well-known Snowflake-style ID formats."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Literal

from .core.config import (
    DEFAULT_EPOCH_MS,
    DEFAULT_ID,
    DISCORD_EPOCH_MS,
    INSTAGRAM_EPOCH_MS,
    MASTODON_EPOCH_MS,
    SONYFLAKE_EPOCH_MS,
    SONYFLAKE_V1_EPOCH_MS,
    TWITTER_EPOCH_MS,
    ClockKind,
    ClockPolicy,
    SnowflakeConfig,
)
from .core.layout import SegmentKind
from .errors import ConfigError

__all__ = [
    "DISCORD_EPOCH_MS",
    "INSTAGRAM_EPOCH_MS",
    "PRESETS",
    "SONYFLAKE_EPOCH_MS",
    "SONYFLAKE_V1_EPOCH_MS",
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

_TNWS: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")
_TSN: tuple[SegmentKind, ...] = ("time", "sequence", "node")
_TNS: tuple[SegmentKind, ...] = ("time", "node", "sequence")
_TS: tuple[SegmentKind, ...] = ("time", "sequence")
_TWS: tuple[SegmentKind, ...] = ("time", "worker", "sequence")


def _build(
    *,
    time_bits: int,
    node_bits: int,
    worker_bits: int,
    sequence_bits: int,
    time_unit_ms: int,
    signed: bool,
    order: tuple[SegmentKind, ...],
    epoch_ms: int,
    node_id: int,
    worker_id: int,
    clock_backwards: ClockPolicy,
    max_backwards_ms: int,
    clock: ClockKind,
    max_bits: int | None = None,
) -> SnowflakeConfig:
    return SnowflakeConfig(
        epoch_ms=epoch_ms,
        time_unit_ms=time_unit_ms,
        time_bits=time_bits,
        node_bits=node_bits,
        worker_bits=worker_bits,
        sequence_bits=sequence_bits,
        node_id=node_id,
        worker_id=worker_id,
        signed=signed,
        order=order,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
        max_bits=max_bits,
    )


def twitter(
    *,
    epoch_ms: int = TWITTER_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Twitter Snowflake: 41 time / 5 node / 5 worker / 12 sequence, 1 ms, signed.

    Lifespan about 69.7 years from the epoch; 4096 IDs per ms per generator
    (4,096,000 IDs/s).

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=41,
        node_bits=5,
        worker_bits=5,
        sequence_bits=12,
        time_unit_ms=1,
        signed=True,
        order=_TNWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def sonyflake(
    *,
    epoch_ms: int = SONYFLAKE_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Sonyflake: 39 time (10 ms) / 8 sequence / 16 node, signed.

    Lifespan about 174 years from the epoch; 256 IDs per 10 ms per generator
    (25,600 IDs/s).

    The epoch defaults to Sonyflake v2's epoch (2025-01-01); for IDs from
    sony/sonyflake v1 pass ``epoch_ms=SONYFLAKE_V1_EPOCH_MS`` (2014-09-01).

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=39,
        node_bits=16,
        worker_bits=0,
        sequence_bits=8,
        time_unit_ms=10,
        signed=True,
        order=_TSN,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def discord(
    *,
    epoch_ms: int = DISCORD_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Discord: 42 time / 5 node / 5 worker / 12 sequence, unsigned 64-bit.

    Lifespan about 139 years from the epoch; 4096 IDs per ms per generator
    (4,096,000 IDs/s). Discord calls the node field "worker" and the worker
    field "process".

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=42,
        node_bits=5,
        worker_bits=5,
        sequence_bits=12,
        time_unit_ms=1,
        signed=False,
        order=_TNWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def instagram(
    *,
    epoch_ms: int = INSTAGRAM_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Instagram: 41 time / 13 shard (node) / 10 sequence, unsigned 64-bit.

    The default epoch, ``INSTAGRAM_EPOCH_MS`` (2011-08-24 21:07:01.721 UTC),
    decodes public Instagram IDs. 1024 IDs per ms per generator
    (1,024,000 IDs/s). The time bits last about 69.7 years, but IDs set the
    sign bit after about 34.8 years (2046-06-27 with the default epoch), so a
    signed BIGINT column holds them only until then (see ``describe()``).

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=41,
        node_bits=13,
        worker_bits=0,
        sequence_bits=10,
        time_unit_ms=1,
        signed=False,
        order=_TNS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def mastodon(
    *,
    epoch_ms: int = MASTODON_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """Mastodon: 48 time / 16 sequence, unsigned 64-bit.

    The epoch is the Unix epoch. Lifespan about 8,900 years; 65,536 IDs per ms
    per generator (65,536,000 IDs/s). Node and worker IDs must be 0.

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=48,
        node_bits=0,
        worker_bits=0,
        sequence_bits=16,
        time_unit_ms=1,
        signed=False,
        order=_TS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def js_safe(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """53-bit JavaScript-safe: 41 time / 4 worker / 8 sequence, 1 ms.

    IDs stay below 2**53, so they survive a JavaScript ``Number``. Lifespan
    about 69.7 years from the epoch; 256 IDs per ms per generator (256,000 IDs/s).

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=41,
        node_bits=0,
        worker_bits=4,
        sequence_bits=8,
        time_unit_ms=1,
        signed=True,
        order=_TWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def bits32(
    *,
    epoch_ms: int,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """31-bit layout for a signed 32-bit INT: 21 time (1 s) / 2 worker / 8 seq.

    Every ID is at most ``2**31 - 1``, so it fits a Postgres or MySQL
    ``INT`` column. The cost is a lifespan of about 24 days from the epoch,
    256 IDs per second per generator and at most 4 generators. Use it for
    small-scale or demo work only; for real workloads use
    :func:`js_safe` or a 64-bit layout with an encoding. ``epoch_ms`` is
    required.

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=21,
        node_bits=0,
        worker_bits=2,
        sequence_bits=8,
        time_unit_ms=1000,
        signed=True,
        order=_TWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
        max_bits=31,
    )


def bits48(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """48-bit layout: 31 time (1 s) / 3 node / 3 worker / 11 sequence.

    Lifespan about 68 years from the epoch; 2048 IDs per second per generator.

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=31,
        node_bits=3,
        worker_bits=3,
        sequence_bits=11,
        time_unit_ms=1000,
        signed=True,
        order=_TNWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


def bits96(
    *,
    epoch_ms: int = DEFAULT_EPOCH_MS,
    node_id: int = DEFAULT_ID,
    worker_id: int = DEFAULT_ID,
    clock_backwards: ClockPolicy = "wait",
    max_backwards_ms: int = 10,
    clock: ClockKind = "system",
) -> SnowflakeConfig:
    """96-bit layout: 48 time / 16 node / 16 worker / 16 sequence, 1 ms.

    Lifespan about 8,900 years from the epoch; 65,536 IDs per ms per generator
    (65,536,000 IDs/s). The ID does not fit 64 bits.

    Args:
        epoch_ms: Unix epoch of the time field, in ms.
        node_id: This generator's node ID.
        worker_id: This generator's worker ID.
        clock_backwards: Clock-backwards policy.
        max_backwards_ms: Largest backwards step tolerated.
        clock: Which clock to use.

    Returns:
        The preset's config.
    """
    return _build(
        time_bits=48,
        node_bits=16,
        worker_bits=16,
        sequence_bits=16,
        time_unit_ms=1,
        signed=False,
        order=_TNWS,
        epoch_ms=epoch_ms,
        node_id=node_id,
        worker_id=worker_id,
        clock_backwards=clock_backwards,
        max_backwards_ms=max_backwards_ms,
        clock=clock,
    )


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
        name: ``"default"`` or a name in :data:`PRESETS` (case-insensitive).
        **overrides: Keyword arguments passed to the preset function.

    Returns:
        The preset's config.

    Raises:
        ConfigError: ``name`` is not a preset (``field="preset"``).
    """
    key = name.strip().lower()
    if key == "default":
        return SnowflakeConfig(**overrides)  # type: ignore[arg-type]
    for preset_name, factory in PRESETS.items():
        if preset_name == key:
            return factory(**overrides)
    valid = ", ".join(("default", *PRESETS))
    raise ConfigError(
        f"Unknown preset {name!r}; valid presets: {valid}", field="preset"
    )
