"""Decoded IDs: parse an ID into its fields, or compose one from fields."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import NewType

from ..encoding import DECIMAL
from ..errors import ConfigError, DecodeError
from ..presets import get_preset
from .config import SnowflakeConfig

__all__ = ["SnowflakeID", "SnowflakeInfo", "compose", "parse", "parse_with"]

SnowflakeID = NewType("SnowflakeID", int)
"""An ID issued by a generator: a plain ``int`` at runtime.

A distinct type for type checkers, and a ready-made key for dependency
injection containers (injectq, FastAPI ``Depends``, ...). ``SnowflakeID(n)``
costs nothing at runtime: it returns ``n`` unchanged.
"""

_UNIX_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)


@dataclass(frozen=True, slots=True)
class SnowflakeInfo:
    """The fields of one ID.

    Attributes:
        id: The ID.
        timestamp_ms: Unix ms at the start of the ID's time unit.
        node_id: Node ID.
        worker_id: Worker ID.
        sequence: Sequence number.
        config: The config the ID was decoded with.
    """

    id: SnowflakeID
    timestamp_ms: int
    node_id: int
    worker_id: int
    sequence: int
    config: SnowflakeConfig = field(repr=False, compare=False)

    @property
    def datetime(self) -> dt.datetime:
        """``timestamp_ms`` as a UTC-aware datetime."""
        return _UNIX_EPOCH + dt.timedelta(milliseconds=self.timestamp_ms)

    def as_dict(self) -> dict[str, int | str]:
        """Return a JSON-serialisable dict (``id`` as a string)."""
        return {
            "id": str(self.id),
            "timestamp_ms": self.timestamp_ms,
            "datetime": self.datetime.isoformat(),
            "node_id": self.node_id,
            "worker_id": self.worker_id,
            "sequence": self.sequence,
        }


_MAX_DECIMAL_CHARS = DECIMAL.max_length


def parse_with(config: SnowflakeConfig, snowflake_id: int) -> SnowflakeInfo:
    """Decode ``snowflake_id`` with ``config``.

    Args:
        config: The config the ID was issued under.
        snowflake_id: The ID.

    Returns:
        The decoded fields; ``timestamp_ms = epoch_ms + time * time_unit_ms``.

    Raises:
        DecodeError: ``snowflake_id`` is negative or wider than the layout.
    """
    fields = config.layout.unpack(snowflake_id)
    return SnowflakeInfo(
        id=SnowflakeID(snowflake_id),
        timestamp_ms=config.epoch_ms + fields["time"] * config.time_unit_ms,
        node_id=fields["node"],
        worker_id=fields["worker"],
        sequence=fields["sequence"],
        config=config,
    )


def parse(
    value: int | str,
    *,
    preset: str | None = None,
    config: SnowflakeConfig | None = None,
    epoch_ms: int | None = None,
) -> SnowflakeInfo:
    """Decode an ID; exactly one of ``preset`` or ``config`` is required.

    Args:
        value: The ID as an int or a decimal string.
        preset: Name of a preset layout.
        config: An explicit config.
        epoch_ms: Epoch for ``preset``, overriding its default. Required for
            presets without a default epoch (``bits32``).

    Returns:
        The decoded fields.

    Raises:
        TypeError: Neither or both of ``preset`` and ``config`` were given, or
            ``epoch_ms`` was given with ``config``.
        ConfigError: ``preset`` has no default epoch and ``epoch_ms`` was not
            given (``field="epoch_ms"``).
        DecodeError: ``value`` is not a non-negative integer that fits the layout.
    """
    if (preset is None) == (config is None):
        if preset is None:
            raise TypeError(
                "layout cannot be detected from an integer; pass preset= or config="
            )
        raise TypeError("pass only one of preset= or config=, not both")
    if config is None:
        assert preset is not None
        config = _preset_config(preset, epoch_ms)
    elif epoch_ms is not None:
        raise TypeError("epoch_ms= applies only with preset=; set it on the config")
    if isinstance(value, str):
        if len(value) > _MAX_DECIMAL_CHARS:
            raise DecodeError(
                f"decimal ID string has {len(value)} characters, "
                f"more than the {_MAX_DECIMAL_CHARS} allowed"
            )
        if not (value.isascii() and value.isdigit()):
            raise DecodeError(f"{value!r} is not a decimal ID string")
        number = int(value)
    else:
        number = value
    return parse_with(config, number)


def _preset_config(preset: str, epoch_ms: int | None) -> SnowflakeConfig:
    if epoch_ms is not None:
        return get_preset(preset, epoch_ms=epoch_ms)
    try:
        return get_preset(preset)
    except TypeError:
        raise ConfigError(
            f"preset {preset!r} has no default epoch; pass epoch_ms=",
            field="epoch_ms",
        ) from None


def compose(
    config: SnowflakeConfig,
    *,
    timestamp_ms: int,
    node_id: int = 0,
    worker_id: int = 0,
    sequence: int = 0,
) -> int:
    """Return the ID with the given fields (time floored to the unit).

    Args:
        config: The config that defines the layout and epoch.
        timestamp_ms: Unix time in ms.
        node_id: Node ID.
        worker_id: Worker ID.
        sequence: Sequence number.

    Raises:
        ConfigError: ``timestamp_ms`` is not an int, the time is before the
            epoch or beyond the time bits, or an ID field is out of range.
    """
    if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int):
        raise ConfigError(
            f"timestamp_ms must be an int, got {timestamp_ms!r}",
            field="timestamp_ms",
        )
    layout = config.layout
    elapsed = timestamp_ms - config.epoch_ms
    if elapsed < 0:
        raise ConfigError(
            f"timestamp_ms {timestamp_ms} is before the epoch {config.epoch_ms}",
            field="timestamp_ms",
        )
    unit = elapsed // config.time_unit_ms
    max_unit = layout.max_value("time")
    if unit > max_unit:
        raise ConfigError(
            f"timestamp_ms {timestamp_ms} is beyond the last time unit "
            f"({max_unit} units after the epoch)",
            field="timestamp_ms",
        )
    return layout.pack(time=unit, node=node_id, worker=worker_id, sequence=sequence)
