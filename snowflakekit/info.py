"""Decoded IDs: parse an ID into its fields, or compose one from fields."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field

from .config import SnowflakeConfig

__all__ = ["SnowflakeInfo", "compose", "parse", "parse_with"]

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

    id: int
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
        raise NotImplementedError("S1.07")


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
        id=snowflake_id,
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
) -> SnowflakeInfo:
    """Decode an ID; exactly one of ``preset`` or ``config`` is required.

    Args:
        value: The ID as an int or a decimal string.
        preset: Name of a preset layout.
        config: An explicit config.

    Returns:
        The decoded fields.
    """
    raise NotImplementedError("S1.07")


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
    """
    raise NotImplementedError("S1.07")
