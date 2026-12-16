"""Human-readable facts about a layout: capacity, lifetime, integer-width limits."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

from .layout import Segment

if TYPE_CHECKING:
    from .layout import Layout

__all__ = ["LayoutReport", "build_report"]


@dataclass(frozen=True, slots=True)
class LayoutReport:
    """Facts about a layout with a given epoch.

    Attributes:
        total_bits: Width of the ID in bits.
        segments: The layout's segments, most significant first.
        time_unit_ms: Length of one time unit in ms.
        epoch_ms: Unix epoch of the time field, in ms.
        max_node_id: Largest node ID.
        max_worker_id: Largest worker ID.
        max_generators: ``(max_node_id + 1) * (max_worker_id + 1)``.
        ids_per_unit: IDs per time unit, per generator.
        ids_per_second: IDs per second, per generator.
        lifetime: ``2**time_bits * time_unit_ms``.
        end_of_life: When the time bits run out (UTC).
        remaining: ``end_of_life - now`` (may be negative).
        fits_int64_signed: ``total_bits <= 63``.
        int64_safe_until: When IDs pass ``2**63 - 1``; None if they never do.
        js_safe: ``total_bits <= 53``.
        js_safe_until: When IDs pass ``2**53 - 1``; None if they never do.
        warnings: Human-readable warnings.
    """

    total_bits: int
    segments: tuple[Segment, ...]
    time_unit_ms: int
    epoch_ms: int
    max_node_id: int
    max_worker_id: int
    max_generators: int
    ids_per_unit: int
    ids_per_second: int
    lifetime: timedelta
    end_of_life: datetime
    remaining: timedelta
    fits_int64_signed: bool
    int64_safe_until: datetime | None
    js_safe: bool
    js_safe_until: datetime | None
    warnings: tuple[str, ...]

    def __str__(self) -> str:
        """Return an aligned two-column table (used by the CLI)."""
        raise NotImplementedError("S1.02")


def build_report(
    layout: Layout, epoch_ms: int, *, now_ms: int | None = None, warn: bool = False
) -> LayoutReport:
    """Compute a :class:`LayoutReport`.

    Args:
        layout: The layout to describe.
        epoch_ms: Unix epoch of the time field, in ms.
        now_ms: Current time in Unix ms; defaults to the system clock.
        warn: Also emit each warning as a ``SnowflakeLayoutWarning``.

    Returns:
        The report.
    """
    raise NotImplementedError("S1.02")
