"""Human-readable facts about a layout: capacity, lifetime, integer-width limits."""

from __future__ import annotations

import time
import warnings as _warnings
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from ..errors import SnowflakeLayoutWarning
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
        fits_int32_signed: ``total_bits <= 31``.
        int32_safe_until: When IDs pass ``2**31 - 1``; None if they never do.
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
    fits_int32_signed: bool
    int32_safe_until: datetime | None
    fits_int64_signed: bool
    int64_safe_until: datetime | None
    js_safe: bool
    js_safe_until: datetime | None
    warnings: tuple[str, ...]

    def __str__(self) -> str:
        """Return an aligned two-column table (used by the CLI)."""
        rows: list[tuple[str, str]] = [
            ("total bits", str(self.total_bits)),
            ("segments", " | ".join(f"{seg.kind}:{seg.bits}" for seg in self.segments)),
            ("time unit", f"{self.time_unit_ms} ms"),
            ("epoch", _fmt_dt(_ms_to_dt(self.epoch_ms))),
            ("max node id", str(self.max_node_id)),
            ("max worker id", str(self.max_worker_id)),
            ("max generators", f"{self.max_generators:,}"),
            ("ids per time unit", f"{self.ids_per_unit:,}"),
            ("ids per second", f"{self.ids_per_second:,}"),
            ("lifetime", f"{self.lifetime.days / 365.2425:,.1f} years"),
            ("end of life", _fmt_dt(self.end_of_life)),
            ("remaining", f"{self.remaining.days / 365.2425:,.1f} years"),
            ("fits int32 (signed)", "yes" if self.fits_int32_signed else "no"),
            ("int32 safe until", _fmt_opt(self.int32_safe_until)),
            ("fits int64 (signed)", "yes" if self.fits_int64_signed else "no"),
            ("int64 safe until", _fmt_opt(self.int64_safe_until)),
            ("js safe (53 bits)", "yes" if self.js_safe else "no"),
            ("js safe until", _fmt_opt(self.js_safe_until)),
        ]
        rows.extend(("warning", w) for w in self.warnings)
        width = max(len(k) for k, _ in rows)
        return "\n".join(f"{k:<{width}}  {v}" for k, v in rows)


_MAX_DT = datetime.max.replace(tzinfo=UTC)
_MIN_DT = datetime.min.replace(tzinfo=UTC)
_EPOCH_DT = datetime(1970, 1, 1, tzinfo=UTC)
_YEAR = timedelta(days=365)


def _ms_to_dt(ms: int) -> datetime:
    """Convert Unix ms to an aware UTC datetime, clamped to the datetime range."""
    try:
        return _EPOCH_DT + timedelta(milliseconds=ms)
    except OverflowError:
        return _MAX_DT if ms > 0 else _MIN_DT


def _fmt_dt(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S UTC")


def _fmt_opt(value: datetime | None) -> str:
    return "never" if value is None else _fmt_dt(value)


def _safe_until(
    epoch_ms: int, unit_ms: int, time_bits: int, time_shift: int, limit_bits: int
) -> datetime | None:
    """When the smallest ID at a given time reaches ``2**limit_bits``.

    Returns None if that time lies beyond the end of life.
    """
    units = 1 << max(limit_bits - time_shift, 0)
    if units >= (1 << time_bits):
        return None
    return _ms_to_dt(epoch_ms + units * unit_ms)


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
    total = layout.total_bits
    unit = layout.time_unit_ms
    time_bits = layout.bits("time")
    max_node = layout.max_value("node")
    max_worker = layout.max_value("worker")
    ids_per_unit = layout.max_value("sequence") + 1
    if now_ms is None:
        now_ms = time.time_ns() // 1_000_000

    lifetime_ms = (1 << time_bits) * unit
    try:
        lifetime = timedelta(milliseconds=lifetime_ms)
    except OverflowError:
        lifetime = timedelta.max
    end_of_life = _ms_to_dt(epoch_ms + lifetime_ms)
    remaining = end_of_life - _ms_to_dt(now_ms)

    shift = layout.shift("time")
    fits_int32 = total <= 31
    int32_until = (
        None if fits_int32 else _safe_until(epoch_ms, unit, time_bits, shift, 31)
    )
    fits_int64 = total <= 63
    js_safe = total <= 53
    int64_until = (
        None if fits_int64 else _safe_until(epoch_ms, unit, time_bits, shift, 63)
    )
    js_until = None if js_safe else _safe_until(epoch_ms, unit, time_bits, shift, 53)

    notes: list[str] = []
    if total > 63:
        notes.append(f"{total} bits do not fit a signed 64-bit integer (BIGINT)")
    if total > 53:
        notes.append(f"{total} bits are not safe in JavaScript numbers (max 53)")
    if remaining <= timedelta(0):
        notes.append(f"time bits ran out on {end_of_life.date().isoformat()}")
    elif remaining < _YEAR:
        notes.append(
            f"less than 1 year of lifetime left (ends {end_of_life.date().isoformat()})"
        )

    if warn:
        for note in notes:
            _warnings.warn(note, SnowflakeLayoutWarning, stacklevel=2)

    return LayoutReport(
        total_bits=total,
        segments=layout.segments,
        time_unit_ms=unit,
        epoch_ms=epoch_ms,
        max_node_id=max_node,
        max_worker_id=max_worker,
        max_generators=(max_node + 1) * (max_worker + 1),
        ids_per_unit=ids_per_unit,
        ids_per_second=ids_per_unit * 1000 // unit,
        lifetime=lifetime,
        end_of_life=end_of_life,
        remaining=remaining,
        fits_int32_signed=fits_int32,
        int32_safe_until=int32_until,
        fits_int64_signed=fits_int64,
        int64_safe_until=int64_until,
        js_safe=js_safe,
        js_safe_until=js_until,
        warnings=tuple(notes),
    )
