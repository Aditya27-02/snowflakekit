"""Bit layouts: which segments an ID has, in which order, and how wide."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal

from .errors import ConfigError, DecodeError

if TYPE_CHECKING:
    from .report import LayoutReport

__all__ = ["SEGMENT_KINDS", "Layout", "Segment", "SegmentKind"]

SegmentKind = Literal["time", "node", "worker", "sequence"]
SEGMENT_KINDS: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")
_OPTIONAL_KINDS: Final[frozenset[SegmentKind]] = frozenset({"node", "worker"})


@dataclass(frozen=True, slots=True)
class Segment:
    """One field of an ID.

    Attributes:
        kind: Which value the segment holds.
        bits: Width of the segment in bits.
    """

    kind: SegmentKind
    bits: int


@dataclass(frozen=True, slots=True)
class Layout:
    """An ordered set of segments; the first segment is the most significant.

    Attributes:
        segments: The segments, most significant first; ``time`` comes first.
        time_unit_ms: Length of one time unit in milliseconds.
        signed: If True, the layout must fit a signed 64-bit integer (<= 63 bits).
    """

    segments: tuple[Segment, ...]
    time_unit_ms: int = 1
    signed: bool = True
    _shifts: dict[SegmentKind, int] = field(
        init=False, repr=False, compare=False, hash=False
    )
    _masks: dict[SegmentKind, int] = field(
        init=False, repr=False, compare=False, hash=False
    )
    _total_bits: int = field(init=False, repr=False, compare=False, hash=False)

    def __post_init__(self) -> None:
        """Precompute shifts and masks, then validate."""
        shifts: dict[SegmentKind, int] = {}
        masks: dict[SegmentKind, int] = {}
        offset = 0
        for segment in reversed(self.segments):
            shifts[segment.kind] = offset
            masks[segment.kind] = (1 << segment.bits) - 1 if segment.bits > 0 else 0
            offset += segment.bits
        object.__setattr__(self, "_shifts", shifts)
        object.__setattr__(self, "_masks", masks)
        object.__setattr__(self, "_total_bits", offset)
        self._validate()

    @classmethod
    def from_bits(
        cls,
        *,
        time_bits: int,
        node_bits: int,
        worker_bits: int,
        sequence_bits: int,
        order: tuple[SegmentKind, ...] = SEGMENT_KINDS,
        time_unit_ms: int = 1,
        signed: bool = True,
    ) -> Layout:
        """Build a layout from per-kind widths; 0-bit node/worker are dropped.

        Args:
            time_bits: Width of the time segment.
            node_bits: Width of the node segment (0 drops it).
            worker_bits: Width of the worker segment (0 drops it).
            sequence_bits: Width of the sequence segment.
            order: Segment order, most significant first.
            time_unit_ms: Length of one time unit in milliseconds.
            signed: Whether the layout must fit a signed 64-bit integer.

        Returns:
            The layout.
        """
        widths: dict[SegmentKind, int] = {
            "time": time_bits,
            "node": node_bits,
            "worker": worker_bits,
            "sequence": sequence_bits,
        }
        segments = tuple(
            Segment(kind, widths[kind])
            for kind in order
            if not (kind in _OPTIONAL_KINDS and widths[kind] == 0)
        )
        return cls(segments, time_unit_ms=time_unit_ms, signed=signed)

    @property
    def total_bits(self) -> int:
        """Sum of all segment widths."""
        return self._total_bits

    def bits(self, kind: SegmentKind) -> int:
        """Return the width of ``kind``, or 0 if the layout has no such segment."""
        return self._masks.get(kind, 0).bit_length()

    def shift(self, kind: SegmentKind) -> int:
        """Return the bit offset of ``kind``, or 0 if absent."""
        return self._shifts.get(kind, 0)

    def max_value(self, kind: SegmentKind) -> int:
        """Return the largest value ``kind`` can hold, or 0 if absent."""
        return self._masks.get(kind, 0)

    def pack(
        self, *, time: int, node: int = 0, worker: int = 0, sequence: int = 0
    ) -> int:
        """Pack segment values into one integer.

        Args:
            time: Time units since the epoch.
            node: Node ID.
            worker: Worker ID.
            sequence: Sequence number.

        Returns:
            The packed ID.

        Raises:
            ConfigError: A value is negative or larger than its segment allows.
        """
        masks = self._masks
        shifts = self._shifts
        values: tuple[tuple[SegmentKind, int], ...] = (
            ("time", time),
            ("node", node),
            ("worker", worker),
            ("sequence", sequence),
        )
        result = 0
        for kind, value in values:
            mask = masks.get(kind, 0)
            if value < 0 or value > mask:
                raise ConfigError(
                    f"{kind} value {value} is out of range 0..{mask}", field=kind
                )
            if value:
                result |= value << shifts[kind]
        return result

    def unpack(self, value: int) -> dict[SegmentKind, int]:
        """Split an ID into its segment values (all four kinds, 0 if absent).

        Raises:
            DecodeError: ``value`` is negative or wider than the layout.
        """
        if value < 0 or value >> self._total_bits:
            raise DecodeError(
                f"{value} does not fit a {self._total_bits}-bit unsigned layout"
            )
        masks = self._masks
        shifts = self._shifts
        return {
            kind: (value >> shifts[kind]) & masks[kind] if kind in masks else 0
            for kind in SEGMENT_KINDS
        }

    def describe(self, epoch_ms: int, *, now_ms: int | None = None) -> LayoutReport:
        """Return a report on capacity, lifetime and integer-width limits.

        Args:
            epoch_ms: Unix epoch of the ID time field, in ms.
            now_ms: Current time in Unix ms; defaults to the system clock.
        """
        from .report import build_report

        return build_report(self, epoch_ms, now_ms=now_ms)

    def _validate(self) -> None:
        """Reject invalid layouts (S1.01; no-op until then)."""
