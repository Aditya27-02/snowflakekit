"""Bit layouts: which segments an ID has, in which order, and how wide."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal

from ..errors import ConfigError, DecodeError

if TYPE_CHECKING:
    from .report import LayoutReport

__all__ = ["SEGMENT_KINDS", "Layout", "Segment", "SegmentKind"]

SegmentKind = Literal["time", "node", "worker", "sequence"]
SEGMENT_KINDS: tuple[SegmentKind, ...] = ("time", "node", "worker", "sequence")
_OPTIONAL_KINDS: Final[frozenset[SegmentKind]] = frozenset({"node", "worker"})
_MIN_TOTAL_BITS: Final = 8
_MAX_TOTAL_BITS: Final = 128
_MAX_SIGNED_BITS: Final = 63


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
        """Validate, then precompute shifts and masks."""
        self._validate()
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

        Raises:
            ConfigError: A width is negative or not an int, or ``order`` is not a
                permutation of the kinds with non-zero widths.
        """
        widths: dict[SegmentKind, int] = {
            "time": time_bits,
            "node": node_bits,
            "worker": worker_bits,
            "sequence": sequence_bits,
        }
        for kind, width in widths.items():
            _check_int(width, f"{kind}_bits")
            if width < 0:
                raise ConfigError(
                    f"{kind}_bits must be >= 0, got {width}", field=f"{kind}_bits"
                )
        _check_order(order, widths)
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
        """Reject invalid layouts.

        Raises:
            ConfigError: The layout is invalid; ``.field`` names the culprit.
        """
        segments = self.segments
        if not isinstance(segments, tuple):
            raise ConfigError(
                f"segments must be a tuple, got {type(segments).__name__}",
                field="segments",
            )
        if not segments:
            raise ConfigError("a layout needs at least one segment", field="segments")
        seen: set[str] = set()
        total = 0
        for segment in segments:
            if not isinstance(segment, Segment):
                raise ConfigError(
                    f"segments must hold Segment objects, got {segment!r}",
                    field="segments",
                )
            kind = segment.kind
            if kind not in SEGMENT_KINDS:
                raise ConfigError(
                    f"unknown segment kind {kind!r}; expected one of {SEGMENT_KINDS}",
                    field="segments",
                )
            if kind in seen:
                raise ConfigError(f"duplicate {kind!r} segment", field="segments")
            seen.add(kind)
            _check_int(segment.bits, f"{kind}_bits")
            if segment.bits < 1:
                raise ConfigError(
                    f"{kind} segment must be at least 1 bit, got {segment.bits}",
                    field=f"{kind}_bits",
                )
            total += segment.bits
        for required in ("time", "sequence"):
            if required not in seen:
                raise ConfigError(
                    f"a layout needs a {required!r} segment", field="segments"
                )
        if segments[0].kind != "time":
            raise ConfigError(
                "the 'time' segment must come first (most significant)",
                field="segments",
            )
        _check_int(self.time_unit_ms, "time_unit_ms")
        if self.time_unit_ms < 1:
            raise ConfigError(
                f"time_unit_ms must be >= 1, got {self.time_unit_ms}",
                field="time_unit_ms",
            )
        if not isinstance(self.signed, bool):
            raise ConfigError(
                f"signed must be a bool, got {type(self.signed).__name__}",
                field="signed",
            )
        if total < _MIN_TOTAL_BITS:
            raise ConfigError(
                f"layout is {total} bits; the minimum is {_MIN_TOTAL_BITS}",
                field="segments",
            )
        if total > _MAX_TOTAL_BITS:
            raise ConfigError(
                f"layout is {total} bits; the maximum is {_MAX_TOTAL_BITS}",
                field="segments",
            )
        if self.signed and total > _MAX_SIGNED_BITS:
            raise ConfigError(
                f"layout is {total} bits, which does not fit a signed 64-bit "
                f"integer (max {_MAX_SIGNED_BITS}); set signed=False",
                field="signed",
            )


def _check_int(value: object, name: str) -> None:
    """Raise ``ConfigError`` unless ``value`` is an ``int`` (bools rejected)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(
            f"{name} must be an int, got {type(value).__name__}", field=name
        )


def _check_order(order: object, widths: dict[SegmentKind, int]) -> None:
    """Check that ``order`` lists each kind with non-zero width exactly once.

    Zero-width kinds may be listed or left out. Unknown kinds are rejected.
    """
    if not isinstance(order, tuple | list):
        raise ConfigError(
            f"order must be a tuple of segment kinds, got {type(order).__name__}",
            field="order",
        )
    unknown = [kind for kind in order if kind not in SEGMENT_KINDS]
    if unknown:
        raise ConfigError(
            f"order has unknown kinds {unknown}; expected kinds from {SEGMENT_KINDS}",
            field="order",
        )
    if len(set(order)) != len(order):
        raise ConfigError(f"order lists a kind twice: {tuple(order)}", field="order")
    missing = [kind for kind in SEGMENT_KINDS if widths[kind] and kind not in order]
    if missing:
        raise ConfigError(
            f"order {tuple(order)} leaves out {missing}, which have non-zero bits",
            field="order",
        )
