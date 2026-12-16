"""Layout validation (S1.01): invalid layouts fail with a field-named ConfigError."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from snowflakekit import ConfigError, Layout, Segment
from snowflakekit.core.layout import SEGMENT_KINDS, SegmentKind


def seg(kind: Any, bits: Any) -> Segment:
    return Segment(kind, bits)


def make(*segments: Segment, **kwargs: Any) -> Layout:
    return Layout(tuple(segments), **kwargs)


# --------------------------------------------------------------------------- Layout()


@pytest.mark.parametrize(
    ("segments", "kwargs", "field", "match"),
    [
        ((), {}, "segments", "at least one segment"),
        (
            (seg("time", 41), seg("time", 10), seg("sequence", 12)),
            {},
            "segments",
            "duplicate",
        ),
        (
            (seg("sequence", 12), seg("time", 41)),
            {},
            "segments",
            "must come first",
        ),
        (
            (seg("node", 5), seg("time", 41), seg("sequence", 12)),
            {},
            "segments",
            "must come first",
        ),
        ((seg("time", 41), seg("node", 10)), {}, "segments", "'sequence'"),
        ((seg("node", 10), seg("sequence", 41)), {}, "segments", "'time'"),
        (
            (seg("time", 41), seg("color", 5), seg("sequence", 12)),
            {},
            "segments",
            "unknown segment kind",
        ),
        ((seg("time", 0), seg("sequence", 12)), {}, "time_bits", "at least 1 bit"),
        ((seg("time", 41), seg("sequence", 0)), {}, "sequence_bits", "at least 1"),
        (
            (seg("time", 41), seg("node", 0), seg("sequence", 12)),
            {},
            "node_bits",
            "at least 1",
        ),
        ((seg("time", 41), seg("sequence", -3)), {}, "sequence_bits", "at least 1"),
        ((seg("time", 41), seg("sequence", True)), {}, "sequence_bits", "an int"),
        ((seg("time", 41.0), seg("sequence", 12)), {}, "time_bits", "an int"),
        ((seg("time", "41"), seg("sequence", 12)), {}, "time_bits", "an int"),
        ((seg("time", 4), seg("sequence", 3)), {}, "segments", "minimum is 8"),
        ((seg("time", 52), seg("sequence", 12)), {}, "signed", "set signed=False"),
        (
            (seg("time", 100), seg("sequence", 29)),
            {"signed": False},
            "segments",
            "maximum is 128",
        ),
        (
            (seg("time", 41), seg("sequence", 12)),
            {"time_unit_ms": 0},
            "time_unit_ms",
            ">= 1",
        ),
        (
            (seg("time", 41), seg("sequence", 12)),
            {"time_unit_ms": -5},
            "time_unit_ms",
            ">= 1",
        ),
        (
            (seg("time", 41), seg("sequence", 12)),
            {"time_unit_ms": 1.5},
            "time_unit_ms",
            "an int",
        ),
        (
            (seg("time", 41), seg("sequence", 12)),
            {"time_unit_ms": True},
            "time_unit_ms",
            "an int",
        ),
        ((seg("time", 41), seg("sequence", 12)), {"signed": 1}, "signed", "a bool"),
    ],
)
def test_layout_rejects(
    segments: tuple[Segment, ...], kwargs: dict[str, Any], field: str, match: str
) -> None:
    with pytest.raises(ConfigError, match=match) as info:
        Layout(segments, **kwargs)
    assert info.value.field == field


def test_layout_rejects_non_tuple_segments() -> None:
    with pytest.raises(ConfigError) as info:
        Layout([seg("time", 41), seg("sequence", 12)])  # type: ignore[arg-type]
    assert info.value.field == "segments"


def test_layout_rejects_non_segment_items() -> None:
    with pytest.raises(ConfigError) as info:
        Layout((("time", 41), seg("sequence", 12)))  # type: ignore[arg-type]
    assert info.value.field == "segments"


def test_config_error_is_value_error() -> None:
    with pytest.raises(ValueError):
        make(seg("time", 41), seg("time", 12))


@pytest.mark.parametrize(
    ("segments", "kwargs"),
    [
        ((seg("time", 4), seg("sequence", 4)), {}),  # exactly 8 bits
        ((seg("time", 51), seg("sequence", 12)), {}),  # exactly 63, signed
        ((seg("time", 52), seg("sequence", 12)), {"signed": False}),  # 64 unsigned
        ((seg("time", 100), seg("sequence", 28)), {"signed": False}),  # exactly 128
        ((seg("time", 41), seg("sequence", 12), seg("node", 10)), {}),  # node last
        ((seg("time", 1), seg("sequence", 7)), {"time_unit_ms": 10}),
    ],
)
def test_layout_accepts_boundaries(
    segments: tuple[Segment, ...], kwargs: dict[str, Any]
) -> None:
    layout = Layout(segments, **kwargs)
    assert layout.total_bits == sum(s.bits for s in segments)


# ------------------------------------------------------------------------ from_bits


BITS = {"time_bits": 41, "node_bits": 5, "worker_bits": 5, "sequence_bits": 12}


@pytest.mark.parametrize("name", list(BITS))
def test_from_bits_rejects_negative_bits(name: str) -> None:
    with pytest.raises(ConfigError, match=">= 0") as info:
        Layout.from_bits(**{**BITS, name: -1})
    assert info.value.field == name


@pytest.mark.parametrize("name", list(BITS))
@pytest.mark.parametrize("bad", [True, False, 5.0, "5", None])
def test_from_bits_rejects_non_int_bits(name: str, bad: object) -> None:
    with pytest.raises(ConfigError, match="an int") as info:
        Layout.from_bits(**{**BITS, name: bad})  # type: ignore[arg-type]
    assert info.value.field == name


@pytest.mark.parametrize("name", ["time_bits", "sequence_bits"])
def test_from_bits_rejects_zero_time_or_sequence(name: str) -> None:
    with pytest.raises(ConfigError) as info:
        Layout.from_bits(**{**BITS, name: 0})
    assert info.value.field in (name, "segments")


@pytest.mark.parametrize(
    "order",
    [
        ("time", "node", "sequence"),  # leaves out worker (5 bits)
        ("time", "node", "worker"),  # leaves out sequence
        ("time", "node", "worker", "sequence", "node"),  # duplicate
        ("time", "node", "worker", "sequence", "color"),  # unknown
        (),
    ],
)
def test_from_bits_rejects_bad_order(order: tuple[SegmentKind, ...]) -> None:
    with pytest.raises(ConfigError) as info:
        Layout.from_bits(**BITS, order=order)
    assert info.value.field == "order"


def test_from_bits_rejects_non_sequence_order() -> None:
    with pytest.raises(ConfigError) as info:
        Layout.from_bits(**BITS, order="time")  # type: ignore[arg-type]
    assert info.value.field == "order"


def test_from_bits_zero_bit_kinds_may_be_listed_or_omitted() -> None:
    listed = Layout.from_bits(
        time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12
    )
    omitted = Layout.from_bits(
        time_bits=41,
        node_bits=0,
        worker_bits=10,
        sequence_bits=12,
        order=("time", "worker", "sequence"),
    )
    assert listed == omitted
    assert [s.kind for s in listed.segments] == ["time", "worker", "sequence"]


def test_from_bits_time_not_first_is_rejected_by_layout() -> None:
    with pytest.raises(ConfigError, match="must come first") as info:
        Layout.from_bits(**BITS, order=("node", "time", "worker", "sequence"))
    assert info.value.field == "segments"


def test_from_bits_signed_overflow() -> None:
    with pytest.raises(ConfigError) as info:
        Layout.from_bits(time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12)
    assert info.value.field == "signed"
    layout = Layout.from_bits(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )
    assert layout.total_bits == 64


def test_from_bits_bad_time_unit() -> None:
    with pytest.raises(ConfigError) as info:
        Layout.from_bits(**BITS, time_unit_ms=0)
    assert info.value.field == "time_unit_ms"


# ------------------------------------------------------------------------ properties


@st.composite
def layouts(draw: st.DrawFn) -> Layout:
    """Random valid layouts: time first, any order for the rest, 8..128 bits."""
    signed = draw(st.booleans())
    limit = 63 if signed else 128
    rest: list[SegmentKind] = ["sequence"]
    rest += [k for k in ("node", "worker") if draw(st.booleans())]
    rest = draw(st.permutations(rest))
    kinds: list[SegmentKind] = ["time", *rest]
    widths: list[int] = []
    budget = limit
    for i in range(len(kinds)):
        still_needed = len(kinds) - i - 1  # 1 bit for each later segment
        widths.append(draw(st.integers(1, min(64, budget - still_needed))))
        budget -= widths[-1]
    if sum(widths) < 8:
        widths[0] += 8 - sum(widths)
    segments = tuple(Segment(k, w) for k, w in zip(kinds, widths, strict=True))
    unit = draw(st.integers(1, 1000))
    return Layout(segments, time_unit_ms=unit, signed=signed)


@st.composite
def layout_and_values(draw: st.DrawFn) -> tuple[Layout, dict[SegmentKind, int]]:
    layout = draw(layouts())
    values = {k: draw(st.integers(0, layout.max_value(k))) for k in SEGMENT_KINDS}
    return layout, values


@given(layout_and_values())
def test_property_round_trip_and_range(
    case: tuple[Layout, dict[SegmentKind, int]],
) -> None:
    layout, values = case
    packed = layout.pack(**values)
    assert layout.unpack(packed) == values
    assert 0 <= packed < 2**layout.total_bits
    if layout.signed:
        assert packed < 2**63


@given(layouts(), st.data())
def test_property_monotonic_in_time_then_sequence(
    layout: Layout, data: st.DataObject
) -> None:
    node = data.draw(st.integers(0, layout.max_value("node")))
    worker = data.draw(st.integers(0, layout.max_value("worker")))
    tmax, smax = layout.max_value("time"), layout.max_value("sequence")
    a = (data.draw(st.integers(0, tmax)), data.draw(st.integers(0, smax)))
    b = (data.draw(st.integers(0, tmax)), data.draw(st.integers(0, smax)))
    if a == b:
        return
    lo, hi = sorted([a, b])
    p_lo = layout.pack(time=lo[0], sequence=lo[1], node=node, worker=worker)
    p_hi = layout.pack(time=hi[0], sequence=hi[1], node=node, worker=worker)
    assert p_lo < p_hi


@given(layouts())
def test_property_max_values_fill_all_bits(layout: Layout) -> None:
    packed = layout.pack(**{k: layout.max_value(k) for k in SEGMENT_KINDS})
    assert packed == 2**layout.total_bits - 1
