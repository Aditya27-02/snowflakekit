"""Tests for ``build_report`` and ``LayoutReport.__str__``."""

from __future__ import annotations

import warnings
from datetime import UTC, datetime, timedelta

import pytest

from snowflakekit.core.config import DEFAULT_EPOCH_MS
from snowflakekit.core.layout import Layout
from snowflakekit.core.report import build_report
from snowflakekit.errors import SnowflakeLayoutWarning

NOW_MS = int(datetime(2026, 12, 17, tzinfo=UTC).timestamp() * 1000)
DISCORD_EPOCH = 1420070400000


def twitter_layout() -> Layout:
    return Layout.from_bits(time_bits=41, node_bits=5, worker_bits=5, sequence_bits=12)


def discord_layout() -> Layout:
    return Layout.from_bits(
        time_bits=42, node_bits=5, worker_bits=5, sequence_bits=12, signed=False
    )


def test_default_config_report() -> None:
    rep = build_report(twitter_layout(), DEFAULT_EPOCH_MS, now_ms=NOW_MS)
    assert rep.total_bits == 63
    assert rep.end_of_life.date().isoformat() == "2094-04-17"
    assert rep.end_of_life.tzinfo is not None
    assert rep.ids_per_unit == 4096
    assert rep.ids_per_second == 4_096_000
    assert rep.max_generators == 1024
    assert rep.max_node_id == 31
    assert rep.max_worker_id == 31
    assert rep.fits_int64_signed
    assert rep.int64_safe_until is None
    assert not rep.js_safe
    assert rep.js_safe_until is not None
    assert rep.remaining == rep.end_of_life - datetime(2026, 12, 17, tzinfo=UTC)
    assert rep.warnings == ("63 bits are not safe in JavaScript numbers (max 53)",)


def test_discord_int64_safe_until() -> None:
    rep = build_report(discord_layout(), DISCORD_EPOCH, now_ms=NOW_MS)
    assert not rep.fits_int64_signed
    assert rep.int64_safe_until is not None
    assert rep.int64_safe_until.date().isoformat() == "2084-09-06"
    assert any("signed 64-bit" in w for w in rep.warnings)


def test_int64_safe_until_inside_lifetime() -> None:
    layout = Layout.from_bits(
        time_bits=20, node_bits=0, worker_bits=0, sequence_bits=44, signed=False
    )
    rep = build_report(layout, 0, now_ms=0)
    # time shift 44 -> 2**63 reached at unit 2**19
    assert rep.int64_safe_until == datetime(1970, 1, 1, tzinfo=UTC) + timedelta(
        milliseconds=2**19
    )


def test_safe_until_none_when_time_never_reaches_limit() -> None:
    # 64 bits with time bits above the sign bit boundary: 2**63 >> 43 = 2**20 >= 2**20.
    layout = Layout.from_bits(
        time_bits=20,
        node_bits=0,
        worker_bits=0,
        sequence_bits=44,
        signed=False,
        order=("time", "sequence"),
    )
    assert layout.shift("time") == 44
    # Same shape with 63 bits and unsigned: never crosses 2**63.
    small = Layout.from_bits(
        time_bits=20, node_bits=0, worker_bits=0, sequence_bits=43, signed=False
    )
    assert build_report(small, 0, now_ms=0).int64_safe_until is None
    wide = Layout.from_bits(
        time_bits=10, node_bits=0, worker_bits=0, sequence_bits=60, signed=False
    )
    assert build_report(wide, 0, now_ms=0).js_safe_until is not None


def test_js_safe_53_bits() -> None:
    layout = Layout.from_bits(time_bits=41, node_bits=0, worker_bits=4, sequence_bits=8)
    assert layout.total_bits == 53
    rep = build_report(layout, DEFAULT_EPOCH_MS, now_ms=NOW_MS)
    assert rep.js_safe
    assert rep.js_safe_until is None
    assert rep.warnings == ()


def test_warn_flag_emits_warnings() -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        build_report(discord_layout(), DISCORD_EPOCH, now_ms=NOW_MS)
    assert caught == []
    with pytest.warns(SnowflakeLayoutWarning):
        build_report(discord_layout(), DISCORD_EPOCH, now_ms=NOW_MS, warn=True)


def test_short_remaining_lifetime_warning() -> None:
    rep = build_report(twitter_layout(), DEFAULT_EPOCH_MS, now_ms=NOW_MS)
    eol_ms = int(rep.end_of_life.timestamp() * 1000)
    rep2 = build_report(twitter_layout(), DEFAULT_EPOCH_MS, now_ms=eol_ms - 1000)
    assert any("less than 1 year" in w for w in rep2.warnings)


def test_end_of_life_passed_warning() -> None:
    rep = build_report(twitter_layout(), 0, now_ms=2**41 + 1000)
    assert rep.remaining < timedelta(0)
    assert any("ran out" in w for w in rep.warnings)


def test_sonyflake_ids_per_second_uses_unit() -> None:
    layout = Layout.from_bits(
        time_bits=39,
        node_bits=16,
        worker_bits=0,
        sequence_bits=8,
        order=("time", "sequence", "node"),
        time_unit_ms=10,
    )
    rep = build_report(layout, 1735689600000, now_ms=NOW_MS)
    assert rep.ids_per_unit == 256
    assert rep.ids_per_second == 25_600
    assert rep.lifetime == timedelta(milliseconds=(2**39) * 10)


def test_huge_lifetime_is_clamped() -> None:
    layout = Layout.from_bits(
        time_bits=100, node_bits=0, worker_bits=0, sequence_bits=20, signed=False
    )
    rep = build_report(layout, 0, now_ms=NOW_MS)
    assert rep.lifetime == timedelta.max
    assert rep.end_of_life.year == 9999


def test_str_contains_key_facts() -> None:
    twitter = str(build_report(twitter_layout(), DEFAULT_EPOCH_MS, now_ms=NOW_MS))
    assert "total bits" in twitter
    assert "63" in twitter
    assert "2094-04-17" in twitter
    first = twitter.splitlines()[0]
    assert first.startswith("total bits")
    starts = {line.split("  ", 1)[1].lstrip()[:1] for line in twitter.splitlines()}
    assert starts  # every row has a key column and a value column


def test_describe_delegates() -> None:
    rep = twitter_layout().describe(DEFAULT_EPOCH_MS, now_ms=NOW_MS)
    assert rep.total_bits == 63
