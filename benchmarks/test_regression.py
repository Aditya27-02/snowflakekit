"""Regression benchmarks for the hot paths, run by CodSpeed in CI.

They use the ``benchmark`` fixture from ``pytest-codspeed``, so they also run
locally as plain timings::

    uv run --group bench pytest benchmarks/test_regression.py

Design notes:

* Most generators use static worker IDs, so no provider or lease code runs.
  ``test_next_id_leased`` uses an in-memory lease provider to cover that path.
* The clock is a ``FakeClock``. When a millisecond's sequence is used up the
  generator "sleeps" on it, which only advances the fake time. The timings
  therefore never include a real wait for the next millisecond and do not
  depend on how fast the runner is relative to the wall clock.
"""

from __future__ import annotations

from typing import Any

import pytest

from snowflakekit import SnowflakeGenerator, encoding
from snowflakekit.testing import FakeClock, MemoryRegistry

pytest.importorskip("pytest_codspeed")

BATCH = 1000


@pytest.fixture
def generator() -> SnowflakeGenerator:
    """A static-ID generator on a fake clock."""
    return SnowflakeGenerator(worker_ids=(1, 2), clock=FakeClock())


def test_next_id(benchmark: Any, generator: SnowflakeGenerator) -> None:
    """One ``next_id()`` call."""
    benchmark(generator.next_id)


def test_next_ids_1000(benchmark: Any, generator: SnowflakeGenerator) -> None:
    """One ``next_ids(1000)`` batch."""
    benchmark(generator.next_ids, BATCH)


def test_parse(benchmark: Any, generator: SnowflakeGenerator) -> None:
    """Decoding one ID."""
    value = int(generator.next_id())
    benchmark(generator.parse, value)


def test_base62_encode(benchmark: Any) -> None:
    """Encoding one 64-bit value as base62."""
    value = 1_234_567_890_123_456_789
    benchmark(encoding.BASE62.encode, value)


def test_base62_decode(benchmark: Any) -> None:
    """Decoding one 64-bit value from base62."""
    benchmark(encoding.BASE62.decode, "1TCKi1nFuNh")


@pytest.mark.parametrize("name", ["base58", "base36", "base32", "hex", "decimal"])
def test_codec_round_trip(benchmark: Any, name: str) -> None:
    """Encoding then decoding one 64-bit value."""
    codec = encoding.get_codec(name)
    value = 1_234_567_890_123_456_789

    def run() -> int:
        return codec.decode(codec.encode(value))

    benchmark(run)


def test_base62_decode_strict(benchmark: Any) -> None:
    """Strict decoding of one 64-bit value."""
    text = encoding.BASE62.encode(1_234_567_890_123_456_789, "auto")

    def run() -> int:
        return encoding.BASE62.decode(text, strict=True, bits=64)

    benchmark(run)


def test_next_id_leased(benchmark: Any) -> None:
    """One ``next_id()`` call with the worker ID held on an in-memory lease."""
    clock = FakeClock()
    gen = SnowflakeGenerator(worker_ids=MemoryRegistry(clock).provider(), clock=clock)
    try:
        benchmark(gen.next_id)
    finally:
        gen.close()


def test_drf_field_validation(benchmark: Any) -> None:
    """Construct and validate a field as DRF does for a fresh serializer."""
    pytest.importorskip("rest_framework")
    from snowflakekit.integrations.drf import SnowflakeIDField

    def run() -> int:
        return SnowflakeIDField().to_internal_value("9007199254740993")

    benchmark(run)
