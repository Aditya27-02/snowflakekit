"""Regression benchmarks for the hot paths, run by CodSpeed in CI.

They use the ``benchmark`` fixture from ``pytest-codspeed``, so they also run
locally as plain timings::

    uv run --group bench pytest benchmarks/test_regression.py

Design notes:

* The generator uses static worker IDs, so no provider or lease code runs.
* The clock is a ``FakeClock``. When a millisecond's sequence is used up the
  generator "sleeps" on it, which only advances the fake time. The timings
  therefore never include a real wait for the next millisecond and do not
  depend on how fast the runner is relative to the wall clock.
"""

from __future__ import annotations

from typing import Any

import pytest

from snowflakekit import SnowflakeGenerator, encoding
from snowflakekit.testing import FakeClock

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
