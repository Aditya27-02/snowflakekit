"""Tests for SystemClock, MonotonicClock and make_clock."""

from __future__ import annotations

import asyncio

import pytest

from snowflakekit.errors import ConfigError
from snowflakekit.runtime.clock import Clock, MonotonicClock, SystemClock, make_clock
from snowflakekit.testing import FakeClock


def test_system_clock_basics() -> None:
    c = SystemClock()
    assert isinstance(c, Clock)
    assert abs(c.now_ms() - SystemClock().now_ms()) < 1000
    assert c.monotonic() <= c.monotonic()


def test_anchor_and_advance() -> None:
    fake = FakeClock(now_ms=5_000, monotonic=10.0)
    m = MonotonicClock(base=fake)
    assert m.now_ms() == 5_000
    fake.advance(1500)
    assert m.now_ms() == 6_500
    assert m.monotonic() == fake.monotonic()


def test_never_goes_backwards_when_base_wall_clock_does() -> None:
    fake = FakeClock(now_ms=10_000, monotonic=1.0)
    m = MonotonicClock(base=fake)
    fake.advance(100)
    before = m.now_ms()
    fake.set_ms(1_000)
    assert m.now_ms() >= before
    fake.advance(50)
    assert m.now_ms() == before + 50


def test_sleep_delegates_to_base() -> None:
    fake = FakeClock()
    m = MonotonicClock(base=fake)
    m.sleep(2.0)
    asyncio.run(m.asleep(1.0))
    assert fake.sleeps == [2.0, 1.0]


def test_default_base_is_system_clock() -> None:
    m = MonotonicClock()
    assert isinstance(m, Clock)
    assert abs(m.now_ms() - SystemClock().now_ms()) < 1000


def test_make_clock() -> None:
    assert isinstance(make_clock("system"), SystemClock)
    assert isinstance(make_clock("monotonic"), MonotonicClock)
    with pytest.raises(ConfigError):
        make_clock("bogus")  # type: ignore[arg-type]
