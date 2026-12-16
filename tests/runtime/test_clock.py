"""Tests for SystemClock, MonotonicClock and make_clock."""

from __future__ import annotations

import asyncio
import sys
import time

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


class _FakeTime:
    """A stand-in for the ``time`` module for monotonic-source selection."""

    CLOCK_BOOTTIME = 7
    CLOCK_MONOTONIC = 1

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls: list[int] = []

    def clock_gettime(self, clock_id: int) -> float:
        if self.fail:
            raise OSError("not supported")
        self.calls.append(clock_id)
        return 100.0 + clock_id

    def monotonic(self) -> float:
        return 1.0


def _select(platform: str, fake: object) -> tuple[float, str]:
    from types import ModuleType
    from typing import cast

    from snowflakekit.runtime.clock import _select_monotonic

    fn, name = _select_monotonic(platform, cast(ModuleType, fake))
    return fn(), name


def test_linux_uses_boottime() -> None:
    assert _select("linux", _FakeTime()) == (107.0, "CLOCK_BOOTTIME")


def test_darwin_uses_clock_monotonic() -> None:
    assert _select("darwin", _FakeTime()) == (101.0, "CLOCK_MONOTONIC")


def test_windows_and_others_use_time_monotonic() -> None:
    assert _select("win32", _FakeTime()) == (1.0, "monotonic")
    assert _select("freebsd14", _FakeTime()) == (1.0, "monotonic")


def test_falls_back_when_clock_read_fails() -> None:
    assert _select("linux", _FakeTime(fail=True)) == (1.0, "monotonic")


def test_falls_back_when_clock_constant_missing() -> None:
    class NoBoottime(_FakeTime):
        CLOCK_BOOTTIME = None  # type: ignore[assignment]

    assert _select("linux", NoBoottime()) == (1.0, "monotonic")


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux only")
def test_system_clock_reads_boottime_on_linux() -> None:
    import snowflakekit.runtime.clock as clock_mod

    assert clock_mod._MONOTONIC_SOURCE == "CLOCK_BOOTTIME"
    a = time.clock_gettime(time.CLOCK_BOOTTIME)
    m = SystemClock().monotonic()
    b = time.clock_gettime(time.CLOCK_BOOTTIME)
    assert a <= m <= b


def test_system_clock_monotonic_is_module_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import snowflakekit.runtime.clock as clock_mod

    monkeypatch.setattr(clock_mod, "_monotonic", lambda: 42.5)
    assert SystemClock().monotonic() == 42.5
    assert MonotonicClock().monotonic() == 42.5
