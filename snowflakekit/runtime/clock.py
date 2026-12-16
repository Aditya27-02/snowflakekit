"""Clocks: the time source of a generator and of lease deadlines."""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from ..errors import ConfigError

if TYPE_CHECKING:
    from ..core.config import ClockKind

__all__ = ["Clock", "MonotonicClock", "SystemClock", "make_clock"]


@runtime_checkable
class Clock(Protocol):
    """What a generator and a lease manager need from a clock."""

    def now_ms(self) -> int:
        """Return the wall-clock time in Unix epoch milliseconds."""
        ...

    def monotonic(self) -> float:
        """Return monotonic seconds; used for lease deadlines only."""
        ...

    def sleep(self, seconds: float) -> None:
        """Block for ``seconds``."""
        ...

    async def asleep(self, seconds: float) -> None:
        """Wait ``seconds`` without blocking the event loop."""
        ...


class SystemClock:
    """The real clock: ``time.time_ns``, ``time.monotonic``, ``time.sleep``."""

    def now_ms(self) -> int:
        """Return the wall-clock time in Unix epoch milliseconds."""
        return time.time_ns() // 1_000_000

    def monotonic(self) -> float:
        """Return ``time.monotonic()``."""
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        """Block for ``seconds``."""
        time.sleep(seconds)

    async def asleep(self, seconds: float) -> None:
        """Wait ``seconds`` with ``asyncio.sleep``."""
        await asyncio.sleep(seconds)

    def __repr__(self) -> str:
        return "SystemClock()"


class MonotonicClock:
    """A wall clock derived from a monotonic clock; it never goes backwards.

    At construction it reads ``base.now_ms()`` and ``base.monotonic()`` once.
    Afterwards ``now_ms()`` returns ``anchor_ms + elapsed monotonic ms``, so NTP
    steps of the base wall clock have no effect.

    Caveat: the clock drifts from true wall time (the base monotonic clock is
    not disciplined by NTP), and the anchor is lost on restart, so there is no
    protection across process restarts.

    Args:
        base: The clock to anchor to; defaults to :class:`SystemClock`.
    """

    def __init__(self, *, base: Clock | None = None) -> None:
        self._base: Clock = base if base is not None else SystemClock()
        self._anchor_ms = self._base.now_ms()
        self._anchor_mono = self._base.monotonic()

    def now_ms(self) -> int:
        """Return the anchored wall time in Unix epoch milliseconds."""
        elapsed = self._base.monotonic() - self._anchor_mono
        return self._anchor_ms + int(elapsed * 1000)

    def monotonic(self) -> float:
        """Return the base clock's monotonic seconds."""
        return self._base.monotonic()

    def sleep(self, seconds: float) -> None:
        """Block for ``seconds`` on the base clock."""
        self._base.sleep(seconds)

    async def asleep(self, seconds: float) -> None:
        """Wait ``seconds`` on the base clock."""
        await self._base.asleep(seconds)

    def __repr__(self) -> str:
        return f"MonotonicClock(base={self._base!r})"


def make_clock(kind: ClockKind) -> Clock:
    """Return a new clock of the given kind.

    Args:
        kind: ``"system"`` or ``"monotonic"``.

    Raises:
        ConfigError: If ``kind`` is unknown.
    """
    if kind == "system":
        return SystemClock()
    if kind == "monotonic":
        return MonotonicClock()
    raise ConfigError(f"unknown clock kind {kind!r}; expected 'system' or 'monotonic'")
