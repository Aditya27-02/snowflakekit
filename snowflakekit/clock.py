"""Clocks: the time source of a generator and of lease deadlines."""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from .config import ClockKind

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

    Args:
        base: The clock to anchor to; defaults to :class:`SystemClock`.
    """

    def __init__(self, *, base: Clock | None = None) -> None:
        raise NotImplementedError("S1.09")

    def now_ms(self) -> int:
        """Return the anchored wall time in Unix epoch milliseconds."""
        raise NotImplementedError("S1.09")

    def monotonic(self) -> float:
        """Return the base clock's monotonic seconds."""
        raise NotImplementedError("S1.09")

    def sleep(self, seconds: float) -> None:
        """Block for ``seconds`` on the base clock."""
        raise NotImplementedError("S1.09")

    async def asleep(self, seconds: float) -> None:
        """Wait ``seconds`` on the base clock."""
        raise NotImplementedError("S1.09")


def make_clock(kind: ClockKind) -> Clock:
    """Return a new clock of the given kind.

    Args:
        kind: ``"system"`` or ``"monotonic"``.
    """
    if kind == "system":
        return SystemClock()
    raise NotImplementedError("S1.09")
