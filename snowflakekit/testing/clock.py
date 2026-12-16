"""A manual clock for tests."""

from __future__ import annotations

import asyncio
import math
import threading

__all__ = ["FakeClock"]


class FakeClock:
    """A manual, thread-safe clock for tests; sleeping advances it.

    Args:
        now_ms: Initial wall-clock time in Unix ms (default 2026-01-01 UTC).
        monotonic: Initial monotonic time in seconds.

    Attributes:
        sleeps: Every ``sleep``/``asleep`` duration, in seconds, in call order.
    """

    def __init__(
        self, now_ms: int = 1_767_225_600_000, monotonic: float = 1000.0
    ) -> None:
        self._lock = threading.Lock()
        self._wall_ms: float = now_ms
        self._mono: float = monotonic
        self.sleeps: list[float] = []

    def __repr__(self) -> str:
        return f"FakeClock(now_ms={self.now_ms()}, monotonic={self.monotonic()})"

    def now_ms(self) -> int:
        """Return the wall-clock time in Unix ms (floored)."""
        with self._lock:
            return math.floor(self._wall_ms)

    def monotonic(self) -> float:
        """Return the monotonic time in seconds."""
        with self._lock:
            return self._mono

    def set_ms(self, value: int) -> None:
        """Set the wall clock (it may go backwards); monotonic is unchanged."""
        with self._lock:
            self._wall_ms = value

    def advance(self, ms: float) -> None:
        """Move the wall and monotonic clocks forward by ``ms``.

        Raises:
            ValueError: ``ms`` is negative.
        """
        if ms < 0:
            raise ValueError("advance() needs ms >= 0; use set_ms() to go back")
        with self._lock:
            self._wall_ms += ms
            self._mono += ms / 1000

    def sleep(self, seconds: float) -> None:
        """Record ``seconds`` in :attr:`sleeps` and advance by it.

        Raises:
            ValueError: ``seconds`` is negative.
        """
        if seconds < 0:
            raise ValueError("sleep length must be non-negative")
        with self._lock:
            self.sleeps.append(seconds)
            self._wall_ms += seconds * 1000
            self._mono += seconds

    async def asleep(self, seconds: float) -> None:
        """Like :meth:`sleep`, then yield to the event loop once."""
        self.sleep(seconds)
        await asyncio.sleep(0)
