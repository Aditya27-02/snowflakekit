"""Clocks: the time source of a generator and of lease deadlines."""

from __future__ import annotations

import asyncio
import functools
import sys
import time
from collections.abc import Callable
from types import ModuleType
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from ..errors import ConfigError

if TYPE_CHECKING:
    from ..core.config import ClockKind

__all__ = ["Clock", "MonotonicClock", "SystemClock", "make_clock", "sub_ms_reader"]


@runtime_checkable
class Clock(Protocol):
    """What a generator and a lease manager need from a clock.

    A clock may also define ``now_ns() -> int``: the same wall clock as
    ``now_ms()`` in Unix epoch nanoseconds. When the sequence of a time unit
    is used up, the generator then sleeps only until the next unit starts
    instead of a whole unit. It is optional (not a protocol member, so
    existing clocks still match) and only used when the class that defines
    ``now_ms`` also defines ``now_ns`` (see :func:`sub_ms_reader`); without
    it the generator sleeps from the last whole millisecond. A wrong
    sub-millisecond reading only makes the wait too short or too long; the
    generator re-checks the clock after every wait.
    """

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


# Lease deadlines and the self-fence are measured on ``Clock.monotonic()``,
# while the backend expires a lease on its own clock, which keeps running
# while this host is suspended. A monotonic clock that stops during suspend
# lets a process wake up past its TTL still believing it holds the slot that
# the backend already gave to another process: duplicate IDs. So the system
# clock needs a monotonic source that counts time spent suspended:
#
# - Linux: ``time.monotonic()`` is ``CLOCK_MONOTONIC``, which stops during
#   suspend. ``CLOCK_BOOTTIME`` is the same clock plus suspended time.
# - macOS: ``time.monotonic()`` is ``mach_absolute_time()``, which stops
#   during sleep. Darwin's ``clock_gettime(CLOCK_MONOTONIC)`` is based on
#   ``mach_continuous_time()`` and keeps counting while asleep (the clock
#   that stops is ``CLOCK_UPTIME_RAW``).
# - Windows: ``time.monotonic()`` (``QueryPerformanceCounter``) keeps
#   counting through sleep and hibernation; it is used as is.
# - Anything else: ``time.monotonic()``.
#
# A candidate clock is read once while selecting; if the read fails (an old
# kernel, a sandbox), the next candidate is used. The choice is made once at
# import.


def _select_monotonic(
    platform: str = sys.platform, clock: ModuleType = time
) -> tuple[Callable[[], float], str]:
    """Pick the monotonic source that keeps counting while the host sleeps.

    Args:
        platform: A ``sys.platform`` value.
        clock: The ``time`` module (replaceable in tests).

    Returns:
        The function to call and a short name of the clock it reads.
    """
    candidates: list[str] = []
    if platform.startswith("linux"):
        candidates.append("CLOCK_BOOTTIME")
    elif platform == "darwin":
        candidates.append("CLOCK_MONOTONIC")
    gettime = getattr(clock, "clock_gettime", None)
    for name in candidates:
        clock_id = getattr(clock, name, None)
        if gettime is None or clock_id is None:
            continue
        fn: Callable[[], float] = functools.partial(gettime, clock_id)
        try:
            fn()
        except OSError:
            continue
        return fn, name
    fallback: Callable[[], float] = clock.monotonic
    return fallback, "monotonic"


_monotonic, _MONOTONIC_SOURCE = _select_monotonic()


class SystemClock:
    """The real clock: ``time.time_ns``, ``time.sleep``, and a monotonic clock.

    ``monotonic()`` counts time the host spent suspended: ``CLOCK_BOOTTIME``
    on Linux, ``CLOCK_MONOTONIC`` on macOS, ``time.monotonic()`` elsewhere.
    """

    def now_ms(self) -> int:
        """Return the wall-clock time in Unix epoch milliseconds."""
        return time.time_ns() // 1_000_000

    def now_ns(self) -> int:
        """Return the wall-clock time in Unix epoch nanoseconds."""
        return time.time_ns()

    def monotonic(self) -> float:
        """Return monotonic seconds that include time spent suspended."""
        return _monotonic()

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

    def now_ns(self) -> int:
        """Return the anchored wall time in Unix epoch nanoseconds."""
        elapsed = self._base.monotonic() - self._anchor_mono
        return self._anchor_ms * 1_000_000 + int(elapsed * 1_000_000_000)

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


def sub_ms_reader(clock: Clock) -> Callable[[], int] | None:
    """Return ``clock.now_ns`` if it reads the same clock as ``clock.now_ms``.

    That is assumed only when both methods resolve to the same class in
    ``type(clock).__mro__`` and neither is replaced on the instance. A
    subclass that overrides only one of them (an offset or frozen test
    clock, say) gets None, so ``now_ns`` cannot disagree with the time the
    IDs are stamped with.

    Returns:
        The bound ``now_ns`` method, or None.
    """
    attrs = getattr(clock, "__dict__", {})
    if "now_ms" in attrs or "now_ns" in attrs:
        return None
    owners: dict[str, type] = {}
    for klass in type(clock).__mro__:
        for name in ("now_ms", "now_ns"):
            if name not in owners and name in vars(klass):
                owners[name] = klass
    if "now_ns" not in owners or owners.get("now_ms") is not owners["now_ns"]:
        return None
    reader: Callable[[], int] = clock.now_ns  # type: ignore[attr-defined]
    return reader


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
