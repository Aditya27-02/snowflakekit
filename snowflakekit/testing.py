"""Test helpers: a fake clock, an in-memory lease registry, provider conformance."""

from __future__ import annotations

import asyncio
import math
import threading
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .clock import Clock
    from .config import SnowflakeConfig
    from .providers.base import (
        AsyncWorkerIdProvider,
        Lease,
        SlotTarget,
        WorkerIdProvider,
    )

__all__ = [
    "FakeClock",
    "MemoryProvider",
    "MemoryRegistry",
    "aprovider_conformance",
    "provider_conformance",
]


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


class MemoryProvider:
    """In-memory lease provider from a :class:`MemoryRegistry`; thread-safe.

    Attributes:
        fail_renew: When True, ``renew`` raises ``ProviderError``.
    """

    fail_renew: bool

    def __init__(self) -> None:
        raise NotImplementedError("S1.10")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a free slot."""
        raise NotImplementedError("S1.10")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease``."""
        raise NotImplementedError("S1.10")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Free ``lease``'s slot if still owned."""
        raise NotImplementedError("S1.10")


class MemoryRegistry:
    """Reference in-memory lease registry.

    Args:
        clock: Clock whose ``monotonic()`` drives expiry.
    """

    def __init__(self, clock: Clock) -> None:
        raise NotImplementedError("S1.10")

    def provider(
        self,
        *,
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        fail_renew: bool = False,
    ) -> MemoryProvider:
        """Return a new provider backed by this registry."""
        raise NotImplementedError("S1.10")

    def expire(self, lease: Lease) -> None:
        """Force expiry of ``lease``'s slot."""
        raise NotImplementedError("S1.10")

    def holder(self, slot: int) -> object | None:
        """Return the owner token of ``slot``, or None."""
        raise NotImplementedError("S1.10")


def provider_conformance(
    make_provider: Callable[[], WorkerIdProvider],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None],
    capacity: int,
) -> None:
    """Check a sync provider against the provider contract; raise on failure."""
    raise NotImplementedError("S1.10")


async def aprovider_conformance(
    make_provider: Callable[[], AsyncWorkerIdProvider],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]],
    capacity: int,
) -> None:
    """Check an async provider against the provider contract; raise on failure."""
    raise NotImplementedError("S1.10")
