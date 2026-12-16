"""Lease holders: what the generator asks for its current worker ID."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Protocol

from ..providers.base import Lease, WorkerIdProvider, WorkerIds, as_provider

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..providers.base import AsyncWorkerIdProvider
    from .clock import Clock

__all__ = ["LeaseHolder", "LeaseManager", "StaticLeaseManager", "make_lease_holder"]


class LeaseHolder(Protocol):
    """What the generator calls to get and track its lease."""

    @property
    def generation(self) -> int:
        """Incremented every time a new lease is installed."""
        ...

    def peek(self) -> Lease | None:
        """Return the lease if usable now; no I/O, no blocking."""
        ...

    def ensure(self) -> Lease:
        """Return a usable lease, acquiring or renewing as needed."""
        ...

    async def aensure(self) -> Lease:
        """Async :meth:`ensure`."""
        ...

    def note_issued(self, timestamp_ms: int) -> None:
        """Record the time of an issued ID; O(1), called under the generator lock."""
        ...

    def after_fork_in_child(self) -> None:
        """Reset state in a forked child."""
        ...

    def close(self) -> None:
        """Release the lease."""
        ...

    async def aclose(self) -> None:
        """Async :meth:`close`."""
        ...

    def stats(self) -> tuple[int, int]:
        """Return ``(acquisitions, renew_failures)``."""
        ...


class StaticLeaseManager:
    """Holds one non-expiring lease from a static provider (generation 1).

    Args:
        provider: A static provider; ``acquire`` is called once, here.
        config: The generator's config.
    """

    def __init__(self, provider: WorkerIdProvider, config: SnowflakeConfig) -> None:
        self._provider = provider
        self._lease = provider.acquire(config)
        self._last_ts = -1

    @property
    def generation(self) -> int:
        """Always 1."""
        return 1

    def peek(self) -> Lease | None:
        """Return the lease."""
        return self._lease

    def ensure(self) -> Lease:
        """Return the lease."""
        return self._lease

    async def aensure(self) -> Lease:
        """Return the lease."""
        return self._lease

    def note_issued(self, timestamp_ms: int) -> None:
        """Remember the largest issued timestamp."""
        if timestamp_ms > self._last_ts:
            self._last_ts = timestamp_ms

    def after_fork_in_child(self) -> None:
        """Do nothing; the generator refuses static IDs after fork."""

    def close(self) -> None:
        """Do nothing."""

    async def aclose(self) -> None:
        """Do nothing."""

    def stats(self) -> tuple[int, int]:
        """Return ``(1, 0)``."""
        return 1, 0


class LeaseManager:
    """Heartbeat and self-fencing lease engine for expiring providers.

    Args:
        provider: The worker-ID provider.
        config: The generator's config.
        clock: Clock for deadlines and heartbeat timing.
        heartbeat: Start a background heartbeat after the first acquire.
        on_renew_failure: Called with the error of each failed renewal.
    """

    def __init__(
        self,
        provider: WorkerIdProvider | AsyncWorkerIdProvider,
        config: SnowflakeConfig,
        clock: Clock,
        *,
        heartbeat: bool = True,
        on_renew_failure: Callable[[BaseException], None] | None = None,
    ) -> None:
        raise NotImplementedError("S2.03")

    @property
    def generation(self) -> int:
        """Incremented every time a new lease is installed."""
        raise NotImplementedError("S2.03")

    def peek(self) -> Lease | None:
        """Return the lease if outside the fence margin; no I/O."""
        raise NotImplementedError("S2.03")

    def ensure(self) -> Lease:
        """Return a usable lease, acquiring or renewing as needed."""
        raise NotImplementedError("S2.03")

    async def aensure(self) -> Lease:
        """Async :meth:`ensure`."""
        raise NotImplementedError("S2.03")

    def note_issued(self, timestamp_ms: int) -> None:
        """Record the time of an issued ID."""
        raise NotImplementedError("S2.03")

    def tick(self) -> None:
        """Run one heartbeat step (sync provider)."""
        raise NotImplementedError("S2.03")

    async def atick(self) -> None:
        """Run one heartbeat step (async provider)."""
        raise NotImplementedError("S2.03")

    def after_fork_in_child(self) -> None:
        """Drop the lease without releasing it and reset locks."""
        raise NotImplementedError("S2.03")

    def close(self) -> None:
        """Stop the heartbeat and release the lease; idempotent."""
        raise NotImplementedError("S2.03")

    async def aclose(self) -> None:
        """Async :meth:`close`."""
        raise NotImplementedError("S2.03")

    def stats(self) -> tuple[int, int]:
        """Return ``(acquisitions, renew_failures)``."""
        raise NotImplementedError("S2.03")


def make_lease_holder(
    worker_ids: WorkerIds, config: SnowflakeConfig, clock: Clock
) -> tuple[LeaseHolder, bool]:
    """Build the lease holder for a generator's ``worker_ids`` argument.

    Returns:
        ``(holder, is_static)``: a :class:`StaticLeaseManager` for static IDs,
        else a :class:`LeaseManager`.
    """
    provider, is_static = as_provider(worker_ids, config)
    if is_static:
        if not isinstance(provider, WorkerIdProvider):  # pragma: no cover
            raise TypeError("static worker IDs need a synchronous provider")
        return StaticLeaseManager(provider, config), True
    return LeaseManager(provider, config, clock), False
