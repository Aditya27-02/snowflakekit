"""Worker-ID leases in Redis, sync and async (extra ``[redis]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import redis
    import redis.asyncio

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock
    from .base import Lease, SlotTarget

__all__ = ["AsyncRedisProvider", "RedisProvider"]


class RedisProvider:
    """Leases worker-ID slots as Redis keys with a TTL (Lua, cluster-safe).

    Args:
        client: A ``redis.Redis`` client.
        namespace: Separates independent ID spaces.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
    """

    def __init__(
        self,
        client: redis.Redis,
        *,
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError("S3.02")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S3.02")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S3.02")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S3.02")


class AsyncRedisProvider:
    """Async :class:`RedisProvider` over ``redis.asyncio.Redis``.

    Args:
        client: A ``redis.asyncio.Redis`` client.
        namespace: Separates independent ID spaces.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
    """

    def __init__(
        self,
        client: redis.asyncio.Redis,
        *,
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError("S3.02")

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S3.02")

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S3.02")

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S3.02")
