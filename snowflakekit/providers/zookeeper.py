"""Worker-ID leases as ZooKeeper ephemeral znodes (extra ``[zookeeper]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from kazoo.client import KazooClient

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock
    from .base import Lease, SlotTarget

__all__ = ["ZooKeeperProvider"]


class ZooKeeperProvider:
    """Leases worker-ID slots as ephemeral znodes; the session is the lease.

    Args:
        client: A started ``KazooClient``.
        root: Root znode path.
        namespace: Separates independent ID spaces.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
    """

    def __init__(
        self,
        client: KazooClient,
        *,
        root: str = "/snowflakekit",
        namespace: str = "default",
        target: SlotTarget = "combined",
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError("S3.05")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S3.05")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S3.05")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S3.05")
