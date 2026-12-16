"""Worker-ID leases as etcd keys bound to an etcd lease (extra ``[etcd]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from etcd3gw.client import Etcd3Client

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock
    from .base import Lease, SlotTarget

__all__ = ["EtcdProvider"]


class EtcdProvider:
    """Leases worker-ID slots as etcd keys attached to an etcd lease.

    Args:
        client: An ``etcd3gw`` client.
        prefix: Key prefix.
        namespace: Separates independent ID spaces.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
    """

    def __init__(
        self,
        client: Etcd3Client,
        *,
        prefix: str = "/snowflakekit",
        namespace: str = "default",
        ttl_s: float = 30,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError("S3.06")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S3.06")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S3.06")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S3.06")
