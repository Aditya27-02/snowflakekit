"""Worker-ID leases from two providers: one for the node, one for the worker."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, WorkerIdProvider

__all__ = ["CompositeProvider"]


class CompositeProvider:
    """Takes ``node_id`` from one provider and ``worker_id`` from another.

    Args:
        node: Provider of the node ID.
        worker: Provider of the worker ID.
    """

    def __init__(self, *, node: WorkerIdProvider, worker: WorkerIdProvider) -> None:
        raise NotImplementedError("S2.09")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.09")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.09")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.09")
