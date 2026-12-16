"""Per-host worker-ID slots held with ``fcntl.flock``."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, SlotTarget

__all__ = ["SlotProvider"]


class SlotProvider:
    """Claims the first free lock file ``<dir>/<namespace>-<n>.lock`` on this host.

    Args:
        directory: Lock directory; defaults to a per-user runtime directory.
        namespace: Lock file name prefix.
        target: Which IDs the slot maps to.
        max_slots: Upper bound on slots; defaults to the target's capacity.
    """

    def __init__(
        self,
        directory: str | os.PathLike[str] | None = None,
        *,
        namespace: str = "default",
        target: SlotTarget = "worker",
        max_slots: int | None = None,
    ) -> None:
        raise NotImplementedError("S2.07")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.07")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.07")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.07")
