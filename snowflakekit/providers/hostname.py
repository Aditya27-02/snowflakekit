"""Worker ID from a hash of the hostname (not collision-free)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, SlotTarget

__all__ = ["HostnameHashProvider"]


class HostnameHashProvider:
    """Derives a slot from ``blake2b(hostname)``; emits ``InsecureWorkerIdWarning``.

    Args:
        target: Which IDs the slot maps to.
        hostname: Hostname to hash; defaults to ``socket.gethostname()``.
    """

    def __init__(
        self, *, target: SlotTarget = "combined", hostname: str | None = None
    ) -> None:
        raise NotImplementedError("S2.04")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.04")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.04")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.04")
