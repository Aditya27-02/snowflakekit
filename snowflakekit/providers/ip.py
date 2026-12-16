"""Worker ID from the low bits of the private IPv4 address."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, SlotTarget

__all__ = ["PrivateIPProvider"]


class PrivateIPProvider:
    """Uses ``int(ip) & (capacity - 1)`` of the private IPv4 address as the slot.

    Args:
        target: Which IDs the slot maps to.
        ip: Address to use; discovered if None.
    """

    def __init__(self, *, target: SlotTarget = "node", ip: str | None = None) -> None:
        raise NotImplementedError("S2.06")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.06")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.06")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.06")
