"""Worker ID from a hash of the hostname (not collision-free)."""

from __future__ import annotations

import hashlib
import socket
import warnings
from typing import TYPE_CHECKING

from ..errors import InsecureWorkerIdWarning
from .base import slot_capacity, split_slot

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, SlotTarget

__all__ = ["HostnameHashProvider"]


class HostnameHashProvider:
    """Derives a slot from ``blake2b(hostname)``; emits ``InsecureWorkerIdWarning``.

    Two hosts can hash to the same slot, and then they issue duplicate IDs.
    With n hosts and N slots the collision probability is about
    ``1 - exp(-n*(n-1) / (2*N))``. With 10 bits (N = 1024) and 40 pods that is
    about 53%; even 10 hosts collide about 4% of the time. Use a lease-based
    provider when uniqueness matters.

    The lease never expires. A forked child shares the hostname, so this
    provider counts as static: the child raises ``ForkedGeneratorError``.

    Args:
        target: Which IDs the slot maps to.
        hostname: Hostname to hash; defaults to ``socket.gethostname()``.
    """

    def __init__(
        self, *, target: SlotTarget = "combined", hostname: str | None = None
    ) -> None:
        self.target = target
        self.hostname = hostname

    def __repr__(self) -> str:
        return (
            f"HostnameHashProvider(target={self.target!r}, hostname={self.hostname!r})"
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Hash the hostname into a slot and return a non-expiring lease."""
        from .base import Lease

        hostname = self.hostname if self.hostname is not None else socket.gethostname()
        warnings.warn(
            f"HostnameHashProvider({hostname!r}) does not guarantee unique IDs; "
            "hostname hashes can collide. Use a lease-based provider in production.",
            InsecureWorkerIdWarning,
            stacklevel=2,
        )
        digest = hashlib.blake2b(hostname.encode("utf-8"), digest_size=8).digest()
        slot = int.from_bytes(digest, "big") % slot_capacity(config, self.target)
        node_id, worker_id = split_slot(slot, config, self.target)
        return Lease(node_id=node_id, worker_id=worker_id)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""
