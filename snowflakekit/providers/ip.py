"""Worker ID from the low bits of the private IPv4 address."""

from __future__ import annotations

import ipaddress
import socket
from typing import TYPE_CHECKING

from ..errors import ConfigError, ProviderError
from .base import Lease, slot_capacity, split_slot

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import SlotTarget

__all__ = ["PrivateIPProvider"]


def _is_usable(addr: str) -> ipaddress.IPv4Address | None:
    try:
        ip = ipaddress.IPv4Address(addr)
    except ValueError:
        return None
    return ip if ip.is_private and not ip.is_loopback else None


def _discover() -> ipaddress.IPv4Address | None:
    """Find a private, non-loopback IPv4 address of this host."""
    candidates: list[str] = []
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("10.255.255.255", 1))  # UDP connect: no packet is sent
            candidates.append(sock.getsockname()[0])
    except OSError:
        pass
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)
        candidates.extend(str(info[4][0]) for info in infos)
    except OSError:
        pass
    for addr in candidates:
        found = _is_usable(addr)
        if found is not None:
            return found
    return None


class PrivateIPProvider:
    """Uses ``int(ip) & (capacity - 1)`` of the private IPv4 address as the slot.

    The address is discovered with a UDP ``connect()`` to ``10.255.255.255:1``
    (no packet is sent) and then ``getaddrinfo(gethostname())``; the first
    IPv4 address that is private and not loopback wins.

    **Uniqueness:** the slot is the low bits of the address, so IDs are unique
    only inside one network block: for 8 bits, hosts in the same /24; for 16
    bits, hosts in the same /16. Hosts in different blocks can collide.
    Leases never expire, and the slot is not re-acquired after fork.

    Args:
        target: Which IDs the slot maps to.
        ip: Address to use; discovered if None.

    Raises:
        ConfigError: ``ip`` is not a valid IPv4 address.
    """

    def __init__(self, *, target: SlotTarget = "node", ip: str | None = None) -> None:
        self.target = target
        self._ip: ipaddress.IPv4Address | None = None
        if ip is not None:
            try:
                self._ip = ipaddress.IPv4Address(ip)
            except ValueError as exc:
                raise ConfigError(f"invalid IPv4 address {ip!r}", field="ip") from exc

    def __repr__(self) -> str:
        ip = str(self._ip) if self._ip else None
        return f"PrivateIPProvider(target={self.target!r}, ip={ip!r})"

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Return a non-expiring lease derived from the IP address.

        Raises:
            ProviderError: No private IPv4 address was found.
        """
        ip = self._ip or _discover()
        if ip is None:
            raise ProviderError(
                "PrivateIPProvider found no private, non-loopback IPv4 address; "
                "pass ip= explicitly"
            )
        capacity = slot_capacity(config, self.target)
        slot = int(ip) & (capacity - 1)
        node_id, worker_id = split_slot(slot, config, self.target)
        return Lease(node_id=node_id, worker_id=worker_id)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""
