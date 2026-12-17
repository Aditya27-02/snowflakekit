"""In-memory lease registry and provider for tests."""

from __future__ import annotations

import threading
from dataclasses import replace
from typing import TYPE_CHECKING

from ..errors import LeaseLostError, NoWorkerIdAvailableError, ProviderError
from ..providers.base import Lease, slot_capacity, split_slot

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..providers.base import SlotTarget
    from ..runtime.clock import Clock

__all__ = ["MemoryProvider", "MemoryRegistry"]


class _MemoryToken:
    """Owner token of one :class:`MemoryProvider` acquisition (compared by identity)."""

    __slots__ = ("slot", "target")

    def __init__(self, target: SlotTarget, slot: int) -> None:
        self.target: SlotTarget = target
        self.slot = slot

    def __repr__(self) -> str:
        return f"<MemoryToken target={self.target} slot={self.slot} at {id(self):#x}>"


class _Entry:
    __slots__ = ("expires_at", "owner")

    def __init__(self, owner: _MemoryToken, expires_at: float) -> None:
        self.owner = owner
        self.expires_at = expires_at


class MemoryRegistry:
    """Reference in-memory lease registry; thread-safe.

    It plays the role of a shared backend (Redis, SQL, ...): every
    :class:`MemoryProvider` made by :meth:`provider` competes for the same
    slots. Slots are kept per :data:`~snowflakekit.providers.base.SlotTarget`,
    so a ``"node"`` provider and a ``"worker"`` provider from one registry do
    not block each other. Expiry follows ``clock.monotonic()``.

    Args:
        clock: Clock whose ``monotonic()`` drives expiry (usually a
            :class:`FakeClock`).
    """

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._held: dict[tuple[SlotTarget, int], _Entry] = {}
        self._last_ts: dict[tuple[SlotTarget, int], int] = {}

    def __repr__(self) -> str:
        return f"MemoryRegistry(clock={self.clock!r})"

    def provider(
        self,
        *,
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        fail_renew: bool = False,
    ) -> MemoryProvider:
        """Return a new provider backed by this registry.

        Args:
            ttl_s: Lease length in seconds; must be positive.
            target: Which ID the slot number fills (see
                :func:`~snowflakekit.providers.base.split_slot`).
            fail_renew: Initial value of :attr:`MemoryProvider.fail_renew`.

        Raises:
            ValueError: ``ttl_s`` is not positive or ``target`` is unknown.
        """
        if not ttl_s > 0:
            raise ValueError(f"ttl_s must be > 0, got {ttl_s!r}")
        if target not in ("worker", "node", "combined"):
            raise ValueError(f"unknown slot target {target!r}")
        return MemoryProvider(self, ttl_s=ttl_s, target=target, fail_renew=fail_renew)

    def expire(self, lease: Lease) -> None:
        """Force expiry of ``lease``'s slot, as if its TTL ran out.

        The stored last timestamp is kept. Does nothing if ``lease`` no longer
        owns its slot.

        Raises:
            TypeError: ``lease`` was not issued by a :class:`MemoryProvider`.
        """
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            entry = self._held.get(key)
            if entry is not None and entry.owner is token:
                del self._held[key]

    def holder(self, slot: int, *, target: SlotTarget | None = None) -> object | None:
        """Return the owner token of ``slot``, or None if it is free or expired.

        The token is the ``Lease.token`` of the lease that holds the slot, so
        ``registry.holder(n) is lease.token`` tells whether ``lease`` owns it.

        Args:
            slot: Slot number.
            target: Slot target to look in. If None, the slot is looked up
                across targets; that is an error if more than one holds it.

        Raises:
            ValueError: ``target`` is None and the slot is held under more
                than one target.
        """
        with self._lock:
            now = self.clock.monotonic()
            owners = [
                entry.owner
                for (t, s), entry in self._held.items()
                if s == slot
                and (target is None or t == target)
                and entry.expires_at > now
            ]
        if len(owners) > 1:
            raise ValueError(f"slot {slot} is held under several targets; pass target=")
        return owners[0] if owners else None

    def last_timestamp(
        self, slot: int, *, target: SlotTarget = "combined"
    ) -> int | None:
        """Return the largest last timestamp stored for ``slot``, or None."""
        with self._lock:
            return self._last_ts.get((target, slot))

    # -- used by MemoryProvider (callers hold no lock) --

    def _acquire(
        self, config: SnowflakeConfig, target: SlotTarget, ttl_s: float
    ) -> Lease:
        capacity = slot_capacity(config, target)
        with self._lock:
            before = self.clock.monotonic()
            for slot in range(capacity):
                key = (target, slot)
                entry = self._held.get(key)
                if entry is not None and entry.expires_at > before:
                    continue
                token = _MemoryToken(target, slot)
                expires_at = before + ttl_s
                self._held[key] = _Entry(token, expires_at)
                node_id, worker_id = split_slot(slot, config, target)
                return Lease(
                    node_id=node_id,
                    worker_id=worker_id,
                    expires_at=expires_at,
                    ttl_s=ttl_s,
                    last_timestamp_ms=self._last_ts.get(key),
                    token=token,
                )
        raise NoWorkerIdAvailableError(
            f"all {capacity} {target} slots are held in this MemoryRegistry"
        )

    def _renew(self, lease: Lease, last_timestamp_ms: int, ttl_s: float) -> Lease:
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            before = self.clock.monotonic()
            entry = self._held.get(key)
            if entry is None or entry.owner is not token or entry.expires_at <= before:
                raise LeaseLostError(
                    f"{token.target} slot {token.slot} is no longer owned by this lease"
                )
            self._store_max(key, last_timestamp_ms)
            entry.expires_at = before + ttl_s
        return replace(lease, expires_at=before + ttl_s, ttl_s=ttl_s)

    def _release(self, lease: Lease, last_timestamp_ms: int) -> None:
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            self._store_max(key, last_timestamp_ms)
            entry = self._held.get(key)
            if entry is not None and entry.owner is token:
                del self._held[key]

    def _store_max(self, key: tuple[SlotTarget, int], value: int) -> None:
        stored = self._last_ts.get(key)
        if stored is None or value > stored:
            self._last_ts[key] = value


def _token_of(lease: Lease) -> _MemoryToken:
    token = lease.token
    if not isinstance(token, _MemoryToken):
        raise TypeError("lease was not issued by a MemoryProvider")
    return token


class MemoryProvider:
    """In-memory lease provider from a :class:`MemoryRegistry`; thread-safe.

    Implements :class:`~snowflakekit.providers.base.WorkerIdProvider`. Build it
    with :meth:`MemoryRegistry.provider`.

    Attributes:
        fail_renew: When True, ``renew`` raises ``ProviderError`` (simulates a
            backend outage); the registry is not touched.
        ttl_s: Lease length in seconds.
        target: Slot target.
    """

    fail_renew: bool

    def __init__(
        self,
        registry: MemoryRegistry,
        *,
        ttl_s: float,
        target: SlotTarget,
        fail_renew: bool = False,
    ) -> None:
        self.registry = registry
        self.ttl_s = ttl_s
        self.target: SlotTarget = target
        self.fail_renew = fail_renew

    def __repr__(self) -> str:
        return (
            f"MemoryProvider(ttl_s={self.ttl_s}, target={self.target!r}, "
            f"fail_renew={self.fail_renew})"
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire the lowest free slot.

        Raises:
            NoWorkerIdAvailableError: Every slot is held.
        """
        return self.registry._acquire(config, self.target, self.ttl_s)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease`` by ``ttl_s`` and store ``max(stored, last_timestamp_ms)``.

        Raises:
            ProviderError: :attr:`fail_renew` is set.
            LeaseLostError: The slot expired or has another owner.
        """
        if self.fail_renew:
            raise ProviderError("MemoryProvider renew failed (fail_renew=True)")
        return self.registry._renew(lease, last_timestamp_ms, self.ttl_s)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Store ``max(stored, last_timestamp_ms)``; free the slot if still owned.

        Idempotent; never raises ``LeaseLostError``.
        """
        self.registry._release(lease, last_timestamp_ms)


# ---------------------------------------------------------------------------
# Provider conformance suite
