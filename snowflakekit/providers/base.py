"""Worker-ID lease types, provider protocols, and the static providers."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol, TypeAlias, runtime_checkable

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig

__all__ = [
    "AsyncWorkerIdProvider",
    "CallableProvider",
    "Lease",
    "SlotTarget",
    "StaticProvider",
    "WorkerIdProvider",
    "WorkerIds",
    "as_provider",
    "is_async_provider",
    "slot_capacity",
    "split_slot",
]

SlotTarget = Literal["worker", "node", "combined"]


@dataclass(frozen=True, slots=True)
class Lease:
    """A (node_id, worker_id) pair held by one generator.

    Attributes:
        node_id: The leased node ID.
        worker_id: The leased worker ID.
        expires_at: ``Clock.monotonic()`` deadline; None means it never expires.
        ttl_s: Lease length in seconds (heartbeat every ``ttl_s/3``,
            fence margin ``ttl_s/5``).
        last_timestamp_ms: Largest Unix ms ever issued under this ID by
            earlier holders, or None if unknown.
        token: Provider-private data.
    """

    node_id: int
    worker_id: int
    expires_at: float | None = None
    ttl_s: float | None = None
    last_timestamp_ms: int | None = None
    token: object = None


@runtime_checkable
class WorkerIdProvider(Protocol):
    """A synchronous source of worker-ID leases."""

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease within the config's ranges."""
        ...

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease``; raises ``LeaseLostError`` if no longer the owner."""
        ...

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Give ``lease`` back; idempotent, never raises ``LeaseLostError``."""
        ...


@runtime_checkable
class AsyncWorkerIdProvider(Protocol):
    """An asynchronous source of worker-ID leases (same methods, coroutines)."""

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease within the config's ranges."""
        ...

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease``; raises ``LeaseLostError`` if no longer the owner."""
        ...

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Give ``lease`` back; idempotent, never raises ``LeaseLostError``."""
        ...


def is_async_provider(obj: object) -> bool:
    """Return True if ``obj.acquire`` is a coroutine function."""
    return inspect.iscoroutinefunction(getattr(obj, "acquire", None))


class StaticProvider:
    """A fixed, non-expiring ``(node_id, worker_id)``.

    Args:
        node_id: The node ID.
        worker_id: The worker ID.
    """

    def __init__(self, node_id: int, worker_id: int) -> None:
        self.node_id = node_id
        self.worker_id = worker_id

    def __repr__(self) -> str:
        return f"StaticProvider(node_id={self.node_id}, worker_id={self.worker_id})"

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Return the fixed, non-expiring lease."""
        return Lease(node_id=self.node_id, worker_id=self.worker_id)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""


class CallableProvider:
    """Wraps ``() -> int | (node_id, worker_id)``; called once per acquire.

    An int result is the worker ID; the node ID then comes from the config.

    Args:
        fn: The callable.
    """

    def __init__(self, fn: Callable[[], int | tuple[int, int]]) -> None:
        self.fn = fn

    def __repr__(self) -> str:
        return f"CallableProvider({self.fn!r})"

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Call the function and return a non-expiring lease."""
        result = self.fn()
        if isinstance(result, tuple):
            node_id, worker_id = result
            return Lease(node_id=node_id, worker_id=worker_id)
        return Lease(node_id=config.node_id, worker_id=result)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""


WorkerIds: TypeAlias = (
    int
    | tuple[int, int]
    | Callable[[], int | tuple[int, int]]
    | WorkerIdProvider
    | AsyncWorkerIdProvider
    | None
)


def as_provider(
    worker_ids: WorkerIds, config: SnowflakeConfig
) -> tuple[WorkerIdProvider | AsyncWorkerIdProvider, bool]:
    """Normalise the ``worker_ids`` argument of a generator.

    Args:
        worker_ids: None (use the config's IDs), a worker ID, a
            ``(node_id, worker_id)`` tuple, a callable returning either, or a
            provider.
        config: The generator's config.

    Returns:
        ``(provider, is_static)``. Static IDs are never re-acquired after
        fork: a forked child raises ``ForkedGeneratorError`` instead. Ints,
        tuples, callables, :class:`StaticProvider`, :class:`CallableProvider`,
        ``EnvProvider``, ``HostnameHashProvider``, ``K8sOrdinalProvider`` and
        ``PrivateIPProvider`` are static, because re-reading them in the
        child would return the parent's IDs. A ``CompositeProvider`` whose
        ``is_static`` is True (both parts static) is static too.

    Raises:
        TypeError: ``worker_ids`` has an unsupported type.
    """
    if worker_ids is None:
        return StaticProvider(config.node_id, config.worker_id), True
    if isinstance(worker_ids, bool):
        raise TypeError("worker_ids must not be a bool")
    if isinstance(worker_ids, int):
        return StaticProvider(config.node_id, worker_ids), True
    if isinstance(worker_ids, tuple):
        if len(worker_ids) != 2 or not all(
            isinstance(v, int) and not isinstance(v, bool) for v in worker_ids
        ):
            raise TypeError("worker_ids tuple must be (node_id, worker_id) ints")
        return StaticProvider(worker_ids[0], worker_ids[1]), True
    if isinstance(worker_ids, StaticProvider | CallableProvider):
        return worker_ids, True
    if isinstance(worker_ids, WorkerIdProvider) and (
        _is_inherited(worker_ids) or _is_static_composite(worker_ids)
    ):
        return worker_ids, True
    if isinstance(worker_ids, WorkerIdProvider | AsyncWorkerIdProvider):
        return worker_ids, False
    if callable(worker_ids):
        return CallableProvider(worker_ids), True
    raise TypeError(
        "worker_ids must be None, an int, a (node_id, worker_id) tuple, "
        f"a callable or a provider, not {type(worker_ids).__name__}"
    )


def _is_inherited(obj: object) -> bool:
    """Return True for providers whose IDs derive from process-inherited state.

    ``EnvProvider``, ``HostnameHashProvider``, ``K8sOrdinalProvider`` and
    ``PrivateIPProvider`` read the environment, the hostname or the host's IP
    address, which a forked child shares with its parent, so re-acquiring in
    the child would hand out the parent's IDs again. They count as static.
    """
    from .env import EnvProvider
    from .hostname import HostnameHashProvider
    from .ip import PrivateIPProvider
    from .k8s import K8sOrdinalProvider

    return isinstance(
        obj,
        EnvProvider | HostnameHashProvider | K8sOrdinalProvider | PrivateIPProvider,
    )


def _is_static_composite(obj: object) -> bool:
    """Return True for a ``CompositeProvider`` whose two parts are both static."""
    from .composite import CompositeProvider  # lazy: composite imports base

    return isinstance(obj, CompositeProvider) and obj.is_static


def slot_capacity(config: SnowflakeConfig, target: SlotTarget) -> int:
    """Return how many distinct slots ``target`` has under ``config``.

    Args:
        config: The generator's config.
        target: ``"worker"``, ``"node"`` or ``"combined"`` (node and worker).
    """
    if target == "worker":
        return config.max_worker_id + 1
    if target == "node":
        return config.max_node_id + 1
    if target == "combined":
        return (config.max_node_id + 1) * (config.max_worker_id + 1)
    raise ValueError(f"unknown slot target {target!r}")


def split_slot(
    slot: int, config: SnowflakeConfig, target: SlotTarget
) -> tuple[int, int]:
    """Map a slot number to ``(node_id, worker_id)``.

    Args:
        slot: Slot number in ``range(slot_capacity(config, target))``.
        config: The generator's config.
        target: ``"worker"``, ``"node"`` or ``"combined"``.
    """
    if target == "worker":
        return config.node_id, slot
    if target == "node":
        return slot, config.worker_id
    if target == "combined":
        worker_count = config.max_worker_id + 1
        return slot // worker_count, slot % worker_count
    raise ValueError(f"unknown slot target {target!r}")
