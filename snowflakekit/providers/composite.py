"""Worker-ID leases from two providers: one for the node, one for the worker."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..errors import LeaseLostError
from .base import (
    CallableProvider,
    Lease,
    StaticProvider,
    _is_inherited,
    is_async_provider,
)

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import WorkerIdProvider

__all__ = ["CompositeProvider"]


@dataclass(frozen=True, slots=True)
class _CompositeToken:
    """Provider-private token: the node lease and the worker lease."""

    node: Lease
    worker: Lease


def _is_static(provider: object) -> bool:
    """Return True if ``provider`` counts as static for fork purposes."""
    if isinstance(provider, CompositeProvider):
        return provider.is_static
    return isinstance(provider, StaticProvider | CallableProvider) or _is_inherited(
        provider
    )


def _min(a: float | None, b: float | None) -> float | None:
    values = [v for v in (a, b) if v is not None]
    return min(values) if values else None


def _max(a: int | None, b: int | None) -> int | None:
    values = [v for v in (a, b) if v is not None]
    return max(values) if values else None


class CompositeProvider:
    """Takes ``node_id`` from one provider and ``worker_id`` from another.

    The node is acquired first, then the worker; if the worker acquire fails,
    the node lease is released. The combined lease expires with the earlier of
    the two. Only synchronous providers are supported.

    If either part is lost on renewal, the other part is released before
    ``LeaseLostError`` propagates, so a lost node lease does not strand a
    worker slot. ``lease_fenced`` forwards the parts' own hooks (for example
    ZooKeeper's suspended state).

    Args:
        node: Provider of the node ID.
        worker: Provider of the worker ID.

    Raises:
        TypeError: ``node`` or ``worker`` is an async provider.
    """

    def __init__(self, *, node: WorkerIdProvider, worker: WorkerIdProvider) -> None:
        for name, part in (("node", node), ("worker", worker)):
            if is_async_provider(part):
                raise TypeError(
                    f"CompositeProvider supports sync providers only; {name} is async"
                )
        self.node = node
        self.worker = worker

    def __repr__(self) -> str:
        return f"CompositeProvider(node={self.node!r}, worker={self.worker!r})"

    @property
    def is_static(self) -> bool:
        """True if both parts are static, so a forked child must not re-acquire.

        Ints, tuples, callables, ``EnvProvider``, ``HostnameHashProvider``,
        ``K8sOrdinalProvider`` and ``PrivateIPProvider`` are static (see
        ``as_provider``); a composite of only such parts is too, and
        ``as_provider`` treats it as static.
        """
        return _is_static(self.node) and _is_static(self.worker)

    def _combine(self, node: Lease, worker: Lease) -> Lease:
        return Lease(
            node_id=node.node_id,
            worker_id=worker.worker_id,
            expires_at=_min(node.expires_at, worker.expires_at),
            ttl_s=_min(node.ttl_s, worker.ttl_s),
            last_timestamp_ms=_max(node.last_timestamp_ms, worker.last_timestamp_ms),
            token=_CompositeToken(node, worker),
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire the node lease, then the worker lease.

        Raises:
            NoWorkerIdAvailableError: Either provider has no ID free.
        """
        node = self.node.acquire(config)
        try:
            worker = self.worker.acquire(config)
        except BaseException:
            self.node.release(node, node.last_timestamp_ms or 0)
            raise
        return self._combine(node, worker)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew both leases.

        If one part is lost, the other is released (best effort, errors
        ignored) before the error propagates. Other errors keep both parts.

        Raises:
            LeaseLostError: Either part was lost.
        """
        token = _token(lease)
        try:
            node = self.node.renew(token.node, last_timestamp_ms)
        except LeaseLostError:
            _release_quietly(self.worker, token.worker, last_timestamp_ms)
            raise
        try:
            worker = self.worker.renew(token.worker, last_timestamp_ms)
        except LeaseLostError:
            _release_quietly(self.node, node, last_timestamp_ms)
            raise
        return self._combine(node, worker)

    def lease_fenced(self, lease: Lease) -> bool:
        """Return True if either part's provider fences its half; no I/O.

        Parts without a ``lease_fenced`` hook never fence.
        """
        token = _token(lease)
        for provider, part in ((self.node, token.node), (self.worker, token.worker)):
            hook = getattr(provider, "lease_fenced", None)
            if callable(hook) and hook(part):
                return True
        return False

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release both leases, even if the first release raises.

        The first error is re-raised after both were attempted.
        """
        token = _token(lease)
        first: BaseException | None = None
        for provider, part in ((self.node, token.node), (self.worker, token.worker)):
            try:
                provider.release(part, last_timestamp_ms)
            except Exception as exc:
                if first is None:
                    first = exc
        if first is not None:
            raise first


def _release_quietly(
    provider: WorkerIdProvider, lease: Lease, last_timestamp_ms: int
) -> None:
    """Release ``lease`` and ignore errors (the composite is lost anyway)."""
    with contextlib.suppress(Exception):
        provider.release(lease, last_timestamp_ms)


def _token(lease: Lease) -> _CompositeToken:
    token = lease.token
    if not isinstance(token, _CompositeToken):
        raise TypeError("lease was not issued by a CompositeProvider")
    return token
