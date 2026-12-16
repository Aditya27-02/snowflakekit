"""The Snowflake ID generator (sync and async, one lock)."""

from __future__ import annotations

from collections.abc import Callable
from types import TracebackType
from typing import TYPE_CHECKING, Self

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..core.info import SnowflakeInfo
    from ..providers.base import WorkerIds
    from .clock import Clock
    from .stats import GeneratorStats

__all__ = ["SnowflakeGenerator"]


class SnowflakeGenerator:
    """Issues unique, time-ordered integer IDs.

    Args:
        config: Layout and clock settings; defaults to ``SnowflakeConfig()``.
        worker_ids: None (use the config's IDs), a worker ID, a
            ``(node_id, worker_id)`` tuple, a callable, or a provider.
        clock: Time source; defaults to the clock named by ``config.clock``.
        on_clock_skew: Called with ``behind_ms`` when the clock moves backwards.
    """

    def __init__(
        self,
        config: SnowflakeConfig | None = None,
        *,
        worker_ids: WorkerIds = None,
        clock: Clock | None = None,
        on_clock_skew: Callable[[int], None] | None = None,
    ) -> None:
        raise NotImplementedError("S2.01")

    @property
    def config(self) -> SnowflakeConfig:
        """The generator's config."""
        raise NotImplementedError("S2.01")

    @property
    def node_id(self) -> int:
        """The node ID currently in use."""
        raise NotImplementedError("S2.01")

    @property
    def worker_id(self) -> int:
        """The worker ID currently in use."""
        raise NotImplementedError("S2.01")

    def next_id(self) -> int:
        """Return the next ID, blocking if the sequence is exhausted."""
        raise NotImplementedError("S2.01")

    async def anext_id(self) -> int:
        """Return the next ID without blocking the event loop."""
        raise NotImplementedError("S2.01")

    def next_ids(self, n: int) -> list[int]:
        """Return ``n`` strictly increasing IDs."""
        raise NotImplementedError("S2.01")

    async def anext_ids(self, n: int) -> list[int]:
        """Async :meth:`next_ids`."""
        raise NotImplementedError("S2.01")

    def parse(self, snowflake_id: int) -> SnowflakeInfo:
        """Decode an ID with this generator's config."""
        raise NotImplementedError("S2.01")

    def start(self) -> None:
        """Acquire the worker-ID lease now instead of on first use."""
        raise NotImplementedError("S2.01")

    async def astart(self) -> None:
        """Async :meth:`start`."""
        raise NotImplementedError("S2.01")

    def close(self) -> None:
        """Release the lease; idempotent. IDs after close raise RuntimeError."""
        raise NotImplementedError("S2.01")

    async def aclose(self) -> None:
        """Async :meth:`close`."""
        raise NotImplementedError("S2.01")

    def __enter__(self) -> Self:
        raise NotImplementedError("S2.01")

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        raise NotImplementedError("S2.01")

    async def __aenter__(self) -> Self:
        raise NotImplementedError("S2.01")

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        raise NotImplementedError("S2.01")

    def stats(self) -> GeneratorStats:
        """Return a snapshot of the counters."""
        raise NotImplementedError("S2.01")

    def _after_fork_in_child(self) -> None:
        """Reset the lock and mark the generator as forked."""
        raise NotImplementedError("S2.01")
