"""Worker ID from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import TYPE_CHECKING

from ..errors import ConfigError, ProviderError

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease

__all__ = ["EnvProvider"]


class EnvProvider:
    """Reads the worker (and optionally node) ID from environment variables.

    The lease never expires. A forked child shares the parent's environment,
    so this provider counts as static: the child raises
    ``ForkedGeneratorError`` instead of re-reading the same ID.

    Args:
        worker_var: Variable holding the worker ID.
        node_var: Variable holding the node ID; None uses ``config.node_id``.
            A missing variable also falls back to ``config.node_id``.
        environ: Variables to read; defaults to ``os.environ``.
    """

    def __init__(
        self,
        worker_var: str = "SNOWFLAKEKIT_WORKER_ID",
        node_var: str | None = "SNOWFLAKEKIT_NODE_ID",
        *,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        self.worker_var = worker_var
        self.node_var = node_var
        self._environ = environ

    def __repr__(self) -> str:
        return (
            f"EnvProvider(worker_var={self.worker_var!r}, node_var={self.node_var!r})"
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Read the IDs and return a non-expiring lease.

        Raises:
            ProviderError: The worker variable is not set.
            ConfigError: A value is not an integer or is out of range.
        """
        from .base import Lease

        env = os.environ if self._environ is None else self._environ
        raw_worker = env.get(self.worker_var)
        if raw_worker is None:
            raise ProviderError(f"environment variable {self.worker_var} is not set")
        worker_id = _parse(self.worker_var, raw_worker, config.max_worker_id)
        node_id = config.node_id
        if self.node_var is not None:
            raw_node = env.get(self.node_var)
            if raw_node is not None:
                node_id = _parse(self.node_var, raw_node, config.max_node_id)
        return Lease(node_id=node_id, worker_id=worker_id)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""


def _parse(name: str, raw: str, maximum: int) -> int:
    try:
        value = int(raw.strip())
    except ValueError:
        raise ConfigError(f"{name}={raw!r} is not an integer") from None
    if not 0 <= value <= maximum:
        raise ConfigError(f"{name}={value} out of range 0..{maximum}")
    return value
