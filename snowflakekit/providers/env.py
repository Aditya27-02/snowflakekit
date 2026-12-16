"""Worker ID from environment variables."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease

__all__ = ["EnvProvider"]


class EnvProvider:
    """Reads the worker (and optionally node) ID from environment variables.

    Args:
        worker_var: Variable holding the worker ID.
        node_var: Variable holding the node ID; None uses ``config.node_id``.
        environ: Variables to read; defaults to ``os.environ``.
    """

    def __init__(
        self,
        worker_var: str = "SNOWFLAKEKIT_WORKER_ID",
        node_var: str | None = "SNOWFLAKEKIT_NODE_ID",
        *,
        environ: Mapping[str, str] | None = None,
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
