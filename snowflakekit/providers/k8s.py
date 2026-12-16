"""Worker ID from a Kubernetes StatefulSet pod ordinal."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import Lease, SlotTarget

__all__ = ["K8sOrdinalProvider"]


class K8sOrdinalProvider:
    """Uses the StatefulSet pod ordinal (plus ``offset``) as the slot.

    Args:
        target: Which IDs the slot maps to.
        offset: Added to the ordinal.
        index_var: Variable set from the ``apps.kubernetes.io/pod-index`` label.
        environ: Variables to read; defaults to ``os.environ``.
    """

    def __init__(
        self,
        *,
        target: SlotTarget = "worker",
        offset: int = 0,
        index_var: str = "POD_INDEX",
        environ: Mapping[str, str] | None = None,
    ) -> None:
        raise NotImplementedError("S2.05")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.05")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.05")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.05")
