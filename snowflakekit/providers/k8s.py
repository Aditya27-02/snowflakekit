"""Worker ID from a Kubernetes StatefulSet pod ordinal."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import TYPE_CHECKING

from ..errors import ConfigError, ProviderError
from .base import Lease, slot_capacity, split_slot

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import SlotTarget

__all__ = ["K8sOrdinalProvider"]

_ORDINAL = re.compile(r"-(\d+)$")


class K8sOrdinalProvider:
    """Uses the StatefulSet pod ordinal (plus ``offset``) as the slot.

    The ordinal is looked up in this order: ``index_var`` (default
    ``POD_INDEX``), a trailing ``-<digits>`` of ``POD_NAME``, then of
    ``HOSTNAME``. The slot is ``ordinal + offset``. The lease never expires.

    Pass the pod index through the downward API::

        env:
          - name: POD_INDEX
            valueFrom:
              fieldRef:
                fieldPath: metadata.labels['apps.kubernetes.io/pod-index']

    Warning:
        Only StatefulSet pods have stable, unique ordinals. Pods of a
        Deployment have random suffixes and are not unique, so do not use this
        provider with one.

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
        self.target = target
        self.offset = offset
        self.index_var = index_var
        self._environ = environ

    def __repr__(self) -> str:
        return (
            f"K8sOrdinalProvider(target={self.target!r}, offset={self.offset}, "
            f"index_var={self.index_var!r})"
        )

    def _ordinal(self, env: Mapping[str, str]) -> int:
        raw = env.get(self.index_var)
        if raw is not None and raw.strip() != "":
            try:
                return int(raw.strip())
            except ValueError:
                raise ConfigError(
                    f"{self.index_var}={raw!r} is not an integer"
                ) from None
        for name in ("POD_NAME", "HOSTNAME"):
            match = _ORDINAL.search(env.get(name, ""))
            if match:
                return int(match.group(1))
        raise ProviderError(
            f"no pod ordinal found: {self.index_var}, POD_NAME and HOSTNAME "
            "gave none. Expose the pod index with the downward API: "
            f"env: [{{name: {self.index_var}, valueFrom: {{fieldRef: "
            "{fieldPath: \"metadata.labels['apps.kubernetes.io/pod-index']\"}}}}]. "
            "This only works for StatefulSet pods."
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Return the non-expiring lease for this pod's ordinal.

        Args:
            config: The generator's config.

        Raises:
            ProviderError: No ordinal could be found.
            ConfigError: The slot is negative or not below the capacity.
        """
        env = os.environ if self._environ is None else self._environ
        slot = self._ordinal(env) + self.offset
        capacity = slot_capacity(config, self.target)
        if not 0 <= slot < capacity:
            raise ConfigError(
                f"pod slot {slot} (ordinal + offset {self.offset}) is outside "
                f"0..{capacity - 1}: the {self.target} capacity is {capacity}"
            )
        node_id, worker_id = split_slot(slot, config, self.target)
        return Lease(node_id=node_id, worker_id=worker_id)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Return ``lease`` unchanged."""
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Do nothing."""
