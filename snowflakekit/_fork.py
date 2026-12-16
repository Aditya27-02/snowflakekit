"""At-fork registry: objects that must reset themselves in a forked child."""

from __future__ import annotations

from typing import Protocol

__all__ = ["ForkAware", "register"]


class ForkAware(Protocol):
    """An object with an after-fork hook."""

    def _after_fork_in_child(self) -> None: ...


def register(obj: ForkAware) -> None:
    """Call ``obj._after_fork_in_child()`` in forked children (weakly held).

    Batch 0 no-op; S2.02 implements it.
    """
