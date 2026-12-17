"""At-fork registry: objects that must reset themselves in a forked child.

Objects are held weakly. On POSIX, an ``os.register_at_fork`` hook runs every
live object's ``_after_fork_in_child()`` in the child right after ``fork()``.
The ``spawn`` and ``forkserver`` start methods do not inherit the parent's
objects, so nothing runs there.
"""

from __future__ import annotations

import contextlib
import os
import threading
import warnings
import weakref
from typing import Protocol

__all__ = ["ForkAware", "register"]


class ForkAware(Protocol):
    """An object with an after-fork hook."""

    def _after_fork_in_child(self) -> None: ...


_registry: weakref.WeakSet[ForkAware] = weakref.WeakSet()
_lock = threading.Lock()


def register(obj: ForkAware) -> None:
    """Call ``obj._after_fork_in_child()`` in forked children (weakly held).

    The registry does not keep ``obj`` alive. Registering the same object twice
    is a no-op.

    Args:
        obj: The object to notify after ``fork()``. It must support weak
            references.

    Raises:
        TypeError: If ``obj`` cannot be weakly referenced.
    """
    with _lock:
        _registry.add(obj)


def _run_child_hooks() -> None:
    """Run every live object's after-fork hook (called in the forked child).

    The registry lock is replaced first: another thread of the parent may have
    held it at fork time, and that thread does not exist in the child. A
    failing hook is reported as a ``RuntimeWarning`` and the rest still run.
    """
    global _lock
    _lock = threading.Lock()
    with _lock:
        objects = list(_registry)
    for obj in objects:
        try:
            obj._after_fork_in_child()
        except Exception as exc:
            # A warnings filter set to "error" must not stop the other hooks.
            with contextlib.suppress(Exception):
                warnings.warn(
                    f"snowflakekit: after-fork hook of {type(obj).__name__} "
                    f"failed: {exc!r}",
                    RuntimeWarning,
                    stacklevel=2,
                )


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_run_child_hooks)
