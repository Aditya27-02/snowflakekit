"""Process-global registry of default generators.

ORM fields are declared at import time, but a real generator (for example one
backed by a Redis lease) is only created at app startup. Fields therefore do
not hold a generator. They look one up here each time an ID is needed.

Example:
    >>> from snowflakekit import SnowflakeGenerator, new_id, set_default_generator
    >>> from snowflakekit.registry import reset_generators
    >>> with SnowflakeGenerator(worker_ids=3) as gen:
    ...     set_default_generator(gen)
    ...     assert new_id() > 0
    >>> reset_generators()

The registry is process-global on purpose. A ``ContextVar`` set in a
Starlette or FastAPI lifespan is not visible in request handlers, and test
clients run the app in another thread.

Reads are a dict lookup with no lock. Writes take a lock and replace whole
objects, so reads stay correct on free-threaded Python. After ``fork()`` the
child gets a new lock (another thread may have held the old one at fork
time); registrations stay, as a generator has its own fork hook.
"""

from __future__ import annotations

import os
import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING

from .core.config import SnowflakeConfig
from .runtime.generator import SnowflakeGenerator

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from .core.info import SnowflakeID

__all__ = [
    "get_generator",
    "id_factory",
    "new_id",
    "override_generator",
    "reset_generators",
    "set_default_generator",
]

DEFAULT_NAME = "default"

_lock = threading.Lock()
_registered: dict[str, SnowflakeGenerator] = {}
# Replaced as a whole under the lock, never mutated, so readers need no lock.
_overrides: tuple[tuple[str, SnowflakeGenerator], ...] = ()
_fallback: SnowflakeGenerator | None = None


def _after_fork_in_child() -> None:
    # Replaced, never acquired: a thread that held it does not exist here.
    global _lock
    _lock = threading.Lock()


if hasattr(os, "register_at_fork"):  # pragma: no branch - POSIX
    os.register_at_fork(after_in_child=_after_fork_in_child)


def set_default_generator(
    gen: SnowflakeGenerator, *, name: str = DEFAULT_NAME, replace: bool = False
) -> None:
    """Register ``gen`` under ``name``.

    Registering the same open generator again does nothing. A registered
    generator that is closed counts as not registered here, so an app lifespan
    can run again in the same process. :func:`get_generator` still returns a
    closed registered generator, and ``new_id()`` then raises ``RuntimeError``.

    Args:
        gen: The generator to register.
        name: Registry name. ``"default"`` is what fields use without a name.
        replace: Replace a different, still-open generator, and allow the
            switch after the environment fallback was handed out.

    Raises:
        RuntimeError: A different open generator is registered under ``name``,
            or (for ``"default"``) the environment fallback generator was
            already handed out by :func:`get_generator`. Pass ``replace=True`` to
            override.
    """
    global _fallback
    with _lock:
        current = _registered.get(name)
        if current is gen and not gen.closed:
            return
        if current is not None and not current.closed and not replace:
            raise RuntimeError(
                f"a generator is already registered under {name!r}; "
                "pass replace=True to replace it"
            )
        if name == DEFAULT_NAME and _fallback is not None and not replace:
            raise RuntimeError(
                "the fallback generator (built from the environment) was already "
                "handed out before this generator was registered, so IDs from it "
                "may carry a different worker ID. Call set_default_generator() at "
                "startup, before the first ID is generated, or pass replace=True."
            )
        _registered[name] = gen


def get_generator(name: str = DEFAULT_NAME) -> SnowflakeGenerator:
    """Return the generator registered under ``name``.

    For ``"default"`` with nothing registered, one shared fallback generator is
    built from ``SnowflakeConfig.from_env()``. From then on,
    :func:`set_default_generator` for ``"default"`` raises ``RuntimeError``.

    Raises:
        LookupError: ``name`` is not ``"default"`` and nothing is registered.
    """
    overrides = _overrides
    if overrides:
        for key, gen in reversed(overrides):
            if key == name:
                return gen
    found = _registered.get(name)
    if found is not None:
        return found
    if name != DEFAULT_NAME:
        raise LookupError(
            f"no generator registered under {name!r}; call "
            f"set_default_generator(gen, name={name!r}) at startup"
        )
    return _get_fallback()


def _get_fallback() -> SnowflakeGenerator:
    global _fallback
    fallback = _fallback
    if fallback is None:
        with _lock:
            found = _registered.get(DEFAULT_NAME)
            if found is not None:  # registered while we waited for the lock
                return found
            fallback = _fallback
            if fallback is None:  # pragma: no branch - lost race
                fallback = SnowflakeGenerator(SnowflakeConfig.from_env())
                _fallback = fallback
    return fallback


def new_id() -> SnowflakeID:
    """Return a new ID from the default generator.

    It takes no arguments, so it works as ``default=`` or ``default_factory=``.
    """
    return get_generator().next_id()


def id_factory(name: str) -> Callable[[], SnowflakeID]:
    """Return a zero-argument callable that issues IDs from generator ``name``.

    The generator is looked up on every call, not when the factory is made.
    """

    def factory() -> SnowflakeID:
        return get_generator(name).next_id()

    return factory


@contextmanager
def override_generator(
    gen: SnowflakeGenerator, *, name: str = DEFAULT_NAME
) -> Iterator[SnowflakeGenerator]:
    """Make ``get_generator(name)`` return ``gen`` inside the block (for tests).

    The override is process-global, not per task or thread. Overrides nest, and
    the previous state is restored on exit. ``gen`` is not closed.
    """
    global _overrides
    entry = (name, gen)
    with _lock:
        _overrides = (*_overrides, entry)
    try:
        yield gen
    finally:
        with _lock:
            stack = list(_overrides)
            stack.remove(entry)
            _overrides = tuple(stack)


def reset_generators() -> None:
    """Clear registrations, overrides and the fallback (for tests).

    Only the fallback generator is closed. Registered generators belong to
    the caller.
    """
    global _overrides, _fallback
    with _lock:
        _registered.clear()
        _overrides = ()
        fallback, _fallback = _fallback, None
    if fallback is not None:
        fallback.close()


def _resolve(spec: SnowflakeGenerator | str | None) -> SnowflakeGenerator:
    """Return ``spec`` itself, or look it up (``None`` means the default)."""
    if isinstance(spec, SnowflakeGenerator):
        return spec
    return get_generator(DEFAULT_NAME if spec is None else spec)
