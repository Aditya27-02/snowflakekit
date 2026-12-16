"""Tortoise ORM field for Snowflake primary keys (extra ``[tortoise]``).

Example:
    >>> from tortoise import Model
    >>> from snowflakekit.integrations.tortoise import SnowflakeField
    >>> class Order(Model):  # doctest: +SKIP
    ...     id = SnowflakeField(primary_key=True)

Design: the ID is produced by the field's ``default`` callable, not by a value
hook. Tortoise calls ``default()`` whenever a model is built without a value
(``create()``, ``Model(...)``, ``bulk_create([...])``), so an explicit ID is
never overwritten and ``bulk_create`` needs no extra handling. The ID exists
before the INSERT, which is why ``generated`` is forced to ``False``. The
callable is synchronous, so async-only providers are rejected at construction.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any, Final

from ..core.config import SnowflakeConfig
from ..errors import ConfigError, MissingExtraError
from ..runtime.generator import SnowflakeGenerator

try:
    from tortoise import fields
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise MissingExtraError("tortoise", "tortoise-orm") from exc

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ["SnowflakeField"]

_MAX_BITS: Final = 63

_default_lock = threading.Lock()
_default_generator: SnowflakeGenerator | None = None


def _get_default_generator() -> SnowflakeGenerator:
    """Return the shared module generator, creating it on first use."""
    global _default_generator
    gen = _default_generator
    if gen is None:
        with _default_lock:
            gen = _default_generator
            if gen is None:
                gen = SnowflakeGenerator(SnowflakeConfig.from_env())
                _check_fits(gen)
                _default_generator = gen
    return gen


def _reset_default_generator() -> None:
    """Drop the module default generator (used by tests)."""
    global _default_generator
    with _default_lock:
        gen, _default_generator = _default_generator, None
    if gen is not None:
        gen.close()


def _check_fits(gen: SnowflakeGenerator) -> None:
    bits = gen.config.layout.total_bits
    if bits > _MAX_BITS:
        raise ConfigError(
            f"layout is {bits} bits and does not fit BIGINT (max {_MAX_BITS})"
        )


class SnowflakeField(fields.BigIntField):
    """A ``BigIntField`` filled with a Snowflake ID when no value is given.

    Args:
        generator: Generator to use. Defaults to a lazily created, shared
            ``SnowflakeGenerator(SnowflakeConfig.from_env())``.
        **kwargs: Passed to ``BigIntField`` (``primary_key=True``, ``pk=True``...).

    Raises:
        ConfigError: The generator's layout is wider than 63 bits.
        TypeError: The generator uses an async-only provider.
    """

    def __init__(
        self, *args: Any, generator: SnowflakeGenerator | None = None, **kwargs: Any
    ) -> None:
        if generator is not None:
            if generator.is_async:
                raise TypeError(
                    "SnowflakeField needs a generator with a synchronous worker-ID "
                    "provider; Tortoise calls the field default synchronously"
                )
            _check_fits(generator)
        if kwargs.get("primary_key") or kwargs.get("pk") or (args and args[0]):
            kwargs["generated"] = False
        kwargs.setdefault("default", self._make_default(generator))
        super().__init__(*args, **kwargs)

    @staticmethod
    def _make_default(generator: SnowflakeGenerator | None) -> Callable[[], int]:
        def snowflake_default() -> int:
            gen = generator if generator is not None else _get_default_generator()
            return int(gen.next_id())

        return snowflake_default
