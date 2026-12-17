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
before the INSERT, which is why ``generated`` is forced to ``False``.

The field never holds a registry generator. The default callable looks it up
on every ID, so a model can be declared at import time and the real generator
registered later, at app startup (see :mod:`snowflakekit.registry`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from ..errors import ConfigError, MissingExtraError
from ..registry import _resolve
from ..runtime.generator import SnowflakeGenerator

try:
    from tortoise import fields
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise MissingExtraError("tortoise", "tortoise-orm") from exc

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ["SnowflakeField"]

_MAX_BITS: Final = 63


def _check_fits(gen: SnowflakeGenerator) -> None:
    bits = gen.config.layout.total_bits
    if bits > _MAX_BITS:
        raise ConfigError(
            f"layout is {bits} bits and does not fit BIGINT (max {_MAX_BITS})"
        )


class SnowflakeField(fields.BigIntField):
    """A ``BigIntField`` filled with a Snowflake ID when no value is given.

    Args:
        generator: A generator object (used directly), a registry name, or
            ``None`` for the registry default. A name or ``None`` is looked up
            on every ID.
        **kwargs: Passed to ``BigIntField`` (``primary_key=True``, ``pk=True``...).

    Raises:
        ConfigError: The generator's layout is wider than 63 bits.
    """

    def __init__(
        self,
        *args: Any,
        generator: SnowflakeGenerator | str | None = None,
        **kwargs: Any,
    ) -> None:
        if isinstance(generator, SnowflakeGenerator):
            _check_fits(generator)
        if kwargs.get("primary_key") or kwargs.get("pk") or (args and args[0]):
            kwargs["generated"] = False
        kwargs.setdefault("default", self._make_default(generator))
        super().__init__(*args, **kwargs)

    @staticmethod
    def _make_default(generator: SnowflakeGenerator | str | None) -> Callable[[], int]:
        checked: SnowflakeGenerator | None = None

        def snowflake_default() -> int:
            nonlocal checked
            gen = _resolve(generator)
            if gen is not checked:
                _check_fits(gen)
                checked = gen
            return int(gen.next_id())

        return snowflake_default
