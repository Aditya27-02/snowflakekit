"""Django model field for Snowflake IDs (extra ``[django]``).

Example::

    from django.db import models
    from snowflakekit.integrations.django import SnowflakeField

    class Order(models.Model):
        id = SnowflakeField(primary_key=True)

The ID is filled on insert when the attribute is ``None``; an explicit value is
kept. The generator is looked up in :mod:`snowflakekit.registry` on every insert, so
register it in ``AppConfig.ready()`` with ``set_default_generator``. ``generator=``
takes a generator object, a registry name, or ``None`` for the default.
"""

from __future__ import annotations

from typing import Any

from ..errors import ConfigError, MissingExtraError

try:
    from django.db import models
except ImportError as exc:  # pragma: no cover - exercised with sys.modules patched
    raise MissingExtraError("django", "django") from exc

from ..registry import _resolve
from ..runtime.generator import SnowflakeGenerator

__all__ = ["SnowflakeField"]


def _check_generator(gen: SnowflakeGenerator) -> None:
    if gen.config.total_bits > 63:
        raise ConfigError(
            f"layout is {gen.config.total_bits} bits wide and does not fit BIGINT "
            "(a signed 64-bit column holds at most 63 bits)",
            field="layout",
        )


class SnowflakeField(models.BigIntegerField):  # type: ignore[misc]
    """A ``BigIntegerField`` that fills itself with a Snowflake ID on insert.

    Args:
        generator: A generator object (used directly), a registry name, or
            ``None`` for the registry default. Looked up on every insert.
    """

    description = "Snowflake ID"

    def __init__(
        self,
        *args: Any,
        generator: SnowflakeGenerator | str | None = None,
        **kwargs: Any,
    ) -> None:
        if isinstance(generator, SnowflakeGenerator):
            _check_generator(generator)
        self._generator = generator
        self._checked: SnowflakeGenerator | None = None
        super().__init__(*args, **kwargs)

    def deconstruct(self) -> tuple[str, str, list[Any], dict[str, Any]]:
        """Return field details for migrations; ``generator`` is never serialised.

        This holds for a generator object and for a registry name alike.
        """
        name, path, args, kwargs = super().deconstruct()
        kwargs.pop("generator", None)
        return name, path, args, kwargs

    def _gen(self) -> SnowflakeGenerator:
        gen = _resolve(self._generator)
        if gen is not self._checked:
            _check_generator(gen)
            self._checked = gen
        return gen

    def get_pk_value_on_save(self, instance: models.Model) -> Any:
        """Generate the ID before insert when this field is the primary key.

        Django calls this for a ``None`` pk in ``save()`` and ``bulk_create()``;
        filling it here lets ``bulk_create`` see the pk as set.
        """
        value = getattr(instance, self.attname)
        return int(self._gen().next_id()) if value is None else value

    def pre_save(self, model_instance: models.Model, add: bool) -> Any:
        """Set the attribute to a new ID on insert when it is ``None``."""
        value = getattr(model_instance, self.attname)
        if add and value is None:
            value = int(self._gen().next_id())
            setattr(model_instance, self.attname, value)
        return value
