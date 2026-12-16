"""Django model field for Snowflake IDs (extra ``[django]``).

Example::

    from django.db import models
    from snowflakekit.integrations.django import SnowflakeField

    class Order(models.Model):
        id = SnowflakeField(primary_key=True)

The ID is filled on insert when the attribute is ``None``; an explicit value is
kept. Without ``generator=`` every field shares one lazily created default
generator built from ``SnowflakeConfig.from_env()`` (``SNOWFLAKEKIT_*``).
"""

from __future__ import annotations

import threading
from typing import Any

from ..errors import ConfigError, MissingExtraError

try:
    from django.db import models
except ImportError as exc:  # pragma: no cover - exercised with sys.modules patched
    raise MissingExtraError("django", "django") from exc

from ..core.config import SnowflakeConfig
from ..runtime.generator import SnowflakeGenerator

__all__ = ["SnowflakeField"]

_default_lock = threading.Lock()
_default_generator: SnowflakeGenerator | None = None


def _get_default_generator() -> SnowflakeGenerator:
    """Return the shared default generator, creating it on first use."""
    global _default_generator
    gen = _default_generator
    if gen is None:
        with _default_lock:
            gen = _default_generator
            if gen is None:
                gen = SnowflakeGenerator(SnowflakeConfig.from_env())
                _check_generator(gen)
                _default_generator = gen
    return gen


def _reset_default_generator() -> None:
    """Drop the shared default generator (for tests)."""
    global _default_generator
    with _default_lock:
        gen, _default_generator = _default_generator, None
    if gen is not None:
        gen.close()


def _check_generator(gen: SnowflakeGenerator) -> None:
    if gen.config.total_bits > 63:
        raise ConfigError(
            f"layout is {gen.config.total_bits} bits wide and does not fit BIGINT "
            "(a signed 64-bit column holds at most 63 bits)",
            field="layout",
        )
    if gen.is_async:
        raise TypeError(
            "SnowflakeField needs a generator with a synchronous worker-ID "
            "provider; Django calls pre_save synchronously"
        )


class SnowflakeField(models.BigIntegerField):  # type: ignore[misc]
    """A ``BigIntegerField`` that fills itself with a Snowflake ID on insert.

    Args:
        generator: The generator to use. Defaults to a shared one built from
            ``SnowflakeConfig.from_env()`` on first insert.
    """

    description = "Snowflake ID"

    def __init__(
        self, *args: Any, generator: SnowflakeGenerator | None = None, **kwargs: Any
    ) -> None:
        if generator is not None:
            _check_generator(generator)
        self._generator = generator
        super().__init__(*args, **kwargs)

    def deconstruct(self) -> tuple[str, str, list[Any], dict[str, Any]]:
        """Return field details for migrations; ``generator`` is never serialised."""
        name, path, args, kwargs = super().deconstruct()
        kwargs.pop("generator", None)
        return name, path, args, kwargs

    def _gen(self) -> SnowflakeGenerator:
        return (
            self._generator if self._generator is not None else _get_default_generator()
        )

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
