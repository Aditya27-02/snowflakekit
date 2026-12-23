"""Django REST Framework field for precision-safe JSON IDs (extra ``[drf]``)."""

from __future__ import annotations

from typing import Any, ClassVar

from ..core.config import SnowflakeConfig
from ..errors import MissingExtraError

try:
    from rest_framework import serializers
except ImportError as exc:  # pragma: no cover
    raise MissingExtraError("drf", "djangorestframework") from exc

__all__ = ["SnowflakeIDField"]

_DEFAULT_BITS = SnowflakeConfig().total_bits


class SnowflakeIDField(serializers.Field):  # type: ignore[misc]
    """Read a Snowflake ID as an int and write it as a decimal string.

    Args:
        config: Layout to validate against. Defaults to the 63-bit layout.
        **kwargs: Standard DRF field options such as ``required`` and ``allow_null``.
    """

    default_error_messages: ClassVar[dict[str, str]] = {
        "invalid": "Expected a non-negative integer or an ASCII decimal string.",
        "overflow": "ID does not fit the {bits}-bit layout.",
    }

    def __init__(self, *, config: SnowflakeConfig | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._bits = _DEFAULT_BITS if config is None else config.total_bits
        self._max_digits = len(str((1 << self._bits) - 1))

    def to_representation(self, value: int) -> str:
        """Preserve every digit when a JavaScript client decodes the JSON."""
        return str(value)

    def to_internal_value(self, data: object) -> int:
        """Validate the input without coercing floats or booleans to integers."""
        if isinstance(data, str):
            if len(data) > self._max_digits:
                self.fail("overflow", bits=self._bits)
            if not data.isascii() or not data.isdigit():
                self.fail("invalid")
            data = int(data)
        if isinstance(data, bool) or not isinstance(data, int) or data < 0:
            raise serializers.ValidationError(
                self.error_messages["invalid"], code="invalid"
            )
        if data.bit_length() > self._bits:
            self.fail("overflow", bits=self._bits)
        return data
