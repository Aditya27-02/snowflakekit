"""The ``SnowflakeIDStr`` pydantic type (extra ``[pydantic]``).

``SnowflakeIDStr`` is an ``int`` in Python that serialises to a decimal string in
JSON, so JavaScript clients do not lose precision above 2**53. It accepts an int or
a decimal string, and its JSON schema is ``string`` with ``pattern ^[0-9]+$``
and ``maxLength 20``. Values above ``2**64 - 1`` are rejected.
The core ``snowflakekit.SnowflakeID`` stays a plain int.

Example:
    >>> from pydantic import BaseModel
    >>> class Order(BaseModel):
    ...     id: SnowflakeIDStr
    >>> Order(id="123").model_dump_json()
    '{"id":"123"}'
"""

from __future__ import annotations

from typing import Annotated, Any

from ..errors import MissingExtraError

try:
    from pydantic import BeforeValidator, PlainSerializer, WithJsonSchema
except ImportError as exc:  # pragma: no cover - exercised only without pydantic
    raise MissingExtraError("pydantic", "pydantic") from exc

__all__ = ["SnowflakeIDStr"]


_MAX_ID = (1 << 64) - 1
_MAX_CHARS = len(str(_MAX_ID))  # 20


def _parse(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("SnowflakeIDStr must be an int or a decimal string, not bool")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("SnowflakeIDStr must not be negative")
        if value > _MAX_ID:
            raise ValueError("SnowflakeIDStr must fit in 64 bits")
        return value
    if isinstance(value, str):
        if len(value) > _MAX_CHARS:
            raise ValueError(
                f"SnowflakeIDStr string must have at most {_MAX_CHARS} digits"
            )
        if value.isascii() and value.isdigit():
            number = int(value)
            if number > _MAX_ID:
                raise ValueError("SnowflakeIDStr must fit in 64 bits")
            return number
        raise ValueError("SnowflakeIDStr string must match ^[0-9]+$")
    raise ValueError("SnowflakeIDStr must be an int or a decimal string")


SnowflakeIDStr = Annotated[
    int,
    BeforeValidator(_parse),
    PlainSerializer(str, return_type=str, when_used="json"),
    WithJsonSchema({"type": "string", "pattern": "^[0-9]+$", "maxLength": _MAX_CHARS}),
]
"""An int in Python; a decimal string in JSON."""
