"""The ``SnowflakeIDStr`` pydantic type (extra ``[pydantic]``).

``SnowflakeIDStr`` is an ``int`` in Python that serialises to a decimal string in
JSON, so JavaScript clients do not lose precision above 2**53. It accepts an int or
a decimal string, and its JSON schema is ``string`` with ``pattern ^[0-9]+$``.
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


def _parse(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("SnowflakeIDStr must be an int or a decimal string, not bool")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("SnowflakeIDStr must not be negative")
        return value
    if isinstance(value, str):
        if value.isascii() and value.isdigit():
            return int(value)
        raise ValueError("SnowflakeIDStr string must match ^[0-9]+$")
    raise ValueError("SnowflakeIDStr must be an int or a decimal string")


SnowflakeIDStr = Annotated[
    int,
    BeforeValidator(_parse),
    PlainSerializer(str, return_type=str, when_used="json"),
    WithJsonSchema({"type": "string", "pattern": "^[0-9]+$"}),
]
"""An int in Python; a decimal string in JSON."""
