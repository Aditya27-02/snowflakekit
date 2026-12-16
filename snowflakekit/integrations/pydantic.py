"""The ``SnowflakeId`` pydantic type (extra ``[pydantic]``).

Batch 0 stub: S4.02 defines ``SnowflakeId = Annotated[int, ...]``.
"""

from __future__ import annotations

__all__: list[str] = []  # S4.02 adds "SnowflakeId"


def __getattr__(name: str) -> object:
    if name == "SnowflakeId":
        raise NotImplementedError("S4.02")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
