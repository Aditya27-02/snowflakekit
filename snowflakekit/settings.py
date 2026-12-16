"""pydantic-settings integration (extra ``[settings]``)."""

from __future__ import annotations

from .errors import MissingExtraError

try:
    from pydantic import BaseModel
    from pydantic_settings import BaseSettings
except ImportError as exc:  # pragma: no cover - exercised with sys.modules patched
    raise MissingExtraError("settings", "pydantic-settings") from exc

__all__ = ["SnowflakeOptions", "SnowflakeSettings"]


class SnowflakeOptions(BaseModel):
    """Generator options as a pydantic model (fields and validation: S3.07)."""

    def __init__(self, **data: object) -> None:
        raise NotImplementedError("S3.07")


class SnowflakeSettings(BaseSettings, SnowflakeOptions):
    """:class:`SnowflakeOptions` read from ``SNOWFLAKEKIT_*`` env vars (S3.07)."""

    def __init__(self, **data: object) -> None:
        raise NotImplementedError("S3.07")
