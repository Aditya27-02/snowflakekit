"""Build a SnowflakeConfig from environment variables or mappings."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .config import SnowflakeConfig

__all__ = ["from_env", "from_mapping"]


def from_env(
    prefix: str = "SNOWFLAKEKIT_",
    environ: Mapping[str, str] | None = None,
    **overrides: int | str | bool,
) -> SnowflakeConfig:
    """Build a config from ``{prefix}*`` environment variables.

    Args:
        prefix: Variable name prefix.
        environ: Variables to read; defaults to ``os.environ``.
        **overrides: Field values that win over the environment.

    Returns:
        The config.
    """
    raise NotImplementedError("S1.05")


def from_mapping(data: Mapping[str, object] | object) -> SnowflakeConfig:
    """Build a config from a mapping or an object with matching attributes.

    Args:
        data: A mapping of field names (plus ``preset``), or any object.

    Returns:
        The config.
    """
    raise NotImplementedError("S1.05")
