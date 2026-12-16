"""SQLAlchemy column helpers for Snowflake primary keys (extra ``[sqlalchemy]``)."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sqlalchemy import Column
    from sqlalchemy.orm import MappedColumn

    from ..runtime.generator import SnowflakeGenerator

__all__ = ["snowflake_column", "snowflake_mapped_column"]


def snowflake_column(gen: SnowflakeGenerator, **kw: object) -> Column[int]:
    """Return a ``BigInteger`` primary-key ``Column`` defaulting to ``gen.next_id``.

    Args:
        gen: The generator.
        **kw: Extra ``Column`` keyword arguments.
    """
    raise NotImplementedError("S4.03")


def snowflake_mapped_column(gen: SnowflakeGenerator, **kw: object) -> MappedColumn[int]:
    """Return a ``mapped_column`` for 2.0 declarative models.

    Args:
        gen: The generator.
        **kw: Extra ``mapped_column`` keyword arguments.
    """
    raise NotImplementedError("S4.03")
