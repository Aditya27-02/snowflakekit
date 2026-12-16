"""SQLAlchemy column helpers for Snowflake primary keys (extra ``[sqlalchemy]``).

Example:
    >>> from snowflakekit import SnowflakeGenerator
    >>> gen = SnowflakeGenerator()
    >>> class Order(Base):  # doctest: +SKIP
    ...     __tablename__ = "orders"
    ...     id = snowflake_mapped_column(gen)
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..errors import ConfigError, MissingExtraError

try:
    from sqlalchemy import BigInteger, Column
    from sqlalchemy.orm import MappedColumn, mapped_column
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise MissingExtraError("sqlalchemy", "sqlalchemy") from exc

if TYPE_CHECKING:
    from ..runtime.generator import SnowflakeGenerator

__all__ = ["snowflake_column", "snowflake_mapped_column"]


def _check_fits(gen: SnowflakeGenerator) -> None:
    if gen.config.total_bits > 63:
        raise ConfigError(
            f"layout of {gen.config.total_bits} bits does not fit BIGINT; "
            "use Numeric(20)"
        )


def _options(gen: SnowflakeGenerator, kw: dict[str, Any]) -> dict[str, Any]:
    _check_fits(gen)
    opts: dict[str, Any] = {"primary_key": True, "default": gen.next_id}
    opts.update(kw)
    return opts


def snowflake_column(gen: SnowflakeGenerator, **kw: Any) -> Column[int]:
    """Return a ``BigInteger`` primary-key ``Column`` defaulting to ``gen.next_id``.

    Args:
        gen: The generator.
        **kw: Extra ``Column`` keyword arguments; they override the defaults.

    Raises:
        ConfigError: The layout is wider than 63 bits and does not fit BIGINT.
    """
    opts = _options(gen, kw)
    # SQLite only autoincrements INTEGER keys; an explicit default is used instead.
    opts.setdefault("autoincrement", False)
    return Column(BigInteger, **opts)


def snowflake_mapped_column(gen: SnowflakeGenerator, **kw: Any) -> MappedColumn[int]:
    """Return a ``mapped_column`` for 2.0 declarative models.

    Args:
        gen: The generator.
        **kw: Extra ``mapped_column`` keyword arguments; they override the defaults.

    Raises:
        ConfigError: The layout is wider than 63 bits and does not fit BIGINT.
    """
    opts = _options(gen, kw)
    opts.setdefault("autoincrement", False)
    return mapped_column(BigInteger, **opts)
