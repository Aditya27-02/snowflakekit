"""SQLAlchemy column helpers for Snowflake primary keys (extra ``[sqlalchemy]``).

Example:
    >>> class Order(Base):  # doctest: +SKIP
    ...     __tablename__ = "orders"
    ...     id = snowflake_mapped_column()

With no generator, the default looks one up in :mod:`snowflakekit.registry` on
every insert. Pass a generator object or a registry name to choose one.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..errors import ConfigError, MissingExtraError

try:
    from sqlalchemy import BigInteger, Column
    from sqlalchemy.orm import MappedColumn, mapped_column
except ImportError as exc:  # pragma: no cover - exercised only without the extra
    raise MissingExtraError("sqlalchemy", "sqlalchemy") from exc

from ..registry import _resolve
from ..runtime.generator import SnowflakeGenerator

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ["snowflake_column", "snowflake_mapped_column"]


def _check_fits(gen: SnowflakeGenerator) -> None:
    if gen.config.total_bits > 63:
        raise ConfigError(
            f"layout of {gen.config.total_bits} bits does not fit BIGINT; "
            "use Numeric(20)"
        )


def _default(gen: SnowflakeGenerator | str | None) -> Callable[[], int]:
    if isinstance(gen, SnowflakeGenerator):
        _check_fits(gen)
        return gen.next_id
    checked: SnowflakeGenerator | None = None

    def snowflake_default() -> int:
        nonlocal checked
        resolved = _resolve(gen)
        if resolved is not checked:
            _check_fits(resolved)
            checked = resolved
        return resolved.next_id()

    return snowflake_default


def _options(
    gen: SnowflakeGenerator | str | None, kw: dict[str, Any]
) -> dict[str, Any]:
    opts: dict[str, Any] = {"primary_key": True, "default": _default(gen)}
    opts.update(kw)
    return opts


def snowflake_column(
    gen: SnowflakeGenerator | str | None = None, **kw: Any
) -> Column[int]:
    """Return a ``BigInteger`` primary-key ``Column`` defaulting to a new ID.

    Args:
        gen: A generator object, a registry name, or ``None`` for the registry
            default (looked up on every insert).
        **kw: Extra ``Column`` keyword arguments; they override the defaults.

    Raises:
        ConfigError: The layout is wider than 63 bits and does not fit BIGINT.
    """
    opts = _options(gen, kw)
    # SQLite only autoincrements INTEGER keys; an explicit default is used instead.
    opts.setdefault("autoincrement", False)
    return Column(BigInteger, **opts)


def snowflake_mapped_column(
    gen: SnowflakeGenerator | str | None = None, **kw: Any
) -> MappedColumn[int]:
    """Return a ``mapped_column`` for 2.0 declarative models.

    Args:
        gen: A generator object, a registry name, or ``None`` for the registry
            default (looked up on every insert).
        **kw: Extra ``mapped_column`` keyword arguments; they override the defaults.

    Raises:
        ConfigError: The layout is wider than 63 bits and does not fit BIGINT.
    """
    opts = _options(gen, kw)
    opts.setdefault("autoincrement", False)
    return mapped_column(BigInteger, **opts)
