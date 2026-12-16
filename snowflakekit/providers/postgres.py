"""PostgreSQL dialect for the SQL lease provider (extra ``[postgres]``)."""

from __future__ import annotations

from .sql import SqlDialect, SqlLeaseProvider

__all__ = ["POSTGRES", "PostgresProvider"]

POSTGRES = SqlDialect(name="postgres", paramstyle="format")  # S3.03


def PostgresProvider(conninfo: str, **kw: object) -> SqlLeaseProvider:
    """Return a :class:`SqlLeaseProvider` over ``psycopg.connect(conninfo)``.

    Args:
        conninfo: libpq connection string or URL.
        **kw: Keyword arguments for :class:`SqlLeaseProvider`.
    """
    raise NotImplementedError("S3.03")
