"""MySQL dialect for the SQL lease provider (extra ``[mysql]``)."""

from __future__ import annotations

from .sql import SqlDialect, SqlLeaseProvider

__all__ = ["MYSQL", "MySQLProvider"]

MYSQL = SqlDialect(name="mysql", paramstyle="format")  # S3.04


def MySQLProvider(
    *,
    host: str,
    user: str,
    password: str,
    database: str,
    port: int = 3306,
    **kw: object,
) -> SqlLeaseProvider:
    """Return a :class:`SqlLeaseProvider` over PyMySQL connections.

    Args:
        host: Server host.
        user: User name.
        password: Password.
        database: Database name.
        port: Server port.
        **kw: Keyword arguments for :class:`SqlLeaseProvider`.
    """
    raise NotImplementedError("S3.04")
