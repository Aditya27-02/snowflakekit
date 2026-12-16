"""Worker-ID leases in a SQL table (DB-API 2.0), with a SQLite dialect.

Batch 0 stub: S2.08 decides the final shape of :class:`SqlDialect`
(Protocol or frozen dataclass) and documents it here.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock
    from .base import Lease, SlotTarget

__all__ = ["SQLITE", "DBAPIConnection", "SqlDialect", "SqlLeaseProvider"]


class DBAPIConnection(Protocol):
    """The subset of a DB-API 2.0 connection the SQL provider uses."""

    def cursor(self) -> object:
        """Return a new cursor."""
        ...

    def commit(self) -> None:
        """Commit the current transaction."""
        ...

    def rollback(self) -> None:
        """Roll back the current transaction."""
        ...

    def close(self) -> None:
        """Close the connection."""
        ...


@dataclass(frozen=True, slots=True)
class SqlDialect:
    """SQL text and quirks of one database (placeholder until S2.08).

    Attributes:
        name: Dialect name.
        paramstyle: DB-API parameter style, e.g. ``"qmark"`` or ``"format"``.
    """

    name: str
    paramstyle: str


SQLITE = SqlDialect(name="sqlite", paramstyle="qmark")


class SqlLeaseProvider:
    """Leases worker-ID slots as rows of a table; the DB clock decides expiry.

    Args:
        connect: Returns a new DB-API connection.
        dialect: SQL dialect.
        table: Table name (validated; it is interpolated into SQL).
        namespace: Separates independent ID spaces in one table.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        owner: Owner token; defaults to ``"<hostname>:<pid>:<uuid4>"``.
        create_table: Create the table if it does not exist.
        clock: Clock for local deadlines.
    """

    def __init__(
        self,
        connect: Callable[[], DBAPIConnection],
        *,
        dialect: SqlDialect = SQLITE,
        table: str = "snowflakekit_workers",
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        owner: str | None = None,
        create_table: bool = True,
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError("S2.08")

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a lease."""
        raise NotImplementedError("S2.08")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Renew ``lease``."""
        raise NotImplementedError("S2.08")

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Release ``lease``."""
        raise NotImplementedError("S2.08")
