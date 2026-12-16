"""PostgreSQL dialect for the SQL lease provider (extra ``[postgres]``).

:data:`POSTGRES` stores ``expires_at`` as ``timestamptz`` and compares it with
``now()``, the server's clock at the start of the transaction (every
operation is one short transaction). The conflict-ignoring insert is
``INSERT ... ON CONFLICT DO NOTHING``, which reports row count 0 when another
process inserted the slot first. Parameters use the ``%s`` style, so the
dialect also works with other ``format``/``pyformat`` drivers.

:func:`PostgresProvider` is a thin factory around
:class:`~snowflakekit.providers.sql.SqlLeaseProvider` that opens each
connection with ``psycopg.connect(conninfo, autocommit=True)``; the dialect's
``BEGIN ISOLATION LEVEL READ COMMITTED`` then opens each transaction
explicitly. The level is pinned because the claim relies on it: under
``REPEATABLE READ`` or ``SERIALIZABLE`` (a server or role default some sites
set) a concurrent claim fails with a serialization error instead of
re-checking the row. psycopg is imported only
when the factory is called, so this module imports without it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..errors import MissingExtraError
from .sql import SqlDialect, SqlLeaseProvider

if TYPE_CHECKING:
    from ..runtime.clock import Clock
    from .base import SlotTarget
    from .sql import DBAPIConnection

__all__ = ["POSTGRES", "PostgresProvider"]

#: PostgreSQL: ``timestamptz`` deadlines against ``now()``, ``%s`` parameters,
#: ``ON CONFLICT DO NOTHING`` for the insert step, and an explicit
#: ``READ COMMITTED`` transaction (connections run in autocommit mode).
POSTGRES = SqlDialect(
    name="postgres",
    paramstyle="format",
    text_type="TEXT",
    timestamp_type="TIMESTAMPTZ",
    now="now()",
    expires="now() + {ttl} * interval '1 second'",
    begin="BEGIN ISOLATION LEVEL READ COMMITTED",
    insert_prefix="INSERT INTO",
    insert_suffix=" ON CONFLICT DO NOTHING",
)


def PostgresProvider(
    conninfo: str,
    *,
    table: str = "snowflakekit_workers",
    namespace: str = "default",
    ttl_s: float = 30.0,
    target: SlotTarget = "combined",
    owner: str | None = None,
    create_table: bool = True,
    clock: Clock | None = None,
) -> SqlLeaseProvider:
    """Return a :class:`SqlLeaseProvider` over ``psycopg.connect(conninfo)``.

    Each provider operation opens a new connection with
    ``psycopg.connect(conninfo, autocommit=True)`` and closes it afterwards.

    Args:
        conninfo: libpq connection string or URL.
        table: Table name (validated; it is interpolated into SQL).
        namespace: Separates independent ID spaces in one table.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        owner: Owner token stored in the row; unique per holder. Defaults to
            ``"<hostname>:<pid>:<uuid4>"`` per acquire.
        create_table: Create the table if it does not exist (on first use).
        clock: Clock for local deadlines.

    Returns:
        A provider using the :data:`POSTGRES` dialect.

    Raises:
        MissingExtraError: psycopg is not installed (or cannot load libpq).
        ConfigError: Invalid table name, ``ttl_s``, ``target`` or ``owner``.
    """
    try:
        import psycopg
    except ImportError as exc:
        raise MissingExtraError("postgres", "psycopg") from exc

    def connect() -> DBAPIConnection:
        return psycopg.connect(conninfo, autocommit=True)

    return SqlLeaseProvider(
        connect,
        dialect=POSTGRES,
        table=table,
        namespace=namespace,
        ttl_s=ttl_s,
        target=target,
        owner=owner,
        create_table=create_table,
        clock=clock,
    )
