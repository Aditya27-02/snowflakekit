"""MySQL dialect for the SQL lease provider (extra ``[mysql]``).

:data:`MYSQL` plugs MySQL 8 / InnoDB into
:class:`~snowflakekit.providers.sql.SqlLeaseProvider`:

- ``namespace`` and ``owner`` are ``VARCHAR(255)`` (MySQL cannot index
  ``TEXT`` in a primary key without a prefix length) with the binary
  collation ``utf8mb4_bin``, so they compare byte for byte as on Postgres
  and SQLite rather than case-insensitively. ``utf8mb4_bin`` pads, so
  trailing spaces are ignored in comparisons: ``"a"`` and ``"a "`` name the
  same namespace. Values longer than 255 characters are refused at
  construction (``INSERT IGNORE`` would truncate them silently and the
  provider would never find its own row again).
- ``expires_at`` is ``DATETIME(6)`` and is compared with
  ``UTC_TIMESTAMP(6)``, not ``NOW(6)``. ``NOW()`` follows the session time
  zone, so two clients with different ``time_zone`` settings, or a DST jump
  on a server running in local time, would move every deadline by hours and
  let a live slot look expired. UTC has no such jumps.
- The insert step is ``INSERT IGNORE INTO``; a primary-key conflict reports
  0 affected rows.
- The driver opens transactions implicitly (``autocommit`` off); the engine
  ends each one with ``commit()``. The takeover ``UPDATE`` holds the InnoDB
  row lock, so the following ``SELECT last_ts`` in the same transaction reads
  the row it just claimed (MySQL has no ``UPDATE ... RETURNING``).
- Parameters use the ``format`` style (``%s``); the fragments contain no
  literal ``%``.

The connection **must** report matched rows, not changed rows, for
``UPDATE``: PyMySQL's ``client_flag`` must include ``CLIENT.FOUND_ROWS``.
Without it a renew that changes nothing reports 0 rows and the engine raises
:class:`~snowflakekit.errors.LeaseLostError` by mistake.
:func:`MySQLProvider` sets it; set it yourself when you build
``SqlLeaseProvider(connect, dialect=MYSQL)`` by hand.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..errors import ConfigError, MissingExtraError
from .sql import DBAPIConnection, SqlDialect, SqlLeaseProvider

if TYPE_CHECKING:
    from ..runtime.clock import Clock
    from .base import SlotTarget

__all__ = ["MYSQL", "MySQLProvider"]

_NOW = "UTC_TIMESTAMP(6)"

#: MySQL 8 (InnoDB) dialect; the connection must set ``CLIENT.FOUND_ROWS``.
MYSQL = SqlDialect(
    name="mysql",
    paramstyle="format",
    text_type="VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
    timestamp_type="DATETIME(6)",
    now=_NOW,
    expires=(
        f"TIMESTAMPADD(MICROSECOND, CAST(ROUND({{ttl}} * 1000000) AS SIGNED), {_NOW})"
    ),
    begin=None,
    insert_prefix="INSERT IGNORE INTO",
    insert_suffix="",
    table_options=" ENGINE=InnoDB",
    max_text_len=255,
)


def MySQLProvider(
    *,
    host: str,
    user: str,
    password: str,
    database: str,
    port: int = 3306,
    table: str = "snowflakekit_workers",
    namespace: str = "default",
    ttl_s: float = 30.0,
    target: SlotTarget = "combined",
    owner: str | None = None,
    create_table: bool = True,
    clock: Clock | None = None,
    ssl: Any = None,
    connect_timeout: float | None = None,
    read_timeout: float | None = None,
    write_timeout: float | None = None,
    **connect_kwargs: Any,
) -> SqlLeaseProvider:
    """Return a :class:`SqlLeaseProvider` over PyMySQL connections.

    Each operation opens a connection with ``autocommit=False`` and
    ``CLIENT.FOUND_ROWS``, runs one transaction and closes it.

    Args:
        host: Server host.
        user: User name.
        password: Password.
        database: Database name.
        port: Server port.
        table: Table name (validated; it is interpolated into SQL).
        namespace: Separates independent ID spaces in one table.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        owner: Owner token stored in the row; unique per holder.
        create_table: Create the table if it does not exist (on first use).
        clock: Clock for local deadlines.
        ssl: TLS settings passed to ``pymysql.connect(ssl=...)``: a dict
            such as ``{"ca": "/path/ca.pem"}`` or an ``ssl.SSLContext``.
            ``None`` connects without TLS unless ``connect_kwargs`` say
            otherwise.
        connect_timeout: Seconds to wait for the TCP connect. Default
            ``ttl_s / 6``.
        read_timeout: Seconds to wait for a reply to one statement. Default
            ``ttl_s / 3``. A renewal that takes longer than the renew
            interval is useless, so a hung server must not hold the caller
            for longer.
        write_timeout: Seconds to wait to send one statement. Default
            ``ttl_s / 3``.
        **connect_kwargs: Passed to ``pymysql.connect`` unchanged (for
            example ``ssl_ca``, ``charset``, ``unix_socket``). ``client_flag``
            is OR-ed with ``CLIENT.FOUND_ROWS``; ``autocommit`` cannot be set.

    Returns:
        A provider using the :data:`MYSQL` dialect.

    Raises:
        MissingExtraError: PyMySQL is not installed.
        ConfigError: Invalid table name, ``ttl_s``, ``target``, or a
            ``namespace`` or ``owner`` longer than 255 characters, or
            ``autocommit`` in ``connect_kwargs``.
    """
    try:
        import pymysql
        from pymysql.constants import CLIENT
    except ImportError as exc:
        raise MissingExtraError("mysql", "PyMySQL") from exc

    if "autocommit" in connect_kwargs:
        raise ConfigError(
            "autocommit is fixed to False: the engine ends each transaction "
            "with commit()",
            field="autocommit",
        )
    extra_flags = connect_kwargs.pop("client_flag", 0)
    try:
        extra_flags = int(extra_flags)
    except (TypeError, ValueError):
        raise ConfigError("client_flag must be an int", field="client_flag") from None

    def connect() -> DBAPIConnection:
        ttl = provider.ttl_s
        kwargs: dict[str, Any] = {
            **connect_kwargs,
            "host": host,
            "user": user,
            "password": password,
            "database": database,
            "port": port,
            "connect_timeout": ttl / 6 if connect_timeout is None else connect_timeout,
            "read_timeout": ttl / 3 if read_timeout is None else read_timeout,
            "write_timeout": ttl / 3 if write_timeout is None else write_timeout,
            "autocommit": False,
            "client_flag": extra_flags | CLIENT.FOUND_ROWS,
        }
        if ssl is not None:
            kwargs["ssl"] = ssl
        conn: DBAPIConnection = pymysql.connect(**kwargs)
        return conn

    provider = SqlLeaseProvider(
        connect,
        dialect=MYSQL,
        table=table,
        namespace=namespace,
        ttl_s=ttl_s,
        target=target,
        owner=owner,
        create_table=create_table,
        clock=clock,
    )
    return provider
