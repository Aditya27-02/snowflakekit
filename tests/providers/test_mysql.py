"""MySQL dialect and MySQLProvider (S3.04).

Unit tests check the SQL through a recording DB-API fake and need no server.
Integration tests (``-m integration``) run against
``SNOWFLAKEKIT_TEST_MYSQL_URL``, e.g.
``mysql://snowflakekit:snowflakekit@localhost:13306/snowflakekit``.
"""

from __future__ import annotations

import importlib.util
import os
import re
import sys
import threading
import uuid
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import unquote, urlsplit

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    ProviderError,
)
from snowflakekit.providers.base import Lease, slot_capacity
from snowflakekit.providers.mysql import MYSQL, MySQLProvider
from snowflakekit.providers.sql import SqlLeaseProvider
from snowflakekit.testing import provider_conformance
from tests.fakes.recording_dbapi import (
    Executed,
    RecordingConnection,
    RecordingCursor,
    RecordingDB,
    Result,
)

TABLE = "snowflakekit_workers"
SQL = MYSQL.statements(TABLE)
# Binary collation: namespace and owner compare byte for byte, as on
# Postgres and SQLite.
TEXT_TYPE = "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"

# Parameter count of each statement (see SqlStatements' docstring).
PARAM_COUNTS = {
    "create_table": 0,
    "select_slots": 2,
    "take_over": 4,
    "read_last_ts": 3,
    "insert": 4,
    "renew": 6,
    "release": 5,
    "abandon": 3,
}


def default_respond(sql: str, params: tuple[object, ...]) -> Result:
    """Empty table: SELECTs return nothing, writes affect one row."""
    if sql.lstrip().upper().startswith("SELECT"):
        return Result(-1, ())
    return Result(1, ())


class _LoggedCursor(RecordingCursor):
    def __init__(self, db: RecordingDB, connection: int) -> None:
        super().__init__(db, connection)
        self._log_db = db

    def close(self) -> None:
        super().close()
        self._log_db.log.append(("cursor.close", self._connection))


class _LoggedConnection(RecordingConnection):
    def cursor(self) -> RecordingCursor:
        return _LoggedCursor(self._db, self.number)


class _LoggedDB(RecordingDB):
    """RecordingDB that also logs ``cursor.close`` (cursor closed before close)."""

    def connect(self) -> RecordingConnection:
        conn = super().connect()
        return _LoggedConnection(self, conn.number)


def make_db(respond: Callable[..., Result] = default_respond) -> RecordingDB:
    return _LoggedDB(responder=respond)


def provider(db: RecordingDB) -> SqlLeaseProvider:
    return SqlLeaseProvider(db.connect, dialect=MYSQL, owner="me", ttl_s=10.0)


def tx_events(db: RecordingDB) -> list[str]:
    """Connection events only (no SQL): connect/commit/rollback/close/cursor.close."""
    return [e[0] for e in db.log if not isinstance(e, Executed)]


def sql_texts(db: RecordingDB) -> list[str]:
    return [e.sql for e in db.executed()]


# -- dialect -------------------------------------------------------------------


def test_dialect_fields() -> None:
    assert MYSQL.name == "mysql"
    assert MYSQL.paramstyle == "format"
    assert MYSQL.text_type == TEXT_TYPE
    assert MYSQL.max_text_len == 255
    assert MYSQL.timestamp_type == "DATETIME(6)"
    assert MYSQL.begin is None
    assert MYSQL.insert_prefix == "INSERT IGNORE INTO"
    assert MYSQL.insert_suffix == ""
    assert MYSQL.table_options == " ENGINE=InnoDB"


def test_create_table_ddl() -> None:
    ddl = SQL.create_table
    assert ddl.startswith(f"CREATE TABLE IF NOT EXISTS {TABLE} (")
    assert f"namespace {TEXT_TYPE} NOT NULL" in ddl
    assert f"owner {TEXT_TYPE} NULL" in ddl
    assert "expires_at DATETIME(6) NOT NULL" in ddl
    assert "last_ts BIGINT NULL" in ddl
    assert "PRIMARY KEY (namespace, slot)" in ddl
    assert ddl.endswith(") ENGINE=InnoDB")


@pytest.mark.parametrize("name", sorted(PARAM_COUNTS))
def test_statement_placeholders(name: str) -> None:
    sql: str = getattr(SQL, name)
    assert "?" not in sql
    assert sql.count("%s") == PARAM_COUNTS[name]
    # Every % is a placeholder: the driver's `sql % params` must not choke.
    assert re.search(r"%(?!s)", sql) is None
    formatted = sql % tuple(f"<{i}>" for i in range(PARAM_COUNTS[name]))
    assert "%" not in formatted


def test_db_clock_is_utc_with_microseconds() -> None:
    assert "UTC_TIMESTAMP(6)" in SQL.take_over
    assert "UTC_TIMESTAMP(6)" in SQL.select_slots
    assert "NOW(" not in "".join(getattr(SQL, n) for n in PARAM_COUNTS)
    assert SQL.insert.startswith(f"INSERT IGNORE INTO {TABLE} ")
    assert "RETURNING" not in SQL.take_over


# -- SQL sent by the engine ----------------------------------------------------


def test_acquire_empty_table_inserts_slot_zero() -> None:
    db = make_db()
    lease = provider(db).acquire(SnowflakeConfig())
    assert lease.node_id == 0
    assert lease.worker_id == 0
    assert lease.last_timestamp_ms is None
    capacity = slot_capacity(SnowflakeConfig(), "combined")
    assert db.statements() == [
        (SQL.create_table, ()),
        (SQL.select_slots, ("default", capacity)),
        (SQL.insert, ("default", 0, "me", 10.0)),
    ]
    # No explicit BEGIN: the driver opens the transaction (autocommit off).
    assert not any(s.upper().startswith(("BEGIN", "START")) for s in sql_texts(db))
    events = tx_events(db)
    assert events.count("commit") == 3
    assert events.count("connect") == events.count("close") == 3
    assert "rollback" not in events


def test_takeover_reads_last_ts_in_same_transaction() -> None:
    def respond(sql: str, params: tuple[object, ...]) -> Result:
        if sql == SQL.select_slots:
            return Result(-1, [(0, 0), (1, 1)])  # slot 0 held, slot 1 free
        if sql == SQL.read_last_ts:
            return Result(-1, [(1234,)])
        return Result(1, ())

    db = make_db(respond)
    lease = provider(db).acquire(SnowflakeConfig())
    assert (lease.node_id, lease.worker_id) == (0, 1)
    assert lease.last_timestamp_ms == 1234
    calls = db.executed()
    take = sql_texts(db).index(SQL.take_over)
    assert calls[take].params == ("me", 10.0, "default", 1)
    assert calls[take + 1].sql == SQL.read_last_ts
    assert calls[take + 1].params == ("default", 1, "me")
    # One transaction: the takeover's connection commits once, after both.
    assert tx_events(db)[-4:] == ["connect", "commit", "cursor.close", "close"]


def test_insert_ignore_conflict_tries_next_slot() -> None:
    def respond(sql: str, params: tuple[object, ...]) -> Result:
        if sql == SQL.insert and params[1] == 0:
            return Result(0, ())  # INSERT IGNORE lost the race for slot 0
        return default_respond(sql, params)

    db = make_db(respond)
    lease = provider(db).acquire(SnowflakeConfig())
    assert lease.worker_id == 1
    inserts = [c.params for c in db.executed() if c.sql == SQL.insert]
    assert inserts == [("default", 0, "me", 10.0), ("default", 1, "me", 10.0)]


def test_renew_and_release_parameter_order() -> None:
    db = make_db()
    p = provider(db)
    lease = p.acquire(SnowflakeConfig())
    p.renew(lease, 111)
    p.release(lease, 222)
    calls = db.executed()
    assert calls[-2].sql == SQL.renew
    assert calls[-2].params == (10.0, 111, 111, "default", 0, "me")
    assert calls[-1].sql == SQL.release
    assert calls[-1].params == (222, 222, "default", 0, "me")


def test_renew_zero_rows_is_lease_lost() -> None:
    lost = False

    def respond(sql: str, params: tuple[object, ...]) -> Result:
        if sql == SQL.renew and lost:
            return Result(0, ())
        return default_respond(sql, params)

    p = provider(make_db(respond))
    lease = p.acquire(SnowflakeConfig())
    lost = True
    with pytest.raises(LeaseLostError):
        p.renew(lease, 1)


def test_values_are_never_in_sql_text() -> None:
    db = make_db()
    p = SqlLeaseProvider(
        db.connect,
        dialect=MYSQL,
        owner="EVIL'; DROP TABLE x",
        namespace="NSX'--",
    )
    lease = p.acquire(SnowflakeConfig())
    p.renew(lease, 987654321)
    p.release(lease, 987654322)
    for call in db.executed():
        assert "EVIL" not in call.sql
        assert "NSX" not in call.sql
        assert "98765432" not in call.sql


needs_pymysql = pytest.mark.skipif(
    importlib.util.find_spec("pymysql") is None, reason="needs PyMySQL"
)


@pytest.mark.parametrize("field", ["namespace", "owner"])
@needs_pymysql
def test_text_longer_than_the_column_is_rejected(field: str) -> None:
    # INSERT IGNORE would silently truncate it to 255 characters, so renew
    # would never match the stored owner.
    db = make_db()
    SqlLeaseProvider(db.connect, dialect=MYSQL, **{field: "x" * 255})
    with pytest.raises(ConfigError, match=field):
        SqlLeaseProvider(db.connect, dialect=MYSQL, **{field: "x" * 256})
    with pytest.raises(ConfigError, match=field):
        MySQLProvider(
            host="h", user="u", password="p", database="d", **{field: "é" * 256}
        )
    assert db.log == []


def test_driver_error_rolls_back_and_raises_provider_error() -> None:
    def respond(sql: str, params: tuple[object, ...]) -> Result:
        if sql == SQL.select_slots:
            raise RuntimeError("(1213, 'Deadlock found')")
        return default_respond(sql, params)

    db = make_db(respond)
    with pytest.raises(ProviderError, match=r"mysql: .*Deadlock"):
        provider(db).acquire(SnowflakeConfig())
    events = tx_events(db)
    assert events[-3:] == ["cursor.close", "rollback", "close"]
    assert "commit" not in events[events.index("connect", 1) :]


# -- MySQLProvider -------------------------------------------------------------


@needs_pymysql
def test_mysql_provider_connects_with_found_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pymysql
    from pymysql.constants import CLIENT

    seen: list[dict[str, object]] = []
    db = make_db()

    def fake_connect(**kwargs: object) -> object:
        seen.append(kwargs)
        return db.connect()

    monkeypatch.setattr(pymysql, "connect", fake_connect)
    p = MySQLProvider(
        host="db.example",
        user="u",
        password="pw",
        database="d",
        port=3307,
        table="leases",
        namespace="n",
        ttl_s=5.0,
        target="worker",
        owner="me",
        create_table=False,
    )
    assert p.dialect is MYSQL
    assert (p.table, p.namespace, p.ttl_s, p.target, p.owner) == (
        "leases",
        "n",
        5.0,
        "worker",
        "me",
    )
    p.acquire(SnowflakeConfig())
    assert seen
    kwargs = seen[0]
    assert kwargs["host"] == "db.example"
    assert kwargs["user"] == "u"
    assert kwargs["password"] == "pw"
    assert kwargs["database"] == "d"
    assert kwargs["port"] == 3307
    assert kwargs["autocommit"] is False
    flag = kwargs["client_flag"]
    assert isinstance(flag, int)
    assert flag & CLIENT.FOUND_ROWS
    # create_table=False: no DDL.
    assert all(not s.startswith("CREATE") for s in sql_texts(db))


def _capture_connect(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    import pymysql

    seen: list[dict[str, object]] = []
    db = make_db()

    def fake_connect(**kwargs: object) -> object:
        seen.append(kwargs)
        return db.connect()

    monkeypatch.setattr(pymysql, "connect", fake_connect)
    return seen


def _mysql(**kw: Any) -> SqlLeaseProvider:
    return MySQLProvider(
        host="h", user="u", password="p", database="d", create_table=False, **kw
    )


@needs_pymysql
def test_mysql_timeout_defaults_scale_with_ttl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _capture_connect(monkeypatch)
    _mysql(ttl_s=60.0).acquire(SnowflakeConfig())
    assert seen[0]["connect_timeout"] == 10
    assert seen[0]["read_timeout"] == 20
    assert seen[0]["write_timeout"] == 20


@needs_pymysql
def test_mysql_explicit_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture_connect(monkeypatch)
    _mysql(connect_timeout=1, read_timeout=2.5, write_timeout=3).acquire(
        SnowflakeConfig()
    )
    assert seen[0]["connect_timeout"] == 1
    assert seen[0]["read_timeout"] == 2.5
    assert seen[0]["write_timeout"] == 3


@needs_pymysql
def test_mysql_ssl_and_connect_kwargs_pass_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pymysql.constants import CLIENT

    seen = _capture_connect(monkeypatch)
    _mysql(
        ssl={"ca": "/ca.pem"}, charset="utf8mb4", client_flag=CLIENT.MULTI_STATEMENTS
    ).acquire(SnowflakeConfig())
    kw = seen[0]
    assert kw["ssl"] == {"ca": "/ca.pem"}
    assert kw["charset"] == "utf8mb4"
    assert kw["autocommit"] is False
    flag = kw["client_flag"]
    assert isinstance(flag, int)
    assert flag & CLIENT.FOUND_ROWS
    assert flag & CLIENT.MULTI_STATEMENTS


@needs_pymysql
def test_mysql_no_ssl_kwarg_unless_given(monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _capture_connect(monkeypatch)
    _mysql().acquire(SnowflakeConfig())
    assert "ssl" not in seen[0]


@needs_pymysql
def test_mysql_autocommit_cannot_be_overridden() -> None:
    with pytest.raises(ConfigError, match="autocommit"):
        _mysql(autocommit=True)


@needs_pymysql
def test_mysql_provider_connect_failure_is_provider_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pymysql

    def refuse(**kwargs: object) -> object:
        raise pymysql.err.OperationalError(2003, "Can't connect")

    monkeypatch.setattr(pymysql, "connect", refuse)
    p = MySQLProvider(host="h", user="u", password="p", database="d")
    with pytest.raises(ProviderError, match="mysql: connect failed"):
        p.acquire(SnowflakeConfig())


def test_missing_pymysql_raises_missing_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "pymysql", None)
    monkeypatch.setitem(sys.modules, "pymysql.constants", None)
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[mysql\]") as info:
        MySQLProvider(host="h", user="u", password="p", database="d")
    assert info.value.extra == "mysql"
    assert info.value.package == "PyMySQL"


def test_module_import_does_not_import_pymysql() -> None:
    import subprocess

    code = (
        "import sys, snowflakekit.providers.mysql; "
        "sys.exit(1 if 'pymysql' in sys.modules else 0)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


# -- integration ---------------------------------------------------------------

MYSQL_URL = os.environ.get("SNOWFLAKEKIT_TEST_MYSQL_URL")


def _url_params() -> dict[str, Any]:
    assert MYSQL_URL is not None
    url = urlsplit(MYSQL_URL)
    return {
        "host": url.hostname or "localhost",
        "port": url.port or 3306,
        "user": unquote(url.username or ""),
        "password": unquote(url.password or ""),
        "database": url.path.lstrip("/"),
    }


def _raw_connect() -> Any:
    import pymysql
    from pymysql.constants import CLIENT

    return pymysql.connect(
        **_url_params(), autocommit=True, client_flag=CLIENT.FOUND_ROWS
    )


@pytest.fixture
def mysql_table() -> Iterator[str]:
    if not MYSQL_URL:
        pytest.skip("SNOWFLAKEKIT_TEST_MYSQL_URL is not set")
    table = f"sfk_test_{uuid.uuid4().hex[:12]}"
    yield table
    conn = _raw_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
    finally:
        conn.close()


def _make(table: str, **kw: Any) -> SqlLeaseProvider:
    return MySQLProvider(**_url_params(), table=table, **kw)


def _force_expire(table: str) -> Callable[[Lease], None]:
    def expire(lease: Lease) -> None:
        token: Any = lease.token
        conn = _raw_connect()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"UPDATE {table} SET expires_at = '2000-01-01 00:00:00' "
                    "WHERE namespace = %s AND slot = %s",
                    (token.namespace, token.slot),
                )
        finally:
            conn.close()

    return expire


@pytest.mark.integration
@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_integration_conformance(mysql_table: str, target: Any) -> None:
    config = SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)
    provider_conformance(
        lambda: _make(mysql_table, ttl_s=30.0, target=target),
        config=config,
        force_expire=_force_expire(mysql_table),
        capacity=slot_capacity(config, target),
    )


@pytest.mark.integration
def test_integration_sixteen_threads_get_distinct_slots(mysql_table: str) -> None:
    config = SnowflakeConfig()
    _make(mysql_table).release(_make(mysql_table).acquire(config), 0)  # create table
    start = threading.Barrier(16)
    leases: list[Lease] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        p = _make(mysql_table)  # own provider, so its own connections
        try:
            start.wait()
            lease = p.acquire(config)
        except BaseException as exc:
            with lock:
                errors.append(exc)
            return
        with lock:
            leases.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert len({(x.node_id, x.worker_id) for x in leases}) == 16


@pytest.mark.integration
def test_integration_renew_that_changes_nothing_keeps_lease(mysql_table: str) -> None:
    # With CLIENT.FOUND_ROWS an UPDATE that matches but changes no column
    # still reports 1 row. Freeze the row by renewing with the same values
    # from a raw connection, then renew through the provider repeatedly.
    p = _make(mysql_table)
    lease = p.acquire(SnowflakeConfig())
    token: Any = lease.token
    conn = _raw_connect()
    try:
        with conn.cursor() as cur:
            n = cur.execute(
                f"UPDATE {mysql_table} SET owner = owner "
                "WHERE namespace = %s AND slot = %s",
                (token.namespace, token.slot),
            )
        assert n == 1
    finally:
        conn.close()
    for _ in range(3):
        lease = p.renew(lease, 5)
    p.release(lease, 5)
