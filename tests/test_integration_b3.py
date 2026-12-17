"""Batch 3 integration: extras stay optional; each extras provider runs a generator."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.base import WorkerIdProvider
from snowflakekit.testing import FakeClock

EXTRA_PACKAGES = (
    "redis",
    "psycopg",
    "pymysql",
    "kazoo",
    "etcd3gw",
    "asyncpg",
    "pydantic",
    "pydantic_settings",
)

CFG = SnowflakeConfig(node_bits=2, worker_bits=3, sequence_bits=17)


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )


def test_import_does_not_load_optional_dependencies() -> None:
    code = (
        "import sys, snowflakekit, snowflakekit.providers\n"
        "dir(snowflakekit.providers)\n"
        "from snowflakekit.providers import SqlLeaseProvider, SlotProvider\n"
        f"extras = {EXTRA_PACKAGES!r}\n"
        "bad = sorted(m for m in sys.modules if m.split('.')[0] in extras)\n"
        "print(','.join(bad))\n"
    )
    result = _run(code)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == ""


# (extra, packages hidden from import, code that reaches the provider)
MISSING = [
    (
        "redis",
        ["redis"],
        "from snowflakekit.providers import RedisProvider\nRedisProvider(object())",
    ),
    (
        "redis",
        ["redis"],
        "from snowflakekit.providers import AsyncRedisProvider\n"
        "AsyncRedisProvider('redis://localhost')",
    ),
    (
        "postgres",
        ["psycopg"],
        "from snowflakekit.providers import PostgresProvider\n"
        "PostgresProvider('dbname=x')",
    ),
    (
        "mysql",
        ["pymysql"],
        "from snowflakekit.providers import MySQLProvider\n"
        "MySQLProvider(host='h', user='u', password='p', database='d')",
    ),
    (
        "zookeeper",
        ["kazoo"],
        "from snowflakekit.providers import ZooKeeperProvider\n"
        "ZooKeeperProvider(object())",
    ),
    (
        "etcd",
        ["etcd3gw"],
        "from snowflakekit.providers import EtcdProvider\nEtcdProvider(object())",
    ),
    (
        "settings",
        ["pydantic", "pydantic_settings"],
        "from snowflakekit import SnowflakeSettings",
    ),
]


@pytest.mark.parametrize(
    ("extra", "hidden", "body"),
    MISSING,
    ids=[f"{m[0]}-{i}" for i, m in enumerate(MISSING)],
)
def test_missing_package_raises_missing_extra(
    extra: str, hidden: list[str], body: str
) -> None:
    hide = "".join(f"sys.modules[{name!r}] = None\n" for name in hidden)
    indented = "\n".join(f"    {line}" for line in body.splitlines())
    code = (
        "import sys\n"
        f"{hide}"
        "from snowflakekit.errors import MissingExtraError\n"
        "try:\n"
        f"{indented}\n"
        "except MissingExtraError as exc:\n"
        "    print(exc.extra, str(exc))\n"
        "else:\n"
        "    print('no error')\n"
    )
    result = _run(code)
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith(f"{extra} "), result.stdout
    assert f"pip install 'snowflakekit[{extra}]'" in result.stdout


# -- a generator on every extras provider, through its fake --------------------


def _issue(provider: object, clock: FakeClock) -> None:
    with SnowflakeGenerator(CFG, worker_ids=provider, clock=clock) as gen:  # type: ignore[arg-type]
        ids = gen.next_ids(2_000)
        ids.append(gen.next_id())
        info = gen.parse(ids[-1])
        assert (info.node_id, info.worker_id) == (gen.node_id, gen.worker_id)
    assert len(set(ids)) == len(ids)
    assert ids == sorted(ids)


def _redis(clock: FakeClock) -> object:
    fakeredis = pytest.importorskip("fakeredis")
    from snowflakekit.providers import RedisProvider

    return RedisProvider(fakeredis.FakeRedis(), clock=clock)


def _sql(dialect_name: str) -> Callable[[FakeClock], object]:
    def make(clock: FakeClock) -> object:
        from snowflakekit.providers import MYSQL, POSTGRES, SqlLeaseProvider
        from tests.fakes.recording_dbapi import RecordingDB, Result

        dialect = POSTGRES if dialect_name == "postgres" else MYSQL

        def respond(sql: str, params: tuple[object, ...]) -> Result:
            # An empty table: no rows to read, every write affects one row.
            if sql.lstrip().upper().startswith("SELECT"):
                return Result(rowcount=-1, rows=[])
            return Result(rowcount=1)

        db = RecordingDB(responder=respond)
        return SqlLeaseProvider(db.connect, dialect=dialect, clock=clock)

    return make


def _zookeeper(clock: FakeClock) -> object:
    pytest.importorskip("kazoo")
    from snowflakekit.providers import ZooKeeperProvider
    from tests.fakes.fake_kazoo import FakeKazooClient

    client = FakeKazooClient()
    client.start()
    return ZooKeeperProvider(client, clock=clock)  # type: ignore[arg-type]


def _etcd(clock: FakeClock) -> object:
    pytest.importorskip("etcd3gw")
    from snowflakekit.providers import EtcdProvider
    from tests.fakes.fake_etcd3gw import FakeEtcd3Client

    return EtcdProvider(FakeEtcd3Client(clock), clock=clock)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "make",
    [_redis, _sql("postgres"), _sql("mysql"), _zookeeper, _etcd],
    ids=["redis", "postgres", "mysql", "zookeeper", "etcd"],
)
def test_generator_runs_on_extras_provider(
    make: Callable[[FakeClock], object], fake_clock: FakeClock
) -> None:
    provider = make(fake_clock)
    assert isinstance(provider, WorkerIdProvider)
    _issue(provider, fake_clock)


async def test_async_generator_runs_on_async_redis(fake_clock: FakeClock) -> None:
    fakeredis = pytest.importorskip("fakeredis")
    from snowflakekit.providers import AsyncRedisProvider

    server = fakeredis.FakeServer()
    provider = AsyncRedisProvider(
        client_factory=lambda: fakeredis.FakeAsyncRedis(server=server),
        clock=fake_clock,
    )
    async with SnowflakeGenerator(CFG, worker_ids=provider, clock=fake_clock) as gen:
        ids = await gen.anext_ids(1_000)
        ids.append(await gen.anext_id())
        ids.append(gen.next_id())  # sync works too
    assert len(set(ids)) == len(ids)
