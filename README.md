# snowflakekit

[![PyPI](https://img.shields.io/pypi/v/snowflakekit.svg)](https://pypi.org/project/snowflakekit/)
[![Python](https://img.shields.io/pypi/pyversions/snowflakekit.svg)](https://pypi.org/project/snowflakekit/)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![codecov](https://codecov.io/gh/Iamsdt/snowflakekit/graph/badge.svg)](https://codecov.io/gh/Iamsdt/snowflakekit)
[![CodSpeed Badge](https://img.shields.io/endpoint?url=https://app.codspeed.io/badge.json)](https://app.codspeed.io/Iamsdt/snowflakekit?utm_source=badge)

Snowflake IDs for Python: sortable 64-bit integers that many processes can generate without talking to each other, with worker IDs that are registered and fenced, not guessed.

## Quick start

```bash
pip install snowflakekit
```

```python
from snowflakekit import SnowflakeGenerator

gen = SnowflakeGenerator(worker_ids=0)
new_id = gen.next_id()
print(new_id, gen.parse(new_id).datetime)
```

In async code, use `await gen.anext_id()`. The two share one lock and one state, so you can mix them on the same generator:

```python
import asyncio

from snowflakekit import SnowflakeGenerator


async def main() -> None:
    gen = SnowflakeGenerator(worker_ids=0)
    ids = await gen.anext_ids(3)
    assert ids == sorted(ids)
    print(ids)


asyncio.run(main())
```

The default layout is the Twitter layout (41 bits of time, 5 node, 5 worker, 12 sequence, 1 ms units). IDs fit a signed 64-bit `BIGINT` until 2094-04-17. Requires Python 3.11 or newer.

## What is different

**Worker IDs are registered, and the library stops issuing IDs if it loses the registration.** The usual failure with Snowflake IDs is two processes that share a worker ID. Pointing each process at a registry (Redis, Postgres, MySQL, ZooKeeper, etcd, or a lock file) gives each one a lease on a slot. A background heartbeat renews it. If renewal fails and the lease runs out, the generator fences itself and raises `LeaseExpiredError` instead of handing out IDs that might collide. On handover, the last timestamp used is stored with the slot, so the next holder never issues an ID earlier than the previous one. The guarantees and the assumptions behind them are in [docs/clock-fork-fencing.md](docs/clock-fork-fencing.md).

**Any bit layout.** Pick the widths of the time, node, worker and sequence fields, the time unit and the epoch. The library checks that the layout fits (63 bits for a signed `BIGINT`, 53 for a JavaScript number) and tells you the date it runs out. Presets cover the common ones. See [docs/layouts.md](docs/layouts.md).

**Fork safety.** A generator with a registered worker ID re-acquires one in a forked child. A generator with a static ID refuses to run in a child (`ForkedGeneratorError`) instead of repeating the parent's IDs. Gunicorn, uWSGI and `multiprocessing` are covered in [docs/clock-fork-fencing.md](docs/clock-fork-fencing.md).

Also included: clock-skew policies (`wait`, `raise`, `logical`), `parse()` and `compose()` for decoding IDs, string encodings (base62, base58, base36, base32, hex), and a `SnowflakeID` type you can use as a dependency-injection key.

## When to use this, and when `uuid.uuid7()` is enough

Use `uuid.uuid7()` (Python 3.14 and newer; UUIDv7 libraries before that) when a 128-bit, time-sortable ID is fine. It needs no worker IDs and no coordination.

Use a Snowflake ID when you need an 8-byte integer: a `BIGINT` primary key, a smaller index, an ID that JavaScript or a mobile client can hold, or fields (worker, timestamp) that you can read back out of the ID. The price is that every generator needs a distinct worker ID, and that is what the registry providers below handle. A longer comparison is in [docs/choosing-an-id.md](docs/choosing-an-id.md).

## Presets

```python
from snowflakekit import SnowflakeGenerator, presets

gen = SnowflakeGenerator(presets.discord(worker_id=3))
info = gen.parse(gen.next_id())
print(info.timestamp_ms, info.worker_id, info.sequence)
```

| Preset | Bits | Layout | IDs per unit | Runs out |
|---|---|---|---|---|
| `SnowflakeConfig()` (default) | 63 | 41 time, 5 node, 5 worker, 12 seq, 1 ms | 4096 | 2094-04-17 |
| `twitter()` | 63 | same, Twitter's 2010 epoch | 4096 | 2080-07-10 |
| `sonyflake()` | 63 | 39 time (10 ms), 8 seq, 16 node | 256 | 2199-03-19 |
| `discord()` | 64, unsigned | 42 time, 5 node, 5 worker, 12 seq | 4096 | 2154-05-15 |
| `instagram()` | 64, unsigned | 41 time, 13 node, 10 seq, Instagram's 2011 epoch | 1024 | 2081-04-30 |
| `mastodon()` | 64, unsigned | 48 time, 16 seq | 65536 | about 8,900 years |
| `js_safe()` | 53 | 41 time, 4 worker, 8 seq | 256 | 2094-04-17 |
| `bits48()` | 48 | 31 time (1 s), 3 node, 3 worker, 11 seq | 2048 | 2092-08-29 |
| `bits96()` | 96, unsigned | 48 time, 16 node, 16 worker, 16 seq | 65536 | about 8,900 years |
| `bits32(epoch_ms=...)` | 31 (fits a signed 32-bit `INT`) | 21 time (1 s), 2 worker, 8 seq | 256 | about 24 days after your epoch; 4 generators; demos only |

Layouts wider than 63 bits do not fit a signed `BIGINT`. They need `signed=False` and a `NUMERIC(20)` or `BIGINT UNSIGNED` column. A custom layout:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

config = SnowflakeConfig(
    epoch_ms=1_700_000_000_000,
    time_bits=41,
    node_bits=0,
    worker_bits=10,
    sequence_bits=12,
)
gen = SnowflakeGenerator(config, worker_ids=7)
print(config.describe())
print(gen.parse(gen.next_id()))
```

Decoding an ID needs the layout it was made with. The ID does not record it.

## Worker IDs

Pass `worker_ids=` to `SnowflakeGenerator`. It takes an int, a `(node, worker)` tuple, a callable, or a provider.

| Provider | Extra | Use it when |
|---|---|---|
| `worker_ids=7` or `EnvProvider()` | none | One process, or IDs assigned by your deploy tooling (`SNOWFLAKEKIT_WORKER_ID`). |
| `SlotProvider(dir)` | none | Several processes on one host (gunicorn, `multiprocessing`). Uses `flock` on Linux and macOS. |
| `K8sOrdinalProvider()` | none | A Kubernetes StatefulSet. Reads the pod ordinal. |
| `HostnameHashProvider()`, `PrivateIPProvider()` | none | Small fleets where a collision is acceptable. The birthday-collision numbers are in [docs/worker-ids.md](docs/worker-ids.md). |
| `RedisProvider(client)`, `RedisProvider.from_url(url)`, `AsyncRedisProvider(url)` | `redis` | You already run Redis. |
| `PostgresProvider(conninfo)` | `postgres` | Postgres with `psycopg`. |
| `AsyncPostgresProvider(dsn)` | `asyncpg` | Postgres with `asyncpg`. |
| `MySQLProvider(host=..., ...)` | `mysql` | MySQL or MariaDB. |
| `ZooKeeperProvider(client)` | `zookeeper` | ZooKeeper (`kazoo`). |
| `EtcdProvider(client)` | `etcd` | etcd (`etcd3gw`). |
| `CompositeProvider(node=..., worker=...)` | none | Take the node from one source and the worker from another, such as a pod ordinal plus a local slot. |

Lease providers need the generator to be closed (or used as a context manager) so the slot is released and the last timestamp is saved:

```python posix
import tempfile

from snowflakekit import SnowflakeGenerator
from snowflakekit.providers import SlotProvider

with tempfile.TemporaryDirectory() as slots:
    with SnowflakeGenerator(worker_ids=SlotProvider(slots)) as gen:
        print(gen.worker_id, gen.next_id())
```

A registry provider looks the same:

```python no-run
import redis

from snowflakekit import SnowflakeGenerator
from snowflakekit.providers import RedisProvider

provider = RedisProvider(redis.Redis(), namespace="orders", ttl_s=30)
with SnowflakeGenerator(worker_ids=provider) as gen:
    print(gen.next_id())
```

Async providers (`AsyncRedisProvider`, `AsyncPostgresProvider`) take a URL or DSN and do their lease I/O on a thread the library owns, with its own event loop. A blocked event loop in your app does not stop lease renewal, while a frozen process still stops issuing IDs before its lease could pass to someone else. Call `await gen.astart()` at startup (for example in the app's lifespan) and `await gen.aclose()` at shutdown; both `next_id()` and `anext_id()` work.

To write your own provider for something else (Consul, a database you already have), see [docs/worker-ids.md](docs/worker-ids.md).

## Install extras

```bash
pip install 'snowflakekit[redis]'
```

| Extra | Adds |
|---|---|
| `settings` | `SnowflakeSettings` for pydantic-settings, reading `SNOWFLAKEKIT_*` variables |
| `pydantic` | `SnowflakeIDStr`, an ID type that serialises to a JSON string |
| `sqlalchemy` | `snowflake_column()` and `snowflake_mapped_column()` |
| `django` | `SnowflakeField` |
| `tortoise` | `SnowflakeField` for Tortoise ORM |
| `redis`, `postgres`, `asyncpg`, `mysql`, `zookeeper`, `etcd` | The matching worker-ID provider |
| `all` | Every extra |

Without the extra, importing its module raises `MissingExtraError` with the install command. The core has no dependencies.

## Configuration from the environment

`SnowflakeConfig.from_env()` reads variables with the `SNOWFLAKEKIT_` prefix, for example `SNOWFLAKEKIT_WORKER_ID=3`:

```python
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig.from_env(environ={"SNOWFLAKEKIT_WORKER_ID": "3"})
print(config.worker_id)
```

## Querying by time

Use the same layout and epoch that issued the IDs. `id_range` returns inclusive
bounds across all nodes, workers and sequences. Pass Unix milliseconds or
timezone-aware datetimes. For example, to select one UTC day with the default
millisecond layout:

```python
from datetime import UTC, datetime, timedelta
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()
start = datetime(2026, 1, 1, tzinfo=UTC)
end = start + timedelta(days=1) - timedelta(milliseconds=1)
lo, hi = config.id_range(start, end)
```

In SQLAlchemy, use `select(Event).where(Event.id.between(lo, hi))`.
In Django, use `Event.objects.filter(pk__range=(lo, hi))`.
For a single bound use `config.min_id_at(start)` or `config.max_id_at(end)`.

Both endpoints include the entire time unit that contains them. For example,
with 10 ms units, offsets 13 through 27 ms from the epoch include IDs from
offsets 10 through 29 ms. The ID cannot distinguish instants within a unit.

## Encodings

```python
from snowflakekit import SnowflakeGenerator, encoding

gen = SnowflakeGenerator(worker_ids=0)
new_id = gen.next_id()
text = encoding.BASE62.encode(new_id)
assert encoding.BASE62.decode(text) == new_id
print(text)
```

Fixed-width output sorts the same way as the integers. See [docs/encodings.md](docs/encodings.md).

## Framework integrations

`SnowflakeIDStr` (extra `pydantic`) is an `int` in Python and a string in JSON, so JavaScript clients do not lose precision above 2^53:

```python
from pydantic import BaseModel

from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.pydantic import SnowflakeIDStr


class Order(BaseModel):
    id: SnowflakeIDStr


with SnowflakeGenerator(worker_ids=1) as gen:
    order = Order(id=gen.next_id())
print(order.model_dump_json())  # {"id":"310931223683792896"}
assert Order.model_validate_json('{"id": "42"}').id == 42
```

SQLAlchemy (extra `sqlalchemy`) gets a `BIGINT` primary key whose default draws an ID from a generator; `snowflake_column(gen)` does the same for classic `Column` mappings. Pass a generator, as here, or nothing to use the registry default (see below):

```python
from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, Session

from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.sqlalchemy import snowflake_mapped_column

gen = SnowflakeGenerator(worker_ids=1)


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[int] = snowflake_mapped_column(gen)


engine = create_engine("sqlite://")
Base.metadata.create_all(engine)
with Session(engine) as session:
    session.add(Order())
    session.commit()
```

Django and Tortoise ORM (extras `django`, `tortoise`) each have a `SnowflakeField` that fills itself on insert when no value is set:

```python no-run
from django.db import models

from snowflakekit.integrations.django import SnowflakeField


class Order(models.Model):
    id = SnowflakeField(primary_key=True)
```

```python no-run
from tortoise import Model

from snowflakekit.integrations.tortoise import SnowflakeField


class Order(Model):
    id = SnowflakeField(primary_key=True)
```

The fields (and SQLAlchemy's `snowflake_column`) do not hold a generator. They look one up in a process-global registry on every insert, so a model can be declared at import time and the real generator created at startup. Register it once, before the first insert (Django: `AppConfig.ready()`; FastAPI: the lifespan):

```python
from snowflakekit import SnowflakeGenerator, new_id, set_default_generator

with SnowflakeGenerator(worker_ids=3) as gen:
    set_default_generator(gen)
    print(gen.parse(new_id()).worker_id)  # 3
```

`new_id()` also works as `default=` or `default_factory=` in any other ORM, and `override_generator(gen)` swaps the generator in tests. With nothing registered, a fallback built from `SnowflakeConfig.from_env()` is used, and it warns (`InsecureWorkerIdWarning`) when no worker ID is set, because every process would then issue worker 0. FastAPI lifespan wiring, async engines and `pydantic-settings` are covered in [docs/integrations.md](docs/integrations.md); a complete FastAPI app is in [examples/fastapi_app.py](examples/fastapi_app.py).

## Command line

The `snowflakekit` command (also `python -m snowflakekit`) generates, inspects and encodes IDs without writing code:

```bash
snowflakekit generate -n 3                        # three IDs from the default layout
snowflakekit generate --preset discord --worker-id 3 --encoding base62
snowflakekit inspect --preset discord 1325113419402694656   # time, node, worker, sequence
snowflakekit layout --preset mastodon             # bit widths and the date the layout runs out
snowflakekit encode 310931223683792896 --codec base62 --width auto
snowflakekit decode 0My4EYZEdtI --codec base62
```

The layout options (`--preset`, `--epoch-ms`, `--time-bits`, ...) are shared by `generate`, `inspect` and `layout`; `inspect` needs them, because an ID does not record its layout. Add `--json` to `generate`, `inspect`, or `layout` for machine-readable output. See the [command-line guide](docs/cli.md) for options and shell examples.

## Guides

- [Documentation index](docs/README.md)
- [Command-line guide](docs/cli.md)
- [Layouts and presets](docs/layouts.md)
- [Encodings](docs/encodings.md)
- [Choosing an ID: Snowflake, UUIDv7, ULID](docs/choosing-an-id.md)
- [Worker IDs and providers](docs/worker-ids.md)
- [Clocks, forks and fencing](docs/clock-fork-fencing.md)
- [Framework integrations: FastAPI, SQLAlchemy, Django, Tortoise, pydantic-settings](docs/integrations.md)
- [Dependency injection and `SnowflakeID`](docs/dependency-injection.md)
- [Migrating from 0.1.x](docs/migration.md)

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Participation is covered by the [Code of Conduct](CODE_OF_CONDUCT.md).

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See also [NOTICE](NOTICE). Versions before 1.0.0 (0.1.x) were released under the MIT License.

Copyright 2024-present Shudipto Trafder and contributors.
