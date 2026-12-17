---
title: Integrations
description: Using snowflakekit with FastAPI, SQLAlchemy, Django, Tortoise ORM and pydantic-settings, and when to use SnowflakeID or SnowflakeIDStr.
---

# Integrations

The core package depends on nothing. Each integration lives behind an extra and imports its framework inside the module; without the extra, importing it raises `MissingExtraError` with the `pip install` line to run.

| Integration | Extra | Module |
| --- | --- | --- |
| pydantic type for JSON-safe IDs | `snowflakekit[pydantic]` | `snowflakekit.integrations.pydantic` |
| pydantic-settings configuration | `snowflakekit[settings]` | `snowflakekit.settings` |
| SQLAlchemy columns | `snowflakekit[sqlalchemy]` | `snowflakekit.integrations.sqlalchemy` |
| Django model field | `snowflakekit[django]` | `snowflakekit.integrations.django` |
| Tortoise ORM field | `snowflakekit[tortoise]` | `snowflakekit.integrations.tortoise` |

For dependency injection with injectq or FastAPI's `Depends`, see [dependency injection](dependency-injection.md).

## `SnowflakeID` or `SnowflakeIDStr`

Two names, two jobs:

- `snowflakekit.SnowflakeID` is `NewType("SnowflakeID", int)`. It is a plain `int` at runtime and a distinct type for type checkers. Use it in annotations, function signatures and DI keys. It costs nothing and changes nothing on the wire.
- `snowflakekit.integrations.pydantic.SnowflakeIDStr` is a pydantic type. In Python it is an `int`; in JSON it is a **string**. It accepts an int or a decimal string, and rejects bools, floats, negatives and non-digit strings. Its JSON schema is a `string` with pattern `^[0-9]+$`.

Use `SnowflakeIDStr` on every model that is serialised for a JavaScript client. A JSON number above 2^53 loses precision in JavaScript (`Number.MAX_SAFE_INTEGER` is 9007199254740991), and every ID from the default layout is far above that. Use `SnowflakeID` everywhere else (database code, internal services, queues).

```python
from snowflakekit import SnowflakeGenerator, SnowflakeID

gen = SnowflakeGenerator(worker_ids=0)


def new_order_id() -> SnowflakeID:
    return gen.next_id()


order_id = new_order_id()
print(isinstance(order_id, int), order_id > 2**53)
gen.close()
```

`SnowflakeIDStr` on a pydantic model:

```python
from pydantic import BaseModel

from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.pydantic import SnowflakeIDStr


class Order(BaseModel):
    id: SnowflakeIDStr


with SnowflakeGenerator(worker_ids=1) as gen:
    order = Order(id=gen.next_id())

assert isinstance(order.id, int)
print(order.model_dump_json())  # {"id":"310931223683792896"}
assert Order.model_validate_json('{"id": "42"}').id == 42
print(Order.model_json_schema()["properties"]["id"]["type"])  # string
```

If you want a narrower JavaScript-safe ID instead, use the `js_safe` preset, which fits 53 bits; see [layouts](layouts.md).

## FastAPI and pydantic

Create the generator in the application's lifespan, so a lease provider acquires at startup and releases at shutdown, and return IDs through `SnowflakeIDStr`:

```python no-run
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.integrations.pydantic import SnowflakeIDStr
from snowflakekit.providers.slots import SlotProvider


class Order(BaseModel):
    id: SnowflakeIDStr
    total: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    generator = SnowflakeGenerator(SnowflakeConfig(), worker_ids=SlotProvider())
    await generator.astart()
    app.state.generator = generator
    yield
    await generator.aclose()


app = FastAPI(lifespan=lifespan)


@app.post("/orders")
async def create_order(total: int) -> Order:
    order_id = await app.state.generator.anext_id()
    return Order(id=order_id, total=total)  # JSON: {"id": "1234...", "total": 5}
```

`anext_id()` never blocks the event loop: a sequence wait uses `asyncio.sleep`, and a lease provider that is synchronous runs in a worker thread. `SlotProvider` is a sync provider; for an async backend use `AsyncRedisProvider` or `AsyncPostgresProvider` (see [worker IDs](worker-ids.md)). With a pre-fork server, read [clock, fork and fencing](clock-fork-fencing.md) first.

## SQLAlchemy

`snowflake_column` and `snowflake_mapped_column` return a `BigInteger` primary key whose default is `gen.next_id`. The default runs in Python at insert time, so the database needs no sequence and IDs are known before the flush.

```python
from sqlalchemy import String, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.sqlalchemy import snowflake_mapped_column

gen = SnowflakeGenerator(worker_ids=3)


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = snowflake_mapped_column(gen)
    name: Mapped[str] = mapped_column(String(80))


engine = create_engine("sqlite://")
Base.metadata.create_all(engine)
with Session(engine) as session:
    session.add_all([User(name="ada"), User(name="grace")])
    session.commit()
    ids = list(session.scalars(select(User.id).order_by(User.name)))
assert ids == sorted(ids)
print(ids)
```

For classic mappings, `snowflake_column(gen)` returns a `Column`. Both raise `ConfigError` when the generator's layout is wider than 63 bits, because the IDs would not fit a signed `BIGINT`; for those layouts use `Numeric(20)` and a callable default yourself. The generator is sync (`next_id`), which is what SQLAlchemy's default hook needs, even with an async engine.

## Django

`SnowflakeField` is a `BigIntegerField` that fills itself on insert when the value is empty. An explicit value is kept.

```python
import os

import django
from django.conf import settings

os.environ["SNOWFLAKEKIT_WORKER_ID"] = "0"  # one distinct value per process

settings.configure(  # in a real project this is your settings module
    DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}},
)
django.setup()

from django.db import connection, models

from snowflakekit.integrations.django import SnowflakeField


class Order(models.Model):
    id = SnowflakeField(primary_key=True)
    total = models.IntegerField()

    class Meta:
        app_label = "shop"


with connection.schema_editor() as editor:  # normally a migration
    editor.create_model(Order)

order = Order.objects.create(total=5)
print(order.id)  # filled on insert
assert Order.objects.create(id=42, total=1).id == 42  # an explicit value is kept
```

Without an explicit `generator=`, every field shares one module-level generator built on the first insert from `SnowflakeConfig.from_env()`. **Every process needs a distinct worker ID, and the default is 0.** If no worker or node ID is set in the environment, every gunicorn or uvicorn worker issues IDs as worker 0, so IDs collide, and the first insert emits an `InsecureWorkerIdWarning`. Set `SNOWFLAKEKIT_WORKER_ID` (and the other `SNOWFLAKEKIT_*` variables) to a different value in each process, or use a lease provider: build your own generator and pass it: build your own generator and pass it:

```python no-run
from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.django import SnowflakeField
from snowflakekit.providers.slots import SlotProvider

generator = SnowflakeGenerator(worker_ids=SlotProvider())

class Event(models.Model):
    id = SnowflakeField(primary_key=True, generator=generator)
```

The generator never appears in migrations. An async-only provider is rejected with `TypeError`, because Django calls the field synchronously.

## Tortoise ORM

`SnowflakeField` is a `BigIntField` with the same rules as the Django field: an explicit `generator=`, else a lazily created default from `SnowflakeConfig.from_env()`. It is never database-generated. The same multi-process rule applies: the default worker ID is 0, so set `SNOWFLAKEKIT_WORKER_ID` per process or pass a `generator=` built with a lease provider, or the first insert emits an `InsecureWorkerIdWarning`.

```python
import asyncio
import os

from tortoise import Model, Tortoise, fields

from snowflakekit.integrations.tortoise import SnowflakeField

os.environ["SNOWFLAKEKIT_WORKER_ID"] = "0"  # one distinct value per process


class Order(Model):
    id = SnowflakeField(primary_key=True)
    total = fields.IntField()


async def main() -> None:
    await Tortoise.init(db_url="sqlite://:memory:", modules={"models": ["__main__"]})
    await Tortoise.generate_schemas()
    try:
        order = await Order.create(total=5)
        print(order.id)
    finally:
        await Tortoise.close_connections()


asyncio.run(main())
```

A layout wider than 63 bits raises `ConfigError`; an async-only provider raises `TypeError`, since the default callable is synchronous.

## pydantic-settings

`SnowflakeOptions` is a frozen pydantic model of every `SnowflakeConfig` field, plus `worker_id_strategy` and `slot_dir`. It has no validation rules of its own: it builds the real `SnowflakeConfig`, and a `ConfigError` becomes a pydantic `ValidationError` naming the problem. `SnowflakeSettings` is the same model read from `SNOWFLAKEKIT_*` environment variables.

`worker_id_strategy` is one of `static` (the `worker_id` field), `env`, `k8s`, `ip`, `slot` or `hostname`. Registry providers (Redis, SQL, ZooKeeper, etcd) need a client and are built in code.

### Standalone

```python
import os

from snowflakekit import SnowflakeSettings

os.environ["SNOWFLAKEKIT_WORKER_ID"] = "4"
os.environ["SNOWFLAKEKIT_CLOCK_BACKWARDS"] = "logical"

settings = SnowflakeSettings()          # reads SNOWFLAKEKIT_*; also takes _env_file=".env"
config = settings.to_config()           # the validated SnowflakeConfig
print(config.worker_id, config.clock_backwards)

with settings.build_generator() as gen:
    print(gen.worker_id)
```

Tuple settings such as `order` are given as JSON: `SNOWFLAKEKIT_ORDER='["time","worker","sequence"]'`. Unknown `SNOWFLAKEKIT_*` variables are ignored. Invalid combinations fail at construction:

```python
from pydantic import ValidationError

from snowflakekit import SnowflakeOptions

try:
    SnowflakeOptions(worker_id=99)
except ValidationError as error:
    print(error.errors()[0]["msg"])  # Value error, worker_id 99 out of range 0..31
```

### Nested in your own settings

Embed `SnowflakeOptions` in your application's settings class and use a nested delimiter. Nothing here reads `SNOWFLAKEKIT_*`; your own prefix applies.

```python
import os

from pydantic_settings import BaseSettings, SettingsConfigDict

from snowflakekit import SnowflakeOptions


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="APP_", env_nested_delimiter="__")

    name: str = "orders"
    snowflake: SnowflakeOptions = SnowflakeOptions()


os.environ["APP_SNOWFLAKE__WORKER_ID"] = "3"

settings = AppSettings()
with settings.snowflake.build_generator() as gen:
    print(gen.worker_id)  # 3
```

Install: `pip install 'snowflakekit[settings]'`. Importing `snowflakekit` never imports pydantic; `SnowflakeOptions` and `SnowflakeSettings` load on first access.
