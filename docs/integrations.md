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
| Django REST Framework | `snowflakekit[drf]` | `snowflakekit.integrations.drf` |
| Django model field | `snowflakekit[django]` | `snowflakekit.integrations.django` |
| Tortoise ORM field | `snowflakekit[tortoise]` | `snowflakekit.integrations.tortoise` |
| Default generator registry | none | `snowflakekit` (`set_default_generator`, `new_id`) |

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

from snowflakekit import SnowflakeConfig, SnowflakeGenerator, set_default_generator
from snowflakekit.integrations.pydantic import SnowflakeIDStr
from snowflakekit.providers.slots import SlotProvider


class Order(BaseModel):
    id: SnowflakeIDStr
    total: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    generator = SnowflakeGenerator(SnowflakeConfig(), worker_ids=SlotProvider())
    await generator.astart()
    set_default_generator(generator)  # ORM fields and new_id() find it here
    app.state.generator = generator
    yield
    await generator.aclose()


app = FastAPI(lifespan=lifespan)


@app.post("/orders")
async def create_order(total: int) -> Order:
    order_id = await app.state.generator.anext_id()
    return Order(id=order_id, total=total)  # JSON: {"id": "1234...", "total": 5}
```

`anext_id()` never blocks the event loop: a sequence wait uses `asyncio.sleep`, and a lease provider that is synchronous runs in a worker thread. `SlotProvider` is a sync provider; for an async backend use `AsyncRedisProvider` or `AsyncPostgresProvider` (see [worker IDs](worker-ids.md)). `set_default_generator` makes the same generator available to ORM fields and `new_id()` (see [the generator registry](#the-generator-registry)). With a pre-fork server, read [clock, fork and fencing](clock-fork-fencing.md) first.

## The generator registry

ORM models are declared at import time. The real generator, with a lease provider such as Redis, is only created at app startup. So a field never holds a generator. It looks one up in a process-global registry each time it needs an ID.

```python
from snowflakekit import SnowflakeGenerator, new_id, set_default_generator

with SnowflakeGenerator(worker_ids=3) as gen:
    set_default_generator(gen)  # at startup, before the first insert
    print(gen.parse(new_id()).worker_id)  # 3
```

- `set_default_generator(gen, name="default", replace=False)` registers a generator. It is set-once. A second, different open generator under the same name raises `RuntimeError`, unless you pass `replace=True`. Registering the same object again does nothing. A generator that was closed counts as not registered *for `set_default_generator`*, so a lifespan that creates, registers and closes a generator can run again in the same process. `get_generator()` is different: it still returns the closed generator, and `new_id()` then raises `RuntimeError` instead of falling back. Register the next generator before the next ID is needed.
- `get_generator(name="default")` returns it. With nothing registered, the name `"default"` builds one shared fallback from `SnowflakeConfig.from_env()`. Any other name raises `LookupError`.
- `new_id()` takes no arguments, so it works as `default=` or `default_factory=` in any ORM or dataclass. `id_factory("orders")` does the same for a named generator.

**The safety latch.** Once `get_generator()` has handed out the environment fallback (any call does, even if no ID was issued from it yet), `set_default_generator` for `"default"` raises `RuntimeError`, because IDs from the fallback may carry a different worker ID. Call `set_default_generator` at startup, before the first insert. If you really want the switch, pass `replace=True`.

**Named generators.** Register more than one generator with `name=`, and point a field at one with `generator="orders"`.

**Tests.** `override_generator(gen)` is a context manager. While it is active, `get_generator()` returns `gen`. Overrides nest and the previous state comes back on exit. It does not close `gen`. It is process-global, not a `ContextVar`, because test clients run the app in another thread. `reset_generators()` clears everything and is meant for tests.

```python
from snowflakekit import SnowflakeGenerator, new_id, override_generator

with SnowflakeGenerator(worker_ids=9) as test_gen, override_generator(test_gen):
    assert test_gen.parse(new_id()).worker_id == 9
```

Why not a `ContextVar`? A value set in a Starlette or FastAPI lifespan is not visible in the request handlers. Fork needs nothing special, because the generator has its own fork hook.

## SQLAlchemy

`snowflake_column` and `snowflake_mapped_column` return a `BigInteger` primary key. The default runs in Python at insert time, so the database needs no sequence and IDs are known before the flush. With no argument, the default looks the generator up in the registry on every insert. You can also pass a generator object or a registry name.

```python
from sqlalchemy import String, create_engine, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from snowflakekit import SnowflakeGenerator, set_default_generator
from snowflakekit.integrations.sqlalchemy import snowflake_mapped_column


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = snowflake_mapped_column()  # no generator yet
    name: Mapped[str] = mapped_column(String(80))


engine = create_engine("sqlite://")
Base.metadata.create_all(engine)

with SnowflakeGenerator(worker_ids=3) as gen:
    set_default_generator(gen)  # normally at app startup
    with Session(engine) as session:
        session.add_all([User(name="ada"), User(name="grace")])
        session.commit()
        ids = list(session.scalars(select(User.id).order_by(User.name)))
assert ids == sorted(ids)
print(ids)
```

For classic mappings, `snowflake_column()` returns a `Column`. Both raise `ConfigError` when the layout is wider than 63 bits, because the IDs would not fit a signed `BIGINT`; for those layouts use `Numeric(20)` and a callable default yourself. The generator is used through sync `next_id()`, which is what SQLAlchemy's default hook needs, even with an async engine.

## Django

`SnowflakeField` is a `BigIntegerField` that fills itself on insert when the value is empty. An explicit value is kept. Register the generator in `AppConfig.ready()`:

```python no-run
from django.apps import AppConfig

from snowflakekit import SnowflakeGenerator, set_default_generator
from snowflakekit.providers.slots import SlotProvider


class ShopConfig(AppConfig):
    name = "shop"
    _registered = False

    def ready(self) -> None:
        if ShopConfig._registered:  # ready() can run more than once
            return
        ShopConfig._registered = True
        set_default_generator(SnowflakeGenerator(worker_ids=SlotProvider()))
```

`ready()` can run more than once in a process (some test runners and reloaders do this). A second, different open generator would raise `RuntimeError`, so guard the call as above. `set_default_generator(gen, replace=True)` also works, but it leaves the replaced generator open (and its lease held) until you close it yourself, so prefer the guard.

The field takes `generator=` as a generator object, a registry name (`"orders"`), or nothing for the registry default. It is looked up on every insert. The generator and the name never appear in migrations.

```python
import os

import django
from django.conf import settings

settings.configure(  # in a real project this is your settings module
    DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}},
)
django.setup()

from django.db import connection, models

from snowflakekit import SnowflakeGenerator, set_default_generator
from snowflakekit.integrations.django import SnowflakeField


class Order(models.Model):
    id = SnowflakeField(primary_key=True)
    total = models.IntegerField()

    class Meta:
        app_label = "shop"


with connection.schema_editor() as editor:  # normally a migration
    editor.create_model(Order)

with SnowflakeGenerator(worker_ids=3) as gen:
    set_default_generator(gen)  # normally in AppConfig.ready()
    order = Order.objects.create(total=5)
    assert gen.parse(order.id).worker_id == 3
    assert Order.objects.create(id=42, total=1).id == 42  # an explicit value is kept
```

If you register nothing, the registry builds a fallback from `SnowflakeConfig.from_env()` on the first insert. **Every process needs a distinct worker ID, and the default is 0.** With no worker or node ID in the environment, every gunicorn or uvicorn worker issues IDs as worker 0, so IDs collide, and the first insert emits an `InsecureWorkerIdWarning`. Register a generator with a lease provider, or set `SNOWFLAKEKIT_WORKER_ID` to a different value in each process.

The generator may use an async provider. Django calls the field synchronously, and `next_id()` handles that.

## Django REST Framework

Install `snowflakekit[drf]`. A JavaScript client can round the JSON number
`9007199254740993` to `9007199254740992`. Use `SnowflakeIDField` to send the
digits as a string and get an integer back in `validated_data`.

```python
from django.conf import settings
settings.configure(USE_I18N=False)

from rest_framework import serializers
from snowflakekit.integrations.drf import SnowflakeIDField

class OrderSerializer(serializers.Serializer):
    id = SnowflakeIDField()

payload = OrderSerializer({"id": 9007199254740993}).data
assert payload["id"] == "9007199254740993"
order = OrderSerializer(data=payload)
order.is_valid(raise_exception=True)
assert order.validated_data["id"] == 9007199254740993
```

The default layout uses 63 bits. Pass `SnowflakeIDField(config=your_config)`
for a different layout. Input can be a non-negative integer or an ASCII digit
string no longer than the layout's largest ID. Floats, booleans, signs and
out-of-range values fail validation.

## Tortoise ORM

`SnowflakeField` is a `BigIntField` with the same rules as the Django field: `generator=` is an object, a registry name or `None`, and it is resolved on every ID. It is never database-generated. Declare the model with no generator and register the real one in the FastAPI lifespan:

```python no-run
from contextlib import asynccontextmanager

from fastapi import FastAPI
from tortoise import Model, fields
from tortoise.contrib.fastapi import RegisterTortoise

from snowflakekit import SnowflakeGenerator, set_default_generator
from snowflakekit.integrations.tortoise import SnowflakeField
from snowflakekit.providers.slots import SlotProvider


class Order(Model):
    id = SnowflakeField(primary_key=True)  # no generator at import time
    total = fields.IntField()


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with SnowflakeGenerator(worker_ids=SlotProvider()) as gen:
        set_default_generator(gen)
        async with RegisterTortoise(app, db_url="sqlite://:memory:", modules={"models": ["__main__"]}):
            yield


app = FastAPI(lifespan=lifespan)
```

When the lifespan ends, the generator closes and counts as not registered, so a test client can start the app again in the same process. A runnable version:

```python
import asyncio

from tortoise import Model, Tortoise, fields

from snowflakekit import SnowflakeGenerator, set_default_generator
from snowflakekit.integrations.tortoise import SnowflakeField


class Order(Model):
    id = SnowflakeField(primary_key=True)
    total = fields.IntField()


async def main() -> None:
    await Tortoise.init(db_url="sqlite://:memory:", modules={"models": ["__main__"]})
    await Tortoise.generate_schemas()
    try:
        async with SnowflakeGenerator(worker_ids=3) as gen:
            set_default_generator(gen)
            order = await Order.create(total=5)
            assert gen.parse(order.id).worker_id == 3
            print(order.id)
    finally:
        await Tortoise.close_connections()


asyncio.run(main())
```

If you register nothing, the fallback built from the environment is used, with the same multi-process rule: the default worker ID is 0, so register a generator or set `SNOWFLAKEKIT_WORKER_ID` per process, or the first insert emits an `InsecureWorkerIdWarning`. A layout wider than 63 bits raises `ConfigError`.

## Any other ORM

Use `snowflakekit.new_id` as the default factory. It reads the registry on every call.

```python
from dataclasses import dataclass, field

from snowflakekit import SnowflakeGenerator, SnowflakeID, new_id, set_default_generator


@dataclass
class Event:
    id: SnowflakeID = field(default_factory=new_id)


with SnowflakeGenerator(worker_ids=2) as gen:
    set_default_generator(gen)
    assert gen.parse(Event().id).worker_id == 2
```

For a named generator use `id_factory("orders")`.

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
