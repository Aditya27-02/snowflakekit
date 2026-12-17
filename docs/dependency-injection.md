---
title: Dependency injection
description: A framework-neutral recipe for injecting Snowflake IDs with injectq or FastAPI, using SnowflakeID as the key.
---

# Dependency injection

snowflakekit has no dependency-injection integration and no dependency on any DI library. The recipe is the same everywhere:

1. Create **one** `SnowflakeGenerator` at startup, with `await generator.astart()`.
2. Register a factory that returns `await generator.anext_id()`.
3. Close the generator at shutdown with `await generator.aclose()`.

`snowflakekit.SnowflakeID` is the key. It is a `NewType` over `int`, so a type annotation `SnowflakeID` is distinct from every other `int` your container knows about, and a handler that asks for one gets a fresh ID.

## The plain-Python part

The type and the factory work without any framework. Calling the factory yourself is also what you do in tests:

```python
import asyncio

from snowflakekit import SnowflakeGenerator, SnowflakeID

generator = SnowflakeGenerator(worker_ids=1)


async def new_id() -> SnowflakeID:
    return await generator.anext_id()


async def main() -> None:
    first = await new_id()
    second = await new_id()
    print(first < second, isinstance(first, int))
    await generator.aclose()


asyncio.run(main())
```

The generator is thread-safe and event-loop-safe (one lock guards all state), so one instance serves every request. Do not create one per request: a lease provider would then acquire and release a slot per call, and a static one would repeat its worker ID across instances.

## FastAPI

Create the generator in the lifespan, store it on `app.state`, and let a dependency read it:

```python no-run
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, Request

from snowflakekit import SnowflakeConfig, SnowflakeGenerator, SnowflakeID
from snowflakekit.providers.slots import SlotProvider


@asynccontextmanager
async def lifespan(app: FastAPI):
    generator = SnowflakeGenerator(SnowflakeConfig(), worker_ids=SlotProvider())
    await generator.astart()
    app.state.generator = generator
    yield
    await generator.aclose()


app = FastAPI(lifespan=lifespan)


async def new_id(request: Request) -> SnowflakeID:
    return await request.app.state.generator.anext_id()


@app.post("/orders")
async def create_order(order_id: Annotated[SnowflakeID, Depends(new_id)]) -> dict[str, str]:
    return {"id": str(order_id)}  # a string for JS clients; see the integrations page
```

If you build the generator at import time instead, `Depends` on a function that closes over the module-level generator works the same way. The lifespan version is preferred: a lease provider then acquires its slot before the first request and releases it on shutdown.

To return IDs from a response model, annotate the field with `SnowflakeIDStr`; see [integrations](integrations.md).

## injectq

Register an async factory for the `SnowflakeID` key with `bind_factory`. A factory is transient by default: every resolution calls `anext_id()` and returns a new ID, while the generator itself is created once at startup and closed at shutdown. An `async def` factory is resolved with `await container.aget(...)`.

```python no-run
from injectq import InjectQ

from snowflakekit import SnowflakeConfig, SnowflakeGenerator, SnowflakeID
from snowflakekit.providers.slots import SlotProvider

container = InjectQ.get_instance()

generator = SnowflakeGenerator(SnowflakeConfig(), worker_ids=SlotProvider())


async def new_id() -> SnowflakeID:
    return await generator.anext_id()


async def startup() -> None:
    await generator.astart()
    container.bind_factory(SnowflakeID, new_id)  # a factory runs on every resolution


async def handler() -> None:
    order_id = await container.aget(SnowflakeID)
    print(order_id)


async def shutdown() -> None:
    await generator.aclose()
```

Two points matter whichever container you use:

- **A factory, not an instance.** Registering `await generator.anext_id()` as a value would bind one ID forever. The binding must be a callable that runs per resolution.
- **Async resolution.** `anext_id()` is a coroutine, so resolve with `aget`. If you need a synchronous `container.get(SnowflakeID)`, register `generator.next_id` instead (after `await generator.astart()` when the provider is async, so the first lease is not acquired inside a resolution); it takes the same lock and needs no event loop, but may block briefly while waiting for the next time unit when a sequence runs out.

## Testing

Swap the generator in tests for a deterministic one:

```python
import asyncio

from snowflakekit import SnowflakeGenerator, SnowflakeID
from snowflakekit.testing import FakeClock


async def main() -> None:
    clock = FakeClock()
    generator = SnowflakeGenerator(worker_ids=1, clock=clock)

    async def new_id() -> SnowflakeID:
        return await generator.anext_id()

    first = await new_id()
    clock.advance(1)
    second = await new_id()
    print(generator.parse(second).timestamp_ms - generator.parse(first).timestamp_ms)  # 1
    await generator.aclose()


asyncio.run(main())
```
