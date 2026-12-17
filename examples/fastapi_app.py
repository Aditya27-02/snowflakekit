"""FastAPI example: generator in the lifespan, IDs returned as strings.

Run with ``uvicorn examples.fastapi_app:app`` (needs ``fastapi`` and ``uvicorn``).
"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from pydantic import BaseModel

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.integrations.pydantic import SnowflakeIDStr


class Item(BaseModel):
    """Response model; ``id`` is a string in JSON."""

    id: SnowflakeIDStr


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Create the generator at startup and close it at shutdown."""
    # Every process needs its own worker ID: set WORKER_ID per process, or
    # pass a lease provider (see docs/worker-ids.md), for example
    # AsyncRedisProvider(os.environ["REDIS_URL"]), and then call
    # "await app.state.generator.astart()" here so the first request does
    # not wait for the lease.
    app.state.generator = SnowflakeGenerator(
        SnowflakeConfig.from_env(), worker_ids=int(os.environ.get("WORKER_ID", "0"))
    )
    try:
        yield
    finally:
        await app.state.generator.aclose()


app = FastAPI(lifespan=lifespan)


@app.post("/items")
async def create_item(request: Request) -> Item:
    """Return a fresh ID; JSON carries it as a string."""
    return Item(id=await request.app.state.generator.anext_id())
