---
name: snowflakekit
description: Generate unique, time-ordered Snowflake IDs in Python with the snowflakekit library. Use when adding distributed IDs, BIGINT primary keys, worker-ID allocation, async or multi-process ID generation, or when migrating from the snowflake-id package.
---

# snowflakekit

Snowflake IDs for Python: sortable integers that many processes generate without coordination. Python 3.11+, typed, core has no dependencies. Docs: https://iamsdt.github.io/snowflakekit/docs/ . Full docs in one file: https://iamsdt.github.io/snowflakekit/llms-full.txt .

Install the core with `pip install snowflakekit`. Add an extra only when needed: `redis`, `postgres`, `asyncpg`, `mysql`, `zookeeper`, `etcd` (worker-ID providers); `pydantic`, `sqlalchemy`, `django`, `tortoise`, `settings` (integrations); `all`.

## Workflow

1. **Ask or inspect**: how many processes, pre-fork server or not, sync or async code, database column type, JavaScript consumers.
2. **Pick a worker-ID source** (the main correctness decision):
   - one process: `worker_ids=0` (nothing works but warns)
   - several processes, one host: `SlotProvider(directory)`
   - Kubernetes StatefulSet: `K8sOrdinalProvider()`
   - a fleet or autoscaling: a lease provider on a backend already in use (`RedisProvider`, `PostgresProvider`, `MySQLProvider`, `ZooKeeperProvider`, `EtcdProvider`, or async `AsyncRedisProvider`, `AsyncPostgresProvider`)
   - tests: `MemoryRegistry` and `FakeClock` from `snowflakekit.testing`
3. **Create one generator per process** at startup and share it. Close it at shutdown (`with`, `async with`, `close()` or `aclose()`); for async providers call `await gen.astart()` first.
   - ORM models (Django, Tortoise, SQLAlchemy): register the generator once at startup with `set_default_generator(gen)` (Django: `AppConfig.ready()`, guarded because it can run twice; FastAPI: lifespan). Fields and `new_id` / `id_factory(name)` look it up on every ID; without it they use worker 0 and warn. Tests: `override_generator(gen)`.
4. **Generate**: `gen.next_id()`, `gen.next_ids(n)` in sync code; `await gen.anext_id()`, `await gen.anext_ids(n)` in async code.
5. **Store and expose** the ID: `BIGINT` for 63-bit layouts; send to JavaScript as a string (`SnowflakeIDStr`) or use `presets.js_safe()`.
6. **Test**: two generators, many IDs, assert unique and increasing.

## Minimal code

```python
from snowflakekit import SnowflakeGenerator

gen = SnowflakeGenerator()            # default layout: 41 time, 5 node, 5 worker, 12 sequence
new_id = gen.next_id()                # a SnowflakeID (plain int)
print(gen.parse(new_id).datetime)     # decode with the same generator
```

```python
import asyncio

from snowflakekit import SnowflakeGenerator


async def main() -> None:
    gen = SnowflakeGenerator()
    print(await gen.anext_id(), await gen.anext_ids(2))


asyncio.run(main())
```

Custom layout and presets:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, presets

config = SnowflakeConfig(epoch_ms=1_700_000_000_000, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12)
gen = SnowflakeGenerator(config, worker_ids=7)
discord = SnowflakeGenerator(presets.discord(worker_id=3))
```

Encoding: `from snowflakekit import encoding`; `encoding.BASE62.encode(id)` and `.decode(text)` (also `BASE58`, `BASE36`, `BASE32`, `HEX`).

## Rules

- The config field is `epoch_ms`. There is no `total_bits`. The old 0.1.x API (`epoch=`, `generate()`, `extract_snowflake_info`) is gone.
- An ID does not record its layout. Decode with `snowflakekit.parse(id, config=config)` or `parse(id, preset="...")`.
- Never give two running processes the same worker ID. Do not use `HostnameHashProvider` or `PrivateIPProvider` when uniqueness must be guaranteed.
- `next_id()` never returns `None` and never repeats. It waits when the sequence is used up.
- Static worker IDs raise `ForkedGeneratorError` in a forked child. With a pre-fork server use a lease provider or create the generator after the fork.
- `LeaseExpiredError` means the generator fenced itself to avoid duplicates. Do not swallow it.
- Do not use IDs as secrets. They leak the creation time.
- If 8-byte integers are not needed, `uuid.uuid7()` (Python 3.14+) is simpler: no worker IDs.

## Migrating from `snowflake-id`

`snowflake-id` (`from snowflake import SnowflakeGenerator`) uses 41 time / 10 instance / 12 sequence bits and returns `None` from `next(gen)` when it cannot issue an ID. Use this config to stay bit-compatible:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

config = SnowflakeConfig(epoch_ms=0, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12)  # epoch_ms = the old epoch
gen = SnowflakeGenerator(config, worker_ids=7)    # was SnowflakeGenerator(instance=7)
new_id = gen.next_id()                            # was next(gen), with retries on None
info = parse(new_id, config=config)               # was Snowflake.parse(id, epoch=...)
print(info.worker_id, info.sequence, info.timestamp_ms)   # was .instance, .seq, .milliseconds
```

Keep instance numbers unique while old and new code run side by side. Be honest about trade-offs: snowflakekit is slower for a single ID on one thread (about 1.2 microseconds against about 287 nanoseconds) and adds thread safety, async, fork safety, worker-ID leasing and more layouts. Guide: https://iamsdt.github.io/snowflakekit/docs/snowflakekit-vs-snowflake-id/ .

## Command line

`snowflakekit generate -n 3`, `snowflakekit inspect --preset discord <id>`, `snowflakekit layout --preset mastodon`, `snowflakekit encode <id> --codec base62`, `snowflakekit decode <text> --codec base62`, with `--json` for machine output.
