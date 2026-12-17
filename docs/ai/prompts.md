# Prompt: use snowflakekit correctly

Paste everything below into your AI coding agent (Claude Code, Cursor, Copilot, Codex, Gemini CLI, or any other). It is self-contained.

---

You are helping me add unique, time-ordered integer IDs to a Python project with the **snowflakekit** library (PyPI: `snowflakekit`, import name `snowflakekit`). Follow these instructions exactly. If something here conflicts with what you remember about the library, trust this prompt, then the docs at https://iamsdt.github.io/snowflakekit/docs/ (full text: https://iamsdt.github.io/snowflakekit/llms-full.txt).

## What it is

snowflakekit generates Snowflake IDs: sortable integers that many processes can create without talking to each other. Thread-safe, async-capable, fork-safe, with configurable bit layouts, string encodings, worker-ID leasing and framework integrations. It is typed (`py.typed`). The core has no dependencies. Requires Python 3.11 or newer. License: Apache-2.0.

## Install

```bash
pip install snowflakekit                 # core, standard library only
pip install "snowflakekit[redis]"        # worker-ID provider extras: redis, postgres, asyncpg, mysql, zookeeper, etcd
pip install "snowflakekit[pydantic]"     # integrations: pydantic, sqlalchemy, django, tortoise, settings
pip install "snowflakekit[all]"          # everything
```

Importing a module whose extra is missing raises `MissingExtraError` that names the install command.

## Generate IDs

```python
import asyncio

from snowflakekit import SnowflakeGenerator

gen = SnowflakeGenerator()          # default layout, worker ID 0

one = gen.next_id()                 # sync; returns a SnowflakeID (a plain int at runtime)
many = gen.next_ids(100)            # sync batch; strictly increasing list
info = gen.parse(one)               # SnowflakeInfo: timestamp_ms, node_id, worker_id, sequence, datetime (UTC)
print(one, info.datetime)


async def main() -> None:
    agen = SnowflakeGenerator()
    a = await agen.anext_id()       # async; never blocks the event loop
    b = await agen.anext_ids(3)     # async batch
    print(a, b)


asyncio.run(main())
```

Rules:

- Use `next_id()` / `next_ids(n)` in sync code and `await anext_id()` / `await anext_ids(n)` in async code. One generator can serve both, from many threads and event loops; they share one lock.
- Create **one generator per process** (or per worker after fork) and reuse it. Do not create a generator per request or per call.
- `next_id()` never returns `None` and never repeats an ID. If the sequence is used up in a time unit it waits for the next one. If the clock moves back it follows the clock policy and may raise `ClockMovedBackwardsError`.
- In async code prefer the async methods. Sync `next_id()` also works there, with any provider, but a first lease acquire or a long sequence wait blocks the event loop (each warns once with a `RuntimeWarning`). Call `await gen.astart()` at startup.
- `SnowflakeID` is `NewType("SnowflakeID", int)`. Annotate IDs as `SnowflakeID` or `int`. Do not wrap or convert them.

## Layouts and presets

The default `SnowflakeConfig()` is the Twitter layout: 41 time, 5 node, 5 worker, 12 sequence bits, 1 ms units, epoch 2024. IDs are positive and fit a signed 64-bit `BIGINT` until 2094.

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, presets

# A preset: twitter, sonyflake, discord, instagram, mastodon, js_safe, bits48, bits96, bits32(epoch_ms=...) (31 bits, fits a signed 32-bit INT)
gen = SnowflakeGenerator(presets.discord(worker_id=3))

# A custom layout: 41 time / 10 worker / 12 sequence
config = SnowflakeConfig(
    epoch_ms=1_700_000_000_000,
    time_bits=41,
    node_bits=0,
    worker_bits=10,
    sequence_bits=12,
)
print(config.describe())            # bit widths, capacity, and the date the layout runs out
gen = SnowflakeGenerator(config, worker_ids=7)
```

Rules:

- The config field is `epoch_ms` (not `epoch`). `total_bits` does not exist; the total is the sum of the four widths.
- Layouts wider than 63 bits need `signed=False` and do not fit a signed `BIGINT`. For JavaScript clients either send IDs as strings or use `presets.js_safe()` (53 bits).
- **An ID does not record its layout.** Decode with the config or preset that made it: `snowflakekit.parse(some_id, config=config)` or `parse(some_id, preset="discord")`. Never guess.

## Worker IDs: the part that causes bugs

Two generators with the same (node, worker) pair can issue the same ID. Pass `worker_ids=` to `SnowflakeGenerator`; it accepts an int, a `(node, worker)` tuple, a callable, or a provider.

| Deployment | Use |
| --- | --- |
| One process | `worker_ids=0` (nothing works but warns) |
| Gunicorn/uvicorn workers, one host | `SlotProvider(directory)` (lock files, no server) |
| Kubernetes StatefulSet | `K8sOrdinalProvider()` |
| Kubernetes Deployment, autoscaling, many hosts | a lease provider on a backend you already run: `RedisProvider`, `PostgresProvider`, `MySQLProvider`, `ZooKeeperProvider`, `EtcdProvider`; in async code `AsyncRedisProvider` or `AsyncPostgresProvider` with `await gen.astart()` and `anext_id()` |
| Env var set by your tooling | `EnvProvider()` reads `SNOWFLAKEKIT_WORKER_ID` |
| Tests | `MemoryRegistry` and `FakeClock` from `snowflakekit.testing` |

```python
import tempfile

from snowflakekit import SnowflakeGenerator
from snowflakekit.providers import SlotProvider

with tempfile.TemporaryDirectory() as slots:
    with SnowflakeGenerator(worker_ids=SlotProvider(slots)) as gen:
        print(gen.worker_id, gen.next_id())
```

```python
# Registry-backed providers look the same (needs the extra and a running server):
import redis

from snowflakekit import SnowflakeGenerator
from snowflakekit.providers import RedisProvider

provider = RedisProvider(redis.Redis(), namespace="orders", ttl_s=30)
with SnowflakeGenerator(worker_ids=provider) as gen:
    print(gen.next_id())
```

Rules:

- **Lease providers must be closed**: use `with` / `async with`, or call `close()` / `aclose()`. For async providers use `await gen.astart()` at startup and `await gen.aclose()` at shutdown (a FastAPI lifespan is the natural place).
- A lease provider renews its lease in the background. If renewal fails and the lease would expire, the generator **fences itself** and raises `LeaseExpiredError` rather than issue IDs that could collide. Do not catch and ignore it. Let the request fail or restart the worker.
- Never use `HostnameHashProvider` or `PrivateIPProvider` when uniqueness must be guaranteed. They only make collisions unlikely.
- Never hard-code the same `worker_ids=N` in a config shared by several processes.

## Fork safety

A forked child (gunicorn `--preload`, `multiprocessing` with fork, Celery prefork) inherits the parent's generator. With a lease provider the child drops the parent's lease without releasing it and acquires its own. With a static worker ID (int, env, pod ordinal) the child raises `ForkedGeneratorError`. So with a pre-fork server either use a lease provider, or create the generator inside each worker after the fork (for example in gunicorn's `post_fork` hook).

## Clock policy

`SnowflakeConfig(clock_backwards=...)`: `"wait"` (default; waits up to `max_backwards_ms`, 10 ms by default), `"raise"` (fails at once) or `"logical"` (keeps issuing on a logical clock). `SnowflakeGenerator(on_clock_skew=callback)` receives each backwards step in milliseconds, outside the lock; use it for a metric. `gen.stats()` returns counters.

## Encodings

```python
from snowflakekit import SnowflakeGenerator, encoding

new_id = SnowflakeGenerator().next_id()
text = encoding.BASE62.encode(new_id)          # also BASE58, BASE36, BASE32, HEX, DECIMAL
assert encoding.BASE62.decode(text) == new_id
```

Fixed-width output sorts like the integers. Codecs are objects in `encoding.CODECS`; `encoding.get_codec("base58")` looks one up.

## Integrations

```python
from pydantic import BaseModel

from snowflakekit import SnowflakeGenerator
from snowflakekit.integrations.pydantic import SnowflakeIDStr


class Order(BaseModel):
    id: SnowflakeIDStr             # an int in Python, a string in JSON (safe for JavaScript)


with SnowflakeGenerator(worker_ids=1) as gen:
    order = Order(id=gen.next_id())
print(order.model_dump_json())
```

- SQLAlchemy: `from snowflakekit.integrations.sqlalchemy import snowflake_mapped_column, snowflake_column`; `id: Mapped[int] = snowflake_mapped_column()` (or pass a generator or registry name).
- Django: `from snowflakekit.integrations.django import SnowflakeField`; `id = SnowflakeField(primary_key=True)`.
- Tortoise ORM: `from snowflakekit.integrations.tortoise import SnowflakeField`.
- Registry: register once at startup with `set_default_generator(gen)` (Django: `AppConfig.ready()`, guarded because it can run twice; FastAPI: the lifespan). The fields, `new_id` and `id_factory(name)` look it up on every ID. Without it the fields fall back to a generator built from the environment, which uses worker 0 and warns (`InsecureWorkerIdWarning`). In tests use `override_generator(gen)`.
- Settings from the environment: `SnowflakeConfig.from_env()` reads `SNOWFLAKEKIT_*`; with the `settings` extra, `SnowflakeSettings` and `SnowflakeOptions` are pydantic models.
- FastAPI: create the generator in the lifespan, `await generator.astart()`, store it on `app.state`, `await generator.aclose()` on shutdown; return `SnowflakeIDStr` in response models.

## Command line

`snowflakekit generate -n 3`, `snowflakekit inspect --preset discord <id>`, `snowflakekit layout --preset mastodon`, `snowflakekit encode <id> --codec base62`, `snowflakekit decode <text> --codec base62`. Add `--json` for machine-readable output.

## Pitfalls to avoid

1. One generator per call or per request. Share one per process.
2. Two processes with the same worker ID. Use a provider that guarantees uniqueness.
3. Forgetting to close a lease provider. Use `with` / `async with`.
4. Decoding an ID without its layout, or with the default layout when it came from another one.
5. Sending 63-bit IDs to JavaScript as numbers. Send strings (`SnowflakeIDStr`) or use `js_safe`.
6. Using IDs as secrets. They are guessable and show the creation time.
7. Using the old 0.1.x API (`epoch=`, `await generator.generate()`, `extract_snowflake_info`, `total_bits`). It no longer exists; use the names above.
8. Treating `None` as a possible result of `next_id()`. It never returns `None`.
9. Swallowing `LeaseExpiredError` or `ForkedGeneratorError`.

## Migrating from the `snowflake-id` package

`snowflake-id` uses a fixed 41/10/12 layout and returns `None` from `next(gen)` when it cannot issue an ID. snowflakekit can use the same layout, so existing IDs stay valid, ordered and decodable.

| `snowflake-id` | snowflakekit |
| --- | --- |
| `from snowflake import SnowflakeGenerator` | `from snowflakekit import SnowflakeConfig, SnowflakeGenerator` |
| `SnowflakeGenerator(instance=7, epoch=E)` | `SnowflakeGenerator(SnowflakeConfig(epoch_ms=E, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12), worker_ids=7)` |
| `next(gen)` (may be `None`; retry loop) | `gen.next_id()` (never `None`) |
| none | `await gen.anext_id()`, `gen.next_ids(n)`, `await gen.anext_ids(n)` |
| `Snowflake.parse(id, epoch=E)` | `parse(id, config=config)` |
| `.instance`, `.seq`, `.milliseconds`, `.datetime` | `.worker_id`, `.sequence`, `.timestamp_ms`, `.datetime` (UTC, timezone-aware) |

Steps: install snowflakekit; build the config with the old epoch (`epoch_ms=0` if you never set one); replace `next(gen)` and its `None` retry loops with `next_id()`; replace `Snowflake.parse` with `parse(..., config=config)`; keep instance numbers unique while old and new code run together; then consider a worker-ID provider. The full side-by-side comparison with checked code is at https://iamsdt.github.io/snowflakekit/docs/snowflakekit-vs-snowflake-id/ . Be honest with the user about trade-offs: snowflakekit is pure Python and currently slower per single ID than `snowflake-id` (about 1.2 microseconds against about 287 nanoseconds); it adds thread safety, async, fork safety, worker-ID leasing and more layouts. If none of those matter, staying on `snowflake-id` is reasonable.

## When not to use Snowflake IDs

If the user does not need 8-byte integers, `uuid.uuid7()` (Python 3.14+) or a UUIDv7 library needs no worker IDs. See https://iamsdt.github.io/snowflakekit/docs/choosing-an-id/ .

## How to work

- Before writing code, ask or check: how many processes run, how they start (pre-fork?), whether code is async, which database column type holds the ID, and whether JavaScript reads the IDs.
- Prefer the smallest correct setup: a static ID for one process, `SlotProvider` for several processes on one host, a registry provider for a fleet.
- Write a test that creates two generators and checks that IDs are unique and increasing. Use `FakeClock` and `MemoryRegistry` from `snowflakekit.testing` for deterministic tests.
- When unsure about an API, read the docs index at https://iamsdt.github.io/snowflakekit/llms.txt instead of guessing.
