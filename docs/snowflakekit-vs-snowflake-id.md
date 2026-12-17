---
title: "snowflakekit vs snowflake-id: comparison and migration guide"
description: Compare snowflakekit with the snowflake-id PyPI package (thread safety, async, fork safety, worker-ID leases, layouts) and migrate step by step while keeping your existing IDs ordered and unique.
---

# snowflakekit vs snowflake-id: comparison and migration guide

> snowflakekit is a thread-safe, async-ready, fork-safe alternative to the `snowflake-id` package. It can produce IDs with the same bit layout, so you can migrate without breaking the order or uniqueness of IDs you already have.

[`snowflake-id`](https://pypi.org/project/snowflake-id/) is a small, fast, dependency-free generator for the classic 41/10/12 layout. snowflakekit covers the same ground and adds what a multi-process service tends to need later: locking, an async API, fork handling, worker-ID allocation with leases and fencing, other layouts and encodings, and framework integrations.

This page was written against `snowflake-id` 1.0.2 and the `snowflakekit` 1.x API.

## Comparison

| | `snowflake-id` 1.0.2 | snowflakekit |
| --- | --- | --- |
| Thread safety | No lock in the generator; share one across threads only behind your own lock | One lock guards all state; share one generator across threads and event loops |
| Async API | None | `anext_id()` and `anext_ids()`; waits use `asyncio.sleep`, never block the loop |
| Fork safety | Not handled; a forked child repeats the parent's IDs | Child with a lease provider re-acquires a worker ID; child with a static ID raises `ForkedGeneratorError` |
| Worker-ID allocation | You pass an `instance` number and keep it unique yourself | Static providers (env, pod ordinal) and lease providers (lock file, Postgres, MySQL, Redis, ZooKeeper, etcd) with renewal and self-fencing |
| Clock moves backwards | `next()` returns `None`; you retry | Policy: `wait`, `raise` or `logical`; `ClockMovedBackwardsError`; a callback for metrics |
| Sequence used up in one millisecond | `next()` returns `None`; you retry | Waits for the next unit; never repeats an ID |
| Layouts | Fixed: 41 time, 10 instance, 12 sequence | Any widths, time unit and epoch; presets for Twitter, Discord, Instagram, Sonyflake, Mastodon, JavaScript-safe and more |
| Encodings | None | base62, base58, base36, base32, hex, with fixed-width sortable output |
| Batch API | None | `next_ids(n)`, `anext_ids(n)` |
| Decoding | `Snowflake.parse(id, epoch=...)` | `parse(id, config=...)` or `parse(id, preset=...)`, UTC `datetime` |
| Integrations | None | pydantic, SQLAlchemy, Django, Tortoise ORM, FastAPI |
| Command line | None | `snowflakekit generate`, `inspect`, `layout`, `encode`, `decode` |
| Typing | Annotated source, no `py.typed` marker | Typed, ships `py.typed`; `SnowflakeID` type |
| License | MIT | Apache-2.0 |
| Python versions | 3.8 to 3.12 (per its classifiers) | 3.11 and newer |
| Dependencies | None | None for the core; providers and integrations are extras |
| Speed, single ID | about 305 ns, with no lock | about 545 ns, thread-safe |
| Speed, 8 threads (per ID) | about 430 ns, behind your own lock | about 525 ns |
| Speed, batch (per ID) | no batch API; about 285 ns per call in a loop | 242 ns on the default layout (its limit of 4,096 IDs per ms); 13 ns with an 18-bit sequence |

The speed row is measured, not guessed: the numbers come from the [benchmarks page](benchmarks.md) (pyperf, CPython 3.13, one machine). `snowflake-id` is still faster for one ID at a time on one thread, because it takes no lock and does no checks. Once it is shared between threads behind a lock, the gap is small, and for batches snowflakekit is far faster.

## When to stay on snowflake-id

Stay where you are if all of these are true:

- One process, or processes that never share a generator and already have unique instance numbers.
- No async code, and no need to share a generator across threads (or you already wrap it in a lock).
- You never need a layout other than 41/10/12, and the IDs are not decoded anywhere but by `Snowflake.parse`.
- Per-ID speed matters more to you than any of the safety features above.
- You are on Python 3.8 to 3.10, which snowflakekit does not support.

Move when you hit the first multi-worker incident (two processes with the same instance), when you add an async service, when you need IDs in another layout, or when you want worker IDs handed out for you.

## Migrate step by step

The migration keeps IDs compatible. snowflakekit can use exactly the `snowflake-id` layout: 41 bits of time, no node field, 10 bits of instance (called `worker` here) and 12 bits of sequence. IDs from both libraries then share one number line, decode the same way and sort by time.

### 1. Install

```bash
pip install snowflakekit
```

### 2. Build a config with the same epoch and layout

`snowflake-id` takes `epoch` (milliseconds since 1970; default `0`) and `instance` (0 to 1023). The equivalent config:

```python
from snowflakekit import SnowflakeConfig

# Same bits as snowflake-id. Use the epoch you passed to SnowflakeGenerator(epoch=...).
# If you never passed one, snowflake-id used 0, and so does epoch_ms=0.
config = SnowflakeConfig(
    epoch_ms=0,
    time_bits=41,
    node_bits=0,
    worker_bits=10,
    sequence_bits=12,
)
print(config.describe())
```

With `epoch_ms=0` the 41 time bits run out in 2039. That is a property of the epoch `snowflake-id` defaults to, not of snowflakekit. If you can, plan the move to a newer epoch or the default layout (see the last step).

### 3. Replace the generator

Before:

```python no-run
from snowflake import SnowflakeGenerator

gen = SnowflakeGenerator(instance=7, epoch=1_600_000_000_000)

new_id = next(gen)          # may be None: sequence used up, or the clock stepped back
while new_id is None:       # so callers retry
    new_id = next(gen)
```

After:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

config = SnowflakeConfig(
    epoch_ms=1_600_000_000_000,   # your old epoch
    time_bits=41,
    node_bits=0,
    worker_bits=10,
    sequence_bits=12,
)
gen = SnowflakeGenerator(config, worker_ids=7)   # instance=7 becomes worker_ids=7

new_id = gen.next_id()   # never None: it waits, or raises a clear error
```

`next_id()` always returns an `int` (a `SnowflakeID`). Delete the `while ... is None` retry loops. Async code calls `await gen.anext_id()`; batches use `gen.next_ids(100)`.

### 4. Replace decoding

Before:

```python no-run
from snowflake import Snowflake

sf = Snowflake.parse(some_id, epoch=1_600_000_000_000)
sf.instance, sf.seq, sf.milliseconds, sf.datetime
```

After, checked against a real `snowflake-id` ID:

```python no-run
from snowflake import SnowflakeGenerator as Old
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

EPOCH = 1_600_000_000_000
config = SnowflakeConfig(epoch_ms=EPOCH, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12)

old = Old(7, epoch=EPOCH)
old_id = None
while old_id is None:
    old_id = next(old)

info = parse(old_id, config=config)          # decodes an ID made by snowflake-id
assert info.worker_id == 7                   # was .instance
assert info.timestamp_ms > EPOCH             # absolute Unix ms; was .milliseconds
print(info.sequence, info.datetime)          # was .seq; UTC datetime, tz-aware

new_id = SnowflakeGenerator(config, worker_ids=7).next_id()
assert parse(new_id, config=config).worker_id == 7
```

| `snowflake-id` | snowflakekit |
| --- | --- |
| `Snowflake.parse(id, epoch=e).instance` | `parse(id, config=config).worker_id` |
| `.seq` | `.sequence` |
| `.milliseconds` (timestamp plus epoch) | `.timestamp_ms` (Unix milliseconds) |
| `.datetime` (naive UTC) | `.datetime` (timezone-aware UTC) |
| `.timestamp` (milliseconds since the epoch) | `.timestamp_ms - config.epoch_ms` |

### 5. Keep instance numbers unique during the rollout

Both libraries put the instance number in the same 10 bits. Two processes with the same instance number can produce the same ID in the same millisecond, whichever library they use. During a rolling deploy where old and new code run side by side:

- give every running process a different number, or
- switch all processes at once, or
- move the new processes to a range the old ones never use.

After the migration you can stop assigning numbers by hand. A lease provider hands each process its own slot and stops issuing IDs if it loses it:

```python no-run
from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers import SlotProvider

config = SnowflakeConfig(epoch_ms=1_600_000_000_000, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12)

with SnowflakeGenerator(config, worker_ids=SlotProvider("/var/run/myapp-slots")) as gen:
    print(gen.worker_id, gen.next_id())
```

See [worker IDs](worker-ids.md) for the Redis, Postgres, MySQL, ZooKeeper, etcd and Kubernetes options.

### 6. Check ordering and uniqueness

Before you switch production traffic, run a check that mixes both generators on the same number line:

```python no-run
from snowflake import SnowflakeGenerator as Old
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

config = SnowflakeConfig(epoch_ms=0, time_bits=41, node_bits=0, worker_bits=10, sequence_bits=12)
old = Old(1)
new = SnowflakeGenerator(config, worker_ids=2)   # different instance than the old generator

ids = [next(old) for _ in range(1000)]
ids = [i for i in ids if i is not None] + new.next_ids(1000)

assert len(set(ids)) == len(ids)
assert all(parse(i, config=config).worker_id in (1, 2) for i in ids)
```

The check passes because the two generators use different worker IDs and the same bit layout.

### 7. Optional: move to the default layout later

Once nothing decodes old IDs with the legacy layout, new code can use `SnowflakeConfig()` (41 time, 5 node, 5 worker, 12 sequence, epoch 2024, IDs fit a signed 64-bit `BIGINT` until 2094). Old and new IDs are not interchangeable between layouts. The ID does not record its layout, so keep the layout and epoch next to the data. See [layouts](layouts.md).

## What you get after the move

- Share one generator across threads, event loops and framework workers.
- `await gen.anext_id()` in async services.
- Pre-fork servers (gunicorn, Celery prefork) that do not repeat IDs. See [clock, fork and fencing](clock-fork-fencing.md).
- Worker IDs from the infrastructure you already run, with renewal and self-fencing.
- Short strings for URLs with [encodings](encodings.md), and [integrations](integrations.md) for SQLAlchemy, Django, Tortoise ORM, pydantic and FastAPI.

Coming from `snowflake-id` and have a question this page does not answer? Open an issue on [GitHub](https://github.com/Iamsdt/snowflakekit/issues).
