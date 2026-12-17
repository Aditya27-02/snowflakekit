---
title: Migrating from 0.1.x to 1.0.0
description: What changed in snowflakekit 1.0.0 and how to move code written for 0.1.x.
---

# Migrating from 0.1.x to 1.0.0

1.0.0 is a major release with breaking changes. The license also changed from
MIT to Apache-2.0 for 1.0.0 onward; the 0.1.x releases stay MIT.

## What changed

| 0.1.x | 1.0.0 |
| --- | --- |
| `SnowflakeConfig(epoch=...)` | `SnowflakeConfig(epoch_ms=...)` |
| `total_bits` (a setting) | Removed. The total is derived from `time_bits`, `node_bits`, `worker_bits` and `sequence_bits`; give `sequence_bits` explicitly. |
| `await generator.generate()` | `await generator.anext_id()`, or `generator.next_id()` from sync code |
| `generator.extract_snowflake_info(id)` | `snowflakekit.parse(id, preset=...)` or `parse(id, config=...)`, which returns a `SnowflakeInfo` (UTC `datetime`, raw `timestamp_ms`) |
| `SnowflakeGenerator.encode_base62(id)` / `decode_base62(text)` | `snowflakekit.encoding.BASE62.encode(id)` / `.decode(text)` |
| Python 3.7+ | Python 3.11+ |
| none | Settings read from the `SNOWFLAKEKIT_` environment prefix (needs the `[settings]` extra for `SnowflakeSettings`) |

`next_id()` and `anext_id()` return `snowflakekit.SnowflakeID`, a `NewType` of
`int`. It is a plain `int` at runtime.

## New in 1.0.0 that you will use

`SnowflakeID` is a new type, `NewType("SnowflakeID", int)`. Use it as the key
when you register a generated ID in a dependency-injection container, so it
does not collide with other plain `int` values:

```python
from snowflakekit import SnowflakeGenerator, SnowflakeID

generator = SnowflakeGenerator(worker_ids=0)
order_id: SnowflakeID = generator.next_id()
```

Extras changed too. `pip install "snowflakekit[postgres]"` now installs
`psycopg[binary]`, and there is a new `[asyncpg]` extra for the asyncpg
provider. The new `[mysql]`, `[zookeeper]`, `[settings]`, `[sqlalchemy]`,
`[django]` and `[tortoise]` extras exist as well; `[all]` installs every one.

## The default layout changed

The default is now the Twitter layout: 41 time, 5 node, 5 worker and 12
sequence bits, signed (IDs fit in 63 bits), with the same epoch value
(`1723323246031`). 0.1.x used an unsigned layout of 39/7/5/13 bits.

IDs from the two layouts are not interchangeable. Decoding an old ID with the
new default gives wrong fields, so decode old IDs with the old config.

## Keeping the 0.1.x layout

There is no legacy preset or alias. Pass the layout explicitly:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

LEGACY = SnowflakeConfig(
    epoch_ms=1723323246031,
    time_bits=39,
    node_bits=7,
    worker_bits=5,
    sequence_bits=13,
    signed=False,
)

generator = SnowflakeGenerator(LEGACY, worker_ids=0)
new_id = generator.next_id()
print(parse(new_id, config=LEGACY))
```

Warning: this layout is unsigned 64-bit. Its IDs pass 2^63 on 2033-04-27, and
from then on they do not fit a signed 64-bit integer (PostgreSQL `BIGINT`,
Java `long`). Plan the move to the new default before then.

## Code before and after

Generating:

```python
import asyncio

from snowflakekit import SnowflakeGenerator


async def main() -> None:
    generator = SnowflakeGenerator(worker_ids=0)
    snowflake_id = await generator.anext_id()  # was: await generator.generate()
    print(snowflake_id)


asyncio.run(main())
```

Sync code can call `generator.next_id()`.

Decoding. The layout cannot be detected from an integer, so say which one:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

config = SnowflakeConfig()
snowflake_id = SnowflakeGenerator(config, worker_ids=0).next_id()

info = parse(snowflake_id, config=config)  # was: generator.extract_snowflake_info(id)
print(info.datetime, info.timestamp_ms, info.worker_id, info.sequence)
```

Base62:

```python
from snowflakekit.encoding import BASE62

text = BASE62.encode(123456789)  # was: SnowflakeGenerator.encode_base62(...)
assert BASE62.decode(text) == 123456789
```

Configuring through the environment (the prefix is `SNOWFLAKEKIT_`):

```python
import os

from snowflakekit import SnowflakeConfig

os.environ["SNOWFLAKEKIT_WORKER_ID"] = "3"
print(SnowflakeConfig.from_env().worker_id)
```
