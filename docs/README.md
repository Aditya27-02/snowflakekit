---
title: snowflakekit documentation
description: Index of the snowflakekit guides, from layouts and encodings to worker IDs, fencing, framework integrations and migration.
---

# snowflakekit documentation

snowflakekit generates unique, time-ordered integer IDs in the Snowflake family. The core
uses only the standard library; providers and integrations are optional extras.

```python
from snowflakekit import SnowflakeGenerator

gen = SnowflakeGenerator(worker_ids=0)
print(gen.next_id())  # e.g. 310931223683792896
```

## Guides

| Guide | Read it when you want to |
|---|---|
| [Command-line guide](cli.md) | generate, inspect, and encode IDs from a shell |
| [Layouts and presets](layouts.md) | pick a bit layout, see how long it lasts, or define your own |
| [Storing IDs in databases](storing-ids.md) | pick a column type, read the timestamp in SQL, and index IDs |
| [Querying by time with the ID](querying-by-time.md) | filter, sort and paginate on the ID instead of a `created_at` index |
| [Partitioning tables by Snowflake ID](partitioning.md) | create monthly PostgreSQL partitions and retire old ones |
| [Deploying on Kubernetes](kubernetes.md) | run several replicas with Redis leases, or a StatefulSet with ordinals |
| [Encodings](encodings.md) | turn IDs into short strings (base62, base58, base36, base32, hex) and back |
| [Choosing an ID](choosing-an-id.md) | decide between Snowflake, UUIDv7 and ULID |
| [Worker IDs](worker-ids.md) | give every generator in a fleet its own worker ID |
| [Sharding by ID](sharding.md) | route reads and writes to the right database from the node bits of an ID |
| [Clocks, forks and fencing](clock-fork-fencing.md) | understand what protects uniqueness when clocks or processes misbehave |
| [Integrations](integrations.md) | use IDs with FastAPI, SQLAlchemy, Django, Tortoise ORM and pydantic; the default-generator registry (`set_default_generator`, `new_id`) |
| [Dependency injection](dependency-injection.md) | inject IDs through a DI container |
| [snowflakekit vs snowflake-id](snowflakekit-vs-snowflake-id.md) | compare it with the `snowflake-id` package and migrate from it |
| [Migrating from 0.1.x](migration.md) | upgrade an existing project |

## The short version

- `SnowflakeConfig()` is the Twitter bit layout (41 time, 5 node, 5 worker, 12 sequence)
  with a 2024 epoch. IDs fit a signed 64-bit `BIGINT` until 2094.
- `next_id()` and `anext_id()` return a `SnowflakeID`, which is a plain `int` at runtime.
- An ID does not say which layout made it. Keep the layout and epoch next to the data.
