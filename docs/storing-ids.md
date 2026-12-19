---
title: Storing Snowflake IDs in databases
description: Which column type fits each layout in PostgreSQL, MySQL and SQLite, how to read the timestamp out of an ID in SQL, and why time-ordered IDs suit B-tree indexes.
---

# Storing Snowflake IDs in databases

An ID is one integer, so it is stored in one integer column. The column has to be wide
enough for the layout you chose.

## Column types

The default layout (and the `twitter`, `sonyflake`, `js_safe` and `bits48` presets) is at
most 63 bits and always positive, so it fits a signed 64-bit integer.

| Layout | Bits | PostgreSQL | MySQL | SQLite |
|---|---|---|---|---|
| default, `twitter`, `sonyflake`, `js_safe`, `bits48` | 63 or fewer | `BIGINT` | `BIGINT` | `INTEGER` |
| `bits32` | 31 | `INTEGER` | `INT` | `INTEGER` |
| `discord`, `instagram`, `mastodon` (unsigned 64-bit) | 64 | `NUMERIC(20, 0)` | `BIGINT UNSIGNED` | `TEXT` |
| `bits96` | 96 | `TEXT` or `BYTEA` | `CHAR(29)` or `BINARY(12)` | `TEXT` or `BLOB` |

Notes.

- PostgreSQL has no unsigned integer. A 64-bit unsigned ID above `2**63 - 1` overflows
  `BIGINT`, so use `NUMERIC(20, 0)`, or pick a layout of 63 bits or fewer.
- SQLite `INTEGER` is a signed 64-bit integer. A larger value is stored as a float and loses
  digits, so keep unsigned 64-bit IDs as `TEXT`.
- `BIGINT` also fits the unsigned presets until their IDs pass `2**63 - 1`
  (Discord: 2084-09-06, Instagram: 2046-06-27). `SnowflakeConfig.describe()` reports the date as
  `int64_safe_until`; see [Layouts and presets](layouts.md).
- A 96-bit ID is not a database integer. `CHAR(29)` holds its decimal digits (at most 29), and
  `BINARY(12)` holds `value.to_bytes(12, "big")`.
- The database does not know the layout. Store the preset name and `epoch_ms` next to the data
  (or in one shared config module) and never change them once IDs exist.
- Send IDs to JavaScript as strings; a 63-bit ID does not survive `JSON.parse`. Only
  `js_safe` (53 bits) does.

## Reading the timestamp in SQL

With the default layout, the lowest 22 bits are node (5), worker (5) and sequence (12). Shift
them away and add the epoch to get the creation time in milliseconds since 1970:

```
unix_ms = (id >> 22) + epoch_ms
```

`epoch_ms` is `1723323246031` unless you set your own. The shift changes with the layout:
it is `node_bits + worker_bits + sequence_bits`. For `twitter` and the default it is 22.

PostgreSQL:

```sql
SELECT id, to_timestamp(((id >> 22) + 1723323246031) / 1000.0) AS created_at FROM orders;
```

MySQL (the result is in the session time zone):

```sql
SELECT id, FROM_UNIXTIME(((id >> 22) + 1723323246031) / 1000) AS created_at FROM orders;
```

SQLite:

```sql
SELECT id, datetime(((id >> 22) + 1723323246031) / 1000, 'unixepoch') AS created_at FROM orders;
```

The next block checks the SQLite expression against `parse()`:

```python
import sqlite3

import snowflakekit
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

config = SnowflakeConfig()
snowflake_id = SnowflakeGenerator(config, worker_ids=0).next_id()

shift = config.node_bits + config.worker_bits + config.sequence_bits
assert shift == 22

db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
db.execute("INSERT INTO orders VALUES (?)", (snowflake_id,))
(created_at,) = db.execute(
    "SELECT datetime(((id >> ?) + ?) / 1000, 'unixepoch') FROM orders",
    (shift, config.epoch_ms),
).fetchone()

info = snowflakekit.parse(snowflake_id, config=config)
assert created_at == info.datetime.strftime("%Y-%m-%d %H:%M:%S")
print(created_at)
```

A layout with a time unit longer than 1 ms (`sonyflake`, `bits32`, `bits48`) needs
`(id >> shift) * time_unit_ms + epoch_ms`, and `shift` counts every bit below the time field.
When in doubt, decode in Python with `snowflakekit.parse`.

## Indexes

The time field is the most significant part of the ID, so a newer ID is almost always larger
than an older one, whichever generator made it. For a B-tree primary key or index that means:

- New rows are appended near the right edge of the index, like an auto-increment column.
  A random key such as UUIDv4 lands anywhere in the tree, which splits pages and keeps
  the whole index hot in cache.
- `ORDER BY id` is creation order to the millisecond. Two IDs made in the same millisecond
  (by different generators) are ordered by their node and worker fields, not by which one
  was made first.
- Range queries on time work on the primary key: turn the start and end times into IDs with
  `config.compose()` and use `WHERE id >= :low AND id < :high`.
- The right edge is also where every insert goes. A write-heavy table can make that page a
  hotspot, which is the same trade-off an auto-increment key has.

```python
from datetime import datetime, timezone

from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()
day_start = int(datetime(2026, 12, 19, tzinfo=timezone.utc).timestamp() * 1000)
low = config.compose(timestamp_ms=day_start)
high = config.compose(timestamp_ms=day_start + 24 * 60 * 60 * 1000)

inside = config.compose(timestamp_ms=day_start + 1000, worker_id=3)
assert low <= inside < high
assert config.compose(timestamp_ms=day_start - 1000) < low
```

This only holds when `time` is first in the layout's `order`. A custom order that puts another
field first sorts by that field instead.
