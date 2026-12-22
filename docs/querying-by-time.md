---
title: Querying by time with the ID
description: Filter, sort and paginate on the Snowflake ID instead of a created_at column, show the creation time without storing it, and check a table before dropping its created_at index.
---

# Querying by time with the ID

Many tables store a Snowflake ID and also keep a `created_at` column with its own index.
The ID already holds the creation time, so that index repeats what the primary key gives you
for free. This guide shows how to query, sort and paginate on the ID, how to show a
`created_at` without storing it, and when you still need the column.

Examples use the default layout and epoch unless a section says otherwise. Column types and
the SQL decode expression are in [Storing IDs in databases](storing-ids.md).

## Why the ID is enough

The time field sits in the highest bits of the ID, above node, worker and sequence. A larger
ID was made later, to the unit of the layout (1 ms for the default). So `ORDER BY id` is
`ORDER BY created_at`, and a time window is a range of IDs.

A primary key is already an index. A second index on `created_at` costs an extra B-tree
update on every insert, extra disk and extra memory, and answers questions the primary key
can answer.

This only holds when the ID is made at insert time (or just before it). See
[When you still need a time column](#when-you-still-need-a-time-column).

## Query a time window on the primary key

`SnowflakeConfig` turns times into ID bounds:

- `config.min_id_at(ts)` is the first possible ID in the unit that contains `ts`.
- `config.max_id_at(ts)` is the last possible ID in that unit.
- `config.id_range(start, end)` returns `(min_id_at(start), max_id_at(end))`, an inclusive
  pair.

The bounds cover every node, worker and sequence value. Pods that autoscale up and down, or
workers that change slots, do not matter: you never list them. Only the layout and the epoch
must match the ones that made the IDs, so keep one `SnowflakeConfig` in a shared module and
import it everywhere.

```python
from datetime import UTC, datetime, timedelta
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()

start = datetime(2026, 12, 1, tzinfo=UTC)
end = datetime(2026, 12, 2, tzinfo=UTC) - timedelta(milliseconds=1)
lo, hi = config.id_range(start, end)
print(lo, hi)
# SELECT * FROM orders WHERE id BETWEEN :lo AND :hi
```

### Half-open ranges for days and months

`id_range` includes the whole unit that contains the end time. If you pass midnight of the
next day as `end`, you also get every ID made in the first millisecond of that day. The
workaround above (subtract one millisecond) works for the default layout but is easy to get
wrong, and it is wrong for a layout with a coarser unit.

For calendar windows, use the start of the next window as an exclusive upper bound:

```python
from datetime import UTC, datetime
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()

lo = config.min_id_at(datetime(2026, 12, 1, tzinfo=UTC))
hi = config.min_id_at(datetime(2027, 1, 1, tzinfo=UTC))
# SELECT * FROM orders WHERE id >= :lo AND id < :hi
print(lo < hi)
```

Adjacent windows then share a boundary and never overlap or leave a gap, because
`min_id_at(jan_1)` is both the exclusive end of December and the inclusive start of January.
Use `id_range` when the end is an exact instant you want included, for example "the last 15
minutes up to now".

### A runnable check

This runs against in-memory SQLite. It inserts one row per day and selects a single day with
the half-open form.

```python
import sqlite3
from datetime import UTC, datetime, timedelta
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()
db = sqlite3.connect(":memory:")
db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)")

day = datetime(2026, 12, 1, tzinfo=UTC)
for n in range(3):
    ts = day + timedelta(days=n)
    # Midnight exactly: the case a created_at range gets wrong by one millisecond.
    ms = int(ts.timestamp() * 1000)
    db.execute("INSERT INTO orders VALUES (?, ?)", (config.compose(timestamp_ms=ms), f"day {n}"))
    last = ms + 86_399_999
    db.execute("INSERT INTO orders VALUES (?, ?)", (config.compose(timestamp_ms=last, node_id=31, worker_id=31, sequence=4095), f"end {n}"))

lo = config.min_id_at(day + timedelta(days=1))
hi = config.min_id_at(day + timedelta(days=2))
rows = db.execute("SELECT note FROM orders WHERE id >= ? AND id < ? ORDER BY id", (lo, hi)).fetchall()
print(rows)
assert rows == [("day 1",), ("end 1",)]

lo, hi = config.id_range(day, day + timedelta(days=1, hours=23, minutes=59, seconds=59, milliseconds=999))
assert len(db.execute("SELECT id FROM orders WHERE id BETWEEN ? AND ?", (lo, hi)).fetchall()) == 4
```

### ORM forms

The bounds are plain integers, so any ORM can use them. These blocks need the framework and
a real database, so they are not run by the docs tests.

SQLAlchemy:

```python no-run
from sqlalchemy import select

lo = config.min_id_at(start)
hi = config.min_id_at(end)
stmt = select(Order).where(Order.id >= lo, Order.id < hi).order_by(Order.id)
```

Django:

```python no-run
orders = Order.objects.filter(id__gte=lo, id__lt=hi).order_by("id")
```

Tortoise ORM:

```python no-run
orders = await Order.filter(id__gte=lo, id__lt=hi).order_by("id")
```

For an inclusive pair from `id_range`, use `Order.id.between(lo, hi)` in SQLAlchemy,
`filter(id__range=(lo, hi))` in Django, or `filter(id__range=[lo, hi])` in Tortoise.

## Timezones

The methods accept Unix milliseconds or timezone-aware datetimes. A naive datetime raises
`ConfigError`, because the library cannot know which zone you meant. A time before the
layout's epoch also raises `ConfigError`.

A date that comes from a user has no time or zone, so you add both. Decide which zone the
date belongs to and say so in the code:

```python
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()

d = date(2026, 12, 1)

# The UTC day.
lo = config.min_id_at(datetime.combine(d, time.min, tzinfo=UTC))
hi = config.min_id_at(datetime.combine(d + timedelta(days=1), time.min, tzinfo=UTC))

# The same date in the user's own zone.
zone = ZoneInfo("Asia/Dhaka")
lo_local = config.min_id_at(datetime.combine(d, time.min, tzinfo=zone))
hi_local = config.min_id_at(datetime.combine(d + timedelta(days=1), time.min, tzinfo=zone))
print(lo_local < lo)  # Dhaka is UTC+6, so its day starts earlier
```

"Today" depends on the zone. A report for "today" in Dhaka and one in New York cover
different ID ranges. Take the zone from the user or the tenant, not from the server. Add one
calendar day to the date, not 24 hours, so daylight saving changes do not shift the window.

## Composite indexes

A common index is `(customer_id, created_at)` for "this customer's orders in a period".
Replace it with `(customer_id, id)`:

```sql
CREATE INDEX orders_customer_id_idx ON orders (customer_id, id);

SELECT * FROM orders
WHERE customer_id = :customer_id AND id >= :lo AND id < :hi
ORDER BY id DESC;
```

The index serves the equality on `customer_id`, the time range, and the sort, in one scan.
In MySQL InnoDB every secondary index already carries the primary key, so `(customer_id)`
alone gives the same order within a customer, and an explicit `(customer_id, id)` is
harmless but redundant.

## Sorting and keyset pagination

"Newest first" is `ORDER BY id DESC`. Keyset pagination needs only the last ID shown, not a
timestamp and a tie-breaker:

```sql
-- first page
SELECT * FROM orders WHERE customer_id = :customer_id ORDER BY id DESC LIMIT 20;

-- next page: pass the last id from the previous page
SELECT * FROM orders
WHERE customer_id = :customer_id AND id < :last_id
ORDER BY id DESC LIMIT 20;
```

With `created_at` you need `ORDER BY created_at, id` and a two-column cursor, because two
rows can share a timestamp. IDs are unique, so one column is enough.

One caveat. Two IDs made in the same millisecond on different workers sort by node and
worker, not by which one arrived first. The order is exact to the unit of the layout. That
is fine for feeds and lists, but it is not strict ordering between writers. If you need that,
use a database sequence or a version column.

## Showing created_at without storing it

If people want a `created_at` in queries and dashboards, let the database compute it from the
ID. Use the default layout values below; the shift and the epoch change with your layout (see
[Storing IDs in databases](storing-ids.md)).

PostgreSQL view, which costs no storage:

```sql
CREATE VIEW orders_v AS
SELECT *, to_timestamp(((id >> 22) + 1723323246031) / 1000.0) AS created_at
FROM orders;
```

PostgreSQL 12 and later also support a generated column. Before version 18 it can only be
`STORED`, which writes 8 more bytes to every row:

```sql
ALTER TABLE orders
    ADD COLUMN created_at timestamptz
    GENERATED ALWAYS AS (to_timestamp(((id >> 22) + 1723323246031) / 1000.0)) STORED;
```

MySQL 5.7 and later, a virtual generated column (not stored). `FROM_UNIXTIME` depends on the
session time zone and is not allowed here, so build the value from a fixed date. The result
is UTC:

```sql
ALTER TABLE orders
    ADD COLUMN created_at DATETIME(3)
    GENERATED ALWAYS AS (
        DATE_ADD('1970-01-01 00:00:00.000',
                 INTERVAL ((id >> 22) + 1723323246031) * 1000 MICROSECOND)
    ) VIRTUAL;
```

Filter with the ID range, not on this column. A condition such as
`WHERE created_at >= '2026-12-01'` has to compute the value for every row and cannot use the
primary key. The column is for display, exports and ad-hoc reading.

## Checking a table before dropping created_at

Do these steps in order.

1. Check that the ID is made at insert time. If rows are imported or backfilled with
   generated IDs, their ID time is the import time.
2. Compare the stored time with the time in the ID on real data (PostgreSQL, default layout):

   ```sql
   SELECT max(abs(extract(epoch FROM created_at) * 1000 - ((id >> 22) + 1723323246031)))
          AS max_gap_ms
   FROM orders;
   ```

   A gap of a few milliseconds is normal: the ID is made in the application and `created_at`
   is set by the database or a later line of code. A large gap means imported rows or a
   clock problem on a host. Look at those rows before going on. To list them, replace
   `max(...)` with the expression and add `WHERE ... > 1000`.
3. Rewrite the queries and indexes that use `created_at` to use ID ranges, `(x, id)`
   indexes and `ORDER BY id`.
4. Deploy, watch the query plans, and keep the old index for a while.
5. Drop the index with `DROP INDEX CONCURRENTLY` (PostgreSQL) or a normal `DROP INDEX`
   during a quiet period (MySQL). Keep the column itself, or replace it with a generated
   column or view, as long as anything still reads it.

## When you still need a time column

Keep a real column, and index it if you filter on it, when:

- Rows were imported or backfilled. An ID made today for an old order says "today". Either
  keep the original date in a column, or build those IDs from the original timestamp with
  `config.compose(timestamp_ms=...)`, using a worker ID reserved for imports so they cannot
  collide with live IDs.
- The business time differs from the insert time. An order placed on Monday and entered on
  Wednesday has a Wednesday ID. Dates such as `placed_at`, `due_at` or `valid_from` are
  data, not creation time.
- You need `updated_at`. An ID is made once, so it never tells you when a row changed. Keep
  `updated_at` as a normal column, and index it only if you query on it.
- You need the time as evidence. The ID time is the generator's clock. With the `logical`
  clock-skew policy it can run slightly ahead of the wall clock after a clock step (see
  [Clocks, forks and fencing](clock-fork-fencing.md)). Millisecond accuracy is right for
  queries, but do not use it as audit or legal proof.

The layout and epoch are part of every query in this guide. Changing them for a table that
already has IDs breaks ranges, decoding and any index built on the old values.

## Public IDs

Anyone who can decode a public ID learns when the object was created, and by comparing two
IDs they can estimate how many objects you make per day or hour. For orders, invoices or
users that can be more than you want to share.

Keep the Snowflake as the primary key and show something else:

- an encoded form (see [Encodings](encodings.md)), which hides nothing from someone who
  knows the layout but stops casual reading; or
- a separate random token in its own unique column, used only in URLs and API responses.

[Choosing an ID](choosing-an-id.md) covers what the ID reveals and how it compares with
UUIDv7 and ULID.
