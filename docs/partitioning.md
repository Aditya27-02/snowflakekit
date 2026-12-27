---
title: Partitioning tables by Snowflake ID
description: Create monthly PostgreSQL partitions from Snowflake ID bounds, check which partitions a query reads, and retire old partitions.
---

# Partitioning tables by Snowflake ID

PostgreSQL requires the primary key of a partitioned table to include the partition key.
Partition by `created_at` and a primary key of `(id, created_at)` allows the same ID at two
different times. Partition by `id` and you can keep `id` as the primary key. Other tables can
still reference an order by its ID alone.

Use this when retention follows the time the ID was **generated**. An order imported today
with an ID from December goes into December's partition. If retention follows the import
date, use that date instead.

## Create a partition for one month

Use the same layout and epoch as the ID generator. The default layout fits in a PostgreSQL
`bigint` (see [Storing IDs in databases](storing-ids.md)). Compute the first possible ID
at the start of December and at the start of January, both in UTC.

```python
from datetime import UTC, datetime
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()
lo = config.min_id_at(datetime(2026, 12, 1, tzinfo=UTC))
hi = config.min_id_at(datetime(2027, 1, 1, tzinfo=UTC))
print(lo, hi)  # 305177365971992576 316411389805592576
```

PostgreSQL includes the `FROM` bound and excludes the `TO` bound. The same number ends
December and starts January, with no gap or overlap.

```sql
CREATE TABLE orders (
    id bigint PRIMARY KEY,
    total_cents integer NOT NULL
) PARTITION BY RANGE (id);

CREATE TABLE orders_2026_12 PARTITION OF orders
    FOR VALUES FROM (305177365971992576) TO (316411389805592576);
```

Insert into `orders`. PostgreSQL routes each row to the matching partition. With this
schema, an insert outside the months you have created fails.

## Create next month's partition ahead of time

Run this job daily with Psycopg 3 (`pip install "snowflakekit[postgres]"`) and your
usual PostgreSQL connection settings. In December it creates January's partition.
Use `min_id_at()` again for the following month, since months vary in length.

```python no-run
from datetime import UTC, datetime

import psycopg
from psycopg import sql
from snowflakekit import SnowflakeConfig


def next_month(dt: datetime) -> datetime:
    return datetime(dt.year + dt.month // 12, dt.month % 12 + 1, 1, tzinfo=UTC)


config = SnowflakeConfig()
start = next_month(datetime.now(UTC))
end = next_month(start)
statement = sql.SQL(
    "CREATE TABLE IF NOT EXISTS {} PARTITION OF orders FOR VALUES FROM ({}) TO ({})"
).format(
    sql.Identifier(start.strftime("orders_%Y_%m")),
    sql.Literal(config.min_id_at(start)),
    sql.Literal(config.min_id_at(end)),
)
with psycopg.connect() as conn:
    conn.execute(statement)
```

`IF NOT EXISTS` lets the job run again. It only checks the name, so check the bounds
separately if you change an existing partition. Schedule the job away from peak traffic
because creating a partition locks the parent table.

## Check which partitions a query reads

[Querying by time](querying-by-time.md) shows how to turn a time window into ID bounds.
For an inclusive window, pass both values from `id_range()` to `BETWEEN`.

```python
from datetime import UTC, datetime
from snowflakekit import SnowflakeConfig

lo, hi = SnowflakeConfig().id_range(
    datetime(2026, 12, 10, 9, tzinfo=UTC),
    datetime(2026, 12, 10, 11, tzinfo=UTC),
)
print(lo, hi)  # 308574752211992576 308604951204986879
```

```sql
EXPLAIN SELECT * FROM orders
WHERE id BETWEEN 308574752211992576 AND 308604951204986879;
```

With partition pruning enabled, the plan scans only `orders_2026_12`, even after you add
January. For the whole of December use `id >= :lo AND id < :hi` with the two month
bounds from the first example. Passing January 1 at midnight as the end of `id_range()`
would include the first timestamp unit of January.

## Retire old data

For a cutoff inside a partition, bind `config.min_id_at(cutoff)` as `:cutoff_id` and
delete just the older rows.

```sql
DELETE FROM orders WHERE id < :cutoff_id;
```

If the cutoff is January 1 at midnight UTC, the entire December partition has expired.
Instead of deleting rows one at a time, detach it. The rows disappear from `orders`
but remain available in a standalone table for archiving.

```sql
ALTER TABLE orders DETACH PARTITION orders_2026_12;
```

Drop the detached table only after you have finished with its data.

```sql
DROP TABLE orders_2026_12;
```

Allow for late arrivals and check referencing foreign keys before retiring a partition.
See [PostgreSQL's partition maintenance guide](https://www.postgresql.org/docs/current/ddl-partitioning.html#DDL-PARTITIONING-MAINTENANCE)
for lock requirements.
