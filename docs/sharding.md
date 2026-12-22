---
title: Sharding by ID
description: Use the node bits of a Snowflake ID as a shard number, so any service can route a read or write to the right database from the ID alone.
---

# Sharding by ID

A Snowflake ID carries a node field. If you treat that field as a shard number, the ID
itself says which database holds the row. A service that has only an ID, from a URL, a
queue message or a foreign key, can pick the database with no lookup table and no extra
query.

Instagram described this scheme for its photo IDs: a time field, a logical shard field and a
sequence field in one 64-bit integer. snowflakekit has a preset for that layout,
`SnowflakeConfig.instagram()` (41 time, 13 node, 10 sequence bits). This guide uses the same
idea with a layout you choose.

## The idea

- The **node bits** hold the logical shard number.
- The **worker bits** tell the generators inside one shard apart, so two processes that write
  to the same shard never issue the same ID.
- The **time** and **sequence** bits work as usual, so IDs stay roughly time-ordered within
  a shard.

Writing: pick the shard for the new row, then use a generator whose node ID is that shard.
Reading: `parse(id).node_id` gives the shard, and a small mapping gives the database.

## When to shard by ID

Do it when one database no longer fits the load or the data, and most reads are by ID or by
the owner of the row (a user or a tenant). Do not do it earlier: a single database with good
indexes goes a long way, and every shard adds operations work. Queries that span all shards
(global lists, joins across owners) become fan-out queries, so decide the shard key with
those in mind.

## Choosing the layout

The default layout has 5 node bits, so 32 shards (node IDs 0 to 31), and 5 worker bits, so
32 generators per shard. More shards need more node bits. Bits come from somewhere, so each
one costs something else:

| Change | Gain | Cost |
|---|---|---|
| +1 node bit | twice as many shards | one bit less for worker, sequence or time |
| +1 worker bit | twice as many generators per shard | same |
| +1 sequence bit | twice as many IDs per time unit per generator | same |

Pick worker and sequence bits for the busiest shard: it needs enough worker IDs for all
processes that write to it at once, and enough IDs per millisecond for its peak write rate.
Check the result with `config.describe()` and see [layouts](layouts.md) for the lifetime
and throughput arithmetic.

Two rules of thumb:

- **Use more logical shards than physical databases.** Start with, say, 256 logical shards
  on 4 databases. A small mapping from logical shard to database lets you move a logical
  shard to a new machine later without touching any ID. A layout with as many shards as
  databases cannot be split without rewriting IDs.
- **Leave room.** Node bits are hard to add later (see the pitfalls below), so size them for
  the largest number of logical shards you expect to need.

This guide uses 41 time, 8 node, 4 worker and 10 sequence bits: 256 logical shards, 16
generators per shard, 1,024 IDs per millisecond per generator, and a 63-bit signed ID.

```python
from snowflakekit import SnowflakeConfig

CONFIG = SnowflakeConfig(
    node_bits=8,
    worker_bits=4,
    sequence_bits=10,
)
SHARD_COUNT = CONFIG.max_node_id + 1
assert SHARD_COUNT == 256
assert CONFIG.max_worker_id + 1 == 16
assert CONFIG.total_bits == 63
```

The instagram preset puts everything in the node field (13 bits, 8,192 shards) and has no
worker bits. That works when one generator owns each shard at a time. If several processes
write to a shard, you need worker bits as well, and a custom layout like the one above.

## Mapping logical shards to databases

Keep the mapping in code or configuration, not in the ID:

```python
DATABASES = {"db-a": [], "db-b": [], "db-c": [], "db-d": []}  # stand-ins for connections

SHARD_TO_DATABASE = {shard: f"db-{'abcd'[shard % 4]}" for shard in range(256)}
```

To move shard 17 to another machine, copy its rows (the IDs do not change), then point
`SHARD_TO_DATABASE[17]` at the new database.

## Generating IDs for a shard

A generator takes its node and worker ID from `worker_ids`. A `(node_id, worker_id)` tuple
sets both. Every service instance that writes to shard N builds a generator with node ID N:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

CONFIG = SnowflakeConfig(node_bits=8, worker_bits=4, sequence_bits=10)

# One generator per shard this process writes to. Worker 0 is fine when this
# is the only process writing to those shards.
generators = {
    shard: SnowflakeGenerator(CONFIG, worker_ids=(shard, 0)) for shard in range(4)
}

new_id = generators[3].next_id()
assert generators[3].parse(new_id).node_id == 3
```

A generator is bound to one shard, so keep one per shard and look it up by shard number.

### Several processes per shard

When many processes write to the same shard (gunicorn workers, autoscaled pods), each needs
its own worker ID within that shard. Fix the node and lease the worker with a
`CompositeProvider`. A `StaticProvider` supplies the shard, and a lease provider supplies a
unique worker ID. The other lease backends in [worker IDs](worker-ids.md) work the same
way. The `SlotProvider` below uses lock files:

```python posix
import tempfile

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.base import StaticProvider
from snowflakekit.providers.composite import CompositeProvider
from snowflakekit.providers.slots import SlotProvider

CONFIG = SnowflakeConfig(node_bits=8, worker_bits=4, sequence_bits=10)
SHARD = 17

with tempfile.TemporaryDirectory() as lock_dir:
    provider = CompositeProvider(
        node=StaticProvider(SHARD, 0),
        worker=SlotProvider(lock_dir, target="worker"),
    )
    with SnowflakeGenerator(CONFIG, worker_ids=provider) as gen:
        info = gen.parse(gen.next_id())
        assert (info.node_id, info.worker_id) == (SHARD, 0)
```

The worker lease must be scoped to the shard: processes on shard 17 compete only with each
other for worker slots. Use a separate lock directory, namespace or key prefix per shard.

## Routing a read

With the layout, the ID alone is enough:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, parse

CONFIG = SnowflakeConfig(node_bits=8, worker_bits=4, sequence_bits=10)
SHARD_TO_DATABASE = {shard: f"db-{'abcd'[shard % 4]}" for shard in range(256)}
DATABASES: dict[str, dict[int, str]] = {name: {} for name in "db-a db-b db-c db-d".split()}

generators = {s: SnowflakeGenerator(CONFIG, worker_ids=(s, 0)) for s in range(256)}


def database_for(row_id: int) -> dict[int, str]:
    shard = parse(row_id, config=CONFIG).node_id
    return DATABASES[SHARD_TO_DATABASE[shard]]


def insert(shard: int, body: str) -> int:
    row_id = int(generators[shard].next_id())
    database_for(row_id)[row_id] = body
    return row_id


def get(row_id: int) -> str:
    return database_for(row_id)[row_id]


first = insert(5, "hello")
second = insert(6, "world")
assert get(first) == "hello" and get(second) == "world"
assert first in DATABASES["db-b"]  # shard 5 maps to db-b
assert second in DATABASES["db-c"]  # shard 6 maps to db-c
```

With a SQL database the same function returns a connection or pool instead of a dict.
Parsing an ID is a few shifts and masks, so it costs far less than a network call.

## Choosing the shard for a new row

The ID cannot choose the shard for you. Pick a shard key, usually the tenant or the user who
owns the row, and map it to a shard number the same way every time. Use a stable hash, not
Python's built-in `hash()`, which changes between processes:

```python
import hashlib

SHARD_COUNT = 256


def shard_for_owner(owner_id: int) -> int:
    digest = hashlib.blake2b(str(owner_id).encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") % SHARD_COUNT


assert shard_for_owner(42) == shard_for_owner(42)
assert 0 <= shard_for_owner(42) < SHARD_COUNT
```

Then generate the ID with that shard's generator, as in `insert` above. All of one owner's
rows land in one shard, so most queries touch one database.

Co-locate child rows with their parent. A comment, an order line or an attachment should be
generated on the parent's shard: take the shard from the parent's ID with
`parse(parent_id, config=CONFIG).node_id` and use that generator. Then a join between parent
and child stays inside one database.

## Time-range queries inside a shard

IDs sort by time, so a time window is an ID range on the primary key. `SnowflakeConfig.id_range()`
returns inclusive bounds that cover every node, worker and sequence in the window; it takes
timezone-aware datetimes or Unix milliseconds (see [Layouts and presets](layouts.md#querying-by-time)):

```python
import datetime as dt

from snowflakekit import SnowflakeConfig, SnowflakeGenerator

CONFIG = SnowflakeConfig(node_bits=8, worker_bits=4, sequence_bits=10)
SHARD = 9

gen = SnowflakeGenerator(CONFIG, worker_ids=(SHARD, 3))
before = dt.datetime.now(dt.UTC) - dt.timedelta(seconds=1)
row_id = gen.next_id()
after = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=1)

lo, hi = CONFIG.id_range(before, after)
assert lo <= row_id <= hi
# SELECT * FROM events WHERE id BETWEEN :lo AND :hi
```

The time field is the most significant part of the ID, so `BETWEEN lo AND hi` is a range scan
on the primary key. The bounds cover all shards, which is what you want when you query one
shard's database: it holds only its own shards' rows. If a database holds several logical
shards and you need one of them, also check the node bits, for example
`AND (id >> 14) & 255 = :shard` for this layout (the shift is `worker_bits + sequence_bits`).

## Pitfalls

- **Node IDs must be unique per shard and stable.** Two shards sharing a node ID, or a
  shard whose number changes, route rows to the wrong database. Treat the shard number as
  part of the row's identity.
- **Worker IDs must be unique within a shard.** Two live generators with the same node and
  worker ID can issue the same ID. See [worker IDs](worker-ids.md) and
  [clocks, forks and fencing](clock-fork-fencing.md).
- **Do not change the layout later.** An ID does not say which layout made it. If you move
  a bit from the worker field to the node field, old IDs decode to the wrong shard. Keep the
  layout and epoch next to the data, and size the node field for the future.
- **Resharding moves logical shards, not IDs.** Splitting one hot database means copying some
  logical shards to a new one and updating the mapping. The IDs stay as they are. You cannot
  split one logical shard in two without a new ID for each moved row, so make the logical
  shards small enough at the start.
- **Hot shards stay hot.** A very large tenant that hashes to one shard loads that shard
  alone. Give such tenants a dedicated logical shard, chosen by hand in your owner-to-shard
  function.
- **Cross-shard queries need fan-out.** Global ordering by ID is by time first, so merging
  results from several shards by ID gives a time-ordered list, but each shard must be
  queried.
- **UUIDv7 cannot do this.** Its non-time bits are random, so the ID says nothing about where
  the row lives. You would need a lookup table, or a shard prefix in a separate column. See
  [choosing an ID](choosing-an-id.md).
- **IDs are not secret.** The shard number is readable by anyone who has the ID. If that
  matters, expose an encoded or opaque public ID and keep the Snowflake as the key.
