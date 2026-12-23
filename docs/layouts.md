---
title: Layouts and presets
description: The bit layout of a Snowflake ID, the built-in presets with their lifespans, and how to define a custom layout.
---

# Layouts and presets

A Snowflake ID is one integer cut into fields. From the most significant bit down, the
default layout is:

| Field | Bits | Meaning |
|---|---|---|
| time | 41 | time units since the epoch (1 ms each) |
| node | 5 | which node (0 to 31) |
| worker | 5 | which worker on that node (0 to 31) |
| sequence | 12 | counter within one time unit (4096 IDs per ms per generator) |

`SnowflakeConfig()` uses this layout with `epoch_ms = DEFAULT_EPOCH_MS` (2024-08-10 UTC).
That is not Twitter's 2010 epoch. The time bits run out on 2094-04-17.

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

config = SnowflakeConfig()
report = config.describe()
print(report)

gen = SnowflakeGenerator(config, worker_ids=0)
snowflake_id = gen.next_id()
info = gen.parse(snowflake_id)
print(info.timestamp_ms, info.node_id, info.worker_id, info.sequence)

assert report.total_bits == 63 and report.fits_int64_signed
assert info.timestamp_ms <= report.end_of_life.timestamp() * 1000
```

`describe()` returns a `LayoutReport`: total bits, capacity per second, end of life, and the
dates when IDs stop fitting a signed 64-bit integer (`int64_safe_until`) or a JavaScript
number (`js_safe_until`).

## Presets

`snowflakekit.presets` has one function per well-known layout. Each returns a
`SnowflakeConfig` and accepts `epoch_ms`, `node_id`, `worker_id`, `clock_backwards`,
`max_backwards_ms` and `clock`.

| Preset | Layout (order top to bottom) | Bits | Signed | Default epoch | Time bits last until | IDs/s per generator |
|---|---|---|---|---|---|---|
| `twitter` | 41 time, 5 node, 5 worker, 12 seq | 63 | yes | 2010-11-04 (Twitter) | 2080-07-10 | 4,096,000 |
| `sonyflake` | 39 time (10 ms), 8 seq, 16 node | 63 | yes | 2025-01-01 | 2199-03-19 | 25,600 |
| `discord` | 42 time, 5 node, 5 worker, 12 seq | 64 | no | 2015-01-01 (Discord) | 2154-05-15 | 4,096,000 |
| `instagram` | 41 time, 13 node, 10 seq | 64 | no | 2011-08-24 (Instagram) | 2081-04-30 | 1,024,000 |
| `mastodon` | 48 time, 16 seq | 64 | no | 1970-01-01 | year 9999 and beyond | 65,536,000 |
| `js_safe` | 41 time, 4 worker, 8 seq | 53 | yes | 2024-08-10 | 2094-04-17 | 256,000 |
| `bits32` | 21 time (1 s), 2 worker, 8 seq | 31 | yes | none, pass `epoch_ms` | epoch + 24 days | 256 |
| `bits48` | 31 time (1 s), 3 node, 3 worker, 11 seq | 48 | yes | 2024-08-10 | 2092-08-29 | 2,048 |
| `bits96` | 48 time, 16 node, 16 worker, 16 seq | 96 | no | 2024-08-10 | year 9999 and beyond | 65,536,000 |

Notes on the table.

- `bits32` is for demos and small-scale use. It is 31 bits, so every ID fits a signed 32-bit
  `INT` (Postgres, MySQL; max `2**31 - 1`). A 24-day lifespan and 4 generators are not
  enough for real data; see "32-bit trade-offs" below.
- `sonyflake` defaults to Sonyflake v2's epoch (2025-01-01); for IDs from sony/sonyflake v1
  pass `epoch_ms=SONYFLAKE_V1_EPOCH_MS` (2014-09-01). Both constants are in
  `snowflakekit.presets`.
- `instagram` defaults to `INSTAGRAM_EPOCH_MS` (2011-08-24 21:07:01.721 UTC), which decodes
  public Instagram IDs. Its IDs set the sign bit after about 34.8 years (2046-06-27 with that
  epoch), so a signed `BIGINT` column holds them only until then.
- Layouts wider than 63 bits are unsigned (`signed=False`). Their IDs pass `2**63 - 1` at
  some point (Discord: 2084-09-06, Instagram: 2046-06-27) and then no longer fit a signed `BIGINT`. Use
  `Numeric(20)` or an unsigned column, or pick a 63-bit layout.
- `bits96` does not fit 64 bits at all. Store it as text or bytes.
- The end dates depend on the epoch. They are what `describe()` reports with the default
  epoch.

### 32-bit trade-offs

A signed 32-bit `INT` holds 31 bits of ID, and those 31 bits are split between three
things. `bits32` spends them as 21 time bits (1 s units, about 24 days), 2 worker bits
(4 generators) and 8 sequence bits (256 IDs per second per generator). More of one means
less of another: each extra worker bit halves the lifetime or the throughput. If you need more than a few
weeks, more than 4 generators or more than 1,000 IDs per second, use `js_safe` (53 bits)
or a 64-bit layout and encode the ID (see `docs/encodings.md`).

To make a custom small layout fail loudly instead of overflowing a column, set
`max_bits`: `SnowflakeConfig(..., max_bits=31)` raises `ConfigError` if the layout is
wider. `describe()` shows `fits int32 (signed)` and `int32 safe until`. Decoding a 31-bit
ID needs the same config (epoch, time unit and bit widths) that generated it, because the
ID carries no layout information.

```python
from snowflakekit import SnowflakeGenerator, presets

# Every preset takes epoch_ms; bits32 has no default and needs one.
config = presets.instagram(epoch_ms=1735689600000, node_id=7)
report = config.describe()
print(report.end_of_life.date(), report.int64_safe_until)

gen = SnowflakeGenerator(config)
print(gen.next_id())

# get_preset builds a preset by name; keyword arguments go to the preset function.
config = presets.get_preset("js_safe", worker_id=3)
assert config.describe().js_safe
assert gen.config.signed is False
```

IDs minted by sony/sonyflake v1 need the v1 epoch:

```python
import snowflakekit
from snowflakekit import presets

v1_id = 487328464240836615  # (t - epoch) // 10 << 24 | seq << 16 | machine
info = snowflakekit.parse(v1_id, preset="sonyflake", epoch_ms=presets.SONYFLAKE_V1_EPOCH_MS)
assert (info.timestamp_ms, info.sequence, info.node_id) == (1700000000000, 3, 7)
```

In addition to the names in `presets.PRESETS`, `presets.get_preset("default")` returns
`SnowflakeConfig()`. Use `parse(value, preset="default")` for IDs with this layout.
Both accept `epoch_ms` if you used a custom epoch.

`get_preset` is case-insensitive and raises
`ConfigError` for an unknown name.

## Custom layouts

Pass the widths to `SnowflakeConfig`. The defaults fill in anything you leave out.

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

# 41 time / 10 worker / 12 sequence: one flat worker field, no node field.
config = SnowflakeConfig(
    time_bits=41,
    node_bits=0,
    worker_bits=10,
    sequence_bits=12,
    order=("time", "worker", "sequence"),
    worker_id=17,
)
assert config.total_bits == 63
assert config.max_worker_id == 1023

gen = SnowflakeGenerator(config)
info = gen.parse(gen.next_id())
assert info.worker_id == 17
```

Rules that `SnowflakeConfig` checks at construction (a violation raises `ConfigError`).

- A layout of 64 bits or more needs `signed=False`.
- `order` lists the segments from most significant to least significant. Keep `time` first
  if you want IDs to sort by creation time.
- Segments with 0 bits are dropped.
- `node_id` and `worker_id` must fit their segments.
- `time_unit_ms` sets the length of one time unit. Larger units give a longer lifespan and
  fewer IDs per second.

```python
from snowflakekit import ConfigError, SnowflakeConfig

try:
    SnowflakeConfig(time_bits=42, node_bits=10, worker_bits=10, sequence_bits=12)
except ConfigError as exc:
    print(exc)  # layout is 74 bits, which does not fit a signed 64-bit integer ...
```

## 63-bit and 53-bit limits

| Limit | Why it matters | How to stay inside it |
|---|---|---|
| 63 bits (signed `BIGINT`) | PostgreSQL, MySQL and SQLite store signed 64-bit integers; a 64-bit unsigned ID can overflow them | use a layout with `total_bits <= 63`, or check `report.int64_safe_until` |
| 53 bits (JavaScript `Number`) | `JSON.parse` turns a larger integer into a rounded float | use `js_safe`, or send IDs to JavaScript as strings |

The 0.1.x default layout was 64 bits wide and crosses `2**63` on 2033-04-27. The 1.0 default
stays below it.

## Decoding needs a known layout

An ID is just an integer. The fields cannot be recovered without the layout and the epoch
that produced it, and the wrong layout does not raise an error. It returns wrong fields.

```python
import snowflakekit
from snowflakekit import SnowflakeConfig, SnowflakeGenerator, presets

gen = SnowflakeGenerator(SnowflakeConfig(worker_id=5))
snowflake_id = gen.next_id()

# Right: decode with the config that issued the ID.
assert snowflakekit.parse(snowflake_id, config=gen.config).worker_id == 5

# Also right: name a preset (this works for preset-issued IDs).
twitter_id = SnowflakeGenerator(presets.twitter(worker_id=2)).next_id()
assert snowflakekit.parse(twitter_id, preset="twitter").worker_id == 2

# Wrong layout, no error: the same ID read as a Twitter ID gives a different date.
wrong = snowflakekit.parse(snowflake_id, preset="twitter")
assert wrong.timestamp_ms != gen.parse(snowflake_id).timestamp_ms

# parse() will not guess.
try:
    snowflakekit.parse(snowflake_id)
except TypeError as exc:
    print(exc)
```

`parse(value, preset=..., epoch_ms=...)` overrides the preset's epoch. A preset without a
default epoch (`bits32`) raises `ConfigError` when `epoch_ms` is missing.

### Epochs that are not a multiple of the time unit

snowflakekit counts time units from the epoch: `time = (t - epoch_ms) // time_unit_ms`, and
decodes `timestamp_ms = epoch_ms + time * time_unit_ms`. Sonyflake counts from Unix time
instead: `time = t // unit - epoch // unit`. When `epoch_ms % time_unit_ms` is 0 (true for
both Sonyflake epochs and for every preset default) the two agree. When it is not, decoded
times differ from Sonyflake's by `epoch_ms % time_unit_ms` ms, and an ID can land one unit
apart. To decode IDs from another Sonyflake implementation, use an epoch that is a multiple
of the time unit.

Store the layout name and `epoch_ms` with the data (or in one shared config module), and
never change either after IDs exist.

## Querying by time

Use the same layout and epoch that issued the IDs. `id_range` returns inclusive
bounds across all nodes, workers and sequences. Pass Unix milliseconds or
timezone-aware datetimes. For example, to select one UTC day with the default
millisecond layout:

```python
from datetime import UTC, datetime, timedelta
from snowflakekit import SnowflakeConfig

config = SnowflakeConfig()
start = datetime(2026, 1, 1, tzinfo=UTC)
end = start + timedelta(days=1) - timedelta(milliseconds=1)
lo, hi = config.id_range(start, end)
```

In SQLAlchemy, use `select(Event).where(Event.id.between(lo, hi))`.
In Django, use `Event.objects.filter(pk__range=(lo, hi))`.
For a single bound use `config.min_id_at(start)` or `config.max_id_at(end)`.

Both endpoints include the entire time unit that contains them. For example,
with 10 ms units, offsets 13 through 27 ms from the epoch include IDs from
offsets 10 through 29 ms. The ID cannot distinguish instants within a unit.
