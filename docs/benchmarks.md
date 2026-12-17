---
title: Benchmarks
description: Measured cost per ID for snowflakekit against snowflake-id, UUIDv7 and ULID generators, with the machine and Python version.
---

# Benchmarks

Time to produce one ID (mean, with standard deviation), measured with [pyperf](https://pyperf.readthedocs.io/). Lower is better.

Scenarios:

- `single`: single thread, one ID per call
- `batch`: batch of 1000 per call, cost per ID
- `threads`: 8 threads, one ID per call, cost per ID (wall time)
- `async`: one event loop, one ID per await

## Python 3.13.13

- CPU: AMD Ryzen 5 5600G with Radeon Graphics (12 logical cores)
- OS: Linux-7.3.8-1-cachyos-x86_64-with-glibc2.44
- Interpreter: CPython 3.13.13
- Packages: snowflakekit 1.0.0.dev0, snowflake-id 1.0.2, uuid-utils 1.3.0, uuid6 2025.0.1, python-ulid 4.2.0, pyperf 2.11.0
- Mode: full
- Date: 2026-12-17

| Generator | single | batch | threads | async |
|---|---|---|---|---|
| snowflakekit | 544 ns +/- 40 ns | 242 ns +/- 0 ns | 527 ns +/- 9 ns | 595 ns +/- 39 ns |
| snowflakekit (18-bit sequence) | 533 ns +/- 9 ns | 13 ns +/- 0 ns | 524 ns +/- 8 ns | 633 ns +/- 75 ns |
| snowflake-id | 305 ns +/- 42 ns | 284 ns +/- 6 ns | 428 ns +/- 19 ns | 316 ns +/- 74 ns |
| uuid-utils uuid7 | 139 ns +/- 5 ns | 134 ns +/- 1 ns | 145 ns +/- 3 ns | 147 ns +/- 10 ns |
| uuid6 uuid7 | 2.74 us +/- 57 ns | 2.87 us +/- 306 ns | 5.55 us +/- 347 ns | 6.11 us +/- 1.06 us |
| python-ulid | 1.02 us +/- 19 ns | 1.07 us +/- 99 ns | 1.05 us +/- 23 ns | 1.31 us +/- 307 ns |
| time.time_ns() baseline | 50 ns +/- 2 ns | 48 ns +/- 2 ns | 52 ns +/- 1 ns | 57 ns +/- 5 ns |

## Reading the numbers

- **Rust-backed generators are faster.** `uuid-utils` is written in Rust and \
`snowflakekit` is pure Python, so it does more work per call in the interpreter. \
The claim of snowflakekit is correctness and layout (configurable bit layouts, \
worker ID leases, clock-skew and fork safety, fencing), not speed.
- **Sequence exhaustion is real behavior.** The default Twitter-style layout gives \
4,096 IDs per millisecond per generator. When a loop asks for more, snowflakekit \
waits for the next millisecond instead of repeating an ID. That shows up in the \
`batch` column. The row `snowflakekit (18-bit sequence)` uses a layout with \
262,144 IDs per millisecond to show the cost without waiting; it is a different \
layout (4 worker bits, so 16 generators), not a tuning trick.
- **snowflake-id does not wait.** It returns `None` when the sequence is used up \
in a millisecond and is not thread-safe. The benchmark retries until it gets an \
ID, and wraps it in a lock in the `threads` scenario, so the IDs it produces are \
valid. It does not check for clocks moving backwards beyond returning `None`.
- **Async.** Only snowflakekit has an async API. The other generators are plain \
function calls made inside the coroutine.
- **Not the same output.** UUIDs and ULIDs are 128-bit objects; Snowflake IDs are \
63-bit integers. `time.time_ns()` is only a floor: it is not an ID and is not \
unique.
- Numbers depend on the machine; compare rows within one section only. \
`uuid.uuid7()` is measured only on Python 3.14 and later.

## Reproduce

```bash
uv run --with pyperf --with snowflake-id --with uuid-utils --with python-ulid \
    --with uuid6 python benchmarks/compare.py
# quick run, noisier:
uv run --with pyperf --with snowflake-id --with uuid-utils --with python-ulid \
    --with uuid6 python benchmarks/compare.py --fast
# another Python:
uv run --python 3.14 --with pyperf --with snowflake-id --with uuid-utils \
    --with python-ulid --with uuid6 python benchmarks/compare.py
```
