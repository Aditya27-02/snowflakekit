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
- Mode: fast (pyperf --fast, fewer samples, noisier)
- Date: 2026-12-17

| Generator | single | batch | threads | async |
|---|---|---|---|---|
| snowflakekit | 1.20 us +/- 18 ns | 348 ns +/- 52 ns | 1.22 us +/- 13 ns | 1.24 us +/- 19 ns |
| snowflakekit (18-bit sequence) | 1.20 us +/- 15 ns | 120 ns +/- 2 ns | 1.22 us +/- 12 ns | 1.25 us +/- 8 ns |
| snowflake-id | 287 ns +/- 7 ns | 279 ns +/- 3 ns | 423 ns +/- 6 ns | 292 ns +/- 7 ns |
| uuid-utils uuid7 | 135 ns +/- 1 ns | 135 ns +/- 5 ns | 141 ns +/- 1 ns | 135 ns +/- 2 ns |
| uuid6 uuid7 | 2.71 us +/- 26 ns | 2.72 us +/- 23 ns | 5.32 us +/- 32 ns | 2.76 us +/- 44 ns |
| python-ulid | 1.02 us +/- 20 ns | 1.02 us +/- 18 ns | 1.03 us +/- 15 ns | 1.02 us +/- 22 ns |
| time.time_ns() baseline | 49 ns +/- 1 ns | 46 ns +/- 1 ns | 51 ns +/- 1 ns | 51 ns +/- 2 ns |

## Reading the numbers

- **Rust-backed generators are faster.** `uuid-utils` is written in Rust and `snowflakekit` is pure Python, so it does more work per call in the interpreter. The claim of snowflakekit is correctness and layout (configurable bit layouts, worker ID leases, clock-skew and fork safety, fencing), not speed.
- **Sequence exhaustion is real behavior.** The default Twitter-style layout gives 4,096 IDs per millisecond per generator. When a loop asks for more, snowflakekit waits for the next millisecond instead of repeating an ID. That shows up in the `batch` column. The row `snowflakekit (18-bit sequence)` uses a layout with 262,144 IDs per millisecond to show the cost without waiting; it is a different layout (4 worker bits, so 16 generators), not a tuning trick.
- **snowflake-id does not wait.** It returns `None` when the sequence is used up in a millisecond and is not thread-safe. The benchmark retries until it gets an ID, and wraps it in a lock in the `threads` scenario, so the IDs it produces are valid. It does not check for clocks moving backwards beyond returning `None`.
- **Async.** Only snowflakekit has an async API. The other generators are plain function calls made inside the coroutine.
- **Not the same output.** UUIDs and ULIDs are 128-bit objects; Snowflake IDs are 63-bit integers. `time.time_ns()` is only a floor: it is not an ID and is not unique.
- Numbers depend on the machine; compare rows within one section only. `uuid.uuid7()` is measured only on Python 3.14 and later.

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
