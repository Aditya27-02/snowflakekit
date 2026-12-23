---
title: Clock, fork and fencing
description: How snowflakekit keeps IDs unique when leases expire, clocks jump or processes fork, and what it cannot protect you from.
---

# Clock, fork and fencing

A Snowflake ID is unique only if no two generators issue the same `(time unit, node, worker, sequence)`. Three things can break that: two processes holding the same worker ID, a clock that goes backwards, and a process that forks and shares its parent's state. This page explains how each is handled.

## Leases and self-fencing

A lease provider (see [worker IDs](worker-ids.md)) hands a generator a `Lease` with a local deadline, `expires_at`, measured on the monotonic clock. The deadline is read **before** the request to the backend plus `ttl_s`, so it is never later than the backend's own deadline. The generator then acts on its own, without asking the backend, on every ID:

```text
time ->   0            10           20     24         30
          |-------------|------------|------|----------|
          acquire       renew        renew  FENCE      backend frees the slot
                        (ttl/3)      (ttl/3) (ttl/5 before expiry)
```

For `ttl_s=30`:

- **Heartbeat, every `ttl / 3` (10 s).** A daemon thread renews the lease. It holds only a weak reference to the manager, so a generator you forget to close does not stay alive for it. For an async provider the renewal runs on the library's own I/O thread with its own event loop, never on your application's loop, so a blocked event loop does not stop renewal.
- **Fence, `ttl / 5` before the deadline (24 s).** From this moment the generator stops issuing IDs, even if every renewal has been failing. The next call tries a renewal itself; if that fails it raises `LeaseExpiredError`. The margin is at least one time unit plus, under the `logical` policy, `max_backwards_ms`, because the last ID before the fence can carry a timestamp up to that far past it.
- **Backend deadline (30 s).** Only now can another process take the slot. By then this one has been silent for 6 s.

The fence is measured locally and needs nothing to run: if the whole process freezes (`SIGSTOP`, a paused VM, a debugger) or a C extension holds the GIL past the fence, nothing renews the lease and the generator refuses IDs when it resumes. That is the intended behaviour; it is what keeps two holders of one slot apart.

A failed renewal keeps the old lease until the fence. A `LeaseLostError` (the backend says the slot belongs to someone else) drops the lease at once, and the next call acquires a new slot, with a new worker ID. IDs keep increasing across the switch: the generator moves to a later time unit before the first ID under the new slot.

You can watch this with the in-memory registry and a fake clock, with no real waiting:

```python
from snowflakekit import LeaseExpiredError, SnowflakeGenerator
from snowflakekit.testing import FakeClock, MemoryRegistry

clock = FakeClock()
registry = MemoryRegistry(clock)
provider = registry.provider(ttl_s=30, fail_renew=True)  # every renewal fails

gen = SnowflakeGenerator(worker_ids=provider, clock=clock)
gen.next_id()
clock.advance(23_000)   # 23 s: still before the fence
gen.next_id()
clock.advance(2_000)    # 25 s: past the fence at 24 s
try:
    gen.next_id()
except LeaseExpiredError as error:
    print("fenced:", error)
print(gen.stats().lease_renew_failures)  # 1
gen.close()
```

**Host suspend.** The backend's clock keeps running while a laptop or VM is suspended, so the local deadline must too. `SystemClock` measures it on `CLOCK_BOOTTIME` on Linux and on `clock_gettime(CLOCK_MONOTONIC)` on macOS (both count suspended time; `time.monotonic()` does not), and falls back to `time.monotonic()` elsewhere (on Windows it already counts sleep). On top of that, the generator fences when the wall clock has moved past the fence distance since the last acquire or renewal, so a resume is caught even on a clock that stopped. A forward wall-clock jump only causes an early renewal.

Provider-specific fences add to the time fence. The ZooKeeper provider fences the moment its connection is suspended or its session is lost, because the server may have negotiated a shorter session than the local deadline assumes.

## Logging

The lease manager logs to the stdlib logger `snowflakekit`. It stays silent while leases are healthy, and generating IDs never logs. There are three events, each at most once per outage:

| Level | Event |
| --- | --- |
| `WARNING` | A renewal failed but the lease is still usable. IDs continue until the fence, and renewal is retried. |
| `ERROR` | IDs have stopped: the lease was lost, it is fenced and cannot be renewed, or it arrived already fenced. |
| `INFO` | A usable lease is back after one of the above. |

The library adds only a `NullHandler`, so your application's logging setup decides where the records go. To see the recovery line too, set the level to `INFO`:

```python
import logging

logging.basicConfig(format="%(levelname)s %(name)s: %(message)s")
logging.getLogger("snowflakekit").setLevel(logging.INFO)
```

A failed first acquire is not logged, because the call raises the error to you.

## Handover and the last timestamp

When a holder renews or releases a slot, it stores the largest timestamp it ever issued under that slot. The next holder of the slot receives it in `Lease.last_timestamp_ms` and starts no earlier than the next time unit after it. So even if the new holder's clock is behind the old one's, the new IDs sort after the old ones and never repeat a time unit with the same worker ID. A stored timestamp more than 10 s ahead of the local clock (plus the `logical` lead and one time unit) is treated as suspect: the lease manager skips that slot and takes another one, with a `RuntimeWarning`, up to three times. It never issues IDs below a stored floor.

```python
from snowflakekit import SnowflakeGenerator
from snowflakekit.testing import FakeClock, MemoryRegistry

clock = FakeClock()
registry = MemoryRegistry(clock)  # the shared backend

old = SnowflakeGenerator(worker_ids=registry.provider(), clock=clock)
last_old = old.next_ids(3)[-1]
old_ids = (old.node_id, old.worker_id)
old.close()  # release stores the last timestamp for the slot

new = SnowflakeGenerator(worker_ids=registry.provider(), clock=clock)
first_new = new.next_id()
print(old_ids == (new.node_id, new.worker_id))  # same slot
print(first_new > last_old)                      # strictly increasing
print(new.parse(last_old).timestamp_ms, new.parse(first_new).timestamp_ms)
new.close()
```

The clock does not move in this example, yet the new holder's first ID is one millisecond later than the old holder's last.

## The residual window

Self-fencing makes IDs safe on one assumption, and you should know it:

**The backend never frees a slot before the holder's local deadline.**

If the backend frees a slot early while the holder is still issuing, a second process can acquire the same worker ID, and both can issue IDs until the first holder's next renewal fails (at most `ttl / 3` later, or at the fence). This can happen when:

- Redis fails over to a replica that had not yet received the `SET` for the key.
- Someone deletes the Redis key or the SQL row by hand.
- An operator revokes the etcd lease.
- A ZooKeeper session is closed from another client.
- The backend host's clock jumps and a SQL database decides a row has expired early.

In these cases the holder's renewal fails with `LeaseLostError` and it moves to another slot, but IDs issued in the gap can duplicate. Reduce the risk by running the backend with synchronous replication (or a single primary), by not deleting keys by hand, and by keeping `ttl_s` short enough that the gap is small. If you cannot accept any risk, put a unique constraint on the ID column; collisions then fail loudly instead of corrupting data.

Static providers have no such window to monitor, but they have a larger one: nothing stops two processes being given the same value. Uniqueness is whatever your deployment guarantees.

## Clock policies

Wall clocks go backwards: NTP corrections, VM migrations, leap-second smearing. `SnowflakeConfig.clock_backwards` chooses the response when the clock is behind the last issued time unit.

| Policy | Behaviour | Raises |
| --- | --- | --- |
| `"wait"` (default) | Sleep until the clock catches up, if the gap is within `max_backwards_ms` (default 10 ms). Sequence exhaustion within a unit also waits for the next unit. | `ClockMovedBackwardsError` when the gap exceeds `max_backwards_ms`. |
| `"raise"` | Never wait; fail at once. | `ClockMovedBackwardsError` for any backwards step. |
| `"logical"` | Keep issuing IDs on a logical clock: reuse the last time unit and continue the sequence. Under sequence exhaustion it borrows up to `max_backwards_ms` of future time, then waits. | `ClockMovedBackwardsError` only when the real clock is behind by more than `max_backwards_ms`. |

`on_clock_skew=callback` receives the size of each backwards step in milliseconds, outside the generator lock, which is the place to export a metric. `gen.stats().clock_backwards_events` counts them.

```python
from snowflakekit import ClockMovedBackwardsError, SnowflakeConfig, SnowflakeGenerator
from snowflakekit.testing import FakeClock

clock = FakeClock()
gen = SnowflakeGenerator(
    SnowflakeConfig(clock_backwards="raise"), worker_ids=0, clock=clock
)
gen.next_id()
clock.set_ms(clock.now_ms() - 5)  # NTP steps the clock back 5 ms
try:
    gen.next_id()
except ClockMovedBackwardsError as error:
    print(error.behind_ms, error.limit_ms)  # 5 10
```

Set `clock="monotonic"` to derive wall time from a monotonic clock anchored at startup. It never goes backwards, but it drifts from real time and does not follow NTP, so it suits short-lived processes and tests better than long-running services.

## Fork rules

`os.fork()` copies a generator's memory into the child, including its lock, its sequence counter and its worker ID. Gunicorn with `--preload`, `multiprocessing` with the `fork` start method and Celery's prefork pool all do this. A child that kept using the parent's generator would issue the same IDs as the parent. snowflakekit registers an at-fork hook on POSIX and acts according to where the worker ID came from:

| Worker ID source | In the forked child |
| --- | --- |
| Int, tuple, callable | `ForkedGeneratorError` on the next call. |
| `EnvProvider`, `K8sOrdinalProvider`, `PrivateIPProvider`, `HostnameHashProvider` | `ForkedGeneratorError`. The child's environment, hostname, pod ordinal and IP address are the parent's, so re-reading them would return the same ID. |
| `CompositeProvider` of only static parts | `ForkedGeneratorError`. |
| Lease provider (`SlotProvider`, SQL, Redis, ZooKeeper, etcd, `AsyncRedisProvider`, `AsyncPostgresProvider`) | The child drops the parent's lease **without releasing it** (the parent still owns it), resets its lock and acquires a new lease on its next call. It gets a different worker ID. |
| `CompositeProvider` with at least one lease part | Re-acquires, like a lease provider. |

The generator's lock is replaced in the child, not acquired, because the thread that held it at fork time does not exist there. The heartbeat thread does not exist in the child either; the child starts its own after re-acquiring. The same holds for the I/O thread of async providers: the child forgets the parent's thread and event loop and starts new ones on first use, and an async provider drops (without closing) a client it made in the parent.

Under `spawn` and `forkserver` (the default on macOS and Windows) the child does not inherit the generator at all; it builds its own.

The practical rule: with a pre-fork server, give the generator a lease provider and create it before or after forking, as you like, or create it per worker after the fork (gunicorn's `post_fork` hook). With a static ID, always create the generator inside the worker.

```python no-run
# gunicorn.conf.py: one generator per worker, each claiming its own slot after the fork
from snowflakekit import SnowflakeGenerator
from snowflakekit.providers.slots import SlotProvider

generator = None

def post_fork(server, worker):
    global generator
    generator = SnowflakeGenerator(worker_ids=SlotProvider(target="worker"))
    generator.start()
```

`SlotProvider` survives restarts without extra state: a dead worker's lock file is free again the moment the process exits. A worker killed before `release` leaves a `held` marker in the file, so the next holder starts after the current time (plus the `logical` lead) instead of trusting the last stored timestamp. Its lease has a 30 s local TTL (`ttl_s=`): the heartbeat renews every 10 s, checks that the lock file is still the one it locked and touches it. If the file was deleted, the generator stops issuing IDs at the next renewal. Keep the lock directory away from temp-file cleaners (`systemd-tmpfiles`, `tmpreaper`); `/run/user/<uid>`, the default via `$XDG_RUNTIME_DIR`, is wiped at logout. Call `gen.close()` (or let the context manager do it) in the process that owns the lease. A forked child that closes an inherited lease-provider generator never releases the parent's lease.

## Shutdown

`close()` and `aclose()` release the lease and store the last timestamp so the next holder starts immediately instead of waiting for the TTL. An `atexit` hook releases leases of generators you forgot to close, best effort and only in the process that acquired them. `SIGKILL`, a crash or a power loss skip it, which is what the TTL is for.

## Threads and throughput

One generator holds one lock, so threads that share it take turns. Measured on a 12-core Linux machine, 400,000 `next_id()` calls split over the threads (best of 3, cost per ID in wall time, 18 sequence bits):

| Build | Mode | 1 thread | 8 threads |
| --- | --- | --- | --- |
| CPython 3.13 (GIL) | one shared generator, `next_id()` | 530 ns | 558 ns |
| CPython 3.13 (GIL) | one generator per thread | 509 ns | 541 ns |
| CPython 3.13 (GIL) | shared, `next_ids(4096)` blocks | 12 ns | 14 ns |
| CPython 3.14t (free-threaded) | one shared generator, `next_id()` | 545 ns | 1848 ns |
| CPython 3.14t (free-threaded) | one generator per thread | 532 ns | 132 ns |
| CPython 3.14t (free-threaded) | shared, `next_ids(4096)` blocks | 14 ns | 11 ns |

What follows from that:

- Under the GIL, threads do not make ID generation faster: eight threads cost the same per ID as one. That is expected, and not worth working around.
- On a free-threaded build, threads that hit one generator contend on its lock and get slower (3.4 times per ID here). Give each thread a block with `next_ids(n)` (one lock acquisition per block), or give each thread its own generator with a distinct worker ID (for example one lease per thread, or `worker_id=base + i`). The second layout scaled to 132 ns per ID on 8 threads.
- Do not do the second without distinct worker IDs: two generators with the same node and worker ID produce duplicate IDs.

The numbers are from one machine and one run of `3.14.8t`; CI tests 3.14t for correctness but does not benchmark it, so treat them as a guide and re-measure on your hardware.

## Quick reference

| Error | When |
| --- | --- |
| `LeaseExpiredError` | The lease is inside its fence window and the renewal failed, or the backend answered too slowly for `ttl_s`. |
| `LeaseLostError` | A renewal found the slot belongs to someone else. The generator takes a new slot. |
| `NoWorkerIdAvailableError` | Every slot is held. |
| `ProviderError` | The backend failed (network, SQL error, missing variable). |
| `ForkedGeneratorError` | A forked child used a static-ID generator it inherited. |
| `ClockMovedBackwardsError` | The clock went back farther than the policy allows. |
