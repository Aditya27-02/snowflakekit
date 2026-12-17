---
title: Worker IDs
description: How to give every generator process its own node and worker ID, which provider fits which deployment, and what each one guarantees.
---

# Worker IDs

Two processes that issue IDs with the same node ID and worker ID in the same time unit can produce the same ID. Everything on this page is about stopping that. **Every process needs its own worker ID, and the default is 0.** `SnowflakeGenerator()` with no `worker_ids` and no node or worker ID in the config gives every process worker 0, so a second process produces duplicates. The generator emits an `InsecureWorkerIdWarning` when that happens. Give each process a distinct ID with `worker_ids=`, `SNOWFLAKEKIT_WORKER_ID` or a lease provider. A generator gets its `(node_id, worker_id)` pair from the `worker_ids` argument:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator

config = SnowflakeConfig()  # 5 node bits, 5 worker bits: 1024 combinations

SnowflakeGenerator(SnowflakeConfig(worker_id=3))      # uses config.node_id / config.worker_id
SnowflakeGenerator(config, worker_ids=7)            # worker 7, node from the config
SnowflakeGenerator(config, worker_ids=(2, 7))       # node 2, worker 7
SnowflakeGenerator(config, worker_ids=lambda: 9)    # a callable returning either form
```

The warning case, and the three ways to avoid it:

```python
import warnings

from snowflakekit import InsecureWorkerIdWarning, SnowflakeConfig, SnowflakeGenerator

with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    SnowflakeGenerator()  # worker 0 in every process that does this
assert caught[0].category is InsecureWorkerIdWarning

# No warning: the ID is set on purpose.
SnowflakeGenerator(worker_ids=0)                     # one process only
SnowflakeGenerator(SnowflakeConfig(worker_id=4))     # from your own setting
env = {"SNOWFLAKEKIT_WORKER_ID": "5"}               # normally os.environ
SnowflakeGenerator(SnowflakeConfig.from_env(environ=env))
```

`from_env()` stays quiet only when the variable is set. An explicit `0` never warns, so it is on you to keep IDs distinct across processes.

Anything else is a provider: an object with `acquire(config)`, `renew(lease, last_timestamp_ms)` and `release(lease, last_timestamp_ms)`. There are two kinds.

- **Static providers** compute the ID once from something the process already knows (an environment variable, a pod ordinal, the hostname). The lease never expires, and nothing stops two processes from being given the same value if your deployment gets it wrong.
- **Lease providers** claim a slot in a shared backend (a lock file, a SQL row, a Redis key, a ZooKeeper znode, an etcd key). The slot is exclusive while the lease is alive, expires if the process dies, and carries the last issued timestamp to the next holder. The generator renews the lease in the background and stops issuing IDs before the lease can expire. See [clock, fork and fencing](clock-fork-fencing.md).

## Which provider should I use

| Deployment | Use | Kind | Why |
| --- | --- | --- | --- |
| One process | `worker_ids=0` | static | Nothing else issues IDs. Leaving it out works but warns. |
| Gunicorn / uvicorn workers on one host | `SlotProvider` | lease (local) | Each worker claims its own lock file; a crashed worker frees its slot at once. |
| Kubernetes StatefulSet | `K8sOrdinalProvider` | static | Pod ordinals are stable and unique inside the set. |
| Kubernetes Deployment | `RedisProvider`, `PostgresProvider`, `MySQLProvider`, `ZooKeeperProvider` or `EtcdProvider` | lease | Pod names are random and replaced on every rollout. Use the backend you already run. |
| Autoscaling groups, many hosts | Same lease providers as above | lease | Slots return to the pool when an instance dies. |
| Async application (FastAPI, asyncio) | `AsyncRedisProvider` or `AsyncPostgresProvider`, or any sync lease provider above | lease | Async providers do their I/O on a library thread; call `await gen.astart()` at startup and use `anext_id()`. See [async providers](#async-providers). |
| Several StatefulSets or clusters | `CompositeProvider(node=..., worker=...)` | mixed | One part picks the node, the other the worker. |
| Local tests | `MemoryRegistry` from `snowflakekit.testing` | lease (in memory) | Deterministic, driven by `FakeClock`. |

Avoid `HostnameHashProvider` and `PrivateIPProvider` for anything that needs a uniqueness guarantee. They are for quick setups where you accept the collision odds below.

## Static providers

### Plain values and `EnvProvider`

An int, a tuple or a callable is wrapped for you. `EnvProvider` reads `SNOWFLAKEKIT_WORKER_ID` (and optionally `SNOWFLAKEKIT_NODE_ID`) when the generator is created. A missing worker variable raises `ProviderError`; a non-integer or out-of-range value raises `ConfigError`.

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.env import EnvProvider

environ = {"SNOWFLAKEKIT_WORKER_ID": "12", "SNOWFLAKEKIT_NODE_ID": "3"}
provider = EnvProvider(environ=environ)  # omit environ to read os.environ

with SnowflakeGenerator(SnowflakeConfig(), worker_ids=provider) as gen:
    info = gen.parse(gen.next_id())
    print(info.node_id, info.worker_id)
```

You choose the value, so uniqueness is your job: your deploy tooling must hand each process a different number. Install: nothing (core).

### `K8sOrdinalProvider`

Uses the StatefulSet pod ordinal as the slot. It looks for the ordinal in `POD_INDEX`, then in a trailing `-<digits>` of `POD_NAME`, then of `HOSTNAME`. With `offset=` you shift the range, for example to give a second StatefulSet its own block. The slot must fit the target's capacity or `acquire` raises `ConfigError`.

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.k8s import K8sOrdinalProvider

environ = {"HOSTNAME": "orders-api-4"}  # what a StatefulSet pod sees
provider = K8sOrdinalProvider(target="worker", environ=environ)

with SnowflakeGenerator(SnowflakeConfig(), worker_ids=provider) as gen:
    print(gen.worker_id)  # 4
```

Expose the pod index with the downward API so it does not depend on the hostname format:

```yaml
env:
  - name: POD_INDEX
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['apps.kubernetes.io/pod-index']
```

Limits: only StatefulSet pods have stable, unique ordinals. A Deployment's pods do not, so do not use this provider with one. Two StatefulSets sharing one provider configuration collide unless you give them different `offset` values. Install: nothing (core).

### `PrivateIPProvider`

Uses the low bits of the host's private IPv4 address as the slot: `int(ip) & (capacity - 1)`. The address comes from a UDP `connect()` to `10.255.255.255:1` (no packet is sent), then from `getaddrinfo(gethostname())`. Pass `ip=` to skip discovery. The default target is `"node"`.

Limits: IDs are unique only inside one network block. With 5 bits, hosts in the same /27 are safe; with 8 bits, the same /24; with 16 bits, the same /16. Two hosts in different blocks that share low bits collide. Several processes on one host share the address, so they share the slot too: combine it with `SlotProvider` through `CompositeProvider`. Install: nothing (core).

### `HostnameHashProvider`

Hashes the hostname with BLAKE2b into a slot. It emits `InsecureWorkerIdWarning` on every acquire because two hostnames can hash to the same slot. Install: nothing (core).

With `n` hosts and `N` slots the chance that at least one pair collides is about `1 - exp(-n(n-1) / 2N)`:

| Hosts | 32 slots (5 bits) | 256 slots (8 bits) | 1024 slots (10 bits) | 65536 slots (16 bits) |
| --- | --- | --- | --- | --- |
| 4 | 17% | 2% | 0.6% | 0.01% |
| 10 | 77% | 16% | 4.3% | 0.07% |
| 20 | 99.7% | 52% | 17% | 0.3% |
| 40 | 100% | 98% | 53% | 1.2% |
| 100 | 100% | 100% | 99.2% | 7.3% |

Forty pods on the default 10-bit layout collide more often than not. This is the birthday problem; more bits only push it out.

### Static providers and fork

`EnvProvider`, `K8sOrdinalProvider`, `PrivateIPProvider`, `HostnameHashProvider`, plain ints, tuples and callables are all static. Re-reading an environment variable, a hostname or an IP address in a forked child returns the parent's value, so a child process that inherits a generator with a static ID raises `ForkedGeneratorError` on its next call. Create a new generator with a different ID in the child. See [clock, fork and fencing](clock-fork-fencing.md).

## Lease providers

All lease providers share these arguments where they apply:

- `namespace`: separates independent ID spaces in one backend. Generators that must not collide use the same namespace; unrelated systems use different ones.
- `target`: which ID the slot number fills. `"worker"` fills the worker ID and keeps the config's node ID, `"node"` the reverse, and `"combined"` (the default for the backend providers) maps the slot to both, giving `node_capacity * worker_capacity` slots.
- `ttl_s`: lease length in seconds (default 30). The generator renews every `ttl_s / 3` and stops issuing IDs `ttl_s / 5` before the deadline.

Every provider raises `NoWorkerIdAvailableError` when all slots are taken and `ProviderError` when the backend fails.

### `SlotProvider` (one host, no server)

Claims the first free lock file `<dir>/<namespace>-<n>.lock` with `fcntl.flock`. The kernel frees the lock when the process exits or dies, even under `SIGKILL`. The lease still has a local TTL (`ttl_s=`, 30 s by default) so the heartbeat checks the lock file every 10 s; see [clock, fork and fencing](clock-fork-fencing.md). POSIX only (it raises `ProviderError` on Windows). The default directory is `$XDG_RUNTIME_DIR/snowflakekit`, else a private directory under the temp directory.

```python posix
import tempfile

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.slots import SlotProvider

with tempfile.TemporaryDirectory() as lock_dir:
    config = SnowflakeConfig()
    with SnowflakeGenerator(config, worker_ids=SlotProvider(lock_dir)) as one:
        with SnowflakeGenerator(config, worker_ids=SlotProvider(lock_dir)) as two:
            print(one.worker_id, two.worker_id)  # 0 1
```

Limits: unique only among processes that see the same lock directory, which in a container means the same container or a shared volume. Lock files on a network filesystem (NFS) are not reliable. Do not put the lock directory where a temp-file cleaner (`systemd-tmpfiles`, `tmpreaper`) runs, and note that `/run/user/<uid>` (the `$XDG_RUNTIME_DIR` default) is wiped at logout: a deleted lock file makes the holder stop at its next renewal. The slot is not re-acquired by the same lease after `fork()`; a forked child that asks for a new lease gets a different slot. Install: nothing (core).

### SQL providers: `SqlLeaseProvider`, `PostgresProvider`, `MySQLProvider`

One row per slot in a table `snowflakekit_workers(namespace, slot, owner, expires_at, last_ts)`. The **database clock decides expiry**; the client clock is never compared with a row. Each operation is one short transaction on a fresh connection. A table is created on first use unless you pass `create_table=False`.

The generic engine takes any DB-API 2.0 connection factory and a dialect. SQLite ships built in, which is useful for single-host setups and tests:

```python
import os
import sqlite3
import tempfile

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.sql import SQLITE, SqlLeaseProvider

with tempfile.TemporaryDirectory() as tmp:
    path = os.path.join(tmp, "leases.db")
    provider = SqlLeaseProvider(
        lambda: sqlite3.connect(path), dialect=SQLITE, ttl_s=30, target="worker"
    )
    with SnowflakeGenerator(SnowflakeConfig(), worker_ids=provider) as gen:
        print(gen.worker_id, gen.next_id() > 0)
```

For Postgres and MySQL use the factories, which build the connection function for you:

```python no-run
from snowflakekit.providers.postgres import PostgresProvider
from snowflakekit.providers.mysql import MySQLProvider

pg = PostgresProvider("postgresql://app:secret@db:5432/app", ttl_s=30)
my = MySQLProvider(host="db", user="app", password="secret", database="app")
```


Both factories set timeouts so a hung database cannot hold a renewal for longer than it is useful. `MySQLProvider` passes `connect_timeout` (default `ttl_s / 6`) and `read_timeout` and `write_timeout` (default `ttl_s / 3`) to PyMySQL. `PostgresProvider` passes `connect_timeout` (whole seconds, default `ceil(ttl_s / 6)`) and a server-side `statement_timeout` (`statement_timeout_s`, default `ttl_s / 3`, sent as the `options` connection parameter, which replaces an `options` already in your connection string). Pass your own values, or `0` on Postgres to send none.

`MySQLProvider` takes `ssl=` (a dict such as `{"ca": "/etc/ssl/ca.pem"}` or an `ssl.SSLContext`) and forwards any other keyword argument (`ssl_ca`, `charset`, `unix_socket`, ...) to `pymysql.connect`. It still forces `autocommit=False` (setting it raises `ConfigError`) and ORs `CLIENT.FOUND_ROWS` into any `client_flag` you pass. For Postgres put TLS settings in the connection string (`sslmode=verify-full`).

```python no-run
my = MySQLProvider(
    host="db", user="app", password="secret", database="app",
    ssl={"ca": "/etc/ssl/ca.pem"}, read_timeout=5,
)
```

Install: `pip install 'snowflakekit[postgres]'` (psycopg 3) or `pip install 'snowflakekit[mysql]'` (PyMySQL). SQLite needs no extra.

`acquire` walks the slots from a random start (free rows first, then slot numbers with no row), so processes that start together spread over the table instead of all racing for slot 0. To see the slots or clear one, use the CLI (SQLite or Postgres):

```bash
snowflakekit slots list --postgres postgresql://app:secret@db:5432/app   # owner, expiry, last_ts
snowflakekit slots reset 3 --sqlite /var/lib/app/leases.db              # free slots only
```

`reset` deletes a free row and its stored `last_ts`, for a host with a wrong clock that left a `last_ts` far in the future. That timestamp is the floor that keeps the next holder's IDs after the old ones, so a row whose `last_ts` is not more than 10 s ahead is refused unless you pass `--force`: without the floor, a host whose clock is behind could issue duplicate IDs. A held slot is always refused. `SnowflakeGenerator` takes `max_floor_ahead_ms`, `max_floor_skips` and `on_suspect_floor` to tune how suspect slots are skipped at acquire.

Limits: every acquire, renew and release opens a connection, so size your connection limit for one connection per generator every `ttl_s / 3` seconds. MySQL needs matched-row counts; `MySQLProvider` sets `CLIENT.FOUND_ROWS` and compares against `UTC_TIMESTAMP(6)`, so session time zones do not matter. If you build `SqlLeaseProvider(connect, dialect=MYSQL)` by hand you must set that flag yourself. The table name is validated and interpolated; every value is a bound parameter.

On MySQL, `namespace` and `owner` are `VARCHAR(255)` with the binary collation `utf8mb4_bin`, so they compare case-sensitively as on Postgres and SQLite, but trailing spaces are ignored (`"a"` and `"a "` are one namespace). A longer value raises `ConfigError` at construction. The `slot` column is a 32-bit `INTEGER`, so at most `2**31 - 1` slots are used even when the layout has more (`bits96` with `target="combined"`). Postgres transactions run at `READ COMMITTED` whatever the server default.

Because expiry follows the database host's clock, a forward step of that clock (an NTP jump, a manual `date -s`) can make a live row look expired, and another process can take its slot while the holder still issues IDs, which can produce duplicates. Run the database host with a slewing time daemon (chrony or ntpd with stepping disabled after boot) rather than one that steps the clock.

### `AsyncPostgresProvider` (asyncpg)

The same table and lease semantics as `PostgresProvider`, but with coroutine `acquire`, `renew` and `release` on top of asyncpg, for an application that already runs asyncpg. Install: `pip install 'snowflakekit[asyncpg]'`. Import it from `snowflakekit.providers.asyncpg`. Pass a `dsn`; each call opens its own connection, runs one short transaction and closes it. Driver options go in `connect_kwargs=` (passed to `asyncpg.connect`, for example `ssl=` or `server_settings=`; `timeout` defaults to `ttl_s / 6`). For full control (rotating passwords, a custom SSL context) pass `connect=` instead of `dsn`: an async function with no arguments that returns an asyncpg connection; it is called on the library's I/O thread for each call, must finish within `ttl_s / 6` seconds, and the provider closes the connection afterwards. There is no query timeout, only the connect timeout, so a hung server can hold one call for up to `ttl_s` (see [async providers](#async-providers)). A `pool` is not accepted (`TypeError`): an asyncpg pool belongs to the event loop that created it, and the provider runs on the library's own I/O thread (see [async providers](#async-providers)). Psycopg and asyncpg providers can share a table and namespace.

PgBouncer: point the `dsn` at PgBouncer. You need no client-side pool: each lease call is one short transaction on its own connection, about one every `ttl_s / 3` seconds per generator, and the provider keeps no session state (no `SET`, advisory locks, `LISTEN` or temporary tables; the isolation level is set per transaction). With transaction pooling, pass `connect_kwargs={"statement_cache_size": 0}` so asyncpg does not reuse named prepared statements across server connections. Do not put `server_settings=` in `connect_kwargs` behind PgBouncer: asyncpg sends those as startup parameters, and PgBouncer rejects them unless `ignore_startup_parameters` lists them.

### `RedisProvider` and `AsyncRedisProvider`

Each slot is a key holding the owner token with a millisecond TTL. Acquire, renew and release are each one Lua script, so ownership cannot change between the check and the write. The last issued timestamp for each slot lives in a hash. `RedisProvider` takes a sync client you already have, or builds one with `RedisProvider.from_url(url)`. `AsyncRedisProvider` takes the URL and builds its own async client on first use:

```python no-run
import redis

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.redis import AsyncRedisProvider, RedisProvider

sync_gen = SnowflakeGenerator(
    SnowflakeConfig(),
    worker_ids=RedisProvider(redis.Redis(host="redis", socket_timeout=5), namespace="orders"),
)

from_url_gen = SnowflakeGenerator(
    SnowflakeConfig(),
    worker_ids=RedisProvider.from_url("redis://redis:6379/0", namespace="orders"),
)

async_gen = SnowflakeGenerator(
    SnowflakeConfig(),
    worker_ids=AsyncRedisProvider("redis://redis:6379/0", namespace="orders"),
)
```

Install: `pip install 'snowflakekit[redis]'`. A client you pass in should have `socket_timeout` and `socket_connect_timeout` well below `ttl_s` (for example `ttl_s / 6`); redis-py before 8 has no socket timeout by default, and the provider emits `InsecureWorkerIdWarning` when it can see that the client has none. `RedisProvider.from_url` and `AsyncRedisProvider` set them for you (`ttl_s / 6` per reply and to connect); pass `socket_timeout=`, `socket_connect_timeout=` or other `redis.from_url` keyword arguments to change them. `AsyncRedisProvider` refuses a client instance with `TypeError`, because an async client belongs to the event loop that uses it; to build the client yourself, pass `client_factory=`, a function with no arguments that returns a `redis.asyncio.Redis` (it is called on the loop that will use it). The owner token is stored as the slot key's value; the default is `"<hostname>:<pid>:<uuid4>"`, so anyone who can read the key learns the host and process. Pass `owner=` to use your own token (unique per holder). Limits: namespaces must not contain `{` or `}` (they are Redis Cluster hash tags, which keep all keys of a namespace on one node). When the table is nearly full an acquire costs O(capacity) inside Redis. Redis is not a consensus system: a failover to a replica that missed the write, or an operator deleting a key, can free a slot while its holder still believes it owns it (see the residual window in [clock, fork and fencing](clock-fork-fencing.md)). Known limits:

- Redis decides expiry on its own clock. A server clock step forward (or a large `TIME` jump after a restart) can expire keys early; keep the Redis host on NTP with slewing.
- Dragonfly runs the scripts only with `--default_lua_flags=allow-undeclared-keys`, because the acquire script touches slot keys it builds itself.
- During a Redis Cluster slot migration a script can fail with `MOVED`, `ASK` or `TRYAGAIN`. The provider raises `ProviderError`; the generator keeps its lease until the fence and the heartbeat retries.

### `ZooKeeperProvider`

The ZooKeeper **session is the lease**. A slot is the ephemeral znode `{root}/{namespace}/workers/{slot}`, which ZooKeeper deletes when the session ends. `ttl_s` is not an argument: the client's session timeout is the TTL.

```python no-run
from kazoo.client import KazooClient

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.zookeeper import ZooKeeperProvider

client = KazooClient(hosts="zk1:2181,zk2:2181", timeout=15)
client.start()
gen = SnowflakeGenerator(SnowflakeConfig(), worker_ids=ZooKeeperProvider(client))
```

Install: `pip install 'snowflakekit[zookeeper]'`. Pass `acl=` (a list of kazoo `ACL` objects, for example `[make_digest_acl("ids", "secret", all=True)]`) to apply it to every znode the provider creates; with `None` the znodes get the client's default ACL, which is open unless the client sets `default_acl`. Parents that already exist keep their ACL. Limits: use one provider per client (one client is one session). The server clamps the requested session timeout to its `maxSessionTimeout` (40 s by default) and kazoo does not report the negotiated value, so the provider takes `ttl_s = min(client timeout, max_session_timeout_s)`. If your server's `maxSessionTimeout` is not 40 s, pass it as `max_session_timeout_s=`; keep the server's value at or above the client timeout. A client timeout above `max_session_timeout_s` gets `InsecureWorkerIdWarning`. Read-only clients (`KazooClient(read_only=True)`) are rejected with `ConfigError`, since a read-only server cannot create the ephemeral znodes. Beyond the time deadline, the provider also stops IDs the moment the connection is suspended or the session is lost.

### `EtcdProvider`

Slots are keys attached to an etcd lease. etcd deletes the key when the lease expires or is revoked.

```python no-run
from etcd3gw import Etcd3Client

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.etcd import EtcdProvider

client = Etcd3Client(host="etcd", port=2379)
gen = SnowflakeGenerator(SnowflakeConfig(), worker_ids=EtcdProvider(client, ttl_s=30))
```

Install: `pip install 'snowflakekit[etcd]'`. Create the client with a request `timeout` (`Etcd3Client(..., timeout=...)`) well below `ttl_s`; a client without one waits on a hung server. The worker key's value is the owner token, `"<hostname>:<pid>:<uuid4>"` by default (visible to anyone who can read the prefix); pass `owner=` to replace it. Limits: it uses the HTTP gateway through `etcd3gw`. The etcd lease is `ceil(ttl_s)` seconds (at least 1), while the local deadline uses `ttl_s`, so the local side is never later than the server's.

### Capacity

A lease provider can hold only as many generators as it has slots. With the default layout, `target="worker"` gives 32 slots, `target="node"` 32, and `"combined"` 1024. When all are taken, `acquire` raises `NoWorkerIdAvailableError`. Slots are returned on `close()`, or after the TTL if the process died. A restart within the TTL may therefore briefly get a different slot than before; that is fine, because the next holder inherits the last timestamp of whichever slot it gets.

### Timeouts for ready-made clients

`RedisProvider`, `EtcdProvider` and `ZooKeeperProvider` use a client you build, so the client owns the timeouts. A renewal slower than the renew interval (`ttl_s / 3`) is useless, and a call with no timeout can block the heartbeat, and with it every `ensure()` once the lease is fenced, until the TCP stack gives up.

| Backend | Set | Suggested value |
| --- | --- | --- |
| Redis | `socket_timeout`, `socket_connect_timeout` | at most `ttl_s / 6` |
| etcd (`etcd3gw`) | `Etcd3Client(timeout=...)` | at most `ttl_s / 6` |
| ZooKeeper (`kazoo`) | `KazooClient(timeout=...)` is the session timeout and the lease TTL; `connection_retry` and `command_retry` should have a bounded `max_delay` and `deadline` | session timeout of at least 10 s |

### Async providers

`AsyncRedisProvider`, `AsyncPostgresProvider` and any provider whose `acquire` is a coroutine do their lease I/O on a thread the library owns: one daemon thread per process, running its own event loop, started on first use. Your application's event loop never runs lease I/O. So:

- A blocked event loop (CPU work, a sync call that should not be there) does not stop lease renewal, and ID generation keeps working when the loop is free again.
- A whole-process freeze (`SIGSTOP`, a paused VM, a debugger) or a C extension that holds the GIL past the fence still fences the lease: nothing can renew it, so the generator stops issuing IDs before another process can take the slot. That is intended.
- Sync and async methods both work with every provider. In async code use `await gen.astart()` at startup (for example in the app's lifespan) and `anext_id()` after it. `next_id()` on the event loop's thread also works, but its first lease acquire blocks the loop until the backend answers, and so does a long sequence wait; each case warns once with a `RuntimeWarning`.
- Each call to the provider waits at most `ttl_s` seconds (acquire: at least 30 s) and then fails with `ProviderError`. A lease acquired after its caller gave up is released at once, except on Redis: if the cancel lands after the server already ran the acquire script, the slot stays held until its TTL runs out. That cannot cause duplicate IDs, it only delays reuse of the slot.
- Sync `next_id()` on the event loop's thread, after the lease has been fenced (a failed renewal, a long freeze), blocks the loop until a renewal succeeds or fails. With Redis that takes up to about 2 x `socket_timeout` (the heartbeat's renewal holds the lease manager's lock, then a second renewal runs); with asyncpg up to `ttl_s`, because only the connect timeout is set. No warning is given. In async code use `await gen.anext_id()`, which waits in a worker thread and leaves the loop free.
- The provider owns its connection: it gets a URL or DSN, not a client or pool made on your loop, because those belong to the loop that made them. In a forked child, the provider drops the parent's client without closing it (the sockets belong to the parent) and the child starts its own I/O thread.

## Trust model

The lease backend is the source of truth for who owns which worker ID. Anyone who can write to the namespace can delete or overwrite a slot (two holders of one slot, so duplicate IDs) or raise a stored `last_ts` (the slot's next timestamps then jump ahead, or the generator refuses to start). Treat the namespace like a signing key's store:

- Make the lease backend writable only by the services that generate IDs. Give each ID space its own namespace, database, key prefix or znode root, and do not share it with application data.
- Read access also tells an attacker which hosts and processes hold slots, because the default owner token is `"<hostname>:<pid>:<uuid4>"`. Pass `owner=` where you do not want that. The providers keep owner tokens out of their exception messages and the token out of `repr(lease)`.
- Minimal permissions per backend:
  - **PostgreSQL / MySQL:** a dedicated role with `SELECT, INSERT, UPDATE` on the lease table only. With `create_table=True` the role also needs `CREATE` once; create the table as an admin and run the services with `create_table=False`.
  - **Redis:** an ACL user limited to the namespace's keys and the commands the scripts run, for example `ACL SETUSER ids on >secret '~{snowflakekit:orders}:*' -@all +evalsha +eval +script\|load +get +set +del +pexpire +hget +hset`. The scripts use `SET`, `GET`, `DEL`, `PEXPIRE`, `HGET` and `HSET`. Check a new ACL with `ACL LOG` before relying on it, and use TLS and a password.
  - **ZooKeeper:** pass `acl=` and authenticate the client (`KazooClient(auth_data=[("digest", "ids:secret")])`) so only that identity can create and write the namespace's znodes; give other identities read-only access or none.
  - **etcd:** enable authentication and a role with read and write permission on the key prefix only (`etcdctl role grant-permission ids --prefix=true readwrite /snowflakekit/`).
- Encrypt the connection (TLS) when the backend is not on a private link; the owner token and the timestamps travel in the clear otherwise.

## Combining providers

`CompositeProvider(node=..., worker=...)` takes the node ID from one provider and the worker ID from another. The node is acquired first. If the worker acquire fails, the node lease is released. The combined lease expires with the earlier of the two parts, and `last_timestamp_ms` is the larger. It supports synchronous providers only.

The usual pairing is a Kubernetes StatefulSet for the node and a per-pod slot for gunicorn workers:

```python posix
import tempfile

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.composite import CompositeProvider
from snowflakekit.providers.k8s import K8sOrdinalProvider
from snowflakekit.providers.slots import SlotProvider

with tempfile.TemporaryDirectory() as lock_dir:
    provider = CompositeProvider(
        node=K8sOrdinalProvider(target="node", environ={"POD_INDEX": "3"}),
        worker=SlotProvider(lock_dir, target="worker"),
    )
    with SnowflakeGenerator(SnowflakeConfig(), worker_ids=provider) as gen:
        info = gen.parse(gen.next_id())
        print(info.node_id, info.worker_id)  # 3 0
```

Pod 3 gets node 3, and each process in the pod gets its own worker ID from the lock files. A composite is static only if both parts are static, so a composite with a `SlotProvider` part is a lease provider and a forked child re-acquires.

## Writing your own provider

A provider is any object with three methods. Return a `Lease` from `acquire` and `renew`. Set `expires_at` from `clock.monotonic()` read **before** the request plus the TTL, so the local deadline is never later than the backend's. Raise `LeaseLostError` from `renew` when you find the slot is no longer yours. Raise `NoWorkerIdAvailableError` when nothing is free. A Consul recipe, using a session with a TTL and one key per slot:

```python no-run
import time
import consul
from snowflakekit import Lease, LeaseLostError, NoWorkerIdAvailableError, SnowflakeConfig

class ConsulProvider:
    def __init__(self, client: consul.Consul, ttl_s: float = 30.0) -> None:
        self.c, self.ttl = client, ttl_s

    def acquire(self, config: SnowflakeConfig) -> Lease:
        before = time.monotonic()
        sid = self.c.session.create(ttl=int(self.ttl), behavior="delete")
        for slot in range(config.max_worker_id + 1):
            if self.c.kv.put(f"snowflakekit/{slot}", sid, acquire=sid):
                last = self.c.kv.get(f"snowflakekit/last_ts/{slot}")[1]
                ts = int(last["Value"]) if last else None
                return Lease(config.node_id, slot, before + self.ttl, self.ttl, ts, sid)
        raise NoWorkerIdAvailableError("every slot is held")

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        before = time.monotonic()
        if not self.c.session.renew(lease.token):
            raise LeaseLostError("consul session expired")
        self.c.kv.put(f"snowflakekit/last_ts/{lease.worker_id}", str(last_timestamp_ms))
        return Lease(lease.node_id, lease.worker_id, before + self.ttl, self.ttl, None, lease.token)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.c.kv.put(f"snowflakekit/last_ts/{lease.worker_id}", str(last_timestamp_ms))
        self.c.session.destroy(lease.token)
```

Fencing applies to it with no extra work. The generator wraps any provider that is not static in a lease manager, which runs `renew` every `ttl / 3`, stops issuing IDs `ttl / 5` before `expires_at`, and floors the next holder's first ID at the `last_timestamp_ms` you return from `acquire`. Two things are yours to get right: the deadline must be conservative (read the monotonic clock before the request), and the backend must not free the slot before that deadline. The recipe above is a sketch: it keeps `last_ts` as a plain overwrite, which is not safe if a stale holder writes after a new one; a real provider stores the maximum with a compare-and-set. Validate your provider with `snowflakekit.testing.provider_conformance` (or `aprovider_conformance` for an async one). An async provider runs on the library's own event loop thread (see [async providers](#async-providers)), so create its client inside the coroutines on first use, not in `__init__` on your application's loop. One I/O loop serves the whole process, so a blocking call inside an `async def` provider (sync I/O, `time.sleep`) stalls lease renewals for every generator in the process; use awaitable I/O only.

## Checklist

- Pick a **namespace** per system, and keep it fixed across deploys.
- Pick `ttl_s` from how long you can tolerate no IDs after a backend outage, not from how fast you want failover. The default of 30 s fences at 24 s and renews every 10 s.
- Call `gen.start()` (or `await gen.astart()`) at startup so a missing slot fails the boot, not the first request.
- Call `gen.close()` (or `await gen.aclose()`) on shutdown so the slot and the last timestamp are handed over at once.
- Read `gen.stats()` for `lease_acquisitions` and `lease_renew_failures` and alert on failures.
