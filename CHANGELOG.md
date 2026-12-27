# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Django REST Framework `SnowflakeIDField` (extra `drf`) writes IDs as decimal strings and validates incoming IDs against the configured layout.
- A guide to partitioning PostgreSQL tables by Snowflake ID and retiring old partitions.

## [1.1.0] - 2026-12-23

### Added

- `SnowflakeConfig.min_id_at()`, `max_id_at()` and `id_range()` for inclusive time queries.
- Lease outages are logged to the `snowflakekit` logger: renewal failing, IDs stopped, and recovery.
- A command-line guide for generating, inspecting, and encoding IDs, with JSON examples.
- A guide to storing Snowflake IDs in databases: column types, reading the timestamp in SQL, and indexes.
- A guide to sharding by ID: shard number in the node bits, routing a read from the ID, logical shards mapped to databases, and time-range queries per shard.
- A guide to querying by time with the ID instead of a `created_at` column.
- A Kubernetes deployment guide: Redis leases for a Deployment, `K8sOrdinalProvider` for a StatefulSet.

### Fixed

- `get_preset("default")` and `parse(value, preset="default")` now accept the same default layout as the CLI.

## [1.0.0] - 2026-12-17

**Major release — breaking changes.** The license also changes from MIT to Apache-2.0; the 0.1.x releases remain MIT.

### Migration from 0.1.x

The full guide, with runnable examples, is in [docs/migration.md](docs/migration.md).

| 0.1.x | 1.0.0 |
| --- | --- |
| `epoch` | `epoch_ms` |
| `total_bits` (a setting) | derived; give `sequence_bits` explicitly |
| `generate()` | `anext_id()` / `next_id()` (return `SnowflakeID`) |
| `extract_snowflake_info()` | `parse()`, returning `SnowflakeInfo` (UTC `datetime`, raw `timestamp_ms`) |
| static `encode_base62` / `decode_base62` | `snowflakekit.encoding.BASE62` |
| Python 3.7+ | Python >=3.11 |
| none | env prefix `SNOWFLAKEKIT_` |

The default layout is now Twitter-style 41/5/5/12 bits, signed, with the same epoch value (`1723323246031`). To keep producing IDs in the 0.1.x layout, pass the explicit config `SnowflakeConfig(epoch_ms=1723323246031, time_bits=39, node_bits=7, worker_bits=5, sequence_bits=13, signed=False)`. Warning: that layout passes 2^63 on 2033-04-27. There is no legacy preset or alias.

### New extras
`settings`, `pydantic`, `sqlalchemy`, `django`, `tortoise`, `redis`, `postgres` (`psycopg[binary]`), `asyncpg`, `mysql`, `zookeeper` and `etcd`; `all` installs every one.

### Changed

- `SnowflakeGenerator` emits `InsecureWorkerIdWarning` when it is built with `worker_ids=None` and the config left both `node_id` and `worker_id` at their defaults: every process then uses worker ID 0 and issues duplicate IDs. An explicit `0` (argument, config, environment variable) does not warn. The registry fallback generator (used by the Django, Tortoise and SQLAlchemy fields when nothing is registered) warns the same way when no worker ID is set. `SnowflakeConfig.ids_defaulted` reports the state. No default changes. See [worker IDs](docs/worker-ids.md).
- `bits32` is now 31 bits (21 time in 1 s units, 2 worker, 8 sequence) so every ID fits a signed 32-bit `INT` (at most `2**31 - 1`). Before, IDs set bit 32 about 12 days after the epoch and overflowed an `INT` column. Lifetime (about 24 days) and 256 IDs/s per generator are unchanged; the worker ID range drops from 0..7 to 0..3.
- New `SnowflakeConfig.max_bits` (also `from_layout`, `from_env`/`SNOWFLAKEKIT_MAX_BITS`, `from_mapping` and `Settings`): a layout wider than `max_bits` raises `ConfigError`. `bits32` sets it to 31.
- `describe()` reports `fits int32 (signed)` and `int32 safe until` (`LayoutReport.fits_int32_signed`, `int32_safe_until`).
- Faster generation, same guarantees: `next_id()` and `anext_id()` take a lock-protected fast path in the common case (about 1.2 µs to about 0.5 µs per ID on CPython 3.13). `next_ids()`/`anext_ids()` build each run with `range()` after one checked step (13 ns per ID with an 18-bit sequence). `next_ids(1)` uses the single-ID path, and a used-up sequence waits only until the next time unit starts. Patching `time.time_ns` or a clock's `now_ms` after the generator is built still takes effect.
- Fencing: the lease check and the ID's timestamp now use the same clock reading (`LeaseManager.peek_at(now_ms)`), so a pause between the two can no longer issue an ID stamped after the lease's fence. Custom lease holders that expire should implement `peek_at`.
- `Codec.decode` rejects text longer than `Codec.max_length` (the width of a 129-bit value) with `DecodeError`, so one huge string can no longer stall a decode (it was quadratic). New `bits=` argument tightens the cap and rejects values that do not fit. `parse()` raises `DecodeError` for over-long decimal strings instead of CPython's `ValueError`. `SnowflakeIDStr` rejects values above `2**64 - 1` and its JSON schema has `maxLength: 20`.
- New `Codec.decode(text, strict=True)` accepts only the exact output of `encode` (no extra leading zeros, no other case, no base32 aliases); use it when the text is a cache or uniqueness key. See `docs/encodings.md`.
- Faster codecs: hex and decimal use the builtins, base36 and base32 decode with `int(text, base)`, base62 and base58 divide in chunks. Output and error positions are unchanged.
- Benchmarks: new leased-path row in `benchmarks/compare.py` and codec and leased cases in `benchmarks/test_regression.py`.
- Providers: `MySQLProvider` and `PostgresProvider` set connect, read/write and statement timeouts by default (fractions of `ttl_s`) and accept overrides. `MySQLProvider` accepts `ssl=` and passes other keyword arguments to `pymysql.connect` (it still forces `autocommit=False` and `CLIENT.FOUND_ROWS`). `RedisProvider` warns (`InsecureWorkerIdWarning`) when the client has no socket timeout.
- Providers: `ZooKeeperProvider(acl=...)` applies an ACL to every znode it creates; `RedisProvider`, `AsyncRedisProvider` and `EtcdProvider` accept `owner=`. Owner tokens are left out of `repr(lease)` and of the "not issued by" errors.
- Docs: trust model (backend access, minimal permissions per backend, `SECURITY.md`), required client timeouts, and thread scaling with 3.14t numbers.
- CI: every GitHub Action is pinned to a commit SHA, Dependabot covers actions and `uv`, and a `pip-audit` job checks the locked dependencies.
- License changed from MIT to Apache-2.0; 0.1.x releases remain MIT.
- Default layout is Twitter-style 41/5/5/12, signed, with the same epoch value; Python >=3.11; env prefix `SNOWFLAKEKIT_`.
- `generate()` is replaced by `next_id()` / `anext_id()`.

### Added
- Batch 1 core pieces: `SnowflakeConfig` (validation, `describe()`, `from_env`, `from_mapping`), `Layout` and `Segment`, `LayoutReport`, the pure sequencer (`SequencerState`, `step`, `step_batch`, `skew_ms`), clocks (`SystemClock`, `MonotonicClock`), presets (`twitter`, `sonyflake`, `discord`, `instagram`, `mastodon`, `js_safe`, `bits32`, `bits48`, `bits96`), `parse` and `SnowflakeInfo`, `encoding`, the error hierarchy, `GeneratorStats`, the provider base types, `MemoryRegistry`/`MemoryProvider` and a provider conformance suite.
- An expired layout can still be constructed (for `parse()` of historic IDs); it emits `SnowflakeLayoutWarning`.
- `LICENSE`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md` and this changelog.
- `Makefile` for development and releases.
- Batch 2 generator and core providers: `SnowflakeGenerator` (`next_id`, `anext_id`, `next_ids`, `anext_ids`, one lock shared by sync and async callers, `start`/`close` and context managers, `stats()`); the at-fork registry; `LeaseManager` with heartbeat renewal and self-fencing; worker-ID providers `EnvProvider`, `HostnameHashProvider`, `K8sOrdinalProvider`, `PrivateIPProvider`, `SlotProvider` (per-host `flock` slots), `SqlLeaseProvider` with the `SQLITE` dialect, and `CompositeProvider`, all importable from `snowflakekit.providers`.
- `snowflakekit.SnowflakeID = NewType("SnowflakeID", int)`, returned by `next_id()`/`anext_id()` (and as list items by `next_ids()`/`anext_ids()`) and used for `SnowflakeInfo.id`. It is a plain `int` at runtime and a ready-made key for dependency-injection containers.
- Fork safety: a generator whose worker ID comes from inherited process state (an int, tuple or callable, `EnvProvider`, `HostnameHashProvider`, `K8sOrdinalProvider`, `PrivateIPProvider`, or a `CompositeProvider` made only of such parts) raises `ForkedGeneratorError` in a forked child instead of reusing the parent's ID. Lease providers re-acquire a new ID in the child.
- Batch 3 extras providers, importable from `snowflakekit.providers` without loading their dependency: `RedisProvider` and `AsyncRedisProvider` (`[redis]`, Lua scripts under one Cluster hash tag), `PostgresProvider` and the `POSTGRES` dialect (`[postgres]`, now `psycopg[binary]`), `MySQLProvider` and the `MYSQL` dialect (`[mysql]`), `ZooKeeperProvider` (`[zookeeper]`, ephemeral znodes; the session is the lease) and `EtcdProvider` (`[etcd]`, etcd leases). Each raises `MissingExtraError` with the pip hint when its package is missing.
- `SnowflakeOptions` and `SnowflakeSettings` (`[settings]`, pydantic-settings): configure a generator from init kwargs, `SNOWFLAKEKIT_*` env vars or a `.env` file, with a `worker_id_strategy` (`static`, `env`, `k8s`, `ip`, `slot`, `hostname`).
- An `[asyncpg]` extra (`asyncpg>=0.30`), included in `[all]`, for the asyncpg provider.
- End-to-end fencing: the generator, `LeaseManager` and the fork registry are tested together for failover (no overlapping IDs between the old and new holder of a slot) and real `fork()` with lease providers.
- Providers may define `lease_fenced(lease) -> bool` (no I/O); `LeaseManager` checks it on every ID. `ZooKeeperProvider` uses it to stop issuing IDs as soon as its connection is suspended or its session is lost, and warns (`InsecureWorkerIdWarning`) when the client's session timeout is above `max_session_timeout_s` (default 40 s, ZooKeeper's default `maxSessionTimeout`), which also caps the lease TTL.
- `AsyncPostgresProvider` (`[asyncpg]`, `snowflakekit.providers.asyncpg`), an async lease provider on asyncpg that takes a DSN; importable from `snowflakekit.providers`.
- `SnowflakeIDStr` (`[pydantic]`, `snowflakekit.integrations.pydantic`): an `int` in Python, a string in JSON, with a `string` JSON schema.
- SQLAlchemy helpers `snowflake_column()` and `snowflake_mapped_column()` (`[sqlalchemy]`, `snowflakekit.integrations.sqlalchemy`): a `BIGINT` primary key whose default draws an ID from a generator, a registry name or the registry default; layouts wider than 63 bits raise `ConfigError`.
- Django (`snowflakekit.integrations.django.SnowflakeField`) and Tortoise ORM (`snowflakekit.integrations.tortoise.SnowflakeField`) model fields that fill the ID on insert, from a generator, a registry name or the registry default (see the registry entry below).
- `SnowflakeGenerator.is_async`: whether the worker-ID provider is async (informational; sync and async methods work with every provider). `SnowflakeGenerator.closed`: whether `close()`/`aclose()` was called.
- Default generator registry: `set_default_generator(gen, name=...)`, `get_generator()`, `new_id()` and `id_factory(name)`, exported from `snowflakekit`. ORM fields no longer hold a generator: the Tortoise and Django `SnowflakeField` and the SQLAlchemy `snowflake_column` / `snowflake_mapped_column` take a generator, a registry name or nothing, and look the generator up on every ID, so a model can be declared before the generator is created at startup (for example in a FastAPI lifespan). Registration is set-once per name; a closed generator counts as not registered for `set_default_generator` (`get_generator()` still returns it, and `new_id()` then raises `RuntimeError`). With nothing registered, one shared generator is built from the environment, and once `get_generator()` has handed it out a later `set_default_generator` raises, because IDs from it may carry another worker ID; pass `replace=True` to override. `override_generator` and `reset_generators` are for tests. `new_id` works as `default=` or `default_factory=` in any other ORM.
- Async providers run on a library-owned I/O thread: one daemon thread per process with its own event loop, started on first use and restarted in a forked child. A sync adapter (`snowflakekit.runtime._iothread.SyncProviderAdapter`) runs each coroutine there with a timeout (`ttl_s`; acquire at least 30 s), so `LeaseManager` only sees sync providers and renews every lease from its heartbeat thread. A blocked application event loop no longer stops renewal or fails ID generation; a whole-process freeze or a C extension holding the GIL past the fence still fences, as intended. A lease acquired after its caller gave up is released at once (on Redis, a cancel that lands after the server ran the acquire script holds the slot until its TTL; no duplicate IDs), and leases are still released at interpreter exit.
- `next_id()`, `next_ids()` and `start()` work with async providers. Called on an event loop's thread, the sync path warns once (`RuntimeWarning`) when it must acquire the first lease there (call `await gen.astart()` at startup) and once when it sleeps longer than 10 ms for the sequence or the clock (use `anext_id()` or a layout with more sequence bits). After the lease is fenced, sync `next_id()` on the loop thread blocks the loop until a renewal ends (up to about 2 x `socket_timeout` on Redis, up to `ttl_s` on asyncpg); use `anext_id()` in async code. Sync `close()` works inside a running loop.
- `AsyncRedisProvider` takes a URL (or `client_factory=`), not a client, and builds its own client on first use, with `socket_timeout` and `socket_connect_timeout` of `ttl_s / 6` by default; passing a client raises `TypeError`. It drops a client made on another event loop or before a fork. `RedisProvider.from_url(url, ...)` builds a sync provider with the same default timeouts.
- `AsyncPostgresProvider` does not accept `pool=` (`TypeError`): a pool is bound to the loop that created it. Each call opens its own connection from `dsn`, with `connect_kwargs=` passed to `asyncpg.connect` (`timeout` defaults to `ttl_s / 6`; use `statement_cache_size=0` behind PgBouncer in transaction pooling mode), or from `connect=`, an async factory called for each operation (rotating passwords, custom SSL contexts).
- `LeaseHolder` protocol: sync methods only (`ensure()`, `close()`, `peek()`, ...); the generator runs `ensure()` and `close()` in a worker thread for async callers. `LeaseManager` has no `bind_loop()` or async heartbeat task; its `aensure()`, `atick()` and `aclose()` run the sync methods in a worker thread.
- The `snowflakekit` command (also `python -m snowflakekit`) with `generate`, `inspect`, `layout`, `encode` and `decode`.
- Guides in `docs/` (layouts, encodings, choosing an ID, worker IDs, clock/fork/fencing, integrations, dependency injection, migration) and examples in `examples/`; every runnable code block in `README.md` and `docs/` is executed by the test suite.
- Lease hardening (Batch 5): lease deadlines use a suspend-safe monotonic clock (`CLOCK_BOOTTIME` on Linux, `clock_gettime(CLOCK_MONOTONIC)` on macOS) plus a wall-clock fence that catches a host resume; `LeaseManager` clamps a provider's deadline to its own clock read plus `ttl_s`; `CompositeProvider` forwards `lease_fenced`; sync `close()` waits at most `max(5 s, ttl_s)` for an in-flight renewal; `ClockMovedBackwardsError.handover` marks a refusal caused by the previous slot holder's clock.
- `SlotProvider(ttl_s=, clock=)`: a local 30 s lease renewed every 10 s that checks and touches the lock file (a deleted file stops IDs at the next renewal), and a `held` marker that floors the next holder at the current time after an unclean death.
- SQL providers: slots are capped at `2**31 - 1` to fit the 32-bit `slot` column (`bits96` with `target="combined"` works on Postgres); the asyncpg claim is cancel-safe (a cancel after `COMMIT` releases the slot); MySQL `namespace`/`owner` columns use `utf8mb4_bin` and longer than 255 characters are refused at construction; Postgres transactions pin `READ COMMITTED`.
- Redis acquire scans in windows of 1024 slots per script call; etcd walks slots lazily; ZooKeeper reclaims znodes created by a lost `create` reply, takes `max_session_timeout_s=`, and rejects read-only clients. Every extras provider raises `MissingExtraError` at construction, not at import.
- `provider_conformance(..., advance=)` for providers whose expiry runs on their own clock.
- Format: the `instagram` preset defaults to `INSTAGRAM_EPOCH_MS` (2011-08-24); `presets.SONYFLAKE_V1_EPOCH_MS` for sony/sonyflake v1 IDs; `parse(..., epoch_ms=)` overrides a preset's epoch; `compose()` rejects non-integer parts; `Layout.order` is a tuple.
- CLI: `encode --bits`, and `inspect --preset default`, `--from-env [PREFIX]` and `--codec`.
- CI on Linux (Python 3.11 to 3.14), macOS, Windows and free-threaded 3.14, integration tests against real services, and a tag-triggered release workflow using PyPI Trusted Publishing.

### Fixed
- `SqlLeaseProvider` replaces its table-creation lock in a forked child, so a fork during the first `CREATE TABLE` no longer deadlocks the child.
- `SnowflakeConfig.end_of_life` no longer raises `OverflowError` for layouts that outlive year 9999 (`mastodon`, `bits96`); it is clamped to `datetime.max`, as in `describe()`.
- ID generation no longer wraps the time field silently: it raises `OverflowError` when the time bits are exhausted and `ValueError` when the epoch is in the future.

### Removed
- Legacy `setup.py` and `setup.config`; `pyproject.toml` is the only build config.

## [0.1.1]

- Refactored `SnowflakeIDConfig` and `SnowflakeIDGenerator` for readability.

## [0.1.0]

- First release: async Snowflake ID generation, configurable bit layout,
  Base62 encoding and ID decoding.
