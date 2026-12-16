# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- License changed from MIT to Apache-2.0 starting with 1.0.0; 0.1.x releases remain MIT.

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
- An `[asyncpg]` extra (`asyncpg>=0.30`), included in `[all]`, reserved for the asyncpg provider.
- End-to-end fencing: the generator, `LeaseManager` and the fork registry are tested together for failover (no overlapping IDs between the old and new holder of a slot) and real `fork()` with lease providers.
- Providers may define `lease_fenced(lease) -> bool` (no I/O); `LeaseManager` checks it on every ID. `ZooKeeperProvider` uses it to stop issuing IDs as soon as its connection is suspended or its session is lost, and warns (`InsecureWorkerIdWarning`) when the client's session timeout is above 40 s, ZooKeeper's default `maxSessionTimeout`.

### Fixed
- `SqlLeaseProvider` replaces its table-creation lock in a forked child, so a fork during the first `CREATE TABLE` no longer deadlocks the child.
- `generate()` no longer wraps the time field silently: it raises `OverflowError` when the time bits are exhausted and `ValueError` when the epoch is in the future.

### Removed
- Legacy `setup.py` and `setup.config`; `pyproject.toml` is the only build config.

## [0.1.1]

- Refactored `SnowflakeIDConfig` and `SnowflakeIDGenerator` for readability.

## [0.1.0]

- First release: async Snowflake ID generation, configurable bit layout,
  Base62 encoding and ID decoding.
