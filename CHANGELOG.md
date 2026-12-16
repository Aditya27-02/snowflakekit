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

### Fixed
- `generate()` no longer wraps the time field silently: it raises `OverflowError` when the time bits are exhausted and `ValueError` when the epoch is in the future.

### Removed
- Legacy `setup.py` and `setup.config`; `pyproject.toml` is the only build config.

## [0.1.1]

- Refactored `SnowflakeIDConfig` and `SnowflakeIDGenerator` for readability.

## [0.1.0]

- First release: async Snowflake ID generation, configurable bit layout,
  Base62 encoding and ID decoding.
