# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- License changed from MIT to Apache-2.0 starting with 1.0.0; 0.1.x releases remain MIT.

### Added
- `LICENSE`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md` and this changelog.
- `Makefile` for development and releases.

### Fixed
- `generate()` no longer wraps the time field silently: it raises `OverflowError` when the time bits are exhausted and `ValueError` when the epoch is in the future.

### Removed
- Legacy `setup.py` and `setup.config`; `pyproject.toml` is the only build config.

## [0.1.1]

- Refactored `SnowflakeIDConfig` and `SnowflakeIDGenerator` for readability.

## [0.1.0]

- First release: async Snowflake ID generation, configurable bit layout,
  Base62 encoding and ID decoding.
