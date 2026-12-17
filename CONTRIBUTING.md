# Contributing to snowflakekit

Thanks for your interest in improving snowflakekit. Bug reports, fixes, docs and
new features are all welcome.

## Reporting bugs and asking for features

Open an issue at <https://github.com/Iamsdt/snowflakekit/issues>. For a bug,
include:

- the snowflakekit and Python versions,
- the `SnowflakeConfig` you used,
- a minimal snippet that reproduces the problem, and what you expected instead.

Security problems should **not** go in a public issue; see [SECURITY.md](SECURITY.md).

## Development setup

The project uses [uv](https://docs.astral.sh/uv/) and a `Makefile`.

```bash
git clone https://github.com/Iamsdt/snowflakekit.git
cd snowflakekit
make install   # create .venv and install the package with dev dependencies
make test      # run the test suite
```

Run `make help` to see every target.

## Making a change

1. Fork the repository and create a branch from `main`
   (for example `fix/sequence-overflow` or `feat/custom-epoch`).
2. Keep the change focused: one fix or feature per pull request.
3. Add or update tests in `tests/` for any behaviour you change.
4. Update `README.md` if the public API or usage changes, and add a line under
   **Unreleased** in [CHANGELOG.md](CHANGELOG.md).
5. Make sure `make test` passes.
6. Open a pull request that explains *what* changed and *why*.

## Code style

- Python 3.11+ compatible code, with type hints on public functions.
- Keep the library free of runtime dependencies.
- Public classes and methods need docstrings.

## Releases

Releases are cut by the maintainer with `make release`; contributors do not need
to bump versions.

## License

Contributions are licensed under the [Apache License, Version 2.0](LICENSE). Per
section 5 of the license, any contribution you intentionally submit for inclusion
in the project is under its terms, with no additional terms or conditions. No CLA
or sign-off is required.

## Code of conduct

This project follows the [Code of Conduct](CODE_OF_CONDUCT.md). By taking part,
you agree to uphold it.
