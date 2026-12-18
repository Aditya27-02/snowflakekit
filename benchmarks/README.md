# Benchmarks

`compare.py` measures the cost of one ID for snowflakekit and several other
generators, using [pyperf](https://pyperf.readthedocs.io/). It does not add any
dependency to the project: the competitors are installed on the fly by `uv`.

```bash
uv run --with pyperf --with snowflake-id --with uuid-utils \
    --with python-ulid --with uuid6 python benchmarks/compare.py
```

Add `--fast` (a pyperf flag) for a run of a few minutes; the numbers are noisier.
Use `uv run --python 3.14 ...` to run on another Python. `uuid.uuid7()` is only
measured on 3.14 and later.

The script writes `docs/benchmarks.md` (override with `--markdown PATH`). Each
Python version has its own section, and a rerun replaces only its own section.

Scenarios: one ID per call in one thread, `next_ids(1000)` (cost per ID), 8
threads, and `anext_id` in one event loop. The snowflakekit rows use a static
worker ID, so no provider I/O is measured. Read the notes in
[docs/benchmarks.md](../docs/benchmarks.md) before comparing rows: the other
generators have different output sizes and guarantees.

See [the mypyc experiment](mypyc.md) for native-wheel measurements, compatibility
checks, and the reason to keep the default wheel pure Python.
