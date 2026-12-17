r"""Compare snowflakekit with other ID generators using pyperf.

Run it with the competitors installed on the fly (no project changes)::

    uv run --with pyperf --with snowflake-id --with uuid-utils \
        --with python-ulid --with uuid6 python benchmarks/compare.py

Pass ``--fast`` (a pyperf flag) for a quick run of a few minutes. The results
are written to ``docs/benchmarks.md`` (change it with ``--markdown PATH``). Each
Python version gets its own section; a rerun replaces only its own section.
"""

from __future__ import annotations

import asyncio
import os
import platform
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path

import pyperf

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.runtime.clock import SystemClock
from snowflakekit.testing import MemoryRegistry

THREADS = 8
BATCH = 1000
DEFAULT_MD = Path(__file__).resolve().parent.parent / "docs" / "benchmarks.md"

SCENARIOS = {
    "single": "single thread, one ID per call",
    "batch": f"batch of {BATCH} per call, cost per ID",
    "threads": f"{THREADS} threads, one ID per call, cost per ID (wall time)",
    "async": "one event loop, one ID per await",
}


def _snowflakekit_default() -> SnowflakeGenerator:
    return SnowflakeGenerator(worker_ids=1)


def _snowflakekit_wide() -> SnowflakeGenerator:
    # 18 sequence bits: 262,144 IDs per ms, so batches do not wait.
    config = SnowflakeConfig(node_bits=0, worker_bits=4, sequence_bits=18)
    return SnowflakeGenerator(config, worker_ids=1)


def _snowflakekit_leased() -> SnowflakeGenerator:
    # Worker IDs come from an in-memory lease (no infrastructure), so every
    # ID also pays for the lease check that production lease providers need.
    clock = SystemClock()
    provider = MemoryRegistry(clock).provider()
    return SnowflakeGenerator(worker_ids=provider, clock=clock)


def _spin(gen: object) -> Callable[[], int]:
    """Wrap snowflake-id: it returns None when the sequence is used up."""
    nxt = gen.__next__  # type: ignore[attr-defined]

    def call() -> int:
        while True:
            value = nxt()
            if value is not None:
                return int(value)

    return call


def _build(name: str) -> dict[str, object] | None:
    """Return a dict of callables for one competitor, or None if unavailable."""
    if name == "snowflakekit":
        gen = _snowflakekit_default()
        return {"one": gen.next_id, "many": gen.next_ids, "aone": gen.anext_id}
    if name == "snowflakekit (18-bit sequence)":
        gen = _snowflakekit_wide()
        return {"one": gen.next_id, "many": gen.next_ids, "aone": gen.anext_id}
    if name == "snowflakekit (leased)":
        gen = _snowflakekit_leased()
        return {"one": gen.next_id, "many": gen.next_ids, "aone": gen.anext_id}
    if name == "snowflake-id":
        import snowflake

        lock = threading.Lock()
        call = _spin(snowflake.SnowflakeGenerator(1))

        def locked() -> int:
            with lock:  # the package is not thread-safe
                return call()

        return {"one": call, "locked": locked}
    if name == "uuid.uuid7":
        return {"one": uuid.uuid7} if hasattr(uuid, "uuid7") else None
    if name == "uuid-utils uuid7":
        import uuid_utils

        return {"one": uuid_utils.uuid7}
    if name == "uuid6 uuid7":
        import uuid6

        return {"one": uuid6.uuid7}
    if name == "python-ulid":
        import ulid

        return {"one": ulid.ULID}
    if name == "time.time_ns() baseline":
        return {"one": time.time_ns}
    raise ValueError(name)


COMPETITORS = [
    "snowflakekit",
    "snowflakekit (18-bit sequence)",
    "snowflakekit (leased)",
    "snowflake-id",
    "uuid.uuid7",
    "uuid-utils uuid7",
    "uuid6 uuid7",
    "python-ulid",
    "time.time_ns() baseline",
]


def _available(name: str) -> bool:
    try:
        return _build(name) is not None
    except ImportError:
        return False


def _time_single(name: str) -> Callable[[int], float]:
    one = _build(name)["one"]  # type: ignore[index]

    def run(loops: int) -> float:
        start = time.perf_counter()
        for _ in range(loops):
            one()
        return time.perf_counter() - start

    return run


def _time_batch(name: str) -> Callable[[int], float]:
    funcs = _build(name)
    many = funcs.get("many")  # type: ignore[union-attr]
    one = funcs["one"]  # type: ignore[index]

    def run(loops: int) -> float:
        start = time.perf_counter()
        if many is not None:
            for _ in range(loops):
                many(BATCH)
        else:
            for _ in range(loops):
                for _ in range(BATCH):
                    one()
        return time.perf_counter() - start

    return run


def _time_threads(name: str) -> Callable[[int], float]:
    funcs = _build(name)
    one = funcs.get("locked", funcs["one"])  # type: ignore[union-attr]

    def worker(count: int, barrier: threading.Barrier) -> None:
        barrier.wait()
        for _ in range(count):
            one()

    def run(loops: int) -> float:
        barrier = threading.Barrier(THREADS + 1)
        threads = [
            threading.Thread(target=worker, args=(loops, barrier))
            for _ in range(THREADS)
        ]
        for thread in threads:
            thread.start()
        barrier.wait()
        start = time.perf_counter()
        for thread in threads:
            thread.join()
        return time.perf_counter() - start

    return run


def _time_async(name: str) -> Callable[[int], float]:
    funcs = _build(name)
    aone = funcs.get("aone")  # type: ignore[union-attr]
    one = funcs["one"]  # type: ignore[index]

    async def main(loops: int) -> float:
        start = time.perf_counter()
        if aone is not None:
            for _ in range(loops):
                await aone()
        else:
            for _ in range(loops):
                one()
        return time.perf_counter() - start

    def run(loops: int) -> float:
        return asyncio.run(main(loops))

    return run


FACTORIES = {
    "single": (_time_single, 1),
    "batch": (_time_batch, BATCH),
    "threads": (_time_threads, THREADS),
    "async": (_time_async, 1),
}


def _fmt(seconds: float) -> str:
    ns = seconds * 1e9
    if ns >= 1000:
        return f"{ns / 1000:.2f} us"
    return f"{ns:.0f} ns"


def _cpu_name() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def _versions() -> list[str]:
    from importlib import metadata

    out = []
    for dist in (
        "snowflakekit",
        "snowflake-id",
        "uuid-utils",
        "uuid6",
        "python-ulid",
        "pyperf",
    ):
        try:
            out.append(f"{dist} {metadata.version(dist)}")
        except metadata.PackageNotFoundError:
            continue
    return out


HEADER = """---
title: Benchmarks
description: Measured cost per ID for snowflakekit against snowflake-id, UUIDv7 \
and ULID generators, with the machine and Python version.
---

# Benchmarks

Time to produce one ID (mean, with standard deviation), measured with \
[pyperf](https://pyperf.readthedocs.io/). Lower is better.

Scenarios:

""" + "\n".join(f"- `{key}`: {text}" for key, text in SCENARIOS.items())

NOTES = r"""## Reading the numbers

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
- **Leased worker IDs.** The row `snowflakekit (leased)` takes its worker ID \
from an in-memory lease provider, so each ID also pays for the lease check \
(monotonic clock read, wall budget, fencing). Real providers add no cost per ID, \
only a background renew.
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
"""

SECTION_MARK = "## Python "


def _section(results: dict[tuple[str, str], pyperf.Benchmark], fast: bool) -> str:
    names = [n for n in COMPETITORS if any(k[1] == n for k in results)]
    mode = "fast (pyperf --fast, fewer samples, noisier)" if fast else "full"
    lines = [
        f"{SECTION_MARK}{platform.python_version()}",
        "",
        f"- CPU: {_cpu_name()} ({os.cpu_count()} logical cores)",
        f"- OS: {platform.platform()}",
        f"- Interpreter: {platform.python_implementation()} "
        f"{platform.python_version()}",
        f"- Packages: {', '.join(_versions())}",
        f"- Mode: {mode}",
        f"- Date: {time.strftime('%Y-%m-%d')}",
        "",
        "| Generator | " + " | ".join(SCENARIOS) + " |",
        "|---|" + "---|" * len(SCENARIOS),
    ]
    for name in names:
        cells = []
        for scenario in SCENARIOS:
            bench = results.get((scenario, name))
            if bench is None:
                cells.append("n/a")
            else:
                cells.append(f"{_fmt(bench.mean())} +/- {_fmt(bench.stdev())}")
        lines.append(f"| {name} | " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def _write(path: Path, section: str) -> None:
    """Write the document, keeping sections of other Python versions."""
    sections: dict[str, str] = {}
    if path.exists():
        parts = path.read_text().split("\n" + SECTION_MARK)[1:]
        for part in parts:
            body = part.split("\n## Reading the numbers")[0].rstrip("\n") + "\n"
            sections[part.split("\n", 1)[0]] = SECTION_MARK + body
    key = section.split("\n", 1)[0].removeprefix(SECTION_MARK)
    sections[key] = section
    ordered = [sections[k] for k in sorted(sections, reverse=True)]
    path.write_text(HEADER + "\n\n" + "\n".join(ordered) + "\n" + NOTES)


def main() -> None:
    """Run every scenario for every available competitor."""
    runner = pyperf.Runner()
    runner.argparser.add_argument(
        "--markdown", default=str(DEFAULT_MD), help="where to write the table"
    )
    args = runner.parse_args()

    results: dict[tuple[str, str], pyperf.Benchmark] = {}
    for scenario, (factory, inner) in FACTORIES.items():
        for name in COMPETITORS:
            if not _available(name):
                print(f"skipping {name}: not available", file=sys.stderr)
                continue
            bench = runner.bench_time_func(
                f"{scenario}: {name}",
                lambda loops, f=factory, n=name: f(n)(loops),
                inner_loops=inner,
            )
            if bench is not None:
                results[(scenario, name)] = bench

    if args.worker or not results:
        return
    fast = bool(args.fast)
    _write(Path(args.markdown), _section(results, fast))
    print(f"wrote {args.markdown}", file=sys.stderr)


if __name__ == "__main__":
    main()
