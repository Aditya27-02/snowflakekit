"""Uniqueness of SnowflakeGenerator under contention.

Threads, ``asyncio.gather`` and mixed sync/async callers all share one
generator and its single ``threading.Lock``. The FakeClock tests are fast
and force many sequence waits; the ``slow`` tests use the real clock.
"""

from __future__ import annotations

import asyncio
import itertools
import threading
from collections.abc import Callable

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.testing import FakeClock

# These tests exercise the generator, not worker-ID policy.
pytestmark = pytest.mark.filterwarnings(
    "ignore:no worker ID was set:snowflakekit.errors.InsecureWorkerIdWarning"
)


def run_threads(n: int, work: Callable[[], list[int]]) -> list[list[int]]:
    """Run ``work`` in ``n`` threads released together; return each result."""
    barrier = threading.Barrier(n)
    results: list[list[int]] = [[] for _ in range(n)]
    errors: list[BaseException] = []

    def target(i: int) -> None:
        try:
            barrier.wait()
            results[i] = work()
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=target, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]
    return results


def assert_increasing(ids: list[int]) -> None:
    assert all(a < b for a, b in itertools.pairwise(ids))


def assert_unique(per_caller: list[list[int]], expected: int) -> None:
    flat = [i for ids in per_caller for i in ids]
    assert len(flat) == expected
    assert len(set(flat)) == expected
    for ids in per_caller:
        assert_increasing(ids)


# -- FakeClock: tiny sequence, constant sequence waits ------------------------


def tiny_seq_config() -> SnowflakeConfig:
    # 2-bit sequence: 4 IDs per ms, so nearly every few calls wait.
    return SnowflakeConfig(time_bits=51, sequence_bits=2)


def test_threads_with_waits_fake_clock() -> None:
    clock = FakeClock()
    gen = SnowflakeGenerator(tiny_seq_config(), clock=clock)
    results = run_threads(8, lambda: [gen.next_id() for _ in range(2_000)])
    assert_unique(results, 16_000)
    assert gen.stats().ids_generated == 16_000
    assert gen.stats().sequence_waits > 0
    assert not gen._lock.locked()


def test_threads_batches_and_singles_fake_clock() -> None:
    clock = FakeClock()
    gen = SnowflakeGenerator(tiny_seq_config(), clock=clock)

    def work() -> list[int]:
        out: list[int] = []
        for i in range(200):
            if i % 2:
                out.extend(gen.next_ids(7))
            else:
                out.append(gen.next_id())
        return out

    results = run_threads(6, work)
    assert_unique(results, 6 * (100 * 7 + 100))


async def test_gather_with_waits_fake_clock() -> None:
    clock = FakeClock()
    gen = SnowflakeGenerator(tiny_seq_config(), clock=clock)

    async def task(i: int) -> list[int]:
        out: list[int] = []
        for j in range(20):
            if (i + j) % 3 == 0:
                out.extend(await gen.anext_ids(5))
            else:
                out.append(await gen.anext_id())
            await asyncio.sleep(0)
        return out

    results = await asyncio.gather(*(task(i) for i in range(200)))
    total = sum(len(r) for r in results)
    assert_unique(list(results), total)
    assert clock.sleeps


async def test_mixed_threads_and_tasks_fake_clock() -> None:
    clock = FakeClock()
    gen = SnowflakeGenerator(tiny_seq_config(), clock=clock)
    thread_results = asyncio.to_thread(
        run_threads, 4, lambda: [gen.next_id() for _ in range(1_000)]
    )

    async def task() -> list[int]:
        out: list[int] = []
        for _ in range(20):
            out.append(await gen.anext_id())
            await asyncio.sleep(0)
        return out

    threads_done, *tasks = await asyncio.gather(
        thread_results, *(task() for _ in range(200))
    )
    assert_unique([*threads_done, *tasks], 4 * 1_000 + 200 * 20)


# -- real clock (slow) ---------------------------------------------------------


@pytest.mark.slow
def test_8_threads_50k_each() -> None:
    gen = SnowflakeGenerator()
    results = run_threads(8, lambda: [gen.next_id() for _ in range(50_000)])
    assert_unique(results, 400_000)


@pytest.mark.slow
async def test_mixed_4_threads_and_200_tasks() -> None:
    gen = SnowflakeGenerator()
    threads = asyncio.to_thread(
        run_threads, 4, lambda: [gen.next_id() for _ in range(25_000)]
    )

    async def task() -> list[int]:
        out: list[int] = []
        for _ in range(10):
            out.extend(await gen.anext_ids(10))
            out.append(await gen.anext_id())
            await asyncio.sleep(0)
        return out

    threads_done, *tasks = await asyncio.gather(threads, *(task() for _ in range(200)))
    assert_unique([*threads_done, *tasks], 4 * 25_000 + 200 * 110)


@pytest.mark.slow
def test_next_ids_10k() -> None:
    gen = SnowflakeGenerator()
    ids = gen.next_ids(10_000)
    assert len(set(ids)) == 10_000
    assert_increasing(ids)
    assert gen.next_id() > ids[-1]


@pytest.mark.slow
def test_threads_next_ids_real_clock() -> None:
    gen = SnowflakeGenerator()
    results = run_threads(8, lambda: gen.next_ids(20_000))
    assert_unique(results, 160_000)
