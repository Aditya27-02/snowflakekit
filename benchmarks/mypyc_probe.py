"""Probe single and batch ID generation against the installed experiment wheel."""

from __future__ import annotations

import hashlib
import json
import timeit

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.testing import FakeClock


def main() -> None:
    """Print nanoseconds per ID and a digest of a deterministic mixed workload."""
    config = SnowflakeConfig(node_bits=0, worker_bits=4, sequence_bits=18)
    digest = hashlib.sha256()
    for layout in (SnowflakeConfig(), config):
        gen = SnowflakeGenerator(layout, worker_ids=1, clock=FakeClock())
        for _ in range(8):
            for value in [gen.next_id(), *gen.next_ids(999)]:
                digest.update(value.to_bytes(8, "big"))
    results = {}
    for name, layout in (("default", SnowflakeConfig()), ("wide", config)):
        gen = SnowflakeGenerator(layout, worker_ids=1)
        for mode, stmt, number, batch_size in (
            ("single", "one()", 200_000, 1),
            ("batch", "many(1000)", 200, 1_000),
        ):
            timer = timeit.Timer(
                stmt, globals={"one": gen.next_id, "many": gen.next_ids}
            )
            timer.timeit(number=number // 10)
            results[name + "_" + mode] = (
                timer.timeit(number=number) * 1e9 / (number * batch_size)
            )
    print(json.dumps({"ns_per_id": results, "sha256": digest.hexdigest()}))


if __name__ == "__main__":
    main()
