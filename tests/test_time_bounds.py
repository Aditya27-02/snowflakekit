import time

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator


def _config(epoch: int) -> SnowflakeConfig:
    return SnowflakeConfig(
        total_bits=32,
        epoch=epoch,
        time_bits=21,
        node_bits=1,
        worker_bits=6,
        node_id=0,
        worker_id=0,
    )


@pytest.mark.asyncio
async def test_overflow_when_time_bits_exhausted():
    # 21 bits hold ~35 minutes; an epoch one hour ago is exhausted.
    gen = SnowflakeGenerator(_config(int(time.time() * 1000) - 3_600_000))
    with pytest.raises(OverflowError, match="Time bits exhausted"):
        await gen.generate()


@pytest.mark.asyncio
async def test_value_error_when_epoch_in_future():
    gen = SnowflakeGenerator(_config(int(time.time() * 1000) + 3_600_000))
    with pytest.raises(ValueError, match="before the configured epoch"):
        await gen.generate()


@pytest.mark.asyncio
async def test_failed_generate_leaves_generator_usable():
    gen = SnowflakeGenerator(_config(int(time.time() * 1000) + 3_600_000))
    with pytest.raises(ValueError):
        await gen.generate()
    assert gen.last_timestamp == -1
    assert not gen.lock.locked()
