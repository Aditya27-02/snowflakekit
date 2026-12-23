"""Batch 0 contract tests: public names, impl'd pieces, exception hierarchy."""

from __future__ import annotations

import asyncio
import importlib
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import snowflakekit
from snowflakekit import (
    AsyncWorkerIdProvider,
    ClockMovedBackwardsError,
    ConfigError,
    DecodeError,
    GeneratorStats,
    Lease,
    MissingExtraError,
    SnowflakeConfig,
    SnowflakeError,
    SystemClock,
    TimeExhaustedError,
    WorkerIdProvider,
    errors,
    presets,
)
from snowflakekit.providers.base import (
    CallableProvider,
    StaticProvider,
    as_provider,
    is_async_provider,
    slot_capacity,
    split_slot,
)
from snowflakekit.runtime.clock import Clock
from snowflakekit.runtime.fork import register
from snowflakekit.runtime.lease import (
    LeaseManager,
    StaticLeaseManager,
    make_lease_holder,
)
from snowflakekit.runtime.sequencer import SequencerState
from snowflakekit.testing import FakeClock

# -- public names ------------------------------------------------------------


@pytest.mark.parametrize("name", snowflakekit.__all__)
def test_every_public_name_imports(name: str) -> None:
    assert getattr(snowflakekit, name) is not None


def test_all_has_no_duplicates() -> None:
    assert len(snowflakekit.__all__) == len(set(snowflakekit.__all__))


def test_all_error_names_exported() -> None:
    for name in errors.__all__:
        assert name in snowflakekit.__all__
        assert getattr(snowflakekit, name) is getattr(errors, name)


def test_version_is_set() -> None:
    pyproject = Path(__file__).parents[1] / "pyproject.toml"
    project = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]
    assert snowflakekit.__version__ == project["version"]


def test_lazy_settings_not_in_all() -> None:
    assert "SnowflakeSettings" not in snowflakekit.__all__
    assert "SnowflakeSettings" in dir(snowflakekit)


def test_unknown_attribute_raises_attribute_error() -> None:
    with pytest.raises(AttributeError):
        _ = snowflakekit.does_not_exist  # type: ignore[attr-defined]


PROVIDER_MODULES = [
    "base",
    "env",
    "hostname",
    "k8s",
    "ip",
    "slots",
    "sql",
    "composite",
    "redis",
    "postgres",
    "mysql",
    "zookeeper",
    "etcd",
]


@pytest.mark.parametrize("module", PROVIDER_MODULES)
def test_provider_modules_import(module: str) -> None:
    importlib.import_module(f"snowflakekit.providers.{module}")


def test_providers_package_lazy_exports() -> None:
    import snowflakekit.providers as providers

    for name in providers.__all__:
        assert getattr(providers, name) is not None
    with pytest.raises(AttributeError):
        _ = providers.nope


@pytest.mark.parametrize(
    "module",
    ["snowflakekit.integrations.pydantic", "snowflakekit.integrations.sqlalchemy"],
)
def test_integration_modules_import(module: str) -> None:
    pytest.importorskip(module.rsplit(".", 1)[1])
    importlib.import_module(module)


def test_other_modules_import() -> None:
    for name in (
        "snowflakekit.cli",
        "snowflakekit.integrations",
        "snowflakekit.core.sources",
        "snowflakekit.runtime.sequencer",
        "snowflakekit.runtime.fork",
        "snowflakekit.runtime.lease",
        "snowflakekit.testing",
    ):
        importlib.import_module(name)


def test_settings_without_pydantic_raises_missing_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(sys.modules, "snowflakekit.settings", raising=False)
    monkeypatch.setitem(sys.modules, "pydantic", None)
    monkeypatch.setitem(sys.modules, "pydantic_settings", None)
    with pytest.raises(MissingExtraError, match=r"pip install 'snowflakekit\["):
        _ = snowflakekit.SnowflakeSettings
    with pytest.raises(ImportError):
        _ = snowflakekit.SnowflakeOptions


# -- exceptions --------------------------------------------------------------


def test_exception_hierarchy() -> None:
    assert issubclass(ConfigError, ValueError)
    assert issubclass(DecodeError, ValueError)
    assert issubclass(errors.EpochInFutureError, ValueError)
    assert issubclass(TimeExhaustedError, OverflowError)
    assert issubclass(MissingExtraError, ImportError)
    assert issubclass(ClockMovedBackwardsError, errors.ClockError)
    for cls in (
        errors.LeaseExpiredError,
        errors.LeaseLostError,
        errors.NoWorkerIdAvailableError,
        errors.ProviderError,
    ):
        assert issubclass(cls, errors.LeaseError)
    for name in errors.__all__:
        cls = getattr(errors, name)
        if name.endswith("Warning"):
            assert issubclass(cls, UserWarning)
        else:
            assert issubclass(cls, SnowflakeError)


def test_exception_attributes() -> None:
    err = ConfigError("bad", field="node_id")
    assert err.field == "node_id"
    assert str(err) == "bad"
    assert ConfigError("bad").field is None

    dec = DecodeError("bad char", position=3, char="!")
    assert (dec.position, dec.char) == (3, "!")

    back = ClockMovedBackwardsError(25, limit_ms=10)
    assert (back.behind_ms, back.limit_ms) == (25, 10)
    assert "25" in str(back)
    assert back.handover is False
    custom = ClockMovedBackwardsError(5, limit_ms=1, handover=True, message="m")
    assert (str(custom), custom.handover, custom.behind_ms) == ("m", True, 5)

    missing = MissingExtraError("redis", "redis")
    assert "pip install 'snowflakekit[redis]'" in str(missing)
    assert (missing.extra, missing.package) == ("redis", "redis")


# -- stats -------------------------------------------------------------------


def test_generator_stats_defaults() -> None:
    stats = GeneratorStats()
    assert stats == GeneratorStats(0, 0, 0, 0, 0)
    with pytest.raises(AttributeError):
        stats.ids_generated = 1  # type: ignore[misc]


# -- providers/base ----------------------------------------------------------


def test_static_and_callable_providers_satisfy_protocol() -> None:
    assert isinstance(StaticProvider(0, 1), WorkerIdProvider)
    assert isinstance(CallableProvider(lambda: 1), WorkerIdProvider)
    assert not is_async_provider(StaticProvider(0, 1))


def test_static_provider_lease(default_config: SnowflakeConfig) -> None:
    provider = StaticProvider(2, 3)
    lease = provider.acquire(default_config)
    assert lease == Lease(node_id=2, worker_id=3)
    assert lease.expires_at is None
    assert provider.renew(lease, 123) is lease
    provider.release(lease, 123)


def test_callable_provider(default_config: SnowflakeConfig) -> None:
    config = SnowflakeConfig(node_id=4)
    assert CallableProvider(lambda: 7).acquire(config) == Lease(4, 7)
    assert CallableProvider(lambda: (1, 2)).acquire(default_config) == Lease(1, 2)


def test_is_async_provider() -> None:
    class AsyncProvider:
        async def acquire(self, config: SnowflakeConfig) -> Lease:
            return Lease(0, 0)

        async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            return lease

        async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            return None

    provider = AsyncProvider()
    assert is_async_provider(provider)
    assert isinstance(provider, AsyncWorkerIdProvider)
    assert not is_async_provider(object())


def test_as_provider_static_inputs() -> None:
    config = SnowflakeConfig(node_id=1, worker_id=2)

    provider, static = as_provider(None, config)
    assert static
    assert provider.acquire(config) == Lease(1, 2)  # type: ignore[comparison-overlap]

    provider, static = as_provider(5, config)
    assert static
    assert provider.acquire(config) == Lease(1, 5)  # type: ignore[comparison-overlap]

    provider, static = as_provider((3, 4), config)
    assert static
    assert provider.acquire(config) == Lease(3, 4)  # type: ignore[comparison-overlap]

    provider, static = as_provider(lambda: 6, config)
    assert static
    assert isinstance(provider, CallableProvider)
    assert provider.acquire(config) == Lease(1, 6)

    explicit = StaticProvider(0, 0)
    assert as_provider(explicit, config) == (explicit, True)


def test_as_provider_real_provider_is_not_static() -> None:
    class Leasing:
        def acquire(self, config: SnowflakeConfig) -> Lease:
            return Lease(0, 0, expires_at=1.0, ttl_s=1.0)

        def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            return lease

        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            return None

    provider = Leasing()
    assert as_provider(provider, SnowflakeConfig()) == (provider, False)


@pytest.mark.parametrize("bad", [True, (1,), (1, "2"), "3", 1.5])
def test_as_provider_rejects_bad_input(bad: Any) -> None:
    with pytest.raises(TypeError):
        as_provider(bad, SnowflakeConfig())


def _fake_config(
    *, node_bits: int, worker_bits: int, node_id: int = 0, worker_id: int = 0
) -> Any:
    # Stand-in until S0.02 implements SnowflakeConfig.max_node_id/max_worker_id.
    return SimpleNamespace(
        node_id=node_id,
        worker_id=worker_id,
        node_bits=node_bits,
        worker_bits=worker_bits,
        max_node_id=(1 << node_bits) - 1,
        max_worker_id=(1 << worker_bits) - 1,
    )


def test_slot_capacity_all_targets() -> None:
    config = _fake_config(node_bits=5, worker_bits=5)
    assert slot_capacity(config, "worker") == 32
    assert slot_capacity(config, "node") == 32
    assert slot_capacity(config, "combined") == 1024

    no_node = _fake_config(node_bits=0, worker_bits=4)
    assert slot_capacity(no_node, "node") == 1
    assert slot_capacity(no_node, "combined") == 16


def test_split_slot_all_targets() -> None:
    config = _fake_config(node_bits=3, worker_bits=4, node_id=5, worker_id=9)
    assert split_slot(7, config, "worker") == (5, 7)
    assert split_slot(6, config, "node") == (6, 9)
    # combined: (slot >> worker_bits, slot & worker_mask)
    for slot in range(slot_capacity(config, "combined")):
        assert split_slot(slot, config, "combined") == (slot >> 4, slot & 0b1111)
    no_worker = _fake_config(node_bits=4, worker_bits=0)
    assert split_slot(11, no_worker, "combined") == (11, 0)


# -- lease holders -----------------------------------------------------------


def test_static_lease_manager() -> None:
    config = SnowflakeConfig(node_id=1, worker_id=2)
    holder = StaticLeaseManager(StaticProvider(1, 2), config)
    assert holder.generation == 1
    assert holder.peek() == Lease(1, 2)
    assert holder.ensure() == Lease(1, 2)
    assert asyncio.run(holder.aensure()) == Lease(1, 2)
    holder.note_issued(100)
    holder.after_fork_in_child()
    assert holder.stats() == (1, 0)
    holder.close()
    holder.close()
    asyncio.run(holder.aclose())


def test_make_lease_holder_static(fake_clock: FakeClock) -> None:
    config = SnowflakeConfig(node_id=1, worker_id=2)
    holder, static = make_lease_holder((3, 4), config, fake_clock)
    assert static
    assert isinstance(holder, StaticLeaseManager)
    assert holder.ensure() == Lease(3, 4)


def test_make_lease_holder_provider_uses_lease_manager(fake_clock: FakeClock) -> None:
    class Leasing:
        def acquire(self, config: SnowflakeConfig) -> Lease:
            return Lease(0, 0)

        def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
            return lease

        def release(self, lease: Lease, last_timestamp_ms: int) -> None:
            return None

    holder, static = make_lease_holder(Leasing(), SnowflakeConfig(), fake_clock)
    try:
        assert static is False
        assert isinstance(holder, LeaseManager)
    finally:
        holder.close()


# -- clocks --------------------------------------------------------------------


def test_system_clock() -> None:
    import time

    clock = SystemClock()
    assert isinstance(clock, Clock)
    assert abs(clock.now_ms() - time.time() * 1000) < 1000
    assert clock.monotonic() <= time.monotonic()
    clock.sleep(0)
    asyncio.run(clock.asleep(0))


def test_fake_clock_defaults(fake_clock: FakeClock) -> None:
    assert isinstance(fake_clock, Clock)
    assert fake_clock.now_ms() == 1_767_225_600_000
    assert fake_clock.monotonic() == 1000.0
    assert fake_clock.sleeps == []


def test_fake_clock_advance(fake_clock: FakeClock) -> None:
    fake_clock.advance(1500)
    assert fake_clock.now_ms() == 1_767_225_601_500
    assert fake_clock.monotonic() == pytest.approx(1001.5)
    fake_clock.advance(0.4)
    fake_clock.advance(0.4)
    assert fake_clock.now_ms() == 1_767_225_601_500
    fake_clock.advance(0.4)
    assert fake_clock.now_ms() == 1_767_225_601_501
    with pytest.raises(ValueError):
        fake_clock.advance(-1)


def test_fake_clock_set_ms_backwards_keeps_monotonic(fake_clock: FakeClock) -> None:
    fake_clock.set_ms(1_767_225_599_000)
    assert fake_clock.now_ms() == 1_767_225_599_000
    assert fake_clock.monotonic() == 1000.0


def test_fake_clock_sleep(fake_clock: FakeClock) -> None:
    fake_clock.sleep(0.25)
    fake_clock.sleep(0.001)
    assert fake_clock.sleeps == [0.25, 0.001]
    assert fake_clock.now_ms() == 1_767_225_600_251
    assert fake_clock.monotonic() == pytest.approx(1000.251)
    with pytest.raises(ValueError):
        fake_clock.sleep(-0.1)


async def test_fake_clock_asleep(fake_clock: FakeClock) -> None:
    await fake_clock.asleep(2)
    assert fake_clock.sleeps == [2]
    assert fake_clock.now_ms() == 1_767_225_602_000


def test_fake_clock_is_thread_safe(fake_clock: FakeClock) -> None:
    import threading

    def work() -> None:
        for _ in range(1000):
            fake_clock.advance(1)

    threads = [threading.Thread(target=work) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert fake_clock.now_ms() == 1_767_225_600_000 + 8000


# -- presets, state, fork ------------------------------------------------------


def test_presets_lookup() -> None:
    assert set(presets.PRESETS) == {
        "twitter",
        "sonyflake",
        "discord",
        "instagram",
        "mastodon",
        "js_safe",
        "bits32",
        "bits48",
        "bits96",
    }
    assert presets.PRESETS["twitter"] is presets.twitter
    assert presets.TWITTER_EPOCH_MS == 1288834974657
    assert presets.DISCORD_EPOCH_MS == 1420070400000
    assert presets.SONYFLAKE_EPOCH_MS == 1735689600000


def test_get_preset_unknown_name() -> None:
    with pytest.raises(ConfigError, match="twitter") as info:
        presets.get_preset("nope")
    assert info.value.field == "preset"


def test_get_preset_dispatches(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, object]] = []
    sentinel = SnowflakeConfig()

    def fake(**kwargs: object) -> SnowflakeConfig:
        calls.append(kwargs)
        return sentinel

    monkeypatch.setitem(presets.PRESETS, "discord", fake)  # type: ignore[arg-type]
    assert presets.get_preset("Discord", worker_id=3) is sentinel
    assert calls == [{"worker_id": 3}]


def test_default_config_fields(default_config: SnowflakeConfig) -> None:
    assert snowflakekit.DEFAULT_EPOCH_MS == 1723323246031
    assert default_config.epoch_ms == snowflakekit.DEFAULT_EPOCH_MS
    assert (
        default_config.time_bits,
        default_config.node_bits,
        default_config.worker_bits,
        default_config.sequence_bits,
    ) == (41, 5, 5, 12)
    assert default_config.signed
    assert default_config.order == ("time", "node", "worker", "sequence")


def test_config_factory(config_factory: Any) -> None:
    assert config_factory(worker_id=3).worker_id == 3


def test_sequencer_state_defaults() -> None:
    state = SequencerState()
    assert (state.last_unit, state.sequence) == (-1, 0)


def test_fork_register_is_noop() -> None:
    class Obj:
        def _after_fork_in_child(self) -> None:
            raise AssertionError("not called in B0")

    register(Obj())
