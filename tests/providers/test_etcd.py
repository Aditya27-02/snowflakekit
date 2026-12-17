"""EtcdProvider (S3.06): fake etcd by default, real etcd under ``integration``."""

from __future__ import annotations

import base64
import dataclasses
import importlib
import os
import sys
import threading
import uuid
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import urlsplit

import pytest

pytest.importorskip("etcd3gw")

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease, SlotTarget, slot_capacity
from snowflakekit.providers.etcd import EtcdProvider
from snowflakekit.testing import FakeClock, provider_conformance
from tests.fakes.fake_etcd3gw import FakeEtcd3Client, connection_failed

PREFIX = "/snowflakekit"


@pytest.fixture
def small_config() -> SnowflakeConfig:
    return SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)


@pytest.fixture
def etcd(fake_clock: FakeClock) -> FakeEtcd3Client:
    return FakeEtcd3Client(fake_clock)


def make(
    etcd: FakeEtcd3Client, clock: FakeClock, **kw: Any
) -> Callable[[], EtcdProvider]:
    # Each call stands for another process with its own client on the same store.
    return lambda: EtcdProvider(
        FakeEtcd3Client(clock, share=etcd),  # type: ignore[arg-type]
        clock=clock,
        **kw,
    )


def b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def lease_id(lease: Lease) -> int:
    return lease.token.lease.id  # type: ignore[attr-defined, no-any-return]


# -- conformance ---------------------------------------------------------------


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
def test_conformance(
    etcd: FakeEtcd3Client,
    fake_clock: FakeClock,
    small_config: SnowflakeConfig,
    target: SlotTarget,
) -> None:
    provider_conformance(
        make(etcd, fake_clock, ttl_s=30, target=target),
        config=small_config,
        force_expire=lambda lease: etcd.expire_lease(lease_id(lease)),
        capacity=slot_capacity(small_config, target),
        clock=fake_clock,
    )
    assert etcd.lease_ids() == []  # every lease revoked on exit


def test_conformance_expiry_by_clock(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    # force_expire lets the TTL run out (capacity 1: the only lease held).
    provider_conformance(
        make(etcd, fake_clock, ttl_s=5, target="worker"),
        config=SnowflakeConfig(node_bits=0, worker_bits=0),
        force_expire=lambda lease: fake_clock.advance(6_000),
        capacity=1,
        clock=fake_clock,
    )


# -- acquire -------------------------------------------------------------------


def test_acquire_keys_and_lease(
    etcd: FakeEtcd3Client, fake_clock: FakeClock, small_config: SnowflakeConfig
) -> None:
    p = make(etcd, fake_clock, ttl_s=1.5, namespace="ns", target="worker")()
    before = fake_clock.monotonic()
    lease = p.acquire(small_config)
    assert lease.node_id == small_config.node_id
    assert 0 <= lease.worker_id <= small_config.max_worker_id
    assert lease.expires_at == before + 1.5
    assert lease.ttl_s == 1.5
    assert lease.last_timestamp_ms is None
    key = f"{PREFIX}/ns/workers/{lease.worker_id}"
    assert etcd.keys() == [key]
    assert etcd.value(key) == lease.token.owner.encode()  # type: ignore[attr-defined]
    # ttl 1.5 is granted as 2 s by etcd: local deadline is earlier.
    fake_clock.advance(1_900)
    assert etcd.keys() == [key]
    fake_clock.advance(200)
    assert etcd.keys() == []


def test_acquire_reads_stored_last_ts(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    p = make(etcd, fake_clock, target="worker")()
    first = p.acquire(cfg)
    p.release(first, 1_767_225_600_123)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"1767225600123"
    again = p.acquire(cfg)
    assert again.last_timestamp_ms == 1_767_225_600_123


def test_full_raises_and_revokes_the_new_lease(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=1)
    factory = make(etcd, fake_clock, target="worker")
    held = [factory().acquire(cfg) for _ in range(2)]
    assert {lease.worker_id for lease in held} == {0, 1}
    with pytest.raises(NoWorkerIdAvailableError):
        factory().acquire(cfg)
    assert etcd.lease_ids() == sorted(lease_id(lease) for lease in held)


def test_txn_guards_slot_even_when_the_read_is_stale(
    etcd: FakeEtcd3Client,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Every acquirer believes every slot is free: the compare-and-create
    # transaction alone must keep the slots distinct.
    monkeypatch.setattr(EtcdProvider, "_used_slots", lambda self, capacity: set())
    cfg = SnowflakeConfig(node_bits=0, worker_bits=2)
    factory = make(etcd, fake_clock, target="worker")
    leases = [factory().acquire(cfg) for _ in range(4)]
    assert sorted(lease.worker_id for lease in leases) == [0, 1, 2, 3]
    with pytest.raises(NoWorkerIdAvailableError):
        factory().acquire(cfg)
    assert len(etcd.lease_ids()) == 4


def test_concurrent_acquirers_get_distinct_slots(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=3)
    factory = make(etcd, fake_clock, target="worker")
    results: list[int] = []
    errors: list[BaseException] = []
    barrier = threading.Barrier(12)

    def worker() -> None:
        p = factory()
        barrier.wait()
        try:
            results.append(p.acquire(cfg).worker_id)
        except NoWorkerIdAvailableError as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(results) == list(range(8))
    assert len(errors) == 4


def test_acquire_backend_error(etcd: FakeEtcd3Client, fake_clock: FakeClock) -> None:
    p = make(etcd, fake_clock)()
    p._client.fail_with = connection_failed()  # type: ignore[attr-defined]
    with pytest.raises(ProviderError) as info:
        p.acquire(SnowflakeConfig())
    assert info.value.__cause__ is not None


def test_acquire_error_after_grant_revokes_lease(
    etcd: FakeEtcd3Client,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeEtcd3Client(fake_clock, share=etcd)
    p = EtcdProvider(client, clock=fake_clock)  # type: ignore[arg-type]

    def broken(txn: dict[str, Any]) -> dict[str, Any]:
        raise connection_failed()

    monkeypatch.setattr(client, "transaction", broken)
    with pytest.raises(ProviderError):
        p.acquire(SnowflakeConfig())
    assert etcd.lease_ids() == []


# -- renew ---------------------------------------------------------------------


def test_renew_extends_and_stores_max(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    p = make(etcd, fake_clock, ttl_s=10, target="worker")()
    lease = p.acquire(cfg)
    fake_clock.advance(8_000)
    before = fake_clock.monotonic()
    renewed = p.renew(lease, 500)
    assert renewed.expires_at == before + 10
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"500"
    p.renew(renewed, 400)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"500"
    fake_clock.advance(8_000)  # 16 s after acquire: alive thanks to the renew
    assert etcd.keys() == [f"{PREFIX}/default/last_ts/0", f"{PREFIX}/default/workers/0"]


def test_renew_after_ttl_raises_lease_lost(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    factory = make(etcd, fake_clock, ttl_s=5, target="worker")
    p = factory()
    lease = p.acquire(cfg)
    fake_clock.advance(5_000)
    with pytest.raises(LeaseLostError):
        p.renew(lease, 1)
    # The slot is free for another process; the stale lease cannot write.
    other = factory().acquire(cfg)
    assert other.worker_id == lease.worker_id
    p.release(lease, 2)  # no error, and the new owner keeps the slot
    factory().renew(other, 3)


def test_renew_with_foreign_key_raises_lease_lost(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    p = make(etcd, fake_clock, target="worker")()
    lease = p.acquire(cfg)
    # Someone overwrote the worker key (lease still alive).
    etcd.transaction(
        {
            "compare": [],
            "success": [
                {
                    "request_put": {
                        "key": b64(f"{PREFIX}/default/workers/0"),
                        "value": b64("other"),
                    }
                }
            ],
        }
    )
    assert etcd.value(f"{PREFIX}/default/workers/0") == b"other"
    with pytest.raises(LeaseLostError):
        p.renew(lease, 99)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") is None


def test_renew_backend_error(etcd: FakeEtcd3Client, fake_clock: FakeClock) -> None:
    p = make(etcd, fake_clock)()
    lease = p.acquire(SnowflakeConfig())
    p._client.fail_with = connection_failed()  # type: ignore[attr-defined]
    with pytest.raises(ProviderError):
        p.renew(lease, 1)


def test_last_ts_cas_retries_under_contention(
    etcd: FakeEtcd3Client,
    fake_clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    client = FakeEtcd3Client(fake_clock, share=etcd)
    p = EtcdProvider(client, clock=fake_clock, target="worker")  # type: ignore[arg-type]
    lease = p.acquire(cfg)
    real = client.transaction
    bumped: list[bool] = []

    def racing(txn: dict[str, Any]) -> dict[str, Any]:
        # Before the first compare-and-swap, another writer stores 700.
        if txn["compare"] and txn["compare"][0]["target"] == "MOD" and not bumped:
            bumped.append(True)
            other = EtcdProvider(  # type: ignore[arg-type]
                FakeEtcd3Client(fake_clock, share=etcd), target="worker"
            )
            other._store_max(lease.token, 700, check_owner=False)  # type: ignore[arg-type]
        return real(txn)

    monkeypatch.setattr(client, "transaction", racing)
    p.renew(lease, 600)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"700"
    p.renew(lease, 900)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"900"


# -- release -------------------------------------------------------------------


def test_release_is_idempotent_and_frees_slot(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    p = make(etcd, fake_clock, target="worker")()
    lease = p.acquire(cfg)
    p.release(lease, 10)
    p.release(lease, 10)
    assert etcd.lease_ids() == []
    assert etcd.keys() == [f"{PREFIX}/default/last_ts/0"]
    with pytest.raises(LeaseLostError):
        p.renew(lease, 11)


def test_release_after_expiry_is_quiet(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    p = make(etcd, fake_clock, ttl_s=3, target="worker")()
    lease = p.acquire(cfg)
    fake_clock.advance(10_000)
    p.release(lease, 42)
    assert etcd.value(f"{PREFIX}/default/last_ts/0") == b"42"


def test_release_backend_error(etcd: FakeEtcd3Client, fake_clock: FakeClock) -> None:
    p = make(etcd, fake_clock)()
    lease = p.acquire(SnowflakeConfig())
    p._client.fail_with = connection_failed()  # type: ignore[attr-defined]
    with pytest.raises(ProviderError):
        p.release(lease, 1)
    p._client.fail_with = None  # type: ignore[attr-defined]
    p.release(lease, 1)  # retry succeeds
    assert etcd.lease_ids() == []


def test_foreign_lease_is_rejected(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    p = make(etcd, fake_clock)()
    with pytest.raises(TypeError):
        p.renew(Lease(0, 0, token="x"), 1)


# -- config and namespaces -------------------------------------------------------


@pytest.mark.parametrize(
    "kw",
    [
        {"ttl_s": 0},
        {"ttl_s": -1},
        {"ttl_s": float("inf")},
        {"ttl_s": True},
        {"target": "both"},
        {"namespace": ""},
        {"namespace": "a/b"},
        {"prefix": 3},
    ],
)
def test_invalid_arguments(fake_clock: FakeClock, kw: dict[str, Any]) -> None:
    with pytest.raises(ConfigError):
        EtcdProvider(FakeEtcd3Client(fake_clock), **kw)  # type: ignore[arg-type]


def test_namespaces_and_prefixes_are_independent(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = make(etcd, fake_clock, target="worker", namespace="a")().acquire(cfg)
    b = make(etcd, fake_clock, target="worker", namespace="b")().acquire(cfg)
    c = make(etcd, fake_clock, target="worker", prefix="/other/")().acquire(cfg)
    assert a.worker_id == b.worker_id == c.worker_id == 0
    assert etcd.keys() == [
        "/other/default/workers/0",
        "/snowflakekit/a/workers/0",
        "/snowflakekit/b/workers/0",
    ]


def test_generator_uses_etcd_slot(etcd: FakeEtcd3Client, fake_clock: FakeClock) -> None:
    cfg = SnowflakeConfig(node_bits=0, worker_bits=2)
    provider = make(etcd, fake_clock, target="worker")()
    with SnowflakeGenerator(cfg, worker_ids=provider, clock=fake_clock) as gen:
        info = gen.parse(gen.next_id())
        assert info.worker_id == gen.worker_id
        assert etcd.keys() == [f"{PREFIX}/default/workers/{gen.worker_id}"]
    assert etcd.lease_ids() == []


def test_missing_extra(
    etcd: FakeEtcd3Client, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in [m for m in sys.modules if m == "etcd3gw" or m.startswith("etcd3gw.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "etcd3gw", None)  # type: ignore[arg-type]
    monkeypatch.delitem(sys.modules, "snowflakekit.providers.etcd")
    module = importlib.import_module("snowflakekit.providers.etcd")
    with pytest.raises(MissingExtraError) as info:
        module.EtcdProvider(etcd, clock=fake_clock)
    assert info.value.extra == "etcd"
    assert "pip install 'snowflakekit[etcd]'" in str(info.value)


# -- integration -----------------------------------------------------------------

ETCD_URL = os.environ.get("SNOWFLAKEKIT_TEST_ETCD_URL")


@pytest.fixture
def real_etcd() -> Iterator[tuple[Callable[[], Any], str]]:
    if not ETCD_URL:
        pytest.skip("SNOWFLAKEKIT_TEST_ETCD_URL is not set")
    from etcd3gw.client import Etcd3Client

    url = urlsplit(ETCD_URL)

    def client() -> Etcd3Client:
        return Etcd3Client(
            host=url.hostname or "localhost",
            port=url.port or 2379,
            protocol=url.scheme or "http",
            timeout=5,
        )

    prefix = f"/snowflakekit-test-{uuid.uuid4().hex}"
    yield client, prefix
    client().delete_prefix(prefix + "/")


@pytest.mark.integration
@pytest.mark.parametrize("target", ["combined", "worker"])
def test_integration_conformance(
    real_etcd: tuple[Callable[[], Any], str],
    small_config: SnowflakeConfig,
    target: SlotTarget,
) -> None:
    client, prefix = real_etcd
    provider_conformance(
        lambda: EtcdProvider(client(), prefix=prefix, ttl_s=10, target=target),
        config=small_config,
        force_expire=lambda lease: lease.token.lease.revoke(),  # type: ignore[attr-defined]
        capacity=slot_capacity(small_config, target),
    )


@pytest.mark.integration
def test_integration_concurrent_acquire(
    real_etcd: tuple[Callable[[], Any], str],
) -> None:
    client, prefix = real_etcd
    cfg = SnowflakeConfig(node_bits=0, worker_bits=3)
    results: list[Lease] = []
    full: list[BaseException] = []
    lock = threading.Lock()
    barrier = threading.Barrier(12)

    def worker() -> None:
        p = EtcdProvider(client(), prefix=prefix, ttl_s=10, target="worker")
        barrier.wait()
        try:
            lease = p.acquire(cfg)
        except NoWorkerIdAvailableError as exc:
            with lock:
                full.append(exc)
            return
        with lock:
            results.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(lease.worker_id for lease in results) == list(range(8))
    assert len(full) == 4
    p = EtcdProvider(client(), prefix=prefix, target="worker")
    for lease in results:
        p.release(lease, 1)


# -- review fixes (S5.14) --------------------------------------------------------


def test_acquire_on_huge_slot_space_is_fast(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    import time

    config = SnowflakeConfig.bits96()
    assert slot_capacity(config, "combined") >= 2**32
    provider = EtcdProvider(etcd, clock=fake_clock)  # type: ignore[arg-type]
    started = time.perf_counter()
    lease = provider.acquire(config)
    assert time.perf_counter() - started < 1.0
    provider.release(lease, 0)


def test_acquire_caps_claim_attempts_per_round(
    etcd: FakeEtcd3Client, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from snowflakekit.providers import etcd as etcd_mod

    config = SnowflakeConfig(node_bits=0, worker_bits=10, node_id=0, worker_id=0)
    provider = EtcdProvider(etcd, clock=fake_clock)  # type: ignore[arg-type]
    calls: list[int] = []

    def always_lose(slot: int, owner: bytes, lease_id: int) -> tuple[bool, None]:
        calls.append(slot)
        return False, None

    monkeypatch.setattr(provider, "_claim", always_lose)
    with pytest.raises(NoWorkerIdAvailableError):
        provider.acquire(config)
    per_round = etcd_mod._CLAIMS_PER_ROUND
    assert per_round < 1024
    assert len(calls) == etcd_mod._ACQUIRE_ROUNDS * per_round
    assert etcd.lease_ids() == []


def test_acquire_finds_last_free_slot(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=8, node_id=0, worker_id=0)
    provider = EtcdProvider(etcd, clock=fake_clock)  # type: ignore[arg-type]
    leases = [provider.acquire(config) for _ in range(256)]
    assert len({lease.worker_id for lease in leases}) == 256
    with pytest.raises(NoWorkerIdAvailableError):
        provider.acquire(config)
    provider.release(leases[123], 0)
    assert provider.acquire(config).worker_id == leases[123].worker_id


def test_module_imports_without_etcd3gw_and_construction_raises(
    etcd: FakeEtcd3Client, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    import snowflakekit.providers as providers

    for name in [m for m in sys.modules if m == "etcd3gw" or m.startswith("etcd3gw.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "etcd3gw", None)  # type: ignore[arg-type]
    monkeypatch.delitem(sys.modules, "snowflakekit.providers.etcd")
    monkeypatch.delitem(vars(providers), "EtcdProvider", raising=False)
    module = importlib.import_module("snowflakekit.providers.etcd")
    assert hasattr(providers, "EtcdProvider")
    with pytest.raises(MissingExtraError) as info:
        module.EtcdProvider(etcd, clock=fake_clock)
    assert info.value.extra == "etcd"


# -- owner (S8) ----------------------------------------------------------------


class _Foreign:
    def __init__(self, owner: str) -> None:
        self.owner = owner


def test_custom_owner_is_stored_and_kept_out_of_reprs(
    etcd: FakeEtcd3Client, fake_clock: FakeClock
) -> None:
    p = EtcdProvider(
        FakeEtcd3Client(fake_clock, share=etcd),  # type: ignore[arg-type]
        owner="svc-a",
        clock=fake_clock,
    )
    lease = p.acquire(SnowflakeConfig())
    assert p.owner == "svc-a"
    assert lease.token.owner == "svc-a"  # type: ignore[attr-defined]
    assert "svc-a" not in repr(lease)
    p.renew(lease, 1)  # the stored value matches the configured owner
    with pytest.raises(TypeError) as ei:
        p.renew(dataclasses.replace(lease, token=_Foreign("svc-a")), 1)
    assert "svc-a" not in str(ei.value)


@pytest.mark.parametrize("owner", ["", 5])
def test_bad_owner_rejected(
    etcd: FakeEtcd3Client, fake_clock: FakeClock, owner: object
) -> None:
    with pytest.raises(ConfigError):
        EtcdProvider(etcd, owner=owner, clock=fake_clock)  # type: ignore[arg-type]
