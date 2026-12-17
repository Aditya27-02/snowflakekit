"""RedisProvider and AsyncRedisProvider (S3.02)."""

from __future__ import annotations

import importlib
import os
import sys
import threading
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator

import pytest

pytest.importorskip("fakeredis")
pytest.importorskip("redis")

import fakeredis
import redis
import redis.asyncio

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    ConfigError,
    InsecureWorkerIdWarning,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers.base import Lease, SlotTarget, slot_capacity
from snowflakekit.providers.redis import AsyncRedisProvider, RedisProvider
from snowflakekit.testing import FakeClock, aprovider_conformance, provider_conformance

REDIS_URL = os.environ.get("SNOWFLAKEKIT_TEST_REDIS_URL")
NS = "default"


def slot_key(slot: int, ns: str = NS) -> str:
    return f"{{snowflakekit:{ns}}}:w:{slot}"


def last_ts_key(ns: str = NS) -> str:
    return f"{{snowflakekit:{ns}}}:last_ts"


def deleter(client: redis.Redis) -> Callable[[Lease], None]:
    def expire(lease: Lease) -> None:
        token = lease.token
        client.delete(slot_key(token.slot, token.namespace))  # type: ignore[attr-defined]

    return expire


@pytest.fixture
def server() -> fakeredis.FakeServer:
    return fakeredis.FakeServer()


@pytest.fixture
def client(server: fakeredis.FakeServer) -> Iterator[redis.Redis]:
    c = fakeredis.FakeRedis(server=server)
    yield c
    c.close()


@pytest.fixture
async def aclient(
    server: fakeredis.FakeServer,
) -> AsyncIterator[redis.asyncio.Redis]:
    c = fakeredis.FakeAsyncRedis(server=server)
    yield c
    await c.aclose()


@pytest.fixture
def afactory(
    server: fakeredis.FakeServer,
) -> Callable[[], redis.asyncio.Redis]:
    """client_factory for AsyncRedisProvider: a fakeredis client per call."""
    return lambda: fakeredis.FakeAsyncRedis(server=server)


@pytest.fixture
def small_config() -> SnowflakeConfig:
    return SnowflakeConfig(node_bits=1, worker_bits=2, node_id=1, worker_id=2)


# -- conformance (fakeredis) ---------------------------------------------------


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
@pytest.mark.parametrize("decode", [False, True])
def test_conformance(
    server: fakeredis.FakeServer,
    small_config: SnowflakeConfig,
    fake_clock: FakeClock,
    target: SlotTarget,
    decode: bool,
) -> None:
    client = fakeredis.FakeRedis(server=server, decode_responses=decode)
    provider_conformance(
        lambda: RedisProvider(client, ttl_s=30.0, target=target, clock=fake_clock),
        config=small_config,
        force_expire=deleter(client),
        capacity=slot_capacity(small_config, target),
        clock=fake_clock,
    )


@pytest.mark.parametrize("target", ["combined", "worker", "node"])
async def test_async_conformance(
    afactory: Callable[[], redis.asyncio.Redis],
    aclient: redis.asyncio.Redis,
    small_config: SnowflakeConfig,
    fake_clock: FakeClock,
    target: SlotTarget,
) -> None:
    async def expire(lease: Lease) -> None:
        token = lease.token
        await aclient.delete(slot_key(token.slot, token.namespace))  # type: ignore[attr-defined]

    await aprovider_conformance(
        lambda: AsyncRedisProvider(
            client_factory=afactory, ttl_s=30.0, target=target, clock=fake_clock
        ),
        config=small_config,
        force_expire=expire,
        capacity=slot_capacity(small_config, target),
        clock=fake_clock,
    )


def test_conformance_real_clock(
    client: redis.Redis, small_config: SnowflakeConfig
) -> None:
    provider_conformance(
        lambda: RedisProvider(client, target="worker"),
        config=small_config,
        force_expire=deleter(client),
        capacity=4,
    )


# -- key layout and Lua behaviour ----------------------------------------------


def test_keys_ttl_and_last_ts_hash(
    client: redis.Redis, small_config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    provider = RedisProvider(client, ttl_s=2.5, target="worker", clock=fake_clock)
    before = fake_clock.monotonic()
    lease = provider.acquire(small_config)
    slot = lease.worker_id
    assert lease.node_id == small_config.node_id
    assert lease.expires_at == before + 2.5
    assert lease.ttl_s == 2.5
    assert lease.last_timestamp_ms is None
    owner = client.get(slot_key(slot))
    assert owner is not None and owner.decode() == lease.token.owner  # type: ignore[attr-defined]
    assert 0 < client.pttl(slot_key(slot)) <= 2500

    provider.renew(lease, 1_000)
    assert client.hget(last_ts_key(), str(slot)) == b"1000"
    provider.renew(lease, 500)  # max is kept
    assert client.hget(last_ts_key(), str(slot)) == b"1000"

    provider.release(lease, 2_000)
    assert client.get(slot_key(slot)) is None
    assert client.hget(last_ts_key(), str(slot)) == b"2000"

    # The next holder of the same slot sees the stored maximum.
    one_slot = SnowflakeConfig(node_bits=0, worker_bits=0)
    client.hset(last_ts_key(), "0", "3000")
    assert provider.acquire(one_slot).last_timestamp_ms == 3_000


def test_ttl_rounds_up_to_whole_ms(client: redis.Redis, fake_clock: FakeClock) -> None:
    provider = RedisProvider(client, ttl_s=0.0004, target="worker", clock=fake_clock)
    lease = provider.acquire(SnowflakeConfig(node_bits=0, worker_bits=0))
    # A 0.4 ms TTL is sent as PX 1 (never PX 0, which Redis rejects). Real time
    # passes before PTTL runs, so the remaining TTL may already read 0; -2 would
    # mean the key was never set or already gone.
    assert client.pttl(slot_key(lease.worker_id)) in (0, 1)


def test_renew_extends_redis_ttl(client: redis.Redis, fake_clock: FakeClock) -> None:
    provider = RedisProvider(client, ttl_s=10.0, target="worker", clock=fake_clock)
    lease = provider.acquire(SnowflakeConfig(node_bits=0, worker_bits=0))
    client.pexpire(slot_key(0), 50)
    fake_clock.advance(3.0)
    renewed = provider.renew(lease, 1)
    assert client.pttl(slot_key(0)) > 9_000
    assert renewed.expires_at == fake_clock.monotonic() + 10.0


def test_renew_by_foreign_token_raises_and_keeps_owner(
    client: redis.Redis, fake_clock: FakeClock
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = RedisProvider(client, target="worker", clock=fake_clock)
    b = RedisProvider(client, target="worker", clock=fake_clock)
    lease_a = a.acquire(config)
    client.delete(slot_key(0))
    lease_b = b.acquire(config)
    with pytest.raises(LeaseLostError):
        a.renew(lease_a, 7)
    a.release(lease_a, 9)  # does not free b's slot
    assert client.get(slot_key(0)) == lease_b.token.owner.encode()  # type: ignore[attr-defined]
    # Timestamps from the lost lease still raise the floor for later holders.
    assert client.hget(last_ts_key(), "0") == b"9"
    with pytest.raises(NoWorkerIdAvailableError):
        a.acquire(config)


def test_release_is_idempotent(client: redis.Redis, fake_clock: FakeClock) -> None:
    provider = RedisProvider(client, target="worker", clock=fake_clock)
    lease = provider.acquire(SnowflakeConfig(node_bits=0, worker_bits=0))
    provider.release(lease, 1)
    provider.release(lease, 1)
    with pytest.raises(LeaseLostError):
        provider.renew(lease, 1)


def test_namespaces_are_independent(client: redis.Redis, fake_clock: FakeClock) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = RedisProvider(client, namespace="a", target="worker", clock=fake_clock)
    b = RedisProvider(client, namespace="b", target="worker", clock=fake_clock)
    a.acquire(config)
    b.acquire(config)
    assert client.exists(slot_key(0, "a")) and client.exists(slot_key(0, "b"))
    with pytest.raises(NoWorkerIdAvailableError, match="'a'"):
        a.acquire(config)


def test_lease_from_other_namespace_rejected(
    client: redis.Redis, fake_clock: FakeClock
) -> None:
    a = RedisProvider(client, namespace="a", clock=fake_clock)
    b = RedisProvider(client, namespace="b", clock=fake_clock)
    lease = a.acquire(SnowflakeConfig())
    with pytest.raises(TypeError):
        b.renew(lease, 1)
    with pytest.raises(TypeError):
        b.release(Lease(node_id=0, worker_id=0), 1)


def test_random_start_spreads_slots(client: redis.Redis, fake_clock: FakeClock) -> None:
    config = SnowflakeConfig()  # 1024 combined slots
    first = {
        RedisProvider(client, namespace=f"n{i}", clock=fake_clock).acquire(config)
        for i in range(20)
    }
    assert len({(x.node_id, x.worker_id) for x in first}) > 1


def test_eight_threads_get_distinct_slots(server: fakeredis.FakeServer) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=3)  # 8 slots, 12 acquirers
    start = threading.Barrier(12)
    won: list[Lease] = []
    full = 0
    lock = threading.Lock()

    def worker() -> None:
        nonlocal full
        provider = RedisProvider(fakeredis.FakeRedis(server=server), target="worker")
        start.wait()
        try:
            lease = provider.acquire(config)
        except NoWorkerIdAvailableError:
            with lock:
                full += 1
            return
        with lock:
            won.append(lease)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(lease.worker_id for lease in won) == list(range(8))
    assert full == 4


# -- errors --------------------------------------------------------------------


def test_connection_errors_become_provider_error(
    server: fakeredis.FakeServer, client: redis.Redis, fake_clock: FakeClock
) -> None:
    provider = RedisProvider(client, clock=fake_clock)
    lease = provider.acquire(SnowflakeConfig())
    server.connected = False
    for call in (
        lambda: provider.acquire(SnowflakeConfig()),
        lambda: provider.renew(lease, 1),
        lambda: provider.release(lease, 1),
    ):
        with pytest.raises(ProviderError) as info:
            call()
        assert isinstance(info.value.__cause__, redis.RedisError)


async def test_async_connection_errors_become_provider_error(
    server: fakeredis.FakeServer,
    afactory: Callable[[], redis.asyncio.Redis],
    fake_clock: FakeClock,
) -> None:
    provider = AsyncRedisProvider(client_factory=afactory, clock=fake_clock)
    lease = await provider.acquire(SnowflakeConfig())
    server.connected = False
    with pytest.raises(ProviderError):
        await provider.acquire(SnowflakeConfig())
    with pytest.raises(ProviderError):
        await provider.renew(lease, 1)
    with pytest.raises(ProviderError):
        await provider.release(lease, 1)


async def test_async_renew_lost_and_full(
    aclient: redis.asyncio.Redis,
    afactory: Callable[[], redis.asyncio.Redis],
    fake_clock: FakeClock,
) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = AsyncRedisProvider(client_factory=afactory, target="worker", clock=fake_clock)
    lease = await a.acquire(config)
    with pytest.raises(NoWorkerIdAvailableError):
        await a.acquire(config)
    await aclient.delete(slot_key(0))
    other = await a.acquire(config)
    with pytest.raises(LeaseLostError):
        await a.renew(lease, 1)
    await a.release(lease, 1)
    assert (await a.renew(other, 2)).worker_id == 0


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"namespace": ""}, "namespace"),
        ({"namespace": "a{b"}, "namespace"),
        ({"namespace": "a}b"}, "namespace"),
        ({"ttl_s": 0}, "ttl_s"),
        ({"ttl_s": -1.0}, "ttl_s"),
        ({"ttl_s": float("nan")}, "ttl_s"),
        ({"ttl_s": float("inf")}, "ttl_s"),
        ({"ttl_s": True}, "ttl_s"),
        ({"target": "pod"}, "target"),
    ],
)
def test_invalid_arguments(
    client: redis.Redis, kwargs: dict[str, object], field: str
) -> None:
    with pytest.raises(ConfigError) as info:
        RedisProvider(client, **kwargs)  # type: ignore[arg-type]
    assert info.value.field == field


def test_missing_extra(client: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    import snowflakekit.providers as providers

    for name in [m for m in sys.modules if m == "redis" or m.startswith("redis.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "redis", None)  # type: ignore[arg-type]
    monkeypatch.delitem(sys.modules, "snowflakekit.providers.redis")
    monkeypatch.delitem(vars(providers), "RedisProvider", raising=False)
    monkeypatch.delitem(vars(providers), "AsyncRedisProvider", raising=False)
    module = importlib.import_module("snowflakekit.providers.redis")
    assert hasattr(providers, "RedisProvider")
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[redis\]"):
        module.RedisProvider(client)
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[redis\]"):
        module.AsyncRedisProvider("redis://localhost")
    with pytest.raises(MissingExtraError, match=r"snowflakekit\[redis\]"):
        module.RedisProvider.from_url("redis://localhost")


# -- bounded acquire scan ------------------------------------------------------


def _fill_but(client: redis.Redis, capacity: int, free: int) -> None:
    pipe = client.pipeline(transaction=False)
    for slot in range(capacity):
        if slot != free:
            pipe.set(slot_key(slot), b"someone-else", px=60_000)
    pipe.execute()


def _count_calls(provider: RedisProvider | AsyncRedisProvider) -> list[int]:
    calls: list[int] = []
    # The async provider makes its scripts with its client, on first use.
    name = (
        "_acquire_call"
        if isinstance(provider, AsyncRedisProvider)
        else "_acquire_script"
    )
    script = getattr(provider, name)

    def counting(*args: object, **kwargs: object) -> object:
        calls.append(1)
        return script(*args, **kwargs)

    setattr(provider, name, counting)
    return calls


def test_nearly_full_sonyflake_table_finds_free_slot(
    client: redis.Redis, fake_clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    from snowflakekit.presets import sonyflake
    from snowflakekit.providers import redis as redis_mod

    config = sonyflake()
    capacity = slot_capacity(config, "combined")
    assert capacity == 2**16
    free = 40_000
    _fill_but(client, capacity, free)
    # Start the walk just past the free slot, so it must wrap the whole table.
    # A random start next to it would find it in one call and flake the test.
    monkeypatch.setattr(redis_mod.random, "randrange", lambda _n: free + 1)
    provider = RedisProvider(client, clock=fake_clock)
    calls = _count_calls(provider)
    lease = provider.acquire(config)
    assert lease.token.slot == free  # type: ignore[attr-defined]
    assert 1 < len(calls) <= capacity // redis_mod._PROBES_PER_CALL + 1
    with pytest.raises(NoWorkerIdAvailableError):
        provider.acquire(config)
    assert len(calls) <= 2 * (capacity // redis_mod._PROBES_PER_CALL + 1) + 1


async def test_async_nearly_full_table_finds_free_slot(
    client: redis.Redis,
    afactory: Callable[[], redis.asyncio.Redis],
    fake_clock: FakeClock,
) -> None:
    config = SnowflakeConfig(
        node_bits=6, worker_bits=6, sequence_bits=10, node_id=0, worker_id=0
    )
    capacity = slot_capacity(config, "combined")
    _fill_but(client, capacity, 7)
    provider = AsyncRedisProvider(client_factory=afactory, clock=fake_clock)
    calls = _count_calls(provider)
    lease = await provider.acquire(config)
    assert lease.token.slot == 7  # type: ignore[attr-defined]
    assert len(calls) >= 1
    with pytest.raises(NoWorkerIdAvailableError):
        await provider.acquire(config)


# -- integration (real Redis) --------------------------------------------------

needs_redis = pytest.mark.skipif(
    not REDIS_URL, reason="SNOWFLAKEKIT_TEST_REDIS_URL is not set"
)


def _cleanup(client: redis.Redis, ns: str) -> None:
    keys = list(client.scan_iter(match=f"{{snowflakekit:{ns}}}:*"))
    if keys:
        client.delete(*keys)


@pytest.fixture
def real_ns() -> str:
    return f"test-{uuid.uuid4().hex}"


@pytest.fixture
def real_client(real_ns: str) -> Iterator[redis.Redis]:
    assert REDIS_URL
    c = redis.Redis.from_url(REDIS_URL)
    yield c
    _cleanup(c, real_ns)
    c.close()


@pytest.mark.integration
@needs_redis
@pytest.mark.parametrize("target", ["combined", "worker"])
def test_integration_conformance(
    real_client: redis.Redis,
    real_ns: str,
    small_config: SnowflakeConfig,
    target: SlotTarget,
) -> None:
    provider_conformance(
        lambda: RedisProvider(real_client, namespace=real_ns, target=target),
        config=small_config,
        force_expire=deleter(real_client),
        capacity=slot_capacity(small_config, target),
    )


@pytest.mark.integration
@needs_redis
async def test_integration_async_conformance(
    real_client: redis.Redis, real_ns: str, small_config: SnowflakeConfig
) -> None:
    url = REDIS_URL
    assert url
    await aprovider_conformance(
        lambda: AsyncRedisProvider(url, namespace=real_ns, decode_responses=True),
        config=small_config,
        force_expire=deleter(real_client),
        capacity=slot_capacity(small_config, "combined"),
    )


@pytest.mark.integration
@pytest.mark.slow
@needs_redis
def test_integration_real_ttl_expiry(real_client: redis.Redis, real_ns: str) -> None:
    config = SnowflakeConfig(node_bits=0, worker_bits=0)
    a = RedisProvider(real_client, namespace=real_ns, ttl_s=1.0, target="worker")
    b = RedisProvider(real_client, namespace=real_ns, ttl_s=1.0, target="worker")
    lease = a.acquire(config)
    a.renew(lease, 42)
    with pytest.raises(NoWorkerIdAvailableError):
        b.acquire(config)
    time.sleep(1.2)
    taken = b.acquire(config)
    assert taken.worker_id == 0
    assert taken.last_timestamp_ms == 42
    with pytest.raises(LeaseLostError):
        a.renew(lease, 43)


# -- owner and timeouts (S4, S8) -------------------------------------------------


def test_custom_owner_is_the_slot_value(
    client: redis.Redis, small_config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    p = RedisProvider(client, owner="svc-a", clock=fake_clock)
    lease = p.acquire(small_config)
    assert client.get(slot_key(lease.token.slot)) == b"svc-a"  # type: ignore[attr-defined]
    p.renew(lease, 1)  # owner survives a renew round trip


def test_default_owner_has_hostname_pid_uuid(
    client: redis.Redis, small_config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    lease = RedisProvider(client, clock=fake_clock).acquire(small_config)
    value = client.get(slot_key(lease.token.slot))  # type: ignore[attr-defined]
    assert value is not None
    assert value.decode().split(":")[-2] == str(os.getpid())


@pytest.mark.parametrize("owner", ["", 5])
def test_bad_owner_rejected(client: redis.Redis, owner: object) -> None:
    with pytest.raises(ConfigError):
        RedisProvider(client, owner=owner)  # type: ignore[arg-type]


def test_async_custom_owner() -> None:
    assert AsyncRedisProvider("redis://localhost", owner="x").owner == "x"


def test_owner_not_in_token_repr_or_foreign_lease_error(
    client: redis.Redis, small_config: SnowflakeConfig, fake_clock: FakeClock
) -> None:
    p = RedisProvider(client, owner="secret-host:42", clock=fake_clock)
    lease = p.acquire(small_config)
    assert "secret-host" not in repr(lease)
    foreign = Lease(
        0,
        0,
        0.0,
        1.0,
        None,
        token=lease.token.__class__(  # type: ignore[attr-defined]
            "other", 0, "secret-host:42"
        ),
    )
    with pytest.raises(TypeError) as ei:
        p.renew(foreign, 1)
    assert "secret-host" not in str(ei.value)


def test_warns_when_client_has_no_socket_timeout() -> None:
    c = redis.Redis(socket_timeout=None)
    with pytest.warns(InsecureWorkerIdWarning, match="socket_timeout"):
        RedisProvider(c)


def test_no_warning_with_socket_timeout() -> None:
    import warnings

    c = redis.Redis(socket_timeout=2)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        RedisProvider(c)


def test_no_warning_for_client_without_a_pool(client: redis.Redis) -> None:
    import warnings

    class Stub:
        def register_script(self, script: str) -> object:
            return client.register_script(script)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        RedisProvider(Stub())  # type: ignore[arg-type]


# -- the async provider owns its client -----------------------------------------


def test_async_provider_refuses_a_client_instance(aclient: redis.asyncio.Redis) -> None:
    # A client made on the app's loop cannot be used from the I/O loop thread.
    with pytest.raises(TypeError, match=r"bound to the event loop.*Pass the URL"):
        AsyncRedisProvider(aclient)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"url": "redis://h", "client_factory": lambda: None},
        {"client_factory": lambda: None, "socket_timeout": 1.0},
        {"client_factory": lambda: None, "socket_connect_timeout": 1.0},
        {"client_factory": lambda: None, "decode_responses": True},
    ],
)
def test_async_provider_needs_exactly_url_or_factory(kwargs: dict[str, object]) -> None:
    with pytest.raises(ConfigError):
        AsyncRedisProvider(**kwargs)  # type: ignore[arg-type]


async def test_async_provider_from_url_has_socket_timeouts() -> None:
    provider = AsyncRedisProvider("redis://localhost:1/0", ttl_s=6.0)
    assert provider.client is None  # nothing is made before first use
    assert "AsyncRedisProvider(" in repr(provider) and "localhost" not in repr(provider)
    provider._connect()
    client = provider.client
    assert client is not None
    kwargs = client.connection_pool.connection_kwargs
    assert kwargs["socket_timeout"] == 1.0
    assert kwargs["socket_connect_timeout"] == 1.0
    await client.aclose()

    custom = AsyncRedisProvider(
        "redis://localhost:1/0",
        socket_timeout=0.5,
        socket_connect_timeout=0.25,
        client_name="c",
    )
    custom._connect()
    assert custom.client is not None
    kwargs = custom.client.connection_pool.connection_kwargs
    assert (kwargs["socket_timeout"], kwargs["socket_connect_timeout"]) == (0.5, 0.25)
    assert kwargs["client_name"] == "c"
    await custom.client.aclose()


def test_async_provider_makes_a_new_client_per_loop_and_after_fork(
    afactory: Callable[[], redis.asyncio.Redis],
    monkeypatch: pytest.MonkeyPatch,
    fake_clock: FakeClock,
) -> None:
    import asyncio

    made: list[redis.asyncio.Redis] = []

    def factory() -> redis.asyncio.Redis:
        made.append(afactory())
        return made[-1]

    provider = AsyncRedisProvider(client_factory=factory, clock=fake_clock)
    config = SnowflakeConfig()

    async def acquire_twice() -> None:
        lease = await provider.acquire(config)
        await provider.renew(lease, 1)  # same loop: same client

    asyncio.run(acquire_twice())
    assert len(made) == 1
    asyncio.run(acquire_twice())  # a new loop: a new client
    assert len(made) == 2

    async def in_child() -> None:
        await acquire_twice()
        parent = os.getpid()
        monkeypatch.setattr(os, "getpid", lambda: parent + 1)
        await acquire_twice()  # same loop, "forked": dropped, not reused

    asyncio.run(in_child())
    assert len(made) == 4


def test_async_provider_keeps_one_client_per_loop_when_alternating(
    afactory: Callable[[], redis.asyncio.Redis], fake_clock: FakeClock
) -> None:
    import asyncio

    made: list[redis.asyncio.Redis] = []

    def factory() -> redis.asyncio.Redis:
        made.append(afactory())
        return made[-1]

    provider = AsyncRedisProvider(client_factory=factory, clock=fake_clock)
    config = SnowflakeConfig()
    loops = [asyncio.new_event_loop(), asyncio.new_event_loop()]
    try:
        leases = [loops[i].run_until_complete(provider.acquire(config)) for i in (0, 1)]
        for _ in range(3):  # switching back reuses that loop's client
            for loop, lease in zip(loops, leases, strict=True):
                loop.run_until_complete(provider.renew(lease, 1))
        assert len(made) == 2
        clients = list(made)
        for loop, lease in zip(loops, leases, strict=True):
            loop.run_until_complete(provider.release(lease, 1))
            loop.run_until_complete(provider.client.aclose())  # type: ignore[union-attr]
        assert provider.client is clients[1]
    finally:
        for loop in loops:
            loop.close()
    # A closed loop's client is dropped when a new loop needs one.
    asyncio.run(provider.acquire(config))
    assert len(made) == 3
    assert len(provider._clients) == 1


def test_from_url_builds_a_sync_client_with_timeouts() -> None:
    provider = RedisProvider.from_url("redis://localhost:1/0", ttl_s=3.0, owner="o")
    kwargs = provider.client.connection_pool.connection_kwargs
    assert kwargs["socket_timeout"] == 0.5
    assert kwargs["socket_connect_timeout"] == 0.5
    assert provider.owner == "o" and provider.ttl_s == 3.0
    custom = RedisProvider.from_url(
        "redis://localhost:1/0",
        socket_timeout=2,
        socket_connect_timeout=1,
        client_name="s",
    )
    kwargs = custom.client.connection_pool.connection_kwargs
    assert (kwargs["socket_timeout"], kwargs["socket_connect_timeout"]) == (2, 1)
    assert kwargs["client_name"] == "s"
