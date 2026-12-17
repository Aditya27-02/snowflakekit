"""Worker-ID leases in Redis, sync and async (extra ``[redis]``).

Each slot is one key holding the owner token with a millisecond TTL; the
largest timestamp ever issued under a slot lives in one hash. Every key of a
namespace carries the same hash tag, so the scripts also run on Redis Cluster:

- ``{snowflakekit:<ns>}:w:<slot>``: owner token, ``PX`` = ``ttl_s``.
- ``{snowflakekit:<ns>}:last_ts``: hash ``slot -> last timestamp (ms)``.

Acquire, renew and release are each **one Lua script**, so ownership can never
change between the check and the write:

- Acquire tries ``SET NX PX`` on a window of at most 1024 consecutive slots
  (wrapping around) and returns ``[slot, last_ts]`` for the first one it
  wins, or nil when the whole window is taken. The client starts at a random
  slot and runs the script window after window until it wins or has tried
  every slot, so each claim is atomic and no script call blocks Redis for
  long.
- Renew runs ``PEXPIRE`` only if the key still holds this lease's token, and
  returns 0 otherwise (:class:`~snowflakekit.errors.LeaseLostError`).
- Release runs ``DEL`` only if the key still holds this lease's token.

Renew and release always store ``max(stored, given)`` in the hash, even when
the lease was lost: the IDs were issued, and a larger floor only protects a
later holder. Redis decides expiry. The local :attr:`Lease.expires_at` is
``clock.monotonic()`` read before the request plus ``ttl_s``, and the key's
TTL is ``ttl_s`` rounded up to whole milliseconds, so the local deadline is
never later than Redis's.

The acquire script touches slot keys it builds from the hash-tagged prefix
rather than keys passed in ``KEYS``; they share one hash tag, so they live on
the same cluster node. When nearly every slot is taken, one acquire costs
``O(capacity)`` probes in total, split into ``capacity / 1024`` script calls.
"""

from __future__ import annotations

import asyncio
import math
import os
import random
import socket
import threading
import uuid
import warnings
import weakref
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field, replace
from functools import partial
from typing import TYPE_CHECKING, Any, NoReturn, TypeVar

from ..errors import (
    ConfigError,
    InsecureWorkerIdWarning,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from ..runtime.clock import SystemClock
from .base import Lease, SlotTarget, slot_capacity, split_slot

if TYPE_CHECKING:
    import redis
    import redis.asyncio

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock

__all__ = ["AsyncRedisProvider", "RedisProvider"]

_T = TypeVar("_T")
_TARGETS = ("worker", "node", "combined")
# Most slots one acquire script call probes.
_PROBES_PER_CALL = 1024

# Lua: store max(stored, given) for one slot in the last_ts hash.
_STORE_MAX = """
local function store_max(hash, field, ts)
  local cur = tonumber(redis.call('HGET', hash, field))
  if (not cur) or tonumber(ts) > cur then
    redis.call('HSET', hash, field, ts)
  end
end
"""

# KEYS[1] = last_ts hash.
# ARGV = slot key prefix, capacity, start slot, slots to probe, owner token,
# ttl in ms.
# Returns {slot, last_ts or nil}, or nil when every probed slot is taken.
_ACQUIRE_LUA = """
local prefix = ARGV[1]
local capacity = tonumber(ARGV[2])
local start = tonumber(ARGV[3])
local count = tonumber(ARGV[4])
for i = 0, count - 1 do
  local slot = (start + i) % capacity
  if redis.call('SET', prefix .. slot, ARGV[5], 'NX', 'PX', ARGV[6]) then
    return {slot, redis.call('HGET', KEYS[1], tostring(slot))}
  end
end
return false
"""

# KEYS[1] = slot key, KEYS[2] = last_ts hash.
# ARGV = owner token, ttl in ms, slot (hash field), timestamp ms.
# Returns 1 if the lease was extended, 0 if the token no longer owns the slot.
_RENEW_LUA = (
    _STORE_MAX
    + """
store_max(KEYS[2], ARGV[3], ARGV[4])
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
"""
)

# KEYS[1] = slot key, KEYS[2] = last_ts hash.
# ARGV = owner token, slot (hash field), timestamp ms.
# Returns 1 if the key was deleted, 0 if the token did not own it.
_RELEASE_LUA = (
    _STORE_MAX
    + """
store_max(KEYS[2], ARGV[2], ARGV[3])
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
"""
)


@dataclass(frozen=True, slots=True)
class _RedisToken:
    """Provider-private part of a Redis lease."""

    namespace: str
    slot: int
    owner: str = field(repr=False)


def _default_owner() -> str:
    return f"{socket.gethostname()[:64]}:{os.getpid()}:{uuid.uuid4()}"


def _warn_without_socket_timeout(client: object) -> None:
    """Warn when ``client`` provably has no socket timeout.

    Reads ``client.connection_pool.connection_kwargs``; a client without that
    shape (a cluster client, a stub) is left alone. redis-py before 8 defaults
    ``socket_timeout`` to ``None``, which lets a hung server block a lease
    call forever.
    """
    pool = getattr(client, "connection_pool", None)
    kwargs = getattr(pool, "connection_kwargs", None)
    if (
        isinstance(kwargs, dict)
        and "socket_timeout" in kwargs
        and kwargs["socket_timeout"] is None
    ):
        warnings.warn(
            "the Redis client has no socket_timeout, so a hung server blocks "
            "lease renewals indefinitely; create it with socket_timeout and "
            "socket_connect_timeout well below ttl_s",
            InsecureWorkerIdWarning,
            stacklevel=3,
        )


def _import_redis() -> type[Exception]:
    """Import redis lazily; return its base exception class."""
    try:
        from redis.exceptions import RedisError
    except ImportError as exc:
        raise MissingExtraError("redis", "redis") from exc
    return RedisError


def _provider_error(op: str, exc: BaseException) -> NoReturn:
    raise ProviderError(f"redis {op} failed: {exc}") from exc


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode()
    return str(value)


class _RedisLeases:
    """Validation, key names and reply handling shared by both providers."""

    def __init__(
        self,
        *,
        namespace: str,
        ttl_s: float,
        target: SlotTarget,
        clock: Clock | None,
        owner: str | None = None,
    ) -> None:
        self._redis_error = _import_redis()
        if owner is not None and (not isinstance(owner, str) or not owner):
            raise ConfigError("owner must be a non-empty str", field="owner")
        self.owner = owner
        if not isinstance(namespace, str) or not namespace:
            raise ConfigError("namespace must be a non-empty str", field="namespace")
        if "{" in namespace or "}" in namespace:
            raise ConfigError(
                "namespace must not contain '{' or '}' (it is a cluster hash tag)",
                field="namespace",
            )
        if (
            isinstance(ttl_s, bool)
            or not isinstance(ttl_s, int | float)
            or not math.isfinite(ttl_s)
            or ttl_s <= 0
        ):
            raise ConfigError(
                f"ttl_s must be a finite number > 0, got {ttl_s!r}", field="ttl_s"
            )
        if target not in _TARGETS:
            raise ConfigError(
                f"target must be one of {_TARGETS}, got {target!r}", field="target"
            )
        self.namespace = namespace
        self.ttl_s = float(ttl_s)
        self.target: SlotTarget = target
        self.clock: Clock = clock if clock is not None else SystemClock()
        tag = f"{{snowflakekit:{namespace}}}"
        self._slot_prefix = f"{tag}:w:"
        self._last_ts_key = f"{tag}:last_ts"
        # Round up so Redis never expires the key before the local deadline.
        self._ttl_ms = max(1, math.ceil(self.ttl_s * 1000))

    def _new_owner(self) -> str:
        return self.owner if self.owner is not None else _default_owner()

    def _slot_key(self, slot: int) -> str:
        return f"{self._slot_prefix}{slot}"

    def _acquire_windows(self, capacity: int, owner: str) -> Iterator[list[str | int]]:
        """Yield the script args of each window, from a random start."""
        start = random.randrange(capacity)
        done = 0
        while done < capacity:
            count = min(_PROBES_PER_CALL, capacity - done)
            yield [
                self._slot_prefix,
                capacity,
                (start + done) % capacity,
                count,
                owner,
                self._ttl_ms,
            ]
            done += count

    def _acquired(
        self,
        reply: object,
        config: SnowflakeConfig,
        capacity: int,
        owner: str,
        before: float,
    ) -> Lease:
        if not reply:
            raise NoWorkerIdAvailableError(
                f"all {capacity} worker-ID slots in redis namespace "
                f"{self.namespace!r} are taken"
            )
        if not isinstance(reply, list | tuple) or not reply:
            raise ProviderError(f"redis acquire returned an unexpected reply {reply!r}")
        slot = int(_text(reply[0]))
        raw_last = reply[1] if len(reply) > 1 else None
        last_ts = None if raw_last is None else int(_text(raw_last))
        if not 0 <= slot < capacity:
            raise ProviderError(
                f"redis acquire returned slot {slot} outside 0..{capacity - 1}"
            )
        node_id, worker_id = split_slot(slot, config, self.target)
        return Lease(
            node_id=node_id,
            worker_id=worker_id,
            expires_at=before + self.ttl_s,
            ttl_s=self.ttl_s,
            last_timestamp_ms=last_ts,
            token=_RedisToken(self.namespace, slot, owner),
        )

    def _token(self, lease: Lease) -> _RedisToken:
        token = lease.token
        if not isinstance(token, _RedisToken) or token.namespace != self.namespace:
            raise TypeError(
                f"lease (token type {type(token).__name__}) was not issued by "
                f"a Redis provider for namespace {self.namespace!r}"
            )
        return token

    def _renew_call(
        self, lease: Lease, last_timestamp_ms: int
    ) -> tuple[_RedisToken, list[str], list[str | int]]:
        token = self._token(lease)
        keys: list[str] = [self._slot_key(token.slot), self._last_ts_key]
        args: list[str | int] = [
            token.owner,
            self._ttl_ms,
            str(token.slot),
            int(last_timestamp_ms),
        ]
        return token, keys, args

    def _renewed(
        self, reply: object, lease: Lease, token: _RedisToken, before: float
    ) -> Lease:
        if int(_text(reply)) != 1:
            raise LeaseLostError(
                f"redis slot {token.slot} in namespace {self.namespace!r} is no "
                "longer owned by this lease"
            )
        return replace(lease, expires_at=before + self.ttl_s, ttl_s=self.ttl_s)

    def _release_call(
        self, lease: Lease, last_timestamp_ms: int
    ) -> tuple[list[str], list[str | int]]:
        token = self._token(lease)
        keys: list[str] = [self._slot_key(token.slot), self._last_ts_key]
        args: list[str | int] = [token.owner, str(token.slot), int(last_timestamp_ms)]
        return keys, args


class RedisProvider(_RedisLeases):
    """Leases worker-ID slots as Redis keys with a TTL (Lua, cluster-safe).

    Args:
        client: A ``redis.Redis`` client. ``decode_responses`` may be on or off.
        namespace: Separates independent ID spaces; must not contain ``{`` or
            ``}``.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
        owner: Owner token stored as the slot key's value; unique per holder.
            Defaults to ``"<hostname>:<pid>:<uuid4>"`` per acquire, which
            exposes the host name and process ID to anyone who can read the
            key.

    Raises:
        MissingExtraError: redis-py is not installed.
        ConfigError: ``namespace``, ``ttl_s``, ``target`` or ``owner`` is
            invalid.
        InsecureWorkerIdWarning: (warning) the client has no
            ``socket_timeout``.
    """

    def __init__(
        self,
        client: redis.Redis,
        *,
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
        owner: str | None = None,
    ) -> None:
        super().__init__(
            namespace=namespace,
            ttl_s=ttl_s,
            target=target,
            clock=clock,
            owner=owner,
        )
        _warn_without_socket_timeout(client)
        self.client = client
        self._acquire_script = client.register_script(_ACQUIRE_LUA)
        self._renew_script = client.register_script(_RENEW_LUA)
        self._release_script = client.register_script(_RELEASE_LUA)

    @classmethod
    def from_url(
        cls,
        url: str,
        *,
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
        owner: str | None = None,
        socket_timeout: float | None = None,
        socket_connect_timeout: float | None = None,
        **client_kwargs: Any,
    ) -> RedisProvider:
        """Build a provider with its own ``redis.Redis`` client from ``url``.

        Args:
            url: Redis URL, as for ``redis.Redis.from_url``.
            namespace: As for the constructor.
            ttl_s: As for the constructor.
            target: As for the constructor.
            clock: As for the constructor.
            owner: As for the constructor.
            socket_timeout: Seconds to wait for one reply. Default
                ``ttl_s / 6``.
            socket_connect_timeout: Seconds to wait for the TCP connect.
                Default ``ttl_s / 6``.
            **client_kwargs: More keyword arguments for
                ``redis.Redis.from_url``.

        Raises:
            MissingExtraError: redis-py is not installed.
            ConfigError: As for the constructor.
        """
        _import_redis()
        import redis

        ttl = ttl_s if isinstance(ttl_s, int | float) and ttl_s > 0 else 30.0
        client = redis.Redis.from_url(
            url,
            socket_timeout=ttl / 6 if socket_timeout is None else socket_timeout,
            socket_connect_timeout=(
                ttl / 6 if socket_connect_timeout is None else socket_connect_timeout
            ),
            **client_kwargs,
        )
        return cls(
            client,
            namespace=namespace,
            ttl_s=ttl_s,
            target=target,
            clock=clock,
            owner=owner,
        )

    def _run(self, op: str, call: Callable[[], _T]) -> _T:
        try:
            return call()
        except self._redis_error as exc:
            _provider_error(op, exc)

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a free slot in one atomic script.

        Args:
            config: Gives the ranges the slot maps into.

        Returns:
            The lease; ``last_timestamp_ms`` is the slot's stored maximum.

        Raises:
            NoWorkerIdAvailableError: Every slot is taken.
            ProviderError: Redis failed.
        """
        capacity = slot_capacity(config, self.target)
        owner = self._new_owner()
        before = self.clock.monotonic()
        reply: object = None
        for args in self._acquire_windows(capacity, owner):
            before = self.clock.monotonic()
            call = partial(self._acquire_script, keys=[self._last_ts_key], args=args)
            reply = self._run("acquire", call)
            if reply:
                break
        return self._acquired(reply, config, capacity, owner, before)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease`` and store ``max(stored, last_timestamp_ms)``.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Returns:
            The lease with a new deadline.

        Raises:
            LeaseLostError: The slot is no longer owned by this lease.
            ProviderError: Redis failed.
        """
        token, keys, args = self._renew_call(lease, last_timestamp_ms)
        before = self.clock.monotonic()
        reply = self._run("renew", lambda: self._renew_script(keys=keys, args=args))
        return self._renewed(reply, lease, token, before)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Free the slot if this lease still owns it; idempotent.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Raises:
            ProviderError: Redis failed.
        """
        keys, args = self._release_call(lease, last_timestamp_ms)
        self._run("release", lambda: self._release_script(keys=keys, args=args))


@dataclass(frozen=True, slots=True)
class _LoopClient:
    """An async client and its registered scripts, for one event loop."""

    client: Any
    acquire: Any
    renew: Any
    release: Any


class AsyncRedisProvider(_RedisLeases):
    """Async :class:`RedisProvider` over ``redis.asyncio``.

    The provider owns its client. A ``redis.asyncio.Redis`` client belongs to
    the event loop it first runs on, and a generator runs async providers on
    the library's own I/O loop thread (so a blocked application loop cannot
    stop lease renewals), so a client made on the application's loop cannot
    be handed in. Give the URL instead, or a ``client_factory``; a client
    is created on first use, on the loop that uses it, and kept for that
    loop: used from several loops, the provider holds one client per loop.
    Clients of closed or garbage-collected loops are dropped without
    closing (their sockets belong to that loop), and so are all clients in
    a forked child (they belong to the parent).

    Args:
        url: Redis URL, as for ``redis.asyncio.from_url``. Give exactly one
            of ``url`` and ``client_factory``.
        client_factory: Zero-argument callable returning a
            ``redis.asyncio.Redis``; called on the loop that will use the
            client. Its timeouts are its own.
        namespace: Separates independent ID spaces; must not contain ``{`` or
            ``}``.
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
        owner: Owner token stored as the slot key's value; unique per holder.
            Defaults to ``"<hostname>:<pid>:<uuid4>"`` per acquire, which
            exposes the host name and process ID to anyone who can read the
            key.
        socket_timeout: Seconds to wait for one reply (``url`` only).
            Default ``ttl_s / 6``.
        socket_connect_timeout: Seconds to wait for the TCP connect (``url``
            only). Default ``ttl_s / 6``.
        **client_kwargs: More keyword arguments for
            ``redis.asyncio.from_url`` (``url`` only).

    Raises:
        TypeError: ``url`` is a client instance, or not a str.
        MissingExtraError: redis-py is not installed.
        ConfigError: Not exactly one of ``url`` and ``client_factory``, or
            ``namespace``, ``ttl_s``, ``target`` or ``owner`` is invalid.
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        client_factory: Callable[[], redis.asyncio.Redis] | None = None,
        namespace: str = "default",
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
        owner: str | None = None,
        socket_timeout: float | None = None,
        socket_connect_timeout: float | None = None,
        **client_kwargs: Any,
    ) -> None:
        if url is not None and not isinstance(url, str):
            raise TypeError(
                "AsyncRedisProvider takes a Redis URL, not a client "
                f"({type(url).__name__}): an async client is bound to the event "
                "loop that uses it, and lease I/O runs on snowflakekit's own "
                "loop thread. Pass the URL (or client_factory=), or use "
                "RedisProvider with a sync redis.Redis client"
            )
        super().__init__(
            namespace=namespace,
            ttl_s=ttl_s,
            target=target,
            clock=clock,
            owner=owner,
        )
        if (url is None) == (client_factory is None):
            raise ConfigError("give exactly one of url or client_factory", field="url")
        if client_factory is not None and (
            client_kwargs
            or socket_timeout is not None
            or socket_connect_timeout is not None
        ):
            raise ConfigError(
                "socket timeouts and client keyword arguments go with url, not "
                "client_factory",
                field="client_factory",
            )
        self.url = url
        self._client_kwargs: dict[str, Any] = {
            "socket_timeout": self.ttl_s / 6
            if socket_timeout is None
            else socket_timeout,
            "socket_connect_timeout": self.ttl_s / 6
            if socket_connect_timeout is None
            else socket_connect_timeout,
            **client_kwargs,
        }
        self._client_factory = client_factory
        # The last client made or used, for the ``client`` property.
        self._client: redis.asyncio.Redis | None = None
        # One _LoopClient per event loop, all made in process _clients_pid.
        self._clients: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, _LoopClient
        ] = weakref.WeakKeyDictionary()
        self._clients_pid = os.getpid()
        self._clients_lock = threading.Lock()

    def __repr__(self) -> str:
        return (
            f"AsyncRedisProvider(namespace={self.namespace!r}, "
            f"ttl_s={self.ttl_s}, target={self.target!r})"
        )

    @property
    def client(self) -> redis.asyncio.Redis | None:
        """The client in use, or None before the first call."""
        return self._client

    def _connect(self) -> _LoopClient:
        """Return the running loop's client and scripts, made on first use.

        In a forked child the parent's clients are dropped without closing:
        their connections belong to the parent. So are clients of loops that
        were closed.
        """
        loop = asyncio.get_running_loop()
        pid = os.getpid()
        if self._clients_pid != pid:
            # The old lock may have been held by a thread the child lacks.
            self._clients_lock = threading.Lock()
            self._clients = weakref.WeakKeyDictionary()
            self._clients_pid = pid
        with self._clients_lock:
            found = self._clients.get(loop)
            if found is None:
                for old in [old for old in self._clients if old.is_closed()]:
                    del self._clients[old]
                found = self._clients[loop] = self._make_client()
            self._client = found.client
            return found

    def _make_client(self) -> _LoopClient:
        if self._client_factory is not None:
            client = self._client_factory()
        else:
            import redis.asyncio

            assert self.url is not None
            client = redis.asyncio.from_url(self.url, **self._client_kwargs)
        return _LoopClient(
            client,
            client.register_script(_ACQUIRE_LUA),
            client.register_script(_RENEW_LUA),
            client.register_script(_RELEASE_LUA),
        )

    def _acquire_call(
        self, *, keys: list[str], args: list[str | int]
    ) -> Awaitable[Any]:
        return self._connect().acquire(keys=keys, args=args)  # type: ignore[no-any-return]

    async def _run(self, op: str, call: Callable[[], Awaitable[_T]]) -> _T:
        try:
            return await call()
        except self._redis_error as exc:
            _provider_error(op, exc)

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire a free slot in one atomic script.

        Args:
            config: Gives the ranges the slot maps into.

        Returns:
            The lease; ``last_timestamp_ms`` is the slot's stored maximum.

        Raises:
            NoWorkerIdAvailableError: Every slot is taken.
            ProviderError: Redis failed.
        """
        capacity = slot_capacity(config, self.target)
        owner = self._new_owner()
        before = self.clock.monotonic()
        reply: object = None
        for args in self._acquire_windows(capacity, owner):
            before = self.clock.monotonic()
            reply = await self._run(
                "acquire",
                partial(self._acquire_call, keys=[self._last_ts_key], args=args),
            )
            if reply:
                break
        return self._acquired(reply, config, capacity, owner, before)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease`` and store ``max(stored, last_timestamp_ms)``.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Returns:
            The lease with a new deadline.

        Raises:
            LeaseLostError: The slot is no longer owned by this lease.
            ProviderError: Redis failed.
        """
        token, keys, args = self._renew_call(lease, last_timestamp_ms)
        before = self.clock.monotonic()
        reply = await self._run(
            "renew", lambda: self._connect().renew(keys=keys, args=args)
        )
        return self._renewed(reply, lease, token, before)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Free the slot if this lease still owns it; idempotent.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Raises:
            ProviderError: Redis failed.
        """
        keys, args = self._release_call(lease, last_timestamp_ms)
        await self._run(
            "release", lambda: self._connect().release(keys=keys, args=args)
        )
