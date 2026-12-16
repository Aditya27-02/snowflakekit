"""Test helpers: a fake clock, an in-memory lease registry, provider conformance."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import threading
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import replace
from typing import TYPE_CHECKING, NoReturn, Protocol, TypeVar, cast

from .clock import SystemClock
from .errors import LeaseLostError, NoWorkerIdAvailableError, ProviderError
from .providers.base import Lease, slot_capacity, split_slot

if TYPE_CHECKING:
    from .clock import Clock
    from .config import SnowflakeConfig
    from .providers.base import AsyncWorkerIdProvider, SlotTarget, WorkerIdProvider

__all__ = [
    "FakeClock",
    "MemoryProvider",
    "MemoryRegistry",
    "aprovider_conformance",
    "provider_conformance",
]


class FakeClock:
    """A manual, thread-safe clock for tests; sleeping advances it.

    Args:
        now_ms: Initial wall-clock time in Unix ms (default 2026-01-01 UTC).
        monotonic: Initial monotonic time in seconds.

    Attributes:
        sleeps: Every ``sleep``/``asleep`` duration, in seconds, in call order.
    """

    def __init__(
        self, now_ms: int = 1_767_225_600_000, monotonic: float = 1000.0
    ) -> None:
        self._lock = threading.Lock()
        self._wall_ms: float = now_ms
        self._mono: float = monotonic
        self.sleeps: list[float] = []

    def __repr__(self) -> str:
        return f"FakeClock(now_ms={self.now_ms()}, monotonic={self.monotonic()})"

    def now_ms(self) -> int:
        """Return the wall-clock time in Unix ms (floored)."""
        with self._lock:
            return math.floor(self._wall_ms)

    def monotonic(self) -> float:
        """Return the monotonic time in seconds."""
        with self._lock:
            return self._mono

    def set_ms(self, value: int) -> None:
        """Set the wall clock (it may go backwards); monotonic is unchanged."""
        with self._lock:
            self._wall_ms = value

    def advance(self, ms: float) -> None:
        """Move the wall and monotonic clocks forward by ``ms``.

        Raises:
            ValueError: ``ms`` is negative.
        """
        if ms < 0:
            raise ValueError("advance() needs ms >= 0; use set_ms() to go back")
        with self._lock:
            self._wall_ms += ms
            self._mono += ms / 1000

    def sleep(self, seconds: float) -> None:
        """Record ``seconds`` in :attr:`sleeps` and advance by it.

        Raises:
            ValueError: ``seconds`` is negative.
        """
        if seconds < 0:
            raise ValueError("sleep length must be non-negative")
        with self._lock:
            self.sleeps.append(seconds)
            self._wall_ms += seconds * 1000
            self._mono += seconds

    async def asleep(self, seconds: float) -> None:
        """Like :meth:`sleep`, then yield to the event loop once."""
        self.sleep(seconds)
        await asyncio.sleep(0)


class _MemoryToken:
    """Owner token of one :class:`MemoryProvider` acquisition (compared by identity)."""

    __slots__ = ("slot", "target")

    def __init__(self, target: SlotTarget, slot: int) -> None:
        self.target: SlotTarget = target
        self.slot = slot

    def __repr__(self) -> str:
        return f"<MemoryToken target={self.target} slot={self.slot} at {id(self):#x}>"


class _Entry:
    __slots__ = ("expires_at", "owner")

    def __init__(self, owner: _MemoryToken, expires_at: float) -> None:
        self.owner = owner
        self.expires_at = expires_at


class MemoryRegistry:
    """Reference in-memory lease registry; thread-safe.

    It plays the role of a shared backend (Redis, SQL, ...): every
    :class:`MemoryProvider` made by :meth:`provider` competes for the same
    slots. Slots are kept per :data:`~snowflakekit.providers.base.SlotTarget`,
    so a ``"node"`` provider and a ``"worker"`` provider from one registry do
    not block each other. Expiry follows ``clock.monotonic()``.

    Args:
        clock: Clock whose ``monotonic()`` drives expiry (usually a
            :class:`FakeClock`).
    """

    def __init__(self, clock: Clock) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._held: dict[tuple[SlotTarget, int], _Entry] = {}
        self._last_ts: dict[tuple[SlotTarget, int], int] = {}

    def __repr__(self) -> str:
        return f"MemoryRegistry(clock={self.clock!r})"

    def provider(
        self,
        *,
        ttl_s: float = 30.0,
        target: SlotTarget = "combined",
        fail_renew: bool = False,
    ) -> MemoryProvider:
        """Return a new provider backed by this registry.

        Args:
            ttl_s: Lease length in seconds; must be positive.
            target: Which ID the slot number fills (see
                :func:`~snowflakekit.providers.base.split_slot`).
            fail_renew: Initial value of :attr:`MemoryProvider.fail_renew`.

        Raises:
            ValueError: ``ttl_s`` is not positive or ``target`` is unknown.
        """
        if not ttl_s > 0:
            raise ValueError(f"ttl_s must be > 0, got {ttl_s!r}")
        if target not in ("worker", "node", "combined"):
            raise ValueError(f"unknown slot target {target!r}")
        return MemoryProvider(self, ttl_s=ttl_s, target=target, fail_renew=fail_renew)

    def expire(self, lease: Lease) -> None:
        """Force expiry of ``lease``'s slot, as if its TTL ran out.

        The stored last timestamp is kept. Does nothing if ``lease`` no longer
        owns its slot.

        Raises:
            TypeError: ``lease`` was not issued by a :class:`MemoryProvider`.
        """
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            entry = self._held.get(key)
            if entry is not None and entry.owner is token:
                del self._held[key]

    def holder(self, slot: int, *, target: SlotTarget | None = None) -> object | None:
        """Return the owner token of ``slot``, or None if it is free or expired.

        The token is the ``Lease.token`` of the lease that holds the slot, so
        ``registry.holder(n) is lease.token`` tells whether ``lease`` owns it.

        Args:
            slot: Slot number.
            target: Slot target to look in. If None, the slot is looked up
                across targets; that is an error if more than one holds it.

        Raises:
            ValueError: ``target`` is None and the slot is held under more
                than one target.
        """
        with self._lock:
            now = self.clock.monotonic()
            owners = [
                entry.owner
                for (t, s), entry in self._held.items()
                if s == slot
                and (target is None or t == target)
                and entry.expires_at > now
            ]
        if len(owners) > 1:
            raise ValueError(f"slot {slot} is held under several targets; pass target=")
        return owners[0] if owners else None

    def last_timestamp(
        self, slot: int, *, target: SlotTarget = "combined"
    ) -> int | None:
        """Return the largest last timestamp stored for ``slot``, or None."""
        with self._lock:
            return self._last_ts.get((target, slot))

    # -- used by MemoryProvider (callers hold no lock) --

    def _acquire(
        self, config: SnowflakeConfig, target: SlotTarget, ttl_s: float
    ) -> Lease:
        capacity = slot_capacity(config, target)
        with self._lock:
            before = self.clock.monotonic()
            for slot in range(capacity):
                key = (target, slot)
                entry = self._held.get(key)
                if entry is not None and entry.expires_at > before:
                    continue
                token = _MemoryToken(target, slot)
                expires_at = before + ttl_s
                self._held[key] = _Entry(token, expires_at)
                node_id, worker_id = split_slot(slot, config, target)
                return Lease(
                    node_id=node_id,
                    worker_id=worker_id,
                    expires_at=expires_at,
                    ttl_s=ttl_s,
                    last_timestamp_ms=self._last_ts.get(key),
                    token=token,
                )
        raise NoWorkerIdAvailableError(
            f"all {capacity} {target} slots are held in this MemoryRegistry"
        )

    def _renew(self, lease: Lease, last_timestamp_ms: int, ttl_s: float) -> Lease:
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            before = self.clock.monotonic()
            entry = self._held.get(key)
            if entry is None or entry.owner is not token or entry.expires_at <= before:
                raise LeaseLostError(
                    f"{token.target} slot {token.slot} is no longer owned by this lease"
                )
            self._store_max(key, last_timestamp_ms)
            entry.expires_at = before + ttl_s
        return replace(lease, expires_at=before + ttl_s, ttl_s=ttl_s)

    def _release(self, lease: Lease, last_timestamp_ms: int) -> None:
        token = _token_of(lease)
        key = (token.target, token.slot)
        with self._lock:
            self._store_max(key, last_timestamp_ms)
            entry = self._held.get(key)
            if entry is not None and entry.owner is token:
                del self._held[key]

    def _store_max(self, key: tuple[SlotTarget, int], value: int) -> None:
        stored = self._last_ts.get(key)
        if stored is None or value > stored:
            self._last_ts[key] = value


def _token_of(lease: Lease) -> _MemoryToken:
    token = lease.token
    if not isinstance(token, _MemoryToken):
        raise TypeError("lease was not issued by a MemoryProvider")
    return token


class MemoryProvider:
    """In-memory lease provider from a :class:`MemoryRegistry`; thread-safe.

    Implements :class:`~snowflakekit.providers.base.WorkerIdProvider`. Build it
    with :meth:`MemoryRegistry.provider`.

    Attributes:
        fail_renew: When True, ``renew`` raises ``ProviderError`` (simulates a
            backend outage); the registry is not touched.
        ttl_s: Lease length in seconds.
        target: Slot target.
    """

    fail_renew: bool

    def __init__(
        self,
        registry: MemoryRegistry,
        *,
        ttl_s: float,
        target: SlotTarget,
        fail_renew: bool = False,
    ) -> None:
        self.registry = registry
        self.ttl_s = ttl_s
        self.target: SlotTarget = target
        self.fail_renew = fail_renew

    def __repr__(self) -> str:
        return (
            f"MemoryProvider(ttl_s={self.ttl_s}, target={self.target!r}, "
            f"fail_renew={self.fail_renew})"
        )

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Acquire the lowest free slot.

        Raises:
            NoWorkerIdAvailableError: Every slot is held.
        """
        return self.registry._acquire(config, self.target, self.ttl_s)

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Extend ``lease`` by ``ttl_s`` and store ``max(stored, last_timestamp_ms)``.

        Raises:
            ProviderError: :attr:`fail_renew` is set.
            LeaseLostError: The slot expired or has another owner.
        """
        if self.fail_renew:
            raise ProviderError("MemoryProvider renew failed (fail_renew=True)")
        return self.registry._renew(lease, last_timestamp_ms, self.ttl_s)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Store ``max(stored, last_timestamp_ms)``; free the slot if still owned.

        Idempotent; never raises ``LeaseLostError``.
        """
        self.registry._release(lease, last_timestamp_ms)


# ---------------------------------------------------------------------------
# Provider conformance suite
# ---------------------------------------------------------------------------

_T = TypeVar("_T")

# Timestamps written by the suite; real-looking Unix ms values, increasing.
_TS_RENEW = 1_767_225_600_000
_TS_OLD_RELEASE = _TS_RENEW + 1_000
_TS_RELEASE = _TS_RENEW + 2_000
_TS_LOWER = _TS_RENEW - 5_000
# Float slack for deadline comparisons (monotonic values are floats).
_EPS = 1e-6


class _Ops(Protocol):
    """Uniform async view over a sync or async provider."""

    async def acquire(self, config: SnowflakeConfig) -> Lease: ...
    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease: ...
    async def release(self, lease: Lease, last_timestamp_ms: int) -> None: ...


class _SyncOps:
    def __init__(self, provider: WorkerIdProvider) -> None:
        self.p = provider

    async def acquire(self, config: SnowflakeConfig) -> Lease:
        return self.p.acquire(config)

    async def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        return self.p.renew(lease, last_timestamp_ms)

    async def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        self.p.release(lease, last_timestamp_ms)


def _fail(message: str) -> NoReturn:
    raise AssertionError(f"provider conformance: {message}")


async def _call_expire(
    force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]],
    lease: Lease,
) -> None:
    result = force_expire(lease)
    if inspect.isawaitable(result):
        await result


async def _conformance(
    make_ops: Callable[[], _Ops],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]],
    capacity: int,
    clock: Clock,
) -> None:
    if capacity < 1:
        raise ValueError(f"capacity must be >= 1, got {capacity}")
    held: list[tuple[_Ops, Lease]] = []

    async def acquire_checked(ops: _Ops, what: str) -> Lease:
        before = clock.monotonic()
        lease = await ops.acquire(config)
        after = clock.monotonic()
        _check_lease(lease, config, before, after, what)
        held.append((ops, lease))
        return lease

    try:
        # 1. `capacity` acquirers get distinct, in-range IDs.
        seen: dict[tuple[int, int], int] = {}
        for i in range(capacity):
            lease = await acquire_checked(make_ops(), f"acquire #{i}")
            pair = (lease.node_id, lease.worker_id)
            if pair in seen:
                _fail(
                    f"acquire #{i} returned (node_id, worker_id)={pair}, "
                    f"already held by acquire #{seen[pair]}"
                )
            seen[pair] = i

        # 2. One more acquirer finds every slot taken.
        await _expect_full(make_ops(), config, held, "with every slot held")

        # 3. Renew keeps the IDs and extends the deadline; it stores last_ts.
        ops0, lease0 = held[0]
        before = clock.monotonic()
        renewed = await ops0.renew(lease0, _TS_RENEW)
        after = clock.monotonic()
        if (renewed.node_id, renewed.worker_id) != (lease0.node_id, lease0.worker_id):
            _fail(f"renew changed the IDs: {lease0} -> {renewed}")
        if (lease0.expires_at is None) != (renewed.expires_at is None):
            _fail(f"renew changed whether the lease expires: {lease0} -> {renewed}")
        if lease0.expires_at is not None and renewed.expires_at is not None:
            _check_deadline(renewed, before, after, "renew")
            if renewed.expires_at + _EPS < lease0.expires_at:
                _fail(
                    f"renew moved the deadline back: {lease0.expires_at} -> "
                    f"{renewed.expires_at}"
                )
        held[0] = (ops0, renewed)

        # 4. Force expiry; a takeover gets the same IDs and the stored last_ts.
        await _call_expire(force_expire, renewed)
        held.pop(0)
        taker = make_ops()
        try:
            takeover = await acquire_checked(taker, "takeover after force_expire")
        except NoWorkerIdAvailableError:
            _fail("acquire after force_expire found every slot taken")
        pair0 = (renewed.node_id, renewed.worker_id)
        if (takeover.node_id, takeover.worker_id) != pair0:
            _fail(
                f"after force_expire the only free IDs are {pair0}, but the "
                f"takeover got {(takeover.node_id, takeover.worker_id)}"
            )
        if takeover.last_timestamp_ms is None or takeover.last_timestamp_ms < _TS_RENEW:
            _fail(
                f"takeover last_timestamp_ms={takeover.last_timestamp_ms}, expected "
                f">= {_TS_RENEW} (stored by the previous holder's renew)"
            )

        # 5. The old lease is lost: renew raises, release must not free the slot.
        try:
            await ops0.renew(renewed, _TS_OLD_RELEASE)
        except LeaseLostError:
            pass
        except Exception as exc:
            _fail(
                f"renew of a taken-over lease raised {exc!r}, expected LeaseLostError"
            )
        else:
            _fail("renew of a taken-over lease succeeded, expected LeaseLostError")
        try:
            await ops0.release(renewed, _TS_OLD_RELEASE)
        except Exception as exc:
            _fail(f"release of a taken-over lease raised {exc!r}")
        await _expect_full(
            make_ops(), config, held, "after the old holder released a taken-over lease"
        )
        try:
            takeover = await taker.renew(takeover, _TS_RENEW)
        except LeaseLostError:
            _fail("the old holder's release freed the new owner's slot")
        held[-1] = (taker, takeover)

        # 6. Release frees the slot and stores max(stored, given).
        await taker.release(takeover, _TS_RELEASE)
        held.pop()
        # 7. Release is idempotent.
        try:
            await taker.release(takeover, _TS_RELEASE)
        except Exception as exc:
            _fail(f"a second release of the same lease raised {exc!r}")
        again_ops = make_ops()
        again = await acquire_checked(again_ops, "acquire after release")
        if (again.node_id, again.worker_id) != pair0:
            _fail(
                f"after release the only free IDs are {pair0}, but acquire got "
                f"{(again.node_id, again.worker_id)}"
            )
        if again.last_timestamp_ms is None or again.last_timestamp_ms < _TS_RELEASE:
            _fail(
                "acquire after release got "
                f"last_timestamp_ms={again.last_timestamp_ms}, "
                f"expected >= {_TS_RELEASE} (stored by release)"
            )
        # A smaller timestamp never lowers the stored value.
        await again_ops.release(again, _TS_LOWER)
        held.pop()
        lowest = await acquire_checked(make_ops(), "acquire after a lower release")
        if lowest.last_timestamp_ms is None or lowest.last_timestamp_ms < _TS_RELEASE:
            _fail(
                f"release with a smaller timestamp lowered last_timestamp_ms to "
                f"{lowest.last_timestamp_ms}; expected >= {_TS_RELEASE}"
            )
    finally:
        for ops, lease in reversed(held):
            with contextlib.suppress(Exception):
                await ops.release(lease, _TS_RELEASE)


def _check_lease(
    lease: Lease, config: SnowflakeConfig, before: float, after: float, what: str
) -> None:
    if not isinstance(lease, Lease):
        _fail(f"{what} returned {lease!r}, not a Lease")
    for name, value, top in (
        ("node_id", lease.node_id, config.max_node_id),
        ("worker_id", lease.worker_id, config.max_worker_id),
    ):
        if (
            isinstance(value, bool)
            or not isinstance(value, int)
            or not 0 <= value <= top
        ):
            _fail(f"{what} returned {name}={value!r}, outside 0..{top}")
    if lease.expires_at is not None:
        _check_deadline(lease, before, after, what)


def _check_deadline(lease: Lease, before: float, after: float, what: str) -> None:
    # The provider must read clock.monotonic() before its backend request and
    # add ttl_s (contract rule 2). Seen from outside, that reading lies in
    # [before, after], so the deadline must be in (before, after + ttl_s].
    expires_at = lease.expires_at
    assert expires_at is not None
    if lease.ttl_s is None or not lease.ttl_s > 0:
        _fail(f"{what} returned expires_at={expires_at} with ttl_s={lease.ttl_s!r}")
    if expires_at > after + lease.ttl_s + _EPS:
        _fail(
            f"{what} returned expires_at={expires_at}, later than monotonic "
            f"after the call ({after}) + ttl_s ({lease.ttl_s}); read the clock "
            "before the backend request"
        )
    if expires_at <= before:
        _fail(f"{what} returned expires_at={expires_at}, already past ({before})")


async def _expect_full(
    ops: _Ops,
    config: SnowflakeConfig,
    held: list[tuple[_Ops, Lease]],
    when: str,
) -> None:
    try:
        extra = await ops.acquire(config)
    except NoWorkerIdAvailableError:
        return
    except Exception as exc:
        _fail(f"acquire {when} raised {exc!r}, expected NoWorkerIdAvailableError")
    held.append((ops, extra))
    _fail(
        f"acquire {when} returned {(extra.node_id, extra.worker_id)}, "
        "expected NoWorkerIdAvailableError"
    )


def _run_sync(coro: Coroutine[object, object, _T]) -> _T:
    """Run a coroutine that never suspends (it only awaits sync wrappers)."""
    try:
        coro.send(None)
    except StopIteration as stop:
        return cast("_T", stop.value)
    coro.close()
    raise RuntimeError("provider_conformance: a sync provider call suspended")


def provider_conformance(
    make_provider: Callable[[], WorkerIdProvider],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None],
    capacity: int,
    clock: Clock | None = None,
) -> None:
    """Check a sync provider against the provider contract; raise on failure.

    Each call of ``make_provider`` stands for one independent process
    competing for the same backend (same namespace, same table, ...). The
    backend must start empty and offer exactly ``capacity`` slots under
    ``config``. The suite checks: ``capacity`` acquirers get distinct,
    in-range IDs and the next one gets ``NoWorkerIdAvailableError``; renew
    keeps the IDs and extends the deadline; after ``force_expire`` a takeover
    gets the same IDs and a ``last_timestamp_ms`` at least what the previous
    holder stored; the old lease's renew raises ``LeaseLostError`` and its
    release does not free the new owner's slot; release frees the slot,
    stores ``max(stored, given)`` and is idempotent; ``expires_at`` lies in
    ``(before, after + ttl_s]`` of the call. Every lease it holds is released
    on exit.

    Args:
        make_provider: Returns a new provider on the shared backend.
        config: Config passed to ``acquire``.
        force_expire: Makes the backend drop ``lease`` as if its TTL ran out
            (for example delete the Redis key, or set ``expires_at`` in the
            past). After it returns, another acquirer must be able to take
            the slot.
        capacity: Number of slots the backend offers.
        clock: The clock the provider reads ``monotonic()`` from; defaults to
            :class:`~snowflakekit.clock.SystemClock`.

    Raises:
        AssertionError: The provider breaks the contract (the message says
            how).
        ValueError: ``capacity`` is less than 1.
        TypeError: ``force_expire`` returned an awaitable.
    """

    def sync_expire(lease: Lease) -> None:
        # Typed as returning None, but guard against a coroutine function.
        expire: Callable[[Lease], object] = force_expire
        result = expire(lease)
        if inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError(
                "force_expire passed to provider_conformance must be sync; "
                "use aprovider_conformance for async backends"
            )

    _run_sync(
        _conformance(
            lambda: _SyncOps(make_provider()),
            config=config,
            force_expire=sync_expire,
            capacity=capacity,
            clock=clock or SystemClock(),
        )
    )


async def aprovider_conformance(
    make_provider: Callable[[], AsyncWorkerIdProvider],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]],
    capacity: int,
    clock: Clock | None = None,
) -> None:
    """Check an async provider against the provider contract; raise on failure.

    The checks are those of :func:`provider_conformance`. ``force_expire``
    may be a plain function or a coroutine function.

    Args:
        make_provider: Returns a new async provider on the shared backend.
        config: Config passed to ``acquire``.
        force_expire: Makes the backend drop ``lease`` as if its TTL ran out.
        capacity: Number of slots the backend offers.
        clock: The clock the provider reads ``monotonic()`` from; defaults to
            :class:`~snowflakekit.clock.SystemClock`.

    Raises:
        AssertionError: The provider breaks the contract.
        ValueError: ``capacity`` is less than 1.
    """
    await _conformance(
        make_provider,
        config=config,
        force_expire=force_expire,
        capacity=capacity,
        clock=clock or SystemClock(),
    )
