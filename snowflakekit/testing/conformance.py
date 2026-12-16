"""Provider conformance suites."""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, NoReturn, Protocol, TypeVar, cast

from ..errors import LeaseLostError, NoWorkerIdAvailableError
from ..providers.base import Lease
from ..runtime.clock import SystemClock

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from ..providers.base import AsyncWorkerIdProvider, WorkerIdProvider
    from ..runtime.clock import Clock

__all__ = ["aprovider_conformance", "provider_conformance"]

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
    advance: Callable[[float], None] | None = None,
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
        if advance is not None and _advance_near_deadline(advance, clock, held):
            await _expect_full(
                make_ops(), config, held, "just before the deadline of the acquires"
            )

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
        if advance is not None and renewed.expires_at is not None:
            # Renew the rest too, then move close to the renewed deadlines:
            # the backend must still hold every slot.
            for i in range(1, len(held)):
                ops_i, lease_i = held[i]
                held[i] = (ops_i, await ops_i.renew(lease_i, _TS_RENEW))
            if _advance_near_deadline(advance, clock, held):
                await _expect_full(
                    make_ops(), config, held, "just before the deadline of the renews"
                )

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


def _advance_near_deadline(
    advance: Callable[[float], None], clock: Clock, held: list[tuple[_Ops, Lease]]
) -> bool:
    """Advance to ``ttl_s / 5`` before the earliest held deadline.

    That is the earliest point at which a lease manager fences such a lease,
    so the backend must still hold every slot there. Returns False if no held
    lease expires.
    """
    targets = [
        lease.expires_at - lease.ttl_s / 5
        for _, lease in held
        if lease.expires_at is not None and lease.ttl_s is not None
    ]
    if not targets:
        return False
    delta = min(targets) - clock.monotonic()
    if delta > 0:
        advance(delta)
    return True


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
    advance: Callable[[float], None] | None = None,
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

    With ``advance``, the suite also moves time to ``ttl_s / 5`` before the
    deadline (where a lease manager fences at the earliest) after the first
    acquires and again after renewing every lease, and checks that the
    backend still holds every slot. This catches a backend that frees slots
    earlier than the ``expires_at`` it reports.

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
        advance: Moves ``clock`` and the backend's notion of time forward by
            the given seconds (for a ``FakeClock``:
            ``lambda s: clock.advance(s * 1000)``). None skips the
            near-deadline checks.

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
            advance=advance,
        )
    )


async def aprovider_conformance(
    make_provider: Callable[[], AsyncWorkerIdProvider],
    *,
    config: SnowflakeConfig,
    force_expire: Callable[[Lease], None] | Callable[[Lease], Awaitable[None]],
    capacity: int,
    clock: Clock | None = None,
    advance: Callable[[float], None] | None = None,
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
        advance: As for :func:`provider_conformance`.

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
        advance=advance,
    )
