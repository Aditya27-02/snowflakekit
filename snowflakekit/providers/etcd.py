"""Worker-ID leases as etcd keys bound to an etcd lease (extra ``[etcd]``).

Keys (``<p>`` is ``{prefix}/{namespace}``):

- ``<p>/workers/<slot>``: the owner token, attached to an etcd lease. etcd
  deletes it when the lease expires or is revoked, which frees the slot.
- ``<p>/last_ts/<slot>``: the largest Unix ms ever issued under the slot, as
  ASCII digits. It has no lease, so it survives its holders.

**The etcd lease decides expiry.** The local :attr:`Lease.expires_at` is
``clock.monotonic()`` read before the lease grant (or keep-alive) plus
``ttl_s``. The etcd lease is granted ``ceil(ttl_s)`` seconds, so the local
deadline is never later than the server's.

Claiming a slot (:meth:`EtcdProvider.acquire`) is one etcd transaction per
candidate slot: compare ``create_revision == 0`` on the worker key, and on
success put the owner token under the lease and read ``last_ts`` in the same
transaction. etcd transactions are serialisable, so two acquirers can never
both win a slot. One range read of the worker keys first finds the held
slots; the free ones are then walked lazily from a random start (so
concurrent acquirers rarely collide), with a bounded number of claim
attempts per read, so a huge slot space costs no memory.

``last_ts`` is updated with compare-and-swap on its ``mod_revision`` (retried
on contention), so it only grows. On renew the same transaction also compares
the worker key's value with the owner token, so a holder that lost the slot
cannot write.

Only the client's ``lease()`` and ``transaction()`` methods and the lease's
``id``, ``refresh()`` and ``revoke()`` are used.
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import math
import os
import random
import socket
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, TypeVar, cast

from ..errors import (
    ConfigError,
    LeaseLostError,
    MissingExtraError,
    NoWorkerIdAvailableError,
    ProviderError,
    SnowflakeError,
)
from ..runtime.clock import SystemClock
from .base import Lease, SlotTarget, slot_capacity, split_slot

if TYPE_CHECKING:
    from etcd3gw.client import Etcd3Client
    from etcd3gw.lease import Lease as EtcdLease

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock

__all__ = ["EtcdProvider"]

_T = TypeVar("_T")
_TARGETS = ("worker", "node", "combined")
# Read-and-claim rounds before giving up under heavy contention.
_ACQUIRE_ROUNDS = 8
# Claim transactions per round before the held slots are read again.
_CLAIMS_PER_ROUND = 64
# Compare-and-swap attempts for one last_ts update.
_CAS_ATTEMPTS = 16

_Json = Mapping[str, object]


@dataclasses.dataclass(slots=True, eq=False)
class _EtcdToken:
    """Provider-private part of a lease."""

    lease: EtcdLease
    namespace: str
    slot: int
    owner: str = dataclasses.field(repr=False)
    worker_key: bytes
    last_ts_key: bytes
    released: bool = False


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _unb64(data: object) -> bytes:
    return base64.b64decode(cast("str", data))


def _default_owner() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4()}"


def _put(key: bytes, value: bytes, lease_id: int | None = None) -> dict[str, object]:
    put: dict[str, object] = {"key": _b64(key), "value": _b64(value)}
    if lease_id is not None:
        put["lease"] = lease_id
    return {"request_put": put}


def _range(key: bytes, range_end: bytes | None = None) -> dict[str, object]:
    req: dict[str, object] = {"key": _b64(key)}
    if range_end is not None:
        req["range_end"] = _b64(range_end)
        req["keys_only"] = True
    return {"request_range": req}


def _kvs(response: object) -> list[_Json]:
    """Return the ``kvs`` of a txn ``response_range`` (absent when empty)."""
    rng = cast("_Json", response).get("response_range") or {}
    return list(cast("Sequence[_Json]", cast("_Json", rng).get("kvs") or []))


def _responses(result: _Json) -> list[object]:
    return list(cast("Sequence[object]", result.get("responses") or []))


def _succeeded(result: _Json) -> bool:
    # proto3 JSON omits false, so a failed txn has no "succeeded" field.
    return bool(result.get("succeeded", False))


def _parse_ts(kvs: list[_Json], key: bytes) -> tuple[int | None, int]:
    """Return ``(stored last_ts or None, mod_revision or 0)``."""
    if not kvs:
        return None, 0
    kv = kvs[0]
    raw = _unb64(kv.get("value", ""))
    try:
        value = int(raw.decode("ascii"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ProviderError(
            f"etcd: key {key.decode()!r} holds {raw!r}, not an integer timestamp"
        ) from exc
    return value, int(cast("str", kv.get("mod_revision", 0)))


def _import_etcd3gw() -> type[Exception]:
    """Import etcd3gw lazily; return its base exception class."""
    try:
        from etcd3gw.exceptions import Etcd3Exception
    except ImportError as exc:
        raise MissingExtraError("etcd", "etcd3gw") from exc
    return Etcd3Exception


def _is_lease_not_found(exc: BaseException) -> bool:
    detail = getattr(exc, "detail_text", None)
    return isinstance(detail, str) and "lease not found" in detail


class EtcdProvider:
    """Leases worker-ID slots as etcd keys attached to an etcd lease.

    Safe under concurrent acquirers in many processes: a slot is claimed by
    an etcd transaction that creates the worker key only if it does not
    exist. The etcd lease (``ceil(ttl_s)`` seconds) deletes the key when its
    holder stops renewing.

    Each :meth:`acquire` grants a new etcd lease; the returned lease's token
    keeps it. One provider may be shared by threads that the client allows.

    Args:
        client: An ``etcd3gw`` client.
        prefix: Key prefix.
        namespace: Separates independent ID spaces (no ``/``).
        ttl_s: Lease length in seconds.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines.
        owner: Owner token stored as the worker key's value; unique per
            holder. Defaults to ``"<hostname>:<pid>:<uuid4>"`` per acquire,
            which exposes the host name and process ID to anyone who can read
            the key.

    Raises:
        MissingExtraError: etcd3gw is not installed.
        ConfigError: Invalid ``prefix``, ``namespace``, ``ttl_s``, ``target``
            or ``owner``.
    """

    def __init__(
        self,
        client: Etcd3Client,
        *,
        prefix: str = "/snowflakekit",
        namespace: str = "default",
        ttl_s: float = 30,
        target: SlotTarget = "combined",
        clock: Clock | None = None,
        owner: str | None = None,
    ) -> None:
        self._etcd_error = _import_etcd3gw()
        if owner is not None and (not isinstance(owner, str) or not owner):
            raise ConfigError("owner must be a non-empty str", field="owner")
        self.owner = owner
        if isinstance(ttl_s, bool) or not (
            isinstance(ttl_s, int | float) and math.isfinite(ttl_s) and ttl_s > 0
        ):
            raise ConfigError(f"ttl_s must be > 0, got {ttl_s!r}", field="ttl_s")
        if target not in _TARGETS:
            raise ConfigError(
                f"target must be one of {_TARGETS}, got {target!r}", field="target"
            )
        if not isinstance(namespace, str) or not namespace or "/" in namespace:
            raise ConfigError(
                f"namespace must be a non-empty str without '/', got {namespace!r}",
                field="namespace",
            )
        if not isinstance(prefix, str):
            raise ConfigError("prefix must be a str", field="prefix")
        self._client = client
        self.prefix = prefix.rstrip("/")
        self.namespace = namespace
        self.ttl_s = float(ttl_s)
        self.target: SlotTarget = target
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._grant_ttl = max(1, math.ceil(self.ttl_s))
        base = f"{self.prefix}/{namespace}"
        self._workers = f"{base}/workers/".encode()
        self._last_ts = f"{base}/last_ts/".encode()

    def __repr__(self) -> str:
        return (
            f"EtcdProvider(prefix={self.prefix!r}, namespace={self.namespace!r}, "
            f"ttl_s={self.ttl_s}, target={self.target!r})"
        )

    # -- public API -----------------------------------------------------------

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Claim a free slot under a new etcd lease.

        Args:
            config: The generator's config; it sets the number of slots.

        Returns:
            A lease whose ``last_timestamp_ms`` is the largest timestamp ever
            stored for the slot (None if never used).

        Raises:
            NoWorkerIdAvailableError: Every slot is held.
            ProviderError: etcd failed.
        """
        capacity = slot_capacity(config, self.target)
        owner = (self.owner if self.owner is not None else _default_owner()).encode()
        before = self._clock.monotonic()
        etcd_lease = self._call(lambda: self._client.lease(self._grant_ttl))
        try:
            for _ in range(_ACQUIRE_ROUNDS):
                used = self._used_slots(capacity)
                if len(used) >= capacity:
                    break
                for slot in self._candidates(capacity, used):
                    won, last_ts = self._claim(slot, owner, etcd_lease.id)
                    if won:
                        node_id, worker_id = split_slot(slot, config, self.target)
                        return Lease(
                            node_id=node_id,
                            worker_id=worker_id,
                            expires_at=before + self.ttl_s,
                            ttl_s=self.ttl_s,
                            last_timestamp_ms=last_ts,
                            token=_EtcdToken(
                                lease=etcd_lease,
                                namespace=self.namespace,
                                slot=slot,
                                owner=owner.decode(),
                                worker_key=self._workers + str(slot).encode(),
                                last_ts_key=self._last_ts + str(slot).encode(),
                            ),
                        )
        except BaseException:
            self._revoke_quietly(etcd_lease)
            raise
        self._revoke_quietly(etcd_lease)
        raise NoWorkerIdAvailableError(
            f"all {capacity} slots of namespace {self.namespace!r} under "
            f"{self.prefix!r} are held"
        )

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Refresh the etcd lease and store ``max(stored, last)``.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Returns:
            The lease with a new ``expires_at``.

        Raises:
            LeaseLostError: The etcd lease expired, or the worker key is gone
                or holds another owner.
            ProviderError: etcd failed.
        """
        token = self._token(lease)
        if token.released:
            raise LeaseLostError(f"slot {token.slot} was released")
        before = self._clock.monotonic()
        ttl = self._call(token.lease.refresh)
        if ttl <= 0:
            raise LeaseLostError(
                f"etcd lease {token.lease.id} of slot {token.slot} "
                f"(namespace {self.namespace!r}) expired"
            )
        self._store_max(token, int(last_timestamp_ms), check_owner=True)
        ttl_s = min(self.ttl_s, float(ttl))
        return dataclasses.replace(lease, expires_at=before + ttl_s, ttl_s=ttl_s)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Store ``max(stored, last)`` and revoke the etcd lease.

        Revoking deletes only keys attached to this lease, so releasing a
        lost lease never frees the new owner's slot. Idempotent.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Raises:
            ProviderError: etcd failed.
        """
        token = self._token(lease)
        if token.released:
            return
        self._store_max(token, int(last_timestamp_ms), check_owner=False)
        try:
            token.lease.revoke()
        except Exception as exc:
            if not _is_lease_not_found(exc):
                raise ProviderError(f"etcd: revoke failed: {exc!r}") from exc
        token.released = True

    # -- internals ------------------------------------------------------------

    @staticmethod
    def _token(lease: Lease) -> _EtcdToken:
        token = lease.token
        if not isinstance(token, _EtcdToken):
            raise TypeError(
                "lease was not issued by an EtcdProvider "
                f"(token type {type(token).__name__})"
            )
        return token

    @staticmethod
    def _candidates(capacity: int, used: set[int]) -> Iterator[int]:
        """Yield up to ``_CLAIMS_PER_ROUND`` free slots from a random start.

        Lazy: it skips at most ``len(used)`` held slots, so a huge
        ``capacity`` costs neither time nor memory.
        """
        start = random.randrange(capacity)
        yielded = 0
        for i in range(capacity):
            slot = (start + i) % capacity
            if slot in used:
                continue
            yield slot
            yielded += 1
            if yielded >= _CLAIMS_PER_ROUND:
                return

    def _call(self, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except SnowflakeError:
            raise
        except self._etcd_error as exc:
            detail = getattr(exc, "detail_text", None) or ""
            raise ProviderError(f"etcd: {exc!r} {detail}".rstrip()) from exc
        except Exception as exc:
            raise ProviderError(f"etcd: {exc!r}") from exc

    def _txn(
        self,
        compare: list[dict[str, object]],
        success: list[dict[str, object]],
        failure: list[dict[str, object]] | None = None,
    ) -> _Json:
        txn = {"compare": compare, "success": success, "failure": failure or []}
        return cast("_Json", self._call(lambda: self._client.transaction(txn)))

    def _used_slots(self, capacity: int) -> set[int]:
        end = self._workers[:-1] + bytes([self._workers[-1] + 1])
        result = self._txn([], [_range(self._workers, end)])
        used: set[int] = set()
        for kv in _kvs(_responses(result)[0]):
            suffix = _unb64(kv.get("key", ""))[len(self._workers) :]
            if suffix.isdigit() and int(suffix) < capacity:
                used.add(int(suffix))
        return used

    def _claim(self, slot: int, owner: bytes, lease_id: int) -> tuple[bool, int | None]:
        wkey = self._workers + str(slot).encode()
        tkey = self._last_ts + str(slot).encode()
        compare: dict[str, object] = {
            "key": _b64(wkey),
            "result": "EQUAL",
            "target": "CREATE",
            "create_revision": 0,
        }
        result = self._txn([compare], [_put(wkey, owner, lease_id), _range(tkey)])
        if not _succeeded(result):
            return False, None
        last_ts, _ = _parse_ts(_kvs(_responses(result)[1]), tkey)
        return True, last_ts

    def _store_max(self, token: _EtcdToken, ts: int, *, check_owner: bool) -> None:
        """Raise ``last_ts`` to ``ts`` by compare-and-swap; never lower it."""
        reads = [_range(token.last_ts_key), _range(token.worker_key)]
        result = self._txn([], reads)
        owner = token.owner.encode()
        for _ in range(_CAS_ATTEMPTS):
            responses = _responses(result)
            if check_owner:
                held = _kvs(responses[1])
                if not held or _unb64(held[0].get("value", "")) != owner:
                    raise LeaseLostError(
                        f"slot {token.slot} of namespace {token.namespace!r} is "
                        "no longer owned by this lease"
                    )
            stored, revision = _parse_ts(_kvs(responses[0]), token.last_ts_key)
            if stored is not None and stored >= ts:
                return
            compare: list[dict[str, object]] = [
                {
                    "key": _b64(token.last_ts_key),
                    "result": "EQUAL",
                    "target": "MOD",
                    "mod_revision": revision,
                }
            ]
            if check_owner:
                compare.append(
                    {
                        "key": _b64(token.worker_key),
                        "result": "EQUAL",
                        "target": "VALUE",
                        "value": _b64(owner),
                    }
                )
            put = _put(token.last_ts_key, str(ts).encode())
            result = self._txn(compare, [put], reads)
            if _succeeded(result):
                return
        raise ProviderError(
            f"etcd: could not update {token.last_ts_key.decode()!r} after "
            f"{_CAS_ATTEMPTS} attempts (contention)"
        )

    @staticmethod
    def _revoke_quietly(etcd_lease: EtcdLease) -> None:
        with contextlib.suppress(Exception):
            etcd_lease.revoke()
