"""In-memory stand-in for the subset of ``etcd3gw`` that EtcdProvider uses.

``FakeEtcd3Client`` mimics the etcd v3 JSON gateway: ``lease(ttl)`` grants a
lease and ``transaction(txn)`` evaluates compares (``CREATE``, ``MOD``,
``VERSION``, ``VALUE``, ``LEASE``; ``EQUAL`` only) and runs ``request_put`` /
``request_range`` ops. Responses use the gateway's JSON shape: base64 keys
and values, int64 fields as strings, proto3 defaults (``succeeded: false``,
empty ``kvs``, zero ``lease``) omitted.

Lease expiry is driven by the injected clock's ``monotonic()``: a lease
granted or refreshed at ``t`` expires at ``t + ttl``, and its keys are
deleted. Errors are the real ``etcd3gw.exceptions``.

Test helpers: :meth:`FakeEtcd3Client.expire_lease`, :meth:`value`,
:attr:`FakeEtcd3Client.fail_with` (raise on every call while set).
"""

from __future__ import annotations

import base64
import threading
from dataclasses import dataclass, field
from typing import Any

from etcd3gw.exceptions import ConnectionFailedError, Etcd3Exception

from snowflakekit.runtime.clock import Clock

__all__ = ["FakeEtcd3Client", "FakeEtcdLease"]

_LEASE_NOT_FOUND = '{"error":"etcdserver: requested lease not found","code":5}'


def _dec(data: str) -> bytes:
    return base64.b64decode(data)


def _enc(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


@dataclass
class _KV:
    value: bytes
    create_revision: int
    mod_revision: int
    version: int
    lease: int


@dataclass
class _LeaseState:
    ttl: int
    deadline: float
    keys: set[bytes] = field(default_factory=set)


class FakeEtcdLease:
    """Mimics ``etcd3gw.lease.Lease``."""

    def __init__(self, id: int, client: FakeEtcd3Client) -> None:
        self.id = id
        self.client = client

    def refresh(self) -> int:
        """Keep the lease alive; -1 if it is gone (as etcd3gw returns)."""
        return self.client._refresh(self.id)

    def revoke(self) -> bool:
        """Revoke the lease and delete its keys."""
        self.client._revoke(self.id)
        return True

    def ttl(self) -> int:
        """Remaining TTL in whole seconds, -1 if gone."""
        return self.client._ttl(self.id)


class FakeEtcd3Client:
    """Thread-safe in-memory etcd with leases and transactions.

    Several clients may share one store by passing ``share=`` another client.
    """

    def __init__(self, clock: Clock, *, share: FakeEtcd3Client | None = None) -> None:
        self._clock = clock
        if share is not None:
            self._store = share._store
        else:
            self._store = _Store()
        self.fail_with: BaseException | None = None
        self.calls: list[str] = []

    # -- etcd3gw API -----------------------------------------------------------

    def lease(self, ttl: int = 30) -> FakeEtcdLease:
        """Grant a lease of ``ttl`` seconds."""
        self._enter("lease")
        s = self._store
        with s.lock:
            s.next_lease += 1
            lease_id = s.next_lease
            s.leases[lease_id] = _LeaseState(ttl, self._clock.monotonic() + ttl)
        return FakeEtcdLease(lease_id, self)

    def transaction(self, txn: dict[str, Any]) -> dict[str, Any]:
        """Evaluate ``txn`` atomically, like ``POST /v3/kv/txn``."""
        self._enter("transaction")
        s = self._store
        with s.lock:
            self._purge()
            ok = all(self._compare(c) for c in txn.get("compare", []))
            ops = txn.get("success" if ok else "failure", [])
            for op in ops:  # validate first: a txn is all or nothing
                put = op.get("request_put")
                if put and put.get("lease") and int(put["lease"]) not in s.leases:
                    raise Etcd3Exception(_LEASE_NOT_FOUND, "Not Found")
            responses = [self._op(op) for op in ops]
            s.revision += 1 if any("request_put" in op for op in ops) else 0
            result: dict[str, Any] = {
                "header": {"revision": str(s.revision)},
                "responses": responses,
            }
            if ok:
                result["succeeded"] = True
            return result

    # -- test helpers ----------------------------------------------------------

    def expire_lease(self, lease_id: int) -> None:
        """Expire a lease now, as if its TTL ran out."""
        with self._store.lock:
            self._drop_lease(lease_id)

    def value(self, key: str) -> bytes | None:
        """Return the stored value of ``key`` (after expiry), or None."""
        with self._store.lock:
            self._purge()
            kv = self._store.kvs.get(key.encode())
            return None if kv is None else kv.value

    def keys(self) -> list[str]:
        """Every live key, sorted."""
        with self._store.lock:
            self._purge()
            return sorted(k.decode() for k in self._store.kvs)

    def lease_ids(self) -> list[int]:
        """Every live lease id."""
        with self._store.lock:
            self._purge()
            return sorted(self._store.leases)

    # -- internals -------------------------------------------------------------

    def _enter(self, name: str) -> None:
        self.calls.append(name)
        if self.fail_with is not None:
            raise self.fail_with

    def _refresh(self, lease_id: int) -> int:
        self._enter("refresh")
        s = self._store
        with s.lock:
            self._purge()
            state = s.leases.get(lease_id)
            if state is None:
                return -1
            state.deadline = self._clock.monotonic() + state.ttl
            return state.ttl

    def _revoke(self, lease_id: int) -> None:
        self._enter("revoke")
        with self._store.lock:
            self._purge()
            if lease_id not in self._store.leases:
                raise Etcd3Exception(_LEASE_NOT_FOUND, "Not Found")
            self._drop_lease(lease_id)

    def _ttl(self, lease_id: int) -> int:
        with self._store.lock:
            self._purge()
            state = self._store.leases.get(lease_id)
            if state is None:
                return -1
            return max(0, int(state.deadline - self._clock.monotonic()))

    def _purge(self) -> None:
        now = self._clock.monotonic()
        for lease_id, state in list(self._store.leases.items()):
            if state.deadline <= now:
                self._drop_lease(lease_id)

    def _drop_lease(self, lease_id: int) -> None:
        s = self._store
        state = s.leases.pop(lease_id, None)
        if state is None:
            return
        for key in state.keys:
            kv = s.kvs.get(key)
            if kv is not None and kv.lease == lease_id:
                del s.kvs[key]
        s.revision += 1

    def _compare(self, cmp: dict[str, Any]) -> bool:
        if cmp.get("result", "EQUAL") != "EQUAL":
            raise NotImplementedError(f"fake etcd: compare result {cmp['result']}")
        kv = self._store.kvs.get(_dec(cmp["key"]))
        target = cmp["target"]
        if target == "CREATE":
            return (kv.create_revision if kv else 0) == int(cmp["create_revision"])
        if target == "MOD":
            return (kv.mod_revision if kv else 0) == int(cmp["mod_revision"])
        if target == "VERSION":
            return (kv.version if kv else 0) == int(cmp["version"])
        if target == "LEASE":
            return (kv.lease if kv else 0) == int(cmp["lease"])
        if target == "VALUE":
            return kv is not None and kv.value == _dec(cmp["value"])
        raise NotImplementedError(f"fake etcd: compare target {target}")

    def _op(self, op: dict[str, Any]) -> dict[str, Any]:
        s = self._store
        if "request_put" in op:
            req = op["request_put"]
            key, value = _dec(req["key"]), _dec(req["value"])
            lease_id = int(req.get("lease", 0))
            rev = s.revision + 1
            old = s.kvs.get(key)
            if old is not None and old.lease and old.lease in s.leases:
                s.leases[old.lease].keys.discard(key)
            s.kvs[key] = _KV(
                value=value,
                create_revision=old.create_revision if old else rev,
                mod_revision=rev,
                version=(old.version + 1) if old else 1,
                lease=lease_id,
            )
            if lease_id:
                s.leases[lease_id].keys.add(key)
            return {"response_put": {"header": {"revision": str(rev)}}}
        if "request_range" in op:
            req = op["request_range"]
            key = _dec(req["key"])
            end = _dec(req["range_end"]) if "range_end" in req else None
            keys_only = bool(req.get("keys_only", False))
            if end is None:
                found = [key] if key in s.kvs else []
            else:
                found = sorted(k for k in s.kvs if key <= k < end)
            kvs = [self._kv_json(k, keys_only) for k in found]
            rng: dict[str, Any] = {"header": {"revision": str(s.revision)}}
            if kvs:
                rng["kvs"] = kvs
                rng["count"] = str(len(kvs))
            return {"response_range": rng}
        raise NotImplementedError(f"fake etcd: op {sorted(op)}")

    def _kv_json(self, key: bytes, keys_only: bool) -> dict[str, Any]:
        kv = self._store.kvs[key]
        out: dict[str, Any] = {
            "key": _enc(key),
            "create_revision": str(kv.create_revision),
            "mod_revision": str(kv.mod_revision),
            "version": str(kv.version),
        }
        if kv.lease:
            out["lease"] = str(kv.lease)
        if not keys_only:
            out["value"] = _enc(kv.value)
        return out


class _Store:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.kvs: dict[bytes, _KV] = {}
        self.leases: dict[int, _LeaseState] = {}
        self.revision = 1
        self.next_lease = 0x1000


def connection_failed() -> ConnectionFailedError:
    """An error like the one etcd3gw raises when etcd is unreachable."""
    return ConnectionFailedError("connection refused")
