"""Worker-ID leases as ZooKeeper ephemeral znodes (extra ``[zookeeper]``).

The ZooKeeper **session is the lease**. A slot is held by the ephemeral znode
``{root}/{namespace}/workers/{slot}``; ZooKeeper deletes it when the session
that created it ends (closed, or expired because the server heard nothing
from the client for the session timeout). Ephemeral *sequential* znodes are
not used: their numbers grow without bound and cannot map to a fixed slot
range.

The largest timestamp ever issued under a slot lives in the persistent znode
``{root}/{namespace}/last_ts/{slot}`` (ASCII integer). It is only ever raised:
each write is a versioned ``set`` (compare-and-set) that retries on
``BadVersionError`` and never lowers the stored value.

Deadlines: ``ttl_s`` is the client's session timeout and ``expires_at`` is
``clock.monotonic()`` read before the request plus ``ttl_s``. A request that
succeeds after that reading proves the server heard from the session no
earlier than the reading, so the server cannot expire the session (and free
the slot) before the local deadline. kazoo does not expose the *negotiated*
timeout, so the timeout the client asked for is used. The server clamps it to
``minSessionTimeout``..``maxSessionTimeout`` (by default
``2 * tickTime``..``20 * tickTime``, 4 s..40 s); a client timeout above 40 s
gets an :class:`~snowflakekit.errors.InsecureWorkerIdWarning`, because the
real session may be shorter than the local deadline.

The time deadline is therefore not the only fence. The provider defines
:meth:`ZooKeeperProvider.lease_fenced`, which
:class:`~snowflakekit.runtime.lease.LeaseManager` checks on every ID without
I/O: a lease is fenced as soon as the connection is ``SUSPENDED`` or the
session is ``LOST``. kazoo suspends after two thirds of the *negotiated*
timeout without an answer from the server, so IDs stop before the server can
expire the session, whatever timeout it negotiated.

Connection states, seen through a kazoo state listener:

- ``SUSPENDED`` (connection dropped, session may still be alive): leases are
  fenced at once; ``renew`` raises :class:`~snowflakekit.errors.ProviderError`
  without touching the network, so the lease manager keeps the old lease. The
  session survives a reconnect within the timeout; on ``CONNECTED`` the lease
  is usable again (until its deadline) and renew works again.
- ``LOST`` (session expired or client stopped): every lease taken before it
  is gone and stays fenced; ``renew`` raises
  :class:`~snowflakekit.errors.LeaseLostError`, so the lease manager acquires
  a new slot.

A renew also checks that the znode exists, that its ``ephemeralOwner`` is
the session that created it, and that the client still runs that session.
"""

from __future__ import annotations

import contextlib
import dataclasses
import os
import random
import re
import socket
import threading
import uuid
import warnings
from collections.abc import Iterator
from types import ModuleType
from typing import TYPE_CHECKING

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
    from kazoo.client import KazooClient

    from ..core.config import SnowflakeConfig
    from ..runtime.clock import Clock

__all__ = ["ZooKeeperProvider"]

_TARGETS: tuple[SlotTarget, ...] = ("worker", "node", "combined")
_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_ROOT_RE = re.compile(r"^(/[A-Za-z0-9_.-]+)+$")
# ZooKeeper's default maxSessionTimeout (20 * tickTime of 2 s), in seconds.
_DEFAULT_MAX_SESSION_TIMEOUT_S = 40.0
# Versioned set retries before giving up; each retry means another process
# raised the value in between, so contention ends quickly.
_CAS_ATTEMPTS = 64


@dataclasses.dataclass(frozen=True, slots=True)
class _ZkToken:
    """Provider-private lease token."""

    path: str
    slot: int
    session_id: int
    lost_epoch: int
    owner: str


def _import_kazoo() -> tuple[ModuleType, type[BaseException], object]:
    """Import kazoo lazily; return (exceptions module, timeout error, states)."""
    try:
        from kazoo import exceptions
        from kazoo.handlers.threading import KazooTimeoutError
        from kazoo.protocol.states import KazooState
    except ImportError as exc:
        raise MissingExtraError("zookeeper", "kazoo") from exc
    return exceptions, KazooTimeoutError, KazooState


class ZooKeeperProvider:
    """Leases worker-ID slots as ephemeral znodes; the session is the lease.

    One provider per ``KazooClient`` (one client is one session). The
    provider adds a connection-state listener to ``client``; it never starts
    or stops the client.

    Args:
        client: A started ``KazooClient``.
        root: Root znode path, for example ``"/snowflakekit"``.
        namespace: Separates independent ID spaces under ``root``.
        target: Which IDs the slot maps to.
        clock: Clock for local deadlines (default ``SystemClock()``).

    Raises:
        MissingExtraError: kazoo is not installed.
        ConfigError: ``root``, ``namespace`` or ``target`` is invalid.
    """

    def __init__(
        self,
        client: KazooClient,
        *,
        root: str = "/snowflakekit",
        namespace: str = "default",
        target: SlotTarget = "combined",
        clock: Clock | None = None,
    ) -> None:
        exceptions, timeout_error, states = _import_kazoo()
        if not isinstance(root, str) or not _ROOT_RE.match(root):
            raise ConfigError(
                f"root must be an absolute znode path like '/snowflakekit', "
                f"got {root!r}",
                field="root",
            )
        if not isinstance(namespace, str) or not _NAME_RE.match(namespace):
            raise ConfigError(
                f"namespace must match [A-Za-z0-9_.-]+, got {namespace!r}",
                field="namespace",
            )
        if target not in _TARGETS:
            raise ConfigError(
                f"target must be one of {_TARGETS}, got {target!r}", field="target"
            )
        self.root = root
        self.namespace = namespace
        self.target: SlotTarget = target
        self._client = client
        self._clock: Clock = clock or SystemClock()
        self._kz = exceptions
        self._kz_errors: tuple[type[BaseException], ...] = (
            exceptions.KazooException,
            timeout_error,
        )
        self._suspended_state = states.SUSPENDED  # type: ignore[attr-defined]
        self._lost_state = states.LOST  # type: ignore[attr-defined]
        self._connected_state = states.CONNECTED  # type: ignore[attr-defined]
        self._workers = f"{root}/{namespace}/workers"
        self._last_ts = f"{root}/{namespace}/last_ts"
        self._owner = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4()}"
        self._lock = threading.Lock()
        self._suspended = False
        self._lost_epoch = 0
        self._paths_ready = False
        timeout_ms = getattr(client, "_session_timeout", None)
        if (
            isinstance(timeout_ms, int | float)
            and timeout_ms / 1000.0 > _DEFAULT_MAX_SESSION_TIMEOUT_S
        ):
            warnings.warn(
                f"ZooKeeper session timeout {timeout_ms / 1000.0:g} s is above the "
                f"server's default maxSessionTimeout "
                f"({_DEFAULT_MAX_SESSION_TIMEOUT_S:g} s); the server may negotiate "
                "a shorter session than the local lease deadline. IDs still stop "
                "when the connection is suspended, but keep the timeout <= 40 s "
                "or raise maxSessionTimeout on the server",
                InsecureWorkerIdWarning,
                stacklevel=2,
            )
        client.add_listener(self._on_state)

    # -- connection state -----------------------------------------------------

    def _on_state(self, state: object) -> None:
        # Runs on kazoo's event thread: only flip flags, never block.
        with self._lock:
            if state == self._suspended_state:
                self._suspended = True
            elif state == self._lost_state:
                self._suspended = False
                self._lost_epoch += 1
            elif state == self._connected_state:
                self._suspended = False

    def lease_fenced(self, lease: Lease) -> bool:
        """Return True if ``lease`` must not be used now; no I/O, no blocking.

        Called by :class:`~snowflakekit.runtime.lease.LeaseManager` on every
        ID. A lease is fenced while the connection is suspended and forever
        once its session was lost.

        Args:
            lease: A lease from this provider.

        Returns:
            True while suspended or after the lease's session was lost.
        """
        token = lease.token
        if not isinstance(token, _ZkToken):
            return True
        # Lock-free reads of two plain attributes (each read is atomic): this
        # runs under the generator lock on every ID.
        return self._suspended or self._lost_epoch != token.lost_epoch

    def _state(self) -> tuple[bool, int]:
        with self._lock:
            return self._suspended, self._lost_epoch

    # -- protocol -------------------------------------------------------------

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Create the ephemeral znode of a free slot, from a random start.

        Args:
            config: Gives the slot capacity for ``target``.

        Returns:
            A lease that expires one session timeout after the request.

        Raises:
            NoWorkerIdAvailableError: Every slot's znode exists.
            ProviderError: ZooKeeper failed or the client is not connected.
        """
        capacity = slot_capacity(config, self.target)
        ttl = self._ttl()
        before = self._clock.monotonic()
        with self._errors("acquire"):
            suspended, epoch = self._state()
            if suspended:
                raise ProviderError("ZooKeeper connection is suspended")
            self._require_session()
            self._ensure_paths()
            taken = self._taken_slots()
            if len(taken) >= capacity:
                raise NoWorkerIdAvailableError(self._full_message(capacity))
            start = random.randrange(capacity)
            for i in range(capacity):
                slot = (start + i) % capacity
                if slot in taken:
                    continue
                path = f"{self._workers}/{slot}"
                try:
                    _, stat = self._client.create(
                        path,
                        self._owner.encode(),
                        ephemeral=True,
                        include_data=True,
                    )
                except self._kz.NodeExistsError:
                    continue
                token = _ZkToken(
                    path=path,
                    slot=slot,
                    session_id=int(stat.ephemeralOwner),
                    lost_epoch=epoch,
                    owner=self._owner,
                )
                try:
                    last = self._read_last(slot)
                except BaseException:
                    with contextlib.suppress(*self._kz_errors):
                        self._delete_owned(token)
                    raise
                node_id, worker_id = split_slot(slot, config, self.target)
                return Lease(
                    node_id=node_id,
                    worker_id=worker_id,
                    expires_at=before + ttl,
                    ttl_s=ttl,
                    last_timestamp_ms=last,
                    token=token,
                )
        raise NoWorkerIdAvailableError(self._full_message(capacity))

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Check the session still owns the slot and store the last timestamp.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Returns:
            The lease with a new deadline, one session timeout from now.

        Raises:
            LeaseLostError: The session ended, or the znode is gone or owned
                by another session.
            ProviderError: The connection is suspended or ZooKeeper failed.
        """
        token = self._token(lease)
        ttl = self._ttl()
        before = self._clock.monotonic()
        with self._errors("renew", lost_on_expiry=True):
            suspended, epoch = self._state()
            if epoch != token.lost_epoch:
                raise LeaseLostError("the ZooKeeper session was lost")
            if suspended:
                raise ProviderError("ZooKeeper connection is suspended")
            if self._require_session() != token.session_id:
                raise LeaseLostError("the ZooKeeper session changed")
            stat = self._client.exists(token.path)
            if stat is None or int(stat.ephemeralOwner) != token.session_id:
                raise LeaseLostError(
                    f"znode {token.path} is gone or owned by another session"
                )
            self._store_last(token.slot, int(last_timestamp_ms))
        return dataclasses.replace(lease, expires_at=before + ttl, ttl_s=ttl)

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Store ``max(stored, last)``, then delete the znode if still owned.

        The timestamp is written first, so a process that takes the slot
        after the delete always reads it. Idempotent: releasing a lost or
        already released lease only raises the stored timestamp.

        Args:
            lease: A lease from this provider.
            last_timestamp_ms: Largest Unix ms issued under the lease.

        Raises:
            ProviderError: The connection is suspended or ZooKeeper failed.
        """
        token = self._token(lease)
        with self._errors("release"):
            suspended, epoch = self._state()
            if suspended:
                raise ProviderError("ZooKeeper connection is suspended")
            self._store_last(token.slot, int(last_timestamp_ms))
            if epoch == token.lost_epoch:
                self._delete_owned(token)

    # -- internals ------------------------------------------------------------

    @contextlib.contextmanager
    def _errors(self, op: str, *, lost_on_expiry: bool = False) -> Iterator[None]:
        try:
            yield
        except self._kz.SessionExpiredError as exc:
            # Includes ConnectionClosedError (client stopped).
            if lost_on_expiry:
                raise LeaseLostError(
                    f"ZooKeeper {op} failed: the session expired"
                ) from exc
            raise ProviderError(f"ZooKeeper {op} failed: {exc!r}") from exc
        except self._kz_errors as exc:
            raise ProviderError(f"ZooKeeper {op} failed: {exc!r}") from exc

    def _ttl(self) -> float:
        timeout_ms = getattr(self._client, "_session_timeout", None)
        if not isinstance(timeout_ms, int | float) or not timeout_ms > 0:
            raise ProviderError(
                f"cannot read the client's session timeout (got {timeout_ms!r})"
            )
        return float(timeout_ms) / 1000.0

    def _require_session(self) -> int:
        client_id = self._client.client_id
        if client_id is None:
            raise ProviderError("the ZooKeeper client is not connected")
        return int(client_id[0])

    def _ensure_paths(self) -> None:
        if self._paths_ready:
            return
        self._client.ensure_path(self._workers)
        self._client.ensure_path(self._last_ts)
        self._paths_ready = True

    def _taken_slots(self) -> set[int]:
        taken: set[int] = set()
        for name in self._client.get_children(self._workers):
            with contextlib.suppress(ValueError):
                taken.add(int(name))
        return taken

    def _full_message(self, capacity: int) -> str:
        return (
            f"all {capacity} worker-ID slots under {self._workers} are taken "
            f"(target={self.target!r})"
        )

    def _read_last(self, slot: int) -> int | None:
        try:
            data, _ = self._client.get(f"{self._last_ts}/{slot}")
        except self._kz.NoNodeError:
            return None
        return _parse_ts(data)

    def _store_last(self, slot: int, ts: int) -> None:
        path = f"{self._last_ts}/{slot}"
        value = str(ts).encode()
        for _ in range(_CAS_ATTEMPTS):
            try:
                data, stat = self._client.get(path)
            except self._kz.NoNodeError:
                try:
                    self._client.create(path, value, makepath=True)
                except self._kz.NodeExistsError:
                    continue
                return
            stored = _parse_ts(data)
            if stored is not None and stored >= ts:
                return
            try:
                self._client.set(path, value, version=stat.version)
            except (self._kz.BadVersionError, self._kz.NoNodeError):
                continue
            return
        raise ProviderError(
            f"could not store last_ts at {path}: too many concurrent updates"
        )

    def _delete_owned(self, token: _ZkToken) -> None:
        client_id = self._client.client_id
        if client_id is None or int(client_id[0]) != token.session_id:
            return  # our session is gone, and its ephemeral znode with it
        stat = self._client.exists(token.path)
        if stat is None or int(stat.ephemeralOwner) != token.session_id:
            return
        with contextlib.suppress(self._kz.NoNodeError, self._kz.BadVersionError):
            self._client.delete(token.path, version=stat.version)

    @staticmethod
    def _token(lease: Lease) -> _ZkToken:
        token = lease.token
        if not isinstance(token, _ZkToken):
            raise TypeError(
                f"lease was not issued by a ZooKeeperProvider (token={token!r})"
            )
        return token


def _parse_ts(data: bytes | None) -> int | None:
    if not data:
        return None
    try:
        return int(data.decode("ascii"))
    except (UnicodeDecodeError, ValueError):
        return None
