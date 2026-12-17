"""In-memory stand-in for the subset of ``kazoo`` that ZooKeeperProvider uses.

``FakeZooKeeper`` is the shared server (the znode tree and the sessions);
each ``FakeKazooClient`` is one client with its own session. Errors are the
real ``kazoo.exceptions`` classes and stats are real ``ZnodeStat`` tuples, so
the provider's error handling is exercised as against a real server.

Helpers that a real client does not have:

- ``expire_session()``: the server expires this client's session (its
  ephemeral znodes go away), listeners see ``LOST``, then the client
  reconnects with a new session and listeners see ``CONNECTED``.
- ``suspend()`` / ``resume()``: the connection drops (listeners see
  ``SUSPENDED``; every request raises ``ConnectionLoss``) and comes back
  within the same session.
"""

from __future__ import annotations

import itertools
import threading
from collections.abc import Callable
from dataclasses import dataclass

from kazoo.exceptions import (
    BadVersionError,
    ConnectionClosedError,
    ConnectionLoss,
    NodeExistsError,
    NoNodeError,
    NotEmptyError,
)
from kazoo.protocol.states import KazooState, ZnodeStat

__all__ = ["FakeKazooClient", "FakeZooKeeper"]


@dataclass
class _Node:
    data: bytes
    version: int
    owner: int  # ephemeralOwner: session id, 0 for persistent znodes
    czxid: int
    mzxid: int


def _parent(path: str) -> str:
    head = path.rsplit("/", 1)[0]
    return head or "/"


class FakeZooKeeper:
    """The shared znode tree and session registry."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.nodes: dict[str, _Node] = {"/": _Node(b"", 0, 0, 0, 0)}
        # ACL each znode was created with (None: the client default).
        self.acls: dict[str, object] = {}
        self._zxid = itertools.count(1)
        self._session_ids = itertools.count(0x1000)

    def new_session(self) -> int:
        with self.lock:
            return next(self._session_ids)

    def close_session(self, session_id: int) -> None:
        """Delete every ephemeral znode owned by ``session_id``."""
        with self.lock:
            for path in [p for p, n in self.nodes.items() if n.owner == session_id]:
                del self.nodes[path]

    def stat(self, path: str) -> ZnodeStat:
        node = self.nodes[path]
        children = sum(1 for p in self.nodes if p != "/" and _parent(p) == path)
        return ZnodeStat(
            node.czxid,
            node.mzxid,
            0,
            0,
            node.version,
            0,
            0,
            node.owner,
            len(node.data),
            children,
            node.mzxid,
        )

    def next_zxid(self) -> int:
        return next(self._zxid)


class FakeKazooClient:
    """One client session on a ``FakeZooKeeper``; mirrors ``KazooClient``."""

    def __init__(self, server: FakeZooKeeper | None = None, *, timeout: float = 10.0):
        self.server = server if server is not None else FakeZooKeeper()
        self._session_timeout = int(timeout * 1000)  # ms, as in KazooClient
        self._session_id: int | None = None
        self._listeners: list[Callable[[str], object]] = []
        self.state: str = KazooState.LOST
        self._stopped = True

    # -- session ----------------------------------------------------------------

    def start(self) -> None:
        self._stopped = False
        self._session_id = self.server.new_session()
        self._set_state(KazooState.CONNECTED)

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self._session_id is not None:
            self.server.close_session(self._session_id)
        self._session_id = None
        self._set_state(KazooState.LOST)

    def close(self) -> None:
        pass

    @property
    def client_id(self) -> tuple[int, bytes] | None:
        if self.state != KazooState.CONNECTED or self._session_id is None:
            return None
        return (self._session_id, b"\x00" * 16)

    @property
    def connected(self) -> bool:
        return self.state == KazooState.CONNECTED

    def add_listener(self, listener: Callable[[str], object]) -> None:
        self._listeners.append(listener)

    def remove_listener(self, listener: Callable[[str], object]) -> None:
        self._listeners.remove(listener)

    def _set_state(self, state: str) -> None:
        self.state = state
        for listener in list(self._listeners):
            if listener(state) is True:
                self._listeners.remove(listener)

    # -- test helpers -----------------------------------------------------------

    def expire_session(self, *, reconnect: bool = True) -> None:
        """Expire the session server-side; then reconnect with a new one."""
        if self._session_id is not None:
            self.server.close_session(self._session_id)
        self._session_id = None
        self._set_state(KazooState.LOST)
        if reconnect and not self._stopped:
            self._session_id = self.server.new_session()
            self._set_state(KazooState.CONNECTED)

    def suspend(self) -> None:
        """Drop the connection; the session stays alive on the server."""
        self._set_state(KazooState.SUSPENDED)

    def resume(self) -> None:
        """Reconnect within the same session."""
        self._set_state(KazooState.CONNECTED)

    # -- znode API --------------------------------------------------------------

    def _check(self) -> int:
        if self._stopped:
            raise ConnectionClosedError("Connection has been closed")
        if self.state != KazooState.CONNECTED or self._session_id is None:
            raise ConnectionLoss()
        return self._session_id

    def ensure_path(self, path: str, acl: object = None) -> bool:
        self._check()
        with self.server.lock:
            parts = [p for p in path.split("/") if p]
            cur = ""
            for part in parts:
                cur = f"{cur}/{part}"
                if cur not in self.server.nodes:
                    zxid = self.server.next_zxid()
                    self.server.nodes[cur] = _Node(b"", 0, 0, zxid, zxid)
                    self.server.acls[cur] = acl
        return True

    def create(
        self,
        path: str,
        value: bytes = b"",
        acl: object = None,
        ephemeral: bool = False,
        sequence: bool = False,
        makepath: bool = False,
        include_data: bool = False,
    ) -> str | tuple[str, ZnodeStat]:
        session = self._check()
        if sequence:
            raise NotImplementedError("sequential znodes are not faked")
        if not isinstance(value, bytes):
            raise TypeError("value must be a byte string")
        with self.server.lock:
            if path in self.server.nodes:
                raise NodeExistsError()
            parent = _parent(path)
            if parent not in self.server.nodes:
                if not makepath:
                    raise NoNodeError()
                self.ensure_path(parent, acl)
            zxid = self.server.next_zxid()
            self.server.nodes[path] = _Node(
                value, 0, session if ephemeral else 0, zxid, zxid
            )
            self.server.acls[path] = acl
            if include_data:
                return path, self.server.stat(path)
            return path

    def exists(self, path: str) -> ZnodeStat | None:
        self._check()
        with self.server.lock:
            if path not in self.server.nodes:
                return None
            return self.server.stat(path)

    def get(self, path: str) -> tuple[bytes, ZnodeStat]:
        self._check()
        with self.server.lock:
            if path not in self.server.nodes:
                raise NoNodeError()
            return self.server.nodes[path].data, self.server.stat(path)

    def get_children(self, path: str) -> list[str]:
        self._check()
        with self.server.lock:
            if path not in self.server.nodes:
                raise NoNodeError()
            prefix = path.rstrip("/") + "/"
            return sorted(
                p[len(prefix) :]
                for p in self.server.nodes
                if p != "/" and _parent(p) == path
            )

    def set(self, path: str, value: bytes, version: int = -1) -> ZnodeStat:
        self._check()
        if not isinstance(value, bytes):
            raise TypeError("value must be a byte string")
        with self.server.lock:
            node = self.server.nodes.get(path)
            if node is None:
                raise NoNodeError()
            if version != -1 and version != node.version:
                raise BadVersionError()
            node.data = value
            node.version += 1
            node.mzxid = self.server.next_zxid()
            return self.server.stat(path)

    def delete(self, path: str, version: int = -1, recursive: bool = False) -> bool:
        self._check()
        with self.server.lock:
            node = self.server.nodes.get(path)
            if node is None:
                raise NoNodeError()
            if version != -1 and version != node.version:
                raise BadVersionError()
            if any(p != "/" and _parent(p) == path for p in self.server.nodes):
                raise NotEmptyError()
            del self.server.nodes[path]
            return True
