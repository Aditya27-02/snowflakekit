"""Per-host worker-ID slots held with ``fcntl.flock``.

Every process on one host that wants a worker ID opens
``<dir>/<namespace>-<n>.lock`` for ``n = 0, 1, ...`` and takes a
non-blocking exclusive ``flock`` on it. The first file it can lock is its
slot. The kernel drops the lock when the process dies, even under SIGKILL,
so leases never expire and need no heartbeat.

The lock file also stores the largest Unix ms timestamp issued under the
slot (as an ASCII integer). ``acquire`` reads it so the next holder never
issues IDs at or below the previous holder's last timestamp; ``renew`` and
``release`` store ``max(stored, given)``.

Uniqueness is per host and per directory: two hosts, or two processes using
different directories or namespaces, can hold the same slot. Combine this
provider with a host-level node ID (for example ``K8sOrdinalProvider`` or
``PrivateIPProvider`` through ``CompositeProvider``) for cluster-wide IDs.

Fork: ``flock`` locks belong to the open file description, which a forked
child shares with its parent. A child must never ``LOCK_UN`` an inherited
descriptor, because that would drop the parent's lock. In a child,
``release`` only closes the descriptor and ``renew`` raises
``LeaseLostError``. A new ``acquire`` in the child opens fresh descriptors
and gets a different slot from the parent.
"""

from __future__ import annotations

import contextlib
import errno
import os
import re
import stat
import sys
import tempfile
import threading
from pathlib import Path
from typing import TYPE_CHECKING

from ..errors import LeaseLostError, NoWorkerIdAvailableError, ProviderError
from .base import Lease, slot_capacity, split_slot

if sys.platform != "win32":
    import fcntl

if TYPE_CHECKING:
    from ..core.config import SnowflakeConfig
    from .base import SlotTarget

__all__ = ["SlotProvider"]

_NAMESPACE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$")
_TARGETS = ("worker", "node", "combined")
# Largest timestamp text we read back; far more than any int64 needs.
_MAX_READ = 64
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)


class _SlotToken:
    """Provider-private lease token: the open, locked lock file of one slot.

    Attributes:
        slot: The slot number.
        path: The lock file path.
        fd: The open descriptor, or -1 once closed.
        pid: The process that took the lock.
    """

    __slots__ = ("_lock", "fd", "path", "pid", "slot")

    def __init__(self, slot: int, path: Path, fd: int) -> None:
        self.slot = slot
        self.path = path
        self.fd = fd
        self.pid = os.getpid()
        self._lock = threading.Lock()

    def __repr__(self) -> str:
        return f"<SlotToken slot={self.slot} path={str(self.path)!r} fd={self.fd}>"

    def abandon(self) -> None:
        """Close the descriptor without unlocking or writing.

        This is what process death does: the kernel frees the lock and the
        slot becomes free for the next acquirer. Tests use it to force
        expiry. Later ``renew`` calls raise ``LeaseLostError``; ``release``
        does nothing.
        """
        with self._lock:
            self._close()

    def _close(self) -> None:
        fd, self.fd = self.fd, -1
        if fd >= 0:
            os.close(fd)


class SlotProvider:
    """Claims the first free lock file ``<dir>/<namespace>-<n>.lock`` on this host.

    Leases never expire (``expires_at=None``): the kernel frees the lock when
    the holding process exits or dies. See the module docstring for the fork
    rule and the uniqueness scope.

    Args:
        directory: Lock directory, created with mode 0700 if missing. The
            default is ``$XDG_RUNTIME_DIR/snowflakekit``, else
            ``<tempdir>/snowflakekit-<uid>``; the default directory must be a
            real directory owned by the current user.
        namespace: Lock file name prefix; letters, digits, ``_``, ``.`` and
            ``-``, not starting with ``.`` or ``-``.
        target: Which IDs the slot maps to (see
            :func:`~snowflakekit.providers.base.split_slot`).
        max_slots: Upper bound on slots; defaults to the target's capacity
            under the config. A larger value is capped at that capacity.

    Raises:
        ProviderError: The platform has no POSIX ``fcntl`` (Windows).
        ValueError: ``namespace``, ``target`` or ``max_slots`` is invalid.
    """

    def __init__(
        self,
        directory: str | os.PathLike[str] | None = None,
        *,
        namespace: str = "default",
        target: SlotTarget = "worker",
        max_slots: int | None = None,
    ) -> None:
        if sys.platform == "win32":
            raise ProviderError("SlotProvider needs POSIX fcntl")
        if not isinstance(namespace, str) or not _NAMESPACE_RE.fullmatch(namespace):
            raise ValueError(
                f"invalid namespace {namespace!r}: use 1-100 letters, digits, "
                "'_', '.' or '-', not starting with '.' or '-'"
            )
        if target not in _TARGETS:
            raise ValueError(f"unknown slot target {target!r}")
        if max_slots is not None and (
            isinstance(max_slots, bool)
            or not isinstance(max_slots, int)
            or max_slots < 1
        ):
            raise ValueError(f"max_slots must be a positive int, got {max_slots!r}")
        self._explicit_dir = directory is not None
        self.directory = (
            Path(os.fspath(directory)) if directory is not None else _default_dir()
        )
        self.namespace = namespace
        self.target: SlotTarget = target
        self.max_slots = max_slots

    def __repr__(self) -> str:
        return (
            f"SlotProvider(directory={str(self.directory)!r}, "
            f"namespace={self.namespace!r}, target={self.target!r}, "
            f"max_slots={self.max_slots!r})"
        )

    def slot_path(self, slot: int) -> Path:
        """Return the lock file path of ``slot``."""
        return self.directory / f"{self.namespace}-{slot}.lock"

    def acquire(self, config: SnowflakeConfig) -> Lease:
        """Lock the first free slot and return a non-expiring lease.

        Args:
            config: The generator's config; it sets the slot capacity and the
                fixed half of the ID pair (see ``split_slot``).

        Returns:
            A lease whose token holds the locked descriptor and whose
            ``last_timestamp_ms`` is the value stored in the lock file, or
            None if the slot was never used.

        Raises:
            NoWorkerIdAvailableError: Every slot is locked.
            ProviderError: The directory or a lock file cannot be used.
        """
        capacity = slot_capacity(config, self.target)
        if self.max_slots is not None:
            capacity = min(capacity, self.max_slots)
        self._ensure_dir()
        for slot in range(capacity):
            token = self._try_lock(slot)
            if token is None:
                continue
            try:
                last_ts = _read_ts(token.fd)
            except OSError as exc:
                self._unlock_close(token)
                raise ProviderError(
                    f"cannot read slot file {str(token.path)!r}: {exc}"
                ) from exc
            node_id, worker_id = split_slot(slot, config, self.target)
            return Lease(
                node_id=node_id,
                worker_id=worker_id,
                last_timestamp_ms=last_ts,
                token=token,
            )
        raise NoWorkerIdAvailableError(
            f"all {capacity} slots of namespace {self.namespace!r} in "
            f"{str(self.directory)!r} are locked by other processes"
        )

    def renew(self, lease: Lease, last_timestamp_ms: int) -> Lease:
        """Check ownership, store ``max(stored, last_timestamp_ms)``, return ``lease``.

        Raises:
            LeaseLostError: The descriptor was closed, the lock file was
                removed or replaced, or this is a forked child.
            ProviderError: The timestamp cannot be written.
        """
        token = _token(lease)
        with token._lock:
            if token.fd < 0:
                raise LeaseLostError(f"slot {token.slot} lease was released")
            if token.pid != os.getpid():
                raise LeaseLostError(
                    f"slot {token.slot} lease belongs to the parent process"
                )
            if not _same_file(token.fd, token.path):
                raise LeaseLostError(
                    f"slot file {str(token.path)!r} was removed or replaced"
                )
            try:
                _store_ts(token.fd, last_timestamp_ms)
            except OSError as exc:
                raise ProviderError(
                    f"cannot write slot file {str(token.path)!r}: {exc}"
                ) from exc
        return lease

    def release(self, lease: Lease, last_timestamp_ms: int) -> None:
        """Store ``max(stored, last_timestamp_ms)``, unlock and close; idempotent.

        In a forked child the inherited descriptor is only closed: unlocking
        it would drop the parent's lock. Write errors are ignored, because
        the lock is freed either way.
        """
        token = _token(lease)
        with token._lock:
            if token.fd < 0:
                return
            if token.pid != os.getpid():
                token._close()
                return
            if _same_file(token.fd, token.path):
                with contextlib.suppress(OSError):
                    _store_ts(token.fd, last_timestamp_ms)
            self._unlock_close(token)

    # internals

    def _ensure_dir(self) -> None:
        path = self.directory
        try:
            if self._explicit_dir:
                path.mkdir(mode=0o700, parents=True, exist_ok=True)
                if not path.is_dir():
                    raise ProviderError(f"{str(path)!r} is not a directory")
                return
            with contextlib.suppress(FileExistsError):
                path.mkdir(mode=0o700)
            st = os.lstat(path)
        except OSError as exc:
            raise ProviderError(
                f"cannot create slot directory {str(path)!r}: {exc}"
            ) from exc
        # The default directory may live in a shared temp dir: refuse one
        # that another user created or that is a symlink.
        if not stat.S_ISDIR(st.st_mode):
            raise ProviderError(f"slot directory {str(path)!r} is not a directory")
        if st.st_uid != os.getuid():
            raise ProviderError(
                f"slot directory {str(path)!r} is owned by uid {st.st_uid}, "
                f"not the current user ({os.getuid()})"
            )
        if st.st_mode & 0o077:
            try:
                os.chmod(path, 0o700)
            except OSError as exc:
                raise ProviderError(
                    f"cannot restrict slot directory {str(path)!r}: {exc}"
                ) from exc

    def _try_lock(self, slot: int) -> _SlotToken | None:
        """Return a token holding ``slot``'s lock, or None if another holds it."""
        path = self.slot_path(slot)
        flags = os.O_RDWR | os.O_CREAT | _O_NOFOLLOW | _O_CLOEXEC
        # The file may be unlinked and recreated between open and flock; a
        # lock on an unlinked file protects nothing, so retry a few times.
        for _ in range(3):
            try:
                fd = os.open(path, flags, 0o600)
            except OSError as exc:
                raise ProviderError(
                    f"cannot open slot file {str(path)!r}: {exc}"
                ) from exc
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                os.close(fd)
                if exc.errno in (errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES):
                    return None
                raise ProviderError(
                    f"cannot lock slot file {str(path)!r}: {exc}"
                ) from exc
            if _same_file(fd, path):
                return _SlotToken(slot, path, fd)
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)
        return None

    @staticmethod
    def _unlock_close(token: _SlotToken) -> None:
        # Closing the last descriptor frees the lock anyway.
        with contextlib.suppress(OSError):
            fcntl.flock(token.fd, fcntl.LOCK_UN)
        token._close()


def _default_dir() -> Path:
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    if runtime and os.path.isabs(runtime) and os.path.isdir(runtime):
        return Path(runtime) / "snowflakekit"
    return Path(tempfile.gettempdir()) / f"snowflakekit-{os.getuid()}"


def _token(lease: Lease) -> _SlotToken:
    token = lease.token
    if not isinstance(token, _SlotToken):
        raise TypeError(f"lease was not issued by a SlotProvider: {lease!r}")
    return token


def _same_file(fd: int, path: Path) -> bool:
    """Return True if ``fd`` is still the file at ``path``."""
    try:
        by_fd = os.fstat(fd)
        by_path = os.stat(path, follow_symlinks=False)
    except OSError:
        return False
    return (by_fd.st_dev, by_fd.st_ino) == (by_path.st_dev, by_path.st_ino)


def _read_ts(fd: int) -> int | None:
    data = os.pread(fd, _MAX_READ, 0)
    text = data.decode("ascii", errors="replace").strip()
    if not text.isdigit():
        return None
    return int(text)


def _store_ts(fd: int, last_timestamp_ms: int) -> None:
    stored = _read_ts(fd)
    value = last_timestamp_ms if stored is None else max(stored, last_timestamp_ms)
    if value == stored:
        return
    data = f"{value}\n".encode("ascii")
    os.pwrite(fd, data, 0)
    os.ftruncate(fd, len(data))
