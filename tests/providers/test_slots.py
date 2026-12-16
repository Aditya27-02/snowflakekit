"""SlotProvider: per-host worker-ID slots held with ``fcntl.flock``."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from snowflakekit import SnowflakeConfig
from snowflakekit.errors import (
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.providers import slots as slots_mod
from snowflakekit.providers.base import Lease
from snowflakekit.providers.slots import SlotProvider
from snowflakekit.testing import provider_conformance

pytestmark = pytest.mark.posix


def _abandon(lease: Lease) -> None:
    token = lease.token
    assert isinstance(token, slots_mod._SlotToken)
    token.abandon()


@pytest.fixture
def lock_dir(tmp_path: Path) -> Path:
    return tmp_path / "locks"


def test_conformance(lock_dir: Path) -> None:
    provider_conformance(
        lambda: SlotProvider(lock_dir, max_slots=4),
        config=SnowflakeConfig(),
        force_expire=_abandon,
        capacity=4,
    )


def test_conformance_combined_target(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    provider_conformance(
        lambda: SlotProvider(lock_dir, target="combined", max_slots=3),
        config=cfg,
        force_expire=_abandon,
        capacity=3,
    )


def test_acquire_maps_slots_and_creates_files(lock_dir: Path) -> None:
    cfg = SnowflakeConfig(node_id=3)
    p = SlotProvider(lock_dir, namespace="api")
    a = p.acquire(cfg)
    b = p.acquire(cfg)
    assert (a.node_id, a.worker_id) == (3, 0)
    assert (b.node_id, b.worker_id) == (3, 1)
    assert a.expires_at is None and a.ttl_s is None
    assert a.last_timestamp_ms is None
    assert (lock_dir / "api-0.lock").exists()
    assert (lock_dir / "api-1.lock").exists()
    assert lock_dir.stat().st_mode & 0o777 == 0o700
    assert (lock_dir / "api-0.lock").stat().st_mode & 0o777 == 0o600
    p.release(a, 0)
    p.release(b, 0)


def test_node_target(lock_dir: Path) -> None:
    cfg = SnowflakeConfig(worker_id=5)
    lease = SlotProvider(lock_dir, target="node").acquire(cfg)
    assert (lease.node_id, lease.worker_id) == (0, 5)
    SlotProvider(lock_dir).release(lease, 0)


def test_capacity_defaults_to_target(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    p = SlotProvider(lock_dir)
    leases = [p.acquire(cfg) for _ in range(cfg.max_worker_id + 1)]
    assert sorted(lease.worker_id for lease in leases) == list(
        range(cfg.max_worker_id + 1)
    )
    with pytest.raises(NoWorkerIdAvailableError, match="slots"):
        p.acquire(cfg)
    for lease in leases:
        p.release(lease, 0)


def test_max_slots_above_capacity_is_capped(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    p = SlotProvider(lock_dir, target="node", max_slots=10_000)
    leases = [p.acquire(cfg) for _ in range(cfg.max_node_id + 1)]
    with pytest.raises(NoWorkerIdAvailableError):
        p.acquire(cfg)
    for lease in leases:
        p.release(lease, 0)


def test_namespaces_are_separate(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    a = SlotProvider(lock_dir, namespace="a", max_slots=1).acquire(cfg)
    b = SlotProvider(lock_dir, namespace="b", max_slots=1).acquire(cfg)
    assert a.worker_id == b.worker_id == 0
    SlotProvider(lock_dir).release(a, 0)
    SlotProvider(lock_dir).release(b, 0)


def test_timestamp_round_trip_and_garbage(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    p = SlotProvider(lock_dir, max_slots=1)
    lease = p.acquire(cfg)
    p.renew(lease, 1_000)
    assert (lock_dir / "default-0.lock").read_text() == "1000\n"
    p.release(lease, 2_000_000)
    assert p.acquire(cfg).last_timestamp_ms == 2_000_000

    garbage_dir = lock_dir.parent / "garbage"
    garbage_dir.mkdir(mode=0o700)
    (garbage_dir / "default-0.lock").write_text("not a number")
    assert SlotProvider(garbage_dir).acquire(cfg).last_timestamp_ms is None


def test_renew_after_release_raises_lost(lock_dir: Path) -> None:
    p = SlotProvider(lock_dir)
    lease = p.acquire(SnowflakeConfig())
    p.release(lease, 0)
    with pytest.raises(LeaseLostError):
        p.renew(lease, 0)


def test_unlinked_lock_file_is_lost_and_not_reused(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    p = SlotProvider(lock_dir, max_slots=1)
    lease = p.acquire(cfg)
    (lock_dir / "default-0.lock").unlink()
    with pytest.raises(LeaseLostError, match="removed or replaced"):
        p.renew(lease, 0)
    p.release(lease, 0)  # must not raise


def test_foreign_lease_rejected(lock_dir: Path) -> None:
    with pytest.raises(TypeError):
        SlotProvider(lock_dir).renew(Lease(node_id=0, worker_id=0), 0)


@pytest.mark.parametrize("namespace", ["", "../x", "a/b", ".hidden", "-x", "a b"])
def test_bad_namespace(lock_dir: Path, namespace: str) -> None:
    with pytest.raises(ValueError, match="namespace"):
        SlotProvider(lock_dir, namespace=namespace)


@pytest.mark.parametrize("max_slots", [0, -1, True])
def test_bad_max_slots(lock_dir: Path, max_slots: int) -> None:
    with pytest.raises(ValueError, match="max_slots"):
        SlotProvider(lock_dir, max_slots=max_slots)


def test_bad_target(lock_dir: Path) -> None:
    with pytest.raises(ValueError, match="target"):
        SlotProvider(lock_dir, target="bogus")  # type: ignore[arg-type]


def test_windows_rejected(monkeypatch: pytest.MonkeyPatch, lock_dir: Path) -> None:
    monkeypatch.setattr(slots_mod.sys, "platform", "win32")
    with pytest.raises(ProviderError, match="SlotProvider needs POSIX fcntl"):
        SlotProvider(lock_dir)


def test_default_dir_uses_xdg_runtime_dir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    p = SlotProvider()
    assert p.directory == tmp_path / "snowflakekit"
    lease = p.acquire(SnowflakeConfig())
    assert (tmp_path / "snowflakekit").stat().st_mode & 0o777 == 0o700
    p.release(lease, 0)


def test_default_dir_falls_back_to_tempdir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    monkeypatch.setattr(slots_mod.tempfile, "gettempdir", lambda: str(tmp_path))
    p = SlotProvider()
    assert p.directory == tmp_path / f"snowflakekit-{os.getuid()}"
    lease = p.acquire(SnowflakeConfig())
    p.release(lease, 0)


def test_default_dir_symlink_rejected(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    target = tmp_path / "elsewhere"
    target.mkdir()
    (tmp_path / "snowflakekit").symlink_to(target)
    with pytest.raises(ProviderError, match="not a directory"):
        SlotProvider().acquire(SnowflakeConfig())


def test_default_dir_loose_mode_is_tightened(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    d = tmp_path / "snowflakekit"
    d.mkdir()
    d.chmod(0o777)
    p = SlotProvider()
    p.release(p.acquire(SnowflakeConfig()), 0)
    assert d.stat().st_mode & 0o777 == 0o700


def test_explicit_dir_not_a_directory(tmp_path: Path) -> None:
    f = tmp_path / "file"
    f.write_text("")
    with pytest.raises(ProviderError):
        SlotProvider(f).acquire(SnowflakeConfig())


_CHILD = textwrap.dedent(
    """
    import sys
    from snowflakekit import SnowflakeConfig
    from snowflakekit.providers.slots import SlotProvider

    lease = SlotProvider(sys.argv[1], max_slots=8).acquire(SnowflakeConfig())
    print(lease.worker_id, flush=True)
    sys.stdin.read()
    """
)


@pytest.mark.slow
def test_subprocesses_get_distinct_slots_and_sigkill_frees(lock_dir: Path) -> None:
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", _CHILD, str(lock_dir)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        for _ in range(4)
    ]
    try:
        slots = []
        for proc in procs:
            assert proc.stdout is not None
            slots.append(int(proc.stdout.readline()))
        assert sorted(slots) == [0, 1, 2, 3]

        victim = procs[slots.index(2)]
        victim.send_signal(signal.SIGKILL)
        victim.wait(timeout=5)

        p = SlotProvider(lock_dir, max_slots=8)
        lease = p.acquire(SnowflakeConfig())
        assert lease.worker_id == 2
        p.release(lease, 0)
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout):
                if stream is not None:
                    stream.close()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_fork_child_gets_other_slot_and_keeps_parent_lock(lock_dir: Path) -> None:
    cfg = SnowflakeConfig()
    p = SlotProvider(lock_dir, max_slots=4)
    parent_lease = p.acquire(cfg)
    assert parent_lease.worker_id == 0
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        code = 1
        try:
            os.close(read_fd)
            child_lease = p.acquire(cfg)
            try:
                p.renew(parent_lease, 0)
                lost = "no"
            except LeaseLostError:
                lost = "lost"
            # Releasing the inherited lease must only close the fd.
            p.release(parent_lease, 0)
            os.write(write_fd, f"{child_lease.worker_id} {lost}".encode())
            p.release(child_lease, 0)
            code = 0
        finally:
            os._exit(code)
    os.close(write_fd)
    with os.fdopen(read_fd) as f:
        out = f.read()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    worker, lost = out.split()
    assert int(worker) != 0
    assert lost == "lost"
    # The child's release did not drop the parent's lock.
    p.renew(parent_lease, 0)
    other = p.acquire(cfg)
    assert other.worker_id != 0
    p.release(other, 0)
    p.release(parent_lease, 0)
