"""SlotProvider: per-host worker-ID slots held with ``fcntl.flock``."""

from __future__ import annotations

import gc
import os
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.errors import (
    LeaseLostError,
    NoWorkerIdAvailableError,
    ProviderError,
)
from snowflakekit.presets import bits48
from snowflakekit.providers import slots as slots_mod
from snowflakekit.providers.base import Lease
from snowflakekit.providers.slots import SlotProvider
from snowflakekit.runtime.lease import LeaseManager
from snowflakekit.testing import FakeClock, provider_conformance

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
    assert a.expires_at is not None and a.ttl_s == 30.0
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
    assert (lock_dir / "default-0.lock").read_text() == "1000 held\n"
    p.release(lease, 2_000_000)
    assert p.acquire(cfg).last_timestamp_ms == 2_000_000

    garbage_dir = lock_dir.parent / "garbage"
    garbage_dir.mkdir(mode=0o700)
    (garbage_dir / "default-0.lock").write_text("")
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


# -- S5.12: dead holders, unlinked files, TTL, fork and GC ---------------------


def test_slot_lease_has_ttl_and_renew_extends(lock_dir: Path) -> None:
    clock = FakeClock()
    p = SlotProvider(lock_dir, max_slots=1, clock=clock, ttl_s=12.0)
    lease = p.acquire(SnowflakeConfig())
    assert lease.ttl_s == 12.0
    assert lease.expires_at == clock.monotonic() + 12.0
    clock.advance(5_000)
    renewed = p.renew(lease, 0)
    assert renewed.expires_at == clock.monotonic() + 12.0
    assert renewed.token is lease.token
    p.release(renewed, 0)


@pytest.mark.parametrize("ttl_s", [0, -1.0, float("nan"), True, "30"])
def test_bad_ttl_rejected(lock_dir: Path, ttl_s: object) -> None:
    with pytest.raises(ValueError, match="ttl_s"):
        SlotProvider(lock_dir, ttl_s=ttl_s)  # type: ignore[arg-type]


def test_renew_touches_lock_file(lock_dir: Path) -> None:
    p = SlotProvider(lock_dir, max_slots=1)
    lease = p.acquire(SnowflakeConfig())
    path = lock_dir / "default-0.lock"
    os.utime(path, (1_000_000, 1_000_000))
    p.renew(lease, 0)
    assert path.stat().st_mtime > 1_000_000 + 86_400
    p.release(lease, 0)


def test_held_marker_written_on_acquire_and_cleared_on_release(
    lock_dir: Path,
) -> None:
    p = SlotProvider(lock_dir, max_slots=1)
    path = lock_dir / "default-0.lock"
    lease = p.acquire(SnowflakeConfig())
    assert path.read_text() == "held\n"
    p.renew(lease, 1_000)
    assert path.read_text() == "1000 held\n"
    p.release(lease, 2_000)
    assert path.read_text() == "2000\n"


def test_dead_holder_slot_floors_last_ts_at_now(lock_dir: Path) -> None:
    clock = FakeClock()
    p = SlotProvider(lock_dir, max_slots=1, clock=clock)
    lease = p.acquire(SnowflakeConfig())
    p.renew(lease, 5)  # stored value far in the past
    _abandon(lease)  # SIGKILL: lock freed, nothing written
    taken = p.acquire(SnowflakeConfig())
    assert taken.last_timestamp_ms == clock.now_ms()
    p.release(taken, 0)


def test_dead_holder_floor_includes_logical_lead(lock_dir: Path) -> None:
    clock = FakeClock()
    cfg = SnowflakeConfig(clock_backwards="logical", max_backwards_ms=250)
    p = SlotProvider(lock_dir, max_slots=1, clock=clock)
    _abandon(p.acquire(cfg))
    taken = p.acquire(cfg)
    assert taken.last_timestamp_ms == clock.now_ms() + 250
    p.release(taken, 0)


def test_dead_holder_keeps_larger_stored_value(lock_dir: Path) -> None:
    clock = FakeClock()
    p = SlotProvider(lock_dir, max_slots=1, clock=clock)
    lease = p.acquire(SnowflakeConfig())
    future = clock.now_ms() + 60_000
    p.renew(lease, future)
    _abandon(lease)
    taken = p.acquire(SnowflakeConfig())
    assert taken.last_timestamp_ms == future
    p.release(taken, 0)


def test_garbage_lock_file_counts_as_dirty(lock_dir: Path) -> None:
    clock = FakeClock()
    lock_dir.mkdir(mode=0o700)
    (lock_dir / "default-0.lock").write_text("1000\nheld\n")  # torn write
    lease = SlotProvider(lock_dir, max_slots=1, clock=clock).acquire(SnowflakeConfig())
    assert lease.last_timestamp_ms == clock.now_ms()


def test_sigkilled_holder_ids_disjoint_in_process(lock_dir: Path) -> None:
    """A dies holding the slot inside a 1 s time unit; B must not reuse it."""
    clock = FakeClock()
    cfg = bits48()
    a = SnowflakeGenerator(
        cfg, worker_ids=SlotProvider(lock_dir, clock=clock), clock=clock
    )
    ids_a = set(a.next_ids(50))
    lease_a = a._holder.peek()
    assert lease_a is not None
    _abandon(lease_a)
    b = SnowflakeGenerator(
        cfg, worker_ids=SlotProvider(lock_dir, clock=clock), clock=clock
    )
    ids_b = set(b.next_ids(50))
    assert b.worker_id == a.worker_id
    assert not ids_a & ids_b
    b.close()
    a.close()


_KILLED_CHILD = textwrap.dedent(
    """
    import os, sys
    from snowflakekit import SnowflakeGenerator
    from snowflakekit.presets import bits48
    from snowflakekit.providers.slots import SlotProvider

    g = SnowflakeGenerator(bits48(), worker_ids=SlotProvider(sys.argv[1]))
    ids = [int(g.next_id()) for _ in range(50)]
    print(g.worker_id, *ids, flush=True)
    os.kill(os.getpid(), 9)
    """
)


@pytest.mark.slow
def test_sigkilled_holder_ids_disjoint_subprocess(lock_dir: Path) -> None:
    out = subprocess.run(
        [sys.executable, "-c", _KILLED_CHILD, str(lock_dir)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    ).stdout.split()
    worker_a, ids_a = int(out[0]), set(map(int, out[1:]))
    assert len(ids_a) == 50
    b = SnowflakeGenerator(bits48(), worker_ids=SlotProvider(lock_dir))
    ids_b = set(b.next_ids(50))
    assert b.worker_id == worker_a
    assert not ids_a & ids_b
    assert min(ids_b) > max(ids_a)
    b.close()


def test_unlinked_lock_file_fences_after_ttl(lock_dir: Path) -> None:
    clock = FakeClock()
    cfg = SnowflakeConfig()
    m = LeaseManager(
        SlotProvider(lock_dir, max_slots=2, clock=clock, ttl_s=30.0),
        cfg,
        clock,
        heartbeat=False,
    )
    assert m.ensure().worker_id == 0
    (lock_dir / "default-0.lock").unlink()  # tmpfiles cleaner
    clock.advance(31_000)  # heartbeat dead: the fence still comes
    assert m.peek() is None
    m.close()


def test_unlinked_lock_file_dropped_at_next_heartbeat(lock_dir: Path) -> None:
    clock = FakeClock()
    m = LeaseManager(
        SlotProvider(lock_dir, max_slots=2, clock=clock, ttl_s=30.0),
        SnowflakeConfig(),
        clock,
        heartbeat=False,
    )
    m.ensure()
    (lock_dir / "default-0.lock").unlink()
    clock.advance(10_001)
    m.tick()
    assert m.peek() is None
    m.close()


def test_conformance_with_advance(lock_dir: Path) -> None:
    clock = FakeClock()
    provider_conformance(
        lambda: SlotProvider(lock_dir, max_slots=4, clock=clock),
        config=SnowflakeConfig(),
        force_expire=_abandon,
        capacity=4,
        clock=clock,
        advance=lambda s: clock.advance(s * 1000),
    )


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_fork_closes_inherited_descriptors(lock_dir: Path) -> None:
    p = SlotProvider(lock_dir, max_slots=4)
    lease = p.acquire(SnowflakeConfig())
    token = lease.token
    assert isinstance(token, slots_mod._SlotToken)
    parent_fd = token.fd
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:  # pragma: no cover - runs in the child
        code = 1
        try:
            os.close(read_fd)
            try:
                os.fstat(parent_fd)
                state = "open"
            except OSError:
                state = "closed"
            os.write(write_fd, f"{token.fd} {state}".encode())
            code = 0
        finally:
            os._exit(code)
    os.close(write_fd)
    with os.fdopen(read_fd) as f:
        out = f.read()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert out == "-1 closed"
    # The parent's lock survived the child's close.
    p.renew(lease, 0)
    with pytest.raises(NoWorkerIdAvailableError):
        SlotProvider(lock_dir, max_slots=1).acquire(SnowflakeConfig())
    p.release(lease, 0)


def test_garbage_collected_token_frees_slot(lock_dir: Path) -> None:
    p = SlotProvider(lock_dir, max_slots=1)
    lease = p.acquire(SnowflakeConfig())
    fd = lease.token.fd  # type: ignore[attr-defined]
    del lease
    gc.collect()
    with pytest.raises(OSError):
        os.fstat(fd)
    again = p.acquire(SnowflakeConfig())
    assert again.worker_id == 0
    p.release(again, 0)
