import json
import multiprocessing
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

from agentbus.task_inbox import InboxConflict, TaskInbox


def test_write_restores_connection_busy_timeout_after_success_and_error(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        assert inbox._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        inbox.enqueue(1, "codex", {})
        assert inbox._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000

        def raise_error():
            raise RuntimeError("write failed")

        with pytest.raises(RuntimeError, match="write failed"):
            inbox._write(raise_error)
        assert inbox._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000


def test_expired_list_samples_clock_after_writer_acquired(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, lease_ms=10)
        original = inbox._write
        clock = [0.105]
        monkeypatch.setattr('agentbus.task_inbox.time.time', lambda: clock[0])
        def delayed(operation):
            def locked():
                clock[0] = 0.111
                return operation()
            return original(locked)
        monkeypatch.setattr(inbox, '_write', delayed)
        assert inbox.list_expired() == [claim]


def test_poison_expiry_requires_reconciliation(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        for now in (100, 112):
            claim = inbox.claim('codex', 'worker', now_ms=now, lease_ms=10)
            assert inbox.requeue_expired(claim, now_ms=now + 11, actor='reaper')
        assert inbox.task_details(task)['status'] == 'POISON_QUARANTINE'
        assert not inbox.redrive_quarantined(task, now_ms=124, actor='op', reason='retry')
        assert inbox.redrive_quarantined(task, now_ms=124, actor='op', reason='reconciled', reconciled_unknown_outcome=True)


def test_redrive_ready_does_not_read_source(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        def unexpected(*args):
            raise AssertionError('source or checkpoint read for READY task')
        monkeypatch.setattr(inbox, '_checkpoint_retry', unexpected)
        monkeypatch.setattr(inbox, '_source_expiry', unexpected)
        assert not inbox.redrive_quarantined(task, now_ms=100, actor='op', reason='retry')


def test_checkpoint_redrive_allows_terminal_source_and_envelope(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, lease_ms=100, runner_id='runner')
        assert inbox.record_checkpoint_owner(claim, runner_id='runner', now_ms=101)
        assert inbox.quarantine_claim(claim, actor='worker', reason='unknown', unknown_outcome=True)
        inbox._conn.execute("UPDATE task_inbox SET envelope_json=? WHERE task_id=?", (json.dumps({'status': 'TIMEOUT_FAILED'}), task))
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (True, None))
        now = int(time.time() * 1000)
        assert not inbox.redrive_quarantined(task, now_ms=now, actor='op', reason='retry')
        assert inbox.redrive_quarantined(task, now_ms=now, actor='op', reason='reconciled', reconciled_unknown_outcome=True)
        retry = inbox.claim('codex', 'worker', now_ms=now, runner_id='runner', reconcile_sla=True)
        assert retry is not None and retry.task_id == task


def test_retry_deferral_remains_pending_after_expired_attempt(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task = inbox.enqueue(1, "codex", {})
        first = inbox.claim("codex", "first", now_ms=100, lease_ms=10, runner_id="runner")
        assert inbox.defer_retry(first, now_ms=101, delay_ms=0)
        second = inbox.claim("codex", "second", now_ms=102, lease_ms=10, runner_id="runner")
        assert inbox.requeue_expired(second, now_ms=113, actor="reaper")
        monkeypatch.setattr(inbox, "_source_expiry", lambda *_: (False, 2_440_587.5))
        third = inbox.claim("codex", "third", now_ms=114, runner_id="runner", reconcile_sla=True)
        assert third is not None and third.task_id == task


def test_targeted_task_is_invisible_to_other_runners(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task = inbox.enqueue(1, "codex", {}, target_runner="runner-a")
        assert inbox.claim("codex", "other", runner_id="runner-b") is None
        assert inbox.claim("codex", "legacy") is None
        assert inbox.task_details(task)["status"] == "READY"
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, "codex", {}, target_runner="runner-b")
    with TaskInbox(path) as inbox:
        claim = inbox.claim("codex", "owner", runner_id="runner-a")
        assert claim.task_id == task


def test_v7_delivery_target_migration_conservatively_preserves_binding(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task = inbox.enqueue(1, "codex", {}, target_runner="original")
        inbox._conn.execute("ALTER TABLE task_inbox DROP COLUMN delivery_target_runner")
        inbox._conn.execute("PRAGMA user_version=7")
    with TaskInbox(path) as inbox:
        assert inbox.enqueue(1, "codex", {}, target_runner="original") == task
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, "codex", {})
        assert inbox._conn.execute("PRAGMA user_version").fetchone()[0] == 8


def test_redrive_preserves_original_delivery_target(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task = inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=10)
        assert inbox.quarantine_expired(claim, now_ms=111, actor="op", reason="expired")
        assert inbox.redrive_quarantined(task, now_ms=112, actor="op", reason="retry", reconciled_unknown_outcome=True, target_runner="runner")
        assert inbox.enqueue(1, "codex", {}) == task
        assert inbox.task_details(task)["target_runner"] == "runner"
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, "codex", {}, target_runner="other")
        targeted = inbox.enqueue(2, "codex", {}, target_runner="original")
        with pytest.raises(InboxConflict):
            inbox.enqueue(2, "codex", {}, target_runner="other")
        assert targeted != task


@pytest.mark.parametrize("code", [13, 95])
def test_review_initialization_lock_preserves_non_contention_errors(tmp_path, monkeypatch, code):
    from agentbus import restore_lock

    error = OSError(code, "initialization filesystem error")
    calls = []
    def broken_lock(*args, **kwargs):
        calls.append(args)
        raise error
    monkeypatch.setattr(restore_lock, "_lock", broken_lock)
    # No workspace restore mutex: exercise the initialization retry itself.
    with pytest.raises(OSError) as caught:
        TaskInbox(tmp_path / "inbox.db")
    assert caught.value is error
    assert len(calls) == 1


def test_review_terminal_envelopes_and_legacy_ready_rows_are_not_claimable(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        terminal = inbox.enqueue(1, "codex", {"status": "TIMEOUT_FAILED"})
        assert inbox.task_details(terminal)["status"] == "CANCELLED"
        inbox._conn.execute("UPDATE task_inbox SET status='READY' WHERE task_id=?", (terminal,))
        ordinary = inbox.enqueue(2, "codex", {})
        claim = inbox.claim("codex", "worker")
        assert claim.task_id == ordinary
        assert inbox.complete(claim)
        assert inbox.claim("codex", "worker") is None


def _assert_record_lock_conflict(path, *, length=0, offset=0):
    program = """
import errno, fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, int(sys.argv[2]), int(sys.argv[3]))
except OSError as exc:
    if exc.errno not in (errno.EACCES, errno.EAGAIN):
        raise
else:
    raise AssertionError("record lock was acquired unexpectedly")
finally:
    os.close(fd)
"""
    probe = subprocess.run(
        [sys.executable, "-c", program, str(path), str(length), str(offset)],
        capture_output=True, timeout=10,
    )
    assert probe.returncode == 0, probe.stderr.decode()


def test_initial_clock_error_releases_restore_descriptor(tmp_path, monkeypatch):
    from agentbus import task_inbox
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    def broken_clock():
        raise OSError("continuity clock unavailable")

    monkeypatch.setattr(task_inbox, "_continuity_time", broken_clock)
    changes = []
    original_umask = os.umask

    def track_umask(mask):
        changes.append(mask)
        return original_umask(mask)

    monkeypatch.setattr(os, "umask", track_umask)
    with pytest.raises(OSError, match="continuity clock unavailable"):
        TaskInbox(tmp_path / ".agentbus" / "task_inbox.db")
    assert changes == []
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


@pytest.mark.parametrize("pragma", ["busy_timeout", "synchronous", "foreign_keys"])
def test_setup_pragma_error_closes_connection_before_restore_unlock(tmp_path, monkeypatch, pragma):
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    connections, closed = [], []
    original_connect = sqlite3.connect

    class BrokenSetup(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql.startswith("PRAGMA " + pragma):
                raise sqlite3.OperationalError("setup pragma interrupted")
            return super().execute(sql, *args)

        def close(self):
            # The SQLite owner must close before dropping the lifetime guard.
            with pytest.raises(OSError):
                acquire_exclusive_restore_lock(tmp_path)
            super().close()
            closed.append(self)

    def connect(*args, **kwargs):
        connection = original_connect(*args, **kwargs, factory=BrokenSetup)
        connections.append(connection)
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    with pytest.raises(sqlite3.OperationalError, match="setup pragma interrupted"):
        TaskInbox(tmp_path / ".agentbus" / "task_inbox.db")
    assert closed == connections and len(closed) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connections[0].execute("SELECT 1")
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


def test_enqueue_is_full_synchronous_and_survives_process_exit(tmp_path):
    path = tmp_path / "inbox.db"
    program = """
import os, sys
from pathlib import Path
from agentbus.task_inbox import TaskInbox
inbox = TaskInbox(Path(sys.argv[1]))
assert inbox._conn.execute("PRAGMA synchronous").fetchone()[0] == 2
assert inbox.enqueue(7, "codex", {"body": "durable"}) is not None
assert not inbox._conn.in_transaction
os._exit(0)
"""
    result = subprocess.run([sys.executable, "-c", program, str(path)],
                            capture_output=True, timeout=30)
    assert result.returncode == 0, result.stderr.decode()
    with TaskInbox(path) as inbox:
        assert inbox.claim("codex", "worker").event_id == 7


def test_enqueue_commit_error_rolls_back_before_returning_success(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        connection = inbox._conn
        class BrokenCommit:
            def __getattr__(self, name):
                return getattr(connection, name)
            def commit(self):
                raise OSError("commit interrupted")
        inbox._conn = BrokenCommit()
        with pytest.raises(OSError, match="commit interrupted"):
            inbox.enqueue(7, "codex", {})
        assert not connection.in_transaction
        with sqlite3.connect(path) as reader:
            assert reader.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
            assert reader.execute("SELECT count(*) FROM task_audit").fetchone()[0] == 0


@pytest.mark.parametrize("expired", [False, True])
def test_renew_samples_after_sqlite_lock_wait(tmp_path, expired, monkeypatch, sqlite_contention):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    def advance():
        wall[0] += 0.25
        continuity[0] += 0.25

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", lease_ms=100 if expired else 3000)
        with sqlite_contention(inbox, path, advance):
            assert inbox.renew(claim, lease_ms=5000) is not expired
            details = inbox.task_details(claim.task_id)
            if expired:
                assert details["lease_until_ms"] == claim.lease_until_ms
            else:
                assert details["lease_until_ms"] == 1_005_250


def test_initialization_does_not_mutate_process_umask(tmp_path, monkeypatch):
    def forbidden(*args):
        raise AssertionError("TaskInbox must not mutate process-wide umask")
    monkeypatch.setattr(os, "umask", forbidden)
    path = tmp_path / "private" / "nested" / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        if os.name != "nt":
            assert all(path.stat().st_mode & 0o077 == 0 for path in (
                path, path.parent, path.parent.parent, Path(str(path) + "-wal"), Path(str(path) + "-shm"),
            ))


def _claim(path: str, barrier, results, worker: int) -> None:
    try:
        with TaskInbox(Path(path)) as inbox:
            barrier.wait(timeout=15)
            item = inbox.claim("codex", f"worker-{worker}", now_ms=1000)
            results.put(("ok", item.task_id if item else None))
    except Exception as exc:  # noqa: BLE001 - report child errors to the parent
        results.put(("error", type(exc).__name__))


def _cold_open(path: str, barrier, results) -> None:
    try:
        barrier.wait(timeout=30)
        with TaskInbox(Path(path)):
            results.put("ok")
    except Exception as exc:  # noqa: BLE001 - report child errors
        results.put(repr(exc))


def test_concurrent_cold_start(tmp_path: Path) -> None:
    ctx = multiprocessing.get_context("spawn")
    for trial in range(2):
        barrier = ctx.Barrier(16)
        results = ctx.Queue()
        processes = [ctx.Process(target=_cold_open, args=(str(tmp_path / f"{trial}.db"), barrier, results)) for _ in range(16)]
        for process in processes:
            process.start()
        for process in processes:
            process.join(45)
        try:
            assert all(process.exitcode == 0 for process in processes)
            assert [results.get(timeout=5) for _ in processes] == ["ok"] * 16
        finally:
            for process in processes:
                if process.is_alive():
                    process.terminate()
                process.join()
            results.close()


@pytest.mark.skipif(os.name == "nt", reason="POSIX unlink semantics")
def test_sidecar_removed_before_chmod_is_ignored(tmp_path, monkeypatch):
    path = tmp_path / "inbox.db"
    sidecar = Path(str(path) + "-wal")
    sidecar.touch()
    sidecar.chmod(0o666)
    real_chmod = os.chmod
    unlinked = []

    def unlink_before_chmod(path, mode, **kwargs):
        sidecar.unlink()
        unlinked.append(sidecar)
        return real_chmod(path, mode, **kwargs)

    monkeypatch.setattr(os, "chmod", unlink_before_chmod)
    TaskInbox._secure_sidecars(path)
    assert unlinked == [sidecar]
    assert not sidecar.exists()


@pytest.mark.skipif(os.name == "nt", reason="POSIX sidecar security")
def test_unlinked_regular_sidecar_is_ignored(tmp_path, monkeypatch):
    import stat
    from types import SimpleNamespace

    path = tmp_path / "inbox.db"
    sidecar = Path(str(path) + "-wal")
    sidecar.touch(mode=0o600)
    real_lstat = os.lstat

    def unlinked_stat(target):
        if target == sidecar:
            return SimpleNamespace(st_mode=stat.S_IFREG | 0o666, st_nlink=0)
        return real_lstat(target)

    monkeypatch.setattr(os, "lstat", unlinked_stat)
    monkeypatch.setattr(os, "chmod", lambda *a, **kw: pytest.fail("chmod of unlinked sidecar"))
    TaskInbox._secure_sidecars(path)


@pytest.mark.skipif(os.name == "nt", reason="POSIX record locks")
def test_sidecar_check_preserves_record_locks(tmp_path):
    import fcntl

    path = tmp_path / "inbox.db"
    sidecar = Path(str(path) + "-shm")
    sidecar.touch(mode=0o600)
    with sidecar.open("r+") as locked:
        fcntl.lockf(locked, fcntl.LOCK_EX | fcntl.LOCK_NB)
        TaskInbox._secure_sidecars(path)
        _assert_record_lock_conflict(sidecar)


@pytest.mark.skipif(os.name == "nt", reason="POSIX sidecar security")
def test_sidecar_rejects_links(tmp_path):
    path = tmp_path / "inbox.db"
    sidecar = Path(str(path) + "-wal")
    target = tmp_path / "target"
    target.touch()
    sidecar.symlink_to(target)
    with pytest.raises(ValueError, match="symlink"):
        TaskInbox._secure_sidecars(path)
    sidecar.unlink()
    os.link(target, sidecar)
    with pytest.raises(ValueError, match="hard links"):
        TaskInbox._secure_sidecars(path)


def test_initialized_open_does_not_take_write_lock(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        with sqlite3.connect(path, isolation_level=None) as writer:
            writer.execute("BEGIN IMMEDIATE")
            try:
                with TaskInbox(path):
                    if os.name == "posix":
                        # Verify the original writer retains its process lock after the inner open.
                        _assert_record_lock_conflict(Path(str(path) + "-shm"), length=1, offset=120)
            finally:
                writer.rollback()


def test_enqueue_idempotent_and_conflict(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        with pytest.raises(ValueError):
            inbox.enqueue(2, "codex", {}, target_runner="x" * 501)
        first = inbox.enqueue(1, "codex", {"b": 2, "a": 1})
        assert inbox.enqueue(1, "codex", {"a": 1, "b": 2}) == first
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, "codex", {"a": 3})
        assert inbox.enqueue(1, "agy", {"a": 3}) != first


def test_expiry_reclaim_fences_old_owner(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {"task": "example"})
        first = inbox.claim("codex", "first", now_ms=100, lease_ms=10)
        assert first is not None
        assert not inbox.requeue_expired(first, now_ms=109, actor="operator")
        assert inbox.requeue_expired(first, now_ms=110, actor="operator")
        second = inbox.claim("codex", "second", now_ms=110, lease_ms=10)
        assert second is not None and second.fence == first.fence + 1
        assert second.attempts == 2
        assert not inbox.complete(first, now_ms=110)
        assert not inbox.renew(first, now_ms=110, lease_ms=10)
        assert inbox.renew(second, now_ms=119, lease_ms=10)
        assert inbox.complete(second, now_ms=120)
        assert not inbox.complete(second, now_ms=120)
        assert inbox.claim("codex", "third", now_ms=120) is None


def test_claim_burst_multiple_processes(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        for event_id in range(1, 17):
            inbox.enqueue(event_id, "codex", {"event_id": event_id})
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(16)
    results = ctx.Queue()
    processes = [
        ctx.Process(target=_claim, args=(str(path), barrier, results, i))
        for i in range(16)
    ]
    for process in processes:
        process.start()
    try:
        outcomes = [results.get(timeout=30) for _ in processes]
        for process in processes:
            process.join(timeout=30)
            assert process.exitcode == 0
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
            process.join()
    successful = [
        value for state, value in outcomes if state == "ok" and value is not None
    ]
    assert len(successful) == len(set(successful))
    assert len(successful) == 16
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT count(*) FROM task_inbox WHERE status='CLAIMED'"
        ).fetchone()[0] == len(successful)


def test_claim_retries_after_write_lock_is_released(tmp_path: Path, sqlite_contention) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        with sqlite_contention(inbox, path):
            claim = inbox.claim("codex", "worker", now_ms=100)
            assert claim is not None and claim.event_id == 1


@pytest.mark.skipif(__import__("os").name == "nt", reason="Windows symlinks require elevated privilege")
def test_inbox_refuses_symlink(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.write_text("unrelated")
    target.chmod(0o600)
    symlink = tmp_path / "symlink"
    symlink.symlink_to(target)
    with pytest.raises((OSError, ValueError)):
        TaskInbox(symlink)


@pytest.mark.skipif(os.name == "nt", reason="POSIX link security")
@pytest.mark.parametrize("name,lock_name", [("task_inbox.db", "inbox_init.lock"), ("other.db", "other.db.init.lock")])
@pytest.mark.parametrize("link_type", ["symlink", "hardlink"])
def test_inbox_refuses_linked_init_lock(tmp_path, name, lock_name, link_type):
    target = tmp_path / "target"
    target.touch(mode=0o600)
    lock = tmp_path / lock_name
    if link_type == "symlink":
        lock.symlink_to(target)
    else:
        os.link(target, lock)
    with pytest.raises((OSError, ValueError)):
        TaskInbox(tmp_path / name)


def test_inbox_refuses_hardlinks_and_nonprivate_file(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.write_text("unrelated")
    target.chmod(0o600)
    hardlink = tmp_path / "hardlink"
    hardlink.hardlink_to(target)
    with pytest.raises(ValueError, match="hard links"):
        TaskInbox(hardlink)
    assert target.read_text() == "unrelated"
    if __import__("os").name != "nt":
        public = tmp_path / "public"
        public.touch(mode=0o644)
        public.chmod(0o644)
        with pytest.raises(ValueError, match="private"):
            TaskInbox(public)


def test_default_lease_starts_after_lock_acquisition(tmp_path: Path, monkeypatch, sqlite_contention) -> None:
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    def advance():
        wall[0] += 6
        continuity[0] += 6

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        with sqlite_contention(inbox, path, advance):
            claim = inbox.claim("codex", "worker", lease_ms=500)
            assert claim is not None
            assert claim.lease_until_ms == 1_006_500


def test_refuses_unknown_and_unversioned_schemas(tmp_path: Path) -> None:
    unknown = tmp_path / "unknown.db"
    with sqlite3.connect(unknown) as connection:
        connection.execute("PRAGMA user_version = 99")
    unknown.chmod(0o600)
    with pytest.raises(ValueError, match="unsupported inbox schema"):
        TaskInbox(unknown)
    with sqlite3.connect(unknown) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == 99

    unversioned = tmp_path / "unversioned.db"
    with sqlite3.connect(unversioned) as connection:
        connection.execute("CREATE TABLE other_data(value TEXT)")
        connection.execute("INSERT INTO other_data VALUES('keep')")
    unversioned.chmod(0o600)
    with pytest.raises(ValueError, match="unversioned inbox"):
        TaskInbox(unversioned)
    with sqlite3.connect(unversioned) as connection:
        assert (
            connection.execute("SELECT value FROM other_data").fetchone()[0] == "keep"
        )
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "delete"


def test_lost_claim_can_be_inspected_and_requeued(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        first = inbox.claim("codex", "crashed", now_ms=100, lease_ms=10)
        assert first is not None
    with TaskInbox(path) as inbox:
        assert inbox.list_expired(now_ms=109) == []
        expired = inbox.list_expired(now_ms=110, limit=1)
        assert expired == [first]
        assert inbox.requeue_expired(expired[0], now_ms=110, actor="operator")
        second = inbox.claim("codex", "new-worker", now_ms=110)
        assert second is not None and second.fence == first.fence + 1
        assert not inbox.complete(first, now_ms=110)


def test_audit_tracks_transitions_and_marks_unknown_outcome(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {"secret": "not in audit"})
        first = inbox.claim("codex", "worker-one", now_ms=100, lease_ms=10)
        assert first is not None
        assert inbox.requeue_expired(first, now_ms=110, actor="operator")
        second = inbox.claim("codex", "worker-two", now_ms=110)
        assert second is not None
        assert inbox.complete(second, now_ms=111)
    with sqlite3.connect(path) as connection:
        audit = connection.execute(
            "SELECT operation,actor,detail_json FROM task_audit ORDER BY audit_id"
        ).fetchall()
    assert [row[0] for row in audit] == [
        "enqueue",
        "claim",
        "requeue_expired",
        "claim",
        "complete",
    ]
    assert audit[2][1] == "operator" and '"outcome": "unknown"' in audit[2][2]
    assert all("not in audit" not in row[2] for row in audit)


def test_audit_failure_rolls_back_claim(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        with sqlite3.connect(path) as connection:
            connection.execute(
                "CREATE TRIGGER refuse_audit BEFORE INSERT ON task_audit BEGIN SELECT RAISE(ABORT,'no audit'); END"
            )
        with pytest.raises(sqlite3.IntegrityError, match="no audit"):
            inbox.claim("codex", "worker", now_ms=100)
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT status,fence FROM task_inbox").fetchone() == (
            "READY",
            0,
        )


def test_quarantine_expired_audit_failure_rolls_back(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task = inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=10)
        assert claim is not None
        inbox._conn.execute(
            "CREATE TRIGGER refuse_quarantine BEFORE INSERT ON task_audit "
            "WHEN NEW.operation='quarantine' BEGIN SELECT RAISE(ABORT,'no audit'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="no audit"):
            inbox.quarantine_expired(claim, now_ms=110, actor="op", reason="expired")
        assert inbox.task_details(task)["status"] == "CLAIMED"


def test_quarantine_and_explicit_redrive_are_audited_and_fenced(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        first = inbox.claim("codex", "old", now_ms=100, lease_ms=10, _deliver=False)
        assert first is not None
        assert not inbox.quarantine_expired(
            first, now_ms=109, actor="op", reason="investigate"
        )
        assert inbox.quarantine_expired(
            first, now_ms=110, actor="op", reason="investigate"
        )
        assert inbox.claim("codex", "new", now_ms=110) is None
        assert inbox.redrive_quarantined(
            first.task_id, now_ms=120, actor="op", reason="resolved"
        )
        second = inbox.claim("codex", "new", now_ms=120)
        assert second is not None and second.fence == first.fence + 1
        assert not inbox.complete(first, now_ms=120)
    with sqlite3.connect(path) as connection:
        operations = [
            r[0]
            for r in connection.execute(
                "SELECT operation FROM task_audit ORDER BY audit_id"
            )
        ]
    assert operations == ["enqueue", "claim", "quarantine", "redrive", "claim"]


@pytest.mark.skipif(__import__("os").name != "posix", reason="requires SIGKILL")
def test_sigkill_after_claim_requires_explicit_recovery(tmp_path: Path) -> None:
    import select
    import subprocess
    import sys

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
    script = """import sys, time
from pathlib import Path
from agentbus.task_inbox import TaskInbox
with TaskInbox(Path(sys.argv[1])) as inbox:
    claim = inbox.claim("codex", "killed-worker", now_ms=100, lease_ms=10)
    assert claim is not None
    print("claimed", flush=True)
    time.sleep(60)
"""
    process = subprocess.Popen(
        [sys.executable, "-c", script, str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        assert select.select([process.stdout], [], [], 10)[0], (
            "child did not become ready"
        )
        assert process.stdout.readline().strip() == "claimed"
    finally:
        process.kill()
        process.communicate(timeout=10)
    with TaskInbox(path) as inbox:
        assert inbox.claim("codex", "other", now_ms=110) is None
        expired = inbox.list_expired(now_ms=110)
        assert len(expired) == 1 and expired[0].owner == "killed-worker"
        assert inbox.requeue_expired(expired[0], now_ms=110, actor="operator")
        replacement = inbox.claim("codex", "other", now_ms=110)
        assert replacement is not None and replacement.fence == expired[0].fence + 1
        assert not inbox.complete(expired[0], now_ms=110)


def test_renew_never_shortens_current_lease(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=100)
        assert claim is not None
        assert inbox.renew(claim, now_ms=110, lease_ms=10)
        assert inbox.list_expired(now_ms=120) == []
        assert inbox.complete(claim, now_ms=199)


@pytest.mark.parametrize("correction_ms", [1, 2000, 5000])
@pytest.mark.parametrize("action", ["renew", "inspect", "requeue", "quarantine"])
def test_observed_expiry_survives_backward_clock_correction(tmp_path, monkeypatch, correction_ms, action):
    path = tmp_path / "inbox.db"
    # Exercise production wall-clock sampling for renewal, not just now_ms.
    wall = [100.0]
    monkeypatch.setattr(time, "time", lambda: wall[0])
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", lease_ms=2000)
        assert claim.lease_until_ms == 102_000
        wall[0] = 103.0
        assert inbox.list_expired(now_ms=103_000) == [claim]
    # The observation must survive both another connection and restart.
    wall[0] = (103_000 - correction_ms) / 1000
    with TaskInbox(path) as inbox:
        now = 103_000 - correction_ms
        if action == "renew":
            assert not inbox.renew(claim, lease_ms=5000)
            assert inbox.task_details(claim.task_id)["lease_until_ms"] == 102_000
        elif action == "inspect":
            assert inbox.list_expired(now_ms=now) == [claim]
        elif action == "requeue":
            assert inbox.requeue_expired(claim, now_ms=now, actor="operator")
            replacement = inbox.claim("codex", "replacement", now_ms=now, lease_ms=2000)
            assert replacement.fence == claim.fence + 1
            assert replacement.lease_until_ms == 105_000
            assert not inbox.renew(claim, now_ms=now, lease_ms=5000)
        else:
            assert inbox.quarantine_expired(claim, now_ms=now, actor="operator", reason="inspect")
            assert inbox.redrive_quarantined(claim.task_id, now_ms=now, actor="operator", reason="reconciled",
                                             reconciled_unknown_outcome=True)
            assert inbox.task_details(claim.task_id)["available_ms"] == 103_000
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == 103_000
        assert all(row[0] == 103_000 for row in inbox._conn.execute(
            "SELECT at_ms FROM task_audit WHERE operation IN ('requeue_expired','claim','quarantine','redrive') "
            "AND audit_id > (SELECT min(audit_id) FROM task_audit WHERE operation='claim')"
        ))


@pytest.mark.parametrize("version", [1, 2])
@pytest.mark.parametrize("remaining", [0, 10])
def test_legacy_rebuild_preserves_issued_task_sequence(tmp_path, version, remaining):
    from contextlib import closing

    path = tmp_path / "inbox.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.executescript("""
            CREATE TABLE task_inbox (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,
                recipient TEXT NOT NULL, envelope_json TEXT NOT NULL, status TEXT NOT NULL,
                available_ms INTEGER NOT NULL, owner TEXT, lease_until_ms INTEGER,
                fence INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                UNIQUE(event_id,recipient));
        """)
        if version == 2:
            connection.execute("""CREATE TABLE task_audit (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER REFERENCES task_inbox(task_id),
                at_ms INTEGER NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL, detail_json TEXT NOT NULL)""")
        connection.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) VALUES(?,'codex','{}','DONE',0)",
            [(n,) for n in range(1, 21)],
        )
        connection.execute("DELETE FROM task_inbox WHERE task_id>?", (remaining,))
        connection.execute(f"PRAGMA user_version={version}")
        connection.commit()
        assert connection.execute("SELECT seq FROM sqlite_sequence WHERE name='task_inbox'").fetchone() == (20,)
    path.chmod(0o600)
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT seq FROM sqlite_sequence WHERE name='task_inbox'").fetchone()[0] == 20
        assert inbox.enqueue(21, "codex", {}) == 21
        assert inbox._conn.execute("PRAGMA foreign_key_check").fetchall() == []
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox WHERE task_id <= 20 AND target_runner IS NOT NULL").fetchone()[0] == 0
        assert inbox._conn.execute("SELECT target_runner FROM task_inbox WHERE task_id=21").fetchone()[0] is None
    with TaskInbox(path) as inbox:
        assert inbox.enqueue(22, "codex", {}) == 22


@pytest.mark.parametrize("version", [2, 3])
def test_legacy_migration_preserves_restore_and_clock_audit_protection(tmp_path, version):
    from contextlib import closing

    from agentbus.task_backup import _prepare_restored_inbox

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        inbox.recover_clock(actor="operator", reason="baseline")
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(f"PRAGMA user_version={version}")
    _prepare_restored_inbox(path, actor="operator", reason="restore", snapshot_timestamp="2026-11-19T00:00:00Z")
    # Preparation installed the protection before the migration drops task_audit.
    for migrate in (False, True):
        with closing(TaskInbox(path) if migrate else sqlite3.connect(path)) as opened:
            connection = opened._conn if migrate else opened
            for operation in ("restore", "clock_recover"):
                assert connection.execute("SELECT count(*) FROM task_audit WHERE operation=?", (operation,)).fetchone()[0] == 1
                for sql in ("UPDATE task_audit SET actor='changed' WHERE operation=?",
                            "DELETE FROM task_audit WHERE operation=?"):
                    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                        connection.execute(sql, (operation,))
                    connection.rollback()


@pytest.mark.parametrize("version", [2, 3])
def test_legacy_migration_rolls_back_if_audit_protection_cannot_be_restored(tmp_path, monkeypatch, version):
    from contextlib import closing

    from agentbus.task_backup import _prepare_restored_inbox

    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    _prepare_restored_inbox(path, actor="operator", reason="restore", snapshot_timestamp="2026-11-19T00:00:00Z")
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(f"PRAGMA user_version={version}")
        before = connection.execute("SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall()
    protect = TaskInbox._protect_audit

    def interrupted(self):
        assert self._conn.in_transaction
        protect(self)
        raise OSError("audit protection interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(TaskInbox, "_protect_audit", interrupted)
        with pytest.raises(OSError, match="audit protection interrupted"):
            TaskInbox(path)
    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == version
        assert connection.execute("SELECT type,name,sql FROM sqlite_master ORDER BY type,name").fetchall() == before
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            connection.execute("DELETE FROM task_audit WHERE operation='restore'")
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("PRAGMA user_version").fetchone()[0] == 8


def test_task_inspection_filters_and_paginates_without_payload(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        first = inbox.enqueue(1, "codex", {"secret": "hidden"})
        second = inbox.enqueue(2, "agy", {})
        third = inbox.enqueue(3, "codex", {})
        page = inbox.list_tasks(recipient="codex", status="READY", limit=1)
        assert [r["task_id"] for r in page] == [first]
        assert "hidden" not in str(page) and "envelope_json" not in page[0]
        assert [
            r["task_id"] for r in inbox.list_tasks(recipient="codex", after_id=first)
        ] == [third]
        assert inbox.task_details(first)["envelope"] == {"secret": "hidden"}
        assert inbox.task_details(second)["event_id"] == 2
        assert inbox.task_details(999) is None
        with pytest.raises(ValueError, match="invalid task status"):
            inbox.list_tasks(status="BOGUS")


def test_late_completion_before_requeue_prevents_retry(tmp_path: Path) -> None:
    with TaskInbox(tmp_path / "late.db") as inbox:
        inbox.enqueue(1, "codex", {"task": "work"})
        claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=10)
        assert claim is not None
        assert not inbox.renew(claim, now_ms=110, lease_ms=10)
        assert inbox.complete(claim, now_ms=111)
        assert not inbox.requeue_expired(claim, now_ms=111, actor="operator")
        assert inbox.claim("codex", "other", now_ms=111) is None


@pytest.mark.skipif(__import__("os").name == "nt", reason="POSIX permissions")
def test_existing_wal_sidecars_are_private_and_umask_restored(tmp_path: Path) -> None:
    import os
    import stat

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as first:
        first.enqueue(1, "codex", {})
        sidecars = [Path(str(path) + suffix) for suffix in ("-wal", "-shm")]
        assert all(sidecar.exists() for sidecar in sidecars)
        for sidecar in sidecars:
            sidecar.chmod(0o666)
        original = os.umask(0o022)
        try:
            with TaskInbox(path):
                assert all(
                    stat.S_IMODE(sidecar.stat().st_mode) == 0o600
                    for sidecar in sidecars
                )
            observed = os.umask(0o022)
            assert observed == 0o022
        finally:
            os.umask(original)


def test_expired_claims_become_poison_after_two_unknown_outcomes(
    tmp_path: Path,
) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        first = inbox.claim("codex", "worker", now_ms=0, lease_ms=1)
        assert first is not None
        assert inbox.requeue_expired(first, now_ms=1, actor="operator")
        second = inbox.claim("codex", "worker", now_ms=1, lease_ms=1)
        assert second is not None
        assert inbox.requeue_expired(second, now_ms=2, actor="operator")
        assert inbox.claim("codex", "worker", now_ms=2) is None
        row = inbox._conn.execute(
            "SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox"
        ).fetchone()
        assert tuple(row) == ("POISON_QUARANTINE", 2, 2)
        tasks = inbox.list_tasks(status="POISON_QUARANTINE")
        assert len(tasks) == 1
        assert inbox.list_tasks(status="CANCELLED") == []
        assert inbox.redrive_quarantined(
            tasks[0]["task_id"], now_ms=3, actor="operator", reason="reconciled",
            reconciled_unknown_outcome=True,
        )
        row = inbox._conn.execute(
            "SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox"
        ).fetchone()
        assert tuple(row) == ("READY", 0, 0)
        assert inbox.claim("codex", "worker", now_ms=3) is not None


def test_v2_migration_preserves_tasks_and_audit(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with sqlite3.connect(path) as connection:
        connection.executescript("""
            CREATE TABLE task_inbox (task_id INTEGER PRIMARY KEY AUTOINCREMENT,
              event_id INTEGER NOT NULL, recipient TEXT NOT NULL, envelope_json TEXT NOT NULL,
              status TEXT NOT NULL, available_ms INTEGER NOT NULL, owner TEXT,
              lease_until_ms INTEGER, fence INTEGER NOT NULL DEFAULT 0,
              attempts INTEGER NOT NULL DEFAULT 0, UNIQUE(event_id,recipient));
            CREATE TABLE task_audit (audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
              task_id INTEGER NOT NULL REFERENCES task_inbox(task_id), at_ms INTEGER NOT NULL,
              actor TEXT NOT NULL, operation TEXT NOT NULL, detail_json TEXT NOT NULL);
            INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms,fence,attempts)
              VALUES(1,'codex','{"task":1}','DONE',23,7,4);
            INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json)
              VALUES(1,0,'worker','complete','{}');
            PRAGMA user_version=2;
        """)
    path.chmod(0o600)
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("PRAGMA user_version").fetchone()[0] == 8
        assert tuple(inbox._conn.execute(
            "SELECT event_id,recipient,envelope_json,status,available_ms,fence,attempts FROM task_inbox"
        ).fetchone()) == (1, "codex", '{"task":1}', "DONE", 23, 7, 4)
        assert (
            inbox._conn.execute("SELECT operation FROM task_audit").fetchone()[0]
            == "complete"
        )
        assert inbox._conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_clock_regression_rejected_across_connections_and_restart(tmp_path: Path, caplog) -> None:
    path = tmp_path / "clock.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=10_000, lease_ms=20)
        assert claim is not None
        assert inbox.renew(claim, now_ms=10_010, lease_ms=20)
    with TaskInbox(path) as inbox:
        for action in (
            lambda: inbox.claim("codex", "other", now_ms=5_009),
            lambda: inbox.renew(claim, now_ms=5_009, lease_ms=20),
            lambda: inbox.complete(claim, now_ms=5_009),
            lambda: inbox.list_expired(now_ms=5_009),
            lambda: inbox.requeue_expired(claim, now_ms=5_009, actor="operator"),
        ):
            with pytest.raises(ValueError, match="clock moved backwards"):
                action()
        assert "clock moved backwards" in caplog.text
        assert inbox.list_expired(now_ms=5_010) == []
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == 10_010
        assert inbox.list_expired(now_ms=10_010) == []
        assert inbox.complete(claim, now_ms=10_011)


def test_workspace_inferred_for_external_inbox_restore_lock(tmp_path: Path) -> None:
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    path = tmp_path / "external" / "inbox.db"
    (tmp_path / ".agentbus").mkdir()
    with TaskInbox(path):
        with pytest.raises(OSError):
            acquire_exclusive_restore_lock(tmp_path)
    lock = acquire_exclusive_restore_lock(tmp_path)
    try:
        with pytest.raises(OSError):
            TaskInbox(path)
    finally:
        release_restore_lock(lock)


def test_workspace_inference_for_nested_and_unmanaged_inboxes(tmp_path):
    root = tmp_path / "workspace"
    (root / ".agentbus").mkdir(parents=True)
    with TaskInbox(root / "nested" / "inbox.db") as inbox:
        assert inbox.workspace == root
        assert (root / ".agentbus" / "restore.lock").exists()
        assert not (root / "nested" / ".agentbus").exists()
    other = tmp_path / "unmanaged"
    with TaskInbox(other / "inbox.db") as inbox:
        assert inbox.workspace is None
        assert not (other / ".agentbus").exists()


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "invalid"])
def test_invalid_inbox_write_timeout(tmp_path, monkeypatch, value):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        monkeypatch.setenv("AGENTBUS_INBOX_WRITE_TIMEOUT", value)
        with pytest.raises(ValueError, match="positive finite number"):
            inbox.enqueue(1, "codex", {})


@pytest.mark.parametrize("peer_detects_before_recovery", [False, True])
def test_clock_recovery_reaches_already_open_peers(tmp_path, monkeypatch, peer_detects_before_recovery):
    import agentbus.task_inbox as module

    clock = [1000.0, 100.0]
    monkeypatch.setattr(module.time, "time", lambda: clock[0])
    monkeypatch.setattr(module, "_continuity_time", lambda: clock[1])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as operator, TaskInbox(path) as peer:
        operator.enqueue(1, "codex", {})
        operator.enqueue(2, "codex", {})
        stale = peer.claim("codex", "old worker")
        clock[0] += 120
        with pytest.raises(ValueError, match="clock is unhealthy"):
            operator.claim("codex", "operator")
        if peer_detects_before_recovery:
            with pytest.raises(ValueError, match="clock is unhealthy"):
                peer.claim("codex", "peer")
        operator.recover_clock(actor="op", reason="verified clock correction")
        assert not peer.complete(stale)
        assert peer.task_details(stale.task_id)["status"] == "QUARANTINE"
        claim = peer.claim("codex", "peer")
        assert claim is not None and claim.task_id != stale.task_id
        assert peer.complete(claim)
        # A new jump is not licensed by the old recovery generation.
        clock[0] += 120
        with pytest.raises(ValueError, match="clock is unhealthy"):
            peer.claim("codex", "peer")
        with pytest.raises(ValueError, match="clock is unhealthy"):
            operator.claim("codex", "operator")
        operator.recover_clock(actor="op", reason="second correction")
        assert peer.claim("codex", "peer") is None
        assert operator.redrive_quarantined(
            stale.task_id, now_ms=int(clock[0] * 1000), actor="op",
            reason="old worker stopped and external outcome reconciled",
            reconciled_unknown_outcome=True,
        )
        assert peer.claim("codex", "peer") is not None


@pytest.mark.parametrize("known_boot", [False, True])
def test_recovered_clock_generation_allows_a_later_reboot(tmp_path, monkeypatch, known_boot):
    import agentbus.task_inbox as module

    wall, mono, boot = [1000.0], [500.0], ["old" if known_boot else None]
    monkeypatch.setattr(module.time, "time", lambda: wall[0])
    monkeypatch.setattr(module, "_continuity_time", lambda: mono[0])
    monkeypatch.setattr(module, "_boot_id", lambda: boot[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.recover_clock(actor="op", reason="verified")
    wall[0], mono[0], boot[0] = 1100.0, 5.0, "new" if known_boot else None
    with TaskInbox(path) as reopened:
        assert reopened.claim("codex", "worker") is None


def test_failed_recovery_does_not_publish_a_generation_to_peers(tmp_path, monkeypatch):
    import agentbus.task_inbox as module

    wall = [1000.0]
    monkeypatch.setattr(module.time, "time", lambda: wall[0])
    with TaskInbox(tmp_path / "inbox.db") as operator, TaskInbox(tmp_path / "inbox.db") as peer:
        assert peer.claim("codex", "peer") is None
        wall[0] += 120
        with pytest.raises(ValueError, match="clock is unhealthy"):
            peer.claim("codex", "peer")
        operator._conn.execute("CREATE TRIGGER no_recovery BEFORE INSERT ON task_audit "
                               "WHEN NEW.operation='clock_recover' BEGIN SELECT RAISE(ABORT,'no recovery'); END")
        with pytest.raises(sqlite3.IntegrityError, match="no recovery"):
            operator.recover_clock(actor="op", reason="test")
        assert operator._conn.execute("SELECT recovery_generation FROM task_clock_sample").fetchone()[0] == 0
        with pytest.raises(ValueError, match="clock is unhealthy"):
            peer.claim("codex", "peer")


def test_undelivered_recovery_does_not_count_crashes(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        original = inbox._deliver_claim
        def interrupted(*args, **kwargs):
            raise TimeoutError("handoff interrupted")
        monkeypatch.setattr(inbox, "_deliver_claim", interrupted)
        for now in (100, 200):
            with pytest.raises(TimeoutError):
                inbox.claim("codex", "worker", now_ms=now, lease_ms=10)
            expired = inbox.list_expired(now_ms=now + 11)[0]
            assert inbox.requeue_expired(expired, now_ms=now + 11, actor="operator")
        row = inbox._conn.execute("SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox").fetchone()
        assert tuple(row) == ("READY", 0, 0)
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'").fetchone()[0] == 2
        monkeypatch.setattr(inbox, "_deliver_claim", original)
        assert inbox.claim("codex", "worker", now_ms=300, lease_ms=10)


def test_claim_issuer_and_immutable_identity_fence_all_mutations(tmp_path):
    from dataclasses import replace

    with TaskInbox(tmp_path / "a.db") as a, TaskInbox(tmp_path / "b.db") as b:
        for inbox in (a, b):
            inbox.enqueue(1, "codex", {})
        claim = a.claim("codex", "worker", now_ms=100, lease_ms=10)
        other = b.claim("codex", "worker", now_ms=100, lease_ms=10)
        for forged in (claim, replace(other, inbox_path=None), replace(other, event_id=2),
                       replace(other, recipient="other")):
            assert not b.renew(forged, now_ms=105, lease_ms=10)
            assert not b.complete(forged, now_ms=105)
            assert not b.requeue_expired(forged, now_ms=111, actor="operator")
            assert not b.quarantine_expired(forged, now_ms=111, actor="operator", reason="test")
        assert b.requeue_expired(other, now_ms=111, actor="operator")


def test_v4_upgrade_preserves_existing_claim_as_delivered(tmp_path):
    from contextlib import closing

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        inbox.claim("codex", "worker", now_ms=100, lease_ms=10)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("ALTER TABLE task_inbox DROP COLUMN delivered")
        conn.execute("PRAGMA user_version=4")
        conn.commit()
    with TaskInbox(path) as inbox:
        claim = inbox.list_expired(now_ms=111)[0]
        assert inbox.requeue_expired(claim, now_ms=111, actor="operator")
        assert tuple(inbox._conn.execute(
            "SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox"
        ).fetchone()) == ("READY", 1, 1)


def test_claim_cancels_expired_backlog_in_bounded_transactions(tmp_path, monkeypatch):
    from agentbus.task_inbox import TaskInbox

    with TaskInbox(tmp_path / "inbox.db") as inbox:
        for event_id in range(1, 131):
            inbox.enqueue(event_id, "alice", {"expires_at_ms": 1})
        inbox.enqueue(131, "alice", {})
        original = inbox._write
        batches = []

        def track(operation):
            result = original(operation)
            batches.append(inbox._conn.execute(
                "SELECT count(*) FROM task_inbox WHERE status='CANCELLED'"
            ).fetchone()[0])
            return result

        monkeypatch.setattr(inbox, "_write", track)
        claim = inbox.claim("alice", "worker", now_ms=1000, _deliver=False)
        assert claim.event_id == 131
        assert batches == [64, 128, 130]


def test_generic_claim_keeps_deferred_sla_held(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'tasks.db') as inbox:
        inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'codex:worker', runner_id='codex')
        assert inbox.defer_retry(claim, delay_ms=0)
        monkeypatch.setattr(inbox, '_source_expiry', lambda *args: (False, 1.0))
        retried = inbox.claim('codex', 'generic', runner_id='codex')
        assert retried is not None and retried.task_id == claim.task_id
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


def test_audit_index_created_and_repaired_for_current_schema(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox._conn.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_task_audit_task_id'").fetchone()
        inbox._conn.execute("DROP INDEX idx_task_audit_task_id")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert [row["name"] for row in inbox._conn.execute("PRAGMA index_info(idx_task_audit_task_id)")] == ["task_id"]


def test_checkpoint_survives_reclaim_and_source_timeout(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        first = inbox.claim('codex', 'runner:1', now_ms=100, runner_id='runner', lease_ms=10)
        assert inbox.defer_retry(first, now_ms=101, delay_ms=0, checkpoint_runner_id='runner')
        retry = inbox.claim('codex', 'runner:2', now_ms=102, runner_id='runner', lease_ms=10)
        assert inbox.requeue_expired(retry, now_ms=112, actor='operator')
        inbox.cancel_source_timeout(1, 'codex')
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (True, None))
        inbox.enqueue(1, 'codex', {}, expired=True)
        assert inbox.claim('codex', 'runner:3', now_ms=113, runner_id='runner').task_id == task


def test_sla_retry_can_move_to_another_runner(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        first = inbox.claim('codex', 'a:1', now_ms=100, runner_id='a')
        assert inbox.defer_retry(first, now_ms=101, delay_ms=0)
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (False, 2_440_587.5))
        assert inbox.claim('codex', 'b:1', now_ms=102, runner_id='b', reconcile_sla=True).task_id == task


def test_upgrade_reinstalls_missing_legacy_resume_triggers(tmp_path):
    path = tmp_path / 'inbox.db'
    with TaskInbox(path, workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'legacy'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        inbox.enqueue(1, 'codex', envelope, target_runner='runner-a')
        inbox._conn.execute('DROP TRIGGER task_legacy_resume_audit_no_update')
        inbox._conn.execute('DROP TRIGGER task_legacy_resume_audit_no_delete')
    with TaskInbox(path, workspace=tmp_path) as inbox:
        names = {row[0] for row in inbox._conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'")}
        assert {'task_legacy_resume_audit_no_update', 'task_legacy_resume_audit_no_delete'} <= names
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE task_id=? AND operation='legacy_resume_target'", (task,)).fetchone()[0] == 1
        for statement in ("UPDATE task_audit SET detail_json='{}' WHERE task_id=? AND operation='legacy_resume_target'",
                          "DELETE FROM task_audit WHERE task_id=? AND operation='legacy_resume_target'"):
            with pytest.raises(sqlite3.IntegrityError):
                inbox._conn.execute(statement, (task,))
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', envelope, target_runner='runner-b')
        assert inbox.enqueue(1, 'codex', envelope, target_runner='runner-a') == task


def test_legacy_resume_claim_uses_durable_binding_after_wait_changes(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitStore

    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'legacy'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        inbox.enqueue(1, 'codex', envelope, target_runner='runner-a')
        monkeypatch.setattr(WaitStore, '_load_strict', lambda *_: pytest.fail('bound receipt reread changed wait'))
        assert inbox.claim('codex', 'runner-b:1', runner_id='runner-b') is None
        claim = inbox.claim('codex', 'runner-a:1', runner_id='runner-a')
        assert claim is not None and claim.task_id == task


@pytest.mark.parametrize('field,value', [('status', 'unknown'), ('origin_event_id', '1')])
def test_legacy_resume_claim_rejects_malformed_wait(tmp_path, field, value):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    waits = WaitStore(tmp_path)
    waits.create(runner_id='runner', producer_id='codex', chain_key='1', origin_event_id=1,
                 predicate=WaitPredicate(), wait_id='legacy', timeout_hours=1)
    path = waits.path_for('legacy')
    record = json.loads(path.read_text())
    record[field] = value
    path.write_text(json.dumps(record))
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'legacy'}}})
        assert inbox.claim('codex', 'runner:1', runner_id='runner') is None
        assert inbox.task_details(task)['status'] == 'QUARANTINE'


@pytest.mark.parametrize("payload", [None, ["resume"], "resume", 7])
def test_non_object_payload_does_not_block_claims(tmp_path, payload):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    WaitStore(tmp_path).create(runner_id='other', producer_id='codex', chain_key='1', origin_event_id=1,
                               predicate=WaitPredicate(), wait_id='missing', timeout_hours=1)
    with TaskInbox(tmp_path / "inbox.db", workspace=tmp_path) as inbox:
        gated = inbox.enqueue(1, "codex", {"topic": "okf/handoff", "payload": {"resume": {"wait_id": "missing"}}})
        odd = inbox.enqueue(2, "codex", {"payload": payload})
        ordinary = inbox.enqueue(3, "codex", {"payload": {"task": "example"}})
        first = inbox.claim("codex", "worker", runner_id="codex")
        assert first is not None and first.task_id == odd
        second = inbox.claim("codex", "worker", runner_id="codex")
        assert second is not None and second.task_id == ordinary
        assert inbox.claim("codex", "worker", runner_id="codex") is None
        assert inbox.task_details(gated)["status"] == "READY"


def test_checkpoint_owner_pins_reclaimed_task_to_checkpoint_runner(tmp_path):
    from dataclasses import replace

    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task = inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "runner-a:1", now_ms=100, lease_ms=10, runner_id="runner-a")
        assert not inbox.record_checkpoint_owner(replace(claim, fence=claim.fence + 1), runner_id="runner-a", now_ms=101)
        assert inbox.task_details(task)["target_runner"] is None
        assert inbox.record_checkpoint_owner(claim, runner_id="runner-a", now_ms=101)
        assert inbox.task_details(task)["target_runner"] == "runner-a"
        assert inbox.requeue_expired(claim, now_ms=111, actor="reaper")
        assert inbox.claim("codex", "runner-b:1", now_ms=112, runner_id="runner-b") is None
        assert inbox.claim("codex", "legacy", now_ms=112) is None
        # An untargeted redelivery keeps the checkpoint owner instead of conflicting.
        assert inbox.enqueue(1, "codex", {}) == task
        resumed = inbox.claim("codex", "runner-a:2", now_ms=112, runner_id="runner-a")
        assert resumed is not None and resumed.task_id == task
        assert not inbox.record_checkpoint_owner(resumed, runner_id="runner-b", now_ms=113)
        assert inbox.task_details(task)["target_runner"] == "runner-a"
        audit = inbox._conn.execute(
            "SELECT actor, detail_json FROM task_audit WHERE operation='checkpoint_owner'"
        ).fetchall()
    assert [(row["actor"], json.loads(row["detail_json"])) for row in audit] == [
        ("runner-a:1", {"checkpointed": True, "fence": claim.fence, "runner_id": "runner-a"}),
    ]


def test_unknown_outcome_quarantine_requires_explicit_reconciliation(tmp_path):
    now = int(time.time() * 1000)
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        unknown = inbox.enqueue(1, "codex", {})
        ordinary = inbox.enqueue(2, "codex", {})
        claims = {claim.task_id: claim for claim in (
            inbox.claim("codex", "worker:1", now_ms=now, lease_ms=60_000),
            inbox.claim("codex", "worker:2", now_ms=now, lease_ms=60_000),
        )}
        assert inbox.quarantine_claim(claims[unknown], actor="worker", reason="adapter outcome unknown",
                                      unknown_outcome=True)
        assert inbox.quarantine_claim(claims[ordinary], actor="worker", reason="invalid inbox event")
        assert not inbox.redrive_quarantined(unknown, now_ms=now, actor="op", reason="retry")
        assert inbox.task_details(unknown)["status"] == "QUARANTINE"
        assert inbox.redrive_quarantined(ordinary, now_ms=now, actor="op", reason="retry")
        assert inbox.task_details(ordinary)["status"] == "READY"
        assert inbox.redrive_quarantined(unknown, now_ms=now, actor="op", reason="effects reconciled",
                                         reconciled_unknown_outcome=True)
        assert inbox.task_details(unknown)["status"] == "READY"
        # A later ordinary quarantine of the reconciled task is redrivable again.
        again = inbox.claim("codex", "worker:3", now_ms=now, lease_ms=60_000)
        assert again is not None and again.task_id == unknown
        assert inbox.quarantine_claim(again, actor="worker", reason="invalid inbox event")
        assert inbox.redrive_quarantined(again.task_id, now_ms=now, actor="op", reason="retry")
        audits = [json.loads(row[0]) for row in inbox._conn.execute(
            "SELECT detail_json FROM task_audit WHERE task_id=? AND operation IN ('quarantine','redrive') "
            "ORDER BY audit_id", (unknown,))]
    assert audits[0]["adapter_outcome"] == "unknown"
    assert audits[1] == {"reason": "effects reconciled", "reconciled_unknown_outcome": True}


def test_checkpoint_defer_rejects_conflicting_target(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', runner_id='a', now_ms=100)
        assert inbox.record_checkpoint_owner(claim, runner_id='a', now_ms=101)
        assert not inbox.defer_retry(claim, checkpoint_runner_id='b', now_ms=102)
        assert inbox.task_details(task)['status'] == 'CLAIMED'
        assert inbox.defer_retry(claim, checkpoint_runner_id='a', now_ms=103)


def test_checkpoint_owner_survives_timeout_after_requeue(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        pending = inbox.enqueue(2, 'codex', {})
        claim = inbox.claim('codex', 'worker', runner_id='a', now_ms=100, lease_ms=10)
        assert inbox.record_checkpoint_owner(claim, runner_id='a', now_ms=101)
        assert inbox.requeue_expired(claim, now_ms=111, actor='reaper')
        inbox.cancel_source_timeout(1, 'codex')
        inbox.cancel_source_timeout(2, 'codex')
        assert inbox.task_details(pending)['status'] == 'CANCELLED'
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (True, None))
        assert inbox.claim('codex', 'worker', runner_id='a', now_ms=112).task_id == task


def test_legacy_scan_releases_write_lock_between_pages(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    WaitStore(tmp_path).create(runner_id='other', producer_id='codex', chain_key='1', origin_event_id=1, predicate=WaitPredicate(), wait_id='other', timeout_hours=1)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        for event in range(1, 131):
            inbox.enqueue(event, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'other'}}})
        eligible = inbox.enqueue(131, 'codex', {})
        from agentbus.runner.wait_store import WaitStore

        lookup_counts = []
        current_count = 0
        original_write = inbox._write
        original_load = WaitStore._load_strict
        def counted_load(self, *args, **kwargs):
            nonlocal current_count
            current_count += 1
            return original_load(self, *args, **kwargs)
        def counted_write(operation):
            nonlocal current_count
            current_count = 0
            result = original_write(operation)
            lookup_counts.append(current_count)
            return result
        monkeypatch.setattr(WaitStore, '_load_strict', counted_load)
        monkeypatch.setattr(inbox, '_write', counted_write)
        claim = inbox.claim('codex', 'worker', runner_id='codex')
        assert claim.task_id == eligible
        assert [count for count in lookup_counts if count] == [64, 64, 2]
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox WHERE event_id <= 130 AND status='READY'").fetchone()[0] == 130


def test_review_clock_recovery_delivered_requires_reconciliation(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        delivered = inbox.enqueue(1, 'codex', {})
        undelivered = inbox.enqueue(2, 'codex', {})
        assert inbox.claim('codex', 'a')
        assert inbox.claim('codex', 'b', _deliver=False)
        inbox.recover_clock(actor='op', reason='clock corrected')
        now = int(time.time() * 1000)
        assert not inbox.redrive_quarantined(delivered, now_ms=now, actor='op', reason='retry')
        assert inbox.redrive_quarantined(delivered, now_ms=now, actor='op', reason='reconciled', reconciled_unknown_outcome=True)
        assert inbox.redrive_quarantined(undelivered, now_ms=now, actor='op', reason='retry')


def test_review_expired_legacy_resume_and_timeout_replay(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'missing'}}, 'expires_at_ms': 10}
        task = inbox.enqueue(1, 'codex', envelope)
        assert inbox.claim('codex', 'worker', now_ms=11, runner_id='a') is None
        assert inbox.task_details(task)['status'] == 'CANCELLED'
        assert inbox.enqueue(1, 'codex', envelope, expired=True, target_runner='a') == task
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', envelope, expired=True, target_runner='b')


def test_review_safe_reclaim_is_scoped_to_generation(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        first = inbox.claim('codex', 'one', now_ms=100, lease_ms=10, runner_id='a')
        assert inbox.record_checkpoint_owner(first, runner_id='a', now_ms=101)
        assert inbox.requeue_expired(first, now_ms=111, actor='router', safe_reclaim=True)
        second = inbox.claim('codex', 'two', now_ms=112, lease_ms=10, runner_id='a')
        assert not inbox.quarantine_expired(second, now_ms=123, actor='router', reason='unknown', skip_checkpoint=True)
        assert inbox.requeue_expired(second, now_ms=123, actor='router', safe_reclaim=True)
        assert inbox.task_details(task)['status'] == 'READY'


def test_automatic_quarantine_rechecks_late_prestart_proof(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, lease_ms=10)
        assert not inbox.requeue_expired(claim, now_ms=111, actor='router', safe_reclaim=True)
        assert inbox.record_prestart_safe(claim, now_ms=111)
        assert not inbox.quarantine_expired(claim, now_ms=111, actor='router', reason='unknown', skip_checkpoint=True)
        assert inbox.requeue_expired(claim, now_ms=111, actor='router', safe_reclaim=True)
        assert inbox.task_details(task)['status'] == 'READY'


def test_redrive_samples_sla_clock_after_writer_reservation(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import agentbus.task_inbox as inbox_module

    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker')
        assert inbox.quarantine_claim(claim, actor='worker', reason='retry')
        now = [time.time()]
        deadline = (now[0] + 1) / 86400 + 2440587.5
        monkeypatch.setattr(inbox, '_source_expiry', lambda *args: (False, deadline))
        original = inbox._write
        def delayed(operation):
            def after_reservation():
                now[0] += 2
                return operation()
            return original(after_reservation)
        monkeypatch.setattr(inbox, '_write', delayed)
        monkeypatch.setattr(inbox_module, 'time', SimpleNamespace(time=lambda: now[0], monotonic=time.monotonic, sleep=time.sleep))
        assert not inbox.redrive_quarantined(task, actor='operator', reason='retry')
        assert inbox.task_details(task)['status'] == 'QUARANTINE'


@pytest.mark.parametrize('quarantine', [False, True])
def test_review_reclaim_samples_clock_inside_write(tmp_path, monkeypatch, quarantine):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, lease_ms=10)
        original = inbox._write
        clock = [0.105]
        monkeypatch.setattr('agentbus.task_inbox.time.time', lambda: clock[0])
        def delayed(operation):
            def locked():
                clock[0] = 0.111
                return operation()
            return original(locked)
        monkeypatch.setattr(inbox, '_write', delayed)
        if quarantine:
            assert inbox.quarantine_expired(claim, actor='router', reason='unknown')
        else:
            assert inbox.requeue_expired(claim, actor='router')


def test_claim_scan_retry_does_not_skip_rolled_back_cancellation(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    WaitStore(tmp_path).create(runner_id='other', producer_id='codex', chain_key='1', origin_event_id=1, predicate=WaitPredicate(), wait_id='other', timeout_hours=1)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'other'}}})
        cancelled = inbox.enqueue(2, 'codex', {'expires_at_ms': 10})
        eligible = inbox.enqueue(3, 'codex', {})
        original = inbox._source_expiry
        calls = []
        def flaky(event, recipient):
            calls.append(event)
            if event == 3 and calls.count(3) == 1:
                error = sqlite3.OperationalError('busy')
                error.sqlite_errorcode = sqlite3.SQLITE_BUSY
                raise error
            return original(event, recipient)
        monkeypatch.setattr(inbox, '_source_expiry', flaky)
        assert inbox.claim('codex', 'worker', now_ms=11, runner_id='codex').task_id == eligible
        assert calls.count(3) == 2 and calls.count(1) == 2
        assert inbox.task_details(cancelled)['status'] == 'CANCELLED'


def test_legacy_resume_rejects_other_inbox(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from agentbus.runner.wait_store import WaitStore
    wait = SimpleNamespace(wait_id='w', producer_id='codex', runner_id='runner',
                           intake_hint={'mode': 'task_inbox', 'inbox_path': 'other.db'})
    monkeypatch.setattr(WaitStore, '_load_strict', lambda *_: wait)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}}})
        assert inbox.claim('codex', 'worker', runner_id='runner') is None
        assert inbox.task_details(task)['status'] == 'READY'
        wait.intake_hint['inbox_path'] = str(tmp_path / 'inbox.db')
        assert inbox.claim('codex', 'worker', runner_id='runner').task_id == task


@pytest.mark.parametrize('relative', [True, False])
def test_legacy_resume_matching_hint_uses_workspace(tmp_path, monkeypatch, relative):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    path = workspace / '.agentbus' / 'inbox.db'
    hint = '.agentbus/inbox.db' if relative else str(path)
    WaitStore(workspace).create(runner_id='runner', producer_id='codex', chain_key='1',
                                origin_event_id=1, predicate=WaitPredicate(), wait_id='w',
                                timeout_hours=1, intake_hint={'mode': 'task_inbox', 'inbox_path': hint})
    monkeypatch.chdir(elsewhere)
    with TaskInbox(path, workspace=workspace) as inbox:
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}}})
        claim = inbox.claim('codex', 'worker', runner_id='runner')
        assert claim is not None and claim.task_id == task


def test_clock_recovery_undelivered_replaces_old_unknown_audit(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        assert inbox.claim('codex', 'first')
        inbox.recover_clock(actor='op', reason='first')
        now = int(time.time() * 1000)
        assert inbox.redrive_quarantined(task, now_ms=now, actor='op', reason='reconciled', reconciled_unknown_outcome=True)
        assert inbox.claim('codex', 'second', _deliver=False)
        inbox.recover_clock(actor='op', reason='second')
        assert inbox.redrive_quarantined(task, now_ms=int(time.time() * 1000), actor='op', reason='retry')


def test_pending_sla_survives_undelivered_requeue(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        first = inbox.claim('codex', 'worker', now_ms=100, runner_id='runner')
        assert inbox.defer_retry(first, now_ms=101, delay_ms=0)
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (False, 2_440_587.5))
        grant = inbox.claim('codex', 'worker', now_ms=102, lease_ms=10, runner_id='runner', reconcile_sla=True, _deliver=False)
        assert inbox.requeue_expired(grant, now_ms=112, actor='reaper')
        retry = inbox.claim('codex', 'worker', now_ms=113, runner_id='runner', reconcile_sla=True)
        assert retry.task_id == task


def test_legacy_delivered_poison_requires_reconciliation(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        inbox._conn.execute("UPDATE task_inbox SET status='POISON_QUARANTINE', delivered=1 WHERE task_id=?", (task,))
        assert not inbox.redrive_quarantined(task, now_ms=100, actor='op', reason='retry')
        assert inbox.redrive_quarantined(task, now_ms=100, actor='op', reason='reviewed', reconciled_unknown_outcome=True)


def test_v6_migration_preserves_pending_sla_through_undelivered_grant(tmp_path, monkeypatch):
    path = tmp_path / 'inbox.db'
    with TaskInbox(path) as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, runner_id='runner')
        assert inbox.defer_retry(claim, now_ms=101, delay_ms=0)
        grant = inbox.claim('codex', 'worker', now_ms=102, lease_ms=10, runner_id='runner', _deliver=False)
        assert inbox.requeue_expired(grant, now_ms=112, actor='reaper')
        inbox._conn.execute("UPDATE task_audit SET operation='requeue_expired', detail_json=? WHERE operation='claim_undelivered'", ('{\"outcome\":\"undelivered\"}',))
        inbox._conn.execute('ALTER TABLE task_inbox DROP COLUMN pending_sla_reconcile')
        inbox._conn.execute('PRAGMA user_version=6')
    with TaskInbox(path) as inbox:
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (False, 2_440_587.5))
        assert inbox.claim('codex', 'worker', now_ms=113, runner_id='runner', reconcile_sla=True).task_id == task


def test_legacy_resume_rechecks_expiry_after_wait_load(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from agentbus.runner.wait_store import WaitStore
    import agentbus.task_inbox as inbox_module

    current = [time.time()]
    wait = SimpleNamespace(wait_id='w', producer_id='codex', runner_id='runner', intake_hint=None)
    def load(*args):
        current[0] += 2
        return wait
    monkeypatch.setattr(WaitStore, '_load_strict', load)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}},
                                          'expires_at_ms': int((current[0] + 1) * 1000)})
        monkeypatch.setattr(inbox, '_check_clock', lambda now: now)
        monkeypatch.setattr(inbox_module.time, 'time', lambda: current[0])
        assert inbox.claim('codex', 'worker', runner_id='runner') is None
        assert inbox.task_details(task)['status'] == 'CANCELLED'


@pytest.mark.parametrize('source_open', [False, True])
def test_new_inbox_horizon_read_respects_restore_lock(tmp_path, monkeypatch, source_open):
    import agentbus.task_backup as backup
    from agentbus.store import EventStore

    store = EventStore(tmp_path, auto_prune=False)
    if not source_open:
        store.close()
    import agentbus.restore_lock as restore_lock

    original = backup._prune_horizon
    downgrade = restore_lock.downgrade_exclusive_restore_lock
    reads = []
    downgraded = []

    def observe_downgrade(fd):
        downgrade(fd)
        downgraded.append(True)

    monkeypatch.setattr(restore_lock, 'downgrade_exclusive_restore_lock', observe_downgrade)

    def observe(path, *, immutable=False):
        if immutable:
            assert not downgraded
        reads.append(immutable)
        return original(path, immutable=immutable)

    monkeypatch.setattr(backup, '_prune_horizon', observe)
    try:
        with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path):
            assert reads == [not source_open]
    finally:
        if source_open:
            store.close()


def test_new_inbox_horizon_excludes_source_writer_until_read(tmp_path, monkeypatch):
    import agentbus.task_backup as backup
    from agentbus.restore_lock import DatabaseLockedError
    from agentbus.source_connection import SourceLifetime
    from agentbus.store import EventStore

    store = EventStore(tmp_path, auto_prune=False)
    store.close()
    original = backup._prune_horizon
    def write_before_read(path, *, immutable=False):
        assert immutable
        with pytest.raises(DatabaseLockedError):
            SourceLifetime(tmp_path)
        return original(path, immutable=immutable)
    monkeypatch.setattr(backup, '_prune_horizon', write_before_read)
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox._initial_horizon == (0, 0, 0)


def test_legacy_resume_source_deadline_crosses_during_read_stays_held(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from agentbus.runner.wait_store import WaitStore
    import agentbus.task_inbox as inbox_module

    current = [time.time()]
    deadline = (current[0] + 1) / 86400 + 2440587.5
    monkeypatch.setattr(WaitStore, '_load_strict', lambda *_: SimpleNamespace(
        wait_id='w', producer_id='codex', runner_id='runner', intake_hint=None))
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}}})
        monkeypatch.setattr(inbox, '_check_clock', lambda now: now)
        monkeypatch.setattr(inbox_module.time, 'time', lambda: current[0])
        calls = [0]
        def expiry(*_):
            calls[0] += 1
            if calls[0] == 2:
                current[0] += 2
            return False, deadline
        monkeypatch.setattr(inbox, '_source_expiry', expiry)
        claim = inbox.claim('codex', 'worker', runner_id='runner', _deliver=False)
        assert claim is not None and claim.task_id == task
        assert calls[0] >= 2
        assert inbox.task_details(task)['status'] == 'CLAIMED'


@pytest.mark.parametrize('status', ['QUARANTINE', 'POISON_QUARANTINE', 'READY', 'SUCCESSOR'])
def test_delivery_reread_withholds_lost_ownership(tmp_path, monkeypatch, status):
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, _deliver=False)
        original = inbox._write
        def write_then_change(operation):
            result = original(operation)
            if status == 'SUCCESSOR':
                inbox._conn.execute("UPDATE task_inbox SET owner='successor',fence=fence+1 WHERE task_id=?", (claim.task_id,))
            else:
                inbox._conn.execute('UPDATE task_inbox SET status=?,owner=NULL,lease_until_ms=NULL WHERE task_id=?', (status, claim.task_id))
            return result
        monkeypatch.setattr(inbox, '_write', write_then_change)
        assert inbox._deliver_claim(claim, now_ms=101) is None
        row = inbox._conn.execute('SELECT status,owner,fence FROM task_inbox WHERE task_id=?', (claim.task_id,)).fetchone()
        if status == 'SUCCESSOR':
            assert tuple(row) == ('CLAIMED', 'successor', claim.fence + 1)
        else:
            assert row[0] == status
            if status == 'READY':
                monkeypatch.setattr(inbox, '_write', original)
                successor = inbox.claim('codex', 'successor', now_ms=102)
                assert successor is not None and successor.owner == 'successor' and successor.fence > claim.fence



def test_legacy_resume_rereads_cleared_source_after_wait(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from agentbus.runner.wait_store import WaitStore
    import agentbus.task_inbox as inbox_module

    current = [time.time()]
    deadline = (current[0] + 1) / 86400 + 2440587.5
    monkeypatch.setattr(WaitStore, '_load_strict', lambda *_: SimpleNamespace(wait_id='w', producer_id='codex', runner_id='runner', intake_hint=None))
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}}})
        monkeypatch.setattr(inbox, '_check_clock', lambda now: now)
        monkeypatch.setattr(inbox_module.time, 'time', lambda: current[0])
        calls = []
        def expiry(*_):
            calls.append(1)
            if len(calls) == 2:
                current[0] += 2
            return (False, None if len(calls) == 3 else deadline)
        monkeypatch.setattr(inbox, '_source_expiry', expiry)
        assert inbox.claim('codex', 'worker', runner_id='runner', _deliver=False) is not None
        assert len(calls) == 4


def test_legacy_delivered_quarantine_requires_reconciliation(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, lease_ms=10)
        assert inbox.quarantine_expired(claim, now_ms=111, actor='op', reason='expired')
        inbox._conn.execute("DROP TRIGGER IF EXISTS task_audit_no_update")
        inbox._conn.execute("UPDATE task_audit SET detail_json='{}' WHERE task_id=? AND operation='quarantine'", (task,))
        assert not inbox.redrive_quarantined(task, now_ms=112, actor='op', reason='retry')
        assert inbox.redrive_quarantined(task, now_ms=112, actor='op', reason='reviewed', reconciled_unknown_outcome=True)


def test_restore_redrive_cannot_reuse_older_claims_safe_audit(tmp_path):
    from agentbus.task_backup import _prepare_restored_inbox

    path = tmp_path / 'staged.db'
    with TaskInbox(path) as inbox:
        task = inbox.enqueue(1, 'codex', {})
        first = inbox.claim('codex', 'first')
        assert first is not None
        assert inbox.quarantine_claim(first, actor='first', reason='safe', unknown_outcome=False)
        assert inbox.redrive_quarantined(task, actor='op', reason='retry')
        second = inbox.claim('codex', 'second')
        assert second is not None and second.fence != first.fence
    _prepare_restored_inbox(path, actor='op', reason='restore', snapshot_timestamp='now', quarantine_active=True)
    with TaskInbox(path) as inbox:
        assert not inbox.redrive_quarantined(task, actor='op', reason='retry')
        assert inbox.redrive_quarantined(task, actor='op', reason='reviewed', reconciled_unknown_outcome=True)


def test_retract_rejects_foreign_inbox_claim(tmp_path):
    with TaskInbox(tmp_path / 'a.db') as first, TaskInbox(tmp_path / 'b.db') as second:
        first.enqueue(1, 'codex', {})
        second.enqueue(1, 'codex', {})
        foreign = first.claim('codex', 'worker', _deliver=False)
        local = second.claim('codex', 'worker', _deliver=False)
        assert foreign and local
        assert not second.retract_undelivered_grant(foreign)
        assert second.retract_undelivered_grant(local)
        assert second.task_details(local.task_id)['status'] == 'READY'


def test_latest_uncheckpointed_retry_supersedes_checkpoint(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task = inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=100, runner_id="runner")
        assert inbox.record_checkpoint_owner(claim, runner_id="runner", now_ms=101)
        assert inbox._checkpoint_retry(task, claim.fence)
        assert inbox.defer_retry(claim, now_ms=102, delay_ms=0)
        assert not inbox._checkpoint_retry(task, claim.fence)
        inbox.cancel_source_timeout(1, "codex")
        assert inbox.task_details(task)["status"] == "CANCELLED"


def test_deep_wait_json_is_ignored(tmp_path):
    from agentbus.runner.wait_store import WaitStore

    store = WaitStore(tmp_path)
    store.ensure_dir()
    store.path_for("deep").write_text("[" * 2000 + "]" * 2000)
    assert store.load("deep") is None
    assert store.list_waits() == []


def test_redrive_rejects_conflicting_runner(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'worker', {}, target_runner='one')
        claim = inbox.claim('worker', 'owner', runner_id='one')
        assert inbox.quarantine_claim(claim, actor='owner', reason='unknown', unknown_outcome=True)
        with pytest.raises(ValueError, match='conflicts'):
            inbox.redrive_quarantined(task, now_ms=int(time.time() * 1000), actor='op', reason='reviewed',
                                      reconciled_unknown_outcome=True, target_runner='two')
        assert inbox.task_details(task)['status'] == 'QUARANTINE'


def test_invalid_utf8_wait_is_ignored(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    store = WaitStore(tmp_path)
    store.ensure_dir()
    store.path_for("bad").write_bytes(b"\xff")
    store.create(runner_id="r", producer_id="r", chain_key="r", origin_event_id=1,
                 predicate=WaitPredicate(from_any=["sender"]), wait_id="good", timeout_hours=1)
    assert store.load("bad") is None
    assert [wait.wait_id for wait in store.list_waits()] == ["good"]


def test_claim_rejects_oversized_runner(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        with pytest.raises(ValueError):
            inbox.claim("worker", "owner", runner_id="x" * 501)


def test_redrive_preserves_legacy_resume_binding(tmp_path):
    with TaskInbox(tmp_path / "inbox.db", workspace=tmp_path) as inbox:
        envelope = {"topic": "okf/handoff", "payload": {"resume": {"wait_id": "legacy"}}}
        task = inbox.enqueue(1, "codex", envelope)
        inbox.enqueue(1, "codex", envelope, target_runner="one")
        inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE' WHERE task_id=?", (task,))
        with pytest.raises(ValueError, match="conflicts"):
            inbox.redrive_quarantined(task, now_ms=int(time.time() * 1000), actor="op", reason="checked",
                                      reconciled_unknown_outcome=True, target_runner="two")
        assert inbox.redrive_quarantined(task, now_ms=int(time.time() * 1000), actor="op", reason="checked",
                                         reconciled_unknown_outcome=True, target_runner="one")


def test_legacy_resume_replay_after_checkpoint_owner(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    WaitStore(tmp_path).create(runner_id='runner', producer_id='codex', chain_key='1',
                               origin_event_id=1, predicate=WaitPredicate(), wait_id='legacy', timeout_hours=1)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'legacy'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        claim = inbox.claim('codex', 'worker', runner_id='runner')
        assert inbox.enqueue(1, 'codex', envelope, target_runner='runner') == task
        assert inbox.record_checkpoint_owner(claim, runner_id='runner')
        assert inbox.enqueue(1, 'codex', envelope, target_runner='runner') == task
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', envelope, target_runner='other')
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'other'}}}, target_runner='runner')


def test_legacy_resume_first_replay_after_checkpoint(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    WaitStore(tmp_path).create(runner_id='runner', producer_id='codex', chain_key='1',
                               origin_event_id=1, predicate=WaitPredicate(), wait_id='legacy', timeout_hours=1)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'legacy'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        claim = inbox.claim('codex', 'worker', runner_id='runner')
        assert inbox.record_checkpoint_owner(claim, runner_id='runner')
        assert inbox.enqueue(1, 'codex', envelope, target_runner='runner') == task
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', envelope, target_runner='other')
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'other'}}}, target_runner='runner')


@pytest.mark.parametrize('operation', ['checkpoint_owner', 'redrive'])
def test_v7_migration_preserves_untargeted_delivery(tmp_path, operation):
    path = tmp_path / 'inbox.db'
    with TaskInbox(path) as inbox:
        task = inbox.enqueue(1, 'codex', {'body': 'direct'})
        inbox._conn.execute("UPDATE task_inbox SET target_runner='runner' WHERE task_id=?", (task,))
        inbox._audit(task, 1, 'worker', operation, {'runner_id': 'runner'})
        inbox._conn.execute('ALTER TABLE task_inbox DROP COLUMN delivery_target_runner')
        inbox._conn.execute('PRAGMA user_version=7')
    with TaskInbox(path) as inbox:
        assert inbox.enqueue(1, 'codex', {'body': 'direct'}) == task
        assert inbox._conn.execute('SELECT delivery_target_runner FROM task_inbox WHERE task_id=?', (task,)).fetchone()[0] is None


@pytest.mark.parametrize('case', ['missing', 'invalid', 'transient', 'other', 'deep', 'mismatch'])
def test_legacy_wait_disposition_and_capacity(tmp_path, monkeypatch, case):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    if case == 'other':
        WaitStore(tmp_path).create(runner_id='other', producer_id='codex', chain_key='1',
                                   origin_event_id=1, predicate=WaitPredicate(), wait_id='legacy', timeout_hours=1)
    if case == 'deep':
        store = WaitStore(tmp_path)
        store.ensure_dir()
        store.path_for('legacy').write_text('[' * 10000 + ']' * 10000)
    if case == 'mismatch':
        store = WaitStore(tmp_path)
        store.create(runner_id='runner', producer_id='codex', chain_key='1', origin_event_id=1,
                     predicate=WaitPredicate(), wait_id='different', timeout_hours=1)
        store.path_for('legacy').write_bytes(store.path_for('different').read_bytes())
    if case == 'transient':
        def unavailable(*args):
            raise OSError('temporarily unavailable')
        monkeypatch.setattr(WaitStore, '_load_strict', unavailable)
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        wait_id = '../invalid' if case == 'invalid' else 'legacy'
        task = inbox.enqueue(1, 'codex', {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': wait_id}}})
        ordinary = inbox.enqueue(2, 'codex', {}) if case == 'deep' else None
        claimed = inbox.claim('codex', 'worker', runner_id='runner')
        assert (claimed.task_id if claimed else None) == ordinary
        if case in ('missing', 'invalid', 'deep', 'mismatch'):
            assert inbox.task_details(task)['status'] == 'QUARANTINE'
            audit = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE task_id=? AND operation='quarantine'", (task,)).fetchone()
            assert json.loads(audit[0]) == {'reason': 'missing_wait', 'adapter_outcome': 'safe'}
            if case != 'deep':
                assert inbox.enqueue(2, 'codex', {}, max_depth=1) is not None
        else:
            assert inbox.task_details(task)['status'] == 'READY'
            assert inbox.enqueue(2, 'codex', {}, max_depth=1) is None


def test_fresh_inbox_initializes_before_restore_lock_downgrade(tmp_path, monkeypatch):
    from agentbus import restore_lock
    from agentbus.source_connection import SourceLifetime
    from agentbus.store import EventStore

    with EventStore(tmp_path, auto_prune=False):
        pass
    original = TaskInbox._initialize
    initialized = []
    downgrade = restore_lock.downgrade_exclusive_restore_lock

    def initialize(self, path):
        with pytest.raises(restore_lock.DatabaseLockedError):
            SourceLifetime(tmp_path)
        original(self, path)
        initialized.append(True)

    def observe(fd):
        assert initialized
        downgrade(fd)

    monkeypatch.setattr(TaskInbox, '_initialize', initialize)
    monkeypatch.setattr(restore_lock, 'downgrade_exclusive_restore_lock', observe)
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path):
        assert initialized
        source = SourceLifetime(tmp_path)
        source.close()


@pytest.mark.parametrize("envelope", [
    {"topic": "other", "payload": {"resume": {"wait_id": "missing"}}},
    {"topic": "okf/handoff", "payload": {"resume": {"value": 1}}},
])
def test_ordinary_resume_payload_is_opaque(tmp_path, envelope):
    with TaskInbox(tmp_path / "inbox.db", workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, "codex", envelope)
        assert inbox.claim("codex", "worker", runner_id="codex").task_id == task


def test_claim_rejects_whitespace_only_runner_id(tmp_path):
    with TaskInbox(tmp_path / "inbox.db", workspace=tmp_path) as inbox:
        t1 = inbox.enqueue(1, "codex", {"from": "agy", "to": "codex", "summary": "a"})
        t2 = inbox.enqueue(2, "codex", {"from": "agy", "to": "codex", "summary": "b"})
        for bad in ("", " ", "\t\n"):
            with pytest.raises(ValueError):
                inbox.claim("codex", "worker", runner_id=bad)
        generic = inbox.claim("codex", "worker-1", runner_id=None)
        assert generic is not None and generic.task_id == t1
        scoped = inbox.claim("codex", "worker-2", runner_id=" r-1 ")
        assert scoped is not None and scoped.task_id == t2
        assert inbox.record_checkpoint_owner(scoped, runner_id=" r-1 ")
        assert inbox.task_details(t2)["target_runner"] == " r-1 "


def test_claim_timeout_remains_expiry_eligible_after_legacy_binding(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'okf/handoff', 'expires_at_ms': 1, 'payload': {'resume': {'wait_id': 'w'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        assert inbox.claim('codex', 'worker', now_ms=1000) is None
        assert inbox.task_details(task)['status'] == 'CANCELLED'
        assert inbox.sla_expiry_eligible(1)
        assert inbox.enqueue(1, 'codex', envelope, target_runner='runner') == task
        assert inbox._conn.execute('SELECT operation FROM task_audit WHERE task_id=? ORDER BY audit_id DESC', (task,)).fetchone()[0] == 'legacy_resume_target'
        assert inbox.sla_expiry_eligible(1)


def test_delivery_reread_returns_latest_owned_lease(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(1, 'codex', {})
        claim = inbox.claim('codex', 'worker', now_ms=100, _deliver=False)
        original = inbox._write
        def write_then_extend(operation):
            result = original(operation)
            inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=90000 WHERE task_id=?', (claim.task_id,))
            return result
        monkeypatch.setattr(inbox, '_write', write_then_extend)
        delivered = inbox._deliver_claim(claim, now_ms=101)
        assert delivered is not None and delivered.lease_until_ms == 90000


def test_ordinary_resume_shaped_delivery_cannot_gain_legacy_target(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db', workspace=tmp_path) as inbox:
        envelope = {'topic': 'other', 'payload': {'resume': {'wait_id': 'w'}}}
        task = inbox.enqueue(1, 'codex', envelope)
        assert inbox.enqueue(1, 'codex', envelope) == task
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, 'codex', envelope, target_runner='runner')
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='legacy_resume_target'").fetchone()[0] == 0
        assert inbox.claim('codex', 'worker', runner_id='runner').task_id == task


def test_standalone_untargeted_resume_is_rejected_and_existing_row_quarantined(tmp_path):
    path = tmp_path / 'unmanaged' / 'inbox.db'
    with TaskInbox(path) as inbox:
        assert inbox.workspace is None
        envelope = {'topic': 'okf/handoff', 'payload': {'resume': {'wait_id': 'w'}}}
        with pytest.raises(ValueError, match='requires a workspace'):
            inbox.enqueue(1, 'codex', envelope)
        inbox._conn.execute("INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) VALUES(1,'codex',?,'READY',0)",
                            (json.dumps(envelope, sort_keys=True, separators=(',', ':')),))
        ordinary = inbox.enqueue(2, 'codex', {'topic': 'other', 'payload': {'resume': {'wait_id': 'w'}}})
        targeted = inbox.enqueue(3, 'codex', envelope, target_runner='runner')
        claim = inbox.claim('codex', 'worker', runner_id='runner')
        assert claim is not None and claim.task_id == ordinary
        targeted_claim = inbox.claim('codex', 'worker', runner_id='runner')
        assert targeted_claim is not None and targeted_claim.task_id == targeted
        assert inbox._conn.execute('SELECT status FROM task_inbox WHERE event_id=1').fetchone()[0] == 'QUARANTINE'
        audit = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='quarantine'").fetchone()
        assert json.loads(audit[0])['reason'] == 'missing_workspace'
