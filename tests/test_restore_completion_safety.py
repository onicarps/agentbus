"""Development regressions for assignment 64068, not independent certification."""

import json
import os
import sqlite3
import signal
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from agentbus import leases, sqlite_safety, task_backup
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending
from agentbus import restore_lock, task_outbox


def completed_pair(workspace, snapshot_state="READY"):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store:
        event, _ = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                 payload={"work": "immutable"}, skip_rbac=True)
        with TaskInbox(path, workspace=workspace) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"work": "immutable"})
            claim = inbox.claim("codex", "worker", now_ms=1000) if snapshot_state == "CLAIMED" else None
            backup = task_backup.backup_paired_databases(store.db_path, path, workspace / "backup")
            claim = claim or inbox.claim("codex", "worker", now_ms=1000)
            assert inbox.complete(claim, now_ms=1001)
            done = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
            audits = [dict(row) for row in inbox._conn.execute("SELECT * FROM task_audit")]
    return path, backup, task_id, done, audits


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("snapshot_state", ["READY", "CLAIMED"])
def test_restore_does_not_replay_live_completion(tmp_path, snapshot_state):
    path, backup, task_id, done, _ = completed_pair(tmp_path, snapshot_state)
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="recover")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        restored = inbox.task_details(task_id)
        assert restored["status"] == "QUARANTINE"
        assert restored["fence"] > done["fence"]
        assert inbox.claim("codex", "replacement", now_ms=1002) is None


def unbound_quarantine(workspace):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "adopt unbound"},
            skip_rbac=True, skip_intercept=True,
        )
        store._conn.execute(
            "INSERT INTO artifacts(event_id,type,name,content_blob) VALUES(?,'file_content','extra.txt','damaged')",
            (event.event_id,),
        )
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=workspace) == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == 0
        store._conn.execute("DELETE FROM artifacts WHERE event_id=?", (event.event_id,))
        store._conn.commit()
    with TaskInbox(path, workspace=workspace) as inbox:
        inbox.enqueue(event.event_id, "codex", {"wrong": True})
    return path, event.event_id


def test_adoption_binds_previously_unbound_destination(tmp_path, signed_handoff):
    path, event_id = unbound_quarantine(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="accept source")
        assert store._conn.execute(
            "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient='codex'",
            (event_id,),
        ).fetchone()[0] == str(path)
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
        store._conn.commit()
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered").fetchone()[0] == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker") is None
            assert inbox.list_tasks()[0]["status"] == "CANCELLED"


def test_lease_rejects_existing_unsafe_wal_before_schema(tmp_path, monkeypatch):
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as holder:
        assert holder.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        holder.execute("CREATE TABLE sentinel(value)")
        holder.commit()
        monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
        monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
        with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
            leases.LeaseStore(tmp_path)
        assert holder.execute("SELECT name FROM sqlite_master WHERE name='leases'").fetchone() is None


def test_lease_honors_busy_timeout_override(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "1234")
    with closing(leases.LeaseStore(tmp_path)) as store:
        assert store._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 1234


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("policy,expected", [
    ({}, "QUARANTINE"), ({"preserve_live_done": True}, "DONE"),
    ({"allow_completed_replay": True}, "READY"),
])
@pytest.mark.parametrize("snapshot_state", ["READY", "CLAIMED"])
@pytest.mark.parametrize("quarantine_active", [False, True])
def test_completion_policies_retain_immutable_evidence_across_repeated_restores(
    tmp_path, policy, expected, snapshot_state, quarantine_active,
):
    path, backup, task_id, done, audits = completed_pair(tmp_path, snapshot_state)
    expected = "QUARANTINE" if quarantine_active and expected == "READY" else expected
    for iteration in range(2):
        task_backup.restore_paired_databases(
            tmp_path, path, backup, actor="operator", reason=f"iteration {iteration}",
            quarantine_active=quarantine_active, **policy,
        )
        with TaskInbox(path, workspace=tmp_path) as inbox:
            row = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
            assert (row["task_id"], row["event_id"], row["recipient"], row["envelope_json"]) == (
                done["task_id"], done["event_id"], done["recipient"], done["envelope_json"],
            )
            assert row["status"] == expected
            assert row["owner"] is None and row["lease_until_ms"] is None
            assert row["fence"] > done["fence"]
            evidence = [dict(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")]
            expected_digest = next(proof["evidence_digest"] for proof in evidence
                                   if json.loads(proof["detail_json"]) == {"task": done, "audit": audits})
            decision = inbox._conn.execute(
                "SELECT actor,operation,detail_json FROM task_audit WHERE operation LIKE 'restore_%'"
            ).fetchone()
            assert decision["actor"] == "operator"
            detail = json.loads(decision["detail_json"])
            assert detail["reason"] == f"iteration {iteration}" and detail["exact_identity"]
            assert expected_digest in detail["evidence"]
            assert set(detail["evidence"]) <= {proof["evidence_digest"] for proof in evidence}
            for table, predicate in [
                ("task_restore_completions", "1"), ("task_audit", "operation LIKE 'restore_%'"),
            ]:
                for statement in [f"DELETE FROM {table} WHERE {predicate}",
                                  f"UPDATE {table} SET {'detail_json' if table == 'task_audit' else 'envelope_json'}='changed' WHERE {predicate}"]:
                    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                        inbox._conn.execute(statement)
                    inbox._conn.rollback()
            claim = inbox.claim("codex", "replacement", now_ms=1002 + iteration * 2)
            if expected == "READY":
                assert claim is not None and claim.fence > done["fence"]
                assert inbox.complete(claim, now_ms=1003 + iteration * 2)
            else:
                assert claim is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_cannot_overtake_live_worker_completion(tmp_path):
    path, backup, task_id, _, _ = completed_pair(tmp_path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        with pytest.raises(BlockingIOError):
            task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="race")
        assert inbox.task_details(task_id)["status"] == "DONE"
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="retry")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("mismatch", ["envelope_json", "event_id", "recipient"])
@pytest.mark.parametrize("policy", [{}, {"preserve_live_done": True}, {"allow_completed_replay": True}])
def test_restore_never_reinterprets_ambiguous_completion_identity(tmp_path, mismatch, policy):
    path, backup, task_id, _, _ = completed_pair(tmp_path)
    value = {"envelope_json": '{"different":true}', "event_id": 2, "recipient": "other"}[mismatch]
    with closing(sqlite3.connect(path)) as conn:
        conn.execute(f"UPDATE task_inbox SET {mismatch}=?", (value,))
        conn.commit()
    if policy:
        with pytest.raises(ValueError, match="ambiguous completed work identity"):
            task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="reconcile", **policy)
        assert task_backup.recover_interrupted_restore(tmp_path, path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(task_id)["status"] == "DONE"
            assert inbox._conn.execute(f"SELECT {mismatch} FROM task_inbox").fetchone()[0] == value
    else:
        task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="quarantine")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(task_id)["status"] == "QUARANTINE"
            decision = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='restore_quarantine_live_completed'").fetchone()
            assert not json.loads(decision[0])["exact_identity"]


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("phase,expected", [
    ("RESTORE_STAGED", "DONE"), ("SWAPPING", "DONE"), ("SWAPPED", "QUARANTINE"), ("CLEANUP", "QUARANTINE"),
])
def test_completion_policy_survives_interrupted_restore(tmp_path, monkeypatch, phase, expected):
    path, backup, task_id, done, _ = completed_pair(tmp_path)
    advance = task_backup._advance_restore_journal
    def interrupt(state, journal, target):
        if target == phase:
            raise OSError("injected restore interruption")
        return advance(state, journal, target)
    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_advance_restore_journal", interrupt)
        with pytest.raises(OSError, match="injected restore"):
            task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="interrupted")
    assert task_backup.recover_interrupted_restore(tmp_path, path)
    assert not task_backup.recover_interrupted_restore(tmp_path, path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == expected
        assert inbox.task_details(task_id)["fence"] >= done["fence"]
        assert inbox.claim("codex", "replacement", now_ms=1002) is None
        assert inbox._conn.execute("PRAGMA foreign_key_check").fetchall() == []


@pytest.mark.skipif(os.name == "nt", reason="requires SIGKILL and supported restore")
def test_completion_policy_survives_process_kill_after_swap(tmp_path):
    path, backup, task_id, _, _ = completed_pair(tmp_path)
    code = """
import os, signal, sys
from pathlib import Path
from agentbus import task_backup
advance = task_backup._advance_restore_journal
def kill(state, journal, phase):
    if phase == "SWAPPED":
        os.kill(os.getpid(), signal.SIGKILL)
    return advance(state, journal, phase)
task_backup._advance_restore_journal = kill
task_backup.restore_paired_databases(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]),
                                    actor="op", reason="killed restore")
"""
    result = subprocess.run([sys.executable, "-c", code, str(tmp_path), str(path), str(backup)],
                            capture_output=True, timeout=30)
    assert result.returncode == -signal.SIGKILL, result.stderr
    assert task_backup.recover_interrupted_restore(tmp_path, path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        assert inbox.claim("codex", "replacement", now_ms=1002) is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_cli_completion_options_and_exclusivity(tmp_path):
    from click.testing import CliRunner
    from agentbus.cli import main
    path, backup, _, _, _ = completed_pair(tmp_path)
    runner = CliRunner()
    prefix = ["task", "restore", "--workspace", str(tmp_path), "--inbox", str(path)]
    for extra in [["--preserve-live-done"], ["--allow-completed-replay"]]:
        assert runner.invoke(main, prefix + ["--recover"] + extra).exit_code == 2
    both = prefix + [str(backup), "--reason", "test", "--preserve-live-done", "--allow-completed-replay"]
    assert "mutually exclusive" in runner.invoke(main, both).output
    with pytest.raises(ValueError, match="mutually exclusive"):
        task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="invalid",
                                            preserve_live_done=True, allow_completed_replay=True)
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    result = runner.invoke(main, prefix + [str(backup), "--actor", "op", "--reason", "preserve", "--preserve-live-done"])
    assert result.exit_code == 0, result.output
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]["status"] == "DONE"
    result = runner.invoke(main, prefix + [str(backup), "--actor", "op", "--reason", "replay", "--allow-completed-replay"])
    assert result.exit_code == 0, result.output
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]["status"] == "READY"


@pytest.mark.parametrize("failure", ["reservation", "before_receipt", "after_receipt"])
def test_unbound_adoption_transaction_and_recovery(tmp_path, signed_handoff, monkeypatch, failure):
    path, event_id = unbound_quarantine(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        original_commit, original_write = task_outbox._commit, TaskInbox._write
        def commit(conn):
            row = conn.execute("SELECT token FROM inbox_outbox_adoption WHERE state='ADOPTING'").fetchone()
            if row:
                assert conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
                with closing(sqlite3.connect(store.db_path)) as observer:
                    assert observer.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
                    assert observer.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == 0
                raise OSError("injected reservation commit")
            return original_commit(conn)
        def write(inbox, operation):
            if operation.__name__ != "replace":
                return original_write(inbox, operation)
            with closing(sqlite3.connect(store.db_path)) as observer:
                assert observer.execute(
                    "SELECT d.inbox_path FROM inbox_outbox_destinations d JOIN inbox_outbox_adoption a USING(event_id,recipient)"
                ).fetchone() == (str(path),)
            if failure == "after_receipt":
                original_write(inbox, operation)
            raise OSError("injected inbox write")
        with monkeypatch.context() as patch:
            if failure == "reservation":
                patch.setattr(task_outbox, "_commit", commit)
            else:
                patch.setattr(TaskInbox, "_write", write)
            with pytest.raises(OSError, match="injected"):
                adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                  workspace=tmp_path, actor="op", reason="accept")
        expected = 0 if failure == "reservation" else 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == expected
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == expected
        assert not store._conn.in_transaction
        assert adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="accept")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1
            assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='adopt'").fetchone()[0] == 1
        assert not adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                     workspace=tmp_path, actor="op", reason="accept")


@pytest.mark.parametrize("expiry", ["status", "deadline", "pruned"])
def test_unbound_adoption_has_same_timeout_behavior_as_routing(tmp_path, signed_handoff, expiry):
    path, event_id = unbound_quarantine(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="accept")
        if expiry == "deadline":
            store._conn.execute("UPDATE events SET sla_cleared=0,sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event_id,))
        else:
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
            if expiry == "pruned":
                store._conn.execute("DELETE FROM events WHERE event_id=?", (event_id,))
        store._conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "late")
            if expiry == "deadline":
                assert claim is not None and claim.event_id == event_id
                assert inbox.list_tasks()[0]["status"] == "CLAIMED"
            else:
                assert claim is None
                assert inbox.list_tasks()[0]["status"] == "CANCELLED"
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered").fetchone()[0] == 0


def test_two_unbound_adopters_cannot_bind_different_destinations(tmp_path, signed_handoff):
    path, event_id = unbound_quarantine(tmp_path)
    other = tmp_path / "other.db"
    with TaskInbox(other, workspace=tmp_path) as inbox:
        inbox.enqueue(event_id, "codex", {"wrong": True})
    barrier = threading.Barrier(2)
    def adopt(target):
        with EventStore(tmp_path, auto_prune=False) as store:
            barrier.wait(timeout=10)
            try:
                return target, adopt_quarantined(store._conn, event_id, "codex", inbox_path=target,
                                                workspace=tmp_path, actor=target.stem, reason="race")
            except task_outbox.DeliveryDestinationConflict:
                return target, False
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(adopt, [path, other]))
    assert sum(result for _, result in results) == 1
    winner = next(target for target, result in results if result)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(winner)
    for target in (path, other):
        with TaskInbox(target, workspace=tmp_path) as inbox:
            assert inbox.list_tasks()[0]["fence"] == int(target == winner)


@pytest.mark.skipif(os.name == "nt", reason="requires SIGKILL")
def test_unbound_adoption_killed_after_receipt_replays_with_bound_destination(tmp_path, signed_handoff):
    path, event_id = unbound_quarantine(tmp_path)
    code = """
import os, signal, sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import adopt_quarantined
write = TaskInbox._write
def kill(self, operation):
    result = write(self, operation)
    if operation.__name__ == "replace":
        os.kill(os.getpid(), signal.SIGKILL)
    return result
TaskInbox._write = kill
workspace, path = Path(sys.argv[1]), Path(sys.argv[2])
with EventStore(workspace, auto_prune=False) as store:
    adopt_quarantined(store._conn, int(sys.argv[3]), "codex", inbox_path=path,
                      workspace=workspace, actor="op", reason="kill")
"""
    result = subprocess.run([sys.executable, "-c", code, str(tmp_path), str(path), str(event_id)],
                            capture_output=True, timeout=30)
    assert result.returncode == -signal.SIGKILL, result.stderr
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
        assert store._conn.execute("SELECT state FROM inbox_outbox_adoption").fetchone()[0] == "ADOPTING"
        assert adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="kill")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_tasks()[0]["fence"] == 1
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1


@pytest.mark.parametrize("safe", [False, True])
@pytest.mark.parametrize("mode", ["WAL", "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"])
def test_lease_journal_runtime_matrix_preserves_supported_modes(tmp_path, monkeypatch, safe, mode):
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as conn:
        conn.execute("CREATE TABLE sentinel(value)")
    connect = sqlite3.connect
    # Nonpersistent rollback PRAGMAs model a preconfigured connection, rather
    # than claiming SQLite persists MEMORY/OFF/TRUNCATE across opens.
    def configured(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.execute(f"PRAGMA journal_mode={mode}")
        return conn
    monkeypatch.setattr(leases.sqlite3, "connect", configured)
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: safe)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    if mode == "WAL" and not safe:
        with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
            leases.LeaseStore(tmp_path)
    else:
        with closing(leases.LeaseStore(tmp_path)) as store:
            monkeypatch.setattr(store, "_emit_lock_event", lambda **kwargs: None)
            assert store._conn.execute("PRAGMA journal_mode").fetchone()[0].upper() == mode
            resource = str(tmp_path / "resource")
            lease = store.lock_acquire(resource, "worker")
            assert lease["acquired"]
            assert store.lock_renew(resource, lease["lease_id"], "worker")["renewed"]
            assert store.lock_status(resource)["locked"]
            assert store.lock_release(resource, lease["lease_id"], "worker")["released"]
    fd = restore_lock.acquire_exclusive_restore_lock(tmp_path)
    restore_lock.release_restore_lock(fd)


@pytest.mark.parametrize("safe,windows,expected", [
    (True, False, "WAL"), (False, False, "DELETE"), (True, True, "MEMORY"), (False, True, "MEMORY"),
])
def test_fresh_lease_uses_event_writer_policy(tmp_path, monkeypatch, safe, windows, expected):
    from agentbus import store as event_store
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: safe)
    monkeypatch.setattr(event_store, "_sqlite_windows_defaults", lambda: windows)
    # This test exercises automatic policy selection, not the explicit CI and
    # development opt-in that permits WAL on an otherwise unsupported runtime.
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.delenv("AGENTBUS_SQLITE_JOURNAL", raising=False)
    monkeypatch.delenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", raising=False)
    with closing(leases.LeaseStore(tmp_path)) as store:
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0].upper() == expected
        assert store._conn.execute("PRAGMA busy_timeout").fetchone()[0] == (10000 if windows else 5000)


@pytest.mark.parametrize("operation", ["acquire", "renew", "release", "status"])
def test_lease_checks_changed_journal_before_each_write(tmp_path, monkeypatch, operation):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with closing(leases.LeaseStore(tmp_path)) as store:
        monkeypatch.setattr(store, "_emit_lock_event", lambda **kwargs: None)
        resource = str(tmp_path / "resource")
        lease = store.lock_acquire(resource, "worker")
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM leases")]
        with closing(sqlite3.connect(store.db_path)) as other:
            assert other.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
            monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
            with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
                if operation == "acquire":
                    store.lock_acquire(str(tmp_path / "second"), "worker")
                elif operation == "renew":
                    store.lock_renew(resource, lease["lease_id"], "worker")
                elif operation == "release":
                    store.lock_release(resource, lease["lease_id"], "worker")
                else:
                    store.lock_status(resource)
            assert not store._conn.in_transaction
            assert [tuple(row) for row in store._conn.execute("SELECT * FROM leases")] == before
            with pytest.raises(BlockingIOError):
                restore_lock.acquire_exclusive_restore_lock(tmp_path)


def test_lease_waits_for_busy_writer_and_preserves_restore_lock(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "2000")
    with closing(leases.LeaseStore(tmp_path)) as store:
        monkeypatch.setattr(store, "_emit_lock_event", lambda **kwargs: None)
        with closing(sqlite3.connect(store.db_path)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            begun, finished = threading.Event(), threading.Event()
            conn = store._conn
            class Observe:
                def __getattr__(self, name):
                    return getattr(conn, name)
                def execute(self, sql, *args):
                    if sql == "BEGIN IMMEDIATE":
                        begun.set()
                    return conn.execute(sql, *args)
            monkeypatch.setattr(store, "_conn", Observe())
            def acquire():
                try:
                    return store.lock_acquire(str(tmp_path / "resource"), "worker")
                finally:
                    finished.set()
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(acquire)
                try:
                    assert begun.wait(5)
                    assert not finished.wait(0.05)
                    with pytest.raises(BlockingIOError):
                        restore_lock.acquire_exclusive_restore_lock(tmp_path)
                finally:
                    writer.rollback()
                assert future.result(timeout=5)["acquired"]
            assert not conn.in_transaction


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restored_pending_source_cannot_recreate_absent_completed_task(tmp_path, signed_handoff):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload={"from": "agy", "to": "codex", "summary": "pending snapshot"},
                                 skip_rbac=True, skip_intercept=True)
        with TaskInbox(path, workspace=tmp_path):
            pass
        backup = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1000)
            assert inbox.complete(claim, now_ms=1001)
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="older pending source")
    with EventStore(tmp_path, auto_prune=False) as store:
        with pytest.raises(task_outbox.InboxConflict, match="conflict"):
            route_pending(store._conn, path, workspace=tmp_path)
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0] == "QUARANTINED_DETACHED"
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_tasks() == []
            assert inbox.claim("codex", "replacement", now_ms=1002) is None
            assert json.loads(inbox._conn.execute("SELECT detail_json FROM task_restore_completions").fetchone()[0])["task"]["task_id"] == claim.task_id


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("version", [2, 3])
def test_legacy_inbox_migration_retains_completion_evidence_and_protected_audit(tmp_path, version):
    path, backup, task_id, _, _ = completed_pair(tmp_path)
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="first restore")
    # Model a supported older schema version before the actual migration.
    with closing(sqlite3.connect(path)) as conn:
        for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND name GLOB 'task_*_audit_no_*'").fetchall():
            conn.execute(f'DROP TRIGGER "{name}"')
        conn.execute(f"PRAGMA user_version={version}")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            inbox._conn.execute("DELETE FROM task_audit WHERE operation='restore_quarantine_live_completed'")
        inbox._conn.rollback()
        assert inbox._conn.execute("SELECT count(*) FROM task_restore_completions").fetchone()[0] == 1
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="repeat after migration")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"


def test_legacy_unbound_adoption_reservation_is_bound_before_retry_receipt(tmp_path, signed_handoff, monkeypatch):
    path, event_id = unbound_quarantine(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("CREATE TRIGGER stop_ack BEFORE UPDATE OF state ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'stop ack'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="stop ack"):
            adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                              workspace=tmp_path, actor="op", reason="legacy retry")
        store._conn.execute("DROP TRIGGER stop_ack")
        store._conn.execute("DELETE FROM inbox_outbox_destinations")
        store._conn.commit()
        write = TaskInbox._write
        def observe(inbox, operation):
            if operation.__name__ == "replace":
                with closing(sqlite3.connect(store.db_path)) as observer:
                    assert observer.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone() == (str(path),)
            return write(inbox, operation)
        monkeypatch.setattr(TaskInbox, "_write", observe)
        assert adopt_quarantined(store._conn, event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="legacy retry")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_tasks()[0]["fence"] == 1


@pytest.mark.parametrize("value", ["", "0", "-1", "invalid"])
def test_lease_invalid_busy_override_uses_standard_default(tmp_path, monkeypatch, value):
    from agentbus.store import _sqlite_windows_defaults
    monkeypatch.setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", value)
    with closing(leases.LeaseStore(tmp_path)) as store:
        assert store._conn.execute("PRAGMA busy_timeout").fetchone()[0] == (10000 if _sqlite_windows_defaults() else 5000)


@pytest.mark.parametrize("override", [None, "0", "true", "1"])
def test_lease_unsafe_wal_override_is_explicit(tmp_path, monkeypatch, override):
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as holder:
        holder.execute("PRAGMA journal_mode=WAL")
        holder.execute("CREATE TABLE sentinel(value)")
        holder.commit()
        monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
        if override is None:
            monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
        else:
            monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", override)
        if override == "1":
            with closing(leases.LeaseStore(tmp_path)) as store:
                assert store._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        else:
            with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
                leases.LeaseStore(tmp_path)
            assert holder.execute("SELECT 1 FROM sqlite_master WHERE name='leases'").fetchone() is None


def test_lease_schema_failure_rolls_back_before_releasing_restore_lock(tmp_path, monkeypatch):
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as conn:
        conn.execute("CREATE TABLE sentinel(value)")
    connect = sqlite3.connect
    def fail_index(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_authorizer(lambda action, *rest: sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_CREATE_INDEX else sqlite3.SQLITE_OK)
        return conn
    with monkeypatch.context() as patch:
        patch.setattr(leases.sqlite3, "connect", fail_index)
        with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
            leases.LeaseStore(tmp_path)
    fd = restore_lock.acquire_exclusive_restore_lock(tmp_path)
    restore_lock.release_restore_lock(fd)
    with closing(connect(state / "events.db")) as observer:
        assert observer.execute("SELECT 1 FROM sqlite_master WHERE name='leases'").fetchone() is None
    with closing(leases.LeaseStore(tmp_path)) as store:
        assert store._conn.execute("SELECT count(*) FROM leases").fetchone()[0] == 0


def test_lease_checks_journal_again_under_schema_reservation(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    configure = leases.LeaseStore._configure_pragmas
    connections = []
    def switch(self, **kwargs):
        configure(self, **kwargs)
        conn = sqlite3.connect(self.db_path)
        connections.append(conn)
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
    monkeypatch.setattr(leases.LeaseStore, "_configure_pragmas", switch)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    try:
        with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
            leases.LeaseStore(tmp_path)
        assert connections[0].execute("SELECT 1 FROM sqlite_master WHERE name='leases'").fetchone() is None
    finally:
        for conn in connections:
            conn.close()
    fd = restore_lock.acquire_exclusive_restore_lock(tmp_path)
    restore_lock.release_restore_lock(fd)


def test_lease_policy_with_unmodified_system_sqlite_runtime(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as holder:
        holder.execute("PRAGMA journal_mode=WAL")
        holder.execute("CREATE TABLE sentinel(value)")
        holder.commit()
        env = dict(os.environ)
        env.pop("LD_LIBRARY_PATH", None)
        env.pop("AGENTBUS_ALLOW_UNSAFE_SQLITE", None)
        code = """
import json, sqlite3, sys
from pathlib import Path
from agentbus.leases import LeaseStore
from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError, sqlite_runtime_safe
result = {"version": sqlite3.sqlite_version, "safe": sqlite_runtime_safe()}
try:
    store = LeaseStore(Path(sys.argv[1]))
except UnsafeSQLiteRuntimeError:
    result["outcome"] = "refused"
else:
    store.close()
    result["outcome"] = "opened"
print(json.dumps(result))
"""
        result = subprocess.run([sys.executable, "-c", code, str(tmp_path)],
                                env=env, capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stderr
        report = json.loads(result.stdout)
        print("system SQLite lease policy:", report)
        assert report["outcome"] == ("opened" if report["safe"] else "refused")
        if not report["safe"]:
            assert holder.execute("SELECT 1 FROM sqlite_master WHERE name='leases'").fetchone() is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("policy", [{}, {"preserve_live_done": True}, {"allow_completed_replay": True}])
def test_completed_work_override_does_not_infer_cross_workspace_identity(tmp_path, policy):
    source, target = tmp_path / "source", tmp_path / "target"
    source.mkdir()
    target.mkdir()
    _, source_backup, _, _, _ = completed_pair(source)
    path, _, task_id, _, _ = completed_pair(target)
    if policy:
        with pytest.raises(ValueError, match="ambiguous completed work identity"):
            task_backup.restore_paired_databases(target, path, source_backup, actor="op", reason="different workspace",
                                                allow_cross_workspace_restore=True, **policy)
        assert task_backup.recover_interrupted_restore(target, path)
    else:
        task_backup.restore_paired_databases(target, path, source_backup, actor="op", reason="different workspace",
                                            allow_cross_workspace_restore=True)
        with TaskInbox(path, workspace=target) as inbox:
            assert inbox.task_details(task_id)["status"] == "QUARANTINE"


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_does_not_reuse_live_audit_identifiers(tmp_path):
    path, backup, _, _, audits = completed_pair(tmp_path)
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="audit identity")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        restored_ids = [row[0] for row in inbox._conn.execute("SELECT audit_id FROM task_audit WHERE operation LIKE 'restore%'")]
        assert min(restored_ids) > max(row["audit_id"] for row in audits)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_refuses_corrupt_retained_completion_evidence(tmp_path):
    path, backup, task_id, _, _ = completed_pair(tmp_path)
    task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="first restore")
    # Deliberate privileged corruption models damaged evidence, not an
    # authorization bypass or an ordinary API-supported update.
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TRIGGER task_restore_completions_no_update")
        conn.execute("UPDATE task_restore_completions SET evidence_digest='corrupt'")
        conn.commit()
    with pytest.raises(ValueError, match="invalid retained completion evidence"):
        task_backup.restore_paired_databases(tmp_path, path, backup, actor="op", reason="must refuse")
    assert task_backup.recover_interrupted_restore(tmp_path, path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        assert inbox.claim("codex", "replacement", now_ms=1002) is None
