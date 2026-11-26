"""Development regressions for expiry receipts, retention and restore fences."""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import store as store_module, task_backup
from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture


class OldDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime.now(timezone.utc) - timedelta(days=10)


def publish(store, **kwargs):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "notice fence"},
        skip_rbac=True, skip_intercept=True, **kwargs,
    )[0]


def queued_notice(workspace):
    bootstrap_workspace_identity(workspace)
    for producer in ("agy", "hitl"):
        enroll_identity(workspace, producer, capabilities=("message",), topics=("okf/handoff", "test"))
    set_policy_mode(workspace, "protected")
    with EventStore(workspace, auto_prune=False) as store:
        event = publish(store, status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        store._conn.execute("CREATE TRIGGER refuse BEFORE INSERT ON events "
                            "BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
        store._conn.commit()
        assert store.expire_pending() == [event.event_id]
        store._conn.execute("DROP TRIGGER refuse")
        store._conn.commit()
    return event.event_id


@pytest.mark.parametrize("difference", [
    "topic", "causation_id", "payload", "status", "rejected", "schema_version", "artifacts", "none",
])
def test_notice_duplicate_must_match_intent(tmp_path, difference, caplog):
    source = queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        intent = dict(store._conn.execute("SELECT * FROM hitl_expiry_notices").fetchone())
        fields = dict(topic="okf/handoff", producer_id="hitl", schema_version=intent["schema_version"],
                      payload=json.loads(intent["payload"]), causation_id=source,
                      idempotency_key=f"hitl-expiry-notice:{source}", skip_rbac=True, skip_intercept=True)
        if difference == "topic":
            fields["topic"] = "test"
        elif difference == "causation_id":
            fields["causation_id"] = source + 100
        elif difference == "payload":
            fields["payload"] = {**fields["payload"], "summary": "different signed event"}
        elif difference == "status":
            fields["status"] = "PENDING_APPROVAL"
            fields["pending_until"] = "2999-01-01T00:00:00Z"
        elif difference == "rejected":
            fields["status"] = "REJECTED"
        elif difference == "schema_version":
            fields["schema_version"] = "2.0"
        elif difference == "artifacts":
            fields["payload"] = {**fields["payload"], "artifacts": [
                {"type": "file_content", "name": "extra", "content": "signed extra"},
            ]}
        event, duplicate = store.publish(**fields)
        assert not duplicate and event.verification_status == "verified"
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM events ORDER BY event_id")]
        nonces = [tuple(row) for row in store._conn.execute("SELECT * FROM identity_nonces")]
        store._retry_expiry_notices()
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM events ORDER BY event_id")] == before
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM identity_nonces")] == nonces
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == int(difference != "none")
        assert not store._conn.in_transaction and store.verify_chain()["ok"]
        if difference != "none":
            assert "conflict" in caplog.text.lower()
    # The same conflict remains queued across a fresh connection.
    with EventStore(tmp_path, auto_prune=False) as store:
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == int(difference != "none")
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 2


@pytest.mark.parametrize("capture", [False, True])
@pytest.mark.parametrize("recovery", ["reject", "approve"])
def test_retention_keeps_unresolved_pending_prefix(tmp_path, monkeypatch, capture, recovery):
    with EventStore(tmp_path, auto_prune=False) as store:
        if capture:
            install_capture(store._conn, [("codex", "agy")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            first = publish(store, idempotency_key="first")
            pending = publish(store, status="PENDING_APPROVAL", pending_until="2999-01-01T00:00:00Z"
                              if recovery == "approve" else "2000-01-01T00:00:00Z", idempotency_key="pending")
            last = publish(store, idempotency_key="last")
        assert first.event_id < pending.event_id < last.event_id
        checkpoint = store._conn.execute("SELECT hash FROM events WHERE event_id=?", (first.event_id,)).fetchone()[0]
        # Both explicit rejection and deferred expiry must reject unavailable authority.
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "check_approve_rbac",
                          lambda *a, **k: (_ for _ in ()).throw(PermissionError("authority unavailable")))
            assert store.expire_pending() == []
            assert store.prune_expired() == 1
        assert [row[0] for row in store._conn.execute("SELECT event_id FROM events ORDER BY event_id")] == [pending.event_id, last.event_id]
        assert store._meta("checkpoint_hash") == checkpoint
        assert dict(store._conn.execute("SELECT name,value FROM counters"))["pending_approval"] == 1
        assert store.verify_chain()["ok"]
    with EventStore(tmp_path) as store:
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 2
        if recovery == "approve":
            monkeypatch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
            store.approve_event(pending.event_id, "operator")
        else:
            monkeypatch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
            assert store.expire_pending() == [pending.event_id]
        assert dict(store._conn.execute("SELECT name,value FROM counters"))["pending_approval"] == 0
        # A successful rejection's notice publish already runs retention.
        assert store.prune_expired() == (0 if recovery == "reject" else 2)
        assert store._conn.execute("SELECT count(*) FROM events WHERE event_id IN (?,?)",
                                   (pending.event_id, last.event_id)).fetchone()[0] == 0
        assert store.verify_chain()["ok"]


@pytest.mark.parametrize("damage", ["payload", "artifact", "delete"])
def test_notice_duplicate_is_reauthenticated_inside_ack_transaction(tmp_path, monkeypatch, damage):
    source = queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        intent = dict(store._conn.execute("SELECT * FROM hitl_expiry_notices").fetchone())
        notice, _ = store.publish(
            topic="okf/handoff", producer_id="hitl", schema_version=intent["schema_version"],
            payload=json.loads(intent["payload"]), causation_id=source,
            idempotency_key=f"hitl-expiry-notice:{source}", skip_rbac=True, skip_intercept=True,
        )
        original = store.publish

        def alter_after_lookup(**kwargs):
            result = original(**kwargs)
            assert result[1]
            if damage == "delete":
                store._conn.execute("DELETE FROM events WHERE event_id=?", (notice.event_id,))
            elif damage == "artifact":
                store._conn.execute("INSERT INTO artifacts(event_id,type,name,content_blob) "
                                    "VALUES(?,'file_content','extra','tamper')", (notice.event_id,))
            else:
                store._conn.execute("UPDATE events SET payload='{}' WHERE event_id=?", (notice.event_id,))
            store._conn.commit()
            return result

        monkeypatch.setattr(store, "publish", alter_after_lookup)
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        assert not store._conn.in_transaction


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_matching_duplicate_ack_survives_abrupt_restart(tmp_path, boundary):
    source = queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        intent = dict(store._conn.execute("SELECT * FROM hitl_expiry_notices").fetchone())
        store.publish(
            topic="okf/handoff", producer_id="hitl", schema_version=intent["schema_version"],
            payload=json.loads(intent["payload"]), causation_id=source,
            idempotency_key=f"hitl-expiry-notice:{source}", skip_rbac=True, skip_intercept=True,
        )
    program = """
import os, sys
from pathlib import Path
from agentbus.store import EventStore
with EventStore(Path(sys.argv[1]), auto_prune=False) as store:
    raw = store._conn
    class Crash:
        def __getattr__(self, name):
            return getattr(raw, name)
        def commit(self):
            ack = raw.in_transaction and not raw.execute("SELECT 1 FROM hitl_expiry_notices").fetchone()
            if ack and sys.argv[2] == "before_commit":
                os._exit(74)
            raw.commit()
            if ack:
                os._exit(74)
    store._conn = Crash()
    store._retry_expiry_notices()
raise RuntimeError("ACK crash boundary not reached")
"""
    child = subprocess.run([sys.executable, "-c", program, str(tmp_path), boundary],
                           capture_output=True, text=True, timeout=20)
    assert child.returncode == 74, child.stderr
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == int(boundary == "before_commit")
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='hitl'").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 2
        assert store.verify_chain()["ok"]


@pytest.mark.parametrize("failure", ["authority", "transition"])
def test_unrelated_publish_and_startup_keep_expiry_retry(tmp_path, monkeypatch, failure):
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            source = publish(store, status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        with monkeypatch.context() as patch:
            if failure == "authority":
                patch.setattr(store_module, "check_approve_rbac",
                              lambda *a, **k: (_ for _ in ()).throw(PermissionError("unavailable")))
            else:
                patch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
                store._conn.execute("CREATE TRIGGER refuse_transition BEFORE UPDATE OF status ON events "
                                    "WHEN OLD.status='PENDING_APPROVAL' "
                                    "BEGIN SELECT RAISE(ABORT,'transition unavailable'); END")
                store._conn.commit()
            assert store.expire_pending() == []
            unrelated = publish(store, idempotency_key="unrelated")
        assert store.get_event(source.event_id).status == "PENDING_APPROVAL"
        assert store.get_event(unrelated.event_id) is not None
    with EventStore(tmp_path) as store:
        assert store.get_event(source.event_id).status == "PENDING_APPROVAL"
        monkeypatch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
        if failure == "transition":
            store._conn.execute("DROP TRIGGER refuse_transition")
            store._conn.commit()
        assert store.expire_pending() == [source.event_id]
        assert store.get_event(source.event_id) is None  # post-notice retention
        assert store.verify_chain()["ok"]


def restore_fixture(workspace):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store, TaskInbox(path, workspace=workspace) as inbox:
        empty = task_backup.backup_paired_databases(store.db_path, path, workspace / "empty")
        event = publish(store)
        task_id = inbox.enqueue(event.event_id, "codex", {"work": "same"})
        ready = task_backup.backup_paired_databases(store.db_path, path, workspace / "ready")
        claim = inbox.claim("codex", "worker", now_ms=1000)
        assert claim is not None and claim.task_id == task_id
    return path, empty, ready, claim


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("cycles", [1, 3])
def test_restore_fence_survives_task_absence(tmp_path, cycles):
    path, empty, ready, stale = restore_fixture(tmp_path)
    for iteration in range(cycles):
        task_backup.restore_paired_databases(tmp_path, path, empty, actor="op", reason="remove task")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(stale.task_id) is None
            assert not inbox.complete(stale, now_ms=1001 + iteration * 5)
        task_backup.restore_paired_databases(tmp_path, path, ready, actor="op", reason="reinstate task")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            current = inbox.claim("codex", "worker", now_ms=1002 + iteration * 5)
            assert current is not None and current.task_id == stale.task_id
            assert not inbox.complete(stale, now_ms=1003 + iteration * 5)
            assert current.fence > stale.fence
            assert not inbox.renew(stale, lease_ms=60000, now_ms=1003 + iteration * 5)
            assert inbox.task_details(current.task_id)["status"] == "CLAIMED"
            assert inbox.renew(current, lease_ms=60000, now_ms=1003 + iteration * 5)
            stale = current
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.complete(current, now_ms=1004 + iteration * 5)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("step", ["remove", "reinstate"])
@pytest.mark.parametrize("boundary", [
    "ROLLBACK_DURABLE", "RESTORE_STAGED", "SWAPPING", "first_swap", "SWAPPED", "CLEANUP",
])
def test_restore_crash_recovery_retains_absent_task_fence(tmp_path, step, boundary):
    path, empty, ready, stale = restore_fixture(tmp_path)
    if step == "reinstate":
        task_backup.restore_paired_databases(tmp_path, path, empty, actor="op", reason="remove")
    program = """
import os, sys
from pathlib import Path
from agentbus import task_backup
workspace, snapshot = Path(sys.argv[1]), Path(sys.argv[2])
advance, replace = task_backup._advance_restore_journal, os.replace
def stop_at_phase(directory, journal, phase):
    result = advance(directory, journal, phase)
    if phase == sys.argv[3]:
        os._exit(74)
    return result
def stop_at_swap(source, target):
    replace(source, target)
    if sys.argv[3] == "first_swap" and Path(target) == workspace / ".agentbus" / "events.db":
        os._exit(74)
task_backup._advance_restore_journal = stop_at_phase
task_backup.os.replace = stop_at_swap
task_backup.restore_paired_databases(workspace, workspace / "inbox.db", snapshot, actor="op", reason="crash")
raise RuntimeError("restore crash boundary not reached")
"""
    snapshot = empty if step == "remove" else ready
    child = subprocess.run([sys.executable, "-c", program, str(tmp_path), str(snapshot), boundary],
                           capture_output=True, text=True, timeout=25)
    assert child.returncode == 74, child.stderr
    assert task_backup.recover_interrupted_restore(tmp_path, path)
    assert not task_backup.recover_interrupted_restore(tmp_path, path)
    with closing(sqlite3.connect(path)) as conn:
        tasks = conn.execute("SELECT fence FROM task_inbox WHERE task_id=?", (stale.task_id,)).fetchall()
        if not tasks:
            assert conn.execute("SELECT fence FROM task_restore_fences WHERE task_id=?",
                                (stale.task_id,)).fetchone()[0] >= stale.fence
        else:
            assert tasks[0][0] >= stale.fence
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.verify_chain()["ok"]
    # Removal, recovery and a subsequent older snapshot must not recycle a grant.
    task_backup.restore_paired_databases(tmp_path, path, empty, actor="op", reason="remove again")
    task_backup.restore_paired_databases(tmp_path, path, ready, actor="op", reason="reinstate again")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        current = inbox.claim("codex", stale.owner, now_ms=1002)
        assert current is not None and current.fence > stale.fence
        assert not inbox.complete(stale, now_ms=1003)
        assert not inbox.renew(stale, lease_ms=60000, now_ms=1003)
        assert inbox.complete(current, now_ms=1003)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_absent_fence_history_is_monotonic_and_included_in_backups(tmp_path):
    path, empty, ready, stale = restore_fixture(tmp_path)
    task_backup.restore_paired_databases(tmp_path, path, empty, actor="op", reason="remove")
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox._conn.execute("SELECT task_id,fence FROM task_restore_fences").fetchall()[0][:] == (stale.task_id, stale.fence)
        for statement in ("DELETE FROM task_restore_fences", "UPDATE task_restore_fences SET fence=0",
                          "UPDATE task_restore_fences SET task_id=task_id+1"):
            with pytest.raises(sqlite3.IntegrityError, match="restore fence history"):
                inbox._conn.execute(statement)
        absent = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "absent")
    # Verify the private snapshot independently, then exercise it as a restore input.
    with closing(sqlite3.connect(absent / "inbox.db.bak")) as conn:
        assert conn.execute("SELECT task_id,fence FROM task_restore_fences").fetchall() == [(stale.task_id, stale.fence)]
        assert conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
    task_backup.restore_paired_databases(tmp_path, path, absent, actor="op", reason="retained history")
    task_backup.restore_paired_databases(tmp_path, path, ready, actor="op", reason="reinstate")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        current = inbox.claim("codex", stale.owner, now_ms=1002)
        assert current is not None and current.fence > stale.fence
        assert not inbox.complete(stale, now_ms=1003)
        assert inbox.complete(current, now_ms=1003)


def test_pending_notice_requires_durable_journal_after_reopen(tmp_path, monkeypatch):
    from agentbus.store import DurableJournalRequiredError

    queued_notice(tmp_path)
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY")
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"
        store._conn.execute("PRAGMA journal_mode=MEMORY")
        with pytest.raises(DurableJournalRequiredError):
            store._require_durable_capture()
        store._conn.execute("PRAGMA journal_mode=DELETE")
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
