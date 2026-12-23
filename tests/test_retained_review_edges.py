"""Failure, retry, restore preflight and physical-runtime follow-ups for 64088."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timezone

import pytest

from agentbus import task_backup, task_inbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


def setup_delivery(workspace, store):
    bootstrap_workspace_identity(workspace)
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))
    install_capture(store._conn, [("codex", "agy")])
    return store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                         payload={"from": "agy", "to": "codex", "summary": "work"},
                         skip_rbac=True, skip_intercept=True)[0]


def test_claim_clock_error_rolls_back_scan_cancellations(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {"expires_at_ms": 1000})
        inbox.enqueue(2, "codex", {})
        before = [tuple(r) for r in inbox._conn.execute("SELECT * FROM task_inbox")]
        audit_before = [tuple(r) for r in inbox._conn.execute("SELECT * FROM task_audit")]
        jumped = []
        clock = [1.0]
        monkeypatch.setattr(task_inbox.time, "time", lambda: clock[0])
        def jump(*args, **kwargs):
            jumped.append(True)
            clock[0] += 1000
            return False, None
        monkeypatch.setattr(inbox, "_source_expiry", jump)
        with pytest.raises(ValueError, match="unhealthy"):
            inbox.claim("codex", "worker")
        assert [tuple(r) for r in inbox._conn.execute("SELECT * FROM task_inbox")] == before
        assert jumped
        assert [tuple(r) for r in inbox._conn.execute("SELECT * FROM task_audit")] == audit_before
        assert not inbox._conn.in_transaction


@pytest.mark.parametrize("explicit", [False, True])
def test_claim_source_deadline_stays_held_after_source_read(tmp_path, monkeypatch, explicit):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = setup_delivery(tmp_path, store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        store._conn.execute("UPDATE events SET sla_cleared=0,sla_deadline='1970-01-01T00:00:01Z' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            clock = [0.9]
            monkeypatch.setattr(task_inbox.time, "time", lambda: clock[0])
            connect = sqlite3.connect
            class SourceRead:
                def __init__(self, conn):
                    self.conn = conn
                def __getattr__(self, name):
                    return getattr(self.conn, name)
                def execute(self, sql, *args):
                    cursor = self.conn.execute(sql, *args)
                    if "FROM inbox_outbox_destinations d" not in sql:
                        return cursor
                    class Lookup:
                        def fetchone(self):
                            result = cursor.fetchone()
                            clock[0] = 1.1
                            return result
                    return Lookup()
            monkeypatch.setattr(task_inbox.sqlite3, "connect", lambda *a, **kw: SourceRead(connect(*a, **kw)))
            claim = inbox.claim("codex", "worker", now_ms=900 if explicit else None)
            status = inbox.task_details(1)["status"]
            assert claim is not None
            assert claim.lease_until_ms == (60_900 if explicit else 61_100)
            assert status == "CLAIMED"
            assert status != "CANCELLED"


def test_physical_unsafe_event_writer_rejects_external_wal_switch(tmp_path, monkeypatch):
    # The parent runs with patched SQLite. The child deliberately uses the
    # installed system library, not a mocked version predicate.
    program = """
import os, sqlite3, subprocess, sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.sqlite_safety import sqlite_runtime_safe, UnsafeSQLiteRuntimeError
print('physical SQLite', sqlite3.sqlite_version, flush=True)
if sqlite_runtime_safe():
    sys.exit(77)
workspace = Path(sys.argv[1])
with EventStore(workspace, auto_prune=False) as store:
    env = {**os.environ, 'LD_LIBRARY_PATH': sys.argv[2]}
    subprocess.run([sys.executable, '-c',
        "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); mode=c.execute('PRAGMA journal_mode=WAL').fetchone()[0]; c.close(); assert mode=='wal'",
        str(store.db_path)], env=env, check=True, timeout=20)
    try:
        store.publish(topic='test', producer_id='test', schema_version='1.0', payload={}, skip_rbac=True)
    except UnsafeSQLiteRuntimeError:
        print('external WAL refused before event commit', flush=True)
    else:
        raise AssertionError('unsafe WAL write accepted')
    assert not store._conn.in_transaction
    assert store._conn.execute('SELECT count(*) FROM events').fetchone()[0] == 0
"""
    patched_library = os.environ.get("LD_LIBRARY_PATH", "")
    if not patched_library:
        pytest.skip("requires a separate patched runtime for external WAL writer")
    monkeypatch.setenv("PYTHONOPTIMIZE", "1")
    env = {k: v for k, v in os.environ.items()
           if k not in ("LD_LIBRARY_PATH", "AGENTBUS_ALLOW_UNSAFE_SQLITE", "PYTHONOPTIMIZE")}
    env["AGENTBUS_SQLITE_JOURNAL"] = "DELETE"
    result = subprocess.run([sys.executable, "-c", program, str(tmp_path), patched_library],
                            env=env, capture_output=True, text=True, timeout=40)
    print(result.stdout)
    if result.returncode == 77:
        pytest.skip("installed physical system SQLite is already patched")
    assert result.returncode == 0, result.stdout + result.stderr


def test_real_notice_rejection_does_not_starve_later_notice(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("CREATE TABLE hitl_expiry_notices(event_id INTEGER PRIMARY KEY, schema_version TEXT NOT NULL, payload TEXT NOT NULL)")
        store._conn.executemany(
            "INSERT INTO hitl_expiry_notices VALUES(?,'1.0',?)",
            ((n, json.dumps({"from": "hitl", "to": "codex", "summary": f"notice {n}"})) for n in range(1, 102)),
        )
        store._conn.execute("CREATE TRIGGER reject_old_notice BEFORE INSERT ON events WHEN NEW.causation_id<=100 BEGIN SELECT RAISE(ABORT,'permanent rejection'); END")
        store._conn.commit()
        assert store.poll("okf/handoff")["events"] == []
    with EventStore(tmp_path, auto_prune=False) as store:
        notices = store.poll("okf/handoff")["events"]
        assert len(notices) == 1 and notices[0]["causation_id"] == 101
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 100
        store._conn.execute("DROP TRIGGER reject_old_notice")
        store._conn.commit()
        assert len(store.poll("okf/handoff", limit=200)["events"]) == 101
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0


def test_one_sla_notice_rejection_does_not_block_other_expiry(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        events = [store.publish(topic="test/work", producer_id="test", schema_version="1.0",
                                payload={"n": n}, sla_timeout_minutes=1, skip_rbac=True)[0] for n in range(2)]
        store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z'")
        store._conn.execute(f"CREATE TRIGGER reject_first_notice BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' AND NEW.causation_id={events[0].event_id} BEGIN SELECT RAISE(ABORT,'first notice unavailable'); END")
        store._conn.commit()
        assert len(store.poll("okf/dead-letter")["events"]) == 1
        assert store.get_event(events[0].event_id).status == "PUBLISHED"
        assert store.get_event(events[1].event_id).status == "TIMEOUT_FAILED"
        # Explicit callers still receive the original error and atomic rollback.
        with pytest.raises(sqlite3.IntegrityError, match="first notice unavailable"):
            store.expire_sla_breaches()


def test_poll_does_not_swallow_unexpected_sla_programming_error(tmp_path, monkeypatch):
    with EventStore(tmp_path, auto_prune=False) as store:
        store.publish(topic="test/work", producer_id="test", schema_version="1.0",
                      payload={}, sla_timeout_minutes=1, skip_rbac=True)
        store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z'")
        store._conn.commit()
        def broken(**kwargs):
            raise LookupError("unexpected programming error")
        monkeypatch.setattr(store, "publish", broken)
        with pytest.raises(LookupError, match="unexpected programming"):
            store.poll("test/work")


@pytest.mark.parametrize("terminal", [False, True])
def test_backup_checks_adoption_receipt_digest(tmp_path, terminal):
    from agentbus.task_inbox import InboxConflict
    from agentbus.task_outbox import adopt_quarantined
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = setup_delivery(tmp_path, store)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"conflict": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=tmp_path)
        if terminal:
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
            store._conn.commit()
        assert adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="adopt")
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "valid")
        task_backup.validate_paired_backup(snapshot)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox._conn.execute("UPDATE task_adoption_receipts SET digest='corrupt'")
            inbox._conn.commit()
        with pytest.raises(ValueError, match="adoption receipt"):
            task_backup.backup_paired_databases(store.db_path, path, tmp_path / "invalid")
        assert not (tmp_path / "invalid").exists()


@pytest.mark.skipif(os.name == "nt", reason="native Windows restore must refuse")
def test_inconsistent_backup_refused_again_before_live_restore_swap(tmp_path):
    path, snapshot = tmp_path / "inbox.db", tmp_path / "backup"
    with EventStore(tmp_path, auto_prune=False) as store:
        setup_delivery(tmp_path, store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        task_backup.backup_paired_databases(store.db_path, path, snapshot)
        event_path = store.db_path
    with closing(sqlite3.connect(snapshot / "inbox.db.bak")) as conn:
        conn.execute("UPDATE task_inbox SET envelope_json='{}'")
        conn.commit()
    manifest_path = snapshot / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["checksums"]["inbox.db"] = hashlib.sha256((snapshot / "inbox.db.bak").read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest))
    before = [p.read_bytes() for p in (event_path, path)]
    with pytest.raises(ValueError, match="receipt"):
        task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="reject inconsistent pair")
    assert [p.read_bytes() for p in (event_path, path)] == before
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.parametrize("state", ["READY", "CLAIMED", "DONE", "CANCELLED"])
@pytest.mark.parametrize("pruned", [False, True])
def test_valid_delivery_receipts_remain_backuppable(tmp_path, monkeypatch, state, pruned):
    from agentbus import store as store_module
    class OldClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2000, 1, 1, tzinfo=timezone.utc)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            if pruned:
                patch.setattr(store_module, "datetime", OldClock)
            event = setup_delivery(tmp_path, store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if state in ("CLAIMED", "DONE"):
                claim = inbox.claim("codex", "worker")
                assert claim
                if state == "DONE":
                    assert inbox.complete(claim)
            elif state == "CANCELLED":
                inbox.cancel_source_timeout(event.event_id, "codex")
        if pruned:
            assert store.prune_expired() == 1
            assert store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0] is None
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
        assert task_backup.validate_paired_backup(snapshot)["snapshot_generation_id"]


def test_ack_retry_keeps_lease_but_cannot_reclaim_after_expiry(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = setup_delivery(tmp_path, store)
        store._conn.execute("CREATE TRIGGER reject_ack BEFORE UPDATE OF state ON inbox_outbox WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'lost ACK'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="lost ACK"):
            route_pending(store._conn, path, workspace=tmp_path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1000, lease_ms=10)
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        store._conn.execute("DROP TRIGGER reject_ack")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(claim.task_id)["status"] == "CLAIMED"
            assert inbox.requeue_expired(claim, now_ms=1010, actor="sweeper")
            assert inbox.claim("codex", "replacement", now_ms=1011) is None
            assert not inbox.complete(claim, now_ms=1011)
