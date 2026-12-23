"""Development regressions for the bounded 819289e review-safety assignment."""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from agentbus import sqlite_safety, store as store_module, task_backup, task_outbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
from agentbus.store import EventStore
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending


def publish(store, **kwargs):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "review safety"},
        skip_rbac=True, skip_intercept=True, **kwargs,
    )[0]


def conflicting_pair(workspace):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        with TaskInbox(path, workspace=workspace) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"conflicting": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=workspace)
    return path, event.event_id, task_id


def adopt(store, path, event_id):
    return adopt_quarantined(
        store._conn, event_id, "codex", inbox_path=path, workspace=store.workspace,
        actor="operator", reason="accept authenticated source",
    )


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("identity", ["exact", "task_only", "key_only"])
def test_adoption_cannot_replay_restore_completion(tmp_path, signed_handoff, identity, monkeypatch):
    path, event_id, task_id = conflicting_pair(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    # Model ambiguous live identities as well as an exact completion. Restore
    # must retain all three, and generic adoption is not reconciliation.
    with closing(sqlite3.connect(path)) as conn:
        if identity == "task_only":
            conn.execute("UPDATE task_inbox SET event_id=event_id+1000")
        elif identity == "key_only":
            conn.execute("UPDATE task_inbox SET task_id=task_id+1000")
            conn.execute("UPDATE task_audit SET task_id=task_id+1000")
        conn.commit()
    with TaskInbox(path, workspace=tmp_path) as inbox:
        claim = inbox.claim("codex", "worker")
        assert claim is not None and inbox.complete(claim)
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="restore")
    opened, evidence_reads = task_outbox._adopt_open_inbox, []

    def observe(*args, inbox, **kwargs):
        def authorize(action, table, column, db, trigger):
            if action == sqlite3.SQLITE_READ and table == "task_restore_completions":
                evidence_reads.append(inbox._conn.in_transaction)
            return sqlite3.SQLITE_OK
        inbox._conn.set_authorizer(authorize)
        try:
            return opened(*args, inbox=inbox, **kwargs)
        finally:
            inbox._conn.set_authorizer(None)

    monkeypatch.setattr(task_outbox, "_adopt_open_inbox", observe)
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(path, workspace=tmp_path) as inbox:
        before_task = inbox.task_details(task_id)
        before_audit = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_audit")]
        before_proof = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")]
        before_source = [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox")]
        before_binding = [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox_destinations")]
        assert before_task["status"] == "QUARANTINE" and before_proof
        assert not inbox.redrive_quarantined(task_id, now_ms=int(datetime.now(timezone.utc).timestamp()*1000),
                                            actor="op", reason="generic retry")
        with pytest.raises(ValueError, match="retained completion evidence"):
            adopt(store, path, event_id)
        assert inbox.task_details(task_id) == before_task
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_audit")] == before_audit
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")] == before_proof
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox")] == before_source
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox_destinations")] == before_binding
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        if inbox._conn.execute("SELECT 1 FROM sqlite_master WHERE name='task_adoption_receipts'").fetchone():
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 0
        assert evidence_reads and all(evidence_reads)
        assert inbox.claim("codex", "replacement") is None


@pytest.mark.parametrize("status", ["READY", "QUARANTINE"])
def test_ordinary_conflict_adoption_remains_claimable(tmp_path, signed_handoff, status):
    path, event_id, task_id = conflicting_pair(tmp_path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox._conn.execute("UPDATE task_inbox SET status=?", (status,))
    with EventStore(tmp_path, auto_prune=False) as store:
        assert adopt(store, path, event_id)
        assert not adopt(store, path, event_id)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        claim = inbox.claim("codex", "worker")
        assert claim is not None and claim.task_id == task_id
        assert inbox.complete(claim)
        assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("expired", [False, True])
def test_committed_adoption_receipt_retry_survives_restore_evidence(
    tmp_path, signed_handoff, monkeypatch, expired, sla_expiry_test_authorization,
):
    path, event_id, task_id = conflicting_pair(tmp_path)
    write = TaskInbox._write

    def interrupt(self, operation):
        result = write(self, operation)
        if operation.__name__ == "replace":
            raise OSError("lost source acknowledgement")
        return result

    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(TaskInbox, "_write", interrupt)
            with pytest.raises(OSError, match="lost source"):
                adopt(store, path, event_id)
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        claim = inbox.claim("codex", "worker")
        assert claim is not None and inbox.complete(claim)
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="restore")
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(path, workspace=tmp_path) as inbox:
        if expired:
            from agentbus.sla_authority import authorize
            with sla_expiry_test_authorization():
                authorize(store._conn, event_id, "restore-review-test")
                store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
                store._conn.commit()
        task = inbox.task_details(task_id)
        proof = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")]
        receipt = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_adoption_receipts")]
        assert task["status"] == "QUARANTINE" and proof and len(receipt) == 1
        assert adopt(store, path, event_id)
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='adopt'").fetchone()[0] == 1
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_adoption_receipts")] == receipt
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")] == proof
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        if not expired:
            assert inbox.task_details(task_id) == task
        assert inbox.claim("codex", "replacement") is None
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"


def queued_notice(workspace):
    bootstrap_workspace_identity(workspace)
    for producer in ("agy", "hitl"):
        enroll_identity(workspace, producer, capabilities=("message",), topics=("okf/handoff",))
    set_policy_mode(workspace, "protected")
    with EventStore(workspace, auto_prune=False) as store:
        event = publish(store, status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        store._conn.execute("CREATE TRIGGER block_notice BEFORE INSERT ON events "
                            "BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
        store._conn.commit()
        assert store.expire_pending() == [event.event_id]
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        store._conn.execute("DROP TRIGGER block_notice")
        store._conn.commit()
    return event.event_id


@pytest.mark.parametrize("failure", ["insert", "ack"])
def test_notice_and_intent_ack_rollback_together(tmp_path, failure):
    event_id = queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        before_events = [tuple(row) for row in store._conn.execute("SELECT * FROM events")]
        before_nonces = [tuple(row) for row in store._conn.execute("SELECT * FROM identity_nonces")]
        target = "INSERT ON events" if failure == "insert" else "DELETE ON hitl_expiry_notices"
        store._conn.execute(f"CREATE TRIGGER refuse BEFORE {target} "
                            "BEGIN SELECT RAISE(ABORT,'injected refusal'); END")
        store._conn.commit()
        store._retry_expiry_notices()
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM events")] == before_events
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM identity_nonces")] == before_nonces
        assert store._conn.execute("SELECT event_id FROM hitl_expiry_notices").fetchone()[0] == event_id
        assert not store._conn.in_transaction
        store._conn.execute("DROP TRIGGER refuse")
        store._conn.commit()
    with EventStore(tmp_path, auto_prune=False) as store:
        notices = store.poll("okf/handoff")["events"]
        assert len(notices) == 1 and notices[0]["verification_status"] == "verified"
        assert notices[0]["causation_id"] == event_id
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert store.verify_chain()["ok"]


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_notice_crash_and_startup_retention_do_not_duplicate(tmp_path, monkeypatch, boundary):
    event_id = queued_notice(tmp_path)
    program = """
import os, sys
from pathlib import Path
from agentbus.store import EventStore
with EventStore(Path(sys.argv[1]), auto_prune=False) as store:
    raw = store._conn
    class CrashAtNoticeCommit:
        def __getattr__(self, name):
            return getattr(raw, name)
        def commit(self):
            is_notice = raw.in_transaction and raw.execute(
                "SELECT 1 FROM events WHERE producer_id='hitl'").fetchone() is not None
            if is_notice and sys.argv[2] == 'before_commit':
                os._exit(74)
            raw.commit()
            if is_notice:
                os._exit(74)
    store._conn = CrashAtNoticeCommit()
    store._retry_expiry_notices()
raise RuntimeError('crash boundary not reached')
"""
    child = subprocess.run([sys.executable, "-c", program, str(tmp_path), boundary],
                           capture_output=True, text=True, timeout=20)
    assert child.returncode == 74, child.stderr
    committed = boundary == "after_commit"
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='hitl'").fetchone()[0] == int(committed)
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 1 + int(committed)
        assert store.verify_chain()["ok"]

    class AfterRetention(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(timezone.utc) + timedelta(days=14)

    # Use the real default startup pruning path, not deletion or a rewritten
    # event timestamp that would invalidate the chain/signatures.
    with monkeypatch.context() as patch:
        patch.setattr(store_module, "datetime", AfterRetention)
        with EventStore(tmp_path) as store:
            assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
            assert store.verify_chain()["ok"]
    with EventStore(tmp_path) as store:
        notices = store.poll("okf/handoff")["events"]
        assert len(notices) == (0 if committed else 1)
        if notices:
            assert notices[0]["causation_id"] == event_id
            assert notices[0]["verification_status"] == "verified"
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 2
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert store.verify_chain()["ok"]


def test_stale_notice_batch_cannot_publish_after_peer_ack_and_retention(tmp_path, monkeypatch):
    queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store, EventStore(tmp_path, auto_prune=False) as peer:
        original = store.publish
        calls = []

        def peer_wins(**kwargs):
            peer._retry_expiry_notices()
            notice = peer._conn.execute("SELECT event_id FROM events WHERE producer_id='hitl'").fetchone()
            assert notice is not None
            calls.append(notice[0])

            class AfterRetention(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime.now(timezone.utc) + timedelta(days=14)

            with monkeypatch.context() as patch:
                patch.setattr(store_module, "datetime", AfterRetention)
                assert peer.prune_expired() == 2
            # The older batch's event no longer exists for idempotency lookup.
            return original(**kwargs)

        monkeypatch.setattr(store, "publish", peer_wins)
        store._retry_expiry_notices()
        assert len(calls) == 1
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 2
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert not store._conn.in_transaction
        assert store.verify_chain()["ok"]


def test_retained_legacy_notice_is_acknowledged_without_republication(tmp_path):
    queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        intent = tuple(store._conn.execute("SELECT * FROM hitl_expiry_notices").fetchone())
        store._retry_expiry_notices()
        notice = dict(store._conn.execute("SELECT * FROM events WHERE producer_id='hitl'").fetchone())
        # Recreate the pre-upgrade crash state: committed notice plus intent.
        store._conn.execute("INSERT INTO hitl_expiry_notices VALUES(?,?,?)", intent)
        store._conn.commit()
        store._retry_expiry_notices()
        assert dict(store._conn.execute("SELECT * FROM events WHERE producer_id='hitl'").fetchone()) == notice
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 2
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert store.verify_chain()["ok"]


def test_startup_retention_preserves_unacknowledged_legacy_notice(tmp_path, monkeypatch):
    event_id = queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        row = store._conn.execute("SELECT * FROM hitl_expiry_notices").fetchone()
        # The old implementation committed publication separately from ACK.
        notice, _ = store.publish(
            topic="okf/handoff", producer_id="hitl", schema_version=row["schema_version"],
            payload=json.loads(row["payload"]), causation_id=event_id,
            idempotency_key=f"hitl-expiry-notice:{event_id}", skip_intercept=True, skip_rbac=True,
        )
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1

    class AfterRetention(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(timezone.utc) + timedelta(days=14)

    with monkeypatch.context() as patch:
        patch.setattr(store_module, "datetime", AfterRetention)
        with EventStore(tmp_path) as store:
            assert store.get_event(event_id) is None
            assert store.get_event(notice.event_id) is not None
            store._retry_expiry_notices()
            assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 2
            assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
            assert store.prune_expired() == 1
            assert store.verify_chain()["ok"]


def test_notice_retry_retains_intent_in_nondurable_journal(tmp_path):
    queued_notice(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("PRAGMA journal_mode=MEMORY").fetchone()[0] == "memory"
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='hitl'").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        assert not store._conn.in_transaction
        assert store._conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        store._retry_expiry_notices()
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='hitl'").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0


@pytest.mark.parametrize("modes", [("WAL", "WAL"), ("DELETE", "WAL"), ("WAL", "DELETE"), ("DELETE", "DELETE")])
@pytest.mark.parametrize("runtime", ["safe", "unsafe", "override"])
def test_backup_runtime_guard_precedes_both_live_reservations(tmp_path, monkeypatch, modes, runtime):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        events_path = store.db_path
        publish(store)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox.enqueue(1, "codex", {})
    for path_, mode in zip((events_path, path), modes):
        with closing(sqlite3.connect(path_)) as conn:
            assert conn.execute(f"PRAGMA journal_mode={mode}").fetchone()[0].upper() == mode
    monkeypatch.setattr(sqlite_safety.sqlite3, "sqlite_version_info",
                        (3, 51, 3) if runtime == "safe" else (3, 51, 2))
    if runtime == "override":
        monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    else:
        monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    connect, operations = task_backup._connect, []

    def observe(path_, **kwargs):
        conn = connect(path_, **kwargs)
        conn.set_authorizer(lambda action, arg1, arg2, db, trigger:
                            operations.append((Path(path_).name, action, arg1)) or sqlite3.SQLITE_OK)
        return conn

    monkeypatch.setattr(task_backup, "_connect", observe)
    destination = tmp_path / "backup"
    if modes[0] == "WAL" and runtime == "unsafe":
        with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError, match="WAL-reset"):
            task_backup.backup_paired_databases(events_path, path, destination)
        assert not any(action == sqlite3.SQLITE_TRANSACTION and operation == "BEGIN"
                       for _, action, operation in operations)
        assert not destination.exists()
        assert not list(tmp_path.glob(".agentbus-backup-*"))
    elif modes != ("WAL", "WAL"):
        with pytest.raises(ValueError, match="requires WAL"):
            task_backup.backup_paired_databases(events_path, path, destination)
        assert not any(action == sqlite3.SQLITE_TRANSACTION and operation == "BEGIN"
                       for _, action, operation in operations)
        assert not destination.exists()
        assert not list(tmp_path.glob(".agentbus-backup-*"))
    else:
        task_backup.backup_paired_databases(events_path, path, destination)
        assert task_backup.validate_paired_backup(destination)["manifest_version"] == 2
        assert {name for name, action, operation in operations
                if action == sqlite3.SQLITE_TRANSACTION and operation == "BEGIN"} == {"events.db", "inbox.db"}


def test_backup_rechecks_runtime_if_journal_changes_after_preflight(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        events_path = store.db_path
        publish(store)
    with TaskInbox(path, workspace=tmp_path):
        pass
    for db_path in (events_path, path):
        with closing(sqlite3.connect(db_path)) as conn:
            assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    monkeypatch.setattr(sqlite_safety.sqlite3, "sqlite_version_info", (3, 51, 3))
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    connect, switched = task_backup._connect, []

    class SwitchBeforeReservation:
        def __init__(self, conn):
            self.conn = conn
        def __getattr__(self, name):
            return getattr(self.conn, name)
        def execute(self, sql, *args):
            if sql.upper() == "BEGIN IMMEDIATE" and not switched:
                monkeypatch.setattr(sqlite_safety.sqlite3, "sqlite_version_info", (3, 51, 2))
                switched.append(True)
            return self.conn.execute(sql, *args)

    def race(path_, **kwargs):
        conn = connect(path_, **kwargs)
        return SwitchBeforeReservation(conn) if path_ == events_path and not kwargs.get("readonly") else conn

    monkeypatch.setattr(task_backup, "_connect", race)
    with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
        task_backup.backup_paired_databases(events_path, path, tmp_path / "backup")
    assert switched
    assert not (tmp_path / "backup").exists()
    assert not list(tmp_path.glob(".agentbus-backup-*"))


def test_concurrent_same_adoption_is_idempotent(tmp_path, signed_handoff, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import threading

    path, event_id, _ = conflicting_pair(tmp_path)
    barrier = threading.Barrier(2)
    original_commit = task_outbox._commit
    local = threading.local()

    def pause_after_reservation(conn):
        original_commit(conn)
        if not getattr(local, 'paused', False):
            row = conn.execute('SELECT state FROM inbox_outbox_adoption WHERE event_id=?', (event_id,)).fetchone()
            if row and row[0] == 'ADOPTING':
                local.paused = True
                barrier.wait(timeout=20)

    monkeypatch.setattr(task_outbox, '_commit', pause_after_reservation)

    def run():
        with EventStore(tmp_path, auto_prune=False) as store:
            return adopt(store, path, event_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run) for _ in range(2)]
        assert sorted(f.result(timeout=30) for f in futures) == [False, True]
