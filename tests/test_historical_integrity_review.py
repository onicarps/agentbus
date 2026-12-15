"""Regressions for retained review ordinals in assignment 63979."""

import hashlib
import json
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from dataclasses import replace

import pytest

from agentbus import task_backup, task_outbox, workspace_identity
from agentbus.store import EventStore
from agentbus.task_broker import TaskBroker
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending
from agentbus.task_shadow import verify_inbox_shadow_parity


def test_workspace_id_retry_requires_directory_sync(tmp_path, monkeypatch):
    sync = task_backup._fsync_directory
    observed = []

    def fail(directory):
        observed.append(getattr(directory, "path", directory))
        raise OSError("directory sync interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_fsync_directory", fail)
        for _ in range(2):
            with pytest.raises(OSError, match="sync interrupted"):
                workspace_identity.ensure_workspace_id(tmp_path)
    target = tmp_path / ".agentbus" / "workspace_id"
    winner = target.read_text().strip()
    assert observed == [target.parent, target.parent]
    assert workspace_identity.ensure_workspace_id(tmp_path) == winner
    sync(target.parent)


def test_concurrent_workspace_id_readers_share_published_identity(tmp_path, monkeypatch):
    from agentbus import task_shadow

    published, release = threading.Event(), threading.Event()
    publish = task_shadow._publish_noreplace

    def pause_after_publish(source, target):
        publish(source, target)
        published.set()
        assert release.wait(10)

    monkeypatch.setattr(task_shadow, "_publish_noreplace", pause_after_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        creator = pool.submit(workspace_identity.ensure_workspace_id, tmp_path)
        try:
            assert published.wait(10)
            reader = pool.submit(workspace_identity.ensure_workspace_id, tmp_path)
            with pytest.raises(TimeoutError):
                reader.result(timeout=0.3)
        finally:
            release.set()
        assert reader.result(timeout=10) == creator.result(timeout=10)
    assert (tmp_path / ".agentbus" / "workspace_id").stat().st_nlink == 1


@pytest.mark.parametrize("active", [10, 2000])
def test_authorization_looks_up_only_the_presented_claim(tmp_path, active):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        inbox.enqueue(1, "alice", {})
        capability = broker.claim(session, "alice", "worker")
        # Independent claimed tasks need not be minted through the broker to
        # expose a full-table authorization scan.
        inbox._conn.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms,owner,lease_until_ms) "
            "VALUES(?,'alice','{}','CLAIMED',0,'other',9999999999999)",
            ((event_id,) for event_id in range(2, active + 1)),
        )
        steps = []
        inbox._conn.set_progress_handler(lambda: steps.append(1) or 0, 1)
        try:
            assert broker._authorize(session, capability) == capability.claim
        finally:
            inbox._conn.set_progress_handler(None, 0)
        print(f"active={active} authorize_vm_steps={len(steps)}")
        assert len(steps) < 100
        steps.clear()
        inbox._conn.set_progress_handler(lambda: steps.append(1) or 0, 1)
        try:
            assert broker.renew(session, capability, lease_ms=60_000)
        finally:
            inbox._conn.set_progress_handler(None, 0)
        print(f"active={active} heartbeat_vm_steps={len(steps)}")
        assert len(steps) < 1000
        queries = []
        inbox._conn.set_trace_callback(queries.append)
        try:
            for caller, cap in (
                ("unknown", capability),
                (broker.open_session("alice"), capability),
                (session, replace(capability, claim_token="forged")),
                (session, replace(capability, claim=replace(capability.claim, fence=999))),
            ):
                with pytest.raises(PermissionError):
                    broker._authorize(caller, cap)
            assert queries == []
        finally:
            inbox._conn.set_trace_callback(None)
        # A foreign fence invalidates the token without an unrelated sweep.
        inbox._conn.execute("UPDATE task_inbox SET fence=fence+1 WHERE task_id=?",
                            (capability.claim.task_id,))
        with pytest.raises(PermissionError):
            broker._authorize(session, capability)
        assert capability.claim_token not in broker._claims


@pytest.mark.parametrize("terminal", [False, True])
@pytest.mark.parametrize("retained_body", [False, True])
def test_parity_expects_cancelled_only_for_terminal_delivery(tmp_path, signed_handoff, terminal, retained_body):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        payload = {"from": "agy", "to": "codex", "summary": "work"}
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        if terminal:
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?",
                                (event.event_id,))
            store._conn.commit()
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path) as inbox:
            if not retained_body:
                store._conn.execute("UPDATE inbox_outbox SET envelope_json=NULL")
            report = verify_inbox_shadow_parity(store._conn, inbox._conn)
            assert not any(vars(report).values())
            inbox._conn.execute("UPDATE task_inbox SET status=?", ("READY" if terminal else "CANCELLED",))
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).state_divergence == (
                (event.event_id, "codex"),
            )
            inbox._conn.execute("UPDATE task_inbox SET envelope_json='{}'")
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).digest_mismatch == (
                (event.event_id, "codex"),
            )


def test_parity_timeout_capture_eligibility_is_not_current_publication_status(tmp_path, signed_handoff):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        payload = {"from": "agy", "to": "codex", "summary": "work"}
        captured, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                    payload=payload, skip_rbac=True, skip_intercept=True)
        pending, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                   payload=payload, status="PENDING_APPROVAL",
                                   skip_rbac=True, skip_intercept=True)
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
        # A timeout must not excuse a capture for a different recipient.
        store._conn.execute(
            "INSERT INTO inbox_outbox SELECT event_id,'factory',envelope_json,envelope_digest,state "
            "FROM inbox_outbox WHERE event_id=?", (captured.event_id,),
        )
        store._conn.commit()
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            report = verify_inbox_shadow_parity(store._conn, inbox._conn)
            assert report.missing_capture == ()
            assert report.unexpected_capture == ((captured.event_id, "factory"),)
            assert (pending.event_id, "codex") not in report.missing_capture


@pytest.mark.parametrize("backlog", [2000, 30000])
@pytest.mark.parametrize("limit", [1, 1000])
def test_timeout_priority_does_not_scan_unrelated_or_delivered_history(tmp_path, backlog, limit):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        path = tmp_path / "inbox.db"
        body = json.dumps({"topic": "test/queue", "payload": {}})
        digest = hashlib.sha256(body.encode()).hexdigest()
        with TaskInbox(path) as inbox:
            inbox.enqueue(backlog + 10, "codex", {})
        store._conn.execute("BEGIN")
        store._conn.execute("INSERT INTO inbox_outbox VALUES(1,'codex',?,NULL,'PENDING')", (body,))
        store._conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        store._conn.executemany(
            "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
            "VALUES(?,'test','agy','2026-01-01','1.0','{}','TIMEOUT_FAILED')",
            ((event_id,) for event_id in range(2, backlog + 2)),
        )
        # Include both unrelated source timeouts and same-recipient delivered
        # receipts. Neither belongs in the pending priority scan.
        store._conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex',?,?,'DELIVERED')",
            ((event_id, body, digest) for event_id in range(2, backlog // 2 + 2)),
        )
        store._conn.execute("INSERT INTO inbox_outbox VALUES(?,'factory',?,NULL,'PENDING')",
                            (backlog + 3, body))
        store._conn.commit()
        steps = [0]

        def progress():
            steps[0] += 100
            return int(steps[0] > 100_000)

        store._conn.set_progress_handler(progress, 100)
        started = time.perf_counter()
        try:
            delivered = route_pending(store._conn, path, workspace=tmp_path,
                                      high_water_mark=1, limit=limit)
        finally:
            elapsed = time.perf_counter() - started
            store._conn.set_progress_handler(None, 0)
        print(f"unrelated_timeout_backlog={backlog} limit={limit} vm_steps={steps[0]} seconds={elapsed:.6f}")
        assert delivered == int(limit > 1)
        if limit == 1:
            assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        # A genuine timeout bypasses the full recipient even on a one-row page.
        store._conn.execute(
            "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
            "VALUES(?,'test','agy','2026-01-01','1.0','{}','PUBLISHED')", (backlog + 4,),
        )
        store._conn.execute("INSERT INTO inbox_outbox VALUES(?,'codex',?,NULL,'PENDING')",
                            (backlog + 4, body))
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (backlog + 4,))
        store._conn.commit()
        steps[0] = 0
        store._conn.set_progress_handler(progress, 100)
        try:
            assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        finally:
            store._conn.set_progress_handler(None, 0)
        assert steps[0] < 100_000
        with TaskInbox(path) as inbox:
            assert inbox._conn.execute(
                "SELECT status FROM task_inbox WHERE event_id=?", (backlog + 4,),
            ).fetchone()[0] == "CANCELLED"
            assert inbox.claim("codex", "worker").event_id == backlog + 10
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=1 AND recipient='codex'"
        ).fetchone()[0] == "PENDING"


def _remove_pending_timeout_schema(connection):
    for trigger in task_outbox._DESTINATION_TRIGGERS:
        connection.execute(f"DROP TRIGGER IF EXISTS {trigger}")
    for name in ("capture", "insert", "update", "delete"):
        connection.execute("DROP TRIGGER inbox_timeout_pending_" + name)
    connection.execute("DROP TABLE inbox_outbox_timeout_pending")
    connection.commit()


@pytest.mark.parametrize("pruned", [False, True])
def test_existing_terminal_capture_gains_pending_index_without_reinstall(tmp_path, pruned):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        path = tmp_path / "inbox.db"
        with TaskInbox(path) as inbox:
            inbox.enqueue(100, "codex", {})
        body = json.dumps({"topic": "test/queue", "payload": {}})
        store._conn.execute("INSERT INTO inbox_outbox VALUES(1,'codex',?,NULL,'PENDING')", (body,))
        store._conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        for event_id in (2, 3):
            store._conn.execute(
                "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload) "
                "VALUES(?,'test','agy','2026-01-01','1.0','{}')", (event_id,),
            )
            store._conn.execute("INSERT INTO inbox_outbox VALUES(?,'codex',?,NULL,'PENDING')",
                                (event_id, body))
        _remove_pending_timeout_schema(store._conn)
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
        if pruned:
            store._conn.execute("UPDATE inbox_outbox SET state='QUARANTINED_DETACHED' WHERE event_id=2")
            store._conn.execute("DELETE FROM events WHERE event_id=2")
            store._conn.execute("UPDATE inbox_outbox SET state='PENDING' WHERE event_id=2")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        assert [tuple(row) for row in store._conn.execute(
            "SELECT * FROM inbox_outbox_timeout_pending"
        )] == [("codex", 3)]
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_pending").fetchone()[0] == 0
        assert [tuple(row) for row in store._conn.execute(
            "SELECT * FROM inbox_outbox_terminal ORDER BY event_id"
        )] == [(2, "codex", "TIMEOUT_FAILED"), (3, "codex", "TIMEOUT_FAILED")]
        with TaskInbox(path) as inbox:
            assert [tuple(row) for row in inbox._conn.execute(
                "SELECT event_id,status FROM task_inbox WHERE event_id IN (2,3) ORDER BY event_id"
            )] == [(2, "CANCELLED"), (3, "CANCELLED")]


def test_pending_timeout_migration_and_status_changes_are_atomic(tmp_path):
    from agentbus.task_outbox import _ensure_terminal_capture

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        body = json.dumps({"topic": "test/queue", "payload": {}})
        store._conn.execute("INSERT INTO inbox_outbox VALUES(1,'codex',?,NULL,'PENDING')", (body,))
        store._conn.execute(
            "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload) "
            "VALUES(1,'test','agy','2026-01-01','1.0','{}')"
        )
        store._conn.commit()
        store._conn.execute("BEGIN")
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_pending").fetchone()[0] == 1
        store._conn.rollback()
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_pending").fetchone()[0] == 0
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
        store._conn.commit()
        _remove_pending_timeout_schema(store._conn)

        class InterruptedMigration:
            def execute(self, sql, *args):
                if "CREATE TRIGGER inbox_timeout_pending_capture" in sql:
                    raise sqlite3.OperationalError("migration interrupted")
                return store._conn.execute(sql, *args)

        with pytest.raises(sqlite3.OperationalError, match="migration interrupted"):
            _ensure_terminal_capture(InterruptedMigration())
        assert not store._conn.in_transaction
        assert not store._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='inbox_outbox_timeout_pending'"
        ).fetchone()
        _ensure_terminal_capture(store._conn)
        assert tuple(store._conn.execute("SELECT * FROM inbox_outbox_timeout_pending").fetchone()) == ("codex", 1)
        for state in ("QUARANTINED_DETACHED", "PENDING", "DELIVERED", "PENDING"):
            store._conn.execute(
                "UPDATE inbox_outbox SET state=?,envelope_digest=? WHERE event_id=1",
                (state, hashlib.sha256(body.encode()).hexdigest() if state == "DELIVERED" else None),
            )
            assert store._conn.execute(
                "SELECT count(*) FROM inbox_outbox_timeout_pending"
            ).fetchone()[0] == int(state == "PENDING")
        store._conn.execute("DELETE FROM inbox_outbox")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_pending").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_terminal").fetchone()[0] == 1


def test_parity_accepts_post_delivery_source_timeout(tmp_path, signed_handoff):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload={"from": "agy", "to": "codex", "summary": "work"},
                                 skip_rbac=True, skip_intercept=True)
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path) as inbox:
            inbox._conn.execute("UPDATE task_inbox SET status='CANCELLED'")
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).state_divergence
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
            assert not verify_inbox_shadow_parity(store._conn, inbox._conn).state_divergence
            store._conn.execute("DELETE FROM events WHERE event_id=?", (event.event_id,))
            store._conn.execute("INSERT OR IGNORE INTO inbox_outbox_terminal(event_id,recipient,status) VALUES (?,?,'TIMEOUT_FAILED')", (event.event_id, "codex"))
            assert not verify_inbox_shadow_parity(store._conn, inbox._conn).state_divergence


def test_workspace_id_fallback_and_permanent_hardlink_rejection(tmp_path, monkeypatch):
    import errno
    import os

    from agentbus import task_shadow

    def unsupported(source, target):
        raise OSError(errno.ENOTSUP, "unsupported")

    monkeypatch.setattr(task_shadow, "_publish_noreplace", unsupported)
    value = workspace_identity.ensure_workspace_id(tmp_path)
    target = tmp_path / ".agentbus" / "workspace_id"
    assert target.stat().st_nlink == 1
    assert workspace_identity.ensure_workspace_id(tmp_path) == value
    os.link(target, tmp_path / "extra-link")
    with pytest.raises(ValueError, match="private regular file"):
        workspace_identity.ensure_workspace_id(tmp_path)


def test_workspace_id_recovers_interrupted_fallback_link(tmp_path):
    import os

    value = workspace_identity.ensure_workspace_id(tmp_path)
    target = tmp_path / ".agentbus" / "workspace_id"
    alias = target.parent / ".workspace-id-interrupted"
    os.link(target, alias)
    info = alias.stat()
    marker = target.parent / ".workspace-id-link.pending.json"
    marker.write_text(json.dumps({"name": alias.name, "dev": info.st_dev, "ino": info.st_ino}))
    marker.chmod(0o600)
    assert workspace_identity.ensure_workspace_id(tmp_path) == value
    assert not alias.exists()
    assert target.stat().st_nlink == 1


def test_damaged_archive_manifest_isolated_by_checkpoint_identity(tmp_path):
    from dataclasses import asdict

    from agentbus.runner.loop import _recover_archived_checkpoint, _wake_digest
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(9, "topic", "a", "b", "summary", {}, "resume")
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-example"
    entry = archive / "0/turn.json"
    entry.parent.mkdir(parents=True)
    (archive / "manifest.json").write_text("{")
    checkpoint = tmp_path / ".agentbus/runs/runner/9/turn.json"
    body = {"runner_id": "other", "workspace_id": "workspace", "wake_digest": _wake_digest(wake),
            "wake": asdict(wake), "result": {"status": "ok", "summary": "done"},
            "scan_from_event_id": 0}
    entry.write_text(json.dumps(body))
    _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "runner")
    body["runner_id"] = "runner"
    entry.write_text(json.dumps(body))
    with pytest.raises(ValueError, match="matching checkpoint"):
        _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "runner")
    entry.write_text("{")
    # Unidentifiable archive damage is retained without blocking unrelated wakes.
    _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "runner")
    assert entry.read_text() == "{"
    (archive / "owner-0.json").write_text(json.dumps({"path": str(checkpoint)}))
    with pytest.raises(ValueError, match="matching checkpoint has damaged archive manifest"):
        _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "runner")
