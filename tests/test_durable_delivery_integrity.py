"""Development regressions for stale writers and interrupted terminal delivery."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing

import pytest

from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore, STATUS_PENDING
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending


def _prepare_identity(workspace):
    bootstrap_workspace_identity(workspace)
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))


def _publish(store, **options):
    return store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                         payload={"from": "agy", "to": "codex", "summary": "bounded work"},
                         skip_rbac=True, skip_intercept=True, **options)[0]


@pytest.mark.parametrize("journal", ["MEMORY", "OFF"])
@pytest.mark.parametrize("operation", ["publish", "approve"])
@pytest.mark.parametrize("late_install", [False, True])
def test_capture_installation_cannot_leave_unsafe_python_publisher(tmp_path, monkeypatch, journal, operation, late_install):
    _prepare_identity(tmp_path)
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    with EventStore(tmp_path, auto_prune=False) as stale:
        pending = _publish(stale, status=STATUS_PENDING) if operation == "approve" else None
        if journal == "OFF" and not late_install:
            # Configured OFF now selects DELETE. Simulate a raw caller changing
            # the live connection to retain the unsafe-writer refusal coverage.
            stale._conn.execute("PRAGMA journal_mode=OFF")
        before = [tuple(row) for row in stale._conn.execute("SELECT * FROM events")]
        def install():
            subprocess.run(
                [sys.executable, "-c",
                 "import sys; from pathlib import Path; "
                 "from agentbus.source_connection import open_source_connection; "
                 "from agentbus.task_outbox import install_capture; "
                 "c=open_source_connection(Path(sys.argv[1])); install_capture(c,[('codex','agy')]); c.close()",
                 str(tmp_path)],
                check=True, timeout=20,
            )
        if late_install:
            check = stale._require_durable_capture
            calls = []
            def install_after_precheck():
                calls.append(stale._conn.in_transaction)
                check()
                if len(calls) == 1:
                    assert not stale._conn.in_transaction
                    install()
                    if journal == "OFF":
                        stale._conn.execute("PRAGMA journal_mode=OFF")
            monkeypatch.setattr(stale, "_require_durable_capture", install_after_precheck)
        else:
            install()
        with pytest.raises(RuntimeError, match="durable SQLite journaling"):
            if pending is None:
                _publish(stale)
            else:
                stale.approve_event(pending.event_id, reviewer_id="human")
        assert not stale._conn.in_transaction
        assert [tuple(row) for row in stale._conn.execute("SELECT * FROM events")] == before
        assert stale._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        if late_install:
            # The second check must run inside the same source writer
            # reservation as the would-be captured INSERT/approval UPDATE.
            assert calls == [False, True]


def test_timeout_cannot_commit_between_final_source_check_and_inbox_commit(tmp_path, monkeypatch):
    _prepare_identity(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = _publish(store)
        enqueue = TaskInbox.enqueue
        observed = []
        def check_source_reservation(inbox, *args, **kwargs):
            with closing(sqlite3.connect(store.db_path, timeout=0)) as concurrent:
                with pytest.raises(sqlite3.OperationalError) as caught:
                    concurrent.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
                observed.append(caught.value.sqlite_errorcode & 0xFF)
                assert observed[-1] == sqlite3.SQLITE_BUSY
            return enqueue(inbox, *args, **kwargs)
        monkeypatch.setattr(TaskInbox, "enqueue", check_source_reservation)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        assert observed == [sqlite3.SQLITE_BUSY]


def test_dead_letter_bypass_migrates_legacy_control_index(tmp_path):
    _prepare_identity(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(path) as inbox:
            inbox.enqueue(100, "codex", {"full": True})
        store._conn.execute("DROP INDEX inbox_outbox_control_pending_v2")
        store._conn.execute(
            "CREATE INDEX inbox_outbox_control_pending ON inbox_outbox(recipient,event_id) "
            "WHERE state='PENDING' AND (substr(json_extract(envelope_json,'$.topic'),1,4)='sys/' "
            "OR json_extract(envelope_json,'$.topic')='okf/approval' "
            "OR json_extract(envelope_json,'$.status')='TIMEOUT_FAILED')"
        )
        store._conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex',?,NULL,'PENDING')",
            [(1, json.dumps({"topic": "okf/handoff", "payload": {}})),
             (2, json.dumps({"topic": "okf/dead-letter", "payload": {"notice": True}}))],
        )
        store._conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        assert store._conn.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='inbox_outbox_control_pending_v2'").fetchone()
        assert dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox")) == {
            1: "PENDING", 2: "DELIVERED",
        }
        with TaskInbox(path) as inbox:
            first = inbox.claim("codex", "worker")
            assert first.event_id == 100 and inbox.complete(first)
            notice = inbox.claim("codex", "worker")
            assert notice.event_id == 2
            assert json.loads(notice.envelope_json)["payload"] == {"notice": True}


@pytest.mark.skipif(os.name != "posix", reason="actual abrupt process exit leaves SQLite recovery state")
@pytest.mark.parametrize("operation", ["route", "adopt"])
def test_process_exit_after_terminal_inbox_commit_replays_same_receipt(
    tmp_path, operation, sla_expiry_test_authorization
):
    _prepare_identity(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = _publish(store, sla_timeout_minutes=1)
        if operation == "adopt":
            with TaskInbox(path) as inbox:
                inbox.enqueue(event.event_id, "codex", {"conflict": True})
            with pytest.raises(InboxConflict):
                route_pending(store._conn, path, workspace=tmp_path)
        store._conn.execute(
            "UPDATE events SET sla_deadline='2020-01-01T00:00:00Z' WHERE event_id=?",
            (event.event_id,),
        )
        store._conn.commit()
        with sla_expiry_test_authorization():
            assert store.expire_sla_breaches() == [event.event_id]
    code = """
import os, sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import route_pending, adopt_quarantined
root, operation, event_id = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
if operation == "route":
    original = TaskInbox.enqueue
    def enqueue(self, *args, **kwargs):
        original(self, *args, **kwargs)
        os._exit(72)
    TaskInbox.enqueue = enqueue
else:
    original = TaskInbox._write
    def write(self, callback):
        result = original(self, callback)
        if self._conn.execute("SELECT 1 FROM sqlite_master WHERE name='task_adoption_receipts'").fetchone():
            assert self._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1
            os._exit(72)
        return result
    TaskInbox._write = write
with EventStore(root, auto_prune=False) as store:
    if operation == "route":
        route_pending(store._conn, root/"inbox.db", workspace=root)
    else:
        adopt_quarantined(store._conn, event_id, "codex", inbox_path=root/"inbox.db",
                          workspace=root, actor="op", reason="accept")
raise AssertionError("crash boundary was not reached")
"""
    child = subprocess.run([sys.executable, "-c", code, str(tmp_path), operation, str(event.event_id)],
                           capture_output=True, text=True, timeout=30)
    assert child.returncode == 72, child.stderr
    with TaskInbox(path) as inbox:
        rows = [tuple(row) for row in inbox._conn.execute("SELECT task_id,envelope_json,status,fence FROM task_inbox")]
        assert len(rows) == 1 and rows[0][2] == "CANCELLED"
        assert json.loads(rows[0][1])["sla_status"] == "TIMEOUT_FAILED"
        assert inbox.claim("codex", "worker") is None
    with EventStore(tmp_path, auto_prune=False) as store:
        expected = "PENDING" if operation == "route" else "QUARANTINED_DETACHED"
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == expected
        if operation == "route":
            assert route_pending(store._conn, path, workspace=tmp_path) == 1
            assert route_pending(store._conn, path, workspace=tmp_path) == 0
        else:
            assert adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=path,
                                     workspace=tmp_path, actor="op", reason="accept")
        source = store._conn.execute(
            "SELECT state,envelope_json,envelope_digest FROM inbox_outbox"
        ).fetchone()
        assert source[0] == "DELIVERED"
        assert source[1] == rows[0][1]
        assert source[2] == hashlib.sha256(source[1].encode("utf-8")).hexdigest()
    with TaskInbox(path) as inbox:
        assert [tuple(row) for row in inbox._conn.execute("SELECT task_id,envelope_json,status,fence FROM task_inbox")] == rows
        assert inbox.claim("codex", "worker") is None
