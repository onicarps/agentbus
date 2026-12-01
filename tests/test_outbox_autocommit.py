"""Exercise real Python 3.12 autocommit mode through outbox recovery paths."""

import json
import sqlite3
import sys
from contextlib import closing

import pytest

from agentbus.store import EventStore
from agentbus.source_connection import open_source_connection
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import (
    adopt_quarantined,
    discard_quarantined,
    install_capture,
    redrive_quarantined,
    route_pending,
)

pytestmark = pytest.mark.skipif(sys.version_info < (3, 12), reason="native autocommit added in 3.12")


@pytest.mark.parametrize("decision", ["redrive", "discard", "interrupted_discard", "adopt", "interrupted_adopt"])
def test_raw_autocommit_conflict_recovery_is_committed_and_unlocked(tmp_path, decision):
    inbox_path = tmp_path / "inbox.db"
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event_id = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "work"}, skip_rbac=True,
        )[0].event_id
        source = store.db_path
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(event_id, "codex", {"wrong": True})
    with closing(open_source_connection(tmp_path, autocommit=True)) as raw:
        with pytest.raises(InboxConflict):
            route_pending(raw, inbox_path, workspace=tmp_path)
        assert not raw.in_transaction
        assert raw.execute("SELECT state FROM inbox_outbox").fetchone() == ("QUARANTINED_DETACHED",)
        options = {"actor": "operator", "reason": "explicit recovery"}
        if decision == "redrive":
            assert redrive_quarantined(raw, event_id, "codex", **options)
            expected = "PENDING"
        elif decision in ("discard", "interrupted_discard"):
            if decision == "interrupted_discard":
                raw.execute("CREATE TRIGGER interrupt_discard BEFORE INSERT ON inbox_outbox_audit "
                            "WHEN NEW.operation='discard' BEGIN SELECT RAISE(ABORT,'interrupted discard'); END")
                with pytest.raises(sqlite3.IntegrityError, match="interrupted discard"):
                    discard_quarantined(raw, event_id, "codex", **options)
                with closing(sqlite3.connect(source, timeout=0)) as other:
                    assert other.execute("SELECT resolution FROM inbox_outbox_quarantine").fetchone() == ("OPEN",)
                    other.execute("BEGIN IMMEDIATE")
                    other.rollback()
                raw.execute("DROP TRIGGER interrupt_discard")
            assert discard_quarantined(raw, event_id, "codex", **options)
            assert raw.execute("SELECT resolution FROM inbox_outbox_quarantine").fetchone() == ("DISCARDED",)
            assert raw.execute("SELECT count(*) FROM inbox_outbox_audit WHERE operation='discard'").fetchone()[0] == 1
            expected = "QUARANTINED_DETACHED"
        else:
            if decision == "interrupted_adopt":
                raw.execute("CREATE TRIGGER interrupt_adoption BEFORE UPDATE ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'interrupted ACK'); END")
                with pytest.raises(sqlite3.IntegrityError, match="interrupted ACK"):
                    adopt_quarantined(raw, event_id, "codex", inbox_path=inbox_path, workspace=tmp_path, **options)
                assert not raw.in_transaction
                with closing(sqlite3.connect(source, timeout=0)) as other:
                    assert other.execute("SELECT state FROM inbox_outbox_adoption").fetchone() == ("ADOPTING",)
                    other.execute("BEGIN IMMEDIATE")
                    other.rollback()
                with TaskInbox(inbox_path) as inbox:
                    receipt = tuple(inbox._conn.execute("SELECT * FROM task_adoption_receipts").fetchone())
                    fence = inbox._conn.execute("SELECT fence FROM task_inbox").fetchone()[0]
                raw.execute("DROP TRIGGER interrupt_adoption")
            assert adopt_quarantined(raw, event_id, "codex", inbox_path=inbox_path, workspace=tmp_path, **options)
            expected = "DELIVERED"
            with TaskInbox(inbox_path) as inbox:
                assert json.loads(inbox._conn.execute("SELECT envelope_json FROM task_inbox").fetchone()[0])["payload"]["summary"] == "work"
                if decision == "interrupted_adopt":
                    assert tuple(inbox._conn.execute("SELECT * FROM task_adoption_receipts").fetchone()) == receipt
                    assert inbox._conn.execute("SELECT fence FROM task_inbox").fetchone()[0] == fence
        assert not raw.in_transaction
        with closing(sqlite3.connect(source, timeout=0)) as other:
            assert other.execute("SELECT state FROM inbox_outbox").fetchone() == (expected,)
            other.execute("BEGIN EXCLUSIVE")
            other.rollback()
