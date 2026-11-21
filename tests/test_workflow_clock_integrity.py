"""Assignment 64112 development regressions, not independent certification."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing

import pytest

from agentbus import task_backup, task_inbox, task_outbox
from agentbus.store import EventStore, STATUS_PENDING
from agentbus.task_broker import TaskBroker
from agentbus.task_inbox import InboxConflict, TaskInbox


def clock(monkeypatch):
    value = [1000.0, 500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: value[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: value[1])
    monkeypatch.setattr(task_inbox, "_boot_id", lambda: "same-boot")
    return value


@pytest.mark.parametrize("journal", ["OFF", "MEMORY", "DELETE", "TRUNCATE", "PERSIST", "WAL"])
def test_uncaptured_workflow_rolls_back_rejection_and_notice(tmp_path, monkeypatch, journal):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(
            topic="okf/handoff", producer_id="grok", schema_version="1.0",
            payload={"from": "grok", "to": "all", "summary": "needs approval"},
            status=STATUS_PENDING, skip_intercept=True,
        )
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM events")]
        counters = [tuple(row) for row in store._conn.execute("SELECT * FROM meta")]
        assert not store._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='inbox_capture_meta'"
        ).fetchone()
        store._conn.execute("CREATE TABLE rollback_probe(value BLOB)")
        store._conn.executemany("INSERT INTO rollback_probe VALUES(zeroblob(4096))", [()] * 64)
        store._conn.execute("PRAGMA cache_size=5")
        store._conn.execute(
            "CREATE TRIGGER spill_transition AFTER UPDATE OF status ON events "
            "WHEN NEW.status='REJECTED' BEGIN UPDATE rollback_probe SET value=randomblob(4096); END"
        )
        store._conn.execute(
            "CREATE TRIGGER no_notice BEFORE INSERT ON events "
            "WHEN NEW.causation_id IS NOT NULL BEGIN SELECT RAISE(ABORT,'notice rejected'); END"
        )
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="notice rejected"):
            store.reject_event(event.event_id, reviewer_id="agy", reason="hold")
        assert not store._conn.in_transaction
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM events")] == before
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM meta")] == counters
        assert store._conn.execute("SELECT count(*) FROM rollback_probe WHERE value=zeroblob(4096)").fetchone()[0] == 64
        assert store._conn.execute("PRAGMA integrity_check").fetchall()[0][0] == "ok"
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0] != "off"
        store._conn.execute("DROP TRIGGER no_notice")
        store._conn.commit()
        result = store.reject_event(event.event_id, reviewer_id="agy", reason="hold")
        assert store.get_event(event.event_id).status == "REJECTED"
        assert store.get_event(result["rejection_notice_event_id"]).causation_id == event.event_id


def test_live_off_override_refuses_workflow_before_transition(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(
            topic="test", producer_id="codex", schema_version="1.0", payload={},
            status=STATUS_PENDING, skip_rbac=True, skip_intercept=True,
        )
        store._conn.execute("PRAGMA journal_mode=OFF")
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM events")]
        with pytest.raises(RuntimeError, match="rollback"):
            store.reject_event(event.event_id, reviewer_id="agy", reason="hold")
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM events")] == before
        assert not store._conn.in_transaction


@pytest.mark.parametrize("broker_call", [False, True])
@pytest.mark.parametrize("commit_delay_ms", [0, 2])
def test_claim_checks_committed_deadline_before_delivery(tmp_path, monkeypatch, broker_call, commit_delay_ms):
    value = clock(monkeypatch)
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task_id = inbox.enqueue(1, "codex", {})
        connection = inbox._conn

        class SlowCommit:
            def __getattr__(self, name):
                return getattr(connection, name)

            def commit(self):
                connection.commit()
                value[0] += commit_delay_ms / 1000
                value[1] += commit_delay_ms / 1000

        monkeypatch.setattr(inbox, "_conn", SlowCommit())
        broker = TaskBroker(inbox)
        session = broker.open_session("codex")
        result = (broker.claim(session, "codex", "worker", lease_ms=1) if broker_call else
                  inbox.claim("codex", "worker", lease_ms=1))
        if not commit_delay_ms:
            grant = result.claim if broker_call else result
            assert grant is not None and grant.task_id == task_id
            assert grant.lease_until_ms > int(value[0] * 1000)
            assert inbox.complete(grant)
        else:
            assert result is None, "an already expired grant must not escape to a worker"
            assert not broker._claims
            row = inbox.task_details(task_id)
            assert row["status"] == "READY" and row["owner"] is None
            assert row["fence"] == 2 and row["attempts"] == 1
            assert (row["consecutive_crashes"], row["consecutive_unknown"]) == (0, 0)
            audit = inbox._conn.execute(
                "SELECT operation,detail_json FROM task_audit ORDER BY audit_id"
            ).fetchall()
            assert [row[0] for row in audit] == ["enqueue", "claim", "claim_undelivered"]
            assert json.loads(audit[-1][1])["fence"] == 1
            monkeypatch.setattr(inbox, "_conn", connection)
            next_claim = inbox.claim("codex", "next worker", lease_ms=1000)
            assert next_claim.task_id == task_id and next_claim.fence == 3
            assert inbox.complete(next_claim)


def test_clock_recovery_cannot_overlap_an_executing_worker(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        task_id = inbox.enqueue(1, "codex", {"external": "still running"})
        unrelated = inbox.enqueue(2, "other", {})
        stale = peer.claim("codex", "executing worker")
        value[0] -= 120
        inbox.recover_clock(actor="operator", reason="clock corrected, worker outcome unknown")
        row = peer.task_details(task_id)
        assert row["status"] == "QUARANTINE"
        assert row["fence"] > stale.fence
        assert row["owner"] is None and row["lease_until_ms"] is None
        assert not peer.complete(stale) and not peer.renew(stale, lease_ms=1000)
        assert peer.claim("codex", "overlapping worker") is None
        independent = peer.claim("other", "independent worker")
        assert independent.task_id == unrelated
        first = json.loads(inbox._conn.execute(
            "SELECT detail_json FROM task_audit WHERE operation='clock_recover'"
        ).fetchone()[0])
        assert first["quarantined_tasks"] == [{
            "task_id": task_id, "event_id": 1, "recipient": "codex", "fence": row["fence"],
        }]
        inbox.recover_clock(actor="operator", reason="second correction while another worker executes")
        assert peer.task_details(task_id) == row
        assert peer.task_details(unrelated)["status"] == "QUARANTINE"
        assert not peer.complete(independent)
        assert peer.claim("other", "overlapping worker") is None
        audits = inbox._conn.execute(
            "SELECT detail_json FROM task_audit WHERE operation='clock_recover' ORDER BY audit_id"
        ).fetchall()
        assert [json.loads(a[0])["recovery_generation"] for a in audits] == [1, 2]
        assert json.loads(audits[-1][0])["quarantined_tasks"] == [{
            "task_id": unrelated, "event_id": 2, "recipient": "other", "fence": independent.fence + 1,
        }]


def completed_pair(workspace):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store, TaskInbox(path, workspace=workspace) as inbox:
        event, _ = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                 payload={"work": "original"}, skip_rbac=True)
        task_id = inbox.enqueue(event.event_id, "codex", {"work": "original"})
        snapshot = task_backup.backup_paired_databases(store.db_path, path, workspace / "backup")
        claim = inbox.claim("codex", "worker", now_ms=1000)
        assert inbox.complete(claim, now_ms=1001)
    return path, snapshot, task_id


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("ambiguous", [False, True])
def test_completion_evidence_is_not_a_generic_redrive(tmp_path, ambiguous):
    path, snapshot, task_id = completed_pair(tmp_path)
    if ambiguous:
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("UPDATE task_inbox SET envelope_json='{\"work\":\"different completion\"}'")
            conn.commit()
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="recover")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        before = inbox.task_details(task_id)
        proofs = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")]
        assert before["status"] == "QUARANTINE" and proofs
        assert not inbox.redrive_quarantined(task_id, now_ms=1002, actor="op", reason="generic retry")
        assert inbox.task_details(task_id) == before
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_restore_completions")] == proofs
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='redrive'").fetchone()[0] == 0
        assert inbox.claim("codex", "worker", now_ms=1003) is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("source_generation,destination_generation", [(3, 1), (1, 3), (2, 2)])
def test_cross_workspace_restore_keeps_destination_clock(tmp_path, monkeypatch, source_generation, destination_generation):
    value = clock(monkeypatch)
    source, destination = tmp_path / "source", tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    source_inbox, destination_inbox = source / "inbox.db", destination / "inbox.db"
    with EventStore(source, auto_prune=False) as store, TaskInbox(source_inbox, workspace=source) as inbox:
        for _ in range(source_generation):
            inbox.recover_clock(actor="source op", reason="source clock correction")
        snapshot = task_backup.backup_paired_databases(store.db_path, source_inbox, source / "backup")
    value[0] = 1010.0
    with EventStore(destination, auto_prune=False), TaskInbox(destination_inbox, workspace=destination) as inbox:
        for _ in range(destination_generation):
            inbox.recover_clock(actor="destination op", reason="destination clock correction")
        accepted_sample = tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone())
        accepted_water = inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0]
    value[0] = 1000.0  # Destination rollback remains unapproved.
    task_backup.restore_paired_databases(
        destination, destination_inbox, snapshot, actor="op", reason="import",
        allow_cross_workspace_restore=True,
    )
    with TaskInbox(destination_inbox, workspace=destination) as inbox:
        assert tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone()) == accepted_sample
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == accepted_water
        with pytest.raises(ValueError, match="backwards"):
            inbox.claim("codex", "worker")


def quarantined_source(workspace):
    path = workspace / "inbox.db"
    store = EventStore(workspace, auto_prune=False)
    task_outbox.install_capture(store._conn, [("codex", "agy")])
    event, _ = store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "immutable work"},
        skip_rbac=True, skip_intercept=True,
    )
    with TaskInbox(path, workspace=workspace) as inbox:
        inbox.enqueue(event.event_id, "codex", {"wrong": True})
    with pytest.raises(InboxConflict):
        task_outbox.route_pending(store._conn, path, workspace=workspace)
    return store, event.event_id


@pytest.mark.parametrize("damage", [
    "digest", "event_id", "recipient", "payload", "identity", "artifact", "signature", "signed_payload",
])
def test_redrive_checks_retained_integrity_before_mutation(tmp_path, signed_handoff, damage):
    store, event_id = quarantined_source(tmp_path)
    with store:
        body, digest = store._conn.execute(
            "SELECT envelope_json,envelope_digest FROM inbox_outbox_quarantine"
        ).fetchone()
        envelope = json.loads(body)
        if damage in ("digest", "payload"):
            envelope["payload"]["summary"] = "altered work"
        elif damage == "event_id":
            envelope["event_id"] += 1
        elif damage == "recipient":
            envelope["payload"]["to"] = "other"
        elif damage == "identity":
            envelope.pop("identity_envelope")
        elif damage == "signature":
            envelope["identity_envelope"]["signature"] = "changed signature"
        elif damage == "signed_payload":
            envelope["payload"]["summary"] = "altered signed work"
            envelope["identity_envelope"]["signed"]["payload"]["summary"] = "altered signed work"
        else:
            envelope["payload"]["artifacts"] = [
                {"type": "file_content", "name": "extra", "content": "unverified"}
            ]
        body = json.dumps(envelope, sort_keys=True, separators=(",", ":"))
        if damage != "digest":
            digest = hashlib.sha256(body.encode()).hexdigest()
        store._conn.execute(
            "UPDATE inbox_outbox_quarantine SET envelope_json=?,envelope_digest=?", (body, digest)
        )
        store._conn.commit()
        def state():
            return {name: [tuple(row) for row in store._conn.execute(f"SELECT * FROM {name}")]
                    for name in ("inbox_outbox", "inbox_outbox_quarantine", "inbox_outbox_audit")}
        before = state()
        with pytest.raises(ValueError, match="digest|identity"):
            task_outbox.redrive_quarantined(
                store._conn, event_id, "codex", actor="operator", reason="retry"
            )
        assert not store._conn.in_transaction
        assert state() == before
