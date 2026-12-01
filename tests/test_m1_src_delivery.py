"""Focused destination-intent and delivery-commit boundary regressions."""

import json
import sqlite3
from contextlib import closing

import pytest

from agentbus import task_inbox, task_outbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore
from agentbus.task_broker import TaskBroker
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


@pytest.fixture
def source(tmp_path):
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "delivery boundary"},
            skip_rbac=True, skip_intercept=True,
        )[0]
        yield store._conn, event.event_id


@pytest.mark.parametrize("prebound", [False, True])
def test_capacity_refusal_releases_only_attempt_created_binding(tmp_path, source, prebound):
    connection, event_id = source
    first, second = tmp_path / "a.db", tmp_path / "b.db"
    with TaskInbox(first, workspace=tmp_path) as inbox:
        inbox.enqueue(event_id + 1, "codex", {})
    if prebound:
        task_outbox._bind_delivery_destination(connection, event_id, "codex", first)
    assert route_pending(connection, first, workspace=tmp_path, high_water_mark=1) == 0
    assert connection.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
    assert connection.execute("SELECT state FROM inbox_outbox_backpressure").fetchone()[0] == "BACKPRESSURE_PAUSED"
    assert connection.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == int(prebound)
    assert route_pending(connection, second, workspace=tmp_path, high_water_mark=1) == int(not prebound)
    if not prebound:
        assert connection.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0
        with TaskInbox(second, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker").event_id == event_id


def test_full_destination_existing_receipt_retains_binding(tmp_path, source):
    connection, event_id = source
    first, second = tmp_path / "a.db", tmp_path / "b.db"
    envelope = json.loads(connection.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0])
    with TaskInbox(first, workspace=tmp_path) as inbox:
        inbox.enqueue(event_id, "codex", envelope)
        inbox.enqueue(event_id + 1, "codex", {})
    assert route_pending(connection, first, workspace=tmp_path, high_water_mark=1) == 1
    assert connection.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(first)
    assert route_pending(connection, second, workspace=tmp_path) == 0


def test_refusal_cleanup_and_backpressure_commit_together(tmp_path, source):
    connection, event_id = source
    path = tmp_path / "a.db"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox.enqueue(event_id + 1, "codex", {})
    connection.execute(
        "CREATE TRIGGER fail_pause BEFORE INSERT ON inbox_outbox_backpressure "
        "BEGIN SELECT RAISE(ABORT,'pause interrupted'); END"
    )
    connection.commit()
    with pytest.raises(sqlite3.IntegrityError, match="pause interrupted"):
        route_pending(connection, path, workspace=tmp_path, high_water_mark=1)
    assert not connection.in_transaction
    assert connection.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
    assert connection.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0


def test_removed_binding_is_recommitted_before_enqueue(tmp_path, source, monkeypatch):
    connection, event_id = source
    path = tmp_path / "a.db"
    bind, enqueue = task_outbox._bind_delivery_destination, TaskInbox.enqueue
    calls = 0

    def concurrent_refusal(*args):
        nonlocal calls
        created = bind(*args)
        calls += 1
        if calls == 1:
            # Model another router's definitive refusal in the commit-to-lock
            # gap, when this router's binding provenance alone is insufficient.
            connection.execute("DELETE FROM inbox_outbox_destinations")
            connection.commit()
        return created

    def verify_intent(self, *args, **kwargs):
        with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as reader:
            assert reader.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
        return enqueue(self, *args, **kwargs)

    monkeypatch.setattr(task_outbox, "_bind_delivery_destination", concurrent_refusal)
    monkeypatch.setattr(TaskInbox, "enqueue", verify_intent)
    assert route_pending(connection, path, workspace=tmp_path) == 1
    assert calls == 2
    assert connection.execute("SELECT event_id FROM inbox_outbox_destinations").fetchone()[0] == event_id


@pytest.mark.parametrize("committed", [False, True])
def test_uncertain_enqueue_retains_durable_destination(tmp_path, source, monkeypatch, committed):
    connection, event_id = source
    first, second = tmp_path / "a.db", tmp_path / "b.db"
    enqueue = TaskInbox.enqueue

    def uncertain(self, *args, **kwargs):
        # An independent connection must observe intent before any inbox write.
        with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as reader:
            assert reader.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(first)
        if committed:
            enqueue(self, *args, **kwargs)
        raise OSError("uncertain inbox commit")

    with monkeypatch.context() as patch:
        patch.setattr(TaskInbox, "enqueue", uncertain)
        with pytest.raises(OSError, match="uncertain inbox commit"):
            route_pending(connection, first, workspace=tmp_path)
    assert not connection.in_transaction
    assert route_pending(connection, second, workspace=tmp_path) == 0
    assert connection.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(first)
    assert route_pending(connection, first, workspace=tmp_path) == 1
    with TaskInbox(first, workspace=tmp_path) as inbox:
        assert inbox._conn.execute("SELECT event_id FROM task_inbox").fetchall()[0][0] == event_id
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1


@pytest.mark.parametrize("clock", ["wall", "high_water", "explicit"])
def test_delivery_commit_expiry_retires_without_crash(tmp_path, monkeypatch, clock):
    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        write = inbox._write
        calls = 0

        def slow_commit(operation):
            nonlocal calls
            result = write(operation)
            calls += 1
            if calls == 2:
                if clock == "wall":
                    wall[0] += 0.011
                    continuity[0] += 0.011
                else:
                    inbox._conn.execute("UPDATE task_clock SET high_water_ms=1000011")
                    inbox._conn.commit()
            return result

        monkeypatch.setattr(inbox, "_write", slow_commit)
        if clock == "explicit":
            assert inbox.claim("alice", "worker", lease_ms=10, now_ms=1000000) is None
        else:
            broker = TaskBroker(inbox)
            assert broker.claim(broker.open_session("alice"), "alice", "worker", lease_ms=10) is None
            assert not broker._claims
        row = inbox._conn.execute(
            "SELECT status,owner,lease_until_ms,delivered,consecutive_crashes,consecutive_unknown,fence FROM task_inbox"
        ).fetchone()
        assert tuple(row) == ("READY", None, None, 0, 0, 0, 2)
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'").fetchone()[0] == 1


@pytest.mark.parametrize("race", ["renew_before_read", "renew_before_retire", "successor_before_retire"])
def test_post_commit_cleanup_preserves_renewal_and_successor(tmp_path, monkeypatch, race):
    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        inbox.enqueue(1, "alice", {})
        claim = inbox.claim("alice", "worker", lease_ms=10, _deliver=False)
        write = inbox._write
        calls = 0
        successor = None

        def race_commit(operation):
            nonlocal calls, successor
            calls += 1
            if calls == 2:
                if race == "renew_before_retire":
                    # A tolerable backward sample and still-live peer view
                    # renew the generation before the cleanup writer lock.
                    assert peer.renew(claim, lease_ms=100, now_ms=1000005)
                elif race == "successor_before_retire":
                    assert peer.requeue_expired(claim, now_ms=1000011, actor="operator")
                    successor = peer.claim("alice", "successor", lease_ms=100, now_ms=1000011)
            result = write(operation)
            if calls == 1:
                if race == "renew_before_read":
                    assert peer.renew(claim, lease_ms=100, now_ms=1000005)
                wall[0] += 0.011
                continuity[0] += 0.011
            return result

        monkeypatch.setattr(inbox, "_write", race_commit)
        result = inbox._deliver_claim(claim)
        assert (result is not None) == (race == "renew_before_read")
        row = inbox._conn.execute("SELECT status,owner,fence,lease_until_ms FROM task_inbox").fetchone()
        expected = successor if successor is not None else claim
        assert tuple(row[:3]) == ("CLAIMED", expected.owner, expected.fence)
        assert row[3] > 1000011
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'").fetchone()[0] == 0
