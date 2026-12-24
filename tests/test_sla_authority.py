"""Fail-closed SLA expiry authority and raw SQLite defense tests."""

from __future__ import annotations

import json
import sqlite3

import pytest

from agentbus.store import EventStore, STATUS_PUBLISHED


def _publish_expired(store: EventStore) -> int:
    event, _ = store.publish(
        topic="okf/handoff",
        producer_id="agy",
        schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "authority test"},
        sla_timeout_minutes=1,
    )
    store._conn.execute(
        "UPDATE events SET sla_deadline='2020-01-01T00:00:00Z' WHERE event_id=?",
        (event.event_id,),
    )
    store._conn.commit()
    return event.event_id


def _assert_timeout_update_denied(store: EventStore, event_id: int) -> None:
    with pytest.raises(sqlite3.IntegrityError, match="agentbus_sla_timeout_unauthorized"):
        store._conn.execute(
            "UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,)
        )
    store._conn.rollback()


def test_expired_event_is_held_without_public_authorization(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        assert store.expire_sla_breaches() == []
        assert store.get_event(event_id).status == STATUS_PUBLISHED
        assert store.poll("okf/dead-letter", since_id=0)["events"] == []
        assert store.sla_expiry_status()["status"] == "HELD"


def test_poll_exposes_ordered_hold_and_causation_reply_releases_it(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        first, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "before SLA"},
        )
        expired_id = _publish_expired(store)
        later, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "after SLA"},
        )
        page = store.poll("okf/handoff", since_id=0, limit=50)
        assert [row["event_id"] for row in page["events"]] == [first.event_id, expired_id, later.event_id]
        assert page["visibility_barrier"] is None
        assert page["held_sla_event_ids"] == [expired_id]
        assert page["latest_id"] == later.event_id
        assert page["sla_expiry"]["status"] == "HELD"
        assert store.list_active_slas()["sla_expiry"]["status"] == "HELD"
        reply, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "resolved"},
            causation_id=expired_id,
        )
        released = store.poll("okf/handoff", since_id=first.event_id, limit=50)
        assert [row["event_id"] for row in released["events"]] == [expired_id, later.event_id, reply.event_id]
        assert released["visibility_barrier"] is None
        assert released["held_sla_event_ids"] == []
        assert store.get_event(expired_id).sla_cleared


def test_raw_sql_timeout_and_dead_letter_writes_are_rejected(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        with sqlite3.connect(store.db_path) as raw:
            with pytest.raises(sqlite3.IntegrityError, match="agentbus_sla_timeout_unauthorized"):
                raw.execute(
                    "UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,)
                )
        with sqlite3.connect(store.db_path) as raw:
            with pytest.raises(sqlite3.IntegrityError, match="agentbus_sla_timeout_unauthorized"):
                raw.execute(
                "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status) "
                "VALUES('test','agy','2020-01-01T00:00:00Z','1.0','{}','TIMEOUT_FAILED')"
                )
        payload = json.dumps({"reason": "SLA_BREACH", "original_event_id": event_id})
        with sqlite3.connect(store.db_path) as raw:
            with pytest.raises(sqlite3.IntegrityError, match="agentbus_sla_timeout_unauthorized"):
                raw.execute(
                "INSERT INTO events(topic, producer_id, timestamp, schema_version, payload, causation_id) "
                "VALUES('okf/dead-letter','agentbus','2020-01-01T00:00:00Z','1.0',?,?)",
                (payload, event_id),
                )
        assert store.get_event(event_id).status == STATUS_PUBLISHED


def test_held_gate_takes_no_source_or_inbox_writer(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        _publish_expired(store)
        callback_calls = []
        blocker = sqlite3.connect(store.db_path, isolation_level=None)
        try:
            blocker.execute("BEGIN IMMEDIATE")
            assert store.expire_sla_breaches(
                _inbox_eligible=lambda _event_id: callback_calls.append("eligible") or True,
                _inbox_fence=lambda _event_id: callback_calls.append("fence"),
            ) == []
            assert callback_calls == []
            assert store._conn.in_transaction is False
        finally:
            blocker.rollback()
            blocker.close()


def test_dropped_fence_is_reported_and_restored_on_next_open(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        store._conn.execute("DROP TRIGGER agentbus_sla_timeout_status_fence")
        store._conn.commit()
        status = store.sla_expiry_status()
        assert status["status"] == "HELD"
        assert "db_fence_missing" in status["conditions"]
    with EventStore(tmp_path, auto_prune=False) as reopened:
        assert reopened.sla_expiry_status()["status"] == "HELD"
        names = {
            row[0] for row in reopened._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger'"
            )
        }
        assert {
            "agentbus_sla_timeout_status_fence",
            "agentbus_sla_timeout_insert_fence",
            "agentbus_sla_dead_letter_fence",
        } <= names
        _assert_timeout_update_denied(reopened, event_id)


def test_ineffective_same_name_fence_is_detected_then_reinstalled(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        store._conn.execute("DROP TRIGGER agentbus_sla_timeout_status_fence")
        store._conn.execute(
            "CREATE TRIGGER agentbus_sla_timeout_status_fence BEFORE UPDATE OF status ON events "
            "BEGIN SELECT 1; END"
        )
        store._conn.commit()
        assert "db_fence_missing" in store.sla_expiry_status()["conditions"]

    with EventStore(tmp_path, auto_prune=False) as repaired:
        assert "db_fence_missing" not in repaired.sla_expiry_status()["conditions"]
        _assert_timeout_update_denied(repaired, event_id)


def test_warm_open_does_not_reserve_source_writer(tmp_path):
    with EventStore(tmp_path, auto_prune=False):
        pass
    blocker = sqlite3.connect(tmp_path / ".agentbus" / "events.db", isolation_level=None)
    try:
        blocker.execute("BEGIN IMMEDIATE")
        with EventStore(tmp_path, auto_prune=False) as reopened:
            assert reopened.sla_expiry_status()["status"] == "HELD"
        blocker.rollback()
    finally:
        blocker.close()


def test_dropped_authorization_table_is_recreated_on_open(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        store._conn.execute("DROP TABLE sla_timeout_authorizations")
        store._conn.commit()
        assert "db_fence_missing" in store.sla_expiry_status()["conditions"]
    with EventStore(tmp_path, auto_prune=False) as reopened:
        assert reopened._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sla_timeout_authorizations'"
        ).fetchone()
        assert "db_fence_missing" not in reopened.sla_expiry_status()["conditions"]
        _assert_timeout_update_denied(reopened, event_id)


def test_existing_database_is_recorded_as_migrated(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute(
            "SELECT origin FROM sla_expiry_authority WHERE singleton=1"
        ).fetchone()[0] == "fresh"
        store._conn.execute("DELETE FROM sla_expiry_authority")
        store._conn.commit()
    with EventStore(tmp_path, auto_prune=False) as migrated:
        row = migrated._conn.execute(
            "SELECT origin, inventory_state FROM sla_expiry_authority WHERE singleton=1"
        ).fetchone()
        assert row[0] == "migrated"
        assert row[1] == "UNATTESTED"


def test_doctor_reports_expiry_hold(tmp_path):
    from agentbus.doctor import check_database

    with EventStore(tmp_path, auto_prune=False):
        report = check_database(tmp_path)
    assert report.details["sla_expiry"]["status"] == "HELD"
    assert "writer_fence_unenforced" in report.details["sla_expiry"]["conditions"]


def test_unreadable_fence_is_reported_separately_from_missing(tmp_path, monkeypatch):
    from agentbus import sla_authority

    with EventStore(tmp_path, auto_prune=False) as store:
        def unreadable(_conn):
            raise sqlite3.OperationalError("database is locked")
        monkeypatch.setattr(sla_authority, "_fence_missing", unreadable)
        status = store.sla_expiry_status()
        assert "db_fence_unavailable" in status["conditions"]
        assert "db_fence_missing" not in status["conditions"]


def test_test_authorization_is_scoped_and_does_not_persist(tmp_path, sla_expiry_test_authorization):
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        with sla_expiry_test_authorization():
            assert store.expire_sla_breaches() == [event_id]
        assert store._conn.execute(
            "SELECT count(*) FROM sla_timeout_authorizations"
        ).fetchone()[0] == 0
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "second authority test"},
            sla_timeout_minutes=1,
        )
        second_id = event.event_id
        store._conn.execute(
            "UPDATE events SET sla_deadline='2020-01-01T00:00:00Z' WHERE event_id=?", (second_id,)
        )
        store._conn.commit()
        assert store.expire_sla_breaches() == []
        assert store.get_event(second_id).status == "PUBLISHED"
        with sla_expiry_test_authorization():
            assert store.expire_sla_breaches() == [second_id]
