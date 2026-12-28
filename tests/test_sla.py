"""SLA timeout tests — PDD v0.4 acceptance criteria."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest

from agentbus import task_outbox
from agentbus.schemas import DEAD_LETTER_TOPIC, validate_payload
from agentbus.store import DurableJournalRequiredError, STATUS_PUBLISHED, STATUS_TIMEOUT_FAILED, EventStore


@pytest.fixture
def store(tmp_path):
    s = EventStore(tmp_path)
    yield s
    s.close()


def _handoff(summary: str, **kwargs) -> dict:
    return validate_payload(
        "okf/handoff",
        {"from": "grok", "to": "hermes", "summary": summary, **kwargs},
    )


def _backdate_sla_deadline(store: EventStore, event_id: int, deadline: str) -> None:
    store._conn.execute(
        "UPDATE events SET sla_deadline = ? WHERE event_id = ?",
        (deadline, event_id),
    )
    store._conn.commit()


def test_sla_breach_creates_dead_letter(store, sla_expiry_test_authorization):
    """PDD AC1: expired SLA marks TIMEOUT_FAILED and publishes okf/dead-letter."""
    event, _ = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=_handoff("Run QA validation"),
        sla_timeout_minutes=1,
    )
    assert event.sla_deadline is not None

    _backdate_sla_deadline(store, event.event_id, "2020-01-01T00:00:00Z")
    with sla_expiry_test_authorization():
        timed_out = store.expire_sla_breaches()
    assert event.event_id in timed_out

    updated = store.get_event(event.event_id)
    assert updated is not None
    assert updated.status == STATUS_TIMEOUT_FAILED

    dead_letters = store.poll(DEAD_LETTER_TOPIC, since_id=0)
    assert len(dead_letters["events"]) == 1
    dl = dead_letters["events"][0]
    assert dl["payload"]["reason"] == "SLA_BREACH"
    assert dl["payload"]["original_event_id"] == event.event_id
    assert dl["causation_id"] == event.event_id

    handoffs = store.poll("okf/handoff", since_id=0)
    assert handoffs["events"] == []


def test_sla_clearance_on_causation_reply(store):
    """PDD AC2: timely causation_id reply clears SLA — no breach at deadline."""
    parent, _ = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=_handoff("Assign QA task"),
        sla_timeout_minutes=5,
    )
    store.publish(
        topic="okf/handoff",
        producer_id="hermes",
        schema_version="1.0",
        payload=validate_payload(
            "okf/handoff",
            {"from": "hermes", "to": "grok", "summary": "QA complete"},
        ),
        causation_id=parent.event_id,
    )

    updated = store.get_event(parent.event_id)
    assert updated is not None
    assert updated.sla_cleared is True

    _backdate_sla_deadline(store, parent.event_id, "2020-01-01T00:00:00Z")
    timed_out = store.expire_sla_breaches()
    assert parent.event_id not in timed_out
    assert store.get_event(parent.event_id).status == STATUS_PUBLISHED
    assert store.poll(DEAD_LETTER_TOPIC, since_id=0)["events"] == []


def test_poll_holds_sla_expiry_by_default(store):
    event, _ = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=_handoff("Ghost task"),
        sla_timeout_minutes=1,
    )
    _backdate_sla_deadline(store, event.event_id, "2020-01-01T00:00:00Z")
    store.poll("okf/handoff", since_id=0)
    assert store.get_event(event.event_id).status == STATUS_PUBLISHED
    assert store.poll(DEAD_LETTER_TOPIC, since_id=0)["events"] == []
    status = store.sla_expiry_status()
    assert status["status"] == "HELD"
    assert set(status["conditions"]) >= {
        "inventory_unattested", "writer_fence_unenforced",
        "restore_provenance_unverifiable",
    }


def test_poll_defers_sla_when_capture_makes_existing_memory_connection_unsafe(
    tmp_path, monkeypatch, sla_expiry_test_authorization
):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY")
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(
            topic="okf/handoff", producer_id="grok", schema_version="1.0",
            payload=_handoff("Expired work"), sla_timeout_minutes=1,
        )
        _backdate_sla_deadline(store, event.event_id, "2020-01-01T00:00:00Z")
        from agentbus.source_connection import open_source_connection

        with closing(open_source_connection(tmp_path)) as other:
            task_outbox.install_capture(other, [("hermes", "grok")])
            other.commit()
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "memory"
        assert store.poll("unrelated", since_id=0)["events"] == []
        assert store.review_pending() == []
        assert store.get_event(event.event_id).status == STATUS_PUBLISHED
        assert store.expire_sla_breaches() == []
        with sla_expiry_test_authorization():
            with pytest.raises(RuntimeError, match="durable SQLite journaling"):
                store.expire_sla_breaches()
        assert store.sla_expiry_status()["status"] == "HELD"
        with pytest.raises(RuntimeError, match="durable SQLite journaling"):
            store.publish(topic="okf/handoff", producer_id="grok", schema_version="1.0",
                          payload=_handoff("Must not write"))

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with EventStore(tmp_path, auto_prune=False) as reopened:
        with sla_expiry_test_authorization():
            assert reopened.expire_sla_breaches() == [event.event_id]
        assert reopened.get_event(event.event_id).status == STATUS_TIMEOUT_FAILED


def test_committed_publish_survives_deferred_retention_refusal(store, monkeypatch):
    called = []
    def refuse_prune(_self):
        with sqlite3.connect(_self.db_path) as conn:
            assert conn.execute("SELECT count(*) FROM events WHERE payload LIKE ?", ("%Already committed%",)).fetchone()[0] == 1
        called.append(True)
        raise DurableJournalRequiredError("reopen EventStore")

    monkeypatch.setattr(EventStore, "prune_expired", refuse_prune)
    event, duplicate = store.publish(
        topic="okf/handoff", producer_id="grok", schema_version="1.0",
        payload=_handoff("Already committed"),
    )
    assert not duplicate
    assert called == [True]
    assert store.get_event(event.event_id).status == STATUS_PUBLISHED


def test_invalid_sla_minutes_rejected(store):
    with pytest.raises(ValueError, match="invalid_sla_timeout_minutes"):
        store.publish(
            topic="okf/handoff",
            producer_id="grok",
            schema_version="1.0",
            payload=_handoff("bad sla"),
            sla_timeout_minutes=0,
        )
