"""Store ordering, poll hydration limits and interrupted workflow transitions."""

import re
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import store as store_module
from agentbus.store import STATUS_PENDING, EventStore


def publish(store, summary, **options):
    return store.publish(
        topic="test", producer_id="codex", schema_version="1.0",
        payload={"summary": summary, **options.pop("extra", {})},
        skip_rbac=True, skip_intercept=True, **options,
    )[0]


MALFORMED = "UPDATE events SET payload=CAST(X'80' AS TEXT) WHERE event_id=?"


@pytest.mark.parametrize(
    ("tamper", "event_id", "reason"),
    [
        ("UPDATE events SET payload='{\"summary\":\"forged\"}' WHERE event_id=1", 1, "hash_mismatch"),
        ("UPDATE events SET prev_hash='" + "0" * 64 + "' WHERE event_id=2", 2, "prev_hash_mismatch"),
    ],
)
def test_earlier_readable_divergence_beats_later_malformed_text(tmp_path, tamper, event_id, reason):
    with EventStore(tmp_path, auto_prune=False) as store:
        for summary in ("one", "two", "three", "four"):
            publish(store, summary)
        store._conn.execute(tamper)
        store._conn.execute(MALFORMED, (3,))
        store._conn.commit()
        report = store.verify_chain()
        assert not report["ok"]
        assert report["divergence"]["event_id"] == event_id
        assert report["divergence"]["reason"] == reason
        assert report["events_checked"] == 2
        assert report["checkpoint"] == {"event_id": 0, "hash": store_module.GENESIS_HASH, "legacy": False}


def test_malformed_text_reported_after_valid_prefix(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        for summary in ("one", "two", "three", "four"):
            publish(store, summary)
        store._conn.execute(MALFORMED, (3,))
        store._conn.commit()
        report = store.verify_chain()
        assert not report["ok"]
        assert report["divergence"]["event_id"] == 3
        assert report["divergence"]["reason"] == "malformed_text"
        assert "UTF-8" in report["divergence"]["detail"]
        assert report["events_checked"] == 2
        assert report["last_event_id"] == 2
        assert not store._conn.in_transaction


class SteppingDatetime(datetime):
    calls = 0

    @classmethod
    def now(cls, tz=None):
        cls.calls += 1
        return datetime(2030, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=cls.calls)


def _populate(store, count):
    for index in range(1, count + 1):
        publish(store, f"event-{index}", extra={"artifacts": [
            {"type": "file_content", "name": f"a{index}", "content": f"first {index}"},
            {"type": "file_content", "name": f"b{index}", "content": f"second {index}"},
        ]})


def _hydration_deadlines(statements):
    return [
        re.search(r"sla_deadline < '([^']*)'\) AS sla_expired", sql).group(1)
        for sql in statements if "AS sla_expired" in sql
    ]


def test_poll_chunks_rows_and_artifacts_within_live_variable_limit(tmp_path, monkeypatch):
    with EventStore(tmp_path, auto_prune=False) as store:
        _populate(store, 13)
        expected = store.poll("test", limit=12)
        # The lookahead row is never hydrated, so its payload may be undecodable.
        store._conn.execute("UPDATE events SET payload='{' WHERE event_id=13")
        store._conn.commit()
        store._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 5)
        assert store._conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) == 5
        monkeypatch.setattr(store_module, "datetime", SteppingDatetime)
        statements = []
        store._conn.set_trace_callback(statements.append)
        page = store.poll("test", limit=12)
        store._conn.set_trace_callback(None)
    assert [e["event_id"] for e in page["events"]] == list(range(1, 13))
    assert [e["payload"] for e in page["events"]] == [e["payload"] for e in expected["events"]]
    assert page["events"][0]["payload"]["artifacts"] == [
        {"type": "file_content", "name": "a1", "content": "first 1"},
        {"type": "file_content", "name": "b1", "content": "second 1"},
    ]
    assert (page["latest_id"], page["has_more"], page["visibility_barrier"]) == (12, True, None)
    deadlines = _hydration_deadlines(statements)
    assert len(deadlines) == 6 and len(set(deadlines)) == 1
    artifact_queries = [sql for sql in statements if "FROM artifacts" in sql]
    assert len(artifact_queries) == 3


def test_poll_chunked_hydration_advances_past_held_sla(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        _populate(store, 12)
        store._conn.execute(
            "UPDATE events SET sla_deadline='2020-01-01T00:00:00Z', sla_timeout_minutes=1 WHERE event_id=8")
        store._conn.execute("CREATE TRIGGER block_notice BEFORE INSERT ON events "
                            "BEGIN SELECT RAISE(ABORT,'notice blocked'); END")
        store._conn.commit()
        store._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 5)
        page = store.poll("test", limit=10)
        assert [e["event_id"] for e in page["events"]] == list(range(1, 11))
        assert all(len(e["payload"]["artifacts"]) == 2 for e in page["events"])
        assert (page["latest_id"], page["has_more"], page["visibility_barrier"]) == (10, True, None)
        assert page["held_sla_event_ids"] == [8]
        assert not store._conn.in_transaction


def test_poll_all_hydrates_artifacts_within_live_variable_limit(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        _populate(store, 9)
        # The page query itself binds three values.
        store._conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 3)
        page = store.poll_all(limit=9)
        assert [e["event_id"] for e in page["events"]] == list(range(1, 10))
        assert [[a["name"] for a in e["payload"]["artifacts"]] for e in page["events"]] == [
            [f"a{i}", f"b{i}"] for i in range(1, 10)]


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("operation", ["reject", "timeout"])
def test_base_exception_rolls_back_acquired_transition(
    tmp_path, monkeypatch, interrupt, operation, sla_expiry_test_authorization
):
    monkeypatch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, "work", status=STATUS_PENDING if operation == "reject" else None,
                        sla_timeout_minutes=1)
        if operation == "timeout":
            store._conn.execute("UPDATE events SET sla_deadline='2020-01-01T00:00:00Z'")
            store._conn.commit()
        before_counters = dict(store._conn.execute("SELECT name,value FROM counters"))
        before_status = store.get_event(event.event_id).status
        raised = interrupt("stop")
        seen = []

        def interrupted(causation_id):
            # Raised after _before_insert has already changed the source row.
            seen.append(store._conn.execute(
                "SELECT status FROM events WHERE event_id=?", (causation_id,)).fetchone()[0])
            raise raised

        with monkeypatch.context() as patch:
            patch.setattr(store, "_clear_sla", interrupted)
            with pytest.raises(interrupt) as caught:
                if operation == "reject":
                    store.reject_event(event.event_id, "human")
                else:
                    with sla_expiry_test_authorization():
                        store.expire_sla_breaches()
        assert caught.value is raised
        assert seen and seen[0] != before_status
        assert not store._conn.in_transaction
        assert store.get_event(event.event_id).status == before_status
        assert dict(store._conn.execute("SELECT name,value FROM counters")) == before_counters
        store.mark_projected([event.event_id])
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event.event_id).status == before_status
        assert store._conn.execute(
            "SELECT count(*) FROM events WHERE causation_id=?", (event.event_id,)).fetchone()[0] == 0
        counters = dict(store._conn.execute("SELECT name,value FROM counters"))
        assert counters == before_counters
        if operation == "reject":
            store.reject_event(event.event_id, "human")
        else:
            with sla_expiry_test_authorization():
                assert store.expire_sla_breaches() == [event.event_id]
        assert store._conn.execute(
            "SELECT count(*) FROM events WHERE causation_id=?", (event.event_id,)).fetchone()[0] == 1


def test_publish_duplicate_and_success_unchanged(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        first, duplicate = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                         payload={"summary": "x"}, idempotency_key="k", skip_rbac=True)
        again, repeated = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                        payload={"summary": "x"}, idempotency_key="k", skip_rbac=True)
        assert (duplicate, repeated, again.event_id) == (False, True, first.event_id)
        assert not store._conn.in_transaction
        assert store.verify_chain()["ok"]
