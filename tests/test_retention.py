"""Retention pruning tests."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import store as store_module
from agentbus.store import EventStore
from agentbus.task_backup import _validate_snapshot_chain


def test_prune_expired_removes_old_events(tmp_path, cutover_legacy_events):
    store = EventStore(tmp_path, retention_days=7)
    conn = store._conn
    old_ts = (datetime.now(timezone.utc) - timedelta(days=10)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    conn.execute(
        """
        INSERT INTO events
            (topic, producer_id, timestamp, schema_version, payload,
             causation_id, idempotency_key)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "okf/handoff",
            "grok",
            old_ts,
            "1.0",
            '{"from":"grok","to":"agy","summary":"old"}',
            None,
            None,
        ),
    )
    conn.commit()
    cutover_legacy_events(store)

    removed = store.prune_expired()
    assert removed == 1
    assert store.poll("okf/handoff", since_id=0)["events"] == []
    store.close()


def test_held_sla_source_does_not_block_later_retention(tmp_path, monkeypatch):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    with EventStore(tmp_path, retention_days=1, auto_prune=False) as store:
        held, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "unanswered"},
            sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True,
        )
        later, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "later"},
            skip_rbac=True, skip_intercept=True,
        )
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 1
        assert store.get_event(held.event_id).status == "PUBLISHED"
        assert store.get_event(later.event_id) is None
        assert store._meta("checkpoint_event_id") == str(later.event_id)
        assert store.verify_chain(since_checkpoint=True)["ok"]
        reply, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "resolved"},
            causation_id=held.event_id, skip_rbac=True, skip_intercept=True,
        )
        assert reply.event_id > later.event_id
        assert store.get_event(held.event_id) is None
        assert store.verify_chain(since_checkpoint=True)["ok"]


def test_retained_sla_source_remains_chain_verified_below_checkpoint(tmp_path, monkeypatch):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    store = EventStore(tmp_path, retention_days=1, auto_prune=False)
    try:
        source, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "unanswered"},
            sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True,
        )
        later, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "later"},
            skip_rbac=True, skip_intercept=True,
        )
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 1
        assert store._meta("checkpoint_event_id") == str(later.event_id)
        assert store.verify_chain(since_checkpoint=True)["ok"]
        store._conn.execute("UPDATE events SET payload=? WHERE event_id=?", ('{"tampered":true}', source.event_id))
        result = store.verify_chain(since_checkpoint=True)
        assert result["ok"] is False
        assert result["divergence"]["event_id"] == source.event_id
        assert result["divergence"]["reason"] == "hash_mismatch"
        store._conn.commit()
        snapshot = store.db_path
        store.close()
        with pytest.raises(ValueError, match="retained SLA source hash mismatch"):
            _validate_snapshot_chain(snapshot)
    finally:
        store.close()


def test_corrupt_resolved_sla_source_is_preserved_as_retention_barrier(tmp_path, monkeypatch, caplog):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    with EventStore(tmp_path, retention_days=1, auto_prune=False) as store:
        source, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "unanswered"},
            sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True,
        )
        later, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "later"},
            skip_rbac=True, skip_intercept=True,
        )
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 1
        assert store._meta("checkpoint_event_id") == str(later.event_id)
        store._conn.execute(
            "UPDATE events SET payload=? WHERE event_id=?", ('{"tampered":true}', source.event_id)
        )
        store._conn.commit()
        store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "resolved"},
            causation_id=source.event_id, skip_rbac=True, skip_intercept=True,
        )

        store.prune_expired()

        assert store.get_event(source.event_id) is not None
        assert store._conn.execute(
            "SELECT 1 FROM sla_retention_pins WHERE event_id=?", (source.event_id,)
        ).fetchone() is not None
        assert store._conn.execute(
            "SELECT 1 FROM event_chain_archive WHERE event_id=?", (source.event_id,)
        ).fetchone() is None
        assert store.verify_chain(since_checkpoint=True)["ok"] is False
        assert "retained SLA source hash mismatch" in caplog.text


def test_multiple_retained_sla_sources_stay_in_ordered_chain_walk(tmp_path, monkeypatch):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    with EventStore(tmp_path, retention_days=1, auto_prune=False) as store:
        first, _ = store.publish(topic="x", producer_id="agy", schema_version="1.0", payload={"n": 1}, sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True)
        store.publish(topic="x", producer_id="agy", schema_version="1.0", payload={"n": 2}, skip_rbac=True, skip_intercept=True)
        third, _ = store.publish(topic="x", producer_id="agy", schema_version="1.0", payload={"n": 3}, sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True)
        last, _ = store.publish(topic="x", producer_id="agy", schema_version="1.0", payload={"n": 4}, skip_rbac=True, skip_intercept=True)
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 2
        assert store.get_event(first.event_id) is not None
        assert store.get_event(third.event_id) is not None
        assert store.get_event(last.event_id) is None
        assert store.verify_chain(since_checkpoint=True)["ok"]
        snapshot = store.db_path
        store.close()
        _validate_snapshot_chain(snapshot)
        with closing(sqlite3.connect(snapshot)) as conn:
            conn.execute("DELETE FROM event_chain_archive WHERE event_id=2")
            conn.commit()
        with pytest.raises(ValueError, match="retained/archive chain discontinuity"):
            _validate_snapshot_chain(snapshot)


def test_pending_legacy_row_blocks_checkpoint_advance_past_legacy_anchor(tmp_path, monkeypatch, cutover_legacy_events):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    with EventStore(tmp_path, retention_days=1, auto_prune=False) as store:
        store._conn.executemany(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,pending_until) "
            "VALUES('old','agy','2020-01-01T00:00:00Z','1.0','{}',?,?)",
            [("PENDING_APPROVAL", "2020-01-02T00:00:00Z"), ("PUBLISHED", None), ("PUBLISHED", None)],
        )
        cutover_legacy_events(store)
        anchor_id = int(store._meta("checkpoint_event_id"))
        later, _ = store.publish(
            topic="old", producer_id="agy", schema_version="1.0", payload={"later": True},
            skip_rbac=True, skip_intercept=True,
        )
        Clock.value = start + timedelta(days=2)
        store.prune_expired()
        assert store._meta("checkpoint_event_id") == str(anchor_id)
        assert store._meta("checkpoint_legacy") == "1"
        assert store.get_event(later.event_id) is not None


def test_checkpoint_sla_pin_hash_is_bound_to_checkpoint(tmp_path, monkeypatch):
    from agentbus.canonical import event_digest

    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    store = EventStore(tmp_path, retention_days=1, auto_prune=False)
    try:
        source, _ = store.publish(
            topic="x", producer_id="agy", schema_version="1.0", payload={"n": 1},
            sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True,
        )
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 0
        assert store._meta("checkpoint_event_id") == str(source.event_id)
        row = store._conn.execute("SELECT * FROM events WHERE event_id=?", (source.event_id,)).fetchone()
        changed_payload = '{"n":2}'
        changed = dict(row)
        changed["payload"] = changed_payload
        rewritten_hash = event_digest(str(row["prev_hash"]), store._chain_body_from_row(changed))
        store._conn.execute(
            "UPDATE events SET payload=?,hash=? WHERE event_id=?",
            (changed_payload, rewritten_hash, source.event_id),
        )
        store._conn.commit()
        assert store.verify_chain()["ok"] is False
        snapshot = store.db_path
        store.close()
        with pytest.raises(ValueError, match="checkpoint mismatch"):
            _validate_snapshot_chain(snapshot)
    finally:
        store.close()


def test_snapshot_verifies_retained_legacy_anchor_after_checkpoint_advances(tmp_path, monkeypatch, cutover_legacy_events):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)

    class Clock:
        value = start

        @classmethod
        def now(cls, tz=None):
            return cls.value.astimezone(tz) if tz else cls.value

    monkeypatch.setattr(store_module, "datetime", Clock)
    store = EventStore(tmp_path, retention_days=1, auto_prune=False)
    try:
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,sla_deadline,sla_cleared) "
            "VALUES('old','agy','2020-01-01T00:00:00Z','1.0','{}','PUBLISHED',"
            "'2020-01-02T00:00:00Z',0)"
        )
        cutover_legacy_events(store)
        anchor_id = int(store._meta("checkpoint_event_id"))
        later, _ = store.publish(topic="old", producer_id="agy", schema_version="1.0", payload={"later": True}, skip_rbac=True, skip_intercept=True)
        Clock.value = start + timedelta(days=2)
        assert store.prune_expired() == 1
        assert store._meta("checkpoint_event_id") == str(later.event_id)
        assert store._meta("legacy_anchor_event_id") == str(anchor_id)
        assert store.verify_chain(since_checkpoint=True)["ok"]
        store._conn.execute("UPDATE events SET payload=? WHERE event_id=?", ('{"tampered":true}', anchor_id))
        store._conn.commit()
        assert store.verify_chain()["ok"] is False
        snapshot = store.db_path
        store.close()
        with pytest.raises(ValueError, match="snapshot event chain checkpoint mismatch"):
            _validate_snapshot_chain(snapshot)
    finally:
        store.close()


def test_snapshot_checks_legacy_pin_checkpoint_hash_with_empty_archive(tmp_path, cutover_legacy_events):
    store = EventStore(tmp_path, auto_prune=False)
    try:
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,sla_deadline,sla_cleared) "
            "VALUES('old','agy','2020-01-01T00:00:00Z','1.0','{}','PUBLISHED','2020-01-02T00:00:00Z',0)"
        )
        cutover_legacy_events(store)
        anchor_id = int(store._meta("legacy_anchor_event_id"))
        checkpoint, _ = store.publish(
            topic="old", producer_id="agy", schema_version="1.0",
            payload={"checkpoint": True}, skip_rbac=True, skip_intercept=True,
        )
        store._conn.execute(
            "INSERT OR IGNORE INTO sla_retention_pins(event_id) VALUES(?)", (anchor_id,)
        )
        store._set_meta("checkpoint_event_id", str(checkpoint.event_id))
        store._set_meta("checkpoint_hash", "0" * 64)
        store._set_meta("checkpoint_legacy", "0")
        store._conn.commit()
        assert store._conn.execute("SELECT count(*) FROM event_chain_archive").fetchone()[0] == 0
        assert store.verify_chain()["ok"] is False
        snapshot = store.db_path
        store.close()

        with pytest.raises(ValueError, match="snapshot retained/archive chain checkpoint mismatch"):
            _validate_snapshot_chain(snapshot)
    finally:
        store.close()


@pytest.mark.parametrize("variable_limit,count", [
    (3, 13), (7, 13), (32766, 32764), (32766, 32765), (32766, 32766), (32766, 32767),
])
def test_prune_respects_connection_variable_limit(tmp_path, variable_limit, count, cutover_legacy_events):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        conn = store._conn
        # Published SLA rows carry a committed reply (sla_cleared=1): an
        # unresolved SLA source is a retry intent that pins the prefix.
        conn.executemany(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,sla_deadline,sla_cleared) "
            "VALUES(?,'codex','2020-01-01T00:00:00Z','1.0','{}',?,?,?)",
            (("old." + str(n % 2), "PENDING_APPROVAL" if n % 2 else "PUBLISHED",
              None if n % 2 else "2020-01-02T00:00:00Z", 0 if n % 2 else 1) for n in range(count)),
        )
        store._rebuild_counters_locked()
        conn.commit()
        cutover_legacy_events(store)
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, variable_limit)
        if conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) < variable_limit:
            pytest.skip("SQLite build clamps the requested variable limit")
        assert store.prune_expired() == count
        assert not conn.in_transaction
        assert conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
        assert store._meta("checkpoint_event_id") == str(count)
        assert all(row[0] == 0 for row in conn.execute(
            "SELECT value FROM counters WHERE name!='latest_event_id'"
        ))
        assert store.latest_event_id() == count
        assert store.prune_expired() == 0


@pytest.mark.parametrize("interrupt", [False, True])
def test_prune_chunks_keep_checkpoint_counters_artifacts_and_outbox_atomic(tmp_path, monkeypatch, interrupt):
    from agentbus import store as store_module
    from agentbus.task_outbox import install_capture

    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2020, 1, 1, tzinfo=timezone.utc)

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        conn = store._conn
        install_capture(conn, [("codex", "agy")])
        monkeypatch.setattr(store_module, "datetime", OldDatetime)
        events = [
            store.publish(topic="test", producer_id="codex", schema_version="1.0",
                          payload={"n": n, "artifacts": [
                              {"type": "file_content", "name": "evidence", "content": str(n)}
                          ]}, skip_rbac=True)[0] for n in range(14)
        ]
        monkeypatch.setattr(store_module, "datetime", datetime)
        # Delivered tombstones may be compacted, but a pending row pins the suffix.
        conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex','{}','digest','DELIVERED')",
            ((event.event_id,) for event in events[:13]),
        )
        conn.execute("INSERT INTO inbox_outbox VALUES(?,'codex','{}',NULL,'PENDING')",
                     (events[-1].event_id,))
        conn.commit()
        checkpoint_before = store._meta("checkpoint_event_id")
        counters_before = list(conn.execute("SELECT * FROM counters ORDER BY name"))
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 7)
        if interrupt:
            conn.execute(
                "CREATE TRIGGER interrupt_prune BEFORE DELETE ON events WHEN OLD.event_id=6 "
                "BEGIN SELECT RAISE(ABORT,'prune interrupted'); END"
            )
            conn.commit()
            with pytest.raises(sqlite3.IntegrityError, match="prune interrupted"):
                store.prune_expired()
            assert not conn.in_transaction
            assert conn.execute("SELECT count(*) FROM events").fetchone()[0] == 14
            assert conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 14
            assert conn.execute("SELECT count(*) FROM inbox_outbox WHERE envelope_json IS NOT NULL").fetchone()[0] == 14
            assert store._meta("checkpoint_event_id") == checkpoint_before
            assert list(conn.execute("SELECT * FROM counters ORDER BY name")) == counters_before
            conn.execute("DROP TRIGGER interrupt_prune")
        assert store.prune_expired() == 13
        assert [row[0] for row in conn.execute("SELECT event_id FROM events")] == [14]
        assert [row[0] for row in conn.execute("SELECT event_id FROM artifacts")] == [14]
        outbox = [tuple(row) for row in conn.execute("SELECT event_id, state, envelope_digest, envelope_json FROM inbox_outbox ORDER BY event_id")]
        assert outbox[:13] == [(i, "DELIVERED", "digest", None) for i in range(1, 14)]
        assert outbox[13] == (14, "PENDING", None, "{}")
        assert len(outbox) == 14
        assert store.verify_chain(since_checkpoint=True)["ok"]
        assert store._meta("checkpoint_event_id") == "13"
        assert dict(conn.execute("SELECT name,value FROM counters"))["total_events"] == 1
        assert store.prune_expired() == 0
