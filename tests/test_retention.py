"""Retention pruning tests."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from agentbus.store import EventStore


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
        assert all(row[0] == 0 for row in conn.execute("SELECT value FROM counters"))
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
        assert outbox[13][:2] == (14, "PENDING") and outbox[13][3] is not None
        assert len(outbox) == 14
        assert store.verify_chain(since_checkpoint=True)["ok"]
        assert store._meta("checkpoint_event_id") == "13"
        assert dict(conn.execute("SELECT name,value FROM counters"))["total_events"] == 1
        assert store.prune_expired() == 0