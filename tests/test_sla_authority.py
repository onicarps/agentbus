"""Fail-closed SLA expiry authority and raw SQLite defense tests."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys

import pytest

from agentbus.store import EventStore, STATUS_PUBLISHED, STATUS_TIMEOUT_FAILED


def _publish_expired(store: EventStore, summary: str = "authority test") -> int:
    event, _ = store.publish(
        topic="okf/handoff",
        producer_id="agy",
        schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": summary},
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

# --- Same-UID multi-process residuals (design section 6.4) -------------------
#
# AgentBus is a same-UID local tool. The SQLite triggers are defense in depth
# for legacy and non-forging callers; they do not exclude a same-UID process
# that opens events.db with raw SQL. The tests below run every adversarial step
# in a separate OS process with its own sqlite3 connection, record the raw-SQL
# bypasses as documented residuals, and check that the public EventStore
# routes stay HELD regardless.

_FENCE_TRIGGERS = {
    "agentbus_sla_timeout_status_fence",
    "agentbus_sla_timeout_insert_fence",
    "agentbus_sla_dead_letter_fence",
}
_CONSTANT_HOLD_CONDITIONS = {
    "inventory_unattested",
    "writer_fence_unenforced",
    "restore_provenance_unverifiable",
}
_RAW_TIMEOUT_INSERT_SQL = (
    "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status) "
    "VALUES('okf/handoff','same-uid-raw-sql','2020-01-01T00:00:00Z','1.0','{}','TIMEOUT_FAILED')"
)
_RAW_TIMEOUT_INSERT_EXPLICIT_ID_SQL = (
    "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
    "VALUES(?,'okf/handoff','same-uid-raw-sql','2020-01-01T00:00:00Z','1.0','{}','TIMEOUT_FAILED')"
)
_RAW_DEAD_LETTER_INSERT_SQL = (
    "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,causation_id) "
    "VALUES('okf/dead-letter','agentbus','2020-01-01T00:00:00Z','1.0',?,?)"
)
_RAW_AUTHORIZATION_INSERT_SQL = (
    "INSERT INTO sla_timeout_authorizations(event_id, attempt_id, created_at) "
    "VALUES(?, 'same-uid-raw-sql', '2020-01-01T00:00:00Z')"
)
_TRIGGER_NAMES_SQL = "SELECT name FROM sqlite_master WHERE type='trigger' ORDER BY name"

# Runs as `python -c`, so sys.argv is ['-c', db_path, steps_json]. Each step is
# one BEGIN IMMEDIATE transaction; rows are those of the step's last statement.
_SAME_UID_SQL_PROCESS = r"""
import json, os, sqlite3, sys

db_path, steps = sys.argv[1], json.loads(sys.argv[2])
conn = sqlite3.connect(db_path, timeout=10, isolation_level=None)
results = {}
try:
    for step in steps:
        rows = []
        try:
            conn.execute("BEGIN IMMEDIATE")
            for sql, params in step["statements"]:
                rows = [list(row) for row in conn.execute(sql, params).fetchall()]
            conn.execute("COMMIT")
            results[step["label"]] = {"ok": True, "rows": rows}
        except sqlite3.Error as exc:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            results[step["label"]] = {
                "ok": False, "error_type": type(exc).__name__, "error": str(exc),
            }
finally:
    conn.close()
print(json.dumps({
    "pid": os.getpid(),
    "uid": os.getuid(),
    "sqlite_version": sqlite3.sqlite_version,
    "sqlite_version_info": list(sqlite3.sqlite_version_info),
    "unsafe_sqlite_override": os.environ.get("AGENTBUS_ALLOW_UNSAFE_SQLITE"),
    "results": results,
}))
"""


def _run_same_uid_sql_process(db_path, steps: list[dict]) -> dict:
    """Run raw SQL steps in a distinct same-UID OS process with its own connection."""

    env = {k: v for k, v in os.environ.items() if k != "AGENTBUS_ALLOW_UNSAFE_SQLITE"}
    completed = subprocess.run(
        [sys.executable, "-c", _SAME_UID_SQL_PROCESS, str(db_path), json.dumps(steps)],
        capture_output=True, text=True, check=True, timeout=20, env=env,
    )
    result = json.loads(completed.stdout)
    assert result["pid"] != os.getpid()
    assert result["uid"] == os.getuid()
    assert tuple(result["sqlite_version_info"]) >= (3, 51, 3)
    assert result["sqlite_version"] == sqlite3.sqlite_version
    assert result["unsafe_sqlite_override"] is None
    assert [step["label"] for step in steps] == list(result["results"])
    return result


def _step(label: str, *statements: tuple[str, list]) -> dict:
    return {"label": label, "statements": [[sql, list(params)] for sql, params in statements]}


def _sla_breach_payload(event_id: int) -> str:
    return json.dumps({"reason": "SLA_BREACH", "original_event_id": event_id})


def _unauthorized_timeout_steps(event_id: int) -> list[dict]:
    return [
        _step("timeout_update",
              ("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", [event_id])),
        _step("timeout_insert", (_RAW_TIMEOUT_INSERT_SQL, [])),
        _step("dead_letter_insert",
              (_RAW_DEAD_LETTER_INSERT_SQL, [_sla_breach_payload(event_id), event_id])),
    ]


def _assert_rejected_unauthorized(result: dict, *labels: str) -> None:
    for label in labels:
        outcome = result["results"][label]
        assert outcome["ok"] is False, label
        assert outcome["error_type"] == "IntegrityError", label
        assert "agentbus_sla_timeout_unauthorized" in outcome["error"], label


def _assert_held(decision: dict, *, fence_missing: bool) -> None:
    assert decision["status"] == "HELD"
    assert decision["allowed"] is False
    assert decision["conditions"] == sorted(set(decision["conditions"]))
    assert _CONSTANT_HOLD_CONDITIONS <= set(decision["conditions"])
    assert ("db_fence_missing" in decision["conditions"]) is fence_missing


def _raw_status(store: EventStore, event_id: int) -> str | None:
    row = store._conn.execute(
        "SELECT status FROM events WHERE event_id=?", (event_id,)
    ).fetchone()
    return None if row is None else row[0]


def _sla_dead_letter_count(store: EventStore, event_id: int) -> int:
    return store._conn.execute(
        "SELECT count(*) FROM events WHERE topic='okf/dead-letter' AND causation_id=? "
        "AND CASE WHEN json_valid(payload) THEN json_extract(payload, '$.reason') END='SLA_BREACH'",
        (event_id,),
    ).fetchone()[0]


def _assert_untouched_overdue(store: EventStore, event_id: int) -> None:
    event = store.get_event(event_id)
    assert event.status == STATUS_PUBLISHED
    assert event.sla_cleared is False
    assert _sla_dead_letter_count(store, event_id) == 0


def _assert_public_expiry_held(store: EventStore, event_id: int, *, fence_missing: bool) -> None:
    assert store.expire_sla_breaches() == []
    page = store.poll("okf/handoff", since_id=0, limit=50)
    _assert_held(page["sla_expiry"], fence_missing=fence_missing)
    assert event_id in page["held_sla_event_ids"]
    _assert_held(store.sla_expiry_status(), fence_missing=fence_missing)
    _assert_untouched_overdue(store, event_id)


@pytest.mark.skipif(
    os.name != "posix" or sqlite3.sqlite_version_info < (3, 51, 3),
    reason="same-UID process residuals are characterized on POSIX with SQLite >= 3.51.3",
)
def test_same_uid_process_raw_authorization_row_bypass_is_documented_residual_public_expiry_held(tmp_path):
    """Documented same-UID residual, not an approved product path (design 6.4).

    A separate same-UID process is rejected by the triggers until it writes its
    own sla_timeout_authorizations row; with that row its raw timeout and SLA
    dead-letter writes commit, because triggers do not stop a same-UID raw-SQL
    writer. The public EventStore routes still hold and expire nothing, even
    for an overdue event that carries a forged authorization row.
    """

    with EventStore(tmp_path, auto_prune=False) as store:
        bypassed_id = _publish_expired(store, "raw-sql bypass target")
        held_id = _publish_expired(store, "forged authorization, still held")
        assert bypassed_id != held_id

        before = _run_same_uid_sql_process(store.db_path, _unauthorized_timeout_steps(bypassed_id))
        _assert_rejected_unauthorized(before, "timeout_update", "timeout_insert", "dead_letter_insert")
        _assert_untouched_overdue(store, bypassed_id)

        tamper = _run_same_uid_sql_process(store.db_path, [
            _step(
                "forged_authorization_timeout_and_dead_letter",
                (_RAW_AUTHORIZATION_INSERT_SQL, [bypassed_id]),
                ("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", [bypassed_id]),
                (_RAW_DEAD_LETTER_INSERT_SQL, [_sla_breach_payload(bypassed_id), bypassed_id]),
            ),
            _step("forged_authorization_only", (_RAW_AUTHORIZATION_INSERT_SQL, [held_id])),
        ])
        assert tamper["pid"] != before["pid"]
        assert tamper["results"]["forged_authorization_timeout_and_dead_letter"]["ok"] is True
        assert tamper["results"]["forged_authorization_only"]["ok"] is True

        # The residual: the raw-SQL writer committed a timeout and an SLA dead letter.
        assert _raw_status(store, bypassed_id) == STATUS_TIMEOUT_FAILED
        assert _sla_dead_letter_count(store, bypassed_id) == 1

        assert store._conn.execute(
            "SELECT 1 FROM sla_timeout_authorizations WHERE event_id=?", (held_id,)
        ).fetchone()
        _assert_public_expiry_held(store, held_id, fence_missing=False)
        assert store._conn.execute(
            "SELECT 1 FROM sla_timeout_authorizations WHERE event_id=?", (held_id,)
        ).fetchone()


@pytest.mark.skipif(
    os.name != "posix" or sqlite3.sqlite_version_info < (3, 51, 3),
    reason="same-UID process residuals are characterized on POSIX with SQLite >= 3.51.3",
)
def test_same_uid_process_raw_insert_fence_bypass_boundary_is_documented_residual_public_expiry_held(tmp_path):
    """Documented same-UID residual, not an approved product path (design 3.3, 6.4).

    From a separate same-UID process, an omitted-rowid TIMEOUT_FAILED insert is
    rejected even with an authorization row for the next positive event id,
    because NEW.event_id is -1 in the BEFORE INSERT trigger. A raw-SQL writer
    still gets past the insert fence with an explicit event_id plus a matching
    authorization row, or with an authorization row keyed -1. The triggers do
    not stop such a writer; the public expiry route stays HELD throughout.
    """

    with EventStore(tmp_path, auto_prune=False) as store:
        overdue_id = _publish_expired(store)
        next_id = store._conn.execute(
            "SELECT seq + 1 FROM sqlite_sequence WHERE name='events'"
        ).fetchone()[0]
        explicit_id = next_id + 1000

        result = _run_same_uid_sql_process(store.db_path, [
            _step(
                "omitted_rowid_positive_authorization",
                (_RAW_AUTHORIZATION_INSERT_SQL, [next_id]),
                (_RAW_TIMEOUT_INSERT_SQL, []),
            ),
            _step(
                "explicit_event_id_with_authorization",
                (_RAW_AUTHORIZATION_INSERT_SQL, [explicit_id]),
                (_RAW_TIMEOUT_INSERT_EXPLICIT_ID_SQL, [explicit_id]),
                ("SELECT event_id, status FROM events WHERE event_id=?", [explicit_id]),
            ),
            _step(
                "omitted_rowid_minus_one_authorization",
                (_RAW_AUTHORIZATION_INSERT_SQL, [-1]),
                (_RAW_TIMEOUT_INSERT_SQL, []),
                ("SELECT event_id, status FROM events WHERE rowid=last_insert_rowid()", []),
            ),
        ])

        _assert_rejected_unauthorized(result, "omitted_rowid_positive_authorization")
        assert _raw_status(store, next_id) is None
        assert store._conn.execute(
            "SELECT 1 FROM sla_timeout_authorizations WHERE event_id=?", (next_id,)
        ).fetchone() is None

        explicit = result["results"]["explicit_event_id_with_authorization"]
        assert explicit["ok"] is True
        assert explicit["rows"] == [[explicit_id, STATUS_TIMEOUT_FAILED]]
        assert _raw_status(store, explicit_id) == STATUS_TIMEOUT_FAILED

        minus_one = result["results"]["omitted_rowid_minus_one_authorization"]
        assert minus_one["ok"] is True
        [[minus_one_event_id, minus_one_status]] = minus_one["rows"]
        assert minus_one_event_id > explicit_id
        assert minus_one_status == STATUS_TIMEOUT_FAILED
        assert _raw_status(store, minus_one_event_id) == STATUS_TIMEOUT_FAILED

        _assert_public_expiry_held(store, overdue_id, fence_missing=False)


@pytest.mark.skipif(
    os.name != "posix" or sqlite3.sqlite_version_info < (3, 51, 3),
    reason="same-UID process residuals are characterized on POSIX with SQLite >= 3.51.3",
)
def test_same_uid_process_dropped_trigger_residual_is_held_then_repaired_on_reopen(tmp_path):
    """Documented same-UID residual, not an approved product path (design 6.4).

    A separate same-UID process can DROP TRIGGER, and while the trigger is gone
    its raw timeout UPDATE commits without any authorization row. The
    evaluator reports db_fence_missing and public expiry stays HELD. A
    new-version reopen reinstalls the fence, after which a fresh process with
    a fresh connection is rejected again; the triggers still do not stop a
    same-UID writer that drops them again.
    """

    parent_pid = os.getpid()
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store, "held across trigger drop")
        window_id = _publish_expired(store, "unprotected window target")
        assert event_id != window_id
        db_path = store.db_path

        first = _run_same_uid_sql_process(db_path, [
            *_unauthorized_timeout_steps(event_id),
            _step("drop_status_fence", ("DROP TRIGGER agentbus_sla_timeout_status_fence", [])),
            _step("trigger_names", (_TRIGGER_NAMES_SQL, [])),
            _step(
                "unprotected_window_timeout_update",
                ("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", [window_id]),
            ),
        ])
        _assert_rejected_unauthorized(first, "timeout_update", "timeout_insert", "dead_letter_insert")
        assert first["results"]["drop_status_fence"]["ok"] is True
        remaining = {row[0] for row in first["results"]["trigger_names"]["rows"]}
        assert "agentbus_sla_timeout_status_fence" not in remaining
        assert remaining == _FENCE_TRIGGERS - {"agentbus_sla_timeout_status_fence"}
        # The residual: with the trigger dropped, an unauthorized raw timeout commits.
        assert first["results"]["unprotected_window_timeout_update"]["ok"] is True
        assert _raw_status(store, window_id) == STATUS_TIMEOUT_FAILED

        _assert_public_expiry_held(store, event_id, fence_missing=True)

    with EventStore(tmp_path, auto_prune=False) as reopened:
        names = {row[0] for row in reopened._conn.execute(_TRIGGER_NAMES_SQL)}
        assert _FENCE_TRIGGERS <= names
        _assert_public_expiry_held(reopened, event_id, fence_missing=False)

        second = _run_same_uid_sql_process(db_path, [
            _step("trigger_names", (_TRIGGER_NAMES_SQL, [])),
            *_unauthorized_timeout_steps(event_id),
        ])
        assert second["pid"] != parent_pid
        assert second["pid"] != first["pid"]
        assert _FENCE_TRIGGERS <= {row[0] for row in second["results"]["trigger_names"]["rows"]}
        _assert_rejected_unauthorized(second, "timeout_update", "timeout_insert", "dead_letter_insert")
        _assert_public_expiry_held(reopened, event_id, fence_missing=False)


@pytest.mark.skipif(
    os.name != "posix" or sqlite3.sqlite_version_info < (3, 51, 3),
    reason="same-UID process residuals are characterized on POSIX with SQLite >= 3.51.3",
)
def test_same_uid_process_dropped_authorization_table_residual_fails_closed_then_repaired_on_reopen(tmp_path):
    """Documented same-UID residual, not an approved product path (design 6.4).

    A separate same-UID process can DROP TABLE sla_timeout_authorizations. The
    remaining triggers then make every events insert fail closed with
    "no such table", and the evaluator reports db_fence_missing while public
    expiry stays HELD. A new-version reopen recreates the table, publishing
    works again, and a fresh process with a fresh connection is rejected on
    unauthorized timeout and dead-letter writes.
    """

    parent_pid = os.getpid()
    with EventStore(tmp_path, auto_prune=False) as store:
        event_id = _publish_expired(store)
        db_path = store.db_path

        first = _run_same_uid_sql_process(db_path, [
            *_unauthorized_timeout_steps(event_id),
            _step("drop_authorization_table", ("DROP TABLE sla_timeout_authorizations", [])),
            _step(
                "authorization_table_present",
                ("SELECT count(*) FROM sqlite_master WHERE type='table' "
                 "AND name='sla_timeout_authorizations'", []),
            ),
            _step(
                "plain_event_insert",
                ("INSERT INTO events(topic,producer_id,timestamp,schema_version,payload) "
                 "VALUES('okf/handoff','same-uid-raw-sql','2020-01-01T00:00:00Z','1.0','{}')", []),
            ),
        ])
        _assert_rejected_unauthorized(first, "timeout_update", "timeout_insert", "dead_letter_insert")
        assert first["results"]["drop_authorization_table"]["ok"] is True
        assert first["results"]["authorization_table_present"]["rows"] == [[0]]
        plain_insert = first["results"]["plain_event_insert"]
        assert plain_insert["ok"] is False
        assert plain_insert["error_type"] == "OperationalError"
        assert "no such table" in plain_insert["error"]

        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            store.publish(
                topic="okf/handoff", producer_id="agy", schema_version="1.0",
                payload={"from": "agy", "to": "codex", "summary": "blocked publish"},
            )
        store._conn.rollback()
        _assert_public_expiry_held(store, event_id, fence_missing=True)

    with EventStore(tmp_path, auto_prune=False) as reopened:
        assert reopened._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sla_timeout_authorizations'"
        ).fetchone()
        _assert_public_expiry_held(reopened, event_id, fence_missing=False)
        recovered, _ = reopened.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "publish after repair"},
        )
        assert reopened.get_event(recovered.event_id).status == STATUS_PUBLISHED

        second = _run_same_uid_sql_process(db_path, _unauthorized_timeout_steps(event_id))
        assert second["pid"] != parent_pid
        assert second["pid"] != first["pid"]
        _assert_rejected_unauthorized(second, "timeout_update", "timeout_insert", "dead_letter_insert")
        _assert_public_expiry_held(reopened, event_id, fence_missing=False)
