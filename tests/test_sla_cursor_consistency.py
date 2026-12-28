"""Deterministic development regressions for Factory mission 64147 on 8308117."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import store as store_module, task_backup, task_inbox, task_outbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending
from agentbus.task_shadow import initialize_shadow


def publish(store, summary="work", **kwargs):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": summary},
        skip_rbac=True, skip_intercept=True, **kwargs,
    )[0]


def capture(workspace, store):
    bootstrap_workspace_identity(workspace)
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))
    install_capture(store._conn, [("codex", "agy")])


class Clock(datetime):
    value = datetime(2030, 1, 1, tzinfo=timezone.utc)

    @classmethod
    def now(cls, tz=None):
        return cls.value


def test_retry_cursor_contention_keeps_unrelated_poll_and_durable_queue(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        ordinary, _ = store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                                    payload={}, skip_rbac=True)
        store._conn.execute("CREATE TABLE hitl_expiry_notices(event_id INTEGER PRIMARY KEY, schema_version TEXT, payload TEXT)")
        store._conn.execute("INSERT INTO hitl_expiry_notices VALUES(99,'1.0',?)",
                            (json.dumps({"from": "hitl", "to": "codex", "summary": "queued"}),))
        store._set_meta("hitl_expiry_retry_cursor", "7")
        store._conn.commit()
        store._conn.execute("PRAGMA busy_timeout=0")
        with closing(sqlite3.connect(store.db_path, isolation_level=None)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            for _ in range(2):
                assert [row["event_id"] for row in store.poll("test/routine")["events"]] == [ordinary.event_id]
                assert store._meta("hitl_expiry_retry_cursor") == "7"
                assert store._conn.execute("SELECT event_id FROM hitl_expiry_notices").fetchone()[0] == 99
                assert not store._conn.in_transaction
            writer.rollback()
    with EventStore(tmp_path, auto_prune=False) as store:
        notices = store.poll("okf/handoff")["events"]
        assert len(notices) == 1 and notices[0]["causation_id"] == 99
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0


@pytest.mark.parametrize("ttl_elapsed", [False, True])
def test_approval_samples_clock_after_real_writer_reservation(tmp_path, monkeypatch, sqlite_contention, ttl_elapsed):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)
    Clock.value = start
    monkeypatch.setattr(store_module, "datetime", Clock)
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, status="PENDING_APPROVAL",
                        pending_until=(start + timedelta(minutes=1 if ttl_elapsed else 10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        sla_timeout_minutes=1)
        store._conn.execute("PRAGMA busy_timeout=0")
        raw = store._conn
        # Approval has no automatic retry. Retry only BEGIN after the fixture
        # observes a real SQLITE_BUSY, then let its writer release and jump time.
        with sqlite_contention(store, store.db_path,
                               on_release=lambda: setattr(Clock, "value", start + timedelta(minutes=2))):
            observed = store._conn

            class Reserve:
                def __getattr__(self, name):
                    return getattr(observed, name)

                def execute(self, sql, *args):
                    if sql != "BEGIN IMMEDIATE":
                        return observed.execute(sql, *args)
                    try:
                        return observed.execute(sql, *args)
                    except sqlite3.OperationalError as exc:
                        assert exc.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY
                        raw.execute("PRAGMA busy_timeout=5000")
                        return raw.execute(sql, *args)

            store._conn = Reserve()
            if ttl_elapsed:
                with pytest.raises(ValueError, match="event_not_pending"):
                    store.approve_event(event.event_id, "human")
            else:
                result = store.approve_event(event.event_id, "human")
                assert result["event"]["sla_deadline"] == "2030-01-01T00:03:00Z"
                assert store._conn.execute("SELECT value FROM counters WHERE name='sla_active'").fetchone()[0] == 1
        updated = store.get_event(event.event_id)
        assert updated.status == ("PENDING_APPROVAL" if ttl_elapsed else "PUBLISHED")
        assert not store._conn.in_transaction
        assert store.verify_chain()["ok"]


@pytest.mark.parametrize("resolution", ["reply", "timeout"])
def test_held_sla_retains_source_without_blocking_prefix(
    tmp_path, monkeypatch, resolution, sla_expiry_test_authorization
):
    start = datetime(2030, 1, 1, tzinfo=timezone.utc)
    Clock.value = start
    monkeypatch.setattr(store_module, "datetime", Clock)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, retention_days=1, auto_prune=False) as store:
        capture(tmp_path, store)
        event = publish(store, sla_timeout_minutes=2880)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        Clock.value = start + timedelta(hours=25)
        assert store.prune_expired() == 0
        assert store.get_event(event.event_id).sla_deadline == "2030-01-03T00:00:00Z"
        assert store.verify_chain()["ok"]
        source_hash = store._conn.execute("SELECT hash FROM events WHERE event_id=?", (event.event_id,)).fetchone()[0]
        if resolution == "reply":
            publish(store, "resolved", causation_id=event.event_id)
            assert store._conn.execute("SELECT value FROM counters WHERE name='sla_active'").fetchone()[0] == 0
        else:
            Clock.value = start + timedelta(days=3)
            with sla_expiry_test_authorization():
                assert store.expire_sla_breaches() == [event.event_id]
            assert store._conn.execute("SELECT status FROM inbox_outbox_terminal WHERE event_id=?",
                                       (event.event_id,)).fetchone()[0] == "TIMEOUT_FAILED"
        # Publication's post-commit prune has already released this prefix.
        assert store.prune_expired() == 0
        assert store.get_event(event.event_id) is None
        assert store._meta("checkpoint_hash") == source_hash
        assert store.verify_chain(since_checkpoint=True)["ok"]


@pytest.mark.parametrize("resolution", ["reply", "timeout"])
@pytest.mark.parametrize("limit", [1, 2, 50])
def test_poll_advances_past_held_sla_without_losing_order(
    tmp_path, resolution, limit, sla_expiry_test_authorization
):
    with EventStore(tmp_path, auto_prune=False) as store:
        first = publish(store, "first")
        hidden = publish(store, "temporarily hidden", sla_timeout_minutes=1)
        last = publish(store, "last")
        store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (hidden.event_id,))
        store._conn.execute("CREATE TRIGGER reject_notice BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
        store._conn.commit()
        cursor, seen = 0, []
        held = []
        for _ in range(3):
            page = store.poll("okf/handoff", since_id=cursor, limit=limit)
            seen.extend(row["event_id"] for row in page["events"])
            held.extend(page["held_sla_event_ids"])
            cursor = page["latest_id"]
            assert page["visibility_barrier"] is None
            if not page["has_more"]:
                break
        assert seen == [first.event_id, hidden.event_id, last.event_id]
        assert held == [hidden.event_id]
        if resolution == "reply":
            reply = publish(store, "late reply", causation_id=hidden.event_id)
            expected = [reply.event_id]
        else:
            with sla_expiry_test_authorization():
                with pytest.raises(sqlite3.IntegrityError, match="notice unavailable"):
                    store.expire_sla_breaches()
            assert store.get_event(hidden.event_id).status == "PUBLISHED"
            assert store.poll("okf/dead-letter", since_id=0)["events"] == []
            store._conn.execute("DROP TRIGGER reject_notice")
            store._conn.commit()
            with sla_expiry_test_authorization():
                assert store.expire_sla_breaches() == [hidden.event_id]
            expected = []
        delivered = []
        for _ in range(5):
            page = store.poll("okf/handoff", since_id=cursor, limit=limit)
            delivered.extend(row["event_id"] for row in page["events"])
            cursor = page["latest_id"]
            if not page["has_more"]:
                break
        assert delivered == expected
        if resolution == "timeout":
            assert store.get_event(hidden.event_id).status == "TIMEOUT_FAILED"
            assert len(store.poll("okf/dead-letter", since_id=0)["events"]) == 1
            assert cursor >= last.event_id


@pytest.mark.parametrize("topic", [None, "okf/handoff"])
def test_pending_review_filters_expired_rows_before_limit_without_losing_retry(tmp_path, monkeypatch, topic):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY")
    with EventStore(tmp_path, auto_prune=False) as store:
        expired = publish(store, "expired", status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        live = publish(store, "live", status="PENDING_APPROVAL", pending_until="2999-01-01T00:00:00Z")
        store._conn.execute("CREATE TRIGGER reject_notice BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
        store._conn.commit()
        assert [row["event_id"] for row in store.review_pending(topic=topic, limit=1)] == [live.event_id]
        assert store.get_event(expired.event_id).status == "PENDING_APPROVAL"
        with pytest.raises(ValueError, match="event_not_pending"):
            store.approve_event(expired.event_id, "human")
        store._conn.execute("DROP TRIGGER reject_notice")
        store._conn.commit()
        assert store.expire_pending() == [expired.event_id]


def unbound_quarantine(workspace, store):
    capture(workspace, store)
    event = publish(store)
    original = store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0]
    body = json.dumps(json.loads(original), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert task_outbox._quarantine_delivery(
        store._conn, event.event_id, "codex", original, body,
        hashlib.sha256(body.encode()).hexdigest(), "legacy unbound fixture",
    )
    return event


@pytest.mark.parametrize("prebound", [False, True])
@pytest.mark.parametrize("interrupted", [False, True])
def test_definite_ineligible_adoption_releases_only_new_binding(tmp_path, monkeypatch, prebound, interrupted):
    wrong, correct = tmp_path / "wrong.db", tmp_path / "correct.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = unbound_quarantine(tmp_path, store)
        with TaskInbox(wrong, workspace=tmp_path):
            pass
        with TaskInbox(correct, workspace=tmp_path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        if prebound:
            task_outbox._bind_delivery_destination(store._conn, event.event_id, "codex", wrong)
        if interrupted:
            write = TaskInbox._write
            def interrupt(inbox, operation):
                if operation.__name__ == "replace":
                    raise OSError("interrupted before receipt")
                return write(inbox, operation)
            with monkeypatch.context() as patch:
                patch.setattr(TaskInbox, "_write", interrupt)
                with pytest.raises(OSError, match="interrupted"):
                    adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                      inbox_path=wrong, actor="op", reason="wrong inbox")
            assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 1
            assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(wrong)
        with pytest.raises(ValueError, match="existing unclaimed"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=wrong, actor="op", reason="wrong inbox")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        bindings = list(store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations"))
        assert [row[0] for row in bindings] == ([str(wrong)] if prebound else [])
        if not prebound:
            assert adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                     inbox_path=correct, actor="op", reason="correct inbox")
            with TaskInbox(correct, workspace=tmp_path) as inbox:
                assert inbox.task_details(task_id)["fence"] == 1
                assert inbox.task_details(task_id)["envelope"]["payload"]["summary"] == "work"


@pytest.mark.parametrize("final_ms", [999, 1000, 1001])
@pytest.mark.parametrize("explicit", [False, True])
def test_claim_does_not_cancel_on_uncommitted_source_deadline(
    tmp_path, monkeypatch, final_ms, explicit, sla_expiry_test_authorization
):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        capture(tmp_path, store)
        event = publish(store, sla_timeout_minutes=1)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        store._conn.execute("UPDATE events SET sla_deadline='1970-01-01T00:00:01Z' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            check = inbox._check_clock
            calls = []
            def final_clock(now):
                calls.append(now)
                return check(final_ms if len(calls) > 1 else now)
            monkeypatch.setattr(inbox, "_check_clock", final_clock)
            monkeypatch.setattr(task_inbox.time, "time", lambda: 0.9)
            claim = inbox.claim("codex", "worker", now_ms=900 if explicit else None)
            task = inbox._conn.execute("SELECT task_id,status,fence FROM task_inbox").fetchone()
            assert claim is not None
            assert task["status"] == "CLAIMED"
            assert task["status"] != "CANCELLED"
            snapshot = inbox.task_details(claim.task_id)
            with sla_expiry_test_authorization():
                assert store.expire_sla_breaches(inbox_event_id=event.event_id) == [event.event_id]
            assert route_pending(store._conn, path, workspace=tmp_path) == 0
            assert inbox.task_details(claim.task_id) == snapshot
            assert inbox.complete(claim, now_ms=final_ms)


@pytest.mark.skipif(os.name == "nt", reason="native Windows paired restore remains disabled")
@pytest.mark.parametrize("snapshot_shadow,destination_shadow", [(False, True), (True, False), (False, False), (True, True)])
def test_restore_requires_matching_shadow_mode(tmp_path, snapshot_shadow, destination_shadow):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        if snapshot_shadow:
            initialize_shadow(path, workspace=tmp_path)
            with closing(sqlite3.connect(path)) as conn:
                assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        else:
            with TaskInbox(path, workspace=tmp_path):
                pass
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    with closing(sqlite3.connect(path)) as conn:
        if destination_shadow:
            conn.execute("CREATE TABLE IF NOT EXISTS task_shadow_mode(singleton INTEGER PRIMARY KEY CHECK(singleton=1))")
        else:
            conn.execute("DROP TABLE IF EXISTS task_shadow_mode")
        conn.commit()
    before = path.read_bytes()
    if snapshot_shadow != destination_shadow:
        with pytest.raises(ValueError, match="shadow"):
            task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="restore")
        assert path.read_bytes() == before
        assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    else:
        task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="restore")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        if destination_shadow:
            with pytest.raises(ValueError, match="shadow"):
                inbox.claim("codex", "worker")
        else:
            assert inbox.claim("codex", "worker") is None


def test_backup_rejects_capacity_paused_binding_to_another_inbox(tmp_path):
    first, other = tmp_path / "first.db", tmp_path / "other.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        capture(tmp_path, store)
        event = publish(store)
        with TaskInbox(first, workspace=tmp_path):
            pass
        with TaskInbox(other, workspace=tmp_path) as inbox:
            inbox.enqueue(event.event_id + 1, "codex", {})
        # Definitive capacity refusal releases new intent, but retains prior intent.
        assert task_outbox._bind_delivery_destination(store._conn, event.event_id, "codex", other)
        assert route_pending(store._conn, other, workspace=tmp_path, high_water_mark=1) == 0
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox_destinations")]
        assert before == [(event.event_id, "codex", str(other))]
        with pytest.raises(ValueError, match="bound to a different inbox"):
            task_backup.backup_paired_databases(store.db_path, first, tmp_path / "invalid")
        assert not (tmp_path / "invalid").exists()
        assert not list(tmp_path.glob(".agentbus-backup-*"))
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM inbox_outbox_destinations")] == before


@pytest.mark.parametrize("failure", ["commit_busy", "write_io"])
def test_retry_cursor_rolls_back_started_transaction_and_only_defers_contention(tmp_path, monkeypatch, failure):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("CREATE TABLE hitl_expiry_notices(event_id INTEGER PRIMARY KEY, schema_version TEXT, payload TEXT)")
        store._conn.execute("INSERT INTO hitl_expiry_notices VALUES(99,'1.0',?)",
                            (json.dumps({"from": "hitl", "to": "codex", "summary": "queued"}),))
        store._conn.execute("CREATE TRIGGER reject_notice BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'keep notice queued'); END")
        store._set_meta("hitl_expiry_retry_cursor", "7")
        store._conn.commit()
        store._conn.execute("PRAGMA busy_timeout=0")
        raw, attempts = store._conn, []
        with closing(sqlite3.connect(store.db_path, isolation_level=None)) as reader:
            class CommitContention:
                def __getattr__(self, name):
                    return getattr(raw, name)

                def commit(self):
                    reader.execute("BEGIN")
                    reader.execute("SELECT * FROM meta").fetchall()
                    try:
                        raw.commit()
                    except sqlite3.OperationalError as exc:
                        attempts.append(exc.sqlite_errorcode & 0xFF)
                        raise
                    finally:
                        reader.rollback()

            if failure == "commit_busy":
                store._conn = CommitContention()
                store._retry_expiry_notices()
                assert attempts == [sqlite3.SQLITE_BUSY]
            else:
                def io_error(*args):
                    raise sqlite3.OperationalError("injected I/O error")
                monkeypatch.setattr(store, "_set_meta", io_error)
                with pytest.raises(sqlite3.OperationalError, match="I/O"):
                    store._retry_expiry_notices()
            store._conn = raw
        assert store._meta("hitl_expiry_retry_cursor") == "7"
        assert not raw.in_transaction
        assert raw.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        assert raw.execute("SELECT count(*) FROM events").fetchone()[0] == 0
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._meta("hitl_expiry_retry_cursor") == "7"
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1


@pytest.mark.parametrize("limit", [1, 50])
def test_expired_tampered_row_does_not_pin_protected_consumer(tmp_path, limit):
    with EventStore(tmp_path, auto_prune=False) as store:
        capture(tmp_path, store)
        set_policy_mode(tmp_path, "protected")
        bad = publish(store, "will be tampered", sla_timeout_minutes=1)
        good = publish(store, "valid")
        store._conn.execute("UPDATE events SET payload=?,sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?",
                            (json.dumps({"from": "agy", "to": "codex", "summary": "tampered"}), bad.event_id))
        store._conn.commit()
        cursor, seen = 0, []
        for _ in range(2):
            page = store.poll("okf/handoff", since_id=cursor, limit=limit)
            cursor = page["latest_id"]
            seen.extend(row["event_id"] for row in page["events"])
            assert all(row["verification_status"] == "verified" for row in page["events"])
        assert seen == [good.event_id]
        assert cursor == good.event_id
        assert store._conn.execute("SELECT status FROM events WHERE event_id=?", (bad.event_id,)).fetchone()[0] == "PUBLISHED"


@pytest.mark.parametrize("boundary", ["before_receipt", "after_receipt"])
@pytest.mark.parametrize("active", [False, True])
def test_adoption_crash_retains_binding_and_replays_exact_receipt(tmp_path, boundary, active):
    path, other = tmp_path / "inbox.db", tmp_path / "other.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = unbound_quarantine(tmp_path, store)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with TaskInbox(other, workspace=tmp_path):
            pass
    program = """
import os, sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import adopt_quarantined
workspace = Path(sys.argv[1])
write = TaskInbox._write
def interrupted(self, operation):
    if operation.__name__ != 'replace':
        return write(self, operation)
    if sys.argv[3] == 'before_receipt':
        os._exit(74)
    write(self, operation)
    os._exit(74)
TaskInbox._write = interrupted
with EventStore(workspace, auto_prune=False) as store:
    adopt_quarantined(store._conn, int(sys.argv[2]), 'codex', inbox_path=workspace/'inbox.db',
                      workspace=workspace, actor='op', reason='recover')
raise RuntimeError('crash boundary was not reached')
"""
    child = subprocess.run([sys.executable, "-c", program, str(tmp_path), str(event.event_id), boundary],
                           text=True, capture_output=True, timeout=20)
    assert child.returncode == 74, child.stderr
    with EventStore(tmp_path, auto_prune=False) as store:
        reservation = tuple(store._conn.execute("SELECT token,actor,reason,inbox_path,created_binding,state FROM inbox_outbox_adoption").fetchone())
        assert reservation[-1] == "ADOPTING"
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
        with pytest.raises(task_outbox.DeliveryDestinationConflict):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=other, actor="op", reason="recover")
        assert tuple(store._conn.execute("SELECT token,actor,reason,inbox_path,created_binding,state FROM inbox_outbox_adoption").fetchone()) == reservation
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if boundary == "after_receipt":
                receipt = tuple(inbox._conn.execute("SELECT * FROM task_adoption_receipts").fetchone())
                claim = inbox.claim("codex", "worker")
                assert claim is not None
                if not active:
                    assert inbox.complete(claim)
                prior_task = inbox.task_details(task_id)
        assert adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                 inbox_path=path, actor="op", reason="recover")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if boundary == "after_receipt":
                assert inbox.task_details(task_id) == prior_task
                assert tuple(inbox._conn.execute("SELECT * FROM task_adoption_receipts").fetchone()) == receipt
                if active:
                    assert inbox.complete(claim)
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1
            assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='adopt'").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit WHERE operation='adopt'").fetchone()[0] == 1


def test_backup_checks_legacy_adoption_reservation_destination(tmp_path):
    intended, wrong = tmp_path / "intended.db", tmp_path / "wrong.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = unbound_quarantine(tmp_path, store)
        for path in (intended, wrong):
            with TaskInbox(path, workspace=tmp_path):
                pass
        # A retained older reservation need not have a destinations-table row.
        store._conn.execute("INSERT INTO inbox_outbox_adoption VALUES(?,?,'token','op','recover',?,'ADOPTING')",
                            (event.event_id, "codex", str(intended)))
        store._conn.commit()
        with pytest.raises(ValueError, match="snapshot adoption.*bound"):
            task_backup.backup_paired_databases(store.db_path, wrong, tmp_path / "invalid")
        assert not (tmp_path / "invalid").exists()
        assert not list(tmp_path.glob(".agentbus-backup-*"))
        valid = task_backup.backup_paired_databases(store.db_path, intended, tmp_path / "valid")
        assert task_backup.validate_paired_backup(valid)["manifest_version"] == 2
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_adoption").fetchone()[0] == str(intended)


def test_legacy_unknown_binding_provenance_is_never_reclaimed(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = unbound_quarantine(tmp_path, store)
        with TaskInbox(path, workspace=tmp_path):
            pass
        task_outbox._bind_delivery_destination(store._conn, event.event_id, "codex", path)
        store._conn.execute("INSERT INTO inbox_outbox_adoption VALUES(?,?,'legacy','op','recover',?,'ADOPTING')",
                            (event.event_id, "codex", str(path)))
        store._conn.commit()
        with pytest.raises(ValueError, match="existing unclaimed"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=path, actor="op", reason="recover")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)


@pytest.mark.parametrize("table", ["inbox_outbox_adoption", "inbox_outbox_destinations"])
def test_definite_adoption_cleanup_is_one_atomic_source_transaction(tmp_path, table):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = unbound_quarantine(tmp_path, store)
        with TaskInbox(path, workspace=tmp_path):
            pass
        if table == "inbox_outbox_destinations":
            # Create an empty destinations table, without binding this intent.
            task_outbox._bind_delivery_destination_transaction(store._conn, event.event_id + 1, "other", path)
            store._conn.commit()
        store._conn.execute(f"CREATE TRIGGER refuse_cleanup BEFORE DELETE ON {table} BEGIN SELECT RAISE(ABORT,'cleanup unavailable'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="cleanup unavailable"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=path, actor="op", reason="recover")
        assert not store._conn.in_transaction
        assert tuple(store._conn.execute("SELECT state,created_binding FROM inbox_outbox_adoption").fetchone()) == ("ADOPTING", 1)
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=?",
                                   (event.event_id,)).fetchone()[0] == str(path)
        store._conn.execute("DROP TRIGGER refuse_cleanup")
        store._conn.commit()
        with pytest.raises(ValueError, match="existing unclaimed"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=path, actor="op", reason="recover")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=?",
                                   (event.event_id,)).fetchone() is None


@pytest.mark.skipif(os.name != "posix", reason="abrupt exit exercises real POSIX crash sidecars")
@pytest.mark.parametrize("journal", ["WAL", "DELETE"])
def test_restore_mode_check_sees_recovered_committed_shadow_marker(tmp_path, journal):
    from agentbus.sqlite_safety import sqlite_runtime_safe

    if journal == "WAL" and not sqlite_runtime_safe():
        pytest.skip("WAL restore requires a safe SQLite runtime")
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        publish(store)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox.enqueue(1, "codex", {"committed": True})
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    program = """
import os, sqlite3, sys
conn = sqlite3.connect(sys.argv[1])
conn.execute('PRAGMA journal_mode=' + sys.argv[2])
conn.execute('CREATE TABLE task_shadow_mode(singleton INTEGER PRIMARY KEY)')
conn.commit()
conn.execute('PRAGMA cache_size=1')
conn.execute('BEGIN IMMEDIATE')
conn.execute('UPDATE task_inbox SET envelope_json=?', ('x' * 200000,))
os._exit(74)
"""
    child = subprocess.run([sys.executable, "-c", program, str(path), journal],
                           text=True, capture_output=True, timeout=20)
    assert child.returncode == 74, child.stderr
    suffix = "-wal" if journal == "WAL" else "-journal"
    assert path.with_name(path.name + suffix).stat().st_size > 0
    with pytest.raises(ValueError, match="shadow modes differ"):
        task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="mode after recovery")
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    assert not path.with_name(".inbox.db.staged_rst").exists()
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(1)["envelope"] == {"committed": True}
        with pytest.raises(ValueError, match="shadow"):
            inbox.claim("codex", "worker")
