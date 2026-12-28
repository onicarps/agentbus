"""Development regressions for exact 33a468a review ordinals, mission 64088."""

import hashlib
import os
import sqlite3
from contextlib import closing

import pytest

from agentbus import restore_lock, sqlite_safety, task_backup, task_inbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending


def publish(store, summary="work", **kwargs):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": summary},
        skip_rbac=True, skip_intercept=True, **kwargs,
    )[0]


@pytest.fixture
def identity(tmp_path):
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("deadline", [True, False])
def test_claim_refreshes_after_candidate_source_scan(tmp_path, monkeypatch, explicit, deadline):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        first = inbox.enqueue(1, "codex", {"expires_at_ms": 1000})
        second = inbox.enqueue(2, "codex", {"expires_at_ms": 1100} if deadline else {})
        clock = [1.0]
        monkeypatch.setattr(task_inbox.time, "time", lambda: clock[0])
        def source_scan(*args, **kwargs):
            clock[0] = 1.2
            return False, None
        monkeypatch.setattr(inbox, "_source_expiry", source_scan)
        claim = inbox.claim("codex", "worker", now_ms=1000 if explicit else None, lease_ms=100)
        assert inbox.task_details(first)["status"] == "CANCELLED"
        if deadline and not explicit:
            assert claim is None
            assert inbox.task_details(second)["status"] == "CANCELLED"
        else:
            assert claim.task_id == second
            assert claim.lease_until_ms == (1100 if explicit else 1300)


@pytest.mark.parametrize("capture", [False, True])
@pytest.mark.parametrize("override", ["none", "constructor", "environment"])
@pytest.mark.parametrize("at_reservation", [False, True])
def test_event_writer_checks_changed_wal_mode(tmp_path, monkeypatch, capture, override, at_reservation):
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
    with EventStore(tmp_path, auto_prune=False, allow_unsafe_sqlite=override == "constructor") as store:
        if capture:
            install_capture(store._conn, [("codex", "agy")])
        original = store._conn
        changed = []
        def switch():
            with closing(sqlite3.connect(store.db_path)) as writer:
                assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
            changed.append(True)
        if at_reservation:
            class ReservationRace:
                def __getattr__(self, name):
                    return getattr(original, name)
                def execute(self, sql, *args):
                    if sql == "BEGIN IMMEDIATE" and not changed:
                        switch()
                    return original.execute(sql, *args)
            store._conn = ReservationRace()
        else:
            switch()
        if override == "environment":
            monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
        def write():
            return store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                                 payload={"value": 1}, skip_rbac=True)
        if override == "none":
            with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
                write()
            assert not original.in_transaction
            assert original.execute("SELECT count(*) FROM events").fetchone()[0] == 0
        else:
            assert write()[0].event_id
        assert changed


def test_notice_rotation_survives_reopen_and_retains_retry_evidence(tmp_path, monkeypatch):
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("CREATE TABLE hitl_expiry_notices (event_id INTEGER PRIMARY KEY, schema_version TEXT NOT NULL, payload TEXT NOT NULL)")
        store._conn.executemany("INSERT INTO hitl_expiry_notices VALUES(?,'1.0','{}')",
                                [(i,) for i in range(1, 202)])
        store._conn.commit()
    attempts = []
    real = EventStore.publish
    def unavailable(self, **kwargs):
        event_id = kwargs["causation_id"]
        attempts.append(event_id)
        if event_id != 201:
            raise sqlite3.IntegrityError("injected permanent notice rejection")
        return real(self, **{**kwargs, "payload": {"from": "hitl", "to": "codex", "summary": "notice"}})
    monkeypatch.setattr(EventStore, "publish", unavailable)
    for _ in range(3):
        with EventStore(tmp_path, auto_prune=False) as store:
            before = len(attempts)
            store._retry_expiry_notices()
            assert len(attempts) - before <= 100
    assert set(attempts) == set(range(1, 202))
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 200
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
    assert 201 <= len(attempts) <= 300


def test_rejected_sla_notice_does_not_block_poll_or_commit_timeout(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, sla_timeout_minutes=1)
        ordinary, _ = store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                                    payload={"value": 1}, skip_rbac=True)
        store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        store._conn.execute("CREATE TRIGGER reject_notice BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' BEGIN SELECT RAISE(ABORT,'injected notice rejection'); END")
        store._conn.commit()
        for _ in range(2):
            assert [r["event_id"] for r in store.poll("test/routine")["events"]] == [ordinary.event_id]
            assert store.get_event(event.event_id).status == "PUBLISHED"
            assert not store.get_event(event.event_id).sla_cleared
            assert not store._conn.in_transaction
            assert [row["event_id"] for row in store.poll("okf/handoff")["events"]] == [event.event_id]
        store._conn.execute("DROP TRIGGER reject_notice")
        store._conn.commit()
        assert store.expire_sla_breaches() == [event.event_id]
        assert store.get_event(event.event_id).status == "TIMEOUT_FAILED"
        assert len(store.poll("okf/dead-letter")["events"]) == 1
        assert store.expire_sla_breaches() == []


@pytest.mark.parametrize("damage", ["wrong_inbox", "missing", "content", "digest"])
def test_backup_rejects_missing_or_inconsistent_delivered_receipt(tmp_path, identity, damage):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if damage == "missing":
                inbox._conn.execute("DELETE FROM task_audit")
                inbox._conn.execute("DELETE FROM task_inbox")
            elif damage == "content":
                inbox._conn.execute("UPDATE task_inbox SET envelope_json='{}'")
            inbox._conn.commit()
        if damage == "wrong_inbox":
            path = tmp_path / "empty.db"
            with TaskInbox(path, workspace=tmp_path):
                pass
        if damage == "digest":
            store._conn.execute("UPDATE inbox_outbox SET envelope_digest='incorrect'")
            store._conn.commit()
        def committed_rows():
            with closing(sqlite3.connect(store.db_path)) as conn:
                tables = conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
                return {table: conn.execute(
                    'SELECT * FROM "' + table.replace('"', '""') + '" ORDER BY rowid'
                ).fetchall() for (table,) in tables}

        before = committed_rows()
        with pytest.raises(ValueError, match="receipt"):
            task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
        assert committed_rows() == before


@pytest.mark.parametrize("cleared", [False, True])
def test_elapsed_sla_is_pinned_until_terminal_before_pruning(tmp_path, identity, monkeypatch, cleared):
    from agentbus import store as store_module
    from datetime import datetime, timezone
    class OldClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2000, 1, 1, tzinfo=timezone.utc)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldClock)
            event = publish(store, sla_timeout_minutes=1)
        if cleared:
            store._conn.execute("UPDATE events SET sla_cleared=1 WHERE event_id=?", (event.event_id,))
            store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        assert store.prune_expired() == (1 if cleared else 0)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker")
            assert claim is not None and claim.event_id == event.event_id
        if not cleared:
            assert store.get_event(event.event_id) is not None
            assert store.expire_sla_breaches() == [event.event_id]
            store.prune_expired()  # Successful notice publication may prune first.
            assert store.get_event(event.event_id) is None
            assert store._conn.execute("SELECT status FROM inbox_outbox_terminal WHERE event_id=?", (event.event_id,)).fetchone()[0] == "TIMEOUT_FAILED"


@pytest.mark.skipif(os.name == "nt", reason="native Windows recovery must refuse")
@pytest.mark.parametrize("sync_error", [False, True])
def test_startup_syncs_after_other_recovery_removed_journal(tmp_path, monkeypatch, sync_error):
    state = tmp_path / ".agentbus"
    state.mkdir()
    journal = state / "restore_journal.json"
    journal.write_text("{}")
    acquire = restore_lock.acquire_exclusive_restore_lock
    descriptors, synced = [], []
    def racing_acquire(workspace):
        # The earlier recovery's journal unlink is visible but its sync failed.
        journal.unlink()
        fd = acquire(workspace)
        descriptors.append(fd)
        return fd
    monkeypatch.setattr(restore_lock, "acquire_exclusive_restore_lock", racing_acquire)
    def sync(path):
        synced.append(path)
        assert not journal.exists()
        # Shared ownership must already exclude another exclusive restorer.
        with pytest.raises(OSError):
            acquire(tmp_path)
        if sync_error:
            raise OSError("injected directory sync error")
    monkeypatch.setattr(task_backup, "_fsync_directory", sync)
    if sync_error:
        with pytest.raises(OSError, match="directory sync"):
            restore_lock.acquire_startup_restore_lock(tmp_path)
        with pytest.raises(OSError):
            os.fstat(descriptors[0])
    else:
        fd = restore_lock.acquire_startup_restore_lock(tmp_path)
        restore_lock.release_restore_lock(fd)
    assert synced == [state]


@pytest.mark.parametrize("boundary", ["route", "adopt"])
@pytest.mark.parametrize("finish", [False, True])
def test_ack_retry_preserves_active_lease_and_exact_receipt(tmp_path, identity, boundary, finish):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        if boundary == "adopt":
            with TaskInbox(path, workspace=tmp_path) as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": True})
            with pytest.raises(InboxConflict):
                route_pending(store._conn, path, workspace=tmp_path)
        def deliver():
            if boundary == "route":
                return route_pending(store._conn, path, workspace=tmp_path)
            return adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=path,
                                     workspace=tmp_path, actor="op", reason="accept")
        store._conn.execute("CREATE TRIGGER reject_ack BEFORE UPDATE OF state ON inbox_outbox WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'lost ACK'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="lost ACK"):
            deliver()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "active-worker")
            assert claim
            if finish:
                assert inbox.complete(claim)
            before = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        store._conn.execute("DROP TRIGGER reject_ack")
        store._conn.commit()
        assert deliver()
        assert not deliver()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            after = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
            assert after == before
            receipt = store._conn.execute("SELECT envelope_json,envelope_digest FROM inbox_outbox WHERE state='DELIVERED'").fetchone()
            assert receipt[0] == after["envelope_json"]
            assert receipt[1] == hashlib.sha256(after["envelope_json"].encode()).hexdigest()
            if not finish:
                assert inbox.complete(claim)
            assert inbox.claim("codex", "replacement") is None
