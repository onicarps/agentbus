"""Regressions for the 420a83b restore/routing review, not release certification."""

import json
import os
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agentbus import store as store_module, task_backup, task_inbox, task_outbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore, STATUS_PENDING
from agentbus.source_connection import open_source_connection
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import (
    adopt_quarantined, install_capture, redrive_quarantined, route_pending,
)


def publish(store, summary="work", **options):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": summary},
        skip_rbac=True, skip_intercept=True, **options,
    )[0]


def signed(workspace):
    bootstrap_workspace_identity(workspace)
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))


class OldDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2020, 1, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize("journal", ["WAL", "DELETE"])
@pytest.mark.sla_held
def test_warmed_store_open_needs_no_writer_reservation(tmp_path, monkeypatch, journal):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    monkeypatch.setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "25")
    with EventStore(tmp_path, auto_prune=False) as store:
        publish(store)
        with closing(sqlite3.connect(store.db_path, isolation_level=None)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            writer.execute("UPDATE events SET projected_to_log=1")
            # No sleep or probabilistic writer race: this reservation remains
            # held until the second store has opened and read its snapshot.
            with EventStore(tmp_path, auto_prune=False) as monitor:
                assert monitor.get_event(1).event_id == 1
                assert not monitor._conn.in_transaction
            writer.rollback()


@pytest.mark.skipif(os.name == "nt", reason="paired restore remains disabled")
@pytest.mark.parametrize("jump", [-120, 120])
@pytest.mark.parametrize("empty_snapshot", [False, True])
def test_restore_keeps_accepted_clock_generation(tmp_path, monkeypatch, jump, empty_snapshot):
    wall, mono = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_boot_id", lambda: "same-boot")
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if not empty_snapshot:
                assert inbox.claim("codex", "worker") is None
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
        with TaskInbox(path, workspace=tmp_path) as inbox:
            wall[0] += jump
            inbox.recover_clock(actor="operator", reason="accepted correction")
            accepted = tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone())
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="restore")
    with TaskInbox(path, workspace=tmp_path) as restored:
        assert tuple(restored._conn.execute("SELECT * FROM task_clock_sample").fetchone()) == accepted
        assert restored._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == int(wall[0] * 1000)
        assert restored.claim("codex", "worker") is None
        wall[0] += 120
        with pytest.raises(ValueError, match="unhealthy"):
            restored.claim("codex", "worker")


def test_inbox_terminal_quarantine_cannot_redrive(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task_id = inbox.enqueue(1, "codex", {"payload": {}})
        inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE'")
        inbox.enqueue(1, "codex", {"payload": {}}, expired=True)
        assert not inbox.redrive_quarantined(task_id, now_ms=int(time.time()*1000),
                                            actor="op", reason="retry")
        assert inbox.task_details(task_id)["status"] != "READY"
        assert inbox.claim("codex", "worker") is None


@pytest.mark.parametrize("barrier", ["none", "unexpired", "tampered", "missing", "unhashed", "malformed", "malformed_text"])
def test_retention_follows_hash_links_across_valid_id_gaps(tmp_path, monkeypatch, barrier):
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            first = publish(store, "first")
            store._conn.execute("UPDATE sqlite_sequence SET seq=100 WHERE name='events'")
            store._conn.commit()
            second = publish(store, "second")
            third = publish(store, "third")
        assert (first.event_id, second.event_id, third.event_id) == (1, 101, 102)
        if barrier == "unexpired":
            store._conn.execute("UPDATE events SET timestamp='2999-01-01T00:00:00Z' WHERE event_id=101")
        elif barrier == "tampered":
            store._conn.execute("UPDATE events SET payload='{}' WHERE event_id=101")
        elif barrier == "malformed":
            store._conn.execute("UPDATE events SET payload=X'80' WHERE event_id=101")
        elif barrier == "malformed_text":
            store._conn.execute("UPDATE events SET payload=CAST(X'80' AS TEXT) WHERE event_id=101")
        elif barrier == "missing":
            store._conn.execute("DELETE FROM events WHERE event_id=101")
        elif barrier == "unhashed":
            store._conn.execute("UPDATE events SET hash=NULL WHERE event_id=101")
        store._conn.commit()
        assert store.prune_expired() == (3 if barrier == "none" else 1)
        assert int(store._meta("checkpoint_event_id")) == (102 if barrier == "none" else 1)
        if barrier == "none":
            assert store.verify_chain(since_checkpoint=True)["ok"]
        if barrier == "malformed_text":
            assert not store.verify_chain()["ok"]
            publish(store, "after malformed row")


@pytest.mark.parametrize("operation", ["reject", "timeout"])
@pytest.mark.parametrize("failure", ["stale_capture", "notice_insert"])
def test_status_and_notice_commit_together(tmp_path, monkeypatch, operation, failure):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY" if failure == "stale_capture" else "DELETE")
    monkeypatch.setattr(store_module, "check_approve_rbac", lambda *a, **k: None)
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, status=STATUS_PENDING if operation == "reject" else None,
                        sla_timeout_minutes=1)
        if operation == "timeout":
            store._conn.execute("UPDATE events SET sla_deadline='2020-01-01T00:00:00Z'")
            store._conn.commit()
        before = dict(store._conn.execute("SELECT name,value FROM counters"))
        if failure == "stale_capture":
            with closing(open_source_connection(tmp_path)) as installer:
                install_capture(installer, [("codex", "agy")])
        else:
            store._conn.execute("CREATE TRIGGER block_notice BEFORE INSERT ON events "
                                "BEGIN SELECT RAISE(ABORT,'notice blocked'); END")
            store._conn.commit()
        expected = RuntimeError if failure == "stale_capture" else sqlite3.IntegrityError
        with pytest.raises(expected):
            if operation == "reject":
                store.reject_event(event.event_id, "human")
            else:
                store.expire_sla_breaches()
        assert not store._conn.in_transaction
        assert store.get_event(event.event_id).status == (STATUS_PENDING if operation == "reject" else "PUBLISHED")
        assert dict(store._conn.execute("SELECT name,value FROM counters")) == before
        if failure == "notice_insert":
            store._conn.execute("DROP TRIGGER block_notice")
    with EventStore(tmp_path, auto_prune=False) as store:
        if operation == "reject":
            store.reject_event(event.event_id, "human")
        else:
            assert store.expire_sla_breaches() == [event.event_id]
        assert store._conn.execute("SELECT count(*) FROM events WHERE causation_id=?", (event.event_id,)).fetchone()[0] == 1


def test_response_insert_error_does_not_clear_parent_sla(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        parent = publish(store, sla_timeout_minutes=1)
        store._conn.execute("CREATE TRIGGER block_response BEFORE INSERT ON events "
                            "BEGIN SELECT RAISE(ABORT,'response blocked'); END")
        with pytest.raises(sqlite3.IntegrityError, match="response blocked"):
            publish(store, "response", causation_id=parent.event_id)
        assert not store.get_event(parent.event_id).sla_cleared
        assert dict(store._conn.execute("SELECT name,value FROM counters"))["sla_active"] == 1


def test_retention_refuses_a_tampered_legacy_cutover_anchor(tmp_path, monkeypatch, cutover_legacy_events):
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            publish(store)
        store._conn.execute("UPDATE events SET hash=NULL,prev_hash=NULL")
        cutover_legacy_events(store)
        assert store._meta("checkpoint_legacy") == "1"
        anchor = store._meta("checkpoint_hash")
        store._conn.execute("UPDATE events SET payload='{}'")
        store._conn.commit()
        assert store.prune_expired() == 0
        assert store._meta("checkpoint_hash") == anchor
        assert store.get_event(1) is not None


def test_retention_rechecks_late_capture_durability(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY")
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            publish(store)
        with closing(open_source_connection(tmp_path)) as installer:
            install_capture(installer, [("codex", "agy")])
        with pytest.raises(RuntimeError, match="durable"):
            store.prune_expired()
        assert not store._conn.in_transaction
        assert store.get_event(1) is not None


@pytest.mark.skipif(os.name == "nt", reason="no Windows directory sync guarantee")
def test_cleanup_unlink_sync_error_blocks_next_startup(tmp_path, monkeypatch):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(path, workspace=tmp_path):
            pass
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    sync = task_backup._fsync_directory
    unlinked = [False]
    unlink = type(path).unlink
    def observe_unlink(target, *args, **kwargs):
        result = unlink(target, *args, **kwargs)
        if target.name == "restore_journal.json":
            unlinked[0] = True
        return result
    def broken_sync(directory):
        if unlinked[0]:
            raise OSError("completion sync unavailable")
        sync(directory)
    monkeypatch.setattr(type(path), "unlink", observe_unlink)
    monkeypatch.setattr(task_backup, "_fsync_directory", broken_sync)
    with pytest.raises(OSError, match="completion sync"):
        task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="test")
    assert unlinked[0]
    with pytest.raises(OSError, match="completion sync"):
        EventStore(tmp_path, auto_prune=False)
    with pytest.raises(OSError, match="completion sync"):
        TaskInbox(path, workspace=tmp_path)
    monkeypatch.setattr(task_backup, "_fsync_directory", sync)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.verify_chain()["ok"]


@pytest.mark.parametrize("recovery", ["redrive", "adopt"])
@pytest.mark.parametrize("timing", ["before", "after", "never"])
def test_quarantine_retains_terminal_status_after_pruning(tmp_path, monkeypatch, recovery, timing):
    signed(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            event = publish(store)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            # A conflicting fixture row without an audit FK allows the redrive
            # case to remove that fixture, not to preseed the expected envelope.
            inbox._conn.execute(
                "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
                "VALUES(?,'codex','{\"wrong\":true}','READY',0)", (event.event_id,))
        if timing == "before":
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
            store._conn.commit()
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=tmp_path)
        if timing == "after":
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
            store._conn.commit()
        assert store.prune_expired() == 1
        if recovery == "redrive":
            with TaskInbox(path, workspace=tmp_path) as inbox:
                inbox._conn.execute("DELETE FROM task_inbox")
            assert redrive_quarantined(store._conn, event.event_id, "codex", actor="op", reason="retry")
            assert route_pending(store._conn, path, workspace=tmp_path) == 1
        else:
            assert adopt_quarantined(store._conn, event.event_id, "codex", actor="op", reason="adopt",
                                     inbox_path=path, workspace=tmp_path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task = inbox._conn.execute("SELECT status,envelope_json FROM task_inbox").fetchone()
            assert task["status"] == ("READY" if timing == "never" else "CANCELLED")
            if timing != "never":
                assert json.loads(task["envelope_json"])["status"] == "TIMEOUT_FAILED"
                assert inbox.claim("codex", "worker") is None
            else:
                assert inbox.claim("codex", "worker") is not None


@pytest.mark.parametrize("version", [1, 2])
def test_migrated_unsigned_handoff_is_not_executable(tmp_path, version):
    signed(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        body = json.loads(store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0])
        body.pop("identity_envelope")
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=?", (json.dumps(body),))
        store._conn.execute("UPDATE inbox_capture_meta SET version=?", (version,))
        store._conn.commit()
        install_capture(store._conn, [("codex", "agy")])
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "QUARANTINED_DETACHED"
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker") is None
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(ValueError, match="identity"):
            adopt_quarantined(store._conn, event.event_id, "codex", actor="op", reason="adopt",
                              inbox_path=path, workspace=tmp_path)
        with pytest.raises(ValueError, match="identity"):
            redrive_quarantined(store._conn, event.event_id, "codex", actor="op", reason="retry")
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "QUARANTINED_DETACHED"
        assert store._conn.execute("SELECT resolution FROM inbox_outbox_quarantine").fetchone()[0] == "OPEN"
        # Legacy pending intents must still be refused by the router itself.
        store._conn.execute("UPDATE inbox_outbox SET state='PENDING'")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 0


@pytest.mark.skipif(os.name == "nt", reason="paired restore remains disabled")
def test_restore_checks_signed_destination_identity_without_mutation(tmp_path):
    signed(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(path, workspace=tmp_path):
            pass
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "backup")
    wrong = str(uuid.uuid4())
    identity = tmp_path / ".agentbus" / "workspace_id"
    identity.write_text(wrong + "\n")
    manifest_path = snapshot / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["workspace_id"] = wrong
    manifest_path.write_text(json.dumps(manifest))
    before = path.read_bytes(), (tmp_path / ".agentbus" / "events.db").read_bytes()
    with pytest.raises(ValueError, match="identity"):
        task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="test")
    assert (path.read_bytes(), (tmp_path / ".agentbus" / "events.db").read_bytes()) == before
    assert identity.read_text() == wrong + "\n"
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


def test_nested_workspace_cannot_borrow_parent_restore_lock(tmp_path):
    child = tmp_path / "child"
    for root in (tmp_path, child):
        with EventStore(root, auto_prune=False):
            pass
    for path in (child / ".agentbus" / "task_inbox.db", child / "custom.db"):
        with pytest.raises(ValueError, match="workspace|lock domain"):
            TaskInbox(path, workspace=tmp_path)
        assert not path.exists()
        with TaskInbox(path, workspace=child):
            pass


@pytest.mark.parametrize("failed", [False, True])
def test_darwin_native_boot_uuid_accessor(tmp_path, monkeypatch, failed):
    import ctypes
    from types import SimpleNamespace

    value = b"12345678-1234-4234-8234-123456789abc"
    class Query:
        def __call__(self, name, buffer, size, new, new_size):
            assert name == b"kern.bootsessionuuid" and new is None and new_size == 0
            if failed:
                return -1
            buffer.value = value
            ctypes.cast(size, ctypes.POINTER(ctypes.c_size_t))[0] = len(value) + 1
            return 0
    query = Query()
    def library(path, **options):
        assert path == "/usr/lib/libSystem.B.dylib"
        return SimpleNamespace(sysctlbyname=query)
    monkeypatch.setattr(ctypes, "CDLL", library)
    monkeypatch.setattr(task_inbox.sys, "platform", "darwin")
    assert task_inbox._boot_id() == (None if failed else "boot-session:" + value.decode())
    assert len(query.argtypes) == 5


def test_distinct_boot_accepts_longer_uptime_but_same_boot_jump_refuses(tmp_path, monkeypatch):
    wall, mono, boot = [1000.0], [600.0], ["boot-one"]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_boot_id", lambda: boot[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        assert inbox.claim("codex", "worker") is None
    wall[0], mono[0], boot[0] = 2200.0, 900.0, "boot-two"
    with TaskInbox(path) as inbox:
        assert inbox.claim("codex", "worker") is None
        assert inbox._conn.execute("SELECT boot_id FROM task_clock_sample").fetchone()[0] == "boot-two"
        wall[0] += 120
        with pytest.raises(ValueError, match="unhealthy"):
            inbox.claim("codex", "worker")


@pytest.mark.parametrize("interrupt", [False, True])
def test_real_legacy_migration_is_atomic_and_bounded(tmp_path, monkeypatch, interrupt):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    monkeypatch.setenv("AGENTBUS_SQLITE_BUSY_TIMEOUT", "25")
    state = tmp_path / ".agentbus"
    state.mkdir()
    with closing(sqlite3.connect(state / "events.db")) as legacy:
        legacy.execute("CREATE TABLE events(event_id INTEGER PRIMARY KEY AUTOINCREMENT,"
                       "topic TEXT NOT NULL,producer_id TEXT NOT NULL,timestamp TEXT NOT NULL,"
                       "schema_version TEXT NOT NULL,payload TEXT NOT NULL,causation_id INTEGER,"
                       "idempotency_key TEXT UNIQUE)")
        legacy.execute("INSERT INTO events(topic,producer_id,timestamp,schema_version,payload) "
                       "VALUES('test','legacy','2020-01-01','1.0','{}')")
        legacy.commit()
        before = list(legacy.iterdump())
        if interrupt:
            migrate = EventStore._migrate_sla_columns
            def stop(store):
                migrate(store)
                raise OSError("migration interrupted")
            with monkeypatch.context() as patch:
                patch.setattr(EventStore, "_migrate_sla_columns", stop)
                with pytest.raises(OSError, match="migration interrupted"):
                    EventStore(tmp_path, auto_prune=False)
            assert list(legacy.iterdump()) == before
        legacy.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError) as error:
            EventStore(tmp_path, auto_prune=False)
        assert error.value.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY
        assert list(legacy.iterdump()) == before
        legacy.rollback()
    with EventStore(tmp_path, auto_prune=False) as migrated:
        assert migrated.get_event(1).producer_id == "legacy"
        assert migrated._conn.execute("SELECT version FROM schema_version").fetchone()[0] == 22
        assert migrated.verify_chain()["ok"]
        assert not migrated._conn.in_transaction


def test_concurrent_cold_event_store_initialization(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    ready = Barrier(8)
    def start(_):
        ready.wait(timeout=10)
        with EventStore(tmp_path, auto_prune=False) as store:
            return publish(store, summary=str(_)).event_id
    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(start, range(8), timeout=30))
    assert len(set(ids)) == 8
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.verify_chain()["ok"]
        assert store.status()["event_count"] == 8


@pytest.mark.skipif(os.name == "nt", reason="paired restore remains disabled")
def test_parent_backup_and_restore_refuse_child_lock_domain(tmp_path):
    child = tmp_path / "child"
    path = child / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as parent:
        with TaskInbox(tmp_path / "own.db", workspace=tmp_path):
            pass
        snapshot = task_backup.backup_paired_databases(parent.db_path, tmp_path / "own.db",
                                                       tmp_path / "backup")
        with EventStore(child, auto_prune=False):
            with TaskInbox(path, workspace=child):
                pass
        with pytest.raises(ValueError, match="lock domain"):
            task_backup.backup_paired_databases(parent.db_path, path, tmp_path / "other-backup")
    with TaskInbox(path, workspace=child):
        with pytest.raises(ValueError, match="lock domain"):
            task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="test")
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.parametrize("entry", ["route", "prune", "adopt"])
def test_existing_capture_gains_terminal_retention_without_reinstall(tmp_path, monkeypatch, entry):
    signed(tmp_path)
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            event = publish(store)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=tmp_path)
        # Simulate the complete older capture schema, not a corrupted current
        # schema whose pending-timeout triggers still reference the ledger.
        for trigger in task_outbox._DESTINATION_TRIGGERS:
            store._conn.execute(f"DROP TRIGGER IF EXISTS {trigger}")
        for name in ("capture", "insert", "update", "delete"):
            store._conn.execute("DROP TRIGGER inbox_timeout_pending_" + name)
        store._conn.execute("DROP TABLE inbox_outbox_timeout_pending")
        for predicate in ("new", "old"):
            store._conn.execute("DROP TRIGGER inbox_capture_timeout_" + predicate)
        for name in ("capture", "ack"):
            store._conn.execute("DROP TRIGGER inbox_timeout_delivered_" + name)
        store._conn.execute("DROP TABLE inbox_outbox_timeout_delivered")
        store._conn.execute("DROP TABLE inbox_outbox_terminal")
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED'")
        store._conn.commit()
        if entry == "route":
            assert route_pending(store._conn, path, workspace=tmp_path) == 0
        elif entry == "adopt":
            assert adopt_quarantined(store._conn, event.event_id, "codex", actor="op", reason="adopt",
                                     inbox_path=path, workspace=tmp_path)
        assert store.prune_expired() == 1
        assert tuple(store._conn.execute("SELECT * FROM inbox_outbox_terminal").fetchone()) == (event.event_id, "codex", "TIMEOUT_FAILED")
        assert not store._conn.in_transaction


@pytest.mark.parametrize("archived", [False, True])
@pytest.mark.parametrize("initial_status", ["fulfilled", "fulfilling"])
@pytest.mark.parametrize("identity", ["raw", "action", "wrong_wait", "wrong_runner", "wrong_workspace", "wrong_event", "no_result"])
def test_restored_wait_reopens_only_without_matching_completed_resume(tmp_path, archived, identity, initial_status):
    from dataclasses import asdict

    from agentbus.runner.loop import _wake_digest
    from agentbus.runner.types import WakeEnvelope
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
    from agentbus.workspace_identity import ensure_workspace_id

    workspace_id = ensure_workspace_id(tmp_path)
    waits = WaitStore(tmp_path)
    wait = WaitRegistration(
        wait_id="wait1", runner_id="runner", producer_id="codex", chain_key="chain",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
        status=initial_status, resume_event_id=42, resume_published=True, intake_delivered=True,
    )
    waits.save(wait)
    action = {"wait_id": "wait1"} if identity == "action" else {}
    raw = {"wait_id": "other" if identity == "wrong_wait" else "wait1"} if identity != "action" else {}
    wake = WakeEnvelope(event_id=43 if identity == "wrong_event" else 42, topic="okf/handoff",
                        from_agent="agy", to="codex", summary="resume", payload={"action": action},
                        source="resume", raw=raw)
    saved = {"workspace_id": "other" if identity == "wrong_workspace" else workspace_id,
             "runner_id": "other" if identity == "wrong_runner" else "runner",
             "wake": asdict(wake), "wake_digest": _wake_digest(wake),
             "result": {} if identity == "no_result" else {"status": "ok", "summary": "done"}}
    checkpoint = tmp_path / ".agentbus/runs/runner/42/turn.json"
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps(saved))
    journal = {}
    if archived:
        journal = task_backup._quarantine_runner_checkpoints(tmp_path, {"state": "INITIALIZED"})
        (tmp_path / ".agentbus/restore_journal.json").unlink()
    with EventStore(tmp_path, auto_prune=False) as store:
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal=journal)
    current = waits.load("wait1")
    assert current.status == ("fulfilled" if identity in ("raw", "action") else "pending")
    assert current.resume_event_id == (42 if identity in ("raw", "action") else None)


def test_restored_wait_reopens_when_resume_payload_is_not_an_object(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    waits = WaitStore(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(topic="test", producer_id="agentbus", schema_version="1.0",
                                 payload={"summary": "resume"}, skip_rbac=True)
        store._conn.execute("UPDATE events SET payload='[]' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        waits.save(WaitRegistration(
            wait_id="wait1", runner_id="runner", producer_id="codex", chain_key="chain",
            origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
            status="fulfilled", resume_event_id=event.event_id, resume_published=True, intake_delivered=True,
        ))
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={})
    current = waits.load("wait1")
    assert current.status == "pending"
    assert current.resume_event_id is None


def _archive_fixture(workspace, count=2):
    from agentbus.workspace_identity import ensure_workspace_id

    ensure_workspace_id(workspace)
    checkpoints = []
    for event_id in range(1, count + 1):
        checkpoint = workspace / f".agentbus/runs/runner/{event_id}/turn.json"
        checkpoint.parent.mkdir(parents=True)
        checkpoint.write_text(json.dumps({"event_id": event_id}))
        checkpoints.append(checkpoint)
    return checkpoints


def _discoverable_archives(workspace):
    return sorted((workspace / ".agentbus/quarantine").glob("runner-checkpoints-*"))


@pytest.mark.skipif(os.name == "nt", reason="directory fsync ordering is POSIX")
def test_checkpoint_archive_is_published_with_durable_metadata_before_journal(tmp_path, monkeypatch):
    from agentbus import wake_mailbox

    checkpoints = _archive_fixture(tmp_path)
    original = {path: path.read_bytes() for path in checkpoints}
    quarantine = tmp_path / ".agentbus/quarantine"
    events = []
    write_json, fsync_directory = wake_mailbox.write_synced_json, task_backup._fsync_directory
    publish_archive, write_journal = task_backup._publish_checkpoint_archive, task_backup._write_restore_journal

    def record_json(path, body):
        write_json(path, body)
        events.append(("file", path.parent.name, path.name))

    def record_directory(directory):
        fsync_directory(directory)
        events.append(("directory", directory.name))

    def record_publish(staging, archive):
        assert not _discoverable_archives(tmp_path)
        assert {p.name for p in staging.iterdir()} == {"owner-0.json", "owner-1.json", "manifest.json"}
        publish_archive(staging, archive)
        events.append(("publish", archive.name))

    def record_journal(state, journal):
        archive = Path(journal["runner_checkpoint_archive"])
        assert _discoverable_archives(tmp_path) == [archive]
        assert json.loads((archive / "manifest.json").read_text())["paths"][0]["path"] == str(checkpoints[0])
        assert all(path.read_bytes() == original[path] for path in checkpoints)
        write_journal(state, journal)
        events.append(("journal",))

    monkeypatch.setattr(wake_mailbox, "write_synced_json", record_json)
    monkeypatch.setattr(task_backup, "_fsync_directory", record_directory)
    monkeypatch.setattr(task_backup, "_publish_checkpoint_archive", record_publish)
    monkeypatch.setattr(task_backup, "_write_restore_journal", record_journal)
    journal = task_backup._quarantine_runner_checkpoints(tmp_path, {"state": "RESTORE_STAGED"})
    archive = Path(journal["runner_checkpoint_archive"])
    staging = next(e[1] for e in events if e[0] == "file")
    assert staging.startswith(".") and not staging.startswith("runner-checkpoints-")
    manifest = events.index(("file", staging, "manifest.json"))
    owners = [events.index(("file", staging, f"owner-{i}.json")) for i in range(2)]
    staged_sync = events.index(("directory", staging))
    published = events.index(("publish", archive.name))
    quarantine_sync = events.index(("directory", quarantine.name), published)
    journaled = events.index(("journal",))
    first_move = events.index(("directory", "0"))
    assert max(owners) < manifest < staged_sync < published < quarantine_sync < journaled < first_move
    for index, path in enumerate(checkpoints):
        assert not path.exists()
        assert (archive / str(index) / "turn.json").read_bytes() == original[path]


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
@pytest.mark.parametrize("boundary", ["owner", "manifest", "staging_sync", "publish", "quarantine_sync"])
def test_interrupted_archive_publication_never_exposes_partial_archive(tmp_path, monkeypatch, boundary):
    from agentbus import wake_mailbox
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    checkpoints = _archive_fixture(tmp_path)
    original = {path: path.read_bytes() for path in checkpoints}
    write_json, fsync_directory = wake_mailbox.write_synced_json, task_backup._fsync_directory
    publish_archive = task_backup._publish_checkpoint_archive
    published = []

    def failing_json(path, body):
        if (boundary == "owner" and path.name == "owner-1.json") or (
                boundary == "manifest" and path.name == "manifest.json"):
            raise OSError("interrupted metadata write")
        write_json(path, body)

    def failing_directory(directory):
        if boundary == "staging_sync" and directory.name.startswith("."):
            raise OSError("interrupted staging sync")
        if boundary == "quarantine_sync" and directory.name == "quarantine" and published:
            raise OSError("interrupted publication sync")
        fsync_directory(directory)

    def failing_publish(staging, archive):
        if boundary == "publish":
            raise OSError("interrupted publication")
        publish_archive(staging, archive)
        published.append(archive)

    journal_writes = []
    monkeypatch.setattr(wake_mailbox, "write_synced_json", failing_json)
    monkeypatch.setattr(task_backup, "_fsync_directory", failing_directory)
    monkeypatch.setattr(task_backup, "_publish_checkpoint_archive", failing_publish)
    monkeypatch.setattr(task_backup, "_write_restore_journal", lambda *a: journal_writes.append(a))
    with pytest.raises(OSError, match="interrupted"):
        task_backup._quarantine_runner_checkpoints(tmp_path, {"state": "RESTORE_STAGED"})
    monkeypatch.undo()
    assert journal_writes == []
    assert all(path.read_bytes() == original[path] for path in checkpoints)
    archives = _discoverable_archives(tmp_path)
    if boundary == "quarantine_sync":
        # Published before its directory entry was proven durable: complete
        # metadata, unreferenced by any journal, and no checkpoint moved.
        assert len(archives) == 1
        assert {p.name for p in archives[0].iterdir()} == {"owner-0.json", "owner-1.json", "manifest.json"}
    else:
        assert archives == []
    # A later unrelated restored-wait reconciliation is not blocked by the leftover.
    waits = WaitStore(tmp_path)
    waits.save(WaitRegistration(
        wait_id="wait1", runner_id="runner", producer_id="codex", chain_key="chain",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
        status="fulfilled", resume_event_id=42, resume_published=True, intake_delivered=True,
    ))
    with EventStore(tmp_path, auto_prune=False) as store:
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"state": "RESTORE_STAGED"})
    assert waits.load("wait1").status == "pending"


def _fulfilled_wait(workspace):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
    from agentbus.workspace_identity import ensure_workspace_id

    ensure_workspace_id(workspace)
    waits = WaitStore(workspace)
    waits.save(WaitRegistration(
        wait_id="wait1", runner_id="runner", producer_id="codex", chain_key="chain",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
        status="fulfilled", resume_event_id=42, resume_published=True, intake_delivered=True,
    ))
    return waits


@pytest.mark.parametrize("contents", ["empty", "owner_only"])
def test_unjournaled_incomplete_archive_does_not_block_restored_wait(tmp_path, contents):
    waits = _fulfilled_wait(tmp_path)
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-interrupted"
    archive.mkdir(parents=True)
    if contents == "owner_only":
        (archive / "owner-0.json").write_text(json.dumps({"path": str(tmp_path / "x/turn.json")}))
    with EventStore(tmp_path, auto_prune=False) as store:
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"state": "SWAPPED"})
    current = waits.load("wait1")
    assert current.status == "pending" and current.resume_event_id is None


@pytest.mark.parametrize("contents", ["empty", "owner_only", "checkpoint"])
def test_journal_referenced_archive_without_manifest_refuses_reconciliation(tmp_path, contents):
    waits = _fulfilled_wait(tmp_path)
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-referenced"
    archive.mkdir(parents=True)
    if contents != "empty":
        (archive / "owner-0.json").write_text(json.dumps({"path": str(tmp_path / "x/turn.json")}))
    if contents == "checkpoint":
        (archive / "0").mkdir()
        (archive / "0/turn.json").write_text("{}")
    before = sorted((p.relative_to(archive), p.read_bytes() if p.is_file() else None) for p in archive.rglob("*"))
    wait_before = waits.path_for("wait1").read_bytes()
    with EventStore(tmp_path, auto_prune=False) as store:
        with pytest.raises(ValueError, match="missing its manifest"):
            task_backup._reconcile_restored_waits(
                tmp_path, store._conn,
                journal={"state": "SWAPPED", "runner_checkpoint_archive": str(archive)},
            )
    assert sorted((p.relative_to(archive), p.read_bytes() if p.is_file() else None)
                  for p in archive.rglob("*")) == before
    assert waits.path_for("wait1").read_bytes() == wait_before


def test_unjournaled_manifestless_archive_with_checkpoint_refuses_reconciliation(tmp_path):
    _fulfilled_wait(tmp_path)
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-damaged"
    (archive / "0").mkdir(parents=True)
    (archive / "0/turn.json").write_text("{}")
    with EventStore(tmp_path, auto_prune=False) as store:
        with pytest.raises(ValueError, match="missing its manifest"):
            task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={})
