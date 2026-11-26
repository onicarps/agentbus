"""Development regressions for mission 64006, not independent certification."""

import gc
import json
import os
import sqlite3
from contextlib import closing

import pytest

from agentbus import leases, restore_lock, task_backup
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


def publish(store, **options):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "mission work"},
        skip_rbac=True, skip_intercept=True, **options,
    )[0]


def pair(workspace):
    path = workspace / "inbox.db"
    with EventStore(workspace, auto_prune=False) as store:
        publish(store)
        with TaskInbox(path, workspace=workspace):
            pass
        backup = task_backup.backup_paired_databases(store.db_path, path, workspace / "backup")
    return store.db_path, path, backup


def exclusive_available(workspace):
    fd = restore_lock.acquire_exclusive_restore_lock(workspace)
    restore_lock.release_restore_lock(fd)


def symlink_or_skip(path, target, *, directory=False):
    try:
        path.symlink_to(target, target_is_directory=directory)
    except OSError as exc:
        if os.name == "nt" and getattr(exc, "winerror", None) == 1314:
            pytest.skip("Windows symlink privilege unavailable")
        raise


@pytest.mark.parametrize("failure", [None, "connect", "schema"])
def test_lease_store_restore_lifetime(tmp_path, monkeypatch, failure):
    if failure:
        def broken(*args, **kwargs):
            raise RuntimeError("injected initialization failure")
        if failure == "connect":
            monkeypatch.setattr(leases.sqlite3, "connect", broken)
        else:
            monkeypatch.setattr(leases.LeaseStore, "_init_schema", broken)
        with pytest.raises(RuntimeError, match="injected"):
            leases.LeaseStore(tmp_path)
    else:
        store = leases.LeaseStore(tmp_path)
        with pytest.raises(BlockingIOError):
            exclusive_available(tmp_path)
        store.close()
        store.close()
    exclusive_available(tmp_path)


def test_lease_store_refuses_exclusive_restore_and_unresolved_state(tmp_path):
    fd = restore_lock.acquire_exclusive_restore_lock(tmp_path)
    try:
        with pytest.raises(restore_lock.DatabaseLockedError):
            leases.LeaseStore(tmp_path)
        assert not (tmp_path / ".agentbus" / "events.db").exists()
    finally:
        restore_lock.release_restore_lock(fd)
    (tmp_path / ".agentbus" / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").touch()
    with pytest.raises(restore_lock.DatabaseInconsistentError):
        leases.LeaseStore(tmp_path)


def test_collected_lease_releases_restore_lock(tmp_path):
    store = leases.LeaseStore(tmp_path)
    del store
    gc.collect()
    exclusive_available(tmp_path)


def test_inbox_parent_alias_change_keeps_canonical_lock_and_database(tmp_path, monkeypatch):
    a, b = tmp_path / "a", tmp_path / "b"
    for workspace in (a, b):
        (workspace / ".agentbus").mkdir(parents=True)
    alias = tmp_path / "alias"
    symlink_or_skip(alias, a, directory=True)
    acquire = restore_lock.acquire_startup_restore_lock
    def redirect(workspace, *args):
        fd = acquire(workspace, *args)
        alias.unlink()
        alias.symlink_to(b, target_is_directory=True)
        return fd
    monkeypatch.setattr(restore_lock, "acquire_startup_restore_lock", redirect)
    with TaskInbox(alias / "inbox.db") as inbox:
        assert inbox.workspace == a
        database = inbox._conn.execute("PRAGMA database_list").fetchone()[2]
        assert database == str(a / "inbox.db")
        assert list(b.iterdir()) == [b / ".agentbus"]
        assert not list((b / ".agentbus").iterdir())
        assert not (b / "inbox.db.init.lock").exists()
        with pytest.raises(BlockingIOError):
            exclusive_available(a)
        exclusive_available(b)


def test_inbox_rejects_final_symlink_even_when_canonical_target_is_private(tmp_path):
    target = tmp_path / "actual.db"
    with TaskInbox(target):
        pass
    alias = tmp_path / "alias.db"
    symlink_or_skip(alias, target)
    with pytest.raises(ValueError, match="regular file"):
        TaskInbox(alias)


def test_canonical_parent_substitution_is_rejected_before_sqlite(tmp_path, monkeypatch):
    workspace, foreign = tmp_path / "workspace", tmp_path / "foreign"
    workspace.mkdir()
    foreign.mkdir()
    (workspace / "nested").mkdir()
    replacement = workspace / "replacement"
    symlink_or_skip(replacement, foreign, directory=True)
    acquire = restore_lock.acquire_startup_restore_lock
    def substitute(*args):
        fd = acquire(*args)
        (workspace / "nested").rmdir()
        replacement.rename(workspace / "nested")
        return fd
    monkeypatch.setattr(restore_lock, "acquire_startup_restore_lock", substitute)
    with pytest.raises(ValueError, match="canonical parent changed"):
        TaskInbox(workspace / "nested" / "inbox.db", workspace=workspace)
    assert not list(foreign.iterdir())
    exclusive_available(workspace)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("damage", ["swapped", "foreign_events", "foreign_inbox", "missing_digests"])
def test_recovery_validates_both_rollback_roles_before_replacing_either(tmp_path, monkeypatch, damage):
    events, inbox, backup = pair(tmp_path)
    advance = task_backup._advance_restore_journal
    def stop(state, journal, phase):
        if phase == "RESTORE_STAGED":
            raise OSError("stop before swaps")
        return advance(state, journal, phase)
    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_advance_restore_journal", stop)
        with pytest.raises(OSError, match="before swaps"):
            task_backup.restore_paired_databases(tmp_path, inbox, backup, actor="op", reason="test")
    state = tmp_path / ".agentbus"
    rollback = state / ".rollback"
    if damage == "swapped":
        first, second = (rollback / "events.db").read_bytes(), (rollback / "inbox.db").read_bytes()
        (rollback / "events.db").write_bytes(second)
        (rollback / "inbox.db").write_bytes(first)
    elif damage == "missing_digests":
        journal = json.loads((state / "restore_journal.json").read_text())
        journal.pop("rollback_digests", None)
        (state / "restore_journal.json").write_text(json.dumps(journal))
    else:
        other = tmp_path / "other"
        other.mkdir()
        foreign_events, foreign_inbox, _ = pair(other)
        with closing(sqlite3.connect(foreign_events if damage == "foreign_events" else foreign_inbox)) as conn:
            conn.execute("CREATE TABLE sentinel(value)")
        (rollback / ("events.db" if damage == "foreign_events" else "inbox.db")).write_bytes(
            (foreign_events if damage == "foreign_events" else foreign_inbox).read_bytes())
    before = events.read_bytes(), inbox.read_bytes()
    with pytest.raises(restore_lock.DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path, inbox)
    assert (events.read_bytes(), inbox.read_bytes()) == before
    assert (state / "restore_journal.json").exists()
    assert (rollback / "events.db").exists() and (rollback / "inbox.db").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_cross_workspace_delivered_binding_refused_before_mutation(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    source, target = tmp_path / "source", tmp_path / "target"
    source.mkdir()
    target.mkdir()
    path = source / "inbox.db"
    bootstrap_workspace_identity(source)
    enroll_identity(source, "agy", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(source, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store)
        assert route_pending(store._conn, path, workspace=source) == 1
        backup = task_backup.backup_paired_databases(store.db_path, path, source / "backup")
    events, inbox, _ = pair(target)
    before = events.read_bytes(), inbox.read_bytes()
    with pytest.raises(ValueError, match="bound to a different inbox"):
        task_backup.restore_paired_databases(
            target, inbox, backup, actor="op", reason="cross-workspace",
            allow_cross_workspace_restore=True)
    assert before == (events.read_bytes(), inbox.read_bytes())
    assert not (target / ".agentbus" / ".rollback").exists()
    assert not (target / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.parametrize("state", ["READY", "CLAIMED", "DONE"])
def test_delivered_timeout_reconciles_without_changing_payload_or_active_fence(tmp_path, state):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task_id = inbox.list_tasks()[0]["task_id"]
            if state != "READY":
                claim = inbox.claim("codex", "worker", now_ms=1000)
                assert claim is not None
                if state == "DONE":
                    assert inbox.complete(claim, now_ms=1001)
            before = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        with TaskInbox(path, workspace=tmp_path) as inbox:
            after = dict(inbox._conn.execute("SELECT * FROM task_inbox").fetchone())
            assert after == {**before, "status": "CANCELLED" if state == "READY" else state}
            audits = inbox._conn.execute("SELECT operation FROM task_audit WHERE operation='timeout_cancelled'").fetchall()
            assert [tuple(row) for row in audits] == ([("timeout_cancelled",)] if state == "READY" else [])
            if state == "READY":
                assert inbox.claim("codex", "worker", now_ms=1002) is None
            elif state == "CLAIMED":
                assert inbox.complete(claim, now_ms=1002)
            assert inbox.task_details(task_id)["envelope"]["payload"] == event.payload


@pytest.mark.parametrize("field", ["sla_deadline_ms", "expires_at_ms"])
def test_claim_skips_expired_envelope_deadline_and_audits(tmp_path, field):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        expired = inbox.enqueue(1, "codex", {field: 1000})
        healthy = inbox.enqueue(2, "codex", {field: 1002})
        claim = inbox.claim("codex", "worker", now_ms=1000)
        assert claim is not None and claim.task_id == healthy
        assert inbox.task_details(expired)["status"] == "CANCELLED"
        assert [tuple(row) for row in inbox._conn.execute(
            "SELECT task_id,operation,at_ms FROM task_audit WHERE operation='claim_timeout_cancelled'"
        )] == [(expired, "claim_timeout_cancelled", 1000)]


@pytest.mark.parametrize("failure", ["identity", "insert"])
def test_expired_approval_notice_is_durable_without_blocking_poll(tmp_path, failure):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    if failure == "identity":
        set_policy_mode(tmp_path, "protected")
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        ordinary, _ = store.publish(topic="test/routine", producer_id="agy", schema_version="1.0",
                                    payload={"value": 1}, skip_rbac=True)
        if failure == "insert":
            store._conn.execute("CREATE TRIGGER block_notice BEFORE INSERT ON events "
                                "BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
            store._conn.commit()
        assert [r["event_id"] for r in store.poll("test/routine")["events"]] == [ordinary.event_id]
        assert store.get_event(event.event_id).status == "REJECTED"
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        with pytest.raises(ValueError, match="event_not_pending"):
            store.approve_event(event.event_id, "human")
        # No fabricated or unsigned notice is exposed to protected consumers.
        assert store.poll("okf/handoff")["events"] == []
        if failure == "insert":
            store._conn.execute("DROP TRIGGER block_notice")
            store._conn.commit()
    if failure == "identity":
        enroll_identity(tmp_path, "hitl", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path, auto_prune=False) as store:
        notices = store.poll("okf/handoff")["events"]
        assert len(notices) == 1
        assert notices[0]["causation_id"] == event.event_id
        assert notices[0]["payload"]["from"] == "hitl"
        if failure == "identity":
            assert notices[0]["verification_status"] == "verified"
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert len(store.poll("okf/handoff")["events"]) == 1


def test_claim_defends_delivered_timeout_before_router_sweep_and_after_prune(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1000, lease_ms=1)
            assert claim
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
            store._conn.commit()
            # Reconciliation may not preempt a worker, but after normal lease
            # expiry a retained terminal record must prevent a replacement.
            assert route_pending(store._conn, path, workspace=tmp_path) == 0
            assert inbox.task_details(claim.task_id)["status"] == "CLAIMED"
            store._conn.execute("DELETE FROM events WHERE event_id=?", (event.event_id,))
            store._conn.commit()
            assert inbox.requeue_expired(claim, now_ms=1001, actor="sweeper")
            assert inbox.claim("codex", "replacement", now_ms=1002) is None
            assert inbox.task_details(claim.task_id)["status"] == "CANCELLED"
            assert not inbox.complete(claim, now_ms=1002)


def test_timeout_reconciliation_retries_crash_after_inbox_commit(tmp_path, monkeypatch):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        cancel = TaskInbox.cancel_source_timeout
        def crash_after_commit(*args):
            cancel(*args)
            raise OSError("crash after inbox commit")
        with monkeypatch.context() as patch:
            patch.setattr(TaskInbox, "cancel_source_timeout", crash_after_commit)
            with pytest.raises(OSError, match="after inbox commit"):
                route_pending(store._conn, path, workspace=tmp_path)
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered").fetchone()[0] == 1
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(1)["status"] == "CANCELLED"
            assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='timeout_cancelled'").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered").fetchone()[0] == 0


def test_expiry_notice_retry_rolls_back_publication_when_ack_is_unavailable(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        event = publish(store, status="PENDING_APPROVAL", pending_until="2000-01-01T00:00:00Z")
        store._conn.execute("CREATE TRIGGER block_notice BEFORE INSERT ON events "
                            "BEGIN SELECT RAISE(ABORT,'notice unavailable'); END")
        store._conn.commit()
        assert store.expire_pending() == [event.event_id]
        store._conn.execute("DROP TRIGGER block_notice")
        store._conn.execute("CREATE TRIGGER block_ack BEFORE DELETE ON hitl_expiry_notices "
                            "BEGIN SELECT RAISE(ABORT,'ack unavailable'); END")
        store._conn.commit()
        assert store.poll("okf/handoff")["events"] == []
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        store._conn.execute("DROP TRIGGER block_ack")
        store._conn.commit()
        assert len(store.poll("okf/handoff")["events"]) == 1
        assert store._conn.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0


@pytest.mark.parametrize("source_busy", [False, True])
def test_claim_checks_bound_source_without_waiting_for_router(tmp_path, monkeypatch, source_busy):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    monkeypatch.setenv("AGENTBUS_INBOX_WRITE_TIMEOUT", "0.05")
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        if source_busy:
            store._conn.execute("BEGIN EXCLUSIVE")
        else:
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
            store._conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            if source_busy:
                try:
                    with pytest.raises(TimeoutError, match="contention deadline"):
                        inbox.claim("codex", "worker", now_ms=1000)
                    assert not inbox._conn.in_transaction
                    assert inbox.task_details(1)["status"] == "READY"
                finally:
                    store._conn.rollback()
                assert inbox.claim("codex", "worker", now_ms=1000) is not None
            else:
                assert inbox.claim("codex", "worker", now_ms=1000) is None
                assert inbox.task_details(1)["status"] == "CANCELLED"
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_new_nested_workspace_cannot_restore_under_an_open_parent_inbox(tmp_path):
    child = tmp_path / "child"
    child.mkdir()
    with EventStore(tmp_path, auto_prune=False):
        with TaskInbox(child / "inbox.db", workspace=tmp_path):
            # The inbox retains its parent's domain; a newly created child's
            # lock must not be mistaken for exclusion of this existing handle.
            with EventStore(child, auto_prune=False) as store:
                publish(store)
                backup = task_backup.backup_paired_databases(
                    store.db_path, child / "inbox.db", child / "backup")
            before = store.db_path.read_bytes(), (child / "inbox.db").read_bytes()
            with pytest.raises(ValueError, match="restore lock domain reconciliation"):
                task_backup.restore_paired_databases(
                    child, child / "inbox.db", backup, actor="op", reason="ambiguous")
            assert before == (store.db_path.read_bytes(), (child / "inbox.db").read_bytes())
            assert not (child / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.parametrize("limit", [1, 1000])
def test_destination_conflict_is_durable_and_does_not_starve_other_recipients(tmp_path, limit):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import _bind_delivery_destination
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy"), ("worker", "agy")])
        first = publish(store)
        second, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "worker", "summary": "healthy recipient"},
            skip_rbac=True, skip_intercept=True,
        )
        original = (tmp_path / "original.db").resolve()
        _bind_delivery_destination(store._conn, first.event_id, "codex", original)
        for _ in range(3):
            route_pending(store._conn, path, workspace=tmp_path, limit=limit)
        assert dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox")) == {
            first.event_id: "PENDING", second.event_id: "DELIVERED",
        }
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=?",
                                   (first.event_id,)).fetchone()[0] == str(original)
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit WHERE operation='destination_conflict'").fetchone()[0] == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker") is None
            assert inbox.claim("worker", "worker").event_id == second.event_id
        # The proven original destination can still resume, without clearing
        # the reservation or producing a duplicate at the attempted path.
        assert route_pending(store._conn, original, workspace=tmp_path) == 1


def test_delivered_timeout_metadata_tolerates_reentrant_trigger_installation(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute("DROP TRIGGER inbox_timeout_delivered_capture")
        store._conn.commit()
        assert route_pending(store._conn, tmp_path / "inbox.db", workspace=tmp_path) == 0
        assert {r[0] for r in store._conn.execute(
            "SELECT name FROM sqlite_master WHERE name LIKE 'inbox_timeout_delivered_%'"
        )} == {"inbox_timeout_delivered_capture", "inbox_timeout_delivered_ack"}


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("operation", ["restore", "recover"])
def test_nested_events_destination_cannot_use_parent_restore_lock(tmp_path, monkeypatch, operation):
    def stage(workspace, inbox, backup):
        advance = task_backup._advance_restore_journal

        def stop(state, journal, phase):
            updated = advance(state, journal, phase)
            if phase == "SWAPPING":
                raise OSError("interrupted after SWAPPING")
            return updated

        with monkeypatch.context() as patch:
            patch.setattr(task_backup, "_advance_restore_journal", stop)
            with pytest.raises(OSError, match="interrupted after SWAPPING"):
                task_backup.restore_paired_databases(workspace, inbox, backup, actor="op", reason="nested")
        journal = json.loads((workspace / ".agentbus" / "restore_journal.json").read_text())
        assert journal["state"] == "SWAPPING" and journal["rollback_digests"]

    if operation == "recover":
        control = tmp_path / "control"
        control.mkdir()
        _, control_inbox, control_backup = pair(control)
        stage(control, control_inbox, control_backup)
        assert task_backup.recover_interrupted_restore(control, control_inbox)
    workspace = tmp_path / "target"
    workspace.mkdir()
    events, inbox, backup = pair(workspace)
    if operation == "recover":
        stage(workspace, inbox, backup)
    child = workspace / "child"
    child.mkdir()
    with EventStore(child, auto_prune=False) as nested:
        events.unlink()
        events.symlink_to(nested.db_path)
        before = nested.db_path.read_bytes(), inbox.read_bytes()
        if operation == "restore":
            with pytest.raises(ValueError, match="canonical workspace conflicts"):
                task_backup.restore_paired_databases(workspace, inbox, backup, actor="op", reason="nested")
        else:
            with pytest.raises(restore_lock.DatabaseInconsistentError):
                task_backup.recover_interrupted_restore(workspace, inbox)
            marker = json.loads((workspace / ".agentbus" / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
            assert marker["reason"] == "invalid restore journal paths"
            assert any("canonical workspace conflicts" in error for error in marker["errors"])
            assert (workspace / ".agentbus" / ".rollback" / "events.db").exists()
        assert before == (nested.db_path.read_bytes(), inbox.read_bytes())


@pytest.mark.parametrize("backlog", [2000, 30000])
@pytest.mark.parametrize("limit", [1, 1000])
def test_delivered_timeout_page_does_not_scan_other_destinations(tmp_path, backlog, limit):
    import hashlib
    import time
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        foreign = str((tmp_path / "other-inbox.db").resolve())
        digest = hashlib.sha256(b"{}").hexdigest()
        path = tmp_path / "inbox.db"
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox.enqueue(backlog + 1, "codex", {})
        store._conn.execute("BEGIN")
        store._conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex','{}',?,'DELIVERED')",
            ((n, digest) for n in range(1, backlog + 1)),
        )
        store._conn.executemany(
            "INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)",
            ((n, foreign) for n in range(1, backlog + 1)),
        )
        # The real terminal trigger creates path-keyed retry intents, including
        # for deliveries whose source event has already been pruned.
        store._conn.executemany(
            "INSERT INTO inbox_outbox_terminal VALUES(?,'codex','TIMEOUT_FAILED')",
            ((n,) for n in range(1, backlog + 1)),
        )
        store._conn.execute("INSERT INTO inbox_outbox VALUES(?,'codex','{}',?,'DELIVERED')", (backlog + 1, digest))
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)", (backlog + 1, str(path.resolve())))
        store._conn.execute("INSERT INTO inbox_outbox_terminal VALUES(?,'codex','TIMEOUT_FAILED')", (backlog + 1,))
        store._conn.commit()
        steps = [0]
        def progress():
            steps[0] += 100
            return 0
        store._conn.set_progress_handler(progress, 100)
        started = time.perf_counter()
        try:
            assert route_pending(store._conn, tmp_path / "inbox.db", workspace=tmp_path, limit=limit) == 0
        finally:
            elapsed = time.perf_counter() - started
            store._conn.set_progress_handler(None, 0)
        print(f"foreign_delivered_timeouts={backlog} limit={limit} vm_steps={steps[0]} seconds={elapsed:.6f}")
        assert steps[0] < 100_000  # Existing routing-page gate, unchanged.
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered").fetchone()[0] == backlog
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_timeout_delivered WHERE event_id=?", (backlog + 1,)).fetchone()[0] == 0
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox._conn.execute("SELECT status FROM task_inbox WHERE event_id=?", (backlog + 1,)).fetchone()[0] == "CANCELLED"
