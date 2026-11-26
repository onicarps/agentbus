"""Race, process-crash and negative controls for assignment 64112."""

import os
import sqlite3
import subprocess
import sys
from contextlib import closing

import pytest

from agentbus import task_backup
from agentbus.store import EventStore, STATUS_PENDING
from agentbus.task_inbox import TaskInbox
from test_workflow_clock_integrity import clock, completed_pair, quarantined_source


def test_broker_does_not_issue_a_capability_expired_during_token_creation(tmp_path, monkeypatch):
    from agentbus import task_broker

    value = clock(monkeypatch)
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task_id = inbox.enqueue(1, "codex", {})
        broker = task_broker.TaskBroker(inbox)
        session = broker.open_session("codex")
        token = task_broker.secrets.token_urlsafe
        generated = []

        def delayed_token(size):
            result = token(size)
            if size == 32:
                value[0] += 0.002
                value[1] += 0.002
                generated.append(result)
            return result

        monkeypatch.setattr(task_broker.secrets, "token_urlsafe", delayed_token)
        assert broker.claim(session, "codex", "worker", lease_ms=1) is None
        assert len(generated) == 1 and not broker._claims
        row = inbox.task_details(task_id)
        assert (row["status"], row["fence"], row["attempts"]) == ("READY", 2, 1)
        assert row["owner"] is None and row["lease_until_ms"] is None


@pytest.mark.parametrize("race", ["replacement", "renewal"])
def test_postcommit_validation_preserves_a_concurrent_generation(tmp_path, monkeypatch, race):
    value = clock(monkeypatch)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        task_id = inbox.enqueue(1, "codex", {})
        connection = inbox._conn
        observed = []

        class ConcurrentCommit:
            def __getattr__(self, name):
                return getattr(connection, name)

            def commit(self):
                connection.commit()
                if observed:
                    return
                from agentbus.task_inbox import Claim
                row = peer._conn.execute(
                    "SELECT task_id,event_id,recipient,envelope_json,owner,fence,lease_until_ms,attempts "
                    "FROM task_inbox WHERE task_id=?", (task_id,),
                ).fetchone()
                old = Claim(**dict(row), inbox_path=str(peer.path))
                observed.append(old)
                if race == "replacement":
                    value[0] += 0.002
                    value[1] += 0.002
                    assert peer.requeue_expired(old, now_ms=int(value[0] * 1000), actor="op")
                    observed.append(peer.claim("codex", "replacement"))
                else:
                    assert peer.renew(old, lease_ms=1000)
                observed.append(peer.task_details(task_id))

        monkeypatch.setattr(inbox, "_conn", ConcurrentCommit())
        result = inbox.claim("codex", "original", lease_ms=1)
        if race == "renewal":
            observed[-1]["delivered"] = 1
        assert peer.task_details(task_id) == observed[-1]
        if race == "replacement":
            assert result is None
            assert peer.complete(observed[1])
        else:
            assert result is not None
            assert result.owner == observed[0].owner and result.fence == observed[0].fence
            assert result.lease_until_ms == 1_001_000
            assert peer.complete(result)
        assert peer._conn.execute(
            "SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'"
        ).fetchone()[0] == (1 if race == "replacement" else 0)


def test_undelivered_cleanup_audit_error_does_not_issue_or_erase_a_grant(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task_id = inbox.enqueue(1, "codex", {})
        inbox._conn.execute(
            "CREATE TRIGGER no_cleanup_audit BEFORE INSERT ON task_audit "
            "WHEN NEW.operation='claim_undelivered' BEGIN SELECT RAISE(ABORT,'no cleanup audit'); END"
        )
        connection = inbox._conn

        class Delayed:
            def __getattr__(self, name):
                return getattr(connection, name)

            def commit(self):
                connection.commit()
                value[0] += 0.002
                value[1] += 0.002

        monkeypatch.setattr(inbox, "_conn", Delayed())
        with pytest.raises(sqlite3.IntegrityError, match="no cleanup audit"):
            inbox.claim("codex", "worker", lease_ms=1)
        assert not connection.in_transaction
        row = inbox.task_details(task_id)
        assert (row["status"], row["fence"], row["owner"], row["attempts"]) == ("CLAIMED", 1, "worker", 1)
        assert [r[0] for r in connection.execute(
            "SELECT operation FROM task_audit ORDER BY audit_id"
        )] == ["enqueue", "claim"]
        expired = inbox.list_expired(now_ms=int(value[0] * 1000))
        assert len(expired) == 1 and expired[0].task_id == task_id
        assert inbox.quarantine_expired(expired[0], now_ms=int(value[0] * 1000),
                                        actor="op", reason="inspect uncertain outcome")


def test_undelivered_cleanup_cannot_overwrite_a_replacement_before_its_writer_lock(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        task_id = inbox.enqueue(1, "codex", {})
        write, calls = inbox._write, []

        def concurrent_write(operation):
            if not calls:
                grant = write(operation)
                calls.append(grant)
                value[0] += 0.002
                value[1] += 0.002
                return grant
            assert len(calls) == 1
            assert peer.requeue_expired(calls[0], now_ms=int(value[0] * 1000), actor="op")
            replacement = peer.claim("codex", "replacement")
            calls.append(replacement)
            return write(operation)

        monkeypatch.setattr(inbox, "_write", concurrent_write)
        assert inbox.claim("codex", "original", lease_ms=1) is None
        assert len(calls) == 2 and calls[1].task_id == task_id
        current = peer.task_details(task_id)
        assert current["owner"] == calls[1].owner and current["fence"] == calls[1].fence
        assert peer._conn.execute(
            "SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'"
        ).fetchone()[0] == 1
        assert peer.complete(calls[1])


def test_process_death_after_claim_commit_leaves_an_inspectable_fenced_grant(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "codex", {})
    program = """
import os, sys
from pathlib import Path
from agentbus.task_inbox import TaskInbox
inbox = TaskInbox(Path(sys.argv[1]))
connection = inbox._conn
class Crash:
    def __getattr__(self, name):
        return getattr(connection, name)
    def commit(self):
        connection.commit()
        os._exit(73)
inbox._conn = Crash()
inbox.claim("codex", "undelivered worker", lease_ms=1)
raise RuntimeError("crash hook not reached")
"""
    child = subprocess.run([sys.executable, "-c", program, str(path)],
                           capture_output=True, timeout=20)
    assert child.returncode == 73, child.stderr.decode()
    with TaskInbox(path) as inbox:
        row = inbox.task_details(task_id)
        assert (row["status"], row["fence"], row["owner"]) == ("CLAIMED", 1, "undelivered worker")
        expired = inbox.list_expired(now_ms=row["lease_until_ms"])
        assert len(expired) == 1
        assert inbox.quarantine_expired(expired[0], now_ms=row["lease_until_ms"],
                                        actor="op", reason="worker process stopped")
        assert not inbox.complete(expired[0], now_ms=row["lease_until_ms"])
        assert inbox.claim("codex", "replacement", now_ms=row["lease_until_ms"]) is None


@pytest.mark.parametrize("journal", ["OFF", "DELETE", "TRUNCATE", "PERSIST", "WAL"])
def test_process_death_during_rejection_never_commits_half_a_workflow(tmp_path, monkeypatch, journal):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                 payload={}, status=STATUS_PENDING, skip_rbac=True, skip_intercept=True)
        before = [tuple(row) for row in store._conn.execute("SELECT * FROM events")]
        before_counters = [tuple(row) for row in store._conn.execute("SELECT * FROM counters ORDER BY name")]
    program = """
import os, sys
from pathlib import Path
from agentbus.store import EventStore
with EventStore(Path(sys.argv[1]), auto_prune=False) as store:
    counter = store._counter
    def stop(key, delta):
        counter(key, delta)
        if key == "pending_approval" and delta == -1:
            if not store._conn.in_transaction:
                raise RuntimeError("transition escaped its transaction")
            os._exit(73)
    store._counter = stop
    store.reject_event(int(sys.argv[2]), reviewer_id="agy", reason="hold")
raise RuntimeError("crash hook not reached")
"""
    child = subprocess.run([sys.executable, "-c", program, str(tmp_path), str(event.event_id)],
                           capture_output=True, timeout=25)
    assert child.returncode == 73, child.stderr.decode()
    with EventStore(tmp_path, auto_prune=False) as store:
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM events")] == before
        assert [tuple(row) for row in store._conn.execute("SELECT * FROM counters ORDER BY name")] == before_counters
        assert store._conn.execute("PRAGMA integrity_check").fetchall()[0][0] == "ok"


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("guard", ["none", "watermark_only", "sample_only"])
def test_cross_workspace_does_not_import_an_unrelated_clock_guard(tmp_path, monkeypatch, guard):
    value = clock(monkeypatch)
    source, destination = tmp_path / "source", tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    path = destination / "inbox.db"
    with EventStore(source, auto_prune=False) as store, TaskInbox(source / "inbox.db", workspace=source) as inbox:
        inbox.recover_clock(actor="source", reason="foreign generation")
        snapshot = task_backup.backup_paired_databases(store.db_path, inbox.path, source / "backup")
    expected_sample = []
    with EventStore(destination, auto_prune=False), TaskInbox(path, workspace=destination) as inbox:
        if guard != "none":
            value[0] = 1010.0
            inbox.recover_clock(actor="destination", reason="destination correction")
            inbox._conn.execute("DROP TABLE " + ("task_clock_sample" if guard == "watermark_only" else "task_clock"))
            if guard == "sample_only":
                expected_sample = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_clock_sample")]
    task_backup.restore_paired_databases(destination, path, snapshot, actor="op", reason="foreign import",
                                         allow_cross_workspace_restore=True)
    with closing(sqlite3.connect(path)) as conn:
        names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        sample = conn.execute("SELECT * FROM task_clock_sample").fetchall() if "task_clock_sample" in names else []
        water = conn.execute("SELECT high_water_ms FROM task_clock").fetchall() if "task_clock" in names else []
        assert sample == expected_sample
        assert water == ([(1_010_000,)] if guard == "watermark_only" else [])


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_completion_reconciliation_is_not_replaced_by_generic_redrive(tmp_path):
    path, snapshot, task_id = completed_pair(tmp_path)
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="recover")
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert not inbox.redrive_quarantined(task_id, now_ms=1002, actor="op", reason="generic")
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op",
                                         reason="intentional replay reconciled", allow_completed_replay=True)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        claim = inbox.claim("codex", "authorized replay", now_ms=1003)
        assert claim.task_id == task_id and inbox.complete(claim, now_ms=1004)
        assert inbox._conn.execute(
            "SELECT count(*) FROM task_audit WHERE operation='restore_allow_completed_replay'"
        ).fetchone()[0] == 1
        assert inbox._conn.execute("SELECT count(*) FROM task_restore_completions").fetchone()[0] == 1


def test_redrive_audit_error_rolls_back_an_intact_quarantine(tmp_path, signed_handoff):
    from agentbus.task_outbox import redrive_quarantined

    store, event_id = quarantined_source(tmp_path)
    with store:
        before = tuple(store._conn.execute("SELECT * FROM inbox_outbox").fetchone())
        retained = tuple(store._conn.execute("SELECT * FROM inbox_outbox_quarantine").fetchone())
        store._conn.execute(
            "CREATE TRIGGER no_redrive_audit BEFORE INSERT ON inbox_outbox_audit "
            "WHEN NEW.operation='redrive' BEGIN SELECT RAISE(ABORT,'audit unavailable'); END"
        )
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="audit unavailable"):
            redrive_quarantined(store._conn, event_id, "codex", actor="op", reason="resolved")
        assert not store._conn.in_transaction
        assert tuple(store._conn.execute("SELECT * FROM inbox_outbox").fetchone()) == before
        assert tuple(store._conn.execute("SELECT * FROM inbox_outbox_quarantine").fetchone()) == retained
        store._conn.execute("DROP TRIGGER no_redrive_audit")
        store._conn.commit()
        assert redrive_quarantined(store._conn, event_id, "codex", actor="op", reason="resolved")
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        audit = store._conn.execute(
            "SELECT actor,reason FROM inbox_outbox_audit WHERE operation='redrive'"
        ).fetchall()
        assert [tuple(row) for row in audit] == [("op", "resolved")]


def test_undelivered_cleanup_timeout_recovers_without_crash_accounting(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        write = inbox._write
        calls = 0

        def interrupted(operation):
            nonlocal calls
            calls += 1
            if calls == 1:
                claim = write(operation)
                value[0] += 0.002
                value[1] += 0.002
                return claim
            raise TimeoutError("cleanup contention")

        with monkeypatch.context() as patch:
            patch.setattr(inbox, "_write", interrupted)
            with pytest.raises(TimeoutError, match="cleanup contention"):
                inbox.claim("codex", "worker", lease_ms=1)
        now = int(value[0] * 1000)
        expired = inbox.list_expired(now_ms=now)[0]
        assert inbox.requeue_expired(expired, now_ms=now, actor="operator")
        assert tuple(inbox._conn.execute(
            "SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox"
        ).fetchone()) == ("READY", 0, 0)
