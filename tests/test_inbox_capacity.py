"""Capacity work must depend on the configured limit, not retained history."""

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from agentbus.task_inbox import _CURRENT_SCHEMA_VERSION, InboxConflict, TaskInbox


@pytest.mark.parametrize("history", [2000, 30000])
@pytest.mark.parametrize("max_depth", [1, 1000])
@pytest.mark.parametrize("occupancy", ["space", "full", "overfull"])
def test_enqueue_capacity_work_is_bounded(tmp_path, history, max_depth, occupancy):
    active = {"space": max_depth - 1, "full": max_depth, "overfull": 30000}[occupancy]
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        connection = inbox._conn
        connection.execute("BEGIN")
        # Same-recipient history and other-recipient active rows must not be
        # inspected, even when the configured limit has no matching row.
        connection.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
            "VALUES(?,'codex','{}',?,0)",
            ((i, ("DONE", "CANCELLED", "QUARANTINE", "POISON_QUARANTINE")[i % 4])
             for i in range(1, history + 1)),
        )
        connection.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
            "VALUES(?,'agy','{}','READY',0)",
            ((i,) for i in range(1, history + 1)),
        )
        connection.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms,owner,lease_until_ms) "
            "VALUES(?,'codex','{}',?,0,?,?)",
            ((history + i, "CLAIMED" if i % 2 else "READY",
              "worker" if i % 2 else None, 9999999999999 if i % 2 else None)
             for i in range(1, active + 1)),
        )
        connection.commit()
        steps = 0

        def progress():
            nonlocal steps
            steps += 1
            return 0

        connection.set_progress_handler(progress, 1)
        started = time.monotonic()
        try:
            task_id = inbox.enqueue(history + active + 1, "codex", {}, max_depth=max_depth)
        finally:
            elapsed = time.monotonic() - started
            connection.set_progress_handler(None, 0)
        print(f"history={history} active={active} max_depth={max_depth} "
              f"enqueue_vm_steps={steps} elapsed={elapsed:.6f}s")
        assert (task_id is not None) is (occupancy == "space")
        assert steps < 20 * max_depth + 600


def test_capacity_index_upgrades_existing_v4_without_changing_state(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        first = inbox.enqueue(1, "codex", {"immutable": "body"})
        claim = inbox.claim("codex", "worker")
        second = inbox.enqueue(2, "codex", {})
        inbox._conn.execute("DROP INDEX IF EXISTS task_active")
        inbox._conn.execute("DROP INDEX IF EXISTS idx_task_audit_task_id")
        for operation in ("update", "delete"):
            inbox._conn.execute(f"DROP TRIGGER task_legacy_resume_audit_no_{operation}")
        inbox._conn.execute("ALTER TABLE task_inbox DROP COLUMN delivered")
        inbox._conn.execute("UPDATE task_inbox SET target_runner='runner-a' WHERE task_id=?", (first,))
        inbox._conn.execute("ALTER TABLE task_inbox DROP COLUMN delivery_target_runner")
        inbox._conn.execute("ALTER TABLE task_inbox DROP COLUMN pending_sla_reconcile")
        before = [dict(row) for row in inbox._conn.execute("SELECT * FROM task_inbox ORDER BY task_id")]
        audit = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_audit ORDER BY audit_id")]
        inbox._conn.execute("PRAGMA user_version=4")
        assert inbox._conn.execute("PRAGMA user_version").fetchone()[0] == 4
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("PRAGMA user_version").fetchone()[0] == _CURRENT_SCHEMA_VERSION
        after = [dict(row) for row in inbox._conn.execute("SELECT * FROM task_inbox ORDER BY task_id")]
        assert [{key: row[key] for key in old} for row, old in zip(after, before, strict=True)] == before
        assert [row["delivery_target_runner"] for row in after] == ["runner-a", None]
        assert all(row["pending_sla_reconcile"] == 0 for row in after)
        assert inbox._conn.execute("SELECT delivered FROM task_inbox WHERE task_id=?", (first,)).fetchone()[0] == 1
        assert inbox._conn.execute("SELECT delivered FROM task_inbox WHERE task_id=?", (second,)).fetchone()[0] == 0
        assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_audit ORDER BY audit_id")] == audit
        index = inbox._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name='task_active'"
        ).fetchone()
        assert index is not None
        assert "WHERE status IN ('READY','CLAIMED')" in index[0]
        objects = {row[0] for row in inbox._conn.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('index', 'trigger')"
        )}
        assert {"idx_task_audit_task_id", "task_legacy_resume_audit_no_update",
                "task_legacy_resume_audit_no_delete"} <= objects
        for operation in ("legacy_resume_target", "control"):
            inbox._conn.execute(
                "INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,42,'test',?,?)",
                (first, operation, '{"runner_id":"runner-a"}'),
            )
        for statement in ("UPDATE task_audit SET operation='control'",
                          f"UPDATE task_audit SET task_id={second}",
                          "UPDATE task_audit SET actor='changed'",
                          "UPDATE task_audit SET at_ms=0",
                          "UPDATE task_audit SET detail_json='{\"runner_id\":\"runner-b\"}'",
                          "DELETE FROM task_audit"):
            before_row = tuple(inbox._conn.execute(
                "SELECT * FROM task_audit WHERE operation='legacy_resume_target'"
            ).fetchone())
            with pytest.raises(sqlite3.IntegrityError):
                inbox._conn.execute(statement + " WHERE operation='legacy_resume_target'")
            after_row = inbox._conn.execute(
                "SELECT * FROM task_audit WHERE audit_id=?", (before_row[0],)
            ).fetchone()
            assert after_row is not None and tuple(after_row) == before_row
        audit_id = inbox._conn.execute("SELECT audit_id FROM task_audit WHERE operation='control'").fetchone()[0]
        assert inbox._conn.execute("UPDATE task_audit SET task_id=? WHERE audit_id=?", (second, audit_id)).rowcount == 1
        assert inbox._conn.execute("SELECT task_id FROM task_audit WHERE audit_id=?", (audit_id,)).fetchone()[0] == second
        assert inbox._conn.execute("UPDATE task_audit SET at_ms=0 WHERE audit_id=?", (audit_id,)).rowcount == 1
        assert inbox._conn.execute("SELECT at_ms FROM task_audit WHERE audit_id=?", (audit_id,)).fetchone()[0] == 0
        assert inbox._conn.execute("UPDATE task_audit SET operation='control_changed' WHERE audit_id=?", (audit_id,)).rowcount == 1
        assert inbox._conn.execute("SELECT operation FROM task_audit WHERE audit_id=?", (audit_id,)).fetchone()[0] == "control_changed"
        assert inbox._conn.execute("UPDATE task_audit SET actor='changed' WHERE operation='control_changed'").rowcount == 1
        assert inbox._conn.execute("UPDATE task_audit SET detail_json='{}' WHERE operation='control_changed'").rowcount == 1
        assert inbox._conn.execute("DELETE FROM task_audit WHERE audit_id=?", (audit_id,)).rowcount == 1
        assert inbox._conn.execute("SELECT 1 FROM task_audit WHERE audit_id=?", (audit_id,)).fetchone() is None
        assert inbox.enqueue(3, "codex", {}, max_depth=2) is None
        assert inbox.complete(claim)
        assert inbox.enqueue(3, "codex", {}, max_depth=2) is not None
        assert inbox.task_details(first)["fence"] == claim.fence
        assert inbox._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert inbox._conn.execute("PRAGMA foreign_key_check").fetchall() == []


def test_capacity_preserves_replay_conflicts_and_terminal_exemption(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        first = inbox.enqueue(1, "codex", {"body": 1}, max_depth=1)
        assert inbox.enqueue(1, "codex", {"body": 1}, max_depth=1) == first
        with pytest.raises(InboxConflict):
            inbox.enqueue(1, "codex", {"body": 2}, max_depth=1)
        assert inbox.enqueue(2, "codex", {}, max_depth=1) is None
        terminal = inbox.enqueue(3, "codex", {"status": "TIMEOUT_FAILED"}, max_depth=1)
        assert inbox.task_details(terminal)["status"] == "CANCELLED"
        # Both READY and CLAIMED count, without counting another recipient.
        claim = inbox.claim("codex", "worker")
        assert inbox.enqueue(2, "codex", {}, max_depth=1) is None
        assert inbox.enqueue(4, "agy", {}, max_depth=1) is not None
        assert inbox.complete(claim)
        assert inbox.enqueue(2, "codex", {}, max_depth=1) is not None


def test_capacity_accepts_existing_arbitrary_positive_integer_limit(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        assert inbox.enqueue(1, "codex", {}, max_depth=1 << 100) is not None


def test_concurrent_capacity_reservations_do_not_overfill(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass

    barrier = threading.Barrier(8, timeout=10)
    held, attempted, guard, chosen = threading.Event(), threading.Event(), threading.Lock(), []

    def deliver(event_id):
        with TaskInbox(path) as inbox:
            connection, original_write = inbox._conn, inbox._write

            class Observe:
                def __getattr__(self, name):
                    return getattr(connection, name)

                def execute(self, sql, *args):
                    if sql == "BEGIN IMMEDIATE" and held.is_set():
                        attempted.set()
                    return connection.execute(sql, *args)

            inbox._conn = Observe()
            def write(operation):
                def hold_reservation():
                    with guard:
                        first = not chosen
                        if first:
                            chosen.append(True)
                    if first:
                        held.set()
                        assert attempted.wait(10), "no competing admission attempted"
                    return operation()
                return original_write(hold_reservation)
            inbox._write = write
            barrier.wait()
            return inbox.enqueue(event_id, "codex", {}, max_depth=1)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(deliver, range(1, 9)))
    assert held.is_set() and attempted.is_set()
    assert sum(task_id is not None for task_id in results) == 1
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1


def test_capacity_index_install_error_is_not_ignored(tmp_path, monkeypatch):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        inbox._conn.execute("DROP INDEX IF EXISTS task_active")
    connect = sqlite3.connect

    class BrokenIndex(sqlite3.Connection):
        def execute(self, sql, *args):
            if "CREATE INDEX" in sql and "task_active" in sql:
                raise sqlite3.OperationalError("capacity index interrupted")
            return super().execute(sql, *args)

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect",
                      lambda *args, **kwargs: connect(*args, **kwargs, factory=BrokenIndex))
        with pytest.raises(sqlite3.OperationalError, match="capacity index interrupted"):
            TaskInbox(path)
    with TaskInbox(path) as inbox:
        assert inbox.task_details(1)["status"] == "READY"
        assert inbox._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='task_active'"
        ).fetchone() is not None


@pytest.mark.parametrize("history", [2000, 30000])
@pytest.mark.parametrize("active", [0, 30000])
def test_capacity_index_build_is_one_time_work(tmp_path, monkeypatch, history, active):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox._conn.execute("BEGIN")
        inbox._conn.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
            "VALUES(?,'codex','{}','DONE',0)", ((i,) for i in range(1, history + 1)),
        )
        if active:
            inbox._conn.executemany(
                "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
                "VALUES(?,'agy','{}','READY',0)", ((i,) for i in range(1, history + 1)),
            )
            inbox._conn.executemany(
                "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms,owner,lease_until_ms) "
                "VALUES(?,'codex','{}',?,0,?,?)",
                ((history + i, "CLAIMED" if i % 2 else "READY",
                  "worker" if i % 2 else None, 9999999999999 if i % 2 else None)
                 for i in range(1, active + 1)),
            )
        inbox._conn.commit()
        inbox._conn.execute("DROP INDEX task_active")
    connect = sqlite3.connect
    steps = 0

    def progress():
        nonlocal steps
        steps += 1
        return 0

    def instrument(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connection.set_progress_handler(progress, 1)
        return connection

    monkeypatch.setattr(sqlite3, "connect", instrument)
    for upgrading in (True, False):
        steps = 0
        started = time.monotonic()
        with TaskInbox(path) as inbox:
            elapsed = time.monotonic() - started
            measured = steps
            inbox._conn.set_progress_handler(None, 0)
            assert inbox._conn.execute(
                "SELECT count(*) FROM task_inbox WHERE status='DONE'"
            ).fetchone()[0] == history
        print(f"history={history} active={active} upgrading={upgrading} "
              f"startup_vm_steps={measured} elapsed={elapsed:.6f}s")
        total = 2 * history + active if active else history
        assert measured < (25 * total + 5000 if upgrading else 2000)


@pytest.mark.parametrize("history", [2000, 30000])
@pytest.mark.parametrize("active", [1, 100])
def test_default_router_capacity_is_bounded(tmp_path, monkeypatch, signed_handoff, history, active):
    from agentbus.store import EventStore
    from agentbus.task_outbox import install_capture, route_pending

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "route this"},
            skip_rbac=True, skip_intercept=True,
        )
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox._conn.execute("BEGIN")
            inbox._conn.executemany(
                "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
                "VALUES(?,'codex','{}','DONE',0)",
                ((i,) for i in range(1000, 1000 + history)),
            )
            inbox._conn.executemany(
                "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) "
                "VALUES(?,'codex','{}','READY',0)",
                ((i,) for i in range(100, 100 + active)),
            )
            inbox._conn.commit()
        steps = 0

        def progress():
            nonlocal steps
            steps += 1
            return 0

        connect = sqlite3.connect

        def instrument(*args, **kwargs):
            connection = connect(*args, **kwargs)
            connection.set_progress_handler(progress, 1)
            return connection

        store._conn.set_progress_handler(progress, 1)
        started = time.monotonic()
        try:
            with monkeypatch.context() as patch:
                patch.setattr(sqlite3, "connect", instrument)
                routed = route_pending(store._conn, path, workspace=tmp_path)
        finally:
            elapsed = time.monotonic() - started
            store._conn.set_progress_handler(None, 0)
        print(f"default_router history={history} active={active} "
              f"combined_vm_steps={steps} elapsed={elapsed:.6f}s")
        assert routed == (1 if active < 100 else 0)
        assert steps < 10000
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == ("DELIVERED" if active < 100 else "PENDING")
