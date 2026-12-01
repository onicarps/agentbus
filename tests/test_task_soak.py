"""Failure-boundary checks for the experimental inbox and router."""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


def _insert(store: EventStore, number: int) -> int:
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": f"task {number}"},
        skip_rbac=True, skip_intercept=True,
    )[0].event_id


@pytest.mark.skipif(os.name != "posix", reason="requires SIGKILL")
def test_kill_after_inbox_commit_before_source_ack(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        _insert(store, 1)
        code = '''import os, signal, sys
from pathlib import Path
from contextlib import closing
from agentbus.source_connection import open_source_connection
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import route_pending
original = TaskInbox.enqueue
def kill_after_commit(self, *args, **kwargs):
    result = original(self, *args, **kwargs)
    os.kill(os.getpid(), signal.SIGKILL)
    return result
TaskInbox.enqueue = kill_after_commit
with closing(open_source_connection(Path(sys.argv[1]).parent.parent)) as source:
    route_pending(source, Path(sys.argv[2]), workspace=Path(sys.argv[2]).parent)
'''
        inbox_path = tmp_path / "inbox.db"
        child = subprocess.run([sys.executable, "-c", code, str(store.db_path), str(inbox_path)], check=False, timeout=60)
        assert child.returncode == -9
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        with closing(sqlite3.connect(inbox_path)) as inbox:
            committed = inbox.execute("SELECT task_id,event_id,recipient,envelope_json FROM task_inbox").fetchall()
            assert len(committed) == 1
            assert committed[0][1:3] == (1, "codex")
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path) == 1
        with closing(sqlite3.connect(inbox_path)) as inbox:
            assert inbox.execute("SELECT task_id,event_id,recipient,envelope_json FROM task_inbox").fetchall() == committed
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
    finally:
        store.close()


@pytest.mark.parametrize("operation", ["claim", "renew", "clock_recover"])
def test_failed_audit_rolls_back_transition(tmp_path: Path, operation: str) -> None:
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        task_id = inbox.enqueue(1, "codex", {"body": "work"})
        claim = None
        if operation in ("renew", "clock_recover"):
            claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=100)
            assert claim is not None
        before = tuple(inbox._conn.execute(
            "SELECT status,owner,lease_until_ms,fence,attempts FROM task_inbox WHERE task_id=?", (task_id,)
        ).fetchone())
        def clock_state():
            names = {row[0] for row in inbox._conn.execute(
                "SELECT name FROM sqlite_master WHERE name IN ('task_clock','task_clock_sample')"
            )}
            return {name: [tuple(row) for row in inbox._conn.execute(f"SELECT * FROM {name}")]
                    for name in names}

        before_clock = clock_state()
        inbox._conn.execute(
            f"CREATE TRIGGER injected_failure BEFORE INSERT ON task_audit WHEN NEW.operation='{operation}' "
            "BEGIN SELECT RAISE(ABORT,'injected'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="injected"):
            if operation == "claim":
                inbox.claim("codex", "worker", now_ms=100)
            elif operation == "renew":
                inbox.renew(claim, now_ms=101, lease_ms=1000)
            else:
                inbox.recover_clock(actor="operator", reason="test")
        after = tuple(inbox._conn.execute(
            "SELECT status,owner,lease_until_ms,fence,attempts FROM task_inbox WHERE task_id=?", (task_id,)
        ).fetchone())
        assert after == before
        assert clock_state() == before_clock
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation=?", (operation,)).fetchone()[0] == 0


def test_burst_drains_without_losing_keys(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        expected = {(_insert(store, number), "codex") for number in range(40)}
        delivered = 0
        now = 0
        for cycle in range(10):
            delivered += route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path, limit=100, high_water_mark=5)
            if cycle == 0:
                assert store._conn.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 1
            with TaskInbox(inbox_path) as inbox:
                while True:
                    now += 1
                    claim = inbox.claim("codex", "worker", now_ms=now)
                    if claim is None:
                        break
                    now += 1
                    assert inbox.complete(claim, now_ms=now)
            if delivered == 40:
                break
        assert delivered == 40
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox WHERE state!='DELIVERED'").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0
        with closing(sqlite3.connect(inbox_path)) as inbox:
            assert set(inbox.execute("SELECT event_id, recipient FROM task_inbox WHERE status='DONE'")) == expected
    finally:
        store.close()


def test_concurrent_capture_and_routing_parity_multiple_cycles(tmp_path: Path, monkeypatch, signed_handoff) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from agentbus import task_outbox
    from agentbus.task_shadow import verify_inbox_shadow_parity

    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "parity.db"
    try:
        install_capture(store._conn, [("codex", "agy"), ("pi", "agy")])
        # Routing must not acknowledge delivery to a non-executable shadow.
        # Exercise the same oracle on a disposable operational inbox instead.
        with TaskInbox(inbox_path):
            pass

        publisher_ready = Event()
        route_completed = Event()
        route_started = Event()
        publish_during_route = Event()
        original_bind = task_outbox._bind_delivery_destination
        overlapping_publications = []

        def coordinated_destination(connection, *args, **kwargs):
            # Publish after the routing snapshot, before the final source
            # reservation. Waiting inside enqueue deadlocks by design now:
            # source status must not change until inbox commit and source ACK.
            assert not connection.in_transaction
            first_delivery = not route_started.is_set()
            before = connection.execute("SELECT count(*) FROM events").fetchone()[0]
            route_started.set()
            if not publish_during_route.wait(timeout=30):
                raise TimeoutError("publisher did not write during routing")
            if first_delivery:
                after = connection.execute("SELECT count(*) FROM events").fetchone()[0]
                assert after > before
                overlapping_publications.append((before, after))
            return original_bind(connection, *args, **kwargs)

        monkeypatch.setattr(task_outbox, "_bind_delivery_destination", coordinated_destination)

        def publish_batch(start: int) -> None:
            with closing(sqlite3.connect(store.db_path, timeout=30)) as conn:
                for number in range(start, start + 25):
                    for recipient in ("codex", "pi"):
                        payload = {"from": "agy", "to": recipient, "summary": f"task {number}"}
                        conn.execute(
                            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) "
                            "VALUES(?,?,?,?,?,?,?,?)",
                            ("okf/handoff", "agy", "2026-01-01", "1.0",
                             json.dumps(payload), "PUBLISHED", "verified", json.dumps(signed_handoff(payload))),
                        )
                    conn.commit()
                    if number == start:
                        publisher_ready.set()
                        if not route_started.wait(timeout=30):
                            raise TimeoutError("router did not start")
                    elif number == start + 1:
                        publish_during_route.set()
                        if not route_completed.wait(timeout=30):
                            raise TimeoutError("router did not complete")

        with ThreadPoolExecutor(max_workers=2) as pool:
            for cycle in range(4):
                publisher_ready.clear()
                route_completed.clear()
                route_started.clear()
                publish_during_route.clear()
                writers = [pool.submit(publish_batch, cycle * 50 + offset) for offset in (0, 25)]
                try:
                    assert publisher_ready.wait(timeout=30)
                    route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path, limit=20, high_water_mark=1000)
                finally:
                    route_completed.set()
                while not all(writer.done() for writer in writers):
                    route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path, limit=20, high_water_mark=1000)
                for writer in writers:
                    writer.result()
                for _ in range((cycle + 1) * 100 + 1):
                    if not route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path, limit=100, high_water_mark=1000):
                        break
                else:
                    remaining = store._conn.execute(
                        "SELECT state,count(*) FROM inbox_outbox GROUP BY state"
                    ).fetchall()
                    pytest.fail(f"routing drain did not converge: {remaining!r}")
                with closing(sqlite3.connect(inbox_path)) as inbox:
                    assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox)).values())
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 400
        assert len(overlapping_publications) == 4
    finally:
        store.close()


@pytest.mark.skipif(os.name != "posix", reason="requires SIGKILL")
@pytest.mark.parametrize("phase", ["ROLLBACK_STAGING", "RESTORE_STAGED", "SWAPPING", "recovering_rollback"])
def test_killed_restore_recovers_pair_at_startup(tmp_path: Path, phase: str) -> None:
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_backup import backup_paired_databases

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    def publish(store, number):
        store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": f"task {number}"},
            skip_rbac=True, skip_intercept=True,
        )

    inbox_path = tmp_path / "external" / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, 1)
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            inbox.enqueue(1, "codex", json.loads(store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=1 AND recipient='codex'").fetchone()[0]))
        backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        publish(store, 2)
        live_envelope = json.loads(store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=2 AND recipient='codex'").fetchone()[0])
    with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        inbox.enqueue(2, "codex", live_envelope)
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as conn:
        expected_events = conn.execute("SELECT event_id, payload FROM events ORDER BY event_id").fetchall()
        expected_outbox = conn.execute("SELECT event_id, recipient, state, envelope_json FROM inbox_outbox ORDER BY event_id, recipient").fetchall()
    with closing(sqlite3.connect(inbox_path)) as conn:
        expected_tasks = conn.execute("SELECT event_id, recipient, status, envelope_json FROM task_inbox ORDER BY event_id").fetchall()
    code = '''import json, os, signal, sys
from pathlib import Path
from agentbus import task_backup as b
workspace, inbox, phase = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
kill = lambda: os.kill(os.getpid(), signal.SIGKILL)
if phase == "ROLLBACK_STAGING":
    original = b._stage_rollback_pair
    def stage(state, events, inbox):
        (state / ".rollback.staging").mkdir()
        kill()
    b._stage_rollback_pair = stage
elif phase == "RESTORE_STAGED":
    original = b._advance_restore_journal
    def advance(state, journal, next_state):
        if next_state == "SWAPPING": kill()
        return original(state, journal, next_state)
    b._advance_restore_journal = advance
else:
    original = b.os.replace
    def replace(source, target):
        if str(source).endswith(".inbox.db.staged_rst"):
            if phase == "SWAPPING": kill()
            raise OSError("interrupt swap")
        return original(source, target)
    b.os.replace = replace
try:
    b.restore_paired_databases(workspace, inbox, workspace / "backup", actor="operator", reason="soak")
except OSError:
    if phase != "recovering_rollback": raise
    b.os.replace = original
    original_restore = b._restore_rollback_pair
    def rollback(events, inbox, old_events, old_inbox, *, digests):
        original_replace = b.os.replace
        def stop(source, target):
            if Path(target) == inbox: kill()
            return original_replace(source, target)
        b.os.replace = stop
        original_restore(events, inbox, old_events, old_inbox, digests=digests)
    b._restore_rollback_pair = rollback
    b.recover_interrupted_restore(workspace, inbox)
'''
    child = subprocess.run([sys.executable, "-c", code, str(tmp_path), str(inbox_path), phase], check=False, timeout=60)
    assert child.returncode == -9
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        assert [tuple(row) for row in store._conn.execute("SELECT event_id, payload FROM events ORDER BY event_id")] == expected_events
        assert [tuple(row) for row in store._conn.execute("SELECT event_id, recipient, state, envelope_json FROM inbox_outbox ORDER BY event_id, recipient")] == expected_outbox
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            assert [tuple(row) for row in inbox._conn.execute("SELECT event_id, recipient, status, envelope_json FROM task_inbox ORDER BY event_id")] == expected_tasks
            assert inbox._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert store._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=inbox_path) == 2
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox WHERE state != 'DELIVERED'").fetchone()[0] == 0
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
