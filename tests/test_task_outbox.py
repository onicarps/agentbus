import json
import time
import hashlib
import os
import sqlite3
from contextlib import closing
from datetime import UTC
from pathlib import Path

import pytest

from agentbus import task_outbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import STATUS_PENDING, EventStore
from agentbus.source_connection import open_source_connection
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.task_outbox import (
    adopt_quarantined, discard_quarantined, install_capture, redrive_quarantined, route_pending,
)


@pytest.fixture(autouse=True)
def verified_sender(tmp_path: Path, request) -> None:
    if request.node.name == "test_capture_requires_verified_insert_and_approval":
        return
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))


def publish(store: EventStore, summary: str, *, recipient: str = "codex", **options):
    return store.publish(
        topic="okf/handoff",
        producer_id="agy",
        schema_version="1.0",
        payload={"from": "agy", "to": recipient, "summary": summary},
        skip_rbac=True,
        skip_intercept=True,
        **options,
    )[0]


def test_router_rechecks_snapshot_after_source_changes(tmp_path, monkeypatch):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "changed after snapshot")
        original = task_outbox._artifact_set_matches

        def change_source(envelope, artifacts):
            # A second writer must be able to commit while the page is prepared.
            with sqlite3.connect(store.db_path, timeout=1) as other:
                other.execute("UPDATE inbox_outbox SET state='QUARANTINED_DETACHED' WHERE event_id=?", (event.event_id,))
            return original(envelope, artifacts)

        monkeypatch.setattr(task_outbox, "_artifact_set_matches", change_source)
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute('SELECT state FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0] == 'QUARANTINED_DETACHED'
        assert store._conn.execute("SELECT * FROM inbox_outbox_destinations").fetchall() == []
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_tasks() == []


def test_cutover_key_reuses_watermark_without_output_dictionary(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        first = publish(store, 'first')
        seen = []
        key = ('codex', 'agy', str(tmp_path / 'inbox.db'))
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path, cutover_key=key,
                        before_commit=lambda conn, watermark, routes: seen.append(watermark))
        publish(store, 'second')
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path, cutover_key=key,
                        before_commit=lambda conn, watermark, routes: seen.append(watermark))
        assert seen == [first.event_id, first.event_id]


def test_round_robin_cursor_is_scoped_to_each_inbox(tmp_path):
    a, b = tmp_path / 'a.db', tmp_path / 'b.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('alpha', 'agy'), ('bravo', 'agy'), ('charlie', 'agy')])
        events = []
        for recipient in ('bravo', 'bravo', 'charlie', 'alpha', 'alpha'):
            event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                     payload={'from': 'agy', 'to': recipient, 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
            events.append((event.event_id, recipient))
        for event_id, recipient in events:
            store._conn.execute('INSERT INTO inbox_outbox_destinations VALUES (?,?,?)',
                                (event_id, recipient, str(b if recipient == 'alpha' else a)))
        store._conn.commit()
        assert route_pending(store._conn, a, workspace=tmp_path, limit=1) == 1
        assert route_pending(store._conn, b, workspace=tmp_path, limit=1) == 1
        assert route_pending(store._conn, a, workspace=tmp_path, limit=1) == 1
    with TaskInbox(a, workspace=tmp_path) as inbox:
        assert [row['recipient'] for row in inbox.list_tasks()] == ['bravo', 'charlie']


def test_cli_routes_bounded_batches_and_repeated_poll_after_success(tmp_path):
    from agentbus.cli import main
    from test_task_cli import _runner

    path = tmp_path / "inbox.db"
    with TaskInbox(path, workspace=tmp_path):
        pass
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event_ids = {publish(store, "first").event_id, publish(store, "second").event_id}
    args = ["task", "--workspace", str(tmp_path), "--inbox", str(path),
            "route", "--once", "--batch-size", "1"]
    for expected in (1, 1, 0):
        result = _runner().invoke(main, args)
        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == {"routed": expected}
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert {row["event_id"] for row in inbox.list_tasks()} == event_ids


def test_cli_route_requires_installed_capture(tmp_path):
    from agentbus.cli import main
    from test_task_cli import _runner

    path = tmp_path / "inbox.db"
    with TaskInbox(path, workspace=tmp_path), EventStore(tmp_path, auto_prune=False):
        result = _runner().invoke(main, ["task", "--workspace", str(tmp_path),
                                         "--inbox", str(path), "route", "--once"])
    assert result.exit_code != 0
    assert "inbox capture is not installed" in result.stderr


def test_cli_capture_install_and_status(tmp_path):
    from agentbus.cli import main
    from test_task_cli import _runner

    runner = _runner()
    with EventStore(tmp_path, auto_prune=False):
        base = ["task", "--workspace", str(tmp_path)]
        result = runner.invoke(main, base + ["capture-install", "--route", "codex:agy"])
        assert result.exit_code == 0, result.output
        result = runner.invoke(main, base + ["capture-status"])
        assert result.exit_code == 0, result.output
        status = json.loads(result.output)
        assert status["installed"] is True
        assert status["routes"] == [["codex", "agy"]]
        assert status["pinned_event_id"] is None
        assert status["pin_age_seconds"] is None
        assert status["inbox_db_bytes"] is None
        assert status["inbox_wal_bytes"] == 0
        assert status["backlog_by_recipient"] == {}
        assert status["db_bytes"] > 0
        assert status["wal_bytes"] >= 0
        result = runner.invoke(main, base + ["capture-install", "--route", "all:agy"])
        assert result.exit_code != 0
        assert "broadcast" in (result.output + result.stderr).lower()


def test_capture_status_without_events_db_does_not_create_file(tmp_path):
    from agentbus.cli import main
    from test_task_cli import _runner

    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "capture-status"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["installed"] is False
    assert not (tmp_path / ".agentbus" / "events.db").exists()


@pytest.mark.parametrize("recipient", ["all", " SWARM ", "codex,factory"])
def test_capture_ignores_unsupported_recipients(tmp_path, recipient):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "unsupported", recipient=recipient)
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


def test_capture_allows_unrouted_broadcast(tmp_path):
    enroll_identity(tmp_path, "other", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        store.publish(topic="okf/handoff", producer_id="other", schema_version="1.0",
                      payload={"from": "other", "to": "all", "summary": "notice"},
                      skip_rbac=True, skip_intercept=True)
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='other'").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


@pytest.mark.parametrize("journal", ["MEMORY", "OFF"])
def test_review_preexisting_unsafe_python_writer_refuses_capture(tmp_path, monkeypatch, journal):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    with EventStore(tmp_path, auto_prune=False) as stale:
        if journal == "OFF":
            # OFF overrides are normalized; an uncooperative raw caller can
            # still change this connection and must be refused before writing.
            stale._conn.execute("PRAGMA journal_mode=OFF")
        with closing(open_source_connection(tmp_path)) as installer:
            install_capture(installer, [("codex", "agy")])
        assert stale._conn.execute("PRAGMA journal_mode").fetchone()[0].upper() == journal
        before = stale._conn.execute("SELECT count(*) FROM events").fetchone()[0]
        with pytest.raises(RuntimeError, match="durable SQLite journaling"):
            publish(stale, "must not commit under unsafe journaling")
        assert not stale._conn.in_transaction
        assert stale._conn.execute("SELECT count(*) FROM events").fetchone()[0] == before
        assert stale._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        assert stale._conn.execute("SELECT count(*) FROM identity_nonces").fetchone()[0] == 0
    with EventStore(tmp_path, auto_prune=False) as reopened:
        assert reopened._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"
        event = publish(reopened, "durable after reopen")
        assert reopened._conn.execute("SELECT event_id FROM inbox_outbox").fetchone()[0] == event.event_id


def test_review_adoption_rejects_other_retained_delivery_destination(tmp_path):
    path, other = tmp_path / "first.db", tmp_path / "second.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "bound adoption")
        for target in (path, other):
            with TaskInbox(target, workspace=tmp_path) as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": str(target)})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=tmp_path)
        with TaskInbox(other, workspace=tmp_path) as inbox:
            before = [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_inbox")]
        with pytest.raises(ValueError, match="bound delivery destination"):
            adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=other,
                              workspace=tmp_path, actor="op", reason="accept")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "QUARANTINED_DETACHED"
        with TaskInbox(other, workspace=tmp_path) as inbox:
            assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_inbox")] == before
        assert adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=path,
                                 workspace=tmp_path, actor="op", reason="accept")


@pytest.mark.parametrize("prior_receipt", ["none", "ready", "claimed"])
@pytest.mark.parametrize("late_timeout", [False, True])
def test_review_expired_work_never_becomes_claimable(tmp_path, monkeypatch, prior_receipt, late_timeout):
    from agentbus import task_outbox

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "expires before delivery")
        original = store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0]
        old_claim = None
        with TaskInbox(path, workspace=tmp_path) as inbox:
            inbox.enqueue(event.event_id + 1, "codex", {"full": True})
            if prior_receipt != "none":
                inbox.enqueue(event.event_id, "codex", json.loads(original))
            if prior_receipt == "claimed":
                seed = inbox.claim("codex", "seed")
                assert inbox.complete(seed)
                old_claim = inbox.claim("codex", "old-worker")
                assert old_claim.event_id == event.event_id
        def expire():
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
            store._conn.commit()
        if late_timeout:
            bind = task_outbox._bind_delivery_destination
            def expire_after_snapshot(*args, **kwargs):
                created = bind(*args, **kwargs)
                expire()
                return created
            monkeypatch.setattr(task_outbox, "_bind_delivery_destination", expire_after_snapshot)
        else:
            expire()
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 0
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task = inbox._conn.execute("SELECT * FROM task_inbox WHERE event_id=?", (event.event_id,)).fetchone()
            assert task["status"] == ("CLAIMED" if old_claim is not None else "CANCELLED")
            envelope = json.loads(task["envelope_json"])
            if old_claim is None:
                assert envelope["status"] == envelope["sla_status"] == "TIMEOUT_FAILED"
            else:
                assert envelope == json.loads(original)
            assert envelope["payload"] == json.loads(original)["payload"]
            assert envelope["identity_envelope"] == json.loads(original)["identity_envelope"]
            if old_claim is not None:
                assert inbox.complete(old_claim)
            claim = inbox.claim("codex", "worker")
            if claim is not None:
                assert claim.event_id != event.event_id
                assert inbox.complete(claim)
            assert inbox.claim("codex", "worker") is None
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0


@pytest.mark.parametrize("boundary", ["route", "adopt", "adopt_receipt"])
def test_review_timeout_retry_after_inbox_commit_preserves_terminal_receipt(tmp_path, boundary):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "timeout receipt recovery")
        if boundary != "route":
            with TaskInbox(path) as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": True})
            with pytest.raises(InboxConflict):
                route_pending(store._conn, path, workspace=tmp_path)
        def expire():
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
            store._conn.commit()
        def deliver():
            if boundary == "route":
                return route_pending(store._conn, path, workspace=tmp_path)
            return adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=path,
                                     workspace=tmp_path, actor="op", reason="accept")
        if boundary != "adopt_receipt":
            expire()
        store._conn.execute("CREATE TRIGGER interrupt_ack BEFORE UPDATE OF state ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'lost ACK'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="lost ACK"):
            deliver()
        with TaskInbox(path) as inbox:
            if boundary == "adopt_receipt":
                old_claim = inbox.claim("codex", "old-worker")
                assert old_claim is not None
            else:
                assert inbox.claim("codex", "worker") is None
        if boundary == "adopt_receipt":
            expire()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            bound_id = inbox.enqueue(event.event_id + 1000000, "codex", {}, target_runner="r-a")
            assert inbox.claim("codex", "other", runner_id="r-b") is None
            bound_claim = inbox.claim("codex", "bound", runner_id="r-a")
            assert bound_claim is not None and bound_claim.task_id == bound_id
            assert inbox.complete(bound_claim)
        store._conn.execute("DROP TRIGGER interrupt_ack")
        store._conn.commit()
        assert deliver()
        assert not deliver()
        with TaskInbox(path) as inbox:
            task = inbox._conn.execute("SELECT envelope_json,status FROM task_inbox WHERE event_id=?", (event.event_id,)).fetchone()
            if boundary == "adopt_receipt":
                assert task["status"] == "CLAIMED"
                assert task["envelope_json"] == old_claim.envelope_json
            else:
                assert task["status"] == "CANCELLED"
                assert json.loads(task["envelope_json"])["sla_status"] == "TIMEOUT_FAILED"
            assert inbox.claim("codex", "worker") is None
            if boundary == "adopt_receipt":
                assert inbox.complete(old_claim)
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"


@pytest.mark.parametrize("control", ["none", "sys/health", "okf/approval", "envelope_timeout", "live_timeout"])
@pytest.mark.parametrize("backlog", [2000, 30000])
def test_routing_page_work_is_bounded_with_saturated_backlog(tmp_path, control, backlog):
    import time

    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        with TaskInbox(path) as inbox:
            seed = inbox.enqueue(backlog + 3, "codex", {})
        # Synthetic scheduling records, not unsigned executable handoffs.
        envelope = json.dumps({"topic": "test/queue", "payload": {}})
        store._conn.execute("BEGIN")
        store._conn.executemany(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
            ((event_id, envelope) for event_id in range(1, backlog + 1)),
        )
        store._conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        control_id = backlog + 1
        if control != "none":
            body = {"topic": control if "/" in control else "test/queue", "payload": {}}
            if control == "envelope_timeout":
                body["status"] = "TIMEOUT_FAILED"
            if control == "live_timeout":
                store._conn.execute(
                    "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
                    "VALUES(?,'test','agy','2026-01-01T00:00:00Z','1.0','{}','TIMEOUT_FAILED')",
                    (control_id,),
                )
            store._conn.execute(
                "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
                (control_id, json.dumps(body)),
            )
        store._conn.execute(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'factory',?)",
            (backlog + 2, envelope),
        )
        store._conn.commit()
        steps = [0]

        def progress():
            steps[0] += 100
            return int(steps[0] > 100_000)

        # Measure the real first routing call, not just an extracted SELECT.
        store._conn.set_progress_handler(progress, 100)
        started = time.perf_counter()
        try:
            assert route_pending(
                store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1
            ) == int(control != "none")
        finally:
            elapsed = time.perf_counter() - started
            store._conn.set_progress_handler(None, 0)
        print(f"backlog={backlog} control={control} vm_steps={steps[0]} route_seconds={elapsed:.6f}")
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        with TaskInbox(path) as inbox:
            rows = inbox._conn.execute(
                "SELECT event_id,recipient FROM task_inbox ORDER BY task_id"
            ).fetchall()
            expected = [(backlog + 3, "codex")]
            if control != "none":
                expected.append((control_id, "codex"))
            expected.append((backlog + 2, "factory"))
            assert [tuple(row) for row in rows] == expected
            claim = inbox.claim("codex", "worker")
            assert claim.task_id == seed and inbox.complete(claim)
            if control in ("sys/health", "okf/approval"):
                claim = inbox.claim("codex", "worker")
                assert claim.event_id == control_id and inbox.complete(claim)
            else:
                assert inbox.claim("codex", "worker") is None
            if control in ("envelope_timeout", "live_timeout"):
                assert inbox._conn.execute(
                    "SELECT status FROM task_inbox WHERE event_id=?", (control_id,)
                ).fetchone()[0] == "CANCELLED"
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=1) == 1
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=1 AND recipient='codex'"
        ).fetchone()[0] == "DELIVERED"


@pytest.mark.parametrize("legacy_indexes", [False, True])
def test_maximum_routing_page_and_first_legacy_index_migration(tmp_path, legacy_indexes):
    import time

    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        names = (
            "inbox_outbox_recipient_pending", "inbox_outbox_control_pending_v2",
            "inbox_outbox_paused_recipient", "inbox_outbox_source_timeout",
        )
        if legacy_indexes:
            for name in names:
                store._conn.execute(f"DROP INDEX {name}")
        with TaskInbox(path) as inbox:
            inbox.enqueue(30001, "codex", {})
        body = json.dumps({"topic": "test/queue", "payload": {"body": "x" * 1024}})
        store._conn.execute("BEGIN")
        store._conn.executemany(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
            ((event_id, body) for event_id in range(1, 30001)),
        )
        store._conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        store._conn.commit()
        steps = [0]

        def progress():
            steps[0] += 100
            return 0

        store._conn.set_progress_handler(progress, 100)
        started = time.perf_counter()
        try:
            assert route_pending(store._conn, path, workspace=tmp_path, limit=1000, high_water_mark=1) == 0
        finally:
            elapsed = time.perf_counter() - started
            store._conn.set_progress_handler(None, 0)
        print(f"legacy={legacy_indexes} backlog=30000 limit=1000 vm_steps={steps[0]} route_seconds={elapsed:.6f}")
        assert set(names) <= {
            row[0] for row in store._conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        if not legacy_indexes:
            assert steps[0] < 100_000
        # A later source status transition must enter the indexed priority path.
        store._conn.execute(
            "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
            "VALUES(30000,'test','agy','2026-01-01T00:00:00Z','1.0','{}','PUBLISHED')"
        )
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=30000")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path, limit=1, high_water_mark=1) == 1
        with TaskInbox(path) as inbox:
            assert [row[0] for row in inbox._conn.execute(
                "SELECT event_id FROM task_inbox ORDER BY task_id"
            )] == [30001, 30000]
        assert store._conn.execute(
            "SELECT count(*) FROM inbox_outbox WHERE state='PENDING'"
        ).fetchone()[0] == 29999


@pytest.mark.parametrize("limit", [1, 7, 1000])
def test_bounded_routing_preserves_reference_round_robin_and_control_order(tmp_path, limit):
    import random

    rng = random.Random(63827)
    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        # Include persisted legacy recipients that are not in today's routes.
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute("BEGIN")
        for event_id in range(1, 1061):
            recipient = f"worker-{rng.randrange(30):02}"
            topic = rng.choice(["test/queue"] * 4 + ["sys/health", "okf/approval"])
            body = {"topic": topic, "payload": {}}
            if event_id % 17 == 0:
                body["status"] = "TIMEOUT_FAILED"
            if event_id % 13 == 0:
                store._conn.execute(
                    "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
                    "VALUES(?,'test','agy','2026-01-01T00:00:00Z','1.0','{}','TIMEOUT_FAILED')",
                    (event_id,),
                )
            store._conn.execute(
                "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,?,?)",
                (event_id, recipient, json.dumps(body)),
            )
            if event_id % 19 == 0:
                store._conn.execute(
                    "INSERT INTO inbox_outbox_backpressure VALUES(?,?,'BACKPRESSURE_PAUSED')",
                    (event_id, recipient),
                )
        store._conn.commit()
        seen = []
        for _ in range(min(1061 // limit + 2, 6)):
            cursor = store._conn.execute(
                "SELECT recipient FROM inbox_outbox_router_cursor WHERE singleton=1"
            ).fetchone() if seen else None
            # Independent reference: the original unbounded window query.
            expected = [tuple(row) for row in store._conn.execute(
                "WITH candidates AS (SELECT o.event_id,o.recipient,o.envelope_json,e.status, "
                "EXISTS (SELECT 1 FROM inbox_outbox_backpressure prior "
                "JOIN inbox_outbox pending ON pending.event_id=prior.event_id AND pending.recipient=prior.recipient "
                "WHERE prior.recipient=o.recipient AND prior.event_id<=o.event_id AND pending.state='PENDING') AS paused "
                "FROM inbox_outbox o LEFT JOIN events e ON e.event_id=o.event_id WHERE o.state='PENDING'), "
                "ranked AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY recipient ORDER BY "
                "CASE WHEN paused AND (substr(json_extract(envelope_json,'$.topic'),1,4)='sys/' "
                "OR json_extract(envelope_json,'$.topic')='okf/approval' OR status='TIMEOUT_FAILED' "
                "OR json_extract(envelope_json,'$.status')='TIMEOUT_FAILED') THEN 0 ELSE 1 END,event_id) AS position FROM candidates) "
                "SELECT event_id,recipient FROM ranked ORDER BY position,recipient<=?,recipient LIMIT ?",
                (cursor[0] if cursor else "", limit),
            )]
            assert route_pending(
                store._conn, path, workspace=tmp_path, high_water_mark=2000, limit=limit
            ) == len(expected)
            with TaskInbox(path) as inbox:
                actual = [tuple(row) for row in inbox._conn.execute(
                    "SELECT event_id,recipient FROM task_inbox ORDER BY task_id"
                )]
            assert actual == seen + expected
            seen = actual
        if limit == 1000:
            assert len(seen) == 1060


def test_delivery_retry_rejects_other_inbox_after_committed_enqueue(tmp_path):
    path = tmp_path / "first.db"
    other = tmp_path / "second.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "bind before delivery")
        store._conn.execute("CREATE TRIGGER interrupt_ack BEFORE UPDATE OF state ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'ack interrupted'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="ack interrupted"):
            route_pending(store._conn, path, workspace=tmp_path)
        with closing(sqlite3.connect(path)) as reader:
            original = reader.execute("SELECT task_id,event_id FROM task_inbox").fetchall()
            assert original == [(1, event.event_id)]
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        store._conn.execute("DROP TRIGGER interrupt_ack")
        store._conn.commit()
        assert route_pending(store._conn, other, workspace=tmp_path) == 0
        assert [tuple(row) for row in store._conn.execute(
            "SELECT actor,operation,reason FROM inbox_outbox_audit"
        )] == [("router", "destination_conflict", "delivery is bound to a different inbox")]
        assert store._conn.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()[0] == str(path)
        if other.exists():
            with closing(sqlite3.connect(other)) as reader:
                assert reader.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path) as inbox:
            assert [tuple(row) for row in inbox._conn.execute("SELECT task_id,event_id FROM task_inbox")] == original
            assert inbox.claim("codex", "worker").event_id == event.event_id


def test_destination_binding_commit_precedes_enqueue_and_uses_durable_sync(tmp_path):
    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "binding durability")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == 0
        store._conn.execute("PRAGMA synchronous=NORMAL")
        source = store._conn
        execute = source.execute
        class InterruptedCommit:
            def execute(self, sql, *args):
                if sql == "COMMIT":
                    binding = execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone()
                    if binding is not None:
                        assert binding[0] == str(path)
                        with closing(sqlite3.connect(path)) as reader:
                            assert reader.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
                        raise OSError("binding commit interrupted")
                return execute(sql, *args)
        source.execute = InterruptedCommit().execute
        with pytest.raises(OSError, match="binding commit interrupted"):
            route_pending(source, path, workspace=tmp_path)
        source.execute = execute
        assert not store._conn.in_transaction
        assert store._conn.execute("PRAGMA synchronous").fetchone()[0] == 3
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == 0
        with TaskInbox(path) as inbox:
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
        assert route_pending(store._conn, path, workspace=tmp_path) == 1


@pytest.mark.parametrize("operation", ["route", "adopt"])
def test_delivery_rejects_shadow_before_source_decision(tmp_path, operation):
    from agentbus.task_shadow import initialize_shadow

    shadow = tmp_path / "shadow.db"
    operational = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "must remain claimable")
        initialize_shadow(shadow, workspace=tmp_path)
        if operation == "adopt":
            with TaskInbox(operational) as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": True})
            with pytest.raises(InboxConflict):
                route_pending(store._conn, operational, workspace=tmp_path)
            with TaskInbox(shadow) as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": True})
        before = store._conn.execute("SELECT state,envelope_json,envelope_digest FROM inbox_outbox").fetchone()
        with pytest.raises(ValueError, match="shadow inbox"):
            if operation == "route":
                route_pending(store._conn, shadow, workspace=tmp_path)
            else:
                adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=shadow,
                                  actor="op", reason="accept", workspace=tmp_path)
        assert tuple(store._conn.execute("SELECT state,envelope_json,envelope_digest FROM inbox_outbox").fetchone()) == tuple(before)
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        with TaskInbox(shadow) as inbox:
            rows = inbox._conn.execute("SELECT envelope_json FROM task_inbox").fetchall()
            assert [json.loads(row[0]) for row in rows] == ([] if operation == "route" else [{"wrong": True}])
        if operation == "route":
            assert route_pending(store._conn, operational, workspace=tmp_path) == 1
        else:
            assert adopt_quarantined(store._conn, event.event_id, "codex", inbox_path=operational,
                                     actor="op", reason="accept", workspace=tmp_path)


def test_router_holds_restore_lock_across_raw_source_snapshot_and_ack(tmp_path, monkeypatch):
    from agentbus import task_outbox
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "raw caller still excludes restore")
    initialized = []
    original = TaskInbox.__init__

    def assert_restore_locked():
        fd = None
        try:
            with pytest.raises(OSError):
                fd = acquire_exclusive_restore_lock(tmp_path)
        finally:
            if fd is not None:
                release_restore_lock(fd)

    def open_inbox(self, *args, **kwargs):
        assert_restore_locked()
        initialized.append(True)
        original(self, *args, **kwargs)

    monkeypatch.setattr(task_outbox.TaskInbox, "__init__", open_inbox)
    with closing(open_source_connection(tmp_path)) as raw:
        observed = []
        execute = raw.execute
        class CheckLock:
            def execute(self, sql, *args):
                if sql in ("BEGIN", "BEGIN IMMEDIATE") or sql.startswith("UPDATE inbox_outbox SET state='DELIVERED'"):
                    assert_restore_locked()
                    observed.append(sql)
                return execute(sql, *args)

        raw.execute = CheckLock().execute
        assert route_pending(raw, tmp_path / "inbox.db", workspace=tmp_path) == 1
        assert observed[0].startswith("BEGIN")
        assert observed[-1].startswith("UPDATE inbox_outbox SET state='DELIVERED'")
        assert raw.execute("SELECT state FROM inbox_outbox").fetchone() == ("DELIVERED",)
    assert initialized == [True]
    release_restore_lock(acquire_exclusive_restore_lock(tmp_path))


@pytest.mark.parametrize("journal", ["WAL", "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"])
def test_source_capture_is_durable_on_install_and_reopen(tmp_path, monkeypatch, journal):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", journal)
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        assert store._conn.execute("PRAGMA synchronous").fetchone()[0] == 3
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0] == ("delete" if journal in {"MEMORY", "OFF"} else journal.lower())
        first = publish(store, "durable before ack")
        assert not store._conn.in_transaction
        with sqlite3.connect(store.db_path) as reader:
            assert reader.execute("SELECT state FROM inbox_outbox WHERE event_id=?",
                                  (first.event_id,)).fetchone() == ("PENDING",)
    with closing(EventStore(tmp_path, auto_prune=False)) as reopened:
        assert reopened._conn.execute("PRAGMA synchronous").fetchone()[0] == 3
        assert reopened._conn.execute("PRAGMA journal_mode").fetchone()[0] == ("delete" if journal in {"MEMORY", "OFF"} else journal.lower())
        second = publish(reopened, "durable after reopen")
        with sqlite3.connect(reopened.db_path) as reader:
            assert reader.execute("SELECT count(*) FROM inbox_outbox WHERE event_id IN (?,?)",
                                  (first.event_id, second.event_id)).fetchone()[0] == 2


def test_router_does_not_ack_when_inbox_commit_errors(tmp_path, monkeypatch):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "commit must precede ack")
        initialize = TaskInbox.__init__
        class BrokenCommit:
            def __init__(self, connection):
                self.connection = connection
            def __getattr__(self, name):
                return getattr(self.connection, name)
            def commit(self):
                raise OSError("commit interrupted")
        def broken_inbox(self, *args, **kwargs):
            initialize(self, *args, **kwargs)
            self._conn = BrokenCommit(self._conn)
        monkeypatch.setattr(TaskInbox, "__init__", broken_inbox)
        with pytest.raises(OSError, match="commit interrupted"):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?",
                                   (event.event_id,)).fetchone()[0] == "PENDING"
        with sqlite3.connect(tmp_path / "inbox.db") as reader:
            assert reader.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
        monkeypatch.setattr(TaskInbox, "__init__", initialize)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 1


def test_event_commit_and_approval_capture(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        published = publish(store, "ordinary")
        pending = publish(store, "needs approval", status=STATUS_PENDING)
        publish(store, "RUNNER_ACK operational noise")
        prefix = publish(store, "RUNNERXACK is a normal task")
        rows = store._conn.execute(
            "SELECT event_id FROM inbox_outbox ORDER BY event_id"
        ).fetchall()
        assert [row[0] for row in rows] == [published.event_id, prefix.event_id]
        store.approve_event(pending.event_id, reviewer_id="human")
        rows = store._conn.execute(
            "SELECT event_id FROM inbox_outbox ORDER BY event_id"
        ).fetchall()
        assert [row[0] for row in rows] == [
            published.event_id,
            pending.event_id,
            prefix.event_id,
        ]
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 3
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 0
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1)
            assert claim is not None and claim.event_id == published.event_id
            assert json.loads(claim.envelope_json)["payload"]["summary"] == "ordinary"
    finally:
        store.close()


@pytest.mark.parametrize("summary,eligible", [
    ("\t", False), ("\r\n\t ", False), ("\tRUNNER_ACK operational noise", False),
    ("\n\tCHAIN_BREAK", False), ("\tordinary handoff", True),
])
def test_capture_normalizes_ascii_whitespace_for_eligibility(tmp_path, summary, eligible):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        # Isolate trigger eligibility from application-level payload validation.
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) "
            "VALUES('okf/handoff','agy','2026-11-20','1.0',?,'PUBLISHED','verified')",
            (json.dumps({"from": "agy", "to": "codex", "summary": summary}),),
        )
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == int(eligible)


@pytest.mark.parametrize("metadata", ["backpressure", "router_cursor"])
@pytest.mark.parametrize("failure", ["busy_commit", "aborted_insert"])
def test_router_metadata_errors_rollback_only_uncommitted_metadata(tmp_path, monkeypatch, metadata, failure):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store, \
            closing(sqlite3.connect(store.db_path)) as reader:
        install_capture(store._conn, [("codex", "agy")])
        first = publish(store, "committed delivery")
        second = publish(store, "capacity blocked") if metadata == "backpressure" else None
        # Pre-create the cursor so its old committed value must survive rollback.
        store._conn.execute("CREATE TABLE inbox_outbox_router_cursor "
                            "(singleton INTEGER PRIMARY KEY, recipient TEXT NOT NULL)")
        store._conn.execute("INSERT INTO inbox_outbox_router_cursor VALUES(1,'before')")
        store._conn.commit()
        store._conn.execute("PRAGMA busy_timeout=0")
        table = "inbox_outbox_" + metadata
        if failure == "aborted_insert":
            store._conn.execute(
                f"CREATE TRIGGER interrupt_metadata BEFORE INSERT ON {table} "
                "BEGIN SELECT RAISE(ABORT,'metadata interrupted'); END"
            )
            store._conn.commit()

        execute = store._conn.execute
        class LockMetadata:
            armed = True

            def execute(self, sql, *args):
                cursor = execute(sql, *args)
                if self.armed and failure == "busy_commit" and sql.startswith("INSERT") and table in sql:
                    self.armed = False
                    reader.execute("BEGIN")
                    reader.execute("SELECT count(*) FROM events").fetchone()
                return cursor

        connection = store._conn
        connection.execute = LockMetadata().execute
        error = sqlite3.OperationalError if failure == "busy_commit" else sqlite3.IntegrityError
        with pytest.raises(error, match="locked|metadata interrupted"):
            route_pending(connection, workspace=tmp_path, inbox_path=inbox_path, high_water_mark=1)
        try:
            assert not connection.in_transaction
            assert reader.execute("SELECT state FROM inbox_outbox WHERE event_id=?",
                                  (first.event_id,)).fetchone() == ("DELIVERED",)
            assert reader.execute("SELECT recipient FROM inbox_outbox_router_cursor").fetchone() == ("before",)
            assert reader.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0
            with sqlite3.connect(inbox_path) as inbox:
                assert inbox.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1
        finally:
            reader.rollback()
        if failure == "aborted_insert":
            store._conn.execute("DROP TRIGGER interrupt_metadata")
        if second is None:
            # An empty retry is usable and does not invent a new cursor value.
            assert route_pending(connection, workspace=tmp_path, inbox_path=inbox_path) == 0
            second = publish(store, "next routing page")
        assert route_pending(connection, workspace=tmp_path, inbox_path=inbox_path,
                             high_water_mark=2) == 1
        assert not connection.in_transaction
        assert connection.execute("SELECT recipient FROM inbox_outbox_router_cursor").fetchone()[0] == "codex"
        with sqlite3.connect(inbox_path) as inbox:
            assert inbox.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 2


def test_atomic_source_rollback_and_retention_guard(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute("BEGIN IMMEDIATE")
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) "
            "VALUES(?,?,?,?,?,?,?)",
            (
                "okf/handoff",
                "agy",
                "2020-01-01T00:00:00Z",
                "1.0",
                json.dumps({"from": "agy", "to": "codex", "summary": "transient"}),
                "PUBLISHED",
                "verified",
            ),
        )
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 1
        )
        store._conn.rollback()
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        )
        event = publish(store, "keep until routed")
        with pytest.raises(sqlite3.IntegrityError, match="inbox_outbox_pending"):
            store._conn.execute(
                "DELETE FROM events WHERE event_id=?", (event.event_id,)
            )
        store._conn.rollback()
        assert store.get_event(event.event_id) is not None
    finally:
        store.close()


def test_router_detects_conflict_without_source_ack(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "original")
        later = publish(store, "unrelated later event")
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        states = store._conn.execute(
            "SELECT event_id,state FROM inbox_outbox ORDER BY event_id"
        ).fetchall()
        assert [(r[0], r[1]) for r in states] == [
            (event.event_id, "QUARANTINED_DETACHED"),
            (later.event_id, "DELIVERED"),
        ]
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 0
        assert (
            store._conn.execute(
                "SELECT envelope_json FROM inbox_outbox_quarantine WHERE event_id=?",
                (event.event_id,),
            ).fetchone()
            is not None
        )
        assert redrive_quarantined(
            store._conn, event.event_id, "codex", actor="operator", reason="retry"
        )
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        audit = store._conn.execute(
            "SELECT operation,actor FROM inbox_outbox_audit ORDER BY audit_id"
        ).fetchall()
        assert [tuple(row) for row in audit] == [
            ("quarantine", "router"),
            ("redrive", "operator"),
            ("quarantine", "router"),
        ]
    finally:
        store.close()


def test_router_recovers_after_inbox_commit_before_source_ack(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "recover after simulated crash")
        row = store._conn.execute(
            "SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()
        # Model a process death after the inbox commit but before source ack.
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", json.loads(row[0]))
        assert (
            store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0]
            == "PENDING"
        )
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 1
        with sqlite3.connect(tmp_path / "inbox.db") as connection:
            assert connection.execute("SELECT task_id FROM task_inbox").fetchall() == [
                (task_id,)
            ]
        assert (
            store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0]
            == "DELIVERED"
        )
    finally:
        store.close()


def test_routes_are_immutable_and_pending_rejection_not_captured(
    tmp_path: Path,
) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        install_capture(store._conn, [("codex", "agy")])
        with pytest.raises(ValueError, match="immutable"):
            install_capture(store._conn, [("other", "agy")])
        pending = publish(store, "reject this", status=STATUS_PENDING)
        store.reject_event(pending.event_id, reviewer_id="human", reason="declined")
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        )
    finally:
        store.close()


def test_explicit_route_replacement_preserves_pending_rows(tmp_path: Path) -> None:
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        old = publish(store, "old")
        before = tuple(store._conn.execute(
            "SELECT event_id,recipient,envelope_json,state FROM inbox_outbox"
        ).fetchone())
        install_capture(store._conn, [("factory", "agy")], replace_routes=True)
        retired = publish(store, "retired", recipient="codex")
        publish(store, "new", recipient="factory")
        rows = [tuple(row) for row in store._conn.execute(
            "SELECT event_id,recipient,envelope_json,state FROM inbox_outbox ORDER BY event_id"
        )]
        assert retired.event_id not in [row[0] for row in rows]
        assert rows[0] == before
        assert rows[0][0] == old.event_id
        assert rows[1][1] == "factory"
        assert list(map(tuple, store._conn.execute(
            "SELECT recipient,sender FROM inbox_capture_routes"
        ))) == [("factory", "agy")]


@pytest.mark.parametrize("limits", [{"max_pending": 1}, {"max_pending_bytes": 1}])
def test_capture_admission_rolls_back_source_event(tmp_path: Path, limits: dict) -> None:
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")], **limits)
        if "max_pending" in limits:
            publish(store, "first")
        before = store._conn.execute("SELECT count(*) FROM events").fetchone()[0]
        with pytest.raises(sqlite3.IntegrityError, match="inbox outbox"):
            publish(store, "rejected")
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == before


def test_capture_byte_limit_counts_utf8_bytes(tmp_path: Path) -> None:
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        def insert():
            store._conn.execute(
                "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) "
                "VALUES(?,?,?,?,?,?,?)",
                ("okf/handoff", "agy", "2020-01-01T00:00:00Z", "1.0",
                 json.dumps({"from": "agy", "to": "codex", "summary": "漢" * 100}, ensure_ascii=False),
                 "PUBLISHED", "verified"),
            )
        insert()
        envelope = store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0]
        chars, size = len(envelope), len(envelope.encode("utf-8"))
        assert size > chars + 1
        store._conn.execute("DELETE FROM inbox_outbox")
        store._conn.execute("DELETE FROM events")
        store._conn.execute("UPDATE inbox_capture_limits SET max_pending_bytes=?", ((chars + size) // 2,))
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="inbox outbox"):
            insert()
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


@pytest.mark.parametrize("limit_kind", ["count", "bytes"])
def test_capture_admission_bounds_requeue_and_preserves_quarantine(tmp_path: Path, limit_kind: str) -> None:
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        first = publish(store, "first")
        store._conn.execute("UPDATE inbox_outbox SET state='QUARANTINE' WHERE event_id=?", (first.event_id,))
        store._conn.commit()
        first_bytes = store._conn.execute(
            "SELECT length(CAST(envelope_json AS BLOB)) FROM inbox_outbox WHERE event_id=?", (first.event_id,)
        ).fetchone()[0]
        if limit_kind == "count":
            store._conn.execute("UPDATE inbox_capture_limits SET max_pending=1")
        else:
            store._conn.execute("UPDATE inbox_capture_limits SET max_pending_bytes=?", (first_bytes + 100,))
        store._conn.commit()
        second = publish(store, "second")
        pending_bytes = store._conn.execute(
            "SELECT length(CAST(envelope_json AS BLOB)) FROM inbox_outbox WHERE event_id=? AND state='PENDING'", (second.event_id,)
        ).fetchone()[0]
        if limit_kind == "bytes":
            limit = store._conn.execute("SELECT max_pending_bytes FROM inbox_capture_limits").fetchone()[0]
            assert pending_bytes <= limit < first_bytes + pending_bytes
        with pytest.raises(sqlite3.IntegrityError, match="inbox outbox"):
            store._conn.execute("UPDATE inbox_outbox SET state='PENDING' WHERE event_id=?", (first.event_id,))
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (first.event_id,)).fetchone()[0] == "QUARANTINE"


def test_sender_payload_does_not_override_producer(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "other", "2026-01-01", "1.0",
             json.dumps({"from": "agy", "to": "codex", "summary": "spoofed sender"}), "PUBLISHED", "verified"),
        )
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        )
    finally:
        store.close()


@pytest.mark.skipif(__import__("os").name != "posix", reason="requires SIGKILL")
@pytest.mark.parametrize("commit_before_kill", [False, True])
def test_source_event_and_intent_survive_process_kill_atomically(
    tmp_path: Path, commit_before_kill: bool
) -> None:
    import select
    import subprocess
    import sys

    store = EventStore(tmp_path, auto_prune=False)
    db_path = store.db_path
    install_capture(store._conn, [("codex", "agy")])
    store.close()
    code = """import json, sqlite3, sys, time
c = sqlite3.connect(sys.argv[1], isolation_level=None)
c.execute("BEGIN IMMEDIATE")
c.execute("INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)", ("okf/handoff", "agy", "2026-11-04T00:00:00Z", "1.0", json.dumps({"from":"agy","to":"codex","summary":"kill test"}), "PUBLISHED", "verified"))
if sys.argv[2] == "yes": c.commit()
print("ready", flush=True)
time.sleep(60)
"""
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            code,
            str(db_path),
            "yes" if commit_before_kill else "no",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        assert select.select([process.stdout], [], [], 10)[0], (
            "child did not become ready"
        )
        assert process.stdout.readline().strip() == "ready"
    finally:
        process.kill()
        process.communicate(timeout=10)
    with sqlite3.connect(db_path) as connection:
        event_count = connection.execute("SELECT count(*) FROM events").fetchone()[0]
        outbox_count = connection.execute(
            "SELECT count(*) FROM inbox_outbox"
        ).fetchone()[0]
    assert event_count == outbox_count == int(commit_before_kill)


def test_prune_keeps_pinned_chain_suffix_until_routed(
    tmp_path: Path, monkeypatch
) -> None:
    from datetime import datetime

    import agentbus.store as store_module

    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2020, 1, 1, tzinfo=UTC)

    store = EventStore(tmp_path, auto_prune=False)
    try:
        monkeypatch.setattr(store_module, "datetime", OldDatetime)
        first = publish(store, "before capture")
        install_capture(store._conn, [("codex", "agy")])
        second = publish(store, "pending outbox")
        third = publish(store, "later event")
        monkeypatch.setattr(store_module, "datetime", datetime)
        assert store.prune_expired() == 1
        assert store.get_event(first.event_id) is None
        assert store.get_event(second.event_id) is not None
        assert store.get_event(third.event_id) is not None
        assert store.verify_chain(since_checkpoint=True)["ok"] is True
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 2
        digests = [row[0] for row in store._conn.execute(
            "SELECT envelope_digest FROM inbox_outbox ORDER BY event_id"
        )]
        assert store.prune_expired() == 2
        assert store.get_event(second.event_id) is None
        assert store.get_event(third.event_id) is None
        tombstones = store._conn.execute(
            "SELECT state,envelope_json,envelope_digest FROM inbox_outbox ORDER BY event_id"
        ).fetchall()
        assert len(tombstones) == 2
        assert all(
            row[0] == "DELIVERED" and row[1] is None and row[2] == digest
            and len(digest) == 64
            for row, digest in zip(tombstones, digests, strict=True)
        )
        assert store.verify_chain(since_checkpoint=True)["ok"] is True
    finally:
        store.close()


def test_router_preserves_separately_stored_artifacts(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        artifact = {
            "type": "file_content",
            "name": "note.txt",
            "content": "retained content",
        }
        event, _ = store.publish(
            topic="okf/handoff",
            producer_id="agy",
            schema_version="1.0",
            payload={
                "from": "agy",
                "to": "codex",
                "summary": "attached",
                "artifacts": [artifact],
            },
            skip_rbac=True,
            skip_intercept=True,
        )
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 1
        state, body, digest = store._conn.execute(
            "SELECT state,envelope_json,envelope_digest FROM inbox_outbox WHERE event_id=?",
            (event.event_id,),
        ).fetchone()
        assert state == "DELIVERED" and body is not None and len(digest) == 64
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1)
            assert claim is not None and claim.event_id == event.event_id
            assert json.loads(claim.envelope_json)["payload"]["artifacts"] == [artifact]
    finally:
        store.close()


def test_prune_preserves_expired_quarantine_payloads(tmp_path: Path, monkeypatch) -> None:
    from datetime import UTC, datetime

    import agentbus.store as store_module

    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2020, 1, 1, tzinfo=UTC)

    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        monkeypatch.setattr(store_module, "datetime", OldDatetime)
        event = publish(store, "conflict")
        later = publish(store, "later")
        monkeypatch.setattr(store_module, "datetime", datetime)
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            inbox.enqueue(event.event_id, "codex", {"different": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        assert store.prune_expired() == 2
        assert store.get_event(event.event_id) is None
        assert store.get_event(later.event_id) is None
        assert (
            store._conn.execute(
                "SELECT envelope_json FROM inbox_outbox_quarantine WHERE event_id=?",
                (event.event_id,),
            ).fetchone()
            is not None
        )
        assert store._conn.execute(
            "SELECT 1 FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone() is not None
        assert redrive_quarantined(
            store._conn, event.event_id, "codex", actor="operator", reason="expired"
        )
        retained = store._conn.execute(
            "SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0]
        # Resolve the conflict at the bound destination before redriving.
        fresh = tmp_path / "inbox.db"
        with TaskInbox(fresh) as inbox:
            inbox._conn.execute("UPDATE task_inbox SET envelope_json=? WHERE event_id=?",
                                (retained, event.event_id))
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=fresh) == 1
        with TaskInbox(fresh) as inbox:
            delivered = inbox._conn.execute(
                "SELECT envelope_json FROM task_inbox WHERE event_id=? AND recipient='codex'", (event.event_id,)
            ).fetchone()
            assert json.loads(delivered[0]) == json.loads(retained)
    finally:
        store.close()


def test_prune_integrity_error_does_not_report_a_committed_publish_as_failed(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:

        def broken_prune():
            raise sqlite3.IntegrityError("simulated guard race")

        monkeypatch.setattr(store, "prune_expired", broken_prune)
        with caplog.at_level("WARNING", logger="agentbus.store"):
            event = publish(store, "committed once")
        assert "retention deferred" in caplog.text
        assert store.get_event(event.event_id) is not None
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
    finally:
        store.close()


def test_prune_rejects_unknown_capture_version_without_deleting(tmp_path: Path) -> None:
    store = EventStore(tmp_path, retention_days=1, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload) "
            "VALUES('x','p','2000-01-01T00:00:00Z','1.0','{}')"
        )
        store._conn.execute("UPDATE inbox_capture_meta SET version=99")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="unsupported inbox capture"):
            store.prune_expired()
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
    finally:
        store.close()


def test_capture_requires_verified_insert_and_approval(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        ordinary = publish(store, "unverified")
        pending = publish(store, "unverified pending", status=STATUS_PENDING)
        store.approve_event(pending.event_id, reviewer_id="human")
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        )
        # Exercise both triggers with explicit verification status in the fixture.
        for status in ("PUBLISHED", "PENDING_APPROVAL"):
            cursor = store._conn.execute(
                "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    "okf/handoff",
                    "agy",
                    "2020-01-01T00:00:00Z",
                    "1.0",
                    json.dumps({"from": "agy", "to": "codex", "summary": "verified"}),
                    status,
                    "verified",
                ),
            )
            if status == "PENDING_APPROVAL":
                store._conn.execute(
                    "UPDATE events SET status='PUBLISHED' WHERE event_id=?",
                    (cursor.lastrowid,),
                )
        assert (
            store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 2
        )
        assert ordinary.event_id != pending.event_id
    finally:
        store.close()


def test_detached_artifacts_survive_redrive_within_retention(
    tmp_path: Path, monkeypatch
) -> None:
    from datetime import datetime
    import agentbus.store as store_module

    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2020, 1, 1, tzinfo=UTC)

    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        monkeypatch.setattr(store_module, "datetime", OldDatetime)
        artifact = {"type": "file_content", "name": "evidence", "content": "body"}
        event, _ = store.publish(
            topic="okf/handoff",
            producer_id="agy",
            schema_version="1.0",
            payload={
                "from": "agy",
                "to": "codex",
                "summary": "conflict",
                "artifacts": [artifact],
            },
            skip_rbac=True,
            skip_intercept=True,
        )
        monkeypatch.setattr(store_module, "datetime", datetime)
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            inbox.enqueue(event.event_id, "codex", {"different": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        assert store.prune_expired() == 1
        assert store._conn.execute("SELECT count(*) FROM artifacts").fetchone()[0] == 0
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
        assert redrive_quarantined(
            store._conn, event.event_id, "codex", actor="operator", reason="new inbox"
        )
        path = tmp_path / "inbox.db"
        with TaskInbox(path) as inbox:
            inbox._conn.execute("DELETE FROM task_audit WHERE task_id IN (SELECT task_id FROM task_inbox)")
            inbox._conn.execute("DELETE FROM task_inbox")
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 1
        with TaskInbox(path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=0)
            assert claim is not None
            assert json.loads(claim.envelope_json)["payload"]["artifacts"] == [artifact]
        store._conn.execute(
            "UPDATE inbox_outbox SET state='PENDING',envelope_digest=NULL WHERE event_id=?",
            (event.event_id,),
        )
        store._conn.commit()
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 1
        with TaskInbox(path) as inbox:
            details = inbox.task_details(claim.task_id)
            assert details["envelope"]["payload"]["artifacts"] == [artifact]
            assert details["status"] == "CLAIMED"
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1
            assert inbox.claim("codex", "worker", now_ms=0) is None
    finally:
        store.close()


def test_version_one_quarantine_blocks_unsafe_migration(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        store._conn.executescript("""
            CREATE TABLE inbox_capture_meta(singleton INTEGER PRIMARY KEY, version INTEGER NOT NULL);
            INSERT INTO inbox_capture_meta VALUES(1,1);
            CREATE TABLE inbox_outbox(event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
                envelope_json TEXT, envelope_digest TEXT, state TEXT NOT NULL,
                PRIMARY KEY(event_id,recipient));
            INSERT INTO inbox_outbox VALUES(1,'codex','{}',NULL,'QUARANTINE');
        """)
        with pytest.raises(ValueError, match="explicit archival"):
            install_capture(store._conn, [("codex", "agy")])
        assert (
            store._conn.execute("SELECT version FROM inbox_capture_meta").fetchone()[0]
            == 1
        )
        assert (
            store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0]
            == "QUARANTINE"
        )
    finally:
        store.close()


def test_malformed_identity_envelope_does_not_abort_capture(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) VALUES(?,?,?,?,?,?,?,?)",
            (
                "okf/handoff",
                "agy",
                "2020-01-01T00:00:00Z",
                "1.0",
                json.dumps({"from": "agy", "to": "codex", "summary": "test"}),
                "PUBLISHED",
                "verified",
                "{",
            ),
        )
        envelope = json.loads(
            store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0]
        )
        assert envelope["identity_envelope"] is None
    finally:
        store.close()


@pytest.mark.parametrize("target, resume, expected", [
    ("codex, factory", None, []),
    ("codex,codex", None, []),
    ("codex,", None, []),
    ("*", None, []),
    (" * ", {"event_id": 1}, []),
    ("all", None, []),
    ("swarm", None, []),
    (" codex ", None, []),
    ("unconfigured", None, []),
    ("codex", None, [("codex", "DIRECT")]),
    ("factory", None, [("factory", "DIRECT")]),
    ("codex", {"event_id": 1}, [("codex", "RESUME")]),
    ("cod ex", None, []),
])
@pytest.mark.parametrize("approved", [False, True])
def test_recipient_normalization(tmp_path: Path, target, resume, expected, approved) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        payload = {"from": "agy", "to": target, "summary": "work"}
        if resume is not None:
            payload["resume"] = resume
        cursor = store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2020-01-01T00:00:00Z", "1.0", json.dumps(payload),
             "PENDING_APPROVAL" if approved else "PUBLISHED", "verified"),
        )
        if approved:
            assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
            store._conn.execute("UPDATE events SET status='PUBLISHED' WHERE event_id=?", (cursor.lastrowid,))
        assert [tuple(row) for row in store._conn.execute(
            "SELECT recipient,routing_type FROM event_recipients ORDER BY recipient"
        )] == expected
        assert [row[0] for row in store._conn.execute(
            "SELECT recipient FROM inbox_outbox ORDER BY recipient"
        )] == [row[0] for row in expected]
    finally:
        store.close()


@pytest.mark.parametrize("target", ["*", "codex, factory"])
def test_existing_broadcast_recipients_cannot_bypass_direct_capture(tmp_path, target):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        cursor = store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) "
            "VALUES(?,?,?,?,?,'PENDING_APPROVAL','verified')",
            ("okf/handoff", "agy", "2020-01-01T00:00:00Z", "1.0",
             json.dumps({"from": "agy", "to": target, "summary": "not a direct task"})),
        )
        event_id = cursor.lastrowid
        store._conn.executemany("INSERT INTO event_recipients VALUES(?,?,'BROADCAST')",
                                [(event_id, "codex"), (event_id, "factory")])
        store._conn.execute("UPDATE events SET status='PUBLISHED' WHERE event_id=?", (event_id,))
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


def test_malformed_payload_does_not_abort_normalization(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2020-01-01T00:00:00Z", "1.0", "{", "PUBLISHED", "verified"),
        )
        assert store._conn.execute("SELECT count(*) FROM event_recipients").fetchone()[0] == 0
    finally:
        store.close()


def test_discard_quarantine_is_audited_and_cannot_be_redriven(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "conflict to discard")
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        assert discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="rejected")
        assert not discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="again")
        assert not redrive_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="retry")
        assert store._conn.execute("SELECT resolution FROM inbox_outbox_quarantine").fetchone()[0] == "DISCARDED"
        assert [tuple(row) for row in store._conn.execute("SELECT operation,actor FROM inbox_outbox_audit ORDER BY audit_id")] == [("quarantine", "router"), ("discard", "operator")]
    finally:
        store.close()


def test_backpressure_pauses_without_blocking_source_and_resumes(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        first = publish(store, "first")
        second = publish(store, "second")
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", high_water_mark=1) == 1
        assert store._conn.execute("SELECT state FROM inbox_outbox_backpressure WHERE event_id=?", (second.event_id,)).fetchone()[0] == "BACKPRESSURE_PAUSED"
        third = publish(store, "source remains writable")
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (third.event_id,))
        store._conn.commit()
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", high_water_mark=1) == 1
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1)
            assert claim is not None and claim.event_id == first.event_id
            assert inbox.complete(claim, now_ms=2)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", high_water_mark=1) == 1
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            expired = inbox.task_details(inbox._conn.execute(
                "SELECT task_id FROM task_inbox WHERE event_id=?", (third.event_id,)
            ).fetchone()[0])
            assert expired["status"] == "CANCELLED"
            assert expired["envelope"]["sla_status"] == "TIMEOUT_FAILED"
            claim = inbox.claim("codex", "worker", now_ms=3)
            assert claim is not None and claim.event_id == second.event_id
            assert inbox.complete(claim, now_ms=4)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", high_water_mark=1) == 0
        with TaskInbox(tmp_path / "inbox.db") as inbox:
            assert inbox.claim("codex", "worker", now_ms=5) is None
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 0
    finally:
        store.close()


@pytest.mark.parametrize("topic", ["sys/health", "okf/approval"])
def test_backpressure_exemption_for_control_envelopes(tmp_path: Path, topic: str) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "ordinary")
        blocked = publish(store, "blocked")
        control = publish(store, "control fixture")
        later = publish(store, "later data")
        # The experimental capture currently accepts handoffs only; model an
        # already-captured control envelope to exercise the router in isolation.
        row = store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (control.event_id,)).fetchone()
        envelope = json.loads(row[0])
        envelope["topic"] = topic
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=? WHERE event_id=?", (json.dumps(envelope), control.event_id))
        store._conn.commit()
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", high_water_mark=1) == 2
        states = dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox"))
        assert states[blocked.event_id] == states[later.event_id] == "PENDING"
        assert states[control.event_id] == "DELIVERED"
    finally:
        store.close()


def test_control_frame_reaches_inbox_with_single_row_pages(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "first")
        blocked = publish(store, "blocked")
        control = publish(store, "timeout")
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (control.event_id,))
        store._conn.commit()
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1, limit=1) == 1
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1, limit=1) == 0
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1, limit=1) == 1
        states = dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox"))
        assert states[blocked.event_id] == "PENDING"
        assert states[control.event_id] == "DELIVERED"
    finally:
        store.close()


def test_adopt_quarantined_replaces_unclaimed_content_and_audits(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "adopt this")
        with TaskInbox(path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        if os.name != "nt":
            alias = tmp_path / "inbox-link.db"
            alias.symlink_to(path)
            with pytest.raises(ValueError, match="regular file"):
                adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                  inbox_path=alias, actor="operator", reason="accept source")
        assert adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path, inbox_path=path, actor="operator", reason="accept source")
        with TaskInbox(path) as inbox:
            task = inbox.task_details(task_id)
            assert task["envelope"]["payload"]["summary"] == "adopt this"
            assert task["fence"] == 1
        assert store._conn.execute("SELECT state FROM inbox_outbox_adoption").fetchone()[0] == "ADOPTED"
        assert store._conn.execute("SELECT operation FROM inbox_outbox_audit ORDER BY audit_id DESC").fetchone()[0] == "adopt"
        assert not discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="late")
    finally:
        store.close()


@pytest.mark.parametrize("raw_source", [False, True])
def test_adoption_recovers_after_inbox_commit(tmp_path: Path, raw_source) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "inbox.db"
    source = store._conn
    if raw_source:
        source = sqlite3.connect(store.db_path)
        source.execute("PRAGMA synchronous=NORMAL")
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "recover adoption")
        with TaskInbox(path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        store._conn.execute("CREATE TRIGGER inject_adoption_failure BEFORE UPDATE OF state ON inbox_outbox WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'injected'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="injected"):
            adopt_quarantined(source, event.event_id, "codex", workspace=tmp_path, inbox_path=path, actor="operator", reason="recover")
        with TaskInbox(path) as inbox:
            task = inbox.task_details(task_id)
            assert task["envelope"]["payload"]["summary"] == "recover adoption"
            assert task["fence"] == 1
            receipt = tuple(inbox._conn.execute("SELECT * FROM task_adoption_receipts").fetchone())
            # Finishing work must not prevent finalization through the receipt.
            claim = inbox.claim("codex", "worker")
            assert inbox.complete(claim)
            completed = inbox.task_details(task_id)
        assert not discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="discard")
        store._conn.execute("DROP TRIGGER inject_adoption_failure")
        store._conn.commit()
        assert adopt_quarantined(source, event.event_id, "codex", workspace=tmp_path, inbox_path=path, actor="operator", reason="recover")
        with TaskInbox(path) as inbox:
            assert inbox.task_details(task_id) == completed
            assert inbox.task_details(task_id)["status"] == "DONE"
            assert [tuple(row) for row in inbox._conn.execute("SELECT * FROM task_adoption_receipts")] == [receipt]
    finally:
        if raw_source:
            source.close()
        store.close()


@pytest.mark.parametrize("journal", ["WAL", "MEMORY", "OFF"])
def test_raw_adoption_source_is_durable_before_reservation(tmp_path, monkeypatch, journal):
    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "durable adoption")
        with TaskInbox(path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, path, workspace=tmp_path)
        source_path = store.db_path
    with closing(sqlite3.connect(source_path)) as source:
        assert source.execute(f"PRAGMA journal_mode={journal}").fetchone()[0].upper() == journal
        source.execute("PRAGMA synchronous=NORMAL")
        writes = []
        original_write = TaskInbox._write
        from agentbus import task_outbox
        original_adopt = task_outbox._adopt_open_inbox

        def inspect_before_reservation(connection, *args, **kwargs):
            assert not connection.in_transaction
            assert connection.execute("PRAGMA synchronous").fetchone()[0] == 3
            return original_adopt(connection, *args, **kwargs)

        monkeypatch.setattr(task_outbox, "_adopt_open_inbox", inspect_before_reservation)

        def inspect_reservation(inbox, operation):
            # A fresh reader must see the token before the receipt can commit.
            with closing(sqlite3.connect(source_path)) as reader:
                reservation = reader.execute("SELECT token,state FROM inbox_outbox_adoption").fetchone()
            writes.append(reservation)
            assert reservation is not None and reservation[1] == "ADOPTING"
            assert source.execute("PRAGMA synchronous").fetchone()[0] == 3
            return original_write(inbox, operation)

        monkeypatch.setattr(TaskInbox, "_write", inspect_reservation)
        if journal != "WAL":
            with pytest.raises(ValueError, match="durable source journaling"):
                adopt_quarantined(source, event.event_id, "codex", workspace=tmp_path,
                                  inbox_path=path, actor="operator", reason="checked")
            assert not writes
            assert source.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        else:
            assert adopt_quarantined(source, event.event_id, "codex", workspace=tmp_path,
                                     inbox_path=path, actor="operator", reason="checked")
            assert len(writes) == 1


@pytest.mark.parametrize("invalid", ["missing", "corrupt", "wrong_schema"])
def test_invalid_adoption_destination_does_not_reserve_decision(tmp_path, invalid):
    path = tmp_path / "inbox.db"
    bad = tmp_path / "invalid.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "corrected destination")
        with TaskInbox(path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        if invalid != "missing":
            bad.touch(mode=0o600)
            if invalid == "corrupt":
                bad.write_bytes(b"not a database")
            else:
                with closing(sqlite3.connect(bad)) as connection:
                    connection.execute("CREATE TABLE unrelated(value)")
                    connection.commit()
        with pytest.raises((OSError, ValueError, sqlite3.DatabaseError)):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=bad, actor="operator", reason="wrong path")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0
        assert adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                 inbox_path=path, actor="operator", reason="correct path")


@pytest.mark.parametrize("operation", ["route", "adopt"])
def test_outbox_rejects_source_from_another_workspace_before_changes(tmp_path, operation):
    foreign = tmp_path / "foreign"
    destination = foreign / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "workspace bound")
        if operation == "adopt":
            with TaskInbox(tmp_path / "inbox.db") as inbox:
                inbox.enqueue(event.event_id, "codex", {"wrong": True})
            with pytest.raises(InboxConflict):
                route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
        before = store._conn.total_changes
        with pytest.raises(ValueError, match="source connection.*workspace"):
            if operation == "route":
                route_pending(store._conn, workspace=foreign, inbox_path=destination)
            else:
                adopt_quarantined(store._conn, event.event_id, "codex", workspace=foreign,
                                  inbox_path=destination, actor="operator", reason="mismatch")
        assert store._conn.total_changes == before
        assert not store._conn.in_transaction
        assert not foreign.exists()


@pytest.mark.parametrize("damage", ["content", "missing", "extra", "duplicate", "name", "type", "blob", "empty_set"])
def test_router_quarantines_artifact_set_mismatches_without_delivery(tmp_path, damage):
    artifact = {"type": "file_content", "name": "café.txt", "content": "original é"}
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "check artifacts",
                     "artifacts": [] if damage == "empty_set" else [artifact]},
            skip_rbac=True, skip_intercept=True,
        )
        if damage in ("content", "name", "type", "blob"):
            column, value = {
                "content": ("content_blob", "tampered"),
                "name": ("name", "renamed.txt"),
                "type": ("type", "git_diff"),
                "blob": ("content_blob", b"\xff"),
            }[damage]
            store._conn.execute(f"UPDATE artifacts SET {column}=? WHERE event_id=?", (value, event.event_id))
        elif damage == "missing":
            store._conn.execute("DELETE FROM artifacts WHERE event_id=?", (event.event_id,))
        else:
            store._conn.execute(
                "INSERT INTO artifacts(event_id,type,name,content_blob) VALUES(?,?,?,?)",
                (event.event_id, "file_content", artifact["name"] if damage == "duplicate" else "extra.txt", artifact["content"]),
            )
        store._conn.commit()
        # Unrelated valid work must still make progress.
        healthy = publish(store, "healthy next task")
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 1
        assert dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox")) == {
            event.event_id: "QUARANTINED_DETACHED", healthy.event_id: "DELIVERED",
        }
        audit = store._conn.execute("SELECT actor,operation,reason FROM inbox_outbox_audit").fetchall()
        assert [tuple(row) for row in audit] == [("router", "quarantine", "artifact_digest_mismatch")]
        with TaskInbox(path) as inbox:
            assert [row[0] for row in inbox._conn.execute("SELECT event_id FROM task_inbox")] == [healthy.event_id]
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit").fetchone()[0] == 1


@pytest.mark.parametrize("boundary", ["before_receipt", "after_receipt"])
def test_adoption_retains_reservation_on_uncertain_write_and_retries_safely(tmp_path, monkeypatch, boundary):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "receipt recovery")
        with TaskInbox(path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        write = TaskInbox._write

        def interrupted(inbox, operation):
            if operation.__name__ != "replace":
                return write(inbox, operation)
            if boundary == "after_receipt":
                write(inbox, operation)
            raise OSError("uncertain inbox write")

        with monkeypatch.context() as patch:
            patch.setattr(TaskInbox, "_write", interrupted)
            with pytest.raises(OSError, match="uncertain inbox write"):
                adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                  inbox_path=path, actor="operator", reason="recover")
        reservation = tuple(store._conn.execute("SELECT token,state FROM inbox_outbox_adoption").fetchone())
        assert reservation[1] == "ADOPTING"
        with TaskInbox(path) as inbox:
            task = inbox.task_details(task_id)
            assert task["fence"] == int(boundary == "after_receipt")
            if boundary == "after_receipt":
                assert task["envelope"]["payload"]["summary"] == "receipt recovery"
                assert inbox._conn.execute("SELECT token FROM task_adoption_receipts").fetchone()[0] == reservation[0]
                # Receipt replay must also work after the adopted task is claimed.
                claim = inbox.claim("codex", "worker", now_ms=1)
                fence = claim.fence
            else:
                assert task["envelope"] == {"wrong": True}
        assert not redrive_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="retry")
        assert not discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="discard")
        with pytest.raises(ValueError, match="different decision"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                              inbox_path=path, actor="other", reason="recover")
        assert adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                 inbox_path=path, actor="operator", reason="recover")
        with TaskInbox(path) as inbox:
            task = inbox.task_details(task_id)
            assert task["fence"] == (fence if boundary == "after_receipt" else 1)
            assert task["status"] == ("CLAIMED" if boundary == "after_receipt" else "READY")
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1
        assert tuple(store._conn.execute("SELECT token,state FROM inbox_outbox_adoption").fetchone()) == (reservation[0], "ADOPTED")


def test_concurrent_adoption_decisions_commit_only_one_receipt(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from agentbus import task_outbox

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "concurrent adoption")
        with TaskInbox(path) as inbox:
            task_id = inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        opened = threading.Barrier(2)
        adopt = task_outbox._adopt_open_inbox

        def synchronized(*args, **kwargs):
            opened.wait(timeout=10)
            return adopt(*args, **kwargs)

        def attempt(actor):
            with EventStore(tmp_path, auto_prune=False) as other:
                try:
                    return adopt_quarantined(other._conn, event.event_id, "codex", workspace=tmp_path,
                                             inbox_path=path, actor=actor, reason="accept")
                except ValueError as exc:
                    assert "different decision" in str(exc)
                    return False

        monkeypatch.setattr(task_outbox, "_adopt_open_inbox", synchronized)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, ("operator-a", "operator-b")))
        assert sorted(results) == [False, True]
        with TaskInbox(path) as inbox:
            assert inbox.task_details(task_id)["fence"] == 1
            assert inbox._conn.execute("SELECT count(*) FROM task_adoption_receipts").fetchone()[0] == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit WHERE operation='adopt'").fetchone()[0] == 1


@pytest.mark.parametrize("retained_damage", [False, True])
def test_router_checks_signed_retained_artifacts_after_source_pruning(tmp_path, retained_damage):
    artifact = {"type": "file_content", "name": "café.txt", "content": "retained é"}
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "retained artifact", "artifacts": [artifact]},
            skip_rbac=True, skip_intercept=True,
        )
        with TaskInbox(path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        body = store._conn.execute("SELECT envelope_json FROM inbox_outbox_quarantine").fetchone()[0]
        envelope = json.loads(body)
        assert envelope["identity_envelope"]["signed"]["artifact_digests"] == [{
            "name": artifact["name"], "type": artifact["type"],
            "size": str(len(artifact["content"].encode("utf-8"))),
            "sha256": hashlib.sha256(artifact["content"].encode("utf-8")).hexdigest(),
        }]
        if retained_damage:
            envelope["payload"]["artifacts"][0]["content"] = "damaged retained copy"
            body = json.dumps(envelope)
            store._conn.execute("UPDATE inbox_outbox_quarantine SET envelope_json=?,envelope_digest=?",
                                (body, hashlib.sha256(body.encode()).hexdigest()))
        store._conn.execute("DELETE FROM artifacts WHERE event_id=?", (event.event_id,))
        store._conn.execute("DELETE FROM events WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        if retained_damage:
            with pytest.raises(ValueError, match="artifact_digest_mismatch"):
                redrive_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="new inbox")
            assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "QUARANTINED_DETACHED"
            assert store._conn.execute("SELECT resolution FROM inbox_outbox_quarantine").fetchone()[0] == "OPEN"
            # Also retain the router's original negative coverage for a pending
            # intent written by an older redrive implementation.
            store._conn.execute("UPDATE inbox_outbox SET state='PENDING',envelope_json=?", (body,))
            store._conn.commit()
        else:
            assert redrive_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="new inbox")
        new_path = path
        with TaskInbox(path) as inbox:
            if retained_damage:
                inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE'")
            else:
                inbox._conn.execute("UPDATE task_inbox SET envelope_json=?", (body,))
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=new_path) == int(not retained_damage)
        with TaskInbox(new_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=1)
            if retained_damage:
                assert claim is None
            else:
                assert json.loads(claim.envelope_json)["payload"]["artifacts"] == [artifact]
        if retained_damage:
            with pytest.raises(ValueError, match="artifact_digest_mismatch"):
                adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path,
                                  inbox_path=path, actor="operator", reason="accept")
            assert store._conn.execute("SELECT count(*) FROM inbox_outbox_adoption").fetchone()[0] == 0


@pytest.mark.parametrize("representation", ["legacy", "unsigned_only", "missing_digests", "decoy_unsigned"])
def test_router_distinguishes_signed_artifacts_from_legacy_and_unsigned_metadata(tmp_path, representation):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "digest representation")
        original = store._conn.execute("SELECT envelope_json FROM inbox_outbox").fetchone()[0]
        envelope = json.loads(original)
        if representation == "legacy":
            envelope.pop("identity_envelope")
            envelope.pop("verification_status")
        elif representation == "unsigned_only":
            identity = envelope["identity_envelope"]
            identity["unsigned"] = identity.pop("signed")
        elif representation == "missing_digests":
            envelope["identity_envelope"]["signed"].pop("artifact_digests")
        else:
            envelope["identity_envelope"]["unsigned"] = {"artifact_digests": []}
            envelope["identity_envelope"]["signed"]["artifact_digests"] = [{"sha256": "wrong"}]
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=?", (json.dumps(envelope),))
        store._conn.commit()
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 0
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0] == (
            "QUARANTINED_DETACHED")
        with TaskInbox(path) as inbox:
            assert inbox.claim("codex", "worker") is None


def test_adoption_does_not_replace_claimed_task(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        event = publish(store, "claimed conflict")
        with TaskInbox(path) as inbox:
            inbox.enqueue(event.event_id, "codex", {"wrong": True})
            claim = inbox.claim("codex", "worker", now_ms=1)
        with pytest.raises(InboxConflict):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        with pytest.raises(ValueError, match="unclaimed"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path, inbox_path=path, actor="operator", reason="replace")
        with TaskInbox(path) as inbox:
            assert inbox.complete(claim, now_ms=2)
        with pytest.raises(ValueError, match="READY or QUARANTINE"):
            adopt_quarantined(store._conn, event.event_id, "codex", workspace=tmp_path, inbox_path=path, actor="operator", reason="replace")
        with TaskInbox(path) as inbox:
            assert inbox.task_details(claim.task_id)["status"] == "DONE"
        assert discard_quarantined(store._conn, event.event_id, "codex", actor="operator", reason="discard")
        with pytest.raises(sqlite3.IntegrityError, match="immutable inbox audit"):
            store._conn.execute("DELETE FROM inbox_outbox_audit")
        store._conn.rollback()
    finally:
        store.close()


def test_prune_waits_for_every_legacy_fanout_recipient(tmp_path: Path, cutover_legacy_events) -> None:
    store = EventStore(tmp_path, retention_days=1, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        payload = json.dumps({"from": "agy", "to": "codex, factory", "summary": "fanout"})
        cursor = store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2020-01-01T00:00:00Z", "1.0", payload, "PUBLISHED", "verified"),
        )
        event_id = cursor.lastrowid
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        # Direct-only capture must not erase the retention guarantees for
        # fanout rows already persisted by an earlier capture policy.
        envelope = json.dumps({"event_id": event_id, "topic": "okf/handoff",
                               "payload": json.loads(payload)})
        store._conn.executemany(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,?,?)",
            [(event_id, recipient, envelope) for recipient in ("codex", "factory")],
        )
        store._conn.commit()
        cutover_legacy_events(store)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", limit=1) == 0
        assert store.prune_expired() == 0
        assert store.get_event(event_id) is not None
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db", limit=1) == 0
        assert store.prune_expired() == 1
        assert store.get_event(event_id) is None
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_quarantine").fetchone()[0] == 2
    finally:
        store.close()


def test_paused_recipient_does_not_starve_other_recipient(tmp_path: Path) -> None:
    with __import__("contextlib").closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        publish(store, "first")
        publish(store, "paused")
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1) == 1
        publish(store, "newer")
        other_id = publish(store, "other", recipient="factory").event_id
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, limit=1, high_water_mark=1) == 1
        with TaskInbox(path) as inbox:
            claim = inbox.claim("factory", "worker", now_ms=1)
            assert claim is not None and claim.event_id == other_id


def test_router_serializes_concurrent_pages(tmp_path: Path) -> None:
    import os

    from agentbus.restore_lock import _lock

    with __import__("contextlib").closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "pending")
        fd = os.open(tmp_path / ".agentbus" / "outbox_router.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            _lock(fd, exclusive=True)
            with pytest.raises(OSError):
                route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db")
            assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        finally:
            os.close(fd)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=tmp_path / "inbox.db") == 1


def test_paused_recipients_rotate_with_single_row_page(tmp_path: Path) -> None:
    with __import__("contextlib").closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        for text in ("first", "second"):
            for recipient in ("codex", "factory"):
                publish(store, text, recipient=recipient)
        path = tmp_path / "inbox.db"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1) == 2
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_backpressure").fetchone()[0] == 2
        with TaskInbox(path) as inbox:
            claim = inbox.claim("factory", "worker", now_ms=1)
            assert claim is not None and inbox.complete(claim, now_ms=2)
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1, limit=1) == 0
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path, high_water_mark=1, limit=1) == 1
        with TaskInbox(path) as inbox:
            claim = inbox.claim("factory", "worker", now_ms=3)
            assert claim is not None and claim.event_id == 4


def test_router_holds_lock_during_routing(tmp_path, monkeypatch):
    import threading

    entered = threading.Event()
    release = threading.Event()
    original = TaskInbox.enqueue
    errors = []

    def paused_enqueue(self, *args, **kwargs):
        entered.set()
        if not release.wait(10):
            raise TimeoutError("router test timed out")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(TaskInbox, "enqueue", paused_enqueue)
    with __import__("contextlib").closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "pending")
        path = tmp_path / "inbox.db"

        def route():
            try:
                with __import__("contextlib").closing(EventStore(tmp_path, auto_prune=False)) as other:
                    route_pending(other._conn, workspace=tmp_path, inbox_path=path)
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=route)
        thread.start()
        try:
            assert entered.wait(10)
            with pytest.raises(OSError):
                route_pending(store._conn, workspace=tmp_path, inbox_path=path)
        finally:
            release.set()
            thread.join(15)
        assert not thread.is_alive()
        assert not errors
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 0


def test_v1_migration_rebuilds_all_timeout_triggers(tmp_path):
    from agentbus.task_outbox import _routing_indexes

    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        install_capture(conn, [("codex", "agy")])
        event = publish(store, "migration timeout")
        conn.execute("UPDATE inbox_capture_meta SET version=1")
        conn.commit()
        install_capture(conn, [("codex", "agy")])
        triggers = dict(conn.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger' AND name LIKE 'inbox_%'").fetchall())
        for name in ("inbox_capture_timeout_new", "inbox_capture_timeout_old", "inbox_timeout_pending_capture",
                     "inbox_timeout_pending_insert", "inbox_timeout_pending_update", "inbox_timeout_pending_delete",
                     "inbox_timeout_delivered_capture", "inbox_timeout_delivered_ack"):
            assert name in triggers and "inbox_outbox_v1" not in triggers[name].lower()
        conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        assert conn.execute("SELECT event_id FROM inbox_outbox_terminal").fetchone()[0] == event.event_id
        assert conn.execute("SELECT event_id FROM inbox_outbox_timeout_pending").fetchone()[0] == event.event_id
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)", (event.event_id, "codex", "/inbox"))
        conn.execute("UPDATE inbox_outbox SET state='DELIVERED',envelope_digest='digest' WHERE event_id=?", (event.event_id,))
        assert conn.execute("SELECT event_id FROM inbox_outbox_timeout_delivered").fetchone()[0] == event.event_id
        assert conn.execute("SELECT count(*) FROM inbox_outbox_timeout_pending").fetchone()[0] == 0
        conn.execute("DROP TRIGGER inbox_timeout_pending_capture")
        conn.execute("CREATE TRIGGER inbox_timeout_pending_capture AFTER INSERT ON inbox_outbox_terminal "
                     "BEGIN INSERT OR IGNORE INTO inbox_outbox_timeout_pending "
                     "SELECT recipient,event_id FROM inbox_outbox_v1; END")
        conn.execute("DROP TRIGGER inbox_timeout_pending_delete")
        _routing_indexes(conn)
        sql = conn.execute("SELECT sql FROM sqlite_master WHERE name='inbox_timeout_pending_capture'").fetchone()[0]
        assert "inbox_outbox_v1" not in sql
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='inbox_timeout_pending_delete'").fetchone()


def test_detached_retained_timeout_bypasses_blocked_recipient(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(path) as inbox:
            inbox.enqueue(100, "codex", {})
        body = json.dumps({"topic": "test/queue", "payload": {}})
        store._conn.executemany(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
            [(1, body), (2, body)],
        )
        store._conn.execute(
            "INSERT INTO inbox_outbox_terminal(event_id,recipient,status) VALUES(2,'codex','TIMEOUT_FAILED')"
        )
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1, limit=10) == 1
        with TaskInbox(path) as inbox:
            assert inbox._conn.execute("SELECT status FROM task_inbox WHERE event_id=2").fetchone()[0] == "CANCELLED"
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=1").fetchone()[0] == "PENDING"


def _schema_snapshot(conn):
    return sorted(tuple(row) for row in conn.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"))


def _legacy_delivered_capture(store, *, bound: bool):
    conn = store._conn
    install_capture(conn, [("codex", "agy")])
    event = publish(store, "legacy delivered")
    if bound:
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)", (event.event_id, "codex", "/inbox"))
    conn.execute("UPDATE inbox_outbox SET state='DELIVERED',envelope_json=NULL,envelope_digest='digest' "
                 "WHERE event_id=?", (event.event_id,))
    conn.execute("UPDATE inbox_capture_meta SET version=1")
    conn.commit()
    return event


def test_v1_migration_rejects_unbound_delivered_receipt_atomically(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        event = _legacy_delivered_capture(store, bound=False)
        schema = _schema_snapshot(conn)
        receipts = [tuple(row) for row in conn.execute("SELECT * FROM inbox_outbox")]
        with pytest.raises(ValueError, match="destination binding"):
            install_capture(conn, [("codex", "agy")])
        assert not conn.in_transaction
        assert conn.execute("SELECT version FROM inbox_capture_meta").fetchone()[0] == 1
        assert _schema_snapshot(conn) == schema
        assert [tuple(row) for row in conn.execute("SELECT * FROM inbox_outbox")] == receipts
        assert receipts[0][0] == event.event_id and receipts[0][-1] == "DELIVERED"
        assert conn.execute("SELECT count(*) FROM inbox_outbox_destinations").fetchone()[0] == 0


def test_v1_migration_rejects_delivered_receipt_without_destination_schema(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        _legacy_delivered_capture(store, bound=False)
        conn.execute("DROP TABLE inbox_outbox_destinations")
        conn.commit()
        schema = _schema_snapshot(conn)
        with pytest.raises(ValueError, match="destination binding"):
            install_capture(conn, [("codex", "agy")])
        assert conn.execute("SELECT version FROM inbox_capture_meta").fetchone()[0] == 1
        assert _schema_snapshot(conn) == schema


def test_v1_migration_keeps_bound_delivered_receipt_timeout_capable(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        event = _legacy_delivered_capture(store, bound=True)
        install_capture(conn, [("codex", "agy")])
        assert conn.execute("SELECT version FROM inbox_capture_meta").fetchone()[0] == 2
        assert conn.execute(
            "SELECT count(*) FROM inbox_outbox o LEFT JOIN inbox_outbox_destinations d "
            "USING(event_id,recipient) WHERE o.state='DELIVERED' AND d.event_id IS NULL"
        ).fetchone()[0] == 0
        conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        assert tuple(conn.execute("SELECT event_id,inbox_path FROM inbox_outbox_timeout_delivered").fetchone()) == (
            event.event_id, "/inbox")


def _routed_task(store, tmp_path, path):
    install_capture(store._conn, [("codex", "agy")])
    event = publish(store, "routed")
    assert route_pending(store._conn, path, workspace=tmp_path) == 1
    return event


@pytest.mark.parametrize("binding", ["absent", "absent_schema", "mismatched"])
def test_timed_out_source_without_matching_binding_cannot_be_claimed(tmp_path, binding):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        event = _routed_task(store, tmp_path, path)
        if binding == "absent":
            conn.execute("DELETE FROM inbox_outbox_destinations")
        elif binding == "absent_schema":
            for trigger in task_outbox._DESTINATION_TRIGGERS:
                conn.execute(f"DROP TRIGGER IF EXISTS {trigger}")
            conn.execute("DROP TRIGGER inbox_timeout_delivered_capture")
            conn.execute("DROP TRIGGER inbox_timeout_delivered_ack")
            conn.execute("DROP TABLE inbox_outbox_destinations")
        else:
            conn.execute("UPDATE inbox_outbox_destinations SET inbox_path=?", (str(tmp_path / "other.db"),))
        conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker") is None
            assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == "CANCELLED"
            assert inbox._conn.execute(
                "SELECT count(*) FROM task_audit WHERE operation='claim_timeout_cancelled'").fetchone()[0] == 1


def test_bound_and_standalone_claims_keep_source_timeout_behavior(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        event = _routed_task(store, tmp_path, path)
        unrelated = store.publish(topic="test/other", producer_id="agy", schema_version="1.0",
                                  payload={}, skip_rbac=True, skip_intercept=True)[0]
        conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (unrelated.event_id,))
        conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            # Recipient alone is not routing evidence: a standalone task whose
            # id matches an unrouted timed-out event keeps its behavior.
            inbox.enqueue(unrelated.event_id, "codex", {"standalone": True})
            inbox.enqueue(999_999, "codex", {"standalone": True})
            claims = [inbox.claim("codex", "worker") for _ in range(3)]
            assert [claim.event_id for claim in claims] == [event.event_id, unrelated.event_id, 999_999]
    with TaskInbox(tmp_path / "plain.db") as standalone:
        standalone.enqueue(event.event_id, "codex", {})
        assert standalone.claim("codex", "worker").event_id == event.event_id


def test_bound_timed_out_source_is_cancelled_at_claim(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        event = _routed_task(store, tmp_path, path)
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.claim("codex", "worker") is None
            assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == "CANCELLED"


def test_capture_stats_backfill_transitions_and_rollback(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        conn = store._conn
        install_capture(conn, [("codex", "agy")], max_pending=2)
        publish(store, "first")
        publish(store, "second")
        def stats():
            return tuple(conn.execute("SELECT pending_count,pending_bytes FROM inbox_outbox_stats").fetchone())
        def actual():
            return tuple(conn.execute("SELECT count(*),coalesce(sum(length(CAST(envelope_json AS BLOB))),0) FROM inbox_outbox WHERE state='PENDING'").fetchone())
        assert stats() == actual()
        with pytest.raises(sqlite3.IntegrityError):
            publish(store, "over limit")
        assert stats() == actual()
        conn.execute("UPDATE inbox_outbox SET state='QUARANTINE' WHERE event_id=(SELECT min(event_id) FROM inbox_outbox)")
        assert stats() == actual()
        conn.execute("DELETE FROM inbox_outbox WHERE state='PENDING'")
        assert stats() == actual() == (0, 0)
        conn.commit()
        publish(store, "third")
        assert actual()[0] == 1
        conn.execute("UPDATE inbox_outbox_stats SET pending_count=99")
        conn.commit()
        install_capture(conn, [("codex", "agy")])
        assert stats() == actual()
        assert stats()[0] == 1


def test_capture_allows_uncaptured_recipient_list(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        publish(store, "unrouted", recipient="factory,devops")
        publish(store, "routed", recipient="factory, codex ")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


def test_router_requeues_expired_claim(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        _routed_task(store, tmp_path, path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", lease_ms=1, _deliver=False)
            assert claim is not None
            inbox._conn.execute("UPDATE task_inbox SET lease_until_ms=0 WHERE task_id=?", (claim.task_id,))
        route_pending(store._conn, path, workspace=tmp_path, reclaim_expired=True)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == "READY"
            assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='claim_undelivered' AND actor='router'").fetchone()[0] == 1


def test_unstick_redrives_quarantined_task(tmp_path):
    from agentbus.cli import main
    from test_task_cli import _runner

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        _routed_task(store, tmp_path, path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task_id = inbox._conn.execute("SELECT task_id FROM task_inbox").fetchone()[0]
            inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE'")
            before_audit = inbox._conn.execute("SELECT count(*) FROM task_audit").fetchone()[0]
        result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(path),
                                          "unstick", str(task_id), "--actor", "operator", "--reason", "checked"])
        assert result.exit_code == 0, result.output
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.task_details(task_id)["status"] == "READY"
            assert inbox._conn.execute("SELECT count(*) FROM task_audit").fetchone()[0] == before_audit + 1
            audits = inbox._conn.execute("SELECT actor, detail_json FROM task_audit WHERE task_id=? AND operation='redrive'", (task_id,)).fetchall()
            assert len(audits) == 1
            assert audits[0]["actor"] == "operator"
            assert json.loads(audits[0]["detail_json"])["reason"] == "checked"


def test_default_router_preserves_explicit_task_clock(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        _routed_task(store, tmp_path, path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=0, lease_ms=10, _deliver=False)
            assert claim is not None
        route_pending(store._conn, path, workspace=tmp_path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_expired(now_ms=9) == []
            assert inbox.list_expired(now_ms=10) == [claim]


def test_install_capture_validates_inbox_before_mutating_routes(tmp_path):
    bad_inbox = tmp_path / "bad_inbox.db"
    bad_inbox.write_text("not sqlite")
    bad_inbox.chmod(0o600)
    with EventStore(tmp_path, auto_prune=False) as store:
        with pytest.raises((ValueError, sqlite3.DatabaseError)):
            install_capture(store._conn, [("codex", "agy")], workspace=tmp_path, inbox_path=bad_inbox)
        assert not store._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_routes'"
        ).fetchone()


def test_resume_route_stays_pending_then_quarantines_after_bound(tmp_path):
    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_missing"}},
            skip_rbac=True, skip_intercept=True,
        )
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "PENDING"
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "PENDING"
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "QUARANTINED_DETACHED"


def test_resume_wait_producer_mismatch_quarantined(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    inbox = tmp_path / "inbox.db"
    WaitStore(tmp_path).save(WaitRegistration(
        wait_id="w_other", runner_id="r-other", producer_id="factory",
        chain_key="1", origin_event_id=1, suspended_at="", timeout_at="",
        reason="", predicate=WaitPredicate(),
    ))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_other"}},
            skip_rbac=True, skip_intercept=True,
        )
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "QUARANTINED_DETACHED"
    if inbox.exists():
        with TaskInbox(inbox, workspace=tmp_path) as ti:
            assert ti.list_tasks() == []


def test_router_quarantines_expired_delivered_claim(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        _routed_task(store, tmp_path, path)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", lease_ms=60_000, _deliver=True)
            assert claim is not None
            inbox._conn.execute("UPDATE task_inbox SET lease_until_ms=0 WHERE task_id=?", (claim.task_id,))
        route_pending(store._conn, path, workspace=tmp_path, reclaim_expired=True)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == "QUARANTINE"
            detail = json.loads(inbox._conn.execute(
                "SELECT detail_json FROM task_audit WHERE operation='quarantine'"
            ).fetchone()[0])
            assert detail["adapter_outcome"] == "unknown"
            now = int(time.time() * 1000)
            assert not inbox.redrive_quarantined(claim.task_id, now_ms=now, actor="op", reason="retry")
            assert inbox.redrive_quarantined(claim.task_id, now_ms=now, actor="op", reason="reconciled",
                                             reconciled_unknown_outcome=True)


def test_route_pending_works_when_event_recipients_table_absent(tmp_path):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        _routed_task(store, tmp_path, path)
        publish(store, "legacy capture row")
        store._conn.execute("DROP TABLE event_recipients")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 2


def test_corrupt_wait_file_uses_bounded_retry_not_invalid_id(tmp_path):
    from agentbus.runner.wait_store import WaitStore

    inbox = tmp_path / "inbox.db"
    WaitStore(tmp_path).path_for("w_corrupt").parent.mkdir(parents=True, exist_ok=True)
    WaitStore(tmp_path).path_for("w_corrupt").write_text("{corrupt", encoding="utf-8")
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_corrupt"}},
            skip_rbac=True, skip_intercept=True,
        )
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "PENDING"
        route_pending(store._conn, inbox, workspace=tmp_path)
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "PENDING"
        route_pending(store._conn, inbox, workspace=tmp_path)
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)
        ).fetchone()[0] == "QUARANTINED_DETACHED"
        reason = store._conn.execute(
            "SELECT reason FROM inbox_outbox_audit WHERE event_id=? AND operation='quarantine'",
            (event.event_id,),
        ).fetchone()[0]
        assert reason == "missing_resume_wait"


def test_route_pending_skips_wrong_inbox_when_wait_configures_target(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    configured = tmp_path / ".agentbus" / "custom_inbox.db"
    wrong = tmp_path / ".agentbus" / "other_inbox.db"
    WaitStore(tmp_path).save(WaitRegistration(
        wait_id="w_targeted", runner_id="r-a", producer_id="codex",
        chain_key="1", origin_event_id=1, suspended_at="", timeout_at="",
        reason="", predicate=WaitPredicate(),
        intake_hint={"mode": "task_inbox", "inbox_path": ".agentbus/custom_inbox.db"},
    ))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_targeted"}},
            skip_rbac=True, skip_intercept=True,
        )
        assert route_pending(store._conn, wrong, workspace=tmp_path) == 0
        assert not (wrong.exists() and TaskInbox(wrong, workspace=tmp_path).list_tasks())
        assert route_pending(store._conn, configured, workspace=tmp_path) == 1
    with TaskInbox(configured, workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 1



def test_bound_resume_does_not_consume_other_inbox_page(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    a, b = tmp_path / "a.db", tmp_path / "b.db"
    WaitStore(tmp_path).save(WaitRegistration(
        wait_id="w_page", runner_id="r-a", producer_id="codex", chain_key="1",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
        intake_hint={"mode": "task_inbox", "inbox_path": str(a)},
    ))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        first, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_page"}},
                                 skip_rbac=True, skip_intercept=True)
        second, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                  payload={"from": "agy", "to": "codex", "summary": "next"},
                                  skip_rbac=True, skip_intercept=True)
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)", (first.event_id, "codex", str(a)))
        store._conn.commit()
        assert route_pending(store._conn, b, limit=1, workspace=tmp_path) == 1
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (first.event_id,)).fetchone()[0] == "PENDING"
    with TaskInbox(b, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]["event_id"] == second.event_id

def test_legacy_resume_reconciles_and_claims_only_wait_runner(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    path = tmp_path / "inbox.db"
    WaitStore(tmp_path).save(WaitRegistration(
        wait_id="w_legacy", runner_id="r-a", producer_id="codex", chain_key="1",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
    ))
    original = TaskInbox.enqueue
    def legacy_enqueue(self, *args, **kwargs):
        kwargs["target_runner"] = None
        return original(self, *args, **kwargs)

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": "w_legacy"}},
            skip_rbac=True, skip_intercept=True,
        )
        store._conn.execute("CREATE TRIGGER interrupt_ack BEFORE UPDATE OF state ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'ack interrupted'); END")
        store._conn.commit()
        with monkeypatch.context() as patcher:
            patcher.setattr(TaskInbox, "enqueue", legacy_enqueue)
            with pytest.raises(sqlite3.IntegrityError, match="ack interrupted"):
                route_pending(store._conn, path, workspace=tmp_path)
        store._conn.execute("DROP TRIGGER interrupt_ack")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        row = inbox._conn.execute("SELECT target_runner,envelope_json FROM task_inbox").fetchone()
        assert row[0] is None
        with pytest.raises(InboxConflict):
            inbox.enqueue(event.event_id, "codex", json.loads(row[1]), target_runner="r-b")
        assert inbox.claim("codex", "other", runner_id="r-b") is None
        assert inbox.claim("codex", "other") is None
        assert inbox.claim("codex", "right", runner_id="r-a").event_id == event.event_id


def test_redrive_refuses_terminal_source_timeout(tmp_path):
    from agentbus import store as store_module
    from datetime import datetime, timezone

    class OldClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2000, 1, 1, tzinfo=timezone.utc)

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        orig = store_module.datetime
        store_module.datetime = OldClock
        try:
            event, _ = store.publish(
                topic="okf/handoff", producer_id="agy", schema_version="1.0",
                payload={"from": "agy", "to": "codex", "summary": "timed"},
                sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True,
            )
        finally:
            store_module.datetime = orig
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            task_id = inbox.list_tasks()[0]["task_id"]
            inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE' WHERE task_id=?", (task_id,))
        assert store.expire_sla_breaches() == [event.event_id]
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert not inbox.redrive_quarantined(task_id, now_ms=2_000_000_000_000, actor="op", reason="retry")
            assert inbox.task_details(task_id)["status"] == "QUARANTINE"

def _save_inbox_wait(workspace, wait_id, inbox_path, runner_id="r-b"):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore

    wait = WaitRegistration(
        wait_id=wait_id, runner_id=runner_id, producer_id="codex", chain_key="1",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
        intake_hint={"mode": "task_inbox", "inbox_path": str(inbox_path)},
    )
    WaitStore(workspace).save(wait)
    return wait


def _resume_payload(wait_id):
    return {"from": "agy", "to": "codex", "summary": "resume", "resume": {"wait_id": wait_id}}


def test_resume_committed_receipt_recovers_without_wait_file(tmp_path):
    from agentbus.runner.wait_store import WaitStore

    path = tmp_path / "resume.db"
    _save_inbox_wait(tmp_path, "w_receipt", path)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=_resume_payload("w_receipt"), skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        original_digest = store._conn.execute("SELECT envelope_digest FROM inbox_outbox WHERE event_id=?",
                                              (event.event_id,)).fetchone()[0]
        assert original_digest
        store._conn.execute("UPDATE inbox_outbox SET state='PENDING',envelope_digest=NULL WHERE event_id=?",
                            (event.event_id,))
        store._conn.commit()
        WaitStore(tmp_path).path_for("w_receipt").unlink()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        row = store._conn.execute("SELECT state,envelope_digest FROM inbox_outbox WHERE event_id=?",
                                  (event.event_id,)).fetchone()
        assert tuple(row) == ("DELIVERED", original_digest)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert len(inbox.list_tasks()) == 1


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("invalid_hint", [False, True])
def test_resume_committed_receipt_recovers_after_wait_destination_changes(tmp_path, monkeypatch, legacy, invalid_hint):
    from agentbus.runner.wait_store import WaitStore

    first, second = tmp_path / 'first.db', tmp_path / 'second.db'
    wait = _save_inbox_wait(tmp_path, 'w_changed', first)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload=_resume_payload(wait.wait_id), skip_rbac=True, skip_intercept=True)
        original = TaskInbox.enqueue
        def enqueue_without_target(self, *args, **kwargs):
            kwargs['target_runner'] = None
            return original(self, *args, **kwargs)
        with monkeypatch.context() as patch:
            if legacy:
                patch.setattr(TaskInbox, 'enqueue', enqueue_without_target)
            assert route_pending(store._conn, first, workspace=tmp_path) == 1
        store._conn.execute("UPDATE inbox_outbox SET state='PENDING',envelope_digest=NULL WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        wait.intake_hint['inbox_path'] = '../outside.db' if invalid_hint else str(second)
        WaitStore(tmp_path).save(wait)
        assert route_pending(store._conn, first, workspace=tmp_path) == 1
        assert store._conn.execute('SELECT state FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0] == 'DELIVERED'
        assert route_pending(store._conn, second, workspace=tmp_path) == 0
        with TaskInbox(first, workspace=tmp_path) as inbox:
            assert len(inbox.list_tasks()) == 1
            row = inbox._conn.execute('SELECT envelope_json FROM task_inbox WHERE event_id=?', (event.event_id,)).fetchone()
            with pytest.raises(InboxConflict):
                inbox.enqueue(event.event_id, 'codex', json.loads(row[0]), target_runner='other')


def test_direct_resume_respects_inbox_capacity_and_can_retry(tmp_path):
    from agentbus.runner.wait_tick import deliver_resume_intake

    path = tmp_path / 'inbox.db'
    wait = _save_inbox_wait(tmp_path, 'w_direct_capacity', path)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox.enqueue(1, 'codex', {'summary': 'existing'})
    with pytest.raises(ValueError, match='inbox is full'):
        deliver_resume_intake(tmp_path, wait, resume_event_id=2, payload=_resume_payload(wait.wait_id),
                              causation_id=1, high_water_mark=1)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 1
        claim = inbox.claim('codex', 'worker')
        assert inbox.complete(claim)
    deliver_resume_intake(tmp_path, wait, resume_event_id=2, payload=_resume_payload(wait.wait_id),
                          causation_id=1, high_water_mark=1)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert {task['event_id'] for task in inbox.list_tasks()} == {1, 2}


def test_direct_resume_checks_retirement_after_inbox_lock(tmp_path, monkeypatch):
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.workspace_identity import ensure_workspace_id

    path = tmp_path / 'inbox.db'
    wait = _save_inbox_wait(tmp_path, 'w_retired', path)
    workspace_id = ensure_workspace_id(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        db_path = store.db_path
        store._conn.execute('CREATE TABLE task_resume_retirement (event_id INTEGER, recipient TEXT, wait_id TEXT, workspace_id TEXT)')
        store._conn.commit()
    with TaskInbox(path, workspace=tmp_path):
        pass
    original = TaskInbox.__init__
    def initialize(self, *args, **kwargs):
        with sqlite3.connect(db_path) as conn:
            conn.execute('INSERT INTO task_resume_retirement VALUES (?,?,?,?)', (9, 'codex', wait.wait_id, workspace_id))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(TaskInbox, '__init__', initialize)
    deliver_resume_intake(tmp_path, wait, resume_event_id=9, payload=_resume_payload(wait.wait_id), causation_id=1)
    monkeypatch.setattr(TaskInbox, '__init__', original)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks() == []


def _destination_conflicts(store, event_id):
    return [tuple(row) for row in store._conn.execute(
        "SELECT actor,operation,reason FROM inbox_outbox_audit "
        "WHERE event_id=? AND operation='destination_conflict'", (event_id,),
    )]


def test_other_inbox_resume_does_not_starve_direct_page_and_routes_later(tmp_path):
    a, b = tmp_path / "a.db", tmp_path / "b.db"
    _save_inbox_wait(tmp_path, "w_inbox_b", b)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        resume, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                  payload=_resume_payload("w_inbox_b"), skip_rbac=True, skip_intercept=True)
        directs = [publish(store, f"direct {n}").event_id for n in range(2)]
        # The RESUME is the oldest pending row for codex. The first page durably
        # reserves it for inbox B; no later page for inbox A selects it again.
        assert [route_pending(store._conn, a, limit=1, workspace=tmp_path) for _ in range(4)] == [0, 1, 1, 0]
        assert _bindings(store, resume.event_id) == [str(b)]
        with TaskInbox(a, workspace=tmp_path) as inbox:
            assert [row[0] for row in inbox._conn.execute(
                "SELECT event_id FROM task_inbox ORDER BY task_id")] == directs
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (resume.event_id,)
        ).fetchone()[0] == "PENDING"
        assert _destination_conflicts(store, resume.event_id) == []
        assert route_pending(store._conn, b, limit=1, workspace=tmp_path) == 1
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (resume.event_id,)
        ).fetchone()[0] == "DELIVERED"
    with TaskInbox(b, workspace=tmp_path) as inbox:
        assert [tuple(row) for row in inbox._conn.execute(
            "SELECT event_id,target_runner FROM task_inbox")] == [(resume.event_id, "r-b")]


@pytest.mark.parametrize("limit", [1, 1000])
def test_resume_bound_away_from_its_wait_inbox_is_audited_once(tmp_path, limit):
    a, b, stale = tmp_path / "a.db", tmp_path / "b.db", tmp_path / "stale.db"
    _save_inbox_wait(tmp_path, "w_bound_away", b)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        resume, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                  payload=_resume_payload("w_bound_away"), skip_rbac=True, skip_intercept=True)
        direct = publish(store, "after bound resume")
        with TaskInbox(stale, workspace=tmp_path) as inbox:
            inbox.enqueue(resume.event_id, "codex", {})
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)",
                            (resume.event_id, "codex", str(stale)))
        store._conn.commit()
        assert [route_pending(store._conn, a, limit=limit, workspace=tmp_path) for _ in range(3)] == [1, 0, 0]
        assert _destination_conflicts(store, resume.event_id) == [
            ("router", "destination_conflict", "delivery is bound to a different inbox")]
        assert _destination_conflicts(store, direct.event_id) == []
        # The reservation is never rebound, and the wait's inbox cannot take it.
        assert route_pending(store._conn, b, limit=limit, workspace=tmp_path) == 0
        assert store._conn.execute(
            "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=?", (resume.event_id,)
        ).fetchone()[0] == str(stale)
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (resume.event_id,)
        ).fetchone()[0] == "PENDING"
        assert len(_destination_conflicts(store, resume.event_id)) == 1


@pytest.mark.parametrize("source_event", [False, True])
@pytest.mark.parametrize("payload", [None, ["resume", {"wait_id": "w"}], "resume"])
def test_route_pending_tolerates_non_object_payload(tmp_path, payload, source_event):
    path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        rows = [(1, payload), (2, {"summary": "ordinary"})]
        for event_id, body in rows:
            if source_event:
                store._conn.execute(
                    "INSERT INTO events(event_id,topic,producer_id,timestamp,schema_version,payload,status) "
                    "VALUES(?,'test/queue','agy','2026-01-01T00:00:00Z','1.0',?,'PUBLISHED')",
                    (event_id, json.dumps(body)),
                )
            # No event_recipients row: routing falls back to the payload shape.
            store._conn.execute(
                "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,?,?)",
                (event_id, "codex", json.dumps({"event_id": event_id, "topic": "test/queue", "payload": body})),
            )
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 2
        assert dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox")) == {
            1: "DELIVERED", 2: "DELIVERED",
        }
    with TaskInbox(path, workspace=tmp_path) as inbox:
        delivered = [(row[0], json.loads(row[1])["payload"], row[2]) for row in inbox._conn.execute(
            "SELECT event_id,envelope_json,target_runner FROM task_inbox ORDER BY task_id")]
    assert delivered == [(1, payload, None), (2, {"summary": "ordinary"}, None)]


def _pending_resume_for_intake(store, tmp_path, wait_id, runner_id="r-a"):
    wait = _save_inbox_wait(tmp_path, wait_id, ".agentbus/task_inbox.db", runner_id=runner_id)
    payload = _resume_payload(wait_id)
    install_capture(store._conn, [("codex", "agy")])
    event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                             payload=payload, skip_rbac=True, skip_intercept=True)
    return wait, payload, event


def _bindings(store, event_id):
    return [row[0] for row in store._conn.execute(
        "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=?", (event_id,))]


def test_failed_resume_intake_to_unusable_inbox_leaves_no_binding(tmp_path):
    from agentbus.runner.wait_tick import deliver_resume_intake
    from test_runner_task_inbox import _symlink_or_skip

    path = tmp_path / ".agentbus" / "task_inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        wait, payload, event = _pending_resume_for_intake(store, tmp_path, "w_unusable")
        _symlink_or_skip(path, str(tmp_path / "elsewhere.db"))
        with pytest.raises(ValueError, match="regular file"):
            deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                                  payload=payload, causation_id=1)
        assert _bindings(store, event.event_id) == []
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        assert not (tmp_path / "elsewhere.db").exists()
        path.unlink()
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                              payload=payload, causation_id=1)
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
        assert _bindings(store, event.event_id) == [str(path.parent.resolve() / path.name)]
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert [tuple(row) for row in inbox._conn.execute(
            "SELECT event_id,target_runner FROM task_inbox")] == [(event.event_id, "r-a")]


def test_resume_intake_route_failure_before_enqueue_removes_new_binding(tmp_path, monkeypatch):
    from agentbus import task_outbox
    from agentbus.runner.wait_tick import deliver_resume_intake

    path = tmp_path / ".agentbus" / "task_inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        wait, payload, event = _pending_resume_for_intake(store, tmp_path, "w_route_fails")

        def refused(*args, **kwargs):
            raise RuntimeError("router unavailable")

        with monkeypatch.context() as patcher:
            patcher.setattr(task_outbox, "route_pending", refused)
            with pytest.raises(RuntimeError, match="router unavailable"):
                deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                                      payload=payload, causation_id=1)
        assert _bindings(store, event.event_id) == []
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "PENDING"
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                              payload=payload, causation_id=1)
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert [row[0] for row in inbox._conn.execute("SELECT event_id FROM task_inbox")] == [event.event_id]


def test_resume_intake_route_failure_after_enqueue_keeps_binding(tmp_path):
    from agentbus.runner.wait_tick import deliver_resume_intake

    path = tmp_path / ".agentbus" / "task_inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        wait, payload, event = _pending_resume_for_intake(store, tmp_path, "w_ack_fails")
        store._conn.execute("CREATE TRIGGER interrupt_ack BEFORE UPDATE OF state ON inbox_outbox "
                            "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'ack interrupted'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="ack interrupted"):
            deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                                  payload=payload, causation_id=1)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            receipt = inbox._conn.execute("SELECT task_id FROM task_inbox WHERE event_id=?",
                                          (event.event_id,)).fetchone()
            assert receipt is not None
            task_id = receipt[0]
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?",
                                   (event.event_id,)).fetchone()[0] == "PENDING"
        assert _bindings(store, event.event_id) == [str(path.parent.resolve() / path.name)]
        store._conn.execute("DROP TRIGGER interrupt_ack")
        store._conn.commit()
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                              payload=payload, causation_id=1)
        assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert [tuple(row) for row in inbox._conn.execute("SELECT event_id,task_id FROM task_inbox")] == [(event.event_id, task_id)]

def test_destination_conflict_audit_window_is_bounded_and_wraps(tmp_path):
    path = tmp_path / "inbox.db"
    foreign = str((tmp_path / "foreign.db").resolve())
    digest = hashlib.sha256(b"{}").hexdigest()
    retained = 1000
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute("BEGIN")
        store._conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex','{}',?,'DELIVERED')",
            ((n, digest) for n in range(1, retained + 1)),
        )
        store._conn.executemany(
            "INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)",
            ((n, foreign) for n in range(1, retained + 1)),
        )
        body = json.dumps({"topic": "test/queue", "payload": {}})
        conflicted, healthy = retained + 1, retained + 2
        store._conn.execute("INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
                            (conflicted, body))
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)", (conflicted, foreign))
        store._conn.execute("INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
                            (healthy, body))
        store._conn.commit()

        def audits():
            return store._conn.execute(
                "SELECT count(*) FROM inbox_outbox_audit WHERE event_id=? AND operation='destination_conflict'",
                (conflicted,),
            ).fetchone()[0]

        steps = [0]

        def progress():
            steps[0] += 100
            return 0

        routed, calls, per_call = [], 0, []
        while not audits():
            calls += 1
            assert calls <= retained, "conflict audit never reached"
            steps[0] = 0
            store._conn.set_progress_handler(progress, 100)
            try:
                routed.append(route_pending(store._conn, path, workspace=tmp_path, limit=1))
            finally:
                store._conn.set_progress_handler(None, 0)
            per_call.append(steps[0])
        # A bounded window needs several calls to reach a late binding, and the
        # healthy row is delivered on the first call rather than waiting.
        assert calls > 1
        assert routed[0] == 1 and sum(routed) == 1
        assert max(per_call) < 100_000
        # Make a previously scanned lower key eligible only after the cursor passed it.
        store._conn.execute("UPDATE inbox_outbox SET state='PENDING', envelope_digest=NULL WHERE event_id=1")
        store._conn.commit()
        for _ in range(calls + 1):
            assert route_pending(store._conn, path, workspace=tmp_path, limit=1) == 0
        assert audits() == 1
        assert store._conn.execute(
            "SELECT count(*) FROM inbox_outbox_audit WHERE event_id=1 AND operation='destination_conflict'"
        ).fetchone()[0] == 1
        assert tuple(store._conn.execute(
            "SELECT o.state,d.inbox_path FROM inbox_outbox o JOIN inbox_outbox_destinations d "
            "USING(event_id,recipient) WHERE o.event_id=?", (conflicted,),
        ).fetchone()) == ("PENDING", foreign)


def test_conflict_cursor_tracks_each_inbox_independently(tmp_path):
    first, second = tmp_path / "first.db", tmp_path / "second.db"
    digest = hashlib.sha256(b"{}").hexdigest()
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.executemany(
            "INSERT INTO inbox_outbox VALUES(?,'codex','{}',?,'DELIVERED')",
            ((n, digest) for n in range(1, 140)),
        )
        store._conn.executemany(
            "INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)",
            ((n, str(first)) for n in range(1, 140)),
        )
        store._conn.commit()
        route_pending(store._conn, first, workspace=tmp_path, limit=1)
        route_pending(store._conn, first, workspace=tmp_path, limit=1)
        route_pending(store._conn, second, workspace=tmp_path, limit=1)
        rows = dict(store._conn.execute(
            "SELECT inbox_path,event_id FROM inbox_outbox_conflict_cursor_by_inbox"
        ))
        assert rows == {str(first): 128, str(second): 64}


def test_targeted_route_leaves_other_pending_events_unbound(tmp_path):
    path = tmp_path / "target.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        other = publish(store, "other")
        target = publish(store, "target")
        assert route_pending(store._conn, path, workspace=tmp_path,
                             event_id=target.event_id, recipient="codex") == 1
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=?", (other.event_id,)
        ).fetchone()[0] == "PENDING"
        assert store._conn.execute(
            "SELECT 1 FROM inbox_outbox_destinations WHERE event_id=?", (other.event_id,)
        ).fetchone() is None
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert [task["event_id"] for task in inbox.list_tasks()] == [target.event_id]


def test_foreign_inbox_pause_does_not_prioritize_target_timeout(tmp_path):
    from agentbus.task_outbox import _pending_page

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        conn = store._conn
        envelope = json.dumps({'topic': 'test/queue', 'payload': {}})
        conn.executemany("INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
                         [(1, envelope), (2, envelope), (3, envelope)])
        foreign, target = str(tmp_path / 'a.db'), str(tmp_path / 'b.db')
        conn.executemany("INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)",
                         [(1, foreign), (2, target), (3, target)])
        conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(1,'codex','BACKPRESSURE_PAUSED')")
        conn.execute("INSERT INTO inbox_outbox_timeout_pending VALUES('codex',3)")
        assert [row[0] for row in _pending_page(conn, '', 2, target)] == [2, 3]


def test_destination_pending_pages_skip_foreign_backlog_with_paused_timeout(tmp_path):
    from agentbus.task_outbox import _pending_page

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        conn = store._conn
        envelope = json.dumps({"topic": "test/queue", "payload": {}})
        foreign, target = str(tmp_path / "a.db"), str(tmp_path / "b.db")
        conn.execute("BEGIN")
        conn.executemany(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(?,'codex',?)",
            ((i, envelope) for i in range(1, 2004)),
        )
        conn.executemany(
            "INSERT INTO inbox_outbox_destinations VALUES(?,'codex',?)",
            ((i, foreign) for i in range(1, 2001)),
        )
        conn.executemany(
            "INSERT INTO inbox_outbox_timeout_pending VALUES('codex',?)",
            ((i,) for i in range(1, 2002)),
        )
        conn.execute("DELETE FROM inbox_outbox_timeout_pending WHERE event_id=2001")
        conn.execute("INSERT INTO inbox_outbox_timeout_pending VALUES('codex',2003)")
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(2003,'codex',?)", (target,))
        conn.execute("INSERT INTO inbox_outbox_backpressure VALUES(2001,'codex','BACKPRESSURE_PAUSED')")
        conn.commit()
        steps = [0]
        def progress():
            steps[0] += 100
            return int(steps[0] > 20000)
        conn.set_progress_handler(progress, 100)
        try:
            page = _pending_page(conn, '', 2, target)
        finally:
            conn.set_progress_handler(None, 0)
        assert [row[0] for row in page] == [2003, 2001]
        assert page[0][4:] == (1, True)
        assert page[1][4:] == (0, True)
        assert [(row[0], row[5]) for row in _pending_page(conn, "", 3, target)] == [(2003, True), (2001, True), (2002, True)]
        assert steps[0] < 20000
        conn.execute("DELETE FROM inbox_outbox_timeout_pending WHERE event_id=2003")
        assert conn.execute("SELECT is_timeout FROM inbox_outbox_bound_pending WHERE event_id=2003").fetchone()[0] == 0
        conn.execute("DELETE FROM inbox_outbox_destinations WHERE event_id=2003")
        assert conn.execute("SELECT is_timeout FROM inbox_outbox_unbound_pending WHERE event_id=2003").fetchone()[0] == 0


def test_bound_delivery_index_installed_for_existing_triggers(tmp_path):
    from agentbus.task_outbox import _ensure_pending_destinations

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        store._conn.execute('DROP INDEX inbox_outbox_bound_pending_delivery')
        _ensure_pending_destinations(store._conn)
        plan = store._conn.execute(
            'EXPLAIN QUERY PLAN DELETE FROM inbox_outbox_bound_pending WHERE event_id=? AND recipient=?',
            (1, 'codex'),
        ).fetchall()
        assert any('inbox_outbox_bound_pending_delivery' in row[3] for row in plan)

@pytest.mark.parametrize('table', ['bound', 'unbound'])
def test_missing_pending_destination_table_is_rebuilt(tmp_path, table):
    from agentbus.task_outbox import _ensure_pending_destinations

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        store._conn.execute("INSERT INTO inbox_outbox(event_id,recipient,envelope_json) VALUES(1,'codex','{}')")
        if table == 'bound':
            store._conn.execute("INSERT INTO inbox_outbox_destinations(event_id,recipient,inbox_path) VALUES(1,'codex','/inbox')")
        store._conn.execute(f'DROP TABLE inbox_outbox_{table}_pending')
        _ensure_pending_destinations(store._conn)
        assert [tuple(row) for row in store._conn.execute(f'SELECT event_id,recipient FROM inbox_outbox_{table}_pending')] == [(1, 'codex')]


def test_route_pending_recipient_only_filters_before_limit(tmp_path):
    path = tmp_path / 'inbox.db'
    with TaskInbox(path, workspace=tmp_path), EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy'), ('factory', 'agy')])
        publish(store, 'other', recipient='codex')
        target = publish(store, 'target', recipient='factory')
        assert route_pending(store._conn, path, workspace=tmp_path, limit=1, recipient='factory') == 1
        rows = store._conn.execute('SELECT recipient,state FROM inbox_outbox ORDER BY event_id').fetchall()
        assert [tuple(row) for row in rows] == [('codex', 'PENDING'), ('factory', 'DELIVERED')]
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert [task['event_id'] for task in inbox.list_tasks()] == [target.event_id]


def test_resume_inbox_rejects_nested_workspace_and_accepts_new_local_path(tmp_path):
    from types import SimpleNamespace
    from agentbus.task_outbox import _resume_wait_inbox

    local = SimpleNamespace(intake_hint={"mode": "task_inbox", "inbox_path": ".agentbus/new.db"})
    assert _resume_wait_inbox(local, tmp_path) == tmp_path / ".agentbus/new.db"
    nested = tmp_path / "nested" / ".agentbus"
    nested.mkdir(parents=True)
    local.intake_hint["inbox_path"] = "nested/.agentbus/inbox.db"
    with pytest.raises(ValueError):
        _resume_wait_inbox(local, tmp_path)


def test_resume_inbox_rejects_symlink_loop(tmp_path):
    from types import SimpleNamespace
    from agentbus.task_outbox import _resume_wait_inbox

    from test_runner_task_inbox import _symlink_or_skip

    _symlink_or_skip(tmp_path / 'loop', 'loop', target_is_directory=True)
    wait = SimpleNamespace(intake_hint={'mode': 'task_inbox', 'inbox_path': 'loop/inbox.db'})
    with pytest.raises(ValueError, match='invalid resume inbox'):
        _resume_wait_inbox(wait, tmp_path)
    wait.intake_hint['inbox_path'] = 'missing/parent/inbox.db'
    assert _resume_wait_inbox(wait, tmp_path) == tmp_path / 'missing/parent/inbox.db'


@pytest.mark.parametrize("start_at_bound", [False, True])
def test_resume_stale_receipt_free_binding_recovers_when_only_destination_runs(tmp_path, start_at_bound):
    a, b = tmp_path / "a.db", tmp_path / "b.db"
    with TaskInbox(a, workspace=tmp_path):
        pass
    _save_inbox_wait(tmp_path, "recover", b)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=_resume_payload("recover"), skip_rbac=True, skip_intercept=True)
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)", (event.event_id, "codex", str(a)))
        store._conn.commit()
        delivered = route_pending(store._conn, a if start_at_bound else b, workspace=tmp_path)
        delivered += route_pending(store._conn, b, workspace=tmp_path)
        assert delivered == 1
        assert _bindings(store, event.event_id) == [str(b)]
        for path, expected in ((a, 0), (b, 1)):
            with TaskInbox(path, workspace=tmp_path) as inbox:
                receipts = inbox._conn.execute(
                    "SELECT count(*) FROM task_inbox WHERE event_id=? AND recipient=?",
                    (event.event_id, "codex"),
                ).fetchone()[0]
                assert receipts == expected


def test_resume_keeps_binding_when_previous_inbox_is_missing(tmp_path):
    a, b = tmp_path / "missing.db", tmp_path / "replacement.db"
    _save_inbox_wait(tmp_path, "recover-missing", b)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=_resume_payload("recover-missing"), skip_rbac=True, skip_intercept=True)
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(?,?,?)", (event.event_id, "codex", str(a)))
        store._conn.commit()
        assert route_pending(store._conn, b, workspace=tmp_path) == 0
        assert _bindings(store, event.event_id) == [str(a)]
        with TaskInbox(b, workspace=tmp_path) as inbox:
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0


def test_targeted_resume_does_not_overtake_paused_recipient(tmp_path):
    path = tmp_path / 'inbox.db'
    _save_inbox_wait(tmp_path, 'ordered', path)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        first = publish(store, 'first')
        older = publish(store, 'older paused')
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        resume, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                  payload=_resume_payload('ordered'), skip_rbac=True, skip_intercept=True)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim('codex', 'worker')
            assert claim and claim.event_id == first.event_id
            assert inbox.complete(claim)
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1,
                             event_id=resume.event_id, recipient='codex') == 0
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim('codex', 'worker')
            assert claim and claim.event_id == older.event_id
            assert inbox.complete(claim)
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1,
                             event_id=resume.event_id, recipient='codex') == 1


def test_receipt_probe_finds_restore_completion_without_inbox_table(tmp_path):
    path = tmp_path / 'completion.db'
    with sqlite3.connect(path) as conn:
        conn.execute('CREATE TABLE task_restore_completions(event_id INTEGER, recipient TEXT)')
        conn.execute("INSERT INTO task_restore_completions VALUES (7, 'codex')")
    assert task_outbox._inbox_may_hold_receipt(path, 7, 'codex')
    assert not task_outbox._inbox_may_hold_receipt(path, 7, 'agy')


def test_quarantine_retry_cleanup_rolls_back_together(tmp_path):
    conn = sqlite3.connect(tmp_path / 'source.db', isolation_level=None)
    try:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, envelope_json TEXT, state TEXT);
            CREATE TABLE inbox_outbox_backpressure(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_wait_retries(event_id INTEGER, recipient TEXT, attempts INTEGER);
            CREATE TABLE inbox_outbox_quarantine(event_id INTEGER, recipient TEXT, envelope_json TEXT, envelope_digest TEXT, resolution TEXT);
            CREATE TABLE inbox_outbox_audit(event_id INTEGER, recipient TEXT, actor TEXT, operation TEXT, reason TEXT);
            INSERT INTO inbox_outbox VALUES (1, 'codex', '{}', 'PENDING');
            INSERT INTO inbox_outbox_wait_retries VALUES (1, 'codex', 3);
            CREATE TRIGGER stop_retry_delete BEFORE DELETE ON inbox_outbox_wait_retries BEGIN SELECT RAISE(ABORT, 'stop'); END;
        """)
        with pytest.raises(sqlite3.IntegrityError, match="stop"):
            task_outbox._quarantine_delivery(conn, 1, 'codex', '{}', '{}', 'digest', 'missing')
        assert conn.execute('SELECT state FROM inbox_outbox').fetchone()[0] == 'PENDING'
        assert conn.execute('SELECT attempts FROM inbox_outbox_wait_retries').fetchone()[0] == 3
        assert conn.execute('SELECT COUNT(*) FROM inbox_outbox_quarantine').fetchone()[0] == 0
        conn.execute('DROP TRIGGER stop_retry_delete')
        assert task_outbox._quarantine_delivery(conn, 1, 'codex', '{}', '{}', 'digest', 'missing')
        assert conn.execute('SELECT state FROM inbox_outbox').fetchone()[0] == 'QUARANTINED_DETACHED'
        assert conn.execute('SELECT COUNT(*) FROM inbox_outbox_wait_retries').fetchone()[0] == 0
        assert conn.execute('SELECT resolution FROM inbox_outbox_quarantine').fetchone()[0] == 'OPEN'
    finally:
        conn.close()


def test_resume_mismatch_quarantine_clears_wait_retry(tmp_path):
    from agentbus.runner.wait_store import WaitStore

    path = tmp_path / "resume.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=_resume_payload("w_mismatch"), skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        wait = _save_inbox_wait(tmp_path, "w_mismatch", path)
        wait.producer_id = "factory"
        WaitStore(tmp_path).save(wait)
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0] == "QUARANTINED_DETACHED"
        assert store._conn.execute("SELECT 1 FROM inbox_outbox_wait_retries WHERE event_id=?", (event.event_id,)).fetchone() is None
        assert store._conn.execute("SELECT reason FROM inbox_outbox_audit WHERE event_id=? AND operation='quarantine'", (event.event_id,)).fetchone()[0] == "resume_wait_recipient_mismatch"


@pytest.mark.parametrize("recovery", [False, True])
def test_resume_ack_clears_retry_atomically(tmp_path, recovery):
    from agentbus.runner.wait_store import WaitStore

    path = tmp_path / "resume.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload=_resume_payload("w_retry"), skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        _save_inbox_wait(tmp_path, "w_retry", path)
        if recovery:
            assert route_pending(store._conn, path, workspace=tmp_path) == 1
            store._conn.execute("UPDATE inbox_outbox SET state='PENDING',envelope_digest=NULL WHERE event_id=?", (event.event_id,))
            store._conn.execute("INSERT INTO inbox_outbox_wait_retries VALUES (?, 'codex', 1)", (event.event_id,))
            store._conn.commit()
            WaitStore(tmp_path).path_for("w_retry").unlink()
        store._conn.execute("CREATE TRIGGER reject_retry_delete BEFORE DELETE ON inbox_outbox_wait_retries BEGIN SELECT RAISE(ABORT, 'retry delete'); END")
        store._conn.commit()
        with pytest.raises(sqlite3.IntegrityError, match="retry delete"):
            route_pending(store._conn, path, workspace=tmp_path)
        assert store._conn.execute("SELECT state FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0] == "PENDING"
        assert store._conn.execute("SELECT attempts FROM inbox_outbox_wait_retries WHERE event_id=?", (event.event_id,)).fetchone()[0] == 1
        store._conn.execute("DROP TRIGGER reject_retry_delete")
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        assert store._conn.execute("SELECT 1 FROM inbox_outbox_wait_retries WHERE event_id=?", (event.event_id,)).fetchone() is None


def test_pending_legacy_envelope_gets_source_idempotency_keys(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        event = publish(store, 'legacy', idempotency_key='legacy-key')
        store._conn.execute("UPDATE events SET scoped_idempotency_key=?, idempotency_key=? WHERE event_id=?", ("scoped-key", "legacy-key", event.event_id))
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=json_set(envelope_json, '$.idempotency_key', 'scoped-key') WHERE event_id=?", (event.event_id,))
        original = json.loads(store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0])
        assert original["idempotency_key"] != original["signed_idempotency_key"]
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=json_remove(envelope_json, '$.idempotency_key', '$.signed_idempotency_key') WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        install_capture(store._conn, [('codex', 'agy')])
        record = json.loads(store._conn.execute('SELECT envelope_json FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0])
        assert record['signed_idempotency_key'] == original['signed_idempotency_key']
        assert record['idempotency_key'] == original['idempotency_key']


def test_receipt_probe_keeps_binding_when_stat_denied(tmp_path, monkeypatch):
    def denied(_path):
        raise PermissionError('denied')
    monkeypatch.setattr(task_outbox.os, 'lstat', denied)
    assert task_outbox._inbox_may_hold_receipt(tmp_path / 'inbox.db', 1, 'codex')


def test_legacy_enrichment_respects_binding_and_existing_budget(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        bound = publish(store, 'bound', idempotency_key='bound-key')
        unbound = publish(store, 'unbound', idempotency_key='unbound-key')
        store._conn.execute("UPDATE inbox_outbox SET envelope_json=json_remove(envelope_json, '$.idempotency_key', '$.signed_idempotency_key')")
        store._conn.execute('INSERT INTO inbox_outbox_destinations VALUES (?, ?, ?)', (bound.event_id, 'codex', str(tmp_path / 'inbox.db')))
        before = store._conn.execute('SELECT envelope_json FROM inbox_outbox WHERE event_id=?', (bound.event_id,)).fetchone()[0]
        total = store._conn.execute('SELECT sum(length(CAST(envelope_json AS BLOB))) FROM inbox_outbox').fetchone()[0]
        store._conn.commit()
        install_capture(store._conn, [('codex', 'agy')], max_pending_bytes=total)
        assert store._conn.execute('SELECT envelope_json FROM inbox_outbox WHERE event_id=?', (bound.event_id,)).fetchone()[0] == before
        enriched = json.loads(store._conn.execute('SELECT envelope_json FROM inbox_outbox WHERE event_id=?', (unbound.event_id,)).fetchone()[0])
        assert enriched['signed_idempotency_key'] == 'unbound-key'
        with pytest.raises(sqlite3.IntegrityError):
            publish(store, 'over budget')


def test_oversized_resume_runner_quarantines_and_advances(tmp_path):
    path = tmp_path / 'inbox.db'
    _save_inbox_wait(tmp_path, 'invalid', path, runner_id='x' * 501)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        bad, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                               payload=_resume_payload('invalid'), skip_rbac=True, skip_intercept=True)
        good = publish(store, 'next')
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        rows = dict(store._conn.execute('SELECT event_id,state FROM inbox_outbox').fetchall())
        assert rows[bad.event_id] == 'QUARANTINED_DETACHED'
        assert rows[good.event_id] == 'DELIVERED'


@pytest.mark.parametrize('field,value', [('origin_event_id', 999), ('origin_event_id', True), ('chain_key', 'wrong')])
def test_resume_wait_identity_mismatch_is_not_delivered(tmp_path, field, value):
    path = tmp_path / 'resume.db'
    _save_inbox_wait(tmp_path, 'requested', path)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        payload = _resume_payload('requested')
        payload['resume'][field] = value
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute('SELECT state FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0] == 'QUARANTINED_DETACHED'
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks() == []


def test_resume_wait_id_mismatch_is_not_delivered(tmp_path):
    from agentbus.runner.wait_store import WaitStore

    path = tmp_path / 'resume.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload=_resume_payload('requested'), skip_rbac=True, skip_intercept=True)
        _save_inbox_wait(tmp_path, 'different', path)
        waits = WaitStore(tmp_path)
        waits.path_for('requested').write_bytes(waits.path_for('different').read_bytes())
        for _ in range(3):
            assert route_pending(store._conn, path, workspace=tmp_path) == 0
        assert store._conn.execute('SELECT state FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0] == 'QUARANTINED_DETACHED'
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks() == []


def test_resume_intake_threads_high_water_mark(tmp_path, monkeypatch):
    from agentbus.runner.wait_tick import deliver_resume_intake

    with EventStore(tmp_path, auto_prune=False) as store:
        wait, payload, event = _pending_resume_for_intake(store, tmp_path, 'w_cap')
        original = task_outbox.route_pending
        observed = []
        def route(*args, **kwargs):
            observed.append(kwargs['high_water_mark'])
            return original(*args, **kwargs)
        monkeypatch.setattr(task_outbox, 'route_pending', route)
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id,
                              payload=payload, causation_id=1, high_water_mark=7)
        assert observed == [7]


def test_resume_inbox_rejects_existing_directory(tmp_path):
    from types import SimpleNamespace
    from agentbus.task_outbox import _resume_wait_inbox
    wait = SimpleNamespace(intake_hint={"mode": "task_inbox", "inbox_path": "directory"})
    (tmp_path / "directory").mkdir()
    with pytest.raises(ValueError, match="invalid resume inbox"):
        _resume_wait_inbox(wait, tmp_path)


def test_invalid_resume_hint_without_receipt_is_quarantined(tmp_path):
    first = tmp_path / 'first.db'
    wait = _save_inbox_wait(tmp_path, 'w_invalid_uncommitted', '../outside.db')
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload=_resume_payload(wait.wait_id), skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, first, workspace=tmp_path) == 0
        row = store._conn.execute('SELECT state FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()
        assert row[0] == 'QUARANTINED_DETACHED'
        with TaskInbox(first, workspace=tmp_path) as inbox:
            assert inbox.list_tasks() == []


def test_install_capture_validates_missing_inbox_workspace_before_routes(tmp_path):
    nested = tmp_path / 'nested'
    (nested / '.agentbus').mkdir(parents=True)
    outside = tmp_path.parent / (tmp_path.name + '-outside') / 'inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        for invalid in (outside, nested / 'missing' / 'inbox.db'):
            with pytest.raises(ValueError, match='workspace|restore lock domain'):
                install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path, inbox_path=invalid)
            assert not store._conn.execute("SELECT 1 FROM sqlite_master WHERE name='inbox_capture_routes'").fetchone()
            assert not invalid.exists()
        local = tmp_path / 'missing' / 'inbox.db'
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path, inbox_path=local)
        assert not local.exists()
        assert store._conn.execute('SELECT recipient,sender FROM inbox_capture_routes').fetchall()
