"""Development reproductions for Agy's d4523a0 review directions."""

import json
import os
import shutil
import sqlite3
import uuid
from contextlib import closing

import pytest
from click.testing import CliRunner

from agentbus.runner import loop, wait_tick
from agentbus.runner.budget import ChainBudget
from agentbus.runner.intake import read_file_intake
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.source_connection import open_source_connection
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake
from test_durable_wakes import publish, setup
from test_review_direction_64279 import interrupted_turn


@pytest.mark.parametrize("headers", [None, [], {"sla_deadline": "2000-01-01T00:00:00Z"}])
def test_synthetic_intake_ignores_untrusted_event_headers(tmp_path, headers):
    cfg = setup(tmp_path)
    path = tmp_path / ".agentbus/WAKE.hermes.json"
    path.write_text(json.dumps({
        "event_id": 1234, "event": headers,
        "payload": {"from": "agy", "to": "hermes", "summary": "synthetic task"},
    }))
    result = loop.run_once(tmp_path, cfg)
    assert result[0]["status"] == "processed"


@pytest.mark.parametrize("target", [[], {}, 7, True])
def test_malformed_target_does_not_block_later_wakes(tmp_path, target):
    cfg = setup(tmp_path)
    first = publish(tmp_path, "malformed")
    second = publish(tmp_path, "valid")
    path = tmp_path / ".agentbus/WAKE.hermes.json"
    enqueue_wake(path, {"event_id": first, "target": target})
    enqueue_wake(path, {"event_id": second})
    result = loop.run_once(tmp_path, cfg)
    assert result[0]["status"] == "invalid_target"
    assert result[1]["event_id"] == second and result[1]["status"] == "processed"
    assert first not in loop.load_done_ids(loop._done_path(tmp_path, cfg))


def test_legacy_slot_read_error_retains_both_mailbox_lanes(tmp_path, caplog):
    path = tmp_path / "WAKE.json"
    enqueue_wake(path, {"event_id": 1})
    enqueue_wake(path.with_name(path.name + ".legacy"), {"event_id": 2})
    path.mkdir()
    assert [w.event_id for w in read_file_intake(path, set())] == [1, 2]
    assert "legacy wake" in caplog.text


def test_legacy_mailbox_read_error_keeps_primary(tmp_path, monkeypatch, caplog):
    from agentbus.runner import intake

    path = tmp_path / "WAKE.json"
    enqueue_wake(path, {"event_id": 1})
    original = intake.read_mailbox

    def read(candidate, **kwargs):
        if str(candidate).endswith(".legacy"):
            raise OSError("unavailable")
        return original(candidate, **kwargs)

    monkeypatch.setattr(intake, "read_mailbox", read)
    assert [wake.event_id for wake in read_file_intake(path, set())] == [1]
    assert "legacy wake mailbox is unreadable" in caplog.text


def test_synthetic_event_timestamp_is_not_authoritative():
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(1, "test", "a", "b", "test", {}, "wake_file", raw={
        "event": {"timestamp": "2000-01-01T00:00:00Z"},
        "woken_at": "2026-01-01T00:00:00Z",
    })
    assert loop.wake_received_at(wake).year == 2026
    wake.source = "wake_file:store"
    assert loop.wake_received_at(wake).year == 2000


@pytest.mark.parametrize("entry", ["poll", "review_pending"])
def test_expiry_cursor_reopen_error_does_not_break_reads(tmp_path, monkeypatch, entry):
    from test_sla_cursor_consistency import capture

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "MEMORY")
    with EventStore(tmp_path, auto_prune=False) as store:
        ordinary, _ = store.publish(topic="test/routine", producer_id="test",
                                    schema_version="1.0", payload={}, skip_rbac=True)
        store._conn.execute("CREATE TABLE hitl_expiry_notices(event_id INTEGER PRIMARY KEY, schema_version TEXT, payload TEXT)")
        store._conn.execute("INSERT INTO hitl_expiry_notices VALUES(99,'1.0',?)",
                            (json.dumps({"from": "hitl", "to": "codex", "summary": "queued"}),))
        store._set_meta("hitl_expiry_retry_cursor", "7")
        store._conn.commit()
        with closing(open_source_connection(tmp_path)) as other:
            capture(tmp_path, type("Store", (), {"_conn": other})())
        for _ in range(2):
            if entry == "poll":
                assert [e["event_id"] for e in store.poll("test/routine")["events"]] == [ordinary.event_id]
            else:
                assert store.review_pending() == []
            assert store._meta("hitl_expiry_retry_cursor") == "7"
            assert store._conn.execute("SELECT event_id FROM hitl_expiry_notices").fetchone()[0] == 99
            assert not store._conn.in_transaction


@pytest.mark.parametrize("failure", ["wake_sync", "queue_append", "after_append"])
def test_webhook_resume_delivery_retries_until_queue_is_durable(tmp_path, monkeypatch, failure):
    cfg = setup(tmp_path, intake={"mode": "webhook_queue", "runtime": "hermes"})
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait = waits.create(
        runner_id=cfg.runner_id, producer_id="hermes", chain_key=str(origin),
        origin_event_id=origin, predicate=WaitPredicate(from_any=["agy"]),
        reason="development check", timeout_hours=4,
        intake_hint={"mode": "webhook_queue", "runtime": "hermes"},
    )
    queue = tmp_path / ".agentbus/ingress/hermes_wake_queue.jsonl"
    from agentbus import wake_mailbox

    sync = wake_mailbox.sync_directory
    deliver = wait_tick.deliver_resume_intake
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    interrupted_once = []

    def interrupted(path):
        if path == wake.parent and wake.exists() and not interrupted_once:
            interrupted_once.append(True)
            raise OSError("interrupted wake barrier")
        return sync(path)

    def after_append(*args, **kwargs):
        deliver(*args, **kwargs)
        raise OSError("interrupted after queue append")

    with EventStore(tmp_path) as store:
        with monkeypatch.context() as patch:
            if failure == "wake_sync":
                patch.setattr(wake_mailbox, "sync_directory", interrupted)
            elif failure == "queue_append":
                queue.parent.mkdir()
                queue.mkdir()
            else:
                patch.setattr(wait_tick, "deliver_resume_intake", after_append)
            with pytest.raises(OSError):
                wait_tick.fulfill_wait(tmp_path, store, waits, wait,
                                       fulfilled_by=origin, status="ok", reason="matched")
        pending = waits.load(wait.wait_id)
        assert not pending.intake_delivered and pending.status == "fulfilling"
        if failure == "queue_append":
            queue.rmdir()
        # A legacy pre-delivery marker must not be trusted on retry either.
        (waits.waits_dir / f".{wait.wait_id}.intake_done").touch()
        wait_tick.tick_waits(tmp_path, store, waits=waits)
        assert waits.load(wait.wait_id).intake_delivered
    records = [json.loads(line) for line in queue.read_text().splitlines()]
    assert len(records) == 1
    assert records[0]["event_id"] == pending.resume_event_id
    assert records[0]["target"] == cfg.runner_id


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
@pytest.mark.parametrize("phase", [None, "SWAPPED", "CLEANUP"])
@pytest.mark.parametrize("runs_dir", [".agentbus/runs", "custom/artifacts"])
def test_restore_reconciles_matching_checkpoint_without_reexecution(tmp_path, monkeypatch, phase, runs_dir):
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox

    cfg = setup(tmp_path, runs_dir=runs_dir)
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / runs_dir / cfg.runner_id / str(eid) / "turn.json"
    original = checkpoint.read_bytes()
    with EventStore(tmp_path) as store:
        with TaskInbox(tmp_path / "inbox.db"):
            pass
        snapshot = task_backup.backup_paired_databases(store.db_path, tmp_path / "inbox.db", tmp_path / "snapshot")
    advance = task_backup._advance_restore_journal

    def stop(state, journal, new_phase):
        if new_phase == phase:
            raise OSError("interrupted finalization")
        return advance(state, journal, new_phase)

    with monkeypatch.context() as patch:
        if phase:
            patch.setattr(task_backup, "_advance_restore_journal", stop)
        if phase:
            with pytest.raises(OSError, match="finalization"):
                task_backup.restore_paired_databases(tmp_path, tmp_path / "inbox.db", snapshot, actor="op", reason="same event")
        else:
            task_backup.restore_paired_databases(tmp_path, tmp_path / "inbox.db", snapshot, actor="op", reason="same event")
    if phase:
        assert task_backup.recover_interrupted_restore(tmp_path)
    assert checkpoint.read_bytes() == original
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    assert loop.run_once(tmp_path, cfg)[0]["event_id"] == eid
    assert calls == []
    assert eid in loop.load_done_ids(loop._done_path(tmp_path, cfg))


def test_legacy_duplicate_ack_preserves_existing_count(tmp_path):
    path = tmp_path / "budget.json"
    original = b'{"chains":{"17":1}}\n'
    path.write_bytes(original)
    budget = ChainBudget(path, 2, strict=True)
    for _ in range(2):
        with pytest.raises(ValueError, match="explicit reconciliation"):
            budget.record("17", event_id=42, duplicate_ack=True)
        assert path.read_bytes() == original
        assert budget._charged == {}
    assert budget.remaining("17") == 1


def test_modern_duplicate_ack_is_charged_once_after_bookkeeping_crash(tmp_path):
    path = tmp_path / "budget.json"
    budget = ChainBudget(path, 2, strict=True)
    budget.record("17", event_id=42)
    resumed = ChainBudget(path, 2, strict=True)
    assert resumed.record("17", event_id=42, duplicate_ack=True) == 1
    assert resumed.record("17", event_id=43) == 2


def test_legacy_budget_duplicate_ack_real_entrypoint_preserves_count(tmp_path):
    from agentbus.runner.config import runner_state_path

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "legacy accounting recovery")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    assert loop.run_once(tmp_path, cfg)[0]["status"] == "processed"
    loop._done_path(tmp_path, cfg).unlink()
    state = runner_state_path(tmp_path, cfg.runner_id)
    original = json.dumps({"chains": {str(eid): 1}}).encode()
    state.write_bytes(original)
    assert loop.run_once(tmp_path, cfg) == []
    assert state.read_bytes() == original
    assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))


def test_operator_reconciles_signed_workspace_uuid_without_resetting_cursor(tmp_path):
    from agentbus.cli import main
    from agentbus.identity import bootstrap_workspace_identity
    from agentbus.posthog import Cursor, PostHogConfig, PostHogExporter

    trusted = bootstrap_workspace_identity(tmp_path).workspace_id
    state = tmp_path / ".agentbus"
    legacy = str(uuid.uuid4())
    (state / "workspace_id").write_text(legacy + "\n")
    cursor_path = state / "posthog_cursor.json"
    Cursor(workspace_id=legacy, last_event_id=137, delivered_events_total=91).save(cursor_path)
    before = json.loads(cursor_path.read_text())
    result = CliRunner().invoke(main, [
        "doctor", "--workspace", str(tmp_path), "--reconcile-workspace-id",
        "--expected-legacy-id", legacy, "--expected-signed-id", trusted, "--json",
    ])
    assert result.exit_code == 0, result.output
    assert (state / "workspace_id").read_text().strip() == trusted
    assert json.loads(cursor_path.read_text()) == {**before, "workspace_id": trusted}
    with EventStore(tmp_path, auto_prune=False):
        pass
    exporter = PostHogExporter(tmp_path, PostHogConfig("dummy_posthog_key"))
    assert exporter.cursor.last_event_id == 137
    assert exporter.cursor.delivered_events_total == 91
    repeated = CliRunner().invoke(main, [
        "doctor", "--workspace", str(tmp_path), "--reconcile-workspace-id",
        "--expected-legacy-id", legacy, "--expected-signed-id", trusted, "--json",
    ])
    assert repeated.exit_code == 0, repeated.output
    assert json.loads(cursor_path.read_text()) == {**before, "workspace_id": trusted}


@pytest.mark.skipif(os.name != "posix", reason="POSIX synthetic crash fixture")
def test_parent_resume_refuses_replaced_fixture_store(tmp_path):
    from experiments.inbox_shadow import fixture, simulate

    root = fixture.create_private_root(base=tmp_path)
    try:
        data = fixture.create_split_store_fixture(root, run_token="changeme")
        replacement = root / "replacement.db"
        shutil.copyfile(data.shadow_db, replacement)
        replacement.chmod(0o644)
        os.replace(replacement, data.shadow_db)
        before = data.shadow_db.read_bytes(), data.shadow_db.stat().st_mode
        with pytest.raises(Exception, match="identity"):
            simulate.resume(data)
        assert (data.shadow_db.read_bytes(), data.shadow_db.stat().st_mode) == before
    finally:
        fixture.cleanup_owned_root(root)


@pytest.mark.parametrize("boundary", ["post_shadow_commit_pre_source_ack", "post_ack"])
def test_crash_checks_reject_missing_committed_source_row(tmp_path, boundary):
    from types import SimpleNamespace
    from experiments.inbox_shadow.simulate import _contains_crash_state

    state = {"event_ids": [], "shadow_keys": ["302:worker"],
             "outbox_by_key": {"302:worker": "PENDING" if boundary != "post_ack" else "ACKNOWLEDGED"}}
    assert not _contains_crash_state(SimpleNamespace(recipient="worker"),
                                     before=state, event_id=302, boundary=boundary)["ok"]


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_runner_recovers_matching_preupgrade_quarantined_checkpoint(tmp_path, monkeypatch):
    import hashlib

    cfg = setup(tmp_path)
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    body = checkpoint.read_bytes()
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-legacy"
    (archive / "0").mkdir(parents=True)
    checkpoint.rename(archive / "0/turn.json")
    (archive / "manifest.json").write_text(json.dumps({"paths": [
        {"path": str(checkpoint), "sha256": hashlib.sha256(body).hexdigest()},
    ]}))
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    assert loop.run_once(tmp_path, cfg)[0]["event_id"] == eid
    assert calls == []
    assert eid in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    assert (archive / "0/turn.json").read_bytes() == body


@pytest.mark.parametrize("failure", ["cursor", "identity"])
def test_workspace_identity_reconciliation_recovers_interrupted_pair(tmp_path, monkeypatch, failure):
    from agentbus import workspace_identity as identity
    from agentbus.identity import bootstrap_workspace_identity
    from agentbus.posthog import Cursor

    trusted = bootstrap_workspace_identity(tmp_path).workspace_id
    legacy = str(uuid.uuid4())
    target = tmp_path / ".agentbus/workspace_id"
    target.write_text(legacy + "\n")
    cursor_path = target.parent / "posthog_cursor.json"
    Cursor(workspace_id=legacy, last_event_id=137, delivered_events_total=91).save(cursor_path)
    original = json.loads(cursor_path.read_text())
    replace = identity._replace_workspace_id

    def interrupt(path, value):
        if failure == "identity":
            replace(path, value)
        raise OSError("interrupted identity repair")

    with monkeypatch.context() as patch:
        patch.setattr(identity, "_replace_workspace_id", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            identity.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    with pytest.raises(ValueError, match="reconciliation interrupted"):
        identity.ensure_workspace_id(tmp_path)
    identity.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert identity.ensure_workspace_id(tmp_path) == trusted
    assert json.loads(cursor_path.read_text()) == {**original, "workspace_id": trusted}


@pytest.mark.parametrize("conflict", ["signed_id", "legacy_id", "cursor", "signature"])
def test_workspace_identity_reconciliation_refuses_unverified_binding(tmp_path, conflict):
    from agentbus.identity import bootstrap_workspace_identity
    from agentbus.posthog import Cursor
    from agentbus.workspace_identity import reconcile_workspace_id

    trusted = bootstrap_workspace_identity(tmp_path).workspace_id
    state = tmp_path / ".agentbus"
    legacy = str(uuid.uuid4())
    (state / "workspace_id").write_text(legacy + "\n")
    Cursor(workspace_id=legacy if conflict != "cursor" else str(uuid.uuid4()),
           last_event_id=137).save(state / "posthog_cursor.json")
    if conflict == "signature":
        policy = state / "identity/policy.json"
        body = json.loads(policy.read_text())
        body["signature"] = "A" + body["signature"][1:] if body["signature"][0] != "A" else "B" + body["signature"][1:]
        policy.write_text(json.dumps(body))
    before = {path: path.read_bytes() for path in (state / "workspace_id", state / "posthog_cursor.json")}
    with pytest.raises((ValueError, RuntimeError), match="signature" if conflict == "signature" else None):
        reconcile_workspace_id(
            tmp_path, expected_legacy_id=legacy if conflict != "legacy_id" else str(uuid.uuid4()),
            expected_signed_id=trusted if conflict != "signed_id" else str(uuid.uuid4()),
        )
    assert {path: path.read_bytes() for path in before} == before


@pytest.mark.parametrize("locked,requested,responded,expected", [
    (False, -2, -1, False), (True, 0, 1, False),
    (False, -1, 0, False), (False, 0, 1, True),
])
def test_ttl_validator_rejects_early_unlock_and_late_lock(locked, requested, responded, expected):
    from datetime import datetime, timedelta, timezone
    from factory_validate import ttl_expiry_observed

    expiry = datetime.now(timezone.utc)
    observations = [{
        "locked": locked,
        "requested_at": (expiry + timedelta(seconds=requested)).isoformat(),
        "responded_at": (expiry + timedelta(seconds=responded)).isoformat(),
    }]
    assert ttl_expiry_observed(observations, expiry) is expected


def test_ttl_validator_accepts_straddling_only_after_a_fresh_sample():
    from datetime import datetime, timedelta, timezone
    from factory_validate import ttl_expiry_observed

    expiry = datetime.now(timezone.utc)
    observations = [
        {"locked": False, "requested_at": (expiry - timedelta(seconds=1)).isoformat(),
         "responded_at": expiry.isoformat()},
        {"locked": False, "requested_at": expiry.isoformat(), "responded_at": expiry.isoformat()},
    ]
    assert ttl_expiry_observed(observations, expiry)


@pytest.mark.skipif(os.name != "posix", reason="POSIX synthetic crash fixture")
def test_simulation_final_manifest_detects_lost_committed_source(tmp_path, monkeypatch):
    from experiments.inbox_shadow import fixture, simulate

    root = fixture.create_private_root(base=tmp_path)
    try:
        data = fixture.create_split_store_fixture(root, run_token="direction-64297-final")
        snapshot = simulate.state_snapshot
        calls = 0

        def lose_source_at_final_read(current):
            nonlocal calls
            calls += 1
            if calls == len(data.boundaries) * 3 + 1:
                with closing(sqlite3.connect(data.source_db)) as connection:
                    connection.execute("DELETE FROM events WHERE event_id=301")
                    connection.commit()
            return snapshot(current)

        monkeypatch.setattr(simulate, "state_snapshot", lose_source_at_final_read)
        result = simulate.run_simulation(data)
        checks = {item["name"]: item for item in result["verification"]["checks"]}
        assert checks["final_source_ids_equal_manifest"]["ok"] is False
        assert result["verification"]["ok"] is False
        assert result["observed_keys"] == sorted(data.expected_committed_keys)
    finally:
        fixture.cleanup_owned_root(root)


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_runner_refuses_replay_when_matching_archived_checkpoint_is_missing(tmp_path, monkeypatch, caplog):
    import hashlib

    cfg = setup(tmp_path)
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    body = checkpoint.read_bytes()
    checkpoint.unlink()
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-lost"
    archive.mkdir(parents=True)
    (archive / "manifest.json").write_text(json.dumps({"paths": [
        {"path": str(checkpoint), "sha256": hashlib.sha256(body).hexdigest()},
    ]}))
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    with caplog.at_level("ERROR"):
        results = loop.run_once(tmp_path, cfg)
    assert calls == []
    assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    assert not checkpoint.exists()
    assert all(r.get("event_id") != eid for r in results)
    assert "archived runner checkpoint is missing" in caplog.text


@pytest.mark.parametrize("control", ["unrelated", "relocated"])
def test_missing_archived_entry_controls(tmp_path, control):
    import hashlib
    from dataclasses import asdict

    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(9, "topic", "a", "b", "summary", {}, "resume")
    checkpoint = tmp_path / ".agentbus/runs/runner/9/turn.json"
    saved = {"runner_id": "runner", "workspace_id": "workspace", "wake_digest": loop._wake_digest(wake),
             "wake": asdict(wake), "result": {"status": "ok", "summary": "done"}, "scan_from_event_id": 0}
    body = json.dumps(saved).encode()
    digest = hashlib.sha256(body).hexdigest()
    lost = tmp_path / ".agentbus/quarantine/runner-checkpoints-a"
    lost.mkdir(parents=True)
    other = tmp_path / ".agentbus/runs/runner/8/turn.json"
    (lost / "manifest.json").write_text(json.dumps({"paths": [
        {"path": str(other if control == "unrelated" else checkpoint), "sha256": digest},
    ]}))
    if control == "relocated":
        # A rolled-back archive whose checkpoint was re-quarantined intact later.
        intact = tmp_path / ".agentbus/quarantine/runner-checkpoints-b"
        (intact / "0").mkdir(parents=True)
        (intact / "0/turn.json").write_bytes(body)
        (intact / "manifest.json").write_text(json.dumps({"paths": [{"path": str(checkpoint), "sha256": digest}]}))
    loop._recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "runner")
    if control == "unrelated":
        assert not checkpoint.exists()
    else:
        assert json.loads(checkpoint.read_text()) == saved
