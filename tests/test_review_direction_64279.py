"""Development reproductions for Agy's d499b21 review directions."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from agentbus.runner import loop
from agentbus.runner.types import TurnResult
from agentbus.runner.wait_store import WaitPredicate, WaitRegistration
from agentbus.runner.wait_tick import deliver_resume_intake
from agentbus.wake_mailbox import enqueue_wake, read_mailbox
from test_durable_wakes import publish, setup


def wait_for(**hint):
    return WaitRegistration(
        wait_id="directed", runner_id="durable-test", producer_id="hermes",
        origin_event_id=1, chain_key="1", suspended_at="2026-11-23T00:00:00Z",
        timeout_at="2026-11-24T00:00:00Z", reason="test", predicate=WaitPredicate(),
        intake_hint={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json", **hint},
    )


def deliver(workspace, wait):
    deliver_resume_intake(
        workspace, wait, resume_event_id=2, causation_id=1,
        payload={"from": "agentbus", "to": "hermes", "summary": "resume"},
    )


@pytest.mark.parametrize("explicit", [True, False, None])
def test_explicit_wake_path_provenance_limits_runtime_fallback(tmp_path, explicit):
    hint = {"runtime": "worker-a"}
    if explicit is not None:
        hint["explicit_wake_file"] = explicit
    deliver(tmp_path, wait_for(**hint))
    assert (tmp_path / ".agentbus/WAKE.hermes.json").is_file()
    assert (tmp_path / ".agentbus/WAKE.worker-a.json").exists() is (explicit is not True)


@pytest.mark.parametrize("explicit", [True, False])
def test_intake_hint_records_path_provenance(tmp_path, explicit):
    cfg = setup(tmp_path, intake={
        "mode": "wake_file", "runtime": "worker-a",
        **({"wake_file": ".agentbus/WAKE.hermes.json"} if explicit else {}),
    })
    assert loop._intake_hint(cfg)["explicit_wake_file"] is explicit


def test_file_only_resume_does_not_touch_unavailable_queue(tmp_path):
    ingress = tmp_path / ".agentbus/ingress"
    ingress.parent.mkdir()
    ingress.write_text("not a directory")
    deliver(tmp_path, wait_for())
    assert [r["event_id"] for r in read_mailbox(tmp_path / ".agentbus/WAKE.hermes.json")] == [2]


def test_target_filters_foreign_runner_even_with_shared_alias(tmp_path, monkeypatch):
    cfg = setup(tmp_path, producer_id="other", accept_to=["hermes", "other"])
    eid = publish(tmp_path, "foreign targeted resume")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid, "target": "hermes"})
    seen = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: seen.append(True))
    assert loop.run_once(tmp_path, cfg)[0]["status"] == "foreign_target"
    assert seen == []
    assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))


@pytest.mark.parametrize("location", ["legacy", "mailbox", "resume"])
def test_deep_json_is_quarantined_without_blocking(tmp_path, location):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "valid task")
    path = tmp_path / ".agentbus/WAKE.hermes.json"
    enqueue_wake(path, {"event_id": eid})
    depth = max(10000, sys.getrecursionlimit() + 100)
    raw = b"[" * depth + b"0" + b"]" * depth
    with pytest.raises(RecursionError):
        json.loads(raw)
    damaged = (Path(str(path) + ".d") / f"{eid + 1:020d}.json") if location == "mailbox" else path
    damaged.write_bytes(raw)
    if location == "resume":
        (Path(str(path) + ".d") / f"{eid:020d}.json").unlink()
        deliver(tmp_path, wait_for())
        assert [r["event_id"] for r in read_mailbox(path)] == [2]
        assert json.loads(path.read_text())["event_id"] == 2
    else:
        assert [r["event_id"] for r in loop.run_once(tmp_path, cfg)] == [eid]
    suffix = ".corrupt-" if location == "mailbox" else ".invalid-"
    assert damaged.with_name(damaged.name + suffix + hashlib.sha256(raw).hexdigest()).read_bytes() == raw


def interrupted_turn(workspace, cfg, monkeypatch):
    eid = publish(workspace, "one execution")
    enqueue_wake(workspace / ".agentbus/WAKE.hermes.json", {"event_id": eid})

    class Adapter:
        def start_turn(self, *args, **kwargs):
            return TurnResult(summary="recorded", suppress_ack=True)

    def interrupted(*args, **kwargs):
        raise OSError("post-turn accounting interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
        patch.setattr(loop.ChainBudget, "record", interrupted)
        with pytest.raises(OSError, match="accounting interrupted"):
            loop.run_once(workspace, cfg)
    return eid


@pytest.mark.parametrize("field", ["workspace_id", "wake_digest", "from_agent", "topic", "causation_id", "payload", "legacy"])
def test_checkpoint_identity_mismatch_never_adopts_or_executes(tmp_path, monkeypatch, field):
    cfg = setup(tmp_path)
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    saved = json.loads(checkpoint.read_text())
    if field == "legacy":
        for key in ("workspace_id", "wake_digest"):
            saved.pop(key, None)
    elif field in {"workspace_id", "wake_digest"}:
        saved[field] = "wrong"
    else:
        saved["wake"][field] = {"summary": "different"} if field == "payload" else "wrong"
    checkpoint.write_text(json.dumps(saved))
    seen = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: seen.append(True))
    assert loop.run_once(tmp_path, cfg) == []
    assert seen == []
    assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))


@pytest.mark.parametrize("runs_dir", [".agentbus/runs", "custom/artifacts"])
@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_paired_restore_quarantines_custom_and_default_checkpoints(tmp_path, monkeypatch, runs_dir):
    from agentbus.store import EventStore
    from agentbus.task_backup import backup_paired_databases, restore_paired_databases
    from agentbus.task_inbox import TaskInbox

    cfg = setup(tmp_path, runs_dir=runs_dir)
    with EventStore(tmp_path) as store:
        with TaskInbox(tmp_path / "inbox.db"):
            pass
        snapshot = backup_paired_databases(store.db_path, tmp_path / "inbox.db", tmp_path / "snapshot")
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / runs_dir / cfg.runner_id / str(eid) / "turn.json"
    original = checkpoint.read_bytes()
    restore_paired_databases(tmp_path, tmp_path / "inbox.db", snapshot, actor="op", reason="directed")
    assert not checkpoint.exists()
    archived = list((tmp_path / ".agentbus/quarantine").rglob("turn.json"))
    assert len(archived) == 1 and archived[0].read_bytes() == original


def test_sla_expiry_between_turns_is_escalated_before_adapter(tmp_path, monkeypatch, sla_expiry_test_authorization):
    from agentbus.store import EventStore
    from agentbus import store as store_module
    from agentbus.runner.config import runner_state_path

    cfg = setup(tmp_path)
    ids = [publish(tmp_path, f"turn {n}") for n in range(2)]
    for eid in ids:
        enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    from datetime import datetime, timedelta, timezone
    start = datetime.now(timezone.utc)
    clock = [start]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz)

    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute(
            "UPDATE events SET sla_timeout_minutes=1, sla_deadline=?, sla_cleared=0 WHERE event_id=?",
            ((start + timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"), ids[1]),
        )
        store._conn.commit()
    monkeypatch.setattr(loop, "datetime", Clock)
    monkeypatch.setattr(store_module, "datetime", Clock)
    seen = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            clock[0] = start + timedelta(seconds=31)
            return TurnResult(summary="finished", suppress_ack=True)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    with sla_expiry_test_authorization():
        loop.run_once(tmp_path, cfg)
    assert seen == ids[:1]
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(ids[1]).status == "TIMEOUT_FAILED"
        notices = store.poll("okf/dead-letter")["events"]
        assert any(e["payload"].get("original_event_id") == ids[1] for e in notices)
    state = json.loads(runner_state_path(tmp_path, cfg.runner_id).read_text())
    assert ids[1] not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    assert str(ids[1]) not in state.get("chains", {})


def test_offline_identity_roundtrip_preserves_existing_workspace(tmp_path):
    from agentbus.ceremony import (
        export_policy_request, generate_offline_root, import_signed_policy,
        initialize_offline_identity, sign_policy_request,
    )
    from agentbus.store import EventStore

    workspace = tmp_path / "workspace"
    with EventStore(workspace):
        pass
    original = (workspace / ".agentbus/workspace_id").read_text().strip()
    generate_offline_root(tmp_path / "offline/key", tmp_path / "offline/root.json")
    state = initialize_offline_identity(workspace, tmp_path / "offline/root.json")
    assert state["workspace_id"] == original
    export_policy_request(workspace, tmp_path / "request.json")
    sign_policy_request(tmp_path / "request.json", tmp_path / "offline/key", tmp_path / "bundle.json")
    import_signed_policy(workspace, tmp_path / "bundle.json")
    with EventStore(workspace) as store:
        assert store.latest_event_id() == 0
    from agentbus.identity import load_trust_state

    assert load_trust_state(workspace).workspace_id == original
    assert (workspace / ".agentbus/workspace_id").read_text().strip() == original


def test_mcp_initialization_timeout_stops_real_child(tmp_path, monkeypatch):
    import factory_validate

    client = factory_validate.MCPClient(tmp_path)
    spawn = subprocess.Popen
    children = []

    def sleeper(*args, **kwargs):
        child = spawn(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        children.append(child)
        return child

    read = client._read_response
    monkeypatch.setattr(factory_validate.subprocess, "Popen", sleeper)
    monkeypatch.setattr(client, "_read_response", lambda: read(timeout_seconds=0.02))
    try:
        with pytest.raises(TimeoutError, match="MCP response deadline"):
            client.start()
        assert children[0].poll() is not None
        assert client._reader is not None and not client._reader.is_alive()
    finally:
        client.stop()


@pytest.mark.parametrize("interruption", ["after_quarantine", "quarantine_barrier"])
@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_restore_rollback_returns_checkpoint_without_repeating_turn(tmp_path, monkeypatch, interruption):
    from agentbus import task_backup
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    cfg = setup(tmp_path)
    with EventStore(tmp_path) as store:
        with TaskInbox(tmp_path / "inbox.db"):
            pass
        snapshot = task_backup.backup_paired_databases(store.db_path, tmp_path / "inbox.db", tmp_path / "snapshot")
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    original = checkpoint.read_bytes()
    advance = task_backup._advance_restore_journal
    sync = task_backup._fsync_directory

    def interrupted_advance(state, journal, phase):
        if phase == "SWAPPING":
            raise OSError("interrupted before swap")
        return advance(state, journal, phase)

    def interrupted_barrier(path):
        if not checkpoint.exists() and path == checkpoint.parent:
            raise OSError("interrupted quarantine sync")
        return sync(path)

    with monkeypatch.context() as patch:
        if interruption == "after_quarantine":
            patch.setattr(task_backup, "_advance_restore_journal", interrupted_advance)
        else:
            patch.setattr(task_backup, "_fsync_directory", interrupted_barrier)
        with pytest.raises(OSError, match="interrupted"):
            task_backup.restore_paired_databases(tmp_path, tmp_path / "inbox.db", snapshot, actor="op", reason="test")
    assert not checkpoint.exists()
    assert task_backup.recover_interrupted_restore(tmp_path, tmp_path / "inbox.db")
    assert checkpoint.read_bytes() == original
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    rows = loop.run_once(tmp_path, cfg)
    assert rows[0]["event_id"] == eid and rows[0]["status"] == "processed"
    assert eid in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    assert calls == []


def test_standalone_directory_retries_parent_barrier(tmp_path, monkeypatch):
    from agentbus import wake_mailbox

    path = tmp_path / "unmarked/WAKE.json"
    sync = wake_mailbox.sync_directory
    attempts = []

    def interrupted(directory):
        if directory == path.parent:
            attempts.append(directory)
            if len(attempts) == 1:
                raise OSError("uncertain standalone directory entry")
        return sync(directory)

    monkeypatch.setattr(wake_mailbox, "sync_directory", interrupted)
    with pytest.raises(OSError, match="uncertain standalone"):
        enqueue_wake(path, {"event_id": 1})
    enqueue_wake(path, {"event_id": 1})
    assert len(attempts) == 2
    assert read_mailbox(path) == [{"event_id": 1}]


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_cross_workspace_restore_runs_imported_same_id_not_stale_outcome(tmp_path, monkeypatch):
    from agentbus.store import EventStore
    from agentbus.task_backup import backup_paired_databases, restore_paired_databases
    from agentbus.task_inbox import TaskInbox

    source, destination = tmp_path / "source", tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    setup(source)
    imported_id = publish(source, "imported distinct task")
    with EventStore(source) as store:
        with TaskInbox(source / "inbox.db"):
            pass
        snapshot = backup_paired_databases(store.db_path, source / "inbox.db", tmp_path / "snapshot")
    cfg = setup(destination)
    with EventStore(destination):
        with TaskInbox(destination / "inbox.db"):
            pass
    original_id = interrupted_turn(destination, cfg, monkeypatch)
    assert imported_id == original_id
    restore_paired_databases(
        destination, destination / "inbox.db", snapshot, actor="op", reason="cross-workspace",
        allow_cross_workspace_restore=True,
    )
    seen = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append((wake.event_id, wake.summary))
            return TurnResult(summary="completed", suppress_ack=True)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    loop.run_once(destination, cfg)
    assert seen == [(imported_id, "imported distinct task")]


def test_checkpoint_root_registration_failure_precedes_adapter_effects(tmp_path, monkeypatch):
    cfg = setup(tmp_path, runs_dir="custom/artifacts")
    eid = publish(tmp_path, "must not execute without discoverable checkpoint")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    calls = []

    def unavailable(*args, **kwargs):
        raise OSError("checkpoint root registry unavailable")

    monkeypatch.setattr(loop, "_register_checkpoint_root", unavailable)
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    with pytest.raises(OSError, match="registry unavailable"):
        loop.run_once(tmp_path, cfg)
    assert calls == []
