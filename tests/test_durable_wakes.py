"""Real Go worker / Python runner development regressions for mission 64202."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import yaml

from agentbus.runner.config import load_runner_config
from agentbus.runner.loop import run_once
from agentbus.runner.types import TurnResult
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake, read_mailbox


@pytest.fixture(scope="module")
def worker_binary():
    root = Path(__file__).resolve().parents[1]
    binary = root / "go-core/bin/agentbus-go-worker"
    go = os.environ.get("AGENTBUS_TEST_GO", "go")
    if not shutil.which(go):
        if os.environ.get("AGENTBUS_REQUIRE_GO_WORKER") == "1":
            pytest.fail("Go toolchain required for durable wake integration tests")
        pytest.skip("Go toolchain unavailable, as for existing worker integration tests")
    subprocess.run(
        [go, "build", "-o", str(binary), "./cmd/agentbus-go-worker"],
        cwd=root / "go-core", check=True, capture_output=True, text=True, timeout=120,
    )
    return binary


def setup(workspace, *, topics=("okf/handoff",), **runner_overrides):
    ab = workspace / ".agentbus"
    ab.mkdir(exist_ok=True)
    worker = {
        "worker_id": "test-hermes", "producer_id": "hermes", "role": "hermes",
        "cursor_path": ".agentbus/test.cursor",
        "state_path": ".agentbus/test.state.json",
        "subscribe": [{"topic": t, "from": ["agy"], "to": ["hermes"]}
                      for t in topics],
        "on_task": [{"write": {"path": ".agentbus/WAKE.hermes.json"}}],
    }
    (ab / "worker.yaml").write_text(yaml.safe_dump(worker))
    runner = {
        "runner_id": "durable-test", "producer_id": "hermes",
        "intake": {"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
        "accept_to": ["hermes"], "adapter": {"type": "echo"},
    }
    runner.update(runner_overrides)
    path = workspace / "runner.yaml"
    path.write_text(yaml.safe_dump(runner))
    return load_runner_config(path)


def dispatch(binary, workspace, *, check=True):
    return subprocess.run(
        [str(binary), "-workspace", str(workspace), "-cmd", "once"],
        capture_output=True, text=True, check=check, timeout=30,
    )


def publish(workspace, summary, **kwargs):
    with EventStore(workspace) as store:
        event, _ = store.publish(
            topic=kwargs.pop("topic", "okf/handoff"),
            producer_id=kwargs.pop("producer_id", "agy"), schema_version="1.0",
            payload={"from": kwargs.pop("frm", "agy"),
                     "to": kwargs.pop("to", "hermes"), "summary": summary},
            **kwargs,
        )
    return event.event_id


def set_test_mode(workspace, mode):
    from agentbus.identity import configure_reference_monitor, set_policy_mode

    if mode == "strict":
        # Model a strict policy in this disposable fixture, as the existing
        # identity tests do. This does NOT prove host/process isolation.
        configure_reference_monitor(workspace, "isolated_broker", isolation_attested=True)
    set_policy_mode(workspace, mode)


def test_busy_runner_keeps_intermediate_arrivals(tmp_path, worker_binary, monkeypatch):
    cfg = setup(tmp_path)
    a = publish(tmp_path, "A")
    dispatch(worker_binary, tmp_path)
    seen = []
    arrivals = []

    class Busy:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            if wake.event_id == a:
                for summary in ("B", "C"):
                    arrivals.append(publish(tmp_path, summary))
                    dispatch(worker_binary, tmp_path)
            return TurnResult(summary="completed", suppress_ack=True)

    monkeypatch.setattr("agentbus.runner.loop.get_adapter", lambda *a, **k: Busy())
    run_once(tmp_path, cfg)
    run_once(tmp_path, cfg)
    assert seen == [a, *arrivals]
    assert run_once(tmp_path, cfg) == []


def test_persistence_error_holds_worker_cursor(tmp_path, worker_binary):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "recover me")
    # A directory at the legacy snapshot path makes its replacement fail.
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    wake.mkdir()
    result = dispatch(worker_binary, tmp_path, check=False)
    assert result.returncode != 0
    assert not (tmp_path / ".agentbus/test.cursor").exists()
    wake.rmdir()
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]


def test_worker_workspace_binding_survives_runner_intake(tmp_path, worker_binary):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "retain mailbox ownership")
    dispatch(worker_binary, tmp_path)
    mailbox = tmp_path / ".agentbus/WAKE.hermes.json.d"
    binding = mailbox / ".workspace"
    expected = binding.read_bytes()
    assert len(expected) == 65 and expected.endswith(b"\n")
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]
    assert binding.read_bytes() == expected
    assert not list(mailbox.glob(".workspace.corrupt-*"))
    assert run_once(tmp_path, cfg) == []
    assert binding.read_bytes() == expected


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
@pytest.mark.parametrize("publication", [False, True])
def test_restore_rewind_changed_event_cannot_inherit_worker_receipt(tmp_path, worker_binary, publication):
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox

    # Current restore preserves the sequence high water. Import a real paired
    # backup from an earlier divergent history to exercise changed content at an
    # already-used ID, without weakening that protection or faking the restore.
    source, workspace = tmp_path / "earlier", tmp_path / "live"
    source.mkdir()
    workspace.mkdir()
    setup(source)
    restored_id = publish(source, "earlier history")
    with EventStore(source) as store, TaskInbox(source / "inbox.db", workspace=source):
        snapshot = task_backup.backup_paired_databases(
            store.db_path, source / "inbox.db", tmp_path / "snapshot",
        )
    setup(workspace)
    config_path = workspace / ".agentbus/worker.yaml"
    config = yaml.safe_load(config_path.read_text())
    config["on_task"] = [{"exec": {"command": ["/bin/sh", "-c", "echo run >> effects"]}}]
    if publication:
        config["on_task"].insert(0, {"write": {"path": ".agentbus/WAKE.hermes.json"}})
    config_path.write_text(yaml.safe_dump(config))
    old_id = publish(workspace, "later history")
    assert old_id == restored_id
    publish(workspace, "later tail", topic="test/unobserved")
    with TaskInbox(workspace / "inbox.db", workspace=workspace):
        pass
    dispatch(worker_binary, workspace)
    cursor = workspace / ".agentbus/test.cursor"
    receipt_path, = (workspace / ".agentbus/wake-dispatch").glob("*/*.json")
    original = receipt_path.read_bytes()
    old_receipt = json.loads(original)
    assert old_receipt["complete"] and old_receipt["event_identity"].startswith("v1:")
    assert (workspace / "effects").read_text() == "run\n"
    # Explicit operator cursor rewind, matching event, must not repeat exec.
    cursor.unlink()
    dispatch(worker_binary, workspace)
    assert (workspace / "effects").read_text() == "run\n"
    assert receipt_path.read_bytes() == original
    task_backup.restore_paired_databases(
        workspace, workspace / "inbox.db", snapshot, actor="test-operator",
        reason="restore earlier divergent event history", allow_cross_workspace_restore=True,
    )
    assert receipt_path.read_bytes() == original
    with EventStore(workspace) as store:
        row = store._conn.execute("SELECT event_id, payload FROM events ORDER BY event_id").fetchall()
        assert len(row) == 1 and row[0][0] == old_id
        assert json.loads(row[0][1])["summary"] == "earlier history"
    # Cursor files are outside the database pair and intentionally operator-owned.
    cursor.unlink()
    result = dispatch(worker_binary, workspace, check=False)
    if publication:
        assert result.returncode != 0 and "conflicting wake" in result.stderr
        assert not cursor.exists()
        assert receipt_path.read_bytes() == original
        assert (workspace / "effects").read_text() == "run\n"
        snapshot_body = json.loads((workspace / ".agentbus/WAKE.hermes.json").read_text())
        assert snapshot_body["payload"]["summary"] == "later history"
    else:
        assert result.returncode == 0, result.stderr
        fresh = json.loads(receipt_path.read_bytes())
        assert fresh["event_identity"] != old_receipt["event_identity"]
        assert fresh["complete"] and fresh["executed"] == {"0": True}
        assert (workspace / "effects").read_text() == "run\nrun\n"
        assert int(cursor.read_text()) == restored_id


def runner_process(workspace, *, crash=False):
    program = """
import json, os, sys
from pathlib import Path
from agentbus.runner.config import load_runner_config
from agentbus.runner.loop import run_once
if sys.argv[2] == "crash":
    import agentbus.runner.loop as loop
    class Crash:
        def start_turn(self, *args, **kwargs):
            os._exit(87)
    loop.get_adapter = lambda *a, **kw: Crash()
ws = Path(sys.argv[1])
print(json.dumps(run_once(ws, load_runner_config(ws / "runner.yaml"))))
"""
    return subprocess.run(
        [sys.executable, "-c", program, str(workspace), "crash" if crash else "run"],
        capture_output=True, text=True, timeout=30,
    )


@pytest.mark.parametrize("stage", ["before_persistence", "after_persistence"])
@pytest.mark.skipif(os.name == "nt", reason="SIGKILL process-crash check requires POSIX")
def test_worker_crash_before_cursor_then_runner_restart(tmp_path, worker_binary, stage):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "survive worker and runner process crashes")
    config_path = tmp_path / ".agentbus/worker.yaml"
    worker = yaml.safe_load(config_path.read_text())
    kill_index = 0 if stage == "before_persistence" else 1
    worker["on_task"].insert(kill_index, {"exec": {"command": [
        sys.executable, "-c", "import os,signal; os.kill(os.getppid(),signal.SIGKILL)",
    ]}})
    config_path.write_text(yaml.safe_dump(worker))
    crashed = dispatch(worker_binary, tmp_path, check=False)
    assert crashed.returncode == -9
    assert not (tmp_path / ".agentbus/test.cursor").exists()
    assert len(read_mailbox(tmp_path / ".agentbus/WAKE.hermes.json")) == (
        0 if stage == "before_persistence" else 1
    )
    assert not (tmp_path / ".agentbus/runner.durable-test.done.ids").exists()
    worker["on_task"].pop(kill_index)
    config_path.write_text(yaml.safe_dump(worker))
    # A killed exec is uncertain. Only an explicit fixture/operator
    # reconciliation may clear its receipt, never a configuration change.
    receipts = list((tmp_path / ".agentbus/wake-dispatch").glob("*/*.json"))
    assert len(receipts) == 1
    progress = json.loads(receipts[0].read_text())
    assert progress["in_flight"] == str(kill_index)
    receipts[0].unlink()
    dispatch(worker_binary, tmp_path)  # Same-owner lease and enqueue are retryable.
    assert runner_process(tmp_path, crash=True).returncode == 87
    assert not (tmp_path / ".agentbus/runner.durable-test.done.ids").exists()
    result = runner_process(tmp_path)
    assert result.returncode == 0, result.stderr
    assert [r["event_id"] for r in json.loads(result.stdout)] == [eid]
    assert json.loads(runner_process(tmp_path).stdout) == []
    assert run_once(tmp_path, cfg) == []


@pytest.mark.parametrize("iteration", range(5))
def test_concurrent_workers_keep_every_record(tmp_path, worker_binary, iteration):
    cfg = setup(tmp_path)
    ids = [publish(tmp_path, f"arrival {i}") for i in range(6)]
    ready, release = tmp_path / "ready", tmp_path / "release"
    worker_path = tmp_path / ".agentbus/worker.yaml"
    worker = yaml.safe_load(worker_path.read_text())
    hook = """import pathlib, sys, time
ready, release = map(pathlib.Path, sys.argv[1:])
ready.touch()
deadline = time.monotonic() + 15
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
if not release.exists():
    raise SystemExit('release timed out')
"""
    worker["on_task"].insert(0, {"exec": {"command": [sys.executable, "-c", hook, str(ready), str(release)]}})
    worker_path.write_text(yaml.safe_dump(worker))
    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(dispatch, worker_binary, tmp_path, check=False)
        try:
            deadline = time.monotonic() + 10
            while not ready.exists() and time.monotonic() < deadline and not first.done():
                time.sleep(0.01)
            assert ready.exists(), "first worker did not enter the hook"
            def contend(number):
                contender = {**worker, "worker_id": f"contender-{number}"}
                config = tmp_path / f"contender-{number}.yaml"
                config.write_text(yaml.safe_dump(contender))
                return subprocess.run(
                    [str(worker_binary), "-workspace", str(tmp_path), "-config", str(config), "-cmd", "once"],
                    capture_output=True, text=True, check=False, timeout=20,
                )
            contenders = [pool.submit(contend, number) for number in range(2)]
            results = [future.result(timeout=10) for future in contenders]
            assert any("wake lease busy" in r.stderr for r in results), [(r.returncode, r.stdout, r.stderr) for r in results]
        finally:
            release.touch()
        results.append(first.result(timeout=20))
    assert any(r.returncode == 0 for r in results), [r.stderr for r in results]
    assert all(r.returncode == 0 or "wake lease busy" in r.stderr for r in results), [
        (r.returncode, r.stderr) for r in results
    ]
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in read_mailbox(tmp_path / ".agentbus/WAKE.hermes.json")] == ids
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == ids
    assert run_once(tmp_path, cfg) == []


@pytest.mark.parametrize("completed", [False, True])
def test_legacy_slot_migrates_before_worker_replaces_it(tmp_path, worker_binary, completed):
    cfg = setup(tmp_path)
    unrelated = publish(tmp_path, "never dispatched")
    old = publish(tmp_path, "legacy pending")
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    wake.write_text(json.dumps({"event_id": old}))
    (tmp_path / ".agentbus/test.cursor").write_text(str(old))
    if completed:
        (tmp_path / ".agentbus/runner.durable-test.done.ids").write_text(f"{old}\n")
    new = publish(tmp_path, "new arrival")
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in read_mailbox(wake)] == [new]
    assert [r["event_id"] for r in read_mailbox(Path(str(wake) + ".legacy"))] == [old]
    result_ids = [r["event_id"] for r in run_once(tmp_path, cfg)]
    assert result_ids == ([new] if completed else [old, new])
    assert unrelated not in result_ids
    assert wake.exists()


@pytest.mark.parametrize("failure", ["unwritable", "corrupt"])
def test_mailbox_errors_are_visible_and_retryable(tmp_path, worker_binary, failure):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "must not disappear")
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    mailbox = Path(str(wake) + ".d")
    entry = mailbox / f"{eid:020d}.json"
    if failure == "unwritable":
        mailbox.write_text("not a directory")
    elif failure == "corrupt":
        mailbox.mkdir()
        entry.write_text("{truncated")
    result = dispatch(worker_binary, tmp_path, check=False)
    assert result.returncode != 0
    assert not (tmp_path / ".agentbus/test.cursor").exists()
    if failure == "unwritable":
        assert run_once(tmp_path, cfg) == []
        mailbox.unlink()
    elif failure == "corrupt":
        assert run_once(tmp_path, cfg) == []
        assert not entry.exists()
        assert [p.read_bytes() for p in mailbox.glob("*.corrupt-*")] == [b"{truncated"]
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]


def test_subscription_and_agent_isolation(tmp_path, worker_binary):
    cfg = setup(tmp_path)
    publish(tmp_path, "wrong subscriber", producer_id="codex", frm="codex")
    publish(tmp_path, "other agent", to="factory")
    wanted = publish(tmp_path, "routed task")
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [wanted]
    cfg.intake.wake_file = ".agentbus/WAKE.factory.json"
    assert run_once(tmp_path, cfg) == []


@pytest.mark.parametrize("mode", ["audit", "protected", "strict"])
def test_mailbox_rehydrates_signed_event_not_forged_contents(tmp_path, worker_binary, monkeypatch, mode):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    cfg = setup(tmp_path)
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    enroll_identity(tmp_path, "hermes", capabilities=("message",), topics=("okf/handoff",))
    eid = publish(tmp_path, "authentic task", causation_id=123)
    # The existing Go boundary refuses restricted topics whenever a trust root
    # exists, even in audit mode. Do not weaken it to make this test run.
    refused = dispatch(worker_binary, tmp_path, check=False)
    assert refused.returncode != 0 and "requires AgentID broker" in refused.stderr
    assert not (tmp_path / ".agentbus/test.cursor").exists()
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    set_test_mode(tmp_path, mode)
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    entry = Path(str(wake) + ".d") / f"{eid:020d}.json"
    forged = {"event_id": eid, "topic": "system/fs", "causation_id": 999,
              "payload": {"from": "codex", "to": "factory", "summary": "forged"}}
    entry.write_text(json.dumps(forged))
    wake.write_text(json.dumps(forged))
    enqueue_wake(wake, {"event_id": 999999, "payload": {
        "from": "agy", "to": "hermes", "summary": "synthetic forged task"}})
    seen = []

    class Observe:
        def start_turn(self, event, **kwargs):
            seen.append(event)
            return TurnResult(summary="completed", suppress_ack=True)

    monkeypatch.setattr("agentbus.runner.loop.get_adapter", lambda *a, **k: Observe())
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]
    assert len(seen) == 1
    assert (seen[0].from_agent, seen[0].to, seen[0].summary, seen[0].causation_id) == (
        "agy", "hermes", "authentic task", 123,
    )
    assert seen[0].identity_verified
    assert "999999" not in (tmp_path / ".agentbus/runner.durable-test.done.ids").read_text()


def test_queued_delivery_keeps_chain_budget_across_restarts(tmp_path, worker_binary):
    setup(tmp_path, budget={"max_turns_per_chain": 1})
    for i in range(2):
        event_id = publish(tmp_path, f"chain item {i}", causation_id=12345)
        dispatch(worker_binary, tmp_path)
        result = runner_process(tmp_path)
        assert result.returncode == 0, result.stderr
        rows = json.loads(result.stdout)
        assert [r["event_id"] for r in rows] == [event_id]
        assert [r["ok"] for r in rows] == [i == 0]
        if i == 1:
            assert "budget exceeded" in rows[0]["summary"]


def test_concurrent_python_mailbox_writers_and_temporary_files(tmp_path):
    path = tmp_path / "WAKE.json"
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda i: enqueue_wake(path, {"event_id": i}), [4, 2, 1, 3, 1, 2]))
    mailbox = Path(str(path) + ".d")
    (mailbox / ".wake-interrupted.tmp").write_text("{partial")
    assert [r["event_id"] for r in read_mailbox(path)] == [1, 2, 3, 4]


def test_stale_persisted_timestamp_cannot_be_refreshed_by_wake(tmp_path):
    from datetime import datetime, timedelta, timezone

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "old task")
    with EventStore(tmp_path) as store:
        store._conn.execute("UPDATE events SET timestamp=? WHERE event_id=?", (
            (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat(), eid,
        ))
        store._conn.commit()
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json",
                 {"event_id": eid, "woken_at": datetime.now(timezone.utc).isoformat()})
    result = run_once(tmp_path, cfg)
    assert result[0]["status"] == "skipped"
    assert result[0]["reason"].startswith("stale_age_hours")


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory permission check")
def test_readonly_mailbox_holds_cursor(tmp_path, worker_binary):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "read-only mailbox")
    mailbox = tmp_path / ".agentbus/WAKE.hermes.json.d"
    mailbox.mkdir(mode=0o500)
    try:
        probe = mailbox / "permission-probe"
        try:
            probe.touch()
        except PermissionError:
            pass
        else:
            probe.unlink()
            pytest.skip("effective privileges bypass 0500 directory permissions")
        result = dispatch(worker_binary, tmp_path, check=False)
        assert result.returncode != 0 and "permission denied" in result.stderr
        assert not (tmp_path / ".agentbus/test.cursor").exists()
    finally:
        mailbox.chmod(0o700)
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]


def test_file_resume_persistence_failure_and_retry(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.runner.wait_tick import fulfill_wait, tick_waits

    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait = waits.create(
        runner_id=cfg.runner_id, producer_id="hermes", chain_key=str(origin),
        origin_event_id=origin, predicate=WaitPredicate(from_any=["agy"]),
        reason="development check", timeout_hours=4,
        intake_hint={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
    )
    mailbox = tmp_path / ".agentbus/WAKE.hermes.json.d"
    mailbox.write_text("blocked")
    with EventStore(tmp_path) as store:
        with pytest.raises(OSError):
            fulfill_wait(tmp_path, store, waits, wait, fulfilled_by=origin,
                         status="ok", reason="matched")
        interrupted = waits.load(wait.wait_id)
        assert interrupted.resume_published
        assert not interrupted.intake_delivered
        assert not (waits.waits_dir / f".{wait.wait_id}.intake_done").exists()
        mailbox.unlink()
        results = tick_waits(tmp_path, store, waits=waits)
        assert results[0]["resume_event_id"] == interrupted.resume_event_id
        assert waits.load(wait.wait_id).intake_delivered
    newer = publish(tmp_path, "newer arrival")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": newer})
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [
        interrupted.resume_event_id, newer,
    ]


def test_pending_status_cannot_be_forged_as_published(tmp_path):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "not executable")
    with EventStore(tmp_path) as store:
        store._conn.execute("UPDATE events SET status='PENDING' WHERE event_id=?", (eid,))
        store._conn.commit()
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json",
                 {"event_id": eid, "status": "PUBLISHED"})
    assert run_once(tmp_path, cfg) == []
    assert not (tmp_path / ".agentbus/runner.durable-test.done.ids").exists()


def test_forged_recipient_does_not_cross_agent_boundary(tmp_path):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "factory only", to="factory")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {
        "event_id": eid, "payload": {"from": "agy", "to": "hermes", "summary": "forged"},
    })
    result = run_once(tmp_path, cfg)
    assert result[0]["status"] == "skipped"
    assert result[0]["reason"] == "to_not_accepted:factory"


@pytest.mark.parametrize("mode", ["protected", "strict"])
def test_unsigned_persisted_mailbox_event_is_not_authority(tmp_path, mode):
    from agentbus.identity import bootstrap_workspace_identity

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "unsigned task before identity cutover")
    bootstrap_workspace_identity(tmp_path)
    set_test_mode(tmp_path, mode)
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    assert run_once(tmp_path, cfg) == []
    assert not (tmp_path / ".agentbus/runner.durable-test.done.ids").exists()


def test_multi_topic_failure_never_advances_over_earlier_work(tmp_path, worker_binary):
    from agentbus.schema_registry import register_schema

    cfg = setup(tmp_path, topics=("okf/handoff", "custom/tasks"))
    with EventStore(tmp_path):
        pass
    register_schema(tmp_path, "custom/tasks", {"type": "object"})
    first = publish(tmp_path, "first")
    blocked = publish(tmp_path, "second", topic="custom/tasks", skip_rbac=True)
    last = publish(tmp_path, "third")
    mailbox = tmp_path / ".agentbus/WAKE.hermes.json.d"
    mailbox.mkdir()
    corrupt = mailbox / f"{blocked:020d}.json"
    corrupt.write_text("{truncated")
    result = dispatch(worker_binary, tmp_path, check=False)
    assert result.returncode != 0
    assert (tmp_path / ".agentbus/test.cursor").read_text().strip() == str(first)
    assert not (mailbox / f"{last:020d}.json").exists()
    corrupt.unlink()
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [first, blocked, last]


@pytest.mark.parametrize("point", ["link", "directory_sync"])
def test_resume_process_crash_during_mailbox_commit(tmp_path, point):
    path = tmp_path / "WAKE.json"
    program = """
import os, sys
from pathlib import Path
import agentbus.wake_mailbox as mailbox
path = Path(sys.argv[1])
if sys.argv[2] == "link":
    mailbox.os.link = lambda *a, **kw: os._exit(88)
else:
    real_sync = mailbox.sync_directory
    def sync(directory):
        if directory == Path(str(path) + ".d"):
            os._exit(88)
        real_sync(directory)
    mailbox.sync_directory = sync
mailbox.enqueue_wake(path, {"event_id": 42})
"""
    result = subprocess.run([sys.executable, "-c", program, str(path), point], timeout=15)
    assert result.returncode == 88
    assert len(read_mailbox(path)) == (0 if point == "link" else 1)
    enqueue_wake(path, {"event_id": 42})
    assert [r["event_id"] for r in read_mailbox(path)] == [42]


@pytest.mark.parametrize("target,contents", [
    ("done.ids", "not-an-event\n"),
    ("done.ids", "1"),
    ("state.json", "{truncated"),
    ("state.json", '{"chains": {"1": -1}}'),
])
def test_corrupt_runner_state_refuses_silent_replay(tmp_path, target, contents):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "must retain completion and budget authority")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    state = tmp_path / f".agentbus/runner.durable-test.{target}"
    state.write_text(contents)
    if target == "done.ids" and contents == "1":
        assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]
        assert state.read_text() == f"{eid}\n"
        assert [p.read_bytes() for p in state.parent.glob(state.name + ".invalid-*")] == [b"1"]
        return
    with pytest.raises(ValueError):
        run_once(tmp_path, cfg)
    assert state.read_text() == contents


def test_failed_exec_before_write_cannot_consume_unpersisted_wake(tmp_path, worker_binary):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "not yet persisted")
    path = tmp_path / ".agentbus/worker.yaml"
    worker = yaml.safe_load(path.read_text())
    worker["on_task"].insert(0, {"exec": {"command": [sys.executable, "-c", "exit(1)"]}})
    path.write_text(yaml.safe_dump(worker))
    result = dispatch(worker_binary, tmp_path, check=False)
    # Exec errors remain poison-pill errors, but cannot prevent later required
    # file wakes from becoming durable. Progression now has a real receipt.
    assert result.returncode == 0
    assert (tmp_path / ".agentbus/test.cursor").read_text().strip() == str(eid)
    assert [r["event_id"] for r in read_mailbox(tmp_path / ".agentbus/WAKE.hermes.json")] == [eid]
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]


def test_foreign_lease_is_not_a_dispatch_receipt(tmp_path, worker_binary):
    from datetime import datetime, timedelta, timezone

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "lease owner crashed before dispatch")
    # Initialize the real worker lease schema before publishing a rival claim.
    with EventStore(tmp_path) as store:
        store._conn.execute("""
            CREATE TABLE leases (lease_id TEXT PRIMARY KEY, resource TEXT UNIQUE,
              owner_id TEXT, acquired_at TEXT, expires_at TEXT)
        """)
        resource = str(tmp_path / f".agentbus/wake-locks/okf/handoff/{eid}/hermes")
        store._conn.execute("INSERT INTO leases VALUES (?,?,?,?,?)", (
            "other-lease", resource, "other-worker", "2026-01-01T00:00:00Z",
            (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        ))
        store._conn.commit()
    result = dispatch(worker_binary, tmp_path, check=False)
    assert result.returncode != 0 and "cursor held" in result.stderr
    assert not (tmp_path / ".agentbus/test.cursor").exists()
    assert run_once(tmp_path, cfg) == []
    # Let the actual owner persist its own receipt. A mailbox entry alone,
    # especially at the waiting worker's path, cannot represent that owner.
    config = tmp_path / ".agentbus/worker.yaml"
    owner = yaml.safe_load(config.read_text())
    owner["worker_id"] = "other-worker"
    owner["cursor_path"] = ".agentbus/owner.cursor"
    owner["on_task"] = [{"write": {"path": ".agentbus/owner-wake.json"}}]
    config.write_text(yaml.safe_dump(owner))
    dispatch(worker_binary, tmp_path)
    owner["worker_id"] = "test-hermes"
    owner["cursor_path"] = ".agentbus/test.cursor"
    owner["on_task"] = [{"write": {"path": ".agentbus/WAKE.hermes.json"}}]
    config.write_text(yaml.safe_dump(owner))
    dispatch(worker_binary, tmp_path)
    assert (tmp_path / ".agentbus/test.cursor").read_text().strip() == str(eid)
    assert run_once(tmp_path, cfg) == []
    cfg.intake.wake_file = ".agentbus/owner-wake.json"
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == [eid]


@pytest.mark.parametrize("absolute", [False, True])
def test_custom_wake_path_does_not_require_new_configuration(tmp_path, worker_binary, absolute):
    cfg = setup(tmp_path)
    path = tmp_path / ".agentbus/signals/custom.json"
    configured = str(path) if absolute else ".agentbus/signals/custom.json"
    config = tmp_path / ".agentbus/worker.yaml"
    worker = yaml.safe_load(config.read_text())
    worker["on_task"] = [{"write": {"path": configured}}]
    config.write_text(yaml.safe_dump(worker))
    cfg.intake.wake_file = configured
    ids = [publish(tmp_path, "custom path first"), publish(tmp_path, "custom path second")]
    dispatch(worker_binary, tmp_path)
    assert [r["event_id"] for r in read_mailbox(path)] == ids
    assert [r["event_id"] for r in run_once(tmp_path, cfg)] == ids


def test_resume_consumed_before_progress_retry_is_not_reexecuted(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.runner.wait_tick import deliver_resume_intake, fulfill_wait

    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait = waits.create(
        runner_id=cfg.runner_id, producer_id="hermes", chain_key=str(origin),
        origin_event_id=origin, predicate=WaitPredicate(from_any=["agy"]),
        reason="development check", timeout_hours=4,
        intake_hint={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
    )

    def interrupted(*args, **kwargs):
        deliver_resume_intake(*args, **kwargs)
        raise RuntimeError("interrupted after delivery, before progress")

    with monkeypatch.context() as patch:
        patch.setattr("agentbus.runner.wait_tick.deliver_resume_intake", interrupted)
        with EventStore(tmp_path) as store, pytest.raises(RuntimeError):
            fulfill_wait(tmp_path, store, waits, wait, fulfilled_by=origin,
                         status="ok", reason="matched")
    progress = waits.load(wait.wait_id)
    assert progress.resume_published and not progress.intake_delivered
    from agentbus.runner import loop

    class Adapter:
        def start_turn(self, wake, **kwargs):
            assert not waits.load(wait.wait_id).intake_delivered
            return TurnResult(summary="finished", suppress_ack=True)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    rows = run_once(tmp_path, cfg)
    executed = [r for r in rows if r["status"] == "processed"]
    assert [r["event_id"] for r in executed] == [progress.resume_event_id]
    assert waits.load(wait.wait_id).intake_delivered
    assert run_once(tmp_path, cfg) == []


@pytest.mark.parametrize("event_id", [None, True, 0, -1, 1.5, "1", 2**63])
def test_invalid_legacy_event_id_never_executes(tmp_path, event_id):
    cfg = setup(tmp_path)
    wake = tmp_path / ".agentbus/WAKE.hermes.json"
    wake.write_text(json.dumps({"event_id": event_id, "payload": {
        "from": "agy", "to": "hermes", "summary": "invalid reference",
    }}))
    assert run_once(tmp_path, cfg) == []
    assert list(wake.parent.glob(wake.name + ".invalid-*"))
    assert not (tmp_path / ".agentbus/runner.durable-test.done.ids").exists()
