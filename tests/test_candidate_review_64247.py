"""Behavioral regressions for the exact 7530b36 committed review."""

import json
import os
from pathlib import Path
import sqlite3
import time

import pytest

from agentbus.runner import loop
from agentbus.runner.types import TurnResult
from agentbus.runner.wait_store import WaitPredicate, WaitRegistration
from agentbus.runner.wait_tick import deliver_resume_intake
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake
from test_durable_wakes import publish, setup, set_test_mode


def wake_path(workspace):
    return workspace / ".agentbus/WAKE.hermes.json"


def resume(workspace, event_id):
    wait = WaitRegistration(
        wait_id="review-resume", runner_id="durable-test", producer_id="hermes",
        origin_event_id=99999, chain_key="99999", suspended_at="2026-11-23T00:00:00Z",
        timeout_at="2026-11-24T00:00:00Z", reason="review", predicate=WaitPredicate(),
        intake_hint={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
    )
    deliver_resume_intake(
        workspace, wait, resume_event_id=event_id,
        payload={"from": "agentbus", "to": "hermes", "summary": "resume work"},
        causation_id=99999,
    )


def test_recheck_waiting_wake_after_previous_turn(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    ids = [publish(tmp_path, f"queued {n}") for n in range(2)]
    for eid in ids:
        enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    seen = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            if wake.event_id == ids[0]:
                with EventStore(tmp_path, auto_prune=False) as store:
                    store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (ids[1],))
                    store._conn.commit()
            return TurnResult(summary="finished", suppress_ack=True)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    loop.run_once(tmp_path, cfg)
    assert seen == ids[:1]
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == set(ids[:1])


def test_malformed_legacy_does_not_block_mailbox_or_wait_tick(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "valid mailbox task")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    wake_path(tmp_path).write_bytes(b"{truncated")
    ticks = []
    monkeypatch.setattr(loop, "tick_waits", lambda *a: ticks.append(True) or [])
    assert [r["event_id"] for r in loop.run_once(tmp_path, cfg)] == [eid]
    assert ticks == [True]
    assert b"{truncated" in [p.read_bytes() for p in wake_path(tmp_path).parent.glob("*.invalid-*")]


@pytest.mark.parametrize("mode", ["audit", "protected", "strict"])
def test_resume_preserves_audit_synthetic_legacy_without_trusting_mailbox_body(tmp_path, monkeypatch, mode):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    cfg = setup(tmp_path)
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    synthetic = 99999
    wake_path(tmp_path).write_text(json.dumps({
        "event_id": synthetic, "payload": {"from": "agy", "to": "hermes", "summary": "old audit task"},
    }))
    eid = publish(tmp_path, "real resume")
    resume(tmp_path, eid)
    set_test_mode(tmp_path, mode)
    enqueue_wake(wake_path(tmp_path), {
        "event_id": synthetic + 1, "source": "legacy_wake",
        "payload": {"from": "agy", "to": "hermes", "summary": "mailbox cannot opt out"},
    })
    seen = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            return TurnResult(summary="finished", suppress_ack=True)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    loop.run_once(tmp_path, cfg)
    assert seen == ([eid, synthetic] if mode == "audit" else [eid])
    assert synthetic + 1 not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    if mode != "audit":
        assert synthetic not in loop.load_done_ids(loop._done_path(tmp_path, cfg))


def test_resume_quarantines_malformed_legacy_then_delivers(tmp_path):
    setup(tmp_path)
    wake_path(tmp_path).write_bytes(b"{truncated")
    resume(tmp_path, 99)
    assert json.loads(wake_path(tmp_path).read_text())["event_id"] == 99
    assert (Path(str(wake_path(tmp_path)) + ".d") / f"{99:020d}.json").is_file()
    assert b"{truncated" in [p.read_bytes() for p in wake_path(tmp_path).parent.glob("*.invalid-*")]


def test_failed_legacy_quarantine_does_not_block_durable_resume(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitStore
    from agentbus.runner.wait_tick import fulfill_wait

    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait = waits.create(
        runner_id=cfg.runner_id, producer_id="hermes", chain_key=str(origin),
        origin_event_id=origin, predicate=WaitPredicate(from_any=["agy"]),
        reason="resume recovery", timeout_hours=4,
        intake_hint={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
    )
    wake_path(tmp_path).write_bytes(b"{truncated")
    with EventStore(tmp_path) as store:
        def blocked(*args):
            raise OSError("quarantine storage unavailable")
        with monkeypatch.context() as patch:
            patch.setattr("agentbus.wake_mailbox.quarantine_legacy_wake", blocked)
            fulfill_wait(tmp_path, store, waits, wait, fulfilled_by=origin, status="ok", reason="matched")
        finished = waits.load(wait.wait_id)
        assert finished.status == "fulfilled" and finished.intake_delivered
        assert wake_path(tmp_path).read_bytes() == b"{truncated"
        assert (Path(str(wake_path(tmp_path)) + ".d") / f"{finished.resume_event_id:020d}.json").is_file()
    assert [r["event_id"] for r in loop.run_once(tmp_path, cfg)] == [finished.resume_event_id]


def test_wait_hint_uses_reader_runtime_default(tmp_path):
    cfg = setup(tmp_path, producer_id="runner-bot", intake={"mode": "wake_file", "runtime": "hermes"})
    assert loop._intake_hint(cfg)["wake_file"] == str(loop._wake_file_path(tmp_path, cfg).relative_to(tmp_path))


@pytest.mark.parametrize("mode", ["normal", "suppress", "suspended", "expired_after_turn", "suspend_registration_error"])
def test_budget_post_replace_sync_error_does_not_rerun_turn(tmp_path, monkeypatch, mode):
    import agentbus.wake_mailbox as mailbox
    from agentbus.runner.budget import ChainBudget
    from agentbus.runner.config import runner_state_path

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "one turn only")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    seen = []
    original = mailbox.write_synced_json
    fail = [True]
    budget_path = runner_state_path(tmp_path, cfg.runner_id)
    suspended = mode in {"suspended", "suspend_registration_error"}
    registrations = []
    register = loop.register_wait_from_await_drop

    def failed_registration(*args, **kwargs):
        registrations.append(True)
        raise ValueError("wait registration unavailable")

    def write(path, body):
        if path == budget_path and fail[0]:
            fail[0] = False
            synced = mailbox.sync_directory

            def interrupted(directory):
                if path.exists() and json.loads(path.read_text()) == body:
                    raise OSError("directory sync after budget replacement")
                return synced(directory)
            with monkeypatch.context() as patch:
                patch.setattr(mailbox, "sync_directory", interrupted)
                return original(path, body)
        return original(path, body)

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            return TurnResult(
                summary="finished", suppress_ack=mode == "suppress",
                status="suspended" if suspended else "ok",
                detail={"await": {"predicate": {"from_any": ["codex"]}}} if suspended else None,
            )

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    monkeypatch.setattr("agentbus.runner.budget.write_synced_json", write)
    if mode == "suspend_registration_error":
        monkeypatch.setattr(loop, "register_wait_from_await_drop", failed_registration)
    with pytest.raises(OSError, match="after budget replacement"):
        loop.run_once(tmp_path, cfg)
    assert json.loads(budget_path.read_text())["chains"][str(eid)] == 1
    if mode == "suspend_registration_error":
        monkeypatch.setattr(loop, "register_wait_from_await_drop", register)
    if mode == "expired_after_turn":
        with EventStore(tmp_path, auto_prune=False) as store:
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (eid,))
            store._conn.commit()
    loop.run_once(tmp_path, cfg)
    assert seen == [eid]
    assert ChainBudget(budget_path, 10, strict=True).remaining(str(eid)) == 9
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == {eid}
    if mode == "suspended":
        from agentbus.runner.wait_store import WaitStore
        assert len(WaitStore(tmp_path).list_waits(status=None)) == 1
    if mode == "suspend_registration_error":
        from agentbus.runner.wait_store import WaitStore
        assert registrations == [True]
        assert WaitStore(tmp_path).list_waits(status=None) == []
        with EventStore(tmp_path) as store:
            assert store._conn.execute(
                "SELECT count(*) FROM events WHERE producer_id='hermes' AND causation_id=?", (eid,),
            ).fetchone()[0] == 1


def test_python_wake_creation_syncs_every_parent_and_retries_uncertain_barrier(tmp_path, monkeypatch):
    import agentbus.wake_mailbox as mailbox

    setup(tmp_path)
    path = tmp_path / "notify/agent/wake.json"
    original = mailbox.sync_directory
    seen = []
    failed = [False]

    def sync(directory):
        seen.append(directory)
        if directory == tmp_path and not failed[0]:
            failed[0] = True
            raise OSError("new parent durability interrupted")
        original(directory)

    monkeypatch.setattr(mailbox, "sync_directory", sync)
    with pytest.raises(OSError, match="parent durability"):
        enqueue_wake(path, {"event_id": 42})
    seen.clear()
    enqueue_wake(path, {"event_id": 42})
    assert {tmp_path, tmp_path / "notify", path.parent}.issubset(seen)


def test_old_saved_runtime_hint_also_delivers_to_actual_reader(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    cfg = setup(tmp_path, producer_id="runner-bot", intake={"mode": "wake_file", "runtime": "hermes"},
                accept_to=["runner-bot"])
    wait = WaitStore(tmp_path).create(
        runner_id=cfg.runner_id, producer_id=cfg.producer_id, chain_key="42",
        origin_event_id=42, predicate=WaitPredicate(), reason="old hint", timeout_hours=4,
        intake_hint={"mode": "wake_file", "runtime": "hermes", "wake_file": ".agentbus/WAKE.runner-bot.json"},
    )
    deliver_resume_intake(tmp_path, wait, resume_event_id=99999,
                          payload={"from": "agentbus", "to": "runner-bot", "summary": "resume"},
                          causation_id=42)
    assert json.loads(loop._wake_file_path(tmp_path, cfg).read_text())["event_id"] == 99999
    assert [r.event_id for r in loop.read_file_intake(loop._wake_file_path(tmp_path, cfg), set())] == [99999]


@pytest.mark.parametrize("repair", [False, True])
def test_artifact_redrive_uses_repaired_live_source(tmp_path, signed_handoff, repair):
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture, redrive_quarantined, route_pending

    artifact = {"type": "file_content", "name": "evidence", "content": "signed bytes"}
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "repairable", "artifacts": [artifact]},
            skip_rbac=True, skip_intercept=True,
        )
        store._conn.execute("DELETE FROM artifacts WHERE event_id=?", (event.event_id,))
        store._conn.commit()
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
        store._conn.execute(
            "INSERT INTO artifacts(event_id,type,name,content_blob) VALUES(?,?,?,?)",
            (event.event_id, artifact["type"], artifact["name"], artifact["content"] if repair else "still wrong"),
        )
        store._conn.commit()
        if not repair:
            with pytest.raises(ValueError, match="artifact_digest_mismatch"):
                redrive_quarantined(store._conn, event.event_id, "codex", actor="op", reason="repair")
            assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "QUARANTINED_DETACHED"
            return
        assert redrive_quarantined(store._conn, event.event_id, "codex", actor="op", reason="repair")
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=0)
            assert claim is not None
            assert json.loads(claim.envelope_json)["payload"]["artifacts"] == [artifact]


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("count", [100, 1000, 3000])
def test_restore_reads_completed_audits_once_in_order(tmp_path, monkeypatch, count):
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(path, workspace=tmp_path) as inbox:
        snapshot = task_backup.backup_paired_databases(store.db_path, path, tmp_path / "snapshot")
        inbox._conn.execute("BEGIN IMMEDIATE")
        inbox._conn.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) VALUES(?,'codex','{}','DONE',0)",
            ((n,) for n in range(1, count + 1)),
        )
        inbox._conn.executemany(
            "INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,?,'worker','complete','{}')",
            ((n, stamp) for stamp in (2, 1) for n in range(1, count + 1)),
        )
        inbox._conn.commit()
    selects = []
    steps = [0]
    connect = sqlite3.connect

    def opened(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(lambda sql: selects.append(sql) if "FROM live.task_audit" in sql else None)
        conn.set_progress_handler(lambda: steps.__setitem__(0, steps[0] + 100) or 0, 100)
        return conn

    monkeypatch.setattr(task_backup.sqlite3, "connect", opened)
    started = time.perf_counter()
    task_backup.restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="audit scaling")
    elapsed = time.perf_counter() - started
    with connect(path) as conn:
        details = [json.loads(row[0]) for row in conn.execute("SELECT detail_json FROM task_restore_completions")]
    assert len(details) == count
    assert all([audit["at_ms"] for audit in item["audit"]] == [2, 1] for item in details)
    print(f"restore count={count} steps={steps[0]} seconds={elapsed:.6f} audit_queries={len(selects)}")
    assert len(selects) == 1
    assert steps[0] < 100_000 + 1_000 * count


@pytest.mark.parametrize("causation", ["Infinity", "-Infinity", "NaN"])
def test_nonfinite_legacy_causation_quarantines_without_blocking_valid_wake(tmp_path, causation):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "valid task")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    raw = ('{"event_id":99999,"causation_id":' + causation + '}').encode()
    wake_path(tmp_path).write_bytes(raw)
    assert [r["event_id"] for r in loop.run_once(tmp_path, cfg)] == [eid]
    assert raw in [p.read_bytes() for p in wake_path(tmp_path).parent.glob("*.invalid-*")]


def test_unpaired_surrogate_legacy_is_quarantined_before_resume(tmp_path):
    setup(tmp_path)
    raw = b'{"event_id":99999,"payload":{"summary":"\\ud800"}}'
    wake_path(tmp_path).write_bytes(raw)
    resume(tmp_path, 42)
    assert json.loads(wake_path(tmp_path).read_text())["event_id"] == 42
    assert raw in [p.read_bytes() for p in wake_path(tmp_path).parent.glob("*.invalid-*")]


def test_primary_mailbox_cannot_become_synthetic_via_legacy_collision(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    body = {"event_id": 99999, "payload": {"from": "agy", "to": "hermes", "summary": "missing source"}}
    enqueue_wake(wake_path(tmp_path), body)
    enqueue_wake(Path(str(wake_path(tmp_path)) + ".legacy"), body)
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: calls.append(True))
    assert loop.run_once(tmp_path, cfg) == []
    assert calls == []
    assert not loop._done_path(tmp_path, cfg).exists()


def test_completion_sync_is_retried_before_done_line_is_trusted(tmp_path, monkeypatch):
    from agentbus.runner import intake

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "sync completion")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    done_path = loop._done_path(tmp_path, cfg)
    sync = os.fsync
    calls, barriers = [], []
    blocked = [True]

    class Adapter:
        def start_turn(self, wake, **kwargs):
            calls.append(wake.event_id)
            return TurnResult(summary="finished", suppress_ack=True)

    def interrupted(fd):
        if done_path.exists() and os.fstat(fd).st_ino == done_path.stat().st_ino:
            barriers.append(True)
            if blocked[0]:
                raise OSError("completion sync unavailable")
        return sync(fd)

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: Adapter())
    monkeypatch.setattr(intake.os, "fsync", interrupted)
    for _ in range(2):
        with pytest.raises(OSError, match="completion sync"):
            loop.run_once(tmp_path, cfg)
    assert done_path.read_text() == f"{eid}\n"
    assert len(barriers) == 2 and calls == [eid]
    blocked[0] = False
    assert loop.run_once(tmp_path, cfg) == []
    assert len(barriers) == 3


def test_torn_completion_tail_preserves_prefix_and_retries_unfinished_id(tmp_path):
    from agentbus.runner.intake import load_done_ids

    cfg = setup(tmp_path)
    first = publish(tmp_path, "already complete")
    unfinished = publish(tmp_path, "unfinished append")
    path = loop._done_path(tmp_path, cfg)
    raw = f"{first}\n{unfinished}".encode()
    path.write_bytes(raw)
    assert load_done_ids(path, strict=True) == {first}
    assert path.read_text() == f"{first}\n"
    assert raw in [p.read_bytes() for p in path.parent.glob(path.name + ".invalid-*")]
    enqueue_wake(wake_path(tmp_path), {"event_id": unfinished})
    assert [r["event_id"] for r in loop.run_once(tmp_path, cfg)] == [unfinished]
    path.write_bytes(b"corrupt\n12")
    with pytest.raises(ValueError, match="corrupt runner done"):
        load_done_ids(path, strict=True)
    assert path.read_bytes() == b"corrupt\n12"


def test_checkpoint_removed_during_resume_never_starts_rejected_candidate(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "terminal source")
    enqueue_wake(wake_path(tmp_path), {
        "event_id": eid, "payload": {"from": "agy", "to": "hermes", "summary": "untrusted body"},
    })
    with EventStore(tmp_path) as store:
        store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (eid,))
        store._conn.commit()
    checkpoint = loop.runner_artifact_dir(
        tmp_path, {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
        eid, fallback_runner_id=cfg.runner_id,
    ) / "turn.json"
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text("{}")
    is_file, calls = Path.is_file, []

    def removed(path):
        if path == checkpoint and is_file(path):
            path.unlink()
            return True
        return is_file(path)
    monkeypatch.setattr(Path, "is_file", removed)
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: calls.append(True))
    assert loop.run_once(tmp_path, cfg)[0]["status"] == "pending_checkpoint"
    assert calls == [] and not loop._done_path(tmp_path, cfg).exists()


@pytest.mark.parametrize("await_value", [None, [], "invalid"])
def test_non_dictionary_suspend_await_uses_defaults(tmp_path, monkeypatch, await_value):
    from agentbus.runner.wait_store import WaitStore

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "suspend with defaults")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})

    class Adapter:
        def start_turn(self, wake, **kwargs):
            return TurnResult(status="suspended", detail={"await": await_value})
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: Adapter())
    rows = loop.run_once(tmp_path, cfg)
    assert rows[0]["status"] == "suspended"
    waits = WaitStore(tmp_path).list_waits(status=None)
    assert len(waits) == 1
    assert loop.run_once(tmp_path, cfg) == []

    baseline = tmp_path / "baseline"
    baseline.mkdir()
    baseline_cfg = setup(baseline)
    baseline_eid = publish(baseline, "suspend without await")
    enqueue_wake(wake_path(baseline), {"event_id": baseline_eid})

    class BaselineAdapter:
        def start_turn(self, wake, **kwargs):
            return TurnResult(status="suspended", detail={})

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: BaselineAdapter())
    assert loop.run_once(baseline, baseline_cfg)[0]["status"] == "suspended"
    expected = WaitStore(baseline).list_waits(status=None)[0]
    from datetime import datetime
    def duration(wait):
        return datetime.fromisoformat(wait.timeout_at.replace("Z", "+00:00")) - datetime.fromisoformat(wait.suspended_at.replace("Z", "+00:00"))
    assert (waits[0].predicate, waits[0].reason, waits[0].intake_hint, duration(waits[0])) == (expected.predicate, expected.reason, expected.intake_hint, duration(expected))


def test_overlapping_runner_process_refuses_before_loading_state(tmp_path, monkeypatch):
    import subprocess
    import sys

    cfg = setup(tmp_path)
    eid = publish(tmp_path, "one exclusive turn")
    enqueue_wake(wake_path(tmp_path), {"event_id": eid})
    observed = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            program = """
import sys
from pathlib import Path
from agentbus.runner import loop
from agentbus.runner.config import load_runner_config
def tripwire(*args, **kwargs):
    Path(sys.argv[2]).write_text("state loaded")
    raise AssertionError("state loaded before lock")
loop.load_done_ids = tripwire
loop.ChainBudget.__init__ = tripwire
loop.EventStore.__init__ = tripwire
ws = Path(sys.argv[1])
loop.run_once(ws, load_runner_config(ws / "runner.yaml"))
"""
            marker = tmp_path / "tripwire"
            competing = subprocess.run([sys.executable, "-c", program, str(tmp_path), str(marker)], capture_output=True, text=True, timeout=30)
            assert not marker.exists()
            assert competing.returncode != 0
            assert "BlockingIOError" in competing.stderr or "WinError" in competing.stderr
            observed.append(competing.returncode)
            return TurnResult(summary="finished", suppress_ack=True)
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **k: Adapter())
    rows = loop.run_once(tmp_path, cfg)
    assert observed and rows[0]["ok"]
    assert loop.run_once(tmp_path, cfg) == []


@pytest.mark.parametrize("command", [["task", "restore", "--recover"], ["task", "clock-recover", "--reason", "test", "--actor", "op"]])
def test_environment_workspace_rejects_foreign_inbox_before_restore(tmp_path, monkeypatch, command):
    from click.testing import CliRunner
    from agentbus.cli import main
    from agentbus.task_inbox import TaskInbox

    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    with EventStore(a), EventStore(b), TaskInbox(b / "inbox.db", workspace=b):
        pass
    before = (b / ".agentbus/events.db").read_bytes(), (b / "inbox.db").read_bytes()
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(a))
    result = CliRunner().invoke(main, command + ["--inbox", str(b / "inbox.db")])
    assert result.exit_code != 0 and "inside the selected workspace" in result.output
    assert ((b / ".agentbus/events.db").read_bytes(), (b / "inbox.db").read_bytes()) == before


def test_legacy_inbox_backup_refuses_before_publication_then_accepts_migration(tmp_path):
    from contextlib import closing
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox

    path = tmp_path / "inbox.db"
    with EventStore(tmp_path) as store, TaskInbox(path):
        events = store.db_path
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DROP TABLE task_audit")
        conn.execute("PRAGMA user_version=1")
        conn.commit()
    with pytest.raises(ValueError, match="legacy inbox schema.*migrate"):
        task_backup.backup_paired_databases(events, path, tmp_path / "refused")
    assert not (tmp_path / "refused").exists()
    assert not (tmp_path / ".agentbus/restore_journal.json").exists()
    with TaskInbox(path):
        pass
    backup = task_backup.backup_paired_databases(events, path, tmp_path / "migrated")
    assert task_backup.validate_paired_backup(backup)


def test_inconsistent_charge_ledger_refuses_without_rewriting(tmp_path):
    from agentbus.runner.budget import ChainBudget

    path = tmp_path / "budget.json"
    body = '{"chains":{},"charged_events":{"42":"17"}}'
    path.write_text(body)
    with pytest.raises(ValueError, match="inconsistent runner charged-event"):
        ChainBudget(path, 10, strict=True)
    assert path.read_text() == body


def test_transient_registration_error_does_not_block_later_candidate(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    ids = [publish(tmp_path, f"turn {n}") for n in range(2)]
    for event_id in ids:
        enqueue_wake(wake_path(tmp_path), {"event_id": event_id})
    seen = []
    original = loop.register_wait_from_await_drop
    blocked = [True]

    class Adapter:
        def start_turn(self, wake, **kwargs):
            seen.append(wake.event_id)
            if wake.event_id == ids[0]:
                return TurnResult(status="suspended", summary="waiting", detail={
                    "await": {"predicate": {"from_any": ["codex"]}},
                })
            return TurnResult(summary="done", suppress_ack=True)

    def register(*args, **kwargs):
        if blocked[0]:
            raise OSError("temporary registration error")
        return original(*args, **kwargs)

    monkeypatch.setattr(loop, "get_adapter", lambda *args, **kwargs: Adapter())
    monkeypatch.setattr(loop, "register_wait_from_await_drop", register)
    with pytest.raises(OSError, match="temporary registration error"):
        loop.run_once(tmp_path, cfg)
    assert seen == ids[:1]
    assert ids[0] not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    blocked[0] = False
    loop.run_once(tmp_path, cfg)
    assert seen == ids
    assert ids[0] in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    from agentbus.runner.wait_store import WaitStore

    pending = WaitStore(tmp_path).list_waits(status="pending")
    assert len(pending) == 1
    assert pending[0].origin_event_id == ids[0]
