"""Exercise mission 64112 protections through the real task CLI."""

import json
import os
import sqlite3
import subprocess
import sys
import threading

import pytest

from agentbus.cli import main
from agentbus.task_inbox import TaskInbox
from test_task_cli import _runner
from test_workflow_clock_integrity import clock, completed_pair


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_unstick_cannot_redrive_restored_completion_evidence(tmp_path):
    from agentbus.task_backup import restore_paired_databases

    path, snapshot, task_id = completed_pair(tmp_path)
    restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="recover")
    result = _runner().invoke(main, [
        "task", "--workspace", str(tmp_path), "--inbox", str(path), "unstick",
        str(task_id), "--actor", "op", "--reason", "generic retry",
    ])
    assert result.exit_code != 0
    assert "completion reconciliation" in result.stderr
    assert "Traceback" not in result.stdout + result.stderr
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='redrive'").fetchone()[0] == 0
        assert inbox.claim("codex", "worker") is None


def test_clock_recovery_cli_does_not_make_active_work_claimable(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "codex", {})
        stale = inbox.claim("codex", "external worker")
    value[0] -= 120
    result = _runner().invoke(main, [
        "task", "--inbox", str(path), "clock-recover", "--actor", "operator",
        "--reason", "clock correction does not establish worker outcome",
    ])
    assert result.exit_code == 0, result.stdout + result.stderr
    with TaskInbox(path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
        assert inbox.claim("codex", "overlapping worker") is None
        assert not inbox.complete(stale)


def test_clock_recovery_does_not_start_a_second_external_operation(tmp_path, monkeypatch):
    value = clock(monkeypatch)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "codex", {})
    started, finish = threading.Event(), threading.Event()
    effects, completions, errors = [], [], []

    def worker():
        try:
            with TaskInbox(path) as inbox:
                claim = inbox.claim("codex", "old external worker")
                assert claim is not None
                started.set()
                assert finish.wait(10), "parent never released the external operation"
                effects.append("old worker external effect")
                completions.append(inbox.complete(claim))
        except BaseException as exc:
            errors.append(exc)
            started.set()

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    try:
        assert started.wait(10)
        assert not errors, errors
        value[0] -= 120
        with TaskInbox(path) as operator:
            operator.recover_clock(actor="op", reason="clock only; old worker still executing")
            assert operator.task_details(task_id)["status"] == "QUARANTINE"
            assert operator.claim("codex", "second external worker") is None
            assert not effects
    finally:
        finish.set()
        thread.join(10)
    assert not thread.is_alive()
    assert not errors, errors
    # Recovery cannot stop the original external operation. It prevents a
    # second worker starting it, while the old completion is fenced out.
    assert effects == ["old worker external effect"] and completions == [False]
    with TaskInbox(path) as operator:
        assert not operator.redrive_quarantined(
            task_id, now_ms=int(value[0] * 1000), actor="op", reason="not reconciled",
        )
        assert operator.task_details(task_id)["status"] == "QUARANTINE"
        assert operator.redrive_quarantined(
            task_id, now_ms=int(value[0] * 1000), actor="op",
            reason="old worker stopped; external outcome reconciled with idempotency key", reconciled_unknown_outcome=True,
        )
        for sql in ("DELETE FROM task_audit WHERE operation='redrive'",
                    "UPDATE task_audit SET actor='other' WHERE operation='redrive'"):
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                operator._conn.execute(sql)
            operator._conn.rollback()


@pytest.mark.parametrize("boundary", ["before_commit", "after_commit"])
def test_clock_recovery_process_death_preserves_one_atomic_generation(tmp_path, boundary):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "executing worker")
        before_sample = tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone())
        before_water = inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0]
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
        if sys.argv[2] == "after_commit":
            connection.commit()
        os._exit(73)
inbox._conn = Crash()
inbox.recover_clock(actor="operator", reason="controlled process crash")
raise RuntimeError("crash hook not reached")
"""
    child = subprocess.run([sys.executable, "-c", program, str(path), boundary],
                           capture_output=True, timeout=20)
    assert child.returncode == 73, child.stderr.decode()
    with TaskInbox(path) as inbox:
        row = inbox.task_details(task_id)
        assert row["status"] == ("CLAIMED" if boundary == "before_commit" else "QUARANTINE")
        assert row["fence"] == claim.fence + int(boundary == "after_commit")
        audits = inbox._conn.execute(
            "SELECT actor,detail_json FROM task_audit WHERE operation='clock_recover'"
        ).fetchall()
        assert len(audits) == int(boundary == "after_commit")
        if boundary == "before_commit":
            assert row["owner"] == claim.owner and row["lease_until_ms"] == claim.lease_until_ms
            assert tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone()) == before_sample
            assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == before_water
        else:
            assert audits[0][0] == "operator"
            sample = tuple(inbox._conn.execute("SELECT * FROM task_clock_sample").fetchone())
            detail = json.loads(audits[0][1])
            assert sample[4] == before_sample[4] + 1 == detail["recovery_generation"]
            assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == detail["new_high_water_ms"]
            assert inbox.claim("codex", "overlapping worker") is None
