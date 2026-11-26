import json
import inspect
import os
import sqlite3
import sys
from contextlib import closing

from click.testing import CliRunner
import pytest

from agentbus.cli import main
from agentbus.task_inbox import TaskInbox
from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock


def _runner():
    # Click 8.0/8.1 need opt-in stream separation; 8.2 removed this argument.
    options = {"mix_stderr": False} if "mix_stderr" in inspect.signature(CliRunner).parameters else {}
    return CliRunner(**options)


@pytest.mark.parametrize("recover", [False, True])
def test_windows_restore_cli_reports_refusal_without_mutation(tmp_path, monkeypatch, recover):
    from types import SimpleNamespace
    from agentbus import task_backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "restore_journal.json").write_text('{"state":"CLEANUP"}')
    before = {path.name: path.read_bytes() for path in state.iterdir()}
    monkeypatch.setattr(task_backup, "sys", SimpleNamespace(platform="win32"))
    args = ["task", "restore", "--workspace", str(tmp_path)]
    args += ["--recover"] if recover else [str(tmp_path / "missing-snapshot"), "--reason", "test"]
    result = _runner().invoke(main, args)
    assert result.exit_code != 0
    assert "Windows paired restore is disabled" in result.stderr
    assert "Traceback" not in result.stderr
    assert {path.name: path.read_bytes() for path in state.iterdir()} == before


@pytest.mark.parametrize("command", ["backup", "restore", "clock-recover"])
@pytest.mark.parametrize("selection", ["child_workspace", "child_inbox", "group_inbox", "default"])
def test_child_workspace_resolution_honors_environment_unless_overridden(tmp_path, monkeypatch, command, selection):
    from agentbus import task_backup, workspace_guard

    root = tmp_path / "supported"
    inbox_path = root / ".agentbus" / "task_inbox.db"
    with TaskInbox(inbox_path):
        pass
    unsupported = tmp_path / "unsupported"
    checked = []
    original = workspace_guard.assert_workspace_supported

    def check(path):
        checked.append(path.resolve())
        if path.resolve() == unsupported:
            raise ValueError("unsupported default filesystem")
        return original(path)

    monkeypatch.setattr(workspace_guard, "assert_workspace_supported", check)
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(unsupported if selection != "default" else root))
    monkeypatch.setattr(task_backup, "backup_paired_databases", lambda events, path, out: out)
    monkeypatch.setattr(task_backup, "recover_interrupted_restore", lambda workspace, path: False)
    prefix = ["task"]
    if selection == "group_inbox":
        prefix += ["--inbox", str(inbox_path)]
    args = prefix + [command]
    if selection == "child_workspace":
        args += ["--workspace", str(root)]
    if selection in {"child_workspace", "child_inbox", "default"} and command != "restore":
        args += ["--inbox", str(inbox_path)]
    elif selection == "child_inbox":
        args += ["--inbox", str(inbox_path)]
    if command == "backup":
        args += ["--out", str(tmp_path / "backup")]
    elif command == "restore":
        args += ["--recover"]
    else:
        args += ["--actor", "op", "--reason", "checked"]
    result = _runner().invoke(main, args)
    if selection in {"child_inbox", "group_inbox"}:
        assert result.exit_code != 0
        assert "Workspace not found" in result.stderr
        assert "Traceback" not in result.stderr
        assert root not in checked
        assert not (tmp_path / "backup").exists()
        return
    assert result.exit_code == 0, result.output
    assert root in checked
    assert unsupported not in checked
    assert isinstance(json.loads(result.stdout), dict)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_cli_installs_snapshot_and_reports_generation(tmp_path):
    from agentbus.store import EventStore
    from agentbus.task_backup import backup_paired_databases
    from agentbus.task_outbox import install_capture

    inbox_path = tmp_path / ".agentbus" / "task_inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        (tmp_path / ".agentbus" / "workspace_id").write_text("12345678-1234-4234-8234-123456789abc\n")
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={"body": "snapshot"}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={"body": "live"}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(2, "codex", {"body": "live"})
    runner = _runner()
    prefix = ["task", "restore", str(backup), "--workspace", str(tmp_path)]
    assert runner.invoke(main, prefix).exit_code == 2
    result = runner.invoke(main, prefix + ["--actor", "operator", "--reason", "recovery", "--keep-previous"])
    assert result.exit_code == 0, result.output
    output = json.loads(result.stdout)
    assert output["snapshot_generation_id"] == json.loads((backup / "manifest.json").read_text())["snapshot_generation_id"]
    assert (tmp_path / ".agentbus" / ".rollback" / "inbox.db").exists()
    assert output["previous"] == str(tmp_path / ".agentbus" / ".rollback")
    rollback = tmp_path / ".agentbus" / ".rollback"
    for db, table, column, expected in [
        (tmp_path / ".agentbus" / "events.db", "events", "payload", ["snapshot"]),
        (rollback / "events.db", "events", "payload", ["snapshot", "live"]),
        (inbox_path, "task_inbox", "envelope_json", ["snapshot"]),
        (rollback / "inbox.db", "task_inbox", "envelope_json", ["snapshot", "live"]),
    ]:
        with closing(sqlite3.connect(db)) as conn:
            assert [json.loads(row[0])["body"] for row in conn.execute(f"SELECT {column} FROM {table} ORDER BY rowid")] == expected


def test_restore_cli_recovery_and_argument_validation(tmp_path):
    runner = _runner()
    prefix = ["task", "restore", "--workspace", str(tmp_path)]
    if sys.platform != "win32":
        result = runner.invoke(main, prefix + ["--recover"])
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == {"recovered": False}
    assert runner.invoke(main, prefix).exit_code == 2
    assert runner.invoke(main, prefix + ["--recover", str(tmp_path)]).exit_code == 2
    assert runner.invoke(main, prefix + ["--recover", "--keep-previous"]).exit_code == 2
    if sys.platform != "win32":
        (tmp_path / ".agentbus" / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").touch()
        result = runner.invoke(main, prefix + ["--recover"])
        assert result.exit_code != 0
        assert "manual intervention" in result.stderr


def test_task_cli_inspection_and_audited_redrive(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "worker", {"secret": "private-value"})
        claim = inbox.claim("worker", "owner", now_ms=1, lease_ms=1)
        assert inbox.quarantine_expired(claim, now_ms=2, actor="operator", reason="unknown outcome")
    runner = _runner()
    prefix = ["task", "--inbox", str(path)]
    listing = runner.invoke(main, prefix + ["list", "--limit", "1"])
    assert listing.exit_code == 0, listing.output
    assert json.loads(listing.stdout)[0]["task_id"] == task_id
    assert "private-value" not in listing.output
    assert "private-value" not in listing.stderr
    hidden = runner.invoke(main, prefix + ["show", str(task_id)])
    assert hidden.exit_code == 0
    assert "private-value" not in hidden.output
    assert "private-value" not in hidden.stderr
    shown = runner.invoke(main, prefix + ["show", str(task_id), "--show-envelope"])
    assert json.loads(shown.stdout)["envelope"]["secret"] == "private-value"
    blank = runner.invoke(main, prefix + ["unstick", str(task_id), "--reason", " ", "--actor", "op"])
    assert blank.exit_code != 0
    done = runner.invoke(main, prefix + ["unstick", str(task_id), "--reason", "investigated", "--actor", "op"])
    assert done.exit_code == 0, done.output
    with TaskInbox(path) as inbox:
        assert inbox.task_details(task_id)["status"] == "READY"
        audit = inbox._conn.execute("SELECT actor, detail_json FROM task_audit WHERE operation='redrive'").fetchone()
        assert audit["actor"] == "op"
        assert json.loads(audit["detail_json"])["reason"] == "investigated"


def test_clock_recovery_cli_on_empty_inbox(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    runner = _runner()
    args = ["task", "clock-recover", "--inbox", str(path), "--actor", "op", "--reason", "verified"]
    result = runner.invoke(main, args)
    assert result.exit_code == 0, result.output
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='clock_recover'").fetchone()[0] == 1
    assert runner.invoke(main, args[:-1] + [" "]).exit_code != 0


def test_external_inbox_cli_respects_workspace_restore_lock(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    runner = _runner()
    rejected = runner.invoke(main, ["task", "--workspace", str(workspace), "--inbox", str(path), "list"])
    assert rejected.exit_code != 0
    assert "inbox path must be inside" in rejected.stderr
    lock = acquire_exclusive_restore_lock(tmp_path)
    try:
        result = runner.invoke(main, ["task", "--inbox", str(path), "list"])
        assert result.exit_code != 0
        assert "Database lock is held by a live workspace store" in result.stderr
    finally:
        release_restore_lock(lock)


def test_command_inbox_override_selects_and_checks_workspace(tmp_path, monkeypatch):
    from agentbus import task_backup, workspace_guard

    root = tmp_path / "other"
    inbox = root / ".agentbus" / "task_inbox.db"
    inbox.parent.mkdir(parents=True)
    inbox.write_bytes(b"not a sqlite database")
    inbox.chmod(0o600)
    checked = []
    calls = []
    monkeypatch.delenv("AGENTBUS_WORKSPACE", raising=False)
    original = workspace_guard.assert_workspace_supported

    def check(path):
        checked.append(path.resolve())
        return original(path)

    monkeypatch.setattr(workspace_guard, "assert_workspace_supported", check)
    monkeypatch.setattr(task_backup, "backup_paired_databases", lambda events, path, out: calls.append((events, path)) or out)
    monkeypatch.setattr(task_backup, "recover_interrupted_restore", lambda workspace, path: calls.append((workspace, path)) or False)
    runner = _runner()
    checked.clear()
    result = runner.invoke(main, ["task", "backup", "--inbox", str(inbox), "--out", str(tmp_path / "snapshot")])
    assert result.exit_code == 0, result.output
    assert root in checked
    assert calls[-1] == (root / ".agentbus" / "events.db", inbox)
    checked.clear()
    result = runner.invoke(main, ["task", "restore", "--inbox", str(inbox), "--recover"])
    assert result.exit_code == 0, result.output
    assert root in checked
    assert calls[-1] == (root, inbox)
    checked.clear()
    result = runner.invoke(main, ["task", "--inbox", str(inbox), "backup", "--out", str(tmp_path / "snapshot")])
    assert result.exit_code == 0, result.output
    assert root in checked
    assert calls[-1] == (root / ".agentbus" / "events.db", inbox)
    checked.clear()
    result = runner.invoke(main, ["task", "--inbox", str(inbox), "restore", "--recover"])
    assert result.exit_code == 0, result.output
    assert root in checked
    assert calls[-1] == (root, inbox)
    checked.clear()
    result = runner.invoke(main, ["task", "--inbox", str(inbox), "list"])
    assert result.exit_code != 0
    assert "file is not a database" in result.stderr
    assert root in checked


def test_group_inbox_refuses_missing_environment_workspace(tmp_path, monkeypatch):
    root = tmp_path / "valid"
    inbox = root / ".agentbus" / "task_inbox.db"
    inbox.parent.mkdir(parents=True)
    inbox.write_bytes(b"invalid")
    inbox.chmod(0o600)
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(tmp_path / "missing"))
    result = _runner().invoke(main, ["task", "--inbox", str(inbox), "list"])
    assert result.exit_code != 0
    assert "Workspace not found" in result.stderr
    assert "file is not a database" not in result.stderr
    assert inbox.read_bytes() == b"invalid"
