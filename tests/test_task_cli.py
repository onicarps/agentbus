import json
import sqlite3
from contextlib import closing

from click.testing import CliRunner

from agentbus.cli import main
from agentbus.task_inbox import TaskInbox
from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock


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
    runner = CliRunner()
    prefix = ["task", "restore", str(backup), "--workspace", str(tmp_path)]
    assert runner.invoke(main, prefix).exit_code == 2
    result = runner.invoke(main, prefix + ["--actor", "operator", "--reason", "recovery", "--keep-previous"])
    assert result.exit_code == 0, result.output
    output = json.loads(result.output)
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
    runner = CliRunner()
    prefix = ["task", "restore", "--workspace", str(tmp_path)]
    result = runner.invoke(main, prefix + ["--recover"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {"recovered": False}
    assert runner.invoke(main, prefix).exit_code == 2
    assert runner.invoke(main, prefix + ["--recover", str(tmp_path)]).exit_code == 2
    assert runner.invoke(main, prefix + ["--recover", "--keep-previous"]).exit_code == 2
    (tmp_path / ".agentbus" / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").touch()
    result = runner.invoke(main, prefix + ["--recover"])
    assert result.exit_code != 0
    assert "manual intervention" in result.output


def test_task_cli_inspection_and_audited_redrive(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "worker", {"secret": "private-value"})
        claim = inbox.claim("worker", "owner", now_ms=1, lease_ms=1)
        assert inbox.quarantine_expired(claim, now_ms=2, actor="operator", reason="unknown outcome")
    runner = CliRunner()
    prefix = ["task", "--inbox", str(path)]
    listing = runner.invoke(main, prefix + ["list", "--limit", "1"])
    assert listing.exit_code == 0, listing.output
    assert json.loads(listing.output)[0]["task_id"] == task_id
    assert "private-value" not in listing.output
    hidden = runner.invoke(main, prefix + ["show", str(task_id)])
    assert hidden.exit_code == 0
    assert "private-value" not in hidden.output
    shown = runner.invoke(main, prefix + ["show", str(task_id), "--show-envelope"])
    assert json.loads(shown.output)["envelope"]["secret"] == "private-value"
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
    runner = CliRunner()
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
    runner = CliRunner()
    rejected = runner.invoke(main, ["task", "--workspace", str(workspace), "--inbox", str(path), "list"])
    assert rejected.exit_code != 0
    assert "inbox path must be inside" in rejected.output
    lock = acquire_exclusive_restore_lock(tmp_path)
    try:
        result = runner.invoke(main, ["task", "--inbox", str(path), "list"])
        assert result.exit_code != 0
        assert "Database restore is currently in progress" in result.output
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
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(tmp_path))
    original = workspace_guard.assert_workspace_supported

    def check(path):
        checked.append(path.resolve())
        return original(path)

    monkeypatch.setattr(workspace_guard, "assert_workspace_supported", check)
    monkeypatch.setattr(task_backup, "backup_paired_databases", lambda events, path, out: calls.append((events, path)) or out)
    monkeypatch.setattr(task_backup, "recover_interrupted_restore", lambda workspace, path: calls.append((workspace, path)) or False)
    runner = CliRunner()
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
    assert "file is not a database" in result.output
    assert root in checked


def test_group_inbox_ignores_missing_default_workspace(tmp_path, monkeypatch):
    root = tmp_path / "valid"
    inbox = root / ".agentbus" / "task_inbox.db"
    inbox.parent.mkdir(parents=True)
    inbox.write_bytes(b"invalid")
    inbox.chmod(0o600)
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(tmp_path / "missing"))
    result = CliRunner().invoke(main, ["task", "--inbox", str(inbox), "list"])
    assert "file is not a database" in result.output
