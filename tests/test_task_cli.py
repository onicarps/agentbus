import json
import inspect
import os
import sqlite3
import sys
from contextlib import closing

from click.testing import CliRunner
import pytest

from agentbus.cli import main
from agentbus.task_inbox import TaskInbox, _CURRENT_SCHEMA_VERSION
from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock


def _runner():
    # Click 8.0/8.1 need opt-in stream separation; 8.2 removed this argument.
    options = {"mix_stderr": False} if "mix_stderr" in inspect.signature(CliRunner).parameters else {}
    return CliRunner(**options)


def test_capture_install_rejects_selected_shadow_inbox(tmp_path):
    from agentbus.store import EventStore

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    with TaskInbox(tmp_path / ".agentbus" / "task_inbox.db", workspace=tmp_path):
        pass
    shadow = tmp_path / ".agentbus" / "selected.db"
    with TaskInbox(shadow, workspace=tmp_path) as inbox:
        inbox._conn.execute("CREATE TABLE task_shadow_mode (id INTEGER)")
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(shadow), "capture-install", "--route", "codex:agy"])
    assert result.exit_code != 0
    assert "shadow" in result.stderr.lower()
    with sqlite3.connect(tmp_path / ".agentbus" / "events.db") as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='inbox_capture_meta'").fetchone()
    with sqlite3.connect(shadow) as db:
        db.execute("DROP TABLE task_shadow_mode")
    control = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(shadow), "capture-install", "--route", "codex:agy"])
    assert control.exit_code == 0, control.output


@pytest.mark.parametrize("error", [FileNotFoundError("gone"), PermissionError("denied")])
def test_capture_status_wal_stat_errors(tmp_path, monkeypatch, error):
    from pathlib import Path

    original = Path.stat
    inbox = tmp_path.resolve() / '.agentbus' / 'selected.db'
    inbox.parent.mkdir()
    inbox.touch()
    wal = inbox.with_name(inbox.name + '-wal')
    attempted = []

    def stat(path, *args, **kwargs):
        if path == wal:
            attempted.append(path)
            raise error
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", stat)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(inbox), "capture-status"])
    assert attempted == [wal]
    if isinstance(error, FileNotFoundError):
        assert result.exit_code == 0, result.output
        assert json.loads(result.output)["inbox_wal_bytes"] == 0
    else:
        assert result.exit_code != 0
        assert "denied" in result.stderr


def test_windows_pid_alive_uses_read_only_process_query(monkeypatch):
    import ctypes
    from types import SimpleNamespace
    from agentbus import swarm

    class Function:
        def __init__(self, func):
            self.func = func

        def __call__(self, *args):
            return self.func(*args)

    calls = []
    kernel = SimpleNamespace(
        OpenProcess=Function(lambda access, inherit, pid: calls.append((access, inherit, pid)) or 123),
        WaitForSingleObject=Function(lambda handle, timeout: calls.append((handle, timeout)) or 0x102),
        CloseHandle=Function(lambda handle: calls.append(handle) or 1),
    )
    monkeypatch.setattr(swarm, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(ctypes, "WinDLL", lambda *args, **kwargs: kernel, raising=False)
    monkeypatch.setattr(os, "kill", lambda *args: pytest.fail("os.kill called"))
    assert swarm._pid_alive(42)
    assert calls == [(0x00100000, False, 42), (123, 0), 123]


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
    from agentbus.store import EventStore

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    path = tmp_path / "inbox.db"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        task_id = inbox.enqueue(1, "worker", {"secret": "private-value"})
        claim = inbox.claim("worker", "owner", now_ms=1, lease_ms=1)
        assert inbox.quarantine_expired(claim, now_ms=2, actor="operator", reason="unknown outcome")
    runner = _runner()
    prefix = ["task", "--workspace", str(tmp_path), "--inbox", str(path)]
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
    blank = runner.invoke(main, prefix + ["unstick", str(task_id), "--reason", " ", "--actor", "op", "--reconciled-unknown-outcome"])
    assert blank.exit_code != 0
    assert "reason" in blank.stderr.lower()
    done = runner.invoke(main, prefix + ["unstick", str(task_id), "--reason", "investigated", "--actor", "op", "--reconciled-unknown-outcome"])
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
    release_restore_lock(acquire_exclusive_restore_lock(root))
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


_SQLITE_MAX = 9223372036854775807


def _tree(root):
    return {
        str(path.relative_to(root)): (path.read_bytes() if path.is_file() else None)
        for path in sorted(root.rglob("*"))
    }


def _unsupported_inbox(path, kind, journal_mode="delete"):
    path.parent.mkdir(parents=True, exist_ok=True)
    if kind == "empty":
        path.write_bytes(b"")
    else:
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(f"PRAGMA journal_mode = {journal_mode}").fetchone()[0] == journal_mode
            if kind == "unrelated":
                conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
            elif kind == "unsupported_version":
                conn.execute("CREATE TABLE task_inbox (task_id INTEGER PRIMARY KEY)")
                conn.execute("PRAGMA user_version = 99")
            elif kind == "legacy_version":
                conn.execute(
                    "CREATE TABLE task_inbox (task_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER, "
                    "recipient TEXT, envelope_json TEXT, status TEXT, available_ms INTEGER, owner TEXT, "
                    "lease_until_ms INTEGER, fence INTEGER, attempts INTEGER)"
                )
                conn.execute("PRAGMA user_version = 1")
            else:
                conn.execute(
                    "CREATE TABLE task_inbox (task_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER, "
                    "recipient TEXT, envelope_json TEXT, status TEXT, available_ms INTEGER, owner TEXT, "
                    "lease_until_ms INTEGER, fence INTEGER, attempts INTEGER, consecutive_crashes INTEGER, "
                    "consecutive_unknown INTEGER, delivered INTEGER, target_runner TEXT)"
                )
                conn.execute(
                    "CREATE TABLE task_audit (audit_id INTEGER PRIMARY KEY, task_id INTEGER, at_ms INTEGER, "
                    "actor TEXT, operation TEXT, detail_json TEXT)"
                )
                version = _CURRENT_SCHEMA_VERSION if kind == "missing_column" else 6
                conn.execute(f"PRAGMA user_version = {version}")
            conn.commit()
    path.chmod(0o600)


@pytest.mark.parametrize(("kind", "journal_mode"), [
    ("empty", "delete"),
    ("unrelated", "delete"),
    ("unrelated", "wal"),
    ("unsupported_version", "delete"),
    ("unsupported_version", "wal"),
    ("legacy_version", "delete"),
    ("legacy_version", "wal"),
    ("missing_column", "delete"),
    ("v6_requires_migration", "delete"),
])
@pytest.mark.parametrize("command", [["list"], ["show", "1"]])
def test_task_inspection_refuses_unsupported_inbox_without_mutation(tmp_path, kind, journal_mode, command):
    workspace = tmp_path / "workspace"
    path = workspace / ".agentbus" / "task_inbox.db"
    _unsupported_inbox(path, kind, journal_mode)
    # Initialize exclusion first so this fixture reaches schema validation.
    # A workspace missing its mutex now refuses before any SQLite open.
    release_restore_lock(acquire_exclusive_restore_lock(workspace))
    before = _tree(workspace)
    result = _runner().invoke(main, ["task", "--workspace", str(workspace), "--inbox", str(path)] + command)
    assert result.exit_code == 1, result.output
    assert "Traceback" not in result.stderr
    assert "inbox" in result.stderr and "schema" in result.stderr
    if kind == "missing_column":
        assert "required columns are missing" in result.stderr
    if kind == "v6_requires_migration":
        assert "version 6 requires migration" in result.stderr
    assert not isinstance(result.exception, (sqlite3.Error, OverflowError))
    after = _tree(workspace)
    if journal_mode == "wal":
        # Schema refusal follows SQLite's own read-only WAL open, which may add
        # only its coordination sidecars; durable state and other files stay put.
        assert {name: data for name, data in after.items() if name in before} == before
        assert set(after) - set(before) <= {".agentbus/task_inbox.db-wal", ".agentbus/task_inbox.db-shm"}
        assert after.get(".agentbus/task_inbox.db-wal", b"") == b""
    else:
        assert after == before


def test_task_inspection_uses_read_only_connection_and_sees_live_wal(tmp_path, monkeypatch):
    from agentbus import task_inbox

    workspace = tmp_path / "workspace"
    path = workspace / ".agentbus" / "task_inbox.db"
    opened = []
    original_connect = sqlite3.connect

    def connect(database, *args, **kwargs):
        opened.append((str(database), kwargs.get("uri", False)))
        return original_connect(database, *args, **kwargs)

    runner = _runner()
    prefix = ["task", "--inbox", str(path)]
    with TaskInbox(path) as writer:
        task_id = writer.enqueue(1, "worker", {"secret": "private-value"})
        assert writer._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert os.path.getsize(str(path) + "-wal") > 0
        monkeypatch.setattr(task_inbox.sqlite3, "connect", connect)
        names = sorted(p.name for p in path.parent.iterdir())
        database = path.read_bytes()
        listing = runner.invoke(main, prefix + ["list"])
        assert listing.exit_code == 0, listing.output
        assert [row["task_id"] for row in json.loads(listing.stdout)] == [task_id]
        assert "private-value" not in listing.output
        hidden = runner.invoke(main, prefix + ["show", str(task_id)])
        assert hidden.exit_code == 0, hidden.output
        assert json.loads(hidden.stdout)["envelope"] == "[REDACTED]"
        assert "private-value" not in hidden.output
        shown = runner.invoke(main, prefix + ["show", str(task_id), "--show-envelope"])
        assert json.loads(shown.stdout)["envelope"]["secret"] == "private-value"
        assert sorted(p.name for p in path.parent.iterdir()) == names
        assert path.read_bytes() == database
        monkeypatch.setattr(task_inbox.sqlite3, "connect", original_connect)
    assert len(opened) == 3
    for database, uri in opened:
        assert uri and database.endswith("?mode=ro") and "immutable" not in database
    # Without a live WAL, SQLite's read-only WAL protocol may add only its own
    # coordination sidecars; the database and all inbox state stay untouched.
    before = _tree(workspace)
    assert not any(name.endswith(("-wal", "-shm")) for name in before)
    missing = runner.invoke(main, prefix + ["show", "2"])
    assert missing.exit_code == 1
    assert "task not found" in missing.stderr
    listing = runner.invoke(main, prefix + ["list"])
    assert listing.exit_code == 0, listing.output
    after = _tree(workspace)
    assert {name: data for name, data in after.items() if name in before} == before
    assert set(after) - set(before) <= {".agentbus/task_inbox.db-wal", ".agentbus/task_inbox.db-shm"}
    assert after.get(".agentbus/task_inbox.db-wal", b"") == b""
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert [row["task_id"] for row in inbox.list_tasks()] == [task_id]


def test_task_inspection_refuses_unresolved_restore_without_recovery(tmp_path):
    workspace = tmp_path / "workspace"
    path = workspace / ".agentbus" / "task_inbox.db"
    with TaskInbox(path):
        pass
    (path.parent / "restore_journal.json").write_text('{"state":"CLEANUP"}')
    before = _tree(workspace)
    for command in (["list"], ["show", "1"]):
        result = _runner().invoke(main, ["task", "--inbox", str(path)] + command)
        assert result.exit_code == 1, result.output
        assert "restore" in result.stderr
        assert "Traceback" not in result.stderr
    assert _tree(workspace) == before


@pytest.mark.parametrize(("args", "accepted"), [
    (["list", "--after-id", "0"], True),
    (["list", "--after-id", str(_SQLITE_MAX)], True),
    (["list", "--after-id", "-1"], False),
    (["list", "--after-id", str(_SQLITE_MAX + 1)], False),
    (["show", "1"], True),
    (["show", str(_SQLITE_MAX)], True),
    (["show", "0"], False),
    (["show", str(_SQLITE_MAX + 1)], False),
    (["unstick", "1", "--reason", "checked", "--actor", "op"], True),
    (["unstick", str(_SQLITE_MAX), "--reason", "checked", "--actor", "op"], True),
    (["unstick", "0", "--reason", "checked", "--actor", "op"], False),
    (["unstick", str(_SQLITE_MAX + 1), "--reason", "checked", "--actor", "op"], False),
])
def test_task_identifiers_are_bounded_by_sqlite_integer_range(tmp_path, monkeypatch, args, accepted):
    from agentbus import task_inbox

    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    if not accepted:
        def refuse(*_args, **_kwargs):
            raise AssertionError("rejected input reached the inbox")

        monkeypatch.setattr(task_inbox.sqlite3, "connect", refuse)
    result = _runner().invoke(main, ["task", "--inbox", str(path)] + args)
    assert "Traceback" not in result.stderr
    assert not isinstance(result.exception, (OverflowError, AssertionError))
    if not accepted:
        assert result.exit_code == 2
        assert "Invalid value" in result.stderr
    elif args[0] == "list":
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == []
    else:
        assert result.exit_code == 1
        assert "not found" in result.stderr

_LOCK_PROBE = """
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("blocked")
else:
    print("acquired")
finally:
    os.close(fd)
"""


def _external_lock_probe(path):
    import subprocess

    probe = subprocess.run(
        [sys.executable, "-c", _LOCK_PROBE, str(path)], capture_output=True, text=True, timeout=30, check=True
    )
    return probe.stdout.strip()


@pytest.mark.skipif(os.name == "nt", reason="POSIX record-lock semantics")
def test_task_inspection_preserves_same_process_sqlite_locks(tmp_path, monkeypatch):
    from agentbus.task_inbox import TaskInboxReader

    path = tmp_path / "inbox.db"
    raw_opens = []
    original_open = os.open

    def tracking_open(target, *args, **kwargs):
        if os.path.abspath(os.fspath(target)) == str(path):
            raw_opens.append(target)
        return original_open(target, *args, **kwargs)

    with TaskInbox(path) as writer:
        task_id = writer.enqueue(1, "worker", {"body": "live"})
        assert writer._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        monkeypatch.setattr(os, "open", tracking_open)
        assert _external_lock_probe(path) == "blocked"
        with TaskInboxReader(path) as reader:
            assert [row["task_id"] for row in reader.list_tasks()] == [task_id]
            assert _external_lock_probe(path) == "blocked"
        assert _external_lock_probe(path) == "blocked"
        listing = _runner().invoke(main, ["task", "--inbox", str(path), "list"])
        assert listing.exit_code == 0, listing.output
        assert _external_lock_probe(path) == "blocked"
        path.chmod(0o640)
        with pytest.raises(ValueError, match="permissions must be private"):
            TaskInboxReader(path)
        path.chmod(0o600)
        assert _external_lock_probe(path) == "blocked"
        link = tmp_path / "inbox-link.db"
        os.link(path, link)
        with pytest.raises(ValueError, match="without hard links"):
            TaskInboxReader(path)
        link.unlink()
        assert _external_lock_probe(path) == "blocked"
        assert raw_opens == []
        writer.enqueue(2, "worker", {"body": "after"})
    assert _external_lock_probe(path) == "acquired"


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires FIFOs")
@pytest.mark.parametrize("target", ["inbox", "restore_lock"])
@pytest.mark.parametrize("command", [["list"], ["show", "1"]])
def test_task_inspection_refuses_fifo_without_blocking(tmp_path, target, command):
    import subprocess

    if target == "inbox":
        path = tmp_path / "inbox.db"
        os.mkfifo(path, 0o600)
        expected = "inbox must be a regular file"
    else:
        path = tmp_path / "workspace" / ".agentbus" / "task_inbox.db"
        with TaskInbox(path):
            pass
        lock = path.parent / "restore.lock"
        lock.unlink()
        os.mkfifo(lock, 0o600)
        expected = "restore lock must be a regular file"
    env = {key: value for key, value in os.environ.items() if key not in {"AGENTBUS_WORKSPACE", "PYTHONPATH"}}
    result = subprocess.run(
        [sys.executable, "-c", "from agentbus.cli import main; main()", "task", "--inbox", str(path)] + command,
        capture_output=True, text=True, timeout=15, env=env, cwd=tmp_path,
    )
    assert result.returncode == 1, (result.stdout, result.stderr)
    assert expected in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.skipif(os.name == "nt", reason="POSIX ownership metadata")
@pytest.mark.parametrize("kind", ["nonprivate", "hardlinked"])
@pytest.mark.parametrize("command", [["list"], ["show", "1"]])
def test_task_inspection_refuses_unsafe_inbox_metadata_without_opening(tmp_path, monkeypatch, kind, command):
    from agentbus import task_inbox

    workspace = tmp_path / "workspace"
    path = workspace / ".agentbus" / "task_inbox.db"
    with TaskInbox(path):
        pass
    if kind == "nonprivate":
        path.chmod(0o644)
        expected = "permissions must be private"
    else:
        os.link(path, workspace / "copy.db")
        expected = "without hard links"
    before = _tree(workspace)

    def refuse(*_args, **_kwargs):
        raise AssertionError("unsafe inbox reached SQLite")

    monkeypatch.setattr(task_inbox.sqlite3, "connect", refuse)
    result = _runner().invoke(main, ["task", "--inbox", str(path)] + command)
    assert result.exit_code == 1, result.output
    assert expected in result.stderr
    assert "Traceback" not in result.stderr
    assert _tree(workspace) == before


def test_cutover_resolves_child_inbox_and_reports_invalid_runner_yaml(tmp_path, monkeypatch):
    from agentbus.store import EventStore

    monkeypatch.delenv("AGENTBUS_WORKSPACE", raising=False)
    monkeypatch.chdir(tmp_path)
    child = tmp_path / "child"
    ab = child / ".agentbus"
    ab.mkdir(parents=True)
    with EventStore(child):
        pass
    inbox_path = ab / "task_inbox.db"
    (ab / "runner.bad.yaml").write_text("runner_id: [unterminated\n", encoding="utf-8")
    res = _runner().invoke(main, [
        "task", "cutover", "--recipient", "codex", "--sender", "agy", "--inbox", str(inbox_path), "--dry-run",
    ])
    assert res.exit_code != 0
    assert "runner.bad.yaml" in res.stderr
    (ab / "runner.bad.yaml").unlink()
    ok = _runner().invoke(main, [
        "task", "cutover", "--recipient", "codex", "--sender", "agy", "--inbox", str(inbox_path), "--dry-run",
    ])
    assert ok.exit_code == 0, ok.output


def test_task_cli_unstick_requires_reconciling_unknown_adapter_outcome(tmp_path):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "worker", {})
        claim = inbox.claim("worker", "owner", lease_ms=60_000)
        assert inbox.quarantine_claim(claim, actor="owner", reason="adapter outcome unknown", unknown_outcome=True)
    runner = _runner()
    prefix = ["task", "--inbox", str(path), "unstick", str(task_id), "--reason", "retry", "--actor", "op"]
    generic = runner.invoke(main, prefix)
    assert generic.exit_code != 0
    assert "--reconciled-unknown-outcome" in generic.stderr
    with TaskInbox(path) as inbox:
        assert inbox.task_details(task_id)["status"] == "QUARANTINE"
    reconciled = runner.invoke(main, prefix + ["--reconciled-unknown-outcome"])
    assert reconciled.exit_code == 0, reconciled.output
    with TaskInbox(path) as inbox:
        assert inbox.task_details(task_id)["status"] == "READY"
        audit = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='redrive'").fetchone()
        assert json.loads(audit["detail_json"]) == {"reason": "retry", "reconciled_unknown_outcome": True}


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "1e20"])
def test_route_rejects_nonfinite_interval_before_start(tmp_path, monkeypatch, value):
    from agentbus import source_connection

    monkeypatch.setattr(source_connection, "open_source_connection", lambda *a, **kw: pytest.fail("routing started"))
    (tmp_path / "inbox.db").touch()
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(tmp_path / "inbox.db"), "route", "--once", f"--interval={value}"])
    assert result.exit_code != 0
    assert "interval" in result.stderr


def test_capture_status_ignores_quarantined_pin(tmp_path, monkeypatch):
    from agentbus import source_connection
    from agentbus.store import EventStore
    from agentbus.task_outbox import install_capture

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')])
        older, _ = store.publish(topic='test', producer_id='agy', schema_version='1.0',
                              payload={'body': 'quarantined'}, skip_rbac=True)
        newer, _ = store.publish(topic='test', producer_id='agy', schema_version='1.0',
                              payload={'body': 'pending'}, skip_rbac=True)
        assert 0 < older.event_id < newer.event_id
        event_id = newer.event_id
        store._conn.execute("UPDATE events SET timestamp=? WHERE event_id=?", ("2026-01-01T00:00:00Z", older.event_id))
        store._conn.execute("UPDATE events SET timestamp=? WHERE event_id=?", ("2026-01-01T00:01:00Z", event_id))
        store._conn.execute("INSERT INTO inbox_outbox (event_id, recipient, envelope_json, state) VALUES (?, 'codex', '{}', 'QUARANTINE')", (older.event_id,))
        store._conn.execute("INSERT INTO inbox_outbox (event_id, recipient, envelope_json, state) VALUES (?, 'codex', '{}', 'PENDING')", (event_id,))
        store._conn.commit()
    original = source_connection.open_source_connection

    def fixed_clock(*args, **kwargs):
        connection = original(*args, **kwargs)
        def julian(value):
            with sqlite3.connect(":memory:") as clock:
                return clock.execute("SELECT julianday(?)", ("2026-01-01T00:03:00Z" if value == "now" else value,)).fetchone()[0]
        connection.create_function("julianday", 1, julian)
        return connection

    monkeypatch.setattr(source_connection, "open_source_connection", fixed_clock)
    result = _runner().invoke(main, ['task', '--workspace', str(tmp_path), 'capture-status'])
    assert result.exit_code == 0, result.output
    status = json.loads(result.output)
    assert status['pinned_event_id'] == event_id
    assert status['pin_age_seconds'] == pytest.approx(120, abs=0.001)


def test_capture_status_reads_one_snapshot(tmp_path, monkeypatch):
    from agentbus import source_connection
    from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError
    from agentbus.store import EventStore

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    try:
        with closing(EventStore(tmp_path, auto_prune=False)):
            pass
    except UnsafeSQLiteRuntimeError as exc:
        pytest.skip(str(exc))
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "capture-install", "--route", "codex:agy"])
    assert result.exit_code == 0, result.output
    db_path = tmp_path / ".agentbus" / "events.db"
    with sqlite3.connect(db_path) as writer:
        writer.execute("INSERT INTO inbox_outbox (event_id, recipient, envelope_json, state) VALUES (1, 'codex', '{}', 'PENDING')")
    original = source_connection.open_source_connection
    mutated = []
    reads = []

    def traced(*args, **kwargs):
        conn = original(*args, **kwargs)
        def trace(sql):
            if "SELECT min(event_id) FROM inbox_outbox" in sql:
                reads.append("pin")
            elif "SELECT recipient,count(*) FROM inbox_outbox" in sql:
                reads.append("backlog")
                assert reads == ["pin", "backlog"]
                with sqlite3.connect(db_path, timeout=1) as writer:
                    writer.execute("UPDATE inbox_outbox SET state='QUARANTINE' WHERE event_id=1")
                    writer.execute("INSERT INTO inbox_outbox (event_id, recipient, envelope_json, state) VALUES (2, 'agy', '{}', 'PENDING')")
                mutated.append(True)
        conn.set_trace_callback(trace)
        return conn

    monkeypatch.setattr(source_connection, "open_source_connection", traced)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "capture-status"])
    assert result.exit_code == 0, result.output
    assert mutated == [True]
    assert reads == ["pin", "backlog"]
    status = json.loads(result.output)
    assert (status["pinned_event_id"], status["backlog_by_recipient"]) == (1, {"codex": 1})
    with sqlite3.connect(db_path) as writer:
        assert writer.execute("SELECT event_id, recipient FROM inbox_outbox WHERE state='PENDING'").fetchall() == [(2, "agy")]


def test_route_rejects_excessive_interval(tmp_path):
    (tmp_path / "inbox.db").touch()
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "--inbox", str(tmp_path / "inbox.db"), "route", "--once", "--interval=1e20"])
    assert result.exit_code != 0
    assert "interval" in result.stderr


@pytest.mark.parametrize("reconciled", [False, True])
def test_unstick_reports_expired_source_sla(tmp_path, monkeypatch, reconciled):
    import time

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        task_id = inbox.enqueue(1, "worker", {})
        claim = inbox.claim("worker", "owner", lease_ms=60_000)
        assert inbox.quarantine_claim(claim, actor="owner", reason="unknown", unknown_outcome=True)
    monkeypatch.setattr(TaskInbox, "_source_expiry", lambda self, event, recipient: (False, time.time() / 86400 + 2440587.5 - 1))
    args = ["task", "--inbox", str(path), "unstick", str(task_id), "--reason", "retry", "--actor", "op"]
    result = _runner().invoke(main, args + (["--reconciled-unknown-outcome"] if reconciled else []))
    assert result.exit_code != 0
    assert "source SLA has expired" in result.stderr
    assert "--reconciled-unknown-outcome" not in result.stderr
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT status FROM task_inbox WHERE task_id = ?", (task_id,)).fetchone() == ("QUARANTINE",)


@pytest.mark.parametrize('selected', ['one', 'two', 'external'])
def test_unstick_pins_preserved_checkpoint_across_runs_dirs(tmp_path, selected, monkeypatch):
    from dataclasses import asdict
    from agentbus.runner.loop import _wake_digest
    from agentbus.runner import load_runner_config, run_once
    from agentbus.runner.intake import envelope_from_queue_record, rehydrate_wake
    from agentbus.runner.adapters.echo import EchoAdapter
    from agentbus.store import EventStore
    from agentbus.workspace_identity import ensure_workspace_id

    ab = tmp_path / '.agentbus'
    ab.mkdir()
    path = ab / 'task_inbox.db'
    (ab / 'runner.one.yaml').write_text('runner_id: one\nproducer_id: worker\naccept_to: [worker]\nintake:\n  mode: task_inbox\nruns_dir: runs-one\n')
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='sender', schema_version='1.0',
            payload={'from': 'sender', 'to': 'worker', 'summary': 'work'}, skip_rbac=True, skip_intercept=True)
        record = event.to_dict()
        candidate = envelope_from_queue_record(record)
        candidate.source = 'task_inbox'
        wake = rehydrate_wake(tmp_path, store, candidate, allow_ineligible=True)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        task_id = inbox.enqueue(1, 'worker', record)
        claim = inbox.claim('worker', 'owner', lease_ms=60000, runner_id='one')
        assert inbox.quarantine_claim(claim, actor='owner', reason='unknown', unknown_outcome=True)
    checkpoint = tmp_path / 'runs-one' / 'one' / '1' / 'turn.json'
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps({'runner_id': 'one', 'workspace_id': ensure_workspace_id(tmp_path),
        'wake': asdict(wake), 'wake_digest': _wake_digest(wake),
        'result': {'status': 'ok', 'summary': 'done'}, 'scan_from_event_id': 0}))
    args = ['task', '--workspace', str(tmp_path), '--inbox', str(path), 'unstick', str(task_id),
            '--reason', 'reconciled', '--actor', 'op', '--reconciled-unknown-outcome']
    (ab / 'runner.two.yaml').write_text('runner_id: two\nproducer_id: worker\naccept_to: [worker]\nintake:\n  mode: task_inbox\nruns_dir: runs-two\n')
    second = tmp_path / 'runs-two' / 'two' / '1' / 'turn.json'
    second.parent.mkdir(parents=True)
    second.write_text(json.dumps({**json.loads(checkpoint.read_text()), 'runner_id': 'two'}))
    ambiguous = _runner().invoke(main, args)
    assert ambiguous.exit_code != 0
    assert "--target-runner" in ambiguous.stderr
    conflict = _runner().invoke(main, args + ['--target-runner', 'unrelated'])
    assert conflict.exit_code != 0
    assert 'conflicts with discovered checkpoint holders' in conflict.stderr
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)['status'] == 'QUARANTINE'
    if selected == 'external':
        checkpoint.unlink()
        second.unlink()
    result = _runner().invoke(main, args + ['--target-runner', selected])
    assert result.exit_code == 0, result.output
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)['target_runner'] == selected
        assert inbox.claim('worker', 'other', runner_id='two' if selected == 'one' else 'one') is None
        audit = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='redrive'").fetchone()
        assert json.loads(audit[0])['target_runner'] == selected
    config_path = ab / f'runner.{selected}.yaml'
    if selected == 'external':
        config_path.write_text('runner_id: external\nproducer_id: worker\naccept_to: [worker]\nintake:\n  mode: task_inbox\nruns_dir: runs-external\n')
    calls = []
    original = EchoAdapter.start_turn
    def track(self, *args, **kwargs):
        calls.append(True)
        return original(self, *args, **kwargs)
    monkeypatch.setattr(EchoAdapter, 'start_turn', track)
    outcome = run_once(tmp_path, load_runner_config(config_path))
    assert outcome[0]['status'] == 'processed', outcome
    assert calls == ([True] if selected == 'external' else [])
    if selected != 'external':
        assert outcome[0]['summary'] == 'done'
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)['status'] == 'DONE'


@pytest.mark.parametrize('mismatch', ['recipient', 'digest'])
def test_unstick_rejects_unrelated_checkpoint(tmp_path, mismatch):
    from dataclasses import asdict
    from agentbus.cli import _unstick_checkpoint_holders
    from agentbus.runner.intake import envelope_from_queue_record
    from agentbus.runner.loop import _wake_digest
    from agentbus.workspace_identity import ensure_workspace_id

    ab = tmp_path / '.agentbus'
    ab.mkdir()
    (ab / 'runner.one.yaml').write_text('runner_id: one\nproducer_id: worker\naccept_to: [worker]\nintake:\n  mode: task_inbox\nruns_dir: runs-one\n')
    record = {'event_id': 1, 'topic': 'okf/handoff', 'producer_id': 'sender',
              'payload': {'from': 'sender', 'to': 'worker', 'summary': 'work'}}
    if mismatch == 'recipient':
        record['payload']['to'] = 'other'
    wake = envelope_from_queue_record(record)
    wake.source = 'task_inbox'
    if mismatch == 'digest':
        wake.summary = 'unrelated'
    checkpoint = tmp_path / 'runs-one' / 'one' / '1' / 'turn.json'
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps({'runner_id': 'one', 'workspace_id': ensure_workspace_id(tmp_path),
        'wake': asdict(wake), 'wake_digest': _wake_digest(wake),
        'result': {'status': 'ok', 'summary': 'done'}, 'scan_from_event_id': 0}))
    assert _unstick_checkpoint_holders(tmp_path, 1, 'worker', json.dumps(record)) == set()


def test_unstick_accepts_config_symlink_and_rejects_invalid_targets(tmp_path):
    from dataclasses import asdict
    from agentbus.cli import _unstick_checkpoint_holders
    from agentbus.runner.intake import envelope_from_queue_record
    from agentbus.runner.loop import _wake_digest
    from agentbus.workspace_identity import ensure_workspace_id
    from test_runner_task_inbox import _symlink_or_skip

    ab = tmp_path / '.agentbus'
    ab.mkdir()
    target = tmp_path / 'config.yaml'
    target.write_text('runner_id: one\nproducer_id: worker\naccept_to: [worker]\nintake:\n  mode: task_inbox\nruns_dir: runs-one\n')
    link = ab / 'runner.one.yaml'
    _symlink_or_skip(link, str(target))
    record = {'event_id': 1, 'topic': 'okf/handoff', 'producer_id': 'sender',
              'payload': {'from': 'sender', 'to': 'worker', 'summary': 'work'}}
    wake = envelope_from_queue_record(record)
    wake.source = 'task_inbox'
    checkpoint = tmp_path / 'runs-one' / 'one' / '1' / 'turn.json'
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps({'runner_id': 'one', 'workspace_id': ensure_workspace_id(tmp_path),
        'wake': asdict(wake), 'wake_digest': _wake_digest(wake),
        'result': {'status': 'ok', 'summary': 'done'}, 'scan_from_event_id': 0}))
    assert _unstick_checkpoint_holders(tmp_path, 1, 'worker', json.dumps(record)) == {'one'}
    target.unlink()
    with pytest.raises(OSError):
        _unstick_checkpoint_holders(tmp_path, 1, 'worker', '{}')
    link.unlink()
    directory = tmp_path / 'directory'
    directory.mkdir()
    _symlink_or_skip(link, str(directory), target_is_directory=True)
    with pytest.raises(ValueError):
        _unstick_checkpoint_holders(tmp_path, 1, 'worker', '{}')


@pytest.mark.parametrize('mode,producer,other_inbox,accepts', [('wake_file', 'worker', False, True), ('task_inbox', 'other', False, True), ('task_inbox', 'worker', True, True), ('task_inbox', 'worker', False, False)])
def test_unstick_refuses_checkpoint_holder_that_cannot_claim(tmp_path, mode, producer, other_inbox, accepts):
    from dataclasses import asdict
    from agentbus.runner.intake import envelope_from_queue_record
    from agentbus.runner.loop import _wake_digest
    from agentbus.workspace_identity import ensure_workspace_id

    ab = tmp_path / '.agentbus'
    ab.mkdir()
    (ab / 'runner.one.yaml').write_text(
        f'runner_id: one\nproducer_id: {producer}\naccept_to: [{"worker" if accepts else "other"}]\nintake:\n  mode: {mode}\n'
        f'  inbox_path: {".agentbus/other.db" if other_inbox else ".agentbus/task_inbox.db"}\nruns_dir: runs-one\n')
    record = {'event_id': 1, 'topic': 'okf/handoff', 'producer_id': 'sender',
              'payload': {'from': 'sender', 'to': 'worker', 'summary': 'work'}}
    wake = envelope_from_queue_record(record)
    wake.source = 'task_inbox'
    checkpoint = tmp_path / 'runs-one' / 'one' / '1' / 'turn.json'
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps({'runner_id': 'one', 'workspace_id': ensure_workspace_id(tmp_path),
        'wake': asdict(wake), 'wake_digest': _wake_digest(wake),
        'result': {'status': 'ok', 'summary': 'done'}, 'scan_from_event_id': 0}))
    path = ab / 'task_inbox.db'
    with TaskInbox(path, workspace=tmp_path) as inbox:
        task_id = inbox.enqueue(1, 'worker', record)
        claim = inbox.claim('worker', 'owner', lease_ms=60000, runner_id='one')
        assert inbox.quarantine_claim(claim, actor='owner', reason='unknown', unknown_outcome=True)
    result = _runner().invoke(main, ['task', '--workspace', str(tmp_path), '--inbox', str(path),
                                    'unstick', str(task_id), '--reason', 'reconciled', '--actor', 'op',
                                    '--reconciled-unknown-outcome'])
    assert result.exit_code != 0 and 'cannot claim this inbox task' in result.stderr
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.task_details(task_id)['status'] == 'QUARANTINE'
    assert checkpoint.exists()
