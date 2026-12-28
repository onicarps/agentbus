from __future__ import annotations

import json
import os
from contextlib import closing
from pathlib import Path

import pytest
from click.testing import CliRunner

from agentbus.cli import main
from agentbus.doctor import (
    DiagnosticCheck,
    check_database,
    check_isolated_publish_poll,
    check_identity,
    check_mcp_stdio,
    check_process_state,
    check_rbac,
    check_schema_registry,
    check_workspace,
    check_task_inbox,
)
from agentbus.rbac import ensure_default_roles
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.schema_registry import register_schema
from agentbus.store import EventStore


def initialized_workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    store = EventStore(workspace)
    store.close()
    ensure_default_roles(workspace)
    return workspace


def test_workspace_and_database_checks(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    assert check_workspace(workspace).status == "OK"
    assert check_database(workspace).status == "OK"


def test_database_missing_is_honest_warning(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    assert check_database(workspace).status == "WARN"


@pytest.mark.parametrize("problem", [
    "insert", "approval", "retain", "empty_routes", "corrupt", "wrong_version", "missing",
])
def test_inbox_readiness_detects_incomplete_capture_and_corruption(tmp_path: Path, problem: str) -> None:
    import sqlite3

    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture

    workspace = initialized_workspace(tmp_path)
    assert check_task_inbox(workspace).status == "OK"
    inbox_path = workspace / ".agentbus" / "task_inbox.db"
    with TaskInbox(inbox_path, workspace=workspace):
        pass
    store = EventStore(workspace)
    try:
        install_capture(store._conn, [("codex", "agy")], workspace=workspace)
    finally:
        store.close()
    assert check_task_inbox(workspace).status == "OK"
    if problem in {"insert", "approval", "retain", "empty_routes"}:
        with closing(sqlite3.connect(workspace / ".agentbus" / "events.db")) as conn, conn:
            if problem == "empty_routes":
                conn.execute("DELETE FROM inbox_capture_routes")
            else:
                conn.execute(f"DROP TRIGGER inbox_capture_{problem}")
    elif problem == "corrupt":
        inbox_path.write_bytes(b"not a sqlite database")
    elif problem == "wrong_version":
        with closing(sqlite3.connect(inbox_path)) as conn, conn:
            conn.execute("PRAGMA user_version=999")
    else:
        inbox_path.unlink()
    result = check_task_inbox(workspace)
    assert result.status == ("WARN" if problem == "missing" else "FAIL")
    if problem == "empty_routes":
        assert "no routes" in result.message
    elif problem in {"insert", "approval", "retain"}:
        assert "incomplete" in result.message
    elif problem == "wrong_version":
        assert "schema" in result.message
    elif problem == "missing":
        assert "unknown" in result.message
        assert result.details["inbox_paths"] == []


def test_inbox_readiness_reports_runtime_error(tmp_path, monkeypatch):
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    with TaskInbox(workspace / ".agentbus" / "task_inbox.db", workspace=workspace):
        pass

    def unsafe(*args, **kwargs):
        raise RuntimeError("unsafe SQLite runtime")

    monkeypatch.setattr(TaskInboxReader, "__init__", unsafe)
    result = check_task_inbox(workspace)
    assert result.status == "FAIL"
    assert "unsafe SQLite runtime" in result.message


def test_inbox_readiness_checks_custom_runner_path(tmp_path: Path) -> None:
    from agentbus.task_inbox import TaskInbox

    workspace = initialized_workspace(tmp_path)
    config = workspace / ".agentbus" / "runner.custom.yaml"
    config.write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n  inbox_path: .agentbus/custom.db\n")
    assert check_task_inbox(workspace).status == "WARN"
    inbox = TaskInbox(workspace / ".agentbus" / "custom.db", workspace=workspace)
    inbox.close()
    assert check_task_inbox(workspace).status == "OK"


def test_inbox_readiness_rejects_non_string_path(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    (workspace / ".agentbus" / "runner.bad.yaml").write_text(
        "runner_id: r\nproducer_id: codex\naccept_to: [codex]\n"
        "intake: {mode: task_inbox, inbox_path: 123}\n"
    )
    result = check_task_inbox(workspace)
    assert result.status == "FAIL"
    assert "inbox_path must be a string" in result.message


def test_inbox_readiness_reports_malformed_intake(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    config = workspace / ".agentbus" / "runner.bad.yaml"
    config.write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake: task_inbox\n")
    assert check_task_inbox(workspace).status == "FAIL"


def test_inbox_readiness_skips_valid_non_inbox_runner(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    config = workspace / ".agentbus" / "runner.legacy.yaml"
    config.write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake: {mode: wake_file}\n")
    assert check_task_inbox(workspace).status == "OK"


def test_inbox_readiness_warns_for_missing_configured_default(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    (workspace / ".agentbus" / "runner.default.yaml").write_text(
        "runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n"
    )
    assert check_task_inbox(workspace).status == "WARN"


def test_identity_diagnostics_are_honest_about_shared_uid(tmp_path: Path) -> None:
    unconfigured = check_identity(tmp_path)
    assert unconfigured.status == "WARN"
    assert unconfigured.details is not None
    assert unconfigured.details["configured"] is False
    assert unconfigured.details["strict_ready"] is False
    # A9: the operator must be able to see the path out of audit mode.
    steps = unconfigured.details["strict_cutover_steps"]
    assert isinstance(steps, list) and len(steps) >= 5
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "codex")
    configured = check_identity(tmp_path)
    assert configured.status == "WARN"
    assert configured.details["configured"] is True
    assert configured.details["child_credential_scrub"] is True
    assert configured.details["strict_ready"] is False


def test_identity_diagnostics_reject_tampered_registry(tmp_path: Path) -> None:
    bootstrap_workspace_identity(tmp_path)
    registry = tmp_path / ".agentbus" / "identity" / "registry.json"
    document = json.loads(registry.read_text(encoding="utf-8"))
    document["signed"]["registry_version"] = "99"
    registry.write_text(json.dumps(document), encoding="utf-8")
    assert check_identity(tmp_path).status == "FAIL"


def test_rbac_rejects_unknown_role_reference(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    roles = workspace / ".agentbus" / "roles.yaml"
    roles.parent.mkdir(parents=True)
    roles.write_text("roles: {}\nproducers:\n  agy: missing\n", encoding="utf-8")
    result = check_rbac(workspace)
    assert result.status == "FAIL"
    assert "unknown roles" in result.message


def test_schema_registry_validates_json_schema(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    register_schema(workspace, "custom/topic", {"type": "object"})
    assert check_schema_registry(workspace).status == "OK"


def test_process_state_reports_stale_pid(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    state = workspace / ".agentbus" / "swarm.state.json"
    state.parent.mkdir(parents=True)
    state.write_text(json.dumps({"services": {"ghost": {"pid": 999_999_999}}}), encoding="utf-8")
    assert check_process_state(workspace).status == "WARN"


def test_isolated_publish_poll_is_real_round_trip() -> None:
    assert check_isolated_publish_poll().status == "OK"


def test_mcp_stdio_timeout_is_reported_as_failure(monkeypatch) -> None:
    async def timeout() -> tuple[int, str]:
        raise TimeoutError("bounded handshake expired")

    monkeypatch.setattr("agentbus.doctor._mcp_probe", timeout)
    result = check_mcp_stdio()
    assert result.status == "FAIL"
    assert "TimeoutError" in result.message


def test_cli_json_and_strict_exit(tmp_path: Path, monkeypatch) -> None:
    workspace = initialized_workspace(tmp_path)

    monkeypatch.setattr(
        "agentbus.doctor.check_mcp_stdio",
        lambda: DiagnosticCheck("mcp_stdio", "OK", "mocked protocol success"),
    )
    result = CliRunner().invoke(main, ["doctor", "--workspace", str(workspace), "--json"])
    assert result.exit_code == 0
    report = json.loads(result.output)
    assert report["workspace"] == str(workspace.resolve())
    assert {item["name"] for item in report["checks"]} >= {"database", "mcp_stdio", "versions"}

    strict = CliRunner().invoke(main, ["doctor", "--workspace", str(workspace), "--strict"])
    assert strict.exit_code == 1  # packaged Go helpers are optional but warned when absent


def test_inbox_readiness_reports_config_type_error(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    (workspace / '.agentbus' / 'runner.bad.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        'intake: {mode: task_inbox}\nbudget: {max_turns_per_chain: [1]}\n'
    )
    assert check_task_inbox(workspace).status == 'FAIL'


def test_inbox_readiness_rejects_insecure_permissions(tmp_path: Path) -> None:
    import os
    from agentbus.task_inbox import TaskInbox

    if os.name != 'posix':
        pytest.skip('POSIX permissions required')
    workspace = initialized_workspace(tmp_path)
    path = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(path, workspace=workspace):
        pass
    path.chmod(0o644)
    result = check_task_inbox(workspace)
    assert result.status == 'FAIL'
    assert '0600' in result.message
    path.chmod(0o600)
    assert check_task_inbox(workspace).status == 'OK'


def test_inbox_readiness_rejects_dangling_symlink(tmp_path: Path) -> None:
    import os

    workspace = initialized_workspace(tmp_path)
    path = workspace / '.agentbus' / 'task_inbox.db'
    if not hasattr(os, 'symlink'):
        pytest.skip('symlinks unavailable')
    try:
        path.symlink_to(workspace / '.agentbus' / 'missing.db')
    except OSError as exc:
        if getattr(exc, 'winerror', None) in (1314,) or isinstance(exc, PermissionError):
            pytest.skip(f'symlink privilege required: {exc}')
        raise
    assert check_task_inbox(workspace).status == 'FAIL'


@pytest.mark.parametrize("table,column", [("task_inbox", "delivered"), ("task_audit", "detail_json")])
def test_inbox_readiness_rejects_missing_columns(tmp_path: Path, table: str, column: str) -> None:
    import sqlite3
    from agentbus.task_inbox import TaskInbox

    workspace = initialized_workspace(tmp_path)
    path = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(path, workspace=workspace):
        pass
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(f'ALTER TABLE {table} DROP COLUMN {column}')
    result = check_task_inbox(workspace)
    assert result.status == 'FAIL'
    assert 'required columns' in result.message


def test_inbox_readiness_rejects_nested_workspace(tmp_path: Path) -> None:
    workspace = initialized_workspace(tmp_path)
    (workspace / "nested" / ".agentbus").mkdir(parents=True)
    (workspace / ".agentbus" / "runner.nested.yaml").write_text(
        "runner_id: r\nproducer_id: codex\naccept_to: [codex]\n"
        "intake: {mode: task_inbox, inbox_path: nested/.agentbus/inbox.db}\n"
    )
    result = check_task_inbox(workspace)
    assert result.status == "FAIL"
    assert "workspace" in result.message


def test_inbox_readiness_warns_for_shadow_and_rejects_unsafe_sidecar(tmp_path: Path) -> None:
    import os
    import sqlite3
    from agentbus.task_inbox import TaskInbox

    workspace = initialized_workspace(tmp_path)
    path = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(path, workspace=workspace):
        pass
    conn = sqlite3.connect(path)
    conn.execute('CREATE TABLE task_shadow_mode (marker INTEGER)')
    conn.commit()
    conn.close()
    result = check_task_inbox(workspace)
    assert result.status == 'WARN'
    assert 'inspection only' in result.message
    if os.name == 'posix':
        sidecar = Path(str(path) + '-wal')
        sidecar.unlink(missing_ok=True)
        sidecar.symlink_to(workspace / 'outside')
        assert check_task_inbox(workspace).status == 'FAIL'


def test_task_inbox_nonfinite_runner_config(tmp_path):
    workspace = initialized_workspace(tmp_path)
    (workspace / '.agentbus' / 'runner.test.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        'intake: {mode: task_inbox}\nbudget: {max_turns_per_chain: .inf}\n'
    )
    assert check_task_inbox(workspace).status == 'FAIL'


def test_inbox_readiness_rejects_symlinked_events(tmp_path):
    workspace = initialized_workspace(tmp_path)
    source = workspace / '.agentbus' / 'events.db'
    target = source.with_name('other.db')
    source.rename(target)
    try:
        source.symlink_to(target)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314 or isinstance(exc, PermissionError):
            pytest.skip(f"symlink privilege required: {exc}")
        raise
    result = check_task_inbox(workspace)
    assert result.status == 'FAIL'
    assert 'symlink' in result.message


def test_inbox_readiness_warns_when_broker_inbox_unreadable(tmp_path, monkeypatch):
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    inbox = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(inbox, workspace=workspace):
        pass
    (workspace / '.agentbus' / 'runner.broker.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n'
    )
    def denied(*args, **kwargs):
        raise PermissionError('denied')

    monkeypatch.setattr(TaskInboxReader, '__init__', denied)
    monkeypatch.setattr('agentbus.doctor.os.access', lambda path, mode: False)
    result = check_task_inbox(workspace)
    assert result.status == 'WARN'
    assert 'not verified' in result.message
    (workspace / '.agentbus' / 'runner.direct.yaml').write_text(
        'runner_id: direct\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: task_inbox\n'
    )
    assert check_task_inbox(workspace).status == 'FAIL'


@pytest.mark.parametrize('table', ['inbox_outbox_destinations', 'inbox_outbox_adoption', 'inbox_outbox_timeout_delivered'])
def test_inbox_readiness_requires_maintenance_tables(tmp_path, table):
    import sqlite3
    from agentbus.task_outbox import install_capture

    workspace = initialized_workspace(tmp_path)
    with closing(EventStore(workspace)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=workspace)
    with closing(sqlite3.connect(workspace / '.agentbus' / 'events.db')) as conn, conn:
        conn.execute(f'DROP TABLE {table}')
    assert check_task_inbox(workspace).status == 'FAIL'


@pytest.mark.parametrize("readable,broker,expected", [(False, True, "WARN"), (True, True, "FAIL"), (False, False, "FAIL")])
def test_broker_operational_error_requires_unreadable_path(tmp_path, monkeypatch, readable, broker, expected):
    import sqlite3
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    inbox = workspace / ".agentbus" / "task_inbox.db"
    with TaskInbox(inbox, workspace=workspace):
        pass
    if broker:
        (workspace / ".agentbus" / "runner.broker.yaml").write_text(
            "runner_id: r\nproducer_id: codex\naccept_to: [codex]\n"
            "intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n"
        )
    def denied(*args, **kwargs):
        raise sqlite3.OperationalError("cannot open database")
    monkeypatch.setattr(TaskInboxReader, "__init__", denied)
    monkeypatch.setattr("agentbus.doctor.os.access", lambda path, mode: readable)
    assert check_task_inbox(workspace).status == expected



def test_inbox_readiness_warns_on_unsafe_broker_sqlite(tmp_path, monkeypatch):
    from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    inbox = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(inbox, workspace=workspace):
        pass
    config = workspace / '.agentbus' / 'runner.broker.yaml'
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
                      'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n')

    def unsafe(*args, **kwargs):
        raise UnsafeSQLiteRuntimeError('unsafe runtime')

    monkeypatch.setattr(TaskInboxReader, '__init__', unsafe)
    result = check_task_inbox(workspace)
    assert result.status == 'WARN'
    assert 'SQLite runtime prevented' in result.message
    assert result.details['unsafe_runtime_inboxes'] == [str(inbox)]
    assert 'unreadable_inboxes' not in result.details
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n')
    assert check_task_inbox(workspace).status == 'FAIL'


@pytest.mark.parametrize('broker', [False, True])
def test_inbox_readiness_never_opens_unsafe_wal_source(tmp_path, monkeypatch, broker):
    import agentbus.doctor as doctor
    import agentbus.sqlite_safety as safety

    workspace = initialized_workspace(tmp_path)
    monkeypatch.delenv('AGENTBUS_ALLOW_UNSAFE_SQLITE', raising=False)
    monkeypatch.setattr(safety, 'sqlite_runtime_safe', lambda: False)
    monkeypatch.setattr(doctor, '_read_database_header', lambda path: (False, b'\0' * 18 + b'\x02\x02'))
    monkeypatch.setattr(doctor, '_broker_only_source', lambda path: broker)
    def connect(database, *args, **kwargs):
        pytest.fail(f'unsafe source was opened: {database}')
    monkeypatch.setattr(doctor.sqlite3, 'connect', connect)
    result = check_task_inbox(workspace)
    assert result.status == ('WARN' if broker else 'FAIL')
    assert 'SQLite' in result.message


@pytest.mark.parametrize('initial_unreadable', [False, True])
def test_inbox_readiness_warns_for_private_broker_source(tmp_path, monkeypatch, initial_unreadable):
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    (workspace / '.agentbus' / 'runner.broker.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        'intake: {mode: task_inbox, broker_socket: .agentbus/broker.sock}\n'
    )
    checks = iter([initial_unreadable, True])
    monkeypatch.setattr(doctor, '_source_unreadable', lambda path: next(checks))
    monkeypatch.setattr(doctor, '_read_database_header', lambda path: (_ for _ in ()).throw(OSError('probe denied')))
    result = check_task_inbox(workspace)
    assert result.status == 'WARN' and 'source is unreadable' in result.message


def test_inbox_readiness_honors_explicit_unsafe_sqlite_override(tmp_path, monkeypatch):
    import agentbus.doctor as doctor
    import agentbus.sqlite_safety as safety

    workspace = initialized_workspace(tmp_path)
    monkeypatch.setenv('AGENTBUS_ALLOW_UNSAFE_SQLITE', '1')
    monkeypatch.setattr(safety, 'sqlite_runtime_safe', lambda: False)
    monkeypatch.setattr(doctor, '_read_database_header', lambda path: (False, b'\0' * 18 + b'\x02\x02'))
    assert check_task_inbox(workspace).status == 'OK'


def test_unsafe_broker_source_does_not_hide_inbox_error(tmp_path, monkeypatch):
    import agentbus.doctor as doctor
    import agentbus.sqlite_safety as safety
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    with TaskInbox(workspace / '.agentbus' / 'task_inbox.db', workspace=workspace):
        pass
    monkeypatch.delenv('AGENTBUS_ALLOW_UNSAFE_SQLITE', raising=False)
    monkeypatch.setattr(safety, 'sqlite_runtime_safe', lambda: False)
    monkeypatch.setattr(doctor, '_read_database_header', lambda path: (False, b'\0' * 18 + b'\x02\x02'))
    monkeypatch.setattr(doctor, '_broker_only_source', lambda path: True)
    def corrupt(*args, **kwargs):
        raise ValueError('inbox is corrupt')
    monkeypatch.setattr(TaskInboxReader, '__init__', corrupt)
    result = check_task_inbox(workspace)
    assert result.status == 'FAIL' and 'inbox is corrupt' in result.message

def test_unreadable_broker_does_not_hide_other_corrupt_inbox(tmp_path, monkeypatch):
    import sqlite3
    from agentbus.task_inbox import TaskInbox, TaskInboxReader

    workspace = initialized_workspace(tmp_path)
    bad = workspace / '.agentbus' / 'task_inbox.db'
    broker = workspace / '.agentbus' / 'broker.db'
    with TaskInbox(broker, workspace=workspace):
        pass
    bad.write_bytes(b'corrupt')
    bad.chmod(0o600)
    (workspace / '.agentbus' / 'runner.broker.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        f'intake:\n  mode: task_inbox\n  inbox_path: .agentbus/{broker.name}\n'
        '  broker_socket: .agentbus/broker.sock\n'
    )
    original = TaskInboxReader.__init__
    inspected = []
    def denied(self, path, *args, **kwargs):
        inspected.append(path)
        if path == broker:
            raise sqlite3.OperationalError('cannot open database')
        original(self, path, *args, **kwargs)
    monkeypatch.setattr(TaskInboxReader, '__init__', denied)
    access_checks = []
    def unreadable(path, mode):
        access_checks.append(path)
        return False
    monkeypatch.setattr('agentbus.doctor.os.access', unreadable)
    assert check_task_inbox(workspace).status == 'FAIL'
    assert inspected == [broker, bad]
    assert access_checks == [workspace / '.agentbus' / 'events.db', broker]


def test_inbox_readiness_handles_denied_stat(tmp_path, monkeypatch):
    workspace = initialized_workspace(tmp_path)
    inbox = workspace / '.agentbus' / 'task_inbox.db'
    (workspace / '.agentbus' / 'runner.broker.yaml').write_text(
        'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n'
    )
    original = Path.lstat
    def denied_lstat(path):
        if path == inbox:
            raise PermissionError('denied')
        return original(path)
    monkeypatch.setattr(Path, 'lstat', denied_lstat)
    monkeypatch.setattr('agentbus.doctor.os.access', lambda path, mode: False)
    assert check_task_inbox(workspace).status == 'WARN'
    (workspace / '.agentbus' / 'runner.direct.yaml').write_text(
        'runner_id: direct\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n'
    )
    assert check_task_inbox(workspace).status == 'FAIL'


def test_inbox_readiness_detects_trigger_without_capture_tables(tmp_path: Path) -> None:
    import sqlite3

    workspace = initialized_workspace(tmp_path)
    with closing(sqlite3.connect(workspace / '.agentbus' / 'events.db')) as conn, conn:
        conn.execute('CREATE TRIGGER inbox_capture_insert AFTER INSERT ON events BEGIN SELECT 1; END')
    result = check_task_inbox(workspace)
    assert result.status == 'FAIL'
    assert 'incomplete' in result.message


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires FIFOs")
def test_task_inbox_rejects_fifo_runner_config(tmp_path, monkeypatch):
    import os
    directory = tmp_path / '.agentbus'
    directory.mkdir()
    fifo = directory / 'runner.stale.yaml'
    os.mkfifo(fifo)
    original_read_text = Path.read_text
    def read_text(path, *args, **kwargs):
        assert path != fifo, 'attempted to read FIFO'
        return original_read_text(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'read_text', read_text)
    result = check_task_inbox(tmp_path)
    assert result.status == 'FAIL'
    assert 'invalid runner configuration path' in result.message


def test_task_inbox_accepts_runner_config_symlink(tmp_path):
    workspace = initialized_workspace(tmp_path)
    state = workspace / ".agentbus"
    target = state / "config.yaml"
    target.write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n")
    try:
        (state / "runner.link.yaml").symlink_to(target)
    except OSError as exc:
        pytest.skip(f"symlink unavailable: {exc}")
    result = check_task_inbox(workspace)
    assert result.status == "WARN"
    assert "missing" in result.message


@pytest.mark.parametrize("broker,readable,expected", [(True, False, "WARN"), (True, True, "FAIL"), (False, False, "FAIL")])
def test_task_inbox_unreadable_source(tmp_path, monkeypatch, broker, readable, expected):
    import sqlite3
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    if broker:
        (workspace / ".agentbus" / "runner.broker.yaml").write_text(
            "runner_id: r\nproducer_id: codex\naccept_to: [codex]\n"
            "intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n"
        )
    def denied(*args, **kwargs):
        raise sqlite3.OperationalError("cannot open database")
    monkeypatch.setattr(doctor.sqlite3, "connect", denied)
    monkeypatch.setattr(doctor.os, "access", lambda path, mode: readable)
    result = check_task_inbox(workspace)
    assert result.status == expected
    if expected == "WARN":
        assert "health was not verified" in result.message


@pytest.mark.parametrize('broker,wal,expected', [(True, True, 'WARN'), (True, False, 'FAIL'), (False, True, 'FAIL')])
def test_task_inbox_source_missing_wal_sidecars_without_directory_access(tmp_path, monkeypatch, broker, wal, expected):
    import sqlite3
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    if broker:
        (workspace / '.agentbus' / 'runner.broker.yaml').write_text(
            'runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
            'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n'
        )
    source = workspace / '.agentbus' / 'events.db'
    monkeypatch.setattr(doctor.sqlite3, 'connect', lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError('cannot open database')))
    monkeypatch.setattr(doctor.os, 'access', lambda path, mode: Path(path) != source.parent)
    monkeypatch.setattr(doctor, '_read_database_header', lambda path: (True, b'\x00' * 18 + (b'\x02\x02' if wal else b'\x01\x01')))
    assert doctor.check_task_inbox(workspace).status == expected


@pytest.mark.parametrize("broker,readable,expected", [(True, False, "WARN"), (True, True, "FAIL"), (False, False, "FAIL")])
def test_database_unreadable_broker_policy(tmp_path, monkeypatch, broker, readable, expected):
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    if broker:
        (workspace / ".agentbus" / "runner.broker.yaml").write_text(
            "runner_id: r\nproducer_id: codex\naccept_to: [codex]\n"
            "intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n"
        )
    def denied(path):
        raise PermissionError("denied")
    monkeypatch.setattr(doctor, "_read_database_header", denied)
    monkeypatch.setattr(doctor.os, "access", lambda path, mode: readable)
    assert doctor.check_database(workspace).status == expected


def test_capture_missing_outbox_state(tmp_path):
    import sqlite3
    from agentbus.task_outbox import install_capture

    workspace = initialized_workspace(tmp_path)
    with EventStore(workspace, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")], workspace=workspace)
    with closing(sqlite3.connect(workspace / ".agentbus" / "events.db")) as conn, conn:
        conn.execute("ALTER TABLE inbox_outbox RENAME TO old_outbox")
        conn.execute("CREATE TABLE inbox_outbox (event_id INTEGER, recipient TEXT, envelope_json TEXT, envelope_digest TEXT)")
    result = check_task_inbox(workspace)
    assert result.status == "FAIL"
    assert "outbox schema" in result.message


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFO requires POSIX")
def test_runner_fifo_is_rejected_before_read(tmp_path, monkeypatch):
    from agentbus.doctor import _broker_only_source

    directory = tmp_path / ".agentbus"
    directory.mkdir()
    fifo = directory / "runner.blocked.yaml"
    os.mkfifo(fifo)
    original_read_text = Path.read_text
    def read_text(path, *args, **kwargs):
        assert path != fifo, "attempted to read FIFO"
        return original_read_text(path, *args, **kwargs)
    monkeypatch.setattr(Path, "read_text", read_text)
    assert not _broker_only_source(tmp_path)
    assert check_task_inbox(tmp_path).status == "FAIL"


def test_schema_registry_broker_only_unreadable(tmp_path, monkeypatch):
    from agentbus import doctor
    db = tmp_path / '.agentbus' / 'events.db'
    db.parent.mkdir()
    db.touch()
    monkeypatch.setattr(doctor.os, 'access', lambda *args: False)
    monkeypatch.setattr(doctor, '_broker_only_source', lambda workspace: True)
    monkeypatch.setattr(doctor.sqlite3, 'connect', lambda *args, **kwargs: (_ for _ in ()).throw(PermissionError('denied')))
    assert doctor.check_schema_registry(tmp_path).status == 'WARN'
    monkeypatch.setattr(doctor, '_broker_only_source', lambda workspace: False)
    assert doctor.check_schema_registry(tmp_path).status == 'FAIL'


def test_immutable_doctor_checks_warn_before_reading_unavailable_broker_wal(tmp_path, monkeypatch):
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    monkeypatch.setattr(doctor, '_broker_only_source', lambda workspace: True)
    monkeypatch.setattr(doctor, '_source_unreadable', lambda path: True)
    monkeypatch.setattr(doctor.sqlite3, 'connect', lambda *a, **kw: pytest.fail('must not inspect stale immutable snapshot'))
    assert doctor.check_database(workspace).status == 'WARN'
    assert doctor.check_schema_registry(workspace).status == 'WARN'


@pytest.mark.parametrize('broker,readable,expected', [(True, False, 'WARN'), (True, True, 'FAIL'), (False, False, 'FAIL')])
def test_capture_sidecar_access_classification(tmp_path, monkeypatch, broker, readable, expected):
    import sqlite3
    workspace = initialized_workspace(tmp_path)
    with closing(EventStore(workspace)):
        pass
    source = workspace / '.agentbus' / 'events.db'
    sidecar = Path(str(source) + '-wal')
    sidecar.touch()
    config = workspace / '.agentbus' / 'runner.test.yaml'
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n' +
                      ('  broker_socket: .agentbus/broker.sock\n' if broker else ''))
    def denied(*args, **kwargs):
        raise sqlite3.OperationalError('cannot open database')
    monkeypatch.setattr('agentbus.doctor.sqlite3.connect', denied)
    monkeypatch.setattr('agentbus.doctor.os.access', lambda path, mode: readable or Path(path) != sidecar)
    result = check_task_inbox(workspace)
    assert result.status == expected
    if expected == 'WARN':
        assert 'health was not verified' in result.message


@pytest.mark.parametrize('include_direct', [False, True])
def test_mixed_runner_source_access_is_consistent(tmp_path, monkeypatch, include_direct):
    import sqlite3
    import agentbus.doctor as doctor

    workspace = initialized_workspace(tmp_path)
    state = workspace / '.agentbus'
    (state / 'runner.broker.yaml').write_text(
        'runner_id: broker\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n')
    if include_direct:
        (state / 'runner.direct.yaml').write_text(
            'runner_id: direct\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: wake_file\n')
    def denied(*args, **kwargs):
        raise sqlite3.OperationalError('unreadable')
    monkeypatch.setattr(doctor.sqlite3, 'connect', denied)
    monkeypatch.setattr(doctor, '_read_database_header', denied)
    monkeypatch.setattr(doctor.os, 'access', lambda *args: False)
    expected = 'FAIL' if include_direct else 'WARN'
    assert [check(workspace).status for check in
            (doctor.check_database, doctor.check_schema_registry, doctor.check_task_inbox)] == [expected] * 3


@pytest.mark.parametrize('broker,readable,expected', [(True, False, 'WARN'), (True, True, 'FAIL'), (False, False, 'FAIL')])
def test_inbox_sidecar_access_classification(tmp_path, monkeypatch, broker, readable, expected):
    import sqlite3
    from agentbus.task_inbox import TaskInbox
    workspace = initialized_workspace(tmp_path)
    inbox_path = workspace / '.agentbus' / 'task_inbox.db'
    with closing(TaskInbox(inbox_path, workspace=workspace)):
        pass
    inbox_path.chmod(0o600)
    sidecar = Path(str(inbox_path) + '-wal')
    sidecar.touch()
    config = workspace / '.agentbus' / 'runner.test.yaml'
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n' +
                      ('  broker_socket: .agentbus/broker.sock\n' if broker else ''))
    def denied(*args, **kwargs):
        raise sqlite3.OperationalError('cannot open database')
    monkeypatch.setattr('agentbus.task_inbox.TaskInboxReader', denied)
    monkeypatch.setattr('agentbus.doctor.os.access', lambda path, mode: readable or Path(path) != sidecar)
    result = check_task_inbox(workspace)
    assert result.status == expected
    if expected == 'WARN':
        assert 'health was not verified' in result.message


@pytest.mark.parametrize('check_name,operation', [
    ('check_database', '_read_database_header'),
    ('check_schema_registry', 'connect'),
])
def test_broker_source_becomes_unreadable_during_inspection(tmp_path, monkeypatch, check_name, operation):
    import agentbus.doctor as doctor

    db = tmp_path / '.agentbus' / 'events.db'
    db.parent.mkdir()
    db.touch()
    checks = iter([False, True])
    attempted = []
    monkeypatch.setattr(doctor, '_broker_only_source', lambda workspace: True)
    monkeypatch.setattr(doctor, '_source_unreadable', lambda path: next(checks))
    def denied(*args, **kwargs):
        attempted.append(True)
        raise PermissionError('access changed')
    target = doctor.sqlite3 if operation == 'connect' else doctor
    monkeypatch.setattr(target, operation, denied)
    result = getattr(doctor, check_name)(tmp_path)
    assert attempted == [True]
    assert result.status == 'WARN' and 'unreadable' in result.message


def test_broker_inbox_warns_when_restore_lock_open_denied(tmp_path, monkeypatch):
    import errno
    from agentbus import restore_lock
    from agentbus.task_inbox import TaskInbox

    workspace = initialized_workspace(tmp_path)
    inbox = workspace / '.agentbus' / 'task_inbox.db'
    with TaskInbox(inbox, workspace=workspace):
        pass
    config = workspace / '.agentbus' / 'runner.broker.yaml'
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
                      'intake:\n  mode: task_inbox\n  broker_socket: .agentbus/broker.sock\n')
    def denied(path, *, create):
        raise PermissionError(errno.EACCES, 'denied', str(path))
    monkeypatch.setattr(restore_lock, '_open_restore_mutex', denied)
    result = check_task_inbox(workspace)
    assert result.status == 'WARN' and 'restore lock' in result.message
    assert result.details['inaccessible_restore_lock_inboxes'] == [str(inbox)]
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: task_inbox\n')
    assert check_task_inbox(workspace).status == 'FAIL'


@pytest.mark.parametrize('readable,broker,expected', [(False, True, 'WARN'), (True, True, 'FAIL'), (False, False, 'FAIL')])
def test_broker_inbox_loses_access_after_open(tmp_path, monkeypatch, readable, broker, expected):
    import sqlite3
    from types import SimpleNamespace
    from agentbus import doctor, task_inbox

    workspace = initialized_workspace(tmp_path)
    inbox = workspace / '.agentbus' / 'task_inbox.db'
    with task_inbox.TaskInbox(inbox, workspace=workspace):
        pass
    config = workspace / '.agentbus' / 'runner.broker.yaml'
    config.write_text('runner_id: r\nproducer_id: codex\naccept_to: [codex]\n'
                      'intake:\n  mode: task_inbox\n' + ('  broker_socket: .agentbus/broker.sock\n' if broker else ''))
    attempted = []
    class Reader:
        def __init__(self, *args, **kwargs):
            self._conn = SimpleNamespace(execute=self.execute)
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def execute(self, *args):
            attempted.append(True)
            raise sqlite3.OperationalError('access lost')
    monkeypatch.setattr(task_inbox, 'TaskInboxReader', Reader)
    monkeypatch.setattr(doctor, '_source_unreadable', lambda path: not readable)
    result = check_task_inbox(workspace)
    assert attempted == [True]
    assert result.status == expected
