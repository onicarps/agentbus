"""Swarm orchestration DX — up/down/ps/logs (v0.10.0)."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import sys
import time
from pathlib import Path

import pytest
import yaml

from agentbus.swarm import (
    ServiceSpec,
    _pid_alive,
    list_processes,
    load_swarm_config,
    start_service,
    stop_all,
    stop_pid,
    swarm_up,
    write_example_swarm,
)


def _py_cmd(*code_parts: str) -> str:
    """Build a Windows-safe shell command running sys.executable -c ..."""
    code = "; ".join(code_parts)
    return f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}"


def _write_swarm(ws: Path, services: dict) -> Path:
    ab = ws / ".agentbus"
    ab.mkdir(parents=True, exist_ok=True)
    path = ab / "swarm.yaml"
    path.write_text(
        yaml.safe_dump({"version": "1.0", "services": services}, sort_keys=False),
        encoding="utf-8",
    )
    return path


def test_load_swarm_config(tmp_path: Path):
    _write_swarm(
        tmp_path,
        {
            "watch": {"command": "agentbus watch"},
            "sleeper": _py_cmd("import time", "time.sleep(1)"),
        },
    )
    cfg = load_swarm_config(tmp_path)
    assert "watch" in cfg.services
    assert "python" in cfg.services["sleeper"].command or sys.executable in cfg.services[
        "sleeper"
    ].command
    assert cfg.services["watch"].enabled is True


def test_load_enabled_false_skipped_on_up(tmp_path: Path):
    cmd = _py_cmd("import time", "time.sleep(60)")
    _write_swarm(
        tmp_path,
        {
            "runner": {"command": cmd, "enabled": False},
            "sleeper": {"command": cmd, "enabled": True},
        },
    )
    cfg = load_swarm_config(tmp_path)
    assert cfg.services["runner"].enabled is False
    assert cfg.services["sleeper"].enabled is True

    result = swarm_up(tmp_path, detach=True, run_monitor=False)
    names = {s["name"] for s in result["started"]}
    assert names == {"sleeper"}
    assert any(s["name"] == "runner" for s in result.get("skipped") or [])
    stop_all(tmp_path)


def test_load_all_disabled_raises(tmp_path: Path):
    _write_swarm(
        tmp_path,
        {"only": {"command": "true", "enabled": False}},
    )
    with pytest.raises(ValueError, match="no enabled services"):
        load_swarm_config(tmp_path)


def test_load_missing_raises(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        load_swarm_config(tmp_path)


def test_write_example_swarm(tmp_path: Path):
    path = write_example_swarm(tmp_path)
    assert path.is_file()
    cfg = load_swarm_config(tmp_path)
    assert "watch" in cfg.services


def test_start_stop_service_and_ps(tmp_path: Path):
    cmd = _py_cmd("import time", "time.sleep(60)")
    _write_swarm(tmp_path, {"sleeper": {"command": cmd}})
    result = swarm_up(tmp_path, detach=True, run_monitor=False)
    assert len(result["started"]) == 1
    pid = result["started"][0]["pid"]
    assert _pid_alive(pid)

    rows = list_processes(tmp_path)
    assert any(r["name"] == "sleeper" and r["pid"] == pid for r in rows)

    stopped = stop_all(tmp_path)
    assert stopped[0]["status"] in {"terminated", "killed"}
    deadline = time.time() + 3.0
    while time.time() < deadline and _pid_alive(pid):
        time.sleep(0.05)
    assert not _pid_alive(pid), f"pid {pid} still alive after stop"
    assert list_processes(tmp_path) == []


def test_ps_recovers_live_service_after_state_loss(tmp_path: Path):
    """A supervisor restart must not hide a live workspace service."""
    cmd = _py_cmd("import time", "time.sleep(60)")
    _write_swarm(tmp_path, {"sleeper": {"command": cmd}})
    result = swarm_up(tmp_path, detach=True, run_monitor=False)
    pid = result["started"][0]["pid"]
    try:
        (tmp_path / ".agentbus" / "swarm.state.json").write_text(
            json.dumps({"workspace": str(tmp_path), "services": {}}) + "\n",
            encoding="utf-8",
        )

        rows = list_processes(tmp_path)

        assert any(
            row["name"] == "sleeper" and row["pid"] == pid for row in rows
        )
        recovered = json.loads(
            (tmp_path / ".agentbus" / "swarm.state.json").read_text(
                encoding="utf-8"
            )
        )
        assert recovered["services"]["sleeper"]["pid"] == pid
    finally:
        stop_pid(pid)


def test_stop_pid_already_dead():
    status = stop_pid(999_999_999)
    assert status == "already_dead"


def test_service_logs_created(tmp_path: Path):
    # -u for unbuffered so log content is visible
    snippet = 'print("hello-swarm"); import time; time.sleep(30)'
    cmd = f"{shlex.quote(sys.executable)} -u -c {shlex.quote(snippet)}"
    spec = ServiceSpec(name="echoer", command=cmd)
    rec = start_service(tmp_path, spec)
    time.sleep(0.5)
    out_log = Path(rec["stdout_log"])
    assert out_log.is_file()
    mode = out_log.stat().st_mode & 0o777
    assert mode == 0o600 or mode == 0o640  # 600 preferred; some umasks soften
    # Prefer exact 0o600 when platform allows
    if mode != 0o600:
        # at least not world-readable
        assert mode & 0o004 == 0
    stop_pid(int(rec["pid"]))
    text = out_log.read_text(encoding="utf-8", errors="replace")
    assert "hello-swarm" in text


def test_reject_path_traversal_service_name(tmp_path: Path):
    with pytest.raises(ValueError, match="path-unsafe"):
        _write_swarm(tmp_path, {"../../etc/passwd": {"command": "true"}})
        load_swarm_config(tmp_path)


def test_swarm_up_does_not_install_sigint_handler(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Regression for Agy #188: custom SIGINT steals Ctrl+C from Textual."""
    import signal

    from agentbus import swarm as swarm_mod

    calls: list[tuple] = []
    real_signal = signal.signal

    def _spy(sig, handler):
        calls.append((sig, handler))
        return real_signal(sig, handler)

    monkeypatch.setattr(signal, "signal", _spy)

    # Avoid real Textual monitor
    def _fake_monitor(*_a, **_k):
        return None

    monkeypatch.setattr(
        "agentbus.devex.run_monitor",
        _fake_monitor,
    )

    cmd = _py_cmd("import time", "time.sleep(2)")
    _write_swarm(tmp_path, {"sleeper": {"command": cmd}})
    # run_monitor path
    result = swarm_mod.swarm_up(tmp_path, detach=False, run_monitor=True)
    assert result.get("shutdown") == "ok"
    # No SIGINT installation during swarm_up monitor path
    sigint_installs = [c for c in calls if c[0] == signal.SIGINT]
    assert sigint_installs == [], f"SIGINT handlers installed: {sigint_installs}"


def test_inbox_excludes_legacy_runner_and_worker(tmp_path: Path):
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    for name, mode in (("new", "task_inbox"), ("old", "wake_file")):
        (ab / f"{name}.yaml").write_text(yaml.safe_dump({
            "runner_id": name, "producer_id": "codex" if mode == "task_inbox" else name, "accept_to": ["codex"],
            "intake": {"mode": mode},
        }))
    (ab / "worker.yaml").write_text(yaml.safe_dump({"subscribe": [{"to": ["codex"]}]}))
    for command in ("python -d /venv/bin/agentbus run --config .agentbus/old.yaml",
                    "agentbus run --config .agentbus/old.yaml",
                    "agentbus worker up --config .agentbus/worker.yaml",
                    "agentbus worker up"):
        _write_swarm(tmp_path, {"new": "agentbus run --config .agentbus/new.yaml", "old": command})
        with pytest.raises(ValueError, match="overlap.*codex"):
            load_swarm_config(tmp_path)
    (ab / "new.yaml").write_text(yaml.safe_dump({
        "runner_id": "new", "producer_id": "hermes", "accept_to": ["codex"],
        "intake": {"mode": "task_inbox"},
    }))
    _write_swarm(tmp_path, {"new": "agentbus run --config .agentbus/new.yaml", "old": "agentbus run --config .agentbus/old.yaml"})
    load_swarm_config(tmp_path)


def test_inbox_exclusivity_skips_database_without_legacy(tmp_path: Path, monkeypatch):
    import agentbus.swarm as swarm_mod
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "events.db").write_text("not a database")
    (ab / "new.yaml").write_text(yaml.safe_dump({
        "runner_id": "new", "producer_id": "codex", "accept_to": ["codex"],
        "intake": {"mode": "task_inbox"},
    }))
    _write_swarm(tmp_path, {"new": "agentbus run --config .agentbus/new.yaml"})
    def unexpected_open(*args, **kwargs):
        pytest.fail("exclusivity validation opened the events database")
    monkeypatch.setattr(swarm_mod.sqlite3, "connect", unexpected_open)
    load_swarm_config(tmp_path)


def test_inbox_exclusivity_reports_unreadable_source_database(tmp_path: Path):
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "events.db").write_text("not a database")
    (ab / "old.yaml").write_text(yaml.safe_dump({
        "runner_id": "old", "producer_id": "old", "accept_to": ["codex"],
        "intake": {"mode": "wake_file"},
    }))
    _write_swarm(tmp_path, {"old": "agentbus run --config .agentbus/old.yaml"})
    with pytest.raises(ValueError, match="unreadable events database"):
        load_swarm_config(tmp_path)


@pytest.mark.parametrize('prefix', [
    'env X=1 env Y=2', 'env -- X=1 env Y=2', 'env -u DEBUG',
    'env -i --unset=DEBUG -- X=1', 'env', 'python -P -m', 'python -i -m',
    'timeout 0', 'env TRACE=1 timeout 0', 'timeout 0 env TRACE=1 timeout 0',
    'nice -n 5 env TRACE=1', 'timeout --foreground -k 1s 0 nice -- env TRACE=1',
    'tini -g -- env TRACE=1', 'stdbuf -oL env TRACE=1',
])
def test_inbox_exclusivity_env_and_last_config(tmp_path, prefix):
    ab = tmp_path / '.agentbus'
    ab.mkdir()
    for name, mode in [('new', 'task_inbox'), ('old', 'wake_file')]:
        (ab / f'{name}.yaml').write_text(yaml.safe_dump({
            'runner_id': name, 'producer_id': 'codex', 'accept_to': ['codex'],
            'intake': {'mode': mode},
        }))
    _write_swarm(tmp_path, {
        'new': 'agentbus run --config .agentbus/new.yaml',
        'old': f'{prefix} agentbus run --config .agentbus/new.yaml --config=.agentbus/old.yaml',
    })
    with pytest.raises(ValueError, match='overlap.*codex'):
        load_swarm_config(tmp_path)


def test_env_unclassifiable_option_rejected(tmp_path):
    _write_swarm(tmp_path, {'x': 'env -C elsewhere agentbus run --config old.yaml'})
    with pytest.raises(ValueError, match='unsupported env'):
        load_swarm_config(tmp_path)


@pytest.mark.parametrize('option', ['-q', '--quiet', '-q --quiet', '--'])
def test_inbox_exclusivity_recognizes_agentbus_global_options(tmp_path, option):
    ab = tmp_path / '.agentbus'
    ab.mkdir()
    for name, mode in [('new', 'task_inbox'), ('old', 'wake_file')]:
        (ab / f'{name}.yaml').write_text(yaml.safe_dump({
            'runner_id': name, 'producer_id': 'codex', 'accept_to': ['codex'],
            'intake': {'mode': mode},
        }))
    _write_swarm(tmp_path, {
        'new': 'agentbus run --config .agentbus/new.yaml',
        'old': f'env TRACE=1 timeout 0 agentbus {option} run --config .agentbus/old.yaml',
    })
    with pytest.raises(ValueError, match='overlap.*codex'):
        load_swarm_config(tmp_path)


@pytest.mark.parametrize("prefix", ["", "nice -n 5 env DEBUG=1 "])
@pytest.mark.parametrize("command", ["status", "sleep", "wake", "init"])
def test_non_consuming_worker_commands_do_not_require_worker_config(tmp_path: Path, prefix: str, command: str):
    _write_swarm(tmp_path, {"worker": f"{prefix}agentbus worker {command}"})
    load_swarm_config(tmp_path)


def test_inbox_exclusivity_uses_service_cwd_and_ignores_other_run_commands(tmp_path: Path):
    config_dir = tmp_path / "configs"
    config_dir.mkdir()
    for name, mode in (("new", "task_inbox"), ("old", "wake_file")):
        (config_dir / f"{name}.yaml").write_text(yaml.safe_dump({
            "runner_id": name, "producer_id": "codex" if mode == "task_inbox" else name, "accept_to": ["codex"],
            "intake": {"mode": mode},
        }))
    _write_swarm(tmp_path, {
        "new": {"command": "env /usr/bin/agentbus run --config new.yaml", "cwd": "configs"},
        "web": {"command": "npm run dev"},
    })
    load_swarm_config(tmp_path)
    _write_swarm(tmp_path, {
        "new": {"command": "env /usr/bin/agentbus run --config new.yaml", "cwd": "configs"},
        "old": {"command": "agentbus run --config old.yaml", "cwd": "configs"},
    })
    with pytest.raises(ValueError, match="overlap.*codex"):
        load_swarm_config(tmp_path)


def test_capture_route_excludes_legacy_runner(tmp_path: Path):
    import sqlite3

    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "old.yaml").write_text(yaml.safe_dump({
        "runner_id": "old", "producer_id": "old", "accept_to": ["codex"],
        "intake": {"mode": "wake_file"},
    }))
    with sqlite3.connect(ab / "events.db") as connection:
        connection.execute("CREATE TABLE inbox_capture_routes (recipient TEXT, sender TEXT)")
        connection.execute("INSERT INTO inbox_capture_routes VALUES ('codex', 'agy')")
    _write_swarm(tmp_path, {"old": "agentbus run --config .agentbus/old.yaml"})
    with pytest.raises(ValueError, match="overlap.*codex"):
        load_swarm_config(tmp_path)


def test_outbox_delivered_excludes_legacy_runner(tmp_path: Path):
    import sqlite3

    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "old.yaml").write_text(yaml.safe_dump({
        "runner_id": "old", "producer_id": "old", "accept_to": ["codex"],
        "intake": {"mode": "wake_file"},
    }))
    with sqlite3.connect(ab / "events.db") as connection:
        connection.execute("CREATE TABLE inbox_outbox (event_id INTEGER, recipient TEXT, state TEXT)")
        connection.execute("INSERT INTO inbox_outbox VALUES (1, 'codex', 'DELIVERED')")
    _write_swarm(tmp_path, {"old": "agentbus run --config .agentbus/old.yaml"})
    with pytest.raises(ValueError, match="overlap.*codex"):
        load_swarm_config(tmp_path)


def test_worker_default_config_uses_workspace_root_when_cwd_set(tmp_path: Path):
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    sub = tmp_path / "subdir"
    sub.mkdir()
    (ab / "worker.yaml").write_text(yaml.safe_dump({"subscribe": [{"to": ["codex"]}]}))
    (sub / ".agentbus").mkdir()
    (sub / ".agentbus" / "worker.yaml").write_text(
        yaml.safe_dump({"subscribe": [{"to": ["other"]}]})
    )
    (ab / "new.yaml").write_text(yaml.safe_dump({
        "runner_id": "new", "producer_id": "codex", "accept_to": ["codex"],
        "intake": {"mode": "task_inbox"},
    }))
    _write_swarm(tmp_path, {
        "new": "agentbus run --config .agentbus/new.yaml",
        "old": {"command": "agentbus worker up", "cwd": "subdir"},
    })
    with pytest.raises(ValueError, match="overlap.*codex"):
        load_swarm_config(tmp_path)
    (ab / "worker.yaml").write_text(yaml.safe_dump({"subscribe": [{"to": ["other"]}]}))
    (sub / ".agentbus" / "worker.yaml").write_text(
        yaml.safe_dump({"subscribe": [{"to": ["codex"]}]})
    )
    load_swarm_config(tmp_path)


@pytest.mark.parametrize("command", [
    "python -m agentbus.cli run --config .agentbus/old.yaml",
    'sh -c "agentbus --quiet run --config .agentbus/old.yaml"',
    'bash -c "python -m agentbus.cli run --config .agentbus/old.yaml"',
])
def test_shell_and_module_cli_runners_participate_in_inbox_exclusivity(tmp_path: Path, command):
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "new.yaml").write_text(yaml.safe_dump({
        "runner_id": "new", "producer_id": "codex", "accept_to": ["codex"],
        "intake": {"mode": "task_inbox"},
    }))
    (ab / "old.yaml").write_text(yaml.safe_dump({
        "runner_id": "old", "producer_id": "old", "accept_to": ["codex"],
        "intake": {"mode": "wake_file"},
    }))
    _write_swarm(tmp_path, {
        "new": "agentbus run --config .agentbus/new.yaml",
        "old": command,
    })
    with pytest.raises(ValueError, match="overlap.*codex|unsupported agentbus launcher"):
        load_swarm_config(tmp_path)


@pytest.mark.parametrize("subscription,overlap", [
    ({"topic": "okf/handoff"}, True),
    ({"topic": "okf/handoff", "to": []}, True),
    ({"to": ["codex"]}, True),
    ({"to": ["other"]}, False),
    ({"to": ["*"]}, False),
    ({"topic": "other", "to": []}, False),
])
def test_worker_subscription_wildcard_exclusivity(tmp_path: Path, subscription, overlap):
    ab = tmp_path / ".agentbus"
    ab.mkdir()
    (ab / "new.yaml").write_text(yaml.safe_dump({
        "runner_id": "new", "producer_id": "codex", "accept_to": ["codex"],
        "intake": {"mode": "task_inbox"},
    }))
    (ab / "worker.yaml").write_text(yaml.safe_dump({"subscribe": [subscription]}))
    _write_swarm(tmp_path, {"new": "agentbus run --config .agentbus/new.yaml", "old": "agentbus worker once"})
    if overlap:
        with pytest.raises(ValueError, match="overlap.*codex"):
            load_swarm_config(tmp_path)
    else:
        load_swarm_config(tmp_path)


def test_consuming_worker_missing_config_reports_value_error(tmp_path: Path):
    _write_swarm(tmp_path, {"old": "agentbus worker once"})
    with pytest.raises(ValueError, match="worker config does not exist"):
        load_swarm_config(tmp_path)


def test_inbox_exclusivity_resolves_relative_workspace_once(tmp_path: Path, monkeypatch):
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    ab = workspace / '.agentbus'
    ab.mkdir()
    (ab / 'new.yaml').write_text(yaml.safe_dump({
        'runner_id': 'new', 'producer_id': 'codex', 'accept_to': ['codex'],
        'intake': {'mode': 'task_inbox'},
    }))
    _write_swarm(workspace, {'new': 'agentbus run --config .agentbus/new.yaml'})
    monkeypatch.chdir(tmp_path)
    load_swarm_config(Path('workspace'))
    (ab / 'old.yaml').write_text(yaml.safe_dump({
        'runner_id': 'old', 'producer_id': 'old', 'accept_to': ['codex'],
        'intake': {'mode': 'wake_file'},
    }))
    _write_swarm(workspace, {'new': 'agentbus run --config .agentbus/new.yaml',
                             'old': 'agentbus run --config .agentbus/old.yaml'})
    with pytest.raises(ValueError, match='overlap.*codex'):
        load_swarm_config(Path('workspace'))


def test_command_matches_only_executable_and_supported_wrappers():
    from agentbus.swarm import _command_matches

    expected = ['agentbus', 'run', '--config', 'new.yaml']
    assert _command_matches(['env', 'FOO=bar', '/usr/bin/agentbus', 'run', '--config', 'new.yaml'], expected)
    assert not _command_matches(['echo', *expected], expected)
    assert _command_matches(['/venv/bin/python', '/venv/bin/agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '-u', '-B', '-W', 'ignore', '-X', 'dev', '/venv/bin/agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '-uB', '/venv/bin/agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '--', '/venv/bin/agentbus', *expected[1:]], expected, strict=True)
    assert _command_matches(['python', '-d', '/venv/bin/agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '-d', '/venv/bin/agentbus', *expected[1:]], expected, strict=True)
    for flag in ('-b', '-bb'):
        assert _command_matches(['python', flag, '/venv/bin/agentbus', *expected[1:]], expected)
        assert _command_matches(['python', flag, '-m', 'agentbus', *expected[1:]], expected)
    assert not _command_matches(['python', '-bz', '-m', 'agentbus', *expected[1:]], expected)
    assert not _command_matches(['python', '-uBZ', '/venv/bin/agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '-R', '-m', 'agentbus', *expected[1:]], expected, strict=True)
    assert _command_matches(['python', '-R', '-m', 'agentbus', *expected[1:]], expected)
    assert _command_matches(['python', '-OO', '-Xdev', '-m', 'agentbus', *expected[1:]], expected)
    assert not _command_matches(['python', '-u', 'echo', *expected], expected)
    assert not _command_matches(['npm', 'run', *expected], expected)
    assert not _command_matches(['python', 'echo', *expected], expected)


def test_windows_pid_alive_uses_process_wait(monkeypatch):
    import ctypes
    import agentbus.swarm as swarm

    class Call:
        def __init__(self, result):
            self.result = result
            self.calls = []

        def __call__(self, *args):
            self.calls.append(args)
            return self.result

    class Kernel:
        OpenProcess = Call(123)
        WaitForSingleObject = Call(0x102)
        CloseHandle = Call(1)

    kernel = Kernel()
    monkeypatch.setattr(swarm.sys, 'platform', 'win32')
    monkeypatch.setattr(ctypes, 'WinDLL', lambda *args, **kwargs: kernel, raising=False)
    assert swarm._pid_alive(42)
    assert kernel.OpenProcess.calls == [(0x00100000, False, 42)]
    kernel.WaitForSingleObject.result = 0
    assert not swarm._pid_alive(42)
    assert kernel.WaitForSingleObject.calls == [(123, 0), (123, 0)]
    assert kernel.CloseHandle.calls == [(123,), (123,)]


@pytest.mark.parametrize("command", ["agentbus run --config x --workspace ../other", "agentbus worker once --workspace=../other"])
def test_consumers_reject_other_workspace(tmp_path, command):
    _write_swarm(tmp_path, {"service": command})
    with pytest.raises(ValueError, match="workspace different"):
        load_swarm_config(tmp_path)


def test_command_executable_platform_case(monkeypatch):
    import agentbus.swarm as swarm_mod
    expected = ["agentbus", "run"]
    monkeypatch.setattr(swarm_mod.sys, "platform", "linux")
    if swarm_mod.os.name != "nt":
        assert not swarm_mod._command_matches(["AGENTBUS", "run"], expected)
        assert not swarm_mod._command_matches(["agentbus.exe", "run"], expected)
    monkeypatch.setattr(swarm_mod.sys, "platform", "win32")
    assert swarm_mod._command_matches(["AGENTBUS.EXE", "run"], expected)
    assert swarm_mod._command_matches([r"C:\venv\python.exe", r"C:\venv\agentbus.exe", "run"], expected)


def test_env_non_agentbus_option_is_ignored(tmp_path):
    _write_swarm(tmp_path, {'x': 'env --chdir=/tmp /usr/bin/sleep 60'})
    load_swarm_config(tmp_path)

@pytest.mark.parametrize('option', ['-S "agentbus run --config old.yaml"', '--split-string=agentbus'])
def test_split_env_rejected_at_startup_but_unmatched_in_discovery(tmp_path, option):
    from agentbus.swarm import _command_matches, _parse_command

    command = f'env {option}'
    _write_swarm(tmp_path, {'x': command})
    with pytest.raises(ValueError, match='unsupported env'):
        load_swarm_config(tmp_path)
    assert not _command_matches(_parse_command(command), ['agentbus', 'run'])


def test_discovery_unsupported_env_and_python_console_script():
    from agentbus.swarm import _command_matches

    assert not _command_matches(['env', '--chdir=/tmp', 'agentbus', 'run'], ['agentbus', 'run'])
    assert _command_matches(['python', '/venv/bin/my-service', '--once'], ['my-service', '--once'])


@pytest.mark.parametrize('recipient,overlap', [('Codex', False), ('codex', True)])
def test_legacy_python_recipient_matching_is_exact(tmp_path, recipient, overlap):
    ab = tmp_path / '.agentbus'
    ab.mkdir()
    for name, mode in [('new', 'task_inbox'), ('old', 'wake_file')]:
        (ab / f'{name}.yaml').write_text(yaml.safe_dump({
            'runner_id': name, 'producer_id': 'codex', 'accept_to': ['codex' if name == 'new' else recipient],
            'intake': {'mode': mode},
        }))
    _write_swarm(tmp_path, {'new': 'agentbus run --config .agentbus/new.yaml',
                            'old': 'agentbus run --config .agentbus/old.yaml'})
    if overlap:
        with pytest.raises(ValueError, match='overlap'):
            load_swarm_config(tmp_path)
    else:
        load_swarm_config(tmp_path)


def test_discovery_python_debug_flag_without_service_marker(tmp_path, monkeypatch):
    import os
    import agentbus.swarm as swarm

    if swarm._IS_WINDOWS or not Path("/proc").is_dir():
        pytest.skip("process discovery requires procfs")
    (tmp_path / "runner.yaml").write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: wake_file\n")
    _write_swarm(tmp_path, {"runner": "agentbus run --config runner.yaml"})
    config = load_swarm_config(tmp_path)
    pid = os.getpid()
    monkeypatch.setattr(swarm, "_proc_environment", lambda candidate: {"AGENTBUS_WORKSPACE": str(tmp_path.resolve())} if candidate == pid else {})
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["python", "-d", "/venv/bin/agentbus", "run", "--config", "runner.yaml"])
    assert swarm.discover_processes(tmp_path, config)["runner"]["pid"] == pid
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["unrelated-command"])
    assert "runner" not in swarm.discover_processes(tmp_path, config)


def test_discovery_shebang_without_service_marker(tmp_path, monkeypatch):
    import os
    import agentbus.swarm as swarm

    if swarm._IS_WINDOWS or not Path("/proc").is_dir():
        pytest.skip("process discovery requires procfs")
    _write_swarm(tmp_path, {"watcher": "watch-service --once"})
    config = load_swarm_config(tmp_path)
    pid = os.getpid()
    monkeypatch.setattr(swarm, "_proc_environment", lambda candidate: {"AGENTBUS_WORKSPACE": str(tmp_path.resolve())} if candidate == pid else {})
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["/bin/sh", "/opt/bin/watch-service", "--once"])
    assert swarm.discover_processes(tmp_path, config)["watcher"]["pid"] == pid
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["unrelated-command"])
    assert "watcher" not in swarm.discover_processes(tmp_path, config)


def test_service_match_shebang_interpreter_argument():
    from agentbus.swarm import ServiceSpec, _service_match_score
    spec = ServiceSpec(name="script", command="/opt/bin/runner --once")
    assert _service_match_score({}, ["/usr/bin/python", "-u", "/opt/bin/runner", "--once"], spec) == 90
    assert _service_match_score({}, ["/usr/bin/python", "/opt/bin/runner", "--once"], spec) == 90
    assert _service_match_score({}, ["/usr/bin/python", "-u", "/opt/bin/runner", "--other"], spec) == 0
    assert _service_match_score({}, ["echo", "/opt/bin/runner", "--once"], spec) == 0
    assert _service_match_score({}, ["/bin/sh", "/opt/bin/runner", "--once"], spec) == 90
    assert _service_match_score({}, ["/bin/bash", "-e", "/opt/bin/runner", "--once"], spec) == 90
    assert _service_match_score({}, ["/bin/bash", "-c", "/opt/bin/runner", "--once"], spec) == 0
    assert _service_match_score({}, ["/bin/sh", "/opt/bin/unrelated", "/opt/bin/runner", "--once"], spec) == 0
    assert _service_match_score({}, ["tool", "--", "/opt/bin/runner", "--once"], spec) == 0
    assert _service_match_score({}, ["tini", "--", "/opt/bin/runner", "--once"], spec) == 90


def test_legacy_worker_config_fallback_requires_worker_executable():
    from agentbus.swarm import ServiceSpec, _service_match_score

    spec = ServiceSpec(name="worker", command="agentbus worker up --config worker.yaml", env={"PRODUCER": "codex"})
    env = {"PRODUCER": "codex"}
    assert _service_match_score(env, ["/opt/agentbus-go-worker", "--config", "worker.yaml"], spec) == 80
    assert _service_match_score(env, ["/opt/unrelated", "--config", "worker.yaml"], spec) == 0
    runner = ServiceSpec(name="runner", command="agentbus run --config worker.yaml", env=env)
    assert _service_match_score(env, ["/opt/agentbus-go-worker", "--config", "worker.yaml"], runner) == 0


@pytest.mark.parametrize('command', [
    'env -i agentbus run',
    'env -u AGENTBUS_WORKSPACE agentbus run',
    'env --unset=AGENTBUS_SWARM_SERVICE agentbus run',
    'env AGENTBUS_WORKSPACE=/other agentbus run',
    'env -- AGENTBUS_SWARM_SERVICE=other agentbus run',
    'env DEBUG=1 env -i agentbus run',
    'timeout 0 env -u AGENTBUS_WORKSPACE agentbus run',
    'env DEBUG=1 timeout 1s env AGENTBUS_SWARM_SERVICE=other agentbus run',
    "env -S 'AGENTBUS_WORKSPACE=/other agentbus run'",
    'env -- - sleep 60',
    'env INVALID-NAME=value sleep 60',
    "env -S '# comment' sleep 60",
])
def test_start_service_rejects_env_launchers_that_drop_identity(tmp_path, command):
    from agentbus.swarm import ServiceSpec, start_service

    with pytest.raises(ValueError, match='swarm identity|unsupported assignment'):
        start_service(tmp_path, ServiceSpec(name='runner', command=command))


def test_env_launcher_allows_unrelated_assignments_and_unsets():
    from agentbus.swarm import _validate_env_launchers

    _validate_env_launchers(['env', '-u', 'DEBUG', 'TRACE=1', 'agentbus', 'run'])
    _validate_env_launchers(['env', '-S', 'sleep 60'])
    _validate_env_launchers(['timeout', '0', 'env', 'TRACE=1', 'agentbus', 'run'])


def test_env_split_unrelated_service_is_allowed(tmp_path):
    _write_swarm(tmp_path, {'x': 'env -S sleep 60'})
    load_swarm_config(tmp_path)


@pytest.mark.skipif(os.name == 'nt', reason='POSIX env launcher')
@pytest.mark.parametrize("prefix", ["", "nice -n 5 env TRACE=1"])
def test_env_split_service_starts_and_stops(tmp_path, prefix):
    from agentbus.swarm import ServiceSpec, start_service, stop_pid

    if prefix and not shutil.which("nice"):
        pytest.skip("nice is not installed")
    marker = tmp_path / 'ready'
    script = tmp_path / 'service with spaces.sh'
    script.write_text(
        '#!/bin/sh\n'
        f'printf "%s\\n" "$AGENTBUS_WORKSPACE" "$AGENTBUS_SWARM_SERVICE" > {shlex.quote(str(marker))}\n'
        'exec sleep 60\n'
    )
    script.chmod(0o700)
    split = shlex.quote(f"{prefix} {shlex.quote(str(script))}".strip())
    record = start_service(tmp_path, ServiceSpec(name='split', command=f'env -S {split}'))
    try:
        deadline = time.monotonic() + 5
        expected = f"{tmp_path.resolve()}\nsplit\n"
        contents = ""
        while time.monotonic() < deadline:
            if marker.exists():
                contents = marker.read_text()
                if contents == expected:
                    break
            time.sleep(0.01)
        assert contents == expected
    finally:
        stop_pid(record['pid'])


@pytest.mark.parametrize("prefix", [
    "/usr/bin/nice", "nice -n -1", "nice --adjustment=5", "nohup --",
    "ionice -c2 -n 7", "setsid --wait", "timeout -k1s --signal=TERM 0",
    "stdbuf --output=L", "taskset --cpu-list 0-3", "setpriv --no-new-privs",
    "tini -g -p SIGTERM --", "tini-static --", "docker-init --", "dumb-init -c",
    "catatonit --", "chpst --", "su-exec nobody", "gosu nobody:nogroup",
])
def test_supervisor_reaches_env_identity_validation(tmp_path, monkeypatch, prefix):
    import agentbus.swarm as swarm

    monkeypatch.setattr(swarm.subprocess, "Popen", lambda *a, **kw: pytest.fail("spawned invalid service"))
    for env in (
        "env -i", "env -uAGENTBUS_WORKSPACE", "env --unset AGENTBUS_SWARM_SERVICE",
        "env -- AGENTBUS_WORKSPACE=/other", "env DEBUG=1 env AGENTBUS_SWARM_SERVICE=other",
    ):
        with pytest.raises(ValueError, match="swarm identity"):
            start_service(tmp_path, ServiceSpec(name="runner", command=f"{prefix} {env} sleep 60"))


@pytest.mark.parametrize(("command", "message"), [
    ("env -i sleep 60", "swarm identity"),
    ("nice env -u AGENTBUS_WORKSPACE sleep 60", "swarm identity"),
    ("env -S 'nice env AGENTBUS_SWARM_SERVICE=other sleep 60'", "swarm identity"),
    ("nice env -S 'timeout 0 env --unset=AGENTBUS_WORKSPACE sleep 60'", "swarm identity"),
    ("nice --unknown env DEBUG=1 sleep 60", "unsupported nice launcher option"),
    ("nice -n", "incomplete nice launcher option"),
    ("nice -n -- env DEBUG=1 sleep 60", "invalid value for nice launcher option"),
    ("timeout sometime sleep 60", "timeout launcher requires a duration"),
    ("taskset -p 123", "unsupported taskset launcher option"),
    ("ionice --pid=123", "unsupported ionice launcher option"),
    ("setpriv --reset-env sleep 60", "unsupported setpriv launcher option"),
    ("chpst -e /tmp sleep 60", "unsupported chpst launcher option"),
    ("tini -g env -u DEBUG sleep 60", "tini launcher requires --"),
    ("catatonit sleep 60 --help", "catatonit launcher requires --"),
    ("gosu nobody", "gosu launcher requires a child"),
    ("env DEBUG=1", "env launcher requires a child"),
    ("env DEBUG=1 -u DEBUG sleep 60", "env launcher requires an unambiguous child"),
])
@pytest.mark.parametrize("use_explicit_config", [False, True])
def test_swarm_up_rejects_bad_launcher_before_stopping_services(tmp_path, monkeypatch, command, message, use_explicit_config):
    import agentbus.swarm as swarm

    _write_swarm(tmp_path, {"other": "sleep 60", "invalid": command})
    config = load_swarm_config(tmp_path, validate_inbox=False) if use_explicit_config else None
    monkeypatch.setattr(swarm, "stop_all", lambda *a: pytest.fail("stopped services before preflight"))
    monkeypatch.setattr(swarm, "start_service", lambda *a: pytest.fail("started services before preflight"))
    with pytest.raises(ValueError, match=message):
        swarm.swarm_up(tmp_path, detach=True, config=config)


@pytest.mark.parametrize("command", [
    "nice -n 5 env --unset=DEBUG TRACE=1 sleep 60",
    "env TRACE=1 timeout --preserve-status 0 nice -- env -u DEBUG sleep 60",
    "tini -g -- env -S 'nice env TRACE=1 sleep 60'",
    "gosu nobody:nogroup stdbuf -o L env -- TRACE=1 sleep 60",
    "taskset 0x1 env TRACE=1 sleep 60",
    "nohup env TRACE=1 printf %s --unset=AGENTBUS_WORKSPACE",
])
def test_safe_supervisor_chain_preserves_spawn_argv_and_markers(tmp_path, monkeypatch, command):
    import agentbus.swarm as swarm

    def popen(argv, *, env, **kwargs):
        assert argv == shlex.split(command)
        assert env["AGENTBUS_WORKSPACE"] == str(tmp_path.resolve())
        assert env["AGENTBUS_SWARM_SERVICE"] == "safe"
        return type("Process", (), {"pid": 123})()

    monkeypatch.setattr(swarm.subprocess, "Popen", popen)
    assert start_service(tmp_path, ServiceSpec(name="safe", command=command))["pid"] == 123


def test_shell_wrapped_runner_rejected(tmp_path):
    _write_swarm(tmp_path, {"old": "sh -c 'exec agentbus run --config old.yaml'"})
    with pytest.raises(ValueError, match="unsupported agentbus launcher"):
        load_swarm_config(tmp_path)


def test_discovery_supervisor_prefix(tmp_path, monkeypatch):
    import os
    import agentbus.swarm as swarm

    if swarm._IS_WINDOWS or not Path("/proc").is_dir():
        pytest.skip("process discovery requires procfs")
    (tmp_path / "old.yaml").write_text("runner_id: r\nproducer_id: codex\naccept_to: [codex]\nintake:\n  mode: wake_file\n")
    _write_swarm(tmp_path, {"runner": "agentbus run --config old.yaml"})
    config = load_swarm_config(tmp_path)
    pid = os.getpid()
    monkeypatch.setattr(swarm, "_proc_environment", lambda candidate: {"AGENTBUS_WORKSPACE": str(tmp_path.resolve())} if candidate == pid else {})
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["tini", "--", "/venv/bin/agentbus", "run", "--config", "old.yaml"])
    assert swarm.discover_processes(tmp_path, config)["runner"]["pid"] == pid
    monkeypatch.setattr(swarm, "_proc_command", lambda candidate: ["tini", "-g", "/venv/bin/agentbus", "run", "--config", "old.yaml"])
    assert swarm.discover_processes(tmp_path, config)["runner"]["pid"] == pid


def test_service_marker_prevents_matching_another_services_command():
    from agentbus.swarm import _service_match_score

    first = ServiceSpec(name='first', command='env MODE=a agentbus watch')
    second = ServiceSpec(name='second', command='env MODE=b agentbus watch')
    actual = ['agentbus', 'watch']
    assert _service_match_score({'AGENTBUS_SWARM_SERVICE': 'second'}, actual, first) == 0
    assert _service_match_score({'AGENTBUS_SWARM_SERVICE': 'second'}, actual, second) == 100
    assert _service_match_score({}, actual, first) == 90


def test_legacy_discovery_matches_supervisor_children_not_option_operands():
    from agentbus.swarm import _service_match_score

    spec = ServiceSpec(name="legacy", command="nice env TRACE=1 /opt/watch-service --once")
    assert _service_match_score({}, ["/opt/watch-service", "--once"], spec) == 90
    assert _service_match_score({}, ["/bin/bash", "-e", "/opt/watch-service", "--once"], spec) == 90
    assert _service_match_score({}, ["tini", "-g", "--", "env", "-u", "DEBUG", "/opt/watch-service", "--once"], spec) == 90
    assert _service_match_score({}, ["nice", "other", "/opt/watch-service", "--once"], spec) == 0
    assert _service_match_score({}, ["nice", "other", "--", "/opt/watch-service", "--once"], spec) == 0
    assert _service_match_score({}, ["nice", "--unknown", "/opt/watch-service", "--once"], spec) == 0
    assert _service_match_score({}, ["nice", "/opt/watch-service", "--once-more"], spec) == 0
    other = ServiceSpec(name="other", command="nobody sleep 60")
    assert _service_match_score({}, ["gosu", "nobody", "sleep", "60"], other) == 0


def test_module_service_does_not_adopt_same_named_script():
    from agentbus.swarm import _service_match_score

    module = ServiceSpec(name='module', command='python -m worker')
    script = ServiceSpec(name='script', command='python /opt/tools/worker')
    assert _service_match_score({}, ['python', '/opt/tools/worker'], module) == 0
    assert _service_match_score({}, ['python', '-m', 'worker'], module) == 90
    assert _service_match_score({}, ['python', '-m', 'worker'], script) == 0
    assert _service_match_score({}, ['python', '/opt/tools/worker'], script) == 90
