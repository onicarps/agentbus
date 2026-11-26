"""Focused tests for the synthetic legacy single-slot comparison."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from experiments.inbox_shadow.constants import payload_marker
from experiments.inbox_shadow.errors import FixtureSafetyError, SimulationError
from experiments.inbox_shadow.fixture import create_private_root, make_private_subdir
from experiments.inbox_shadow.legacy import resolve_worker_binary, run_legacy_comparison

requires_worker = pytest.mark.skipif(
    resolve_worker_binary() is None, reason="agentbus-go-worker not found"
)


def _run(tmp_path: Path, **kwargs):
    base = tmp_path / "base"
    base.mkdir(parents=True, exist_ok=True)
    base.chmod(0o700)
    root = create_private_root(base=base)
    fixture_dir = make_private_subdir(root, "legacy")
    return run_legacy_comparison(fixture_dir, run_token="test-legacy", **kwargs)


def _fake_worker(tmp_path: Path) -> Path:
    fake = tmp_path / "fake-worker"
    fake.write_text(
        '#!/bin/sh\n'
        'printf "{\\"event_id\\":303,\\"topic\\":\\"okf/handoff\\",'
        '\\"payload\\":{}}" > .agentbus/WAKE.codex_probe.json\n'
        'printf 304 > .agentbus/worker.cursor\n'
        'printf "{\\"matched\\":3}"\n',
        encoding="utf-8",
    )
    fake.chmod(0o700)
    return fake


@requires_worker
def test_legacy_comparison_with_existing_worker_and_reader(tmp_path: Path) -> None:
    result = _run(tmp_path)
    fixture_root = Path(result["fixture_root"])
    wake_path = fixture_root / ".agentbus" / "WAKE.codex_probe.json"
    events_db = fixture_root / ".agentbus" / "events.db"

    assert result["expected_candidate_ids"] == [301, 302, 303]
    assert result["snapshot_candidate_ids"] == [301, 302, 303]
    assert result["legacy_single_slot_ids"] == [303]
    assert result["ids_not_in_single_slot"] == [301, 302]
    assert result["reader"]["invoked"] is True
    assert result["reader"]["event_ids"] == [303]
    assert result["verification"]["ok"] is True, result["verification"]["checks"]
    assert result["spawned_processes"] == [
        {
            "role": "existing_go_worker",
            "binary": result["worker"]["binary"],
            "sha256": result["worker"]["binary_sha256"],
        }
    ]
    assert wake_path.is_file()
    assert events_db.is_file()
    assert wake_path.resolve().is_relative_to(fixture_root.resolve())
    assert not wake_path.is_symlink()
    assert result["worker"]["invoked"] is True
    assert result["worker"]["engine"] == "go"
    assert result["worker"]["matched"] == 3
    assert result["cursor"] == 304
    assert result["label"] == "existing_worker_and_reader"


@requires_worker
def test_legacy_report_has_no_payload_markers(tmp_path: Path) -> None:
    result = _run(tmp_path)
    rendered = json.dumps(result)
    assert "SHADOW_SYNTHETIC_PAYLOAD_MARKER" not in rendered
    checks = {c["name"]: c["ok"] for c in result["verification"]["checks"]}
    assert checks["synthetic_payload_markers_absent_from_worker_logs"] is True


@requires_worker
def test_legacy_spawns_only_the_non_llm_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real_run = subprocess.run
    calls: list[list[str]] = []
    cwds: list[str] = []
    environments: list[dict[str, str]] = []
    monkeypatch.setenv("SYNTHETIC_SECRET", "do-not-inherit")

    def spy(argv, **kwargs):
        calls.append(list(argv))
        cwds.append(str(kwargs.get("cwd")))
        environments.append(kwargs["env"])
        return real_run(argv, **kwargs)

    monkeypatch.setattr("experiments.inbox_shadow.legacy.subprocess.run", spy)
    result = _run(tmp_path)

    assert len(calls) == 1
    argv = calls[0]
    assert Path(argv[0]).name == "agentbus-go-worker"
    assert argv[1:] == [
            "-workspace",
            result["fixture_root"],
            "-config",
            str(Path(result["fixture_root"]) / ".agentbus" / "worker.yaml"),
            "-cmd",
            "once",
    ]
    assert cwds[0] == result["fixture_root"]
    assert "SYNTHETIC_SECRET" not in environments[0]
    assert set(environments[0]) <= {"PATH", "HOME", "LANG", "LC_ALL", "TMPDIR"}
    lowered = Path(argv[0]).name.lower()
    for forbidden in ("droid", "codex", "claude", "aider", "hermes", "agy"):
        assert forbidden not in lowered
    assert result["verification"]["ok"] is True


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
def test_failing_worker_is_reported_not_hidden(tmp_path: Path) -> None:
    fake = tmp_path / "failing-worker"
    fake.write_text("#!/bin/sh\nexit 7\n", encoding="utf-8")
    fake.chmod(0o700)
    with pytest.raises(SimulationError):
        _run(tmp_path / "fail", worker_binary=fake)


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
def test_fake_worker_receives_only_allowed_environment(tmp_path: Path, monkeypatch) -> None:
    fake = tmp_path / "env-worker"
    fake.write_text(
        '#!/bin/sh\n'
        'printf "{\\"event_id\\":303,\\"topic\\":\\"okf/handoff\\",'
        '\\"payload\\":{}}" > .agentbus/WAKE.codex_probe.json\n'
        'printf 304 > .agentbus/worker.cursor\n'
        'printf "{\\"matched\\":3}"\n',
        encoding="utf-8",
    )
    fake.chmod(0o700)
    monkeypatch.setenv("SYNTHETIC_SECRET", "do-not-inherit")
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(tmp_path / "live"))
    real_run = subprocess.run
    calls = []

    def spy(argv, **kwargs):
        calls.append((list(argv), kwargs))
        return real_run(argv, **kwargs)

    monkeypatch.setattr("experiments.inbox_shadow.legacy.subprocess.run", spy)
    result = _run(tmp_path / "env", worker_binary=fake)
    assert len(calls) == 1
    argv, kwargs = calls[0]
    assert kwargs["cwd"] == result["fixture_root"]
    assert set(kwargs["env"]) <= {"PATH", "HOME", "LANG", "LC_ALL", "TMPDIR"}
    assert "SYNTHETIC_SECRET" not in kwargs["env"]
    assert "AGENTBUS_WORKSPACE" not in kwargs["env"]
    assert argv[1:] == [
        "-workspace", result["fixture_root"],
        "-config", str(Path(result["fixture_root"]) / ".agentbus" / "worker.yaml"),
        "-cmd", "once",
    ]


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
def test_swapped_agentbus_symlink_to_prefix_sibling_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import experiments.inbox_shadow.legacy as legacy_module

    real_run = legacy_module._run_worker
    outside_paths = []

    def swap_directory(workspace, config, binary):
        result = real_run(workspace, config, binary)
        outside = workspace.with_name(workspace.name + "-other")
        outside.mkdir(mode=0o700)
        (workspace / ".agentbus").rename(outside / ".agentbus")
        (workspace / ".agentbus").symlink_to(outside / ".agentbus")
        outside_paths.append(outside)
        return result

    monkeypatch.setattr(legacy_module, "_run_worker", swap_directory)
    with pytest.raises(FixtureSafetyError):
        _run(tmp_path / "symlink", worker_binary=_fake_worker(tmp_path))
    assert (outside_paths[0] / ".agentbus" / "WAKE.codex_probe.json").is_file()


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
def test_worker_log_marker_fails_verification(tmp_path: Path) -> None:
    fake = tmp_path / "marker-worker"
    marker = payload_marker("test-legacy", 50)
    fake.write_text(
        '#!/bin/sh\n'
        'printf "{\\"event_id\\":303,\\"topic\\":\\"okf/handoff\\",'
        '\\"payload\\":{}}" > .agentbus/WAKE.codex_probe.json\n'
        'printf 304 > .agentbus/worker.cursor\n'
        'printf "{\\"matched\\":3}"\n'
        f'printf "%s" "{marker}" >&2\n',
        encoding="utf-8",
    )
    fake.chmod(0o700)
    result = _run(tmp_path / "marker", worker_binary=fake)
    checks = {check["name"]: check["ok"] for check in result["verification"]["checks"]}
    assert checks["synthetic_payload_markers_absent_from_worker_logs"] is False
    assert result["verification"]["ok"] is False
    assert marker not in json.dumps(result)
    assert "SHADOW_SYNTHETIC_PAYLOAD_MARKER_" not in json.dumps(result)


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
@pytest.mark.parametrize("stdout", ['[]', '"string"', '{"matched": null}', 'not-json', '{"matched": 3.0}', '{"matched": "3"}', '{"matched": true}'])
def test_malformed_worker_output_has_diagnostic(tmp_path: Path, monkeypatch, stdout: str) -> None:
    import experiments.inbox_shadow.legacy as legacy_module

    real_run = legacy_module._run_worker

    def run_with_output(*args):
        result = real_run(*args)
        return {**result, "stdout": stdout}

    monkeypatch.setattr(legacy_module, "_run_worker", run_with_output)
    result = _run(tmp_path, worker_binary=_fake_worker(tmp_path))
    assert result["worker"]["matched"] == -1
    assert result["verification"]["ok"] is False


@pytest.mark.skipif(os.name != "posix", reason="executable fixture uses a POSIX script")
@pytest.mark.parametrize("event_id", ["not-a-number", "3.14", {"bad": "id"}, float("inf"), 303.7, True, "303"])
def test_malformed_wake_keeps_diagnostics(tmp_path: Path, monkeypatch, event_id) -> None:
    import experiments.inbox_shadow.legacy as legacy_module

    real_run = legacy_module._run_worker

    def run_with_invalid_wake(workspace, config, binary):
        result = real_run(workspace, config, binary)
        wake_path = workspace / ".agentbus" / "WAKE.codex_probe.json"
        wake = json.loads(wake_path.read_text())
        wake["event_id"] = event_id
        wake_path.write_text(json.dumps(wake))
        return result

    monkeypatch.setattr(legacy_module, "_run_worker", run_with_invalid_wake)
    result = _run(tmp_path, worker_binary=_fake_worker(tmp_path))
    checks = {c["name"]: c["ok"] for c in result["verification"]["checks"]}
    assert result["worker"]["invoked"] is True
    assert result["legacy_single_slot_ids"] == []
    assert checks["wake_file_is_single_slot"] is False
    assert result["verification"]["ok"] is False


def test_live_workspace_environment_is_not_used(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sentinel = tmp_path / "live-workspace"
    sentinel.mkdir()
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(sentinel))

    result = _run(tmp_path / "isolated")

    assert list(sentinel.iterdir()) == []
    assert str(sentinel.resolve()) not in result["fixture_root"]


def test_fallback_does_not_use_live_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import experiments.inbox_shadow.legacy as legacy_module

    sentinel = tmp_path / "live-workspace"
    sentinel.mkdir()
    monkeypatch.setenv("AGENTBUS_WORKSPACE", str(sentinel))
    monkeypatch.setattr(legacy_module, "resolve_worker_binary", lambda: None)
    result = _run(tmp_path / "isolated")
    assert list(sentinel.iterdir()) == []
    assert str(sentinel.resolve()) not in result["fixture_root"]
    assert result["label"] == "simulated_single_slot_fallback"


def test_fallback_label_is_used_when_no_worker_is_found(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Passing an explicit missing binary is not how the command works; this
    # exercises the resolver-independent fallback path in the library.
    base = tmp_path / "fallback"
    base.mkdir()
    base.chmod(0o700)
    root = create_private_root(base=base)
    fixture_dir = make_private_subdir(root, "legacy")
    import experiments.inbox_shadow.legacy as legacy_module

    monkeypatch.setattr(legacy_module, "resolve_worker_binary", lambda: None)
    result = run_legacy_comparison(fixture_dir, run_token="test-fallback")
    assert result["worker"]["invoked"] is False
    assert result["label"] == "simulated_single_slot_fallback"
    assert result["legacy_single_slot_ids"] == [303]
    assert result["verification"]["ok"] is False
    assert {c["name"]: c["ok"] for c in result["verification"]["checks"]}["existing_worker_invoked"] is False
    assert "existing_worker_matched_expected_count" not in {
        check["name"] for check in result["verification"]["checks"]
    }
