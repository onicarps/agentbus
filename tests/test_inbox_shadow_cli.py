"""CLI contract and fixture-safety tests."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from experiments.inbox_shadow.constants import OPS_SUMMARY_PREFIXES
from experiments.inbox_shadow.errors import (
    ConfigError,
    FixtureSafetyError,
    PrototypeError,
)
from experiments.inbox_shadow.fixture import (
    assert_no_symlink_components,
    assert_private_dir,
    create_exclusive_db,
    create_private_root,
    make_private_subdir,
)
from experiments.inbox_shadow.legacy import resolve_worker_binary
from experiments.inbox_shadow.observer import ObservationConfig

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def clean_retained_fixtures(tmp_path: Path):
    yield
    for root in tmp_path.glob("agentbus-inbox-shadow-*"):
        shutil.rmtree(root)


def _cli(tmp_path: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    paths = [str(REPO_ROOT), str(REPO_ROOT / "src")]
    if env.get("PYTHONPATH"):
        paths.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(paths)
    env["TMPDIR"] = str(tmp_path)
    return subprocess.run(
        [sys.executable, "-m", "experiments.inbox_shadow", *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )


def _base_args(mode: str = "observe") -> list[str]:
    return [
        "--mode",
        mode,
        "--recipient",
        "codex_probe",
        "--allow-sender",
        "agy_probe",
        "--allow-sender",
        "factory_probe",
        "--start-id",
        "100",
        "--end-id",
        "200",
    ]


def test_default_temp_directory_is_validated_before_mkdtemp(tmp_path, monkeypatch):
    from experiments.inbox_shadow import fixture

    created = []
    monkeypatch.setattr(fixture.tempfile, "gettempdir", lambda: str(tmp_path))
    def reject_bridge(path):
        assert path == tmp_path.resolve()
        raise FixtureSafetyError("unsupported bridge mount")
    monkeypatch.setattr(fixture, "_assert_native_path", reject_bridge)
    def unexpected_create(**kwargs):
        created.append(kwargs)
        raise AssertionError("mkdtemp ran before native-path validation")
    monkeypatch.setattr(fixture.tempfile, "mkdtemp", unexpected_create)
    with pytest.raises(FixtureSafetyError, match="bridge mount"):
        create_private_root()
    assert not created


def test_cli_observe_emits_versioned_json_and_retains_with_keep(tmp_path: Path) -> None:
    completed = _cli(tmp_path, *_base_args("observe"), "--keep")
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)

    assert report["schema_version"] == "inbox-shadow/v1"
    assert report["mode"] == "observe"
    assert report["status"] == "complete"
    assert report["fixture"]["retained"] is True
    assert report["observation"]["observation"]["candidate_ids"] == [101, 102, 118]
    assert report["observation"]["observation"]["complete"] is True
    assert report["observation"]["transition_probe"]["result"] == "unobserved_in_first_snapshot"
    assert report["simulations"] == {}
    assert report["legacy_comparison"] is None
    assert "SHADOW_SYNTHETIC_PAYLOAD_MARKER" not in completed.stdout
    root = Path(report["fixture"]["root"])
    assert root.is_dir()
    assert_private_dir(root)


def test_cli_default_cleanup_removes_completed_fixture(tmp_path: Path) -> None:
    completed = _cli(tmp_path, *_base_args("observe"))
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    root = Path(report["fixture"]["root"])
    assert report["fixture"]["retained"] is False
    assert not root.exists()


def test_requested_filters_and_bounds_control_observation(tmp_path: Path) -> None:
    result = _cli(
        tmp_path, "--mode", "observe", "--recipient", "other_probe",
        "--allow-sender", "agy_probe", "--start-id", "108", "--end-id", "110",
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["observation"]["config"] == report["config"]
    observation = report["observation"]["observation"]
    assert observation["bounds"]["start_id_exclusive"] == 108
    assert observation["bounds"]["end_id_inclusive"] == 110
    assert observation["candidate_ids"] == [109]
    assert "reference" in report["observation"]["comparison_scope"]


def test_requested_page_limit_reports_incomplete(tmp_path: Path) -> None:
    result = _cli(tmp_path, *_base_args(), "--page-size", "1", "--max-pages", "1")
    assert result.returncode == 3, result.stderr
    report = json.loads(result.stdout)
    assert report["status"] == "incomplete"
    assert report["observation"]["observation"]["complete"] is False
    assert report["observation"]["observation"]["errors"] == [{"code": "page_limit_reached"}]
    assert report["observation"]["observation"]["pages_scanned"] == 1
    assert report["fixture"]["retained"] is True
    assert Path(report["fixture"]["root"]).is_dir()


def test_legacy_fallback_is_incomplete(monkeypatch, capsys, tmp_path: Path) -> None:
    import tempfile

    from experiments.inbox_shadow import __main__ as cli
    from experiments.inbox_shadow import legacy

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(legacy, "resolve_worker_binary", lambda: None)
    assert cli.main(_base_args("legacy")) == 3
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "incomplete"
    assert report["legacy_comparison"]["label"] == "simulated_single_slot_fallback"
    assert report["legacy_comparison"]["verification"]["ok"] is False


def test_cleanup_failure_is_not_success(monkeypatch, capsys, tmp_path: Path) -> None:
    import tempfile

    from experiments.inbox_shadow import __main__ as cli

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    def fail_cleanup(_root):
        raise OSError("synthetic cleanup failure")

    monkeypatch.setattr(cli, "cleanup_fixture", fail_cleanup)
    assert cli.main(_base_args()) == 3
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "incomplete"
    assert report["verification"]["ok"] is False
    assert report["fixture"]["cleanup_error"] == "fixture_cleanup_failed"
    assert Path(report["fixture"]["root"]).is_relative_to(tmp_path)


def test_simulation_io_failure_preserves_fixture_path(monkeypatch, tmp_path: Path) -> None:
    from experiments.inbox_shadow import runner

    def fail_simulation(_fixture):
        raise OSError("synthetic storage error")

    monkeypatch.setattr(runner, "run_simulation", fail_simulation)
    report = runner.build_report(
        mode="simulate",
        config=ObservationConfig("codex_probe", ("agy_probe",), 100, 200),
        root_base=tmp_path,
    )
    assert report["status"] == "incomplete"
    assert Path(report["fixture"]["root"]).is_dir()
    assert {error["code"] for error in report["errors"]} == {"runtime_error"}
    runner.cleanup_fixture(report["fixture"]["root"])


def test_unexpected_simulation_error_preserves_fixture_path(monkeypatch, tmp_path: Path) -> None:
    from experiments.inbox_shadow import runner

    def fail_simulation(_fixture):
        raise subprocess.TimeoutExpired("synthetic", 1)

    monkeypatch.setattr(runner, "run_simulation", fail_simulation)
    report = runner.build_report(
        mode="simulate",
        config=ObservationConfig("codex_probe", ("agy_probe",), 100, 200),
        root_base=tmp_path,
    )
    assert report["status"] == "incomplete"
    assert Path(report["fixture"]["root"]).is_dir()
    assert {error["code"] for error in report["errors"]} == {"internal_error"}
    runner.cleanup_fixture(report["fixture"]["root"])


def test_cleanup_refuses_unsafe_roots(tmp_path: Path) -> None:
    from experiments.inbox_shadow.runner import cleanup_fixture

    other = tmp_path / "not-a-prototype"
    other.mkdir(mode=0o700)
    with pytest.raises(PrototypeError):
        cleanup_fixture(other)
    assert other.exists()

    root = create_private_root(base=tmp_path)
    link = tmp_path / "agentbus-inbox-shadow-link"
    link.symlink_to(root)
    with pytest.raises(PrototypeError):
        cleanup_fixture(link)
    assert root.exists()
    root.chmod(0o755)
    with pytest.raises(FixtureSafetyError):
        cleanup_fixture(root)
    assert root.exists()
    root.chmod(0o700)
    cleanup_fixture(root)
    link.unlink()


def test_cli_simulate_runs_both_stores_without_worker(tmp_path: Path) -> None:
    completed = _cli(tmp_path, *_base_args("simulate"), "--keep")
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    assert report["status"] == "complete"
    assert report["observation"] is None
    assert set(report["simulations"]) == {"same_store", "split_store"}
    assert all(
        record["verification"]["ok"] for record in report["simulations"].values()
    )
    assert report["legacy_comparison"] is None


@pytest.mark.skipif(resolve_worker_binary() is None, reason="agentbus-go-worker not found")
def test_cli_all_includes_legacy_and_forbids_claim_words(tmp_path: Path) -> None:
    completed = _cli(tmp_path, *_base_args("all"), "--keep")
    assert completed.returncode == 0, completed.stderr
    report = json.loads(completed.stdout)
    assert report["status"] == "complete"
    assert report["legacy_comparison"]["legacy_single_slot_ids"] == [303]
    rendered = completed.stdout.lower()
    for word in ("delivered", "finished", "missed", "lost"):
        assert word not in rendered
    assert "SHADOW_SYNTHETIC_PAYLOAD_MARKER" not in completed.stdout


@pytest.mark.parametrize(
    "args",
    [
        [
            "--mode",
            "observe",
            "--recipient",
            "all",
            "--allow-sender",
            "agy_probe",
            "--start-id",
            "100",
            "--end-id",
            "200",
        ],
        [
            "--mode",
            "observe",
            "--recipient",
            "codex_probe",
            "--allow-sender",
            "agy_probe",
            "--start-id",
            "200",
            "--end-id",
            "200",
        ],
        [
            "--mode",
            "observe",
            "--recipient",
            "codex_probe",
            "--allow-sender",
            "agy_probe",
            "--start-id",
            "-1",
            "--end-id",
            "200",
        ],
        [
            "--mode",
            "observe",
            "--recipient",
            "codex_probe",
            "--allow-sender",
            "agy_probe",
            "--start-id",
            "100",
            "--end-id",
            "200",
            "--page-size",
            "0",
        ],
    ],
)
def test_cli_invalid_config_is_json_and_nonzero(tmp_path: Path, args: list[str]) -> None:
    completed = _cli(tmp_path, *args)
    assert completed.returncode == 2
    report = json.loads(completed.stdout)
    assert report["status"] == "invalid_config"
    assert report["errors"] == [{"code": "invalid_config", "scope": "command"}]
    assert report["fixture"] is None


def test_cli_missing_allowlist_is_invalid(tmp_path: Path) -> None:
    completed = _cli(
        tmp_path,
        "--mode",
        "observe",
        "--recipient",
        "codex_probe",
        "--start-id",
        "100",
        "--end-id",
        "200",
    )
    assert completed.returncode == 2
    assert json.loads(completed.stdout)["status"] == "invalid_config"
    assert "--allow-sender" in completed.stderr


def test_invalid_argument_does_not_echo_its_value(tmp_path: Path) -> None:
    secret = "secret-in-argument-value"
    completed = _cli(tmp_path, *_base_args(), "--page-size", secret)
    assert completed.returncode == 2
    assert "--page-size" in completed.stderr
    assert secret not in completed.stderr + completed.stdout


def test_private_roots_are_unique_and_0700(tmp_path: Path) -> None:
    first = create_private_root(base=tmp_path)
    second = create_private_root(base=tmp_path)
    assert first != second
    assert_private_dir(first)
    assert_private_dir(second)


def test_preexisting_or_symlinked_store_is_rejected(tmp_path: Path) -> None:
    root = create_private_root(base=tmp_path)
    existing = root / "events.db"
    existing.write_bytes(b"not a fixture")
    with pytest.raises(FixtureSafetyError):
        create_exclusive_db(existing, "CREATE TABLE events(event_id INTEGER);")

    real_dir = make_private_subdir(root, "real")
    link_dir = make_private_subdir(root, "link")
    (link_dir / "alias").symlink_to(real_dir)
    with pytest.raises(FixtureSafetyError):
        assert_no_symlink_components(root, link_dir / "alias" / "events.db")


def test_invalid_recipient_and_bounds_are_rejected() -> None:
    for recipient in ("all", "swarm", "*", "codex,other", ""):
        with pytest.raises(ConfigError):
            ObservationConfig(
                recipient=recipient,
                sender_allowlist=("agy_probe",),
                start_id=0,
                end_id=10,
            ).validated()
    with pytest.raises(ConfigError):
        ObservationConfig(
            recipient="codex_probe",
            sender_allowlist=("agy_probe",),
            start_id=10,
            end_id=10,
        ).validated()


def test_ops_prefix_copy_matches_upstream() -> None:
    from agentbus.runner.adapters.prompt_common import OPS_SUMMARY_PREFIXES as upstream

    assert OPS_SUMMARY_PREFIXES == tuple(upstream)
