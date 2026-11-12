"""Synthetic legacy burst comparison using the existing worker when present.

The worker is a non-LLM local binary. It is run only against a fixture
workspace created by this prototype. No model runner, network call, or live
wake file is used.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import site
import stat
import subprocess
import sys
import sysconfig
from pathlib import Path
from typing import Any

from .constants import WORKER_CONFIG_TEMPLATE
from .errors import FixtureSafetyError, SimulationError
from .fixture import (
    assert_no_symlink_components,
    assert_private_dir,
    assert_regular_exclusive_file,
    assert_within,
    create_legacy_fixture,
    read_manifest,
)
from .observer import ObservationConfig, compare_observation, observe_snapshot

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKER_NAME = "agentbus-go-worker"
WORKER_TIMEOUT_SECONDS = 60.0

_PLATFORM_DIRS = {
    ("linux", "x86_64"): "linux-x64",
    ("linux", "amd64"): "linux-x64",
    ("linux", "aarch64"): "linux-arm64",
    ("linux", "arm64"): "linux-arm64",
    ("darwin", "x86_64"): "darwin-x64",
    ("darwin", "arm64"): "darwin-arm64",
    ("win32", "amd64"): "win32-x64",
    ("win32", "x86_64"): "win32-x64",
}


def _platform_dir() -> str | None:
    machine = platform.machine().lower()
    return _PLATFORM_DIRS.get((sys.platform, machine)) or _PLATFORM_DIRS.get(
        (sys.platform, "x86_64" if machine == "amd64" else machine)
    )


def _candidate_worker_paths() -> list[Path]:
    candidates: list[Path] = []
    explicit = os.environ.get("AGENTBUS_GO_WORKER", "").strip()
    if explicit:
        candidates.append(Path(explicit))
    candidates.append(REPO_ROOT / "go-core" / "bin" / WORKER_NAME)

    # The installed wheel can carry a prebuilt Go worker. Search the package
    # root(s) visible to this interpreter without assuming a checkout path.
    roots: list[Path] = []
    try:
        import agentbus

        roots.append(Path(agentbus.__file__).resolve().parent)
    except ImportError:
        pass
    for value in sysconfig.get_paths().values():
        if value:
            roots.append(Path(value) / "agentbus")
    for value in getattr(site, "getsitepackages", list)():
        roots.append(Path(value) / "agentbus")
    plat = _platform_dir()
    for root in roots:
        if plat:
            candidates.append(root / "bin" / plat / WORKER_NAME)
        candidates.append(root / "bin" / WORKER_NAME)

    found = shutil.which(WORKER_NAME)
    if found:
        candidates.append(Path(found))
    return candidates


def resolve_worker_binary() -> Path | None:
    seen: set[str] = set()
    for candidate in _candidate_worker_paths():
        try:
            resolved = candidate.resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        key = str(resolved)
        if key in seen:
            continue
        seen.add(key)
        try:
            info = os.stat(resolved)
        except OSError:
            continue
        if stat.S_ISREG(info.st_mode) and os.access(resolved, os.X_OK):
            return resolved
    return None


def worker_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_config(workspace: Path) -> Path:
    config = workspace / ".agentbus" / "worker.yaml"
    if config.exists() or config.is_symlink():
        raise FixtureSafetyError("worker config path already exists")
    fd = os.open(config, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(WORKER_CONFIG_TEMPLATE)
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(config, 0o600)
    return config


def _run_worker(workspace: Path, config: Path, binary: Path) -> dict[str, Any]:
    argv = [
        str(binary),
        "-workspace",
        str(workspace),
        "-config",
        str(config),
        "-cmd",
        "once",
    ]
    env = {
        name: os.environ[name]
        for name in ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR")
        if name in os.environ
    }
    try:
        completed = subprocess.run(
            argv,
            cwd=str(workspace),
            env=env,
            capture_output=True,
            text=True,
            timeout=WORKER_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise SimulationError("existing worker did not run") from exc
    return {
        "argv": argv,
        "returncode": int(completed.returncode),
        "stdout": completed.stdout,
        "stderr": completed.stderr,
    }


def _read_cursor(path: Path) -> int:
    try:
        text = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return 0
    try:
        return int(text)
    except ValueError:
        return 0


def _parse_wake(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _simulated_single_slot_wake(workspace: Path, *, event_id: int) -> Path:
    """Fallback only when no existing worker binary is available."""
    path = workspace / ".agentbus" / "WAKE.codex_probe.json"
    payload = {
        "schema_version": "1.0",
        "woken_at": "2026-11-04T03:00:00Z",
        "worker_id": "simulated_single_slot",
        "event_id": event_id,
        "topic": "okf/handoff",
        "trace_id": None,
        "causation_id": None,
        "payload": {
            "from": "agy_probe",
            "to": "codex_probe",
            "summary": f"simulated single-slot wake {event_id}",
        },
        "hint": {"ack_with_causation_id": str(event_id)},
    }
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(path, 0o600)
    return path


def _read_with_existing_reader(wake_path: Path) -> dict[str, Any]:
    try:
        from agentbus.runner.intake import read_wake_file
    except ImportError:
        return {"invoked": False, "error": "reader_unavailable", "event_ids": []}
    try:
        envelope = read_wake_file(wake_path, set())
    except (OSError, ValueError, TypeError, OverflowError):
        return {"invoked": False, "error": "reader_failed", "event_ids": []}
    return {
        "invoked": True,
        "module": "agentbus.runner.intake.read_wake_file",
        "event_ids": [int(envelope.event_id)] if envelope is not None else [],
    }


def run_legacy_comparison(root: Path, *, run_token: str, worker_binary: Path | None = None) -> dict[str, Any]:
    workspace, manifest_path, expected_ids, markers = create_legacy_fixture(
        root, run_token=run_token
    )
    manifest = read_manifest(manifest_path)
    assert_within(root, workspace)
    assert_no_symlink_components(root, workspace)
    assert_private_dir(workspace)

    config = _write_config(workspace)
    binary = worker_binary.resolve() if worker_binary is not None else resolve_worker_binary()
    worker_record: dict[str, Any]
    spawned: list[dict[str, Any]] = []
    fallback = False
    worker_run: dict[str, Any] = {}

    if binary is not None:
        binary_digest = worker_sha256(binary)
        worker_run = _run_worker(workspace, config, binary)
        spawned.append(
            {
                "role": "existing_go_worker",
                "binary": str(binary),
                "sha256": binary_digest,
            }
        )
        if worker_run["returncode"] != 0:
            raise SimulationError(
                "existing worker returned nonzero",
                detail=str(worker_run["returncode"]),
            )
        try:
            parsed = json.loads(worker_run["stdout"].strip() or "{}")
        except ValueError:
            parsed = None
        raw_matched = parsed.get("matched") if isinstance(parsed, dict) else None
        matched = raw_matched if isinstance(raw_matched, int) and not isinstance(raw_matched, bool) else -1
        worker_record = {
            "invoked": True,
            "engine": "go",
            "binary": str(binary),
            "binary_sha256": binary_digest,
            "returncode": worker_run["returncode"],
            "matched": matched,
            "stdout_empty": not bool(worker_run["stdout"].strip()),
            "stderr_empty": not bool(worker_run["stderr"].strip()),
        }
    else:
        fallback = True
        _simulated_single_slot_wake(workspace, event_id=expected_ids[-1])
        worker_record = {
            "invoked": False,
            "engine": "simulated_single_slot",
            "reason": "go_worker_binary_not_found",
            "binary": None,
            "binary_sha256": None,
            "matched": None,
        }

    agentbus_dir = workspace / ".agentbus"
    wake_path = agentbus_dir / "WAKE.codex_probe.json"
    cursor_path = agentbus_dir / "worker.cursor"
    assert_no_symlink_components(workspace, agentbus_dir)
    assert_no_symlink_components(workspace, wake_path)
    assert_no_symlink_components(workspace, cursor_path)
    if not wake_path.is_file():
        raise SimulationError("fixture wake file was not created")
    assert_regular_exclusive_file(wake_path)
    if os.stat(wake_path).st_mode & 0o077:
        os.chmod(wake_path, 0o600)

    wake = _parse_wake(wake_path)
    raw_event_id = wake.get("event_id") if wake else None
    wake_event_id = raw_event_id if isinstance(raw_event_id, int) and not isinstance(raw_event_id, bool) else None
    cursor = _read_cursor(cursor_path) if not fallback else 0
    reader = _read_with_existing_reader(wake_path)

    config_observation = ObservationConfig(
        recipient=str(manifest["recipient"]),
        sender_allowlist=tuple(str(sender) for sender in manifest["sender_allowlist"]),
        start_id=int(manifest["bounds"]["start_id"]),
        end_id=int(manifest["bounds"]["end_id"]),
        page_size=10,
    ).validated()
    observation = observe_snapshot(
        agentbus_dir / "events.db",
        config_observation,
        fixture_root=workspace,
    )
    comparison = compare_observation(observation, manifest)

    marker_in_logs = any(
        marker in str(worker_run.get("stdout", "")) + str(worker_run.get("stderr", ""))
        for marker in markers
    )

    ids_not_in_single_slot = [
        event_id for event_id in expected_ids if event_id != wake_event_id
    ]
    checks = [
        {"name": "snapshot_candidates_equal_manifest", "ok": bool(comparison["ok"])},
        {"name": "existing_worker_invoked", "ok": not fallback},
        {
            "name": "wake_file_is_single_slot",
            "ok": wake_event_id == expected_ids[-1],
        },
        {
            "name": "existing_reader_observed_same_single_id",
            "ok": reader.get("invoked") is True and reader.get("event_ids") == [wake_event_id],
        },
        {
            "name": "synthetic_payload_markers_absent_from_worker_logs",
            "ok": not marker_in_logs,
        },
        {
            "name": "fixture_workspace_is_isolated",
            "ok": wake_path.resolve().is_relative_to(workspace.resolve()),
        },
    ]
    if binary is not None:
        checks.extend(
            [
                {
                    "name": "existing_worker_matched_expected_count",
                    "ok": worker_record["matched"] == len(expected_ids),
                    "expected": len(expected_ids),
                    "observed": worker_record["matched"],
                },
                {
                    "name": "worker_cursor_advanced_past_candidates",
                    "ok": cursor >= expected_ids[-1],
                    "observed": cursor,
                },
            ]
        )
    verification_ok = all(check["ok"] for check in checks)

    return {
        "mode": "legacy_synthetic_burst_comparison",
        "fixture_root": str(workspace),
        "worker": worker_record,
        "reader": reader,
        "spawned_processes": spawned,
        "expected_candidate_ids": sorted(expected_ids),
        "snapshot_candidate_ids": sorted(observation.candidate_ids),
        "legacy_single_slot_ids": [wake_event_id] if wake_event_id is not None else [],
        "ids_not_in_single_slot": ids_not_in_single_slot,
        "cursor": cursor,
        "label": (
            "simulated_single_slot_fallback"
            if fallback
            else "existing_worker_and_reader"
        ),
        "comparison": comparison,
        "verification": {"ok": verification_ok, "checks": checks},
        "limitations": [
            ("synthetic burst only; a single-slot wake difference is an observation "
             "of this fixture, not a production incident rate"),
            "the worker binary is local and non-LLM; no model runner or network call is used",
            "wake files here are fixture-only and never a live workspace wake path",
        ],
    }


__all__ = [
    "resolve_worker_binary",
    "run_legacy_comparison",
    "worker_sha256",
]
