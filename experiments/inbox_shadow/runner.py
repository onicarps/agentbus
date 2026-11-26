"""Top-level fixture orchestration and report composition."""

from __future__ import annotations

import json
import secrets
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import SCHEMA_VERSION
from .errors import PrototypeError
from .fixture import (
    cleanup_owned_root,
    create_observer_fixture,
    create_private_root,
    create_same_store_fixture,
    create_split_store_fixture,
    make_nested_private_dir,
    make_private_subdir,
    read_manifest,
)
from .legacy import run_legacy_comparison
from .observer import ObservationConfig, run_observer_experiment
from .simulate import run_simulation

MODES = ("all", "observe", "simulate", "legacy")


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _log(step: str) -> None:
    try:
        print(f"[inbox-shadow] {step}", file=sys.stderr, flush=True)
    except OSError:
        pass


def _error(code: str, scope: str) -> dict[str, str]:
    return {"code": code, "scope": scope}


def build_report(
    *,
    mode: str,
    config: ObservationConfig,
    root_base: Path | None = None,
    worker_binary: Path | None = None,
    log: bool = False,
) -> dict[str, Any]:
    """Create fixtures, run the selected experiments, and compose one report."""
    if mode not in MODES:
        from .errors import ConfigError

        raise ConfigError("unknown mode")
    config = config.validated()
    root = create_private_root(base=root_base)
    run_token = secrets.token_hex(8)
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "prototype": "fixture-only research prototype; not a production inbox",
        "generated_at": _now(),
        "mode": mode,
        "fixture": {
            "root": str(root),
            "private_directory_mode": "0700",
            "scope": "created by this command; no operator-supplied source or destination database",
        },
        "config": config.as_dict(),
        "semantics": {
            "candidate_filter": (
                "documented approximation; candidate selection is not authorization, "
                "routing, delivery, or execution"
            ),
            "snapshot": (
                "one pinned SQLite read transaction; complete only for retained rows "
                "in that exact snapshot under the declared bounds and filter"
            ),
            "simulation_outbox_ack": (
                "internal synthetic routing only; never a task acknowledgement"
            ),
            "later_approval": (
                "a pending row approved after its id was scanned is outside the first snapshot"
            ),
        },
        "observation": None,
        "simulations": {},
        "legacy_comparison": None,
        "verification": {"ok": True, "checks": []},
        "status": "complete",
        "errors": [],
    }

    if mode in {"all", "observe"}:
        if log:
            _log("observing synthetic snapshot fixture")
        try:
            observe_dir = make_private_subdir(root, "observe")
            fixture = create_observer_fixture(observe_dir, run_token=run_token)
            manifest = read_manifest(fixture.manifest_path)
            experiment = run_observer_experiment(
                source_db=fixture.source_db,
                manifest=manifest,
                fixture_root=fixture.root,
                requested_config=config,
            )
            report["observation"] = experiment
            report["verification"]["checks"].append(
                {"scope": "observation", **experiment["verification"]}
            )
        except PrototypeError as exc:
            report["errors"].append(_error(exc.code, "observation"))
        except (OSError, sqlite3.Error):
            report["errors"].append(_error("runtime_error", "observation"))
        except Exception:  # noqa: BLE001 - retain fixture path without exposing payload
            report["errors"].append(_error("internal_error", "observation"))

    if mode in {"all", "simulate"}:
        try:
            simulations_root = make_nested_private_dir(root, "simulations")
        except PrototypeError as exc:
            report["errors"].append(_error(exc.code, "simulations"))
            simulations_root = None
        except OSError:
            report["errors"].append(_error("runtime_error", "simulations"))
            simulations_root = None
        except Exception:  # noqa: BLE001 - retain the fixture for investigation
            report["errors"].append(_error("internal_error", "simulations"))
            simulations_root = None
        for sim_mode, factory in (
            ("same_store", create_same_store_fixture),
            ("split_store", create_split_store_fixture),
        ):
            if simulations_root is None:
                break
            if log:
                _log(f"running synthetic {sim_mode} crash simulation")
            try:
                sim_dir = make_private_subdir(simulations_root, sim_mode)
                fixture = factory(sim_dir, run_token=run_token)
                result = run_simulation(fixture)
                report["simulations"][sim_mode] = result
                report["verification"]["checks"].append(
                    {"scope": f"simulation:{sim_mode}", **result["verification"]}
                )
            except PrototypeError as exc:
                report["errors"].append(_error(exc.code, f"simulation:{sim_mode}"))
            except (OSError, sqlite3.Error):
                report["errors"].append(_error("runtime_error", f"simulation:{sim_mode}"))
            except Exception:  # noqa: BLE001 - retain fixture path without exposing payload
                report["errors"].append(_error("internal_error", f"simulation:{sim_mode}"))

    if mode in {"all", "legacy"}:
        if log:
            _log("running synthetic legacy single-slot comparison")
        try:
            legacy_dir = make_private_subdir(root, "legacy")
            result = run_legacy_comparison(
                legacy_dir, run_token=run_token, worker_binary=worker_binary
            )
            report["legacy_comparison"] = result
            report["verification"]["checks"].append(
                {"scope": "legacy", **result["verification"]}
            )
        except PrototypeError as exc:
            report["errors"].append(_error(exc.code, "legacy"))
        except (OSError, sqlite3.Error):
            report["errors"].append(_error("runtime_error", "legacy"))
        except Exception:  # noqa: BLE001 - retain fixture path without exposing payload
            report["errors"].append(_error("internal_error", "legacy"))

    scopes_ok = all(check.get("ok") is True for check in report["verification"]["checks"])
    requested_scopes = []
    if mode in {"all", "observe"}:
        requested_scopes.append("observation")
    if mode in {"all", "simulate"}:
        requested_scopes.extend(["simulation:same_store", "simulation:split_store"])
    if mode in {"all", "legacy"}:
        requested_scopes.append("legacy")
    observed_scopes = {check.get("scope") for check in report["verification"]["checks"]}
    all_scopes_present = all(scope in observed_scopes for scope in requested_scopes)
    report["verification"]["ok"] = bool(scopes_ok and all_scopes_present and not report["errors"])
    report["status"] = "complete" if report["verification"]["ok"] else "incomplete"
    report["fixture"]["retained"] = True
    return report


def cleanup_fixture(root: Path) -> None:
    """Remove only a private run root created by this prototype."""
    root = Path(root)
    if root.is_symlink():
        raise PrototypeError("refusing to clean a symlinked fixture root")
    resolved = root.resolve()
    if not resolved.name.startswith("agentbus-inbox-shadow-"):
        raise PrototypeError("refusing to clean a non-prototype directory")
    cleanup_owned_root(resolved)


def emit(report: dict[str, Any]) -> None:
    json.dump(report, sys.stdout, indent=2, sort_keys=False)
    sys.stdout.write("\n")
    sys.stdout.flush()


__all__ = [
    "MODES",
    "build_report",
    "cleanup_fixture",
    "emit",
]
