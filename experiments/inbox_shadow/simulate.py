"""Synthetic same-store and split-store crash simulations.

The parent starts a real child process, waits for a documented boundary, sends
SIGKILL, reopens the stores, resumes idempotently and compares the result with
the fixture's independently declared key manifest.

These are synthetic SQLite routing simulations. They are not production
transactions, and the internal outbox acknowledgement is not a task
acknowledgement.
"""

from __future__ import annotations

import os
import signal
import sqlite3
import stat
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .constants import (
    SHADOW_COLUMNS,
    SHADOW_REASON_SYNTHETIC_ELIGIBLE,
    SHADOW_STATUS_ROUTED,
)
from .errors import SimulationError
from .fixture import (
    SimulationFixture,
    assert_distinct_stores,
    assert_no_symlink_components,
    assert_private_dir,
    assert_regular_exclusive_file,
    assert_within,
    harden_file_permissions,
    read_manifest,
    scan_for_marker,
    shadow_rows_contain_marker,
    shadow_sidecars,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CHILD_TIMEOUT_SECONDS = 30.0
SIGKILL_WAIT_SECONDS = 10.0


def key(event_id: int, recipient: str) -> str:
    return f"{event_id}:{recipient}"


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _read_only(path: Path) -> sqlite3.Connection:
    from urllib.parse import quote

    conn = sqlite3.connect(f"file:{quote(str(path), safe='/:')}?mode=ro", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _assert_store_paths(fixture: SimulationFixture) -> None:
    assert_within(fixture.root, fixture.source_db)
    assert_within(fixture.root, fixture.shadow_db)
    assert_no_symlink_components(fixture.root, fixture.source_db)
    assert_no_symlink_components(fixture.root, fixture.shadow_db)
    assert_regular_exclusive_file(fixture.source_db)
    assert_regular_exclusive_file(fixture.shadow_db)
    identities = read_manifest(fixture.manifest_path).get("fixture_identity", {}).get("stores", {})
    for path in {fixture.source_db, fixture.shadow_db}:
        info = path.stat()
        if [info.st_dev, info.st_ino] != identities.get(path.name):
            raise SimulationError("simulation store identity changed")
    if fixture.mode == "split_store":
        assert_distinct_stores(fixture.source_db, fixture.shadow_db)


def ensure_shadow_row(
    shadow_db: Path,
    *,
    event_id: int,
    recipient: str,
    checkpoint: str,
) -> None:
    """Idempotently insert one identifier-only shadow row.

    Public at module level so tests can exercise an unwritable destination and
    symlink/hard-link rejection without inventing another code path.
    """
    try:
        info = os.lstat(shadow_db)
    except FileNotFoundError as exc:
        raise SimulationError("shadow store is unavailable") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise SimulationError("shadow store is not a regular file")
    try:
        conn = _connect(shadow_db)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT OR IGNORE INTO shadow_events(
                  event_id, recipient, status, reason, checkpoint, observed_at
                ) VALUES(?,?,?,?,?,?)
                """,
                (
                    event_id,
                    recipient,
                    SHADOW_STATUS_ROUTED,
                    SHADOW_REASON_SYNTHETIC_ELIGIBLE,
                    checkpoint,
                    _now(),
                ),
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise SimulationError("shadow store is not writable") from exc
    harden_file_permissions(shadow_db)


def _ack_outbox(source_db: Path, *, event_id: int, recipient: str) -> None:
    try:
        conn = _connect(source_db)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE outbox SET status = 'ACKNOWLEDGED', acknowledged_at = ? "
                "WHERE event_id = ? AND recipient = ? AND status = 'PENDING'",
                (_now(), event_id, recipient),
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise SimulationError("synthetic outbox is not writable") from exc


def _source_event_ids(source_db: Path) -> list[int]:
    conn = _read_only(source_db)
    try:
        return [int(row["event_id"]) for row in conn.execute("SELECT event_id FROM events ORDER BY event_id")]
    finally:
        conn.close()


def _source_events(source_db: Path) -> dict[int, dict[str, Any]]:
    conn = _read_only(source_db)
    try:
        rows = conn.execute(
            "SELECT event_id, topic, status FROM events ORDER BY event_id"
        ).fetchall()
        return {
            int(row["event_id"]): {
                "topic": str(row["topic"]),
                "status": str(row["status"]),
            }
            for row in rows
        }
    finally:
        conn.close()


def _shadow_keys(shadow_db: Path) -> list[str]:
    conn = _read_only(shadow_db)
    try:
        return [
            key(int(row["event_id"]), str(row["recipient"]))
            for row in conn.execute(
                "SELECT event_id, recipient FROM shadow_events ORDER BY event_id, recipient"
            )
        ]
    finally:
        conn.close()


def _outbox_rows(source_db: Path) -> dict[str, str]:
    conn = _read_only(source_db)
    try:
        return {
            key(int(row["event_id"]), str(row["recipient"])): str(row["status"])
            for row in conn.execute(
                "SELECT event_id, recipient, status FROM outbox ORDER BY event_id"
            )
        }
    finally:
        conn.close()


def _duplicate_shadow_keys(shadow_db: Path) -> list[str]:
    conn = _read_only(shadow_db)
    try:
        rows = conn.execute(
            "SELECT event_id, recipient, COUNT(*) AS n FROM shadow_events "
            "GROUP BY event_id, recipient HAVING n > 1"
        ).fetchall()
        return [key(int(row["event_id"]), str(row["recipient"])) for row in rows]
    finally:
        conn.close()


def _shadow_columns(shadow_db: Path) -> list[str]:
    conn = _read_only(shadow_db)
    try:
        return [str(row["name"]) for row in conn.execute("PRAGMA table_info(shadow_events)")]
    finally:
        conn.close()


def state_snapshot(fixture: SimulationFixture) -> dict[str, Any]:
    events = _source_events(fixture.source_db)
    snapshot: dict[str, Any] = {
        "event_ids": sorted(events),
        "event_values": events,
        "shadow_keys": sorted(_shadow_keys(fixture.shadow_db)),
        "duplicate_shadow_keys": sorted(_duplicate_shadow_keys(fixture.shadow_db)),
    }
    conn = _read_only(fixture.shadow_db)
    try:
        snapshot["shadow_values"] = [tuple(row) for row in conn.execute(
            "SELECT event_id, recipient, status, reason, checkpoint, observed_at "
            "FROM shadow_events ORDER BY event_id, recipient"
        )]
    finally:
        conn.close()
    if fixture.mode == "split_store":
        conn = _read_only(fixture.source_db)
        try:
            snapshot["outbox_values"] = [tuple(row) for row in conn.execute(
                "SELECT event_id, recipient, status, attempts, created_at, acknowledged_at "
                "FROM outbox ORDER BY event_id, recipient"
            )]
        finally:
            conn.close()
        snapshot["outbox_by_key"] = dict(sorted(_outbox_rows(fixture.source_db).items()))
    return snapshot


def resume(fixture: SimulationFixture) -> None:
    """Idempotently reopen and resume synthetic routing."""
    _assert_store_paths(fixture)
    if fixture.mode == "same_store":
        conn = _connect(fixture.source_db)
        try:
            rows = conn.execute(
                "SELECT event_id FROM events ORDER BY event_id"
            ).fetchall()
            for row in rows:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO shadow_events(
                      event_id, recipient, status, reason, checkpoint, observed_at
                    ) VALUES(?,?,?,?,?,?)
                    """,
                    (
                        int(row["event_id"]),
                        fixture.recipient,
                        SHADOW_STATUS_ROUTED,
                        SHADOW_REASON_SYNTHETIC_ELIGIBLE,
                        "resume_same_store",
                        _now(),
                    ),
                )
                conn.execute("COMMIT")
        except sqlite3.Error as exc:
            raise SimulationError("same-store resume failed") from exc
        finally:
            conn.close()
        harden_file_permissions(fixture.source_db)
        return

    # Split store: shadow first, then the internal outbox acknowledgement.
    pending = _outbox_rows(fixture.source_db)
    source_ids = set(_source_event_ids(fixture.source_db))
    if any(int(item.split(":", 1)[0]) not in source_ids for item in pending):
        raise SimulationError("committed outbox source event is missing")
    for item, status_value in pending.items():
        event_id = int(item.split(":", 1)[0])
        recipient = item.split(":", 1)[1]
        ensure_shadow_row(
            fixture.shadow_db,
            event_id=event_id,
            recipient=recipient,
            checkpoint="resume_split_store",
        )
        if status_value == "PENDING":
            _ack_outbox(fixture.source_db, event_id=event_id, recipient=recipient)
    harden_file_permissions(fixture.source_db)
    harden_file_permissions(fixture.shadow_db)


def _start_child(fixture: SimulationFixture, *, boundary: str, event_id: int, marker: str, ready: Path) -> subprocess.Popen[str]:
    args = [
        sys.executable,
        "-m",
        "experiments.inbox_shadow.sim_child",
        "--mode",
        fixture.mode,
        "--boundary",
        boundary,
        "--source-db",
        str(fixture.source_db),
        "--event-id",
        str(event_id),
        "--recipient",
        fixture.recipient,
        "--marker",
        marker,
        "--ready-file",
        str(ready),
    ]
    if fixture.mode == "split_store":
        args.extend(["--shadow-db", str(fixture.shadow_db)])
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    env.pop("AGENTBUS_WORKSPACE", None)
    return subprocess.Popen(
        args,
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _wait_for_ready(proc: subprocess.Popen[str], ready: Path) -> None:
    deadline = time.monotonic() + CHILD_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if ready.is_file():
            return
        code = proc.poll()
        if code is not None:
            proc.communicate(timeout=2)
            raise SimulationError(
                "crash-boundary child exited before its ready marker"
            )
        time.sleep(0.02)
    raise SimulationError("timed out waiting for crash-boundary child")


def _kill_child(proc: subprocess.Popen[str]) -> int:
    if proc.poll() is None:
        os.kill(proc.pid, signal.SIGKILL)
    try:
        proc.wait(timeout=SIGKILL_WAIT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        raise SimulationError("crash-boundary child did not exit after SIGKILL") from exc
    finally:
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()
    return int(proc.returncode)


def _contains_crash_state(
    fixture: SimulationFixture,
    *,
    before: dict[str, Any],
    event_id: int,
    boundary: str,
) -> dict[str, Any]:
    event_key = key(event_id, fixture.recipient)
    checks: list[dict[str, Any]] = []
    present = event_id in before["event_ids"]
    in_shadow = event_key in before["shadow_keys"]
    if boundary == "pre_commit":
        checks.append({"name": "rolled_back_source_row_absent_at_kill", "ok": not present})
        checks.append({"name": "rolled_back_shadow_row_absent_at_kill", "ok": not in_shadow})
    elif boundary in {"post_commit", "post_commit_reopen"}:
        checks.append({"name": "committed_source_row_present_at_kill", "ok": present})
        checks.append({"name": "committed_shadow_row_present_at_kill", "ok": in_shadow})
    elif boundary == "post_source_commit":
        outbox_status = before.get("outbox_by_key", {}).get(event_key)
        checks.append({"name": "source_commit_present_at_kill", "ok": present})
        checks.append({"name": "shadow_absent_at_kill", "ok": not in_shadow})
        checks.append({"name": "outbox_pending_at_kill", "ok": outbox_status == "PENDING"})
    elif boundary == "post_shadow_commit_pre_source_ack":
        outbox_status = before.get("outbox_by_key", {}).get(event_key)
        checks.append({"name": "committed_source_row_present_at_kill", "ok": present})
        checks.append({"name": "shadow_present_at_kill", "ok": in_shadow})
        checks.append({"name": "outbox_pending_before_resume", "ok": outbox_status == "PENDING"})
    elif boundary == "post_ack":
        outbox_status = before.get("outbox_by_key", {}).get(event_key)
        checks.append({"name": "committed_source_row_present_at_kill", "ok": present})
        checks.append({"name": "shadow_present_at_kill", "ok": in_shadow})
        checks.append(
            {
                "name": "internal_outbox_ack_present_at_kill",
                "ok": outbox_status == "ACKNOWLEDGED",
            }
        )
    return {"ok": all(check["ok"] for check in checks), "checks": checks}


def _expected_keys_so_far(fixture: SimulationFixture, boundary_names: list[str]) -> list[str]:
    expected = []
    for name in boundary_names:
        info = next(item for item in fixture.boundaries if item[0] == name)
        if fixture.mode == "same_store" and name == "pre_commit":
            continue
        expected.append(key(info[1], fixture.recipient))
    return sorted(expected)


def run_simulation(fixture: SimulationFixture) -> dict[str, Any]:
    if os.name != "posix":
        raise SimulationError("SIGKILL crash boundaries require POSIX")
    _assert_store_paths(fixture)
    for directory in (fixture.root,):
        assert_private_dir(directory)

    boundary_records: list[dict[str, Any]] = []
    processed: list[str] = []
    all_checks: list[dict[str, Any]] = []

    for index, (boundary, event_id) in enumerate(fixture.boundaries):
        marker = fixture.markers[index]
        ready = fixture.root / f"ready-{boundary}.json"
        if ready.exists() or ready.is_symlink():
            raise SimulationError("ready marker path already exists")
        proc = _start_child(
            fixture, boundary=boundary, event_id=event_id, marker=marker, ready=ready
        )
        try:
            _wait_for_ready(proc, ready)
            exit_code = _kill_child(proc)
        finally:
            try:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=5)
            finally:
                if proc.stdout is not None:
                    proc.stdout.close()
                if proc.stderr is not None:
                    proc.stderr.close()

        _assert_store_paths(fixture)
        harden_file_permissions(fixture.source_db)
        if fixture.mode == "split_store":
            harden_file_permissions(fixture.shadow_db)

        before = state_snapshot(fixture)
        crash_checks = _contains_crash_state(
            fixture, before=before, event_id=event_id, boundary=boundary
        )

        resume(fixture)
        after_first_resume = state_snapshot(fixture)
        resume(fixture)
        after_second_resume = state_snapshot(fixture)

        processed.append(boundary)
        expected_now = _expected_keys_so_far(fixture, processed)
        checks = list(crash_checks["checks"])
        checks.append(
            {
                "name": "process_ended_by_sigkill",
                "ok": exit_code == -int(signal.SIGKILL),
                "observed_returncode": exit_code,
            }
        )
        checks.append(
            {
                "name": "idempotent_second_resume",
                "ok": after_first_resume == after_second_resume,
            }
        )
        checks.append(
            {
                "name": "expected_keys_after_resume",
                "ok": sorted(after_second_resume["shadow_keys"]) == expected_now,
                "expected_count": len(expected_now),
                "observed_count": len(after_second_resume["shadow_keys"]),
            }
        )
        checks.append(
            {
                "name": "no_duplicate_shadow_rows",
                "ok": not after_second_resume["duplicate_shadow_keys"],
            }
        )
        if fixture.mode == "split_store":
            outbox = after_second_resume.get("outbox_by_key", {})
            checks.append(
                {
                    "name": "all_synthetic_outbox_keys_acknowledged",
                    "ok": bool(outbox) and all(value == "ACKNOWLEDGED" for value in outbox.values()),
                }
            )
        for check in checks:
            all_checks.append({"boundary": boundary, **check})
        boundary_records.append(
            {
                "name": boundary,
                "event_id": event_id,
                "child_exit": (
                    "signal:SIGKILL" if exit_code == -int(signal.SIGKILL) else f"returncode:{exit_code}"
                ),
                "state_at_kill": before,
                "state_after_resume": after_second_resume,
                "checks": checks,
                "ok": all(check["ok"] for check in checks),
            }
        )

    final_state = state_snapshot(fixture)
    observed_keys = sorted(final_state["shadow_keys"])
    expected_committed = sorted(fixture.expected_committed_keys)
    expected_rolled_back = sorted(fixture.expected_rolled_back_keys)
    final_checks = [
        {
            "name": "final_source_ids_equal_manifest",
            "ok": final_state["event_ids"] == sorted(
                item["event_id"] for item in read_manifest(fixture.manifest_path)["boundaries"]
                if item["expected"] == "committed"
            ),
        },
        {
            "name": "final_keys_equal_manifest",
            "ok": observed_keys == expected_committed,
            "expected_count": len(expected_committed),
            "observed_count": len(observed_keys),
        },
        {
            "name": "rolled_back_keys_absent",
            "ok": all(item not in observed_keys for item in expected_rolled_back),
        },
        {
            "name": "no_duplicate_keys",
            "ok": not final_state["duplicate_shadow_keys"],
        },
        {
            "name": "unique_key_count_matches",
            "ok": len(set(observed_keys)) == len(observed_keys) == len(expected_committed),
        },
    ]
    if fixture.mode == "split_store":
        outbox = final_state.get("outbox_by_key", {})
        missing = sorted(set(expected_committed) - set(outbox))
        pending = sorted(item for item, value in outbox.items() if value != "ACKNOWLEDGED")
        final_checks.append(
            {
                "name": "no_pending_or_missing_synthetic_outbox_key",
                "ok": not missing and not pending,
                "missing_count": len(missing),
                "pending_count": len(pending),
            }
        )
    all_checks.extend({"boundary": "final", **check} for check in final_checks)

    # Data minimization: the shadow store/table must not contain payload text.
    marker_leaks: list[str] = []
    if fixture.mode == "split_store":
        for marker in fixture.markers:
            if scan_for_marker(shadow_sidecars(fixture.shadow_db), marker):
                marker_leaks.append("shadow_store_bytes")
                break
    conn = _read_only(fixture.shadow_db)
    try:
        for marker in fixture.markers:
            if shadow_rows_contain_marker(conn, marker):
                marker_leaks.append("shadow_table_values")
                break
    finally:
        conn.close()
    columns = _shadow_columns(fixture.shadow_db)
    data_minimization_ok = not marker_leaks and columns == list(SHADOW_COLUMNS)
    data_checks = [
        {
            "name": "shadow_columns_identifier_only",
            "ok": columns == list(SHADOW_COLUMNS),
            "observed_columns": columns,
        },
        {
            "name": "synthetic_payload_markers_absent_from_shadow_artifacts",
            "ok": not marker_leaks,
        },
    ]

    # File/directory permissions after the child and resume.
    permission_paths = sorted(
        {
            fixture.source_db,
            fixture.shadow_db,
            *shadow_sidecars(fixture.source_db),
            *shadow_sidecars(fixture.shadow_db),
        },
        key=str,
    )
    permission_checks = []
    for path in permission_paths:
        try:
            mode = stat.S_IMODE(os.lstat(path).st_mode)
        except FileNotFoundError:
            if path.name.endswith(("-wal", "-shm")):
                continue
            permission_checks.append({"name": f"private_{path.name}", "ok": False})
            continue
        permission_checks.append(
            {"name": f"private_{path.name}", "ok": mode & 0o077 == 0, "mode": oct(mode)}
        )

    verification_ok = (
        all(check["ok"] for check in all_checks)
        and data_minimization_ok
        and all(check["ok"] for check in permission_checks)
    )
    return {
        "mode": fixture.mode,
        "fixture_root": str(fixture.root),
        "boundaries": boundary_records,
        "expected_committed_keys": expected_committed,
        "expected_rolled_back_keys": expected_rolled_back,
        "observed_keys": observed_keys,
        "unique_key_count": len(set(observed_keys)),
        "duplicate_keys": final_state["duplicate_shadow_keys"],
        "restart": {
            "result": "idempotent_reopen_and_resume",
            "semantics": (
                "Each boundary was a real child process; the parent sent SIGKILL "
                "and reopened the synthetic stores."
            ),
        },
        "outbox": {
            "scope": "internal_synthetic_routing_only",
            "applicable": fixture.mode == "split_store",
            "is_task_acknowledgement": False,
            "by_key": final_state.get("outbox_by_key", {}),
        },
        "data_minimization": {
            "ok": data_minimization_ok,
            "checks": data_checks,
            "note": (
                "The same-store simulation necessarily keeps synthetic source "
                "payloads in the shared source database; its shadow table itself "
                "is identifier-only."
            ),
        },
        "permissions": {"checks": permission_checks},
        "verification": {"ok": verification_ok, "checks": all_checks},
        "limitations": [
            "synthetic SQLite simulation; not a production transaction or performance measurement",
            "internal simulated outbox acknowledgement is not task acknowledgement",
            "same-store source and shadow share one database by design; split-store routes across databases",
        ],
    }


__all__ = [
    "ensure_shadow_row",
    "key",
    "resume",
    "run_simulation",
    "state_snapshot",
]
