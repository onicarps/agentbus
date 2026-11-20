"""Child process used to reach a real pre-commit or post-commit boundary.

The parent starts this module, waits for a ready marker, then sends SIGKILL.
The child never catches SIGKILL and never prints payloads. Waiting at a
pre-commit boundary intentionally holds a transaction; this is a crash test,
not the read-only observer (which never sleeps inside its transaction).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from .constants import (
    HANDOFF_TOPIC,
    SHADOW_REASON_SYNTHETIC_ELIGIBLE,
    SHADOW_STATUS_ROUTED,
    STATUS_PUBLISHED,
)
from .errors import FixtureSafetyError
from .fixture import (
    SyntheticEvent,
    assert_distinct_stores,
    assert_no_symlink_components,
    assert_private_dir,
    assert_regular_exclusive_file,
    insert_events,
    observer_payload,
    read_manifest,
)


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _connect(path: Path) -> sqlite3.Connection:
    # Missing fixture files are errors, never permission to create a database.
    conn = sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _validate_paths(
    *, mode: str, source_db: Path, shadow_db: Path | None, ready: Path,
    boundary: str, event_id: int, recipient: str,
) -> tuple[Path, Path | None, Path]:
    """Bind all child writes to the fixture identity captured by its factory."""
    source_db = Path(os.path.abspath(source_db))
    root = source_db.parent
    assert_private_dir(root)
    manifest_path = root / "manifest.json"
    assert_regular_exclusive_file(manifest_path)
    manifest = read_manifest(manifest_path)
    identity = manifest.get("fixture_identity")
    if not isinstance(identity, dict):
        raise FixtureSafetyError("missing simulation fixture identity")
    run_root = Path(identity["run_root"])
    assert_private_dir(run_root)
    assert_no_symlink_components(run_root, source_db)
    for directory in (root, *root.parents):
        assert_private_dir(directory)
        if directory == run_root:
            break
    owner = run_root / ".fixture-owner"
    assert_regular_exclusive_file(owner)
    if (read_manifest(owner) != {"token": identity["token"]}
            or [run_root.stat().st_dev, run_root.stat().st_ino] != identity["run_inode"]
            or [root.stat().st_dev, root.stat().st_ino] != identity["root_inode"]
            or manifest.get("schema_version") != "inbox-shadow-manifest/v1"
            or manifest.get("kind") != mode or manifest.get("recipient") != recipient
            or not any(b.get("name") == boundary and b.get("event_id") == event_id
                       for b in manifest.get("boundaries", []))):
        raise FixtureSafetyError("simulation fixture identity mismatch")
    expected_source = root / ("store.db" if mode == "same_store" else "source.db")
    if source_db != expected_source:
        raise FixtureSafetyError("unexpected simulation source path")
    stores = [source_db]
    if mode == "split_store":
        if shadow_db is None or Path(os.path.abspath(shadow_db)) != root / "shadow.db":
            raise FixtureSafetyError("unexpected simulation shadow path")
        shadow_db = root / "shadow.db"
        stores.append(shadow_db)
    for path in stores:
        assert_no_symlink_components(run_root, path)
        assert_regular_exclusive_file(path)
        if [path.stat().st_dev, path.stat().st_ino] != identity["stores"].get(path.name):
            raise FixtureSafetyError("simulation store identity changed")
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = Path(str(path) + suffix)
            if sidecar.exists() or sidecar.is_symlink():
                assert_regular_exclusive_file(sidecar)
    if shadow_db is not None:
        assert_distinct_stores(source_db, shadow_db)
    ready = Path(os.path.abspath(ready))
    if ready != root / f"ready-{boundary}.json":
        raise FixtureSafetyError("ready path is outside the expected fixture location")
    for path in (ready, ready.with_name(ready.name + ".tmp")):
        if path.exists() or path.is_symlink():
            raise FixtureSafetyError("ready marker already exists")
    return source_db, shadow_db, ready


def _marker_path(path: Path) -> None:
    payload = json.dumps({"ready": True, "pid": os.getpid()}, sort_keys=True)
    tmp = path.with_name(path.name + ".tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(payload + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _shadow_row(
    conn: sqlite3.Connection,
    *,
    event_id: int,
    recipient: str,
    checkpoint: str,
) -> None:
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


def _outbox_row(conn: sqlite3.Connection, *, event_id: int, recipient: str) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO outbox(
          event_id, recipient, status, attempts, created_at, acknowledged_at
        ) VALUES(?,?,?,?,?,NULL)
        """,
        (event_id, recipient, "PENDING", 1, _now()),
    )


def _insert_event(conn: sqlite3.Connection, *, event_id: int, recipient: str, marker: str) -> None:
    event = SyntheticEvent(
        event_id=event_id,
        topic=HANDOFF_TOPIC,
        status=STATUS_PUBLISHED,
        payload=observer_payload(
            sender="agy_probe",
            recipient=recipient,
            summary=f"synthetic simulation handoff {event_id}",
            marker=marker,
        ),
        marker=marker,
    )
    insert_events(conn, [event])


def run_same_store(*, source_db: Path, boundary: str, event_id: int, recipient: str, marker: str, ready: Path) -> None:
    source_db, _, ready = _validate_paths(
        mode="same_store", source_db=source_db, shadow_db=None, ready=ready,
        boundary=boundary, event_id=event_id, recipient=recipient,
    )
    conn = _connect(source_db)
    try:
        conn.execute("BEGIN IMMEDIATE")
        _insert_event(conn, event_id=event_id, recipient=recipient, marker=marker)
        _shadow_row(conn, event_id=event_id, recipient=recipient, checkpoint="same_transaction")
        if boundary in {"post_commit", "post_commit_reopen"}:
            conn.execute("COMMIT")
            _marker_path(ready)
        else:
            # pre_commit advertises readiness while the transaction is open.
            _marker_path(ready)
        # pre_commit keeps the transaction open until SIGKILL.
        while True:
            time.sleep(1)
    finally:
        conn.close()


def run_split_store(
    *,
    source_db: Path,
    shadow_db: Path,
    boundary: str,
    event_id: int,
    recipient: str,
    marker: str,
    ready: Path,
) -> None:
    source_db, shadow_db, ready = _validate_paths(
        mode="split_store", source_db=source_db, shadow_db=shadow_db, ready=ready,
        boundary=boundary, event_id=event_id, recipient=recipient,
    )
    source = _connect(source_db)
    shadow = _connect(shadow_db)
    try:
        source.execute("BEGIN IMMEDIATE")
        _insert_event(source, event_id=event_id, recipient=recipient, marker=marker)
        _outbox_row(source, event_id=event_id, recipient=recipient)
        source.execute("COMMIT")

        if boundary == "post_source_commit":
            _marker_path(ready)
            while True:
                time.sleep(1)

        shadow.execute("BEGIN IMMEDIATE")
        _shadow_row(shadow, event_id=event_id, recipient=recipient, checkpoint="source_commit")
        shadow.execute("COMMIT")

        if boundary == "post_shadow_commit_pre_source_ack":
            _marker_path(ready)
            while True:
                time.sleep(1)

        source.execute(
            "UPDATE outbox SET status = 'ACKNOWLEDGED', acknowledged_at = ? "
            "WHERE event_id = ? AND recipient = ? AND status = 'PENDING'",
            (_now(), event_id, recipient),
        )
        if boundary == "post_ack":
            _marker_path(ready)
            while True:
                time.sleep(1)
        raise SystemExit(f"unknown split boundary {boundary!r}")
    finally:
        source.close()
        shadow.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="fixture-only crash boundary child")
    parser.add_argument("--mode", required=True, choices=("same_store", "split_store"))
    parser.add_argument("--boundary", required=True)
    parser.add_argument("--source-db", required=True)
    parser.add_argument("--shadow-db", required=False, default="")
    parser.add_argument("--event-id", required=True, type=int)
    parser.add_argument("--recipient", required=True)
    parser.add_argument("--marker", required=True)
    parser.add_argument("--ready-file", required=True)
    args = parser.parse_args(argv)
    boundaries = {
        "same_store": {"pre_commit", "post_commit", "post_commit_reopen"},
        "split_store": {"post_source_commit", "post_shadow_commit_pre_source_ack", "post_ack"},
    }
    if args.boundary not in boundaries[args.mode]:
        parser.error(f"invalid boundary for {args.mode}: {args.boundary!r}")

    if os.name != "posix":
        print("sim_child_error: sigkill boundary requires POSIX", file=sys.stderr)
        return 2
    try:
        options = dict(
            source_db=Path(args.source_db), boundary=args.boundary,
            event_id=args.event_id, recipient=args.recipient,
            marker=args.marker, ready=Path(args.ready_file),
        )
        if args.mode == "same_store":
            run_same_store(**options)
        else:
            run_split_store(**options, shadow_db=Path(args.shadow_db))
    except (FixtureSafetyError, OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error):
        print("sim_child_error: invalid or unavailable simulation fixture", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
