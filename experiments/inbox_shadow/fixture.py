"""Private synthetic fixture creation and path-safety helpers.

Everything in this module operates on a fresh directory tree created by the
prototype. There is no API that accepts a source or destination database path
from the operator; the lower-level helpers are used only by tests and by the
prototype itself.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import sqlite3
import stat
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .constants import (
    HANDOFF_TOPIC,
    SHADOW_COLUMNS,
    STATUS_PENDING,
    STATUS_PUBLISHED,
    STATUS_REJECTED,
    STATUS_TIMEOUT_FAILED,
    payload_marker,
)
from .errors import FixtureSafetyError

_DRVFS_RE = re.compile(r"^/mnt/[A-Za-z](/|$)")
_CYGWIN_RE = re.compile(r"^/cygdrive/")
_WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:[/\\]")
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_OWNED_ROOTS: dict[Path, tuple[int, int, str]] = {}
_OWNER_FILE = ".fixture-owner"

SOURCE_SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
  event_id INTEGER PRIMARY KEY AUTOINCREMENT,
  topic TEXT NOT NULL,
  producer_id TEXT NOT NULL,
  timestamp TEXT NOT NULL,
  schema_version TEXT NOT NULL,
  payload TEXT NOT NULL,
  causation_id INTEGER,
  idempotency_key TEXT UNIQUE,
  scoped_idempotency_key TEXT,
  status TEXT NOT NULL DEFAULT 'PUBLISHED',
  pending_until TEXT,
  rejection_reason TEXT,
  projected_to_log INTEGER NOT NULL DEFAULT 0,
  sla_timeout_minutes INTEGER,
  sla_deadline TEXT,
  sla_cleared INTEGER NOT NULL DEFAULT 0,
  trace_id TEXT,
  span_id TEXT,
  parent_span_id TEXT,
  identity_envelope TEXT,
  verification_status TEXT NOT NULL DEFAULT 'legacy_unverified',
  verification_reason TEXT,
  prev_hash TEXT,
  hash TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_topic_id ON events(topic, event_id);
"""

SHADOW_SCHEMA = """
CREATE TABLE IF NOT EXISTS shadow_events (
  event_id INTEGER NOT NULL,
  recipient TEXT NOT NULL,
  status TEXT NOT NULL,
  reason TEXT NOT NULL,
  checkpoint TEXT NOT NULL,
  observed_at TEXT NOT NULL,
  PRIMARY KEY (event_id, recipient)
);
"""

OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox (
  event_id INTEGER NOT NULL,
  recipient TEXT NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  acknowledged_at TEXT,
  PRIMARY KEY (event_id, recipient)
);
"""


@dataclass(frozen=True)
class SyntheticEvent:
    event_id: int
    topic: str
    status: str
    payload: str
    producer_id: str = "agy_probe"
    timestamp: str = "2026-11-04T03:00:00Z"
    marker: str = ""


@dataclass(frozen=True)
class ObserverFixture:
    root: Path
    source_db: Path
    manifest_path: Path
    recipient: str
    sender_allowlist: tuple[str, ...]
    start_id: int
    end_id: int
    transition_event_id: int
    markers: tuple[str, ...]


@dataclass(frozen=True)
class SimulationFixture:
    mode: str
    root: Path
    source_db: Path
    shadow_db: Path
    outbox_in_source: bool
    manifest_path: Path
    recipient: str
    boundaries: tuple[tuple[str, int], ...]
    expected_committed_keys: tuple[str, ...]
    expected_rolled_back_keys: tuple[str, ...]
    markers: tuple[str, ...]


def _assert_native_path(path: Path) -> None:
    raw = str(path)
    if (
        _DRVFS_RE.match(raw)
        or _CYGWIN_RE.match(raw)
        or _WIN_DRIVE_RE.match(raw)
    ):
        raise FixtureSafetyError(
            "fixture path is on an unsupported WSL/Windows bridge mount",
            detail="use a native Linux filesystem under /tmp or /home",
        )


def create_private_root(*, base: Path | None = None, prefix: str = "agentbus-inbox-shadow-") -> Path:
    """Create an exclusive 0700 run directory.

    ``base`` exists only for tests; the command-line interface never accepts a
    path. ``tempfile.mkdtemp`` creates with 0700 atomically.
    """
    if base is not None:
        base = Path(base)
        if not base.is_dir() or base.is_symlink():
            raise FixtureSafetyError("fixture base is not a real directory")
        _assert_native_path(base.resolve())
        root = Path(tempfile.mkdtemp(prefix=prefix, dir=str(base)))
    else:
        base = Path(tempfile.gettempdir()).resolve(strict=True)
        _assert_native_path(base)
        root = Path(tempfile.mkdtemp(prefix=prefix, dir=str(base)))
    try:
        root = root.resolve()
        _assert_native_path(root)
        os.chmod(root, 0o700)
        assert_private_dir(root)
        token = secrets.token_hex(32)
        write_manifest(root / _OWNER_FILE, {"token": token})
        info = root.stat()
        _OWNED_ROOTS[root] = (info.st_dev, info.st_ino, token)
        return root
    except BaseException:
        shutil.rmtree(root, ignore_errors=True)
        raise


def cleanup_owned_root(root: Path) -> None:
    """Delete only the same run root this process created, not a lookalike."""
    root = Path(root)
    if root.is_symlink():
        raise FixtureSafetyError("refusing to clean a symlinked fixture root")
    root = root.resolve()
    identity = _OWNED_ROOTS.get(root)
    if identity is None:
        raise FixtureSafetyError("fixture root is not owned by this run")
    assert_private_dir(root)
    info = root.stat()
    if (info.st_dev, info.st_ino) != identity[:2]:
        raise FixtureSafetyError("fixture root identity changed")
    if read_manifest(root / _OWNER_FILE) != {"token": identity[2]}:
        raise FixtureSafetyError("fixture root identity changed")
    if os.name == "posix" and shutil.rmtree.avoids_symlink_attacks:
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino) != identity[:2]:
                raise FixtureSafetyError("fixture root identity changed")
            # Anchor recursion to the verified directory even if its name moves.
            for name in os.listdir(fd):
                child = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(child.st_mode):
                    shutil.rmtree(name, dir_fd=fd)
                else:
                    os.unlink(name, dir_fd=fd)
        finally:
            os.close(fd)
        current = root.lstat()
        if (current.st_dev, current.st_ino) != identity[:2]:
            raise FixtureSafetyError("fixture root identity changed")
        root.rmdir()
    else:
        shutil.rmtree(root)
    del _OWNED_ROOTS[root]


def make_private_subdir(root: Path, name: str) -> Path:
    if not _SAFE_SEGMENT_RE.match(name) or name in {".", ".."}:
        raise FixtureSafetyError("invalid fixture subdirectory name")
    root = root.resolve()
    path = root / name
    if path.exists() or path.is_symlink():
        raise FixtureSafetyError("fixture subdirectory already exists")
    path.mkdir(mode=0o700)
    os.chmod(path, 0o700)
    assert_private_dir(path)
    assert_within(root, path)
    return path.resolve()


def make_nested_private_dir(root: Path, *names: str) -> Path:
    current = root
    for name in names:
        current = make_private_subdir(current, name)
    return current


def assert_private_dir(path: Path) -> None:
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise FixtureSafetyError("fixture directory is not a real directory")
    if stat.S_IMODE(info.st_mode) & 0o077:
        raise FixtureSafetyError(
            "fixture directory is not private",
            detail=f"mode={oct(stat.S_IMODE(info.st_mode))}",
        )
    if hasattr(os, "geteuid") and info.st_uid != os.geteuid():
        raise FixtureSafetyError("fixture directory has a different owner")


def assert_regular_exclusive_file(path: Path) -> None:
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise FixtureSafetyError("fixture store is not a real regular file")
    if info.st_nlink != 1:
        raise FixtureSafetyError("fixture store has an unexpected hard link")


def assert_within(root: Path, path: Path) -> None:
    resolved_root = root.resolve()
    resolved = path.resolve()
    try:
        resolved.relative_to(resolved_root)
    except ValueError as exc:
        raise FixtureSafetyError("path escapes the private fixture root") from exc


def assert_no_symlink_components(root: Path, path: Path) -> None:
    """Reject symlinks anywhere between ``root`` and ``path``."""
    root = root.resolve()
    raw = Path(os.path.abspath(os.fspath(path)))
    assert_within(root, raw)
    current = root
    for part in raw.relative_to(root).parts:
        current = current / part
        if current.is_symlink():
            raise FixtureSafetyError("fixture path traverses a symlink")


def assert_distinct_stores(first: Path, second: Path) -> None:
    """Reject aliasing and hard links between two fixture stores."""
    first = first.resolve()
    second = second.resolve()
    if first == second:
        raise FixtureSafetyError("source and destination stores alias")
    for path in (first, second):
        if path.exists():
            assert_regular_exclusive_file(path)
    if first.exists() and second.exists():
        a = os.stat(first)
        b = os.stat(second)
        if (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino):
            raise FixtureSafetyError("source and destination stores are hard-linked")


def harden_file_permissions(path: Path) -> None:
    """Keep the DB and its SQLite sidecars private."""
    candidates = [path, Path(f"{path}-wal"), Path(f"{path}-shm")]
    for candidate in candidates:
        try:
            info = os.lstat(candidate)
        except FileNotFoundError:
            continue
        if stat.S_ISREG(info.st_mode) and not stat.S_ISLNK(info.st_mode):
            os.chmod(candidate, 0o600)


def create_exclusive_db(path: Path, schema: str) -> sqlite3.Connection:
    """Create a new SQLite DB with an owned 0600 inode and WAL mode."""
    raw = Path(os.path.abspath(os.fspath(path)))
    if raw.is_symlink():
        raise FixtureSafetyError("refusing to open a symlinked fixture store")
    path = raw.resolve()
    if path.exists() or path.is_symlink():
        raise FixtureSafetyError("refusing to reuse an existing fixture store")
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    os.close(fd)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            raise FixtureSafetyError(f"fixture requires WAL journal mode, got {mode!r}")
        conn.execute("PRAGMA synchronous = FULL")
        conn.executescript(schema)
        conn.commit()
        harden_file_permissions(path)
    except BaseException:
        conn.close()
        raise
    return conn


def close_and_harden(conn: sqlite3.Connection, path: Path) -> None:
    try:
        conn.commit()
    finally:
        conn.close()
    harden_file_permissions(path)


def _seed_and_close(conn: sqlite3.Connection, path: Path, events: Iterable[SyntheticEvent]) -> None:
    try:
        insert_events(conn, events)
    except BaseException:
        conn.close()  # Roll back partial seed data, never commit it on failure.
        raise
    close_and_harden(conn, path)


def insert_events(conn: sqlite3.Connection, events: Iterable[SyntheticEvent]) -> None:
    rows = sorted(events, key=lambda event: event.event_id)
    for event in rows:
        conn.execute(
            """
            INSERT INTO events(
              event_id, topic, producer_id, timestamp, schema_version, payload,
              status, verification_status
            ) VALUES(?,?,?,?,?,?,?,?)
            """,
            (
                event.event_id,
                event.topic,
                event.producer_id,
                event.timestamp,
                "1.0",
                event.payload,
                event.status,
                "legacy_unverified",
            ),
        )


def write_manifest(path: Path, manifest: dict[str, Any]) -> None:
    if path.exists() or path.is_symlink():
        raise FixtureSafetyError("refusing to overwrite a fixture manifest")
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.chmod(path, 0o600)


def scan_for_marker(paths: Iterable[Path], marker: str) -> bool:
    needle = marker.encode("utf-8")
    for path in paths:
        try:
            info = os.lstat(path)
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            continue
        with path.open("rb") as handle:
            tail = b""
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                window = tail + chunk
                if needle in window:
                    return True
                tail = window[-(len(needle) - 1):] if len(needle) > 1 else b""
    return False


def shadow_sidecars(db_path: Path) -> tuple[Path, ...]:
    return (db_path, Path(f"{db_path}-wal"), Path(f"{db_path}-shm"))


def shadow_rows_contain_marker(conn: sqlite3.Connection, marker: str) -> bool:
    columns = ", ".join(SHADOW_COLUMNS)
    for row in conn.execute(f"SELECT {columns} FROM shadow_events"):
        for value in row:
            if marker in str(value):
                return True
    return False


def observer_payload(
    *,
    sender: str,
    recipient: str,
    summary: str,
    marker: str,
    extra: dict[str, Any] | None = None,
) -> str:
    payload: dict[str, Any] = {
        "from": sender,
        "to": recipient,
        "summary": summary,
        "initiative": "agentbus",
        "detail": marker,
    }
    if extra:
        payload.update(extra)
    return json.dumps(payload, sort_keys=True)


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def create_observer_fixture(root: Path, *, run_token: str) -> ObserverFixture:
    """Create the snapshot observer fixture and its independent oracle."""
    recipient = "codex_probe"
    allowlist = ("agy_probe", "factory_probe")
    start_id, end_id = 100, 200

    markers = tuple(payload_marker(run_token, ordinal) for ordinal in range(1, 20))

    def eligible(event_id: int, ordinal: int, *, sender: str = "agy_probe") -> SyntheticEvent:
        return SyntheticEvent(
            event_id=event_id,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender=sender,
                recipient=recipient,
                summary=f"synthetic eligible handoff {event_id}",
                marker=markers[ordinal],
            ),
            marker=markers[ordinal],
        )

    events: list[SyntheticEvent] = [
        # Outside the requested bounds; must not be scanned or counted.
        eligible(90, 0),
        # Three expected candidates, separated by a synthetic retention gap.
        eligible(101, 1),
        eligible(102, 2, sender="factory_probe"),
        # Transition probe: otherwise eligible but pending at the snapshot.
        SyntheticEvent(
            event_id=103,
            topic=HANDOFF_TOPIC,
            status=STATUS_PENDING,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic pending handoff 103",
                marker=markers[3],
            ),
            marker=markers[3],
        ),
        SyntheticEvent(
            event_id=104,
            topic=HANDOFF_TOPIC,
            status=STATUS_REJECTED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic rejected handoff 104",
                marker=markers[4],
            ),
            marker=markers[4],
        ),
        SyntheticEvent(
            event_id=105,
            topic=HANDOFF_TOPIC,
            status=STATUS_TIMEOUT_FAILED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic timed out handoff 105",
                marker=markers[5],
            ),
            marker=markers[5],
        ),
        SyntheticEvent(
            event_id=106,
            topic="okf/note",
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic other topic 106",
                marker=markers[6],
            ),
            marker=markers[6],
        ),
        SyntheticEvent(
            event_id=107,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient="all",
                summary="synthetic broadcast handoff 107",
                marker=markers[7],
            ),
            marker=markers[7],
        ),
        SyntheticEvent(
            event_id=108,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient="codex_probe,other_probe",
                summary="synthetic list handoff 108",
                marker=markers[8],
            ),
            marker=markers[8],
        ),
        SyntheticEvent(
            event_id=109,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient="other_probe",
                summary="synthetic other recipient handoff 109",
                marker=markers[9],
            ),
            marker=markers[9],
        ),
        SyntheticEvent(
            event_id=110,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="unknown_probe",
                recipient=recipient,
                summary="synthetic unknown sender handoff 110",
                marker=markers[10],
            ),
            marker=markers[10],
        ),
        SyntheticEvent(
            event_id=111,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="RUNNER_ACK: synthetic ops noise 111",
                marker=markers[11],
            ),
            marker=markers[11],
        ),
        SyntheticEvent(
            event_id=112,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload="{not valid json " + markers[12] + "}",
            marker=markers[12],
        ),
        SyntheticEvent(
            event_id=113,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=json.dumps(
                {"from": "agy_probe", "to": recipient, "detail": markers[13]},
                sort_keys=True,
            ),
            marker=markers[13],
        ),
        SyntheticEvent(
            event_id=114,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="RESUME: synthetic wait 114",
                marker=markers[14],
                extra={"resume": {"wait_id": "fixture-wait", "status": "green"}},
            ),
            marker=markers[14],
        ),
        eligible(118, 15),
        SyntheticEvent(
            event_id=120,
            topic=HANDOFF_TOPIC,
            status="ARCHIVED",
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic archived handoff 120",
                marker=markers[16],
            ),
            marker=markers[16],
        ),
        # Outside the requested bounds.
        eligible(500, 17),
    ]

    fixture_dir = root
    source_db = fixture_dir / "source.db"
    conn = create_exclusive_db(source_db, SOURCE_SCHEMA)
    _seed_and_close(conn, source_db, events)
    assert_regular_exclusive_file(source_db)

    manifest_path = fixture_dir / "manifest.json"
    reason_counts = {reason: 1 for reason in (
        "broadcast_destination",
        "list_destination",
        "malformed_payload",
        "missing_required_fields",
        "ops_noise",
        "other_recipient",
        "other_status_at_snapshot",
        "pending_approval_at_snapshot",
        "rejected_at_snapshot",
        "sender_not_allowlisted",
        "synthetic_resume",
        "timeout_failed_at_snapshot",
        "topic_not_handoff",
    )}
    manifest = {
        "schema_version": "inbox-shadow-manifest/v1",
        "kind": "observer",
        "recipient": recipient,
        "sender_allowlist": list(allowlist),
        "bounds": {"start_id": start_id, "end_id": end_id},
        "expected_candidate_ids": [101, 102, 118],
        "expected_excluded_reason_counts": reason_counts,
        "expected_rows_scanned": 16,
        "transition_probe_event_id": 103,
        "expected_transition_first_snapshot": "pending_approval_at_snapshot",
        "expected_transition_later_snapshot": True,
        "expected_out_of_bounds_ids": [90, 500],
        "expected_noncontiguous_ids": [101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 118, 120],
    }
    write_manifest(manifest_path, manifest)
    return ObserverFixture(
        root=fixture_dir,
        source_db=source_db,
        manifest_path=manifest_path,
        recipient=recipient,
        sender_allowlist=allowlist,
        start_id=start_id,
        end_id=end_id,
        transition_event_id=103,
        markers=markers,
    )


def _sim_event(event_id: int, marker: str, *, recipient: str) -> SyntheticEvent:
    return SyntheticEvent(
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


def create_same_store_fixture(root: Path, *, run_token: str) -> SimulationFixture:
    recipient = "codex_probe"
    markers = tuple(payload_marker(run_token, ordinal) for ordinal in range(30, 36))
    source_db = root / "store.db"
    conn = create_exclusive_db(source_db, SOURCE_SCHEMA + SHADOW_SCHEMA)
    close_and_harden(conn, source_db)
    manifest_path = root / "manifest.json"
    boundaries = (
        ("pre_commit", 201),
        ("post_commit", 202),
        ("post_commit_reopen", 203),
    )
    manifest = {
        "schema_version": "inbox-shadow-manifest/v1",
        "kind": "same_store",
        "fixture_identity": _simulation_identity(root, (source_db,)),
        "recipient": recipient,
        "boundaries": [
            {"name": name, "event_id": event_id, "expected": "rolled_back" if name == "pre_commit" else "committed"}
            for name, event_id in boundaries
        ],
        "expected_committed_keys": [
            f"202:{recipient}",
            f"203:{recipient}",
        ],
        "expected_rolled_back_keys": [f"201:{recipient}"],
    }
    write_manifest(manifest_path, manifest)
    return SimulationFixture(
        mode="same_store",
        root=root,
        source_db=source_db,
        shadow_db=source_db,
        outbox_in_source=False,
        manifest_path=manifest_path,
        recipient=recipient,
        boundaries=boundaries,
        expected_committed_keys=tuple(manifest["expected_committed_keys"]),
        expected_rolled_back_keys=tuple(manifest["expected_rolled_back_keys"]),
        markers=markers,
    )


def create_split_store_fixture(root: Path, *, run_token: str) -> SimulationFixture:
    recipient = "codex_probe"
    markers = tuple(payload_marker(run_token, ordinal) for ordinal in range(40, 46))
    source_db = root / "source.db"
    shadow_db = root / "shadow.db"
    source_conn = create_exclusive_db(source_db, SOURCE_SCHEMA + OUTBOX_SCHEMA)
    close_and_harden(source_conn, source_db)
    shadow_conn = create_exclusive_db(shadow_db, SHADOW_SCHEMA)
    close_and_harden(shadow_conn, shadow_db)
    assert_distinct_stores(source_db, shadow_db)

    manifest_path = root / "manifest.json"
    boundaries = (
        ("post_source_commit", 301),
        ("post_shadow_commit_pre_source_ack", 302),
        ("post_ack", 303),
    )
    manifest = {
        "schema_version": "inbox-shadow-manifest/v1",
        "kind": "split_store",
        "fixture_identity": _simulation_identity(root, (source_db, shadow_db)),
        "recipient": recipient,
        "boundaries": [
            {"name": name, "event_id": event_id, "expected": "committed"}
            for name, event_id in boundaries
        ],
        "expected_committed_keys": [f"{event_id}:{recipient}" for _, event_id in boundaries],
        "expected_rolled_back_keys": [],
    }
    write_manifest(manifest_path, manifest)
    return SimulationFixture(
        mode="split_store",
        root=root,
        source_db=source_db,
        shadow_db=shadow_db,
        outbox_in_source=True,
        manifest_path=manifest_path,
        recipient=recipient,
        boundaries=boundaries,
        expected_committed_keys=tuple(manifest["expected_committed_keys"]),
        expected_rolled_back_keys=(),
        markers=markers,
    )


def create_legacy_fixture(root: Path, *, run_token: str) -> tuple[Path, Path, tuple[int, ...], tuple[str, ...]]:
    """Create a synthetic workspace for the existing Go worker.

    Returns ``(workspace, manifest_path, expected_candidate_ids, markers)``.
    The workspace is a fixture-only directory; it is never the live bus.
    """
    recipient = "codex_probe"
    markers = tuple(payload_marker(run_token, ordinal) for ordinal in range(50, 56))
    workspace = root
    agentbus_dir = make_private_subdir(workspace, ".agentbus")
    source_db = agentbus_dir / "events.db"
    now = _now()
    events = [
        SyntheticEvent(
            event_id=301,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic burst handoff 301",
                marker=markers[0],
            ),
            timestamp=now,
            marker=markers[0],
        ),
        SyntheticEvent(
            event_id=302,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="factory_probe",
                recipient=recipient,
                summary="synthetic burst handoff 302",
                marker=markers[1],
            ),
            timestamp=now,
            marker=markers[1],
        ),
        SyntheticEvent(
            event_id=303,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient=recipient,
                summary="synthetic burst handoff 303",
                marker=markers[2],
            ),
            timestamp=now,
            marker=markers[2],
        ),
        SyntheticEvent(
            event_id=304,
            topic=HANDOFF_TOPIC,
            status=STATUS_PUBLISHED,
            payload=observer_payload(
                sender="agy_probe",
                recipient="other_probe",
                summary="synthetic burst handoff 304",
                marker=markers[3],
            ),
            timestamp=now,
            marker=markers[3],
        ),
    ]
    conn = create_exclusive_db(source_db, SOURCE_SCHEMA)
    _seed_and_close(conn, source_db, events)

    manifest_path = root / "manifest.json"
    write_manifest(
        manifest_path,
        {
            "schema_version": "inbox-shadow-manifest/v1",
            "kind": "legacy_burst",
            "recipient": recipient,
            "sender_allowlist": ["agy_probe", "factory_probe"],
            "bounds": {"start_id": 300, "end_id": 400},
            "expected_candidate_ids": [301, 302, 303],
            "expected_rows_scanned": 4,
            "expected_excluded_reason_counts": {"other_recipient": 1},
        },
    )
    return workspace, manifest_path, (301, 302, 303), markers


def read_manifest(path: Path) -> dict[str, Any]:
    # The crash child receives paths from argv. A metadata FIFO must not hang
    # before validation, and symlinks must not turn diagnostics into file reads.
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOFOLLOW", 0))
    with os.fdopen(fd, "r", encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.is_symlink():
            raise FixtureSafetyError("fixture metadata is not an exclusive regular file")
        raw = stream.read(131073)
    if len(raw) > 131072:
        raise FixtureSafetyError("fixture metadata exceeds its size limit")
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise FixtureSafetyError("fixture manifest is not valid JSON") from exc
    if not isinstance(data, dict):
        raise FixtureSafetyError("fixture manifest is not a JSON object")
    return data


def _simulation_identity(root: Path, stores: tuple[Path, ...]) -> dict:
    """Capture fixture inodes for the independently launched crash child.

    This prevents accidental writes to compatible non-fixture databases, not
    malicious edits by the owner who can also rewrite the manifest.
    """
    run_root = next((p for p in (root, *root.parents) if p in _OWNED_ROOTS), None)
    if run_root is None:
        raise FixtureSafetyError("simulation requires a run-owned root")
    dev, ino, token = _OWNED_ROOTS[run_root]
    return {
        "run_root": str(run_root), "run_inode": [dev, ino], "token": token,
        "root_inode": [root.stat().st_dev, root.stat().st_ino],
        "stores": {p.name: [p.stat().st_dev, p.stat().st_ino] for p in stores},
    }


__all__ = [
    "ObserverFixture",
    "SimulationFixture",
    "SyntheticEvent",
    "assert_distinct_stores",
    "assert_no_symlink_components",
    "assert_private_dir",
    "assert_regular_exclusive_file",
    "assert_within",
    "close_and_harden",
    "create_exclusive_db",
    "create_legacy_fixture",
    "create_observer_fixture",
    "create_private_root",
    "create_same_store_fixture",
    "create_split_store_fixture",
    "harden_file_permissions",
    "insert_events",
    "make_nested_private_dir",
    "make_private_subdir",
    "observer_payload",
    "read_manifest",
    "scan_for_marker",
    "shadow_rows_contain_marker",
    "shadow_sidecars",
    "write_manifest",
]
