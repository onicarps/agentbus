"""Coordinated, point-in-time snapshots of the experimental inbox stores.

Restoring these stores requires a crash-safe, offline two-file installation
protocol; a snapshot alone does not make replacement of two files atomic.
"""

from __future__ import annotations

import hashlib
import errno
import json
import os
import shutil
import sqlite3
import stat
import sys
import tempfile
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from agentbus.sqlite_safety import require_safe_sqlite, sqlite_runtime_safe


def _digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _connect(path: Path, *, readonly: bool = False) -> sqlite3.Connection:
    return sqlite3.connect(f"{path.as_uri()}?mode={'ro' if readonly else 'rw'}", uri=True, timeout=30)


def _prune_horizon(path: Path, *, immutable: bool = False) -> tuple[int, int, int]:
    """Read the durable pruning watermark, treating legacy databases as zero."""
    uri = f"{path.as_uri()}?mode=ro" + ("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True, timeout=30)) as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_prune_horizon'"
        ).fetchone():
            return (0, 0, 0)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(task_prune_horizon)")}
        generation = "prune_generation" if "prune_generation" in columns else "0"
        rows = conn.execute(
            f"SELECT max_event_id, cutoff_ms, {generation} FROM task_prune_horizon WHERE singleton=1"
        ).fetchall()
        if len(rows) != 1 or any(type(value) is not int or value < 0 for value in rows[0]):
            raise ValueError("invalid task prune horizon")
        return rows[0]


def _inbox_prune_horizon(path: Path, inbox: Path, *, immutable: bool = False,
                         fallback_if_unscoped: bool = False) -> tuple[int, int, int]:
    """Read the scoped watermark; optionally seed unscoped inboxes from the singleton."""
    uri = f"{path.as_uri()}?mode=ro" + ("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True, timeout=30)) as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_inbox_prune_horizons'"
        ).fetchone():
            return _prune_horizon(path, immutable=immutable)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(task_inbox_prune_horizons)")}
        generation = "prune_generation" if "prune_generation" in columns else "0"
        rows = conn.execute(
            f"SELECT max_event_id, cutoff_ms, {generation} FROM task_inbox_prune_horizons WHERE inbox_path=?",
            (str(inbox.resolve()),),
        ).fetchall()
        if not rows:
            return _prune_horizon(path, immutable=immutable) if fallback_if_unscoped else (0, 0, 0)
        if any(type(value) is not int or value < 0 for value in rows[0]):
            raise ValueError("invalid task prune horizon")
        return rows[0]


def _all_inbox_horizons(path: Path, *, immutable: bool = False) -> dict[str, tuple[int, int, int]]:
    uri = f"{path.as_uri()}?mode=ro" + ("&immutable=1" if immutable else "")
    with closing(sqlite3.connect(uri, uri=True, timeout=30)) as conn:
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_inbox_prune_horizons'"
        ).fetchone():
            return {}
        columns = {row[1] for row in conn.execute("PRAGMA table_info(task_inbox_prune_horizons)")}
        generation = "prune_generation" if "prune_generation" in columns else "0"
        result: dict[str, tuple[int, int, int]] = {}
        for row in conn.execute(
            f"SELECT inbox_path, max_event_id, cutoff_ms, {generation} FROM task_inbox_prune_horizons"
        ):
            if not isinstance(row[0], str) or any(type(v) is not int or v < 0 for v in row[1:]):
                raise ValueError("invalid task prune horizon")
            result[row[0]] = (row[1], row[2], row[3])
        return result


def _validate_prune_horizon(events: Path, inbox: Path, snapshot: Path, *, staged: tuple[Path, Path] | None = None) -> None:
    """Reject a snapshot behind the target inbox or global source horizons."""
    snap_events, snap_inbox = staged or (snapshot / "events.db.bak", snapshot / "inbox.db.bak")
    event_horizons = _all_inbox_horizons(events, immutable=True)
    if event_horizons:
        live = [_inbox_prune_horizon(events, inbox, immutable=True), _prune_horizon(inbox, immutable=True)]
        required = tuple(max(value[i] for value in live) for i in range(3))
        actual_inbox = _prune_horizon(snap_inbox, immutable=True)
        actual_events = (
            _inbox_prune_horizon(snap_events, inbox, immutable=True)
            if str(inbox.resolve()) in event_horizons
            else _prune_horizon(snap_events, immutable=True)
        )
        if any(actual_inbox[i] < required[i] or actual_events[i] < required[i] for i in range(3)):
            raise ValueError("snapshot predates task prune horizon")
        snap_all = _all_inbox_horizons(snap_events, immutable=True)
        for key, req in event_horizons.items():
            snap_h = snap_all.get(key, (0, 0, 0))
            if any(snap_h[i] < req[i] for i in range(3)):
                raise ValueError("snapshot predates task prune horizon")
        return
    live = [_prune_horizon(events, immutable=True), _prune_horizon(inbox, immutable=True)]
    required = tuple(max(value[i] for value in live) for i in range(3))
    for path in (snap_events, snap_inbox):
        actual = _prune_horizon(path, immutable=True)
        if any(actual[i] < required[i] for i in range(3)):
            raise ValueError("snapshot predates task prune horizon")


def _advance_prune_horizon(
    events: Path, inbox: Path, event_id: int, cutoff_ms: int, generation: int = 0,
) -> tuple[int, int, int]:
    """Durably advance both watermarks before any task data is removed.

    The caller must hold the exclusive restore lock. An interruption between
    commits is safe: restore checks the maximum watermark across both stores,
    and a retry reconciles both copies before performing any deletion.
    """
    if any(type(value) is not int or value < 0 for value in (event_id, cutoff_ms, generation)):
        raise ValueError("invalid task prune horizon")
    previous = (_inbox_prune_horizon(events, inbox), _prune_horizon(inbox))
    horizon = (max(event_id, *(item[0] for item in previous)),
               max(cutoff_ms, *(item[1] for item in previous)),
               max(generation, *(item[2] for item in previous)))
    inbox_key = str(inbox.resolve())
    for path in (events, inbox):
        with closing(_connect(path)) as conn:
            conn.execute("PRAGMA synchronous=EXTRA")
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS task_prune_horizon ("
                    "singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
                    "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL, "
                    "prune_generation INTEGER NOT NULL DEFAULT 0)"
                )
                columns = {row[1] for row in conn.execute("PRAGMA table_info(task_prune_horizon)")}
                if "prune_generation" not in columns:
                    conn.execute("ALTER TABLE task_prune_horizon ADD COLUMN "
                                 "prune_generation INTEGER NOT NULL DEFAULT 0")
                conn.execute(
                    "INSERT INTO task_prune_horizon (singleton, max_event_id, cutoff_ms, prune_generation) "
                    "VALUES(1, ?, ?, ?) "
                    "ON CONFLICT(singleton) DO UPDATE SET "
                    "max_event_id=max(max_event_id, excluded.max_event_id), "
                    "cutoff_ms=max(cutoff_ms, excluded.cutoff_ms), "
                    "prune_generation=max(prune_generation, excluded.prune_generation)", horizon,
                )
                if path == events:
                    conn.execute(
                        "CREATE TABLE IF NOT EXISTS task_inbox_prune_horizons ("
                        "inbox_path TEXT PRIMARY KEY, max_event_id INTEGER NOT NULL, "
                        "cutoff_ms INTEGER NOT NULL, prune_generation INTEGER NOT NULL DEFAULT 0)"
                    )
                    scoped_columns = {row[1] for row in conn.execute("PRAGMA table_info(task_inbox_prune_horizons)")}
                    if "prune_generation" not in scoped_columns:
                        conn.execute("ALTER TABLE task_inbox_prune_horizons ADD COLUMN "
                                     "prune_generation INTEGER NOT NULL DEFAULT 0")
                    conn.execute(
                        "INSERT INTO task_inbox_prune_horizons (inbox_path, max_event_id, cutoff_ms, prune_generation) "
                        "VALUES(?, ?, ?, ?) "
                        "ON CONFLICT(inbox_path) DO UPDATE SET "
                        "max_event_id=max(max_event_id, excluded.max_event_id), "
                        "cutoff_ms=max(cutoff_ms, excluded.cutoff_ms), "
                        "prune_generation=max(prune_generation, excluded.prune_generation)",
                        (inbox_key, *horizon),
                    )
    return horizon


def _remove_database_artifacts(path: Path) -> None:
    """Remove only a caller-owned, closed staging database and its sidecars."""
    for suffix in ("-wal", "-shm", "-journal", ""):
        Path(str(path) + suffix).unlink(missing_ok=True)


def _prepare_restored_inbox(
    staged_path: Path, *, actor: str, reason: str, snapshot_timestamp: str,
    quarantine_active: bool = False,
) -> None:
    """Prepare a private copy, discarding all its artifacts on failure."""
    try:
        _prepare_restored_inbox_transaction(
            staged_path, actor=actor, reason=reason,
            snapshot_timestamp=snapshot_timestamp, quarantine_active=quarantine_active,
        )
    except BaseException:
        _remove_database_artifacts(staged_path)
        raise


def _prepare_restored_inbox_transaction(
    staged_path: Path, *, actor: str, reason: str, snapshot_timestamp: str,
    quarantine_active: bool = False,
) -> None:
    """Invalidate snapshot leases and audit the operation on an isolated copy.

    The caller must supply a private staged copy, never a live database. This
    helper does not install the copy or implement the restore protocol.
    """
    if not actor.strip() or not reason.strip() or not snapshot_timestamp.strip():
        raise ValueError("actor, reason and snapshot timestamp must be non-blank")
    with closing(_connect(Path(staged_path).resolve(strict=True))) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
        try:
            conn.execute("BEGIN IMMEDIATE")
            if quarantine_active:
                conn.execute(
                    "UPDATE task_inbox SET status='QUARANTINE', owner=NULL, "
                    "lease_until_ms=NULL, fence=fence+1 WHERE status IN ('READY','CLAIMED')"
                )
            else:
                conn.execute(
                    "UPDATE task_inbox SET status='READY', owner=NULL, "
                    "lease_until_ms=NULL, fence=fence+1 WHERE status='CLAIMED'"
                )
            for operation in ("UPDATE", "DELETE"):
                conn.execute(
                    f"CREATE TRIGGER IF NOT EXISTS task_restore_audit_no_{operation.lower()} "
                    f"BEFORE {operation} ON task_audit WHEN OLD.operation='restore' "
                    "BEGIN SELECT RAISE(ABORT, 'restore audit is immutable'); END"
                )
                conn.execute(
                    f"CREATE TRIGGER IF NOT EXISTS task_restore_completion_audit_no_{operation.lower()} "
                    f"BEFORE {operation} ON task_audit WHEN OLD.operation LIKE 'restore_%' "
                    "BEGIN SELECT RAISE(ABORT, 'restore completion audit is immutable'); END"
                )
            conn.execute(
                "INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(NULL,?,?,?,?)",
                (int(datetime.now(timezone.utc).timestamp() * 1000), actor, "restore",
                 json.dumps({"reason": reason, "snapshot_timestamp": snapshot_timestamp,
                             "quarantine_active": quarantine_active}, sort_keys=True)),
            )
            if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("staged inbox integrity check failed")
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
    with Path(staged_path).open("r+b") as stream:
        os.fsync(stream.fileno())


def _epochs(events: sqlite3.Connection, inbox: sqlite3.Connection) -> dict:
    latest = events.execute("SELECT event_id, hash FROM events ORDER BY event_id DESC LIMIT 1").fetchone()
    checkpoint = events.execute("SELECT value FROM meta WHERE key='checkpoint_event_id'").fetchone()
    has_outbox = events.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'").fetchone()
    has_clock = inbox.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_clock'").fetchone()
    has_sample = inbox.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_clock_sample'").fetchone()
    return {
        "events": {
            "latest_event_id": latest[0] if latest else 0,
            "checkpoint_event_id": int(checkpoint[0]) if checkpoint else 0,
            "latest_event_hash": latest[1] if latest else None,
            "max_delivered_event_id": events.execute("SELECT max(event_id) FROM inbox_outbox WHERE state='DELIVERED'").fetchone()[0] if has_outbox else None,
            "oldest_pending_event_id": events.execute("SELECT min(event_id) FROM inbox_outbox WHERE state='PENDING'").fetchone()[0] if has_outbox else None,
        },
        "inbox": {
            "latest_task_id": inbox.execute("SELECT max(task_id) FROM task_inbox").fetchone()[0],
            "max_event_id": inbox.execute("SELECT coalesce(max(event_id), 0) FROM task_inbox").fetchone()[0],
            "clock_high_water_ms": (inbox.execute("SELECT high_water_ms FROM task_clock WHERE id=1").fetchone() or (None,))[0] if has_clock else None,
            "clock_boot_id": (inbox.execute("SELECT boot_id FROM task_clock_sample WHERE id=1").fetchone() or (None,))[0] if has_sample else None,
        },
    }


def validate_paired_backup(backup_dir: Path) -> dict:
    """Check snapshot files without opening or modifying the live databases.

    Generation markers detect accidental recombination, not malicious changes;
    the manifest and its checksums are not authenticated.
    """
    backup_dir = Path(backup_dir).resolve(strict=True)
    try:
        manifest = json.loads((backup_dir / "manifest.json").read_text(encoding="utf-8"))
        generation = manifest["snapshot_generation_id"]
        if manifest["manifest_version"] != 2 or str(uuid.UUID(generation)) != generation:
            raise ValueError("invalid snapshot generation")
        for name in ("events.db", "inbox.db"):
            path = backup_dir / (name + ".bak")
            if path.is_symlink() or any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
                raise ValueError(f"unexpected snapshot sidecar or symlink for {name}")
            expected_digest = manifest["checksums"][name]
            expected_version = manifest["schema_version"][name]
            if not isinstance(expected_digest, str) or _digest(path) != expected_digest:
                raise ValueError(f"checksum mismatch for {name}")
            with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
                if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError(f"integrity check failed for {name}")
                if type(expected_version) is not int or conn.execute("PRAGMA user_version").fetchone()[0] != expected_version:
                    raise ValueError(f"schema version mismatch for {name}")
                if name == "inbox.db" and not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_audit'"
                ).fetchone():
                    raise ValueError("legacy inbox schema cannot be restored; open the live inbox with TaskInbox to migrate, then take a new backup")
                marker = conn.execute("SELECT generation_id FROM agentbus_snapshot_generation WHERE singleton=1").fetchone()
                if marker != (generation,):
                    raise ValueError(f"snapshot generation mismatch for {name}")
        with closing(sqlite3.connect(f"{(backup_dir / 'events.db.bak').as_uri()}?mode=ro&immutable=1", uri=True)) as events, closing(sqlite3.connect(f"{(backup_dir / 'inbox.db.bak').as_uri()}?mode=ro&immutable=1", uri=True)) as inbox:
            epochs = _epochs(events, inbox)
            has_outbox = events.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'").fetchone()
            max_pending = events.execute("SELECT max(event_id) FROM inbox_outbox WHERE state='PENDING'").fetchone()[0] if has_outbox else None
            if epochs != manifest["store_epochs"]:
                raise ValueError("snapshot store epochs mismatch")
            event_epochs = epochs["events"]
            max_known = max(event_epochs["latest_event_id"], event_epochs["checkpoint_event_id"])
            for watermark in (epochs["inbox"]["max_event_id"], event_epochs["max_delivered_event_id"], event_epochs["oldest_pending_event_id"], max_pending):
                if watermark is not None and watermark > max_known:
                    raise ValueError("causal generation mismatch")
            if has_outbox:
                _validate_delivered_receipts(events, inbox)
    except (OSError, KeyError, TypeError, AttributeError, json.JSONDecodeError, sqlite3.DatabaseError) as exc:
        raise ValueError("invalid paired backup") from exc
    return manifest


def _validate_delivered_receipts(events: sqlite3.Connection, inbox: sqlite3.Connection) -> None:
    """Every acknowledged source key must have its exact inbox receipt.

    Stream retained history rather than materializing all envelopes. Terminal
    reconciliation changes task state, not its immutable delivery envelope.
    """
    with closing(events.execute(
        "SELECT event_id,recipient,envelope_digest,envelope_json FROM inbox_outbox WHERE state='DELIVERED'"
    )) as rows:
        for event_id, recipient, digest, envelope in rows:
            receipt = inbox.execute(
                "SELECT envelope_json FROM task_inbox WHERE event_id=? AND recipient=?",
                (event_id, recipient),
            ).fetchone()
            if (receipt is None or hashlib.sha256(receipt[0].encode("utf-8")).hexdigest() != digest
                    or (envelope is not None and receipt[0] != envelope)):
                raise ValueError(f"snapshot delivered receipt mismatch for {event_id}/{recipient}")
    if events.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_adoption'"
    ).fetchone():
        with closing(events.execute(
            "SELECT a.token,a.event_id,a.recipient,q.envelope_digest "
            "FROM inbox_outbox_adoption a LEFT JOIN inbox_outbox_quarantine q "
            "USING(event_id,recipient) WHERE a.state='ADOPTED'"
        )) as rows:
            for token, event_id, recipient, digest in rows:
                if not inbox.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_adoption_receipts'"
                ).fetchone() or inbox.execute(
                    "SELECT event_id,recipient,digest FROM task_adoption_receipts WHERE token=?", (token,)
                ).fetchone() != (event_id, recipient, digest):
                    raise ValueError(f"snapshot adoption receipt mismatch for {event_id}/{recipient}")


def _validate_snapshot_chain(path: Path) -> None:
    """Verify hash links, not consecutive IDs, without opening a live store."""
    from agentbus.canonical import GENESIS_HASH, event_digest
    from agentbus.store import EventStore

    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        meta = dict(conn.execute("SELECT key,value FROM meta"))
        checkpoint = int(meta.get("checkpoint_event_id", "0"))
        previous = meta.get("checkpoint_hash", GENESIS_HASH)
        if checkpoint < 0 or (checkpoint == 0 and previous != GENESIS_HASH):
            raise ValueError("invalid snapshot event chain checkpoint")
        # Validate even an entirely pruned chain's hash anchor.
        event_digest(previous, {})
        legacy_anchor_id = int(meta.get(
            "legacy_anchor_event_id", str(checkpoint if meta.get("checkpoint_legacy") == "1" else 0)
        ))
        legacy_anchor_hash = meta.get("legacy_anchor_hash", previous)
        if legacy_anchor_id:
            anchor = conn.execute("SELECT * FROM events WHERE event_id=?", (legacy_anchor_id,)).fetchone()
            if anchor is not None and event_digest(
                GENESIS_HASH, EventStore._chain_body_from_row(anchor, prev_hash=GENESIS_HASH)
            ) != legacy_anchor_hash:
                raise ValueError("snapshot event chain checkpoint mismatch")
        for row in conn.execute("SELECT * FROM events WHERE event_id>? ORDER BY event_id", (checkpoint,)):
            if row["prev_hash"] != previous or event_digest(
                previous, EventStore._chain_body_from_row(row)
            ) != row["hash"]:
                raise ValueError(f"snapshot event chain discontinuity at event {row['event_id']}")
            previous = row["hash"]
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sla_retention_pins'"
        ).fetchone():
            legacy_anchor_id = int(meta.get("legacy_anchor_event_id", "0"))
            for (event_id,) in conn.execute(
                "SELECT event_id FROM sla_retention_pins WHERE event_id<=? ORDER BY event_id", (checkpoint,)
            ):
                try:
                    row = conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
                except sqlite3.OperationalError as exc:
                    if "Could not decode to UTF-8" in str(exc):
                        raise ValueError(f"snapshot retained SLA source contains malformed text at event {event_id}") from exc
                    raise
                if row is None:
                    raise ValueError(f"snapshot retained SLA source is missing at event {event_id}")
                if row["prev_hash"] is None or row["hash"] is None:
                    if int(event_id) <= legacy_anchor_id:
                        continue
                    raise ValueError(f"snapshot retained SLA source has missing chain hash at event {event_id}")
                if event_digest(str(row["prev_hash"]), EventStore._chain_body_from_row(row)) != row["hash"]:
                    raise ValueError(f"snapshot retained SLA source hash mismatch at event {event_id}")
            if "event_chain_archive" in {row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}:
                pinned_rows = [conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
                               for (event_id,) in conn.execute(
                                   "SELECT event_id FROM sla_retention_pins WHERE event_id<=? ORDER BY event_id",
                                   (checkpoint,),
                               )]
                legacy_pins = [row for row in pinned_rows if int(row["event_id"]) <= legacy_anchor_id]
                chained_pins = [row for row in pinned_rows if int(row["event_id"]) > legacy_anchor_id]
                records = []
                if chained_pins:
                    archive_floor = legacy_anchor_id if legacy_pins else int(chained_pins[0]["event_id"])
                    records.extend((int(row["event_id"]), row, False) for row in chained_pins)
                    records.extend((int(row["event_id"]), row, True) for row in conn.execute(
                        "SELECT event_id,prev_hash,hash FROM event_chain_archive "
                        "WHERE event_id>? AND event_id<=? ORDER BY event_id", (archive_floor, checkpoint),
                    ))
                elif legacy_pins:
                    records.extend((int(row[0]), row, True) for row in conn.execute(
                        "SELECT event_id,prev_hash,hash FROM event_chain_archive "
                        "WHERE event_id>? AND event_id<=? ORDER BY event_id", (legacy_anchor_id, checkpoint),
                    ))
                records.sort(key=lambda item: item[0])
                expected_prev = meta.get("legacy_anchor_hash") if legacy_pins else None
                seen = set()
                for event_id, row, _archived in records:
                    if event_id in seen:
                        continue
                    seen.add(event_id)
                    if expected_prev is None:
                        expected_prev = str(row["prev_hash"])
                    elif row["prev_hash"] != expected_prev:
                        raise ValueError(f"snapshot retained/archive chain discontinuity at event {event_id}")
                    expected_prev = str(row["hash"])
                checkpoint_row = conn.execute(
                    "SELECT hash FROM events WHERE event_id=? UNION ALL "
                    "SELECT hash FROM event_chain_archive WHERE event_id=? LIMIT 1",
                    (checkpoint, checkpoint),
                ).fetchone()
                if chained_pins and checkpoint >= (legacy_anchor_id if legacy_pins else records[0][0]):
                    if checkpoint_row is None or str(checkpoint_row[0]) != meta.get("checkpoint_hash"):
                        raise ValueError("snapshot retained/archive chain checkpoint mismatch")
                elif legacy_pins and records and checkpoint > legacy_anchor_id:
                    if checkpoint_row is None or str(checkpoint_row[0]) != meta.get("checkpoint_hash"):
                        raise ValueError("snapshot retained/archive chain checkpoint mismatch")


def _reject_restore_lock_target(workspace: Path, *targets: Path) -> None:
    lock = workspace / ".agentbus" / "restore.lock"
    for target in targets:
        if target == lock.resolve() or (
            target.exists() and lock.exists() and os.path.samefile(target, lock)
        ):
            raise ValueError("database destination must not alias the restore lock")


def _validate_snapshot_destinations(snapshot_events: Path, inbox: Path) -> None:
    """Refuse path changes for retry intents with potentially committed receipts.

    Never clear a binding: the paired inbox may already contain a committed or
    completed task whose source acknowledgement was interrupted.
    """
    with closing(sqlite3.connect(f"{snapshot_events.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "inbox_outbox_destinations" in tables and conn.execute(
            "SELECT 1 FROM inbox_outbox_destinations WHERE inbox_path<>? LIMIT 1", (str(inbox),)
        ).fetchone():
            raise ValueError("snapshot delivery is already bound to a different inbox")
        if "inbox_outbox_adoption" in tables and conn.execute(
            "SELECT 1 FROM inbox_outbox_adoption WHERE inbox_path<>? LIMIT 1",
            (str(inbox),),
        ).fetchone():
            raise ValueError("snapshot adoption is already bound to a different inbox")


def _validate_restore_inbox_mode(snapshot_inbox: Path, live_inbox: Path) -> None:
    """Compare modes and audit schema only after live crash recovery and sidecar validation."""
    with closing(sqlite3.connect(f"{snapshot_inbox.as_uri()}?mode=ro&immutable=1", uri=True)) as snapshot, \
         closing(sqlite3.connect(f"{live_inbox.as_uri()}?mode=ro&immutable=1", uri=True)) as live:
        if live.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_audit'").fetchone() is None:
            raise ValueError("legacy live inbox requires TaskInbox migration before restore")
        query = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_shadow_mode'"
        if bool(snapshot.execute(query).fetchone()) != bool(live.execute(query).fetchone()):
            raise ValueError("snapshot and destination inbox shadow modes differ")


def _validate_restore_preflight(
    workspace: Path, inbox_path: Path, snapshot_path: Path, *,
    actor: str, reason: str, allow_cross_workspace_restore: bool = False,
) -> tuple[Path, Path, dict]:
    """Validate restore inputs without modifying the live stores.

    The caller must hold the workspace's exclusive restore lock for the whole
    preflight and installation. This helper deliberately does not install data.
    """
    if not actor.strip() or not reason.strip():
        raise ValueError("actor and reason must be non-blank")
    workspace = Path(workspace).resolve(strict=True)
    state = workspace / ".agentbus"
    if any((state / name).exists() for name in (
        "restore_journal.json", "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"
    )):
        raise ValueError("unresolved restore state requires recovery")
    if any((state / name).exists() or (state / name).is_symlink()
           for name in (".rollback.staging", ".rollback")):
        raise ValueError("rollback artifacts already exist; move or archive them before restore")
    events_path = state / "events.db"
    if events_path.is_symlink() and not events_path.exists():
        raise ValueError("events database must not be a symlink")
    events = events_path.resolve(strict=True)
    inbox = Path(inbox_path).resolve(strict=True)
    if not events.is_relative_to(workspace):
        raise ValueError("events path must be inside the locked workspace")
    if not inbox.is_relative_to(workspace):
        raise ValueError("inbox path must be inside the locked workspace")
    from agentbus.restore_lock import require_inbox_workspace

    require_inbox_workspace(inbox, workspace)
    require_inbox_workspace(events, workspace)
    _reject_restore_lock_target(workspace, events, inbox)
    if not events.is_file() or not inbox.is_file() or os.path.samefile(events, inbox):
        raise ValueError("events and inbox must be distinct existing files")
    manifest = validate_paired_backup(snapshot_path)
    _validate_snapshot_chain(Path(snapshot_path).resolve(strict=True) / "events.db.bak")
    _validate_snapshot_destinations(Path(snapshot_path).resolve(strict=True) / "events.db.bak", inbox)
    source_id = manifest.get("workspace_id")
    try:
        destination_id = (state / "workspace_id").read_text(encoding="utf-8").strip()
    except OSError:
        destination_id = ""
    from agentbus.identity import configured, load_trust_state

    if configured(workspace):
        trusted_id = load_trust_state(workspace, update_high_water=False).workspace_id
        if destination_id != trusted_id:
            raise ValueError("workspace identity mismatch; explicit legacy identity/cursor reconciliation is required")
    if not allow_cross_workspace_restore and (
        not isinstance(source_id, str) or not source_id.strip()
        or not destination_id or source_id != destination_id
    ):
        raise ValueError("snapshot workspace identity missing or mismatched")
    return events, inbox, manifest


def backup_paired_databases(events_path: Path, inbox_path: Path, backup_dir: Path) -> Path:
    """Capture a consistent database pair, publishing the manifest last.

    Both live sources must use WAL, so pinned copy readers cannot hold up
    publisher commits. Rollback journals are refused, never converted.
    The resulting snapshot may contain pending outbox rows; these are safely
    retried by the idempotent router. Existing destinations are never replaced.
    """
    events_path = Path(events_path).resolve(strict=True)
    inbox_path = Path(inbox_path).resolve(strict=True)
    backup_dir = Path(backup_dir).absolute()
    if events_path == inbox_path or os.path.samefile(events_path, inbox_path):
        raise ValueError("events and inbox must be distinct databases")
    if backup_dir.exists() or backup_dir.is_symlink():
        raise ValueError("backup destination already exists")
    parent = backup_dir.parent.resolve(strict=True)
    if not parent.is_dir():
        raise ValueError("backup parent must be a directory")
    from agentbus.restore_lock import acquire_shared_restore_lock, release_restore_lock

    if events_path.parent.name != ".agentbus" or not inbox_path.is_relative_to(events_path.parent.parent):
        raise ValueError("backup databases must belong to the same workspace")
    from agentbus.restore_lock import require_inbox_workspace

    require_inbox_workspace(inbox_path, events_path.parent.parent)
    lock_fd = acquire_shared_restore_lock(events_path.parent.parent)
    staging = None
    try:
        staging = Path(tempfile.mkdtemp(prefix=".agentbus-backup-", dir=parent))
        generation = str(uuid.uuid4())
        # Hold both write reservations only while pinning the two read snapshots.
        # This gives the pair one common cut even if the router is active.
        with closing(_connect(events_path)) as event_lock, closing(_connect(inbox_path)) as inbox_lock, \
             closing(_connect(events_path, readonly=True)) as event_reader, \
             closing(_connect(inbox_path, readonly=True)) as inbox_reader:
            # Check both live stores before reserving either writer. A safe
            # source journal does not make an independently WAL inbox safe.
            for connection in (event_lock, inbox_lock):
                mode = connection.execute("PRAGMA journal_mode").fetchone()[0].lower()
                require_safe_sqlite(journal_mode=mode)
                if mode != "wal":
                    raise ValueError(f"online paired backup requires WAL for both sources; found {mode}")
            event_lock.execute("BEGIN IMMEDIATE")
            try:
                inbox_lock.execute("BEGIN IMMEDIATE")
                try:
                    for reader in (event_reader, inbox_reader):
                        mode = reader.execute("PRAGMA journal_mode").fetchone()[0].lower()
                        require_safe_sqlite(journal_mode=mode)
                        if mode != "wal":
                            raise ValueError(f"online paired backup requires WAL for both sources; found {mode}")
                        reader.execute("BEGIN")
                        reader.execute("SELECT count(*) FROM sqlite_master").fetchone()
                finally:
                    inbox_lock.rollback()
            finally:
                event_lock.rollback()
            try:
                for source, name in ((event_reader, "events.db.bak"), (inbox_reader, "inbox.db.bak")):
                    with closing(sqlite3.connect(staging / name)) as target:
                        source.backup(target)
                        target.execute("CREATE TABLE IF NOT EXISTS agentbus_snapshot_generation (singleton INTEGER PRIMARY KEY CHECK(singleton=1), generation_id TEXT NOT NULL)")
                        target.execute("INSERT OR REPLACE INTO agentbus_snapshot_generation VALUES(1, ?)", (generation,))
                        target.commit()
                        if target.execute("PRAGMA integrity_check").fetchone() != ("ok",):
                            raise ValueError(f"integrity check failed for {name}")
                with closing(sqlite3.connect(staging / "events.db.bak")) as events, closing(sqlite3.connect(staging / "inbox.db.bak")) as inbox:
                    epochs = _epochs(events, inbox)
                    manifest = {
                        "manifest_version": 2,
                        "sqlite_runtime": {"version": sqlite3.sqlite_version, "safe": sqlite_runtime_safe()},
                        "snapshot_generation_id": generation,
                        "workspace_id": ((events_path.parent / "workspace_id").read_text(encoding="utf-8").strip() if (events_path.parent / "workspace_id").is_file() else None),
                        "backup_timestamp": datetime.now(timezone.utc).isoformat(),
                        "schema_version": {"events.db": events.execute("PRAGMA user_version").fetchone()[0], "inbox.db": inbox.execute("PRAGMA user_version").fetchone()[0]},
                        "checksums": {name: _digest(staging / (name + ".bak")) for name in ("events.db", "inbox.db")},
                        "store_epochs": epochs,
                        "watermarks": {
                            "oldest_pending_event_id": epochs["events"]["oldest_pending_event_id"],
                            "latest_delivered_event_id": epochs["events"]["max_delivered_event_id"],
                            "latest_inbox_task_id": inbox.execute("SELECT max(task_id) FROM task_inbox").fetchone()[0],
                            "clock_high_water_ms": (inbox.execute("SELECT high_water_ms FROM task_clock WHERE id=1").fetchone() or (None,))[0] if inbox.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_clock'").fetchone() else None,
                        },
                    }
                (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
            finally:
                inbox_reader.rollback()
                event_reader.rollback()
        snapshot_events = staging / "events.db.bak"
        scoped_horizons = _all_inbox_horizons(snapshot_events, immutable=True)
        inbox_key = str(inbox_path.resolve())
        event_horizon = (scoped_horizons[inbox_key] if inbox_key in scoped_horizons
                         else _prune_horizon(snapshot_events, immutable=True))
        inbox_horizon = _prune_horizon(staging / "inbox.db.bak", immutable=True)
        if (not scoped_horizons or inbox_key in scoped_horizons) and any(
            inbox_value < event_value for inbox_value, event_value in zip(inbox_horizon, event_horizon)
        ):
            raise ValueError("inbox predates task prune horizon")
        if any(event_value < inbox_value for inbox_value, event_value in zip(inbox_horizon, event_horizon)):
            raise ValueError("source predates task prune horizon")
        validate_paired_backup(staging)
        _validate_snapshot_chain(staging / "events.db.bak")
        _validate_snapshot_destinations(staging / "events.db.bak", inbox_path)
        # mkdir is an exclusive reservation, avoiding overwrite of another backup.
        for name in ("events.db.bak", "inbox.db.bak", "manifest.json"):
            # Windows FlushFileBuffers requires write access, without truncation.
            with (staging / name).open("r+b") as stream:
                os.fsync(stream.fileno())
        _fsync_directory(staging)
        backup_dir.mkdir(mode=0o700)
        try:
            for name in ("events.db.bak", "inbox.db.bak", "manifest.json"):
                os.replace(staging / name, backup_dir / name)
            _fsync_directory(backup_dir)
            _fsync_directory(parent)
        except BaseException:
            shutil.rmtree(backup_dir)
            raise
        return backup_dir
    finally:
        if staging is not None:
            shutil.rmtree(staging, ignore_errors=True)
        release_restore_lock(lock_fd)


def _stage_rollback_pair(state_dir: Path, events: Path, inbox: Path) -> Path:
    """Durably stage a quiescent live pair before either live file is replaced.

    The caller holds the exclusive restore lock, checkpoints both stores, and
    records ROLLBACK_STAGING before calling. Existing artifacts are never
    overwritten: they may belong to an interrupted restore or retained backup.
    """
    state_dir = Path(state_dir)
    staging = state_dir / ".rollback.staging"
    rollback = state_dir / ".rollback"
    if staging.exists() or staging.is_symlink() or rollback.exists() or rollback.is_symlink():
        raise ValueError("rollback artifacts already exist")
    sources = ((Path(events), "events.db"), (Path(inbox), "inbox.db"))
    for source, _ in sources:
        _check_standalone_database(source)
    staging.mkdir(mode=0o700)
    for source, name in sources:
        target = staging / name
        with source.open("rb") as original, target.open("xb") as output:
            shutil.copyfileobj(original, output)
            output.flush()
            os.fsync(output.fileno())
        _check_standalone_database(target)
    _fsync_directory(staging)
    os.replace(staging, rollback)
    _fsync_directory(state_dir)
    return rollback


def _restore_rollback_pair(
    events: Path, inbox: Path, rollback_events: Path, rollback_inbox: Path, *,
    digests: dict[str, str],
) -> None:
    """Reinstall a verified rollback pair without consuming either source.

    Caller holds the exclusive workspace restore lock and retains the journal
    in an in-flight state until this completes and both live files are checked.
    A second crash during recovery can therefore retry the entire operation.
    """
    targets = ((Path(events), Path(rollback_events)), (Path(inbox), Path(rollback_inbox)))
    for role, (_, source) in zip(("events.db", "inbox.db"), targets, strict=True):
        _check_standalone_database(source)
        if _digest(source) != digests[role]:
            raise ValueError(f"rollback digest mismatch for {role}")
    for target, source in targets:
        fd, name = tempfile.mkstemp(prefix=f".{target.name}.recovery-", dir=target.parent)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as output, source.open("rb") as original:
                shutil.copyfileobj(original, output)
                output.flush()
                os.fsync(output.fileno())
            _check_standalone_database(temporary)
            if _digest(temporary) != digests["events.db" if target == events else "inbox.db"]:
                raise ValueError("rollback source changed during recovery")
            for suffix in ("-wal", "-shm", "-journal"):
                Path(str(target) + suffix).unlink(missing_ok=True)
            os.replace(temporary, target)
            _fsync_directory(target.parent)
        finally:
            _remove_database_artifacts(temporary)
    for target, _ in targets:
        _check_standalone_database(target)


def _materialize_canonical_events(canonical: Path, digest: str) -> None:
    """Replace a verified in-workspace events alias with a durable regular copy.

    EventStore refuses a symlinked database, so a recovered workspace must not
    keep the alias. The caller holds the exclusive restore lock and has already
    verified the alias target; the target itself is left untouched.
    """
    if not canonical.is_symlink():
        return
    source = canonical.resolve(strict=True)
    fd, name = tempfile.mkstemp(prefix=f".{canonical.name}.materialize-", dir=canonical.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as output, source.open("rb") as original:
            shutil.copyfileobj(original, output)
            output.flush()
            os.fsync(output.fileno())
        _check_standalone_database(temporary)
        if _digest(temporary) != digest:
            raise ValueError("events alias target changed during recovery")
        os.replace(temporary, canonical)
        _fsync_directory(canonical.parent)
    finally:
        _remove_database_artifacts(temporary)


def _check_standalone_database(path: Path) -> None:
    path = Path(path).resolve(strict=True)
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError(f"unexpected database sidecar: {path}")
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
        if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError(f"database integrity check failed: {path}")


def _validate_live_database_paths(path: Path) -> bool:
    """Reject aliases and unsafe SQLite sidecars before opening a live store."""
    sidecars = False
    for candidate in (path, *(Path(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal"))):
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            if candidate == path:
                raise
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError(f"unsafe live database or sidecar: {candidate}")
        sidecars |= candidate != path
    return sidecars


def _checkpoint_live_database(path: Path) -> None:
    """Recover SQLite-owned crash sidecars, never deleting them ourselves.

    The caller holds the exclusive workspace restore lock. Non-cooperating
    SQLite users still cause checkpoint or journal-mode conversion to refuse.
    No restore journal or replacement is permitted until both stores are clean.
    """
    sidecars = _validate_live_database_paths(path)
    if not sidecars:
        # A clean WAL header can remain after SQLite removes its sidecars.
        # Probe real locks without converting that header to DELETE: preflight
        # and aborted staging must leave an already-standalone pair unchanged.
        with closing(_connect(path)) as conn:
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
            require_safe_sqlite(journal_mode=mode)
            conn.execute("BEGIN EXCLUSIVE")
            try:
                if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError(f"database integrity check failed: {path}")
            finally:
                conn.rollback()
        _check_standalone_database(path)
        return
    with closing(_connect(path)) as conn:
        conn.execute("PRAGMA synchronous=EXTRA")
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
        if mode == "wal":
            require_safe_sqlite(journal_mode=mode)
            result = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if result[0] != 0:
                raise ValueError(f"live database checkpoint is busy: {path}")
        # SQLite performs hot-journal recovery and removes its own sidecars.
        # DELETE also eliminates an inactive PERSIST journal. It refuses while
        # another WAL connection prevents a safe standalone conversion.
        if conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0].lower() != "delete":
            raise ValueError(f"live database cannot be made standalone: {path}")
        conn.execute("BEGIN EXCLUSIVE")
        try:
            if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError(f"database integrity check failed: {path}")
        finally:
            conn.rollback()
    _check_standalone_database(path)
    _fsync_directory(path.parent)


class _BusyCheckpointError(ValueError):
    """WAL checkpoint could not acquire its locks."""


def _checkpoint_prune_database(path: Path) -> None:
    """Checkpoint and validate a live store without changing its journal mode."""
    _validate_live_database_paths(path)
    with closing(_connect(path)) as conn:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
        require_safe_sqlite(journal_mode=mode)
        if mode == "wal":
            result = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            if result[0] != 0:
                raise _BusyCheckpointError(f"live database checkpoint is busy: {path}")
        if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError(f"database integrity check failed: {path}")


def _fsync_directory(directory: Path) -> None:
    from agentbus.state_directory import StateDirectory

    if isinstance(directory, StateDirectory):
        directory.sync()
        return
    # Windows cannot open directories through os.open for fsync.
    if os.name == "nt":
        return
    fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


_RESTORE_TRANSITIONS = {
    "INITIALIZED": {"ROLLBACK_STAGING"},
    "ROLLBACK_STAGING": {"ROLLBACK_DURABLE"},
    "ROLLBACK_DURABLE": {"RESTORE_STAGED", "CLEANUP"},
    "RESTORE_STAGED": {"SWAPPING", "CLEANUP"},
    "SWAPPING": {"SWAPPED", "CLEANUP"},
    "SWAPPED": {"CLEANUP"},
    "CLEANUP": set(),
}


def _write_restore_journal(state_dir: Path, journal: dict) -> None:
    """Atomically persist a complete journal record while holding the restore lock.

    The old record remains available if writing the new record is interrupted.
    Its parent is synced after replacement so an observed transition can be used
    to decide whether rollback files may be discarded.
    """
    state_dir = Path(state_dir)
    if journal.get("operation") != "prune" and journal.get("state") not in _RESTORE_TRANSITIONS:
        raise ValueError("invalid restore journal state")
    encoded = (json.dumps(journal, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    fd, name = tempfile.mkstemp(prefix=".restore-journal-", dir=state_dir)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, state_dir / "restore_journal.json")
        _fsync_directory(state_dir)
    finally:
        temporary.unlink(missing_ok=True)


def _advance_restore_journal(state_dir: Path, journal: dict, new_state: str) -> dict:
    """Persist a legal transition without mutating the caller's old record."""
    if new_state not in _RESTORE_TRANSITIONS.get(journal.get("state"), set()):
        raise ValueError("invalid restore journal transition")
    updated = {**journal, "state": new_state}
    _write_restore_journal(state_dir, updated)
    return updated


def _cleanup_restore_artifacts(
    state_dir: Path, journal: dict, staged_files: tuple[Path, ...] = (),
) -> None:
    """Finish a verified terminal restore without losing retained rollback data.

    The caller holds the exclusive lock and has verified the live pair.  The
    journal remains present if any cleanup operation fails, allowing a retry.
    Staged file paths are supplied by the caller after ownership validation.
    Legacy recovery supplies none, retaining unproven staging artifacts.
    """
    state_dir = Path(state_dir)
    if journal.get("state") != "CLEANUP" or type(journal.get("keep_previous")) is not bool:
        raise ValueError("invalid terminal restore journal")
    if "staging_version" in journal or "owned_staging" in journal:
        if staged_files != _validated_restore_staging(state_dir, journal):
            raise ValueError("restore staging ownership mismatch")
    # A prior journal replacement may be visible despite its directory sync
    # failing. Make CLEANUP durable before removing anything needed by rollback.
    _fsync_directory(state_dir)
    _remove_restore_staging(staged_files)
    staging = state_dir / ".rollback.staging"
    rollback = state_dir / ".rollback"
    for path in (staging, *(() if journal["keep_previous"] else (rollback,))):
        if path.is_symlink():
            raise ValueError(f"unexpected restore artifact symlink: {path}")
        if path.exists():
            shutil.rmtree(path)
    _fsync_directory(state_dir)
    (state_dir / "restore_journal.json").unlink()
    _fsync_directory(state_dir)


def _abort_early_restore(state_dir: Path, journal: dict, events: Path, inbox: Path) -> None:
    """Abort before rollback durability, after verifying the untouched live pair.

    Caller holds the exclusive restore lock. Artifact names must have been
    checked before INITIALIZED was written, so any present belong to this run.
    If verification or cleanup fails the journal stays in place for recovery.
    """
    if journal.get("state") not in ("INITIALIZED", "ROLLBACK_STAGING"):
        raise ValueError("invalid early restore journal")
    _check_standalone_database(events)
    _check_standalone_database(inbox)
    state_dir = Path(state_dir)
    _remove_restore_staging(_validated_restore_staging(state_dir, journal))
    for path in (state_dir / ".rollback.staging", state_dir / ".rollback"):
        if path.is_symlink():
            raise ValueError(f"unexpected restore artifact symlink: {path}")
        if path.exists():
            shutil.rmtree(path)
    _fsync_directory(state_dir)
    (state_dir / "restore_journal.json").unlink()
    _fsync_directory(state_dir)


def _copy_restore_file(source: Path, target: Path) -> None:
    """Create a durable private file beside its eventual destination."""
    with source.open("rb") as original:
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as output:
            shutil.copyfileobj(original, output)
            output.flush()
            os.fsync(output.fileno())
    _fsync_directory(target.parent)


def _restore_paths(events: Path, inbox: Path) -> tuple[Path, Path]:
    return tuple(path.with_name(f".{path.name}.staged_rst") for path in (events, inbox))


def _validate_staging_entries(staged: tuple[Path, ...]) -> None:
    """Validate the entire cleanup set before removing any of its artifacts."""
    for path in staged:
        for suffix in ("", "-wal", "-shm", "-journal"):
            candidate = Path(str(path) + suffix)
            try:
                info = candidate.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError(f"unsafe restore staging artifact: {candidate}")


def _validated_restore_staging(state: Path, journal: dict) -> tuple[Path, ...]:
    """Accept only versioned, exact role-bound paths in the locked domain.

    Old journals did not distinguish canonical from alias-adjacent staging.
    Neither layout can establish ownership after a crash, so retain both.
    """
    if "staging_version" not in journal and "owned_staging" not in journal:
        return ()
    if type(journal.get("staging_version")) is not int or journal["staging_version"] != 1:
        raise ValueError("unsupported restore staging version")
    owned = journal.get("owned_staging")
    if not isinstance(owned, dict) or set(owned) != {"events.db", "inbox.db"}:
        raise ValueError("invalid role-bound restore staging ownership")
    inbox = Path(journal["inbox_path"])
    if not inbox.is_absolute() or inbox.resolve() != inbox:
        raise ValueError("restore staging requires a canonical inbox path")
    canonical_events = state / "events.db"
    staged = _restore_paths(canonical_events, inbox)
    from agentbus.restore_lock import require_inbox_workspace

    for role, path in zip(("events.db", "inbox.db"), staged, strict=True):
        if owned[role] != str(path) or path.parent.resolve(strict=True) != path.parent:
            raise ValueError("invalid restore staging path")
        if not path.is_relative_to(state.parent) or path in (canonical_events, inbox):
            raise ValueError("restore staging path outside allowed layout")
        require_inbox_workspace(path, state.parent)
    if staged[0] == staged[1]:
        raise ValueError("restore staging roles coincide")
    _validate_staging_entries(staged)
    return staged


def _remove_restore_staging(staged: tuple[Path, ...]) -> None:
    _validate_staging_entries(staged)
    for path in staged:
        _remove_database_artifacts(path)
        _fsync_directory(path.parent)


def _preserve_live_event_state(live: Path, staged: Path) -> None:
    """Carry forward cursor and replay protection state before installing a snapshot."""
    with closing(sqlite3.connect(staged)) as conn:
        conn.execute("ATTACH DATABASE ? AS live", (str(live),))
        with conn:
            high = conn.execute(
                "SELECT MAX(COALESCE((SELECT MAX(event_id) FROM live.events), 0), "
                "COALESCE((SELECT seq FROM live.sqlite_sequence WHERE name='events'), 0), "
                "COALESCE((SELECT MAX(event_id) FROM main.events), 0), "
                "COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name='events'), 0))"
            ).fetchone()[0]
            conn.execute("UPDATE sqlite_sequence SET seq=? WHERE name='events'", (high,))
            if conn.execute("SELECT changes()").fetchone()[0] == 0:
                conn.execute("INSERT INTO sqlite_sequence(name, seq) VALUES('events', ?)", (high,))
            conn.execute(
                "INSERT OR IGNORE INTO identity_nonces(key_id, nonce, timestamp, event_id) "
                "SELECT key_id, nonce, timestamp, event_id FROM live.identity_nonces"
            )
            conn.execute(
                "INSERT INTO identity_key_high_water(key_id, max_timestamp) "
                "SELECT key_id, max_timestamp FROM live.identity_key_high_water WHERE 1 "
                "ON CONFLICT(key_id) DO UPDATE SET max_timestamp=MAX(max_timestamp, excluded.max_timestamp)"
            )
    with staged.open("r+b") as stream:
        os.fsync(stream.fileno())


def _reconcile_live_completions(
    conn: sqlite3.Connection, *, actor: str | None, reason: str | None,
    preserve_live_done: bool, allow_completed_replay: bool, same_workspace: bool,
) -> None:
    """Retain completion evidence even across repeated restores and overrides.

    Numeric IDs alone do not establish work identity (notably on an explicit
    cross-workspace restore). Ambiguous collisions may only be quarantined,
    never silently interpreted as DONE or authorized for replay.
    """
    conn.row_factory = sqlite3.Row
    conn.execute("""CREATE TABLE IF NOT EXISTS task_restore_completions (
        evidence_digest TEXT PRIMARY KEY, task_id INTEGER NOT NULL,
        event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
        envelope_json TEXT NOT NULL, detail_json TEXT NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS task_restore_completions_task ON task_restore_completions(task_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS task_restore_completions_key ON task_restore_completions(event_id,recipient)")
    for operation in ("UPDATE", "DELETE"):
        conn.execute(
            f"CREATE TRIGGER IF NOT EXISTS task_restore_completions_no_{operation.lower()} "
            f"BEFORE {operation} ON task_restore_completions "
            "BEGIN SELECT RAISE(ABORT, 'restore completion evidence is immutable'); END"
        )
    if conn.execute("SELECT 1 FROM live.sqlite_master WHERE name='task_restore_completions'").fetchone():
        conn.execute("INSERT OR IGNORE INTO main.task_restore_completions SELECT * FROM live.task_restore_completions")
    completed_audits: dict[int, list[dict]] = {}
    # The live audit table need not have a task_id index (old snapshots do
    # not). One primary-key ordered pass avoids one full scan per DONE task.
    for audit in conn.execute(
        "SELECT a.* FROM live.task_audit a JOIN live.task_inbox t ON t.task_id=a.task_id "
        "WHERE t.status='DONE' ORDER BY a.audit_id"
    ):
        completed_audits.setdefault(audit["task_id"], []).append(dict(audit))
    for row in conn.execute("SELECT * FROM live.task_inbox WHERE status='DONE'").fetchall():
        audits = completed_audits.pop(row["task_id"], [])
        detail = json.dumps({"task": dict(row), "audit": audits}, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(detail.encode("utf-8")).hexdigest()
        conn.execute(
            "INSERT OR IGNORE INTO task_restore_completions VALUES(?,?,?,?,?,?)",
            (digest, row["task_id"], row["event_id"], row["recipient"], row["envelope_json"], detail),
        )
    for proof in conn.execute("SELECT * FROM task_restore_completions").fetchall():
        completed = json.loads(proof["detail_json"])["task"]
        if (hashlib.sha256(proof["detail_json"].encode("utf-8")).hexdigest() != proof["evidence_digest"]
                or completed["status"] != "DONE"
                or any(completed[key] != proof[key] for key in ("task_id", "event_id", "recipient", "envelope_json"))):
            raise ValueError("invalid retained completion evidence")
    for task in conn.execute("SELECT * FROM main.task_inbox WHERE status IN ('READY','CLAIMED')").fetchall():
        evidence = conn.execute(
            "SELECT * FROM task_restore_completions WHERE task_id=? OR (event_id=? AND recipient=?)",
            (task["task_id"], task["event_id"], task["recipient"]),
        ).fetchall()
        if not evidence:
            continue
        if not actor or not actor.strip() or not reason or not reason.strip():
            raise ValueError("completion reconciliation requires an actor and reason")
        exact = same_workspace and all(
            all(proof[key] == task[key] for key in ("task_id", "event_id", "recipient", "envelope_json"))
            for proof in evidence
        )
        if not exact and (preserve_live_done or allow_completed_replay):
            raise ValueError("ambiguous completed work identity; explicit identity reconciliation is required")
        status = "DONE" if preserve_live_done else task["status"] if allow_completed_replay else "QUARANTINE"
        operation = ("restore_preserve_live_done" if preserve_live_done else
                     "restore_allow_completed_replay" if allow_completed_replay else
                     "restore_quarantine_live_completed")
        fence = max([task["fence"]] + [json.loads(proof["detail_json"])["task"]["fence"] for proof in evidence]) + 1
        # CLAIMED snapshots are invalidated by _prepare_restored_inbox as well.
        # Clear them here even under the replay policy, preserving CHECKs.
        conn.execute(
            "UPDATE task_inbox SET status=?,owner=NULL,lease_until_ms=NULL,fence=? WHERE task_id=?",
            ("READY" if status == "CLAIMED" else status, fence, task["task_id"]),
        )
        conn.execute(
            "INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,?,?,?,?)",
            (task["task_id"], int(datetime.now(timezone.utc).timestamp() * 1000), actor, operation,
             json.dumps({"reason": reason, "exact_identity": exact,
                         "evidence": [proof["evidence_digest"] for proof in evidence]}, sort_keys=True)),
        )


def _preserve_live_inbox_sequence(
    live: Path, staged: Path, *, actor: str | None = None, reason: str | None = None,
    preserve_live_done: bool = False, allow_completed_replay: bool = False,
    same_workspace: bool = True,
) -> None:
    """Preserve issued IDs, fences and the live clock's rollback guard."""
    with closing(sqlite3.connect(staged)) as conn:
        conn.execute("ATTACH DATABASE ? AS live", (str(live),))
        with conn:
            live_tables = {row[0] for row in conn.execute("SELECT name FROM live.sqlite_master WHERE type='table'")}
            live_sample = None
            staged_sample = None
            if "task_clock_sample" in live_tables:
                conn.row_factory = sqlite3.Row
                live_sample = conn.execute("SELECT * FROM live.task_clock_sample WHERE id=1").fetchone()
                if conn.execute("SELECT 1 FROM main.sqlite_master WHERE name='task_clock_sample'").fetchone():
                    staged_sample = conn.execute("SELECT * FROM main.task_clock_sample WHERE id=1").fetchone()
            def generation(sample):
                return sample["recovery_generation"] if sample is not None and "recovery_generation" in sample.keys() else 0
            live_generation, staged_generation = generation(live_sample), generation(staged_sample)
            if not same_workspace:
                # Generations and monotonic samples are local clock domains.
                # A foreign snapshot must neither lower nor replace the
                # destination guard, including when that guard has no sample.
                for table in ("task_clock", "task_clock_sample"):
                    if conn.execute(
                        "SELECT 1 FROM main.sqlite_master WHERE type='table' AND name=?", (table,),
                    ).fetchone():
                        conn.execute(f"DELETE FROM main.{table}")
            # A deliberate operator recovery can lower the watermark. Keep its
            # accepted clock and generation together; MAX applies only within
            # the same generation, not across an accepted clock correction.
            use_live = live_sample is not None and (not same_workspace or live_generation >= staged_generation)
            if use_live:
                conn.execute("CREATE TABLE IF NOT EXISTS main.task_clock_sample "
                             "(id INTEGER PRIMARY KEY CHECK(id=1), wall REAL NOT NULL, mono REAL NOT NULL)")
                columns = {row[1] for row in conn.execute("PRAGMA main.table_info(task_clock_sample)")}
                for name, ddl in (("boot_id", "TEXT"), ("recovery_generation", "INTEGER NOT NULL DEFAULT 0")):
                    if name not in columns:
                        conn.execute(f"ALTER TABLE main.task_clock_sample ADD COLUMN {name} {ddl}")
                conn.execute(
                    "INSERT INTO main.task_clock_sample(id,wall,mono,boot_id,recovery_generation) VALUES(1,?,?,?,?) "
                    "ON CONFLICT(id) DO UPDATE SET wall=excluded.wall,mono=excluded.mono,"
                    "boot_id=excluded.boot_id,recovery_generation=excluded.recovery_generation",
                    (live_sample["wall"], live_sample["mono"],
                     live_sample["boot_id"] if "boot_id" in live_sample.keys() else None, live_generation),
                )
            if conn.execute(
                "SELECT 1 FROM live.sqlite_master WHERE type='table' AND name='task_clock'"
            ).fetchone():
                # Older/unused snapshots need not have a clock table or row.
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS main.task_clock "
                    "(id INTEGER PRIMARY KEY CHECK(id=1), high_water_ms INTEGER NOT NULL)"
                )
                merge = ("excluded.high_water_ms" if not same_workspace or live_generation > staged_generation
                         else "high_water_ms" if live_generation < staged_generation
                         else "MAX(high_water_ms,excluded.high_water_ms)")
                conn.execute(
                    "INSERT INTO main.task_clock SELECT id,high_water_ms FROM live.task_clock WHERE id=1 "
                    f"ON CONFLICT(id) DO UPDATE SET high_water_ms={merge}"
                )
            # A later snapshot can reinstate an ID removed by an earlier
            # restore. Retain its issued fence even while no task row exists.
            # This is restore metadata, seeded lazily for older snapshots.
            conn.execute("""CREATE TABLE IF NOT EXISTS main.task_restore_fences (
                task_id INTEGER PRIMARY KEY CHECK(task_id > 0),
                fence INTEGER NOT NULL CHECK(typeof(fence)='integer' AND fence >= 0))""")
            conn.execute(
                "CREATE TRIGGER IF NOT EXISTS main.task_restore_fences_no_delete "
                "BEFORE DELETE ON task_restore_fences "
                "BEGIN SELECT RAISE(ABORT, 'restore fence history is retained'); END"
            )
            conn.execute(
                "CREATE TRIGGER IF NOT EXISTS main.task_restore_fences_no_lower "
                "BEFORE UPDATE ON task_restore_fences "
                "WHEN NEW.task_id != OLD.task_id OR NEW.fence < OLD.fence "
                "BEGIN SELECT RAISE(ABORT, 'restore fence history is monotonic'); END"
            )
            sources = ["live.task_inbox", "main.task_inbox"]
            if "task_restore_fences" in live_tables:
                sources.append("live.task_restore_fences")
            for source in sources:
                conn.execute(
                    f"INSERT INTO main.task_restore_fences(task_id,fence) "
                    f"SELECT task_id,fence FROM {source} WHERE 1 "
                    "ON CONFLICT(task_id) DO UPDATE SET fence=MAX(fence,excluded.fence)"
                )
            conn.execute(
                "UPDATE main.task_inbox SET fence=MAX(fence, "
                "(SELECT fence FROM main.task_restore_fences WHERE task_id=main.task_inbox.task_id))"
            )
            for name in ("task_inbox", "task_audit"):
                high = conn.execute(
                    "SELECT MAX(COALESCE((SELECT seq FROM live.sqlite_sequence WHERE name=?),0), "
                    "COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name=?),0))", (name, name),
                ).fetchone()[0]
                if conn.execute("UPDATE sqlite_sequence SET seq=? WHERE name=?", (high, name)).rowcount == 0:
                    conn.execute("INSERT INTO sqlite_sequence(name, seq) VALUES(?, ?)", (name, high))
            _reconcile_live_completions(
                conn, actor=actor, reason=reason, preserve_live_done=preserve_live_done,
                allow_completed_replay=allow_completed_replay, same_workspace=same_workspace,
            )
    with staged.open("r+b") as stream:
        os.fsync(stream.fileno())


def _quarantine_runner_checkpoints(workspace: Path, journal: dict) -> dict:
    """Invalidate old outcomes before either database is replaced."""
    from agentbus.wake_mailbox import ensure_directory, write_synced_json

    state = workspace / ".agentbus"
    roots = set((state / "runs").glob("*"))
    for registration in (state / "runner-checkpoint-roots").glob("*.json"):
        entry = json.loads(registration.read_text(encoding="utf-8"))
        path = Path(entry["path"])
        if not path.is_absolute() or path.name != entry["runner_id"]:
            raise ValueError("invalid runner checkpoint root registration")
        roots.add(path)
    checkpoints = []
    for root in sorted(roots):
        for checkpoint in sorted(root.glob("*/turn.json")):
            if checkpoint.is_symlink() or not checkpoint.resolve().is_relative_to(workspace):
                raise ValueError("external/aliased runner checkpoints require explicit reconciliation before restore")
            checkpoints.append(checkpoint)
    if not checkpoints:
        return journal
    quarantine = _checkpoint_quarantine_dir(state)
    # Discovery only globs "runner-checkpoints-*", so an interrupted staging
    # allocation can never be mistaken for an archive with moved checkpoints.
    staging = Path(tempfile.mkdtemp(prefix=_CHECKPOINT_STAGING_PREFIX, dir=quarantine))
    ensure_directory(staging)
    for index, checkpoint in enumerate(checkpoints):
        write_synced_json(staging / f"owner-{index}.json", {"path": str(checkpoint)})
    write_synced_json(staging / "manifest.json", {
        "paths": [{"path": str(p), "sha256": _digest(p)} for p in checkpoints],
    })
    _fsync_directory(staging)
    archive = quarantine / ("runner-checkpoints-" + staging.name.removeprefix(_CHECKPOINT_STAGING_PREFIX))
    _publish_checkpoint_archive(staging, archive)
    _fsync_directory(quarantine)
    # Recovery must know the archive before the first rename. A rollback must
    # restore these outcomes, not silently allow their actions to run again.
    journal = {**journal, "runner_checkpoint_archive": str(archive)}
    _write_restore_journal(state, journal)
    for index, checkpoint in enumerate(checkpoints):
        destination = archive / str(index) / "turn.json"
        ensure_directory(destination.parent)
        os.replace(checkpoint, destination)
        with destination.open("r+b") as stream:
            os.fsync(stream.fileno())
        _fsync_directory(destination.parent)
        _fsync_directory(checkpoint.parent)
    return journal


_CHECKPOINT_STAGING_PREFIX = ".staging-runner-checkpoints-"


def _publish_checkpoint_archive(staging: Path, archive: Path) -> None:
    # POSIX rename silently replaces an empty destination directory.
    if os.path.lexists(archive):
        raise FileExistsError(f"runner checkpoint archive already exists: {archive}")
    os.rename(staging, archive)


def _restore_runner_checkpoints(workspace: Path, journal: dict) -> None:
    from agentbus.wake_mailbox import ensure_directory

    name = journal.get("runner_checkpoint_archive")
    if not name:
        return
    archive = Path(name)
    if not archive.resolve().is_relative_to(workspace / ".agentbus/quarantine"):
        raise ValueError("invalid runner checkpoint archive")
    manifest = json.loads((archive / "manifest.json").read_text(encoding="utf-8"))
    for index, entry in enumerate(manifest["paths"]):
        target = Path(entry["path"])
        if target.name != "turn.json" or not target.resolve().is_relative_to(workspace):
            raise ValueError("invalid archived runner checkpoint path")
        source = archive / str(index) / "turn.json"
        if source.exists():
            if source.is_symlink() or _digest(source) != entry["sha256"]:
                raise ValueError("invalid archived runner checkpoint digest")
            if target.exists() and _digest(target) != entry["sha256"]:
                raise ValueError("conflicting runner checkpoint during rollback")
            ensure_directory(target.parent)
            os.replace(source, target)
        if not target.is_file() or target.is_symlink() or _digest(target) != entry["sha256"]:
            raise ValueError("runner checkpoint rollback incomplete")
        with target.open("r+b") as stream:
            os.fsync(stream.fileno())
        _fsync_directory(target.parent)
        if source.parent.exists():
            _fsync_directory(source.parent)


def _checkpoint_quarantine_dir(state: Path) -> Path:
    from agentbus.wake_mailbox import ensure_directory

    directory = state / "quarantine"
    ensure_directory(directory)
    return directory


def _completed_resume(workspace: Path, wait, journal: dict) -> bool:
    """Find a bound completed turn; event IDs alone do not identify a wait."""
    from agentbus.runner.loop import _wake_digest
    from agentbus.runner.types import WakeEnvelope

    state = workspace / ".agentbus"
    workspace_id = (state / "workspace_id").read_text(encoding="utf-8").strip()
    roots = set((state / "runs").glob("*"))
    for registration in (state / "runner-checkpoint-roots").glob("*.json"):
        entry = json.loads(registration.read_text(encoding="utf-8"))
        root = Path(entry["path"])
        if not root.is_absolute() or root.name != entry["runner_id"]:
            raise ValueError("invalid runner checkpoint root registration")
        roots.add(root)
    candidates = [(p, None) for root in roots for p in root.glob("*/turn.json")]
    archives = set((state / "quarantine").glob("runner-checkpoints-*"))
    referenced = None
    if journal.get("runner_checkpoint_archive"):
        referenced = Path(journal["runner_checkpoint_archive"])
        archives.add(referenced)
    for archive in archives:
        if archive.is_symlink() or not archive.resolve().is_relative_to(state / "quarantine"):
            raise ValueError("invalid runner checkpoint archive")
        manifest_path = archive / "manifest.json"
        if not manifest_path.exists() and not manifest_path.is_symlink():
            # The journal records an archive before any checkpoint moves, so a
            # referenced archive may hold moved evidence even when it looks empty.
            # An unreferenced allocation without checkpoint entries is an
            # interrupted pre-manifest allocation from which nothing moved.
            journaled = referenced is not None and archive.resolve() == referenced.resolve()
            if journaled or any(entry.is_dir() or entry.name == "turn.json"
                                for entry in archive.iterdir()):
                raise ValueError(f"runner checkpoint archive is missing its manifest: {archive}")
            continue
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for index, entry in enumerate(manifest["paths"]):
            candidates.append((archive / str(index) / "turn.json", entry["sha256"]))
    for path, digest in candidates:
        if not path.exists():
            continue
        if path.is_symlink() or not path.resolve().is_relative_to(workspace):
            raise ValueError("invalid runner checkpoint path")
        if digest is not None and _digest(path) != digest:
            raise ValueError("invalid archived runner checkpoint digest")
        try:
            saved = json.loads(path.read_text(encoding="utf-8"))
            wake = WakeEnvelope(**saved["wake"])
            result = saved["result"]
            raw = wake.raw if isinstance(wake.raw, dict) else {}
            payload = wake.payload if isinstance(wake.payload, dict) else {}
            action = payload.get("action")
            action = action if isinstance(action, dict) else {}
            resume = payload.get("resume")
            resume = resume if isinstance(resume, dict) else {}
            nested = raw.get("wake")
            nested = nested if isinstance(nested, dict) else {}
            nested_payload = nested.get("payload")
            nested_payload = nested_payload if isinstance(nested_payload, dict) else {}
            nested_resume = nested_payload.get("resume")
            nested_resume = nested_resume if isinstance(nested_resume, dict) else {}
            if (saved.get("workspace_id") == workspace_id
                    and saved.get("runner_id") == wait.runner_id
                    and type(wake.event_id) is int and wake.event_id == wait.resume_event_id
                    and wait.wait_id in (raw.get("wait_id"), action.get("wait_id"), resume.get("wait_id"),
                                         nested.get("wait_id"), nested_resume.get("wait_id"))
                    and saved.get("wake_digest") == _wake_digest(wake)
                    and isinstance(result, dict) and isinstance(result.get("summary"), str)
                    and result.get("status") in {"ok", "error", "suspended"}):
                if result["status"] == "suspended":
                    from agentbus.runner.wait_store import WaitStore

                    detail = result.get("detail")
                    await_data = detail.get("await") if isinstance(detail, dict) else None
                    child_id = await_data.get("wait_id") if isinstance(await_data, dict) else None
                    if not isinstance(child_id, str):
                        continue
                    child = WaitStore(workspace).load(child_id)
                    if child is None or child.runner_id != wait.runner_id or child.origin_event_id != wake.event_id:
                        continue
                return True
        except (KeyError, TypeError, ValueError, RecursionError):
            continue
    return False


def _reconcile_restored_waits(workspace: Path, connection: sqlite3.Connection, *, journal: dict) -> None:
    """Reopen resume records erased by restoring an older event snapshot."""
    from agentbus.runner.wait_store import WaitStore
    from agentbus.wake_mailbox import write_synced_json
    from agentbus.wake_queue import _resume_lock

    waits = WaitStore(workspace)
    if not waits.waits_dir.is_dir():
        return
    latest = connection.execute("SELECT COALESCE(MAX(event_id), 0) FROM events").fetchone()[0]
    has_retirements = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_resume_retirement'").fetchone() is not None
    retirement_columns = {row[1] for row in connection.execute("PRAGMA table_info(task_resume_retirement)")} if has_retirements else set()
    try:
        retirement_workspace_id = (workspace / ".agentbus" / "workspace_id").read_text(encoding="utf-8").strip()
    except OSError:
        retirement_workspace_id = ""
    for wait in waits.list_waits(status=None):
        try:
            path = waits.path_for(wait.wait_id)
        except ValueError:
            continue
        with _resume_lock(path, suffix=".lock"):
            current = waits.load(wait.wait_id)
            if current is None:
                continue
            changed = False
            if current.status in ("fulfilled", "timeout", "fulfilling") and current.resume_event_id is not None:
                row = connection.execute(
                    "SELECT producer_id, payload FROM events WHERE event_id=?", (current.resume_event_id,)
                ).fetchone()
                exists = False
                if row is not None:
                    try:
                        payload = json.loads(row[1])
                        resume = payload.get("resume") if isinstance(payload, dict) else None
                        exists = (row[0] == "agentbus" and isinstance(payload, dict)
                                  and payload.get("to") == current.producer_id
                                  and isinstance(resume, dict)
                                  and resume.get("wait_id") == current.wait_id
                                  and resume.get("chain_key") == current.chain_key
                                  and resume.get("origin_event_id") == current.origin_event_id
                                  and (current.fulfilled_by is None
                                       or resume.get("fulfilled_by") == current.fulfilled_by))
                    except (TypeError, ValueError):
                        pass
                retired = bool(retirement_workspace_id) and "workspace_id" in retirement_columns and connection.execute(
                    "SELECT 1 FROM task_resume_retirement WHERE event_id=? AND recipient=? AND wait_id=? AND workspace_id=?",
                    (current.resume_event_id, current.producer_id, current.wait_id, retirement_workspace_id),
                ).fetchone() is not None
                queued = False
                if not exists and not retired and journal.get("inbox_path"):
                    try:
                        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('inbox_outbox', 'inbox_outbox_destinations')")}
                        source = connection.execute(
                            "SELECT o.envelope_digest,o.envelope_json FROM inbox_outbox o "
                            "JOIN inbox_outbox_destinations d USING(event_id,recipient) "
                            "WHERE o.event_id=? AND o.recipient=? AND o.state='DELIVERED' AND d.inbox_path=?",
                            (current.resume_event_id, current.producer_id, journal["inbox_path"]),
                        ).fetchone() if {'inbox_outbox', 'inbox_outbox_destinations'} <= tables else None
                        delivered = source or (connection.execute(
                            "SELECT 1 FROM inbox_outbox WHERE event_id=? AND recipient=? AND state='DELIVERED'",
                            (current.resume_event_id, current.producer_id),
                        ).fetchone() if 'inbox_outbox' in tables else None)
                        with closing(_connect(Path(journal["inbox_path"]), readonly=True)) as inbox:
                            columns = {row[1] for row in inbox.execute("PRAGMA table_info(task_inbox)")}
                            target = "target_runner" if "target_runner" in columns else "NULL"
                            receipt = inbox.execute(
                                f"SELECT envelope_json,{target} FROM task_inbox WHERE event_id=? AND recipient=? AND status IN ('READY','QUARANTINE','POISON_QUARANTINE','DONE')",
                                (current.resume_event_id, current.producer_id),
                            ).fetchone()
                        if receipt and ((not delivered) or (source and source[0] == hashlib.sha256(receipt[0].encode("utf-8")).hexdigest() and (source[1] is None or source[1] == receipt[0]))):
                            envelope = json.loads(receipt[0])
                            payload = envelope.get("payload", {})
                            resume = payload.get("resume", {})
                            try:
                                causation = int(current.chain_key)
                            except (TypeError, ValueError):
                                causation = current.origin_event_id
                            from agentbus.runner.wait_store import build_resume_payload

                            direct = (not source and envelope.get("source") == "resume"
                                      and envelope.get("topic") == "okf/handoff"
                                      and receipt[1] == (current.runner_id or current.producer_id)
                                      and envelope.get("causation_id") == causation
                                      and current.fulfilled_by is not None
                                      and payload == build_resume_payload(
                                          current, fulfilled_by=current.fulfilled_by,
                                          status=current.claim_resume_status, reason=current.claim_reason))
                            queued = ((direct or (bool(source) and envelope.get("producer_id") == "agentbus"))
                                      and payload.get("to") == current.producer_id
                                      and resume.get("wait_id") == current.wait_id and resume.get("chain_key") == current.chain_key
                                      and resume.get("origin_event_id") == current.origin_event_id
                                      and ((source and current.fulfilled_by is None) or resume.get("fulfilled_by") == current.fulfilled_by))
                    except (TypeError, ValueError, AttributeError):
                        queued = False
                completed = not exists and (retired or _completed_resume(workspace, current, journal))
                if completed and current.status == "fulfilling":
                    current.status = "timeout" if current.claim_resume_status == "timeout" else "fulfilled"
                    current.resume_published = True
                    current.intake_delivered = True
                    changed = True
                elif not exists and not completed and not queued:
                    current.status = "pending"
                    current.fulfilled_by = None
                    current.claim_resume_status = ""
                    current.claim_reason = ""
                    current.resume_event_id = None
                    current.resume_published = False
                    current.intake_delivered = False
                    changed = True
            if current.status == "pending" and current.scan_from_event_id is not None and current.scan_from_event_id > latest:
                current.scan_from_event_id = latest
                changed = True
            if current.scan_cursor > latest:
                current.scan_cursor = latest
                changed = True
            if changed:
                write_synced_json(path, current.to_dict())
    if waits.get_cursor() > latest:
        write_synced_json(waits.cursor_path, {"last_seen_event_id": latest})


def _reconcile_runner_checkpoints(workspace: Path, journal: dict) -> None:
    """Project only exact restored event outcomes; keep the archive as evidence."""
    from agentbus.runner.intake import _payload_fields
    from agentbus.runner.loop import _wake_digest
    from agentbus.runner.types import WakeEnvelope
    from agentbus.store import EventStore
    from agentbus.wake_mailbox import write_synced_json

    with closing(_connect(workspace / ".agentbus/events.db")) as connection:
        _reconcile_restored_waits(workspace, connection, journal=journal)
    name = journal.get("runner_checkpoint_archive")
    if not name:
        return
    archive = Path(name)
    if archive.is_symlink() or not archive.resolve().is_relative_to(workspace / ".agentbus/quarantine"):
        raise ValueError("invalid runner checkpoint archive")
    manifest = json.loads((archive / "manifest.json").read_text(encoding="utf-8"))
    workspace_id = (workspace / ".agentbus/workspace_id").read_text(encoding="utf-8").strip()
    # Do not open EventStore while holding exclusive restore exclusion.
    with closing(_connect(workspace / ".agentbus/events.db")) as connection:
        connection.row_factory = sqlite3.Row
        has_artifacts = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='artifacts'"
        ).fetchone() is not None
        for index, entry in enumerate(manifest["paths"]):
            source = archive / str(index) / "turn.json"
            if not source.exists():
                continue
            if source.is_symlink() or _digest(source) != entry["sha256"]:
                raise ValueError("invalid archived runner checkpoint digest")
            target = Path(entry["path"])
            if (target.name != "turn.json" or target.is_symlink()
                    or not target.resolve().is_relative_to(workspace)):
                raise ValueError("invalid archived runner checkpoint path")
            try:
                saved = json.loads(source.read_text(encoding="utf-8"))
                wake = WakeEnvelope(**saved["wake"])
                row = connection.execute("SELECT * FROM events WHERE event_id=?", (wake.event_id,)).fetchone()
                if row is None or saved.get("workspace_id") != workspace_id:
                    continue
                event = EventStore._row_to_event(row)
                payload = event.payload if isinstance(event.payload, dict) else {}
                if has_artifacts and isinstance(event.payload, dict):
                    artifact_rows = connection.execute(
                        "SELECT type, name, content_blob FROM artifacts "
                        "WHERE event_id=? ORDER BY id ASC",
                        (event.event_id,),
                    ).fetchall()
                    if artifact_rows:
                        # Event rows store payloads without artifacts, but the
                        # checkpoint digest binds the hydrated form runners
                        # observed. Restore it before any header/digest match.
                        payload = {**event.payload, "artifacts": [
                            {"type": r["type"], "name": r["name"],
                             "content": r["content_blob"]}
                            for r in artifact_rows
                        ]}
                frm, to, summary = _payload_fields(payload)
                restored = WakeEnvelope(
                    event_id=event.event_id, topic=event.topic,
                    from_agent=frm or event.producer_id, to=to, summary=summary,
                    payload=payload, causation_id=event.causation_id,
                    trace_id=event.trace_id, source="restore:store",
                    raw={"event": event.to_dict()},
                )
                if (saved.get("runner_id") != target.parent.parent.name
                        or saved.get("wake_digest") != _wake_digest(wake)
                        or saved["wake_digest"] != _wake_digest(restored)):
                    continue
            except (KeyError, TypeError, ValueError, RecursionError):
                # Unbound legacy or malformed outcomes stay quarantined.
                continue
            if target.exists() and _digest(target) != entry["sha256"]:
                raise ValueError("conflicting runner checkpoint during reconciliation")
            write_synced_json(target, saved)
            result = saved.get("result", {})
            if (isinstance(result, dict) and not result.get("suppress_ack")
                    and result.get("status") != "skipped"):
                # Producer identity belongs to runner configuration, so the
                # runner checks for a surviving ACK before replaying this.
                write_synced_json(target.with_name("restore-ack.json"), {"event_id": wake.event_id})


def restore_paired_databases(
    workspace: Path, inbox_path: Path, snapshot_path: Path, *, actor: str, reason: str,
    keep_previous: bool = False, allow_cross_workspace_restore: bool = False,
    quarantine_active: bool = False, preserve_live_done: bool = False,
    allow_completed_replay: bool = False,
) -> str:
    """Install a snapshot under exclusive workspace exclusion with a recovery journal."""
    _require_restore_durability()
    if preserve_live_done and allow_completed_replay:
        raise ValueError("preserve_live_done and allow_completed_replay are mutually exclusive")
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    workspace = Path(workspace).resolve(strict=True)
    _require_unambiguous_restore_domain(workspace)
    fd = acquire_exclusive_restore_lock(workspace)
    owned_staging: tuple[Path, ...] = ()
    try:
        events, inbox, manifest = _validate_restore_preflight(
            workspace, inbox_path, snapshot_path, actor=actor, reason=reason,
            allow_cross_workspace_restore=allow_cross_workspace_restore,
        )
        try:
            live_workspace_id = (workspace / ".agentbus" / "workspace_id").read_text(encoding="utf-8").strip()
        except OSError:
            live_workspace_id = None
        same_workspace = bool(live_workspace_id and manifest.get("workspace_id") == live_workspace_id)
        state = workspace / ".agentbus"
        # Install at the canonical name: replacing an accepted in-workspace
        # alias leaves a regular database that EventStore can open.
        canonical_events = state / "events.db"
        staged = _restore_paths(canonical_events, inbox)
        for path in staged:
            if any(Path(str(path) + suffix).exists() or Path(str(path) + suffix).is_symlink()
                   for suffix in ("", "-wal", "-shm", "-journal")):
                raise ValueError(f"restore staging file already exists: {path}")
        for path in (events, inbox):
            _checkpoint_live_database(path)
        if not same_workspace:
            with closing(_connect(events)) as live_conn:
                has_retirements = live_conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_resume_retirement'").fetchone()
                if has_retirements and live_conn.execute("SELECT 1 FROM task_resume_retirement LIMIT 1").fetchone():
                    raise ValueError("cross-workspace restore would discard local resume retirements")
        _validate_prune_horizon(events, inbox, Path(snapshot_path).resolve(strict=True))
        _validate_restore_inbox_mode(Path(snapshot_path).resolve(strict=True) / "inbox.db.bak", inbox)
        journal = {"state": "INITIALIZED", "inbox_path": str(inbox),
                   "staging_version": 1,
                   "owned_staging": dict(zip(("events.db", "inbox.db"), map(str, staged), strict=True)),
                   "keep_previous": keep_previous, "generation": manifest["snapshot_generation_id"],
                   "preserve_live_done": preserve_live_done, "allow_completed_replay": allow_completed_replay}
        _validated_restore_staging(state, journal)
        _write_restore_journal(state, journal)
        owned_staging = staged
        journal = _advance_restore_journal(state, journal, "ROLLBACK_STAGING")
        rollback = _stage_rollback_pair(state, events, inbox)
        journal = {**journal, "rollback_digests": {
            name: _digest(rollback / name) for name in ("events.db", "inbox.db")
        }}
        journal = _advance_restore_journal(state, journal, "ROLLBACK_DURABLE")
        snapshot = Path(snapshot_path).resolve(strict=True)
        for name, target in zip(("events.db", "inbox.db"), staged, strict=True):
            _copy_restore_file(snapshot / (name + ".bak"), target)
            if _digest(target) != manifest["checksums"][name]:
                raise ValueError("snapshot changed during restore")
        _validate_prune_horizon(events, inbox, snapshot, staged=staged)
        _preserve_live_event_state(events, staged[0])
        _preserve_live_inbox_sequence(
            inbox, staged[1], actor=actor, reason=reason,
            preserve_live_done=preserve_live_done, allow_completed_replay=allow_completed_replay,
            same_workspace=same_workspace,
        )
        _prepare_restored_inbox(staged[1], actor=actor, reason=reason,
                                snapshot_timestamp=manifest["backup_timestamp"],
                                quarantine_active=quarantine_active)
        for path in staged:
            _check_standalone_database(path)
        journal = {**journal, "staged_digests": [_digest(path) for path in staged]}
        journal = _advance_restore_journal(state, journal, "RESTORE_STAGED")
        journal = _quarantine_runner_checkpoints(workspace, journal)
        journal = _advance_restore_journal(state, journal, "SWAPPING")
        for source, target in zip(staged, (canonical_events, inbox), strict=True):
            os.replace(source, target)
            _fsync_directory(target.parent)
        for path in (canonical_events, inbox):
            _check_standalone_database(path)
        journal = _advance_restore_journal(state, journal, "SWAPPED")
        _reconcile_runner_checkpoints(workspace, journal)
        journal = _advance_restore_journal(state, journal, "CLEANUP")
        _cleanup_restore_artifacts(state, journal, staged)
        owned_staging = ()
        return manifest["snapshot_generation_id"]
    finally:
        try:
            _remove_restore_staging(owned_staging)
        finally:
            release_restore_lock(fd)


def _mark_restore_corrupt(state: Path, reason: str, journal: object, errors: list[str]) -> None:
    from agentbus.restore_lock import DatabaseInconsistentError

    marker = state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"
    data = {"timestamp": datetime.now(timezone.utc).isoformat(), "reason": reason,
            "journal": journal, "errors": errors}
    fd, name = tempfile.mkstemp(prefix=".restore-corrupt-", dir=state)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, marker)
        _fsync_directory(state)
    finally:
        temporary.unlink(missing_ok=True)
    raise DatabaseInconsistentError(
        "manual intervention required: database corruption detected during restore recovery"
    )


def _require_restore_durability() -> None:
    if sys.platform == "win32":
        raise OSError(
            errno.ENOTSUP,
            "Windows paired restore is disabled: durable swap/journal/rollback ordering "
            "is not established. Preserve any restore journal and rollback copies "
            "for manual recovery; directory flush success is not power-loss proof.",
        )


def _require_unambiguous_restore_domain(workspace: Path) -> None:
    # A parent inbox may have opened under an ancestor's lifetime lock before
    # this nested workspace existed. Without an explicit domain-migration
    # protocol, the new child's mutex cannot exclude that existing handle.
    if any((parent / ".agentbus").is_dir() for parent in workspace.parents):
        raise ValueError("nested workspace restore requires explicit restore lock domain reconciliation")


def _installed_digests(journal: dict, *, rollback: bool) -> list[str]:
    """Return the role-ordered digests a post-swap journal promises are installed."""
    if rollback:
        digests = journal.get("rollback_digests")
        if not isinstance(digests, dict) or set(digests) != {"events.db", "inbox.db"}:
            raise ValueError("missing role-bound rollback digests")
        expected = [digests["events.db"], digests["inbox.db"]]
    else:
        expected = journal.get("staged_digests")
        if not isinstance(expected, list) or len(expected) != 2:
            raise ValueError("missing role-bound staged digests")
    if any(not isinstance(value, str) or len(value) != 64 for value in expected):
        raise ValueError("invalid role-bound installed digests")
    return expected


def _verify_installed_pair(events: Path, inbox: Path, expected: list[str]) -> None:
    for live, digest in zip((events, inbox), expected, strict=True):
        _check_standalone_database(live)
        if _digest(live) != digest:
            raise ValueError(f"installed digest mismatch for {live.name}")


def _finish_prune(state: Path, events: Path, inbox: Path, journal: dict) -> None:
    horizon, ids, keys = (journal.get(k) for k in ("target_horizon", "task_ids", "outbox_keys"))
    if (not isinstance(horizon, list) or len(horizon) != 3
            or any(type(v) is not int or v < 0 for v in horizon)
            or not isinstance(ids, list) or any(type(v) is not int or v <= 0 for v in ids)
            or not isinstance(keys, list) or len(keys) != len(ids)
            or any(not isinstance(k, list) or len(k) != 2 or type(k[0]) is not int
                   or k[0] <= 0 or not isinstance(k[1], str) or not k[1] for k in keys)):
        raise ValueError("invalid prune journal")
    digests = journal.get("receipt_digests")
    if digests is not None and (not isinstance(digests, list) or len(digests) != len(ids)
                                or any(not isinstance(d, str) or len(d) != 64 for d in digests)):
        raise ValueError("invalid prune journal receipt digests")
    key_set = {(event_id, recipient) for event_id, recipient in keys}
    retired = journal.get("retired_resumes", [])
    if not isinstance(retired, list) or any(
        not isinstance(item, dict) or set(item) != {"event_id", "recipient", "wait_id"}
        or type(item["event_id"]) is not int or not isinstance(item["recipient"], str)
        or not isinstance(item["wait_id"], str) or not item["wait_id"]
        or (item["event_id"], item["recipient"]) not in key_set for item in retired
    ):
        raise ValueError("invalid prune journal retired resumes")
    # Validate all journal targets before either durable horizon is advanced.
    missing_tasks = set()
    with closing(_connect(inbox, readonly=True)) as conn:
        for task_id, (event_id, recipient), digest in zip(
            ids, keys, digests if digests is not None else [None] * len(ids), strict=True
        ):
            row = conn.execute("SELECT event_id,recipient,status FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                missing_tasks.add(task_id)
            elif row[:2] != (event_id, recipient) or row[2] not in ("DONE", "CANCELLED"):
                raise ValueError("prune journal task changed")
            if row is not None and digests is not None:
                envelope = conn.execute("SELECT envelope_json FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()[0]
                if hashlib.sha256(envelope.encode("utf-8")).hexdigest() != digest:
                    raise ValueError("prune journal receipt changed")
            if conn.execute("SELECT 1 FROM task_audit WHERE task_id=? AND (operation IN ('clock_recover','restore','redrive','legacy_resume_target') OR operation LIKE 'restore_%')", (task_id,)).fetchone():
                raise ValueError("prune journal task has protected audit")
    if missing_tasks and any(
        actual < target
        for saved in (_inbox_prune_horizon(events, inbox), _prune_horizon(inbox))
        for actual, target in zip(saved, horizon, strict=True)
    ):
        raise ValueError("prune journal task missing without committed horizons")
    if keys:
        # Bind recovery to its durable delivery destination, not the inbox
        # that happened to start. Both source rows disappear in one commit.
        with closing(_connect(events, readonly=True)) as conn:
            for task_id, key in zip(ids, keys, strict=True):
                outbox = conn.execute(
                    "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient=?", key,
                ).fetchall()
                destinations = conn.execute(
                    "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?", key,
                ).fetchall()
                if not outbox and not destinations and task_id in missing_tasks:
                    continue
                if outbox != [("DELIVERED",)] or destinations != [(str(inbox),)]:
                    raise ValueError("prune journal delivery does not match its inbox destination")
    if retired:
        from agentbus.workspace_identity import ensure_workspace_id

        retirement_workspace_id = ensure_workspace_id(state.parent)
    else:
        retirement_workspace_id = None
    _advance_prune_horizon(events, inbox, *horizon)
    with closing(_connect(inbox)) as conn:
        conn.execute("PRAGMA synchronous=EXTRA")
        conn.execute("PRAGMA foreign_keys=ON")
        with conn:
            for task_id, (event_id, recipient) in zip(ids, keys, strict=True):
                row = conn.execute("SELECT event_id,recipient,status FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()
                if row is None:
                    continue
                if row[:2] != (event_id, recipient) or row[2] not in ("DONE", "CANCELLED"):
                    raise ValueError("prune journal task changed")
                if conn.execute("SELECT 1 FROM task_audit WHERE task_id=? AND (operation IN ('clock_recover','restore','redrive','legacy_resume_target') OR operation LIKE 'restore_%')", (task_id,)).fetchone():
                    raise ValueError("prune journal task has protected audit")
                conn.execute("DELETE FROM task_audit WHERE task_id=?", (task_id,))
                conn.execute("DELETE FROM task_inbox WHERE task_id=?", (task_id,))
    with closing(_connect(events)) as conn:
        conn.execute("PRAGMA synchronous=EXTRA")
        with conn:
            conn.execute("CREATE TABLE IF NOT EXISTS task_resume_retirement (event_id INTEGER NOT NULL, recipient TEXT NOT NULL, wait_id TEXT NOT NULL, prune_generation INTEGER NOT NULL, PRIMARY KEY (event_id, recipient))")
            if "workspace_id" not in {row[1] for row in conn.execute("PRAGMA table_info(task_resume_retirement)")}:
                conn.execute("ALTER TABLE task_resume_retirement ADD COLUMN workspace_id TEXT")
            for item in retired:
                conn.execute("INSERT OR REPLACE INTO task_resume_retirement (event_id, recipient, wait_id, prune_generation, workspace_id) VALUES (?, ?, ?, ?, ?)",
                             (item["event_id"], item["recipient"], item["wait_id"], horizon[2], retirement_workspace_id))
            for event_id, recipient in keys:
                cur = conn.execute("DELETE FROM inbox_outbox WHERE event_id=? AND recipient=? AND state='DELIVERED' AND NOT EXISTS (SELECT 1 FROM inbox_outbox_adoption WHERE event_id=? AND recipient=?)", (event_id, recipient, event_id, recipient))
                if cur.rowcount:
                    conn.execute("DELETE FROM inbox_outbox_destinations WHERE event_id=? AND recipient=? AND inbox_path=?", (event_id, recipient, str(inbox)))
                    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_sla_cleared'").fetchone():
                        conn.execute("DELETE FROM inbox_outbox_sla_cleared WHERE event_id=? AND NOT EXISTS (SELECT 1 FROM inbox_outbox WHERE event_id=?)", (event_id, event_id))
    (state / "restore_journal.json").unlink()
    _fsync_directory(state)


def prune_terminal_tasks(workspace: Path, inbox_path: Path, cutoff_ms: int, *, dry_run: bool = False) -> dict:
    """Prune old, unprotected terminal tasks under the paired restore fence."""
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock, require_inbox_workspace
    from agentbus.state_directory import require_state_directory

    if type(cutoff_ms) is not int or cutoff_ms < 0:
        raise ValueError("invalid prune cutoff")
    _require_restore_durability()
    workspace = Path(workspace).resolve(strict=True)
    _require_unambiguous_restore_domain(workspace)
    require_state_directory(workspace)
    raw_events = workspace / ".agentbus" / "events.db"
    raw_inbox = Path(os.path.abspath(inbox_path))
    events = raw_events.resolve(strict=True)
    inbox = raw_inbox.resolve(strict=True)
    require_inbox_workspace(events, workspace)
    require_inbox_workspace(inbox, workspace)
    _reject_restore_lock_target(workspace, events, inbox)
    if events == inbox:
        raise ValueError("events and inbox must be distinct")
    fd = acquire_exclusive_restore_lock(workspace)
    try:
        state = workspace / ".agentbus"
        if (state / "restore_journal.json").exists() or (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists():
            raise ValueError("unresolved restore state requires recovery")
        for live in (raw_events, raw_inbox, events, inbox):
            _validate_live_database_paths(live)
        for path in (events, inbox):
            with closing(_connect(path, readonly=True)) as conn:
                require_safe_sqlite(journal_mode=conn.execute("PRAGMA journal_mode").fetchone()[0].lower())
        with closing(_connect(events, readonly=True)) as conn:
            capture = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND "
                                   "(name GLOB 'inbox_outbox*' OR name GLOB 'inbox_capture*') LIMIT 1").fetchone()
            if not capture:
                return {"tasks": 0, "outbox": 0}
            required = {"inbox_outbox", "inbox_outbox_destinations", "inbox_outbox_adoption",
                        "inbox_outbox_timeout_delivered"}
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not required <= tables:
                raise ValueError("incomplete inbox capture tables")
        with closing(_connect(inbox, readonly=True)) as conn:
            rows = conn.execute("SELECT t.task_id,t.event_id,t.recipient FROM task_inbox t JOIN (SELECT task_id FROM task_audit GROUP BY task_id HAVING max(CASE WHEN operation IN ('complete','timeout_cancelled','claim_timeout_cancelled','timeout_expired') THEN 1 ELSE 0 END)=1 AND max(CASE WHEN at_ms>=? OR operation IN ('clock_recover','restore','redrive','legacy_resume_target') OR operation LIKE 'restore_%' THEN 1 ELSE 0 END)=0) a ON a.task_id=t.task_id WHERE t.status IN ('DONE','CANCELLED') ORDER BY t.task_id", (cutoff_ms,)).fetchall()
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_restore_completions'").fetchone():
                rows = [r for r in rows if not conn.execute(
                    "SELECT 1 FROM task_restore_completions WHERE task_id=? OR (event_id=? AND recipient=?)",
                    r,
                ).fetchone()]
        with closing(_connect(events, readonly=True)) as conn:
            selected = [r for r in rows if conn.execute("SELECT 1 FROM inbox_outbox o JOIN inbox_outbox_destinations d USING(event_id,recipient) WHERE o.event_id=? AND o.recipient=? AND o.state='DELIVERED' AND d.inbox_path=? AND NOT EXISTS (SELECT 1 FROM inbox_outbox_adoption a WHERE a.event_id=o.event_id AND a.recipient=o.recipient) AND NOT EXISTS (SELECT 1 FROM inbox_outbox_timeout_delivered q WHERE q.event_id=o.event_id AND q.recipient=o.recipient)", (r[1], r[2], str(inbox))).fetchone()]
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'").fetchone():
                columns = {row[1] for row in conn.execute("PRAGMA table_info(events)")}
                if not {"event_id", "status", "sla_cleared", "sla_deadline"} <= columns:
                    raise ValueError("events table lacks SLA columns required for safe pruning")
                # Preserve the DONE receipt until its live source can no longer
                # be marked late. The broker uses the receipt to exclude it.
                selected = [r for r in selected if not conn.execute(
                    "SELECT 1 FROM events WHERE event_id=? AND status='PUBLISHED' "
                    "AND sla_cleared=0 AND sla_deadline IS NOT NULL", (r[1],),
                ).fetchone()]
        result = {"tasks": len(selected), "outbox": len(selected)}
        if not selected:
            return result
        retired = []
        receipt_digests = []
        with closing(_connect(inbox, readonly=True)) as ic, closing(_connect(events, readonly=True)) as ec:
            inbox_columns = {r[1] for r in ic.execute("PRAGMA table_info(task_inbox)")}
            outbox_columns = {r[1] for r in ec.execute("PRAGMA table_info(inbox_outbox)")}
            event_columns = {r[1] for r in ec.execute("PRAGMA table_info(events)")}
            has_receipt_digest = "envelope_json" in inbox_columns and "envelope_digest" in outbox_columns
            for task_id, event_id, recipient in selected:
                if has_receipt_digest:
                    receipt = ic.execute("SELECT envelope_json FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()[0]
                    source_columns = "envelope_digest,envelope_json" if "envelope_json" in outbox_columns else "envelope_digest,NULL"
                    source = ec.execute(f"SELECT {source_columns} FROM inbox_outbox WHERE event_id=? AND recipient=?", (event_id, recipient)).fetchone()
                    digest = hashlib.sha256(receipt.encode("utf-8")).hexdigest()
                    if source is None or source[0] != digest or (source[1] is not None and source[1] != receipt):
                        raise ValueError(f"prune delivered receipt mismatch for {event_id}/{recipient}")
                    receipt_digests.append(digest)
                candidates = []
                if "envelope_json" in inbox_columns:
                    candidates.append(ic.execute("SELECT envelope_json FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()[0])
                if "envelope_json" in outbox_columns:
                    candidates.append(ec.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=? AND recipient=?", (event_id, recipient)).fetchone()[0])
                if {"producer_id", "payload"} <= event_columns:
                    event = ec.execute("SELECT producer_id,payload FROM events WHERE event_id=?", (event_id,)).fetchone()
                    if event:
                        try:
                            candidates.append(json.dumps({"producer_id": event[0], "payload": json.loads(event[1])}))
                        except (TypeError, ValueError):
                            pass
                for candidate in candidates:
                    try:
                        envelope = json.loads(candidate)
                        payload = envelope.get("payload") if isinstance(envelope, dict) else None
                        resume = payload.get("resume") if isinstance(payload, dict) else None
                        wait_id = resume.get("wait_id") if isinstance(resume, dict) else None
                        if envelope.get("producer_id") == "agentbus" and payload.get("to") == recipient and isinstance(wait_id, str) and wait_id:
                            retired.append({"event_id": event_id, "recipient": recipient, "wait_id": wait_id})
                            break
                    except (TypeError, ValueError, AttributeError):
                        continue
        if dry_run:
            return result
        with closing(_connect(inbox)) as conn, conn:
            conn.execute("CREATE INDEX IF NOT EXISTS idx_task_audit_task_id ON task_audit(task_id)")
        live = [_inbox_prune_horizon(events, inbox), _prune_horizon(inbox)]
        horizon = [max(max(r[1] for r in selected), *(v[0] for v in live)), max(cutoff_ms, *(v[1] for v in live)), max(v[2] for v in live) + 1]
        journal = {"retired_resumes": retired, "operation": "prune", "inbox_path": str(inbox), "target_horizon": horizon, "task_ids": [r[0] for r in selected], "outbox_keys": [[r[1], r[2]] for r in selected]}
        if has_receipt_digest:
            journal["receipt_digests"] = receipt_digests
        _write_restore_journal(state, journal)
        _finish_prune(state, events, inbox, journal)
        return result
    finally:
        release_restore_lock(fd)


def recover_interrupted_restore(
    workspace: Path, inbox_path: Path | None = None, *, lock_fd: int | None = None,
) -> bool:
    """Recover an interrupted restore or prune; return whether a journal was found.

    The caller's inbox path constrains paired restores. Prune recovery uses
    the journal's validated target before any inbox in the workspace opens.
    """
    _require_restore_durability()
    from agentbus.restore_lock import (
        UnsafeRestoreLockError, acquire_exclusive_restore_lock, release_restore_lock,
    )

    from agentbus.state_directory import require_state_directory

    workspace = Path(workspace).resolve(strict=True)
    _require_unambiguous_restore_domain(workspace)
    # A supplied lock bypasses acquisition, so check the state entry here too.
    require_state_directory(workspace)
    try:
        fd = acquire_exclusive_restore_lock(workspace) if lock_fd is None else lock_fd
    except UnsafeRestoreLockError as exc:
        # An aliased mutex cannot provide exclusion. Record only an atomic
        # diagnostic marker; never open/replace either database or consume the
        # recovery journal or rollback copies without a trustworthy lock.
        _mark_restore_corrupt(workspace / ".agentbus", "unsafe restore lock", None, [str(exc)])
    try:
        state = workspace / ".agentbus"
        if (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists():
            from agentbus.restore_lock import DatabaseInconsistentError
            raise DatabaseInconsistentError("database requires manual intervention")
        path = state / "restore_journal.json"
        if not path.exists():
            return False
        try:
            journal = json.loads(path.read_text(encoding="utf-8"))
            if (not isinstance(journal, dict) or (journal.get("operation") != "prune" and (not isinstance(journal.get("state"), str)
                    or journal["state"] not in _RESTORE_TRANSITIONS
                    or type(journal.get("keep_previous")) is not bool))
                    or not isinstance(journal.get("inbox_path"), str)
                    or not Path(journal["inbox_path"]).is_absolute()):
                raise ValueError("invalid restore journal")
        except (ValueError, UnicodeError) as exc:
            _mark_restore_corrupt(state, "invalid restore journal", None, [str(exc)])
        canonical_events = state / "events.db"
        events = canonical_events.resolve()
        inbox = Path(journal["inbox_path"]).resolve()
        if not events.is_relative_to(workspace):
            _mark_restore_corrupt(state, "invalid restore journal paths", journal, ["events path is outside locked workspace"])
        if not inbox.is_relative_to(workspace):
            _mark_restore_corrupt(state, "invalid restore journal paths", journal, ["inbox path is outside locked workspace"])
        from agentbus.restore_lock import require_inbox_workspace

        try:
            require_inbox_workspace(inbox, workspace)
            require_inbox_workspace(events, workspace)
            _reject_restore_lock_target(workspace, events, inbox)
        except ValueError as exc:
            _mark_restore_corrupt(state, "invalid restore journal paths", journal, [str(exc)])
        if events == inbox:
            _mark_restore_corrupt(state, "invalid restore journal paths", journal, ["events and inbox paths coincide"])
        if journal.get("operation") == "prune":
            for live in (canonical_events, Path(journal["inbox_path"]), events, inbox):
                _validate_live_database_paths(live)
            _fsync_directory(state)
            for live in (events, inbox):
                try:
                    _checkpoint_prune_database(live)
                except (ValueError, sqlite3.Error) as exc:
                    code = getattr(exc, "sqlite_errorcode", None)
                    name = getattr(exc, "sqlite_errorname", "") or ""
                    if (isinstance(exc, _BusyCheckpointError)
                            or (isinstance(code, int) and (code & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_CANTOPEN))
                            or name.startswith(("SQLITE_BUSY", "SQLITE_LOCKED", "SQLITE_IOERR", "SQLITE_READONLY", "SQLITE_CANTOPEN"))):
                        raise
                    _mark_restore_corrupt(state, "invalid prune journal", journal, [str(exc)])
            try:
                _finish_prune(state, events, inbox, journal)
            except (ValueError, TypeError) as exc:
                _mark_restore_corrupt(state, "invalid prune journal", journal, [str(exc)])
            return True
        if inbox_path is not None and Path(inbox_path).resolve() != inbox:
            raise ValueError("inbox path mismatch with restore journal")
        try:
            staged = _validated_restore_staging(state, journal)
        except OSError:
            # Transient staging inspection failures retain the journal and are
            # retryable; only established malformed ownership is terminal.
            raise
        except (ValueError, KeyError, TypeError) as exc:
            _mark_restore_corrupt(state, "invalid restore staging ownership", journal, [str(exc)])
        phase = journal["state"]
        if phase in ("INITIALIZED", "ROLLBACK_STAGING"):
            for live in (events, inbox):
                try:
                    _check_standalone_database(live)
                except (FileNotFoundError, ValueError, sqlite3.DatabaseError) as exc:
                    _mark_restore_corrupt(state, "invalid untouched database", journal, [str(exc)])
            _materialize_canonical_events(canonical_events, _digest(events))
            _abort_early_restore(state, journal, events, inbox)
            return True
        if phase in ("ROLLBACK_DURABLE", "RESTORE_STAGED", "SWAPPING"):
            # Only exact staged bytes prove that both swaps completed. Once a
            # rollback begins, never reclassify its partially installed pair.
            digests = journal.get("staged_digests")
            forward = False
            if phase == "SWAPPING" and not journal.get("recovering_rollback") and isinstance(digests, list) and len(digests) == 2:
                try:
                    for live in (events, inbox):
                        _check_standalone_database(live)
                    forward = [_digest(live) for live in (events, inbox)] == digests
                except (OSError, ValueError, sqlite3.DatabaseError):
                    pass
            if forward:
                # Digest matches prove visibility, not durability of either
                # rename. Keep SWAPPING and rollback data if either sync fails.
                for live in (events, inbox):
                    _fsync_directory(live.parent)
                journal = _advance_restore_journal(state, journal, "SWAPPED")
            else:
                journal = {**journal, "recovering_rollback": True}
                _write_restore_journal(state, journal)
                rollback = state / ".rollback"
                try:
                    digests = journal.get("rollback_digests")
                    if (not isinstance(digests, dict) or set(digests) != {"events.db", "inbox.db"}
                            or any(not isinstance(value, str) or len(value) != 64
                                   for value in digests.values())):
                        raise ValueError("missing or invalid role-bound rollback digests")
                    for name in ("events.db", "inbox.db"):
                        source = rollback / name
                        if source.is_symlink():
                            raise ValueError("rollback database must not be a symlink")
                        _check_standalone_database(source)
                        if _digest(source) != digests[name]:
                            raise ValueError(f"rollback digest mismatch for {name}")
                except (FileNotFoundError, ValueError, sqlite3.DatabaseError) as exc:
                    _mark_restore_corrupt(state, "invalid rollback database", journal, [str(exc)])
                _restore_rollback_pair(canonical_events, inbox, rollback / "events.db", rollback / "inbox.db",
                                       digests=digests)
                events = canonical_events
                journal = _advance_restore_journal(state, journal, "CLEANUP")
        if journal["state"] == "SWAPPED":
            try:
                expected = _installed_digests(journal, rollback=False)
                _verify_installed_pair(events, inbox, expected)
            except (OSError, ValueError, sqlite3.DatabaseError) as exc:
                _mark_restore_corrupt(state, "invalid swapped database", journal, [str(exc)])
            _materialize_canonical_events(canonical_events, expected[0])
            events = canonical_events
        elif journal["state"] == "CLEANUP" and canonical_events.is_symlink():
            # Earlier releases could durably reach CLEANUP with the installed
            # pair behind the alias. Verify it against the journal's own
            # evidence; rollback copies may already have been discarded.
            try:
                expected = _installed_digests(journal, rollback=bool(journal.get("recovering_rollback")))
                _verify_installed_pair(events, inbox, expected)
            except (OSError, ValueError, sqlite3.DatabaseError) as exc:
                _mark_restore_corrupt(state, "invalid terminal database", journal, [str(exc)])
            _materialize_canonical_events(canonical_events, expected[0])
            events = canonical_events
        if journal.get("recovering_rollback"):
            _restore_runner_checkpoints(workspace, journal)
        else:
            _reconcile_runner_checkpoints(workspace, journal)
        for live in (events, inbox):
            try:
                _check_standalone_database(live)
            except (FileNotFoundError, ValueError, sqlite3.DatabaseError) as exc:
                _mark_restore_corrupt(state, "invalid recovered database", journal, [str(exc)])
        if journal["state"] == "SWAPPED":
            journal = _advance_restore_journal(state, journal, "CLEANUP")
        _cleanup_restore_artifacts(state, journal, staged)
        return True
    finally:
        if lock_fd is None:
            release_restore_lock(fd)
