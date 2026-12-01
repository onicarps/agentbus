"""Experimental shadow inbox and read-only coverage diagnostics.

Run the oracle with routing and publishers quiesced: the two connections do not
share a snapshot. Direct routing and adoption reject shadow-marked inboxes.
For routing parity tests use an isolated source and operational inbox copy,
never a production outbox serving a separate inbox. Shadow mode is
an operational guard, not an access boundary against direct SQLite writes.
Use since_event_id to exclude all keys at or below a known capture baseline.
"""

from __future__ import annotations

import hashlib
import errno
import json
import os
import sqlite3
from contextlib import closing
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

from agentbus.task_inbox import TaskInbox
from agentbus.wake_mailbox import ensure_directory, sync_directory


@dataclass(frozen=True)
class DiscrepancyReport:
    missing_capture: tuple[tuple[int, str], ...]
    unexpected_capture: tuple[tuple[int, str], ...]
    missing_inbox: tuple[tuple[int, str], ...]
    orphan_inbox: tuple[tuple[int, str], ...]
    digest_mismatch: tuple[tuple[int, str], ...]
    state_divergence: tuple[tuple[int, str], ...]


def _publish_noreplace(source: Path, target: Path) -> None:
    """Move one complete inode atomically, without a link/unlink crash window."""
    from agentbus.state_directory import StateEntry

    directory_fd = -100  # AT_FDCWD for ordinary pathname callers.
    if isinstance(source, StateEntry):
        if not isinstance(target, StateEntry) or source.parent is not target.parent:
            raise ValueError("state publication crosses directories")
        if source.parent.fd is None:  # Windows directory is pinned against rename.
            source, target = source.parent.path / source.name, target.parent.path / target.name
        else:
            directory_fd = source.parent.fd
            source, target = source.name, target.name
    if sys.platform == "win32":
        # Unlike POSIX rename, Windows rename refuses an existing destination.
        os.rename(source, target)
        return
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
        rename = libc.renameat2
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        args = (directory_fd, os.fsencode(source), directory_fd, os.fsencode(target), 1)  # RENAME_NOREPLACE
    elif sys.platform == "darwin" and hasattr(libc, "renameatx_np"):
        rename = libc.renameatx_np
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        # Darwin's AT_FDCWD differs from Linux's.
        directory_fd = -2 if directory_fd == -100 else directory_fd
        args = (directory_fd, os.fsencode(source), directory_fd, os.fsencode(target), 4)  # RENAME_EXCL
    else:
        raise OSError(errno.ENOTSUP, "atomic no-replace shadow publication is unsupported")
    rename.restype = ctypes.c_int
    if rename(*args) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(target))


def initialize_shadow(path: Path, *, workspace: Path | None = None) -> None:
    """Permanently mark a new, empty inbox as non-executable."""
    path = Path(path)
    if workspace is not None and not path.resolve().is_relative_to(Path(workspace).resolve()):
        raise ValueError("shadow inbox path is outside the selected workspace")
    ensure_directory(path.parent)
    from agentbus.wake_mailbox import write_synced_json
    from agentbus.wake_queue import _resume_lock

    marker = path.with_name(f".{path.name}.init.pending.json")
    receipt = path.with_name(f".{path.name}.init.receipt.json")

    def finish() -> None:
        if marker.exists():
            if receipt.exists() or receipt.is_symlink():
                if receipt.is_symlink() or not os.path.samefile(marker, receipt):
                    raise ValueError("shadow initialization receipt mismatch")
            else:
                os.link(marker, receipt, follow_symlinks=False)
                sync_directory(path.parent)
            marker.unlink()
        sync_directory(path.parent)
        receipt.unlink()

    with _resume_lock(path, suffix=".init.lock"):
        if path.exists() or path.is_symlink():
            evidence = marker if marker.exists() or marker.is_symlink() else receipt
            if not evidence.is_file() or evidence.is_symlink() or path.is_symlink():
                raise ValueError("shadow inbox path must not exist prior to initialization")
            try:
                token = json.loads(evidence.read_text(encoding="utf-8"))["token"]
                info = path.stat()
                if info.st_nlink != 1:
                    raise ValueError("unsafe shadow inbox")
                with closing(sqlite3.connect(f"{Path(os.path.abspath(path)).as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
                    row = conn.execute("SELECT token FROM task_shadow_initialization").fetchone()
                if not isinstance(token, str) or row != (token,):
                    raise ValueError("shadow initialization token mismatch")
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                raise ValueError("shadow inbox path must not exist prior to initialization") from exc
            sync_directory(path.parent)
            finish()
            return
        for stale in (marker, receipt):
            if stale.exists() or stale.is_symlink():
                stale.unlink()
                sync_directory(path.parent)
        token = uuid.uuid4().hex
        with tempfile.TemporaryDirectory(prefix=f".{path.name}.init-", dir=path.parent) as directory:
            staged = Path(directory) / path.name
            with TaskInbox(staged, workspace=workspace) as inbox:
                def mark() -> None:
                    if inbox._conn.execute("SELECT 1 FROM task_inbox LIMIT 1").fetchone():
                        raise ValueError("shadow initialization requires an empty inbox")
                    inbox._conn.execute("CREATE TABLE IF NOT EXISTS task_shadow_mode (singleton INTEGER PRIMARY KEY CHECK(singleton=1))")
                    inbox._conn.execute("INSERT OR IGNORE INTO task_shadow_mode VALUES (1)")
                    inbox._conn.execute("CREATE TABLE task_shadow_initialization (token TEXT NOT NULL)")
                    inbox._conn.execute("INSERT INTO task_shadow_initialization VALUES (?)", (token,))
                inbox._write(mark)
                inbox._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                inbox._conn.execute("PRAGMA journal_mode=DELETE")
            write_synced_json(marker, {"token": token})
            try:
                _publish_noreplace(staged, path)
            except FileExistsError as exc:
                marker.unlink()
                sync_directory(path.parent)
                raise ValueError("shadow inbox path must not exist prior to initialization") from exc
            sync_directory(path.parent)
            finish()



def verify_inbox_shadow_parity(
    events_conn: sqlite3.Connection, inbox_conn: sqlite3.Connection, *,
    since_event_id: int | None = None,
) -> DiscrepancyReport:
    """Compare retained eligible events, outbox records, and shadow inbox keys.

    Delivered outbox envelopes provide the canonical digest, including artifacts.
    Pending rows are reported missing until routed. Retained outbox entries allow
    checking inbox tasks even after the original event has been pruned. The
    optional exclusive event ID baseline applies to all three stores. Approvals
    of older events are also excluded; choose the baseline accordingly. Without
    a baseline, all retained history is checked.
    """
    if since_event_id is not None and (
        isinstance(since_event_id, bool) or not isinstance(since_event_id, int)
        or since_event_id < 0
    ):
        raise ValueError("since_event_id must be a nonnegative integer")
    baseline = min(since_event_id, (1 << 63) - 1) if since_event_id is not None else 0
    routes: dict[str, set[str]] = {}
    for recipient, sender in events_conn.execute("SELECT recipient,sender FROM inbox_capture_routes"):
        routes.setdefault(sender, set()).add(recipient)
    expected = set()
    eligible_timeouts = set()
    prefixes = ("RUNNER_ACK", "RUNNER_ERROR", "RUNNER_SUSPEND", "NO-OP", "TERMINAL_IDLE", "CHAIN_BREAK", "SUPPRESS ACK")
    for event_id, producer, payload_text, status, verification in events_conn.execute(
        "SELECT event_id,producer_id,payload,status,verification_status FROM events "
        "WHERE topic='okf/handoff' AND event_id > ?", (baseline,)
    ):
        try:
            payload = json.loads(payload_text, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, dict) or status not in ("PUBLISHED", "TIMEOUT_FAILED") or verification != "verified":
            continue
        sender, to, summary = (payload.get(k) for k in ("from", "to", "summary"))
        if not all(isinstance(x, str) for x in (sender, to, summary)) or sender != producer:
            continue
        summary = summary.strip(" \t\n\r\v\f")
        # SQLite length(TEXT) ends at the first NUL, including after trim().
        if not summary.split("\0", 1)[0] or summary.translate(str.maketrans("abcdefghijklmnopqrstuvwxyz", "ABCDEFGHIJKLMNOPQRSTUVWXYZ")).startswith(prefixes):
            continue
        recipients = routes.get(sender, set())
        if to in recipients:
            # Current timeout status cannot distinguish a formerly published
            # capture from an approval that expired without publication. Do
            # not require a capture, or reject an otherwise eligible one.
            target = expected if status == "PUBLISHED" else eligible_timeouts
            target.add((event_id, to))
    outbox = {(event_id, recipient): (body, digest, state) for event_id, recipient, body, digest, state in events_conn.execute(
        "SELECT event_id,recipient,envelope_json,envelope_digest,state FROM inbox_outbox WHERE event_id > ?",
        (baseline,),
    )}
    inbox = {(event_id, recipient): (body, status) for event_id, recipient, body, status in inbox_conn.execute(
        "SELECT event_id,recipient,envelope_json,status FROM task_inbox WHERE event_id > ?",
        (baseline,),
    )}
    missing_capture = expected - outbox.keys()
    retained = {row[0] for row in events_conn.execute("SELECT event_id FROM events WHERE event_id > ?", (baseline,))}
    unexpected_capture = {key for key in outbox.keys() - expected - eligible_timeouts if key[0] in retained}
    missing_inbox = {key for key, (_, _, state) in outbox.items() if state in ("PENDING", "DELIVERED") and key not in inbox}
    orphan = inbox.keys() - outbox.keys()
    terminal_keys = set()
    if events_conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_terminal'").fetchone():
        terminal_keys = {tuple(row) for row in events_conn.execute(
            "SELECT event_id,recipient FROM inbox_outbox_terminal WHERE event_id > ?", (baseline,)
        )}
    mismatch = set()
    divergence = set()
    for key in inbox.keys() & outbox.keys():
        body, digest, state = outbox[key]
        inbox_body, inbox_status = inbox[key]
        try:
            delivered = json.loads(body if body is not None else inbox_body)
        except (TypeError, ValueError):
            delivered = None
        terminal = isinstance(delivered, dict) and delivered.get("status") == "TIMEOUT_FAILED"
        if inbox_status != ("CANCELLED" if terminal or key in eligible_timeouts or key in terminal_keys else "READY") or state != "DELIVERED":
            divergence.add(key)
        if state == "DELIVERED":
            actual = hashlib.sha256(inbox_body.encode("utf-8")).hexdigest()
            if digest != actual or (body is not None and hashlib.sha256(body.encode("utf-8")).hexdigest() != digest):
                mismatch.add(key)
    return DiscrepancyReport(*(tuple(sorted(keys)) for keys in (missing_capture, unexpected_capture, missing_inbox, orphan, mismatch, divergence)))
