"""Durable, append-only attention mailbox shared with the Go wake worker.

One mailbox per configured wake path. Never treat its records as completion or
as authenticated event content. The runner rehydrates their IDs from events.db.
"""

from __future__ import annotations

import json
import hashlib
import logging
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from typing import Any

log = logging.getLogger("agentbus.runner")


def reject_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def positive_int64(value: Any) -> int:
    if type(value) is not int and not isinstance(value, str):
        raise ValueError("wake identifier must be a positive int64")
    number = int(value)
    if not 0 < number <= 2**63 - 1:
        raise ValueError("wake identifier must be a positive int64")
    return number


def sync_directory(path: Path) -> None:
    from agentbus.state_directory import StateDirectory

    if isinstance(path, StateDirectory):
        path.sync()
        return
    if os.name == "nt":
        return  # Directory fsync is not exposed by Python on Windows.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _event_id(data: Any) -> int:
    if not isinstance(data, dict):
        raise ValueError("wake mailbox record must be an object")
    eid = data.get("event_id")
    if type(eid) is not int or not 0 < eid <= 2**63 - 1:
        raise ValueError("wake event_id must be a positive int64")
    if data.get("causation_id") is not None:
        positive_int64(data["causation_id"])
    return eid


def _directory_anchor(path: Path) -> Path:
    existing = None
    for directory in (path, *path.parents):
        if directory.name == ".agentbus":
            return directory.parent
        try:
            if (directory / ".agentbus").is_dir() or (directory / ".git").exists():
                return directory
            if directory.parent != directory and directory.is_dir():
                existing = directory
        except PermissionError:
            # Discovery above an existing writable tree may meet search-only
            # system parents. Actual barriers below the anchor still must work.
            break
    if existing is None:
        raise ValueError(f"no existing durability anchor for {path}")
    return existing


def ensure_directory(path: Path, *, mode: int = 0o755) -> None:
    path = path.absolute()
    anchor = _directory_anchor(path)
    path.mkdir(mode=mode, parents=True, exist_ok=True)
    # Also finish barriers left uncertain by a prior failed mkdir/fsync.
    # Never open immutable system ancestors above the workspace/repository.
    directory = path
    while directory != anchor:
        directory = directory.parent
        sync_directory(directory)


def quarantine_legacy_wake(path: Path, body: bytes) -> None:
    """Retain invalid bytes without renaming a concurrently replaced slot."""
    digest = hashlib.sha256(body).hexdigest()
    # Leave room for the suffix on filesystems with NAME_MAX=255 while keeping
    # a stable source identifier and the complete content digest.
    limit = 255 - len(".invalid-") - len(digest)
    raw_name = os.fsencode(path.name)[:max(1, limit)]
    while raw_name:
        try:
            prefix = os.fsdecode(raw_name)
            break
        except UnicodeDecodeError:
            raw_name = raw_name[:-1]
    else:
        prefix = "wake"
    destination = path.with_name(prefix + ".invalid-" + digest)
    ensure_directory(path.parent)
    fd, name = tempfile.mkstemp(prefix=".wake-", suffix=".tmp", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(body)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if destination.read_bytes() != body:
                raise ValueError(f"conflicting legacy quarantine {destination}")
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def enqueue_wake(path: Path, body: dict[str, Any], *, workspace: Path | None = None) -> None:
    eid = _event_id(body)
    directory = Path(str(path) + ".d")
    if workspace is not None and not directory.resolve().is_relative_to(workspace.resolve()):
        raise ValueError("wake mailbox escapes workspace")
    ensure_directory(directory, mode=0o700)
    destination = directory / f"{eid:020d}.json"
    fd, name = tempfile.mkstemp(prefix=".wake-", suffix=".tmp", dir=directory)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(body, fh, ensure_ascii=False, allow_nan=False)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if not stat.S_ISREG(destination.lstat().st_mode):
                raise ValueError(f"unsafe wake mailbox entry {destination}")
            if _event_id(json.loads(destination.read_text(encoding="utf-8"), parse_constant=reject_json_constant)) != eid:
                raise ValueError(f"corrupt wake mailbox entry {destination}")
        sync_directory(directory)
    finally:
        temporary.unlink(missing_ok=True)


def preserve_legacy_wake(path: Path, *, workspace: Path | None = None) -> None:
    if workspace is not None and not path.resolve().is_relative_to(workspace.resolve()):
        raise ValueError("legacy wake escapes workspace")
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return
    try:
        body = json.loads(raw)
        _event_id(body)
        json.dumps(body, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, OverflowError, UnicodeError, RecursionError):
        quarantine_legacy_wake(path, raw)
        return
    # A distinct filesystem lane retains audit-mode synthetic compatibility.
    # A field in an ordinary mailbox body cannot grant that exception.
    enqueue_wake(Path(str(path) + ".legacy"), body, workspace=workspace)


def write_synced_json(path: Path, body: dict[str, Any]) -> None:
    """Atomically replace a JSON snapshot and sync its file and directory."""
    from agentbus.state_directory import StateEntry

    anchored = isinstance(path, StateEntry)
    if anchored:
        fd, temporary = path.parent.temporary(".wake-")
    else:
        ensure_directory(path.parent)
        fd, name = tempfile.mkstemp(prefix=".wake-", suffix=".tmp", dir=path.parent)
        temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(body, fh, ensure_ascii=False, allow_nan=False)
            fh.flush()
            os.fsync(fh.fileno())
        if anchored:
            temporary.replace(path)
        else:
            os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _acquire_quarantine_lock(path: Path) -> int:
    """Hold the stable per-mailbox quarantine mutex (outside the .d directory).

    Runners with distinct IDs share one wake mailbox, so quarantine moves of
    the same entry must serialize on a cross-process file lock, never on a
    threading lock or the mutable entry itself.
    """
    from agentbus.restore_lock import _is_lock_contention, _lock

    fd = os.open(
        Path(str(path) + ".quarantine.lock"),
        os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600,
    )
    try:
        try:
            budget_ms = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
        except ValueError:
            budget_ms = 0
        if budget_ms <= 0:
            budget_ms = 10000 if os.name == "nt" else 5000
        deadline = time.monotonic() + budget_ms / 1000
        while True:
            try:
                _lock(fd, exclusive=True)
                return fd
            except OSError as exc:
                if not _is_lock_contention(exc):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        "wake mailbox quarantine lock deadline exceeded"
                    ) from exc
                time.sleep(min(0.01, remaining))
    except BaseException:
        os.close(fd)
        raise


def _release_quarantine_lock(fd: int) -> None:
    from agentbus.restore_lock import _unlock

    try:
        _unlock(fd)
    finally:
        os.close(fd)


def read_mailbox(
    path: Path, *, skip_ids: set[int] | frozenset[int] | None = None,
) -> list[dict[str, Any]]:
    directory = Path(str(path) + ".d")
    try:
        entries = sorted(directory.iterdir())
    except FileNotFoundError:
        return []
    records = []
    for entry in entries:
        if entry.name == ".workspace":
            continue  # Permanent Go-writer mailbox binding, not an attention receipt.
        if entry.name.startswith(".wake-") and entry.name.endswith(".tmp"):
            continue  # Uncommitted files left by interrupted writers.
        match = re.fullmatch(r"([0-9]{20})\.json", entry.name) if skip_ids else None
        if match and int(match.group(1)) in skip_ids:
            continue
        try:
            data = _read_mailbox_entry(path, entry)
        except FileNotFoundError:
            # A peer can quarantine an entry after our directory listing.
            continue
        except OSError as exc:
            # IO failure is not malformed input. Retain the original entry (or
            # its already-moved quarantine) for retry, without losing this lane.
            log.warning("wake mailbox entry is temporarily unreadable: %s (%s)",
                        entry, type(exc).__name__)
            continue
        if data is not None:
            records.append(data)
    return records


def _read_mailbox_entry(path: Path, entry: Path) -> dict[str, Any] | None:
    """Read/quarantine one entry; the caller isolates retryable IO failures."""
    if not stat.S_ISREG(entry.lstat().st_mode):
        log.warning("Skipping non-regular wake mailbox entry %s", entry)
        return None
    quarantined = re.fullmatch(r".+\.corrupt-([0-9a-f]{64})", entry.name)
    if quarantined:
        fd = _acquire_quarantine_lock(path)
        try:
            info = entry.lstat()
            marker = _quarantine_marker(path, entry)
            try:
                saved = json.loads(marker.read_text(encoding="utf-8"))
            except (FileNotFoundError, ValueError, RecursionError):
                saved = None
            state = {"filename": entry.name, "sha256": quarantined[1],
                     "size": info.st_size, "mtime_ns": info.st_mtime_ns}
            if saved == state:
                return None
            raw = entry.read_bytes()
            if hashlib.sha256(raw).hexdigest() != quarantined[1]:
                log.error("damaged wake quarantine retained: %s", entry)
                return None
            _sync_quarantine(entry)
            ensure_directory(marker.parent)
            write_synced_json(marker, state)
        finally:
            _release_quarantine_lock(fd)
        return None
    raw = entry.read_bytes()
    try:
        data = json.loads(raw, parse_constant=reject_json_constant)
        if entry.name != f"{_event_id(data):020d}.json":
            raise ValueError("wake filename does not match event_id")
    except (ValueError, TypeError, OverflowError, UnicodeError, RecursionError):
        suffix = ".corrupt-" + hashlib.sha256(raw).hexdigest()
        prefix = entry.name
        if len(os.fsencode(prefix + suffix)) > 255:
            prefix = hashlib.sha256(os.fsencode(entry.name)).hexdigest()
        destination = entry.with_name(prefix + suffix)
        # Mailbox entries are immutable. Unlike the replaceable legacy
        # slot, this exact entry can be atomically moved out of intake.
        # Serialize the move across the runners sharing this mailbox and
        # act only on the exact corrupt bytes this reader validated.
        fd = _acquire_quarantine_lock(path)
        try:
            current = entry.read_bytes()
            if current != raw:
                # A peer already quarantined the corrupt bytes and a
                # producer linked a replacement; never move fresh content
                # under a quarantine name derived from the stale read.
                return None
            if destination.exists() and destination.read_bytes() != raw:
                log.error("conflicting wake quarantine retained: %s", destination)
                return None
            os.replace(entry, destination)
            log.error(
                "wake mailbox corruption quarantined: %s -> %s", entry, destination,
                extra={"alert": "wake_mailbox_corruption", "corrupt_path": str(entry),
                       "quarantine_path": str(destination)},
            )
            _sync_quarantine(destination)
            info = destination.lstat()
            marker = _quarantine_marker(path, destination)
            ensure_directory(marker.parent)
            write_synced_json(marker, {"filename": destination.name,
                              "sha256": hashlib.sha256(raw).hexdigest(),
                              "size": info.st_size, "mtime_ns": info.st_mtime_ns})
        finally:
            _release_quarantine_lock(fd)
        return None
    return data


def _sync_quarantine(path: Path) -> None:
    with path.open("r+b" if os.name == "nt" else "rb") as stream:
        os.fsync(stream.fileno())
    sync_directory(path.parent)


def _quarantine_marker(path: Path, entry: Path) -> Path:
    directory = Path(str(path) + ".quarantine.synced")
    return directory / (hashlib.sha256(os.fsencode(entry.name)).hexdigest() + ".json")
