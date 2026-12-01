"""Shared durable JSONL resume queue for wait delivery and wake ingress.

Both writers hold the identical cross-process ``<queue>.resume.lock`` while
they repair a torn tail, dedupe complete records, append and sync, so
concurrent ingress and wait-resume writers never splice records and never
scan or leave an unterminated tail.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import stat
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

from agentbus.wake_mailbox import quarantine_legacy_wake, sync_directory

log = logging.getLogger("agentbus.runner.wait_tick")


def _open_queue(path: Path, *, create: bool) -> int:
    """Open without following aliases or blocking on special-file entries."""
    flags = os.O_RDWR | (os.O_CREAT if create else 0)
    if sys.platform == "win32":
        from agentbus.workspace_identity import _open_private_file_windows

        # CreateFileW opens the reparse point itself; validate before converting
        # its handle. Never use CREATE_ALWAYS/TRUNCATE_EXISTING for a queue.
        return _open_private_file_windows(path, flags)
    fd = os.open(
        path, flags | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0),
        0o600,
    )
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("resume queue must be a regular file without hard links")
        return fd
    except BaseException:
        os.close(fd)
        raise


@contextmanager
def _resume_lock(path: Path, *, suffix: str = ".resume.lock") -> Iterator[None]:
    from agentbus.restore_lock import _is_lock_contention, _lock, _unlock

    fd = os.open(
        str(path) + suffix,
        os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0),
        0o600,
    )
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("resume queue lock must be a private regular file")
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
                break
            except OSError as exc:
                if not _is_lock_contention(exc):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("resume queue lock deadline exceeded") from exc
                time.sleep(min(0.01, remaining))
        try:
            yield
        finally:
            _unlock(fd)
    finally:
        os.close(fd)


def _complete_records(raw: bytes) -> Iterator[dict[str, Any]]:
    for line in raw.split(b"\n"):
        if not line.strip():
            continue
        try:
            item = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError, RecursionError):
            continue  # A damaged complete line cannot prove dedupe identity.
        if isinstance(item, dict):
            yield item


def _repair_locked(path: Path, stream) -> None:
    """Archive a torn/unterminated tail and truncate to the last complete LF."""
    stream.seek(0, os.SEEK_END)
    size = stream.tell()
    if not size:
        return
    stream.seek(-1, os.SEEK_END)
    if stream.read(1) == b"\n":
        return
    end = size
    boundary = 0
    while end:
        start = max(0, end - 65536)
        stream.seek(start)
        chunk = stream.read(end - start)
        newline = chunk.rfind(b"\n")
        if newline >= 0:
            boundary = start + newline + 1
            break
        end = start
    stream.seek(boundary)
    quarantine_legacy_wake(path, stream.read())
    stream.truncate(boundary)
    stream.flush()
    os.fsync(stream.fileno())
    sync_directory(path.parent)
    log.error("torn resume queue tail retained separately: %s", path)


def _index_key(event_id: Any, target: Any) -> str | None:
    # The indexed callers use numeric event IDs and string/None targets. Keep
    # Python's equality for integral numbers (including bool) during recovery.
    if not isinstance(event_id, (int, float)) or isinstance(target, (dict, list)):
        return None
    if not (target is None or isinstance(target, str)):
        return None
    try:
        if int(event_id) != event_id:
            return None
        return json.dumps([int(event_id), target], ensure_ascii=True, separators=(",", ":"))
    except (ValueError, OverflowError):
        return None


def _discard_corrupt_index(index_path: str, conn: sqlite3.Connection | None) -> None:
    if conn is not None:
        conn.close()
    try:
        os.unlink(index_path)
    except FileNotFoundError:
        pass
    except OSError:
        logging.getLogger(__name__).warning("failed to unlink corrupt resume index %s", index_path, exc_info=True)


def _indexed_match(path: Path, stream, record: dict[str, Any], matches) -> bool:
    """Index complete queue records, replaying bytes committed after the index.

    Called only under the queue mutex. Queue data is synced before the SQLite
    transaction advances its offset, making crash recovery replay-safe.
    """
    index_path = str(path) + ".resume-index.sqlite3"
    fd = os.open(index_path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or (os.name != "nt" and stat.S_IMODE(info.st_mode) != 0o600):
            raise ValueError("resume index must be a private regular file")
    finally:
        os.close(fd)
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(index_path)
        conn.execute("PRAGMA synchronous=FULL")
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version != 1:
            conn.execute("DROP TABLE IF EXISTS records")
            conn.execute("DROP TABLE IF EXISTS state")
            conn.execute("PRAGMA user_version=1")
        conn.execute("CREATE TABLE IF NOT EXISTS records (key TEXT NOT NULL, body TEXT NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS records_key ON records(key)")
        conn.execute("CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY, dev INTEGER, ino INTEGER, offset INTEGER, mtime INTEGER, ctime INTEGER)")
        info = os.fstat(stream.fileno())
        state = conn.execute("SELECT dev,ino,offset,mtime,ctime FROM state WHERE id=1").fetchone()
        if (state is None or state[0] != info.st_dev or state[1] != info.st_ino
                or state[2] > info.st_size or (state[2] == info.st_size
                    and (state[3], state[4]) != (info.st_mtime_ns, info.st_ctime_ns))):
            conn.execute("DELETE FROM records")
            offset = 0
        else:
            offset = state[2]
        stream.seek(offset)
        for line in stream:
            for item in _complete_records(line):
                key = _index_key(item.get("event_id"), item.get("target"))
                if key is not None:
                    conn.execute("INSERT INTO records VALUES (?,?)", (key, json.dumps(item, ensure_ascii=True)))
        # A visible queue record may have survived a failed writer fsync.
        os.fsync(stream.fileno())
        sync_directory(path.parent)
        info = os.fstat(stream.fileno())
        conn.execute("INSERT OR REPLACE INTO state VALUES (1,?,?,?,?,?)",
                     (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
        conn.commit()
        sync_directory(path.parent)
        key = _index_key(record.get("event_id"), record.get("target"))
        if key is None:
            stream.seek(0)
            return any(matches(item) for item in _complete_records(stream.read()))
        return any(matches(json.loads(row[0])) for row in conn.execute(
            "SELECT body FROM records WHERE key=?", (key,)))
    except sqlite3.DatabaseError:
        _discard_corrupt_index(index_path, conn)
        conn = None
        stream.seek(0)
        return any(matches(item) for item in _complete_records(stream.read()))
    finally:
        if conn is not None:
            conn.close()


def repair_resume_queue(path: Path) -> None:
    """Repair a torn tail even when no append is needed (seen/dedupe hits)."""
    with _resume_lock(path):
        try:
            fd = _open_queue(path, create=False)
        except FileNotFoundError:
            return
        with os.fdopen(fd, "r+b") as stream:
            _repair_locked(path, stream)
            # An earlier truncate may be visible despite a failed durability
            # barrier. Complete/empty queues must confirm durability too.
            os.fsync(stream.fileno())
            sync_directory(path.parent)


def append_resume_record(
    path: Path,
    record: dict[str, Any],
    *,
    matches: Callable[[dict[str, Any]], bool],
    indexed_identity: bool = False,
) -> bool:
    """Repair, dedupe and durably append one JSONL record under the shared lock.

    Returns True when the record was appended, False when a matching complete
    record already exists, so a retry observes the durable original instead
    of duplicating it.
    """
    with _resume_lock(path):
        with os.fdopen(_open_queue(path, create=True), "r+b") as stream:
            _repair_locked(path, stream)
            if indexed_identity:
                found = _indexed_match(path, stream, record, matches)
            else:
                stream.seek(0)
                found = any(matches(item) for item in _complete_records(stream.read()))
            if found:
                # A prior writer may have exposed the record before a sync error.
                os.fsync(stream.fileno())
                sync_directory(path.parent)
                return False
            stream.seek(0, os.SEEK_END)
            stream.write((json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        sync_directory(path.parent)
        return True
