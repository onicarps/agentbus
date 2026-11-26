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
import stat
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

from agentbus.wake_mailbox import quarantine_legacy_wake, sync_directory

log = logging.getLogger("agentbus.runner.wait_tick")


@contextmanager
def _resume_lock(path: Path) -> Iterator[None]:
    from agentbus.restore_lock import _is_lock_contention, _lock, _unlock

    fd = os.open(
        str(path) + ".resume.lock",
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


def _repair_locked(path: Path, stream) -> bytes:
    """Archive a torn/unterminated tail and truncate to the last complete LF."""
    stream.seek(0)
    raw = stream.read()
    if not raw or raw.endswith(b"\n"):
        return raw
    quarantine_legacy_wake(path, raw)
    complete = raw[: raw.rfind(b"\n") + 1]
    stream.seek(0)
    stream.truncate(len(complete))
    stream.flush()
    os.fsync(stream.fileno())
    sync_directory(path.parent)
    log.error("torn resume queue tail retained separately: %s", path)
    return complete


def repair_resume_queue(path: Path) -> None:
    """Repair a torn tail even when no append is needed (seen/dedupe hits)."""
    with _resume_lock(path):
        if not path.exists():
            return
        with path.open("r+b") as stream:
            _repair_locked(path, stream)


def append_resume_record(
    path: Path,
    record: dict[str, Any],
    *,
    matches: Callable[[dict[str, Any]], bool],
) -> bool:
    """Repair, dedupe and durably append one JSONL record under the shared lock.

    Returns True when the record was appended, False when a matching complete
    record already exists, so a retry observes the durable original instead
    of duplicating it.
    """
    with _resume_lock(path):
        with path.open("a+b") as stream:
            raw = _repair_locked(path, stream)
            if any(matches(item) for item in _complete_records(raw)):
                # A prior writer may have exposed the record before a sync error.
                os.fsync(stream.fileno())
                sync_directory(path.parent)
                return False
            stream.write((json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        sync_directory(path.parent)
        return True
