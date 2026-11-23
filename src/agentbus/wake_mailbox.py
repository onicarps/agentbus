"""Durable, append-only attention mailbox shared with the Go wake worker.

One mailbox per configured wake path. Never treat its records as completion or
as authenticated event content. The runner rehydrates their IDs from events.db.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
from typing import Any


def sync_directory(path: Path) -> None:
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
    return eid


def enqueue_wake(path: Path, body: dict[str, Any]) -> None:
    eid = _event_id(body)
    directory = Path(str(path) + ".d")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    sync_directory(directory.parent)
    destination = directory / f"{eid:020d}.json"
    fd, name = tempfile.mkstemp(prefix=".wake-", suffix=".tmp", dir=directory)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(body, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.link(temporary, destination)
        except FileExistsError:
            if _event_id(json.loads(destination.read_text(encoding="utf-8"))) != eid:
                raise ValueError(f"corrupt wake mailbox entry {destination}")
        sync_directory(directory)
    finally:
        temporary.unlink(missing_ok=True)


def preserve_legacy_wake(path: Path) -> None:
    try:
        body = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return
    enqueue_wake(path, json.loads(body))


def write_synced_json(path: Path, body: dict[str, Any]) -> None:
    """Atomically replace a JSON snapshot and sync its file and directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".wake-", suffix=".tmp", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(body, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def read_mailbox(path: Path) -> list[dict[str, Any]]:
    directory = Path(str(path) + ".d")
    try:
        entries = sorted(directory.iterdir())
    except FileNotFoundError:
        return []
    records = []
    for entry in entries:
        if entry.name.startswith(".wake-") and entry.name.endswith(".tmp"):
            continue  # Uncommitted files left by interrupted writers.
        data = json.loads(entry.read_text(encoding="utf-8"))
        if entry.name != f"{_event_id(data):020d}.json":
            raise ValueError(f"corrupt wake mailbox entry {entry}")
        records.append(data)
    return records
