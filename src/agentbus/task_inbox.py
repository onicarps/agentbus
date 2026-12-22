"""Durable task storage primitives for a cooperative, single-user workspace.

This module does not route events or enforce multi-user authorization. Callers
must not use it as an execution source until the event/outbox and cutover paths
are implemented and reviewed.

Lease expiry permits recovery but does not itself revoke a claim: completion
remains valid until requeue, quarantine, or another transition changes its fence.
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import sqlite3
import stat
import sys
import time
import weakref
from collections.abc import Callable
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Any, Self, TypeVar

_T = TypeVar("_T")


def _continuity_time() -> float:
    """Use a suspend-aware clock where the platform exposes one."""
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    if sys.platform == "darwin":
        return _darwin_continuous_time()
    return time.monotonic()


@lru_cache(maxsize=1)
def _darwin_clock():
    import ctypes

    class Timebase(ctypes.Structure):
        _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]

    lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
    lib.mach_continuous_time.restype = ctypes.c_uint64
    lib.mach_timebase_info.argtypes = [ctypes.POINTER(Timebase)]
    info = Timebase()
    if lib.mach_timebase_info(ctypes.byref(info)) != 0 or not info.denom:
        raise RuntimeError("Unable to read Mach timebase")
    return lib.mach_continuous_time, info.numer / info.denom / 1_000_000_000


def _darwin_continuous_time() -> float:
    """Return the sleep-inclusive Mach clock in seconds."""
    clock, scale = _darwin_clock()
    return clock() * scale


def _boot_id() -> str | None:
    """Return a stable boot identity, or None when it cannot be established."""
    if sys.platform == "darwin":
        return _darwin_boot_id()
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        if value:
            return "boot-id:" + value
    except OSError:
        pass
    try:
        for line in Path("/proc/stat").read_text().splitlines():
            if line.startswith("btime ") and line[6:].strip().isdigit():
                return "btime:" + line[6:].strip()
    except OSError:
        pass
    return None


def _darwin_boot_id() -> str | None:
    """Read the kernel's per-boot UUID, never infer identity from uptime."""
    import ctypes
    import uuid

    try:
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        query = lib.sysctlbyname
        query.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t),
                          ctypes.c_void_p, ctypes.c_size_t]
        query.restype = ctypes.c_int
        buffer = ctypes.create_string_buffer(128)
        size = ctypes.c_size_t(len(buffer))
        if query(b"kern.bootsessionuuid", buffer, ctypes.byref(size), None, 0) != 0:
            return None
        return "boot-session:" + str(uuid.UUID(buffer.value.decode("ascii")))
    except (OSError, AttributeError, UnicodeError, ValueError):
        return None


class InboxConflict(ValueError):
    """A repeated delivery key has different immutable content."""


@dataclass(frozen=True)
class Claim:
    task_id: int
    event_id: int
    recipient: str
    envelope_json: str
    owner: str
    fence: int
    lease_until_ms: int
    attempts: int
    inbox_path: str | None = None
    checkpoint_expected: bool = False
    prestart_safe: tuple[dict[str, Any], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "prestart_safe", tuple(self.prestart_safe))


_TASK_COLUMNS = frozenset({
    "task_id", "event_id", "recipient", "envelope_json", "status", "available_ms",
    "owner", "lease_until_ms", "fence", "attempts",
})
_CURRENT_TASK_COLUMNS = _TASK_COLUMNS | {"consecutive_crashes", "consecutive_unknown", "delivered", "target_runner", "pending_sla_reconcile", "delivery_target_runner"}
_AUDIT_COLUMNS = frozenset({"audit_id", "task_id", "at_ms", "actor", "operation", "detail_json"})
_CURRENT_SCHEMA_VERSION = 8


class _TaskInspection:
    """Metadata queries shared by writable inboxes and read-only readers."""

    _conn: sqlite3.Connection

    def list_tasks(
        self,
        *,
        recipient: str | None = None,
        status: str | None = None,
        after_id: int = 0,
        limit: int = 100,
    ) -> list[dict]:
        """Inspect bounded task metadata without returning payload contents."""
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 1000
        ):
            raise ValueError("limit must be between 1 and 1000")
        if isinstance(after_id, bool) or not isinstance(after_id, int) or after_id < 0:
            raise ValueError("after_id must be a non-negative integer")
        if status is not None and status not in {
            "READY",
            "CLAIMED",
            "DONE",
            "QUARANTINE",
            "POISON_QUARANTINE",
            "CANCELLED",
        }:
            raise ValueError("invalid task status")
        clauses, args = ["task_id > ?"], [after_id]
        if recipient is not None:
            clauses.append("recipient = ?")
            args.append(recipient)
        if status is not None:
            clauses.append("status = ?")
            args.append(status)
        args.append(limit)
        rows = self._conn.execute(
            "SELECT task_id,event_id,recipient,status,available_ms,owner,lease_until_ms,fence,attempts "
            "FROM task_inbox WHERE "
            + " AND ".join(clauses)
            + " ORDER BY task_id LIMIT ?",
            args,
        ).fetchall()
        return [dict(row) for row in rows]

    def task_details(self, task_id: int) -> dict | None:
        """Return one task with its envelope for an authorized direct-mode caller."""
        row = self._conn.execute(
            "SELECT * FROM task_inbox WHERE task_id=?", (task_id,)
        ).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["envelope"] = json.loads(result.pop("envelope_json"))
        return result


class TaskInbox(_TaskInspection):
    """A local SQLite inbox. One instance is confined to its calling thread."""

    def __init__(self, path: Path, *, workspace: Path | None = None, allow_unsafe_sqlite: bool = False) -> None:
        from agentbus.sqlite_safety import require_safe_sqlite

        require_safe_sqlite(allow_unsafe_sqlite=allow_unsafe_sqlite)
        path = Path(path)
        # Canonicalize parents, never the database filename: a final symlink
        # must still be rejected by _initialize, not silently followed.
        resolved_path = path.parent.resolve() / path.name
        if path.is_symlink():
            raise ValueError("inbox must be a regular file without hard links")
        path = resolved_path
        self.path = path
        from agentbus.restore_lock import inbox_workspace, require_inbox_workspace

        if workspace is not None:
            self.workspace = Path(workspace).resolve()
            require_inbox_workspace(resolved_path, self.workspace)
        else:
            self.workspace = inbox_workspace(resolved_path)
        self._restore_lock_fd: int | None = None
        self._resources = ExitStack()
        # No callback retains the inbox. SQLite closes before the lifetime lock,
        # and explicit close and collection share the same one-shot owner.
        self._resource_finalizer = weakref.finalize(self, self._resources.close)
        self._initial_horizon = None
        fd_exclusive = None
        if self.workspace is not None:
            from agentbus.restore_lock import (
                _is_lock_contention, acquire_exclusive_restore_lock,
                acquire_startup_restore_lock, downgrade_exclusive_restore_lock,
                release_restore_lock,
            )

            state = self.workspace / ".agentbus"
            events = state / "events.db"
            restore_files = (state / "restore_journal.json", state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION")
            def fresh_inbox():
                try:
                    return resolved_path.stat().st_size == 0
                except FileNotFoundError:
                    return True

            fd = None
            if fresh_inbox() and events.is_file() and not any(p.exists() for p in restore_files):
                try:
                    fd = acquire_exclusive_restore_lock(self.workspace)
                except OSError as exc:
                    if not _is_lock_contention(exc):
                        raise
            if fd is not None:
                try:
                    if any(p.exists() for p in restore_files):
                        release_restore_lock(fd)
                        fd = None
                    else:
                        from agentbus.task_backup import _fsync_directory, _inbox_prune_horizon, _validate_live_database_paths

                        _fsync_directory(state)
                        if fresh_inbox() and events.is_file() and not any(
                            Path(f"{events}{ext}").exists() for ext in ("-wal", "-shm", "-journal")
                        ):
                            _validate_live_database_paths(events)
                            # SourceLifetime writers also hold this restore lock;
                            # keep exclusive ownership through the immutable read.
                            self._initial_horizon = _inbox_prune_horizon(events, resolved_path, immutable=True, fallback_if_unscoped=True)
                except BaseException:
                    if fd is not None:
                        release_restore_lock(fd)
                    raise
            fd_exclusive = fd
            self._restore_lock_fd = fd if fd is not None else acquire_startup_restore_lock(self.workspace, resolved_path)
            self._resources.callback(release_restore_lock, self._restore_lock_fd)
        try:
            if path.parent.resolve() != path.parent:
                raise ValueError("inbox canonical parent changed during startup")
            self._clock_wall = time.time()
            self._clock_mono = _continuity_time()
            self._clock_unhealthy = False
            self._clock_generation = 0
            missing = []
            parent = path.parent
            while not parent.exists():
                missing.append(parent)
                parent = parent.parent
            for directory in reversed(missing):
                directory.mkdir(mode=0o700, exist_ok=True)
            from agentbus.restore_lock import _lock

            lock_path = path.parent / ("inbox_init.lock" if path.name == "task_inbox.db" else path.name + ".init.lock")
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
            try:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("inbox initialization lock must be a regular file without hard links")
                deadline = time.monotonic() + 30
                while True:
                    try:
                        _lock(fd, exclusive=True)
                        break
                    except OSError as exc:
                        from agentbus.restore_lock import _is_lock_contention

                        if not _is_lock_contention(exc):
                            raise
                        if time.monotonic() >= deadline:
                            raise TimeoutError("inbox initialization lock deadline exceeded") from None
                        time.sleep(0.02)
                self._initialize(path)
                if fd_exclusive is not None:
                    downgrade_exclusive_restore_lock(fd_exclusive)
            finally:
                os.close(fd)
        except BaseException:
            self.close()
            raise

    def _initialize(self, path: Path) -> None:
        path = Path(path)
        # Inspect existing files without closing a descriptor: POSIX close can
        # release SQLite locks held by another connection in this process.
        try:
            info = os.lstat(path)
        except FileNotFoundError:
            try:
                fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
            except FileExistsError:
                info = os.lstat(path)
            else:
                try:
                    info = os.fstat(fd)
                finally:
                    os.close(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("inbox must be a regular file without hard links")
        if os.name != "nt" and info.st_mode & 0o077:
            raise ValueError("inbox file permissions must be private")
        self._secure_sidecars(path)
        # Operations remain caller-thread-confined, but cyclic GC can invoke the
        # resource owner from another thread. It must still close SQLite first.
        self._conn = sqlite3.connect(path, isolation_level=None, timeout=5.0, check_same_thread=False)
        self._resources.callback(self._conn.close)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout = 5000")
        # An outbox delivery is acknowledged only after this commit; FULL
        # makes that acknowledgement safe across an OS crash or power loss.
        self._conn.execute("PRAGMA synchronous = FULL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, 1, 2, 3, 4, 5, 6, 7, 8):
            raise ValueError("unsupported inbox schema version")
        if (
            version == 0
            and self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1"
            ).fetchone()
        ):
            raise ValueError(
                "unversioned inbox database; explicit migration is required"
            )
        mode = self._conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if mode.lower() != "wal":
            raise RuntimeError(f"SQLite journal mode {mode!r} does not match requested WAL")
        self._secure_sidecars(path)

        def initialize() -> None:
            version = self._conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1, 2, 3, 4, 5, 6, 7, 8):
                raise ValueError("unsupported inbox schema version")
            if version in (1, 2, 3, 4, 5, 6, 7, 8):
                columns = {
                    row["name"]
                    for row in self._conn.execute("PRAGMA table_info(task_inbox)")
                }
                if not _TASK_COLUMNS.issubset(columns):
                    raise ValueError("incompatible inbox schema")
            if version in (2, 3, 4, 5, 6, 7, 8):
                audit_columns = {
                    row["name"]
                    for row in self._conn.execute("PRAGMA table_info(task_audit)")
                }
                if not _AUDIT_COLUMNS.issubset(audit_columns):
                    raise ValueError("incompatible inbox audit schema")
                if version in (3, 4, 5, 6, 7, 8):
                    if not {"consecutive_crashes", "consecutive_unknown"}.issubset(
                        columns
                    ):
                        raise ValueError("incompatible inbox schema")
                    if version in (4, 5, 6, 7, 8):
                        if version >= 5 and "delivered" not in columns:
                            raise ValueError("incompatible inbox schema")
                        if version in (6, 7, 8):
                            if "target_runner" not in columns:
                                raise ValueError("incompatible inbox schema")
                            if version in (7, 8):
                                if version == 8 and "delivery_target_runner" not in columns:
                                    raise ValueError("incompatible inbox schema")
                                if "pending_sla_reconcile" not in columns:
                                    raise ValueError("incompatible inbox schema")
                                return
                            self._conn.execute("ALTER TABLE task_inbox ADD COLUMN pending_sla_reconcile INTEGER NOT NULL DEFAULT 0")
                            self._conn.execute("UPDATE task_inbox SET pending_sla_reconcile=1 WHERE status IN ('READY','CLAIMED') AND EXISTS (SELECT 1 FROM task_audit a WHERE a.task_id=task_inbox.task_id AND a.operation='retry_deferred' AND COALESCE(json_extract(a.detail_json,'$.checkpointed'),0)=0 AND a.audit_id=(SELECT MAX(b.audit_id) FROM task_audit b WHERE b.task_id=a.task_id AND (b.operation IN ('retry_deferred','complete','quarantine') OR (b.operation='requeue_expired' AND COALESCE(json_extract(b.detail_json,'$.outcome'),'')!='undelivered'))))")
                            self._conn.execute("PRAGMA user_version = 7")
                            return
                        if version == 4 and "delivered" not in columns:
                            self._conn.execute("ALTER TABLE task_inbox ADD COLUMN delivered INTEGER NOT NULL DEFAULT 0")
                            self._conn.execute("UPDATE task_inbox SET delivered=1 WHERE status='CLAIMED'")
                        if "target_runner" not in columns:
                            self._conn.execute("ALTER TABLE task_inbox ADD COLUMN target_runner TEXT")
                        if "pending_sla_reconcile" not in columns:
                            self._conn.execute("ALTER TABLE task_inbox ADD COLUMN pending_sla_reconcile INTEGER NOT NULL DEFAULT 0")
                        self._conn.execute("PRAGMA user_version = 7")
                        return
                    self._conn.execute("CREATE TEMP TABLE inbox_saved_audit AS SELECT * FROM task_audit")
                    self._conn.execute("DROP TABLE task_audit")
            if version in (1, 2):
                # Rebuild the table to change its CHECK constraint while preserving
                # IDs and audit references in the same transaction.
                sequence = self._conn.execute(
                    "SELECT coalesce(max(seq),0) FROM sqlite_sequence WHERE name='task_inbox'"
                ).fetchone()[0]
                if version == 2:
                    self._conn.execute(
                        "CREATE TEMP TABLE inbox_saved_audit AS SELECT * FROM task_audit"
                    )
                    self._conn.execute("DROP TABLE task_audit")
                self._conn.execute("""CREATE TABLE task_inbox_new (
                    task_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id INTEGER NOT NULL CHECK(event_id > 0),
                    recipient TEXT NOT NULL CHECK(length(recipient) BETWEEN 1 AND 128),
                    envelope_json TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('READY','CLAIMED','DONE','QUARANTINE','POISON_QUARANTINE','CANCELLED')),
                    available_ms INTEGER NOT NULL, owner TEXT, lease_until_ms INTEGER,
                    fence INTEGER NOT NULL DEFAULT 0 CHECK(fence >= 0),
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                    consecutive_crashes INTEGER NOT NULL DEFAULT 0,
                    consecutive_unknown INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(event_id, recipient),
                    CHECK((status = 'CLAIMED' AND owner IS NOT NULL AND lease_until_ms IS NOT NULL)
                       OR (status <> 'CLAIMED' AND owner IS NULL AND lease_until_ms IS NULL)))""")
                self._conn.execute(
                    "INSERT INTO task_inbox_new(task_id,event_id,recipient,envelope_json,status,available_ms,owner,lease_until_ms,fence,attempts) SELECT task_id,event_id,recipient,envelope_json,status,available_ms,owner,lease_until_ms,fence,attempts FROM task_inbox"
                )
                self._conn.execute("DROP TABLE task_inbox")
                self._conn.execute("ALTER TABLE task_inbox_new RENAME TO task_inbox")
                # A restore may preserve issued IDs beyond the surviving rows.
                # DROP TABLE discarded the old AUTOINCREMENT high-water mark.
                if not self._conn.execute(
                    "UPDATE sqlite_sequence SET seq=MAX(seq,?) WHERE name='task_inbox'",
                    (sequence,),
                ).rowcount:
                    self._conn.execute(
                        "INSERT INTO sqlite_sequence(name,seq) VALUES('task_inbox',?)",
                        (sequence,),
                    )
                self._conn.execute(
                    "CREATE INDEX task_ready ON task_inbox(recipient,available_ms,task_id) WHERE status='READY'"
                )
                self._conn.execute(
                    "CREATE INDEX task_expired ON task_inbox(lease_until_ms,task_id) WHERE status='CLAIMED'"
                )
            if version == 0:
                existing = self._conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1"
                ).fetchone()
                if existing:
                    raise ValueError(
                        "unversioned inbox database; explicit migration is required"
                    )
                if self.workspace is not None:
                    events = self.workspace / ".agentbus" / "events.db"
                    if events.is_file():
                        from agentbus.task_backup import _inbox_prune_horizon, _validate_live_database_paths

                        _validate_live_database_paths(events)
                        horizon = self._initial_horizon if self._initial_horizon is not None else _inbox_prune_horizon(events, self.path, immutable=False, fallback_if_unscoped=True)
                        if horizon != (0, 0, 0):
                            self._conn.execute(
                                "CREATE TABLE task_prune_horizon ("
                                "singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
                                "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL, "
                                "prune_generation INTEGER NOT NULL DEFAULT 0)"
                            )
                            self._conn.execute(
                                "INSERT INTO task_prune_horizon VALUES (1, ?, ?, ?)", horizon
                            )
                self._conn.execute("""CREATE TABLE task_inbox (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id INTEGER NOT NULL CHECK(event_id > 0),
                recipient TEXT NOT NULL CHECK(length(recipient) BETWEEN 1 AND 128),
                envelope_json TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('READY','CLAIMED','DONE','QUARANTINE','POISON_QUARANTINE','CANCELLED')),
                available_ms INTEGER NOT NULL,
                owner TEXT,
                lease_until_ms INTEGER,
                fence INTEGER NOT NULL DEFAULT 0 CHECK(fence >= 0),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                consecutive_crashes INTEGER NOT NULL DEFAULT 0,
                consecutive_unknown INTEGER NOT NULL DEFAULT 0,
                UNIQUE(event_id, recipient),
                CHECK((status = 'CLAIMED' AND owner IS NOT NULL AND lease_until_ms IS NOT NULL)
                   OR (status <> 'CLAIMED' AND owner IS NULL AND lease_until_ms IS NULL))
            )""")
                self._conn.execute("""CREATE INDEX task_ready
                ON task_inbox(recipient, available_ms, task_id) WHERE status = 'READY'""")
                self._conn.execute("""CREATE INDEX task_expired
                ON task_inbox(lease_until_ms, task_id) WHERE status = 'CLAIMED'""")
            self._conn.execute("""CREATE TABLE IF NOT EXISTS task_audit (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id INTEGER REFERENCES task_inbox(task_id),
                at_ms INTEGER NOT NULL, actor TEXT NOT NULL,
                operation TEXT NOT NULL, detail_json TEXT NOT NULL
            )""")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_task_audit_task_id ON task_audit(task_id)")
            if version in (2, 3):
                self._conn.execute(
                    "INSERT INTO task_audit SELECT * FROM inbox_saved_audit"
                )
                self._conn.execute("DROP TABLE inbox_saved_audit")
            if "delivered" not in {row["name"] for row in self._conn.execute("PRAGMA table_info(task_inbox)")}:
                self._conn.execute("ALTER TABLE task_inbox ADD COLUMN delivered INTEGER NOT NULL DEFAULT 0")
                self._conn.execute("UPDATE task_inbox SET delivered=1 WHERE status='CLAIMED'")
            if "target_runner" not in {row["name"] for row in self._conn.execute("PRAGMA table_info(task_inbox)")}:
                self._conn.execute("ALTER TABLE task_inbox ADD COLUMN target_runner TEXT")
            if "pending_sla_reconcile" not in {row["name"] for row in self._conn.execute("PRAGMA table_info(task_inbox)")}:
                self._conn.execute("ALTER TABLE task_inbox ADD COLUMN pending_sla_reconcile INTEGER NOT NULL DEFAULT 0")
            self._protect_audit()
            self._conn.execute("PRAGMA user_version = 7")

        if version in (7, 8):
            initialize()
        else:
            self._write(initialize)
        if self._conn.execute("PRAGMA user_version").fetchone()[0] == 7:
            def migrate_delivery_target() -> None:
                if self._conn.execute("PRAGMA user_version").fetchone()[0] != 7:
                    return
                if "delivery_target_runner" not in {row["name"] for row in self._conn.execute("PRAGMA table_info(task_inbox)")}:
                    self._conn.execute("ALTER TABLE task_inbox ADD COLUMN delivery_target_runner TEXT")
                    self._conn.execute("""UPDATE task_inbox SET delivery_target_runner=target_runner
                        WHERE NOT EXISTS (SELECT 1 FROM task_audit a WHERE a.task_id=task_inbox.task_id
                            AND a.operation IN ('checkpoint_owner','redrive'))
                        OR EXISTS (SELECT 1 FROM task_audit a WHERE a.task_id=task_inbox.task_id
                            AND a.operation='legacy_resume_target')""")
                self._conn.execute("PRAGMA user_version = 8")
            self._write(migrate_delivery_target)
        if not self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_task_audit_task_id'"
        ).fetchone():
            self._write(lambda: self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_task_audit_task_id ON task_audit(task_id)"
            ))
        if not self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='task_active'"
        ).fetchone():
            self._write(lambda: self._conn.execute(
                "CREATE INDEX IF NOT EXISTS task_active ON task_inbox(recipient) "
                "WHERE status IN ('READY','CLAIMED')"
            ))
        triggers = {row[0] for row in self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND name IN "
            "('task_clock_audit_no_update', 'task_clock_audit_no_delete', "
            "'task_restore_audit_no_update', 'task_restore_audit_no_delete', "
            "'task_restore_completion_audit_no_update', 'task_restore_completion_audit_no_delete', "
            "'task_redrive_audit_no_update', 'task_redrive_audit_no_delete', "
            "'task_legacy_resume_audit_no_update', 'task_legacy_resume_audit_no_delete')"
        )}
        if len(triggers) != 10:
            self._write(self._protect_audit)
        # Restore cannot add this table during this handle's lifetime: it
        # requires the exclusive counterpart of our shared restore lock.
        self._has_restore_completions = bool(self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_restore_completions'"
        ).fetchone())
        self._secure_sidecars(path)

    def _protect_audit(self) -> None:
        for kind, audit_operation, message in (
            ("clock", "clock_recover", "clock recovery audit is immutable"),
            ("restore", "restore", "restore audit is immutable"),
            ("restore_completion", "restore_%", "restore completion audit is immutable"),
            ("redrive", "redrive", "redrive audit is immutable"),
            ("legacy_resume", "legacy_resume_target", "legacy resume target is immutable"),
        ):
            for operation in ("UPDATE", "DELETE"):
                self._conn.execute(
                    f"CREATE TRIGGER IF NOT EXISTS task_{kind}_audit_no_{operation.lower()} "
                    f"BEFORE {operation} ON task_audit WHEN OLD.operation "
                    f"{'LIKE' if kind == 'restore_completion' else '='} '{audit_operation}' "
                    f"BEGIN SELECT RAISE(ABORT, '{message}'); END"
                )

    @staticmethod
    def _secure_sidecars(path: Path) -> None:
        if os.name == "nt":
            return
        # Closing any descriptor to SQLite's shm file drops this process's
        # POSIX record locks, including locks held by SQLite itself.
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(path) + suffix)
            try:
                info = os.lstat(sidecar)
                if stat.S_ISLNK(info.st_mode):
                    raise ValueError("inbox sidecar must not be a symlink")
                if info.st_nlink == 0 and stat.S_ISREG(info.st_mode):
                    continue  # SQLite unlinked the inode during inspection.
                if not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
                    raise ValueError(
                        "inbox sidecar must be a regular file without hard links"
                    )
                if info.st_mode & 0o077:
                    os.chmod(sidecar, 0o600, follow_symlinks=False)
            except FileNotFoundError:
                # SQLite may unlink a sidecar between inspection and chmod.
                continue

    def sla_expiry_eligible(self, event_id: int, *, allow_claimed: bool = False) -> bool:
        """Keep queued or completed inbox work from source SLA expiry."""
        if (self._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_restore_completions'").fetchone()
                and self._conn.execute("SELECT 1 FROM task_restore_completions WHERE event_id=? LIMIT 1", (event_id,)).fetchone()):
            return False
        rows = self._conn.execute(
            "SELECT status, (SELECT a.operation FROM task_audit a WHERE a.task_id=t.task_id "
            "AND a.operation<>'legacy_resume_target' ORDER BY a.audit_id DESC LIMIT 1)='claim_timeout_cancelled' AS claim_timeout "
            "FROM task_inbox t WHERE event_id=?", (event_id,),
        ).fetchall()
        return all((row[0] == 'CANCELLED' and row[1]) or
                   (allow_claimed and row[0] == 'CLAIMED') for row in rows)

    @contextmanager
    def sla_expiry_fence(self, event_id: int, *, allow_claimed: bool = False):
        """Recheck inbox eligibility while excluding concurrent inbox writers."""
        self._conn.execute('BEGIN IMMEDIATE')
        try:
            yield self.sla_expiry_eligible(event_id, allow_claimed=allow_claimed)
        finally:
            self._conn.rollback()

    def _write(self, operation: Callable[[], _T]) -> _T:
        """Retry a complete rolled-back SQLite write within a bounded deadline."""
        raw_timeout = os.environ.get("AGENTBUS_INBOX_WRITE_TIMEOUT", "10.0")
        try:
            timeout = float(raw_timeout)
        except ValueError as exc:
            raise ValueError("AGENTBUS_INBOX_WRITE_TIMEOUT must be a positive finite number") from exc
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("AGENTBUS_INBOX_WRITE_TIMEOUT must be a positive finite number")
        deadline = time.monotonic() + timeout
        attempt = 0
        configured_busy_timeout = self._conn.execute("PRAGMA busy_timeout").fetchone()[0]
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("inbox write contention deadline exceeded")
                self._conn.execute(
                    f"PRAGMA busy_timeout = {max(1, min(100, int(remaining * 1000)))}"
                )
                try:
                    self._conn.execute("BEGIN IMMEDIATE")
                    result = operation()
                    self._conn.commit()
                    return result
                except sqlite3.OperationalError as exc:
                    self._conn.rollback()
                    code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
                    if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                        raise
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            "inbox write contention deadline exceeded"
                        ) from exc
                    delay = random.uniform(
                        0, min(0.25, 0.01 * (2 ** min(attempt, 5)), remaining)
                    )
                    time.sleep(delay)
                    attempt += 1
                except BaseException:
                    self._conn.rollback()
                    raise
        finally:
            self._conn.execute(f"PRAGMA busy_timeout = {configured_busy_timeout}")

    def close(self) -> None:
        try:
            self._resource_finalizer()
        finally:
            self._restore_lock_fd = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def enqueue(
        self, event_id: int, recipient: str, envelope: dict, *, available_ms: int = 0,
        max_depth: int | None = None, expired: bool = False, target_runner: str | None = None,
    ) -> int | None:
        if isinstance(event_id, bool) or not isinstance(event_id, int) or event_id <= 0:
            raise ValueError("event_id must be a positive integer")
        if not isinstance(recipient, str) or not recipient or len(recipient) > 128:
            raise ValueError("invalid recipient")
        if target_runner is not None and (not isinstance(target_runner, str) or not target_runner.strip() or len(target_runner) > 500):
            raise ValueError("invalid target runner")
        if not isinstance(envelope, dict):
            raise TypeError("envelope must be an object")
        if not isinstance(expired, bool):
            raise ValueError("expired must be a boolean")
        if (
            isinstance(available_ms, bool)
            or not isinstance(available_ms, int)
            or available_ms < 0
        ):
            raise ValueError("available_ms must be a non-negative integer")
        if max_depth is not None and (
            isinstance(max_depth, bool) or not isinstance(max_depth, int) or max_depth < 1
        ):
            raise ValueError("max_depth must be a positive integer")
        data = json.dumps(
            envelope,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        original = data
        if expired:
            envelope = {**envelope, "status": "TIMEOUT_FAILED", "sla_status": "TIMEOUT_FAILED"}
            data = json.dumps(envelope, sort_keys=True, separators=(",", ":"),
                              ensure_ascii=False, allow_nan=False)
        terminal = envelope.get("status") == "TIMEOUT_FAILED"

        def operation() -> int | None:
            existing = self._conn.execute(
                "SELECT task_id,envelope_json,status,target_runner,delivery_target_runner,fence FROM task_inbox WHERE event_id=? AND recipient=?",
                (event_id, recipient),
            ).fetchone()
            if existing is not None:
                binding = self._conn.execute(
                    "SELECT json_extract(detail_json,'$.runner_id') FROM task_audit "
                    "WHERE task_id=? AND operation='legacy_resume_target' LIMIT 1",
                    (existing["task_id"],),
                ).fetchone()
                resume = envelope.get("payload", {}).get("resume") if isinstance(envelope.get("payload"), dict) else None
                checkpoint_binding = self._conn.execute(
                    "SELECT 1 FROM task_audit WHERE task_id=? AND operation='checkpoint_owner' "
                    "AND json_extract(detail_json,'$.runner_id')=? LIMIT 1",
                    (existing["task_id"], target_runner),
                ).fetchone()
                legacy_resume = ((existing["target_runner"] is None or
                                  (existing["delivery_target_runner"] is None and checkpoint_binding
                                   and existing["target_runner"] == target_runner)) and target_runner is not None
                                 and envelope.get("topic") == "okf/handoff"
                                 and isinstance(resume, dict) and isinstance(resume.get("wait_id"), str)
                                 and bool(resume["wait_id"]) and (existing["envelope_json"] == data
                                 or (expired and existing["envelope_json"] == original)))
                if binding and target_runner is not None and binding[0] != target_runner:
                    raise InboxConflict("delivery key already has different target")
                if (existing["delivery_target_runner"] != target_runner and not legacy_resume
                        and not (existing["delivery_target_runner"] is None and binding
                                 and target_runner is not None and binding[0] == target_runner)):
                    raise InboxConflict("delivery key already has different target")
                if existing["envelope_json"] != data and not (
                    expired and existing["envelope_json"] == original
                ):
                    raise InboxConflict("delivery key already has different content")
                if legacy_resume and not binding:
                    self._audit(existing["task_id"], int(time.time() * 1000), "router",
                                "legacy_resume_target", {"runner_id": target_runner})
                if (terminal and not self._checkpoint_retry(existing["task_id"], existing["fence"]) and existing["status"] not in ("CLAIMED", "DONE")
                        and (existing["envelope_json"] != data or existing["status"] == "READY")):
                    # A previous inbox commit may have outlived its source ACK.
                    # Retire unstarted work, never preempt a worker or rewrite
                    # a completion receipt on source acknowledgement retry.
                    self._conn.execute(
                        "UPDATE task_inbox SET envelope_json=?, "
                        "status=CASE WHEN status='READY' THEN 'CANCELLED' ELSE status END, "
                        "owner=NULL,lease_until_ms=NULL,fence=fence+1 WHERE task_id=?",
                        (data, existing["task_id"]),
                    )
                    self._audit(existing["task_id"], int(time.time() * 1000),
                                "router", "timeout_expired", {"sla_status": "TIMEOUT_FAILED"})
                return int(existing["task_id"])
            if self._has_restore_completions and self._conn.execute(
                "SELECT 1 FROM task_restore_completions WHERE event_id=? AND recipient=? LIMIT 1",
                (event_id, recipient),
            ).fetchone():
                # A snapshot can predate the inbox receipt while retaining
                # its PENDING source intent. Do not give completed work a new
                # task ID on redelivery; keep the source conflict quarantined.
                raise InboxConflict("delivery has retained completion evidence; explicit reconciliation required")
            resume = envelope.get("payload", {}).get("resume") if isinstance(envelope.get("payload"), dict) else None
            if (self.workspace is None and target_runner is None and envelope.get("topic") == "okf/handoff"
                    and isinstance(resume, dict) and isinstance(resume.get("wait_id"), str) and resume["wait_id"]):
                raise ValueError("untargeted resume requires a workspace")
            if not terminal and max_depth is not None and self._conn.execute(
                "SELECT count(*) FROM (SELECT 1 FROM task_inbox "
                "WHERE recipient=? AND status IN ('READY','CLAIMED') LIMIT ?)",
                (recipient, min(max_depth, (1 << 63) - 1)),
            ).fetchone()[0] >= max_depth:
                return None
            cursor = self._conn.execute(
                "INSERT INTO task_inbox(event_id, recipient, envelope_json, status, available_ms, target_runner, delivery_target_runner) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(event_id,recipient) DO NOTHING",
                (event_id, recipient, data, "CANCELLED" if terminal else "READY", available_ms, target_runner, target_runner),
            )
            row = self._conn.execute(
                "SELECT task_id,envelope_json FROM task_inbox WHERE event_id=? AND recipient=?",
                (event_id, recipient),
            ).fetchone()
            if row["envelope_json"] != data:
                raise InboxConflict("delivery key already has different content")
            if cursor.rowcount:
                self._audit(
                    int(row["task_id"]),
                    int(time.time() * 1000),
                    "router",
                    "timeout_expired" if terminal else "enqueue",
                    {"sla_status": "TIMEOUT_FAILED"} if terminal else {},
                )
            return int(row["task_id"])

        return self._write(operation)

    def _clock_tables(self) -> None:
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS task_clock_sample (id INTEGER PRIMARY KEY CHECK(id=1), wall REAL NOT NULL, mono REAL NOT NULL, boot_id TEXT)"
        )
        columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(task_clock_sample)")}
        if "boot_id" not in columns:
            self._conn.execute("ALTER TABLE task_clock_sample ADD COLUMN boot_id TEXT")
        if "recovery_generation" not in columns:
            self._conn.execute(
                "ALTER TABLE task_clock_sample ADD COLUMN recovery_generation INTEGER NOT NULL DEFAULT 0"
            )
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS task_clock (id INTEGER PRIMARY KEY CHECK(id=1), high_water_ms INTEGER NOT NULL)"
        )

    def _check_clock(self, now_ms: int) -> int:
        """Return serialized effective time, never undoing an observed expiry."""
        if isinstance(now_ms, bool) or not isinstance(now_ms, int):
            raise ValueError("clock must be an integer")
        wall, mono, boot = time.time(), _continuity_time(), _boot_id()
        self._clock_tables()
        sample = self._conn.execute(
            "SELECT wall,mono,boot_id,recovery_generation FROM task_clock_sample WHERE id=1"
        ).fetchone()
        reboot = sample is not None and boot is not None and sample[2] is not None and boot != sample[2]
        if sample is not None and (boot is None or sample[2] is None) and mono < sample[1] and wall >= sample[0]:
            reboot = True
        if reboot and wall < sample[0]:
            raise ValueError("inbox clock moved backwards across reboot")
        if sample is not None and sample[3] != self._clock_generation:
            # Reset to the committed sample, not the current clock, so a new
            # jump still fails closed. A prior boot's monotonic clock cannot
            # serve as a baseline; retain the existing reboot checks above.
            self._clock_wall, self._clock_mono = (wall, mono) if reboot else (sample[0], sample[1])
            self._clock_generation = sample[3]
            self._clock_unhealthy = False
        if (wall - self._clock_wall - (mono - self._clock_mono) > 60 or
            (sample is not None and not reboot and (
                mono < sample[1] or wall - sample[0] - (mono - sample[1]) > 60
            ))):
            logging.getLogger(__name__).critical("inbox forward clock jump detected")
            self._clock_unhealthy = True
        if self._clock_unhealthy:
            raise ValueError("inbox clock is unhealthy; operator intervention required")
        row = self._conn.execute("SELECT high_water_ms FROM task_clock WHERE id=1").fetchone()
        if row is not None and row[0] - now_ms > 5_000:
            logging.getLogger(__name__).warning("inbox clock moved backwards: %s < %s (beyond 5000ms tolerance)", now_ms, row[0])
            raise ValueError("inbox clock moved backwards")
        self._conn.execute(
            "INSERT INTO task_clock_sample(id,wall,mono,boot_id) VALUES(1,?,?,?) ON CONFLICT(id) DO UPDATE SET wall=excluded.wall,mono=excluded.mono,boot_id=excluded.boot_id",
            (wall, mono, boot),
        )
        effective_ms = max(row[0], now_ms) if row is not None else now_ms
        self._conn.execute(
            "INSERT INTO task_clock VALUES(1,?) ON CONFLICT(id) DO UPDATE SET high_water_ms=excluded.high_water_ms",
            (effective_ms,),
        )
        self._clock_wall, self._clock_mono = wall, mono
        return effective_ms

    def recover_clock(self, *, actor: str, reason: str) -> None:
        """Accept the clock, quarantine invalidated claims, and audit recovery."""
        if not isinstance(actor, str) or not actor.strip() or not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
            raise ValueError("actor and a non-blank reason of at most 500 characters are required")

        def operation() -> tuple[float, float, int]:
            wall, mono, boot = time.time(), _continuity_time(), _boot_id()
            now_ms = int(wall * 1000)
            self._clock_tables()
            previous = self._conn.execute("SELECT high_water_ms FROM task_clock WHERE id=1").fetchone()
            old_high_water_ms = previous[0] if previous is not None else None
            invalidated = self._conn.execute(
                "UPDATE task_inbox SET status='QUARANTINE',owner=NULL,lease_until_ms=NULL,"
                "fence=fence+1 WHERE status='CLAIMED' RETURNING task_id,event_id,recipient,fence,delivered"
            ).fetchall()
            for row in invalidated:
                detail = {"fence": row["fence"] - 1, "reason": "clock recovery"}
                if row["delivered"]:
                    detail["adapter_outcome"] = "unknown"
                self._audit(row["task_id"], now_ms, actor, "quarantine", detail)
            self._conn.execute(
                "INSERT INTO task_clock_sample(id,wall,mono,boot_id,recovery_generation) VALUES(1,?,?,?,1) "
                "ON CONFLICT(id) DO UPDATE SET wall=excluded.wall,mono=excluded.mono,"
                "boot_id=excluded.boot_id,recovery_generation=recovery_generation+1",
                (wall, mono, boot),
            )
            generation = self._conn.execute(
                "SELECT recovery_generation FROM task_clock_sample WHERE id=1"
            ).fetchone()[0]
            self._conn.execute(
                "INSERT INTO task_clock VALUES(1,?) ON CONFLICT(id) DO UPDATE SET high_water_ms=excluded.high_water_ms",
                (now_ms,),
            )
            self._audit(None, now_ms, actor, "clock_recover", {
                "reason": reason, "old_high_water_ms": old_high_water_ms,
                "new_high_water_ms": now_ms, "invalidated_claims": len(invalidated),
                "quarantined_tasks": [{key: row[key] for key in ("task_id", "event_id", "recipient", "fence")} for row in invalidated],
                "recovery_generation": generation,
            })
            return wall, mono, generation

        self._clock_wall, self._clock_mono, self._clock_generation = self._write(operation)
        self._clock_unhealthy = False

    def _checkpoint_retry(self, task_id: int, fence: int) -> bool:
        row = self._conn.execute(
            "SELECT COALESCE(json_extract(detail_json,'$.checkpointed'),0) FROM task_audit "
            "WHERE task_id=? AND operation IN ('retry_deferred','checkpoint_owner') "
            "ORDER BY audit_id DESC LIMIT 1", (task_id,),
        ).fetchone()
        return bool(row and row[0] == 1)

    def claim(
        self,
        recipient: str,
        owner: str,
        *,
        now_ms: int | None = None,
        lease_ms: int = 60_000,
        runner_id: str | None = None,
        reconcile_sla: bool = False,
        _deliver: bool = True,
    ) -> Claim | None:
        if (
            not isinstance(recipient, str)
            or not recipient
            or not isinstance(owner, str)
            or not owner
            or (runner_id is not None and (not isinstance(runner_id, str) or not runner_id.strip() or len(runner_id) > 500))
            or isinstance(lease_ms, bool)
            or not isinstance(lease_ms, int)
            or lease_ms <= 0
            or (
                now_ms is not None
                and (isinstance(now_ms, bool) or not isinstance(now_ms, int))
            )
        ):
            raise ValueError("recipient, owner, and positive lease are required")

        batch_limit = object()
        scan_cursor = None

        def operation() -> Claim | None | object:
            local_cursor = scan_cursor
            cancelled = 0
            scanned = 0
            if self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_shadow_mode'"
            ).fetchone():
                raise ValueError("claims are disabled for shadow inboxes")
            # Obtain wall time only after acquiring the write lock so contention
            # cannot consume the lease before the claim commits.
            now = int(time.time() * 1000) if now_ms is None else now_ms
            now = self._check_clock(now)
            # Inspect candidates under the inbox writer reservation. A source
            # timeout observed here precedes this claim; a concurrent timeout
            # after this read sees already-active work and must not preempt it.
            while True:
                candidate = self._conn.execute(
                    "SELECT task_id,event_id,envelope_json,fence,target_runner,available_ms,pending_sla_reconcile, "
                    "EXISTS(SELECT 1 FROM task_audit b WHERE b.task_id=task_inbox.task_id "
                    "AND b.operation='legacy_resume_target') AS legacy_resume_bound FROM task_inbox "
                    "WHERE recipient=? AND status='READY' AND available_ms<=? "
                    "AND (target_runner IS NULL OR target_runner=?) "
                    "AND NOT EXISTS (SELECT 1 FROM task_audit a WHERE a.task_id=task_inbox.task_id "
                    "AND a.operation='legacy_resume_target' AND json_extract(a.detail_json,'$.runner_id') IS NOT ?) "
                    "AND (? IS NULL OR (available_ms,task_id) > (?,?)) "
                    "ORDER BY available_ms,task_id LIMIT 1", (recipient, now, runner_id, runner_id,
                        local_cursor[0] if local_cursor else None,
                        local_cursor[0] if local_cursor else None, local_cursor[1] if local_cursor else None),
                ).fetchone()
                if candidate is None:
                    return None
                checkpointed_retry = (runner_id is not None and candidate["target_runner"] == runner_id
                                      and self._checkpoint_retry(candidate["task_id"], candidate["fence"]))
                envelope = json.loads(candidate["envelope_json"])
                payload = envelope.get("payload")
                resume = payload.get("resume") if isinstance(payload, dict) else None
                expired = envelope.get("status") == "TIMEOUT_FAILED" or any(
                    isinstance(envelope.get(key), (int, float))
                    and not isinstance(envelope[key], bool) and envelope[key] <= now
                    for key in ("sla_deadline_ms", "expires_at_ms")
                )
                source_deadline = None
                if not expired:
                    expired, source_deadline = self._source_expiry(candidate["event_id"], recipient)
                if now_ms is None:
                    # Source reads and cancelled-candidate scans can consume
                    # time even after we own the inbox writer reservation.
                    now = self._check_clock(int(time.time() * 1000))
                    expired = expired or any(
                        isinstance(envelope.get(key), (int, float))
                        and not isinstance(envelope[key], bool) and envelope[key] <= now
                        for key in ("sla_deadline_ms", "expires_at_ms")
                    )
                if (not expired and now_ms is None and source_deadline is not None
                        and source_deadline <= now / 86_400_000 + 2_440_587.5):
                    # The first source read may predate a reply that cleared
                    # the SLA before the refreshed clock crossed its stale
                    # deadline; only a fresh observation may cancel here.
                    expired, source_deadline = self._source_expiry(
                        candidate["event_id"], recipient)
                deadline_elapsed = (
                    source_deadline is not None
                    and source_deadline <= now / 86_400_000 + 2_440_587.5
                )
                if deadline_elapsed and not expired and reconcile_sla and runner_id and candidate["pending_sla_reconcile"]:
                    # A runner released this task to retry and rechecks the
                    # SLA itself, committing the source timeout before it
                    # completes. Until that commits or a reply clears the SLA,
                    # an elapsed deadline alone must not cancel the task.
                    deadline_elapsed = False
                expired = (expired or deadline_elapsed) and not checkpointed_retry
                if not expired:
                    wait_loaded = False
                    if (candidate["target_runner"] is None and not candidate["legacy_resume_bound"]
                            and envelope.get("topic") == "okf/handoff"
                            and isinstance(resume, dict) and isinstance(resume.get("wait_id"), str)
                            and resume["wait_id"]):
                        from agentbus.runner.wait_store import WaitStore

                        wait_loaded = True
                        missing_wait = self.workspace is None
                        try:
                            store = WaitStore(self.workspace) if self.workspace else None
                            wait = store._load_strict(resume.get("wait_id")) if store else None
                            missing_wait = wait is None
                        except OSError:
                            wait = None
                        except (ValueError, TypeError, OverflowError, UnicodeDecodeError, RecursionError):
                            wait = None
                            missing_wait = True
                        if missing_wait:
                            self._conn.execute("UPDATE task_inbox SET status='QUARANTINE' WHERE task_id=?", (candidate["task_id"],))
                            self._audit(candidate["task_id"], now, owner, "quarantine",
                                        {"reason": "missing_workspace" if self.workspace is None else "missing_wait", "adapter_outcome": "safe"})
                            cancelled += 1
                            if cancelled >= 64:
                                return (batch_limit, local_cursor)
                            continue
                        try:
                            from agentbus.task_outbox import _resume_wait_inbox
                            configured = _resume_wait_inbox(wait, self.workspace) if wait else None
                            permitted = configured is None or configured == self.path
                        except (OSError, ValueError, TypeError, OverflowError, UnicodeDecodeError):
                            permitted = False
                        if wait is None or not permitted or wait.producer_id != recipient or (wait.runner_id or recipient) != runner_id:
                            local_cursor = (candidate["available_ms"], candidate["task_id"])
                            scanned += 1
                            if scanned >= 64:
                                return (batch_limit, local_cursor)
                            continue
                    if wait_loaded and now_ms is None:
                        source_expired, source_deadline = self._source_expiry(candidate["event_id"], recipient)
                        now = self._check_clock(int(time.time() * 1000))
                        expired = any(
                            isinstance(envelope.get(key), (int, float))
                            and not isinstance(envelope[key], bool) and envelope[key] <= now
                            for key in ("sla_deadline_ms", "expires_at_ms")
                        )
                        if not source_expired and source_deadline is not None and source_deadline <= now / 86_400_000 + 2_440_587.5:
                            source_expired, source_deadline = self._source_expiry(candidate["event_id"], recipient)
                        deadline_elapsed = source_deadline is not None and source_deadline <= now / 86_400_000 + 2_440_587.5
                        if deadline_elapsed and reconcile_sla and runner_id and candidate["pending_sla_reconcile"]:
                            deadline_elapsed = False
                        expired = (expired or source_expired or deadline_elapsed) and not checkpointed_retry
                    if not expired:
                        break
                self._conn.execute("UPDATE task_inbox SET status='CANCELLED' WHERE task_id=?",
                                   (candidate["task_id"],))
                self._audit(candidate["task_id"], now, owner, "claim_timeout_cancelled", {})
                cancelled += 1
                if cancelled >= 64:
                    return (batch_limit, local_cursor)
            row = self._conn.execute(
                """
                UPDATE task_inbox SET status='CLAIMED', owner=?, lease_until_ms=?,
                    fence=fence+1, attempts=attempts+1, delivered=0
                WHERE task_id=? AND status='READY'
                RETURNING task_id,event_id,recipient,envelope_json,owner,fence,lease_until_ms,attempts
            """,
                (owner, now + lease_ms, candidate["task_id"]),
            ).fetchone()
            if row is not None:
                self._audit(
                    row["task_id"], now, owner, "claim", {"fence": row["fence"]}
                )
            safe = []
            if row is not None:
                for audit in self._conn.execute("SELECT actor,detail_json FROM task_audit WHERE task_id=? AND operation='prestart_safe' ORDER BY audit_id", (row["task_id"],)):
                    pair = {"owner": audit[0], "fence": json.loads(audit[1])["fence"]}
                    if pair not in safe:
                        safe.append(pair)
            return Claim(**dict(row), inbox_path=str(self.path),
                         checkpoint_expected=checkpointed_retry, prestart_safe=tuple(safe)) if row is not None else None

        while True:
            claim = self._write(operation)
            if isinstance(claim, tuple) and claim[0] is batch_limit:
                scan_cursor = claim[1]
                continue
            break
        return self._deliver_claim(claim, now_ms=now_ms) if _deliver else claim

    def _deliver_claim(self, claim: Claim | None, *, now_ms: int | None = None) -> Claim | None:
        """Validate or retire an undelivered grant at its final handoff boundary."""
        if claim is None:
            return None
        # FULL commit itself can consume a short lease. Re-read the committed
        # generation before handing out a capability; no worker has seen it yet.
        row = self._conn.execute(
            "SELECT status,owner,fence,lease_until_ms,pending_sla_reconcile,"
            "(SELECT high_water_ms FROM task_clock WHERE id=1) "
            "FROM task_inbox WHERE task_id=?", (claim.task_id,),
        ).fetchone()
        now = int(time.time() * 1000) if now_ms is None else now_ms
        if row is None or tuple(row[:3]) != ("CLAIMED", claim.owner, claim.fence):
            return None
        pending_reconcile = row[4]
        now = max(now, row[5])
        if row[3] > now:
            def mark_delivered() -> int | None:
                current = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
                marked = self._conn.execute(
                    "UPDATE task_inbox SET delivered=1 WHERE task_id=? AND event_id=? AND recipient=? "
                    "AND status='CLAIMED' AND owner=? AND fence=? AND lease_until_ms>? RETURNING lease_until_ms",
                    (claim.task_id, claim.event_id, claim.recipient, claim.owner, claim.fence, current),
                ).fetchone()
                return marked[0] if marked else None
            lease = self._write(mark_delivered)
            if lease is not None:
                # The marker's FULL commit can itself consume the lease.
                # Only an expired, still-owned grant is ours to retire. Never
                # hand out a capability after another generation takes ownership.
                try:
                    row = self._conn.execute(
                        "SELECT status,owner,fence,lease_until_ms,"
                        "(SELECT high_water_ms FROM task_clock WHERE id=1) "
                        "FROM task_inbox WHERE task_id=?", (claim.task_id,),
                    ).fetchone()
                except sqlite3.Error:
                    # No caller received this capability. Undo the marker only
                    # for the same generation so expiry is not misclassified
                    # as a worker crash, while never touching a successor.
                    def undo_delivery_marker() -> None:
                        self._conn.execute(
                            "UPDATE task_inbox SET delivered=0 WHERE task_id=? "
                            "AND status='CLAIMED' AND owner=? AND fence=?",
                            (claim.task_id, claim.owner, claim.fence),
                        )
                    try:
                        self._write(undo_delivery_marker)
                    except Exception:
                        logging.getLogger(__name__).exception(
                            "failed to roll back delivery marker for task_id=%s", claim.task_id,
                        )
                    raise
                now = int(time.time() * 1000) if now_ms is None else now_ms
                if row is None or tuple(row[:3]) != ("CLAIMED", claim.owner, claim.fence):
                    return None
                if row[3] > max(now, row[4]):
                    return replace(claim, lease_until_ms=row[3])

        def retire_undelivered() -> None:
            current = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            changed = self._conn.execute(
                "UPDATE task_inbox SET status='READY',owner=NULL,lease_until_ms=NULL,delivered=0,pending_sla_reconcile=MAX(pending_sla_reconcile,?),"
                "available_ms=?,fence=fence+1 WHERE task_id=? AND status='CLAIMED' "
                "AND owner=? AND fence=? AND lease_until_ms<=?",
                (pending_reconcile, current, claim.task_id, claim.owner, claim.fence, current),
            ).rowcount
            if changed:
                self._audit(claim.task_id, current, claim.owner, "claim_undelivered",
                            {"fence": claim.fence, "reason": "lease expired before delivery"})

        # Conditional cleanup cannot invalidate a concurrent replacement or a
        # renewal. Keep the original grant and audit, without counting a crash.
        self._write(retire_undelivered)
        return None

    def retract_undelivered_grant(self, claim: Claim) -> bool:
        """Retire a claim whose broker response could not be sent."""
        if claim.inbox_path != str(self.path):
            return False

        def retract() -> bool:
            current = self._check_clock(int(time.time() * 1000))
            changed = self._conn.execute(
                "UPDATE task_inbox SET status='READY',owner=NULL,lease_until_ms=NULL,"
                "delivered=0,pending_sla_reconcile=CASE WHEN EXISTS ("
                "SELECT 1 FROM task_audit a WHERE a.task_id=task_inbox.task_id "
                "AND a.audit_id=(SELECT MAX(b.audit_id) FROM task_audit b WHERE b.task_id=a.task_id "
                "AND b.operation IN ('retry_deferred','requeue_expired','complete','quarantine')) "
                "AND a.operation='retry_deferred' AND COALESCE(json_extract(a.detail_json,'$.checkpointed'),0)=0"
                ") THEN 1 ELSE pending_sla_reconcile END,available_ms=?,fence=fence+1 WHERE task_id=? "
                "AND status='CLAIMED' AND owner=? AND fence=? AND event_id=? AND recipient=?",
                (current, claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient),
            ).rowcount
            if changed:
                self._audit(claim.task_id, current, claim.owner, "claim_undelivered",
                            {"fence": claim.fence, "reason": "broker response send failed"})
            return bool(changed)

        return self._write(retract)

    def _source_expiry(self, event_id: int, recipient: str) -> tuple[bool, float | None]:
        """Return the bound source's terminal flag and uncleared Julian deadline.

        Nonblocking reads avoid lock inversion with source-first routing. Busy
        or damaged source state aborts the claim rather than executing blindly.
        """
        if self.workspace is None:
            return False, None
        path = self.workspace / ".agentbus" / "events.db"
        if not path.exists():
            return False, None
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0)) as source:
            tables = {row[0] for row in source.execute(
                "SELECT name FROM sqlite_master WHERE name IN "
                "('inbox_outbox','inbox_outbox_destinations','inbox_outbox_terminal','inbox_outbox_sla_cleared')"
            )}
            if "inbox_outbox_sla_cleared" in tables and source.execute(
                "SELECT 1 FROM inbox_outbox_sla_cleared WHERE event_id=? "
                "AND NOT EXISTS (SELECT 1 FROM events WHERE event_id=?)", (event_id, event_id),
            ).fetchone():
                # A terminal delivery still takes precedence over the SLA receipt.
                if "inbox_outbox_terminal" not in tables or not source.execute(
                    "SELECT 1 FROM inbox_outbox_terminal WHERE event_id=? AND recipient=?", (event_id, recipient)
                ).fetchone():
                    return False, None
            terminal = ("EXISTS(SELECT 1 FROM inbox_outbox_terminal t "
                        "WHERE t.event_id=d.event_id AND t.recipient=d.recipient)"
                        if "inbox_outbox_terminal" in tables else "0")
            if "inbox_outbox_destinations" in tables:
                row = source.execute(
                    f"SELECT {terminal} OR e.status='TIMEOUT_FAILED', "
                    "CASE WHEN e.sla_cleared=0 THEN julianday(e.sla_deadline) END "
                    "FROM inbox_outbox_destinations d LEFT JOIN events e ON e.event_id=d.event_id "
                    "WHERE d.event_id=? AND d.recipient=? AND d.inbox_path=?",
                    (event_id, recipient, str(self.path)),
                ).fetchone()
                # The caller compares the observed deadline with its final effective
                # clock, after the source read and serialized high-water refresh.
                if row is not None:
                    return bool(row[0]), row[1]
            # A captured receipt without this inbox's binding (legacy, damaged,
            # or bound elsewhere) cannot reach delivered-timeout cancellation,
            # so judge it from the source event itself. Only capture evidence
            # for this exact event and recipient marks a task source-backed.
            key = {"event": event_id, "recipient": recipient}
            evidence = [f"EXISTS(SELECT 1 FROM {table} WHERE event_id=:event AND recipient=:recipient)"
                        for table in ("inbox_outbox", "inbox_outbox_destinations",
                                      "inbox_outbox_terminal") if table in tables]
            if not evidence or not source.execute(
                "SELECT " + " OR ".join(evidence), key
            ).fetchone()[0]:
                return False, None
            row = source.execute(
                "SELECT " + terminal.replace("d.event_id", ":event").replace("d.recipient", ":recipient")
                + " OR COALESCE(e.status='TIMEOUT_FAILED',0), "
                "CASE WHEN e.sla_cleared=0 THEN julianday(e.sla_deadline) END "
                "FROM (SELECT :event AS event_id) k LEFT JOIN events e ON e.event_id=k.event_id",
                key,
            ).fetchone()
            return bool(row[0]), row[1]

    def cancel_source_timeout(self, event_id: int, recipient: str) -> None:
        """Reconcile a terminal source without touching a worker's lease."""
        def operation() -> None:
            current = self._conn.execute(
                "SELECT task_id,fence FROM task_inbox WHERE event_id=? AND recipient=? AND status='READY'",
                (event_id, recipient),
            ).fetchone()
            if current is None or self._checkpoint_retry(current[0], current[1]):
                return
            row = self._conn.execute(
                "UPDATE task_inbox SET status='CANCELLED' WHERE task_id=? AND status='READY' RETURNING task_id",
                (current[0],),
            ).fetchone()
            if row is not None:
                self._audit(row[0], int(time.time() * 1000), "router", "timeout_cancelled", {})
        self._write(operation)

    def _audit(
        self, task_id: int | None, now_ms: int, actor: str, operation: str, detail: dict
    ) -> None:
        self._conn.execute(
            "INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,?,?,?,?)",
            (task_id, now_ms, actor, operation, json.dumps(detail, sort_keys=True)),
        )

    def list_expired(self, *, now_ms: int | None = None, limit: int = 100) -> list[Claim]:
        """Inspect a bounded page of expired claims; no retry is implied."""
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 1000
        ):
            raise ValueError("limit must be between 1 and 1000")
        def operation() -> list[Claim]:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            rows = self._conn.execute(
                "SELECT task_id,event_id,recipient,envelope_json,owner,fence,lease_until_ms,attempts "
                "FROM task_inbox WHERE status='CLAIMED' AND lease_until_ms<=? "
                "ORDER BY lease_until_ms,task_id LIMIT ?",
                (now, limit),
            ).fetchall()
            return [Claim(**dict(row), inbox_path=str(self.path)) for row in rows]

        return self._write(operation)

    def renew(self, claim: Claim, *, now_ms: int | None = None, lease_ms: int) -> bool:
        if (isinstance(lease_ms, bool) or not isinstance(lease_ms, int) or lease_ms <= 0
                or (now_ms is not None and (isinstance(now_ms, bool) or not isinstance(now_ms, int)))):
            raise ValueError("lease must be positive")
        if claim.inbox_path != str(self.path):
            return False
        # Explicit times remain a trusted deterministic hook, as in claim().
        # Production callers omit them so lock waits cannot stale the sample.
        def operation() -> bool:
            now = int(time.time() * 1000) if now_ms is None else now_ms
            now = self._check_clock(now)
            changed = self._conn.execute(
                "UPDATE task_inbox SET lease_until_ms=MAX(lease_until_ms,?) WHERE task_id=? AND status='CLAIMED' "
                "AND owner=? AND fence=? AND event_id=? AND recipient=? AND lease_until_ms>?",
                (now + lease_ms, claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient, now),
            ).rowcount == 1
            if changed:
                self._audit(claim.task_id, now, claim.owner, "renew", {"fence": claim.fence})
            return changed

        return self._write(operation)

    def defer_retry(self, claim: Claim, *, now_ms: int | None = None, delay_ms: int = 1000,
                    checkpoint_runner_id: str | None = None, runner_id: str | None = None) -> bool:
        """Release a fenced claim after a known infrastructure interruption."""
        if claim.inbox_path != str(self.path):
            return False
        if type(delay_ms) is not int or delay_ms < 0:
            raise ValueError("delay_ms must be a non-negative integer")
        if checkpoint_runner_id is not None and (not isinstance(checkpoint_runner_id, str) or not checkpoint_runner_id.strip() or len(checkpoint_runner_id) > 500):
            raise ValueError("checkpoint_runner_id must be a non-empty string")
        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            changed = self._conn.execute(
                "UPDATE task_inbox SET status='READY', owner=NULL, lease_until_ms=NULL, "
                "delivered=0, pending_sla_reconcile=?, available_ms=?, fence=fence+1, target_runner=COALESCE(?,target_runner) WHERE task_id=? AND status='CLAIMED' "
                "AND owner=? AND fence=? AND event_id=? AND recipient=? "
                "AND (? IS NULL OR target_runner IS NULL OR target_runner=?)",
                (int(checkpoint_runner_id is None), now + delay_ms, checkpoint_runner_id, claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient, checkpoint_runner_id, checkpoint_runner_id),
            ).rowcount == 1
            if changed:
                self._audit(claim.task_id, now, claim.owner, "retry_deferred",
                            {"fence": claim.fence, "available_ms": now + delay_ms,
                             "runner_id": runner_id if runner_id is not None else claim.owner.rsplit(":", 1)[0],
                             **({"checkpointed": True} if checkpoint_runner_id is not None else {})})
            return changed
        return self._write(operation)

    def record_checkpoint_owner(self, claim: Claim, *, runner_id: str, now_ms: int | None = None) -> bool:
        """Pin the held claim's task to the runner holding its durable checkpoint.

        Checkpoints live in per-runner namespaces, so only that runner can
        finish a checkpointed outcome without repeating the turn. Expired-claim
        requeue keeps ``target_runner``, which keeps every later claim with it.
        """
        if claim.inbox_path != str(self.path):
            return False
        if not isinstance(runner_id, str) or not runner_id.strip() or len(runner_id) > 500:
            raise ValueError("runner_id must be a non-empty string")
        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            changed = self._conn.execute(
                "UPDATE task_inbox SET target_runner=? WHERE task_id=? AND status='CLAIMED' "
                "AND owner=? AND fence=? AND event_id=? AND recipient=? "
                "AND (target_runner IS NULL OR target_runner=?)",
                (runner_id, claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient, runner_id),
            ).rowcount == 1
            if changed:
                self._audit(claim.task_id, now, claim.owner, "checkpoint_owner",
                            {"fence": claim.fence, "runner_id": runner_id, "checkpointed": True})
            return changed
        return self._write(operation)

    def _prestart_safe(self, claim: Claim) -> bool:
        return self._conn.execute(
            "SELECT 1 FROM task_audit WHERE task_id=? AND operation='prestart_safe' "
            "AND actor=? AND json_extract(detail_json,'$.fence')=? LIMIT 1",
            (claim.task_id, claim.owner, claim.fence),
        ).fetchone() is not None

    def record_prestart_safe(self, claim: Claim, *, now_ms: int | None = None) -> bool:
        if claim.inbox_path != str(self.path):
            return False
        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            row = self._conn.execute(
                "SELECT 1 FROM task_inbox WHERE task_id=? AND status='CLAIMED' "
                "AND owner=? AND fence=? AND event_id=? AND recipient=?",
                (claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient),
            ).fetchone()
            if not row:
                return False
            if not self._prestart_safe(claim):
                self._audit(claim.task_id, now, claim.owner, "prestart_safe",
                            {"owner": claim.owner, "fence": claim.fence})
            return True
        return self._write(operation)

    def complete(self, claim: Claim, *, now_ms: int | None = None) -> bool:
        """Accept late completion until this fenced generation is revoked."""
        if claim.inbox_path != str(self.path):
            return False
        def operation() -> bool:
            now = int(time.time() * 1000) if now_ms is None else now_ms
            now = self._check_clock(now)
            changed = (
                self._conn.execute(
                    "UPDATE task_inbox SET status='DONE', owner=NULL, lease_until_ms=NULL, pending_sla_reconcile=0 "
                    "WHERE task_id=? AND status='CLAIMED' AND owner=? AND fence=? AND event_id=? AND recipient=?",
                    (claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient),
                ).rowcount
                == 1
            )
            if changed:
                self._audit(
                    claim.task_id,
                    now,
                    claim.owner,
                    "complete",
                    {"fence": claim.fence},
                )
            return changed

        return self._write(operation)

    def requeue_expired(self, claim: Claim, *, now_ms: int | None = None, actor: str, safe_reclaim: bool = False) -> bool:
        """Explicitly retry an expired generation; its external outcome is unknown."""
        if not isinstance(actor, str) or not actor:
            raise ValueError("actor is required")

        if claim.inbox_path != str(self.path):
            return False

        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            row = self._conn.execute("SELECT delivered,target_runner FROM task_inbox WHERE task_id=?", (claim.task_id,)).fetchone()
            checkpoint = bool(row and row[1] is not None and self._checkpoint_retry(claim.task_id, claim.fence))
            safe = bool(row and self._prestart_safe(claim))
            if safe_reclaim and row and row[0] and not checkpoint and not safe:
                return False
            changed = (
                self._conn.execute(
                    "UPDATE task_inbox SET status=CASE WHEN delivered=1 AND ?=0 AND consecutive_crashes+1>=2 THEN 'POISON_QUARANTINE' ELSE 'READY' END, consecutive_crashes=consecutive_crashes+delivered*(1-?), consecutive_unknown=consecutive_unknown+delivered*(1-?), owner=NULL, lease_until_ms=NULL, pending_sla_reconcile=CASE WHEN delivered=1 AND ?=0 AND consecutive_crashes+1>=2 THEN 0 ELSE pending_sla_reconcile END, available_ms=? "
                    "WHERE task_id=? AND status='CLAIMED' AND owner=? AND fence=? AND event_id=? AND recipient=? AND lease_until_ms<=?",
                    (int(checkpoint or safe), int(checkpoint or safe), int(checkpoint or safe), int(checkpoint or safe), now, claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient, now),
                ).rowcount
                == 1
            )
            if changed:
                quarantined = self._conn.execute("SELECT status FROM task_inbox WHERE task_id=?", (claim.task_id,)).fetchone()[0] == "POISON_QUARANTINE"
                self._audit(
                    claim.task_id,
                    now,
                    actor,
                    "requeue_expired" if row[0] else "claim_undelivered",
                    {"fence": claim.fence, "outcome": "prestart_safe" if safe else "unknown" if row[0] else "undelivered"},
                )
                if quarantined and row[0] and not checkpoint and not safe:
                    self._audit(claim.task_id, now, actor, "quarantine", {"adapter_outcome": "unknown", "fence": claim.fence})
            return changed

        return self._write(operation)

    def quarantine_claim(self, claim: Claim, *, actor: str, reason: str, unknown_outcome: bool = False) -> bool:
        """Quarantine the holder's current fenced claim, with an audit record.

        ``unknown_outcome`` records that the worker's effects may have happened
        without a durable outcome; such a task is redriven only after explicit
        reconciliation (see ``redrive_quarantined``).
        """
        if not isinstance(actor, str) or not actor.strip() or not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
            raise ValueError("actor and a bounded reason are required")
        if claim.inbox_path != str(self.path):
            return False

        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000))
            changed = self._conn.execute(
                "UPDATE task_inbox SET status='QUARANTINE',owner=NULL,lease_until_ms=NULL,pending_sla_reconcile=0 "
                "WHERE task_id=? AND status='CLAIMED' AND owner=? AND fence=? AND event_id=? AND recipient=?",
                (claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient),
            ).rowcount == 1
            if changed:
                detail = {"fence": claim.fence, "reason": reason, "outcome": "unknown"}
                detail["adapter_outcome"] = "unknown" if unknown_outcome else "safe"
                self._audit(claim.task_id, now, actor, "quarantine", detail)
            return changed

        return self._write(operation)

    def quarantine_expired(
        self, claim: Claim, *, now_ms: int | None = None, actor: str, reason: str, skip_checkpoint: bool = False
    ) -> bool:
        """Set aside an expired claim without asserting how its worker died."""
        if not actor or not reason or len(reason) > 500:
            raise ValueError("actor and a bounded reason are required")
        if claim.inbox_path != str(self.path):
            return False

        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            row = self._conn.execute(
                "SELECT delivered,target_runner FROM task_inbox WHERE task_id=?", (claim.task_id,)
            ).fetchone()
            if skip_checkpoint and row:
                if self._prestart_safe(claim) or (
                    row[1] is not None and self._checkpoint_retry(claim.task_id, claim.fence)
                ):
                    return False
            changed = (
                self._conn.execute(
                    "UPDATE task_inbox SET status='QUARANTINE',owner=NULL,lease_until_ms=NULL,pending_sla_reconcile=0 "
                    "WHERE task_id=? AND status='CLAIMED' AND owner=? AND fence=? AND event_id=? AND recipient=? AND lease_until_ms<=?",
                    (claim.task_id, claim.owner, claim.fence, claim.event_id, claim.recipient, now),
                ).rowcount
                == 1
            )
            if changed:
                detail = {"fence": claim.fence, "reason": reason, "outcome": "unknown"}
                if row[0]:
                    detail["adapter_outcome"] = "unknown"
                self._audit(
                    claim.task_id,
                    now,
                    actor,
                    "quarantine",
                    detail,
                )
            return changed

        return self._write(operation)

    def redrive_quarantined(
        self, task_id: int, *, now_ms: int | None = None, actor: str, reason: str,
        reconciled_unknown_outcome: bool = False, target_runner: str | None = None,
    ) -> bool:
        """Explicitly return a quarantined task to READY with an audit record.

        A task last quarantined with an unknown worker outcome is refused unless
        the caller asserts ``reconciled_unknown_outcome``.
        """
        if not actor or not reason or len(reason) > 500:
            raise ValueError("actor and a bounded reason are required")

        if target_runner is not None and (not isinstance(target_runner, str) or not target_runner.strip() or len(target_runner) > 500):
            raise ValueError("target_runner must be a non-empty string")

        def operation() -> bool:
            now = self._check_clock(int(time.time() * 1000) if now_ms is None else now_ms)
            row = self._conn.execute("SELECT event_id,recipient,fence,status,delivered,target_runner FROM task_inbox WHERE task_id=?", (task_id,)).fetchone()
            if row is None or row[3] not in ("QUARANTINE", "POISON_QUARANTINE"):
                return False
            if target_runner is not None and row[5] is not None and row[5] != target_runner:
                raise ValueError("target runner conflicts with existing task owner")
            binding = self._conn.execute(
                "SELECT json_extract(detail_json,'$.runner_id') FROM task_audit "
                "WHERE task_id=? AND operation='legacy_resume_target' ORDER BY audit_id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            if target_runner is not None and binding is not None and binding[0] != target_runner:
                raise ValueError("target runner conflicts with existing task owner")
            checkpoint = self._checkpoint_retry(task_id, row[2])
            if not checkpoint:
                terminal, deadline = self._source_expiry(row[0], row[1])
                if terminal or (deadline is not None and deadline <= now / 86400000 + 2440587.5):
                    return False
            if self._has_restore_completions and self._conn.execute(
                "SELECT 1 FROM task_inbox t JOIN task_restore_completions p "
                "ON p.task_id=t.task_id OR (p.event_id=t.event_id AND p.recipient=t.recipient) "
                "WHERE t.task_id=? LIMIT 1", (task_id,),
            ).fetchone():
                # A generic retry is not an explicit completion/identity
                # reconciliation, even when the numeric task ID matches.
                return False
            last_quarantine = self._conn.execute(
                "SELECT json_extract(detail_json,'$.adapter_outcome'), json_extract(detail_json,'$.fence') FROM task_audit "
                "WHERE task_id=? AND operation='quarantine' ORDER BY audit_id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            if not reconciled_unknown_outcome and ((last_quarantine is not None and last_quarantine[0] == "unknown") or (row[4] and (last_quarantine is None or last_quarantine[0] not in ("safe", "reconciled") or last_quarantine[1] != row[2]))):
                return False
            changed = (
                self._conn.execute(
                    "UPDATE task_inbox SET status='READY',available_ms=?,consecutive_crashes=0,consecutive_unknown=0,target_runner=COALESCE(target_runner,?) "
                    "WHERE task_id=? AND status IN ('QUARANTINE','POISON_QUARANTINE') "
                    "AND (? OR COALESCE(json_extract(envelope_json,'$.status'),'') <> 'TIMEOUT_FAILED')",
                    (now, target_runner, task_id, int(checkpoint)),
                ).rowcount
                == 1
            )
            if changed:
                self._audit(task_id, now, actor, "redrive", {
                    "reason": reason, **({"target_runner": target_runner} if target_runner is not None else {}),
                    **({"reconciled_unknown_outcome": True} if reconciled_unknown_outcome else {}),
                })
            return changed

        return self._write(operation)


class TaskInboxReader(_TaskInspection):
    """Inspect a current-schema inbox through a read-only SQLite connection.

    Opening never creates, initializes, migrates, or recovers the inbox and
    never creates lock files. ``immutable=1`` is deliberately not used: it
    would hide committed transactions that are still only in the live WAL.
    """

    def __init__(self, path: Path, *, workspace: Path | None = None, allow_unsafe_sqlite: bool = False) -> None:
        from agentbus.restore_lock import (
            inbox_workspace,
            inspect_restore_lock,
            release_restore_lock,
            require_inbox_workspace,
        )
        from agentbus.sqlite_safety import require_safe_sqlite

        require_safe_sqlite(allow_unsafe_sqlite=allow_unsafe_sqlite)
        path = Path(path)
        if path.is_symlink():
            raise ValueError("inbox must be a regular file without hard links")
        path = path.parent.resolve() / path.name
        self.path = path
        if workspace is not None:
            self.workspace: Path | None = Path(workspace).resolve()
            require_inbox_workspace(path, self.workspace)
        else:
            self.workspace = inbox_workspace(path)
        self._resources = ExitStack()
        self._resource_finalizer = weakref.finalize(self, self._resources.close)
        try:
            if self.workspace is not None:
                fd = inspect_restore_lock(self.workspace)
                self._resources.callback(release_restore_lock, fd)
            self._check_sidecars(path)
            self._check_metadata(path)
            self._conn = sqlite3.connect(
                f"{path.as_uri()}?mode=ro", uri=True, timeout=5.0, check_same_thread=False
            )
            self._resources.callback(self._conn.close)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA busy_timeout = 5000")
            self._validate_schema()
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _check_sidecars(path: Path) -> None:
        if os.name == "nt":
            return
        for suffix in ("-wal", "-shm"):
            try:
                info = os.lstat(str(path) + suffix)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
                raise ValueError("inbox sidecar must be a regular file without hard links")

    @staticmethod
    def _check_metadata(path: Path) -> None:
        # Metadata only: opening and closing any descriptor for the database
        # inode would release POSIX record locks held by SQLite connections in
        # this process, and a blocking open of a FIFO would never return.
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("inbox must be a regular file without hard links")
        if os.name != "nt" and info.st_mode & 0o077:
            raise ValueError("inbox file permissions must be private")
        if info.st_size == 0:
            raise ValueError("database has no initialized inbox schema")

    def _validate_schema(self) -> None:
        try:
            version = self._conn.execute("PRAGMA user_version").fetchone()[0]
        except sqlite3.DatabaseError as exc:
            if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_NOTADB:
                raise
            raise ValueError("file is not a database with a supported inbox schema") from exc
        unrelated = version == 0 and bool(self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1"
        ).fetchone())
        _require_current_version(version, unrelated=unrelated)
        task_columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(task_inbox)")}
        audit_columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(task_audit)")}
        if not _CURRENT_TASK_COLUMNS <= task_columns or not _AUDIT_COLUMNS <= audit_columns:
            raise ValueError("incompatible inbox schema: required columns are missing")

    def close(self) -> None:
        self._resource_finalizer()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


def _require_current_version(version: int, *, unrelated: bool | None) -> None:
    if version == 0:
        if unrelated is False:
            raise ValueError("database has no initialized inbox schema")
        raise ValueError("unversioned database is not a supported inbox schema")
    if 0 < version < _CURRENT_SCHEMA_VERSION:
        raise ValueError(
            f"inbox schema version {version} requires migration by a writable inbox command before inspection"
        )
    if version != _CURRENT_SCHEMA_VERSION:
        raise ValueError("unsupported inbox schema version")
