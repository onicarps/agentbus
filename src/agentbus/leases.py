"""Advisory lease locks — Phase 5 (persisted in events.db)."""

from __future__ import annotations

import re
import os
import sqlite3
import threading
import uuid
import weakref
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from functools import wraps
from pathlib import Path

DEFAULT_TTL_SECONDS = 300
MAX_TTL_SECONDS = 3600
OWNER_PATTERN = re.compile(r"^[a-z][a-z0-9_-]*$")


def validate_owner_id(owner_id: str) -> None:
    if not owner_id or not OWNER_PATTERN.match(owner_id):
        raise ValueError(f"invalid_owner_id: {owner_id}")


def normalize_resource(workspace: Path, resource: str) -> str:
    if not resource:
        raise ValueError("invalid_resource: empty path")
    path = Path(resource).expanduser().resolve()
    ws = workspace.resolve()
    try:
        path.relative_to(ws)
    except ValueError as exc:
        raise ValueError(
            f"resource_outside_workspace: {resource} (lease resources must live "
            f"inside the workspace at {ws}; use a path under it, e.g. "
            f"{ws}/<shared-file>)"
        ) from exc
    return str(path)


_GO_WAKE_LOCK_SEGMENT = "/.agentbus/wake-locks/"


def require_advisory_resource(path: str) -> str:
    """Keep Python advisory locks out of the Go worker's fencing namespace.

    Expired wake-lock rows are Go takeover tombstones; letting Python tools
    acquire, renew, release, inspect, or purge them can erase the only row a
    fenced contender checks before re-executing an unsettled action.
    """
    if _GO_WAKE_LOCK_SEGMENT in path.replace("\\", "/"):
        raise ValueError(
            "invalid_resource: .agentbus/wake-locks/ leases belong to the Go "
            "worker fencing runtime; Python advisory locks cannot manage them"
        )
    return path


def clamp_ttl(ttl_seconds: int | None, default: int = DEFAULT_TTL_SECONDS) -> int:
    if ttl_seconds is None:
        return default
    if ttl_seconds < 1:
        raise ValueError("invalid_ttl: must be >= 1")
    if ttl_seconds > MAX_TTL_SECONDS:
        raise ValueError(f"invalid_ttl: max {MAX_TTL_SECONDS}")
    return ttl_seconds


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _fmt(dt: datetime) -> str:
    """Serialize UTC timestamps without discarding sub-second lease lifetime."""
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def _serialized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        # The MCP server shares one connection across tool invocations.
        with self._mutex:
            return method(self, *args, **kwargs)
    return call


class LeaseStore:
    """Lease locks stored in the workspace events.db `leases` table."""

    def __init__(self, workspace: Path, default_ttl: int = DEFAULT_TTL_SECONDS) -> None:
        self.workspace = workspace.resolve()
        self.default_ttl = default_ttl
        self._mutex = threading.RLock()
        from agentbus.restore_lock import acquire_startup_restore_lock, release_restore_lock

        resources = ExitStack()
        self._resource_finalizer = weakref.finalize(self, resources.close)
        try:
            fd = acquire_startup_restore_lock(self.workspace)
            resources.callback(release_restore_lock, fd)
            self.db_path = self.workspace / ".agentbus" / "events.db"
            if self.db_path.is_symlink():
                raise ValueError("events database must not be a symlink")
            fresh = not self.db_path.exists() or self.db_path.stat().st_size == 0
            self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
            resources.callback(self._conn.close)
            self._conn.row_factory = sqlite3.Row
            self._configure_pragmas(fresh=fresh)
            self._init_schema()
        except BaseException:
            self.close()
            raise

    def _configure_pragmas(self, *, fresh: bool) -> None:
        from agentbus.sqlite_safety import require_safe_sqlite
        from agentbus.store import EventStore, _sqlite_windows_defaults

        try:
            busy = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
        except ValueError:
            busy = 0
        if busy <= 0:
            busy = 10000 if _sqlite_windows_defaults() else 5000
        self._conn.execute(f"PRAGMA busy_timeout={busy}")
        require_safe_sqlite(journal_mode=self._conn.execute("PRAGMA journal_mode").fetchone()[0])
        if fresh:
            # Reuse the event writer's OS/runtime/override and fallback policy.
            EventStore._configure_pragmas(self)
        else:
            # Existing rollback modes remain supported; never silently switch
            # an existing WAL database to evade the runtime gate.
            self._conn.execute("PRAGMA synchronous=EXTRA")

    def _begin_write(self) -> None:
        from agentbus.sqlite_safety import require_safe_sqlite

        self._conn.execute("BEGIN IMMEDIATE")
        try:
            # Check inside the reservation: another connection may have
            # changed journal mode since startup, but cannot change it now.
            require_safe_sqlite(journal_mode=self._conn.execute("PRAGMA journal_mode").fetchone()[0])
        except BaseException:
            self._conn.rollback()
            raise

    def _init_schema(self) -> None:
        self._begin_write()
        try:
            self._conn.execute("""
            CREATE TABLE IF NOT EXISTS leases (
                lease_id TEXT PRIMARY KEY,
                resource TEXT NOT NULL UNIQUE,
                owner_id TEXT NOT NULL,
                acquired_at TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )""")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_leases_resource ON leases(resource)")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(expires_at)")
            columns = {
                row[1] for row in self._conn.execute("PRAGMA table_info(leases)").fetchall()
            }
            if "renew_count" not in columns:
                self._conn.execute(
                    "ALTER TABLE leases ADD COLUMN renew_count INTEGER NOT NULL DEFAULT 0"
                )
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _emit_lock_event(
        self,
        *,
        path: str,
        owner_id: str,
        action: str,
        lease_id: str,
        duration_held_s: float,
        renew_count: int,
    ) -> None:
        """Best-effort metadata hook; lock correctness never depends on telemetry."""
        try:
            from agentbus.store import EventStore

            lock_name = Path(path).relative_to(self.workspace).as_posix()
            events = EventStore(self.workspace, auto_prune=False)
            try:
                events.publish(
                    topic="system/lock",
                    producer_id="lock-telemetry",
                    schema_version="1.0",
                    payload={
                        "type": "swarm_lock_event",
                        "lock_name": lock_name,
                        "holder": owner_id,
                        "action": action,
                        "duration_held_s": round(max(0.0, duration_held_s), 3),
                        "renew_count": max(0, renew_count),
                    },
                    idempotency_key=f"lock:{lease_id}:{action}:{renew_count}",
                    skip_rbac=True,
                )
            finally:
                events.close()
        except Exception:
            return

    @_serialized
    def close(self) -> None:
        self._resource_finalizer()

    def _delete_expired(self, now: datetime) -> None:
        # `julianday` handles both legacy second-precision rows and new
        # microsecond-precision rows. Raw string comparison would order the
        # two ISO variants incorrectly at the same second.
        self._conn.execute(
            "DELETE FROM leases WHERE julianday(expires_at) <= julianday(?)"
            " AND instr(replace(resource, '\\', '/'), '/.agentbus/wake-locks/') = 0",
            (_fmt(now),),
        )

    def _purge_expired(self) -> None:
        self._begin_write()
        try:
            self._delete_expired(_utc_now())
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _usable_expiry(self, path: str, lease_id: str, owner_id: str) -> str | None:
        # Commit and synchronous best-effort telemetry can each outlast a short
        # TTL. Re-read the fenced row and clock after both, never advertise an
        # expired or replaced capability as a successful acquire/renew.
        row = self._conn.execute(
            "SELECT expires_at FROM leases WHERE resource=? AND lease_id=? AND owner_id=?",
            (path, lease_id, owner_id),
        ).fetchone()
        if row is not None and _parse(row["expires_at"]) > _utc_now():
            return row["expires_at"]
        return None

    def _active_row(self, resource: str) -> sqlite3.Row | None:
        self._purge_expired()
        row = self._conn.execute(
            "SELECT * FROM leases WHERE resource = ?",
            (resource,),
        ).fetchone()
        # The purge commit or this read may itself have consumed the TTL.
        return row if row is not None and _parse(row["expires_at"]) > _utc_now() else None

    @_serialized
    def lock_acquire(
        self,
        resource: str,
        owner_id: str,
        ttl_seconds: int | None = None,
    ) -> dict:
        validate_owner_id(owner_id)
        path = require_advisory_resource(normalize_resource(self.workspace, resource))
        ttl = clamp_ttl(ttl_seconds, self.default_ttl)
        # Serialize purge/check/insert and sample the clock only after waiting
        # for the writer. Otherwise concurrent acquirers can both see no row,
        # or a blocked acquirer can insert a lease that expired while waiting.
        self._begin_write()
        try:
            now = _utc_now()
            self._delete_expired(now)
            existing = self._conn.execute("SELECT * FROM leases WHERE resource=?", (path,)).fetchone()
            if existing and existing["owner_id"] != owner_id:
                self._conn.commit()
                return {
                    "acquired": False, "current_owner": existing["owner_id"],
                    "expires_at": existing["expires_at"], "resource": path,
                }
            if existing:
                lease_id, expires_at = existing["lease_id"], existing["expires_at"]
            else:
                lease_id = str(uuid.uuid4())
                expires_at = _fmt(now + timedelta(seconds=ttl))
                self._conn.execute(
                    "INSERT INTO leases (lease_id, resource, owner_id, acquired_at, expires_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (lease_id, path, owner_id, _fmt(now), expires_at),
                )
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise
        if not existing:
            self._emit_lock_event(
                path=path, owner_id=owner_id, action="acquire", lease_id=lease_id,
                duration_held_s=0, renew_count=0,
            )
        expires_at = self._usable_expiry(path, lease_id, owner_id)
        if expires_at is None:
            return {"acquired": False, "reason": "lease_expired", "resource": path}
        return {
            "acquired": True,
            "lease_id": lease_id,
            "expires_at": expires_at,
            "resource": path,
        }

    @_serialized
    def lock_release(self, resource: str, lease_id: str, owner_id: str) -> dict:
        validate_owner_id(owner_id)
        path = require_advisory_resource(normalize_resource(self.workspace, resource))
        self._begin_write()
        try:
            self._delete_expired(_utc_now())
            row = self._conn.execute(
                "SELECT * FROM leases WHERE resource = ? AND lease_id = ?",
                (path, lease_id),
            ).fetchone()
            if not row:
                self._conn.commit()
                return {"released": True, "resource": path}
            if row["owner_id"] != owner_id:
                raise ValueError("invalid_owner: owner_id does not hold this lease")
            duration = max(0.0, (_utc_now() - _parse(row["acquired_at"])).total_seconds())
            renew_count = int(row["renew_count"] or 0)
            self._conn.execute(
                "DELETE FROM leases WHERE lease_id = ?",
                (lease_id,),
            )
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise
        self._emit_lock_event(
            path=path,
            owner_id=owner_id,
            action="release",
            lease_id=lease_id,
            duration_held_s=duration,
            renew_count=renew_count,
        )
        return {"released": True, "resource": path}

    @_serialized
    def lock_renew(
        self,
        resource: str,
        lease_id: str,
        owner_id: str,
        ttl_seconds: int | None = None,
    ) -> dict:
        validate_owner_id(owner_id)
        path = require_advisory_resource(normalize_resource(self.workspace, resource))
        ttl = clamp_ttl(ttl_seconds, self.default_ttl)
        self._begin_write()
        try:
            now = _utc_now()
            self._delete_expired(now)
            row = self._conn.execute(
                "SELECT * FROM leases WHERE resource = ? AND lease_id = ?",
                (path, lease_id),
            ).fetchone()
            if not row or row["owner_id"] != owner_id:
                self._conn.commit()
                return {"renewed": False, "resource": path}
            expires = now + timedelta(seconds=ttl)
            renew_count = int(row["renew_count"] or 0) + 1
            self._conn.execute(
                "UPDATE leases SET expires_at = ?, renew_count = ? WHERE lease_id = ?",
                (_fmt(expires), renew_count, lease_id),
            )
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise
        duration = max(0.0, (now - _parse(row["acquired_at"])).total_seconds())
        self._emit_lock_event(
            path=path,
            owner_id=owner_id,
            action="renew",
            lease_id=lease_id,
            duration_held_s=duration,
            renew_count=renew_count,
        )
        expires_at = self._usable_expiry(path, lease_id, owner_id)
        if expires_at is None:
            return {"renewed": False, "reason": "lease_expired", "resource": path}
        return {"renewed": True, "expires_at": expires_at, "resource": path}

    @_serialized
    def lock_status(self, resource: str) -> dict:
        path = require_advisory_resource(normalize_resource(self.workspace, resource))
        row = self._active_row(path)
        if not row:
            return {
                "locked": False,
                "resource": path,
            }
        return {
            "locked": True,
            "resource": path,
            "lease_id": row["lease_id"],
            "current_owner": row["owner_id"],
            "acquired_at": row["acquired_at"],
            "expires_at": row["expires_at"],
        }
