"""SQLite-backed event store."""

from __future__ import annotations

import importlib
import json
import logging
import os
import sqlite3
import weakref
import uuid
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Self

from agentbus.artifacts import extract_artifacts
from agentbus.canonical import GENESIS_HASH, event_digest
from agentbus.intercepts import DEFAULT_TTL_MINUTES, hitl_disabled, match_rule
from agentbus.retry import (
    RetryExhaustedError,
    call_with_retry,
    default_publish_policy,
    is_transient_sqlite_error,
)
from agentbus.tracing import (
    generate_span_id,
    normalize_parent_span_id,
    normalize_trace_id,
)

if TYPE_CHECKING:
    from agentbus.mcpsafe import PolicyEnforcer


def _lazy(module: str, name: str):
    def invoke(*args, **kwargs):
        return getattr(importlib.import_module(module), name)(*args, **kwargs)

    invoke.__name__ = name
    return invoke


def _identity_error():
    return getattr(importlib.import_module("agentbus.identity"), "IdentityError")


VerificationResult = _lazy("agentbus.identity", "VerificationResult")
identity_configured = _lazy("agentbus.identity", "configured")
load_trust_state = _lazy("agentbus.identity", "load_trust_state")
prune_expired_delegations = _lazy("agentbus.identity", "prune_expired_delegations")
sign_event_envelope = _lazy("agentbus.identity", "sign_event_envelope")
topic_restricted = _lazy("agentbus.identity", "topic_restricted")
validate_typed_action = _lazy("agentbus.identity", "validate_typed_action")
verify_envelope = _lazy("agentbus.identity", "verify_envelope")
check_approve_rbac = _lazy("agentbus.rbac", "check_approve_rbac")
check_publish_rbac = _lazy("agentbus.rbac", "check_publish_rbac")
validate_payload = _lazy("agentbus.schemas", "validate_payload")

DEAD_LETTER_TOPIC = "okf/dead-letter"

STATUS_PUBLISHED = "PUBLISHED"
STATUS_PENDING = "PENDING_APPROVAL"
STATUS_REJECTED = "REJECTED"
STATUS_TIMEOUT_FAILED = "TIMEOUT_FAILED"
SLA_BREACH_REASON = "SLA_BREACH"
CONTENT_DEDUP_SECONDS = int(os.environ.get("AGENTBUS_CONTENT_DEDUP_SECONDS", "60"))


class DurableJournalRequiredError(RuntimeError):
    """A write requires reopening the store with durable journaling."""


@dataclass
class Event:
    event_id: int
    topic: str
    producer_id: str
    timestamp: str
    schema_version: str
    payload: dict
    causation_id: int | None
    idempotency_key: str | None
    status: str = STATUS_PUBLISHED
    pending_until: str | None = None
    rejection_reason: str | None = None
    sla_timeout_minutes: int | None = None
    sla_deadline: str | None = None
    sla_cleared: bool = False
    trace_id: str | None = None
    span_id: str | None = None
    parent_span_id: str | None = None
    identity_envelope: dict | None = None
    verification_status: str = "legacy_unverified"
    verification_reason: str | None = None

    def to_dict(self) -> dict:
        data = {
            "event_id": self.event_id,
            "topic": self.topic,
            "producer_id": self.producer_id,
            "timestamp": self.timestamp,
            "schema_version": self.schema_version,
            "payload": self.payload,
            "causation_id": self.causation_id,
            "idempotency_key": self.idempotency_key,
            "status": self.status,
        }
        if self.pending_until:
            data["pending_until"] = self.pending_until
        if self.rejection_reason:
            data["rejection_reason"] = self.rejection_reason
        if self.sla_timeout_minutes is not None:
            data["sla_timeout_minutes"] = self.sla_timeout_minutes
        if self.sla_deadline:
            data["sla_deadline"] = self.sla_deadline
        if self.sla_cleared:
            data["sla_cleared"] = True
        if self.trace_id:
            data["trace_id"] = self.trace_id
        if self.span_id:
            data["span_id"] = self.span_id
        if self.parent_span_id:
            data["parent_span_id"] = self.parent_span_id
        data["verification_status"] = self.verification_status
        if self.identity_envelope:
            data["identity_envelope"] = self.identity_envelope
        if self.verification_reason:
            data["verification_reason"] = self.verification_reason
        return data


def _sqlite_windows_defaults() -> bool:
    return os.name == "nt"


class EventStore:
    def __init__(
        self,
        workspace: Path,
        retention_days: int = 7,
        *,
        auto_prune: bool = True,
        allow_unsafe_sqlite: bool = False,
    ) -> None:
        from agentbus.workspace_guard import assert_workspace_supported

        self.workspace = assert_workspace_supported(workspace)
        self._allow_unsafe_sqlite = allow_unsafe_sqlite
        self.retention_days = retention_days
        self._mcpsafe: PolicyEnforcer | None = None
        from agentbus.state_directory import ensure_state_directory

        ensure_state_directory(self.workspace)
        db_dir = self.workspace / ".agentbus"
        self.db_path = db_dir / "events.db"
        from agentbus.source_connection import SourceLifetime

        self._source_lifetime = SourceLifetime(self.workspace)
        self._restore_lock_fd = self._source_lifetime.fd
        self._resource_finalizer = weakref.finalize(self, self._source_lifetime.close)
        try:
            from agentbus.workspace_identity import ensure_workspace_id

            ensure_workspace_id(self.workspace)
            if self.db_path.is_symlink():
                raise ValueError("events database must not be a symlink")
            self._conn = self._source_lifetime.connect(check_same_thread=False)
            self._conn.row_factory = sqlite3.Row
            had_events_table = bool(self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'"
            ).fetchone())
            if self._schema_current():
                self._configure_pragmas(allow_unsafe_sqlite=allow_unsafe_sqlite)
            else:
                from agentbus.restore_lock import event_store_initialization_lock

                # Journal-mode changes cannot run in a SQLite transaction.
                # Serialize only cold startup, then reserve the SQLite writer
                # before inspecting or modifying any migration state.
                with event_store_initialization_lock(self.workspace):
                    self._configure_pragmas(allow_unsafe_sqlite=allow_unsafe_sqlite)
                    self._init_schema()
            self._install_sla_authority(origin="migrated" if had_events_table else "fresh")
            self._last_sla_expiry_decision = None
            # Monitor/TUI hot paths avoid competing for a write lock.
            if auto_prune:
                try:
                    self.prune_expired()
                except (sqlite3.IntegrityError, sqlite3.OperationalError) as exc:
                    logging.getLogger(__name__).warning("Startup retention pruning skipped: %s", exc)
        except BaseException:
            self.close()
            raise

    def set_mcpsafe(self, enforcer: PolicyEnforcer | None) -> None:
        """Attach or clear optional mcpsafe PolicyEnforcer."""
        self._mcpsafe = enforcer

    def _configure_pragmas(self, *, allow_unsafe_sqlite: bool = False) -> None:
        """OS-aware SQLite PRAGMAs (Windows avoids WAL under concurrent AV locks).

        Defaults:
        - POSIX: ``WAL`` on safe SQLite runtimes, otherwise ``DELETE``,
          + ``busy_timeout=5000``
        - Windows: ``MEMORY`` + ``busy_timeout=10000`` (best-effort under EDR/AV;
          weaker durability than DELETE/WAL on hard crash)

        Override with ``AGENTBUS_SQLITE_JOURNAL`` (case-insensitive) to one of:
        ``WAL``, ``MEMORY``, ``DELETE``, ``TRUNCATE``, ``PERSIST``, ``OFF``.
        ``OFF`` is upgraded to ``DELETE``: workflows require rollback support.
        Optional ``AGENTBUS_SQLITE_BUSY_TIMEOUT`` (milliseconds).
        Prefer a single MCP writer process; PRAGMAs only reduce lock storms.
        """
        # Whitelist must match the docstring above.
        _JOURNAL_MODES = frozenset(
            {"WAL", "MEMORY", "DELETE", "TRUNCATE", "PERSIST", "OFF"}
        )
        from agentbus.sqlite_safety import require_safe_sqlite, sqlite_runtime_safe

        windows = _sqlite_windows_defaults()
        override = (os.environ.get("AGENTBUS_SQLITE_JOURNAL") or "").strip().upper()
        explicit_journal = override in _JOURNAL_MODES
        if explicit_journal:
            journal = override
        elif windows:
            journal = "MEMORY"
        elif (
            sqlite_runtime_safe()
            or allow_unsafe_sqlite
            or os.environ.get("AGENTBUS_ALLOW_UNSAFE_SQLITE") == "1"
        ):
            journal = "WAL"
        else:
            journal = "DELETE"
            logging.getLogger(__name__).warning(
                "SQLite runtime is vulnerable to the WAL-reset bug; defaulting to DELETE journal mode"
            )
        if journal == "OFF":
            journal = "DELETE"
        try:
            busy = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
        except ValueError:
            busy = 0
        if busy <= 0:
            busy = 10000 if windows else 5000
        self._conn.execute(f"PRAGMA busy_timeout = {busy}")
        # EXTRA also syncs the journal directory after DELETE-mode commits;
        # in WAL mode it retains FULL's commit durability.
        self._conn.execute("PRAGMA synchronous = EXTRA")
        # Capture is persistent, but synchronous is connection-local. Every
        # reopened writer must durably commit the source event and its outbox.
        if journal in {"MEMORY", "OFF"} and EventStore._has_durable_backlog(self):
            journal = "DELETE"
        self._conn.execute("PRAGMA foreign_keys = ON")
        if journal == "WAL":
            require_safe_sqlite(allow_unsafe_sqlite=allow_unsafe_sqlite, journal_mode=journal)
        try:
            actual = self._conn.execute(f"PRAGMA journal_mode = {journal}").fetchone()[0]
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", 0) & 0xFF not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            actual = self._conn.execute("PRAGMA journal_mode").fetchone()[0]
            if not (isinstance(actual, str) and (
                    actual.upper() in {journal, "WAL"} or
                    (not explicit_journal and journal == "WAL"
                     and actual.upper() in {"WAL", "DELETE", "TRUNCATE", "PERSIST"}))):
                raise
        if not isinstance(actual, str) or actual.upper() not in _JOURNAL_MODES:
            raise RuntimeError(f"Invalid SQLite journal mode: {actual!r}")
        if actual.upper() == "WAL":
            require_safe_sqlite(allow_unsafe_sqlite=allow_unsafe_sqlite, journal_mode=actual)
        if actual.upper() != journal:
            logging.getLogger(__name__).warning(
                "SQLite retained journal mode %s instead of requested %s", actual, journal
            )
        self._journal_mode = actual.upper()
        self._busy_timeout_ms = busy

    def _init_schema(self) -> None:
        # The version is written last in the migration transaction. Warm
        # monitor opens need no writer lock, even with a busy source publisher.
        if self._schema_current():
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._require_durable_capture()
            if not self._schema_current():
                self._migrate_schema_locked()
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _install_sla_authority(self, *, origin: str) -> None:
        """Repair a missing or changed timeout fence without locking warm opens."""
        from agentbus.sla_authority import install, needs_install

        if not needs_install(self._conn):
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            if needs_install(self._conn):
                install(self._conn, origin=origin)
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _schema_current(self) -> bool:
        if not self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_version'"
        ).fetchone():
            return False
        row = self._conn.execute(
            "SELECT version FROM schema_version WHERE component='event_store'"
        ).fetchone()
        return row is not None and row[0] >= 22

    def _schema_statements(self, script: str) -> None:
        # These fixed schema fragments contain no triggers or quoted semicolons.
        # executescript would implicitly commit the migration's reservation.
        for statement in script.split(";"):
            if statement.strip():
                self._conn.execute(statement)

    def _migrate_schema_locked(self) -> None:
        self._schema_statements(
            """
            CREATE TABLE IF NOT EXISTS schema_version (
                component TEXT PRIMARY KEY,
                version INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS identity_nonces (
                key_id TEXT NOT NULL,
                nonce TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                event_id INTEGER,
                PRIMARY KEY (key_id, nonce)
            );
            CREATE TABLE IF NOT EXISTS identity_key_high_water (
                key_id TEXT PRIMARY KEY,
                max_timestamp TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT NOT NULL,
                producer_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                payload TEXT NOT NULL,
                causation_id INTEGER,
                idempotency_key TEXT UNIQUE
            );
            CREATE INDEX IF NOT EXISTS idx_events_topic_id ON events(topic, event_id);
            """
        )
        self._migrate_hitl_columns()
        self._migrate_sla_columns()
        self._migrate_trace_columns()
        self._migrate_artifacts_table()
        self._migrate_identity_columns()
        self._migrate_scoped_idempotency()
        self._migrate_fast_ledger()
        self._conn.execute(
            "INSERT INTO schema_version(component, version) VALUES('event_store', 22) "
            "ON CONFLICT(component) DO UPDATE SET version=MAX(version, 22)"
        )

    def _migrate_fast_ledger(self) -> None:
        """Add the forward hash chain and materialized status projections.

        Existing rows are deliberately not rewritten. Their highest event id is
        retained as a legacy checkpoint; the first new row chains from its
        deterministic immutable-envelope digest.
        """
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS sla_retention_pins (event_id INTEGER PRIMARY KEY)"
        )
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS event_chain_archive (event_id INTEGER PRIMARY KEY, "
            "prev_hash TEXT NOT NULL, hash TEXT NOT NULL)"
        )
        self._schema_statements(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS counters (
                name TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            """
        )
        self._add_column_if_missing(
            "prev_hash", "ALTER TABLE events ADD COLUMN prev_hash TEXT"
        )
        self._add_column_if_missing("hash", "ALTER TABLE events ADD COLUMN hash TEXT")
        self._conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_hash "
            "ON events(hash) WHERE hash IS NOT NULL"
        )
        checkpoint = self._meta("checkpoint_event_id")
        if checkpoint is None:
            row = self._conn.execute(
                "SELECT * FROM events ORDER BY event_id DESC LIMIT 1"
            ).fetchone()
            if row is None:
                checkpoint_id = 0
                checkpoint_hash = GENESIS_HASH
                legacy_checkpoint = "0"
            else:
                checkpoint_id = int(row["event_id"])
                checkpoint_hash = event_digest(
                    GENESIS_HASH,
                    self._chain_body_from_row(row, prev_hash=GENESIS_HASH),
                )
                legacy_checkpoint = "1"
            self._set_meta("checkpoint_event_id", str(checkpoint_id))
            self._set_meta("checkpoint_hash", checkpoint_hash)
            self._set_meta("checkpoint_legacy", legacy_checkpoint)
        if self._meta("legacy_anchor_event_id") is None and self._meta("checkpoint_legacy") == "1":
            self._set_meta("legacy_anchor_event_id", self._meta("checkpoint_event_id") or "0")
            self._set_meta("legacy_anchor_hash", self._meta("checkpoint_hash") or GENESIS_HASH)

        if self._meta("counter_projection_version") != "1":
            self._rebuild_counters_locked()
            self._set_meta("counter_projection_version", "1")

    def _meta(self, key: str) -> str | None:
        row = self._conn.execute(
            "SELECT value FROM meta WHERE key = ?", (key,)
        ).fetchone()
        return None if row is None else str(row["value"])

    def _set_meta(self, key: str, value: str) -> None:
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    def _counter(self, name: str, delta: int) -> None:
        if delta == 0:
            return
        self._conn.execute(
            "INSERT INTO counters(name, value) VALUES(?, ?) "
            "ON CONFLICT(name) DO UPDATE SET value = value + excluded.value",
            (name, delta),
        )

    def _set_counter(self, name: str, value: int) -> None:
        self._conn.execute(
            "INSERT INTO counters(name, value) VALUES(?, ?) "
            "ON CONFLICT(name) DO UPDATE SET value = excluded.value",
            (name, int(value)),
        )

    def _rebuild_counters_locked(self) -> None:
        self._conn.execute("DELETE FROM counters")
        row = self._conn.execute(
            """
            SELECT COUNT(*) AS total,
                   COALESCE(MAX(event_id), 0) AS latest,
                   COALESCE(SUM(status = ?), 0) AS pending,
                   COALESCE(SUM(status = ? AND sla_cleared = 0
                                AND sla_deadline IS NOT NULL), 0) AS sla_active
            FROM events
            """,
            (STATUS_PENDING, STATUS_PUBLISHED),
        ).fetchone()
        self._set_counter("total_events", int(row["total"]))
        self._set_counter("latest_event_id", int(row["latest"]))
        self._set_counter("pending_approval", int(row["pending"]))
        self._set_counter("sla_active", int(row["sla_active"]))
        for topic_row in self._conn.execute(
            "SELECT topic, COUNT(*) AS total FROM events GROUP BY topic"
        ).fetchall():
            self._set_counter(f"topic.{topic_row['topic']}", int(topic_row["total"]))

    @staticmethod
    def _chain_body_from_row(
        row: sqlite3.Row, *, prev_hash: str | None = None
    ) -> dict:
        """Return the immutable stored envelope covered by the hash chain.

        Mutable workflow columns (approval status, SLA clearance, and log
        projection state) are intentionally excluded; changing those through
        their supported transitions must not invalidate later events.
        """
        keys = set(row.keys())

        def value(name: str):
            return row[name] if name in keys else None

        return {
            "event_id": int(row["event_id"]),
            "prev_hash": prev_hash if prev_hash is not None else value("prev_hash"),
            "topic": row["topic"],
            "producer_id": row["producer_id"],
            "timestamp": row["timestamp"],
            "schema_version": row["schema_version"],
            # Bind the exact stored JSON text, not only its parsed meaning.
            "payload": row["payload"],
            "causation_id": value("causation_id"),
            "idempotency_key": value("idempotency_key"),
            "scoped_idempotency_key": value("scoped_idempotency_key"),
            "sla_timeout_minutes": value("sla_timeout_minutes"),
            "trace_id": value("trace_id"),
            "span_id": value("span_id"),
            "parent_span_id": value("parent_span_id"),
            "identity_envelope": value("identity_envelope"),
            "verification_status": value("verification_status"),
            "verification_reason": value("verification_reason"),
        }

    def _migrate_artifacts_table(self) -> None:
        self._schema_statements(
            """
            CREATE TABLE IF NOT EXISTS artifacts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id INTEGER NOT NULL,
                type TEXT NOT NULL,
                name TEXT NOT NULL,
                content_blob TEXT NOT NULL,
                FOREIGN KEY (event_id) REFERENCES events(event_id)
            );
            CREATE INDEX IF NOT EXISTS idx_artifacts_event_id ON artifacts(event_id);
            """
        )
        artifact_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(artifacts)").fetchall()
        }
        if "sha256" not in artifact_cols:
            self._conn.execute("ALTER TABLE artifacts ADD COLUMN sha256 TEXT")
        if "size_bytes" not in artifact_cols:
            self._conn.execute("ALTER TABLE artifacts ADD COLUMN size_bytes INTEGER")

    def _migrate_identity_columns(self) -> None:
        self._add_column_if_missing(
            "identity_envelope", "ALTER TABLE events ADD COLUMN identity_envelope TEXT"
        )
        self._add_column_if_missing(
            "verification_status",
            "ALTER TABLE events ADD COLUMN verification_status TEXT NOT NULL "
            "DEFAULT 'legacy_unverified'",
        )
        self._add_column_if_missing(
            "verification_reason",
            "ALTER TABLE events ADD COLUMN verification_reason TEXT",
        )

    def _migrate_scoped_idempotency(self) -> None:
        self._add_column_if_missing(
            "scoped_idempotency_key",
            "ALTER TABLE events ADD COLUMN scoped_idempotency_key TEXT",
        )
        self._conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_producer_idempotency "
            "ON events(producer_id, scoped_idempotency_key) "
            "WHERE scoped_idempotency_key IS NOT NULL"
        )

    def _add_column_if_missing(self, column: str, ddl: str) -> bool:
        """Idempotent ADD COLUMN; tolerate concurrent migrators (duplicate column)."""
        cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(events)").fetchall()
        }
        if column in cols:
            return False
        try:
            self._conn.execute(ddl)
            return True
        except sqlite3.OperationalError as exc:
            # Concurrent EventStore opens can both pass the PRAGMA check.
            if "duplicate column" in str(exc).lower():
                return False
            raise

    def _migrate_trace_columns(self) -> None:
        self._add_column_if_missing(
            "trace_id", "ALTER TABLE events ADD COLUMN trace_id TEXT"
        )
        self._add_column_if_missing(
            "span_id", "ALTER TABLE events ADD COLUMN span_id TEXT"
        )
        self._add_column_if_missing(
            "parent_span_id", "ALTER TABLE events ADD COLUMN parent_span_id TEXT"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_trace_id ON events(trace_id)"
        )

    def _migrate_sla_columns(self) -> None:
        self._add_column_if_missing(
            "sla_timeout_minutes",
            "ALTER TABLE events ADD COLUMN sla_timeout_minutes INTEGER",
        )
        self._add_column_if_missing(
            "sla_deadline", "ALTER TABLE events ADD COLUMN sla_deadline TEXT"
        )
        self._add_column_if_missing(
            "sla_cleared",
            "ALTER TABLE events ADD COLUMN sla_cleared INTEGER NOT NULL DEFAULT 0",
        )

    def _migrate_hitl_columns(self) -> None:
        self._add_column_if_missing(
            "status",
            f"ALTER TABLE events ADD COLUMN status TEXT NOT NULL DEFAULT '{STATUS_PUBLISHED}'",
        )
        self._add_column_if_missing(
            "pending_until", "ALTER TABLE events ADD COLUMN pending_until TEXT"
        )
        self._add_column_if_missing(
            "rejection_reason", "ALTER TABLE events ADD COLUMN rejection_reason TEXT"
        )
        added_proj = self._add_column_if_missing(
            "projected_to_log",
            "ALTER TABLE events ADD COLUMN projected_to_log INTEGER NOT NULL DEFAULT 0",
        )
        if added_proj:
            self._conn.execute("UPDATE events SET projected_to_log = 1")
        self._conn.execute(
            f"UPDATE events SET status = '{STATUS_PUBLISHED}' WHERE status IS NULL OR status = ''"
        )

    def close(self) -> None:
        self._source_lifetime.close()
        self._resource_finalizer.detach()
        self._restore_lock_fd = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def prune_expired(self) -> int:
        """Delete a contiguous expired chain prefix, preserving pinned inbox work."""
        with self._source_lifetime.mutex:
            return self._prune_expired_locked()

    def inbox_sla_cleared(self, event_id: int) -> bool:
        with self._source_lifetime.mutex:
            if not self._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_sla_cleared'").fetchone():
                return False
            return self._conn.execute("SELECT 1 FROM inbox_outbox_sla_cleared WHERE event_id=?", (event_id,)).fetchone() is not None

    def _prune_expired_locked(self) -> int:
        if self.retention_days <= 0:
            return 0
        cutoff = datetime.now(timezone.utc) - timedelta(days=self.retention_days)
        cutoff_str = cutoff.strftime("%Y-%m-%dT%H:%M:%SZ")
        # An empty precheck is only an optimization: all decisions about an
        # actual deletion are made again under the write lock below.
        tables = {row[0] for row in self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
            "('inbox_capture_meta', 'inbox_outbox')"
        )}
        pins = []
        if {"inbox_capture_meta", "inbox_outbox"} <= tables:
            pins.append("SELECT event_id FROM inbox_outbox WHERE state='PENDING'")
        bound = (" AND event_id < COALESCE((SELECT MIN(event_id) FROM (" +
                 " UNION ALL ".join(pins) + ")), 9223372036854775807)" if pins else "")
        if self._conn.execute(
            "SELECT 1 FROM events WHERE timestamp < ?" + bound + " LIMIT 1", (cutoff_str,)
        ).fetchone() is None:
            return 0
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._require_durable_capture()
            pinned = None
            capture_version = None
            if self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'"
            ).fetchone():
                capture_version = self._conn.execute(
                    "SELECT version FROM inbox_capture_meta WHERE singleton=1"
                ).fetchone()
                if capture_version is None or capture_version[0] != 2:
                    raise sqlite3.IntegrityError("unsupported inbox capture version")
                from agentbus.task_outbox import _ensure_terminal_capture

                _ensure_terminal_capture(self._conn)
                pinned = self._conn.execute(
                    "SELECT MIN(event_id) FROM inbox_outbox WHERE state='PENDING'"
                ).fetchone()[0]
            if self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hitl_expiry_notices'"
            ).fetchone():
                # Pre-upgrade retries may have committed a notice without its
                # ACK. Keep that receipt until retry can authenticate and ACK it.
                notice_pin = self._conn.execute(
                    "SELECT MIN(e.event_id) FROM hitl_expiry_notices n JOIN events e "
                    "ON e.producer_id='hitl' AND "
                    "(e.scoped_idempotency_key='hitl-expiry-notice:' || n.event_id OR "
                    "(e.scoped_idempotency_key IS NULL AND "
                    "e.idempotency_key='hitl-expiry-notice:' || n.event_id))"
                ).fetchone()[0]
                if notice_pin is not None:
                    pinned = notice_pin if pinned is None else min(pinned, notice_pin)
            checkpoint_id = int(self._meta("checkpoint_event_id") or 0)
            checkpoint_hash = self._meta("checkpoint_hash") or GENESIS_HASH
            legacy_checkpoint = self._meta("checkpoint_legacy") == "1"
            checkpoint_row = None
            expired_ids = []
            resolved_pins = self._conn.execute(
                "SELECT e.* FROM sla_retention_pins p JOIN events e USING(event_id) "
                "WHERE e.timestamp<? AND (e.status<>? OR e.sla_cleared=1 OR e.sla_deadline IS NULL) "
                "ORDER BY p.event_id", (cutoff_str, STATUS_PUBLISHED),
            ).fetchall()
            for row in resolved_pins:
                try:
                    event_id = int(row["event_id"])
                    legacy_anchor_id = int(self._meta("legacy_anchor_event_id") or 0)
                    if row["hash"] is None or row["prev_hash"] is None:
                        # Pre-chain rows have no per-row digest. The retained
                        # legacy anchor is still authenticated by its metadata.
                        if event_id > legacy_anchor_id:
                            raise ValueError("retained SLA source missing chain hash")
                        if event_id == legacy_anchor_id:
                            legacy_hash = self._meta("legacy_anchor_hash") or GENESIS_HASH
                            actual = event_digest(
                                GENESIS_HASH,
                                self._chain_body_from_row(row, prev_hash=GENESIS_HASH),
                            )
                            if actual != legacy_hash:
                                raise ValueError("retained legacy SLA anchor hash mismatch")
                    elif event_digest(row["prev_hash"], self._chain_body_from_row(row)) != row["hash"]:
                        logging.getLogger(__name__).warning(
                            "Retention chain barrier at event %s: retained SLA source hash mismatch",
                            event_id,
                        )
                        continue
                except ValueError as exc:
                    logging.getLogger(__name__).warning(
                        "Retention chain barrier at event %s: %s", row["event_id"], exc
                    )
                    continue
                expired_ids.append(int(row["event_id"]))
            legacy_barrier = False
            if legacy_checkpoint and checkpoint_id > 1:
                legacy_rows = self._conn.execute(
                    "SELECT event_id,timestamp,status,pending_until,sla_cleared,sla_deadline FROM events "
                    "WHERE event_id<? AND NOT EXISTS "
                    "(SELECT 1 FROM sla_retention_pins p WHERE p.event_id=events.event_id) "
                    "ORDER BY event_id", (checkpoint_id,),
                ).fetchall()
                for row in legacy_rows:
                    event_id = int(row["event_id"])
                    if row["timestamp"] >= cutoff_str:
                        legacy_barrier = True
                        break
                    if pinned is not None and event_id >= pinned:
                        legacy_barrier = True
                        break
                    if row["status"] == STATUS_PENDING and row["pending_until"] is not None:
                        legacy_barrier = True
                        break
                    retain_sla_source = (
                        row["status"] == STATUS_PUBLISHED and not row["sla_cleared"]
                        and row["sla_deadline"] is not None
                    )
                    if retain_sla_source:
                        self._conn.execute(
                            "INSERT OR IGNORE INTO sla_retention_pins(event_id) VALUES(?)", (event_id,)
                        )
                    else:
                        expired_ids.append(event_id)
            scan_from = checkpoint_id if legacy_checkpoint else checkpoint_id + 1
            scan_sql = "SELECT * FROM events WHERE event_id>=? ORDER BY event_id ASC"
            scan_args: tuple = (scan_from,)
            if legacy_barrier:
                scan_sql = "SELECT * FROM events WHERE event_id=?"
                scan_args = (checkpoint_id,)
            ids = (row[0] for row in self._conn.execute(
                scan_sql.replace("SELECT *", "SELECT event_id"), scan_args
            ))
            with closing(self._conn.execute(scan_sql, scan_args)) as rows:
                for event_id in ids:
                    try:
                        row = next(rows)
                    except sqlite3.OperationalError as exc:
                        if "Could not decode to UTF-8" not in str(exc):
                            raise
                        logging.getLogger(__name__).warning("Retention chain barrier at event %s: malformed_text", event_id)
                        break
                    event_id = int(row["event_id"])
                    if row["timestamp"] >= cutoff_str or (pinned is not None and event_id >= pinned):
                        break
                    # Until approval/rejection commits, a timed pending source
                    # is itself the durable record for a deferred expiry retry.
                    if row["status"] == STATUS_PENDING and row["pending_until"] is not None:
                        break
                    # Keep the unresolved source row as durable SLA intent, but
                    # continue validating the chain and pruning later expired
                    # rows. The checkpoint may advance across retained rows:
                    # SLA state is mutable and excluded from the event hash.
                    retain_sla_source = (
                        row["status"] == STATUS_PUBLISHED and not row["sla_cleared"]
                        and row["sla_deadline"] is not None
                    )
                    try:
                        if event_id == checkpoint_id and legacy_checkpoint:
                            if event_digest(GENESIS_HASH, self._chain_body_from_row(row, prev_hash=GENESIS_HASH)) != checkpoint_hash:
                                break
                            if retain_sla_source:
                                self._conn.execute(
                                    "INSERT OR IGNORE INTO sla_retention_pins(event_id) VALUES(?)", (event_id,)
                                )
                            else:
                                expired_ids.append(event_id)
                            continue
                        if event_id > checkpoint_id:
                            if (row["prev_hash"] != checkpoint_hash or row["hash"] is None
                                    or event_digest(checkpoint_hash, self._chain_body_from_row(row)) != row["hash"]):
                                break
                            checkpoint_row = row
                            checkpoint_hash = row["hash"]
                    except ValueError as exc:
                        logging.getLogger(__name__).warning("Retention chain barrier at event %s: %s", event_id, exc)
                        break
                    if retain_sla_source:
                        self._conn.execute(
                            "INSERT OR IGNORE INTO sla_retention_pins(event_id) VALUES(?)", (event_id,)
                        )
                    if not retain_sla_source:
                        expired_ids.append(event_id)
            if not expired_ids and checkpoint_row is None:
                self._conn.commit()
                return 0
            # The counter query also binds two statuses. Chunk statements, not
            # transactions: the entire ordered prefix and checkpoint stay atomic.
            batch_size = self._conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 2
            expired_ids = list(dict.fromkeys(expired_ids))
            if batch_size < 1:
                raise sqlite3.OperationalError("retention pruning requires at least three SQL variables")
            has_capture = self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'"
            ).fetchone()
            has_outbox = self._conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'"
            ).fetchone()
            removed = []
            deleted = 0
            for start in range(0, len(expired_ids), batch_size):
                batch = expired_ids[start:start + batch_size]
                placeholders = ",".join("?" for _ in batch)
                self._conn.execute(
                    f"INSERT OR IGNORE INTO event_chain_archive(event_id,prev_hash,hash) "
                    f"SELECT event_id,prev_hash,hash FROM events WHERE event_id IN ({placeholders}) "
                    "AND prev_hash IS NOT NULL AND hash IS NOT NULL", batch,
                )
                if has_outbox:
                    self._conn.execute("CREATE TABLE IF NOT EXISTS inbox_outbox_sla_cleared (event_id INTEGER PRIMARY KEY)")
                    self._conn.execute(
                        f"INSERT OR IGNORE INTO inbox_outbox_sla_cleared SELECT e.event_id FROM events e "
                        f"WHERE e.event_id IN ({placeholders}) AND e.status='PUBLISHED' AND e.sla_cleared=1 "
                        "AND EXISTS (SELECT 1 FROM inbox_outbox o WHERE o.event_id=e.event_id)", batch,
                    )
                if has_capture:
                    self._conn.execute(
                        f"UPDATE inbox_outbox SET envelope_json=NULL WHERE event_id IN ({placeholders}) AND state='DELIVERED'",
                        batch,
                    )
                removed.extend(self._conn.execute(
                    f"SELECT topic, COUNT(*) AS total, "
                    f"SUM(status = ?) AS pending, "
                    f"SUM(status = ? AND sla_cleared = 0 AND sla_deadline IS NOT NULL) AS sla "
                    f"FROM events WHERE event_id IN ({placeholders}) GROUP BY topic",
                    (STATUS_PENDING, STATUS_PUBLISHED, *batch),
                ).fetchall())
                self._conn.execute(f"DELETE FROM artifacts WHERE event_id IN ({placeholders})", batch)
                cur = self._conn.execute(
                    f"DELETE FROM events WHERE event_id IN ({placeholders})", batch,
                )
                deleted += cur.rowcount
                self._conn.execute(
                    f"DELETE FROM sla_retention_pins WHERE event_id IN ({placeholders})", batch,
                )
            if checkpoint_row is not None:
                self._set_meta("checkpoint_event_id", str(checkpoint_row["event_id"]))
                self._set_meta("checkpoint_hash", str(checkpoint_row["hash"]))
                self._set_meta("checkpoint_legacy", "0")
            oldest_pin = self._conn.execute(
                "SELECT MIN(event_id) FROM sla_retention_pins"
            ).fetchone()[0]
            if oldest_pin is None:
                self._conn.execute("DELETE FROM event_chain_archive")
            else:
                self._conn.execute(
                    "DELETE FROM event_chain_archive WHERE event_id<=?", (oldest_pin,)
                )
            for row in removed:
                self._counter("total_events", -row["total"])
                self._counter(f"topic.{row['topic']}", -row["total"])
                self._counter("pending_approval", -row["pending"])
                self._counter("sla_active", -row["sla"])
            self._set_counter("latest_event_id", max(
                int(self._meta("checkpoint_event_id") or 0),
                self._conn.execute("SELECT COALESCE(MAX(event_id), 0) FROM events").fetchone()[0],
            ))
            self._conn.commit()
            return deleted
        except BaseException:
            self._conn.rollback()
            raise

    def expire_pending(self) -> list[int]:
        """Auto-reject pending events past pending_until. Returns rejected event ids."""
        self._retry_expiry_notices()
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows = self._conn.execute(
            """
            SELECT event_id FROM events
            WHERE status = ? AND pending_until IS NOT NULL AND pending_until < ?
            """,
            (STATUS_PENDING, now),
        ).fetchall()
        rejected: list[int] = []
        for row in rows:
            try:
                result = self.reject_event(
                    row["event_id"],
                    reviewer_id="hitl",
                    reason="auto-rejected: approval TTL expired",
                )
            except Exception as exc:
                if isinstance(exc, ValueError) and str(exc).startswith("event_not_pending:"):
                    continue
                # Keep explicit reject_event's atomic notice contract. Only
                # automatic expiry may durably defer an unavailable notice.
                try:
                    if self._defer_expired_rejection(row["event_id"], now):
                        rejected.append(row["event_id"])
                except Exception as deferred:
                    # The pending source itself retains the expiry intent if
                    # storage or authority is unavailable. It stays invisible,
                    # and approve_event independently rejects elapsed deadlines.
                    logging.getLogger(__name__).warning(
                        "Automatic approval expiry deferred for event %s (%s)",
                        row["event_id"], type(deferred).__name__,
                    )
                continue
            rejected.append(result["event_id"])
        return rejected

    @staticmethod
    def _rejection_notice_payload(event: Event, reason: str) -> dict:
        original_summary = event.payload.get("summary", "")
        if not isinstance(original_summary, str):
            original_summary = ""
        return {
            "from": "hitl", "to": event.producer_id,
            "summary": (
                f"REJECTED event {event.event_id} on {event.topic}: {reason}. "
                f"Original: {original_summary[:200]}"
            ),
            "links": [f"event://{event.event_id}"],
        }

    def _defer_expired_rejection(self, event_id: int, now: str) -> bool:
        """Commit authorized expiry and its notice intent in one transaction."""
        with self._source_lifetime.mutex:
            return self._defer_expired_rejection_locked(event_id, now)

    def _defer_expired_rejection_locked(self, event_id: int, now: str) -> bool:
        check_approve_rbac(self.workspace, reviewer_id="hitl")
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._require_durable_capture()
            if self._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() in {"memory", "off"}:
                raise RuntimeError("durable approval expiry notice requires durable journaling")
            row = self._conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
            event = self._authoritative_event_from_row(row) if row is not None else None
            if (event is None or event.status != STATUS_PENDING or not event.pending_until
                    or event.pending_until >= now):
                self._conn.rollback()
                return False
            reason = "auto-rejected: approval TTL expired"
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS hitl_expiry_notices ("
                "event_id INTEGER PRIMARY KEY, schema_version TEXT NOT NULL, payload TEXT NOT NULL)"
            )
            self._conn.execute(
                "INSERT INTO hitl_expiry_notices VALUES(?,?,?)",
                (event_id, event.schema_version, json.dumps(self._rejection_notice_payload(event, reason))),
            )
            self._conn.execute(
                "UPDATE events SET status=?,pending_until=NULL,rejection_reason=? WHERE event_id=?",
                (STATUS_REJECTED, reason, event_id),
            )
            self._counter("pending_approval", -1)
            self._conn.commit()
            return True
        except BaseException:
            self._conn.rollback()
            raise

    def _retry_expiry_notices(self) -> None:
        """Retry a bounded durable backlog through normal identity validation."""
        with self._source_lifetime.mutex:
            self._retry_expiry_notices_locked()

    def _retry_expiry_notices_locked(self) -> None:
        if not self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='hitl_expiry_notices'"
        ).fetchone():
            return
        cursor = int(self._meta("hitl_expiry_retry_cursor") or 0)
        rows = self._conn.execute(
            "SELECT event_id,schema_version,payload FROM hitl_expiry_notices "
            "WHERE event_id>? ORDER BY event_id LIMIT 100", (cursor,),
        ).fetchall()
        if len(rows) < 100:
            rows += self._conn.execute(
                "SELECT event_id,schema_version,payload FROM hitl_expiry_notices "
                "WHERE event_id<=? ORDER BY event_id LIMIT ?", (cursor, 100 - len(rows)),
            ).fetchall()
        class _NoticeAlreadyAcknowledged(Exception):
            pass

        class _ExpiryNoticeConflict(Exception):
            pass

        def acknowledge(event_id: int) -> None:
            # Called under publish's writer reservation, before insertion. Both
            # changes roll back on any insert/nonce/hash/commit failure.
            if self._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() in {"memory", "off"}:
                raise RuntimeError("durable approval expiry notice requires durable journaling")
            if self._conn.execute(
                "DELETE FROM hitl_expiry_notices WHERE event_id=?", (event_id,)
            ).rowcount != 1:
                # Another retry can finish after this batch's read, even if
                # retention has already removed its published notice.
                raise _NoticeAlreadyAcknowledged

        for row in rows:
            try:
                payload = json.loads(row["payload"])
                event, duplicate = self.publish(
                    topic="okf/handoff", producer_id="hitl", schema_version=row["schema_version"],
                    payload=payload, causation_id=row["event_id"],
                    idempotency_key=f"hitl-expiry-notice:{row['event_id']}",
                    skip_intercept=True, skip_rbac=True,
                    _before_insert=lambda: acknowledge(row["event_id"]),
                )
                if duplicate:
                    # Reconcile a retained pre-upgrade notice (or concurrent
                    # idempotency winner) without inserting a second event.
                    self._conn.execute("BEGIN IMMEDIATE")
                    try:
                        self._require_durable_capture()
                        # The key alone proves neither delivery nor notice identity.
                        # Re-read and authenticate under the ACK writer reservation.
                        retained = self._conn.execute(
                            "SELECT * FROM events WHERE event_id=?", (event.event_id,),
                        ).fetchone()
                        notice = self._authoritative_event_from_row(retained) if retained is not None else None
                        if (notice is None or notice.topic != "okf/handoff" or notice.producer_id != "hitl"
                                or notice.schema_version != row["schema_version"]
                                or notice.causation_id != row["event_id"] or notice.payload != payload
                                or notice.status != STATUS_PUBLISHED):
                            raise _ExpiryNoticeConflict
                        acknowledge(row["event_id"])
                        self._conn.commit()
                    except BaseException:
                        self._conn.rollback()
                        raise
            except _NoticeAlreadyAcknowledged:
                self._conn.rollback()
            except Exception as exc:
                self._conn.rollback()
                logging.getLogger(__name__).warning(
                    "Approval expiry notice remains queued for event %s (%s)",
                    row["event_id"], type(exc).__name__,
                )
        if rows:
            started = False
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                started = True
                self._require_durable_capture()
                self._set_meta("hitl_expiry_retry_cursor", str(rows[-1]["event_id"]))
                self._conn.commit()
            except DurableJournalRequiredError:
                if started:
                    self._conn.rollback()
                logging.getLogger(__name__).warning(
                    "Approval expiry retry cursor remains at its last commit; reopen store for durable capture",
                )
            except sqlite3.OperationalError as exc:
                if started:
                    self._conn.rollback()
                if getattr(exc, "sqlite_errorcode", 0) & 0xFF not in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED,
                ):
                    raise
                logging.getLogger(__name__).warning(
                    "Approval expiry retry cursor remains at its last commit (%s)",
                    type(exc).__name__,
                )
            except BaseException:
                if started:
                    self._conn.rollback()
                raise

    def expire_sla_breaches(self, *, _defer_notice_errors: bool = False, inbox_event_id: int | None = None,
                            _inbox_eligible: Callable[[int], bool] | None = None,
                            _inbox_fence: Callable | None = None,
                            _deferred_out: set[int] | None = None) -> list[int]:
        """Expire only when the authority gate allows it; otherwise preserve all state."""
        from agentbus.sla_authority import evaluate, _test_authorization_active

        decision = evaluate(self._conn, test_authorized=_test_authorization_active())
        self._last_sla_expiry_decision = decision
        if not decision.allowed:
            return []
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        query = """SELECT * FROM events
            WHERE status = ? AND sla_cleared = 0 AND sla_deadline IS NOT NULL
              AND sla_deadline < ?"""
        params: tuple = (STATUS_PUBLISHED, now)
        if inbox_event_id is not None:
            query += " AND event_id = ?"
            params += (inbox_event_id,)
        rows = self._conn.execute(query + " ORDER BY event_id ASC", params).fetchall()
        timed_out: list[int] = []
        for row in rows:
            if _inbox_eligible is not None and not _inbox_eligible(row["event_id"]):
                if _deferred_out is not None:
                    _deferred_out.add(row["event_id"])
                continue
            events = self._authoritative_events_from_rows(
                [row], enforce_replay_window=row["event_id"] != inbox_event_id
            )
            event = events[0] if events else None
            if event is None:
                continue
            class _NoLongerExpired(Exception):
                pass

            held_fence = None

            def transition() -> None:
                nonlocal held_fence
                if _inbox_fence is not None:
                    guard = _inbox_fence(event.event_id)
                    eligible = guard.__enter__()
                    held_fence = guard
                    if not eligible:
                        if _deferred_out is not None:
                            _deferred_out.add(event.event_id)
                        raise _NoLongerExpired
                from agentbus.sla_authority import authorize

                attempt_id = uuid.uuid4().hex
                authorize(self._conn, event.event_id, attempt_id)
                cur = self._conn.execute(
                    "UPDATE events SET status = ? "
                    "WHERE event_id = ? AND status = ? AND sla_cleared = 0 "
                    "AND sla_deadline IS NOT NULL AND sla_deadline < ?",
                    (STATUS_TIMEOUT_FAILED, event.event_id, STATUS_PUBLISHED, now),
                )
                if cur.rowcount != 1:
                    raise _NoLongerExpired
                self._counter("sla_active", -1)

            def revoke_authorization() -> None:
                self._conn.execute(
                    "DELETE FROM sla_timeout_authorizations WHERE event_id = ?",
                    (event.event_id,),
                )

            def release_fence() -> None:
                nonlocal held_fence
                if held_fence is not None:
                    guard, held_fence = held_fence, None
                    guard.__exit__(None, None, None)
            dead_letter_payload = validate_payload(
                DEAD_LETTER_TOPIC,
                {
                    "reason": SLA_BREACH_REASON,
                    "original_event_id": event.event_id,
                    "original_event": event.to_dict(),
                    "summary": (
                        f"SLA breach: no response within "
                        f"{event.sla_timeout_minutes}m for event {event.event_id}"
                    ),
                },
            )
            try:
                self.publish(
                    topic=DEAD_LETTER_TOPIC,
                    producer_id="agentbus",
                    schema_version=event.schema_version,
                    payload=dead_letter_payload,
                    causation_id=event.event_id,
                    skip_intercept=True,
                    skip_rbac=True,
                    _before_insert=transition,
                    _before_commit=revoke_authorization,
                    _after_transaction=release_fence,
                )
            except _NoLongerExpired:
                continue
            except (sqlite3.DatabaseError, RetryExhaustedError, DurableJournalRequiredError, _identity_error()) as exc:
                if not _defer_notice_errors:
                    raise
                # The rolled-back source remains the durable retry intent.
                # Do not claim completion or prevent unrelated polling reads.
                logging.getLogger(__name__).warning(
                    "SLA notice remains pending for event %s (%s)",
                    event.event_id, type(exc).__name__,
                )
                continue
            timed_out.append(event.event_id)
        return timed_out

    def sla_expiry_status(self) -> dict[str, object]:
        """Return current fail-closed expiry status and its condition codes."""
        from agentbus.sla_authority import evaluate, _test_authorization_active

        decision = evaluate(self._conn, test_authorized=_test_authorization_active())
        self._last_sla_expiry_decision = decision
        return decision.to_dict()

    def _clear_sla(self, event_id: int) -> None:
        cur = self._conn.execute(
            """
            UPDATE events SET sla_cleared = 1
            WHERE event_id = ? AND sla_cleared = 0 AND sla_deadline IS NOT NULL
              AND status = ?
            """,
            (event_id, STATUS_PUBLISHED),
        )
        if cur.rowcount:
            self._counter("sla_active", -1)
        self._conn.execute(
            """
            UPDATE events SET sla_cleared = 1
            WHERE event_id = ? AND sla_cleared = 0 AND sla_deadline IS NOT NULL
            """,
            (event_id,),
        )

    def _sla_deadline_from_now(self, minutes: int) -> str:
        return (datetime.now(timezone.utc) + timedelta(minutes=minutes)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    def _find_recent_content_duplicate(
        self,
        topic: str,
        producer_id: str,
        payload: dict,
        *,
        window_seconds: int = CONTENT_DEDUP_SECONDS,
    ) -> sqlite3.Row | None:
        if window_seconds < 1:
            return None
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=window_seconds)
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload_json = json.dumps(payload)
        return self._conn.execute(
            """
            SELECT * FROM events
            WHERE topic = ? AND producer_id = ? AND payload = ?
              AND timestamp >= ? AND status != ?
            ORDER BY event_id DESC LIMIT 1
            """,
            (topic, producer_id, payload_json, cutoff, STATUS_REJECTED),
        ).fetchone()

    def publish(
        self,
        *,
        topic: str,
        producer_id: str,
        schema_version: str,
        payload: dict,
        causation_id: int | None = None,
        idempotency_key: str | None = None,
        status: str | None = None,
        pending_until: str | None = None,
        skip_intercept: bool = False,
        auth_token: str | None = None,
        skip_rbac: bool = False,
        sla_timeout_minutes: int | None = None,
        trace_id: str | None = None,
        parent_span_id: str | None = None,
        identity_envelope: dict | None = None,
        action: dict | None = None,
        auto_sign: bool = True,
        signing_key_path: Path | None = None,
        _before_insert: Callable[[], None] | None = None,
        _before_commit: Callable[[], None] | None = None,
        _after_transaction: Callable[[], None] | None = None,
    ) -> tuple[Event, bool]:
        """Return (event, duplicate)."""
        self._require_durable_capture()
        stored_payload, artifacts = extract_artifacts(payload)
        if action is not None:
            action = validate_typed_action(action)
            if "action" in stored_payload and stored_payload["action"] != action:
                raise _identity_error()("payload_action_mismatch")

        if sla_timeout_minutes is not None:
            if sla_timeout_minutes < 1:
                raise ValueError("invalid_sla_timeout_minutes: must be >= 1")

        trace_id = normalize_trace_id(trace_id)
        parent_span_id = normalize_parent_span_id(parent_span_id)
        span_id = generate_span_id()

        verification_status = "legacy_unverified"
        verification_reason: str | None = None
        identity_state = None
        if identity_configured(self.workspace):
            # Keep expired child credentials from making every trust-state
            # verification grow with historical delegation traffic.
            prune_expired_delegations(self.workspace)
            identity_state = load_trust_state(self.workspace, update_high_water=True)
            if identity_envelope is None and auto_sign:
                try:
                    identity_envelope = sign_event_envelope(
                        self.workspace,
                        topic=topic,
                        producer_id=producer_id,
                        schema_version=schema_version,
                        payload=stored_payload,
                        artifacts=artifacts,
                        causation_id=causation_id,
                        idempotency_key=idempotency_key,
                        trace_id=trace_id,
                        action=action,
                        private_key_path=signing_key_path,
                    )
                except _identity_error() as exc:
                    verification_reason = str(exc)
            if identity_envelope is not None:
                if action is not None and (
                    not isinstance(identity_envelope.get("signed"), dict)
                    or identity_envelope["signed"].get("action") != action
                ):
                    raise _identity_error()("identity_action_mismatch")
                verification = verify_envelope(
                    self.workspace,
                    identity_envelope,
                    stored_payload=stored_payload,
                    artifacts=artifacts,
                    expected_topic=topic,
                    expected_producer=producer_id,
                    expected_schema_version=schema_version,
                    expected_causation_id=causation_id,
                    expected_idempotency_key=idempotency_key,
                    expected_trace_id=trace_id,
                )
                if verification.verified:
                    verification_status = "verified"
                    verification_reason = None
                else:
                    verification_reason = verification.reason
            if verification_status == "verified" and identity_envelope is not None:
                signed = identity_envelope["signed"]
                replay = self._conn.execute(
                    "SELECT 1 FROM identity_nonces WHERE key_id = ? AND nonce = ?",
                    (str(signed["key_id"]), str(signed["nonce"])),
                ).fetchone()
                if replay is not None:
                    raise _identity_error()("identity_nonce_replay")
            if (
                identity_state.mode in {"protected", "strict"}
                and topic_restricted(topic, identity_state)
                and verification_status != "verified"
            ):
                raise _identity_error()(
                    "403 Forbidden: identity_verification_required: "
                    f"{verification_reason or 'unsigned'}"
                )

        # Authentication precedes authorization and every deduplication lookup.
        # This prevents an unverified caller from probing whether another peer
        # already published a particular idempotency key or payload.
        if not skip_rbac:
            check_publish_rbac(
                self.workspace,
                producer_id=producer_id,
                topic=topic,
                payload=stored_payload,
                auth_token=auth_token,
                identity_verified=verification_status == "verified",
            )

        if self._mcpsafe is not None:
            self._mcpsafe.require_payload(stored_payload)

        existing: sqlite3.Row | None = None
        if idempotency_key:
            existing = self._conn.execute(
                """
                SELECT * FROM events
                WHERE producer_id = ?
                  AND (scoped_idempotency_key = ? OR
                       (scoped_idempotency_key IS NULL AND idempotency_key = ?))
                ORDER BY event_id DESC LIMIT 1
                """,
                (producer_id, idempotency_key, idempotency_key),
            ).fetchone()
        elif verification_status != "verified" and _before_insert is None:
            # Advisory content deduplication predates AgentID and cannot consume
            # or authorize a signed nonce.  Sending an identical signed envelope
            # is a replay, not a successful duplicate; let the transactional
            # identity_nonces constraint decide it below.  A caller that wants
            # signed deduplication must bind an explicit idempotency key into the
            # envelope.
            existing = self._find_recent_content_duplicate(
                topic, producer_id, stored_payload
            )
        if existing is not None:
            # A concurrent publisher may have committed the same signed
            # envelope after the replay check above but before this content
            # deduplication lookup. Re-check the nonce here so content dedup
            # cannot turn a signed replay into an apparent successful publish.
            if verification_status == "verified" and identity_envelope is not None:
                signed = identity_envelope["signed"]
                replay = self._conn.execute(
                    "SELECT 1 FROM identity_nonces WHERE key_id = ? AND nonce = ?",
                    (str(signed["key_id"]), str(signed["nonce"])),
                ).fetchone()
                if replay is not None:
                    raise _identity_error()("identity_nonce_replay")
            duplicate = self._authoritative_event_from_row(
                existing, enforce_replay_window=not (bool(idempotency_key) and self._is_companion_ack_row(existing))
            )
            if duplicate is None:
                raise _identity_error()("403 Forbidden: unverified_duplicate_record")
            return duplicate, True

        event_status = status or STATUS_PUBLISHED
        event_pending_until = pending_until

        if not skip_intercept and event_status == STATUS_PUBLISHED:
            rule = match_rule(self.workspace, topic, stored_payload)
            if rule:
                event_status = STATUS_PENDING
                ttl = timedelta(minutes=rule.ttl_minutes or DEFAULT_TTL_MINUTES)
                event_pending_until = (datetime.now(timezone.utc) + ttl).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                )

        if event_status == STATUS_PENDING and event_pending_until is None:
            ttl = timedelta(minutes=DEFAULT_TTL_MINUTES)
            event_pending_until = (datetime.now(timezone.utc) + ttl).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )

        sla_deadline = None
        if sla_timeout_minutes is not None and event_status == STATUS_PUBLISHED:
            sla_deadline = self._sla_deadline_from_now(sla_timeout_minutes)

        # Insert+commit under retry with exp backoff + jitter so lock storms
        # (companion-ACK / concurrent writers) do not fail the first busy_timeout.
        # Only the write is retried — never re-INSERT after a successful commit
        # (would duplicate when idempotency_key is absent).
        concurrent_duplicate_event_id: int | None = None

        class _ConcurrentDuplicate(Exception):
            """Internal: a concurrent publisher committed this idempotency key first."""

        def _insert_commit() -> int:
            acquired = False
            try:
                # Serialize writers before selecting the current hash head.
                self._conn.execute("BEGIN IMMEDIATE")
                acquired = True
                # Capture may have been installed since this connection opened
                # or even since the precheck. Installation needs the same lock.
                self._require_durable_capture()
                if _before_insert is not None:
                    # Internal workflow transitions and their notices share
                    # this writer reservation, commit and rollback.
                    _before_insert()
                if causation_id is not None:
                    self._clear_sla(causation_id)
                ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                checkpoint_id = int(self._meta("checkpoint_event_id") or 0)
                checkpoint_hash = self._meta("checkpoint_hash") or GENESIS_HASH
                head = self._conn.execute(
                    "SELECT event_id, hash FROM events "
                    "WHERE event_id > ? ORDER BY event_id DESC LIMIT 1",
                    (checkpoint_id,),
                ).fetchone()
                prev_hash = (
                    str(head["hash"])
                    if head is not None and head["hash"] is not None
                    else checkpoint_hash
                )
                identity_key_id = None
                identity_nonce = None
                identity_timestamp = None
                if verification_status == "verified" and identity_envelope is not None:
                    signed = identity_envelope["signed"]
                    identity_key_id = str(signed["key_id"])
                    identity_nonce = str(signed["nonce"])
                    identity_timestamp = str(signed["timestamp"])
                    high = self._conn.execute(
                        "SELECT max_timestamp FROM identity_key_high_water "
                        "WHERE key_id = ?",
                        (identity_key_id,),
                    ).fetchone()
                    if high is not None and identity_timestamp < high["max_timestamp"]:
                        raise _identity_error()("event_timestamp_rollback")
                    try:
                        self._conn.execute(
                            "INSERT INTO identity_nonces(key_id, nonce, timestamp) "
                            "VALUES (?, ?, ?)",
                            (identity_key_id, identity_nonce, identity_timestamp),
                        )
                    except sqlite3.IntegrityError as exc:
                        raise _identity_error()("identity_nonce_replay") from exc
                cur = self._conn.execute(
                    """
                    INSERT INTO events
                        (topic, producer_id, timestamp, schema_version, payload,
                         causation_id, idempotency_key, scoped_idempotency_key,
                         status, pending_until,
                         sla_timeout_minutes, sla_deadline, sla_cleared,
                         trace_id, span_id, parent_span_id, identity_envelope,
                         verification_status, verification_reason, prev_hash, hash)
                    VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, NULL)
                    """,
                    (
                        topic,
                        producer_id,
                        ts,
                        schema_version,
                        json.dumps(stored_payload),
                        causation_id,
                        idempotency_key,
                        event_status,
                        event_pending_until,
                        sla_timeout_minutes,
                        sla_deadline,
                        trace_id,
                        span_id,
                        parent_span_id,
                        json.dumps(identity_envelope) if identity_envelope else None,
                        verification_status,
                        verification_reason,
                        prev_hash,
                    ),
                )
                event_id = int(cur.lastrowid)
                inserted = self._conn.execute(
                    "SELECT * FROM events WHERE event_id = ?", (event_id,)
                ).fetchone()
                assert inserted is not None
                digest = event_digest(prev_hash, self._chain_body_from_row(inserted))
                self._conn.execute(
                    "UPDATE events SET hash = ? WHERE event_id = ?",
                    (digest, event_id),
                )
                if identity_key_id is not None:
                    self._conn.execute(
                        "UPDATE identity_nonces SET event_id = ? "
                        "WHERE key_id = ? AND nonce = ?",
                        (event_id, identity_key_id, identity_nonce),
                    )
                    self._conn.execute(
                        "INSERT INTO identity_key_high_water(key_id, max_timestamp) "
                        "VALUES (?, ?) ON CONFLICT(key_id) DO UPDATE SET "
                        "max_timestamp=MAX(max_timestamp, excluded.max_timestamp)",
                        (identity_key_id, identity_timestamp),
                    )
                self._counter("total_events", 1)
                self._set_counter("latest_event_id", event_id)
                self._counter(f"topic.{topic}", 1)
                if event_status == STATUS_PENDING:
                    self._counter("pending_approval", 1)
                if (
                    event_status == STATUS_PUBLISHED
                    and sla_deadline is not None
                ):
                    self._counter("sla_active", 1)
                self._save_artifacts(event_id, artifacts)
                if _before_commit is not None:
                    _before_commit()
                self._conn.commit()
                return event_id
            except sqlite3.IntegrityError as exc:
                # A concurrent publisher may have committed the same
                # (producer_id, scoped_idempotency_key) after this
                # transaction's dedup precheck.  That is a benign duplicate,
                # not an insertion failure: roll back, resolve the winning
                # event, and report it as a duplicate.  Any IntegrityError
                # that is not explained by a concurrent winner is re-raised.
                try:
                    with self._source_lifetime.mutex:
                        self._conn.rollback()
                except sqlite3.Error:
                    pass
                winner: sqlite3.Row | None = None
                if idempotency_key:
                    winner = self._conn.execute(
                        """
                        SELECT event_id FROM events
                        WHERE producer_id = ?
                          AND (scoped_idempotency_key = ? OR
                               (scoped_idempotency_key IS NULL AND idempotency_key = ?))
                        ORDER BY event_id DESC LIMIT 1
                        """,
                        (producer_id, idempotency_key, idempotency_key),
                    ).fetchone()
                if winner is not None:
                    raise _ConcurrentDuplicate(int(winner["event_id"])) from exc
                raise
            except Exception:
                try:
                    with self._source_lifetime.mutex:
                        self._conn.rollback()
                except sqlite3.Error:
                    pass
                raise
            except BaseException:
                # An interrupt after _before_insert must not leave its workflow
                # mutation pending for a later unrelated commit to persist.
                if acquired:
                    try:
                        self._conn.rollback()
                    except sqlite3.Error:
                        pass
                raise
            finally:
                if _after_transaction is not None:
                    _after_transaction()

        def _locked_insert_commit() -> int:
            with self._source_lifetime.mutex:
                return _insert_commit()

        try:
            event_id = call_with_retry(
                _locked_insert_commit,
                policy=default_publish_policy(),
                is_retryable=is_transient_sqlite_error,
            )
        except _ConcurrentDuplicate as exc:
            concurrent_duplicate_event_id = exc.args[0]
        except RetryExhaustedError as exc:
            # Re-raise the underlying SQLite error for API compatibility; callers
            # that want DLQ escalation should use agentbus.resilience helpers.
            if exc.last_error is not None:
                raise exc.last_error from exc
            raise

        if concurrent_duplicate_event_id is not None:
            row = self._conn.execute(
                "SELECT * FROM events WHERE event_id = ?",
                (concurrent_duplicate_event_id,),
            ).fetchone()
            event = self._authoritative_event_from_row(
                row, enforce_replay_window=not (bool(idempotency_key) and self._is_companion_ack_row(row))
            )
            if event is None:  # fail closed if storage changed after insertion
                raise _identity_error()(
                    "403 Forbidden: inserted_event_failed_verification"
                )
            return event, True

        # Prune is best-effort; lock on prune must not fail a successful insert.
        try:
            self.prune_expired()
        except (sqlite3.OperationalError, sqlite3.IntegrityError, DurableJournalRequiredError, ValueError) as exc:
            logging.getLogger(__name__).warning("Post-commit retention deferred: %s", exc)
        row = self._conn.execute(
            "SELECT * FROM events WHERE event_id = ?", (event_id,)
        ).fetchone()
        event = self._authoritative_event_from_row(row)
        if event is None:  # fail closed if storage changed after insertion
            raise _identity_error()(
                "403 Forbidden: inserted_event_failed_verification"
            )
        return event, False

    def _save_artifacts(self, event_id: int, artifacts: list[dict]) -> None:
        import hashlib

        for art in artifacts:
            raw = art["content"].encode("utf-8")
            self._conn.execute(
                """
                INSERT INTO artifacts
                    (event_id, type, name, content_blob, sha256, size_bytes)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    art["type"],
                    art["name"],
                    art["content"],
                    hashlib.sha256(raw).hexdigest(),
                    len(raw),
                ),
            )

    def _variable_batch_size(self, reserved: int) -> int:
        """Return how many ID parameters fit beside ``reserved`` other bindings."""
        size = self._conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - reserved
        if size < 1:
            raise sqlite3.OperationalError(
                f"query requires at least {reserved + 1} SQL variables"
            )
        return size

    def _fetch_artifacts(self, event_ids: list[int]) -> dict[int, list[dict]]:
        if not event_ids:
            return {}
        batch_size = self._variable_batch_size(0)
        rows: list[sqlite3.Row] = []
        # Each event's artifacts fall in one batch, so per-event id order holds.
        for start in range(0, len(event_ids), batch_size):
            batch = event_ids[start:start + batch_size]
            placeholders = ",".join("?" for _ in batch)
            rows.extend(self._conn.execute(
                f"""
                SELECT event_id, type, name, content_blob
                FROM artifacts
                WHERE event_id IN ({placeholders})
                ORDER BY id ASC
                """,
                batch,
            ).fetchall())
        result: dict[int, list[dict]] = {}
        for row in rows:
            result.setdefault(row["event_id"], []).append(
                {
                    "type": row["type"],
                    "name": row["name"],
                    "content": row["content_blob"],
                }
            )
        return result

    def _hydrate_event(self, event: Event) -> Event:
        arts = self._fetch_artifacts([event.event_id]).get(event.event_id)
        if arts:
            event.payload = {**event.payload, "artifacts": arts}
        return event

    def _hydrate_event_dicts(self, events: list[dict]) -> list[dict]:
        by_event = self._fetch_artifacts([e["event_id"] for e in events])
        hydrated: list[dict] = []
        for ev in events:
            data = dict(ev)
            arts = by_event.get(ev["event_id"])
            if arts:
                data["payload"] = {**data["payload"], "artifacts": arts}
            hydrated.append(data)
        return hydrated

    @staticmethod
    def _is_companion_ack_row(row: sqlite3.Row | None) -> bool:
        if row is None or row["topic"] != "okf/handoff" or not (
            row["idempotency_key"] or row["scoped_idempotency_key"]
        ):
            return False
        try:
            payload = json.loads(row["payload"])
        except (TypeError, ValueError):
            return False
        action = payload.get("action") if isinstance(payload, dict) else None
        if not isinstance(action, dict) or action.get("type") != "runner_ack" or action.get("status") != "ops_only":
            return False
        source_id = action.get("source_event_id")
        if (not isinstance(source_id, str) or not source_id.isascii() or not source_id.isdecimal()
                or not source_id or len(source_id) > 19 or source_id[0] == "0"
                or type(row["causation_id"]) is not int or str(row["causation_id"]) != source_id
                or payload.get("from") != row["producer_id"]):
            return False
        key = row["scoped_idempotency_key"] or row["idempotency_key"]
        if not isinstance(key, str):
            return False
        for prefix in ("runner-ack:", "suspend-ack:"):
            if key.startswith(prefix):
                runner, separator, suffix = key[len(prefix):].rpartition(":")
                return bool(runner and separator and suffix == source_id and ":" not in runner)
        return False

    def _authoritative_events_from_rows(
        self, rows: list[sqlite3.Row], *, verdicts: dict[int, VerificationResult] | None = None,
        enforce_replay_window: bool = True,
    ) -> list[Event]:
        """Recompute identity/artifact integrity before exposing stored events."""
        if not rows:
            return []
        events = [self._row_to_event(row) for row in rows]
        artifacts = self._fetch_artifacts([event.event_id for event in events])
        state = (
            load_trust_state(self.workspace, update_high_water=False)
            if identity_configured(self.workspace)
            else None
        )
        authoritative: list[Event] = []
        for event in events:
            event_artifacts = artifacts.get(event.event_id, [])
            if state is not None and event.identity_envelope is not None:
                result = verify_envelope(
                    self.workspace,
                    event.identity_envelope,
                    stored_payload=event.payload,
                    artifacts=event_artifacts,
                    expected_topic=event.topic,
                    expected_producer=event.producer_id,
                    expected_schema_version=event.schema_version,
                    expected_causation_id=event.causation_id,
                    expected_idempotency_key=event.idempotency_key,
                    expected_trace_id=event.trace_id,
                    enforce_replay_window=enforce_replay_window,
                )
                if verdicts is not None:
                    verdicts[event.event_id] = result
                event.verification_status = (
                    "verified" if result.verified else "unverified"
                )
                event.verification_reason = result.reason
            elif state is not None:
                event.verification_status = "legacy_unverified"
                event.verification_reason = "legacy_unverified"
            if (
                state is not None
                and state.mode in {"protected", "strict"}
                and topic_restricted(event.topic, state)
                and event.verification_status != "verified"
            ):
                continue
            if event_artifacts:
                event.payload = {**event.payload, "artifacts": event_artifacts}
            authoritative.append(event)
        return authoritative

    def _authoritative_event_from_row(
        self, row: sqlite3.Row, *, enforce_replay_window: bool = True
    ) -> Event | None:
        events = self._authoritative_events_from_rows([row], enforce_replay_window=enforce_replay_window)
        return events[0] if events else None

    def poll(self, topic: str, since_id: int = 0, limit: int = 50, *, _inbox_eligible=None, _inbox_fence=None) -> dict:
        self.expire_pending()
        deferred_expiry_ids: set[int] = set()
        self.expire_sla_breaches(_defer_notice_errors=True, _inbox_eligible=_inbox_eligible,
                                 _inbox_fence=_inbox_fence, _deferred_out=deferred_expiry_ids)
        ids = [row[0] for row in self._conn.execute(
            "SELECT event_id FROM events WHERE topic = ? AND event_id > ? AND status = ? "
            "ORDER BY event_id ASC LIMIT ?", (topic, since_id, STATUS_PUBLISHED, limit + 1),
        )]
        has_more = len(ids) > limit
        page_ids = ids[:limit]
        rows = []
        if page_ids:
            # Deadline, topic and status share each statement with the IDs.
            batch_size = self._variable_batch_size(3)
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for start in range(0, len(page_ids), batch_size):
                batch = page_ids[start:start + batch_size]
                placeholders = ",".join("?" for _ in batch)
                rows.extend(self._conn.execute(
                    f"SELECT *, (sla_cleared=0 AND sla_deadline IS NOT NULL AND sla_deadline < ?) "
                    f"AS sla_expired FROM events WHERE topic = ? AND status = ? "
                    f"AND event_id IN ({placeholders}) ORDER BY event_id ASC",
                    (now, topic, STATUS_PUBLISHED, *batch),
                ).fetchall())
        authoritative = self._authoritative_events_from_rows(rows)
        visible_ids = {event.event_id for event in authoritative}
        # Held deadlines remain visible for monitoring, but cannot pin the
        # topic cursor: unrelated events must continue to flow.
        held_sla_event_ids = [row["event_id"] for row in rows
                              if row["sla_expired"] and row["event_id"] in visible_ids]
        page_ids = {row["event_id"] for row in rows}
        events = [event.to_dict() for event in authoritative
                  if event.event_id in page_ids and event.event_id not in deferred_expiry_ids]
        # Advance past filtered tampered rows; otherwise protected consumers can
        # be pinned forever on the same invalid database record.
        latest_id = rows[-1]["event_id"] if rows else since_id
        return {"events": events, "latest_id": latest_id, "has_more": has_more,
                "visibility_barrier": None, "held_sla_event_ids": held_sla_event_ids,
                "sla_expiry": self.sla_expiry_status()}

    def poll_all(self, since_id: int = 0, limit: int = 50) -> dict:
        """Read published events across topics in global event-id order.

        This is the cursor contract used by read-only exporters.  As with
        :meth:`poll`, the returned cursor advances past records hidden by
        protected-mode verification so a consumer cannot become pinned on a
        tampered row.
        """
        if since_id < 0:
            raise ValueError("since_id must be >= 0")
        if limit < 1 or limit > 1000:
            raise ValueError("limit must be between 1 and 1000")
        rows = self._conn.execute(
            """
            SELECT * FROM events
            WHERE event_id > ? AND status = ?
            ORDER BY event_id ASC
            LIMIT ?
            """,
            (since_id, STATUS_PUBLISHED, limit + 1),
        ).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        events = [
            event.to_dict() for event in self._authoritative_events_from_rows(rows)
        ]
        latest_id = rows[-1]["event_id"] if rows else since_id
        return {"events": events, "latest_id": latest_id, "has_more": has_more}

    def review_pending(self, topic: str | None = None, limit: int = 50) -> list[dict]:
        self.expire_pending()
        self.expire_sla_breaches(_defer_notice_errors=True)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if topic:
            rows = self._conn.execute(
                """
                SELECT * FROM events
                WHERE status = ? AND topic = ?
                  AND (pending_until IS NULL OR pending_until >= ?)
                ORDER BY event_id ASC
                LIMIT ?
                """,
                (STATUS_PENDING, topic, now, limit),
            ).fetchall()
        else:
            rows = self._conn.execute(
                """
                SELECT * FROM events
                WHERE status = ?
                  AND (pending_until IS NULL OR pending_until >= ?)
                ORDER BY event_id ASC
                LIMIT ?
                """,
                (STATUS_PENDING, now, limit),
            ).fetchall()
        return [event.to_dict() for event in self._authoritative_events_from_rows(rows)]

    def fetch_trace_events(self, trace_id: str) -> list[dict]:
        rows = self._conn.execute(
            """
            SELECT * FROM events
            WHERE trace_id = ?
            ORDER BY event_id ASC
            """,
            (trace_id,),
        ).fetchall()
        return [event.to_dict() for event in self._authoritative_events_from_rows(rows)]

    def get_event(self, event_id: int) -> Event | None:
        with self._source_lifetime.mutex:
            row = self._conn.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if not row:
                return None
            return self._authoritative_event_from_row(row)

    def verify_event(self, event_id: int) -> VerificationResult:
        with self._source_lifetime.mutex:
            started = not self._conn.in_transaction
            if started:
                self._conn.execute("BEGIN DEFERRED")
            try:
                row = self._conn.execute(
                    "SELECT * FROM events WHERE event_id = ?", (event_id,)
                ).fetchone()
                if row is None:
                    return VerificationResult(False, None, None, None, "event_not_found")
                event = self._row_to_event(row)
                return self._verify_loaded_event(event)
            finally:
                if started and self._conn.in_transaction:
                    self._conn.rollback()

    def _verify_loaded_event(self, event: Event, *, enforce_replay_window: bool = True) -> VerificationResult:
        # Verification is itself a diagnostic read and must report invalid
        # records rather than filtering them through protected-mode policy.
        if not event.identity_envelope:
            return VerificationResult(False, None, None, None, "legacy_unverified")
        artifacts = self._fetch_artifacts([event.event_id]).get(event.event_id, [])
        return verify_envelope(
            self.workspace,
            event.identity_envelope,
            stored_payload=event.payload,
            artifacts=artifacts,
            expected_topic=event.topic,
            expected_producer=event.producer_id,
            expected_schema_version=event.schema_version,
            expected_causation_id=event.causation_id,
            expected_idempotency_key=event.idempotency_key,
            expected_trace_id=event.trace_id,
            enforce_replay_window=enforce_replay_window,
        )

    def get_verified_event(
        self, event_id: int, *, enforce_replay_window: bool = True
    ) -> tuple[Event | None, VerificationResult]:
        with self._source_lifetime.mutex:
            started = not self._conn.in_transaction
            if started:
                self._conn.execute("BEGIN DEFERRED")
            try:
                row = self._conn.execute(
                    "SELECT * FROM events WHERE event_id = ?", (event_id,)
                ).fetchone()
                if row is None:
                    return None, VerificationResult(False, None, None, None, "event_not_found")
                verdicts: dict[int, VerificationResult] = {}
                events = self._authoritative_events_from_rows(
                    [row], verdicts=verdicts, enforce_replay_window=enforce_replay_window
                )
                event = events[0] if events else None
                result = verdicts.get(event_id)
                if result is None:
                    raw_event = self._row_to_event(row)
                    result = (self._verify_loaded_event(raw_event) if enforce_replay_window else
                              self._verify_loaded_event(raw_event, enforce_replay_window=False))
                if event is None:
                    # A withheld event is never reported verified.
                    if result.verified:
                        result = VerificationResult(
                            False, result.producer_id, result.key_id,
                            result.policy_version, "withheld_by_trust_policy",
                        )
                    return None, result
                if event_id not in verdicts and event.verification_status != "legacy_unverified":
                    event.verification_status = "verified" if result.verified else "unverified"
                    event.verification_reason = result.reason
                return event, result
            finally:
                if started and self._conn.in_transaction:
                    self._conn.rollback()

    def verify_inbox_receipt(self, event_id: int, recipient: str, envelope_json: str) -> bool:
        """Check a retained delivery against the source database after pruning."""
        import hashlib

        if not self._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'").fetchone():
            return False
        row = self._conn.execute(
            "SELECT envelope_digest FROM inbox_outbox o WHERE event_id=? AND recipient=? AND state='DELIVERED' "
            "AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id=o.event_id)",
            (event_id, recipient),
        ).fetchone()
        return bool(row and row[0] == hashlib.sha256(envelope_json.encode('utf-8')).hexdigest())

    def _has_durable_backlog(self) -> bool:
        tables = {row[0] for row in self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
            "('inbox_capture_meta','hitl_expiry_notices')"
        )}
        return "inbox_capture_meta" in tables or (
            "hitl_expiry_notices" in tables and bool(self._conn.execute(
                "SELECT 1 FROM hitl_expiry_notices LIMIT 1"
            ).fetchone())
        )

    def _require_durable_capture(self) -> None:
        from agentbus.sqlite_safety import require_safe_sqlite

        mode = self._conn.execute("PRAGMA journal_mode").fetchone()[0]
        require_safe_sqlite(allow_unsafe_sqlite=self._allow_unsafe_sqlite, journal_mode=mode)
        if mode.lower() == "off":
            raise DurableJournalRequiredError(
                "OFF cannot provide rollback or durable SQLite journaling; reopen EventStore"
            )
        if mode.lower() in {"memory", "off"} and self._has_durable_backlog():
            raise DurableJournalRequiredError(
                "captured publish requires durable SQLite journaling; reopen EventStore"
            )

    def approve_event(
        self,
        event_id: int,
        reviewer_id: str,
        *,
        auth_token: str | None = None,
    ) -> dict:
        self._require_durable_capture()
        check_approve_rbac(
            self.workspace,
            reviewer_id=reviewer_id,
            auth_token=auth_token,
        )
        self.expire_pending()
        with self._source_lifetime.mutex:
            row = self._conn.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if not row:
                raise ValueError(f"event_not_found: {event_id}")
            event = self._authoritative_event_from_row(row)
        if event is None:
            raise _identity_error()("403 Forbidden: unverified_event")
        if (event.status != STATUS_PENDING or (
            event.pending_until is not None
            and event.pending_until < datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        )):
            raise ValueError(f"event_not_pending: {event_id} status={event.status}")

        with self._source_lifetime.mutex:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._require_durable_capture()
                now = datetime.now(timezone.utc)
                sla_deadline = None
                if event.sla_timeout_minutes and not event.sla_deadline:
                    sla_deadline = (now + timedelta(minutes=event.sla_timeout_minutes)).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    )
                cur = self._conn.execute(
                    """
                    UPDATE events
                    SET status = ?, pending_until = NULL, rejection_reason = NULL,
                        sla_deadline = COALESCE(?, sla_deadline)
                    WHERE event_id = ? AND status = ?
                      AND (pending_until IS NULL OR pending_until >= ?)
                    """,
                    (
                        STATUS_PUBLISHED,
                        sla_deadline,
                        event_id,
                        STATUS_PENDING,
                        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    ),
                )
                if cur.rowcount != 1:
                    raise ValueError(f"event_not_pending: {event_id}")
                self._counter("pending_approval", -1)
                if sla_deadline is not None:
                    self._counter("sla_active", 1)
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        updated = self.get_event(event_id)
        assert updated is not None
        return {
            "event_id": event_id,
            "status": STATUS_PUBLISHED,
            "reviewer_id": reviewer_id,
            "event": updated.to_dict(),
        }

    def reject_event(
        self,
        event_id: int,
        reviewer_id: str,
        reason: str = "rejected by human reviewer",
        *,
        auth_token: str | None = None,
    ) -> dict:
        check_approve_rbac(
            self.workspace,
            reviewer_id=reviewer_id,
            auth_token=auth_token,
        )
        with self._source_lifetime.mutex:
            row = self._conn.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if not row:
                raise ValueError(f"event_not_found: {event_id}")
            event = self._authoritative_event_from_row(row)
        if event is None:
            raise _identity_error()("403 Forbidden: unverified_event")
        if event.status not in (STATUS_PENDING,):
            raise ValueError(f"event_not_pending: {event_id} status={event.status}")

        def transition() -> None:
            cur = self._conn.execute(
                "UPDATE events SET status = ?, pending_until = NULL, rejection_reason = ? "
                "WHERE event_id = ? AND status = ?",
                (STATUS_REJECTED, reason, event_id, STATUS_PENDING),
            )
            if cur.rowcount != 1:
                raise ValueError(f"event_not_pending: {event_id}")
            self._counter("pending_approval", -1)

        notice_payload = self._rejection_notice_payload(event, reason)
        notice, _ = self.publish(
            topic="okf/handoff",
            producer_id=reviewer_id,
            schema_version=event.schema_version,
            payload=notice_payload,
            causation_id=event_id,
            skip_intercept=True,
            skip_rbac=True,
            _before_insert=transition,
        )
        return {
            "event_id": event_id,
            "status": STATUS_REJECTED,
            "reviewer_id": reviewer_id,
            "reason": reason,
            "rejection_notice_event_id": notice.event_id,
        }

    def fetch_unprojected_handoffs(self, limit: int = 100) -> list[Event]:
        rows = self._conn.execute(
            """
            SELECT * FROM events
            WHERE topic = 'okf/handoff' AND status = ? AND projected_to_log = 0
            ORDER BY event_id ASC
            LIMIT ?
            """,
            (STATUS_PUBLISHED, limit),
        ).fetchall()
        return self._authoritative_events_from_rows(rows)

    def mark_projected(self, event_ids: list[int]) -> None:
        if not event_ids:
            return
        placeholders = ",".join("?" for _ in event_ids)
        with self._source_lifetime.mutex:
            self._conn.execute(
                f"UPDATE events SET projected_to_log = 1 WHERE event_id IN ({placeholders})",
                event_ids,
            )
            self._conn.commit()

    def list_active_slas(self) -> dict:
        self.expire_sla_breaches()
        rows = self._conn.execute(
            """
            SELECT *
            FROM events
            WHERE status = ? AND sla_cleared = 0 AND sla_deadline IS NOT NULL
            ORDER BY sla_deadline
            """,
            (STATUS_PUBLISHED,),
        ).fetchall()
        events = self._authoritative_events_from_rows(rows)
        active = [
            {
                "event_id": event.event_id,
                "topic": event.topic,
                "producer_id": event.producer_id,
                "sla_timeout_minutes": event.sla_timeout_minutes,
                "sla_deadline": event.sla_deadline,
            }
            for event in events
        ]
        return {
            "active": active,
            "sla_active_count": len(active),
            "sla_expiry": self.sla_expiry_status(),
        }

    def latest_event_id(self) -> int:
        row = self._conn.execute(
            "SELECT value FROM counters WHERE name = 'latest_event_id'"
        ).fetchone()
        return int(row["value"] if row is not None else 0)

    def verify_chain(self, *, since_checkpoint: bool = False) -> dict:
        """Verify the retained forward SHA-256 chain and legacy checkpoint.

        AgentBus v0.26 and earlier rows remain untouched. The immutable envelope
        of the last such row is the cutover anchor while it is retained; rows
        after it must be fully chained. Numeric ID gaps are diagnostic only:
        SQLite reservations and restore high-water marks can legitimately skip IDs.
        """
        with self._source_lifetime.mutex:
            self._conn.execute("SAVEPOINT verify_chain_snapshot")
            try:
                return self._verify_chain_snapshot(since_checkpoint=since_checkpoint)
            finally:
                self._conn.execute("RELEASE SAVEPOINT verify_chain_snapshot")

    def _verify_chain_snapshot(self, *, since_checkpoint: bool) -> dict:
        checkpoint_id = int(self._meta("checkpoint_event_id") or 0)
        checkpoint_hash = self._meta("checkpoint_hash") or GENESIS_HASH
        legacy_checkpoint = self._meta("checkpoint_legacy") == "1"
        divergence: dict | None = None

        # SLA sources may be retained below the checkpoint. Their immutable
        # hashes and the hashes of rows pruned after them preserve verification
        # coverage through the checkpoint.
        pins = [int(row[0]) for row in self._conn.execute(
            "SELECT event_id FROM sla_retention_pins WHERE event_id<=? ORDER BY event_id",
            (checkpoint_id,),
        )] if self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sla_retention_pins'"
        ).fetchone() else []
        if pins:
            pinned_rows = []
            batch_size = self._variable_batch_size(0)
            malformed_pin = None
            for offset in range(0, len(pins), batch_size):
                batch = pins[offset:offset + batch_size]
                try:
                    pinned_rows.extend(self._conn.execute(
                        "SELECT * FROM events WHERE event_id IN (" + ",".join("?" for _ in batch)
                        + ") ORDER BY event_id", batch,
                    ).fetchall())
                except sqlite3.OperationalError as exc:
                    if "Could not decode to UTF-8" not in str(exc):
                        raise
                    for event_id in batch:
                        try:
                            row = self._conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
                            if row is not None:
                                pinned_rows.append(row)
                        except sqlite3.OperationalError as row_exc:
                            if "Could not decode to UTF-8" not in str(row_exc):
                                raise
                            malformed_pin = malformed_pin or {"event_id": event_id, "reason": "malformed_text", "detail": "invalid UTF-8 text"}
            divergence = divergence or malformed_pin
            if len(pinned_rows) != len(pins):
                found = {int(row["event_id"]) for row in pinned_rows}
                missing = next((event_id for event_id in pins if event_id not in found), None)
                if missing is not None and not (malformed_pin and malformed_pin["event_id"] == missing):
                    divergence = divergence or {"event_id": missing, "reason": "retained_sla_source_missing"}
            else:
                legacy_anchor_id = int(self._meta("legacy_anchor_event_id") or 0)
                legacy_anchor_hash = self._meta("legacy_anchor_hash") or GENESIS_HASH
                legacy_pins = [row for row in pinned_rows if int(row["event_id"]) <= legacy_anchor_id]
                chained_pins = [row for row in pinned_rows if int(row["event_id"]) > legacy_anchor_id]
                records = []
                if chained_pins:
                    start_id = int(chained_pins[0]["event_id"])
                    records.extend((int(row["event_id"]), row, False) for row in chained_pins)
                    archive_floor = legacy_anchor_id if legacy_pins else start_id
                    records.extend((int(row["event_id"]), row, True) for row in self._conn.execute(
                        "SELECT event_id,prev_hash,hash FROM event_chain_archive "
                        "WHERE event_id>? AND event_id<=? ORDER BY event_id", (archive_floor, checkpoint_id),
                    ).fetchall())
                elif legacy_pins:
                    records.extend((int(row["event_id"]), row, True) for row in self._conn.execute(
                        "SELECT event_id,prev_hash,hash FROM event_chain_archive "
                        "WHERE event_id>? AND event_id<=? ORDER BY event_id",
                        (legacy_anchor_id, checkpoint_id),
                    ).fetchall())
                else:
                    records = []
                # Include every retained chained source in ID order with archived
                # predecessors, so multiple pins do not break continuity.
                records.extend((int(row["event_id"]), row, False) for row in chained_pins)
                records.sort(key=lambda item: item[0])
                expected_prev = legacy_anchor_hash if legacy_pins else None
                seen = set()
                for event_id, row, archived_row in records:
                    if event_id in seen:
                        continue
                    seen.add(event_id)
                    if not archived_row:
                        if row["prev_hash"] is None or row["hash"] is None:
                            divergence = divergence or {"event_id": event_id, "reason": "missing_chain_hash"}
                            continue
                        try:
                            computed = event_digest(str(row["prev_hash"]), self._chain_body_from_row(row))
                        except ValueError as exc:
                            computed = None
                            divergence = divergence or {"event_id": event_id, "reason": "malformed_prev_hash", "detail": str(exc)}
                        if computed is not None and computed != row["hash"]:
                            divergence = divergence or {"event_id": event_id, "reason": "hash_mismatch", "expected": computed, "found": row["hash"]}
                    stored_prev, stored_hash = row["prev_hash"], row["hash"]
                    if expected_prev is None:
                        expected_prev = str(stored_prev)
                    elif stored_prev != expected_prev:
                        divergence = divergence or {"event_id": event_id, "reason": "prev_hash_mismatch", "expected": expected_prev, "found": stored_prev}
                    expected_prev = str(stored_hash)
                checkpoint_entry = self._conn.execute(
                    "SELECT hash FROM events WHERE event_id=? UNION ALL "
                    "SELECT hash FROM event_chain_archive WHERE event_id=? LIMIT 1",
                    (checkpoint_id, checkpoint_id),
                ).fetchone()
                if chained_pins and checkpoint_id >= (legacy_anchor_id if legacy_pins else pins[0]):
                    if checkpoint_entry is None or str(checkpoint_entry[0]) != checkpoint_hash:
                        divergence = divergence or {"event_id": checkpoint_id, "reason": "checkpoint_hash_mismatch"}
                elif legacy_pins and checkpoint_id > legacy_anchor_id:
                    if checkpoint_entry is None or str(checkpoint_entry[0]) != checkpoint_hash:
                        divergence = divergence or {"event_id": checkpoint_id, "reason": "checkpoint_hash_mismatch"}

        legacy_anchor_id = int(self._meta("legacy_anchor_event_id") or (checkpoint_id if legacy_checkpoint else 0))
        legacy_anchor_digest = self._meta("legacy_anchor_hash") or checkpoint_hash
        if legacy_anchor_id and not since_checkpoint:
            try:
                anchor = self._conn.execute(
                    "SELECT * FROM events WHERE event_id = ?", (legacy_anchor_id,)
                ).fetchone()
            except sqlite3.OperationalError as exc:
                if "Could not decode to UTF-8" not in str(exc):
                    raise
                anchor = None
                divergence = {"event_id": legacy_anchor_id, "reason": "malformed_text", "detail": "invalid UTF-8 text"}
            if anchor is not None:
                recomputed_anchor = event_digest(
                    GENESIS_HASH,
                    self._chain_body_from_row(anchor, prev_hash=GENESIS_HASH),
                )
                if recomputed_anchor != legacy_anchor_digest:
                    divergence = {
                        "event_id": legacy_anchor_id,
                        "reason": "checkpoint_hash_mismatch",
                        "expected": recomputed_anchor,
                        "found": legacy_anchor_digest,
                    }

        ids = [int(row[0]) for row in self._conn.execute(
            "SELECT event_id FROM events WHERE event_id > ? ORDER BY event_id ASC", (checkpoint_id,)
        )]
        rows = []
        # Assigned only after the readable prefix is checked so an earlier
        # hash or predecessor failure is reported first.
        malformed: dict | None = None
        with closing(self._conn.execute(
            "SELECT * FROM events WHERE event_id > ? ORDER BY event_id ASC", (checkpoint_id,)
        )) as cursor:
            for event_id in ids:
                try:
                    rows.append(next(cursor))
                except sqlite3.OperationalError as exc:
                    if "Could not decode to UTF-8" not in str(exc):
                        raise
                    malformed = {"event_id": event_id, "reason": "malformed_text", "detail": "invalid UTF-8 text"}
                    break
        expected_prev = checkpoint_hash
        expected_id = checkpoint_id + 1
        gaps: list[dict[str, int]] = []
        checked = 0
        for row in rows:
            event_id = int(row["event_id"])
            if event_id != expected_id:
                gaps.append({"expected_event_id": expected_id, "found_event_id": event_id})
            stored_prev = row["prev_hash"]
            stored_hash = row["hash"]
            if stored_prev != expected_prev and divergence is None:
                divergence = {
                    "event_id": event_id,
                    "reason": "prev_hash_mismatch",
                    "expected": expected_prev,
                    "found": stored_prev,
                }
            try:
                recomputed = event_digest(
                    str(stored_prev), self._chain_body_from_row(row)
                )
            except ValueError as exc:
                recomputed = None
                if divergence is None:
                    divergence = {
                        "event_id": event_id,
                        "reason": "malformed_prev_hash",
                        "detail": str(exc),
                    }
            if recomputed is not None and recomputed != stored_hash and divergence is None:
                divergence = {
                    "event_id": event_id,
                    "reason": "hash_mismatch",
                    "expected": recomputed,
                    "found": stored_hash,
                }
            expected_prev = str(stored_hash)
            expected_id = event_id + 1
            checked += 1
        if divergence is None:
            divergence = malformed

        return {
            "ok": divergence is None,
            "events_checked": checked,
            "first_event_id": int(rows[0]["event_id"]) if rows else None,
            "last_event_id": int(rows[-1]["event_id"]) if rows else None,
            "checkpoint": {
                "event_id": checkpoint_id,
                "hash": checkpoint_hash,
                "legacy": legacy_checkpoint,
            },
            "head_hash": expected_prev,
            "gaps": gaps,
            "divergence": divergence,
        }

    def status(self, producer_id: str | None = None) -> dict:
        rows = self._conn.execute("SELECT name, value FROM counters").fetchall()
        counters = {str(row["name"]): int(row["value"]) for row in rows}
        count = counters.get("total_events", 0)
        latest = counters.get("latest_event_id", 0)
        pending = counters.get("pending_approval", 0)
        sla_active = counters.get("sla_active", 0)
        topics = sorted(
            name[len("topic.") :]
            for name, value in counters.items()
            if name.startswith("topic.") and value > 0
        )
        # Live PRAGMA read when available (more accurate than remembered override).
        try:
            live_journal = self._conn.execute("PRAGMA journal_mode").fetchone()[0]
        except Exception:  # pragma: no cover
            live_journal = getattr(self, "_journal_mode", None)
        try:
            live_busy = int(self._conn.execute("PRAGMA busy_timeout").fetchone()[0])
        except Exception:  # pragma: no cover
            live_busy = getattr(self, "_busy_timeout_ms", None)
        return {
            "workspace": str(self.workspace),
            "event_count": count,
            "total_events": count,
            "latest_event_id": latest or 0,
            "checkpoint_event_id": int(self._meta("checkpoint_event_id") or 0),
            "pending_approval_count": pending,
            "pending_count": pending,
            "sla_active_count": sla_active,
            "hitl_enabled": not hitl_disabled(),
            "topics": topics,
            "retention_days": self.retention_days,
            "producer_id": producer_id or os.environ.get("AGENTBUS_PRODUCER_ID", ""),
            "sqlite_journal_mode": str(live_journal).upper() if live_journal else None,
            "sqlite_busy_timeout_ms": live_busy,
        }

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> Event:
        keys = row.keys()
        return Event(
            event_id=row["event_id"],
            topic=row["topic"],
            producer_id=row["producer_id"],
            timestamp=row["timestamp"],
            schema_version=row["schema_version"],
            payload=json.loads(row["payload"]),
            causation_id=row["causation_id"],
            idempotency_key=(
                row["scoped_idempotency_key"]
                if "scoped_idempotency_key" in keys
                and row["scoped_idempotency_key"] is not None
                else row["idempotency_key"]
            ),
            status=row["status"] if "status" in keys else STATUS_PUBLISHED,
            pending_until=row["pending_until"] if "pending_until" in keys else None,
            rejection_reason=row["rejection_reason"]
            if "rejection_reason" in keys
            else None,
            sla_timeout_minutes=(
                row["sla_timeout_minutes"] if "sla_timeout_minutes" in keys else None
            ),
            sla_deadline=row["sla_deadline"] if "sla_deadline" in keys else None,
            sla_cleared=bool(row["sla_cleared"]) if "sla_cleared" in keys else False,
            trace_id=row["trace_id"] if "trace_id" in keys else None,
            span_id=row["span_id"] if "span_id" in keys else None,
            parent_span_id=row["parent_span_id"] if "parent_span_id" in keys else None,
            identity_envelope=(
                json.loads(row["identity_envelope"])
                if "identity_envelope" in keys and row["identity_envelope"]
                else None
            ),
            verification_status=(
                row["verification_status"]
                if "verification_status" in keys and row["verification_status"]
                else "legacy_unverified"
            ),
            verification_reason=(
                row["verification_reason"] if "verification_reason" in keys else None
            ),
        )
