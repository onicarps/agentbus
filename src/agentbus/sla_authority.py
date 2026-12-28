"""Fail-closed authority checks for source SLA timeout publication.

The current local SQLite deployment cannot prove complete inbox inventory,
exclusive writer membership, or rollback-proof restore provenance. Therefore
product expiry remains held. Database triggers provide defense in depth for
legacy callers and raw writes that do not carry a transaction authorization.
"""

from __future__ import annotations

import sqlite3
import re
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone

_TEST_AUTHORIZATION: ContextVar[bool] = ContextVar(
    "agentbus_test_sla_expiry_authorization", default=False
)

_CONSTANT_HOLD_CONDITIONS = (
    "inventory_unattested",
    "writer_fence_unenforced",
    "restore_provenance_unverifiable",
)

_TRIGGERS = {
    "agentbus_sla_timeout_status_fence": """
        CREATE TRIGGER agentbus_sla_timeout_status_fence
        BEFORE UPDATE OF status ON events
        WHEN NEW.status='TIMEOUT_FAILED'
         AND OLD.status IS NOT 'TIMEOUT_FAILED'
         AND NOT EXISTS (
             SELECT 1 FROM sla_timeout_authorizations a
             WHERE a.event_id = NEW.event_id
         )
        BEGIN SELECT RAISE(ABORT, 'agentbus_sla_timeout_unauthorized'); END
    """,
    "agentbus_sla_timeout_insert_fence": """
        CREATE TRIGGER agentbus_sla_timeout_insert_fence
        BEFORE INSERT ON events
        WHEN NEW.status='TIMEOUT_FAILED'
         AND NOT EXISTS (
             SELECT 1 FROM sla_timeout_authorizations a
             WHERE a.event_id = NEW.event_id
         )
        BEGIN SELECT RAISE(ABORT, 'agentbus_sla_timeout_unauthorized'); END
    """,
    "agentbus_sla_dead_letter_fence": """
        CREATE TRIGGER agentbus_sla_dead_letter_fence
        BEFORE INSERT ON events
        WHEN NEW.topic='okf/dead-letter'
         AND CASE WHEN json_valid(NEW.payload)
                  THEN json_extract(NEW.payload, '$.reason') END='SLA_BREACH'
         AND NOT EXISTS (
             SELECT 1 FROM sla_timeout_authorizations a
             WHERE a.event_id=NEW.causation_id
               AND a.event_id=CASE WHEN json_valid(NEW.payload)
                                   THEN json_extract(NEW.payload, '$.original_event_id') END
         )
        BEGIN SELECT RAISE(ABORT, 'agentbus_sla_timeout_unauthorized'); END
    """,
}


@dataclass(frozen=True)
class SlaExpiryDecision:
    allowed: bool
    conditions: tuple[str, ...]
    checked_at: str

    def to_dict(self) -> dict[str, object]:
        return {
            "status": "ALLOWED" if self.allowed else "HELD",
            "allowed": self.allowed,
            "conditions": list(self.conditions),
            "checked_at": self.checked_at,
        }


def _test_authorization_scope():
    """Private test hook; product callers have no supported enable path."""

    return _TEST_AUTHORIZATION.set(True)


def _reset_test_authorization(token) -> None:
    _TEST_AUTHORIZATION.reset(token)


def _test_authorization_active() -> bool:
    return _TEST_AUTHORIZATION.get()


def _fence_missing(conn: sqlite3.Connection) -> bool:
    tables = {
        str(row[0]) for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if not {"sla_timeout_authorizations", "sla_expiry_authority"} <= tables:
        return True
    if not conn.execute(
        "SELECT 1 FROM sla_expiry_authority WHERE singleton=1"
    ).fetchone():
        return True
    trigger_sql = {
        str(row[0]): str(row[1] or "")
        for row in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='trigger'"
        )
    }

    def normalize(value: str) -> str:
        return re.sub(r"\s+", " ", value).strip()

    return any(normalize(trigger_sql.get(name, "")) != normalize(expected)
               for name, expected in _TRIGGERS.items())


def needs_install(conn: sqlite3.Connection) -> bool:
    """Fail closed on unreadable schema while keeping the open path simple."""
    try:
        return _fence_missing(conn)
    except sqlite3.Error:
        return True


def install(conn: sqlite3.Connection, *, origin: str) -> None:
    """Install/reinstall the DB fence in the caller's writer transaction."""

    if origin not in {"fresh", "migrated"}:
        raise ValueError("invalid_sla_authority_origin")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS sla_expiry_authority "
        "(singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL, "
        "inventory_state TEXT NOT NULL CHECK(inventory_state='UNATTESTED'), "
        "origin TEXT NOT NULL CHECK(origin IN ('fresh','migrated')), installed_at TEXT NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS sla_timeout_authorizations "
        "(event_id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL, created_at TEXT NOT NULL)"
    )
    conn.execute("DELETE FROM sla_timeout_authorizations WHERE event_id=-1")
    conn.execute(
        "INSERT INTO sla_expiry_authority "
        "(singleton, schema_version, inventory_state, origin, installed_at) "
        "VALUES(1, 1, 'UNATTESTED', ?, ?) "
        "ON CONFLICT(singleton) DO NOTHING",
        (origin, datetime.now(timezone.utc).isoformat()),
    )
    for name, sql in _TRIGGERS.items():
        conn.execute(f"DROP TRIGGER IF EXISTS {name}")
        conn.execute(sql)


def evaluate(conn: sqlite3.Connection, *, test_authorized: bool = False) -> SlaExpiryDecision:
    """Return HELD unless an explicit test scope is active and fences exist."""

    conditions = []
    try:
        if _fence_missing(conn):
            conditions.append("db_fence_missing")
        # There is intentionally no supported production attestation interface.
        if not test_authorized:
            conditions.extend(_CONSTANT_HOLD_CONDITIONS)
    except sqlite3.Error:
        conditions.append("db_fence_unavailable")
        if not test_authorized:
            conditions.extend(_CONSTANT_HOLD_CONDITIONS)
    return SlaExpiryDecision(
        allowed=test_authorized and not conditions,
        conditions=tuple(sorted(dict.fromkeys(conditions))),
        checked_at=datetime.now(timezone.utc).isoformat(),
    )


def authorize(conn: sqlite3.Connection, event_id: int, attempt_id: str) -> None:
    if not _TEST_AUTHORIZATION.get():
        raise RuntimeError("sla_timeout_authorization_unavailable")
    conn.execute(
        "INSERT INTO sla_timeout_authorizations(event_id, attempt_id, created_at) "
        "VALUES (?, ?, ?)",
        (event_id, attempt_id, datetime.now(timezone.utc).isoformat()),
    )
