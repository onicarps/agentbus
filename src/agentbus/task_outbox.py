"""Experimental, opt-in event-to-inbox outbox for direct single-user mode.

Not wired to the runner or the CLI. Deployment requires coverage of every
writer, identity boundary, backup, retention and rollout path.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import secrets
import time
import sqlite3
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, closing
from heapq import merge
from itertools import islice
from pathlib import Path

from agentbus.canonical import canonical_json
from agentbus.task_inbox import InboxConflict, TaskInbox
from agentbus.sqlite_safety import require_safe_sqlite
from agentbus.source_connection import source_operation

_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_CONTROL_ENVELOPE = (
    "(substr(json_extract(envelope_json,'$.topic'),1,4)='sys/' "
    "OR json_extract(envelope_json,'$.topic') IN ('okf/approval','okf/dead-letter') "
    "OR json_extract(envelope_json,'$.status')='TIMEOUT_FAILED')"
)


class DeliveryDestinationConflict(ValueError):
    """An existing delivery receipt may belong to another inbox."""


def _issued_event_watermark(connection: sqlite3.Connection) -> int:
    """Return the event ID boundary, including retained SQLite sequence state."""
    latest = int(connection.execute("SELECT COALESCE(MAX(event_id),0) FROM events").fetchone()[0])
    if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'").fetchone():
        row = connection.execute("SELECT seq FROM sqlite_sequence WHERE name='events'").fetchone()
        if row is not None:
            latest = max(latest, int(row[0]))
    return latest


def _commit(connection: sqlite3.Connection) -> None:
    # Connection.commit/rollback are no-ops with Python 3.12 autocommit=True,
    # even after explicit BEGIN. SQL finalizes both native and legacy modes.
    if connection.in_transaction:
        connection.execute("COMMIT")


def _rollback(connection: sqlite3.Connection) -> None:
    if connection.in_transaction:
        connection.execute("ROLLBACK")


def _routing_indexes(connection: sqlite3.Connection) -> None:
    # Additive, also used when routing a capture installed by an older version.
    connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_recipient_pending "
                       "ON inbox_outbox(recipient,event_id) WHERE state='PENDING'")
    connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_control_pending_v2 "
                       "ON inbox_outbox(recipient,event_id) WHERE state='PENDING' AND "
                       + _CONTROL_ENVELOPE)
    connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_paused_recipient "
                       "ON inbox_outbox_backpressure(recipient,event_id)")
    connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_source_timeout "
                       "ON events(event_id) WHERE status='TIMEOUT_FAILED'")
    if connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_audit'"
    ).fetchone():
        connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_audit_key "
                           "ON inbox_outbox_audit(event_id,recipient,operation)")
    _ensure_terminal_capture(connection)
    _ensure_delivered_timeouts(connection)
    _ensure_pending_destinations(connection)


def _triggers_current(connection: sqlite3.Connection, names: tuple[str, ...]) -> bool:
    rows = dict(connection.execute(
        "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND name IN ("
        + ",".join("?" for _ in names) + ")", names,
    ).fetchall())
    return all(name in rows and "inbox_outbox_v1" not in (rows[name] or "").lower() for name in names)


def _drop_triggers(connection: sqlite3.Connection, names: tuple[str, ...]) -> None:
    for name in names:
        connection.execute(f'DROP TRIGGER IF EXISTS "{name}"')


_TERMINAL_TRIGGERS = ("inbox_capture_timeout_new", "inbox_capture_timeout_old")
_PENDING_TRIGGERS = ("inbox_timeout_pending_capture", "inbox_timeout_pending_insert",
                     "inbox_timeout_pending_update", "inbox_timeout_pending_delete")
_DESTINATION_TRIGGERS = tuple("inbox_destination_pending_" + n for n in (
    "out_insert", "out_update", "out_delete", "dest_insert", "dest_update", "dest_delete",
    "timeout_insert", "timeout_delete"))
_DELIVERED_TRIGGERS = ("inbox_timeout_delivered_capture", "inbox_timeout_delivered_ack")


def _ensure_delivered_timeouts(connection: sqlite3.Connection) -> None:
    """One-time backfill and bounded retry queue for post-ACK timeouts."""
    if _triggers_current(connection, _DELIVERED_TRIGGERS):
        return
    connection.execute("SAVEPOINT delivered_timeouts")
    try:
        _drop_triggers(connection, _DELIVERED_TRIGGERS)
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_destinations (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL, inbox_path TEXT NOT NULL,
            PRIMARY KEY(event_id,recipient))""")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_timeout_delivered (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL, inbox_path TEXT NOT NULL,
            PRIMARY KEY(inbox_path,event_id,recipient))""")
        connection.execute(
            "INSERT OR IGNORE INTO inbox_outbox_timeout_delivered "
            "SELECT t.event_id,t.recipient,d.inbox_path FROM inbox_outbox_terminal t "
            "JOIN inbox_outbox o USING(event_id,recipient) "
            "JOIN inbox_outbox_destinations d USING(event_id,recipient) WHERE o.state='DELIVERED'"
        )
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_timeout_delivered_capture
            AFTER INSERT ON inbox_outbox_terminal BEGIN
                INSERT OR IGNORE INTO inbox_outbox_timeout_delivered
                SELECT NEW.event_id,NEW.recipient,d.inbox_path FROM inbox_outbox o
                JOIN inbox_outbox_destinations d USING(event_id,recipient)
                WHERE o.event_id=NEW.event_id AND o.recipient=NEW.recipient AND o.state='DELIVERED';
            END""")
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_timeout_delivered_ack
            AFTER UPDATE OF state ON inbox_outbox WHEN NEW.state='DELIVERED' BEGIN
                INSERT OR IGNORE INTO inbox_outbox_timeout_delivered
                SELECT NEW.event_id,NEW.recipient,inbox_path FROM inbox_outbox_destinations
                WHERE event_id=NEW.event_id AND recipient=NEW.recipient AND EXISTS(
                    SELECT 1 FROM inbox_outbox_terminal
                    WHERE event_id=NEW.event_id AND recipient=NEW.recipient);
            END""")
        connection.execute("RELEASE delivered_timeouts")
    except BaseException:
        connection.execute("ROLLBACK TO delivered_timeouts")
        connection.execute("RELEASE delivered_timeouts")
        raise


def _reconcile_delivered_timeouts(
    connection: sqlite3.Connection, inbox: TaskInbox, limit: int,
) -> None:
    rows = connection.execute(
        "SELECT event_id,recipient FROM inbox_outbox_timeout_delivered "
        "WHERE inbox_path=? ORDER BY event_id,recipient LIMIT ?",
        (str(inbox.path), limit),
    ).fetchall()
    for event_id, recipient in rows:
        # The inbox commit precedes queue ACK. Retrying after either crash is
        # idempotent, including the audit, and never edits immutable envelopes.
        inbox.cancel_source_timeout(event_id, recipient)
        try:
            connection.execute(
                "DELETE FROM inbox_outbox_timeout_delivered WHERE inbox_path=? AND event_id=? AND recipient=?",
                (str(inbox.path), event_id, recipient),
            )
            _commit(connection)
        except BaseException:
            _rollback(connection)
            raise


def _ensure_terminal_capture(connection: sqlite3.Connection) -> None:
    """Add terminal retention to existing captures without resetting them."""
    if _triggers_current(connection, _TERMINAL_TRIGGERS):
        _ensure_pending_timeouts(connection)
        return
    connection.execute("SAVEPOINT terminal_capture")
    try:
        _drop_triggers(connection, _TERMINAL_TRIGGERS)
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_terminal (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status='TIMEOUT_FAILED'), PRIMARY KEY(recipient,event_id))""")
        connection.execute(
            "INSERT OR IGNORE INTO inbox_outbox_terminal "
            "SELECT e.event_id,o.recipient,'TIMEOUT_FAILED' FROM events e "
            "JOIN inbox_outbox o ON o.event_id=e.event_id WHERE e.status='TIMEOUT_FAILED'"
        )
        for operation, predicate in (("UPDATE OF status", "NEW"), ("DELETE", "OLD")):
            name = "inbox_capture_timeout_" + predicate.lower()
            connection.execute(f"""CREATE TRIGGER IF NOT EXISTS {name}
                BEFORE {operation} ON events WHEN {predicate}.status='TIMEOUT_FAILED'
                AND EXISTS(SELECT 1 FROM inbox_outbox WHERE event_id={predicate}.event_id)
                BEGIN INSERT OR IGNORE INTO inbox_outbox_terminal
                    SELECT {predicate}.event_id,recipient,'TIMEOUT_FAILED' FROM inbox_outbox
                    WHERE event_id={predicate}.event_id; END""")
        _ensure_pending_timeouts(connection)
        connection.execute("RELEASE terminal_capture")
    except BaseException:
        connection.execute("ROLLBACK TO terminal_capture")
        connection.execute("RELEASE terminal_capture")
        raise


def _ensure_pending_timeouts(connection: sqlite3.Connection) -> None:
    """Materialize only pending timeouts, keyed by recipient, atomically.

    The permanent terminal ledger also contains delivered/quarantined history.
    Filtering that history, or global live timeouts, on every paused page is
    unbounded work even when a LIMIT returns no rows.
    """
    if _triggers_current(connection, _PENDING_TRIGGERS):
        return
    connection.execute("SAVEPOINT pending_timeouts")
    try:
        _drop_triggers(connection, _PENDING_TRIGGERS)
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_timeout_pending (
            recipient TEXT NOT NULL, event_id INTEGER NOT NULL,
            PRIMARY KEY(recipient,event_id))""")
        # Install/backfill once for older captures, never once per routing page.
        connection.execute(
            "INSERT OR IGNORE INTO inbox_outbox_timeout_pending "
            "SELECT o.recipient,o.event_id FROM inbox_outbox o "
            "LEFT JOIN inbox_outbox_terminal t ON t.recipient=o.recipient AND t.event_id=o.event_id "
            "LEFT JOIN events e ON e.event_id=o.event_id "
            "WHERE o.state='PENDING' AND (t.event_id IS NOT NULL OR e.status='TIMEOUT_FAILED')"
        )
        connection.execute("""CREATE TRIGGER inbox_timeout_pending_capture
            AFTER INSERT ON inbox_outbox_terminal BEGIN
                INSERT OR IGNORE INTO inbox_outbox_timeout_pending
                SELECT NEW.recipient,NEW.event_id FROM inbox_outbox
                WHERE recipient=NEW.recipient AND event_id=NEW.event_id AND state='PENDING';
            END""")
        for operation in ("INSERT", "UPDATE OF state"):
            name = "inbox_timeout_pending_" + operation.split()[0].lower()
            connection.execute(f"""CREATE TRIGGER IF NOT EXISTS {name}
                AFTER {operation} ON inbox_outbox BEGIN
                    INSERT OR IGNORE INTO inbox_outbox_terminal
                    SELECT NEW.event_id,NEW.recipient,'TIMEOUT_FAILED'
                    WHERE EXISTS(SELECT 1 FROM events WHERE event_id=NEW.event_id AND status='TIMEOUT_FAILED');
                    INSERT OR IGNORE INTO inbox_outbox_timeout_pending
                    SELECT NEW.recipient,NEW.event_id WHERE NEW.state='PENDING'
                    AND EXISTS(SELECT 1 FROM inbox_outbox_terminal
                        WHERE recipient=NEW.recipient AND event_id=NEW.event_id);
                    DELETE FROM inbox_outbox_timeout_pending
                    WHERE recipient=NEW.recipient AND event_id=NEW.event_id AND NEW.state<>'PENDING';
                END""")
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_timeout_pending_delete
            AFTER DELETE ON inbox_outbox BEGIN
                DELETE FROM inbox_outbox_timeout_pending
                WHERE recipient=OLD.recipient AND event_id=OLD.event_id;
            END""")
        connection.execute("RELEASE pending_timeouts")
    except BaseException:
        connection.execute("ROLLBACK TO pending_timeouts")
        connection.execute("RELEASE pending_timeouts")
        raise


def _ensure_pending_destinations(connection: sqlite3.Connection) -> None:
    """Maintain recipient queues partitioned by binding and priority."""
    tables = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
        "('inbox_outbox_bound_pending', 'inbox_outbox_unbound_pending')"
    )}
    if len(tables) == 2 and _triggers_current(connection, _DESTINATION_TRIGGERS):
        connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_bound_pending_delivery ON inbox_outbox_bound_pending(event_id,recipient)")
        return
    connection.execute("SAVEPOINT pending_destinations")
    try:
        _drop_triggers(connection, _DESTINATION_TRIGGERS)
        for table, key in (("bound", "inbox_path TEXT NOT NULL, recipient TEXT NOT NULL, event_id INTEGER NOT NULL, PRIMARY KEY(inbox_path,recipient,event_id)"),
                           ("unbound", "recipient TEXT NOT NULL, event_id INTEGER NOT NULL, PRIMARY KEY(recipient,event_id)")):
            name = "inbox_outbox_" + table + "_pending"
            connection.execute(f"CREATE TABLE IF NOT EXISTS {name} ({key.replace(', PRIMARY KEY', ', is_control INTEGER NOT NULL DEFAULT 0, is_timeout INTEGER NOT NULL DEFAULT 0, PRIMARY KEY')})")
            keys = "inbox_path,recipient,event_id" if table == "bound" else "recipient,event_id"
            for flag in ("is_control", "is_timeout"):
                connection.execute(f"CREATE INDEX IF NOT EXISTS {name}_{flag} ON {name}({keys}) WHERE {flag}=1")
            connection.execute(f"DELETE FROM {name}")
        connection.execute("CREATE INDEX IF NOT EXISTS inbox_outbox_bound_pending_delivery ON inbox_outbox_bound_pending(event_id,recipient)")
        def refresh(ref):
            predicate = f"event_id={ref}.event_id AND recipient={ref}.recipient"
            control = _CONTROL_ENVELOPE.replace("envelope_json", "o.envelope_json")
            common = (f"SELECT o.recipient,o.event_id,CASE WHEN {control} THEN 1 ELSE 0 END, "
                      "EXISTS(SELECT 1 FROM inbox_outbox_timeout_pending t WHERE t.event_id=o.event_id AND t.recipient=o.recipient) "
                      f"FROM inbox_outbox o WHERE o.event_id={ref}.event_id AND o.recipient={ref}.recipient AND o.state='PENDING'")
            return (f"DELETE FROM inbox_outbox_bound_pending WHERE {predicate}; "
                    f"DELETE FROM inbox_outbox_unbound_pending WHERE {predicate}; "
                    "INSERT INTO inbox_outbox_unbound_pending " + common + " AND NOT EXISTS(SELECT 1 FROM inbox_outbox_destinations d WHERE d.event_id=o.event_id AND d.recipient=o.recipient); "
                    "INSERT INTO inbox_outbox_bound_pending SELECT d.inbox_path,q.* FROM (" + common + ") q "
                    "JOIN inbox_outbox_destinations d ON d.event_id=q.event_id AND d.recipient=q.recipient;")
        control = _CONTROL_ENVELOPE.replace("envelope_json", "o.envelope_json")
        fields = (f"o.recipient,o.event_id,CASE WHEN {control} THEN 1 ELSE 0 END, "
                  "EXISTS(SELECT 1 FROM inbox_outbox_timeout_pending t WHERE t.event_id=o.event_id AND t.recipient=o.recipient)")
        connection.execute("INSERT INTO inbox_outbox_bound_pending SELECT d.inbox_path," + fields + " FROM inbox_outbox o JOIN inbox_outbox_destinations d USING(event_id,recipient) WHERE o.state='PENDING'")
        connection.execute("INSERT INTO inbox_outbox_unbound_pending SELECT " + fields + " FROM inbox_outbox o WHERE o.state='PENDING' AND NOT EXISTS(SELECT 1 FROM inbox_outbox_destinations d WHERE d.event_id=o.event_id AND d.recipient=o.recipient)")
        for name, table, operation, refs in (
            ("out_insert", "inbox_outbox", "INSERT", ("NEW",)),
            ("out_update", "inbox_outbox", "UPDATE OF state,envelope_json", ("OLD", "NEW")),
            ("out_delete", "inbox_outbox", "DELETE", ("OLD",)),
            ("dest_insert", "inbox_outbox_destinations", "INSERT", ("NEW",)),
            ("dest_update", "inbox_outbox_destinations", "UPDATE", ("OLD", "NEW")),
            ("dest_delete", "inbox_outbox_destinations", "DELETE", ("OLD",)),
            ("timeout_insert", "inbox_outbox_timeout_pending", "INSERT", ("NEW",)),
            ("timeout_delete", "inbox_outbox_timeout_pending", "DELETE", ("OLD",)),
        ):
            connection.execute(f"CREATE TRIGGER inbox_destination_pending_{name} AFTER {operation} ON {table} BEGIN " + " ".join(refresh(ref) for ref in refs) + " END")
        connection.execute("RELEASE pending_destinations")
    except BaseException:
        connection.execute("ROLLBACK TO pending_destinations")
        connection.execute("RELEASE pending_destinations")
        raise


def _require_delivered_bindings(connection: sqlite3.Connection) -> None:
    """Refuse legacy delivered receipts that no source-timeout path can reach.

    Only a recorded destination is trustworthy; the recipient alone does not
    identify which inbox holds the delivered task.
    """
    bound = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_destinations'"
    ).fetchone()
    unbound = connection.execute(
        "SELECT 1 FROM inbox_outbox o WHERE o.state='DELIVERED'"
        + (" AND NOT EXISTS(SELECT 1 FROM inbox_outbox_destinations d "
           "WHERE d.event_id=o.event_id AND d.recipient=o.recipient)" if bound else "")
        + " LIMIT 1"
    ).fetchone()
    if unbound:
        raise ValueError(
            "legacy delivered receipts lack a destination binding; "
            "explicit archival or binding is required before migration"
        )


def install_capture(
    connection: sqlite3.Connection, routes: Iterable[tuple[str, str]], *, workspace: Path | None = None,
    replace_routes: bool = False, max_pending: int | None = None,
    max_pending_bytes: int | None = None, inbox_path: Path | None = None,
    merge_existing_routes: bool = False, watermark_out: dict[str, int] | None = None,
    cutover_key: tuple[str, str, str] | None = None,
    before_commit: Callable[[sqlite3.Connection, int, list[tuple[str, str]]], None] | None = None,
) -> None:
    """Install immutable routes for future eligible events in a quiesced store.

    This additive migration must be run with publishers stopped. It intentionally
    does not backfill past events. Explicit replacement affects future captures only;
    existing outbox rows retain their recipients and existing inbox bindings.
    Unbound pending DIRECT rows bind to the replacement inbox on first route.
    """
    items = sorted(set(routes))
    if not items or any(
        not _IDENTIFIER.fullmatch(r) or not _IDENTIFIER.fullmatch(s) for r, s in items
    ):
        raise ValueError("routes must contain safe recipient and sender identifiers")
    if any(recipient.lower() in {"all", "swarm"} for recipient, _ in items):
        raise ValueError("broadcast recipients are not supported")
    if any(value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1)
           for value in (max_pending, max_pending_bytes)):
        raise ValueError("capture limits must be positive integers")
    if connection.in_transaction:
        raise ValueError("capture installation requires no active transaction")
    from agentbus.restore_lock import event_store_initialization_lock

    with source_operation(connection, workspace) as selected, event_store_initialization_lock(selected):
        path = Path(inbox_path) if inbox_path is not None else selected / ".agentbus" / "task_inbox.db"
        from agentbus.restore_lock import require_inbox_workspace

        require_inbox_workspace(path.parent.resolve() / path.name, selected)
        if path.exists() or path.is_symlink():
            with TaskInbox(path, workspace=selected) as inbox:
                _require_operational_inbox(inbox)
        _install_capture_locked(connection, items, replace_routes=replace_routes,
                                max_pending=max_pending, max_pending_bytes=max_pending_bytes,
                                merge_existing_routes=merge_existing_routes,
                                watermark_out=watermark_out, cutover_key=cutover_key, before_commit=before_commit)



CAPTURE_ELIGIBILITY = """NEW.topic='okf/handoff' AND NEW.status='PUBLISHED'
              AND NEW.verification_status='verified'
              AND CASE WHEN json_valid(NEW.payload) THEN
                  json_type(NEW.payload)='object'
                  AND json_type(NEW.payload,'$.to')='text'
                  AND json_type(NEW.payload,'$.from')='text'
                  AND json_type(NEW.payload,'$.summary')='text'
                  AND json_extract(NEW.payload,'$.to')=r.recipient
                  AND json_extract(NEW.payload,'$.from')=r.sender
                  AND NEW.producer_id=r.sender
                  AND length(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))) > 0
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'RUNNER_ACK') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'RUNNER_ERROR') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'RUNNER_SUSPEND') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'NO-OP') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'TERMINAL_IDLE') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'CHAIN_BREAK') <> 1
                  AND instr(upper(trim(json_extract(NEW.payload,'$.summary'),char(9,10,11,12,13,32))),'SUPPRESS ACK') <> 1
              ELSE 0 END"""

def _install_capture_locked(
    connection: sqlite3.Connection, items: list[tuple[str, str]], *, replace_routes: bool = False,
    max_pending: int | None = None, max_pending_bytes: int | None = None,
    merge_existing_routes: bool = False, watermark_out: dict[str, int] | None = None,
    cutover_key: tuple[str, str, str] | None = None,
    before_commit: Callable[[sqlite3.Connection, int, list[tuple[str, str]]], None] | None = None,
) -> None:
    # A trigger is atomic with its source write, but NORMAL WAL commits need
    # not survive power loss. EXTRA also syncs DELETE-mode journal removal.
    mode = connection.execute("PRAGMA journal_mode").fetchone()[0].lower()
    require_safe_sqlite(journal_mode=mode)
    if mode in {"memory", "off"}:
        mode = connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        if mode.lower() != "delete":
            raise ValueError("capture installation requires durable journaling")
    connection.execute("PRAGMA synchronous=EXTRA")
    connection.execute("BEGIN IMMEDIATE")
    try:
        has_outbox = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'"
        ).fetchone()
        has_meta = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'"
        ).fetchone()
        if has_outbox and not has_meta:
            raise ValueError("unversioned inbox outbox; explicit migration is required")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_capture_meta (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL)""")
        version = connection.execute(
            "SELECT version FROM inbox_capture_meta WHERE singleton=1"
        ).fetchone()
        if has_outbox and version is None:
            raise ValueError("unversioned inbox outbox; explicit migration is required")
        if version is not None and version[0] not in (1, 2):
            raise ValueError("unsupported inbox capture version")
        if version is None:
            connection.execute("INSERT INTO inbox_capture_meta VALUES(1,2)")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_capture_routes (
            recipient TEXT NOT NULL, sender TEXT NOT NULL,
            PRIMARY KEY(recipient, sender))""")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_cutover_pending (
            recipient TEXT NOT NULL, sender TEXT NOT NULL, inbox TEXT NOT NULL,
            source_event_id INTEGER NOT NULL, PRIMARY KEY(recipient, sender, inbox))""")
        # Version 1 discarded delivered envelopes. Preserve those legacy rows,
        # but they cannot be made replayable by this migration.
        if version is not None and version[0] == 1:
            if connection.execute(
                "SELECT 1 FROM inbox_outbox WHERE state='QUARANTINE' LIMIT 1"
            ).fetchone():
                raise ValueError(
                    "legacy quarantine requires explicit archival before migration"
                )
            _drop_triggers(connection, _TERMINAL_TRIGGERS + _PENDING_TRIGGERS + _DELIVERED_TRIGGERS + _DESTINATION_TRIGGERS)
            connection.execute("DROP TRIGGER IF EXISTS inbox_capture_insert")
            connection.execute("DROP TRIGGER IF EXISTS inbox_capture_approval")
            connection.execute("DROP TRIGGER IF EXISTS inbox_capture_retain")
            connection.execute("ALTER TABLE inbox_outbox RENAME TO inbox_outbox_v1")
            connection.execute("DROP INDEX IF EXISTS inbox_outbox_pending")
            connection.execute("DROP INDEX IF EXISTS inbox_outbox_retained")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            envelope_json TEXT, envelope_digest TEXT, state TEXT NOT NULL DEFAULT 'PENDING'
                CHECK(state IN ('PENDING','DELIVERED','QUARANTINE','QUARANTINED_DETACHED')),
            CHECK((state='DELIVERED' AND envelope_digest IS NOT NULL)
               OR (state<>'DELIVERED' AND envelope_json IS NOT NULL AND envelope_digest IS NULL)),
            PRIMARY KEY(event_id, recipient))""")
        if version is not None and version[0] == 1:
            connection.execute("INSERT INTO inbox_outbox SELECT * FROM inbox_outbox_v1")
            connection.execute("DROP TABLE inbox_outbox_v1")
            _require_delivered_bindings(connection)
            connection.execute(
                "UPDATE inbox_capture_meta SET version=2 WHERE singleton=1"
            )
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_capture_limits (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            max_pending INTEGER CHECK(max_pending > 0),
            max_pending_bytes INTEGER CHECK(max_pending_bytes > 0))""")
        connection.execute(
            "INSERT OR IGNORE INTO inbox_capture_limits VALUES (1,NULL,NULL)"
        )
        if max_pending is not None:
            connection.execute("UPDATE inbox_capture_limits SET max_pending=? WHERE singleton=1", (max_pending,))
        if max_pending_bytes is not None:
            connection.execute("UPDATE inbox_capture_limits SET max_pending_bytes=? WHERE singleton=1", (max_pending_bytes,))
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_stats (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            pending_count INTEGER NOT NULL, pending_bytes INTEGER NOT NULL)""")
        for trigger in ("inbox_capture_admission", "inbox_capture_admission_update",
                        "inbox_outbox_stats_insert", "inbox_outbox_stats_update",
                        "inbox_outbox_stats_delete"):
            connection.execute(f"DROP TRIGGER IF EXISTS {trigger}")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_destinations (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL, inbox_path TEXT NOT NULL,
            PRIMARY KEY(event_id,recipient))""")
        event_cols = {row[1] for row in connection.execute("PRAGMA table_info(events)")}
        idempotency_expr = (
            "COALESCE(NEW.scoped_idempotency_key,NEW.idempotency_key)"
            if "scoped_idempotency_key" in event_cols else "NEW.idempotency_key"
        )
        signed_key_expr = (
            "COALESCE(NEW.idempotency_key,NEW.scoped_idempotency_key)"
            if "scoped_idempotency_key" in event_cols else "NEW.idempotency_key"
        )
        # Older pending envelopes predate the two key fields. Only enrich rows
        # whose source still exists; retained receipts are immutable.
        connection.execute(f"""UPDATE inbox_outbox SET envelope_json=json_set(
            envelope_json, '$.idempotency_key', (SELECT {idempotency_expr.replace('NEW.', 'e.')} FROM events e WHERE e.event_id=inbox_outbox.event_id),
            '$.signed_idempotency_key', (SELECT {signed_key_expr.replace('NEW.', 'e.')} FROM events e WHERE e.event_id=inbox_outbox.event_id))
            WHERE state='PENDING' AND json_valid(envelope_json)
              AND json_type(envelope_json,'$.idempotency_key') IS NULL
              AND json_type(envelope_json,'$.signed_idempotency_key') IS NULL
              AND EXISTS (SELECT 1 FROM events e WHERE e.event_id=inbox_outbox.event_id)
              AND NOT EXISTS (SELECT 1 FROM inbox_outbox_destinations d WHERE d.event_id=inbox_outbox.event_id AND d.recipient=inbox_outbox.recipient)""")
        connection.execute("""INSERT OR REPLACE INTO inbox_outbox_stats
            SELECT 1, count(*), coalesce(sum(length(CAST(envelope_json AS BLOB))),0)
            FROM inbox_outbox WHERE state='PENDING'""")
        admission = """SELECT CASE WHEN EXISTS (
                SELECT 1 FROM inbox_capture_limits l, inbox_outbox_stats s
                WHERE l.singleton=1 AND s.singleton=1 AND l.max_pending IS NOT NULL
                  AND s.pending_count > l.max_pending)
                THEN RAISE(ABORT,'inbox outbox pending limit exceeded') END;
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM inbox_capture_limits l, inbox_outbox_stats s
                WHERE l.singleton=1 AND s.singleton=1 AND l.max_pending_bytes IS NOT NULL
                  AND s.pending_bytes > l.max_pending_bytes)
                THEN RAISE(ABORT,'inbox outbox byte limit exceeded') END;"""
        connection.execute(f"""CREATE TRIGGER inbox_outbox_stats_insert AFTER INSERT ON inbox_outbox
            WHEN NEW.state='PENDING' BEGIN
            UPDATE inbox_outbox_stats SET pending_count=pending_count+1,
                pending_bytes=pending_bytes+length(CAST(NEW.envelope_json AS BLOB)) WHERE singleton=1;
            {admission} END""")
        connection.execute("""CREATE TRIGGER inbox_outbox_stats_update AFTER UPDATE OF state,envelope_json ON inbox_outbox
            BEGIN
            UPDATE inbox_outbox_stats SET
                pending_count=pending_count+(NEW.state='PENDING')-(OLD.state='PENDING'),
                pending_bytes=pending_bytes
                    + CASE WHEN NEW.state='PENDING' THEN length(CAST(NEW.envelope_json AS BLOB)) ELSE 0 END
                    - CASE WHEN OLD.state='PENDING' THEN length(CAST(OLD.envelope_json AS BLOB)) ELSE 0 END
                WHERE singleton=1;
            SELECT CASE WHEN NEW.state='PENDING' AND (OLD.state<>'PENDING' OR
                length(CAST(NEW.envelope_json AS BLOB)) > length(CAST(OLD.envelope_json AS BLOB)))
                AND EXISTS (SELECT 1 FROM inbox_capture_limits l, inbox_outbox_stats s
                    WHERE l.singleton=1 AND s.singleton=1 AND
                    ((l.max_pending IS NOT NULL AND s.pending_count > l.max_pending) OR
                     (l.max_pending_bytes IS NOT NULL AND s.pending_bytes > l.max_pending_bytes)))
                THEN RAISE(ABORT,'inbox outbox pending limit exceeded') END;
            END""")
        connection.execute("""CREATE TRIGGER inbox_outbox_stats_delete AFTER DELETE ON inbox_outbox
            WHEN OLD.state='PENDING' BEGIN
            UPDATE inbox_outbox_stats SET pending_count=pending_count-1,
                pending_bytes=pending_bytes-length(CAST(OLD.envelope_json AS BLOB)) WHERE singleton=1;
            END""")
        connection.execute("""CREATE INDEX IF NOT EXISTS inbox_outbox_pending
            ON inbox_outbox(event_id, recipient) WHERE state='PENDING'""")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_backpressure (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state='BACKPRESSURE_PAUSED'),
            PRIMARY KEY(event_id, recipient))""")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_quarantine (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            envelope_json TEXT NOT NULL, envelope_digest TEXT NOT NULL,
            PRIMARY KEY(event_id, recipient))""")
        quarantine_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(inbox_outbox_quarantine)")
        }
        if "resolution" not in quarantine_columns:
            connection.execute(
                "ALTER TABLE inbox_outbox_quarantine ADD COLUMN resolution TEXT NOT NULL "
                "DEFAULT 'OPEN' CHECK(resolution IN ('OPEN','DISCARDED'))"
            )
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_adoption (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL, token TEXT NOT NULL UNIQUE,
            actor TEXT NOT NULL, reason TEXT NOT NULL, inbox_path TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('ADOPTING','ADOPTED')),
            PRIMARY KEY(event_id,recipient))""")
        connection.execute("""CREATE TABLE IF NOT EXISTS inbox_outbox_audit (
            audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            actor TEXT NOT NULL, operation TEXT NOT NULL, reason TEXT NOT NULL
        )""")
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_outbox_audit_no_update
            BEFORE UPDATE ON inbox_outbox_audit BEGIN SELECT RAISE(ABORT,'immutable inbox audit'); END""")
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_outbox_audit_no_delete
            BEFORE DELETE ON inbox_outbox_audit BEGIN SELECT RAISE(ABORT,'immutable inbox audit'); END""")
        existing = connection.execute(
            "SELECT recipient,sender FROM inbox_capture_routes ORDER BY recipient,sender"
        ).fetchall()
        merged_items = sorted({tuple(row) for row in existing} | set(items)) if merge_existing_routes else items
        if existing and [tuple(row) for row in existing] != merged_items:
            if not replace_routes:
                raise ValueError("capture routes are immutable; explicit replacement is required")
            connection.execute("DELETE FROM inbox_capture_routes")
        connection.executemany(
            "INSERT OR IGNORE INTO inbox_capture_routes VALUES (?,?)", merged_items
        )
        items = merged_items
        connection.execute("""CREATE TABLE IF NOT EXISTS event_recipients (
            event_id INTEGER NOT NULL, recipient TEXT NOT NULL,
            routing_type TEXT NOT NULL CHECK(routing_type IN ('DIRECT','BROADCAST','RESUME')),
            PRIMARY KEY(event_id, recipient))""")
        # Triggers capture both inserts and approval transitions in the same
        # transaction as the event. No unapproved event enters the outbox.
        eligibility = CAPTURE_ELIGIBILITY
        normalize = f"""INSERT INTO event_recipients(event_id,recipient,routing_type)
            SELECT NEW.event_id,r.recipient,
                CASE WHEN json_type(NEW.payload,'$.resume') NOT IN ('null')
                          AND json_type(NEW.payload,'$.resume') IS NOT NULL THEN 'RESUME'
                     ELSE 'DIRECT' END
            FROM inbox_capture_routes r WHERE {eligibility}
            ON CONFLICT(event_id,recipient) DO NOTHING;"""
        select = f"""INSERT INTO inbox_outbox(event_id,recipient,envelope_json)
            SELECT NEW.event_id, r.recipient,
                json_object('event_id',NEW.event_id,'topic',NEW.topic,
                            'producer_id',NEW.producer_id,'timestamp',NEW.timestamp,
                            'schema_version',NEW.schema_version,'idempotency_key',{idempotency_expr},
                            'signed_idempotency_key',{signed_key_expr},'causation_id',NEW.causation_id,
                            'trace_id',NEW.trace_id,'span_id',NEW.span_id,
                            'parent_span_id',NEW.parent_span_id,
                            'identity_envelope',CASE WHEN json_valid(NEW.identity_envelope) THEN json(NEW.identity_envelope) ELSE NULL END,
                            'verification_status',NEW.verification_status,
                            'payload',json(NEW.payload))
            FROM inbox_capture_routes r JOIN event_recipients recipients
              ON recipients.event_id=NEW.event_id AND recipients.recipient=r.recipient
            WHERE {eligibility}
            ON CONFLICT(event_id,recipient) DO NOTHING;"""
        # Replace prior prototype triggers so reinstalling cannot retain the
        # old, unauthenticated capture policy.
        connection.execute("DROP TRIGGER IF EXISTS inbox_capture_insert")
        connection.execute("DROP TRIGGER IF EXISTS inbox_capture_approval")
        connection.execute(
            f"CREATE TRIGGER IF NOT EXISTS inbox_capture_insert AFTER INSERT ON events BEGIN {normalize} {select} END"
        )
        connection.execute(
            f"CREATE TRIGGER IF NOT EXISTS inbox_capture_approval AFTER UPDATE OF status ON events WHEN OLD.status='PENDING_APPROVAL' AND NEW.status='PUBLISHED' BEGIN {normalize} {select} END"
        )
        # Do not prune an event before its durable inbox insertion. This guard
        # deliberately fails the whole prune transaction rather than lose work.
        connection.execute("DROP TRIGGER IF EXISTS inbox_capture_retain")
        connection.execute("""CREATE TRIGGER IF NOT EXISTS inbox_capture_retain
            BEFORE DELETE ON events WHEN EXISTS (
                SELECT 1 FROM inbox_outbox WHERE event_id=OLD.event_id AND state='PENDING')
            BEGIN SELECT RAISE(ABORT,'inbox_outbox_pending'); END""")
        _routing_indexes(connection)
        if watermark_out is not None or cutover_key is not None or before_commit is not None:
            current_watermark = _issued_event_watermark(connection)
            if cutover_key is not None:
                connection.execute("CREATE TABLE IF NOT EXISTS inbox_cutover_pending (recipient TEXT NOT NULL, sender TEXT NOT NULL, inbox TEXT NOT NULL, source_event_id INTEGER NOT NULL, PRIMARY KEY(recipient, sender, inbox))")
                connection.execute("INSERT OR IGNORE INTO inbox_cutover_pending VALUES (?,?,?,?)", (*cutover_key, current_watermark))
                current_watermark = connection.execute("SELECT source_event_id FROM inbox_cutover_pending WHERE recipient=? AND sender=? AND inbox=?", cutover_key).fetchone()[0]
        if watermark_out is not None:
            watermark_out["source_event_id"] = current_watermark
            watermark_out["routes"] = len(items)
        if before_commit is not None:
            before_commit(connection, current_watermark, items)
        _commit(connection)
    except BaseException:
        _rollback(connection)
        raise


def _validate_source_workspace(connection: sqlite3.Connection, workspace: Path) -> Path:
    workspace = Path(workspace).resolve()
    expected = (workspace / ".agentbus" / "events.db").resolve()
    source = next((row[2] for row in connection.execute("PRAGMA database_list")
                   if row[1] == "main"), "")
    if (not source or not expected.is_relative_to(workspace)
            or Path(source).resolve() != expected):
        raise ValueError("source connection does not belong to the selected workspace")
    return workspace


def _artifact_set_matches(envelope: dict, artifacts: list[dict]) -> bool:
    from agentbus.identity import IdentityError, artifact_digests

    try:
        actual = artifact_digests(artifacts)
    except (IdentityError, UnicodeError, TypeError, AttributeError):
        return False
    identity = envelope.get("identity_envelope")
    if identity is None:
        # Retained legacy captures have no authenticated artifact declaration.
        # Do not mistake an unsigned metadata field for a signed digest.
        return True
    # Publication authenticated identity_envelope.signed. Compare the entire
    # representation (name, type, UTF-8 size and hash), not mutable row metadata.
    signed = identity.get("signed") if isinstance(identity, dict) else None
    return isinstance(signed, dict) and signed.get("artifact_digests") == actual


def _handoff_identity_missing(envelope: dict) -> bool:
    if envelope.get("topic") != "okf/handoff":
        return False
    identity = envelope.get("identity_envelope")
    return (
        envelope.get("verification_status") != "verified"
        or not isinstance(identity, dict)
        or not isinstance(identity.get("signed"), dict)
        or not isinstance(identity.get("signature"), str)
    )


def _handoff_payload_matches_signature(envelope: dict) -> bool:
    """Bind a retained handoff payload to the payload its identity signed.

    Artifacts are signed separately as digests and hydrated from the source
    at routing time, so they are excluded here and checked by the artifact set.
    """
    if envelope.get("topic") != "okf/handoff":
        return True
    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        return False
    signed = envelope["identity_envelope"]["signed"]
    try:
        return canonical_json(signed.get("payload")) == canonical_json(
            {key: value for key, value in payload.items() if key != "artifacts"}
        )
    except (TypeError, ValueError, RecursionError):
        return False


def _source_timed_out(connection: sqlite3.Connection, event_id: int, recipient: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM events WHERE event_id=? AND status='TIMEOUT_FAILED' "
        "UNION ALL SELECT 1 FROM inbox_outbox_terminal WHERE event_id=? AND recipient=? LIMIT 1",
        (event_id, event_id, recipient),
    ).fetchone() is not None


def _clear_wait_retry(connection: sqlite3.Connection, event_id: int, recipient: str) -> None:
    if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_wait_retries'").fetchone():
        connection.execute("DELETE FROM inbox_outbox_wait_retries WHERE event_id=? AND recipient=?", (event_id, recipient))


def _quarantine_delivery(
    connection: sqlite3.Connection, event_id: int, recipient: str,
    original: str, canonical: str, digest: str, reason: str,
) -> bool:
    connection.execute("BEGIN IMMEDIATE")
    try:
        cursor = connection.execute(
            "UPDATE inbox_outbox SET state='QUARANTINED_DETACHED' "
            "WHERE event_id=? AND recipient=? AND envelope_json=? AND state='PENDING'",
            (event_id, recipient, original),
        )
        if cursor.rowcount == 1:
            _clear_wait_retry(connection, event_id, recipient)
            connection.execute("DELETE FROM inbox_outbox_backpressure WHERE event_id=? AND recipient=?", (event_id, recipient))
            connection.execute(
                "INSERT OR REPLACE INTO inbox_outbox_quarantine "
                "(event_id,recipient,envelope_json,envelope_digest,resolution) "
                "VALUES (?,?,?,?,'OPEN')",
                (event_id, recipient, canonical, digest),
            )
            connection.execute(
                "INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) "
                "VALUES(?,?,'router','quarantine',?)", (event_id, recipient, reason),
            )
        _commit(connection)
        return cursor.rowcount == 1
    except BaseException:
        _rollback(connection)
        raise


def route_pending(
    connection: sqlite3.Connection, inbox_path: Path, *, limit: int = 100,
    high_water_mark: int = 100, workspace: Path, reclaim_expired: bool = False,
    event_id: int | None = None, recipient: str | None = None,
) -> int:
    """Route one page while serializing routers for the workspace.

    A concurrent router receives a nonblocking lock error and may retry.
    """
    with source_operation(connection, workspace, nonblocking=True):
        return _route_owned_source(connection, inbox_path, limit=limit,
                                   high_water_mark=high_water_mark, workspace=workspace, reclaim_expired=reclaim_expired, event_id=event_id, recipient=recipient)


def _route_owned_source(connection, inbox_path, *, limit, high_water_mark, workspace, reclaim_expired, event_id, recipient):
    from agentbus.restore_lock import _lock

    workspace = _validate_source_workspace(connection, workspace)
    directory = workspace / ".agentbus"
    directory.mkdir(parents=True, exist_ok=True)
    fd = os.open(directory / "outbox_router.lock", os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unsafe outbox router lock")
        _lock(fd, exclusive=True)
        return _route_pending_locked(connection, inbox_path, limit=limit,
                                     high_water_mark=high_water_mark, workspace=workspace, reclaim_expired=reclaim_expired, event_id=event_id, recipient=recipient)
    finally:
        os.close(fd)


def _require_operational_inbox(inbox: TaskInbox) -> None:
    if inbox._conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_shadow_mode'"
    ).fetchone():
        raise ValueError("delivery to a shadow inbox is disabled")


def _bind_delivery_destination(
    connection: sqlite3.Connection, event_id: int, recipient: str, inbox_path: Path,
) -> bool:
    """Commit retry intent and return whether this attempt created the binding."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        created = _bind_delivery_destination_transaction(connection, event_id, recipient, inbox_path)
        _commit(connection)
        return created
    except BaseException:
        _rollback(connection)
        raise


def _bind_delivery_destination_transaction(
    connection: sqlite3.Connection, event_id: int, recipient: str, inbox_path: Path,
) -> bool:
    """Bind under the caller's source writer reservation, without committing."""
    connection.execute(
        "CREATE TABLE IF NOT EXISTS inbox_outbox_destinations ("
        "event_id INTEGER NOT NULL, recipient TEXT NOT NULL, inbox_path TEXT NOT NULL, "
        "PRIMARY KEY(event_id,recipient))"
    )
    created = connection.execute(
        "INSERT OR IGNORE INTO inbox_outbox_destinations VALUES(?,?,?)",
        (event_id, recipient, str(inbox_path)),
    ).rowcount == 1
    if connection.execute(
        "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
        (event_id, recipient),
    ).fetchone()[0] != str(inbox_path):
        raise DeliveryDestinationConflict("delivery is already bound to a different inbox")
    return created


def _record_destination_conflict(connection: sqlite3.Connection, event_id: int, recipient: str) -> None:
    _record_destination_conflicts(connection, [(event_id, recipient)])


def _record_destination_conflicts(connection: sqlite3.Connection, keys: Iterable[tuple[int, str]]) -> None:
    connection.execute("BEGIN IMMEDIATE")
    try:
        connection.execute(
            "CREATE INDEX IF NOT EXISTS inbox_outbox_audit_key "
            "ON inbox_outbox_audit(event_id,recipient,operation)"
        )
        connection.executemany(
            "INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) "
            "SELECT ?,?,'router','destination_conflict','delivery is bound to a different inbox' "
            "WHERE NOT EXISTS(SELECT 1 FROM inbox_outbox_audit "
            "WHERE event_id=? AND recipient=? AND operation='destination_conflict')",
            [(event_id, recipient, event_id, recipient) for event_id, recipient in keys],
        )
        _commit(connection)
    except BaseException:
        _rollback(connection)
        raise


def _payload_resume(envelope: object) -> object:
    payload = envelope.get("payload") if isinstance(envelope, dict) else None
    return payload.get("resume") if isinstance(payload, dict) else None


def _resume_wait_inbox(wait, workspace: Path) -> Path | None:
    """Return the inbox a task-inbox wait requires, or None if any inbox may take it.

    Raises ValueError for a missing, symlinked, or out-of-workspace inbox hint.
    """
    hint = wait.intake_hint if isinstance(wait.intake_hint, dict) else {}
    if hint.get("mode") != "task_inbox":
        return None
    raw_hint = hint.get("inbox_path")
    if not isinstance(raw_hint, str) or not raw_hint:
        raise ValueError("invalid resume inbox")
    raw_path = Path(raw_hint)
    joined = raw_path if raw_path.is_absolute() else workspace / raw_path
    from agentbus.restore_lock import require_inbox_workspace

    try:
        # lstat reports ELOOP for an intermediate symlink loop even on Python
        # versions whose non-strict Path.resolve() silently preserves it.
        try:
            info = joined.lstat()
        except FileNotFoundError:
            info = None
        configured = joined.parent.resolve() / joined.name
        if ((info is not None and not stat.S_ISREG(info.st_mode))
                or not configured.is_relative_to(workspace.resolve())):
            raise ValueError("invalid resume inbox")
        require_inbox_workspace(configured, workspace)
    except (OSError, RuntimeError) as exc:
        raise ValueError("invalid resume inbox") from exc
    return configured


_CONFLICT_SCAN_MIN = 64


def _audit_destination_conflicts(
    connection: sqlite3.Connection, destination: Path, workspace: Path, *,
    limit: int, has_recipients: bool,
) -> tuple[int, str] | None:
    """Audit pending deliveries this router cannot take because another inbox holds them.

    Page selection excludes rows bound to other inboxes before applying LIMIT,
    so routing never reaches their bind conflict. A RESUME bound to the inbox
    its wait requires is a valid reservation, not a conflict. Bindings outlive
    delivery, so each call scans a bounded, wrapping window of them. Returns
    the cursor to persist, or None when the window covered every binding.
    """
    from agentbus.runner.wait_store import WaitStore

    tables = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name IN ('inbox_outbox_destinations','inbox_outbox_audit','inbox_outbox_conflict_cursor_by_inbox')"
    )}
    if len(tables) != 3:
        return None
    budget = max(limit, _CONFLICT_SCAN_MIN)
    cursor = connection.execute(
        "SELECT event_id,recipient FROM inbox_outbox_conflict_cursor_by_inbox WHERE inbox_path=?", (str(destination),)
    ).fetchone()
    select = (
        "SELECT d.event_id,d.recipient,d.inbox_path,o.envelope_json,"
        "EXISTS(SELECT 1 FROM inbox_outbox_audit a WHERE a.event_id=d.event_id "
        "AND a.recipient=d.recipient AND a.operation='destination_conflict') "
        "FROM inbox_outbox_destinations d LEFT JOIN inbox_outbox o "
        "ON o.event_id=d.event_id AND o.recipient=d.recipient AND o.state='PENDING' "
    )
    scanned = []
    if cursor is not None:
        scanned = connection.execute(
            select + "WHERE (d.event_id,d.recipient)>(?,?) ORDER BY d.event_id,d.recipient LIMIT ?",
            (cursor[0], cursor[1], budget),
        ).fetchall()
    if len(scanned) < budget:
        wrap = "WHERE (d.event_id,d.recipient)<=(?,?) " if cursor is not None else ""
        scanned += connection.execute(
            select + wrap + "ORDER BY d.event_id,d.recipient LIMIT ?",
            (*(tuple(cursor) if cursor is not None else ()), budget - len(scanned)),
        ).fetchall()
    wait_store = WaitStore(workspace)
    conflicts: list[tuple[int, str]] = []
    for event_id, recipient, bound, envelope_json, audited in scanned:
        if envelope_json is None or bound == str(destination):
            continue
        try:
            resume = _payload_resume(json.loads(envelope_json))
        except (TypeError, ValueError, RecursionError):
            continue
        routing = connection.execute(
            "SELECT routing_type FROM event_recipients WHERE event_id=? AND recipient=?",
            (event_id, recipient),
        ).fetchone() if has_recipients else None
        routing_type = routing[0] if routing else ("RESUME" if isinstance(resume, dict) else "DIRECT")
        if routing_type == "RESUME":
            wait_id = resume.get("wait_id") if isinstance(resume, dict) else None
            try:
                wait = wait_store.load_checked(wait_id) if isinstance(wait_id, str) else None
                required = _resume_wait_inbox(wait, workspace) if wait is not None else None
            except (OSError, ValueError, OverflowError, UnicodeDecodeError):
                continue
            # Missing or invalid waits are resolved by the bound inbox's router.
            if wait is None or (required is not None and str(required) == bound):
                continue
            if required == destination and _release_unrouted_binding(connection, event_id, recipient, Path(bound)):
                continue
        if not audited:
            conflicts.append((event_id, recipient))
    if conflicts:
        _record_destination_conflicts(connection, conflicts)
    if len(scanned) < budget:
        return None
    return scanned[-1][0], scanned[-1][1]


def _inbox_may_hold_receipt(inbox_path: Path, event_id: int, recipient: str) -> bool:
    try:
        os.lstat(inbox_path)
    except (FileNotFoundError, NotADirectoryError):
        # A previously committed receipt may be temporarily unavailable along
        # with its database. Absence is not evidence that enqueue never ran.
        return True
    except (OSError, ValueError):
        return True
    try:
        with closing(sqlite3.connect(f"{inbox_path.as_uri()}?mode=ro", uri=True, timeout=0)) as reader:
            for table in ("task_inbox", "task_restore_completions"):
                if reader.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    if reader.execute(f"SELECT 1 FROM {table} WHERE event_id=? AND recipient=?", (event_id, recipient)).fetchone():
                        return True
            return False
    except sqlite3.Error:
        return True


def _release_unrouted_binding(
    connection: sqlite3.Connection, event_id: int, recipient: str, inbox_path: Path,
) -> bool:
    """Drop a newly created binding after a failed route if its inbox holds no receipt.

    Any doubt keeps the binding: an interrupted ACK may follow a committed enqueue.
    Holding the source writer excludes a router between its enqueue and ACK.
    """
    connection.execute("BEGIN IMMEDIATE")
    try:
        if _inbox_may_hold_receipt(inbox_path, event_id, recipient):
            _rollback(connection)
            return False
        deleted = connection.execute(
            "DELETE FROM inbox_outbox_destinations WHERE event_id=? AND recipient=? AND inbox_path=? "
            "AND EXISTS(SELECT 1 FROM inbox_outbox o WHERE o.event_id=? AND o.recipient=? "
            "AND o.state='PENDING')",
            (event_id, recipient, str(inbox_path), event_id, recipient),
        ).rowcount
        _commit(connection)
        return deleted == 1
    except BaseException:
        _rollback(connection)
        raise


def _recipient_candidates(
    connection: sqlite3.Connection, recipient: str, limit: int, destination: str,
) -> Iterator[tuple]:
    paused = connection.execute(
        "SELECT prior.event_id FROM inbox_outbox_backpressure prior "
        "JOIN inbox_outbox o ON o.event_id=prior.event_id AND o.recipient=prior.recipient "
        "LEFT JOIN inbox_outbox_destinations d ON d.event_id=o.event_id AND d.recipient=o.recipient "
        "WHERE prior.recipient=? AND o.state='PENDING' AND (d.inbox_path IS NULL OR d.inbox_path=?) "
        "ORDER BY prior.event_id LIMIT 1",
        (recipient, destination),
    ).fetchone()
    cutoff = paused[0] if paused else None
    columns = "o.event_id,o.recipient,o.envelope_json,e.status,p.is_timeout "
    with ExitStack() as stack:
        def streams(flag, minimum):
            cursors = []
            for table in ("bound", "unbound"):
                name = "inbox_outbox_" + table + "_pending"
                index = f" INDEXED BY {name}_{flag}" if flag else ""
                conditions = "p.recipient=?"
                params = [recipient]
                if table == "bound":
                    conditions += " AND p.inbox_path=?"
                    params.append(destination)
                if minimum is not None:
                    conditions += " AND p.event_id>=?"
                    params.append(minimum)
                if flag:
                    conditions += f" AND p.{flag}=1"
                sql = ("SELECT " + columns + f"FROM {name} p{index} CROSS JOIN inbox_outbox o "
                       "LEFT JOIN events e ON e.event_id=o.event_id WHERE " + conditions
                       + " AND o.event_id=p.event_id AND o.recipient=p.recipient ORDER BY p.event_id LIMIT ?")
                cursors.append(stack.enter_context(closing(connection.execute(sql, (*params, limit)))))
            return merge(*cursors, key=lambda row: row[0])

        priority_ids = set()
        if cutoff is not None:
            for row in merge(streams("is_control", cutoff), streams("is_timeout", cutoff), key=lambda row: row[0]):
                if row[0] not in priority_ids:
                    priority_ids.add(row[0])
                    yield (*row, True)
        for row in streams(None, None):
            if row[0] not in priority_ids:
                yield (*row, cutoff is not None and row[0] >= cutoff)


def _pending_page(
    connection: sqlite3.Connection, last_recipient: str, limit: int, destination: str,
) -> list[tuple]:
    # Seek distinct recipients through the pending recipient index. GROUP BY
    # or DISTINCT would still visit every pending row of a saturated recipient.
    recipients = []
    for comparison in (">", "<="):
        previous = None
        while len(recipients) < limit:
            candidates = []
            for table in ("bound", "unbound"):
                sql = f"SELECT recipient FROM inbox_outbox_{table}_pending WHERE recipient{comparison}?"
                parameters = [previous if comparison == ">" and previous is not None else last_recipient]
                if table == "bound":
                    sql += " AND inbox_path=?"
                    parameters.append(destination)
                if comparison == "<=" and previous is not None:
                    sql += " AND recipient>?"
                    parameters.append(previous)
                candidate = connection.execute(sql + " ORDER BY recipient LIMIT 1", parameters).fetchone()
                if candidate:
                    candidates.append(candidate[0])
            row = (min(candidates),) if candidates else None
            if row is None:
                break
            previous = row[0]
            recipients.append(previous)
    streams = [_recipient_candidates(connection, recipient, limit, destination) for recipient in recipients]
    remaining = deque(streams)
    rows = []
    try:
        while remaining and len(rows) < limit:
            stream = remaining.popleft()
            row = next(stream, None)
            if row is not None:
                rows.append(row)
                remaining.append(stream)
        return rows
    finally:
        # Finish every read statement before committing the snapshot.
        for stream in streams:
            stream.close()


def _route_pending_locked(
    connection: sqlite3.Connection, inbox_path: Path, *, limit: int,
    high_water_mark: int, workspace: Path, reclaim_expired: bool, event_id: int | None, recipient: str | None,
) -> int:
    """Copy a bounded page; acknowledge the source after inbox commit."""
    if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    if isinstance(high_water_mark, bool) or not isinstance(high_water_mark, int) or high_water_mark < 1:
        raise ValueError("high_water_mark must be a positive integer")
    if connection.in_transaction:
        raise ValueError("router requires no active source transaction")
    targeted_event = event_id is not None
    advance_page_cursor = event_id is None and recipient is None
    mode = connection.execute("PRAGMA journal_mode").fetchone()[0].lower()
    require_safe_sqlite(journal_mode=mode)
    if mode in {"memory", "off"}:
        raise ValueError("routing requires durable source journaling; reopen the source")
    # The destination reservation must survive any power loss that preserves
    # the subsequent FULL inbox commit, including for raw SQLite callers.
    connection.execute("PRAGMA synchronous=EXTRA")
    # Persist a round-robin cursor so a small page cannot repeatedly choose a
    # saturated recipient ahead of other paused recipients.
    connection.execute("CREATE TABLE IF NOT EXISTS inbox_outbox_router_cursor "
                       "(singleton INTEGER PRIMARY KEY CHECK(singleton=1), recipient TEXT NOT NULL)")
    connection.execute("CREATE TABLE IF NOT EXISTS inbox_outbox_router_cursor_by_inbox "
                       "(inbox_path TEXT PRIMARY KEY, recipient TEXT NOT NULL)")
    connection.execute("CREATE TABLE IF NOT EXISTS inbox_outbox_conflict_cursor_by_inbox "
                       "(inbox_path TEXT PRIMARY KEY, event_id INTEGER NOT NULL, recipient TEXT NOT NULL)")
    _routing_indexes(connection)
    _commit(connection)
    # Snapshot rows and artifacts together before touching inbox.db.
    connection.execute("BEGIN")
    try:
        destination_key = str(inbox_path.parent.resolve() / inbox_path.name)
        row = connection.execute("SELECT recipient FROM inbox_outbox_router_cursor_by_inbox WHERE inbox_path=?", (destination_key,)).fetchone()
        last_recipient = row[0] if row else ""
        if event_id is None:
            destination = str(inbox_path.parent.resolve() / inbox_path.name)
            if recipient is None:
                rows = _pending_page(connection, last_recipient, limit, destination)
            else:
                with closing(_recipient_candidates(connection, recipient, limit, destination)) as candidates:
                    rows = list(islice(candidates, limit))
        else:
            rows = connection.execute(
                "SELECT o.event_id,o.recipient,o.envelope_json,e.status,"
                "EXISTS(SELECT 1 FROM inbox_outbox_timeout_pending t "
                "WHERE t.event_id=o.event_id AND t.recipient=o.recipient),0 "
                "FROM inbox_outbox o LEFT JOIN events e ON e.event_id=o.event_id "
                "WHERE o.event_id=? AND (? IS NULL OR o.recipient=?) AND o.state='PENDING' AND NOT EXISTS "
                "(SELECT 1 FROM inbox_outbox_destinations d WHERE d.event_id=o.event_id "
                "AND d.recipient=o.recipient AND d.inbox_path!=?) LIMIT ?",
                (event_id, recipient, recipient, str(inbox_path.parent.resolve() / inbox_path.name), limit),
            ).fetchall()
        snapshot = []
        for event_id, recipient, envelope_json, event_status, retained_timeout, paused in rows:
            artifact_rows = connection.execute(
                "SELECT type,name,content_blob FROM artifacts WHERE event_id=? ORDER BY id",
                (event_id,),
            ).fetchall()
            snapshot.append((event_id, recipient, envelope_json, event_status, retained_timeout, paused, artifact_rows))
        _commit(connection)
    except BaseException:
        _rollback(connection)
        raise
    prepared = []
    for event_id, recipient, envelope_json, event_status, retained_timeout, paused, artifact_rows in snapshot:
        envelope = json.loads(envelope_json)
        # A detached, pruned event retains its artifacts in the envelope.
        # While the source exists, even an empty table result is authoritative
        # so a deleted row cannot hide behind an older embedded copy.
        payload = envelope.get("payload")
        artifacts = [
            {"type": row[0], "name": row[1], "content": row[2]}
            for row in artifact_rows
        ] if event_status is not None else (
            payload.get("artifacts", []) if isinstance(payload, dict) else []
        )
        valid_artifacts = _artifact_set_matches(envelope, artifacts)
        if not isinstance(payload, dict):
            # A non-object payload has nowhere to carry source artifacts.
            valid_artifacts = valid_artifacts and not artifacts
        elif valid_artifacts and artifacts:
            payload["artifacts"] = artifacts
        elif valid_artifacts:
            payload.pop("artifacts", None)
        prepared.append((event_id, recipient, envelope_json, envelope, event_status, retained_timeout, paused, valid_artifacts))
    delivered = 0
    conflicts: list[tuple[int, str]] = []
    blocked_recipients: set[str] = set()
    last_recipient = None
    conflict_cursor = None
    with TaskInbox(inbox_path, workspace=workspace) as inbox:
        _require_operational_inbox(inbox)
        destination = inbox.path
        if reclaim_expired:
            for claim in inbox.list_expired(limit=limit):
                if not inbox.requeue_expired(claim, actor="router", safe_reclaim=True):
                    inbox.quarantine_expired(
                        claim, actor="router", skip_checkpoint=True,
                        reason="delivered claim lease expired; outcome unknown",
                    )
        _reconcile_delivered_timeouts(connection, inbox, limit)
        has_recipients = bool(connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_recipients'"
        ).fetchone())
        conflict_cursor = _audit_destination_conflicts(connection, destination, workspace,
                                                       limit=limit, has_recipients=has_recipients)
        for event_id, recipient, envelope_json, envelope, event_status, retained_timeout, paused, valid_artifacts in prepared:
            last_recipient = recipient
            topic = envelope.get("topic", "")
            control = (isinstance(topic, str) and (
                topic.startswith("sys/") or topic in ("okf/approval", "okf/dead-letter")
            )) or envelope.get("status") == "TIMEOUT_FAILED"
            exempt = control or retained_timeout or event_status == "TIMEOUT_FAILED"
            if recipient in blocked_recipients and not exempt:
                continue
            if targeted_event and not exempt and connection.execute(
                "SELECT 1 FROM inbox_outbox_backpressure p "
                "JOIN inbox_outbox o ON o.event_id=p.event_id AND o.recipient=p.recipient "
                "LEFT JOIN inbox_outbox_destinations d ON d.event_id=o.event_id AND d.recipient=o.recipient "
                "WHERE p.recipient=? AND p.event_id<? AND o.state='PENDING' "
                "AND (d.inbox_path IS NULL OR d.inbox_path=?) LIMIT 1",
                (recipient, event_id, str(destination)),
            ).fetchone():
                continue
            canonical = json.dumps(
                envelope,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            if _handoff_identity_missing(envelope):
                _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                     canonical, digest, "missing_verified_identity_envelope")
                continue
            if not _handoff_payload_matches_signature(envelope):
                _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                     canonical, digest, "signed_payload_mismatch")
                continue
            if not valid_artifacts:
                _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                     canonical, digest, "artifact_digest_mismatch")
                continue
            target_runner = None
            routing = (connection.execute(
                "SELECT routing_type FROM event_recipients WHERE event_id=? AND recipient=?",
                (event_id, recipient),
            ).fetchone() if has_recipients else None)
            resume = _payload_resume(envelope)
            routing_type = routing[0] if routing else (
                "RESUME" if isinstance(resume, dict) else "DIRECT"
            )
            if routing_type == "RESUME":
                from agentbus.runner.wait_store import WaitStore

                wait_id = resume.get("wait_id") if isinstance(resume, dict) else None
                if not isinstance(wait_id, str) or not wait_id:
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "missing_resume_wait_id")
                    continue
                wait_store = WaitStore(workspace)
                try:
                    wait_store.path_for(wait_id)
                except ValueError:
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "invalid_resume_wait_id")
                    continue
                try:
                    wait = wait_store.load_checked(wait_id)
                except (OSError, ValueError, OverflowError, UnicodeDecodeError):
                    wait = None
                recover_receipt = wait is None
                if wait is not None:
                    invalid_hint = False
                    try:
                        hinted_inbox = _resume_wait_inbox(wait, workspace)
                    except ValueError:
                        hinted_inbox = None
                        invalid_hint = True
                    recover_receipt = (
                        (invalid_hint or (hinted_inbox is not None and hinted_inbox != destination))
                        and wait.producer_id == recipient
                        and ("origin_event_id" not in resume or (
                            type(resume["origin_event_id"]) is int and resume["origin_event_id"] == wait.origin_event_id))
                        and ("chain_key" not in resume or resume["chain_key"] == wait.chain_key)
                        and isinstance(wait.runner_id or recipient, str)
                        and bool((wait.runner_id or recipient).strip())
                        and len(wait.runner_id or recipient) <= 500
                    )
                if recover_receipt:
                    # A committed inbox write can outlive its source ACK. Recover
                    # it before applying a changed destination or missing-wait retry.
                    connection.execute("BEGIN IMMEDIATE")
                    try:
                        bound = connection.execute(
                            "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
                            (event_id, recipient),
                        ).fetchone()
                        receipt = inbox._conn.execute(
                            "SELECT envelope_json,target_runner,delivery_target_runner FROM task_inbox WHERE event_id=? AND recipient=?",
                            (event_id, recipient),
                        ).fetchone() if bound and bound[0] == str(destination) else None
                        timed_out = _source_timed_out(connection, event_id, recipient) and not control
                        expired_canonical = json.dumps(
                            {**envelope, "status": "TIMEOUT_FAILED", "sla_status": "TIMEOUT_FAILED"},
                            sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
                        ) if timed_out else None
                        if receipt is not None and receipt[0] in (canonical, expired_canonical):
                            if wait is not None and receipt[1] is None and receipt[2] is None:
                                # Replays of legacy untargeted resume receipts must
                                # retain the original wait runner binding.
                                inbox.enqueue(event_id, recipient, json.loads(receipt[0]),
                                              target_runner=wait.runner_id or recipient)
                            if timed_out:
                                inbox.cancel_source_timeout(event_id, recipient)
                            receipt_digest = hashlib.sha256(receipt[0].encode("utf-8")).hexdigest()
                            cursor = connection.execute(
                                "UPDATE inbox_outbox SET state='DELIVERED',envelope_json=?,envelope_digest=? "
                                "WHERE event_id=? AND recipient=? AND envelope_json=? AND state='PENDING'",
                                (receipt[0], receipt_digest, event_id, recipient, envelope_json),
                            )
                            if cursor.rowcount:
                                _clear_wait_retry(connection, event_id, recipient)
                                connection.execute("DELETE FROM inbox_outbox_backpressure WHERE event_id=? AND recipient=?",
                                                   (event_id, recipient))
                            _commit(connection)
                            delivered += cursor.rowcount
                            continue
                        _rollback(connection)
                    except BaseException:
                        _rollback(connection)
                        raise
                if wait is None:
                    # Bounded wait-lookup retry budget (MAX=3 router passes) so temporary wait
                    # write/load failures can recover without permanently starving recipient rows.
                    MAX_RESUME_WAIT_LOOKUP_ATTEMPTS = 3
                    connection.execute("BEGIN IMMEDIATE")
                    try:
                        connection.execute(
                            "CREATE TABLE IF NOT EXISTS inbox_outbox_wait_retries ("
                            "event_id INTEGER NOT NULL, recipient TEXT NOT NULL, "
                            "attempts INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(event_id, recipient))"
                        )
                        connection.execute(
                            "INSERT INTO inbox_outbox_wait_retries(event_id,recipient,attempts) "
                            "VALUES(?,?,1) ON CONFLICT(event_id,recipient) "
                            "DO UPDATE SET attempts=attempts+1",
                            (event_id, recipient),
                        )
                        attempts = connection.execute(
                            "SELECT attempts FROM inbox_outbox_wait_retries WHERE event_id=? AND recipient=?",
                            (event_id, recipient),
                        ).fetchone()[0]
                        _commit(connection)
                    except BaseException:
                        _rollback(connection)
                        raise
                    if attempts >= MAX_RESUME_WAIT_LOOKUP_ATTEMPTS:
                        _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                             canonical, digest, "missing_resume_wait")
                    continue
                if wait.producer_id != recipient:
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "resume_wait_recipient_mismatch")
                    continue
                if (("origin_event_id" in resume and (type(resume["origin_event_id"]) is not int
                                                       or resume["origin_event_id"] != wait.origin_event_id))
                        or ("chain_key" in resume and resume["chain_key"] != wait.chain_key)):
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "resume_wait_identity_mismatch")
                    continue
                try:
                    configured_dest = _resume_wait_inbox(wait, workspace)
                except ValueError:
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "invalid_resume_inbox")
                    continue
                if configured_dest is not None and configured_dest != destination:
                    # Reserve the wait's inbox so later pages for other inboxes
                    # exclude this row before LIMIT instead of reselecting it.
                    try:
                        _bind_delivery_destination(connection, event_id, recipient, configured_dest)
                    except DeliveryDestinationConflict:
                        bound = connection.execute(
                            "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
                            (event_id, recipient),
                        ).fetchone()
                        try:
                            if bound and _release_unrouted_binding(connection, event_id, recipient, Path(bound[0])):
                                _bind_delivery_destination(connection, event_id, recipient, configured_dest)
                            else:
                                _record_destination_conflict(connection, event_id, recipient)
                        except DeliveryDestinationConflict:
                            _record_destination_conflict(connection, event_id, recipient)
                    continue
                target_runner = wait.runner_id or recipient
                if not isinstance(target_runner, str) or not target_runner.strip() or len(target_runner) > 500:
                    _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                         canonical, digest, "invalid_target_runner")
                    continue
            try:
                # The snapshot's SLA status may already be stale. Hold the
                # source writer reservation through inbox commit and ACK, so a
                # committed timeout cannot race this last eligibility decision.
                while True:
                    created_binding = _bind_delivery_destination(connection, event_id, recipient, destination)
                    connection.execute("BEGIN IMMEDIATE")
                    bound = connection.execute(
                        "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
                        (event_id, recipient),
                    ).fetchone()
                    if bound is not None:
                        if bound[0] != str(destination):
                            raise DeliveryDestinationConflict("delivery is already bound to a different inbox")
                        break
                    # Another router can definitively refuse and remove its
                    # new intent between our commit and writer acquisition.
                    # Recommit intent before any inbox write, never just insert
                    # it into the still-uncommitted ACK transaction.
                    _rollback(connection)
                current = connection.execute(
                    "SELECT 1 FROM inbox_outbox WHERE event_id=? AND recipient=? "
                    "AND envelope_json=? AND state='PENDING'",
                    (event_id, recipient, envelope_json),
                ).fetchone()
                if current is None:
                    if created_binding and not inbox._conn.execute(
                        "SELECT 1 FROM task_inbox WHERE event_id=? AND recipient=?",
                        (event_id, recipient),
                    ).fetchone():
                        connection.execute(
                            "DELETE FROM inbox_outbox_destinations WHERE event_id=? "
                            "AND recipient=? AND inbox_path=?",
                            (event_id, recipient, str(destination)),
                        )
                    _commit(connection)
                    continue
                expired = _source_timed_out(connection, event_id, recipient) and not control
                exempt = control or expired
                task_id = inbox.enqueue(
                    event_id, recipient, envelope, max_depth=None if exempt else high_water_mark,
                    expired=expired, target_runner=target_runner,
                )
                if task_id is None:
                    blocked_recipients.add(recipient)
                    try:
                        if created_binding:
                            # None proves there is no receipt. Exceptions may
                            # follow a committed inbox write and never undo intent.
                            connection.execute(
                                "DELETE FROM inbox_outbox_destinations "
                                "WHERE event_id=? AND recipient=? AND inbox_path=?",
                                (event_id, recipient, str(destination)),
                            )
                        connection.execute(
                            "INSERT OR IGNORE INTO inbox_outbox_backpressure VALUES (?,?,'BACKPRESSURE_PAUSED')",
                            (event_id, recipient),
                        )
                        _commit(connection)
                    except BaseException:
                        _rollback(connection)
                        raise
                    continue
            except InboxConflict:
                _rollback(connection)
                if _quarantine_delivery(connection, event_id, recipient, envelope_json,
                                        canonical, digest, "conflicting immutable content"):
                    conflicts.append((event_id, recipient))
                continue
            except DeliveryDestinationConflict:
                _rollback(connection)
                # Never erase/rebind an intent whose inbox commit may already
                # exist. Audit it and rotate past this recipient instead of
                # starving unrelated recipients on every page.
                _record_destination_conflict(connection, event_id, recipient)
                blocked_recipients.add(recipient)
                continue
            except BaseException:
                _rollback(connection)
                raise
            # If this fails, retry inserts the same stable key; no source row is
            # acknowledged until the inbox transaction has committed.
            try:
                # Replay can encounter already active or completed work. ACK
                # the actual immutable inbox receipt, not a fabricated timeout
                # envelope that enqueue deliberately did not install.
                canonical = inbox._conn.execute(
                    "SELECT envelope_json FROM task_inbox WHERE task_id=?", (task_id,),
                ).fetchone()[0]
                digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
                cursor = connection.execute(
                    "UPDATE inbox_outbox SET state='DELIVERED',envelope_json=?,envelope_digest=? "
                    "WHERE event_id=? AND recipient=? "
                    "AND envelope_json=? AND state='PENDING'",
                    (canonical, digest, event_id, recipient, envelope_json),
                )
                if cursor.rowcount:
                    _clear_wait_retry(connection, event_id, recipient)
                    connection.execute("DELETE FROM inbox_outbox_backpressure WHERE event_id=? AND recipient=?", (event_id, recipient))
                    if expired:
                        connection.execute(
                            "INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) "
                            "VALUES(?,?,'router','timeout_expired','source SLA expired before delivery')",
                            (event_id, recipient),
                        )
                _commit(connection)
                delivered += cursor.rowcount
            except BaseException:
                _rollback(connection)
                raise
    if last_recipient is not None or conflict_cursor is not None:
        try:
            if last_recipient is not None and advance_page_cursor:
                connection.execute("INSERT INTO inbox_outbox_router_cursor_by_inbox VALUES (?,?) "
                                   "ON CONFLICT(inbox_path) DO UPDATE SET recipient=excluded.recipient",
                                   (destination_key, last_recipient))
                connection.execute("INSERT INTO inbox_outbox_router_cursor VALUES (1,?) "
                                   "ON CONFLICT(singleton) DO UPDATE SET recipient=excluded.recipient",
                                   (last_recipient,))
            if conflict_cursor is not None:
                connection.execute("INSERT INTO inbox_outbox_conflict_cursor_by_inbox VALUES (?,?,?) "
                                   "ON CONFLICT(inbox_path) DO UPDATE SET "
                                   "event_id=excluded.event_id,recipient=excluded.recipient",
                                   (str(destination), *conflict_cursor))
            _commit(connection)
        except BaseException:
            _rollback(connection)
            raise
    if conflicts:
        raise InboxConflict(
            f"{len(conflicts)} delivery conflicts quarantined: {conflicts}"
        )
    return delivered


def _validate_quarantine_body(
    body: str, digest: str, event_id: int, recipient: str, original: str,
    *, source_artifacts: list[dict] | None = None,
) -> dict:
    """Check the retained receipt, not a newly hashed replacement of it."""
    if not isinstance(body, str) or hashlib.sha256(body.encode("utf-8")).hexdigest() != digest:
        raise ValueError("quarantine digest mismatch")
    envelope = json.loads(body)
    if (not isinstance(envelope, dict) or envelope.get("event_id") != event_id
            or not isinstance(envelope.get("payload"), dict)):
        raise ValueError("quarantine immutable identity mismatch")
    if _handoff_identity_missing(envelope):
        raise ValueError("missing verified identity envelope; explicit legacy reconciliation is required")
    captured = json.loads(original) if isinstance(original, str) else None
    if (not isinstance(captured, dict) or any(
        envelope.get(key) != captured.get(key)
        for key in ("event_id", "topic", "producer_id", "schema_version",
                    "causation_id", "trace_id", "identity_envelope")
    )):
        raise ValueError("quarantine immutable identity mismatch")
    payload = envelope["payload"]
    identity = envelope.get("identity_envelope")
    if envelope.get("topic") == "okf/handoff":
        signed = identity["signed"]
        if (payload.get("to") != recipient or payload.get("from") != envelope.get("producer_id")
                or any(signed.get(key) != envelope.get(key)
                       for key in ("topic", "producer_id", "schema_version", "trace_id"))
                or signed.get("causation_id") != (
                    str(envelope["causation_id"]) if envelope.get("causation_id") is not None else None
                )
                or not _handoff_payload_matches_signature(envelope)):
            raise ValueError("quarantine immutable identity mismatch")
    if not _artifact_set_matches(envelope, payload.get("artifacts", [])):
        # A capture quarantined for absent source artifacts has no embedded
        # copy. Permit repair only from a still-live source under the caller's
        # writer reservation. Never replace a damaged retained artifact set.
        if ("artifacts" in payload or source_artifacts is None
                or not _artifact_set_matches(envelope, source_artifacts)):
            raise ValueError("artifact_digest_mismatch")
    return envelope


def _require_durable_source_journaling(connection: sqlite3.Connection, operation: str) -> None:
    mode = connection.execute("PRAGMA journal_mode").fetchone()[0].lower()
    require_safe_sqlite(journal_mode=mode)
    if mode in {"memory", "off"}:
        raise ValueError(f"{operation} requires durable source journaling; reopen the source")
    connection.execute("PRAGMA synchronous=EXTRA")


def redrive_quarantined(
    connection: sqlite3.Connection,
    event_id: int,
    recipient: str,
    *,
    actor: str,
    reason: str,
) -> bool:
    """Explicitly retry a quarantined intent after its conflict is resolved."""
    if connection.in_transaction:
        raise ValueError("redrive requires no active source transaction")
    if not actor or not reason or len(reason) > 500:
        raise ValueError("actor and a bounded reason are required")
    _require_durable_source_journaling(connection, "redrive")
    connection.execute("BEGIN IMMEDIATE")
    try:
        row = connection.execute(
            "SELECT q.envelope_json,q.envelope_digest,o.envelope_json FROM inbox_outbox_quarantine q "
            "JOIN inbox_outbox o USING(event_id,recipient) "
            "WHERE q.event_id=? AND q.recipient=? AND q.resolution='OPEN' "
            "AND o.state IN ('QUARANTINE','QUARANTINED_DETACHED') "
            "AND NOT EXISTS (SELECT 1 FROM inbox_outbox_adoption a "
            "WHERE a.event_id=q.event_id AND a.recipient=q.recipient)",
            (event_id, recipient),
        ).fetchone()
        if row is None:
            _commit(connection)
            return False
        source_artifacts = None
        if connection.execute("SELECT 1 FROM events WHERE event_id=?", (event_id,)).fetchone():
            source_artifacts = [
                {"type": artifact[0], "name": artifact[1], "content": artifact[2]}
                for artifact in connection.execute(
                    "SELECT type,name,content_blob FROM artifacts WHERE event_id=? ORDER BY id", (event_id,)
                )
            ]
        _validate_quarantine_body(
            row[0], row[1], event_id, recipient, row[2], source_artifacts=source_artifacts,
        )
        cursor = connection.execute(
            "UPDATE inbox_outbox SET state='PENDING', envelope_json=COALESCE((SELECT envelope_json FROM inbox_outbox_quarantine q WHERE q.event_id=inbox_outbox.event_id AND q.recipient=inbox_outbox.recipient),envelope_json) WHERE event_id=? AND recipient=? AND state IN ('QUARANTINE','QUARANTINED_DETACHED') AND EXISTS (SELECT 1 FROM inbox_outbox_quarantine q WHERE q.event_id=inbox_outbox.event_id AND q.recipient=inbox_outbox.recipient AND q.resolution='OPEN') AND NOT EXISTS (SELECT 1 FROM inbox_outbox_adoption a WHERE a.event_id=inbox_outbox.event_id AND a.recipient=inbox_outbox.recipient)",
            (event_id, recipient),
        )
        if cursor.rowcount:
            connection.execute(
                "INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) VALUES(?,?,?,'redrive',?)",
                (event_id, recipient, actor, reason),
            )
        _commit(connection)
        return cursor.rowcount == 1
    except BaseException:
        _rollback(connection)
        raise


def discard_quarantined(
    connection: sqlite3.Connection, event_id: int, recipient: str, *, actor: str, reason: str
) -> bool:
    """Reject an open conflict and record the decision in the source transaction."""
    if connection.in_transaction:
        raise ValueError("discard requires no active source transaction")
    if not isinstance(actor, str) or not actor.strip() or not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
        raise ValueError("actor and a bounded reason are required")
    _require_durable_source_journaling(connection, "discard")
    connection.execute("BEGIN IMMEDIATE")
    try:
        cursor = connection.execute(
            "UPDATE inbox_outbox_quarantine SET resolution='DISCARDED' "
            "WHERE event_id=? AND recipient=? AND resolution='OPEN' AND EXISTS "
            "(SELECT 1 FROM inbox_outbox o WHERE o.event_id=inbox_outbox_quarantine.event_id "
            "AND o.recipient=inbox_outbox_quarantine.recipient "
            "AND o.state IN ('QUARANTINE','QUARANTINED_DETACHED')) AND NOT EXISTS "
            "(SELECT 1 FROM inbox_outbox_adoption a WHERE a.event_id=inbox_outbox_quarantine.event_id "
            "AND a.recipient=inbox_outbox_quarantine.recipient)",
            (event_id, recipient),
        )
        if cursor.rowcount:
            connection.execute(
                "INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) "
                "VALUES(?,?,?,'discard',?)", (event_id, recipient, actor, reason),
            )
        _commit(connection)
        return cursor.rowcount == 1
    except BaseException:
        _rollback(connection)
        raise


def adopt_quarantined(
    connection: sqlite3.Connection, event_id: int, recipient: str, *,
    inbox_path: Path, actor: str, reason: str, workspace: Path,
) -> bool:
    """Adopt a conflict with a durable reservation and replayable inbox receipt.

    An interrupted adoption must be retried with the same actor, reason and
    inbox path. Only READY and QUARANTINE tasks may be replaced.
    """
    if connection.in_transaction:
        raise ValueError("adoption requires no active source transaction")
    if not isinstance(actor, str) or not actor.strip() or not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
        raise ValueError("actor and a bounded reason are required")
    workspace = _validate_source_workspace(connection, workspace)
    inbox_path = Path(inbox_path)
    _require_durable_source_journaling(connection, "adoption")
    # Opening can reject an invalid database before any receipt is possible.
    # Do not persist a reservation until that validation has succeeded.
    with TaskInbox(inbox_path, workspace=workspace) as inbox:
        _require_operational_inbox(inbox)
        return _adopt_open_inbox(connection, event_id, recipient, inbox=inbox,
                                inbox_path=inbox.path, actor=actor, reason=reason)


def _adopt_open_inbox(
    connection: sqlite3.Connection, event_id: int, recipient: str, *,
    inbox: TaskInbox, inbox_path: Path, actor: str, reason: str,
) -> bool:
    connection.execute("BEGIN IMMEDIATE")
    try:
        _ensure_terminal_capture(connection)
        _ensure_delivered_timeouts(connection)
        if "created_binding" not in {
            column[1] for column in connection.execute("PRAGMA table_info(inbox_outbox_adoption)")
        }:
            # Older reservations have unknown binding provenance. Preserve
            # their bindings rather than guessing that they are ours to undo.
            connection.execute(
                "ALTER TABLE inbox_outbox_adoption ADD COLUMN created_binding "
                "INTEGER NOT NULL DEFAULT 0 CHECK(created_binding IN (0,1))"
            )
        row = connection.execute(
            "SELECT q.envelope_json,q.envelope_digest,a.token,a.actor,a.reason,a.inbox_path,"
            "a.created_binding,o.envelope_json "
            "FROM inbox_outbox_quarantine q JOIN inbox_outbox o USING(event_id,recipient) "
            "LEFT JOIN inbox_outbox_adoption a USING(event_id,recipient) "
            "WHERE q.event_id=? AND q.recipient=? AND q.resolution='OPEN' "
            "AND o.state IN ('QUARANTINE','QUARANTINED_DETACHED')",
            (event_id, recipient),
        ).fetchone()
        if row is None:
            _commit(connection)
            return False
        bound = None
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_destinations'"
        ).fetchone():
            bound = connection.execute(
                "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
                (event_id, recipient),
            ).fetchone()
            if bound is not None and bound[0] != str(inbox_path):
                raise DeliveryDestinationConflict("adoption inbox path does not match bound delivery destination")
        body, digest, token, prior_actor, prior_reason, prior_path, created_binding, original = row
        envelope = _validate_quarantine_body(body, digest, event_id, recipient, original)
        if token is None:
            token = secrets.token_hex(16)
            created_binding = bound is None
            connection.execute(
                "INSERT INTO inbox_outbox_adoption "
                "(event_id,recipient,token,actor,reason,inbox_path,state,created_binding) "
                "VALUES (?,?,?,?,?,?,'ADOPTING',?)",
                (event_id, recipient, token, actor, reason, str(inbox_path), created_binding),
            )
        elif (actor, reason, str(inbox_path)) != (prior_actor, prior_reason, prior_path):
            raise ValueError("adoption is already reserved by a different decision")
        _bind_delivery_destination_transaction(connection, event_id, recipient, inbox_path)
        _commit(connection)
    except BaseException:
        _rollback(connection)
        raise
    class _IneligibleAdoption(ValueError):
        pass

    # Serialize retries through receipt creation and source finalization. The
    # reservation was committed first, so a crash still leaves a replay token.
    connection.execute("BEGIN IMMEDIATE")
    try:
        reservation = connection.execute(
            "SELECT token,state FROM inbox_outbox_adoption WHERE event_id=? AND recipient=?",
            (event_id, recipient),
        ).fetchone()
        if reservation is not None and reservation[0] == token and reservation[1] == "ADOPTED":
            _commit(connection)
            return False
        if reservation is None or reservation[0] != token or reservation[1] != "ADOPTING":
            raise ValueError("adoption reservation changed")
        topic = envelope.get("topic", "")
        control = (isinstance(topic, str) and (
            topic.startswith("sys/") or topic in ("okf/approval", "okf/dead-letter")
        )) or envelope.get("status") == "TIMEOUT_FAILED"
        expired = _source_timed_out(connection, event_id, recipient) and not control
        delivered_body, delivered_digest = body, digest
        if expired:
            terminal_envelope = {**envelope, "status": "TIMEOUT_FAILED", "sla_status": "TIMEOUT_FAILED"}
            delivered_body = json.dumps(terminal_envelope, sort_keys=True, separators=(",", ":"),
                                        ensure_ascii=False, allow_nan=False)
            delivered_digest = hashlib.sha256(delivered_body.encode("utf-8")).hexdigest()
        terminal = expired or envelope.get("status") == "TIMEOUT_FAILED"
        try:
            def replace() -> None:
                nonlocal delivered_body, delivered_digest
                inbox._conn.execute("CREATE TABLE IF NOT EXISTS task_adoption_receipts (token TEXT PRIMARY KEY, event_id INTEGER NOT NULL, recipient TEXT NOT NULL, digest TEXT NOT NULL)")
                receipt = inbox._conn.execute("SELECT event_id,recipient,digest FROM task_adoption_receipts WHERE token=?", (token,)).fetchone()
                current = inbox._conn.execute("SELECT task_id,envelope_json,status FROM task_inbox WHERE event_id=? AND recipient=?", (event_id, recipient)).fetchone()
                if receipt is not None:
                    if tuple(receipt) != (event_id, recipient, digest):
                        raise ValueError("adoption receipt mismatch")
                    # An adopted inbox receipt can survive a lost source ACK,
                    # then expire before replay. Keep its original reservation
                    # digest, but atomically retire the now-obsolete task.
                    if terminal:
                        if current is None or current["envelope_json"] not in (body, delivered_body):
                            raise ValueError("adoption receipt content changed")
                        if current["status"] in ("CLAIMED", "DONE"):
                            delivered_body = current["envelope_json"]
                            delivered_digest = hashlib.sha256(delivered_body.encode("utf-8")).hexdigest()
                        elif current["envelope_json"] != delivered_body or current["status"] == "READY":
                            inbox._conn.execute(
                                "UPDATE task_inbox SET envelope_json=?,owner=NULL,lease_until_ms=NULL,fence=fence+1,"
                                "status=CASE WHEN status='READY' THEN 'CANCELLED' ELSE status END "
                                "WHERE task_id=?", (delivered_body, current["task_id"]),
                            )
                            inbox._audit(current["task_id"], int(time.time()*1000), "router",
                                         "timeout_expired", {"sla_status": "TIMEOUT_FAILED"})
                    return
                if current is None or current["status"] not in ("READY", "QUARANTINE"):
                    raise _IneligibleAdoption("adoption requires an existing unclaimed READY or QUARANTINE inbox task")
                if inbox._has_restore_completions and inbox._conn.execute(
                    "SELECT 1 FROM task_restore_completions "
                    "WHERE task_id=? OR (event_id=? AND recipient=?) LIMIT 1",
                    (current["task_id"], event_id, recipient),
                ).fetchone():
                    # A new conflict decision cannot authorize completed work
                    # for replay. Existing adoption receipts above remain valid.
                    raise _IneligibleAdoption("delivery has retained completion evidence; explicit reconciliation required")
                inbox._conn.execute("UPDATE task_inbox SET envelope_json=?,status=?,available_ms=0,owner=NULL,lease_until_ms=NULL,fence=fence+1,consecutive_crashes=0,consecutive_unknown=0 WHERE task_id=?", (delivered_body, "CANCELLED" if terminal else "READY", current["task_id"]))
                inbox._audit(current["task_id"], int(time.time()*1000), actor, "adopt", {"reason": reason, "token": token, "previous_digest": hashlib.sha256(current["envelope_json"].encode("utf-8")).hexdigest(), "digest": delivered_digest})
                inbox._conn.execute("INSERT INTO task_adoption_receipts VALUES (?,?,?,?)", (token,event_id,recipient,digest))
            inbox._write(replace)
        except _IneligibleAdoption:
            removed = connection.execute(
                "DELETE FROM inbox_outbox_adoption WHERE event_id=? AND recipient=? AND token=? AND state='ADOPTING'",
                (event_id, recipient, token),
            )
            if created_binding and removed.rowcount == 1:
                # Only this inbox transaction's definite no-receipt rejection
                # permits undoing a new binding. Other errors may follow a
                # committed receipt; retain their binding and replay token.
                connection.execute(
                    "DELETE FROM inbox_outbox_destinations "
                    "WHERE event_id=? AND recipient=? AND inbox_path=?",
                    (event_id, recipient, str(inbox_path)),
                )
            _commit(connection)
            raise
        cursor = connection.execute("UPDATE inbox_outbox SET state='DELIVERED',envelope_json=?,envelope_digest=? WHERE event_id=? AND recipient=? AND state IN ('QUARANTINE','QUARANTINED_DETACHED')", (delivered_body,delivered_digest,event_id,recipient))
        if cursor.rowcount != 1:
            raise ValueError("adoption source state changed")
        connection.execute("UPDATE inbox_outbox_adoption SET state='ADOPTED' WHERE event_id=? AND recipient=? AND token=?", (event_id,recipient,token))
        connection.execute("INSERT INTO inbox_outbox_audit(event_id,recipient,actor,operation,reason) VALUES(?,?,?,'adopt',?)", (event_id,recipient,actor,reason))
        _commit(connection)
        return True
    except BaseException:
        _rollback(connection)
        raise
