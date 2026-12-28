"""Evaluate pending waits against the event log; emit resume wakes (v0.16)."""

from __future__ import annotations

import contextlib
import json
import logging
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

from agentbus.runner.config import validate_runtime
from agentbus.runner.wait_store import (
    WaitRegistration,
    WaitStore,
    build_resume_payload,
    match_predicate,
    resume_idempotency_key,
    utc_now,
    utc_now_iso,
)
from agentbus.schemas import DEAD_LETTER_TOPIC
from agentbus.store import EventStore
from agentbus.wake_queue import append_resume_record
from agentbus.wake_mailbox import (
    enqueue_wake,
    preserve_legacy_wake,
    write_synced_json,
)

log = logging.getLogger("agentbus.runner.wait_tick")

Clock = Callable[[], datetime]


def _confine_to_workspace(workspace: Path, rel: str | None, default_rel: str | None) -> Path:
    """Resolve an intake path hint, falling back to a trusted default if the
    hint is absolute or escapes the workspace (path-traversal guard)."""
    root = workspace.resolve()
    if not rel and not default_rel:
        raise ValueError("intake path requires an explicit path or valid runtime")
    candidate = Path(rel) if rel else Path(default_rel)
    if not candidate.is_absolute():
        candidate = root / candidate
    resolved = candidate.resolve()
    try:
        resolved.relative_to(root)
    except ValueError:
        if default_rel is None:
            raise ValueError("intake path escapes workspace without a safe default") from None
        resolved = (root / default_rel).resolve()
        if not resolved.is_relative_to(root):
            raise ValueError("default intake path escapes workspace")
    return resolved


def _event_as_dict(ev: Any) -> dict[str, Any]:
    if isinstance(ev, dict):
        return ev
    if hasattr(ev, "to_dict"):
        return ev.to_dict()
    return {
        "event_id": getattr(ev, "event_id", None),
        "topic": getattr(ev, "topic", None),
        "producer_id": getattr(ev, "producer_id", None),
        "payload": getattr(ev, "payload", {}) or {},
        "causation_id": getattr(ev, "causation_id", None),
    }


def deliver_resume_intake(
    workspace: Path,
    wait: WaitRegistration,
    *,
    resume_event_id: int,
    payload: dict[str, Any],
    causation_id: int | None,
    high_water_mark: int = 100,
) -> None:
    """Write wake file and/or queue so the waiting runner can pick up the resume."""
    hint = wait.intake_hint or {}
    producer = wait.producer_id
    runtime = hint.get("runtime")
    producer_runtime = None
    try:
        producer_runtime = validate_runtime(producer)
    except ValueError:
        pass  # Producer IDs need not be safe runtime path components.
    if runtime is not None:
        runtime = validate_runtime(runtime)
    path_runtime = runtime or producer_runtime
    mode = hint.get("mode")
    if mode == "task_inbox":
        from agentbus.task_inbox import TaskInbox

        requested = Path(hint.get("inbox_path") or "")
        if not hint.get("inbox_path"):
            raise ValueError("intake path requires an explicit path or valid runtime")
        if not requested.is_absolute():
            requested = workspace.resolve() / requested
        path = requested.parent.resolve() / requested.name
        if not path.is_relative_to(workspace.resolve()):
            raise ValueError("intake path escapes workspace without a safe default")
        db_path = workspace / ".agentbus" / "events.db"
        headers = {}
        bind_pending = False
        if db_path.exists():
            with contextlib.closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)) as connection:
                event_cols = {c[1] for c in connection.execute("PRAGMA table_info(events)")}
                idemp_col = (
                    "COALESCE(scoped_idempotency_key,idempotency_key)"
                    if "scoped_idempotency_key" in event_cols else "idempotency_key"
                )
                row = connection.execute(
                    f"SELECT timestamp,producer_id,schema_version,{idemp_col},identity_envelope "
                    "FROM events WHERE event_id=?", (resume_event_id,),
                ).fetchone()
                if row:
                    headers = dict(zip(("timestamp", "producer_id", "schema_version", "idempotency_key", "identity_envelope"), row))
                    if headers["identity_envelope"] is not None:
                        headers["identity_envelope"] = json.loads(headers["identity_envelope"])
                has_outbox = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'"
                ).fetchone()
                if has_outbox:
                    has_destinations = connection.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox_destinations'"
                    ).fetchone()
                    if has_destinations:
                        outbox_row = connection.execute(
                            "SELECT o.state, d.inbox_path FROM inbox_outbox o "
                            "LEFT JOIN inbox_outbox_destinations d USING(event_id,recipient) "
                            "WHERE o.event_id=? AND o.recipient=?",
                            (resume_event_id, producer),
                        ).fetchone()
                        if outbox_row:
                            state, dest = outbox_row
                            if state == "DELIVERED" and dest == str(path):
                                return
                            if dest is not None and dest != str(path):
                                raise ValueError("resume outbox destination conflict")
                            if state == "PENDING":
                                bind_pending = True
                            else:
                                raise ValueError("resume outbox delivery unavailable")
                    else:
                        pending_row = connection.execute(
                            "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient=?",
                            (resume_event_id, producer),
                        ).fetchone()
                        if pending_row:
                            if pending_row[0] != "PENDING":
                                raise ValueError("resume outbox delivery unavailable")
                            bind_pending = True
        if bind_pending:
            from agentbus.source_connection import explicit_sql_transaction_options, open_source_connection
            from agentbus.task_outbox import (
                DeliveryDestinationConflict,
                _bind_delivery_destination_transaction,
                _commit,
                _release_unrouted_binding,
                _require_operational_inbox,
                _rollback,
            )

            # Never reserve the delivery for an inbox the router cannot open.
            with TaskInbox(path, workspace=workspace) as inbox:
                _require_operational_inbox(inbox)
            with contextlib.closing(open_source_connection(workspace, **explicit_sql_transaction_options())) as source_conn:
                source_conn.execute("BEGIN IMMEDIATE")
                try:
                    current = source_conn.execute(
                        "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient=?",
                        (resume_event_id, producer),
                    ).fetchone()
                    if current and current[0] == "PENDING":
                        created = _bind_delivery_destination_transaction(
                            source_conn, resume_event_id, producer, path,
                        )
                        _commit(source_conn)
                        from agentbus.task_outbox import route_pending

                        try:
                            route_pending(source_conn, path, workspace=workspace, event_id=resume_event_id, recipient=producer, high_water_mark=high_water_mark)
                        except BaseException:
                            if created:
                                # A binding left in place is the fail-closed outcome;
                                # report the routing failure, not a cleanup failure.
                                with contextlib.suppress(Exception):
                                    _release_unrouted_binding(source_conn, resume_event_id, producer, path)
                            raise
                        delivered = source_conn.execute(
                            "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient=?",
                            (resume_event_id, producer),
                        ).fetchone()
                        if delivered and delivered[0] == "DELIVERED":
                            return
                        raise ValueError("resume outbox delivery pending")
                    if current and current[0] == "DELIVERED":
                        dest_row = source_conn.execute(
                            "SELECT inbox_path FROM inbox_outbox_destinations WHERE event_id=? AND recipient=?",
                            (resume_event_id, producer),
                        ).fetchone()
                        if dest_row and dest_row[0] == str(path):
                            _rollback(source_conn)
                            return
                        if dest_row:
                            raise ValueError("resume outbox destination conflict")
                    if current:
                        raise ValueError("resume outbox delivery unavailable")
                    _rollback(source_conn)
                except DeliveryDestinationConflict:
                    _rollback(source_conn)
                    raise
                except BaseException:
                    _rollback(source_conn)
                    raise
        def resume_retired() -> bool:
            if not db_path.exists():
                return False
            with contextlib.closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)) as connection:
                has_retirements = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_resume_retirement'"
                ).fetchone()
                columns = {row[1] for row in connection.execute("PRAGMA table_info(task_resume_retirement)")} if has_retirements else set()
                try:
                    workspace_id = (workspace / ".agentbus" / "workspace_id").read_text(encoding="utf-8").strip()
                except OSError:
                    workspace_id = ""
                return bool(workspace_id and "workspace_id" in columns and connection.execute(
                    "SELECT 1 FROM task_resume_retirement WHERE event_id=? AND recipient=? AND wait_id=? AND workspace_id=?",
                    (resume_event_id, producer, getattr(wait, "wait_id", None), workspace_id),
                ).fetchone())

        # Avoid creating an inbox when retirement was already durable. The
        # check is repeated after opening the inbox because initialization may
        # need the exclusive restore lock between these two shared-lock scopes.
        from agentbus.restore_lock import acquire_shared_restore_lock, release_restore_lock

        retirement_lock = acquire_shared_restore_lock(workspace)
        try:
            if resume_retired():
                return
        finally:
            release_restore_lock(retirement_lock)
        envelope = {
            **headers,
            "event_id": resume_event_id,
            "topic": "okf/handoff",
            "causation_id": causation_id,
            "payload": payload,
            "source": "resume",
        }
        expected_target = wait.runner_id or producer
        with TaskInbox(path, workspace=workspace) as inbox:
            from agentbus.task_outbox import _require_operational_inbox

            _require_operational_inbox(inbox)
            # TaskInbox holds the shared restore lock through enqueue, so an
            # exclusive prune cannot retire the resume between this read and
            # the inbox write.
            if resume_retired():
                return
            if not headers:
                existing = inbox._conn.execute(
                    "SELECT envelope_json, target_runner FROM task_inbox WHERE event_id=? AND recipient=?",
                    (resume_event_id, producer),
                ).fetchone()
                if existing is not None:
                    try:
                        prior = json.loads(existing["envelope_json"])
                    except (ValueError, TypeError):
                        prior = None
                    if (
                        isinstance(prior, dict)
                        and existing["target_runner"] == expected_target
                        and prior.get("source") == "resume"
                        and prior.get("topic") == "okf/handoff"
                        and prior.get("causation_id") == causation_id
                        and prior.get("payload") == payload
                    ):
                        return
            if inbox.enqueue(resume_event_id, producer, envelope, target_runner=expected_target,
                             max_depth=high_water_mark) is None:
                raise ValueError("resume inbox delivery pending: inbox is full")
        return

    # Resolve every path before writing. An explicit queue is independently
    # sufficient, but it must not manufacture an unsafe compatibility wake.
    wake_default = f".agentbus/WAKE.{path_runtime}.json" if path_runtime else None
    wake_hint = hint.get("wake_file")
    if (hint.get("explicit_wake_file") is not True and not producer_runtime
            and wake_hint == f".agentbus/WAKE.{producer}.json"):
        # This is the old generated producer default. Do not discard an old
        # custom path merely because it predates explicit_wake_file.
        wake_hint = None
    paths = []
    if wake_default or hint.get("explicit_wake_file") is True or mode == "wake_file":
        paths.append(_confine_to_workspace(workspace, wake_hint, wake_default))
    qpath = None
    if mode != "wake_file":
        if hint.get("queue_path"):
            queue_default = (
                f".agentbus/ingress/{path_runtime}_wake_queue.jsonl" if path_runtime else None
            )
            qpath = _confine_to_workspace(workspace, hint["queue_path"], queue_default)
        elif path_runtime:
            qpath = _confine_to_workspace(
                workspace, None, f".agentbus/ingress/{path_runtime}_wake_queue.jsonl"
            )
        else:
            raise ValueError("resume queue requires an explicit path or valid runtime")
    wake_body = {
        "event_id": resume_event_id,
        "topic": "okf/handoff",
        "causation_id": causation_id,
        "payload": payload,
        "source": "resume",
        "wait_id": wait.wait_id,
        "target": wait.runner_id or producer,
        "received_at": utc_now_iso(),
    }

    if (hint.get("explicit_wake_file") is not True
            and mode == "wake_file" and runtime and producer_runtime
            and runtime != producer
            and hint.get("wake_file") == f".agentbus/WAKE.{producer}.json"):
        # Older registrations saved the producer default even when their
        # reader used runtime. Keep that path and also deliver to the reader.
        runtime_path = _confine_to_workspace(
            workspace, None, f".agentbus/WAKE.{runtime}.json"
        )
        if runtime_path not in paths:
            paths.append(runtime_path)
    for path in paths:
        if mode == "wake_file":
            enqueue_wake(path, wake_body, workspace=workspace)
            try:
                preserve_legacy_wake(path, workspace=workspace)
            except Exception:  # noqa: BLE001 — primary delivery must survive legacy errors
                log.exception("legacy wake preservation failed for %s", path)
                continue
        write_synced_json(path, wake_body)

    if qpath is not None:
        qpath.parent.mkdir(parents=True, exist_ok=True)
        rec = {
            "received_at": utc_now_iso(),
            "event_id": resume_event_id,
            "runtime": runtime or producer,
            "from": "agentbus",
            "to": producer,
            "summary": payload.get("summary"),
            "topic": "okf/handoff",
            "causation_id": causation_id,
            "target": wait.runner_id or producer,
            "raw": {
                "event_id": resume_event_id,
                "topic": "okf/handoff",
                "causation_id": causation_id,
                "payload": payload,
                "source": "resume",
                "target": wait.runner_id or producer,
            },
        }
        _append_resume_queue(qpath, rec)


def _append_resume_queue(path: Path, record: dict[str, Any]) -> None:
    """Deduplicate under the shared queue mutex, repeating durability on retry."""
    event_id = record["event_id"]
    target = record["target"]
    append_resume_record(
        path,
        record,
        matches=lambda item: item.get("event_id") == event_id and item.get("target") == target,
        indexed_identity=True,
    )


def _publish_resume(
    store: EventStore,
    wait: WaitRegistration,
    *,
    fulfilled_by: int,
    status: str,
    reason: str,
) -> tuple[Any, bool]:
    payload = build_resume_payload(
        wait, fulfilled_by=fulfilled_by, status=status, reason=reason
    )
    try:
        chain_causation = int(wait.chain_key)
    except (TypeError, ValueError):
        chain_causation = wait.origin_event_id
    from agentbus.identity import IdentityError

    key = resume_idempotency_key(wait.wait_id, fulfilled_by)
    try:
        return store.publish(
            topic="okf/handoff",
            producer_id="agentbus",
            schema_version="1.0",
            payload=payload,
            causation_id=chain_causation,
            idempotency_key=key,
            skip_rbac=True,
            skip_intercept=True,
        )
    except IdentityError as exc:
        if str(exc) != "403 Forbidden: unverified_duplicate_record" or not isinstance(store, EventStore):
            raise
        # The publish may have committed before wait progress was persisted.
        # Only the exact internally generated resume may bypass the age window;
        # the stored signature, key revocation and other trust checks still run.
        with store._source_lifetime.mutex:
            row = store._conn.execute(
                "SELECT * FROM events WHERE producer_id='agentbus' AND "
                "(scoped_idempotency_key=? OR (scoped_idempotency_key IS NULL AND idempotency_key=?)) "
                "ORDER BY event_id DESC LIMIT 1", (key, key),
            ).fetchone()
            if (row is None or row["topic"] != "okf/handoff" or row["schema_version"] != "1.0"
                    or row["status"] != "PUBLISHED" or row["causation_id"] != chain_causation):
                raise
            try:
                same_payload = json.loads(row["payload"]) == payload
            except (TypeError, ValueError, RecursionError):
                same_payload = False
            if not same_payload or store._fetch_artifacts([row["event_id"]]).get(row["event_id"]):
                raise
            event = store._authoritative_event_from_row(row, enforce_replay_window=False)
            if event is None or event.verification_status != "verified":
                raise
            return event, True


def _publish_wait_timeout_dead_letter(
    store: EventStore, wait: WaitRegistration
) -> Any:
    """Escalate timed-out wait to okf/dead-letter (reason=WAIT_TIMEOUT)."""
    original = {
        "wait_id": wait.wait_id,
        "origin_event_id": wait.origin_event_id,
        "producer_id": wait.producer_id,
        "chain_key": wait.chain_key,
        "timeout_at": wait.timeout_at,
        "predicate": wait.predicate.to_dict(),
    }
    payload = {
        "reason": "WAIT_TIMEOUT",
        "original_event_id": max(1, int(wait.origin_event_id) or 1),
        "original_event": original,
        "summary": (
            f"Wait timeout: wait_id={wait.wait_id} origin={wait.origin_event_id} "
            f"timeout_at={wait.timeout_at}"
        ),
    }
    event, _ = store.publish(
        topic=DEAD_LETTER_TOPIC,
        producer_id="agentbus",
        schema_version="1.0",
        payload=payload,
        causation_id=wait.origin_event_id or None,
        idempotency_key=f"wait-timeout:{wait.wait_id}",
        skip_rbac=True,
        skip_intercept=True,
    )
    return event


def _wait_terminal_status(resume_status: str) -> str:
    """Map resume payload status (ok|timeout) → WaitRegistration terminal status."""
    if resume_status == "timeout":
        return "timeout"
    if resume_status == "cancelled":
        return "cancelled"
    # resume status "ok" and any other success-like value → fulfilled
    return "fulfilled"


def fulfill_wait(
    workspace: Path,
    store: EventStore,
    waits: WaitStore,
    wait: WaitRegistration,
    *,
    fulfilled_by: int,
    status: str,
    reason: str,
    high_water_mark: int = 100,
) -> dict[str, Any] | None:
    """Claim wait, publish resume (idempotent), deliver intake, mark terminal.

    Durable state machine (crash-safe)::

        pending → fulfilling (exclusive claim) → fulfilled|timeout

    Progress fields ``resume_published`` / ``intake_delivered`` / ``resume_event_id``
    are persisted so a crash mid-path can resume without double-wake or lost
    delivery. Concurrent timeout vs match ticks: only the first exclusive claim
    proceeds; resume publish uses a fixed ``fulfilled_by`` from the claim;
    intake uses idempotent mailbox/queue publication before recording delivery.

    ``status`` is the resume payload status (``ok`` | ``timeout``).

    Returns result dict or None if wait was already terminal / claim lost.
    """
    if wait.is_terminal:
        return None

    resume_status = status if status in ("ok", "timeout") else "ok"
    current = waits.claim_fulfillment(
        wait.wait_id,
        fulfilled_by=fulfilled_by,
        resume_status=resume_status,
        reason=reason,
    )
    if current is None:
        return None

    # Use the locked claim values (first claimer wins fulfilled_by).
    claimed_by = int(current.fulfilled_by or fulfilled_by)
    resume_status = (
        current.claim_resume_status
        if current.claim_resume_status in ("ok", "timeout")
        else resume_status
    )
    claim_reason = current.claim_reason or reason
    duplicate = False

    # 1) Publish resume (or recover stored event id after crash).
    #    Idempotency key is resume:{wait_id}:{claimed_by} so re-publish is a no-op.
    if current.resume_published and current.resume_event_id is not None:
        class _Evt:
            event_id = int(current.resume_event_id)

        event = _Evt()
        duplicate = True
    else:
        event, duplicate = _publish_resume(
            store,
            current,
            fulfilled_by=claimed_by,
            status=resume_status,
            reason=claim_reason,
        )
        current.resume_event_id = int(event.event_id)
        current.resume_published = True
        current = waits.save_progress(current)

    # 2) Deliver intake, then record progress. Neither legacy markers nor a
    # visible compatibility wake prove that a webhook queue append committed.
    if not current.intake_delivered:
        try:
            chain_causation = int(current.chain_key)
        except (TypeError, ValueError):
            chain_causation = current.origin_event_id
        deliver_resume_intake(
            workspace,
            current,
            resume_event_id=int(event.event_id),
            payload=build_resume_payload(
                current,
                fulfilled_by=claimed_by,
                status=resume_status,
                reason=claim_reason,
            ),
            causation_id=chain_causation,
            high_water_mark=high_water_mark,
        )
        current.intake_delivered = True
        current = waits.save_progress(current)

    # 3) Terminal — no further ticks will claim this wait.
    waits.mark_terminal(
        current,
        status=_wait_terminal_status(resume_status),
        fulfilled_by=claimed_by,
    )

    return {
        "wait_id": current.wait_id,
        "status": resume_status,
        "wait_status": _wait_terminal_status(resume_status),
        "fulfilled_by": claimed_by,
        "resume_event_id": int(event.event_id),
        "duplicate": duplicate,
    }


def tick_waits(
    workspace: Path,
    store: EventStore,
    *,
    waits: WaitStore | None = None,
    now: datetime | None = None,
    topics: list[str] | None = None,
    producer_id: str | None = None,
    high_water_mark: int = 100,
    _inbox_eligible: Callable[[int], bool] | None = None,
    _inbox_fence: Callable | None = None,
) -> list[dict[str, Any]]:
    """Scan pending waits: timeouts + new events from durable cursor.

    Lost-wakeup safe: scans from last-seen event_id, not only live arrivals.
    Late fulfill after timeout: terminal waits are not re-opened.
    """
    wait_store = waits or WaitStore(workspace, now_fn=(lambda: now) if now else None)
    clock = now or utc_now()
    results: list[dict[str, Any]] = []

    # 0) Crash recovery: finish in-flight claims (publish/intake/terminal).
    for wait in wait_store.list_waits(status="fulfilling"):
        if producer_id is not None and wait.producer_id != producer_id:
            continue
        try:
            outcome = fulfill_wait(
                workspace,
                store,
                wait_store,
                wait,
                fulfilled_by=int(wait.fulfilled_by or wait.origin_event_id or 0),
                status=wait.claim_resume_status or "ok",
                reason=wait.claim_reason or "resume incomplete claim",
                high_water_mark=high_water_mark,
            )
        except Exception as exc:  # noqa: BLE001
            # Isolate the failure: the claim stays retryable while healthy
            # waits keep progressing. Direct fulfill_wait callers still raise.
            log.warning("resume recovery failed wait=%s: %s", wait.wait_id, exc)
            continue
        if outcome:
            results.append(outcome)

    pending = [w for w in wait_store.list_waits(status="pending")
               if producer_id is None or w.producer_id == producer_id]
    if not pending:
        # Still advance cursor if events exist so we don't re-scan forever later
        return results

    # 1) Timeouts first
    for wait in pending:
        if not wait_store.is_expired(wait, now=clock):
            continue
        try:
            dl = _publish_wait_timeout_dead_letter(store, wait)
            fulfilled_by = int(dl.event_id)
        except Exception as exc:  # noqa: BLE001
            log.warning("dead-letter publish failed wait=%s: %s", wait.wait_id, exc)
            fulfilled_by = 0
        try:
            outcome = fulfill_wait(
                workspace,
                store,
                wait_store,
                wait,
                fulfilled_by=fulfilled_by or wait.origin_event_id,
                status="timeout",
                reason=f"wait timeout at {wait.timeout_at}",
                high_water_mark=high_water_mark,
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("timeout fulfillment failed wait=%s: %s", wait.wait_id, exc)
            continue
        if outcome:
            results.append(outcome)

    # Refresh pending after timeouts
    pending = [w for w in wait_store.list_waits(status="pending")
               if producer_id is None or w.producer_id == producer_id]
    if not pending:
        return results

    cursor = wait_store.get_cursor()
    scan_topics = topics or sorted({w.predicate.topic or "okf/handoff" for w in pending})
    candidates: list[dict[str, Any]] = []
    topic_end: dict[str, int] = {}
    topic_ceiling: dict[str, int] = {}
    cursor_ceiling: int | None = None
    cursor_blocked = False
    boundaries = {
        w.wait_id: max(
            w.scan_cursor,
            w.scan_from_event_id if w.scan_from_event_id is not None
            else min(cursor, max(0, w.origin_event_id - 1)),
        )
        for w in pending
    }
    for topic in scan_topics:
        relevant = [w for w in pending if (w.predicate.topic or "okf/handoff") == topic]
        if not relevant:
            continue
        since = min(boundaries[w.wait_id] for w in relevant)
        try:
            poll_options = {}
            if _inbox_eligible is not None:
                poll_options['_inbox_eligible'] = _inbox_eligible
            if _inbox_fence is not None:
                poll_options['_inbox_fence'] = _inbox_fence
            polled = store.poll(topic, since_id=since, limit=500, **poll_options)
        except Exception as exc:  # noqa: BLE001
            log.warning("poll %s failed during wait tick: %s", topic, exc)
            cursor_blocked = True
            continue
        barrier = polled.get("visibility_barrier")
        if barrier is not None:
            ceiling = int(barrier) - 1
            topic_ceiling[topic] = ceiling
            cursor_ceiling = ceiling if cursor_ceiling is None else min(cursor_ceiling, ceiling)
        topic_end[topic] = max(since, int(polled.get("latest_id", since)))
        for raw in polled.get("events") or []:
            ev = _event_as_dict(raw)
            try:
                int(ev.get("event_id") or 0)
            except (TypeError, ValueError):
                continue
            candidates.append(ev)

    candidates.sort(key=lambda e: int(e.get("event_id") or 0))
    for wait in pending:
        topic = wait.predicate.topic or "okf/handoff"
        if topic not in topic_end or wait_store.is_expired(wait, now=clock):
            continue
        end = topic_end[topic]
        if topic in topic_ceiling:
            end = min(end, topic_ceiling[topic])
        for ev in candidates:
            eid = int(ev.get("event_id") or 0)
            if eid > end or eid <= boundaries[wait.wait_id]:
                continue
            if not match_predicate(wait.predicate, ev, waiter_producer_id=wait.producer_id):
                continue
            try:
                outcome = fulfill_wait(
                    workspace, store, wait_store, wait, fulfilled_by=eid, status="ok",
                    high_water_mark=high_water_mark,
                    reason=f"predicate matched event_id={eid} from={(ev.get('payload') or {}).get('from')}",
                )
            except Exception as exc:  # noqa: BLE001
                log.warning("wait fulfillment failed wait=%s event=%s: %s", wait.wait_id, eid, exc)
                end = min(end, eid - 1)
                cursor_blocked = True
            else:
                if outcome:
                    results.append(outcome)
                else:
                    end = min(end, eid - 1)
                    cursor_blocked = True
            break
        try:
            wait_store.advance_scan_cursor(wait.wait_id, end)
        except (OSError, ValueError) as exc:
            log.warning("scan cursor persistence failed wait=%s: %s", wait.wait_id, exc)
            cursor_blocked = True

    # Legacy global cursor is informational; per-wait cursors govern continuation.
    if producer_id is None and topic_end and not cursor_blocked:
        max_seen = max(topic_end.values())
        if cursor_ceiling is not None:
            max_seen = min(max_seen, cursor_ceiling)
        if max_seen > cursor:
            wait_store.set_cursor(max_seen)

    return results


def register_wait_from_await_drop(
    workspace: Path,
    *,
    runner_id: str,
    producer_id: str,
    chain_key: str,
    origin_event_id: int,
    await_data: dict[str, Any],
    intake_hint: dict[str, Any] | None = None,
    scan_from_event_id: int | None = None,
    waits: WaitStore | None = None,
) -> WaitRegistration:
    """Upsert WaitRegistration from CLI await.json drop (or create defaults)."""
    from agentbus.runner.wait_store import WaitPredicate

    store = waits or WaitStore(workspace)
    wait_id = str(await_data.get("wait_id") or "")
    if wait_id:
        existing = store.confirm_registration(wait_id, intake_hint=intake_hint)
        if existing is not None:
            return existing

    pred_raw = await_data.get("predicate")
    if not isinstance(pred_raw, dict):
        pred_raw = {
            "causation_id": await_data.get("causation_id"),
            "from_any": await_data.get("expect_from")
            or await_data.get("from_any")
            or [],
            "summary_contains": await_data.get("match")
            or await_data.get("summary_contains"),
            "action_type": await_data.get("action_type"),
            "action_result": await_data.get("action_result"),
            "topic": await_data.get("topic") or "okf/handoff",
        }
    predicate = WaitPredicate.from_dict(pred_raw)
    timeout_hours = await_data.get("timeout_hours")
    hint = intake_hint
    if hint is None and isinstance(await_data.get("intake_hint"), dict):
        hint = await_data["intake_hint"]
    snapshot = (
        await_data.get("task_snapshot")
        if isinstance(await_data.get("task_snapshot"), dict)
        else None
    )
    # Prefer drop-provided boundary; else runner-supplied store snapshot; else
    # None so WaitStore.create defaults to origin_event_id.
    if "scan_from_event_id" in await_data and await_data.get(
        "scan_from_event_id"
    ) is not None:
        try:
            resolved_scan: int | None = int(await_data["scan_from_event_id"])
        except (TypeError, ValueError):
            resolved_scan = scan_from_event_id
    else:
        resolved_scan = scan_from_event_id
    return store.create(
        runner_id=str(await_data.get("runner_id") or runner_id),
        producer_id=str(await_data.get("producer_id") or producer_id),
        chain_key=str(await_data.get("chain_key") or chain_key),
        origin_event_id=int(await_data.get("origin_event_id") or origin_event_id),
        predicate=predicate,
        reason=str(await_data.get("reason") or "await"),
        timeout_hours=timeout_hours,
        wait_id=wait_id or None,
        intake_hint=hint,
        task_snapshot=snapshot,
        scan_from_event_id=resolved_scan,
    )
