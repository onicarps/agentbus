"""Main runner loop — process wake envelopes, publish ACK, mark done."""

from __future__ import annotations

from agentbus.wake_queue import _resume_lock

import json
import hashlib
import logging
import os
from collections import deque
import sqlite3
import stat
import tempfile
import time
import threading
import uuid
from contextlib import contextmanager, suppress
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from agentbus.resilience import publish_or_spill
from agentbus.rbac import ForbiddenError
from agentbus.runner.artifacts import runner_artifact_dir
from agentbus.runner.adapters import get_adapter
from agentbus.runner.adapters.prompt_common import is_ops_noise_summary
from agentbus.runner.budget import ChainBudget
from agentbus.runner.config import (
    RunnerConfig,
    default_done_path,
    default_queue_path,
    runner_done_path,
    runner_state_path,
)
from agentbus.runner.intake import (
    append_done_id,
    envelope_from_queue_record,
    iter_queue_envelopes,
    load_done_ids,
    protected_trust,
    read_file_intake,
    rehydrate_wake,
)
from agentbus.runner.types import (
    AWAIT_EXIT_CODE,
    BROADCAST_TO,
    TurnResult,
    WakeEnvelope,
)
from agentbus.runner.wait_store import (
    load_await_drop,
    suspend_ack_idempotency_key,
)
from agentbus.runner.wait_tick import register_wait_from_await_drop, tick_waits
from agentbus.store import EventStore
from agentbus.wake_mailbox import ensure_directory, sync_directory, write_synced_json

log = logging.getLogger("agentbus.runner")


class WaitRegistrationError(OSError):
    """Retryable wait registration failure after a durable turn checkpoint."""


# Sibling of turn.json: the adapter may have produced effects that no durable
# checkpoint records, so a later claim must be reconciled, not re-run.
_UNKNOWN_OUTCOME = "outcome-unknown.json"
_UNKNOWN_OUTCOME_REASON = "adapter outcome unknown: checkpoint not durable"


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _done_path(workspace: Path, cfg: RunnerConfig) -> Path:
    intake = cfg.intake
    if intake.done_path:
        p = Path(intake.done_path)
        return p if p.is_absolute() else (workspace / p).resolve()
    if intake.mode == "webhook_queue" and intake.runtime:
        return default_done_path(workspace, intake.runtime)
    return runner_done_path(workspace, cfg.runner_id)


def _mark_done(cfg: RunnerConfig, path: Path, event_id: int) -> None:
    if cfg.intake.mode != "task_inbox":
        append_done_id(path, event_id)


def _queue_path(workspace: Path, cfg: RunnerConfig) -> Path:
    intake = cfg.intake
    if intake.queue_path:
        p = Path(intake.queue_path)
        return p if p.is_absolute() else (workspace / p).resolve()
    if not intake.runtime:
        raise ValueError("intake.runtime required when queue_path unset")
    return default_queue_path(workspace, intake.runtime)


def _wake_file_path(workspace: Path, cfg: RunnerConfig) -> Path:
    intake = cfg.intake
    if intake.wake_file:
        p = Path(intake.wake_file)
        return p if p.is_absolute() else (workspace / p).resolve()
    # default WAKE.<runtime or producer>.json
    name = intake.runtime or cfg.producer_id
    return workspace / ".agentbus" / f"WAKE.{name}.json"


def _intake_hint(cfg: RunnerConfig) -> dict[str, Any]:
    return {
        "mode": cfg.intake.mode,
        "runtime": cfg.intake.runtime,
        "queue_path": cfg.intake.queue_path,
        "inbox_path": cfg.intake.inbox_path,
        "wake_file": cfg.intake.wake_file or f".agentbus/WAKE.{cfg.intake.runtime or cfg.producer_id}.json",
        "explicit_wake_file": bool(cfg.intake.wake_file),
    }


def _write_run_log(
    workspace: Path, cfg: RunnerConfig, wake: WakeEnvelope, result: TurnResult
) -> Path:
    run_dir = runner_artifact_dir(
        workspace,
        {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
        wake.event_id,
        fallback_runner_id=cfg.runner_id,
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "result.json"
    path.write_text(
        json.dumps(
            {
                "runner_id": cfg.runner_id,
                "processed_at": _utc_now(),
                "wake": {
                    "event_id": wake.event_id,
                    "from": wake.from_agent,
                    "to": wake.to,
                    "summary": wake.summary,
                    "source": wake.source,
                    "topic": wake.topic,
                    "causation_id": wake.causation_id,
                },
                "result": {
                    "ok": result.ok,
                    "status": result.status,
                    "summary": result.summary,
                    "detail": result.detail,
                },
            },
            indent=2,
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _parse_iso_utc(ts: str) -> datetime | None:
    raw = (ts or "").strip()
    if not raw:
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def wake_received_at(wake: WakeEnvelope) -> datetime | None:
    """Best-effort event time from queue/wake payload (for max_event_age_hours)."""
    raw = wake.raw or {}
    authoritative = _event_headers(wake)
    if isinstance(authoritative, dict):
        received = authoritative.get("timestamp")
        if isinstance(received, str):
            parsed = _parse_iso_utc(received)
            if parsed is not None:
                return parsed
    candidates: list[Any] = [
        raw.get("received_at"),
        raw.get("woken_at"),
        raw.get("timestamp"),
    ]
    nested = raw.get("raw")
    if isinstance(nested, dict):
        candidates.extend(
            [nested.get("received_at"), nested.get("woken_at"), nested.get("timestamp")]
        )
    for c in candidates:
        if isinstance(c, str):
            dt = _parse_iso_utc(c)
            if dt is not None:
                return dt
    return None


def should_skip(wake: WakeEnvelope, cfg: RunnerConfig) -> str | None:
    """Return skip reason or None if should process."""
    to = (wake.to or "").strip()
    if not cfg.allow_broadcast and to in BROADCAST_TO:
        return "broadcast"
    if to not in cfg.accept_to:
        return f"to_not_accepted:{to}"
    # Structural companion-ACK breaker: never re-process ops noise wakes.
    # Prompt-only CHAIN_BREAK was insufficient (hermes↔aider storm 2026-07-21).
    if is_ops_noise_summary(wake.summary):
        return "ops_noise"
    max_age = int(cfg.budget.max_event_age_hours or 0)
    if max_age > 0:
        received = wake_received_at(wake)
        if received is not None:
            age_h = (datetime.now(timezone.utc) - received).total_seconds() / 3600.0
            if age_h > max_age:
                return f"stale_age_hours:{age_h:.1f}>{max_age}"
    return None


def companion_ack_payload(
    *,
    producer_id: str,
    reply_to: str,
    summary: str,
    wake: WakeEnvelope,
) -> dict[str, Any]:
    """Build an operational okf/handoff companion ACK/ERROR/SUSPEND payload."""
    payload: dict[str, Any] = {
        "from": producer_id,
        "to": reply_to if reply_to not in BROADCAST_TO else "agy",
        "summary": summary,
        "action": {
            "type": "runner_ack",
            "source_event_id": str(wake.event_id),
            "status": "ops_only",
        },
    }
    return payload


def publish_companion_ack(
    store: EventStore,
    *,
    workspace: Path,
    cfg: RunnerConfig,
    wake: WakeEnvelope,
    reply_to: str,
    summary: str,
    spill_context: dict[str, Any],
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Publish an ACK without letting untrusted adapter output kill the runner.

    Adapter output is persisted in ``runs/<runner_id>/<event_id>/result.json`` before this
    function is called.  If that output violates the producer's RBAC payload
    rules, publish a minimal operational ACK pointing at the durable record.
    The fallback deliberately contains no adapter-controlled text.
    """
    publish_kwargs = {
        "topic": "okf/handoff",
        "producer_id": cfg.producer_id,
        "schema_version": "1.0",
        "payload": companion_ack_payload(
            producer_id=cfg.producer_id,
            reply_to=reply_to,
            summary=summary,
            wake=wake,
        ),
        "causation_id": wake.event_id,
        "idempotency_key": idempotency_key
        or f"runner-ack:{cfg.runner_id}:{wake.event_id}",
    }
    try:
        return publish_or_spill(
            store,
            workspace=workspace,
            publish_kwargs=publish_kwargs,
            spill_context=spill_context,
        )
    except ForbiddenError as exc:
        log.warning(
            "runner ack rejected by RBAC event_id=%s; publishing safe fallback: %s",
            wake.event_id,
            exc,
        )
        safe_summary = (
            f"RUNNER_ACK: {cfg.producer_id} completed event_id={wake.event_id}; "
            f"adapter output withheld by RBAC; see "
            f".agentbus/runs/{cfg.runner_id}/{wake.event_id}/result.json"
        )
        publish_kwargs["payload"] = companion_ack_payload(
            producer_id=cfg.producer_id,
            reply_to=reply_to,
            summary=safe_summary,
            wake=wake,
        )
        fallback_context = dict(spill_context)
        fallback_context["rbac_fallback"] = True
        return publish_or_spill(
            store,
            workspace=workspace,
            publish_kwargs=publish_kwargs,
            spill_context=fallback_context,
        )


def detect_suspend(
    workspace: Path, wake: WakeEnvelope, result: TurnResult
) -> TurnResult:
    """Map await drop file / exit 75 onto TurnResult.status=suspended."""
    if result.status == "suspended":
        return result

    drop = load_await_drop(workspace, wake.event_id)
    rc = None
    if isinstance(result.detail, dict):
        rc = result.detail.get("returncode")

    if drop is None and rc != AWAIT_EXIT_CODE:
        return result

    wait_id = ""
    if isinstance(drop, dict):
        wait_id = str(drop.get("wait_id") or "")
    summary = result.summary or ""
    if not summary.startswith("RUNNER_SUSPEND:"):
        summary = f"RUNNER_SUSPEND: event_id={wake.event_id}" + (
            f" wait_id={wait_id}" if wait_id else ""
        )
    detail = dict(result.detail or {})
    detail["status"] = "suspended"
    if drop is not None:
        detail["await"] = drop
    if rc is not None:
        detail["returncode"] = rc
    return TurnResult(status="suspended", summary=summary, detail=detail)


def _event_headers(wake: WakeEnvelope) -> dict[str, Any]:
    event = wake.raw.get("event")
    if wake.source.endswith(":store") and isinstance(event, dict):
        return event
    return wake.raw if wake.source in {"task_inbox", "resume"} else {}


def _wake_digest(wake: WakeEnvelope) -> str:
    # Transport timestamps, source lanes, verification diagnostics and mutable
    # event status are not event identity. Their changes must not replay a turn.
    identity = {
        key: getattr(wake, key)
        for key in ("event_id", "topic", "from_agent", "to", "summary", "payload",
                    "causation_id", "trace_id")
    }
    event = _event_headers(wake)
    identity["event_headers"] = {
        key: event.get(key)
        for key in ("timestamp", "producer_id", "schema_version", "idempotency_key",
                    "identity_envelope")
    }
    encoded = json.dumps(
        identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _register_checkpoint_root(workspace: Path, cfg: RunnerConfig, checkpoint: Path) -> None:
    namespace = checkpoint.parent.parent.resolve()
    name = hashlib.sha256(str(namespace).encode("utf-8")).hexdigest()
    write_synced_json(workspace / ".agentbus/runner-checkpoint-roots" / f"{name}.json", {
        "runner_id": cfg.runner_id, "path": str(namespace),
    })


def _recover_archived_checkpoint(
    workspace: Path, checkpoint: Path, wake: WakeEnvelope, workspace_id: str,
    runner_id: str,
) -> None:
    """Recover matching pre-upgrade quarantine evidence before any new turn."""
    matches = []
    missing = set()
    intact = set()
    for directory in sorted((workspace / ".agentbus/quarantine").glob("runner-checkpoints-*")):
        manifest = directory / "manifest.json"
        try:
            archive = json.loads(manifest.read_text(encoding="utf-8"))
            if (not isinstance(archive, dict) or not isinstance(archive.get("paths"), list)
                    or any(not isinstance(entry, dict)
                           or not isinstance(entry.get("path"), str)
                           or not isinstance(entry.get("sha256"), str)
                           for entry in archive["paths"])):
                raise ValueError("malformed archive manifest")
        except (OSError, ValueError, UnicodeError, RecursionError):
            # A damaged manifest cannot authenticate a matching outcome, but an
            # unknown/unrelated archive must not stop every future turn.
            log.warning("damaged runner archive manifest retained: %s", manifest)
            sources = {source.parent.name: source for source in directory.glob("*/turn.json")}
            indices = set(sources) | {
                owner.stem.removeprefix("owner-") for owner in directory.glob("owner-*.json")
                if owner.stem.removeprefix("owner-").isdecimal()
            }
            for index in sorted(indices):
                owner_path = directory / f"owner-{index}.json"
                owned = None
                try:
                    if owner_path.is_file() and not owner_path.is_symlink():
                        owner = json.loads(owner_path.read_text(encoding="utf-8"))
                        candidate = Path(owner["path"])
                        if (candidate.is_absolute() and candidate.name == "turn.json"
                                and candidate.resolve().is_relative_to(workspace.resolve())):
                            owned = candidate.resolve()
                except (OSError, ValueError, UnicodeError, TypeError, KeyError):
                    log.warning("unreadable runner archive ownership retained: %s", owner_path)
                if owned == checkpoint.resolve():
                    raise ValueError("matching checkpoint has damaged archive manifest")
                if owned is not None:
                    continue
                source = sources.get(index)
                if source is None:
                    continue
                try:
                    if source.is_symlink() or not source.resolve().is_relative_to(workspace):
                        raise ValueError("unsafe archived runner checkpoint")
                    saved = json.loads(source.read_text(encoding="utf-8"))
                    if not isinstance(saved, dict):
                        raise ValueError("malformed archived runner checkpoint")
                except (OSError, ValueError, UnicodeError, TypeError, KeyError) as exc:
                    log.warning("unidentified runner archive checkpoint retained: %s (%s)",
                                source, type(exc).__name__)
                    continue
                if (saved.get("runner_id"), saved.get("workspace_id"), saved.get("wake_digest")) == (
                    runner_id, workspace_id, _wake_digest(wake)
                ):
                    raise ValueError("matching checkpoint has damaged archive manifest")
            continue
        for index, entry in enumerate(archive["paths"]):
            if Path(entry["path"]) != checkpoint:
                continue
            source = manifest.parent / str(index) / "turn.json"
            if not source.is_file() and not source.is_symlink():
                missing.add(entry["sha256"])
                continue
            if source.is_symlink() or not source.resolve().is_relative_to(workspace):
                raise ValueError("unsafe archived runner checkpoint")
            try:
                body = source.read_bytes()
            except OSError as exc:
                raise ValueError("unreadable matching archived runner checkpoint") from exc
            if hashlib.sha256(body).hexdigest() != entry["sha256"]:
                raise ValueError("invalid archived runner checkpoint digest")
            intact.add(entry["sha256"])
            saved = json.loads(body)
            if not isinstance(saved, dict):
                raise ValueError("malformed archived runner checkpoint")
            if (saved.get("runner_id") == runner_id
                    and saved.get("workspace_id") == workspace_id
                    and saved.get("wake_digest") == _wake_digest(wake)
                    and _wake_digest(WakeEnvelope(**saved["wake"])) == _wake_digest(wake)):
                matches.append(saved)
    # A recorded checkpoint whose bytes survive in no archive may be this
    # event's outcome; running the adapter instead could repeat its actions.
    # Rollback and a later re-quarantine relocate the same bytes, which keeps
    # the evidence available under another archive.
    if missing - intact:
        raise ValueError("archived runner checkpoint is missing; reconciliation required before replay")
    if matches:
        if any(saved != matches[0] for saved in matches):
            raise ValueError("conflicting archived runner outcomes require reconciliation")
        write_synced_json(checkpoint, matches[0])


class _LeaseLostError(RuntimeError):
    """A claimed inbox task is no longer owned by this runner."""


class _LegacyLiveReadError(RuntimeError):
    """A legacy candidate could not be rechecked before execution."""


def _clear_execution_intent(intent: Path, *, expected: dict[str, Any] | None = None) -> bool:
    """Durably remove an execution intent; report whether one was removed.

    Only a removal needs a directory sync. The intent directory may never have
    been created, e.g. when a turn is checkpointed without starting the adapter.
    With ``expected``, only an intent whose body still equals it is removed:
    intents are keyed per event, not per claim, so a successor that reclaimed
    the task may have replaced this claim's intent with its own evidence.
    """
    if not intent.parent.exists():
        return False
    with _resume_lock(intent, suffix=".lock"):
        if expected is not None:
            try:
                current = json.loads(intent.read_text(encoding="utf-8"))
            except FileNotFoundError:
                return False
            except (OSError, ValueError, UnicodeError):
                log.warning("unreadable execution intent retained: %s", intent)
                return False
            if current != expected:
                return False
        try:
            intent.unlink()
        except FileNotFoundError:
            return False
        sync_directory(intent.parent)
        return True


def _reserve_execution_intent(intent: Path, body: dict[str, Any]) -> None:
    """Publish a complete intent without replacing an existing reservation."""
    with _resume_lock(intent, suffix=".lock"):
        fd, name = tempfile.mkstemp(prefix=".intent-", dir=intent.parent)
        stage = Path(name)
        linked = False
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as reservation:
                json.dump(body, reservation)
                reservation.flush()
                os.fsync(reservation.fileno())
            os.link(stage, intent)
            linked = True
        finally:
            try:
                stage.unlink()
            except OSError:
                if not linked:
                    raise
                log.warning("could not remove staged execution intent: %s", stage, exc_info=True)


def _final_start_gate(
    store: Any,
    wake: WakeEnvelope,
    wake_digest: str,
    *,
    deadline: datetime | None,
    cleared: Any,
    retained: bool,
    inbox: bool,
    retained_wake_check: Callable[[], WakeEnvelope] | None,
    lease_check: Callable[[], None] | None,
    lease_lost: threading.Event | None,
    lease_assert: Callable[[], None] | None = None,
) -> dict[str, Any] | None:
    """Recheck trust, lease and SLA immediately before the adapter starts.

    Returns an SLA result when the turn must not start; raises when the lease
    or the retained wake's identity/trust no longer holds.
    """
    _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
    if lease_check is not None:
        lease_check()
    if lease_lost is not None and lease_lost.is_set():
        raise _LeaseLostError("inbox lease lost before adapter execution")
    if deadline is not None and not cleared and deadline < datetime.now(timezone.utc):
        result = _sla_expiry_result(store, wake, inbox=inbox)
        if _sla_result_stops_turn(result):
            return result
        if lease_check is not None:
            lease_check()
        if lease_lost is not None and lease_lost.is_set():
            raise _LeaseLostError("inbox lease lost before adapter execution")
    if lease_check is not None:
        lease_check()
    event = _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
    if lease_check is not None:
        lease_check()
    if lease_lost is not None and lease_lost.is_set():
        raise _LeaseLostError("inbox lease lost before adapter execution")
    final_deadline = _parse_iso_utc(str(event.sla_deadline or "")) if event is not None else deadline
    final_cleared = event.sla_cleared if event is not None else cleared
    if (event is not None and event.status == "TIMEOUT_FAILED") or (final_deadline is not None and not final_cleared and final_deadline < datetime.now(timezone.utc)):
        result = _sla_expiry_result(store, wake, inbox=inbox)
        if _sla_result_stops_turn(result):
            return result
        if lease_check is not None:
            lease_check()
        if lease_lost is not None and lease_lost.is_set():
            raise _LeaseLostError("inbox lease lost before adapter execution")
        _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
        if lease_check is not None:
            lease_check()
        if lease_lost is not None and lease_lost.is_set():
            raise _LeaseLostError("inbox lease lost before adapter execution")
    final_event = _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
    final_deadline = _parse_iso_utc(str(final_event.sla_deadline or "")) if final_event is not None else deadline
    final_cleared = final_event.sla_cleared if final_event is not None else cleared
    if (final_event is not None and final_event.status == "TIMEOUT_FAILED") or (
        final_deadline is not None and not final_cleared and final_deadline < datetime.now(timezone.utc)
    ):
        result = _sla_expiry_result(store, wake, inbox=inbox)
        if _sla_result_stops_turn(result):
            return result
        if lease_assert is None and lease_check is None:
            _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
    if lease_check is not None:
        lease_check()
    if lease_lost is not None and lease_lost.is_set():
        raise _LeaseLostError("inbox lease lost before adapter execution")
    if lease_assert is not None:
        # Renewal may itself block long enough for retained trust or the SLA
        # to change. Re-read both, then check the confirmed lease locally so
        # that no further network or database renewal follows the trust read.
        final_event = _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
        final_deadline = _parse_iso_utc(str(final_event.sla_deadline or "")) if final_event is not None else deadline
        final_cleared = final_event.sla_cleared if final_event is not None else cleared
        if (final_event is not None and final_event.status == "TIMEOUT_FAILED") or (
            final_deadline is not None and not final_cleared and final_deadline < datetime.now(timezone.utc)
        ):
            result = _sla_expiry_result(store, wake, inbox=inbox)
            if _sla_result_stops_turn(result):
                return result
            _verify_final_trust(store, wake, wake_digest, retained=retained, inbox=inbox, retained_wake_check=retained_wake_check)
        lease_assert()
    return None


def _verify_final_trust(store: Any, wake: WakeEnvelope, wake_digest: str, *, retained: bool,
                        inbox: bool, retained_wake_check: Callable[[], WakeEnvelope] | None) -> Any:
    event = None
    if not inbox and not wake.source.endswith(":store") and protected_trust(store.workspace):
        raise ValueError("legacy synthetic wake unauthorized in protected mode")
    if not retained and wake.source.endswith(":store") and hasattr(store, "get_verified_event"):
        try:
            event, verification = (store.get_verified_event(wake.event_id, enforce_replay_window=False)
                                   if inbox else store.get_verified_event(wake.event_id))
        except OSError as exc:
            if inbox:
                raise
            raise _LegacyLiveReadError from exc
        if event is None and verification.reason == "event_not_found" and inbox:
            retained = True
        elif event is None or (not verification.verified and
                               (wake.identity_verified or protected_trust(store.workspace))):
            raise ValueError(f"live source event unauthorized: {verification.reason}")
    if event is not None and inbox:
        refreshed = rehydrate_wake(store.workspace, store, wake, allow_ineligible=True, observation=(event, verification))
        if refreshed is None or _wake_digest(refreshed) != wake_digest:
            raise ValueError("inbox live event mismatch")
    if retained:
        if retained_wake_check is None:
            raise ValueError("inbox retained event unavailable")
        # The refreshed wake may be the same object, updated in place.
        was_verified = wake.identity_verified
        refreshed = retained_wake_check()
        if _wake_digest(refreshed) != wake_digest:
            raise ValueError("inbox retained event mismatch")
        if was_verified and not refreshed.identity_verified:
            raise ValueError("inbox retained event unauthorized")
    return event


def _sla_expiry_result(store: Any, wake: WakeEnvelope, *, inbox: bool = False) -> dict[str, Any] | None:
    """Report ``sla_expired`` only once the source timeout is durable.

    ``expire_sla_breaches`` swallows notice-publication failures and leaves
    the source PUBLISHED as its retry intent; completing the task then would
    discard it. A missing row (synthetic or pruned wake) has nothing to retry.
    """
    try:
        if inbox:
            store.expire_sla_breaches(_defer_notice_errors=True, inbox_event_id=wake.event_id)
        else:
            store.expire_sla_breaches(_defer_notice_errors=True)
        if hasattr(store, "get_verified_event"):
            event, verification = (store.get_verified_event(wake.event_id, enforce_replay_window=False)
                                   if inbox else store.get_verified_event(wake.event_id))
            missing = event is None and verification.reason == "event_not_found"
        else:
            event = store.get_event(wake.event_id)
            missing = event is None
    except OSError as exc:
        if inbox:
            raise
        raise _LegacyLiveReadError from exc
    if missing and inbox and hasattr(store, "inbox_sla_cleared") and store.inbox_sla_cleared(wake.event_id):
        return None
    if missing or (event is not None and event.status == "TIMEOUT_FAILED"):
        return {"event_id": wake.event_id, "status": "sla_expired"}
    if event is not None and event.status == "PUBLISHED" and event.sla_cleared:
        return None
    status_reader = getattr(store, "sla_expiry_status", None)
    status = status_reader() if status_reader is not None else None
    if isinstance(status, dict) and status.get("status") == "HELD":
        return {
            "event_id": wake.event_id,
            "status": "sla_held",
            "conditions": status.get("conditions", []),
        }
    return {"event_id": wake.event_id, "status": "sla_pending"}


_reported_held_sla_events: deque[int] = deque(maxlen=4096)


def _sla_result_stops_turn(result: dict[str, Any] | None) -> bool:
    """A held SLA remains runnable; only a committed timeout stops the turn."""
    if result is None or result.get("status") != "sla_held":
        return result is not None
    event_id = result.get("event_id")
    if isinstance(event_id, int) and event_id not in _reported_held_sla_events:
        log.info(
            "SLA expiry held event_id=%s conditions=%s; continuing ordinary execution",
            event_id, result.get("conditions", []),
        )
        _reported_held_sla_events.append(event_id)
    return False


def process_envelope(
    workspace: Path,
    cfg: RunnerConfig,
    wake: WakeEnvelope,
    *,
    store: EventStore,
    budget: ChainBudget,
    done_path: Path,
    done: set[int],
    resume_only: bool = False,
    lease_lost: threading.Event | None = None,
    lease_check: Callable[[], None] | None = None,
    lease_assert: Callable[[], None] | None = None,
    phase: dict[str, bool] | None = None,
    retained_wake_check: Callable[[], WakeEnvelope] | None = None,
    execution_intent: Path | None = None,
    execution_intent_owner: dict[str, Any] | None = None,
    record_checkpoint_owner: Callable[[], None] | None = None,
    observed_timeout: bool = False,
    checkpoint_expected: bool = False,
) -> dict[str, Any]:
    """Run one wake; record reached lifecycle phases in ``phase`` if given.

    ``adapter_started`` means the adapter may have produced effects;
    ``checkpointed`` means a durable turn.json holds the adapter outcome.
    ``execution_intent_owner`` identifies this claim inside the intent body;
    ``record_checkpoint_owner`` durably binds the task to this runner's
    checkpoint and must succeed before the intent can be removed.
    """
    if phase is None:
        phase = {}
    if wake.event_id in done:
        return {"event_id": wake.event_id, "status": "already_done"}

    incoming = wake.raw.get("wake", wake.raw)
    target = incoming.get("target") if isinstance(incoming, dict) else None
    if isinstance(incoming, dict) and target is None and isinstance(incoming.get("raw"), dict):
        target = incoming["raw"].get("target")
    if target is not None and not isinstance(target, str):
        return {"event_id": wake.event_id, "status": "invalid_target"}
    if target is not None and target not in {cfg.producer_id, cfg.runner_id}:
        return {"event_id": wake.event_id, "status": "foreign_target"}

    from agentbus.workspace_identity import ensure_workspace_id

    workspace_id = ensure_workspace_id(workspace)
    wake_digest = _wake_digest(wake)
    checkpoint = runner_artifact_dir(
        workspace, {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
        wake.event_id, fallback_runner_id=cfg.runner_id,
    ) / "turn.json"
    if not checkpoint.exists():
        _recover_archived_checkpoint(workspace, checkpoint, wake, workspace_id, cfg.runner_id)
    try:
        completed = json.loads(checkpoint.read_text(encoding="utf-8"))
    except FileNotFoundError:
        completed = None
    else:
        if not isinstance(completed, dict):
            raise ValueError("malformed runner completion checkpoint")
    if completed is None and checkpoint_expected:
        raise ValueError("pinned runner checkpoint missing; reconciliation required")
    if (completed is None and not resume_only and wake.source.endswith(":store")
            and _event_headers(wake).get("status") == "TIMEOUT_FAILED"):
        # A timeout may commit after the claim but before rehydration. Confirm
        # it from the store rather than from caller-influenced wake headers.
        if hasattr(store, "get_verified_event"):
            source, verification = (store.get_verified_event(wake.event_id, enforce_replay_window=False)
                         if cfg.intake.mode == "task_inbox" else store.get_verified_event(wake.event_id))
        else:
            source = store.get_event(wake.event_id)
        if (source is None and cfg.intake.mode == "task_inbox" and observed_timeout
                and hasattr(store, "get_verified_event") and verification.reason == "event_not_found" and retained_wake_check is not None):
            refreshed = retained_wake_check()
            if _wake_digest(refreshed) != wake_digest:
                raise ValueError("inbox retained event mismatch")
            return {"event_id": wake.event_id, "status": "sla_expired"}
        if source is not None and source.status == "TIMEOUT_FAILED":
            return {"event_id": wake.event_id, "status": "sla_expired"}
    if (resume_only or _event_headers(wake).get("status", "PUBLISHED") != "PUBLISHED") and completed is None:
        return {"event_id": wake.event_id, "status": "pending_checkpoint"}
    if completed is not None:
        result_data = completed.get("result")
        if (not isinstance(result_data, dict)
                or not isinstance(result_data.get("summary"), str)
                or result_data.get("status") not in {"ok", "error", "suspended"}
                or type(completed.get("scan_from_event_id")) is not int):
            raise ValueError("malformed runner completion checkpoint")
        saved_wake = completed.get("wake", {})
        if (completed.get("runner_id") != cfg.runner_id
                or completed.get("workspace_id") != workspace_id
                or completed.get("wake_digest") != wake_digest
                or not isinstance(saved_wake, dict)
                or any(saved_wake.get(k) != getattr(wake, k)
                       for k in ("event_id", "causation_id", "from_agent", "topic"))
                or _wake_digest(WakeEnvelope(**saved_wake)) != wake_digest):
            raise ValueError("runner completion identity mismatch")
        # Retain freshly authenticated input; only the outcome is resumed.
        phase["checkpointed"] = True
    else:
        event = _event_headers(wake)
        deadline = _parse_iso_utc(str(event.get("sla_deadline") or ""))
        if (deadline is not None and not event.get("sla_cleared")
                and deadline < datetime.now(timezone.utc)):
            sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
            if _sla_result_stops_turn(sla_result):
                return sla_result
    skip = should_skip(wake, cfg)
    if skip and completed is None:
        if deadline is not None and not event.get("sla_cleared") and deadline < datetime.now(timezone.utc):
            sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
            if _sla_result_stops_turn(sla_result):
                return sla_result
        _mark_done(cfg, done_path, wake.event_id)
        done.add(wake.event_id)
        log.info("skip event_id=%s reason=%s", wake.event_id, skip)
        return {"event_id": wake.event_id, "status": "skipped", "reason": skip}

    # Validate all transport metadata before the adapter can produce effects.
    json.dumps(asdict(wake), ensure_ascii=False, allow_nan=False).encode("utf-8")

    # Root discovery must be durable before the adapter can produce effects.
    _register_checkpoint_root(workspace, cfg, checkpoint)
    chain = budget.chain_key(wake.event_id, wake.causation_id)
    # Scan boundary from the event store (not wake.event_id): queue-injected
    # wakes often carry synthetic IDs that are not store event_ids. Captured
    # before the adapter so events concurrent with the turn still fulfill.
    scan_from_event_id = store.latest_event_id()
    if completed is not None:
        result = TurnResult(**completed["result"])
        scan_from_event_id = completed["scan_from_event_id"]
    elif budget.would_exceed(chain):
        result = TurnResult(
            ok=False,
            summary=(
                f"RUNNER_ERROR: budget exceeded for chain={chain} "
                f"event_id={wake.event_id} max={cfg.budget.max_turns_per_chain}"
            ),
            detail={"chain": chain, "reason": "budget"},
        )
    else:
        remaining = budget.remaining(chain)
        # Check again at the last point before external effects. Durable
        # checkpoint setup may have consumed the remaining SLA window.
        event = _event_headers(wake)
        deadline = _parse_iso_utc(str(event.get("sla_deadline") or ""))
        if (deadline is not None and not event.get("sla_cleared")
                and deadline < datetime.now(timezone.utc)):
            sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
            if _sla_result_stops_turn(sla_result):
                return sla_result
        if lease_lost is not None and lease_lost.is_set():
            raise _LeaseLostError("inbox lease lost before adapter execution")
        turn_started = time.perf_counter()
        try:
            adapter_options = dict(cfg.adapter.options)
            # Runner-owned fields cannot be overridden by adapter configuration.
            # This keeps all adapter artifacts and loop result records together.
            adapter_options["_runner_id"] = cfg.runner_id
            adapter_options["runs_dir"] = cfg.runs_dir
            adapter = get_adapter(
                cfg.adapter.type,
                workspace=workspace,
                options=adapter_options,
            )
        except Exception as exc:  # noqa: BLE001 — poison-pill path
            log.exception("adapter error event_id=%s", wake.event_id)
            result = TurnResult(
                ok=False,
                summary=(
                    f"RUNNER_ERROR: adapter exception event_id={wake.event_id} "
                    f"err={type(exc).__name__}"
                ),
                detail={"error": str(exc)},
            )
        else:
            if lease_check is not None:
                lease_check()
            live_event = None
            recheck_retained = (cfg.intake.mode == "task_inbox" and retained_wake_check is not None
                                and not wake.source.endswith(":store"))
            if wake.source.endswith(":store") and hasattr(store, "get_verified_event"):
                try:
                    if cfg.intake.mode == "task_inbox":
                        live_event, live_verification = store.get_verified_event(
                            wake.event_id, enforce_replay_window=False
                        )
                    else:
                        live_event, live_verification = store.get_verified_event(wake.event_id)
                except OSError as exc:
                    if cfg.intake.mode == "task_inbox":
                        raise
                    raise _LegacyLiveReadError from exc
                if live_event is None and live_verification.reason == "event_not_found" and cfg.intake.mode == "task_inbox":
                    if retained_wake_check is None:
                        raise ValueError("inbox retained event unavailable")
                    was_verified = wake.identity_verified
                    retained = retained_wake_check()
                    if _wake_digest(retained) != _wake_digest(wake):
                        raise ValueError("inbox retained event mismatch")
                    if was_verified and not retained.identity_verified:
                        raise ValueError("inbox retained event unauthorized")
                    recheck_retained = True
                # A key revoked or a row altered after rehydration must not
                # reach the adapter, whatever the protected read returned.
                if (not (cfg.intake.mode == "task_inbox" and live_verification.reason == "event_not_found")
                        and not live_verification.verified and (wake.identity_verified or protected_trust(workspace))):
                    raise ValueError(f"live source event unauthorized: {live_verification.reason}")
                # The row exists but the authoritative read withheld it. Its
                # paired diagnostic verdict may predate a revocation, so it
                # cannot vouch for the stale rehydrated wake.
                if live_event is None and live_verification.reason != "event_not_found":
                    raise ValueError("live source event unauthorized: withheld by trust policy")
            if live_event is not None:
                if cfg.intake.mode == "task_inbox":
                    refreshed = rehydrate_wake(workspace, store, wake, allow_ineligible=True, observation=(live_event, live_verification))
                    if refreshed is None or _wake_digest(refreshed) != _wake_digest(wake):
                        raise ValueError("inbox live event mismatch")
                if live_event.status == "TIMEOUT_FAILED":
                    return {"event_id": wake.event_id, "status": "sla_expired"}
                live_deadline = _parse_iso_utc(str(live_event.sla_deadline or ""))
                if (live_deadline is not None and not live_event.sla_cleared
                        and live_deadline < datetime.now(timezone.utc)):
                    sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
                    if _sla_result_stops_turn(sla_result):
                        return sla_result
            else:
                recheck = _parse_iso_utc(str(_event_headers(wake).get("sla_deadline") or ""))
                if (recheck is not None and not _event_headers(wake).get("sla_cleared")
                        and recheck < datetime.now(timezone.utc)):
                    sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
                    if _sla_result_stops_turn(sla_result):
                        return sla_result
            deadline = live_deadline if live_event is not None else recheck
            cleared = live_event.sla_cleared if live_event is not None else _event_headers(wake).get("sla_cleared")
            if deadline is not None and not cleared and deadline < datetime.now(timezone.utc):
                sla_result = _sla_expiry_result(store, wake, inbox=cfg.intake.mode == "task_inbox")
                if _sla_result_stops_turn(sla_result):
                    return sla_result
            if lease_lost is not None and lease_lost.is_set():
                raise _LeaseLostError("inbox lease lost before adapter execution")
            intent_body = {"event_id": wake.event_id, "recipient": cfg.producer_id, **(execution_intent_owner or {}), "stage": "reserved"}
            # The live read and the intent sync can outlast the lease, the SLA
            # deadline or the retained wake's trust, so ownership is renewed only
            # here, at the last point before the adapter can produce effects. A
            # turn halted here never started; its intent must go, or recovery
            # would mistake a safe retry for an unknown outcome.
            reserved = False
            try:
                if execution_intent is not None:
                    ensure_directory(execution_intent.parent)
                    _reserve_execution_intent(execution_intent, intent_body)
                    reserved = True
                    with _resume_lock(execution_intent, suffix=".lock"):
                        if json.loads(execution_intent.read_text(encoding="utf-8")) != intent_body:
                            raise _LeaseLostError("execution reservation changed")
                        if lease_check is not None:
                            lease_check()
                        if lease_lost is not None and lease_lost.is_set():
                            raise _LeaseLostError("inbox lease lost before intent sync")
                        write_synced_json(execution_intent, intent_body)
                halted = _final_start_gate(
                    store, wake, wake_digest, deadline=deadline, cleared=cleared,
                    retained=recheck_retained, inbox=cfg.intake.mode == "task_inbox", retained_wake_check=retained_wake_check,
                    lease_check=lease_check, lease_lost=lease_lost, lease_assert=lease_assert,
                )
            except BaseException:
                if execution_intent is not None and reserved:
                    try:
                        _clear_execution_intent(execution_intent, expected=intent_body)
                    except OSError:
                        log.exception("could not clear unused execution intent event_id=%s", wake.event_id)
                raise
            if halted is not None:
                if execution_intent is not None:
                    _clear_execution_intent(execution_intent, expected=intent_body)
                return halted
            if execution_intent is not None:
                with _resume_lock(execution_intent, suffix=".lock"):
                    current = json.loads(execution_intent.read_text(encoding="utf-8"))
                    if current != intent_body:
                        raise _LeaseLostError("execution reservation changed")
                    if lease_check is not None:
                        lease_check()
                    if lease_lost is not None and lease_lost.is_set():
                        raise _LeaseLostError("inbox lease lost before adapter execution")
                    intent_body = {**intent_body, "stage": "started"}
                    write_synced_json(execution_intent, intent_body)
                try:
                    halted = _final_start_gate(
                        store, wake, wake_digest, deadline=deadline, cleared=cleared,
                        retained=recheck_retained, inbox=cfg.intake.mode == "task_inbox",
                        retained_wake_check=retained_wake_check, lease_check=lease_check,
                        lease_lost=lease_lost, lease_assert=lease_assert,
                    )
                except BaseException:
                    try:
                        _clear_execution_intent(execution_intent, expected=intent_body)
                    except OSError:
                        log.exception("could not clear unused execution intent event_id=%s", wake.event_id)
                    raise
                if halted is not None:
                    _clear_execution_intent(execution_intent, expected=intent_body)
                    return halted
            phase["adapter_started"] = True
            try:
                result = adapter.start_turn(wake, budget_remaining=remaining)
            except _LeaseLostError:
                raise
            except Exception as exc:  # noqa: BLE001 — poison-pill path
                log.exception("adapter error event_id=%s", wake.event_id)
                result = TurnResult(
                    ok=False,
                    summary=(
                        f"RUNNER_ERROR: adapter exception event_id={wake.event_id} "
                        f"err={type(exc).__name__}"
                    ),
                    detail={"error": str(exc)},
                )
        result = detect_suspend(workspace, wake, result)
        try:
            from agentbus.posthog import emit_runner_generation

            emit_runner_generation(
                store,
                runner_id=cfg.runner_id,
                adapter=cfg.adapter.type,
                model=(
                    str(cfg.adapter.options.get("model"))
                    if cfg.adapter.options.get("model")
                    else None
                ),
                wake_event_id=wake.event_id,
                trace_id=wake.trace_id,
                latency_ms=(time.perf_counter() - turn_started) * 1000.0,
                is_error=result.status == "error",
                detail=result.detail,
                turn_number=cfg.budget.max_turns_per_chain - remaining + 1,
            )
        except Exception:  # telemetry must never break runner execution
            log.exception("runner telemetry hook failed event_id=%s", wake.event_id)

    # A post-turn bookkeeping retry must not invoke the adapter again. This
    # checkpoint precedes ACK, budget and done-ledger writes, all retryable.
    if completed is None and result.status == "suspended":
        detail = dict(result.detail or {})
        adapter_await = detail.get("await")
        await_data = {
            **(load_await_drop(workspace, wake.event_id) or {}),
            **(adapter_await if isinstance(adapter_await, dict) else {}),
        }
        if not await_data.get("wait_id"):
            identity = f"{cfg.runner_id}:{wake.event_id}".encode("utf-8")
            await_data["wait_id"] = "w_" + hashlib.sha256(identity).hexdigest()[:24]
        result.detail = {**detail, "await": await_data}
    write_synced_json(checkpoint, {
        "runner_id": cfg.runner_id, "wake": asdict(wake),
        "workspace_id": workspace_id, "wake_digest": wake_digest,
        "result": asdict(result), "scan_from_event_id": scan_from_event_id,
    })
    phase["checkpointed"] = True
    # The checkpoint is visible only in this runner's namespace. Bind the task
    # to it before the shared intent goes, or a successor that reclaims the
    # task could find neither and repeat the turn.
    if record_checkpoint_owner is not None:
        record_checkpoint_owner()
    if execution_intent is not None:
        # Unconditional: an intent left by an earlier claim that crashed after
        # checkpointing is superseded by the durable checkpoint.
        _clear_execution_intent(execution_intent)
    reply_to = wake.from_agent or "agy"
    if not reply_to or reply_to == cfg.producer_id:
        reply_to = wake.from_agent or "all"
        if reply_to in BROADCAST_TO:
            reply_to = "agy"

    if result.status == "suspended":
        # Register / load durable wait; never ERROR path.
        await_data = result.detail.get("await", {}) if isinstance(result.detail, dict) else {}
        if lease_check is not None:
            lease_check()
        try:
            wait = register_wait_from_await_drop(
                workspace,
                runner_id=cfg.runner_id,
                producer_id=cfg.producer_id,
                chain_key=chain,
                origin_event_id=wake.event_id,
                await_data=await_data if isinstance(await_data, dict) else {},
                intake_hint=_intake_hint(cfg),
                # Store-id boundary at turn start (not synthetic wake ids).
                scan_from_event_id=scan_from_event_id,
            )
            wait_id = wait.wait_id
        except OSError as exc:
            log.exception("transient wait registration error event_id=%s", wake.event_id)
            raise WaitRegistrationError(str(exc)) from exc
        except Exception as exc:  # noqa: BLE001
            log.exception("wait registration failed event_id=%s", wake.event_id)
            result = TurnResult(
                ok=False,
                summary=(
                    f"RUNNER_ERROR: wait registration failed event_id={wake.event_id} "
                    f"err={type(exc).__name__}"
                ),
                detail={"error": str(exc)},
            )
            wait_id = None
        else:
            if not result.summary.startswith("RUNNER_SUSPEND:"):
                result = TurnResult(
                    status="suspended",
                    summary=(
                        f"RUNNER_SUSPEND: event_id={wake.event_id} wait_id={wait_id}"
                    ),
                    detail=result.detail,
                )
            # Avoid "blocked"/"error" substrings in summary (schema lock)
            low = result.summary.lower()
            if "blocked" in low or (
                "error" in low and not result.summary.startswith("RUNNER_SUSPEND:")
            ):
                result = TurnResult(
                    status="suspended",
                    summary=(
                        f"RUNNER_SUSPEND: event_id={wake.event_id} wait_id={wait_id}"
                    ),
                    detail=result.detail,
                )

        # Registration can finalize the turn as an error. Record that decision
        # before ACK/budget so a bookkeeping retry cannot create another wait
        # and publish a second, differently keyed companion acknowledgement.
        write_synced_json(checkpoint, {
            "runner_id": cfg.runner_id, "wake": asdict(wake),
            "workspace_id": workspace_id, "wake_digest": wake_digest,
            "result": asdict(result), "scan_from_event_id": scan_from_event_id,
        })
        if result.status == "suspended":
            # Persist the finalized suspended record (matches the published ACK).
            _write_run_log(workspace, cfg, wake, result)
            if lease_check is not None:
                lease_check()
            pub = publish_companion_ack(
                store,
                workspace=workspace,
                cfg=cfg,
                wake=wake,
                reply_to=reply_to,
                summary=result.summary,
                idempotency_key=suspend_ack_idempotency_key(
                    cfg.runner_id, wake.event_id
                ),
                spill_context={
                    "kind": "runner_suspend_ack",
                    "runner_id": cfg.runner_id,
                    "wake_event_id": wake.event_id,
                },
            )
            if not pub.get("ok"):
                log.error(
                    "suspend ack publish failed event_id=%s spill=%s err=%s",
                    wake.event_id,
                    pub.get("path"),
                    pub.get("error"),
                )
                budget.record(chain, event_id=wake.event_id)
                _mark_done(cfg, done_path, wake.event_id)
                done.add(wake.event_id)
                return {
                    "event_id": wake.event_id,
                    "status": "suspended",
                    "ok": True,
                    "turn_status": "suspended",
                    "ack_event_id": None,
                    "duplicate_ack": False,
                    "summary": result.summary,
                    "wait_id": wait_id,
                    "chain_key": chain,
                    "ack_spillover": pub.get("path"),
                }
            event = pub["event"]
            duplicate = bool(pub.get("duplicate"))
            # Suspend turn counts as 1 (LLM already ran); idle wait = 0
            budget.record(chain, event_id=wake.event_id, duplicate_ack=duplicate)
            _mark_done(cfg, done_path, wake.event_id)
            done.add(wake.event_id)
            return {
                "event_id": wake.event_id,
                "status": "suspended",
                "ok": True,
                "turn_status": "suspended",
                "ack_event_id": event.event_id,
                "duplicate_ack": duplicate,
                "summary": result.summary,
                "wait_id": wait_id,
                "chain_key": chain,
            }

    # ok / error path
    # Persist the finalized result (covers the registration-failed error case,
    # so the durable run record never contradicts the published RUNNER_ERROR).
    _write_run_log(workspace, cfg, wake, result)

    # v0.16.1 busy-wait circuit breaker: adapter/LLM signalled CHAIN_BREAK /
    # TERMINAL_IDLE / NO-OP — mark done + budget but do not publish companion ACK.
    if result.suppress_ack:
        if lease_check is not None:
            lease_check()
        budget.record(chain, event_id=wake.event_id)
        _mark_done(cfg, done_path, wake.event_id)
        done.add(wake.event_id)
        log.info(
            "circuit_break event_id=%s suppress_ack=1 summary=%s",
            wake.event_id,
            (result.summary or "")[:200],
        )
        return {
            "event_id": wake.event_id,
            "status": "processed",
            "ok": result.ok,
            "turn_status": result.status,
            "ack_event_id": None,
            "duplicate_ack": False,
            "summary": result.summary,
            "circuit_break": True,
        }

    if lease_check is not None:
        lease_check()
    pub = publish_companion_ack(
        store,
        workspace=workspace,
        cfg=cfg,
        wake=wake,
        reply_to=reply_to,
        summary=result.summary,
        spill_context={
            "kind": "runner_ack",
            "runner_id": cfg.runner_id,
            "wake_event_id": wake.event_id,
        },
    )
    if not pub.get("ok"):
        log.error(
            "runner ack publish failed event_id=%s spill=%s err=%s",
            wake.event_id,
            pub.get("path"),
            pub.get("error"),
        )
        budget.record(chain, event_id=wake.event_id)
        _mark_done(cfg, done_path, wake.event_id)
        done.add(wake.event_id)
        return {
            "event_id": wake.event_id,
            "status": "processed",
            "ok": result.ok,
            "turn_status": result.status,
            "ack_event_id": None,
            "duplicate_ack": False,
            "summary": result.summary,
            "circuit_break": False,
            "ack_spillover": pub.get("path"),
        }

    event = pub["event"]
    duplicate = bool(pub.get("duplicate"))

    # Count every executed turn (success or error) toward chain budget.
    budget.record(chain, event_id=wake.event_id, duplicate_ack=duplicate)

    _mark_done(cfg, done_path, wake.event_id)
    done.add(wake.event_id)

    return {
        "event_id": wake.event_id,
        "status": "processed",
        "ok": result.ok,
        "turn_status": result.status,
        "ack_event_id": event.event_id,
        "duplicate_ack": duplicate,
        "summary": result.summary,
        "circuit_break": False,
    }


def collect_pending(
    workspace: Path, cfg: RunnerConfig, done: set[int], store: EventStore
) -> list[WakeEnvelope]:
    if cfg.intake.mode == "webhook_queue":
        q = _queue_path(workspace, cfg)
        candidates = list(iter_queue_envelopes(q, done))
    elif cfg.intake.mode == "wake_file":
        candidates = read_file_intake(_wake_file_path(workspace, cfg), done)
    else:
        raise ValueError(f"unsupported intake mode {cfg.intake.mode}")
    return candidates


@contextmanager
def _runner_lock(workspace: Path, cfg: RunnerConfig):
    from agentbus.restore_lock import _lock, _unlock

    path = runner_state_path(workspace, cfg.runner_id).with_suffix(".lock")
    ensure_directory(path.parent)
    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    acquired = False
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("runner lock must be a regular file without hard links")
        _lock(fd, exclusive=True)
        acquired = True
        yield
    finally:
        try:
            if acquired:
                _unlock(fd)
        finally:
            os.close(fd)


def run_once(workspace: Path, cfg: RunnerConfig) -> list[dict[str, Any]]:
    """Exclusively process one runner's current envelopes and wait tick."""
    from agentbus.workspace_guard import assert_workspace_supported

    assert_workspace_supported(workspace)
    with _runner_lock(workspace, cfg):
        return _run_once_locked(workspace, cfg)


def _run_once_locked(workspace: Path, cfg: RunnerConfig) -> list[dict[str, Any]]:
    if cfg.intake.mode == "task_inbox":
        return _run_inbox_once(workspace, cfg)
    done_path = _done_path(workspace, cfg)
    # Both intake modes use the same durable ledger. A webhook queue must not
    # promote an unterminated append into a completed event ID.
    done = load_done_ids(done_path, strict=True)
    budget = ChainBudget(
        runner_state_path(workspace, cfg.runner_id),
        cfg.budget.max_turns_per_chain,
        strict=cfg.intake.mode == "wake_file",
    )
    results: list[dict[str, Any]] = []
    store = EventStore(workspace)
    try:
        if store._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_routes'").fetchone():
            recipients = {row[0] for row in store._conn.execute("SELECT DISTINCT recipient FROM inbox_capture_routes")}
            if store._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'").fetchone():
                # Delivered entries can still have active tasks and replayable wakes.
                recipients.update(row[0] for row in store._conn.execute("SELECT DISTINCT recipient FROM inbox_outbox"))
            conflict = recipients.intersection(set(cfg.accept_to) - BROADCAST_TO)
            if conflict:
                raise ValueError(f"legacy runner conflicts with inbox capture for: {', '.join(sorted(conflict))}")
        pending = collect_pending(workspace, cfg, done, store)
        results.extend(_reconcile_restore_acks(workspace, cfg, store))
        for candidate in pending:
            # Earlier turns can change a later event's status, identity or
            # deadline. Never execute the batch's previously hydrated copy.
            checkpoint = runner_artifact_dir(
                workspace, {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
                candidate.event_id, fallback_runner_id=cfg.runner_id,
            ) / "turn.json"
            resume_only = checkpoint.is_file()
            try:
                try:
                    # Authenticate first. Non-PUBLISHED events may only resume
                    # validated live/archived outcomes, never start a new turn.
                    wake = rehydrate_wake(workspace, store, candidate, allow_ineligible=True)
                except OSError:
                    log.exception("unavailable runner candidate event_id=%s", candidate.event_id)
                    continue
                if wake is None:
                    continue
                if not resume_only and _event_headers(wake).get("status", "PUBLISHED") != "PUBLISHED":
                    from agentbus.workspace_identity import ensure_workspace_id

                    _recover_archived_checkpoint(
                        workspace, checkpoint, wake, ensure_workspace_id(workspace), cfg.runner_id,
                    )
                    if not checkpoint.is_file():
                        log.error("non-executable runner candidate has no matching checkpoint event_id=%s",
                                  candidate.event_id)
                        continue
                    resume_only = True
                result = process_envelope(
                    workspace, cfg, wake, store=store, budget=budget,
                    done_path=done_path, done=done, resume_only=resume_only,
                )
                results.append(result)
            except sqlite3.Error as exc:
                from agentbus.retry import is_transient_sqlite_error
                if not is_transient_sqlite_error(exc):
                    raise
                log.exception("temporarily unavailable runner candidate event_id=%s", candidate.event_id)
            except (_LegacyLiveReadError, ValueError, TypeError, KeyError, WaitRegistrationError):
                log.exception("invalid or unavailable runner candidate event_id=%s", candidate.event_id)
        # Wait plane: resolve timeouts + fulfillments (lost-wakeup safe)
        wait_results = tick_waits(workspace, store)
        for wr in wait_results:
            results.append({"status": "wait_tick", **wr})
    finally:
        store.close()
    return results


def _restored_wait_registered(workspace: Path, cfg: RunnerConfig, wake: WakeEnvelope, result: dict) -> bool:
    """Whether a restored suspended outcome has its own durable wait."""
    from agentbus.runner.wait_store import WaitStore

    detail = result.get("detail")
    await_data = detail.get("await") if isinstance(detail, dict) else None
    if not isinstance(await_data, dict):
        return False
    wait_id = await_data.get("wait_id")
    try:
        # Registration lets the await data override these identities.
        origin = int(await_data.get("origin_event_id") or wake.event_id)
        runner_id = str(await_data.get("runner_id") or cfg.runner_id)
        waits = WaitStore(workspace)
        wait = waits.load(wait_id) if isinstance(wait_id, str) else None
    except (TypeError, ValueError):
        return False
    if (wait is None or wait.wait_id != wait_id
            or wait.origin_event_id != origin or wait.runner_id != runner_id):
        return False
    return waits.confirm_registration(wait_id) is not None


def _reconcile_restore_acks(workspace: Path, cfg: RunnerConfig, store) -> list[dict[str, Any]]:
    """Republish durable restored outcomes without reopening or executing a task.

    Returns one result per ACK this call newly published.
    """
    from agentbus.workspace_identity import ensure_workspace_id
    from agentbus.client import BrokerTransportError

    published: list[dict[str, Any]] = []
    root = runner_artifact_dir(workspace, {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
                               1, fallback_runner_id=cfg.runner_id).parent
    for marker in sorted(root.glob("*/restore-ack.json")):
        try:
            saved = json.loads(marker.with_name("turn.json").read_text(encoding="utf-8"))
            marker_data = json.loads(marker.read_text(encoding="utf-8"))
            wake = WakeEnvelope(**saved["wake"])
            result = saved["result"]
            if not isinstance(wake.raw, dict):
                raise ValueError("invalid restored runner wake")
            if (marker_data != {"event_id": wake.event_id}
                    or marker.parent.name != str(wake.event_id)
                    or saved.get("runner_id") != cfg.runner_id
                    or saved.get("workspace_id") != ensure_workspace_id(workspace)
                    or saved.get("wake_digest") != _wake_digest(wake)
                    or not isinstance(result, dict)
                    or not isinstance(result.get("summary"), str)
                    or result.get("status") not in {"ok", "error", "suspended"}
                    or type(result.get("suppress_ack", False)) is not bool
                    or type(saved.get("scan_from_event_id")) is not int):
                raise ValueError("invalid restored runner checkpoint")
            observation = store.get_verified_event(wake.event_id, enforce_replay_window=False)
            if observation[0] is None:
                checkpoint_id = (
                    int(store._meta("checkpoint_event_id") or 0)
                    if hasattr(store, "_meta")
                    else int((store.status() or {}).get("checkpoint_event_id") or 0)
                )
                if observation[1].reason != "event_not_found" or wake.event_id > checkpoint_id:
                    raise ValueError("restored source event unavailable")
                current = wake
            else:
                current = rehydrate_wake(workspace, store, wake, allow_ineligible=True, observation=observation)
                if current is None or _wake_digest(current) != saved["wake_digest"]:
                    raise ValueError("restored source event does not match checkpoint")
            if cfg.intake.mode == "task_inbox" and current.to != cfg.producer_id:
                continue
            if not result.get("suppress_ack"):
                reply_to = current.from_agent or "agy"
                if reply_to == cfg.producer_id:
                    reply_to = current.from_agent or "all"
                    if reply_to in BROADCAST_TO:
                        reply_to = "agy"
                suspended = result["status"] == "suspended"
                if suspended and not _restored_wait_registered(workspace, cfg, current, result):
                    # The suspended checkpoint is written before its wait is
                    # registered. Keep the marker: checkpoint recovery registers
                    # the wait from it without restarting the adapter.
                    continue
                summary = result["summary"]
                if suspended and not summary.startswith("RUNNER_SUSPEND:"):
                    await_data = (result.get("detail") or {}).get("await") or {}
                    wait_id = await_data.get("wait_id")
                    summary = f"RUNNER_SUSPEND: event_id={wake.event_id}" + (f" wait_id={wait_id}" if wait_id else "")
                pub = publish_companion_ack(
                    store, workspace=workspace, cfg=cfg, wake=current,
                    reply_to=reply_to, summary=summary,
                    idempotency_key=(suspend_ack_idempotency_key(cfg.runner_id, wake.event_id)
                                     if suspended else None),
                    spill_context={"kind": "runner_suspend_ack" if suspended else "runner_ack",
                                   "runner_id": cfg.runner_id, "wake_event_id": wake.event_id},
                )
                if not pub.get("ok"):
                    continue
                if not pub.get("duplicate"):
                    published.append({
                        "event_id": wake.event_id, "status": "restored_ack",
                        "turn_status": result["status"], "ack_event_id": pub["event"].event_id,
                        "summary": summary,
                    })
            marker.unlink()
            sync_directory(marker.parent)
        except sqlite3.Error as exc:
            from agentbus.retry import is_transient_sqlite_error
            if not is_transient_sqlite_error(exc):
                raise
            log.exception("temporarily unavailable restored runner checkpoint marker %s", marker)
        except (ValueError, TypeError, KeyError, OSError, BrokerTransportError, RecursionError):
            log.exception("invalid or unavailable restored runner checkpoint marker %s", marker)
    return published


def _run_inbox_once(workspace: Path, cfg: RunnerConfig) -> list[dict[str, Any]]:
    from agentbus.client import BrokerTransport, BrokerTransportError
    root = workspace.resolve()
    runs_dir = Path(cfg.runs_dir)
    if not (runs_dir if runs_dir.is_absolute() else root / runs_dir).resolve().is_relative_to(root):
        raise ValueError("inbox runner runs_dir must be confined to workspace")
    path = root / cfg.intake.inbox_path
    if not path.resolve().is_relative_to(root):
        raise ValueError("intake.inbox_path must be confined to workspace")
    lease = cfg.intake.lease_ms
    interval = cfg.intake.renew_interval_ms
    if type(lease) is not int or type(interval) is not int or not 1 < lease <= 10**12 or not 0 < interval < lease:
        raise ValueError("invalid inbox lease or renewal interval")
    if cfg.producer_id not in cfg.accept_to:
        raise ValueError("inbox recipient must be accepted by runner")
    socket = cfg.intake.broker_socket
    broker = BrokerTransport(root, root / socket) if socket else None
    from agentbus.restore_lock import acquire_shared_restore_lock, release_restore_lock
    lock_fd = acquire_shared_restore_lock(root) if broker else None
    store = None
    try:
        store = broker if broker else EventStore(root)
        # Inbox runs report claim outcomes only; restored ACKs are a side effect.
        _reconcile_restore_acks(root, cfg, store)
        results = _process_inbox_claim(root, cfg, path, lease, interval, broker, store)
        try:
            if broker:
                outcomes = broker.tick_waits()
            else:
                from agentbus.task_inbox import TaskInbox

                with TaskInbox(path, workspace=root) as inbox:
                    outcomes = tick_waits(root, store, _inbox_eligible=inbox.sla_expiry_eligible,
                                          _inbox_fence=inbox.sla_expiry_fence)
            results.extend({"status": "wait_tick", **wr} for wr in outcomes)
        except (BrokerTransportError, OSError):
            log.exception("inbox wait tick transport failure")
        return results
    finally:
        try:
            if store is not None:
                store.close()
        finally:
            if lock_fd is not None:
                release_restore_lock(lock_fd)


def _wait_for_heartbeat(stop: threading.Event, interval: float) -> bool:
    """Wait interruptibly for the full interval without exceeding platform limits."""
    deadline = time.monotonic() + interval
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return stop.is_set()
        if stop.wait(min(remaining, threading.TIMEOUT_MAX)):
            return True


def _deadline_lock_factory() -> threading.Lock:
    return threading.Lock()


def _process_inbox_claim(root, cfg, path, lease, interval, broker, store):
    from agentbus.task_inbox import TaskInbox
    from agentbus.client import BrokerTransportError

    inbox = None if broker else TaskInbox(path, workspace=root)
    try:
        owner = f"{cfg.runner_id}:{uuid.uuid4().hex}"
        claim = (broker.task_claim(cfg.producer_id, owner, lease_ms=lease, expected_inbox=str(path), runner_id=cfg.runner_id, reconcile_sla=True) if broker
                 else inbox.claim(cfg.producer_id, owner, lease_ms=lease, runner_id=cfg.runner_id, reconcile_sla=True))
        if claim is None:
            return []
        details = claim["claim"] if broker else vars(claim)
        stop = threading.Event()
        lost = threading.Event()
        deadline_lock = _deadline_lock_factory()
        confirmed_deadline = time.monotonic() + max(0, details["lease_until_ms"] / 1000 - time.time())

        def extend_deadline(started):
            nonlocal confirmed_deadline
            with deadline_lock:
                confirmed_deadline = max(confirmed_deadline, started + lease / 1000)

        def heartbeat() -> None:
            other = None
            try:
                if not broker:
                    other = TaskInbox(path, workspace=root)
                delay = interval / 1000
                while True:
                    with deadline_lock:
                        remaining = max(0, confirmed_deadline - time.monotonic())
                    if _wait_for_heartbeat(stop, min(delay, remaining)):
                        return
                    with deadline_lock:
                        if time.monotonic() >= confirmed_deadline:
                            lost.set()
                            return
                        renewal_deadline = confirmed_deadline
                    try:
                        renewal_started = time.monotonic()
                        ok = (broker.task_renew(claim, lease_ms=lease, deadline=renewal_deadline) if broker
                              else other.renew(claim, lease_ms=lease))
                    except (BrokerTransportError, sqlite3.Error, OSError):
                        log.exception("transient inbox lease renewal error")
                        with deadline_lock:
                            if time.monotonic() >= confirmed_deadline:
                                lost.set()
                                return
                        delay = min(interval / 1000, 0.1)
                        continue
                    if not ok:
                        lost.set()
                        return
                    extend_deadline(renewal_started)
                    delay = interval / 1000
            except Exception:
                log.exception("inbox lease renewal failed")
                lost.set()
            finally:
                if other:
                    other.close()

        worker = threading.Thread(target=heartbeat, daemon=True)
        worker.start()
        result = None
        error = None
        retry = False
        phase: dict[str, bool] = {}
        checkpoint: Path | None = None
        intent: Path | None = None
        intent_owner = {"owner": details["owner"], "fence": details["fence"],
                        "runner_id": cfg.runner_id, "runs_dir": cfg.runs_dir}

        def defer_or_hold(exc: BaseException) -> tuple[bool, str | None]:
            # Retry only when no adapter effect can be lost: before the
            # adapter starts, or once its outcome is durably checkpointed.
            if not phase.get("adapter_started") or phase.get("checkpointed"):
                return True, None
            return False, f"{_UNKNOWN_OUTCOME_REASON} ({type(exc).__name__}: {exc})"

        def retained_wake_check() -> WakeEnvelope:
            from agentbus.runner.wait_store import WaitStore, build_resume_payload
            resume = candidate.payload.get("resume")
            wait_id = resume.get("wait_id") if isinstance(resume, dict) else None
            try:
                wait = WaitStore(root)._load_strict(wait_id) if isinstance(wait_id, str) else None
            except (OSError, ValueError, TypeError, UnicodeDecodeError, RecursionError):
                wait = None
            try:
                resume_causation = int(wait.chain_key) if wait else None
            except (TypeError, ValueError):
                resume_causation = wait.origin_event_id
            direct_resume = bool(
                record.get("source") == "resume" and wait and wait.resume_published
                and wait.resume_event_id == candidate.event_id
                and wait.producer_id == cfg.producer_id
                and (wait.runner_id or wait.producer_id) == cfg.runner_id
                and wait.fulfilled_by is not None
                and record.get("topic") == "okf/handoff"
                and record.get("causation_id") == resume_causation
                and candidate.payload == build_resume_payload(
                    wait, fulfilled_by=wait.fulfilled_by,
                    status=wait.claim_resume_status, reason=wait.claim_reason,
                )
            )
            has_receipt = store.verify_inbox_receipt(candidate.event_id, cfg.producer_id, details["envelope_json"])
            if not has_receipt and not direct_resume:
                raise ValueError("inbox delivery receipt unavailable")
            from agentbus.identity import IDENTITY_DIR, configured as identity_configured, verify_envelope
            configured_identity = identity_configured(root)
            identity_files = (root / IDENTITY_DIR / name for name in
                              ("trust-root.json", "policy.json", "registry.json"))
            if not configured_identity and any(path.exists() or path.is_symlink() for path in identity_files):
                raise ValueError("incomplete workspace identity configuration")
            if not direct_resume:
                candidate.identity_verified = False
                candidate.verification_reason = "legacy_unverified"
            if configured_identity and not direct_resume:
                protected = protected_trust(root)
                payload = record.get("payload")
                if not isinstance(payload, dict):
                    raise ValueError("invalid retained payload")
                if not record.get("identity_envelope"):
                    candidate.identity_verified = False
                    candidate.verification_reason = "legacy_unverified"
                    if protected:
                        raise ValueError("retained inbox identity rejected")
                else:
                    verified = verify_envelope(
                        root, record.get("identity_envelope"),
                        stored_payload={k: v for k, v in payload.items() if k != "artifacts"},
                        artifacts=payload.get("artifacts", []),
                        expected_topic=record.get("topic"),
                        expected_producer=record.get("producer_id"),
                        expected_schema_version=record.get("schema_version"),
                        expected_causation_id=record.get("causation_id"),
                        **({"expected_idempotency_key": record.get("signed_idempotency_key", record.get("idempotency_key"))}
                           if "signed_idempotency_key" in record or "idempotency_key" in record else {}),
                        expected_trace_id=record.get("trace_id"),
                        enforce_replay_window=False,
                    )
                    candidate.identity_verified = verified.verified
                    candidate.verification_reason = verified.reason
                    if protected and not verified.verified:
                        raise ValueError("retained inbox identity rejected")
            if record.get("source") == "resume" or isinstance(candidate.payload.get("resume"), dict):
                if not wait or not wait.resume_published or wait.resume_event_id != candidate.event_id or wait.producer_id != cfg.producer_id or (wait.runner_id or wait.producer_id) != cfg.runner_id:
                    raise ValueError("resume publication unavailable")
                candidate.source = "resume"
            return candidate

        try:
            record = json.loads(details["envelope_json"])
            if not isinstance(record, dict) or record.get("event_id") != details["event_id"]:
                raise ValueError("invalid inbox envelope")
            candidate = envelope_from_queue_record(record, producer_fallback=True)
            if candidate is None:
                raise ValueError("invalid inbox event")
            candidate.source = "task_inbox"
            event, verification = store.get_verified_event(candidate.event_id, enforce_replay_window=False)
            if event is None or verification.reason == "event_not_found":
                if event is None and verification.reason != "event_not_found":
                    raise ValueError("inbox source event unavailable")
                wake = retained_wake_check()
            else:
                wake = rehydrate_wake(root, store, candidate, allow_ineligible=True, observation=(event, verification))
            if wake is None or wake.to != cfg.producer_id:
                raise ValueError("inbox source event unauthorized")
            budget = ChainBudget(runner_state_path(root, cfg.runner_id), cfg.budget.max_turns_per_chain, strict=True)
            checkpoint = runner_artifact_dir(
                root, {"runs_dir": cfg.runs_dir, "_runner_id": cfg.runner_id},
                wake.event_id, fallback_runner_id=cfg.runner_id,
            ) / "turn.json"
            def check_lease():
                nonlocal confirmed_deadline
                with deadline_lock:
                    if lost.is_set():
                        raise _LeaseLostError("inbox lease lost")
                    try:
                        renewal_started = time.monotonic()
                        valid = (broker.task_renew(claim, lease_ms=lease, deadline=confirmed_deadline) if broker
                                 else inbox.renew(claim, lease_ms=lease))
                    except PermissionError as exc:
                        lost.set()
                        raise _LeaseLostError("inbox lease lost") from exc
                    except BrokerTransportError as exc:
                        if str(exc) not in {"broker_unavailable", "broker_store_busy"}:
                            lost.set()
                            raise _LeaseLostError("inbox lease lost") from exc
                        if time.monotonic() >= confirmed_deadline:
                            lost.set()
                        raise
                    except (sqlite3.Error, OSError):
                        if time.monotonic() >= confirmed_deadline:
                            lost.set()
                        raise
                    if not valid:
                        lost.set()
                        raise _LeaseLostError("inbox lease lost")
                    confirmed_deadline = max(confirmed_deadline, renewal_started + lease / 1000)

            def assert_lease():
                with deadline_lock:
                    if lost.is_set() or time.monotonic() >= confirmed_deadline:
                        lost.set()
                        raise _LeaseLostError("inbox lease lost before adapter execution")

            intent_key = hashlib.sha256(
                f"{path.resolve()}\0{cfg.producer_id}\0{details['event_id']}".encode()
            ).hexdigest()
            candidate_intent = root / ".agentbus" / "execution-intents" / f"{intent_key}.json"
            if not candidate_intent.parent.resolve().is_relative_to(root):
                raise ValueError(
                    f"{_UNKNOWN_OUTCOME_REASON}: execution intent path must be confined to workspace"
                )
            intent = candidate_intent
            if not checkpoint.is_file() and intent.exists():
                try:
                    prior_intent = json.loads(intent.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError, RecursionError):
                    prior_intent = None
                if isinstance(prior_intent, dict):
                    pair = {"owner": prior_intent.get("owner"), "fence": prior_intent.get("fence")}
                    if ((prior_intent.get("stage") == "reserved" or pair in (details.get("prestart_safe") or ()))
                            and prior_intent.get("event_id") == details["event_id"]
                            and prior_intent.get("recipient") == cfg.producer_id):
                        cleanup_failed = False
                        try:
                            _clear_execution_intent(intent, expected=prior_intent)
                        except OSError:
                            log.exception("could not clear attested execution intent")
                            cleanup_failed = True
                        if cleanup_failed or intent.exists():
                            try:
                                recorded = (broker.task_record_prestart_safe(claim) if broker
                                            else inbox.record_prestart_safe(claim))
                            except (OSError, sqlite3.Error, BrokerTransportError) as exc:
                                raise _LeaseLostError("inbox prestart attestation unavailable") from exc
                            if not recorded:
                                raise _LeaseLostError("inbox prestart fence rejected")
                            try:
                                released = (broker.task_defer_retry(claim, checkpoint_runner_id=None) if broker
                                            else inbox.defer_retry(claim, checkpoint_runner_id=None))
                            except BrokerTransportError as exc:
                                if str(exc) not in {"broker_unavailable", "broker_store_busy"}:
                                    raise
                                return [{"event_id": details["event_id"], "status": "retry_pending"}]
                            except sqlite3.Error as exc:
                                from agentbus.retry import is_transient_sqlite_error
                                if broker is not None or not is_transient_sqlite_error(exc):
                                    raise
                                return [{"event_id": details["event_id"], "status": "retry_pending"}]
                            except OSError:
                                return [{"event_id": details["event_id"], "status": "retry_pending"}]
                            if not released:
                                raise _LeaseLostError("inbox retry fence rejected")
                            return [{"event_id": details["event_id"], "status": "retry_deferred"}]
            if not checkpoint.is_file() and intent.exists():
                # A predecessor may have checkpointed just before its ownership
                # fence was lost. Preserve the durable outcome across runners.
                try:
                    intent_data = json.loads(intent.read_text(encoding="utf-8"))
                    prior_id = intent_data.get("runner_id") if isinstance(intent_data, dict) else None
                    if not isinstance(prior_id, str) or not prior_id:
                        raise ValueError("missing runner id")
                    prior_runs_dir = intent_data.get("runs_dir", cfg.runs_dir)
                    if not isinstance(prior_runs_dir, str) or not prior_runs_dir:
                        raise ValueError("invalid prior runs directory")
                    prior = runner_artifact_dir(
                        root, {"runs_dir": prior_runs_dir, "_runner_id": prior_id},
                        wake.event_id, fallback_runner_id=cfg.runner_id,
                    ) / "turn.json"
                    if not prior.resolve().is_relative_to(root.resolve()):
                        raise ValueError("prior checkpoint outside workspace")
                    saved = json.loads(prior.read_text(encoding="utf-8"))
                    from agentbus.workspace_identity import ensure_workspace_id
                    if (not isinstance(saved, dict) or saved.get("runner_id") != prior_id
                            or saved.get("workspace_id") != ensure_workspace_id(root)
                            or not isinstance(saved.get("wake"), dict)
                            or saved["wake"].get("event_id") != wake.event_id
                            or saved.get("wake_digest") != _wake_digest(wake)
                            or _wake_digest(WakeEnvelope(**saved["wake"])) != _wake_digest(wake)
                            or not isinstance(saved.get("result"), dict)
                            or not isinstance(saved["result"].get("summary"), str)
                            or saved["result"].get("status") not in {"ok", "error", "suspended"}
                            or type(saved.get("scan_from_event_id")) is not int):
                        raise ValueError("invalid prior checkpoint")
                except (OSError, ValueError, TypeError):
                    pass
                else:
                    write_synced_json(checkpoint, {**saved, "runner_id": cfg.runner_id})
            if _unknown_outcome_markers(checkpoint) or (not checkpoint.is_file() and intent.exists()):
                raise ValueError(_UNKNOWN_OUTCOME_REASON)

            def record_checkpoint_owner() -> None:
                owned = (broker.task_record_checkpoint(claim, runner_id=cfg.runner_id) if broker
                         else inbox.record_checkpoint_owner(claim, runner_id=cfg.runner_id))
                if not owned:
                    lost.set()
                    raise _LeaseLostError("inbox checkpoint ownership fence rejected")

            result = process_envelope(root, cfg, wake, store=store, budget=budget,
                                      done_path=Path(), done=set(), resume_only=checkpoint.is_file(),
                                      lease_lost=lost, lease_check=check_lease, lease_assert=assert_lease, phase=phase,
                                      retained_wake_check=retained_wake_check, execution_intent=intent,
                                      execution_intent_owner=intent_owner,
                                      record_checkpoint_owner=record_checkpoint_owner,
                                      checkpoint_expected=details.get("checkpoint_expected", False),
                                      observed_timeout=event is not None and event.status == "TIMEOUT_FAILED")
            if result.get("status") in {"sla_pending", "sla_held"}:
                retry = True
        except _LeaseLostError:
            lost.set()
        except BrokerTransportError as exc:
            if str(exc) in {"broker_unavailable", "broker_store_busy"}:
                log.exception("inbox broker unavailable")
                retry, error = defer_or_hold(exc)
            else:
                log.exception("inbox broker error")
                error = str(exc) or type(exc).__name__
        except OSError as exc:
            log.exception("inbox infrastructure failure")
            retry, error = defer_or_hold(exc)
        except sqlite3.Error as exc:
            from agentbus.retry import is_transient_sqlite_error

            if is_transient_sqlite_error(exc):
                log.exception("inbox transient sqlite error")
                retry, error = defer_or_hold(exc)
            else:
                log.exception("inbox turn failed")
                error = str(exc) or type(exc).__name__
        except Exception as exc:
            log.exception("inbox turn failed")
            error = str(exc) or type(exc).__name__
        finally:
            stop.set()
            worker.join(timeout=10)
        if checkpoint is not None and phase.get("adapter_started") and not phase.get("checkpointed"):
            # Must be durable before any broker call that may fail and leave
            # the claim to expire and be reclaimed.
            try:
                write_synced_json(checkpoint.with_name(_UNKNOWN_OUTCOME), {
                    "runner_id": cfg.runner_id, "event_id": details["event_id"],
                })
            except OSError:
                log.exception("could not record unknown adapter outcome")
        if worker.is_alive() or lost.is_set():
            raise RuntimeError("inbox lease renewal lost or did not stop; claim retained")
        if not retry and error is None and result.get("ack_spillover"):
            # Retry the durable checkpoint even when the adapter returned an error.
            retry = True
        if (not retry and error is None
                and result.get("status") in {"processed", "suspended", "skipped", "sla_expired"}
                and result.get("ok", True)):
            completion = _complete_fenced_claim(broker, inbox, claim)
            if completion == "completed":
                _clear_unknown_outcome(checkpoint)
                return [result]
            if completion == "held":
                return [{"event_id": details["event_id"], "status": "retry_pending"}]
            retry = True
        if retry:
            if intent is not None and not phase.get("adapter_started"):
                # A failed intent write (e.g. its directory sync) can leave the
                # file behind although the adapter never started; the next
                # claim would mistake this safe retry for an unknown outcome.
                cleanup_failed = False
                try:
                    own_intent = {"event_id": details["event_id"], "recipient": cfg.producer_id, **intent_owner}
                    if not _clear_execution_intent(intent, expected={**own_intent, "stage": "reserved"}):
                        _clear_execution_intent(intent, expected={**own_intent, "stage": "started"})
                except OSError:
                    log.exception("could not clear unused execution intent event_id=%s", details["event_id"])
                    cleanup_failed = True
                if cleanup_failed or intent.exists():
                    try:
                        recorded = (broker.task_record_prestart_safe(claim) if broker
                                    else inbox.record_prestart_safe(claim))
                    except BrokerTransportError as exc:
                        if str(exc) not in {"broker_unavailable", "broker_store_busy"}:
                            raise
                        return [{"event_id": details["event_id"], "status": "retry_pending"}]
                    except sqlite3.Error as exc:
                        from agentbus.retry import is_transient_sqlite_error

                        if broker is not None or not is_transient_sqlite_error(exc):
                            raise
                        return [{"event_id": details["event_id"], "status": "retry_pending"}]
                    except OSError:
                        return [{"event_id": details["event_id"], "status": "retry_pending"}]
                    if not recorded:
                        raise _LeaseLostError("inbox prestart fence rejected")
            try:
                checkpointed = bool(checkpoint is not None and (phase.get("checkpointed") or checkpoint.is_file()))
                checkpoint_runner_id = cfg.runner_id if checkpointed else None
                released = (broker.task_defer_retry(claim, checkpoint_runner_id=checkpoint_runner_id) if broker
                            else inbox.defer_retry(claim, checkpoint_runner_id=checkpoint_runner_id))
            except BrokerTransportError as exc:
                if str(exc) not in {"broker_unavailable", "broker_store_busy"}:
                    raise
                return [{"event_id": details["event_id"], "status": "retry_pending"}]
            except sqlite3.Error as exc:
                from agentbus.retry import is_transient_sqlite_error
                if broker is not None or not is_transient_sqlite_error(exc):
                    raise
                return [{"event_id": details["event_id"], "status": "retry_pending"}]
            except OSError:
                return [{"event_id": details["event_id"], "status": "retry_pending"}]
            if not released:
                raise _LeaseLostError("inbox retry fence rejected")
            return [{"event_id": details["event_id"], "status": "retry_deferred"}]
        reason = (error or f"runner outcome: {result.get('status')}")[:500]
        # The intent and outcome markers are the replay block for an unknown
        # outcome; they stay until an operator reconciles the effects.
        unknown = (bool(phase.get("adapter_started") and not phase.get("checkpointed"))
                   or reason.startswith(_UNKNOWN_OUTCOME_REASON))
        ok = (broker.task_quarantine(claim, reason=reason, unknown_outcome=unknown) if broker
              else inbox.quarantine_claim(claim, actor=owner, reason=reason, unknown_outcome=unknown))
        if not ok:
            raise RuntimeError("inbox quarantine fence rejected")
        if not unknown:
            _clear_unknown_outcome(checkpoint)
            if intent is not None:
                _clear_execution_intent(intent, expected={
                    "event_id": details["event_id"], "recipient": cfg.producer_id, **intent_owner, "stage": "reserved",
                })
        return [{"event_id": details["event_id"], "status": "quarantined", "reason": reason}]
    finally:
        if inbox:
            inbox.close()


def _unknown_outcome_markers(checkpoint: Path | None) -> list[Path]:
    # Claims are not runner-affine: any eligible runner ID for the recipient
    # can reclaim the task, so the fence must be visible across runner dirs.
    if checkpoint is None:
        return []
    runs_dir = checkpoint.parent.parent.parent
    return sorted(runs_dir.glob(f"*/{checkpoint.parent.name}/{_UNKNOWN_OUTCOME}"))


def _clear_unknown_outcome(checkpoint: Path | None) -> None:
    for marker in _unknown_outcome_markers(checkpoint):
        with suppress(OSError):
            marker.unlink(missing_ok=True)


def _complete_fenced_claim(broker, inbox, claim) -> str:
    """Complete the held claim, classifying transient faults for replay.

    Returns "completed", "retry" (the completion observably was not applied,
    so deferring replays the durable checkpoint and completes once), or "held"
    (the remote outcome is unknowable; the claim stays CLAIMED rather than
    risking a second completion attempt).
    """
    from agentbus.client import BrokerTransportError
    from agentbus.retry import is_transient_sqlite_error

    try:
        ok = broker.task_complete(claim) if broker else inbox.complete(claim)
    except PermissionError:
        raise  # stale fence: never a clean retry
    except BrokerTransportError as exc:
        if str(exc) == "broker_store_busy":
            return "retry"
        if str(exc) != "broker_unavailable":
            raise
        return _recheck_remote_completion(broker, claim)
    except sqlite3.Error as exc:
        if broker is not None or not is_transient_sqlite_error(exc):
            raise
        return "retry"
    except OSError:
        if broker is not None:
            raise
        return "retry"  # TimeoutError/OSError roll the local write back
    if not ok:
        raise RuntimeError("inbox completion fence rejected")
    return "completed"


def _recheck_remote_completion(broker, claim) -> str:
    # A failed broker completion may still have been applied remotely. Defer
    # only when the task is observably still this claim; otherwise hold it.
    details = claim.get("claim") if isinstance(claim, dict) else None
    task_id = details.get("task_id") if isinstance(details, dict) else None
    if type(task_id) is not int:
        return "held"
    try:
        task = broker.task_show(task_id)
    except Exception:  # noqa: BLE001 -- an unreachable broker means "held"
        log.exception("inbox completion re-check failed")
        return "held"
    if not isinstance(task, dict):
        return "held"
    if task.get("status") == "DONE":
        return "completed"
    if (task.get("status") == "CLAIMED" and task.get("owner") == details.get("owner")
            and task.get("fence") == details.get("fence")):
        return "retry"
    return "held"


def run_loop(workspace: Path, cfg: RunnerConfig, *, once: bool = False) -> int:
    """Run until interrupted, or a single drain if once=True. Return exit code."""
    logging.basicConfig(
        level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )
    if once:
        results = run_once(workspace, cfg)
        log.info("run --once processed=%s", len(results))
        print(json.dumps({"processed": len(results), "results": results}, indent=2))
        return 0

    log.info(
        "runner up runner_id=%s intake=%s producer=%s",
        cfg.runner_id,
        cfg.intake.mode,
        cfg.producer_id,
    )
    while True:
        try:
            results = run_once(workspace, cfg)
        except KeyboardInterrupt:
            raise
        except Exception:  # noqa: BLE001 -- keep one poison turn from killing service
            log.exception("runner iteration failed; continuing after backoff")
            time.sleep(max(0.05, cfg.poll_interval_ms / 1000.0))
            continue
        if results:
            log.info("batch size=%s", len(results))
        time.sleep(max(0.05, cfg.poll_interval_ms / 1000.0))
