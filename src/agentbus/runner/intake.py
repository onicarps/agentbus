"""Dual intake: webhook JSONL queue + classical WAKE file."""

from __future__ import annotations

import json
import logging
import os
import re
import stat
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator

from agentbus.identity import configured as identity_configured, load_trust_state
from agentbus.runner.types import WakeEnvelope
from agentbus.wake_queue import _resume_lock
from agentbus.wake_mailbox import ensure_directory, positive_int64, quarantine_legacy_wake, read_mailbox, reject_json_constant, sync_directory

if TYPE_CHECKING:
    from agentbus.store import EventStore

# int() also accepts Unicode digits/whitespace, signs and underscores; strict
# ledger records are exactly the ASCII decimal IDs append_done_id writes.
_STRICT_DONE_ID = re.compile(rb"[0-9]+")


def load_done_ids(path: Path, *, strict: bool = False) -> set[int]:
    ensure_directory(path.parent)
    with _resume_lock(path, suffix=".lock"):
        return _load_done_ids_locked(path, strict=strict)


def _load_done_ids_locked(path: Path, *, strict: bool) -> set[int]:
    if not path.exists():
        return set()
    done: set[int] = set()
    body = path.read_bytes()
    if not strict:
        for line in body.decode("utf-8").splitlines():
            try:
                done.add(int(line.strip()))
            except ValueError:
                continue
        return done
    prefix = body[:body.rfind(b"\n") + 1]
    # Only LF frames records: splitlines()/strip() would also split or trim
    # \v, \f, bare \r, \x85 and U+2028, manufacturing completed IDs.
    for line in prefix.split(b"\n"):
        line = line.removesuffix(b"\r")
        if not line:
            continue
        if not _STRICT_DONE_ID.fullmatch(line) or not 0 < int(line) <= 2**63 - 1:
            raise ValueError(f"corrupt runner done ledger {path}")
        done.add(int(line))
    if prefix != body:
        # Preserve all observed bytes before discarding an uncommitted tail.
        quarantine_legacy_wake(path, body)
        with path.open("r+b") as stream:
            stream.truncate(len(prefix))
            stream.flush()
            os.fsync(stream.fileno())
        logging.getLogger("agentbus.runner").error("interrupted done tail retained separately: %s", path)
    # A visible full line may follow a failed append sync. Never trust it
    # until this observer has completed the same persistence barriers.
    with path.open("r+b") as stream:
        os.fsync(stream.fileno())
    ensure_directory(path.parent)
    sync_directory(path.parent)
    return done


def append_done_id(path: Path, event_id: int) -> None:
    ensure_directory(path.parent)
    with _resume_lock(path, suffix=".lock"):
        with path.open("a", encoding="utf-8") as fh:
            fh.write(f"{event_id}\n")
            fh.flush()
            os.fsync(fh.fileno())
        sync_directory(path.parent)


def _payload_fields(payload: dict[str, Any] | None) -> tuple[str, str, str]:
    p = payload if isinstance(payload, dict) else {}
    return (
        str(p.get("from") or ""),
        str(p.get("to") or ""),
        str(p.get("summary") or ""),
    )


def envelope_from_queue_record(rec: dict[str, Any], *, producer_fallback: bool = False) -> WakeEnvelope | None:
    event_id = rec.get("event_id")
    if event_id is None and isinstance(rec.get("raw"), dict):
        event_id = rec["raw"].get("event_id")
    try:
        eid = positive_int64(event_id)
    except (TypeError, ValueError):
        return None

    raw_wake = rec.get("raw") if isinstance(rec.get("raw"), dict) else {}
    payload = rec.get("payload")
    if not isinstance(payload, dict):
        payload = (
            raw_wake.get("payload") if isinstance(raw_wake.get("payload"), dict) else {}
        )
    if not isinstance(payload, dict):
        payload = {}

    frm, to, summary = _payload_fields(payload)
    if not frm:
        frm = str(rec.get("from") or (rec.get("producer_id") if producer_fallback else "") or "")
    if not to:
        to = str(rec.get("to") or "")
    if not summary:
        summary = str(rec.get("summary") or "")

    topic = str(rec.get("topic") or raw_wake.get("topic") or "okf/handoff")
    causation = rec.get("causation_id")
    if causation is None:
        causation = raw_wake.get("causation_id")
    try:
        causation_id = positive_int64(causation) if causation is not None else None
    except (TypeError, ValueError, OverflowError):
        return None

    trace = rec.get("trace_id") or raw_wake.get("trace_id")
    return WakeEnvelope(
        event_id=eid,
        topic=topic,
        from_agent=frm,
        to=to,
        summary=summary,
        payload=payload,
        source="webhook_queue",
        raw=rec,
        causation_id=causation_id,
        trace_id=str(trace) if trace else None,
    )


def envelope_from_wake_file(data: dict[str, Any]) -> WakeEnvelope | None:
    eid = data.get("event_id")
    if type(eid) is not int or not 0 < eid <= 2**63 - 1:
        return None
    payload = data.get("payload") if isinstance(data.get("payload"), dict) else {}
    frm, to, summary = _payload_fields(payload)
    causation = data.get("causation_id")
    try:
        causation_id = positive_int64(causation) if causation is not None else None
    except (TypeError, ValueError, OverflowError):
        return None
    # v0.16 synthetic resume wakes tag source=resume in the wake body
    src = str(data.get("source") or "wake_file")
    if src not in ("wake_file", "webhook_queue", "resume"):
        src = "wake_file"
    return WakeEnvelope(
        event_id=eid,
        topic=str(data.get("topic") or "okf/handoff"),
        from_agent=frm,
        to=to,
        summary=summary,
        payload=payload,
        source=src,
        raw=data,
        causation_id=causation_id,
        trace_id=str(data["trace_id"]) if data.get("trace_id") else None,
    )


def iter_queue_envelopes(queue_path: Path, done: set[int]) -> Iterator[WakeEnvelope]:
    if not queue_path.is_file():
        return
    with queue_path.open("rb") as fh:
        for raw_line in fh:
            # Decode per record: one damaged line must not hide later wakes.
            try:
                line = raw_line.decode("utf-8").strip()
            except UnicodeDecodeError:
                continue
            if not line:
                continue
            try:
                rec = json.loads(line, parse_constant=reject_json_constant)
            except (ValueError, RecursionError):
                continue
            if not isinstance(rec, dict):
                continue
            env = envelope_from_queue_record(rec)
            if env is None or env.event_id in done:
                continue
            yield env


def read_wake_file(path: Path, done: set[int]) -> WakeEnvelope | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    env = envelope_from_wake_file(data)
    if env is None or env.event_id in done:
        return None
    return env


def read_file_intake(path: Path, done: set[int]) -> list[WakeEnvelope]:
    """Merge the durable mailbox and legacy slot without a high-water replay."""
    pending: dict[int, WakeEnvelope] = {}
    try:
        primary_records = read_mailbox(path, skip_ids=done)
    except (OSError, ValueError):
        logging.getLogger("agentbus.runner").exception("primary wake mailbox is unreadable: %s", path)
        primary_records = []
    for record in primary_records:
        env = envelope_from_wake_file(record)
        if env is not None and env.event_id not in done:
            env.source = "wake_mailbox"
            pending.setdefault(env.event_id, env)
    try:
        legacy_records = read_mailbox(Path(str(path) + ".legacy"), skip_ids=done)
    except (OSError, ValueError) as exc:
        logging.getLogger("agentbus.runner").error(
            "legacy wake mailbox is unreadable: %s (%s)", path, type(exc).__name__,
        )
        legacy_records = []
    for record in legacy_records:
        env = envelope_from_wake_file(record)
        if env is not None and env.event_id not in done:
            env.source = "legacy_wake"
            pending.setdefault(env.event_id, env)
    # Legacy-only audit-mode synthetic wakes retain their original compatibility.
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                logging.getLogger("agentbus.runner").error("legacy wake is not a regular file: %s", path)
                return [pending[eid] for eid in sorted(pending)]
            body = stream.read()
    except FileNotFoundError:
        legacy = None
    except OSError as exc:
        logging.getLogger("agentbus.runner").error(
            "legacy wake is unreadable; durable mailbox retained: %s (%s: %s)", path, type(exc).__name__, exc,
        )
        legacy = None
    else:
        try:
            data = json.loads(body, parse_constant=reject_json_constant)
            if not isinstance(data, dict) or (legacy := envelope_from_wake_file(data)) is None:
                raise ValueError(f"invalid legacy wake {path}")
        except (ValueError, UnicodeError, RecursionError):
            legacy = None
            try:
                quarantine_legacy_wake(path, body)
            except (OSError, ValueError) as exc:
                # The durable lanes are already collected; quarantine only
                # retains evidence for the replaceable compatibility slot.
                logging.getLogger("agentbus.runner").error(
                    "invalid legacy wake left in place; quarantine failed: %s (%s: %s)",
                    path, type(exc).__name__, exc,
                )
            else:
                logging.getLogger("agentbus.runner").error("invalid legacy wake retained separately: %s", path)
        if legacy is not None and legacy.event_id in done:
            legacy = None
    if legacy is not None:
        pending.setdefault(legacy.event_id, legacy)
    return [pending[eid] for eid in sorted(pending)]


def protected_trust(workspace: Path) -> bool:
    """Return whether configured identity requires verified source events."""
    state = load_trust_state(workspace) if identity_configured(workspace) else None
    return state is not None and state.mode in {"protected", "strict"}


def rehydrate_wake(
    workspace: Path,
    store: "EventStore",
    candidate: WakeEnvelope,
    *,
    allow_ineligible: bool = False,
    observation: tuple | None = None,
) -> WakeEnvelope | None:
    """Replace caller-controlled wake content with the persisted event.

    Audit mode preserves legacy synthetic wakes for migration compatibility.
    Protected and strict modes fail closed unless the event exists and its
    AgentID envelope verifies from untrusted storage.
    """
    protected = protected_trust(workspace)
    event, verification = observation if observation is not None else store.get_verified_event(candidate.event_id)
    if event is None:
        if protected or candidate.source == "wake_mailbox":
            logging.getLogger("agentbus.runner").error(
                "wake event_id=%s cannot be rehydrated; retained for reconciliation",
                candidate.event_id,
            )
            return None
        candidate.verification_reason = "legacy_synthetic_wake"
        return candidate
    if protected and not verification.verified:
        logging.getLogger("agentbus.runner").error(
            "wake event_id=%s authentication rejected: %s",
            candidate.event_id, verification.reason,
        )
        return None
    if event.status != "PUBLISHED" and not allow_ineligible:
        logging.getLogger("agentbus.runner").error(
            "wake event_id=%s status=%s is not executable; retained",
            candidate.event_id, event.status,
        )
        return None
    payload = event.payload if isinstance(event.payload, dict) else {}
    frm, to, summary = _payload_fields(payload)
    return WakeEnvelope(
        event_id=event.event_id,
        topic=event.topic,
        from_agent=frm or event.producer_id,
        to=to,
        summary=summary,
        payload=payload,
        source=f"{candidate.source}:store",
        raw={"wake": candidate.raw, "event": event.to_dict()},
        causation_id=event.causation_id,
        trace_id=event.trace_id,
        identity_verified=verification.verified,
        verification_reason=verification.reason,
    )
