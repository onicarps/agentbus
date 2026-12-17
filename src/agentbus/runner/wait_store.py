"""Durable wait registrations + pure predicate/resume helpers (v0.16)."""

from __future__ import annotations

import json
import logging
import math
import os
import re
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from agentbus.runner.types import WakeEnvelope
from agentbus.wake_mailbox import ensure_directory, sync_directory, write_synced_json

log = logging.getLogger("agentbus.runner.wait_store")

DEFAULT_TIMEOUT_HOURS = 4
MAX_TIMEOUT_HOURS = 24
WAITS_DIRNAME = "waits"
CURSOR_FILENAME = "_cursor.json"

# Strict wait-id / agent-id grammar. Reject traversal, collisions, and reserved
# internal names (anything beginning with "_", e.g. the cursor file).
WAIT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
AGENT_ID_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"
    r"(?:/subagent/[A-Za-z0-9][A-Za-z0-9_.-]{0,63})?$"
)


def validate_agent_id(value: str) -> str:
    """Return ``value`` if it matches the agent-id grammar, else raise ValueError."""
    v = (value or "").strip()
    if not AGENT_ID_PATTERN.match(v):
        raise ValueError(f"invalid agent id: {value!r}")
    return v


def _atomic_write(path: Path, text: str) -> None:
    """Write via a unique same-directory temp file + os.replace (concurrency safe)."""
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass

# Terminal wait statuses — no further live resumes.
TERMINAL_STATUSES = frozenset({"fulfilled", "timeout", "cancelled"})
# In-flight claim: exclusive owner is completing publish + intake delivery.
CLAIMING_STATUS = "fulfilling"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso(now: datetime | None = None) -> str:
    dt = now or utc_now()
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(ts: str) -> datetime | None:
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


def clamp_timeout_hours(hours: float | int | None) -> float:
    if hours is None:
        return float(DEFAULT_TIMEOUT_HOURS)
    h = float(hours)
    if not math.isfinite(h) or h <= 0:
        return float(DEFAULT_TIMEOUT_HOURS)
    return min(h, float(MAX_TIMEOUT_HOURS))


def timeout_hours_from(minutes: float | int | None, hours: float | int | None) -> float:
    """Resolve effective timeout hours; fractional values are honored (F5).

    ``--timeout-minutes`` takes precedence over ``--timeout-hours`` when both
    are given. Non-finite or non-positive values fall back to the other
    argument, then the default. Returns hours (minutes are converted).
    """
    for is_minutes, value in ((True, minutes), (False, hours)):
        if value is None:
            continue
        try:
            v = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(v) and v > 0:
            return min(v / 60.0 if is_minutes else v, float(MAX_TIMEOUT_HOURS))
    return float(DEFAULT_TIMEOUT_HOURS)


def new_wait_id() -> str:
    return f"w_{uuid.uuid4().hex[:12]}"


@dataclass
class WaitPredicate:
    """Predicate for matching bus events against a wait.

    Primary keys: from_any + causation_id. Typed signed action filters are
    authoritative for privileged transitions; summary_contains is legacy UX.
    """

    causation_id: int | None = None
    from_any: list[str] = field(default_factory=list)
    summary_contains: str | None = None
    action_type: str | None = None
    action_result: str | None = None
    topic: str = "okf/handoff"

    def to_dict(self) -> dict[str, Any]:
        return {
            "causation_id": self.causation_id,
            "from_any": list(self.from_any),
            "summary_contains": self.summary_contains,
            "action_type": self.action_type,
            "action_result": self.action_result,
            "topic": self.topic,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> WaitPredicate:
        d = data if isinstance(data, dict) else {}
        from_any = d.get("from_any") or []
        if isinstance(from_any, str):
            from_any = [from_any]
        cid = d.get("causation_id")
        if cid is not None and type(cid) is not int:
            raise ValueError("predicate causation_id must be an integer or null")
        causation_id = cid
        sc = d.get("summary_contains")
        return cls(
            causation_id=causation_id,
            from_any=[str(x) for x in from_any if x],
            summary_contains=str(sc) if sc else None,
            action_type=str(d.get("action_type") or "") or None,
            action_result=str(d.get("action_result") or "") or None,
            topic=str(d.get("topic") or "okf/handoff"),
        )


@dataclass
class WaitRegistration:
    wait_id: str
    runner_id: str
    producer_id: str
    chain_key: str
    origin_event_id: int
    suspended_at: str
    timeout_at: str
    reason: str
    predicate: WaitPredicate
    # pending | fulfilling | fulfilled | timeout | cancelled
    status: str = "pending"
    fulfilled_by: int | None = None
    intake_hint: dict[str, Any] = field(default_factory=dict)
    task_snapshot: dict[str, Any] = field(default_factory=dict)
    # Lower event-id boundary: events at or below it are stale history.
    # Defaults to origin_event_id (lost-wakeup window = events after the turn wake).
    # None means the boundary is absent in a legacy registration.
    scan_from_event_id: int | None = None
    scan_cursor: int = 0
    # Durable outbox progress (crash-safe claim → publish → intake → terminal).
    claim_resume_status: str = ""  # ok | timeout (set on claim)
    claim_reason: str = ""
    resume_event_id: int | None = None
    resume_published: bool = False
    intake_delivered: bool = False

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["predicate"] = self.predicate.to_dict()
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WaitRegistration:
        cid = data.get("origin_event_id")
        try:
            origin = int(cid) if cid is not None else 0
        except (TypeError, ValueError):
            origin = 0
        fb = data.get("fulfilled_by")
        try:
            fulfilled_by = int(fb) if fb is not None else None
        except (TypeError, ValueError):
            fulfilled_by = None
        try:
            scan_from = int(data["scan_from_event_id"]) if data.get("scan_from_event_id") is not None else None
        except (TypeError, ValueError):
            scan_from = None
        try:
            scan_cursor = max(0, int(data.get("scan_cursor") or 0))
        except (TypeError, ValueError, OverflowError):
            scan_cursor = 0
        try:
            resume_eid = data.get("resume_event_id")
            resume_event_id = int(resume_eid) if resume_eid is not None else None
        except (TypeError, ValueError):
            resume_event_id = None
        return cls(
            wait_id=str(data.get("wait_id") or ""),
            runner_id=str(data.get("runner_id") or ""),
            producer_id=str(data.get("producer_id") or ""),
            chain_key=str(data.get("chain_key") or ""),
            origin_event_id=origin,
            suspended_at=str(data.get("suspended_at") or ""),
            timeout_at=str(data.get("timeout_at") or ""),
            reason=str(data.get("reason") or ""),
            predicate=WaitPredicate.from_dict(
                data.get("predicate") if isinstance(data.get("predicate"), dict) else {}
            ),
            status=str(data.get("status") or "pending"),
            fulfilled_by=fulfilled_by,
            scan_from_event_id=scan_from,
            scan_cursor=scan_cursor,
            claim_resume_status=str(data.get("claim_resume_status") or ""),
            claim_reason=str(data.get("claim_reason") or ""),
            resume_event_id=resume_event_id,
            resume_published=bool(data.get("resume_published")),
            intake_delivered=bool(data.get("intake_delivered")),
            intake_hint=dict(data.get("intake_hint") or {})
            if isinstance(data.get("intake_hint"), dict)
            else {},
            task_snapshot=dict(data.get("task_snapshot") or {})
            if isinstance(data.get("task_snapshot"), dict)
            else {},
        )

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES

    @property
    def is_fulfilling(self) -> bool:
        return self.status == CLAIMING_STATUS


def match_predicate(
    predicate: WaitPredicate | dict[str, Any],
    event: dict[str, Any],
    *,
    waiter_producer_id: str,
) -> bool:
    """Pure match: True if event fulfills the wait predicate.

    Self-fulfillment guard: events from the waiting producer never match.
    Primary filters: from_any, causation_id. summary_contains is secondary.
    """
    pred = (
        predicate
        if isinstance(predicate, WaitPredicate)
        else WaitPredicate.from_dict(predicate)
    )
    if not isinstance(event, dict):
        return False

    producer = str(event.get("producer_id") or "")
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    from_agent = str(payload.get("from") or producer or "")

    # Self-fulfillment guard (primary correctness rule)
    if waiter_producer_id and (
        producer == waiter_producer_id or from_agent == waiter_producer_id
    ):
        return False

    topic = str(event.get("topic") or "")
    if pred.topic and topic and topic != pred.topic:
        return False

    # Primary: from_any
    if pred.from_any:
        allowed = {a.strip() for a in pred.from_any if a and str(a).strip()}
        if allowed and from_agent not in allowed and producer not in allowed:
            return False

    # Primary: causation_id
    if pred.causation_id is not None:
        try:
            event_cid = (
                int(event["causation_id"])
                if event.get("causation_id") is not None
                else None
            )
        except (TypeError, ValueError):
            event_cid = None
        if event_cid != pred.causation_id:
            return False

    # Secondary: summary_contains
    if pred.summary_contains:
        summary = str(payload.get("summary") or "")
        if pred.summary_contains not in summary:
            return False

    # Privileged automation matches only the verified signed action. Summary
    # words such as "QA_VERDICT" or "GO" are never authority by themselves.
    if pred.action_type:
        if event.get("verification_status") != "verified":
            return False
        envelope = event.get("identity_envelope")
        signed = envelope.get("signed") if isinstance(envelope, dict) else None
        action = signed.get("action") if isinstance(signed, dict) else None
        if not isinstance(action, dict) or action.get("type") != pred.action_type:
            return False
        if pred.action_result is not None and action.get("result") != pred.action_result:
            return False

    # Require at least one primary key for safety (no free-text-only waits)
    if not pred.from_any and pred.causation_id is None:
        return False

    return True


def build_resume_payload(
    wait: WaitRegistration,
    *,
    fulfilled_by: int,
    status: str,
    reason: str,
) -> dict[str, Any]:
    """Locked resume keys under payload['resume'] (design §3.A)."""
    return {
        "from": "agentbus",
        "to": wait.producer_id,
        "summary": f"RESUME: wait_id={wait.wait_id} status={status}",
        "resume": {
            "wait_id": wait.wait_id,
            "chain_key": wait.chain_key,
            "origin_event_id": wait.origin_event_id,
            "fulfilled_by": int(fulfilled_by),
            "status": status,
            "reason": reason,
        },
    }


def resume_idempotency_key(wait_id: str, fulfilled_by: int) -> str:
    return f"resume:{wait_id}:{fulfilled_by}"


def suspend_ack_idempotency_key(runner_id: str, event_id: int) -> str:
    return f"suspend-ack:{runner_id}:{event_id}"


def build_resume_wake(
    wait: WaitRegistration,
    *,
    resume_event_id: int,
    fulfilled_by: int,
    status: str,
    reason: str,
) -> WakeEnvelope:
    """Pure transform: WaitRegistration + fulfillment → WakeEnvelope for intake."""
    payload = build_resume_payload(
        wait, fulfilled_by=fulfilled_by, status=status, reason=reason
    )
    try:
        chain_causation = int(wait.chain_key)
    except (TypeError, ValueError):
        chain_causation = wait.origin_event_id
    return WakeEnvelope(
        event_id=resume_event_id,
        topic="okf/handoff",
        from_agent="agentbus",
        to=wait.producer_id,
        summary=str(payload["summary"]),
        payload=payload,
        source="resume",
        raw={
            "event_id": resume_event_id,
            "topic": "okf/handoff",
            "causation_id": chain_causation,
            "payload": payload,
            "wait_id": wait.wait_id,
            "source": "resume",
        },
        causation_id=chain_causation,
        trace_id=None,
    )


def await_drop_path(workspace: Path, event_id: int) -> Path:
    return workspace / ".agentbus" / "runs" / str(event_id) / "await.json"


def write_await_drop(workspace: Path, event_id: int, data: dict[str, Any]) -> Path:
    path = await_drop_path(workspace, event_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return path


def load_await_drop(workspace: Path, event_id: int) -> dict[str, Any] | None:
    path = await_drop_path(workspace, event_id)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


class WaitStore:
    """JSON-file wait store under ``.agentbus/waits/``.

    Corrupt files are skipped + logged (never crash the runner loop).
    """

    def __init__(
        self,
        workspace: Path,
        *,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.workspace = workspace.resolve()
        self.waits_dir = self.workspace / ".agentbus" / WAITS_DIRNAME
        self.cursor_path = self.waits_dir / CURSOR_FILENAME
        self._now = now_fn or utc_now

    def ensure_dir(self) -> None:
        self.waits_dir.mkdir(parents=True, exist_ok=True)

    def path_for(self, wait_id: str) -> Path:
        # Validate strictly (do not sanitize): distinct ids must map to distinct
        # files, and reserved internal names (leading "_", e.g. _cursor) are
        # never valid wait ids.
        if not WAIT_ID_PATTERN.match(wait_id or ""):
            raise ValueError(f"invalid wait_id: {wait_id!r}")
        if wait_id.startswith("_"):
            raise ValueError(f"reserved wait_id: {wait_id!r}")
        return self.waits_dir / f"{wait_id}.json"

    def save(self, wait: WaitRegistration) -> Path:
        from agentbus.wake_queue import _resume_lock

        self.ensure_dir()
        path = self.path_for(wait.wait_id)
        with _resume_lock(path, suffix=".lock"):
            self._load_strict(wait.wait_id)
            _atomic_write(path, json.dumps(wait.to_dict(), indent=2, ensure_ascii=False) + "\n")
        return path

    def _load_strict(self, wait_id: str) -> WaitRegistration | None:
        path = self.path_for(wait_id)
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except RecursionError as exc:
            raise ValueError(f"invalid wait file: {path}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"invalid wait file: {path}")
        required = ("wait_id", "runner_id", "producer_id", "chain_key", "origin_event_id",
                    "suspended_at", "timeout_at", "predicate")
        if any(key not in data for key in required) or not isinstance(data["predicate"], dict):
            raise ValueError(f"invalid wait file: {path}")
        for key in ("wait_id", "runner_id", "producer_id", "chain_key", "suspended_at", "timeout_at"):
            if not isinstance(data[key], str):
                raise ValueError(f"invalid wait field {key}: {path}")
        if (data["runner_id"] and not data["runner_id"].strip()) or len(data["runner_id"]) > 500:
            raise ValueError(f"invalid wait field runner_id: {path}")
        for key in ("origin_event_id", "fulfilled_by", "scan_from_event_id", "scan_cursor", "resume_event_id"):
            if data.get(key) is not None and (isinstance(data[key], bool) or not isinstance(data[key], int)):
                raise ValueError(f"invalid wait field {key}: {path}")
        for key in ("resume_published", "intake_delivered"):
            if key in data and type(data[key]) is not bool:
                raise ValueError(f"invalid wait field {key}: {path}")
        status = data.get("status", "pending")
        if not isinstance(status, str) or status not in ({"pending", CLAIMING_STATUS} | TERMINAL_STATUSES):
            raise ValueError(f"invalid wait status: {path}")
        if status == CLAIMING_STATUS:
            if type(data.get("fulfilled_by")) is not int:
                raise ValueError(f"fulfilling wait has no valid fulfillment ID: {path}")
            if data.get("resume_published") and (type(data.get("resume_event_id")) is not int or data["resume_event_id"] <= 0):
                raise ValueError(f"published resume has no valid event ID: {path}")
            if data.get("intake_delivered") and not data.get("resume_published"):
                raise ValueError(f"delivered intake has no published resume: {path}")
        try:
            wait = WaitRegistration.from_dict(data)
        except (TypeError, OverflowError, RecursionError) as exc:
            raise ValueError(f"invalid wait file: {path}") from exc
        if wait.wait_id != wait_id:
            raise ValueError(f"wait ID mismatch: {path}")
        return wait

    def load(self, wait_id: str) -> WaitRegistration | None:
        path = self.path_for(wait_id)
        if not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, RecursionError, UnicodeDecodeError) as exc:
            log.warning("corrupt wait file %s: %s", path, exc)
            return None
        if not isinstance(data, dict):
            return None
        try:
            return WaitRegistration.from_dict(data)
        except (TypeError, ValueError, KeyError) as exc:
            log.warning("invalid wait file %s: %s", path, exc)
            return None

    def load_checked(self, wait_id: str) -> WaitRegistration | None:
        """Load a registration only when its identity matches its lookup key."""
        wait = self.load(wait_id)
        if wait is not None and wait.wait_id != wait_id:
            raise ValueError(f"wait ID mismatch: {wait_id}")
        return wait

    def list_waits(self, *, status: str | None = "pending") -> list[WaitRegistration]:
        self.ensure_dir()
        out: list[WaitRegistration] = []
        for path in sorted(self.waits_dir.glob("*.json")):
            if path.name.startswith("_"):
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, RecursionError, UnicodeDecodeError) as exc:
                log.warning("skip corrupt wait %s: %s", path.name, exc)
                continue
            if not isinstance(data, dict):
                log.warning("skip non-object wait %s", path.name)
                continue
            try:
                wait = WaitRegistration.from_dict(data)
            except (TypeError, ValueError, KeyError) as exc:
                log.warning("skip invalid wait %s: %s", path.name, exc)
                continue
            if not wait.wait_id:
                continue
            if path.name != f"{wait.wait_id}.json":
                log.warning("skip wait with mismatched filename %s", path.name)
                continue
            if status is not None and wait.status != status:
                continue
            out.append(wait)
        return out

    def get_cursor(self) -> int:
        if not self.cursor_path.is_file():
            return 0
        try:
            data = json.loads(self.cursor_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return 0
        if not isinstance(data, dict):
            return 0
        try:
            return int(data.get("last_seen_event_id") or 0)
        except (TypeError, ValueError):
            return 0

    def set_cursor(self, event_id: int) -> None:
        self.ensure_dir()
        payload = {
            "last_seen_event_id": int(event_id),
            "updated_at": utc_now_iso(self._now()),
        }
        _atomic_write(self.cursor_path, json.dumps(payload, indent=2) + "\n")

    def create(
        self,
        *,
        runner_id: str,
        producer_id: str,
        chain_key: str,
        origin_event_id: int,
        predicate: WaitPredicate,
        reason: str = "await",
        timeout_hours: float | int | None = None,
        wait_id: str | None = None,
        intake_hint: dict[str, Any] | None = None,
        task_snapshot: dict[str, Any] | None = None,
        scan_from_event_id: int | None = None,
        now: datetime | None = None,
    ) -> WaitRegistration:
        if not isinstance(runner_id, str) or not runner_id.strip() or len(runner_id) > 500:
            raise ValueError("invalid runner_id")
        now_dt = now or self._now()
        hours = timeout_hours_from(None, timeout_hours)
        timeout_at = utc_now_iso(now_dt + timedelta(hours=hours))
        wid = wait_id or new_wait_id()
        origin = int(origin_event_id)
        # Default scan boundary = origin wake when caller omits it (direct
        # create / tests). Runner path must pass store.latest_event_id() at
        # turn start — wake.event_id may be a synthetic queue id, not a store id.
        # Explicit 0 is allowed (no lower bound).
        if scan_from_event_id is None:
            scan_from = origin
        else:
            scan_from = int(scan_from_event_id)
        wait = WaitRegistration(
            wait_id=wid,
            runner_id=runner_id,
            producer_id=producer_id,
            chain_key=str(chain_key),
            origin_event_id=origin,
            suspended_at=utc_now_iso(now_dt),
            timeout_at=timeout_at,
            reason=reason,
            predicate=predicate,
            status="pending",
            scan_from_event_id=scan_from,
            intake_hint=dict(intake_hint or {}),
            task_snapshot=dict(task_snapshot or {}),
        )
        from agentbus.wake_queue import _resume_lock

        ensure_directory(self.waits_dir)
        path = self.path_for(wid)
        with _resume_lock(path, suffix=".lock"):
            # Creation must not replace progress from another registration.
            if self._load_strict(wid) is not None:
                raise ValueError(f"wait already exists: {wid}")
            write_synced_json(path, wait.to_dict())
        return wait

    def confirm_registration(
        self, wait_id: str, *, intake_hint: dict[str, Any] | None = None,
    ) -> WaitRegistration | None:
        """Repeat uncertain registration durability without rewriting stale progress."""
        from agentbus.wake_queue import _resume_lock

        ensure_directory(self.waits_dir)
        path = self.path_for(wait_id)
        with _resume_lock(path, suffix=".lock"):
            current = self._load_strict(wait_id)
            if current is None:
                return None
            if intake_hint and not current.intake_hint:
                current.intake_hint = dict(intake_hint)
                write_synced_json(path, current.to_dict())
            else:
                # A visible file, even a terminal one, does not prove a prior
                # replace or its directory entry reached durable storage.
                with path.open("r+b") as stream:
                    os.fsync(stream.fileno())
                sync_directory(path.parent)
            return current

    def advance_scan_cursor(self, wait_id: str, cursor: int) -> None:
        """Advance only a still-pending wait without overwriting a claim."""
        from agentbus.wake_queue import _resume_lock

        path = self.path_for(wait_id)
        with _resume_lock(path, suffix=".lock"):
            current = self._load_strict(wait_id)
            if current is not None and current.status == "pending" and cursor > current.scan_cursor:
                current.scan_cursor = cursor
                write_synced_json(path, current.to_dict())

    def claim_fulfillment(
        self,
        wait_id: str,
        *,
        fulfilled_by: int,
        resume_status: str,
        reason: str,
    ) -> WaitRegistration | None:
        """Atomically claim a pending wait for exclusive fulfillment.

        Returns the claimed wait if this caller won the claim, the already-
        claimed wait if status is ``fulfilling`` (for crash retry), or None if
        the wait is terminal / missing. Concurrent timeout vs match ticks
        cannot both claim: only the first exclusive locker wins.
        """
        from agentbus.wake_queue import _resume_lock

        path = self.path_for(wait_id)
        if not path.is_file():
            return None
        with _resume_lock(path, suffix=".lock"):
            return self._claim_fulfillment_locked(wait_id, fulfilled_by=fulfilled_by,
                                                  resume_status=resume_status, reason=reason)

    def _claim_fulfillment_locked(self, wait_id: str, *, fulfilled_by: int,
                                  resume_status: str, reason: str) -> WaitRegistration | None:
        path = self.path_for(wait_id)
        if not path.is_file():
            return None

        wait = self._load_strict(wait_id)
        if wait is None or wait.is_terminal:
            return None
        if wait.is_fulfilling:
            from agentbus.wake_mailbox import sync_directory

            with path.open("r+b") as stream:
                os.fsync(stream.fileno())
            sync_directory(path.parent)
            return wait
        if wait.status != "pending":
            return None
        wait.status = CLAIMING_STATUS
        wait.fulfilled_by = int(fulfilled_by)
        wait.claim_resume_status = resume_status if resume_status in ("ok", "timeout") else "ok"
        wait.claim_reason = reason
        wait.resume_published = False
        wait.intake_delivered = False
        wait.resume_event_id = None
        write_synced_json(path, wait.to_dict())
        return wait

    def save_progress(self, wait: WaitRegistration) -> WaitRegistration:
        """Persist outbox progress while status remains ``fulfilling``."""
        from agentbus.wake_queue import _resume_lock

        if wait.status != CLAIMING_STATUS:
            raise ValueError("wait progress requires fulfilling status")
        with _resume_lock(self.path_for(wait.wait_id), suffix=".lock"):
            existing = self._load_strict(wait.wait_id)
            if existing is None or existing.is_terminal or existing.status != CLAIMING_STATUS:
                raise ValueError("wait is no longer fulfilling")
            for field_name in ("fulfilled_by", "claim_resume_status", "resume_event_id"):
                old, new = getattr(existing, field_name), getattr(wait, field_name)
                if old is not None and new is not None and old != new:
                    raise ValueError(f"conflicting wait {field_name}")
                if old is None and new is not None:
                    setattr(existing, field_name, new)
            if existing.claim_reason and wait.claim_reason and existing.claim_reason != wait.claim_reason:
                raise ValueError("conflicting wait claim_reason")
            existing.claim_reason = existing.claim_reason or wait.claim_reason
            existing.resume_published |= wait.resume_published
            existing.intake_delivered |= wait.intake_delivered
            write_synced_json(self.path_for(wait.wait_id), existing.to_dict())
        return existing

    def mark_terminal(
        self,
        wait: WaitRegistration,
        *,
        status: str,
        fulfilled_by: int | None = None,
    ) -> WaitRegistration:
        from agentbus.wake_queue import _resume_lock

        with _resume_lock(self.path_for(wait.wait_id), suffix=".lock"):
            existing = self._load_strict(wait.wait_id)
            if existing is not None and existing.is_terminal:
                return existing
            wait.status = status
            if fulfilled_by is not None:
                wait.fulfilled_by = int(fulfilled_by)
            write_synced_json(self.path_for(wait.wait_id), wait.to_dict())
        return wait

    def is_expired(self, wait: WaitRegistration, *, now: datetime | None = None) -> bool:
        deadline = parse_iso_utc(wait.timeout_at)
        if deadline is None:
            return False
        return (now or self._now()) >= deadline
