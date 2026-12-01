"""Bounded SQLite snapshot observer for the fixture-only prototype.

The observer opens the source with a read-only SQLite URI, starts one read
transaction, records the maximum event id visible in that snapshot, drains
bounded keyset pages and closes the transaction. It never sleeps inside the
transaction and never writes source rows or status.
"""

from __future__ import annotations

import json
import os
import sqlite3
import stat
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

from .constants import (
    BROADCAST_TOKENS,
    DEFAULT_MAX_PAGES,
    DEFAULT_PAGE_SIZE,
    EXCLUSION_REASONS,
    HANDOFF_TOPIC,
    IDENTIFIER_RE,
    MAX_PAGE_SIZE,
    MAX_PAGES,
    MAX_SPAN,
    OPS_SUMMARY_PREFIXES,
    REASON_BROADCAST,
    REASON_LIST,
    REASON_MALFORMED,
    REASON_MISSING,
    REASON_OPS,
    REASON_OTHER_STATUS,
    REASON_OTHER_TO,
    REASON_PENDING,
    REASON_REJECTED,
    REASON_RESUME,
    REASON_SENDER,
    REASON_TIMEOUT,
    REASON_TOPIC,
    STATUS_PENDING,
    STATUS_PUBLISHED,
    STATUS_REJECTED,
    STATUS_TIMEOUT_FAILED,
)
from .errors import ConfigError

REQUIRED_COLUMNS = ("event_id", "topic", "status", "payload")

PageHook = Callable[[int, tuple[int, ...]], None]


@dataclass(frozen=True)
class ObservationConfig:
    recipient: str
    sender_allowlist: tuple[str, ...]
    start_id: int
    end_id: int
    page_size: int = DEFAULT_PAGE_SIZE
    max_pages: int = DEFAULT_MAX_PAGES

    def validated(self) -> ObservationConfig:
        if not isinstance(self.recipient, str) or not IDENTIFIER_RE.fullmatch(self.recipient):
            raise ConfigError("recipient must be a simple agent identifier")
        if self.recipient.lower() in BROADCAST_TOKENS or "," in self.recipient:
            raise ConfigError("recipient must be one direct destination, not a broadcast or list")
        if not isinstance(self.sender_allowlist, (tuple, list)) or not self.sender_allowlist:
            raise ConfigError("sender allowlist must not be empty")
        for sender in self.sender_allowlist:
            if not isinstance(sender, str) or not IDENTIFIER_RE.fullmatch(sender):
                raise ConfigError("sender allowlist entries must be simple agent identifiers")
            if sender.lower() in BROADCAST_TOKENS or "," in sender:
                raise ConfigError("sender allowlist must contain exact senders, not broadcasts")
        if len(set(self.sender_allowlist)) != len(self.sender_allowlist):
            raise ConfigError("sender allowlist contains duplicates")
        if not isinstance(self.start_id, int) or isinstance(self.start_id, bool):
            raise ConfigError("start_id must be an integer")
        if not isinstance(self.end_id, int) or isinstance(self.end_id, bool):
            raise ConfigError("end_id must be an integer")
        if self.start_id < 0:
            raise ConfigError("start_id must be non-negative")
        if self.end_id <= self.start_id:
            raise ConfigError("bounds must be a non-empty interval (start_id, end_id]")
        if self.end_id - self.start_id > MAX_SPAN:
            raise ConfigError("bounds span exceeds the prototype limit")
        if (
            not isinstance(self.page_size, int)
            or isinstance(self.page_size, bool)
            or not (1 <= self.page_size <= MAX_PAGE_SIZE)
        ):
            raise ConfigError("page_size is outside the allowed range")
        if (
            not isinstance(self.max_pages, int)
            or isinstance(self.max_pages, bool)
            or not (1 <= self.max_pages <= MAX_PAGES)
        ):
            raise ConfigError("max_pages is outside the allowed range")
        return replace(self, sender_allowlist=tuple(self.sender_allowlist))

    def as_dict(self) -> dict[str, Any]:
        return {
            "recipient": self.recipient,
            "sender_allowlist": list(self.sender_allowlist),
            "start_id": self.start_id,
            "end_id": self.end_id,
            "interval": "(start_id, end_id]",
            "page_size": self.page_size,
            "max_pages": self.max_pages,
        }


@dataclass
class ObservationResult:
    config: ObservationConfig
    complete: bool
    captured_max_event_id: int | None = None
    scan_upper_bound: int | None = None
    candidate_ids: list[int] = field(default_factory=list)
    excluded_reason_counts: dict[str, int] = field(
        default_factory=lambda: {reason: 0 for reason in EXCLUSION_REASONS}
    )
    rows_scanned: int = 0
    pages_scanned: int = 0
    errors: list[dict[str, str]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": "fixture_snapshot_observation",
            "bounds": {
                "start_id_exclusive": self.config.start_id,
                "end_id_inclusive": self.config.end_id,
                "interval": "(start_id, end_id]",
            },
            "snapshot": {
                "captured_max_event_id": self.captured_max_event_id,
                "scan_upper_bound": self.scan_upper_bound,
                "transaction": "one SQLite read transaction; deferred BEGIN plus first read",
                "semantics": (
                    "complete means the retained rows in this exact fixed snapshot "
                    "were scanned under the declared approximate filter; it does not "
                    "establish historical completeness, later visibility transitions, "
                    "routing, authorization, or task execution"
                ),
            },
            "candidate_ids": sorted(self.candidate_ids),
            "candidate_count": len(self.candidate_ids),
            "excluded_reason_counts": dict(sorted(self.excluded_reason_counts.items())),
            "rows_scanned": self.rows_scanned,
            "pages_scanned": self.pages_scanned,
            "complete": self.complete,
            "filter": {
                "topic": HANDOFF_TOPIC,
                "status": STATUS_PUBLISHED,
                "destination": "exact direct recipient; no broadcast or comma list",
                "sender": "exact sender allowlist match",
                "semantics": (
                    "documented approximation only; candidate selection is not an "
                    "authorization check and does not prove a worker would act"
                ),
            },
            "limitations": [
                "noncontiguous event ids do not by themselves imply retention gaps",
                ("a stable id cursor cannot observe a pending row that becomes published "
                 "after its id was scanned"),
                "this snapshot is point-in-time observation, not ongoing delivery",
            ],
            "errors": list(self.errors),
        }


def _incomplete(
    config: ObservationConfig,
    code: str,
    *,
    captured_max: int | None = None,
    scan_upper: int | None = None,
    candidate_ids: Iterable[int] = (),
    reason_counts: dict[str, int] | None = None,
    rows_scanned: int = 0,
    pages_scanned: int = 0,
) -> ObservationResult:
    return ObservationResult(
        config=config,
        complete=False,
        captured_max_event_id=captured_max,
        scan_upper_bound=scan_upper,
        candidate_ids=list(candidate_ids),
        excluded_reason_counts=reason_counts or {reason: 0 for reason in EXCLUSION_REASONS},
        rows_scanned=rows_scanned,
        pages_scanned=pages_scanned,
        errors=[{"code": code}],
    )


def is_ops_noise(summary: str) -> bool:
    upper = summary.strip().upper()
    return any(upper.startswith(prefix.upper()) for prefix in OPS_SUMMARY_PREFIXES)


def classify_event(
    *,
    topic: Any,
    status: Any,
    payload_text: Any,
    config: ObservationConfig,
) -> str | None:
    """Return an exclusion reason, or ``None`` for an approximate candidate.

    Payload text stays inside this function; only an id and a reason key reach
    the report.
    """
    if topic != HANDOFF_TOPIC:
        return REASON_TOPIC
    if status != STATUS_PUBLISHED:
        if status == STATUS_PENDING:
            return REASON_PENDING
        if status == STATUS_REJECTED:
            return REASON_REJECTED
        if status == STATUS_TIMEOUT_FAILED:
            return REASON_TIMEOUT
        return REASON_OTHER_STATUS

    if not isinstance(payload_text, str):
        return REASON_MALFORMED
    try:
        payload = json.loads(payload_text)
    except (TypeError, ValueError, json.JSONDecodeError):
        return REASON_MALFORMED
    if not isinstance(payload, dict):
        return REASON_MALFORMED

    sender = payload.get("from")
    destination = payload.get("to")
    summary = payload.get("summary")
    if (
        not isinstance(sender, str)
        or not sender.strip()
        or not isinstance(destination, str)
        or not destination.strip()
        or not isinstance(summary, str)
        or not summary.strip()
    ):
        return REASON_MISSING

    destination_key = destination.strip().lower()
    if destination_key in BROADCAST_TOKENS:
        return REASON_BROADCAST
    if "," in destination:
        return REASON_LIST
    if destination != config.recipient:
        return REASON_OTHER_TO
    if isinstance(payload.get("resume"), dict):
        return REASON_RESUME
    if sender not in config.sender_allowlist:
        return REASON_SENDER
    if is_ops_noise(summary):
        return REASON_OPS
    return None


def _open_read_only(db_path: Path) -> sqlite3.Connection:
    uri = "file:" + quote(str(db_path), safe="/:") + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    conn.execute("PRAGMA query_only = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def observe_snapshot(
    db_path: Path,
    config: ObservationConfig,
    *,
    on_page: PageHook | None = None,
    fixture_root: Path | None = None,
) -> ObservationResult:
    """Observe one fixed snapshot with bounded keyset pages."""
    config = config.validated()
    db_path = Path(db_path)

    if fixture_root is not None:
        from .fixture import assert_no_symlink_components, assert_within

        assert_within(fixture_root, db_path)
        assert_no_symlink_components(fixture_root, db_path)

    try:
        info = os.lstat(db_path)
    except FileNotFoundError:
        return _incomplete(config, "source_unavailable")
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        return _incomplete(config, "source_unavailable")
    if stat.S_IMODE(info.st_mode) & 0o077:
        return _incomplete(config, "source_permissions_not_private")

    conn: sqlite3.Connection | None = None
    reason_counts = {reason: 0 for reason in EXCLUSION_REASONS}
    candidate_ids: list[int] = []
    rows_scanned = 0
    pages_scanned = 0
    captured_max: int | None = None
    scan_upper: int | None = None
    try:
        conn = _open_read_only(db_path)
        conn.execute("BEGIN")

        captured_max = int(
            conn.execute("SELECT COALESCE(MAX(event_id), 0) FROM events").fetchone()[0]
        )
        columns = conn.execute("PRAGMA table_info(events)").fetchall()
        event_id = [row for row in columns if row["name"] == "event_id"]
        if (not set(REQUIRED_COLUMNS).issubset({str(row["name"]) for row in columns})
                or len(event_id) != 1 or str(event_id[0]["type"]).upper() != "INTEGER"
                or int(event_id[0]["pk"]) != 1
                or any(int(row["pk"]) > 0 for row in columns if row["name"] != "event_id")):
            return _incomplete(
                config,
                "malformed_schema",
                captured_max=captured_max,
                scan_upper=min(config.end_id, captured_max),
            )

        scan_upper = min(config.end_id, captured_max)
        last = config.start_id
        exhausted = False
        while last < scan_upper:
            if pages_scanned >= config.max_pages:
                more = conn.execute(
                    "SELECT 1 FROM events WHERE event_id > ? AND event_id <= ? LIMIT 1",
                    (last, scan_upper),
                ).fetchone()
                if more is None:
                    exhausted = True
                    break
                return _incomplete(
                    config,
                    "page_limit_reached",
                    captured_max=captured_max,
                    scan_upper=scan_upper,
                    candidate_ids=candidate_ids,
                    # Preserve observed counts but mark the run incomplete.
                    reason_counts=reason_counts,
                    rows_scanned=rows_scanned,
                    pages_scanned=pages_scanned,
                )
            rows = conn.execute(
                """
                SELECT event_id, topic, status, payload
                FROM events
                WHERE event_id > ? AND event_id <= ?
                ORDER BY event_id ASC
                LIMIT ?
                """,
                (last, scan_upper, config.page_size),
            ).fetchall()
            if not rows:
                exhausted = True
                break
            page_ids: list[int] = []
            for row in rows:
                event_id = int(row["event_id"])
                page_ids.append(event_id)
                rows_scanned += 1
                _reason = classify_event(
                    topic=row["topic"],
                    status=row["status"],
                    payload_text=row["payload"],
                    config=config,
                )
                if _reason is None:
                    candidate_ids.append(event_id)
                else:
                    reason_counts[_reason] += 1
            last = page_ids[-1]
            pages_scanned += 1
            if on_page is not None:
                on_page(pages_scanned, tuple(page_ids))
            if len(rows) < config.page_size:
                exhausted = True
                break

        if not exhausted and last < scan_upper:
            return _incomplete(
                config,
                "iteration_incomplete",
                captured_max=captured_max,
                scan_upper=scan_upper,
                candidate_ids=candidate_ids,
                reason_counts=reason_counts,
                rows_scanned=rows_scanned,
                pages_scanned=pages_scanned,
            )

        # Explicitly close the read transaction without writing.
        conn.execute("ROLLBACK")
        return ObservationResult(
            config=config,
            complete=True,
            captured_max_event_id=captured_max,
            scan_upper_bound=scan_upper,
            candidate_ids=sorted(candidate_ids),
            excluded_reason_counts=reason_counts,
            rows_scanned=rows_scanned,
            pages_scanned=pages_scanned,
        )
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if "no such table" in message or "no such column" in message:
            code = "malformed_schema"
        else:
            code = "source_unavailable"
        return _incomplete(
            config,
            code,
            captured_max=captured_max,
            scan_upper=scan_upper,
            candidate_ids=candidate_ids,
            reason_counts=reason_counts,
            rows_scanned=rows_scanned,
            pages_scanned=pages_scanned,
        )
    except sqlite3.DatabaseError:
        return _incomplete(
            config,
            "malformed_schema",
            captured_max=captured_max,
            scan_upper=scan_upper,
            candidate_ids=candidate_ids,
            reason_counts=reason_counts,
            rows_scanned=rows_scanned,
            pages_scanned=pages_scanned,
        )
    except Exception:  # noqa: BLE001 - observation must fail closed on page-hook errors
        return _incomplete(
            config,
            "iteration_incomplete",
            captured_max=captured_max,
            scan_upper=scan_upper,
            candidate_ids=candidate_ids,
            reason_counts=reason_counts,
            rows_scanned=rows_scanned,
            pages_scanned=pages_scanned,
        )
    finally:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass


def compare_observation(result: ObservationResult, manifest: dict[str, Any]) -> dict[str, Any]:
    """Compare the observer to the fixture's independently declared oracle."""
    expected_ids = list(manifest.get("expected_candidate_ids", []))
    expected_reasons = dict(manifest.get("expected_excluded_reason_counts", {}))
    expected_rows = int(manifest.get("expected_rows_scanned", -1))
    checks = [
        {
            "name": "snapshot_complete",
            "ok": result.complete,
        },
        {
            "name": "candidate_ids_equal_manifest",
            "ok": sorted(result.candidate_ids) == sorted(expected_ids),
            "expected_count": len(expected_ids),
            "observed_count": len(result.candidate_ids),
        },
        {
            "name": "excluded_reason_counts_equal_manifest",
            "ok": all(result.excluded_reason_counts.get(k, 0) == v for k, v in expected_reasons.items())
            and all(
                result.excluded_reason_counts.get(k, 0) == expected_reasons.get(k, 0)
                for k in result.excluded_reason_counts
            ),
        },
        {
            "name": "rows_scanned_equal_manifest",
            "ok": result.rows_scanned == expected_rows,
            "expected": expected_rows,
            "observed": result.rows_scanned,
        },
    ]
    return {
        "ok": all(check["ok"] for check in checks),
        "checks": checks,
        "expected_candidate_ids": sorted(expected_ids),
        "observed_candidate_ids": sorted(result.candidate_ids),
        "expected_excluded_reason_counts": dict(sorted(expected_reasons.items())),
        "observed_excluded_reason_counts": dict(sorted(result.excluded_reason_counts.items())),
    }


def run_transition_probe(
    *,
    source_db: Path,
    config: ObservationConfig,
    transition_event_id: int,
    fixture_root: Path,
    expected_first_reason: str = REASON_PENDING,
    expected_later_candidate: bool = True,
) -> dict[str, Any]:
    """Approve a pending row after its id was scanned, then re-observe.

    The approval happens on a separate writable connection while the first
    read transaction remains open. The first snapshot must not see it.
    """
    approval: dict[str, Any] = {
        "event_id": transition_event_id,
        "applied": False,
        "applied_at_page": None,
        "pages_after_approval": 0,
    }
    ahead: dict[str, Any] = {"event_id": None, "applied": False}
    writer = sqlite3.connect(f"file:{quote(str(source_db), safe='/:')}?mode=rw", uri=True, timeout=5.0)
    writer.row_factory = sqlite3.Row
    writer.execute("PRAGMA busy_timeout = 5000")

    def approve_after_scanned(page_index: int, page_ids: tuple[int, ...]) -> None:
        if approval["applied"]:
            approval["pages_after_approval"] += 1
            return
        if transition_event_id not in page_ids:
            return
        updated = writer.execute(
            "UPDATE events SET status = ?, pending_until = NULL "
            "WHERE event_id = ? AND status = ?",
            (STATUS_PUBLISHED, transition_event_id, STATUS_PENDING),
        ).rowcount
        # Change an eligible row beyond this page while the original read
        # transaction is open; only a refreshed snapshot could see the change.
        for row in writer.execute(
            "SELECT event_id, topic, status, payload FROM events "
            "WHERE event_id > ? AND event_id <= ? ORDER BY event_id",
            (page_ids[-1], config.end_id),
        ).fetchall():
            if classify_event(topic=row["topic"], status=row["status"],
                              payload_text=row["payload"], config=config) is None:
                ahead["event_id"] = int(row["event_id"])
                ahead["applied"] = writer.execute(
                    "UPDATE events SET status = ? WHERE event_id = ? AND status = ?",
                    (STATUS_REJECTED, ahead["event_id"], STATUS_PUBLISHED),
                ).rowcount == 1
                break
        writer.commit()
        approval["applied"] = updated == 1
        if approval["applied"]:
            approval["applied_at_page"] = page_index

    try:
        first = observe_snapshot(
            source_db,
            config,
            on_page=approve_after_scanned,
            fixture_root=fixture_root,
        )
    finally:
        writer.close()

    later = observe_snapshot(source_db, config, fixture_root=fixture_root)
    first_reason_count = first.excluded_reason_counts.get(expected_first_reason, 0)
    return {
        "event_id": transition_event_id,
        "approval": approval,
        "unscanned_transition": {
            **ahead,
            "first_includes_event": ahead["event_id"] in first.candidate_ids,
            "later_includes_event": ahead["event_id"] in later.candidate_ids,
        },
        "first_snapshot": {
            "complete": first.complete,
            "candidate_ids": sorted(first.candidate_ids),
            "excluded_reason": expected_first_reason,
            "excluded_reason_count": first_reason_count,
            "includes_event": transition_event_id in first.candidate_ids,
        },
        "later_snapshot": {
            "complete": later.complete,
            "candidate_ids": sorted(later.candidate_ids),
            "includes_event": transition_event_id in later.candidate_ids,
        },
        "result": (
            "unobserved_in_first_snapshot"
            if transition_event_id not in first.candidate_ids
            else "unexpectedly_observed_in_first_snapshot"
        ),
        "expected": {
            "first_snapshot_excludes_event": True,
            "later_snapshot_includes_event": expected_later_candidate,
        },
        "semantics": (
            "The first result is pinned to its fixed snapshot. The later approval "
            "is a visibility transition outside that snapshot; it is not evidence "
            "about a production observation mechanism."
        ),
    }


def run_observer_experiment(
    *,
    source_db: Path,
    manifest: dict[str, Any],
    fixture_root: Path,
    requested_config: ObservationConfig | None = None,
) -> dict[str, Any]:
    reference_config = ObservationConfig(
        recipient=str(manifest["recipient"]),
        sender_allowlist=tuple(str(sender) for sender in manifest["sender_allowlist"]),
        start_id=int(manifest["bounds"]["start_id"]),
        end_id=int(manifest["bounds"]["end_id"]),
        page_size=4,
        max_pages=DEFAULT_MAX_PAGES,
    ).validated()
    config = (requested_config or reference_config).validated()
    result = observe_snapshot(source_db, config, fixture_root=fixture_root)
    reference_result = observe_snapshot(source_db, reference_config, fixture_root=fixture_root)
    comparison = compare_observation(reference_result, manifest)
    transition = run_transition_probe(
        source_db=source_db,
        config=reference_config,
        transition_event_id=int(manifest["transition_probe_event_id"]),
        fixture_root=fixture_root,
        expected_first_reason=str(manifest["expected_transition_first_snapshot"]),
        expected_later_candidate=bool(manifest["expected_transition_later_snapshot"]),
    )
    transition_ok = (
        not transition["first_snapshot"]["includes_event"]
        and transition["later_snapshot"]["includes_event"]
        == bool(manifest["expected_transition_later_snapshot"])
        and transition["first_snapshot"]["excluded_reason"] == str(manifest["expected_transition_first_snapshot"])
        and transition["first_snapshot"]["excluded_reason_count"] == 1
        and transition["unscanned_transition"]["applied"]
        and transition["unscanned_transition"]["first_includes_event"]
        and not transition["unscanned_transition"]["later_includes_event"]
        and transition["approval"]["applied"]
        and transition["approval"]["pages_after_approval"] >= 1
        and transition["first_snapshot"]["complete"]
        and transition["later_snapshot"]["complete"]
    )
    return {
        "config": config.as_dict(),
        "observation": result.to_dict(),
        "comparison": comparison,
        "comparison_scope": "independent reference configuration, not arbitrary requested filters",
        "transition_probe": transition,
        "verification": {
            "ok": bool(result.complete and comparison["ok"] and transition_ok),
            "checks": list(comparison["checks"])
            + [
                {"name": "requested_snapshot_complete", "ok": result.complete},
                {
                    "name": "pending_to_published_after_snapshot_unobserved",
                    "ok": bool(transition_ok),
                }
            ],
        },
    }


__all__ = [
    "ObservationConfig",
    "ObservationResult",
    "classify_event",
    "compare_observation",
    "is_ops_noise",
    "observe_snapshot",
    "run_observer_experiment",
    "run_transition_probe",
]
