"""Fixed constants for the fixture-only shadow prototype.

The candidate predicate here is an approximation copied from the documented
v0.29.0 worker/runner conventions. It is not an authorization check and it is
intentionally independent from any production routing implementation.
"""

from __future__ import annotations

import re

HANDOFF_TOPIC = "okf/handoff"

STATUS_PUBLISHED = "PUBLISHED"
STATUS_PENDING = "PENDING_APPROVAL"
STATUS_REJECTED = "REJECTED"
STATUS_TIMEOUT_FAILED = "TIMEOUT_FAILED"

BROADCAST_TOKENS = frozenset({"*", "all", "swarm"})

# Mirrors agentbus.runner.adapters.prompt_common.OPS_SUMMARY_PREFIXES. The
# prototype keeps a local copy so the observer does not call production
# filtering code; a test checks that the two lists have not drifted.
OPS_SUMMARY_PREFIXES: tuple[str, ...] = (
    "RUNNER_ACK",
    "RUNNER_ERROR",
    "RUNNER_SUSPEND",
    "NO-OP",
    "TERMINAL_IDLE",
    "CHAIN_BREAK",
    "SUPPRESS ACK",
)

# Bounded exclusion vocabulary. Every scanned row contributes at most one
# reason, so the counter map always has exactly these keys.
EXCLUSION_REASONS: tuple[str, ...] = (
    "topic_not_handoff",
    "pending_approval_at_snapshot",
    "rejected_at_snapshot",
    "timeout_failed_at_snapshot",
    "other_status_at_snapshot",
    "malformed_payload",
    "missing_required_fields",
    "broadcast_destination",
    "list_destination",
    "other_recipient",
    "synthetic_resume",
    "sender_not_allowlisted",
    "ops_noise",
)

REASON_TOPIC = EXCLUSION_REASONS[0]
REASON_PENDING = EXCLUSION_REASONS[1]
REASON_REJECTED = EXCLUSION_REASONS[2]
REASON_TIMEOUT = EXCLUSION_REASONS[3]
REASON_OTHER_STATUS = EXCLUSION_REASONS[4]
REASON_MALFORMED = EXCLUSION_REASONS[5]
REASON_MISSING = EXCLUSION_REASONS[6]
REASON_BROADCAST = EXCLUSION_REASONS[7]
REASON_LIST = EXCLUSION_REASONS[8]
REASON_OTHER_TO = EXCLUSION_REASONS[9]
REASON_RESUME = EXCLUSION_REASONS[10]
REASON_SENDER = EXCLUSION_REASONS[11]
REASON_OPS = EXCLUSION_REASONS[12]

# Synthetic payloads contain this prefix. Shadow schemas and reports must not.
PAYLOAD_MARKER_PREFIX = "SHADOW_SYNTHETIC_PAYLOAD_MARKER_"

# A fixture marker embedded in a synthetic event payload for leak assertions.
def payload_marker(run_token: str, ordinal: int) -> str:
    return f"{PAYLOAD_MARKER_PREFIX}{run_token}_{ordinal}"

IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

MAX_SPAN = 1_000_000
MAX_PAGE_SIZE = 500
MAX_PAGES = 1_000
DEFAULT_PAGE_SIZE = 25
DEFAULT_MAX_PAGES = 200

SHADOW_COLUMNS: tuple[str, ...] = (
    "event_id",
    "recipient",
    "status",
    "reason",
    "checkpoint",
    "observed_at",
)

SHADOW_STATUS_ROUTED = "routed"
SHADOW_REASON_SYNTHETIC_ELIGIBLE = "synthetic_eligible"
SHADOW_REASON_OBSERVED = "observed_eligible_snapshot_approx"

# Worker worker.yaml fixture is intentionally minimal and fixed. It is never
# read from the operator's environment or a live workspace.
WORKER_CONFIG_TEMPLATE = """\
version: "1.0"
worker_id: "inbox-shadow-fixture"
role: "implementer"
producer_id: "factory"
cursor_path: ".agentbus/worker.cursor"
state_path: ".agentbus/worker.state.json"
subscribe:
  - topic: okf/handoff
    from: ["agy_probe", "factory_probe"]
    to: ["codex_probe"]
watch:
  mode: poll
  poll_fallback_ms: 100
on_task:
  - write:
      path: .agentbus/WAKE.codex_probe.json
budget:
  max_dispatches_per_hour: 60
  max_concurrent_exec: 1
  idle_sleep_after_minutes: null
dispatch:
  max_event_age: 24h
dedupe:
  by_idempotency_key: true
  by_event_id: true
lease_ttl_seconds: 300
wake_mode: file
"""
