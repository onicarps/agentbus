# Restore, timeout, lease and Go safety, assignment 64006

Implementation worktree: `projects/agentbus-factory-coderabbit-63999`, branch
`factory/coderabbit-63999`, base
`217a9dbe3846c769b8c9f15d868ad8df123c9f00`.

This is implementation evidence, not independent certification. No delegation,
integration, push, tag, release, identity migration, cursor reset or permission
widening was performed.

## Inputs and classification

Primary assignment:
`/initiatives/agentbus/missions/mission_factory_217a9db_restore_timeout_20261120.md`.
Original review:
`/.agentbus/reviews/coderabbit-0ccee7e-63968.log`.
Governing access, binding and timeout policy:
`/initiatives/agentbus/decisions/agy-0ccee7e-actionable-policy-triage-group-access-delivery-binding-and-timeout-reconciliation-decision-20261120.md`.
Additional diagnostic triage:
`/initiatives/agentbus/decisions/agy-diagnostic-review-3b6df1d-triage-and-supervisory-governance-decision-20261120.md`.

| Original review ordinal | Disposition and evidence |
|---|---|
| 14, Go startup journal | Fixed safety precondition. Instrumentation of the original connection observes startup schema checks in OFF/MEMORY mode. Startup now uses durable rollback-capable journaling, even for direct `initSchema` callers, before reserving the writer. Capture-free requested unsafe modes are applied only after schema commit; captured stores retain durable modes. The duplicate scoped-key fixture rejects migration and preserves the original schema/integrity on both versions of this installed runtime, so actual index corruption was **not** reproduced or claimed. |
| 17, Go DSN path | Fixed. Original `Open` opens the truncated sibling `team` file for `team?blue`; the escaped file URI preserves `?`, `#` and literal percent escapes. Normal Windows drive URI syntax is retained, but native Windows execution is not claimed here. |
| 21, rollback pair identity | Fixed. The journal records separate events/inbox SHA-256 digests before `ROLLBACK_DURABLE`. Recovery validates both role-bound files before either replacement and checks each private copy again before installation. Swaps, foreign valid databases and missing digests retain the journal/copies and require manual intervention. Old in-flight journals lacking rollback digests are not silently trusted. Existing SIGKILL recovery and a second crash during rollback remain covered. |
| 23, lease restore lifetime | Fixed. `LeaseStore` acquires startup recovery/shared exclusion before SQLite open, closes SQLite before releasing the lock, and releases on initialization errors, repeated close and collection. The added diagnostic lease-write finding is also fixed: purge/release commit errors roll back before another request can start a transaction. |
| 35, canonical inbox domain | Fixed for alias changes. Parent canonicalization is used for initialization locks, sidecars and SQLite; the final filename still cannot be a symlink. Substitution of a canonical parent observed after lifetime-lock acquisition refuses before SQLite. Nested events destinations cannot borrow an ancestor restore lock. For an inbox opened before a nested workspace appears, nested restore/recovery is conservatively refused before mutation while any ancestor is a workspace. Seamless nested-domain migration is **not implemented** and requires explicit reconciliation. |
| 36, cross-workspace bindings | Fixed by the assignment's permitted safe-refusal policy, not rebinding. Any foreign saved delivery or adoption binding, including DELIVERED/ADOPTED history, rejects preflight before checkpointing, rollback staging or replacement. Existing receipt authority and signed state are never cleared. Automatic rebinding remains deferred. |
| 37, delivered timeout | Fixed for the reported post-ACK case. A durable destination-keyed retry queue reconciles only READY tasks to CANCELLED with `timeout_cancelled` audit rows. CLAIMED/DONE, owners, fences and envelopes remain untouched. Inbox commit precedes queue ACK; retry is audit-idempotent. Claims check numeric absolute envelope deadlines against the effective clock and consult only their canonical destination-bound source/retained terminal record. This also protects the interval before router reconciliation and a normally requeued claim after source pruning. Source read contention aborts/retries rather than executing blindly. |
| 27, automatic approval expiry | Fixed. Unavailable rejection publication cannot poison all polling. Authorized automatic expiry can atomically persist REJECTED plus a durable notice intent; retries use normal identity validation and an idempotency key. No fabricated signing authority is introduced. Explicit rejection keeps its existing atomic state/notice contract. If RBAC, trust or durable storage is unavailable, the original pending expiry remains the retry intent, invisible to execution, with an independent deadline guard against approval. Recovery with actual HITL signing enrollment publishes the queued notice exactly once. |
| Intermittent MCP TTL | **Historical root cause unresolved.** Original evidence records lease timestamps/status but no request UTC/monotonic samples or response IDs. Repeated real MCP trials with TTL 2s and an exact 2.5s wait are green; successor IDs remain fenced. A controlled UTC rollback reproduces the elapsed-wait symptom without extending the stored UTC expiry, but does not prove what happened historically. No production lease-clock semantics, sleep tolerance or deadline assertion was relaxed. |

The newer diagnostic triage also assigns destination-conflict isolation and RPC
budget enforcement here. Destination conflicts now retain the original pending
binding, record an idempotent audit and advance recipient scheduling instead of
starving unrelated recipients. The proven original destination can still resume.
MCP response reads now honor each RPC budget, including the remaining original
10-second TTL-validation budget, reject mismatched response IDs and distinguish
notifications. An actual nonresponding child is tested. UTC/monotonic request and
response diagnostics are retained for the still-open historical timing case.

Delivered-timeout metadata is installed transactionally, with one-time backfill
and re-entrant trigger creation. Ongoing queue reads are keyed by destination;
other destinations' terminal history is not scanned for each page.

## Development checks and reproducibility

Use the existing patched SQLite, with no unsafe-runtime override:

```bash
cd /home/oni/okf_agent_workspace/projects/agentbus-factory-coderabbit-63999
export LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513
export PYTHONPATH="$PWD/src"

python3 -m pytest -q tests/test_task_backup.py tests/test_restore_lock.py \
  tests/test_leases.py tests/test_lease_timing.py tests/test_hitl.py \
  tests/test_factory_mcp_validation.py tests/test_task_inbox.py \
  tests/test_task_outbox.py tests/test_restore_routing_review.py
# /tmp/agentbus-64006-regression-verified.log

python3 -m pytest -q tests/test_store.py tests/test_store_hash_chain.py \
  tests/test_identity.py tests/test_identity_phase4.py tests/test_sla.py \
  tests/test_retention.py tests/test_task_broker.py tests/test_durable_inbox_chaos.py \
  tests/test_task_soak.py tests/test_mcp_stdio.py tests/test_windows_restore_gate.py
# /tmp/agentbus-64006-security-shipped.log

python3 -m pytest -q -s tests/test_restore_timeout_mission.py \
  tests/test_task_outbox.py::test_routing_page_work_is_bounded_with_saturated_backlog \
  tests/test_task_outbox.py::test_maximum_routing_page_and_first_legacy_index_migration \
  tests/test_historical_integrity_review.py::test_timeout_priority_does_not_scan_unrelated_or_delivered_history \
  tests/test_historical_integrity_review.py::test_authorization_looks_up_only_the_presented_claim
# /tmp/agentbus-64006-measurements-shipped.log

ruff check .
git diff --check

cd /home/oni/okf_agent_workspace/projects/agentbus-factory-coderabbit-63999/go-core
/home/oni/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.8.linux-amd64/bin/go test -race -count=1 ./...
# /tmp/agentbus-64006-go-final.log
```

Final development outcomes (Python 3.12.3, SQLite 3.51.3, Linux/WSL):

| Selection | Outcome |
|---|---|
| Restore/lease/HITL/MCP/inbox/outbox regression | 426 passed in 223.91s |
| Security, identity, broker, chaos and crash paths | 123 passed, 2 native-Windows tests skipped, 3 subtests passed in 211.31s |
| Mission cases and existing measurement gates | 53 passed in 73.12s |
| Full Go packages, uncached race run | Green; store package 17.533s |
| Ruff and staged diff whitespace | Clean |

At 30,000 backlog entries, an ordinary limit-1 routing page used at most 1,200
SQLite VM steps; limit 1,000 used 29,000. The first legacy-index migration used
839,400 steps. Foreign-destination delivered-timeout queues used 1,000 steps
for both limits 1 and 1,000, at both 2,000 and 30,000 entries (maximum measured
0.071116s). Existing authorization/heartbeat gates remained 13/270 steps at
10 and 2,000 active claims. No numeric gate was relaxed.

Further details are recorded in the implementation handoff
`/tmp/agentbus-64006-implementation-report.md` and the logs above. The new tests
are `tests/test_restore_timeout_mission.py`, three Go startup-safety tests, lease
write/clock cases in `tests/test_lease_timing.py`, and MCP timing/protocol/deadline
cases in `tests/test_factory_mcp_validation.py`. Other selected checks pre-existed.
Existing rollback fault injectors now forward the required role-digest evidence;
their crash/receipt assertions were not weakened.

Original-source comparisons export base `217a9db` into temporary directories and
run the final regression tests against it:
`/tmp/agentbus-64006-baseline-python-shipped.log` and
`/tmp/agentbus-64006-baseline-go-final.log`. Temporary exports are removed.
The original Python source has 26 red cases, 7 green controls and 4 deliberately
deselected new-queue measurement cases. Original Go instrumentation reproduces
unsafe startup journaling and DSN truncation; the failed-migration integrity
control is green on both original and changed source.

Iteration accounting: initial commands found no pytest in the coordination venv
and no Go on PATH; the existing system Python and cached Go toolchain were used.
An early Go fixture lacked `trace_id` and was corrected before claiming a unique
index reproduction. One selection accidentally matched the test filename and
deselected all cases; it provided no evidence. An old-capture fixture initially
removed only part of the newer trigger schema; it now models the complete old
schema, and production trigger creation is separately re-entrant. A SIGKILL
rollback injector initially omitted the new digest argument, exited 1 rather
than reaching SIGKILL, and was corrected and rerun, not suppressed.
Two older outbox fixtures expected the old raised destination exception or lazy
binding-table creation. They now assert the authorized audit-and-continue
behavior and empty installed table, retaining the original receipt, no-duplicate,
pending-state, durable-sync and interrupted-commit assertions.
The prior red selections are retained as
`/tmp/agentbus-64006-security-final.log` and
`/tmp/agentbus-64006-regression-shipped.log`, with the final clean selections
listed above; they are not counted as clean runs.

## Retained limitations and gates

- All unassigned historical findings, the rest of the 65-finding original review
  and 61-finding diagnostic review remain open with their prior dispositions.
  Omission from a later review is not closure.
- The approval TTL guard is stronger, but the separate response-SLA start-clock
  timing question, clock-recovery unknown-outcome accounting and contended
  completion fixture timing remain in Codex's diagnostic backlog.
- The pre-existing **pre-ACK** terminal retry/adoption behavior is unchanged.
  This mission's CLAIMED/DONE preservation applies to the reported DELIVERED,
  post-ACK reconciliation case. Broader pre-ACK policy reconciliation is not
  silently claimed complete.
- Automatic foreign binding rebinding and live nested lock-domain migration are
  not implemented. Missing legacy rollback evidence requires manual recovery.
- Owner-only restore/init/router locks remain unchanged. Multi-UID direct SQLite
  sharing is not enabled. No identity/cursor reconciliation is attempted.
- The two moderate npm advisories, Node engine discrepancy, legacy identity and
  telemetry reconciliation, native macOS verification, and native Windows
  restore durability remain open. No dependencies or live runtime were updated.
- Full independent combined-head Python verification and a fresh immutable-head
  CodeRabbit review remain Codex's gates. RELEASE, MERGE and Windows restore
  durability holds remain active.
