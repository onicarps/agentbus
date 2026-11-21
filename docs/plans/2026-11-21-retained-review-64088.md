# Retained notice, backup, clock and WAL claims, assignment 64088

Worktree: `projects/agentbus-factory-review-backlog-64081`.
Branch: `factory/review-backlog-64081`.
Base: `0bec269f6483cc72fe2dbce4aa511d94af6d100c`.
Mission:
`/initiatives/agentbus/missions/mission_factory_0bec269_review_backlog_20261121.md`.
Exact review: `/.agentbus/reviews/coderabbit-33a468a-64048.log`.

This is implementation evidence, not independent certification or authority to
clear any hold. No delegation, merge, push, tag or release.

## Claim ledger

All nine assigned claims reproduced against the unchanged newer base.

| Exact review ordinal | Reproduction and implementation |
| --- | --- |
| 14, Go live serving recovery | The first rejection and every subsequent publish on the original live store returned the durable-capture error. Retain the first rejected request's error without replaying it; the writer repairs its existing pooled connection before a later request, verifies durable journal selection, restores EXTRA synchronous and rechecks capture under its writer reservation. No store/identity/cursor replacement. Contended recovery still reports an error and can retry. The actual Content-Length stdio server is exercised without process restart, with duplicate-key replay and exactly one committed event. |
| 16, stale claim clock | A source/candidate scan advanced time past the next task's deadline and consumed the returned lease. Refresh production clock/serialized high water after scans, recheck envelope eligibility, evaluate bound source deadlines after their read, and calculate the lease from refreshed time. Explicit `now_ms` stays deterministic. Clock-health rejection rolls back candidate cancellations. |
| 18, changed persistent WAL | A real system SQLite 3.45.1 process opened in DELETE, another patched process selected WAL, and the original writer accepted a new event. Keep the constructor override and recheck effective mode before use and under each existing guarded writer reservation. An existing WAL database is refused, never silently downgraded to evade the runtime gate. Constructor/environment opt-ins and capture/no-capture races are tested. |
| 19, notice starvation | 200 permanently rejected notices prevented notice 201 from being attempted over reopened polling sessions. A persistent metadata cursor rotates indexed ranges through at most 100 intents per retry call. Real trigger rejection, later delivery, backlog retention, eventual recovery and idempotent publication-before-ACK are exercised. |
| 20, SLA notice poll obstruction | A dead-letter insert trigger repeatedly aborted every poll and rolled back the timeout. Polls now defer known database/identity/retry publication errors per event and retain the source as the retry intent. Other notices and unrelated reads proceed. Expired source work is not returned by that executable polling path. Explicit expiry still raises, unexpected programming errors are not hidden, and timeout plus notice remain atomic on success. |
| 21, omitted acknowledged inbox task | An empty same-workspace inbox, missing task, changed envelope or digest passed the original backup checks. Stream every DELIVERED key against the paired inbox and retained source envelope/digest; also validate original ADOPTED receipts. Apply this to backup validation before publication and to restore preflight before swap. Preserve generation, watermark and causal diagnostic checks first. READY, CLAIMED, DONE and CANCELLED receipts, including compacted/pruned source envelopes, remain valid. |
| 23, elapsed SLA lost on prune | Retention deleted an acknowledged source with an elapsed but uncleared SLA while its task remained READY. Captured source retention now pins the ordered prefix until the SLA outcome is durable; cleared SLAs still prune normally. The terminal ledger survives subsequent source pruning. |
| 24, recovered startup directory sync | Startup observed a journal; a competing recovery unlinked it before lock acquisition; real recovery then returned false and startup admitted writers without syncing. Sync the directory after downgrade and unresolved-state checks while still owning the shared lock. Sync errors close the descriptor and refuse startup. No native power-loss claim is inferred. |
| 25, ACK replay preemption | Lost normal/adoption source ACK, worker claim, then source timeout caused retry to erase the active lease/fence and rewrite its envelope. Preserve CLAIMED and DONE receipts, retire READY tasks, retain terminal quarantine markers and ACK the actual stored receipt. The existing two superseded test expectations were updated to the mission-specific preserve-active-lease policy; independent new tests cover completion, repeated ACK, expiry/requeue and stale-fence rejection. |

The implementation uses the mission-specific active-lease preservation rule,
consistent with ordinary delivered-timeout reconciliation. Event 64094 records
the conflict with older test expectations. Agy subsequently ratified the policy
and the two superseded test updates in Event 64097 and
`/initiatives/agentbus/decisions/agy-factory-mission-64088-source-ack-lease-preservation-and-superseded-test-alignment-decision-20261121.md`.
That targeted ratification is not independent combined-head or release clearance.

## Reproduction and development checks

The final new Python regressions run against exported, unmodified `0bec269`
source produced **28 expected behavioral failures and 21 successful controls**,
`/tmp/agentbus-64088-clean-base-reproduction.log`. The temporary export is not
part of the implementation. The Go baseline overlay reproduced both MEMORY
and OFF live-store recovery failures,
`/tmp/agentbus-64088-go-base-reproduction.log`.

New tests:

- `tests/test_retained_review_backlog.py`
- `tests/test_retained_review_edges.py`
- `go-core/internal/store/capture_live_recovery_test.go`
- `go-core/cmd/agentbus-go-serve/main_live_recovery_test.go`

The development runtime uses physical SQLite 3.51.3 via the existing
`LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513`, `PYTHONPATH=$PWD/src`
and `/usr/bin/python3`. No unsafe override is used for these checks. The
separate physical-runtime subprocess removes that library path and the unsafe
override, observes SQLite 3.45.1 and verifies refusal after the external WAL
switch. Other version/override branches are deterministic simulations.

Final command selections and observed counts are recorded in
`/tmp/agentbus-64088-implementation-report.md`. Logs:

- `/tmp/agentbus-64088-regression-final.log`
- `/tmp/agentbus-64088-go-final.log`
- `/tmp/agentbus-64088-ruff-final.log`
- `/tmp/agentbus-64088-capacity-final.log`
- `/tmp/agentbus-64088-routing-final.log`
- `/tmp/agentbus-64088-security-final.log`
- `/tmp/agentbus-64088-new-final.log`

Final Linux/WSL development outcomes:

| Selection | Outcome |
| --- | --- |
| New regressions plus existing directly affected suites | 630 successful cases in 480.64s, including all 49 new Python cases |
| Final rerun of all new Python tests after strengthening subprocess assertion handling | 49 successful cases in 21.73s; the physical-runtime probe removes inherited `PYTHONOPTIMIZE` |
| Existing caller, identity, hash-chain, lease, CLI, MCP and crash suites | 163 successful cases in 301.41s |
| Existing isolated capacity/migration gates | 25 successful cases in 32.70s |
| Existing isolated routing work gates, also included in the affected suites | 16 successful cases in 36.07s |
| Existing uncached Go race suite, optional Python integration enabled, plus new live recovery tests | All packages successful; store 48.339s; no skipped cases |
| Repository Ruff, Go formatting and whitespace | Clean |

Across nonoverlapping Python selections, 818 cases succeeded (49 new and 769
existing, including the nine policy-aligned parameter cases in the two updated
tests). No selected Python case was skipped. These are development checks only.

Worst-case numeric results retain the original gates: admission uses 233 steps
at depth 1 (gate 620) and 9,223 at depth 1,000 (gate 20,600), with overfull
rejections at 61 and 9,052 respectively regardless of 2,000 versus 30,000 history
rows. The 90,000-row initial index migration uses 795,589 steps (gate 2,255,000)
and 0.716117s, while warm startup uses 504 steps (gate 2,000). Default router work
tops out at 2,768 combined steps (gate 10,000). A 30,000-row saturated routing
page with limit 1,000 uses 29,000 steps (gate 100,000); initial legacy index
migration uses 839,400 steps and is explicitly exempt from that existing gate.
Foreign delivered-timeout pages use 1,000 steps across backlog/limit extremes.
The historical review claim about the missing later legacy steady-state budget
remains unassigned and is not represented as closed by these checks.

Earlier development iterations caught a missing-task fixture's foreign-key
cleanup, two unused imports, causal-error precedence, and terminal quarantine
redrive protection. They were fixed rather than weakening the existing checks.
The initial broad run recorded 609 successful cases and those last two
regressions; its log remains `/tmp/agentbus-64088-regression-iteration.log`.

## Boundaries, retained backlog and holds

- Retry cursors contain scheduling progress only, not authority, delivery
  acknowledgement or permission to discard failed notices.
- Retention can remain pinned while notice publication is unavailable. This
  deliberate safety choice can retain disk usage until operators resolve the
  actual error; it does not manufacture a completed timeout.
- Active-worker preservation does not extend the lease or prove the outcome of
  external side effects. Pre-ACK completion gaps and application idempotency
  remain separate concerns.
- Backup consistency checks are not authenticated archive attestations. They
  do not recover missing pre-ACK evidence or repair historical, already-ADOPTED
  unbound deliveries by inference.
- This mission does not certify native macOS/Windows durability. Windows restore
  refusal and the existing identity, legacy telemetry, pre-ACK policy, npm/Node,
  other historical review findings and release/merge holds all remain.
- Codex/Agy still own independent combined-head automated tests, platform
  verification, fresh CodeRabbit review and any later integration authorization.
