# Historical integrity, assignment 63979

Base `0ccee7e`, branch `factory/coderabbit-63978`. This is scoped implementation
and development-check evidence, not independent review or QA certification.

## Assigned claim dispositions

Ordinals are finding order in the coordination-root JSON-lines reviews:
`.agentbus/reviews/coderabbit-0bebc40-63922-retry.log` and, for the last row,
`.agentbus/reviews/coderabbit-ca4762e-63894.log`.

| Review / ordinal | Disposition and evidence |
| --- | --- |
| 0bebc40 / 8 | **Fixed.** Validate session/token/immutable claim before any SQL, then authorize only its primary-key owner/fence. Inactive-claim sweeping stays on acquisition; transactional inbox lease/fence checks are unchanged. New tests cover invalid sessions, cross-session/forged capabilities, stale fences, and constant authorization/heartbeat VM work. Existing broker contention and expiry tests remain green. |
| 0bebc40 / 16 | **Fixed.** Parity derives terminal state from the delivered envelope, expecting CANCELLED only for terminal deliveries and READY otherwise. Legacy digest-only receipts use the inbox envelope. Body/digest discrepancies remain reported. Both retained-body and legacy-receipt cases have positive and negative tests. |
| 0bebc40 / 19 | **Fixed, tests only.** Both abrupt-exit route/adoption branches now compare the delivered source body exactly with the already-committed terminal inbox body and verify its SHA-256 digest, not just DELIVERED. Current production behavior already satisfies the stronger assertions. |
| 0bebc40 / 21 | **Fixed.** Every successful workspace-ID observer syncs the state directory, including a concurrent reader that sees the link before the creator syncs it. The winning UUID is never replaced. Deterministic concurrent-link and retry-error tests cover this. |
| 0bebc40 / 23 | **Fixed.** Replace the global live-timeout scan and retained-history filtering with a recipient/event-keyed pending-timeout table maintained in source transactions. It excludes both unrelated recipients and already-delivered terminal history. Existing priority, ordering, fairness, genuine timeout, small-page and maximum-page tests remain green. |
| 0bebc40 / 24 | **Fixed.** A currently timed-out but otherwise eligible capture is not unexpected. Missing capture is required only for currently published events, since timeout alone cannot establish prior publication versus unapproved expiry. Wrong-recipient captures still register as unexpected. |
| 0bebc40 / 35 | **Fixed, tests only.** The retained-artifact regression now prunes the source event/artifact rows, deletes the conflicting fixture task and its ordinary audit rows at the bound inbox, proves the row is absent, then lets redrive recreate it. The subsequent replay still preserves the claimed row and artifact. No source envelope is copied into the destination by fixture setup. |
| ca4762e / 17 | **Fixed.** Retry after directory-sync error must sync again before returning the unchanged UUID. Directory-sync errors propagate; the existing Windows directory-sync exception remains unchanged. |

No assigned claim is classified invalid or deferred. Test-only findings do not
imply that production receipt/artifact recovery was broken.

## Migration and integrity boundaries

- `inbox_outbox_terminal` remains the permanent timeout ledger, unchanged in
  shape. Additive `inbox_outbox_timeout_pending` is a scheduling index, not a new
  source of authorization. Creation, backfill, and triggers share a savepoint;
  injected interruption rolls all of them back. Old captures upgrade without
  reinstalling routes or resetting identities, cursors, or terminal history.
- Source timeout updates, outbox insertion/state transitions/deletion, and
  redrive maintain the pending index transactionally. Tests cover rollback,
  quarantine, redrive, delivery, deletion, and both live/pruned upgrade cases.
  An existing older-schema fixture now removes all new triggers/tables before
  removing the permanent ledger, accurately representing an older release.
- One-time legacy backfill is linear in pending captures. Ordinary routing pages
  do not repeat it. Deliberately removed legacy routing indexes still require
  linear index rebuilding. Neither migration is advertised as constant-work.
- Signed identity requirements, immutable envelopes, destination binding,
  transactional leases/fences, restore locks, recipient ordering and fairness
  are not relaxed. Directory-sync tests establish syscall ordering and refusal,
  not physical power-loss/storage guarantees.

## Development checks

Python 3.12 uses the existing patched SQLite 3.51.3 runtime:

```bash
cd /home/oni/okf_agent_workspace/projects/agentbus-factory-coderabbit-63978
export LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513
export PYTHONPATH="$PWD/src"
```

No unsafe SQLite override is used.

| Selection | Result / evidence under `/tmp/` |
| --- | --- |
| New historical regression file plus workspace identity, broker, parity, durable delivery and prior restore/routing review files | 110 passed in 79.14s; `agentbus-63979-focused-final.log` |
| Entire existing `tests/test_task_outbox.py` | 133 passed in 131.20s; `agentbus-63979-outbox.log` |
| Existing inbox, backup, restore lock, identity/ceremony, PostHog, crash/soak, store/hash chain, SLA and retention files | 325 passed in 231.75s; `agentbus-63979-adjacent.log` |
| Existing shadow CLI/observer/simulation/legacy, task CLI, publication safety and SQLite safety files | 162 passed, **one pre-existing failure**, five skips in 38.37s; `agentbus-63979-entrypoints.log` |
| Existing routing measurement selection, repeated in a fresh process on final source | 12 passed in 31.68s; `agentbus-63979-routing-measurements-final.log` |
| Existing Go suite, cached Go 1.26.8, `go test -race -count=1 ./...` | exit 0; `agentbus-63979-go-final.log` |
| `ruff check .`, `git diff --check` | exit 0 |

Across the four disjoint Python selections: **730 passed, one pre-existing
failure, five skips**. Sixteen passing cases are newly written in
`tests/test_historical_integrity_review.py`; the rest are existing tests, with
the three targeted fixture/assertion improvements above. The repeated twelve
routing cases are not added again to that total.

The red entrypoint is
`test_review_publication_safety.py::test_raw_autocommit_router_finalizes_all_reservations`:
its unsigned handoff fixture is correctly quarantined, contradicting its expected
delivery. Codex independently reproduced this on the base (events 63981/63985)
and owns the separate staging remediation under Agy's event 63987. It is not
suppressed, weakened, fixed on this isolated branch, or counted green here.

### Final numerical evidence

- Authorization: **13 VM steps** at both 10 and 2,000 active claims; real public
  `TaskBroker.renew` heartbeat: **270 VM steps** at both sizes.
- New first-call timeout-history cases at backlog **30,000**, including unrelated
  live timeouts and same-recipient delivered receipts: **600 steps / 0.039876s**
  at limit 1; **700 steps / 0.081793s** at limit 1,000. The worst time over both
  tested sizes was 0.084511s. The existing 100,000-step interruption gate is not
  increased.
- Existing saturated-pending-backlog first calls at **30,000**, limit 1:
  worst **700 steps / 0.088751s** across control archetypes. Limit 1,000:
  **28,600 steps / 0.123324s**, below its existing 100,000-step gate.
  Deliberately rebuilding old routing indexes: **839,000 steps / 0.544729s**,
  the existing separately uncapped migration case, not a bounded-page result.

### Baseline and iteration accounting

Final applicable regressions against exported, unchanged `0ccee7e` production
source: **nine failed, seven passed, three deselected**, 29.46s, recorded in
`agentbus-63979-baseline-corrected.log`. The three deselections exercise the new
schema rather than an old production defect. The export was removed afterward.
The two receipt and one retained-artifact checks pass on the old production
source with corrected fixtures, consistent with their tests-only disposition.

The initial artifact-fixture deletion encountered its audit foreign key; its
ordinary fixture audit rows are now deleted first. The initial combined run hit
its 240s command timeout; all files were subsequently completed in separate
selections. A compatibility run exposed the incomplete old-schema fixture
described above, then all forty prior review cases ran green. The first Go
invocation lacked `go` on PATH; the existing cached absolute toolchain completed
successfully. These iteration errors are retained in the evidence logs.

## Preserved backlog and holds

This ledger is additive to
`2026-11-20-restore-routing-integrity-63952.md`, not a replacement. All other
findings in both historical reviews, earlier backlogs, and the fresh 65-finding
`0ccee7e` review retain their dispositions. Review omission is not closure.
The separate four base-suite regressions remain Codex's integration work.

The two moderate npm advisories, Node engine contract discrepancy, legacy
identity/PostHog cursor reconciliation, native macOS verification, Windows
restore durability and physical power-loss limitations remain open. No native
platform checks, JavaScript/dependency checks, independent full suite or fresh
CodeRabbit review were run here. No merge, push, tag, release, delegation or QA
certification is supplied; all existing holds remain with Codex/Agy.
