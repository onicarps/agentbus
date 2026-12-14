# Directed d4523a0 review remediation, event 64297

Supervisor: Agy. Base `d4523a0627e74a672d5e9ef3a616fc80a1f68e0e`,
branch `factory/notice-fence-1861022`, isolated worktree
`projects/agentbus-factory-notice-fence-1861022`.
Authority: coordination decision
`initiatives/agentbus/decisions/agy-candidate-d4523a0-coderabbit-direction-claims-19-27-12-and-verification-accounting-decision-20261123.md`
and Section 9 of the mission. Development evidence only, not independent
certification or review clearance. RELEASE HOLD v0.29.0, MERGE HOLD v0.30.0
and WINDOWS RESTORE DURABILITY HOLD remain; no push, merge, tag or release.

## Implementation and recovery boundaries

- Claim 19: only an executor that observes a returned command outcome may
  renew its exact current owner/token and record that outcome under a SQLite
  writer reservation. Expiry alone is not takeover. Owner or token changes
  reject the callback and leave successor state untouched. Unobserved commands
  retain their in-flight receipt and require reconciliation. Sample time after
  reserving the writer and preserve fractional precision, not a truncated TTL.
- Claims 18/21: publish exec/webhook claims from freshly reloaded receipts
  under the lease fence. Receipt revisions prevent a stale same-WorkerID
  process from overwriting progress. A pending POST blocks takeover. Webhook
  idempotency keys bind workspace, role, topic, event and endpoint, not owner.
  Receiver-side idempotency support is still needed for ambiguous network
  retries; external exactly-once delivery is not claimed.
- Claims 15/20: complete, settled original-owner receipts are checked before
  transfer, using their recorded paths. Partial file-plus-webhook receipts
  cannot advance a peer cursor.
- Claim 12: replace the raw DB borrowing escape with a managed internal
  database API. Track transactions and reads/writes, reject new admission on
  close, allow five seconds to drain, cancel abandoned borrowers, wait for
  writer/borrower termination and actual driver connection closure, then
  release restore exclusion. Concurrent Close calls wait for the same result.
- Claim 27: retain mandatory pre-swap archives. Post-swap/recovery restores
  matching workspace/event/header/content-bound outcomes only, while retaining
  immutable archives. Runner intake also recovers matching historical
  quarantine evidence before invoking an adapter. Foreign/mismatched outcomes
  stay quarantined. Conflicting valid outcomes refuse reconciliation.
- Claim 26: explicit offline `doctor --reconcile-workspace-id` requires both
  expected UUIDs, verifies signed trust, excludes database users and streamer,
  and journals the old cursor before adopting the signed UUID. Cursor position,
  counts, timestamps and unknown fields survive. Interrupted repair blocks
  normal startup and resumes with the exact same command. No live workspace
  identity or telemetry was changed by this implementation assignment.
- Claims 28/31/34: only rehydrated mappings supply authoritative headers;
  synthetic null/list/forged headers do not control digest or SLA decisions.
  Malformed targets cannot block later envelopes. Unreadable legacy slots log
  a diagnostic without discarding either readable durable mailbox lane.
- Claims 29/30: reopen-required notice-cursor errors roll back without breaking
  reads. Resume queues use a stable append mutex, event/runner deduplication and
  file/directory sync before delivery accounting. Legacy pre-delivery markers
  are never trusted as proof of queue publication.
- Claim 33: duplicate ACKs with ambiguous pre-upgrade chain charges stop for
  explicit reconciliation without charging again or rewriting the old state.
  Modern event-ledger retries remain idempotent. This is not an invented
  attribution of anonymous legacy charges.
- Claims 3/7: parent simulation checks manifest-bound store inodes before
  recovery or chmod, requires committed source presence at both late
  boundaries, refuses orphan outbox ACKs and checks exact final source IDs
  against the independently declared manifest.
- Claims 42/59: TTL validation rejects early unlock and late lock observations.
  Symlink fixtures skip only the Windows privilege-unavailable error; the
  substitution symlink is prepared before acquiring exclusion.

## Development evidence

Added tests:
`tests/test_review_direction_64297.py`,
`go-core/internal/worker/direction_64297_test.go`,
`go-core/internal/store/direction_64297_unix_test.go`.
The existing 64279 expiry test now distinguishes elapsed current-token expiry
from actual owner/token displacement, preserving strict displacement checks.

- Original d4523a0 source: 24 Python errors and one control in
  `/tmp/agentbus-64297-before-python.log`. Missing new API flags account for
  three of those errors; the final suite additionally exercises duplicate
  legacy ACK accounting through the actual runner entrypoint.
- Original Go source: all six initial directed scenarios reproduced in
  `/tmp/agentbus-64297-before-go.log`, including duplicate exec effects,
  unprotected pending POST and early restore unlock.
- Initial directed Python: 25 successful cases in 15.71s.
- Initial Go renewal check exposed second-precision TTL truncation in this
  implementation; precise post-reservation expiry fixed it. Focused Go race
  rerun was clean.
- Broad existing and new Python suites: 575 successful cases and two
  same-WorkerID contention diagnostic errors in 398.90s,
  `/tmp/agentbus-64297-regression.log`. CAS correctly refused stale writers;
  their error is now classified as transient lease-busy contention, not
  corruption. Unchanged concurrent-worker suite plus directed cases then
  returned 82 successful cases in 60.50s,
  `/tmp/agentbus-64297-contention-recovery.log`.
- Final directed/restore/simulation/identity suites: 120 successful cases,
  zero skips, in 62.81s, `/tmp/agentbus-64297-focused-final.log`.
- Final uncached Go race suite across all packages: clean, with cross-runtime
  Python enabled, `/tmp/agentbus-64297-go-race-final.log`. Includes the actual
  five-second abandoned-transaction cancellation path and rejection of
  subsequent Begin/Exec/Publish operations.
- Ruff `check src tests experiments/inbox_shadow` and patch whitespace checks
  are clean. Existing pytest-asyncio unset-loop-scope warning remains unrelated.

The original local commit was blocked by Droid-Shield potential-secret detection at
`tests/test_review_direction_64297.py:247`. No repeat commit attempt, security
override or flagged-file changes were made. HEAD remains d4523a0 and these
changes are staged, not a delivered commit. Explicit user authorization to
change the flagged file (or user-controlled resolution) is required. Therefore
a fresh committed CodeRabbit review of this change is also blocked and has
not been substituted with a review of the old candidate.
This paragraph records the historical assignment-64297 blocker, not the
current delivery state; see the authorized continuation below.

The full Python suite completed with a freshly rebuilt required Go worker:
2,135 successful cases, four skips and three successful subtests in 1,172.82s,
exit 0, at `/tmp/agentbus-64297-full-pytest.log`. The four skips are optional
observation extras, an inapplicable same-store shadow argument, and two native
Windows lock gates. Production/test source fingerprint was unchanged before
and after the run:
`1a2664e51b42dab15ad04c5d3400c379ceeed36e768e4f59499c06779f5846fe`
(`git diff --cached --binary -- experiments go-core src tests | sha256sum`).
This is staged-source development evidence, not a committed candidate run.
No historical full-suite result on d4523a0 is attributed to these changes.
Results and exact commands are recorded in
`/tmp/agentbus-64297-implementation-report.md`.
Native Windows/macOS, physical power-loss and independent certification are
not claimed. All lower-severity review backlog remains unwaived.

## Authorized continuation, event 64315 (2026-11-24)

The operator explicitly authorized technical sanitization, local candidate
commit and fresh committed CodeRabbit review in event 64315. The synthetic
PostHog configuration argument is now `dummy_posthog_key`; the cursor-preservation
test and its assertions are otherwise unchanged. A fresh commit attempt was
still blocked at the synthetic simulation fixture token on line 247, disproving
the prior PostHog-only diagnosis. That fixture now uses the plain placeholder
`changeme`, with its inode-replacement assertions unchanged. No security control
is disabled or suppressed.

Candidate `2059b5fd43ce1c4b53cff6863b2c2602f0a85ea8` includes all 23
previously staged files (+1,716/-87 lines) and has direct parent
`d4523a0627e74a672d5e9ef3a616fc80a1f68e0e`. Historical staged-source results
above are not attributed to the new candidate. The old `/tmp/agentbus-64297-*`
evidence files are absent in this turn's environment, so their numbers remain
historical handoff/ledger evidence, not newly reverified logs.

Fresh development evidence on the committed candidate:

- Focused existing and directed Python suites: 120 tests, zero skips, exit 0
  in 57.86s, `/tmp/agentbus-64315-focused-2059b5f.log`.
- Uncached `go test -race -count=1 -timeout=180s ./...`: all packages clean,
  exit 0, with cross-runtime Python enabled (store 42.061s, worker 25.912s),
  `/tmp/agentbus-64315-go-race-2059b5f.log`.
- Existing Ruff and committed/worktree whitespace checks: clean, exit 0,
  `/tmp/agentbus-64315-static-2059b5f.log`.
- First full Python attempt stopped at collection with missing declared
  `ruamel.yaml`, exit 2. Installed it only in the ignored venv; the previously
  blocked existing writer suite then returned 63 tests in 4.96s, exit 0,
  `/tmp/agentbus-64315-yaml-dependency-check.log`.
- First executing full Python run: 2,129 tests successful, seven environment-caused
  test failures, three skips and three successful subtests in 1,157.80s, exit 1,
  `/tmp/agentbus-64315-full-pytest-2059b5f-rerun.log`. Errors were one unsupported
  MCP version, four CLI tests inheriting the headless coordination workspace,
  and two active import probes without a venv-installed candidate.
- Corrected only the ignored test environment: installed declared MCP 2.3.0
  and the editable candidate, and unset coordination-workspace/PYTHONPATH
  variables in test child processes (not in shared bus tools). All seven
  previously failing cases plus two existing dependency guards now succeed:
  nine tests in 2.96s, `/tmp/agentbus-64315-environment-correction-final.log`.
- Final-environment uncached Go race rerun: all packages clean, exit 0, with
  cross-runtime Python (store 41.342s, worker 24.998s),
  `/tmp/agentbus-64315-go-race-2059b5f-final.log`.
- Final-environment full Python rerun: **2,136 tests successful, three skips,
  three successful subtests in 1,174.60s, exit 0**,
  `/tmp/agentbus-64315-full-pytest-2059b5f-final.log`. Skips are one inapplicable
  same-store shadow argument and two native Windows lock gates. No test
  assertion or production code was changed to obtain this result.
- Exact commands, recreated SQLite 3.51.3 runtime, and environment limits:
  `/tmp/agentbus-64315-implementation-report.md`. Initial inherited MCP 2.0.0
  was below the declared minimum; final MCP 2.3.0 satisfies it. Native
  Windows/macOS and physical power-loss checks were not run. Git also reported its inherited non-executable
  pre-commit hook was ignored; no hook bypass or permission change was made.

### Fresh committed 2059b5f CodeRabbit outcome

`coderabbit review --committed --fresh --agent --base origin/main` completed
with exit 0 and **105 findings: 22 major, 72 minor, 11 trivial**. Exit 0 is
command completion, not a clean review. The base resolved to
`cff993dbdce869f08e1bd08b2daa64a829359d40`.

Source of record: coordination
`.agentbus/reviews/coderabbit-2059b5f-candidate.log`, byte-identical to
`/tmp/agentbus-64315-coderabbit-2059b5f.log`, SHA-256
`d8255daa2440799e5a8e1ed0a01c710ef7e14ed70948520a3976127bf7746ea3`.
All 105 findings remain **Open, unadjudicated, without waiver**. This
continuation does not implement additional review remediation or conflate the
new ordinals with the historical d4523a0 ledger below. Minor/trivial claims
remain individually recorded in the raw source of record.

The 22 major claims are indexed here for the Agy/Codex follow-up:

| New ordinal | Location | Review claim (not a reproduction claim) |
| --- | --- | --- |
| 8 | `go-core/internal/store/database.go:124` | Managed cancellation context for transaction SQL |
| 9 | `go-core/internal/store/database.go:119` | Borrower registration through driver rollback |
| 12 | `go-core/internal/store/store.go:885` | Cancellation before publish admission |
| 13 | `go-core/internal/store/store.go:1033` | Unbounded pool-counter shutdown wait |
| 19 | `go-core/internal/worker/mailbox.go:218` | Validate and sync the same wake snapshot |
| 21 | `go-core/internal/worker/lease.go:216` | Failed claim commit can strand an unstarted action |
| 23 | `go-core/internal/worker/dispatch.go:54` | Public dispatch claim atomicity |
| 24 | `go-core/internal/worker/lease.go:100` | Python expiry cleanup versus unsettled Go receipts |
| 28 | `src/agentbus/runner/intake.py:28` | Strict done records require LF delimiters |
| 32 | `src/agentbus/runner/intake.py:220` | Mailbox availability when legacy quarantine cannot persist |
| 36 | `src/agentbus/runner/wait_tick.py:324` | One unavailable resume destination blocks other waits |
| 37 | `src/agentbus/runner/loop.py:531` | Adapter replay after the first checkpoint write error |
| 38 | `src/agentbus/task_inbox.py:749` | Cleared SLA versus stale cancellation deadline |
| 39 | `src/agentbus/runner/wait_tick.py:155` | Torn UTF-8 resume-queue tails |
| 41 | `src/agentbus/store.py:673` | Retain SLA retry intent until outcome commit |
| 42 | `src/agentbus/task_backup.py:1031` | Hydrate stored artifacts before checkpoint matching |
| 45 | `src/agentbus/runner/wait_tick.py:165` | Shared ingress writers lack resume locking/boundary checks |
| 53 | `src/agentbus/workspace_identity.py:105` | Recovered pending-journal durability before cursor replay |
| 55 | `src/agentbus/wake_mailbox.py:186` | Shared-runner mailbox quarantine serialization |
| 56 | `src/agentbus/workspace_identity.py:92` | Streamer-lock acquisition before resolving workspace ID |
| 57 | `src/agentbus/wake_mailbox.py:161` | Retained-mailbox idle scan cost |
| 91 | `tests/test_task_broker.py:169` | Contention signal depends on SQLite timeout |

Any follow-up shutdown design must preserve restore exclusion through actual
connection closure; a review suggestion to release exclusion on a deadline is
not accepted as architecture or a waiver here.

The post-review ledger completion is a documentation-only follow-up to 2059b5f.
Python, Go race and CodeRabbit evidence above belongs to 2059b5f, not a claim
that a later documentation-only HEAD was separately reviewed. Production,
test, Go and experiment source trees remain identical to the reviewed candidate.

All standing holds and the 86-finding accounting below remain unchanged.
No independent certification, push, merge, tag, release, or live UUID repair
is authorized by this continuation.

## Exact d4523a0 review accounting

Source of record: coordination
`.agentbus/reviews/coderabbit-d4523a0-candidate.log`, 86 ordered findings,
18 major / 61 minor / seven trivial across 132 files (structured completion
record, correcting the decision's interim 131-file count).
`Local` means a directed implementation with development coverage, not review
clearance. `Open` means retained without waiver, not a reproduction claim.
Earlier candidate ledgers remain authoritative for historical findings.

| # | Severity | Claim | Disposition |
| --- | --- | --- | --- |
| 1 | minor | Idempotence result reporting | Open |
| 2 | minor | Owner marker survives recursive cleanup | Open |
| 3 | major | Fixture identity before parent recovery | Local |
| 4 | minor | Snapshot approval ahead of cursor | Open |
| 5 | minor | Event-ID key before complete scan | Open |
| 6 | minor | Bound ready child wait | Open |
| 7 | major | Committed source rows survive recovery | Local |
| 8 | minor | Owner-marker initialization cleanup | Open |
| 9 | trivial | Contended recovery specific cause | Open |
| 10 | trivial | Lock/marker rejection specificity | Open |
| 11 | minor | Journal override rejection cause | Open |
| 12 | major | Restore exclusion through SQLite connection closure | Local |
| 13 | minor | Python assertions under optimization | Open |
| 14 | minor | Publisher retry versus reopen guidance | Open |
| 15 | major | Settled expired peer delivery paths | Local |
| 16 | trivial | Distinct immutability duplicate bodies | Open |
| 17 | minor | Successful webhook metrics after exec error | Open |
| 18 | major | Webhook takeover protection | Local |
| 19 | major | Current-token observed exec outcome renewal | Local |
| 20 | major | Complete dispatch before peer advance | Local |
| 21 | major | Same-WorkerID fresh fenced exec claim | Local |
| 22 | minor | Nonregular journal probe files | Open |
| 23 | minor | Lease check versus write errors | Open |
| 24 | minor | Missing inbox restore recovery path | Open |
| 25 | minor | Cold events.db startup journal policy | Open |
| 26 | major | Explicit signed/telemetry UUID reconciliation | Local |
| 27 | major | Matching restored runner outcome evidence | Local |
| 28 | major | Authoritative rehydrated headers only | Local |
| 29 | major | Expiry retry cursor reopen-required handling | Local |
| 30 | major | Retryable webhook resume queue delivery | Local |
| 31 | major | Wake target type validation | Local |
| 32 | minor | Explicit Windows initialization unlock | Open |
| 33 | major | Ambiguous legacy duplicate ACK budget charges | Local |
| 34 | major | Durable mailbox survives unreadable legacy slot | Local |
| 35 | trivial | Charged-event ledger persistence cost | Open |
| 36 | minor | Shared wake-file done ledger serialization | Open |
| 37 | minor | Default WAL journal transition contention | Open |
| 38 | minor | Canonical checkpoint root deduplication | Open |
| 39 | minor | Retained timeout evidence in inbox status | Open |
| 40 | minor | Final inbox symlink validation | Open |
| 41 | minor | TTL polling-budget exhaustion accounting | Open |
| 42 | major | Reject early lease unlock | Local |
| 43 | minor | Mailbox lost-rename race serialization | Open |
| 44 | minor | Specific live-store contention error | Open |
| 45 | minor | Notification response-deadline invariance | Open |
| 46 | minor | Both POSIX lock-contention codes | Open |
| 47 | minor | Effective directory permission controls | Open |
| 48 | minor | Persisted wait defaults | Open |
| 49 | trivial | Fixture-owned test-worker build | Open |
| 50 | minor | Both intermediate-arrival assertions | Open |
| 51 | minor | Competing-runner lock refusal specificity | Open |
| 52 | minor | Windows restore crash matrix gating | Open |
| 53 | trivial | Capacity reservation worker synchronization | Open |
| 54 | minor | Verification clock advancement | Open |
| 55 | minor | Restore decision matching completion evidence | Open |
| 56 | minor | Constructor cleanup before garbage collection | Open |
| 57 | minor | Neither live DB replaced on invalid recovery | Open |
| 58 | minor | Local timeout progress under foreign backlog | Open |
| 59 | major | Windows symlink privilege conditioning | Local |
| 60 | minor | Duplicate lookup/mutation reachability | Open |
| 61 | minor | Forced descriptor reuse process isolation | Open |
| 62 | minor | Unexpired age control with intact hash chain | Open |
| 63 | minor | Lock-domain recovery guard specificity | Open |
| 64 | minor | Resume success after quarantine | Open |
| 65 | minor | Nonempty read controls | Open |
| 66 | minor | Task state before receipt backup | Open |
| 67 | minor | Observe every completion-evidence read | Open |
| 68 | minor | Lower SQLite variable limits | Open |
| 69 | minor | Cancellation audit rollback | Open |
| 70 | minor | Quarantine rename before barrier retry | Open |
| 71 | trivial | Distinguish intended path rejection | Open |
| 72 | minor | Capture installer connection cleanup | Open |
| 73 | minor | Injected retention refusal reachability | Open |
| 74 | minor | External WAL writer patched SQLite | Open |
| 75 | minor | Exactly one initial live DB replacement | Open |
| 76 | minor | Stub POSIX WAL runtime check | Open |
| 77 | minor | Windows live-fence restore test gate | Open |
| 78 | minor | Set SQLite override before retained-WAL open | Open |
| 79 | minor | Single cold-start deadline | Open |
| 80 | minor | Unrelated task remains claimable | Open |
| 81 | minor | Winning database survives publication race | Open |
| 82 | minor | WAL writer lock after second inbox open | Open |
| 83 | minor | Committed clock generation after crash | Open |
| 84 | minor | Workspace-only selection test | Open |
| 85 | minor | Restored versus destination clock sample | Open |
| 86 | minor | Redrive rejection specificity and healthy control | Open |

---

## Event 64323 remediation notes (Agy candidate-2059b5f triage, 104 accepted)

Checkpoint-commit accounting only; these are worker-scope development
results, not the final consolidated candidate or its final gates. Base
remains 297e107; no rejected alternative (37 pre-adapter intent, 13
Option 1 deadline unlock, 57 completed-wake deletion) was implemented.

### Milestone 1 P0 blockers (ordinals 24, 38, 42, 55)

- Ordinal 24 (Python advisory leases vs Go wake locks): `src/agentbus/leases.py`
  now rejects normalized `/.agentbus/wake-locks/` resources (forward and
  backslash forms) in `lock_acquire`/`lock_renew`/`lock_release`/`lock_status`
  via `require_advisory_resource`, and `_delete_expired` excludes Go wake-lock
  rows with the triage's `instr(replace(resource, '\', '/'), ...)` clause.
  Ordinary expired leases still purge. Regressions:
  `tests/test_review_64323_p0.py::test_ord_024_advisory_methods_reject_go_wake_lock_namespace`,
  `::test_ord_024_expiry_purge_preserves_go_rows_purges_ordinary[posix/windows]`,
  and the real cross-runtime
  `::test_ord_024_python_cli_ops_leave_go_fence_and_takeover_stays_blocked`
  (actual Go worker holds an in-flight exec lease; Python CLI
  status/acquire/renew/release run against the shared events.db; the expired
  Go row survives value-identical; the rival worker's takeover stays refused;
  the owner then completes exactly one exec).
- Ordinal 38 (source SLA re-read): `src/agentbus/task_inbox.py` `claim` re-reads
  `_source_expiry` after the refreshed clock newly crosses the previously
  observed source deadline, only when `now_ms is None` and the candidate is
  not otherwise expired; envelope expiry and explicit clocks keep their prior
  single-read behavior. Regressions:
  `::test_ord_038_claim_rereads_source_sla_after_clock_crossing[True/False]`
  (real routed events.db; a committed reply clear between first source read
  and clock refresh saves the claim; an uncleared deadline still cancels),
  `::test_ord_038_envelope_expiry_still_cancels_without_source_reread`,
  `::test_ord_038_explicit_now_ms_keeps_single_source_read`.
- Ordinal 42 (artifact hydration before checkpoint reconciliation):
  `src/agentbus/task_backup.py` `_reconcile_runner_checkpoints` queries
  `SELECT type, name, content_blob FROM artifacts WHERE event_id=? ORDER BY id
  ASC` on the existing restore connection and hydrates the payload before
  `_payload_fields`/`_wake_digest` matching. Regressions:
  `::test_ord_042_restore_reconciles_artifact_bearing_checkpoint` (actual
  runner interruption checkpoint for a two-artifact event survives a real
  paired backup/restore; no adapter replay; event recorded done),
  `::test_ord_042_changed_artifact_evidence_stays_rejected` (tampered artifact
  stays quarantined and the adapter replays).
- Ordinal 55 (shared-mailbox quarantine serialization): `src/agentbus/wake_mailbox.py`
  adds the stable `<wake_file>.quarantine.lock` outside `.d` (exclusive,
  bounded-contention, via `restore_lock._lock`/`_unlock`), guards the initial
  `read_bytes` against disappearance, and re-reads under the lock, moving only
  byte-identical corruption. Regressions:
  `::test_ord_055_locked_reread_never_quarantines_fresh_replacement` (stale
  reader subprocess plus peer quarantine plus fresh producer link; quarantine
  evidence and the replacement survive),
  `::test_ord_055_peer_reader_blocks_on_quarantine_lock`,
  `::test_ord_055_entry_vanishing_between_listing_and_read_is_tolerated`.

Scoped worker checks (all on this branch before the scoped commit): the new
file failed pre-fix for the intended reasons (9 hard failures; the envelope,
explicit-clock, changed-artifact controls and one purge variant already
passed) and now passes 13/13 post-fix; affected suites
test_leases/test_task_inbox/test_retained_review_edges/
test_retained_review_backlog/test_task_backup/test_review_direction_64279/
test_review_direction_64297/test_wake_ingress/test_sla/test_cli_lock
307 passed; test_durable_wakes/test_factory_mcp_validation/test_runner 62
passed; milestone gate focused Python 78 passed (2074 deselected); uncached
`go test -race -count=1 -timeout=180s ./...` clean with the Python bridge;
`ruff check src tests experiments/inbox_shadow` and both diff whitespace
checks clean. Full pytest and final CodeRabbit remain final-candidate work.

### Milestone 1 scrutiny round 1 follow-up (coverage gaps on 1ba83c9)

Round 1 scrutiny of 1ba83c9 found no production defect but three unexecuted
contract clauses. This follow-up changes `tests/test_review_64323_p0.py` and
this ledger only; `src/` is unchanged.

- Evidence correction (ordinal 42): the 1ba83c9 worker handoff described the
  ordinal 42 restore fixture as a "two-artifact signed event". That was
  inaccurate. `_publish_artifact_event` published through `EventStore.publish`
  without a configured workspace identity, so both ordinal 42 tests at 1ba83c9
  exercised legacy unsigned events, and no 1ba83c9 test asserted an identity
  envelope. The ledger notes above did not claim signing. No signed-path result
  exists for 1ba83c9; the signed results below are new and belong to this
  follow-up only.
- VAL-ORD-042: `_publish_artifact_event` now calls
  `bootstrap_workspace_identity`/`enroll_identity` before publishing and asserts
  a non-null `identity_envelope`, `verification_status == "verified"` on both
  the returned event and the stored row, and signed `artifact_digests` whose
  SHA-256 values match both artifacts. `_interrupted_artifact_turn` asserts the
  runner checkpoint recorded `identity_verified` and the signed envelope.
  `::test_ord_042_restore_reconciles_artifact_bearing_checkpoint` (restore with
  no adapter replay, event done) and
  `::test_ord_042_changed_artifact_evidence_stays_rejected` (now also asserts
  the archived checkpoint bytes are unaltered; adapter replays once) both run on
  the signed path.
- VAL-ORD-024: `::test_ord_024_advisory_methods_reject_go_wake_lock_namespace`
  is parametrized `[slash]`/`[backslash]`. Each case seeds an expired Go
  tombstone at the exact normalized key, calls `lock_acquire`, `lock_renew` and
  `lock_release` with that row's lease ID/owner, and `lock_status`; each call
  raises the wake-locks `ValueError`, and the full `leases` table snapshot is
  unchanged.
- VAL-ORD-055: new
  `::test_ord_055_entry_vanishing_before_locked_reread_is_tolerated`. A stale
  reader subprocess reads and rejects the corrupt entry, pauses before the
  quarantine lock, a peer `read_mailbox` quarantines it, and no producer
  republishes. Under the lock the reader observes only the quarantine file,
  its locked reread hits the `FileNotFoundError` branch, and it returns 0
  records with exit 0. The quarantine evidence keeps its bytes and still
  validates against its digest name. The existing replacement test shares the
  `_corrupt_mailbox`/`_start_stale_reader` helpers.

Scoped checks for this follow-up (SQLite 3.51.3, `AGENTBUS_REQUIRE_GO_WORKER=1`,
`AGENTBUS_WORKSPACE`/`PYTHONPATH` unset): `pytest -v tests/test_review_64323_p0.py`
15 passed; services.yaml focused gate
`-k 'review_direction_64297 or review_direction_64279 or review_64323'` 80 passed,
2074 deselected; `ruff check src tests experiments/inbox_shadow` clean;
`git diff --check` and `git diff --cached --check` clean. Temporary, reverted
`src/` mutations confirmed each new assertion discriminates: removing the
locked-reread `FileNotFoundError` guard fails the new ordinal 55 case (reader
raises `FileNotFoundError`); matching the namespace without backslash
normalization fails only `[backslash]`; disabling artifact hydration fails the
signed restore case. The Go race suite was not rerun because no Go or
production code changed. Full pytest and final CodeRabbit remain
final-candidate work.

### Milestone 2 P1 Go core: ordinals 8, 9 and 13 Option 2 (jointly)

Ordinal 13 Option 1 (bounded `OpenConnections` wait with a deadline restore
unlock) remains Agy-rejected and was not implemented. Option 2 is implemented
together with ordinals 8 and 9; there is no timeout anywhere between
`sql.DB.Close` and the restore unlock.

- Ordinal 13 Option 2 (physical connection barrier):
  `go-core/internal/store/sqlite_connector.go` adds `trackingConnector`, opened
  through `sql.OpenDB` in `openWithDriver` (`Open` passes the instance that
  modernc.org/sqlite v1.46.2 registered, so registered functions, collations
  and connection hooks still run; the DSN with its `_pragma` values is passed
  unchanged; a driver implementing `DriverContext` would use its own
  connector). `connTracker` counts each `Connect` from before the underlying
  open until the wrapped connection's underlying `Close` returns, released once
  via `sync.Once`. Once shutdown starts, new `Connect` calls are rejected
  before reaching the driver, so an in-progress open cannot slip past
  shutdown. `EventStore.Close` keeps admission rejection, writer/borrower
  drain and the existing 5 s cancellation grace, then calls `sql.DB.Close`,
  `connTracker.closeAndWait()` (no deadline), the restore unlock and
  `close(closeDone)`. Concurrent callers still share `closeErr`. The
  `Stats().OpenConnections` polling loop is removed. Every `Open` startup error
  path now closes the pool and waits for physical closure before the deferred
  restore unlock. The wrapped connection forwards `ConnBeginTx`,
  `ConnPrepareContext`, `ExecerContext`, `QueryerContext`, `Pinger` and
  `NamedValueChecker`, and reproduces database/sql's own fallback when the
  driver lacks one (`ErrSkip`, the deprecated `Execer`/`Queryer`, and the
  `Begin` isolation/read-only checks). `SessionResetter`/`Validator` are
  exposed only if the driver has them, so database/sql's keep-on-rollback
  decision does not change.
- Ordinal 8 (managed transaction context): `Transaction` keeps the managed
  context from `BeginTx`. `Exec` and `QueryRow` now call `ExecContext` and
  `QueryRowContext` with that context, so parent or shutdown cancellation
  interrupts the running SQLite statement.
- Ordinal 9 (borrower retained until driver rollback): `BeginTx` attaches a
  `txCompletion` that the tracked connection binds to the driver transaction.
  Managed `Commit`/`Rollback` retire the borrower only once the driver
  `Commit`/`Rollback` has returned (or the physical connection has closed). An
  `ErrTxDone` or context error from database/sql's own cancellation rollback
  is no longer taken as proof that the rollback finished. Normal pooled
  commits and rollbacks signal as soon as the driver call returns and never
  wait for a physical close.

Regressions (`go-core/internal/store/`, deterministic gates in the test-only
`event64323GatedSQLite` wrapper around the installed driver, plus real
SQLite, restore.lock `flock` probes from a separate descriptor and the real
`EventStore.Close`):
- `event_64323_lifecycle_unix_test.go::TestEvent64323Ordinal008ParentCancellationReachesTransactionSQL/{Exec,QueryRowScan}`:
  a recursive CTE of about 37 s is interrupted (`context canceled`) within
  1 ms of parent cancellation.
- `::TestEvent64323Ordinal008ShutdownCancellationReachesTransactionSQL/{Exec,QueryRowScan}`:
  during the 4.5 s drain grace the statement keeps running, Close has not
  returned and restore.lock is held. The statement is interrupted at about
  5.0 s, Close returns nil, the lock is free and no physical connections
  remain.
- `::TestEvent64323Ordinal009CancellationRollbackRetainsBorrowerUntilDriverRollback`:
  the driver rollback for the canceled transaction is blocked. Concurrent
  managed `Commit` and `Rollback` and `Close` all stay pending, one borrower
  stays registered and restore.lock stays held. After release, both return
  `ErrTxDone`/`context.Canceled`, Close returns nil and on reopen the table
  was rolled back.
- `::TestEvent64323Ordinal009PooledTransactionsDoNotAwaitPhysicalClose`
  (healthy-pooling control): with physical `Close` blocked, 10 rounds of
  commit, explicit rollback and parent-cancel rollback all return promptly.
  They reuse the single physical connection (no new opens or closes, live=1,
  0 borrowers), and 10 committed rows sum to 45.
- `::TestEvent64323Ordinal013DelayedPhysicalCloseHoldsRestoreLockBeyondGrace`:
  physical `Close` is blocked for 5.5 s (longer than the grace). Three
  concurrent Close callers stay pending with restore.lock held, then all
  return nil after release, and the lock is free.
- `::TestEvent64323Ordinal013InProgressConnectAndQueuedOpenersCannotEscapeShutdown`:
  12 queued waiters and a discarded connection leave one database/sql opener
  `Connect` blocked in the driver, with further opener requests buffered.
  Through the grace, the cancellation of every queued waiter and the pool
  close, both Close callers stay pending with restore.lock held and one
  tracked connection. After release both return nil, the lock is free and
  live=0, while database/sql still reported 11–12 `OpenConnections` (its
  leaked opener count).
- `::TestEvent64323Ordinal013StartupErrorWaitsForPhysicalClose`
  (`AGENTBUS_SQLITE_JOURNAL=BOGUS`): with physical `Close` blocked, the
  failed `Open` does not return and restore.lock stays held. After release
  it returns the journal error, the lock is free and live=0.
- `event_64323_connector_test.go::TestEvent64323Ordinal013ConnectorPreservesInstalledSQLiteCapabilities`:
  a connection hook registered on modernc observes `busy_timeout=<configured>`
  and `synchronous=3` at connection creation. The tracked connection
  implements every optional interface listed above and stays the
  resetter+validator variant.
- `::TestEvent64323Ordinal013ConnectorFallbackMatchesDatabaseSQL/{minimal,execer,resetter,validator,both}`:
  for drivers lacking optional interfaces, the observable results of
  exec/prepare fallback, named-parameter errors, read-only and serializable
  begin errors, begin/commit, ping, the reset/validator interface set and the
  driver call log all match plain `sql.Open`.
- `::TestEvent64323Ordinal013TrackerCountsPhysicalConnectionsOnce`: a failed
  open is not counted, a repeated `Close` is released once, `Connect` during
  shutdown returns `ErrStoreClosed` without calling the driver, and shutdown
  waits for the last physical close.

Discrimination (temporary source mutations, each reverted and checked
byte-identical before commit): restoring background-context `Exec`/`QueryRow`
fails all four ordinal 8 cases at about 38 s ("cancellation did not reach the
SQLite statement"). Removing the driver-completion wait fails the ordinal 9
borrower case ("Commit retired the borrower while the driver rollback was
still running: sql: transaction has already been committed or rolled back").
Reinstating `Stats().OpenConnections` polling makes Close hang after physical
closure ("pool still reports 8 open"). Counting a connection only after a
successful `Connect` lets Close return while the opener's `Connect` is still
in progress. The idle-close, startup-error and pooling cases also pass
against the old code; they guard the new barrier against regressions rather
than reproduce the old bug.

Scoped checks (SQLite 3.51.3, `AGENTBUS_WORKSPACE`/`PYTHONPATH` unset):
services.yaml `test_go` (uncached `go test -race -count=1 -timeout=180s ./...`
with `AGENTBUS_INBOX_TEST_PYTHON`) passed in every package. A verbose
store/worker race run had 125 PASS lines, no SKIP or FAIL, and included
`TestPythonInboxCaptureWithGoPublisher` and
`TestPythonCaptureInstallFailureKeepsStartupAtomic/{MEMORY,OFF}`.
`-race -count=3 -run 'TestEvent64323|TestDirection64297'` passed. After
rebuilding `go-core/bin/agentbus-go-worker`, the focused Python gate passed
80, 2074 deselected. `gofmt` and `go vet ./internal/store` reported nothing
for the changed files, and both diff whitespace checks are clean. No Python
changed, so Ruff was not rerun. Full pytest and the final CodeRabbit review
remain final-candidate work.

### Milestone 2 P1 Go core: ordinal 21 (claim commit before side effects)

Implements the triage's Option B, which includes Option A's exact-revision
cleanup, in `go-core/internal/worker/dispatch.go`, `lease.go` and
`wake_progress.go`. There is no receipt schema break: the new
`claim_pending` field is `omitempty`.

- The claim is written inside the lease transaction as `in_flight=<key>`,
  `claim_pending=true`, revision R. A second fenced transaction marks it
  started (`claim_pending` cleared, `WebhookAttempted` set for the webhook)
  at R+1, and that transaction requires the exact revision R, key and pending
  state. The exec or POST runs only after this second commit succeeds.
- If either lease commit fails, nothing external has run. A fenced `release`
  clears only the exact revision this dispatcher wrote (pending R, or started
  R+1 with the prior `WebhookAttempted` restored) and leaves any other
  revision untouched. The dispatcher then returns the retryable
  `wakePersistenceError`. If the release is refused or fails, the receipt
  stays at pending R, which is recoverable, and the action is still not run.
- Fenced recovery: a same-owner claim that finds a pending receipt recovers it
  and logs `wake_claim_pending_recovered`. A same-owner `TryAcquire` on an
  expired lease issues a fresh token for a pending receipt, and a takeover
  accepts a displaced pending receipt and clears it in the successor's copy.
  A live pending owner cannot start after any of these, because its start
  transaction checks the revision, owner, token and expiry.
- A started receipt (`in_flight` set, `claim_pending` false) is still
  fail-closed: same-owner retry reports "uncertain outcome" and takeover
  reports "takeover refused".

Regressions: `go-core/internal/worker/event_64323_claim_test.go`. Each
fault is a real SQLITE_BUSY `tx.Commit` failure: an independent connection
holds a SHARED lock with `AGENTBUS_SQLITE_JOURNAL=DELETE` and a 200 ms busy
timeout. The exec family uses a real `/bin/sh` exec, and the webhook family
uses a real httptest POST.
- `TestEvent64323Ordinal021FailedLeaseCommitBeforeActionCleansClaim/{exec,webhook}/{claim,start}`:
  0 effects, receipt cleared at exactly revision+1 with `WebhookAttempted`
  false. A retry through `Service.Once` produces exactly 1 effect, the
  cursor advances and a settled replay produces no second effect.
- `::TestEvent64323Ordinal021CleanupPreservesSuccessorRevision/{exec,webhook}`:
  a same-identity successor recovers the failed pending claim and is held
  after its own claim commit. The failed dispatcher's cleanup leaves the
  successor's receipt byte-identical and 0 effects. Once released, the
  successor alone produces 1 effect.
- `::TestEvent64323Ordinal021FailedCleanupKeepsPendingClaimRecoverable/{exec,webhook}/{same-owner,takeover}`:
  the lease expires before cleanup, so cleanup is refused. The pending
  receipt stays at the exact revision and 0 effects run. Same-owner recovery
  (new token) or a different-owner takeover then produces exactly 1 effect.
- `::TestEvent64323Ordinal021StartedActionStaysFenced/{exec,webhook}`: the
  started action obstructs its own outcome receipt. Same-owner retry and
  expired-lease takeover are both refused, effects stay at 1 and the
  receipt is unchanged.
- `::TestEvent64323Ordinal021SuccessfulDispatchCommitsClaimBeforeStartAndAction/{exec,webhook}`
  (control): the recorded order is pending commit, then started commit, then
  exactly one action. The action observed the started receipt, and for the
  webhook it observed `WebhookAttempted` already durable.
- `tests/test_review_64323_p0.py::test_ord_024_python_cli_ops_leave_go_fence_and_takeover_stays_blocked`
  now waits for a started (not pending) in-flight claim before it expires the
  lease, because a pending claim is legitimately recoverable.

Discrimination (temporary source mutations, each restored and checked
byte-identical before commit):
- Pre-fix `dispatch.go`/`lease.go`: the `start`-phase cases inject the
  original single claim-commit failure and leave `InFlight` stranded
  (`InFlight:0`, `InFlight:webhook` with `WebhookAttempted:true`). The
  ordering control fails because the action follows the first commit.
- Removing the claim cleanup fails both `claim` cases (pending stranded).
- Matching cleanup without the revision fails both successor cases (receipt
  erased).
- Treating pending as uncertain fails the successor cases and both same-owner
  recovery cases.
- Removing the started-marker revert fails both `start` cases.

Scoped checks (SQLite 3.51.3, `AGENTBUS_WORKSPACE`/`PYTHONPATH` unset):
- `go test -race -count=1 ./internal/worker -run '^TestEvent64323Ordinal021' -v`:
  16 subtests passed.
- `-race -count=3` over the ordinal 21, 64297, 64279 and review worker tests
  passed.
- The services.yaml `test` sequence passed: worker rebuild, focused Python
  gate (80 passed, 2074 deselected) and uncached
  `go test -race -count=1 -timeout=180s ./...` with the Python bridge (every
  package ok).
- `tests/test_durable_wakes.py`, `tests/test_review_64323_p0.py` and
  `tests/test_factory_mcp_validation.py`: 65 passed.
- Ruff, `gofmt` on the changed files and `git diff --check` are clean.

Full pytest and the final CodeRabbit review remain final-candidate work.

### Milestone 3 P1 Python core: ordinals 31, 41, 44, 53 and 56

Regressions: `tests/test_review_64323_regressions.py` (24 cases).

- **31** (`src/agentbus/restore_lock.py::_acquire`): with `O_NOFOLLOW`
  available, an `ELOOP` (Linux) or `EMLINK` (BSD/macOS) rejection of
  `restore.lock` raises `UnsafeRestoreLockError("restore lock must not be a
  symlink")` from the original `OSError`. Other open errors propagate
  unchanged.
  - `test_ord_031_symlinked_restore_lock_is_unsafe_without_following[{real_eloop,simulated_emlink}-{False,True}]`:
    a real symlink to an external file, for the shared and exclusive acquire
    paths. `_lock` is never reached, the cause errno is ELOOP or EMLINK, the
    open used `O_NOFOLLOW`, and the symlink and its target bytes are unchanged.
  - `test_ord_031_unrelated_open_errors_keep_their_meaning[13,28,30]`:
    EACCES, ENOSPC and EROFS keep their errno and are not reclassified.
  - `test_ord_031_recovery_records_manual_intervention_for_symlinked_lock`:
    `recover_interrupted_restore` writes the marker with reason
    `unsafe restore lock` and error `restore lock must not be a symlink`, then
    raises `DatabaseInconsistentError`. The events.db, inbox.db, journal and
    symlink-target bytes are unchanged, and no `.rollback` directory exists.
- **41** (`src/agentbus/store.py::prune_expired`): an unresolved SLA source
  (`PUBLISHED`, `sla_cleared=0`, `sla_deadline` set) pins the retention prefix
  whether or not inbox capture is installed.
  - `test_ord_041_unresolved_sla_retry_intent_survives_unrelated_prune[{timeout,reply}-{False,True}]`:
    a year-2000 SLA source whose dead-letter notice is rejected by a trigger
    during `poll`. An unrelated publish and an explicit prune remove nothing,
    and the source stays `("PUBLISHED", 0, "2000-01-01T00:01:00Z")` with no
    dead-letter row. After a committed timeout or a causation reply, the
    source is pruned and the unrelated event survives. The capture variant
    routes first, so the outbox no longer pins the source.
  - `tests/test_retention.py::test_prune_respects_connection_variable_limit`
    previously pruned uncleared, published SLA rows without capture, which is
    the old behavior. Its published rows now carry `sla_cleared=1`, so it still
    tests chunking, checkpoint and counter accounting.
- **44** (`src/agentbus/task_outbox.py::_route_pending_locked`): after the
  missing-identity check, `_handoff_payload_matches_signature` requires the
  retained `okf/handoff` payload to be a dict that equals
  `identity_envelope.signed.payload` when `artifacts` is excluded. A mismatch
  is quarantined as `signed_payload_mismatch` before any enqueue. The artifact
  digest check still runs afterwards.
  - `test_ord_044_router_quarantines_retained_payload_differing_from_signature[summary,added_key,removed_key]`:
    the retained envelope is edited while `verification_status` and the
    identity envelope/signature stay byte-identical. The result is
    `QUARANTINED_DETACHED`, one audit row `signed_payload_mismatch` and an
    OPEN quarantine. The only task_inbox row is the healthy event, as READY.
    A second route pass adds no audit row.
  - `[artifact_row-artifact_digest_mismatch]`: an untampered payload with a
    tampered artifact row is still quarantined as `artifact_digest_mismatch`.
  - `test_ord_044_untampered_signed_payload_with_hydrated_artifacts_routes`
    (control): the retained payload has no `artifacts` and equals the signed
    payload. Routing produces no audit rows, and the claimed task has the
    hydrated artifacts in id order.
- **53** (`src/agentbus/workspace_identity.py::reconcile_workspace_id`): a
  recovered journal must be a dict with matching IDs and a `cursor_before`
  that is `null` or a JSON object for the legacy ID. For a pending journal,
  `_fsync_file(pending)` and then `_fsync_directory(state)` run before any
  cursor or identity write. If either sync fails, the run aborts before
  either file is touched.
  - `test_ord_053_recovered_pending_journal_is_synced_before_replay`: the
    pending journal is left visible after an interrupted directory sync.
    Recorded order: pending fsync, then `.agentbus` sync, then the first
    mutation (`posthog_cursor.json`). The replay completes with the trusted ID.
  - `test_ord_053_failed_pending_barrier_leaves_state_unchanged_and_retryable[pending_file,directory]`:
    after either sync fault, no write or identity step was recorded and the
    identity, cursor and pending bytes are unchanged. A later interrupted
    identity replace is still recoverable, and the final rerun completes.
  - `test_ord_053_invalid_recovered_journal_is_rejected_before_mutation[foreign_cursor,cursor_not_object,journal_not_object]`:
    raises `ValueError` and leaves the bytes unchanged.
- **56** (`src/agentbus/posthog.py::run_stream`): `PostHogExporter` is built
  inside `with StreamLock(workspace)`. The nonblocking contention refusal is
  unchanged.
  - `test_ord_056_streamer_resolves_identity_only_after_stream_lock`: while
    another `StreamLock` holder runs, a second `run_stream` raises
    "already running" before exporter construction, `workspace_id` or the
    cursor `Cursor.load`, and the identity and cursor bytes are unchanged.
    After the holder releases and the disposable legacy→signed
    reconciliation finishes, a fresh `run_stream(once=True)` enters all three
    while the lock is held (a probe `flock` is refused). It loads the
    reconciled ID, and the cursor saves with that ID. Delivery used an
    in-process fake send with the `dummy_posthog_key` placeholder, so nothing
    went over the network.

Discrimination: before any source change, the new file gave 17 failed and 7
passed. All fault cases failed: raw ELOOP/EMLINK `OSError`, the source pruned
without capture, tampered payloads routed, no pending sync before replay, and
pre-lock identity resolution raising "identity mismatch". The controls passed
(unrelated errno, capture-pinned SLA, artifact-row mismatch, hydrated
artifacts).

Scoped checks (SQLite 3.51.3, `AGENTBUS_WORKSPACE`/`PYTHONPATH` unset,
`AGENTBUS_REQUIRE_GO_WORKER=1`):
- New file: 24 passed.
- 21 affected modules, including restore lock/backup/windows gate,
  retention/SLA, outbox, identity, posthog and the 64297 directed tests:
  732 passed, 3 skipped (native Windows and shadow-argument skips), 6 failed.
  The 6 failures were the retention cases described above. After the
  fixture update, `tests/test_retention.py` gave 9 passed.
- `test_sla_cursor_consistency`, `test_durable_delivery_integrity`,
  `test_identity_phase4`, `test_task_inbox`, `test_tui` and `test_retention`:
  157 passed.
- Focused gate `-k 'review_direction_64297 or review_direction_64279 or review_64323'`:
  104 passed, 2074 deselected.
- Rebuilt worker, then uncached `go test -race -count=1 -timeout=180s ./...`
  with the Python bridge: every package ok.
- Ruff and `git diff --check` are clean.

Full pytest and the final CodeRabbit review remain final-candidate work.

### Milestone 3 P1 Python core: runner ordinals 28, 32, 36, 39 and 45

Regressions: `tests/test_review_64323_regressions.py` (26 new cases).
Rejected ordinal 37 (pre-adapter intent files) was not implemented; the
at-least-once checkpoint semantics are unchanged.

- **28** (`src/agentbus/runner/intake.py::load_done_ids`): strict mode frames
  records on LF only (`prefix.split(b"\n")` after the existing unterminated
  tail truncation), strips one optional CR and ASCII space/tab, and requires
  an exact ASCII `^[0-9]+$` match inside the signed int64 range before
  conversion. `splitlines()`/`strip()`/`int()` can no longer manufacture done
  IDs from `\v`, `\f`, bare `\r`, `\x85`, U+2028, NBSP, Unicode digits, signs
  or underscores. The quarantine-before-truncate repair and final fsync
  barriers are unchanged. Lenient (`strict=False`) compatibility mode keeps
  the old forgiving parse and never repairs.
  - `test_ord_028_strict_done_accepts_lf_crlf_and_ascii_padding`: LF, CRLF and
    space/tab-padded records parse to {1,2,3,4} with the file untouched.
  - `test_ord_028_strict_done_rejects_non_lf_framing_and_int_edges[12 cases]`:
    each payload raises `corrupt runner done ledger`.
  - `test_ord_028_compatibility_mode_keeps_lenient_parsing` (control):
    `b"42\x0b43\nnot-a-number\n7"` still yields {42,43,7} unrepaired.
  - `test_ord_028_strict_done_quarantines_unterminated_tail`: `b"5\n6"` reads
    {5}, truncates to `b"5\n"` and archives the exact original bytes.
- **32** (`src/agentbus/runner/intake.py::read_file_intake`): a legacy-slot
  quarantine `OSError`/`ValueError` is caught, logged as an error and leaves
  the slot untouched; the already collected durable mailbox lanes are still
  returned sorted. Write-side `preserve_legacy_wake` still raises.
  - `test_ord_032_failed_legacy_quarantine_keeps_durable_mailbox_lanes[OSError,ValueError]`:
    wakes [1, 2] returned from both durable lanes, failure logged, legacy
    bytes unchanged.
  - `test_ord_032_write_side_quarantine_failure_still_raises`: delivery-side
    quarantine failure propagates, so intake is never falsely marked durable.
- **36** (`src/agentbus/runner/wait_tick.py::tick_waits`): every phase
  (crash-recovery, timeout, predicate match) wraps its `fulfill_wait` call in
  `try/except Exception`, logs the wait_id and continues. A pre-claim phase-2
  failure holds the durable cursor (`cursor_blocked`) so it cannot advance
  past the unclaimed matching event. Direct `fulfill_wait` still raises.
  - `test_ord_036_failed_recovery_leaves_healthy_waits_progressing`: direct
    call raises; the failed claim keeps its persisted resume_event_id while
    the healthy wait fulfills, and the next tick completes it with the same
    resume_event_id.
  - `test_ord_036_failed_timeout_leaves_later_timeouts_progressing`: the
    later expired wait still reaches `timeout`; the failed one stays
    `fulfilling` and completes on retry.
  - `test_ord_036_failed_match_leaves_cursor_before_unclaimed_event`: an
    injected claim failure leaves the wait `pending`, the cursor at 0, and
    the healthy wait fulfilled; after the fault clears, the wait fulfills and
    the cursor advances past the match.
- **39** (new `src/agentbus/wake_queue.py`, used by
  `wait_tick._append_resume_queue`): under the exclusive `.resume.lock` the
  writer reads raw bytes, archives the exact damaged bytes via
  `quarantine_legacy_wake` (`<queue>.invalid-<sha256>`), truncates to the last
  complete LF and fsyncs before dedupe decoding each complete line
  individually (invalid UTF-8/JSON complete lines are skipped, never fatal),
  then appends and fsyncs file plus directory. Repair precedes the dedupe
  early return. `iter_queue_envelopes` now reads binary and skips a damaged
  complete line instead of failing the whole scan.
  - `test_ord_039_torn_tail_quarantined_and_truncated_before_append`: a torn
    multibyte tail is archived byte-exact and removed; the valid record, a
    damaged complete line and the new record remain; `iter_queue_envelopes`
    yields [1, 3].
  - `test_ord_039_dedupe_hit_still_repairs_torn_tail`: a dedupe hit appends
    nothing yet still leaves the queue newline-terminated with the archive.
- **45** (`src/agentbus/wake_queue.py` shared by
  `wait_tick._append_resume_queue` and
  `wake_ingress.IngressStore.mark_and_enqueue`): both writers hold the
  identical `<queue>.resume.lock` (regular-file checked, bounded contention
  retry like the mailbox quarantine lock) across repair, dedupe, append and
  fsync+directory sync. Ingress repairs before the seen check, appends
  durably before committing `INSERT INTO seen` (IntegrityError on a lost race
  reports dedupe after rollback), so a failed append never marks seen and a
  retry finds the durable record without duplication. No file/SQLite
  atomicity is claimed.
  - `test_ord_045_ingress_and_wait_writers_share_resume_lock`: an actual HTTP
    POST to a running `WakeIngressServer` repairs the torn tail on a seen
    hit; while the test holds `.resume.lock`, both a live POST and a separate
    `_append_resume_queue` subprocess stay blocked, then complete after
    release with records [1, 42, 77] intact.
  - `test_ord_045_concurrent_http_and_subprocess_writers_never_splice`: 15
    concurrent HTTP POSTs plus a 15-append subprocess on one queue produce 30
    parseable LF-terminated records with the exact id sets.
  - `test_ord_045_failed_append_marks_nothing_seen_and_retry_finds_durable_record`:
    with the queue path obstructed, the POST fails and seen stays unmarked;
    after repair the retry enqueues once; a pre-queued record without a seen
    row is not duplicated when its POST completes.

Discrimination (temporary `git stash push -- src/`, restored byte-identical
with `git stash pop`): 18 of the 26 new cases fail against pre-fix sources —
all strict-reject framing cases, both ordinal 32 quarantine injections, all
three ordinal 36 isolation cases, both ordinal 39 torn-tail cases, the
shared-lock and failed-append ordinal 45 cases. The 8 controls (LF/CRLF
acceptance, int64/nonpositive edges, lenient mode, tail quarantine, write-side
raise, concurrency stress) already passed and guard the fix.

Scoped checks (SQLite 3.51.3, `AGENTBUS_WORKSPACE`/`PYTHONPATH` unset,
`AGENTBUS_REQUIRE_GO_WORKER=1`):
- New ordinal cases: 26 passed (6.85s).
- `test_review_64323_regressions.py`, `test_review_64323_p0.py`,
  `test_wake_ingress.py`, `test_review_direction_64297.py`,
  `test_review_direction_64279.py`, `test_candidate_review_64247.py`,
  `test_async_suspend.py`, `test_busy_wait_breaker.py`: 205 passed.
- `test_runner.py` + `test_durable_wakes.py`: 57 passed.
- Milestone gate `-k 'review_direction_64297 or review_direction_64279 or
  review_64323'`: 130 passed, 2074 deselected.
- `ruff check src tests experiments/inbox_shadow` and both
  `git diff --check` variants are clean.

Full pytest, the uncached Go race suite (no Go changed) and the final
CodeRabbit review remain final-candidate work.

### Codex remediation checkpoints through 873e68a (2026-11-26)

The continuation on `codex/remediate-02e41cf` contains the following local
checkpoints after `02e41cf`: `5c43849`, `925d80f`, `84bf49d`, `141ad90`,
`a09f42f`, `b37807c`, `fb3b294`, `07009fd`, `7d64e4e`, `57e38ff`,
`a3e674d`, `5e284e9`, `7144192`, `807b0a3`, `baa0c7f`, `b0bd90b`,
`acfd0b1`, `7cdc422`, `d11a0a9`, `41abdb8`, `b56d769`, `bec0d28`,
`1d68e63`, `af121db`, and `873e68a`. Their commit messages and diffs are
the source of record for the individual changes; this list does not certify
release readiness. The present follow-up coordinates Python capture installation
and Go unsafe journal initialization through `events_init.lock` and adds a
cross-runtime contention regression. Full candidate verification and review
remain separate release gates.


### Batch G2 partial follow-up (event 64460)

Receipt fast-return now syncs its directory; delivery namespace accepts only valid nonzero UUIDs while preserving the original valid ID bytes and persisted retry keys. Lease migration filters candidates, caches resolved aliases, handles ancestor marker components and retains missing marker-only aliases; active unresolved leases remain errors. The worker resets idle activity even when a drain reports both matches and an error. Additional focused regressions cover namespace isolation and missing aliases. Cross-config duplicate write paths and test hardening in direction_64279_test.go remain open. The first Go race run exposed a stale lease capture guard assertion: after the rejected fence, the next writer repairs the connection before releasing the lease. The test now checks both the unchanged lease at rejection and durable repair before release. This checkpoint is not a release gate.

### Final Go worker follow-up (event 64464)

Lease migration checks canonical resources first and resolves each possible workspace boundary when marker components also appear in ancestors or topics. Worker configuration loading validates resolved write destinations across sibling worker configurations with distinct identities. The configuration-change regression now checks the specific reconciliation refusal and an unchanged repeat. These checks do not constitute the full candidate release gate.

### Partial Go worker follow-up (event 64484)

Literal workspace sibling discovery skips directories and applies to external configs; snapshot and mailbox destinations are compared together. Lease migration scans overlapping markers and rejects ambiguous workspace boundaries. New webhook keys canonicalize UUIDs while persisted keys remain authoritative. File mailbox retries accept equivalent deliveries from a successor worker while retaining workspace, event and payload checks. Regression tests cover these changes and the previously incomplete cursor and receipt assertions.

Remaining: detection of case-equivalent destinations on case-insensitive filesystems, and avoiding a full legacy lease migration scan on every public dispatch. This checkpoint does not close event 64484 or the candidate release gates. The first race run exposed a self-conflict for canonical resources with embedded markers; that defect was corrected before the subsequent run.

### Final Go worker follow-up — event 64488

Wake destination validation probes the nearest existing target directory for case sensitivity (Windows uses case-insensitive comparison), including missing suffixes and mailbox names. Probe errors stop validation rather than guessing. Public dispatch now initializes its lease store without the full historical migration and reconciles only aliases with the requested resource suffix, retaining the existing workspace-boundary ambiguity and lease-conflict checks. Full migration remains on service initialization. Regressions cover missing case variants on the host filesystem, targeted migration isolation, and targeted ambiguity rejection. Case-insensitive behavior is exercised when the test runs on a case-insensitive filesystem; this host's filesystem is case-sensitive.

### Partial runner and mailbox follow-up — event 64507

The continuation isolates unreadable primary mailbox intake and retryable wait
registration, validates the opened legacy slot as a nonblocking regular file,
confines resume mailbox directories, normalizes configured runtimes, and allows
structured producer IDs when a runtime is supplied. It bounds new quarantine
filenames, validates wake serialization before invoking an adapter, defers SLA
notice errors, compares resolved archived owners, and retains restore ACK markers
when publication needs retry. The visibility-barrier regression now places its
matching event beyond the barrier. This is a partial checkpoint: bounded wait
scanning with durable per-wait/topic continuation and charged-event compaction
that preserves restore replay remain open. Final candidate verification and
fresh CodeRabbit reviews remain separate gates.

### Runner continuation follow-up — event 64515

Pending waits now retain a locked, durable per-wait scan cursor and scan at most
one 500-event page per topic per tick. Visibility barriers and unclaimed match
retries bound advancement, and restore reconciliation clamps cursors to the
restored event head. Runner budgets append durable incremental charges and
periodically compact them into a sequenced snapshot, retaining per-event
identities for replay after restore. Candidate-wide checks and CodeRabbit
reviews remain separate gates.

### Event 64519 partial checkpoint

Codex addressed typed nil and defined byte-slice argument snapshots, wake path
normalization, generic exec diagnostics, Unicode and full-suffix lease filtering,
partial budget WAL preservation and repair, batch-aborting reload errors, wait
cursor handling, topic-specific visibility barriers, synced terminal transitions,
mailbox entry checks and filename encoding, streamer unlock, and several review
test weaknesses. This checkpoint is incomplete: later snapshot ordering in
`writeWake`, early restore canonicalization, legacy budget duplicate-ACK policy,
and remaining review and regression coverage still require work. Do not treat
this checkpoint as the requested final polish or release authorization.

The current partial checkpoint ran 137 selected Python tests under SQLite
3.51.3 with the Go worker required, the full Go race suite, Windows cross-vet,
Ruff 0.15.15, and the diff whitespace check. The worker binary was rebuilt.
The wider review and full set of directed changes remain open.

### Event 64523 closeout

Wake snapshots now serialize updates with an OS file lock and retain a newer
snapshot while recording older events in the mailbox. Early restore recovery
materializes an accepted events alias before clearing the journal. Migrated
legacy budgets retain their provenance so duplicate acknowledgements remain
recognized across reloads; current-format budgets continue to use their event
ledger. Waits preserve the distinction between an explicit zero boundary and a
missing legacy boundary. Windows recovery no longer requires POSIX mode 0600
on the workspace identity marker. Synced terminal writes and streamer unlock
were already present at the start of this closeout. Regression coverage includes
concurrent wake writes, legacy duplicate acknowledgements, zero-boundary scans,
and early restore of an aliased database. The full candidate suite and fresh
CodeRabbit review remain Agy's release-candidate gates.

The legacy duplicate-ACK rule assumes the acknowledgement was already charged;
legacy snapshots do not contain enough event identities to prove that attribution.
Two prior tests expecting an extra charge were updated for this directed policy.
The selected backup, wait, durable-wake and identity run completed with 241
checks green under SQLite 3.51.3 with the Go worker required. The uncached Go
race suite and Windows cross-vet completed cleanly; the worker was rebuilt.
The budget and directed-review selection was rerun after updating the two policy
expectations: 57 checks green. Ruff 0.15.15 and `git diff --check` were clean.

## Python src review continuation, 2026-12-01: locking and identity

This section numbers findings by their order in the supplied
`coderabbit-8d41291-src-vs-main.log`, not the older ordinals above.
Historical baseline: `7a9a0f2`; implementation is the local commit titled
**Anchor workspace identity lifecycle and harden restore mutex access**.
All inherited Feature 1 edits, including the previously untracked
`tests/test_m1_src_locking.py`, were inspected, preserved and freshly exercised.
No historical test-first result is claimed.

| Finding | Verified disposition and implementation | Focused development evidence |
| --- | --- | --- |
| 1 | Valid: a workspace reader previously accepted a missing mutex. Inspection now refuses with an initialization diagnostic before SQLite, without creating state; initialized readers retain shared exclusion through physical close. CLI list/show preserve genuinely standalone inspection rather than inventing a workspace from its parent directory. | `test_workspace_reader_missing_mutex_refuses_before_sqlite`, `test_reader_holds_exclusion_through_close_and_standalone_still_works`, `test_standalone_cli_inspection_does_not_invent_workspace` |
| 2 | Valid: final-entry protection depended on POSIX `O_NOFOLLOW`. Acquisition and inspection now share a safe opener: nonblocking no-follow regular/single-link validation on POSIX, `CreateFileW(OPEN_REPARSE_POINT)` plus handle type/attributes/link validation on Windows. Failure closes descriptors/handles. Existing symlink recovery diagnostic is preserved. | POSIX unsafe-entry matrix; `test_windows_restore_entry_rejection_closes_handle`, `test_windows_restore_open_failure_and_valid_control` |
| 5 | Valid: plain malformed-UUID `ValueError` escaped `identity init`. Convert it to a Click diagnostic before trust initialization. | `test_identity_cli_malformed_uuid_is_click_error_without_trust` |
| 14 | Valid under the stated writable-workspace-entry threat: repeated `lstat` was not a capability. `StateDirectory` pins a no-follow, descriptor-validated directory; UUID lock/read/temp/no-replace publication/link fallback/recovery marker/cleanup/sync use relative directory operations throughout. Windows pins a verified non-reparse directory without delete sharing. Shared backup/shadow/mailbox helpers accept anchored entries without converting POSIX child IO back to pathnames. Existing durable no-replace and interrupted hard-link recovery remain. | `test_uuid_directory_swap_cannot_redirect_child_io`; six-stage `test_uuid_fallback_lifecycle_stays_on_pinned_directory` (temp, marker, link, cleanup, sync, interrupted recovery); descriptor cleanup and Windows directory-pin branches |
| 24 | Valid: reconciliation formerly omitted the normal-open init mutex. It now owns that same stable byte-zero mutex through final journal rename and directory sync. Order is restore, streamer, identity init; ordinary opens wait, then see the completed ID or reject the pending journal. Cursor contents survive adoption and interrupted retry. | `test_reconciliation_owns_init_mutex_through_final_sync`, `test_interrupted_reconciliation_blocks_opens_then_preserves_cursor_on_retry`; existing `test_review_64323_regressions.py` streamer/durability/cursor controls |
| 26 | Valid; actual implementation is `posthog.StreamLock`, not the review's file attribution. Seek to zero before Windows `msvcrt.locking`, preserving prior PID contents and closing the handle on failed acquisition. | `test_windows_stream_mutex_uses_byte_zero_and_preserves_failed_pid` |

Existing durability-observer tests were adapted only to recognize the anchored
directory/entry objects; their sync ordering and state-preservation assertions
remain. Two CLI schema fixtures now explicitly initialize restore exclusion
before their read-only snapshot, so they still test the original schema and
no-mutation guarantees rather than the newly required missing-mutex refusal.
The intentional committed-delivery broker test is unchanged.

### Executed development checks

Commands ran in the isolated implementation worktree, using the manifest
environment below (no live workspace, sequential pytest, no xdist):

```bash
env -u AGENTBUS_WORKSPACE -u PYTHONPATH \
  -u POSTHOG_API_KEY -u POSTHOG_PROJECT_API_KEY \
  LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513 \
  PATH=/home/oni/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.8.linux-amd64/bin:/home/oni/okf_agent_workspace/projects/agentbus-codex-02e41cf/.venv/bin:$PATH \
  GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off AGENTBUS_REQUIRE_GO_WORKER=1 \
  .venv/bin/python -m pytest -q -ra <modules below>
```

- Fresh inherited baseline: focused locking plus existing restore-lock,
  workspace-identity, 64323 and historical-integrity suites yielded
  **168 passed, 1 failed** in 61.71s. The failure caught a changed symlink-lock
  diagnostic; implementation restored the existing diagnostic, not the test.
- Added lifecycle cases: **53 passed** in 3.21s before CLI additions.
- An overlarge combined selection hit its 240-second command limit before
  producing final failure details. A narrow rerun exposed standalone CLI
  workspace inference and missing-mutex schema-fixture assumptions.
  A subsequent task-CLI/focused rerun yielded **114 passed, 1 failed** in
  15.74s, identifying the remaining schema fixture; corrected as described above.
- Final successful modules: `tests/test_m1_src_locking.py`,
  `tests/test_restore_lock.py`, `tests/test_workspace_identity.py`,
  `tests/test_review_64323_regressions.py`,
  `tests/test_historical_integrity_review.py`, `tests/test_identity.py`,
  `tests/test_identity_platform.py`, `tests/test_identity_ceremony.py`,
  `tests/test_identity_phase4.py`, `tests/test_posthog.py`,
  `tests/test_task_backup.py`, `tests/test_task_cli.py`:
  **426 passed** in **182.48s**, exit 0.
- Additional existing CLI/hold/barrier modules: `tests/test_cli.py`,
  `tests/test_cli_lock.py`, `tests/test_rc_core_state_identity.py`,
  `tests/test_windows_restore_gate.py`, `tests/test_restore_completion_safety.py`,
  `tests/test_restore_timeout_mission.py`, `tests/test_inbox_shadow_cli.py`:
  **195 passed, 2 skipped, 3 subtests passed** in **117.97s**, exit 0.
  Both skips require native Windows APIs.
- Shared-helper and unchanged broker compatibility:
  `tests/test_task_shadow.py`, `tests/test_durable_wakes.py`,
  `tests/test_task_broker.py`: **86 passed** in **82.13s**, exit 0.
  The final successful selections total **707 passed, 2 skipped** plus
  **3 successful subtests**, including all **55** new focused cases.
- Changed-file Ruff (all nine changed source files and all five changed/new
  Python test files) passed. `git diff --check` passed.
  The exact lint/check commands were:

```bash
/home/oni/.local/bin/ruff check \
  src/agentbus/cli.py src/agentbus/posthog.py src/agentbus/restore_lock.py \
  src/agentbus/state_directory.py src/agentbus/task_backup.py \
  src/agentbus/task_inbox.py src/agentbus/task_shadow.py \
  src/agentbus/wake_mailbox.py src/agentbus/workspace_identity.py \
  tests/test_historical_integrity_review.py tests/test_review_64323_regressions.py \
  tests/test_workspace_identity.py tests/test_task_cli.py tests/test_m1_src_locking.py
git diff --check
```

These are scoped implementer development checks, not independent QA or release
certification. Native Windows and macOS execution are unavailable; Windows
handle/no-follow/offset branches are deterministic fault-injection evidence,
not native-platform certification. Windows directory fsync durability is not
claimed. Trusted workspace ancestors and ordinary same-directory child access
remain deployment boundaries; this does not claim whole-workspace protection
against an arbitrary hostile writer.

No broader release matrix or new CodeRabbit audit ran. Later src findings
remain assigned to their own features; helper changes here do not claim their
resolution. Ordinal 37's no-pre-adapter-intent exclusion, Ordinal 13 Option 1's
physical-close barrier/no deadline unlock, Windows paired restore/recovery
ENOTSUP, RELEASE HOLD v0.29.0, MERGE HOLD v0.30.0 and WINDOWS RESTORE DURABILITY
HOLD remain unchanged. Nothing was pushed, published, merged, tagged or released.

## Python src review continuation, 2026-12-01: store, leases and doctor

Findings below use the same `coderabbit-8d41291-src-vs-main.log` order and
historical baseline `7a9a0f2`. Local implementation commit title:
**Preserve SQLite locks during doctor probes and harden store failure paths**.
Recovery inherited uncommitted changes in `doctor.py`, `leases.py`, `store.py`
and `tests/test_m1_src_store.py` from an interrupted worker. Those changes were
inspected and preserved, then freshly validated and extended with four cases.
No previous-worker validation or historical failing regression is claimed.
Feature 1 commit `b4e805f` remains intact.

| Finding | Verified disposition and implementation | Focused development evidence |
| --- | --- | --- |
| 3 | Valid: closing a raw DB descriptor can drop another SQLite connection's POSIX process-owned locks. Both doctor header reads now run in an isolated Python child, read at most 20 bytes, validate a regular file after a nonblocking open, and have a five-second subprocess timeout. Mode still comes from the actual header, not immutable SQLite's misleading `journal_mode`. The existing immutable read-only integrity/schema inspection is explicitly closed even on error. | `test_doctor_preserves_parent_sqlite_locks`: both probes preserve IMMEDIATE and EXCLUSIVE rollback-journal transactions against a real separate-process writer, with an unlocked control after rollback. Header DELETE/WAL byte-preservation, missing/corrupt, timeout-injection and actual FIFO controls also pass. |
| 4 | Valid: LeaseStore previously followed final `events.db` symlinks before connection/schema initialization. Reject both target and dangling final symlinks before `sqlite3.connect`; the existing ExitStack/finalizer releases startup restore exclusion on constructor failure. | `test_lease_store_rejects_final_symlink_before_connect_and_releases_lock`: no connect, unchanged target bytes/nonexistence, successful exclusive restore acquisition afterward. Ordinary acquire/release and failure-free close remain supported. |
| 17 | Valid residual despite `bc5d8bf`'s other interruption guards: duplicate expiry-notice reconciliation omitted a BaseException rollback guard. The ACK transaction now rolls back and re-raises interruptions during receipt deletion or commit. Notice authentication remains under the same writer reservation. | Four `test_duplicate_notice_ack_rolls_back_interruptions` cases inject KeyboardInterrupt/SystemExit after DELETE or before underlying COMMIT. Each preserves the receipt/events, clears `in_transaction`, permits a subsequent publish and successful retry, and leaves exactly one notice with a valid chain. Existing abrupt-restart before/after-commit and conflict/authentication controls pass unchanged. |
| 19 | Valid: raw SQLite UTF-8 decode exception strings can contain payload prefixes. Retention logs and legacy-anchor/forward-chain results now emit fixed `malformed_text` diagnostics plus the event ID, never the decode exception. | Invalid-UTF8 private-marker fixtures verify absence from captured retention logs and serialized chain results. Retention prunes only the valid prefix, preserves the malformed row and suffix, and refuses to advance again. Legacy/forward classification and earlier readable hash-divergence priority remain intact. |

### Executed development checks

All pytest commands ran from the implementation worktree, with inherited
workspace, Python path and telemetry keys unset, and SQLite 3.51.3:

```bash
env -u AGENTBUS_WORKSPACE -u PYTHONPATH \
  -u POSTHOG_API_KEY -u POSTHOG_PROJECT_API_KEY \
  LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513 \
  PATH=/home/oni/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.8.linux-amd64/bin:/home/oni/okf_agent_workspace/projects/agentbus-codex-02e41cf/.venv/bin:$PATH \
  GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off AGENTBUS_REQUIRE_GO_WORKER=1 \
  .venv/bin/python -m pytest -v -ra <selection below>
```

- Initialization script succeeded and asserted SQLite **3.51.3**.
- Existing-suite baseline: `tests/test_doctor.py tests/test_leases.py
  tests/test_store.py tests/test_store_hash_chain.py`, using `-q -ra`
  and the same unsets/library path (without the Go environment additions):
  **38 passed in 9.46s**, exit 0.
- Fresh inherited focused module, likewise without the Go additions:
  **17 passed in 6.65s**, exit 0.
- Final focused and affected selection: `tests/test_m1_src_store.py
  tests/test_doctor.py tests/test_leases.py tests/test_lease_timing.py
  tests/test_store.py tests/test_store_hash_chain.py tests/test_store_windows.py
  tests/test_rc_core_store_ordering.py`:
  **92 passed in 24.41s**, exit 0, including all **21** focused cases.
- Existing compatibility selection: `tests/test_sla_cursor_consistency.py
  tests/test_notice_fence_64221.py -k 'not restore and not absent_fence'`:
  **56 passed, 21 deselected in 32.31s**, exit 0.
  Deselected cases concern unrelated restore/fence-history behavior.
- No failures occurred in this recovery worker's executed checks. The interrupted
  worker's results are unknown, not silently counted as successes.
- Changed-file Ruff and patch whitespace validation passed, exit 0:

```bash
/home/oni/.local/bin/ruff check \
  src/agentbus/doctor.py src/agentbus/leases.py src/agentbus/store.py \
  tests/test_m1_src_store.py
git diff --check
```

These **148 final passing cases** are scoped implementer development evidence,
not independent QA or release certification. The existing pytest-asyncio unset
loop-scope warning remains. No Go source/runtime-worker path changed; the required
Go environment was enabled for final selections, but no new Go fixture or rebuild
was needed. The complete milestone gate and broader release matrix did not run
here and remain assigned to the final handoff worker/supervisor respectively.
Native Windows/macOS execution was unavailable. POSIX lock/FIFO tests and Windows
pragma branch simulation do not establish native-platform certification.

The symlink check matches EventStore's final-entry policy; it does not claim to
exclude a hostile actor swapping entries after the check. Doctor retains its
existing immutable integrity/schema snapshot behavior, not a new live-WAL
consistency guarantee; only the small raw header read moved out of the SQLite
owner process. No restore exclusion deadlines, pre-adapter intent, persistence
protocol or hold policy changed. Ordinal 37, Ordinal 13 Option 1, the intentional
committed-delivery return, Windows paired restore/recovery ENOTSUP, RELEASE HOLD
v0.29.0, MERGE HOLD v0.30.0 and WINDOWS RESTORE DURABILITY HOLD remain.
No push, merge, tag, publication or release occurred.

## Python src review continuation, 2026-12-01: outbox source lifetime

Finding **21** (source-log order, baseline `7a9a0f2`) is valid. Filename equality
in `route_pending` could accept a raw connection opened before a completed
restore, and acquiring shared exclusion only when routing began was too late.
`install_capture` likewise accepted an unproven connection.

The bounded repair introduces `agentbus.source_connection.open_source_connection`.
It acquires the existing startup/shared restore exclusion **before** SQLite
connects and returns a registered connection bound to that owner and workspace.
EventStore reuses the same owner for its existing lifetime exclusion, including
pre-connect identity setup and constructor cleanup. Both outbox entry points
require that actual registered connection, not a proxy, caller Boolean, supplied
descriptor or filename/schema-version assertion. Installation infers the owning
workspace and also accepts an optional explicit workspace for mismatch refusal.
Routing retains its destination/path checks and nonblocking router mutex.

Supported raw use is:

```python
from contextlib import closing
from agentbus.source_connection import open_source_connection
from agentbus.task_outbox import install_capture, route_pending

with closing(open_source_connection(workspace, autocommit=True)) as source:
    install_capture(source, [("codex", "agy")], workspace=workspace)
    route_pending(source, workspace / "inbox.db", workspace=workspace)
```

SQLite's own connection context manager only commits/rolls back, so it is not a
substitute for `closing` or explicit `close`. The opener targets canonical
workspace `events.db` and does not initialize an EventStore schema. Existing
source connections cannot be retroactively enrolled; close them and reopen with
the guarded API. Arbitrary forwarding proxies are intentionally not capabilities.
Existing raw Python installation/routing/autocommit/runtime-safety callers were
migrated. Fault injection now instruments the actual owned connection or its
physical-close boundary rather than passing an unproven proxy.

Close serializes with protected routing/installation. It first closes tracked
cursors/blobs, then physically closes SQLite, and only then releases exclusion.
This matters because Python's underlying `sqlite3_close_v2` can otherwise return
with a zombie connection whose outstanding cursor still holds native locks.
A close exception keeps ownership and exclusion available for a retry; setup
cleanup cannot unwind a later unlock callback past a failed SQLite close.
Native backup handles also retain the operation barrier; reentrant close from a
routing/backup callback refuses rather than unlocking underneath that operation.
There is no deadline unlock or new persistent generation protocol.

New `tests/test_m1_src_source_lifetime.py` covers unproven/stale refusal at both
entry points, an actual paired restore replacing the inode beneath an idle raw
connection, managed/guarded successful capture and routing, wrong-workspace and
proxy-attestation refusal, pre-open and physical-close exclusion, real restore
contention, constructor/close-failure cleanup, active cursors/blobs checked by a
separate SQLite process, collection and close-versus-routing serialization.
The final focused module has **26 cases**, including concurrent/reentrant native
backup and routing close controls.

### Executed development checks

Commands run from the implementation worktree with inherited workspace, Python
path and telemetry keys unset. Init asserted SQLite **3.51.3**. Final pytest
environment:

```bash
env -u AGENTBUS_WORKSPACE -u PYTHONPATH \
  -u POSTHOG_API_KEY -u POSTHOG_PROJECT_API_KEY \
  LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513 \
  PATH=/home/oni/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.8.linux-amd64/bin:/home/oni/okf_agent_workspace/projects/agentbus-codex-02e41cf/.venv/bin:$PATH \
  GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off AGENTBUS_REQUIRE_GO_WORKER=1 \
  .venv/bin/python -m pytest -q -ra <selection>
```

- Existing outbox/autocommit baseline reached 125 passing cases before the
  120-second command limit; this was incomplete, not counted as a passing suite.
- Initial compatibility run correctly refused an old raw installer, which was
  migrated to the guarded opener. An intermediate migrated selection passed
  **206 tests in 146.04s** before cursor/blob handling was added.
- Initial stale-restore fixture incorrectly retained a WAL connection, causing
  SQLite's independent journal-mode conversion refusal. The corrected fixture
  takes its online snapshot in WAL, then opens the stale source in idle DELETE
  mode, which can genuinely span a restore. Initial focused coverage then passed
  **19 tests in 6.57s**.
- A broad combined compatibility attempt reached 551 cases before its 480-second
  limit and exposed four EventStore close-observer factory conflicts. Observers
  were migrated to the physical-close boundary without changing their
  close-before-unlock assertions. A follow-up restore/SLA/completion/Windows-gate
  selection passed **132 tests, 2 native-Windows skips and 3 subtests in 63.68s**.
- Before the last backup/reentrant-close controls, the core selection passed
  **341 tests, 2 skips and 3 subtests in 253.06s**.
- Final core selection `tests/test_m1_src_source_lifetime.py
  tests/test_task_outbox.py tests/test_outbox_autocommit.py
  tests/test_sqlite_safety.py tests/test_sla.py tests/test_restore_lock.py
  tests/test_restore_completion_safety.py tests/test_windows_restore_gate.py`:
  **343 passed, 2 skipped, 3 subtests passed in 243.43s**, exit 0.
- Existing compatibility selection `tests/test_task_shadow.py
  tests/test_task_cli.py tests/test_retained_review_edges.py
  tests/test_retained_review_backlog.py tests/test_review_safety_64180.py
  tests/test_review_64323_regressions.py tests/test_durable_inbox_chaos.py
  tests/test_inbox_capacity.py tests/test_m1_src_store.py tests/test_m1_src_locking.py
  tests/test_store.py tests/test_store_windows.py tests/test_store_hash_chain.py
  tests/test_rc_core_store_ordering.py`: **353 passed in 306.93s**, exit 0.
  This evidence predates only the backup/reentrant-close barrier addition, which
  is separately covered by the final core run.
- A further required-worker/backup run found two existing backup tests still
  routing raw source connections: **160 passed, 2 failed in 124.89s**, exit 1.
  Those callers and the remaining Python crash/subprocess/install fixtures were
  migrated without weakening their delivery, commit or identity assertions.
- Final migration/Go-worker integration selection `tests/test_durable_wakes.py
  tests/test_task_broker.py::test_broker_returns_committed_delivery_even_after_concurrent_requeue
  tests/test_task_backup.py tests/test_task_soak.py
  tests/test_review_publication_safety.py tests/test_restore_routing_review.py
  tests/test_durable_delivery_integrity.py`: **300 passed, 1 skipped in 223.07s**,
  exit 0. The skip is the existing same-store/no-separate-shadow combination.
  Required Go-worker execution was enabled, and the intentional broker test is
  unchanged. Full Go-source integration suites were not run.
- A local variable naming mistake in the added backup test initially produced
  **25 passed, 1 failed in 9.72s**. It was corrected; the standalone focused rerun
  passed **26 tests in 10.64s**, followed by the final core run above.
- Ruff on all changed Python files and `git diff --check` passed, exit 0.

These are scoped implementer development checks, not independent QA or release
certification. Native Windows execution is unavailable; the two native-only
Windows-gate cases remain skipped. The updated native cleanup observer preserves
its assertions but was not run on Windows. The pytest-asyncio unset loop-scope
warning remains. No Go source changes, full release matrix or fresh audit is
claimed. Go-source integration fixtures containing embedded Python raw installers
are outside this Python-only edit scope and will need guarded-opener migration
before their later Go milestone run. The complete milestone gate remains assigned
to the final handoff worker. Whole-workspace hostile mutation and deliberate bypass of private Python
internals are not a new supported threat boundary. A failed physical close may
retain exclusion until explicit retry/process exit, never a deadline.

Ordinal 37, Ordinal 13 Option 1, destination-intent-before-enqueue and
receipt-before-source-ACK ordering, the intentional committed-delivery return,
Windows paired restore/recovery ENOTSUP, WINDOWS RESTORE DURABILITY HOLD,
RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0 remain. No push, merge, tag,
publication or release occurred.

## Python src review continuation, 2026-12-01: durable wait registration and scans

Source-log findings **6, 7, 10 and 12** are valid at historical base `7a9a0f2`
and this worker's starting commit `b31ee14`. The prior `8d41291` change
distinguished absent scan boundaries from explicit zero for polling, but the
candidate matcher still used zero for absent boundaries. Existing progress
durability and runner completion checkpoints did not make the initial
`WaitStore.create` or the existing-ID registration return path durable.

- **6, repaired:** an `OSError` from an individual wait's scan-cursor write is
  logged with the wait ID and blocks the global cursor update for that tick.
  Later waits still match and finish from the same batch. The failed wait
  retains its pending/retry state.
- **7, repaired:** an accepted explicit, workspace-confined queue works with
  producer `team:worker` and no runtime. Producer IDs are not automatically
  runtime path components. Resume delivery resolves paths before writing,
  skips unsafe producer-derived compatibility wakes, and refuses an escaping
  explicit path when there is no safe default. Explicit runtime values and
  runtime-derived defaults remain validated; safe legacy producer/runtime
  compatibility delivery is preserved.
- **10, repaired:** initial creation takes the existing per-wait mutex,
  checks for an existing registration under that lock, and uses the shared
  synced JSON writer (file, replacement, parent-directory barriers).
  `register_wait_from_await_drop` now confirms an existing ID by reloading under
  the same mutex, merging only a missing intake hint and repeating durability
  even when no hint changes. It never saves an unlocked stale progress object.
  The existing runner checkpoint preserves the wait ID across uncertainty:
  registration IO failures prevent suspend ACK/done, while retries do not
  invoke the adapter again. Concurrent cursor, fulfillment, publication and
  terminal progress survive confirmation.
- **12, repaired:** effective per-wait boundaries are computed once and reused
  for topic polling and candidate matching. Explicit zero remains distinct
  from an absent legacy boundary. Legacy origin 100/global cursor 99 cannot
  cross-match event 50 merely because a same-topic explicit-zero wait requested
  it; the later eligible event remains reachable through bounded pagination.
  Existing topic-specific visibility ceilings and retry barriers are retained.

Added `tests/test_m1_src_waits.py`, **13 cases**: real runner file/directory
fsync failures and repeated retry before ACK/done, stable wait ID/one adapter
turn, locked registration with and without a hint while a peer advances to
fulfilling or terminal, explicit-queue structured-producer round-trip to a
terminal wait, safe runtime compatibility and unsafe-default refusals, actual
cursor JSON-write failure with later fulfillment/global-cursor preservation
and successful retry, and a real 550-event mixed-boundary/pagination fixture.
POSIX file/directory fsync cases are explicitly platform-scoped; native Windows
directory fsync is not exposed by Python.

### Executed wait development checks

All pytest commands used this worktree with `AGENTBUS_WORKSPACE`, `PYTHONPATH`,
`POSTHOG_API_KEY` and `POSTHOG_PROJECT_API_KEY` unset and
`LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513`. Mission init verified SQLite
**3.51.3**. Baseline/core/expanded integration runs supplied the manifest's
cached Go **1.26.8**, `GOTOOLCHAIN=local`, `GOPROXY=off`, `GOSUMDB=off` and
`AGENTBUS_REQUIRE_GO_WORKER=1`.

- Existing baseline `.venv/bin/python -m pytest -q -ra
  tests/test_async_suspend.py tests/test_m2_64515.py`:
  **33 passed in 12.04s**, exit 0.
- Initial new regression run: **7 failed, 3 passed in 12.03s**, exit 1.
  It exposed missing registration locking, explicit-queue refusal, cursor-error
  starvation and stale cross-matching. The first fsync injectors also reached
  cursor persistence after unsynced registration; they were subsequently
  narrowed to registration itself to isolate the ACK/done durability contract.
  The initial repaired 10-case module passed in **20.84s**, exit 0.
- Initial core integration selection (same six modules as the final command
  below, before the additional terminal/compatibility cases):
  **137 passed in 104.02s**, exit 0.
- Exploratory expanded selection included generic `cursor`-named tests:
  **2 failed, 85 passed, 303 deselected in 35.73s**, exit 1.
  Both failures were the unrelated existing
  `test_review_direction_64297.py::test_expiry_cursor_reopen_error_does_not_break_reads`
  parameters, whose raw SQLite connection passed to `install_capture` is
  correctly refused by Feature 3's lifetime-ownership contract. No wait code
  occurs in that failing setup. These extra cases are outside the declared
  milestone gate; no capability weakening or unrelated fixture edits were made.
  A later fixture migration should use `open_source_connection`.
- A portability refinement of the fsync test initially inspected a not-yet-created
  wait directory outside registration: **2 failed, 138 passed in 113.32s**,
  exit 1. Scoping metadata inspection to registration fixed the test helper;
  its focused rerun was **2 passed, 11 deselected in 3.43s**, exit 0.
- Final affected extended selection:

  ```sh
  .venv/bin/python -m pytest -q -ra tests/test_m1_src_waits.py \
    tests/test_batch_64384.py tests/test_review_64344.py \
    tests/test_review_64323_regressions.py tests/test_final_py_a_regressions.py \
    tests/test_batch_64472.py tests/test_review_direction_64297.py \
    tests/test_review_64392_partial.py tests/test_restore_routing_review.py \
    tests/test_review_direction_64279.py tests/test_slice_64404.py \
    tests/test_task_backup.py \
    -k 'wait or resume or suspend or runtime or fallback'
  ```

  **78 passed, 312 deselected in 33.40s**, exit 0. Existing safe runtime/path
  controls, per-topic barriers, pagination, restored-wait cursor handling and
  wait recovery remain intact. Unrelated generic cursor cases are not claimed
  as passing.
- Final core development selection, including the completed 13-case new module:

  ```sh
  .venv/bin/python -m pytest -q -ra tests/test_m1_src_waits.py \
    tests/test_async_suspend.py tests/test_m2_64515.py \
    tests/test_durable_wakes.py tests/test_runner.py \
    tests/test_candidate_review_64247.py
  ```

  **140 passed in 124.06s**, exit 0, no skips. The required durable-wake fixture
  rebuilt and exercised the real Go worker. No Go source was changed.
- `/home/oni/.local/bin/ruff check src/agentbus/runner/wait_store.py
  src/agentbus/runner/wait_tick.py tests/test_m1_src_waits.py`:
  all checks passed, exit 0. `git diff --check`: clean, exit 0.

This is scoped implementer development evidence, not independent QA or release
certification. Native Windows, full Go/release suites and fresh audits were not
run. The complete milestone gate is the final handoff worker's assignment.
The unrelated pytest-asyncio loop-scope warning remains. Assigned wait findings
are resolved; the separate Python fixture follow-up above and previously
disclosed embedded-Python Go fixture migration remain outside this feature.
No temporary helpers or persistent processes were left behind.

Ordinal 37, Ordinal 13 Option 1 physical-close exclusion, intentional committed
delivery return, Windows paired restore/recovery ENOTSUP, WINDOWS RESTORE
DURABILITY HOLD, RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0 remain unchanged.
No live bus operations, push, merge, tag, publication or release occurred.

## Python src review continuation, 2026-12-01: destination binding and delivery expiry

Findings **15 and 18** (source-log order) remain valid at historical baseline
`7a9a0f2` and the worker's starting commit `849df69`. Finding 15 retained a
new destination even after an inbox definitively returned no receipt because
of capacity. Finding 18 checked expiry before the delivery-marker transaction
but returned immediately after its FULL commit, which could consume the lease.
The historical `7cdc422` committed-return correction is intentional and retained:
concurrent revocation after a successful marker commit does not retroactively
erase the committed capability, although subsequent completion remains fenced.

Bounded implementation:

- Destination reservation now returns whether its INSERT created the binding.
  A definitive enqueue `None` removes only that attempt-created binding, in
  the same source transaction as `BACKPRESSURE_PAUSED`. Pre-existing bindings,
  existing receipts and exceptions (including possibly committed inbox writes)
  retain intent. Source ACK still follows committed inbox receipt, ordinary
  recipient blocking and control ordering remain unchanged.
- The router rechecks intent under the writer reservation used for enqueue/ACK.
  If another router removed its newly created intent in the commit-to-lock gap,
  routing recommits intent before retrying, rather than enqueueing with absent
  or merely uncommitted intent. Destination mismatch still refuses.
- After successful marker commit, handoff rereads the committed owner, fence,
  lease and persisted clock high-water value and samples effective current time.
  Only an expired still-owned generation enters conditional retirement. Cleanup
  rechecks expiry under its writer lock, resets `delivered=0`, fences the old
  grant and makes it READY with a `claim_undelivered` audit, without incrementing
  crash/unknown counts. Concurrent renewal or successor state is not changed.
  Changed/requeued state observed immediately after marker commit still returns
  the committed grant, with no extra write in that compatibility path.
- Added `tests/test_m1_src_delivery.py` (13 cases): A-full/B-success versus
  prebound-A retention, full-A existing receipt, cleanup/backpressure atomic
  rollback, intent disappearance/recommit, before/after-commit uncertain enqueue,
  wall/high-water/explicit-clock expiry and renewal/successor cleanup races.
  One existing SLA race observer now forwards the reservation helper's return
  value; its expiry assertions are unchanged.

### Executed development checks

Init asserted SQLite **3.51.3**. Commands ran in this implementation worktree
with the preceding section's isolated pytest environment, including unset
workspace/Python/telemetry variables, supplied SQLite library, cached Go 1.26.8
and required-worker setting for final integration runs.

- Existing baseline `tests/test_task_inbox.py tests/test_task_broker.py
  tests/test_task_outbox.py tests/test_inbox_capacity.py
  tests/test_outbox_autocommit.py` reached 257 passing progress markers before
  the 180-second command timeout. This was incomplete, not a passing baseline.
- Test-first new module: **6 failed, 5 passed in 6.53s**, exit 1, exposing
  retained newly created bindings and missing post-marker expiry retirement.
  After the initial repair, new module plus existing broker suite:
  **37 passed in 13.68s**, exit 0.
- Final expanded selection, `.venv/bin/python -m pytest -q -ra
  tests/test_m1_src_delivery.py tests/test_task_inbox.py
  tests/test_task_broker.py tests/test_task_outbox.py
  tests/test_inbox_capacity.py tests/test_outbox_autocommit.py
  tests/test_broker_error_boundaries.py tests/test_m1_src_source_lifetime.py`:
  **330 passed in 250.09s**, exit 0.
- Existing delivery/required-Go integration selection,
  `.venv/bin/python -m pytest -q -ra
  tests/test_durable_delivery_integrity.py
  tests/test_durable_wakes.py::test_busy_runner_keeps_intermediate_arrivals
  tests/test_durable_wakes.py::test_worker_crash_before_cursor_then_runner_restart`:
  **15 passed in 21.99s**, exit 0. The fixture rebuilt the actual Go worker.
- Programmatic comparison of
  `test_broker_returns_committed_delivery_even_after_concurrent_requeue` against
  `git show 7a9a0f2:tests/test_task_broker.py` found byte-for-byte equality,
  including `assert calls == 2`. That unchanged test passed in the final
  330-test selection.
- `/home/oni/.local/bin/ruff check src/agentbus/task_inbox.py
  src/agentbus/task_outbox.py tests/test_m1_src_delivery.py
  tests/test_task_outbox.py`: all checks passed, exit 0.
  `git diff --check`: clean, exit 0.

This is implementer development evidence, not independent QA or release
certification. The existing pytest-asyncio loop-scope warning remains unrelated.
Native Windows, full Go-source suites, the full release matrix and fresh audits
were not run; the final milestone gate remains the handoff worker's assignment.
The previously disclosed embedded-Python Go-installer migration is unchanged
and out of scope. No new persistent generation protocol or external exactly-once
claim is introduced. There are no unresolved assigned findings.

Ordinal 37, Ordinal 13 Option 1, Windows paired restore/recovery ENOTSUP,
WINDOWS RESTORE DURABILITY HOLD, RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0
remain unchanged. No push, merge, tag, publication, release or live bus operation
occurred.

## Python src review continuation, 2026-12-01: backup staging and WAL policy

Assigned source findings **16, 20 and 22** remain valid at historical base
`7a9a0f2` and at this worker's starting commit `b7ad4b9`. Prior canonical
installation in `a68b9f0` and terminal alias recovery in `f34785a` did not
establish staging ownership: recovery still combined canonical and resolved
alias names. The inherited locking-support edits are preserved.

- **16, repaired:** the initial durable restore journal now contains
  `staging_version: 1` and an exact `owned_staging` mapping for `events.db` and
  `inbox.db`, before any staged database is created. Recovery accepts only the
  canonical role layout in the locked workspace domain, rejects unknown or
  partial versions, swapped/arbitrary/outside paths, aliased parents and unsafe
  staging entries/sidecars, and retains journal/rollback evidence on refusal.
  Cleanup never unions alias and canonical guesses. Legacy journals without
  ownership metadata supply no staged cleanup paths; their unproven staging
  files and sidecars are retained, while the existing verified database
  rollback/recovery protocol remains available. Normal success, exception
  cleanup and interrupted ROLLBACK_DURABLE recovery preserve unrelated alias
  sentinels and clean only the recorded owned staging artifacts.
- **20, repaired by explicit supported-workload restriction:** online
  `backup_paired_databases` requires WAL for both live sources before either
  writer reservation and again while both reservations protect the read
  snapshot cut. DELETE/TRUNCATE/PERSIST and mixed pairs refuse without mode
  conversion or snapshot publication. This avoids long-lived rollback readers
  blocking live publisher commits during copy. A real paused WAL backup test
  publishes with a 250 ms busy timeout while the copy remains paused for at
  least another 350 ms, and verifies the snapshot excludes both the later event
  and inbox delivery. No offline backup API was added.
- **22, repaired:** sidecar-free live checkpoint probes query the actual mode
  and apply the same `require_safe_sqlite` policy before `BEGIN EXCLUSIVE`.
  Unsafe WAL refuses with and without sidecars; fixed-runtime, explicit
  development override and clean DELETE controls retain their expected policy.
  Refusal leaves database bytes and crash evidence intact.

Added `tests/test_m1_src_backup.py` for these ownership, mode, concurrency and
runtime-policy regressions. Existing `tests/test_task_backup.py` changes are
limited to the explicit WAL backup restriction: rollback-support now asserts
refusal, the raw DELETE reader restore test takes its snapshot in WAL before
deliberately entering DELETE, and legacy-schema fixtures opt into WAL without
migrating their schema. Their restore, issued-ID and immutable-audit assertions
are unchanged. `docs/RESTORE_SAFETY.md` documents the supported online workload
and conservative legacy staging retention.

### Executed development checks

All pytest commands ran in this worktree with `AGENTBUS_WORKSPACE`, `PYTHONPATH`,
`POSTHOG_API_KEY` and `POSTHOG_PROJECT_API_KEY` unset and
`LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513`; init verified SQLite **3.51.3**.

- Existing baseline `.venv/bin/python -m pytest -q tests/test_task_backup.py
  tests/test_windows_restore_gate.py`: **118 passed, 2 skipped, 3 subtests
  passed in 88.51s**, exit 0.
- Test-first `.venv/bin/python -m pytest -q tests/test_m1_src_backup.py`:
  **18 failed, 5 passed in 16.02s**, exit 1. Failures demonstrated missing
  initial ownership metadata, deletion of unknown alias staging, acceptance
  of invalid ownership paths and rollback-mode snapshots, and the clean-WAL
  runtime bypass. The paused WAL and existing policy controls already passed.
- After the initial repair, that new module: **23 passed in 11.34s**, exit 0.
- Expanded backup/restore selection before adapting three WAL-only fixtures:
  **3 failed, 421 passed, 2 skipped, 3 subtests passed in 215.37s**, exit 1.
  All three failures were snapshot setup in DELETE, not restore invariant
  failures. The narrowed WAL fixture rerun then returned **3 passed in 11.88s**,
  exit 0.
- Final `.venv/bin/python -m pytest -q -ra tests/test_m1_src_backup.py
  tests/test_task_backup.py tests/test_restore_lock.py
  tests/test_windows_restore_gate.py tests/test_sqlite_safety.py
  tests/test_restore_completion_safety.py tests/test_restore_routing_review.py
  tests/test_restore_timeout_mission.py`: **425 passed, 2 skipped, 3 subtests
  passed in 215.41s**, exit 0. This includes all **28** new backup cases.
  Cached Go 1.26.8 and `AGENTBUS_REQUIRE_GO_WORKER=1` were set, using the
  manifest's isolated integration environment. The two skips are explicitly
  native-Windows lock tests, not restore-refusal coverage.
- Additional CLI/lifetime/required-worker selection in that same environment,
  `.venv/bin/python -m pytest -q -ra tests/test_task_cli.py
  tests/test_m1_src_source_lifetime.py
  tests/test_durable_wakes.py::test_busy_runner_keeps_intermediate_arrivals
  tests/test_durable_wakes.py::test_worker_crash_before_cursor_then_runner_restart`:
  **89 passed in 33.73s**, exit 0. This exercises actual CLI restore/recovery,
  physical-close source exclusion and the required Go-worker integration flows.
- `/home/oni/.local/bin/ruff check src/agentbus/task_backup.py
  tests/test_task_backup.py tests/test_m1_src_backup.py`: all checks passed,
  exit 0. `git diff --check`: clean, exit 0.

This is implementer development evidence, not independent QA or release
certification. Native Windows execution is unavailable; native lock tests
remain skipped and deterministic Windows restore/recovery ENOTSUP checks remain
authoritative. Legacy unproven staging is deliberately retained for operator
inspection, not silently deleted. The final milestone gate and broader release
matrix remain the final handoff worker's and supervisor's separate assignments.
No Go source changes, new persistence protocol, live bus operation, push, merge,
tag, publication or release occurred.

Ordinal 37, Ordinal 13 Option 1 physical-close exclusion, the intentional
committed-delivery return contract, Windows paired restore/recovery ENOTSUP,
WINDOWS RESTORE DURABILITY HOLD, RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0
are unchanged.

## Python src review continuation, 2026-12-01: queue and mailbox isolation

Source-log findings **9, 23 and 25** are valid at historical base `7a9a0f2`
and this worker's starting commit `90d3427`. Earlier shared-queue work in
`02e41cf` and subsequent tail/index repairs did not validate queue descriptors
or repeat repair-only barriers for complete files. The prior lane-level
intake handling still discarded earlier readable records when one entry
raised an IO error. The inherited anchoring support from `b4e805f` is preserved.

- **9, repaired:** `read_mailbox` isolates `OSError` around each entry's
  read/stat/quarantine work. A transient failure is logged, not interpreted as
  malformed JSON; original bytes or already-moved quarantine evidence remain
  retryable. Earlier and later entries, and the other intake lane, remain
  available. Quarantine markers are not recorded as synced after failed
  barriers; subsequent reads finish the existing quarantine protocol.
- **23, repaired:** repair-only success syncs the validated queue descriptor
  and parent even for empty/newline-complete files. A retry after visible
  truncate and failed file or parent fsync cannot report success without
  repeating both barriers, including ingress seen-hit repair. Missing queues
  remain uncreated and have no queue/parent sync. The existing stable mutex
  behavior is unchanged.
- **25, repaired:** repair and append share a validated descriptor opener.
  POSIX opens use `O_NOFOLLOW | O_NONBLOCK`, then require regular/single-link
  metadata before reading, scanning or truncating. Windows reuses the existing
  identity/restore private-file handle validator, with OPEN_REPARSE_POINT and
  non-truncating dispositions, rejecting reparse/directory/non-disk/multilink
  handles before transfer. Rejected handles/descriptors close. Append seeks
  to EOF under the existing shared resume mutex; dedupe, indexing and torn-tail
  quarantine semantics remain supported. No initialization mutex was weakened.

Added `tests/test_m1_src_queues.py`, **58 cases** covering the unsafe-entry
matrix, descriptor flags/cleanup, Windows rejection/failure/valid controls,
file/parent durability retries with empty/newline tails and ingress seen hits,
normal append/dedupe/index controls, and both mailbox lanes with read/stat/
quarantine faults before and after rename.

One existing test in `tests/test_review_direction_64265.py` explicitly expected
a quarantine barrier failure to block unrelated readable mail. It was narrowly
updated to the assigned per-entry contract: real runner processing completes the
unrelated event once while corrupt evidence remains unmarked/retained, then a
retry completes the quarantine barrier without replaying the processed event.
No unrelated assertions or broker committed-return test were changed.

### Executed development checks

All pytest commands ran in this worktree with `AGENTBUS_WORKSPACE`, `PYTHONPATH`,
`POSTHOG_API_KEY` and `POSTHOG_PROJECT_API_KEY` unset and
`LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513`; mission init verified SQLite
**3.51.3**. The manifest's cached Go **1.26.8**, `GOTOOLCHAIN=local`,
`GOPROXY=off`, `GOSUMDB=off`, and `AGENTBUS_REQUIRE_GO_WORKER=1` were supplied
for baseline and integration selections.

- Existing baseline `.venv/bin/python -m pytest -q tests/test_wake_ingress.py
  tests/test_durable_wakes.py`: **50 passed in 79.23s**, exit 0.
- Test-first `.venv/bin/python -m pytest -q tests/test_m1_src_queues.py`:
  **38 failed, 7 passed in 8.58s**, exit 1
  (`/tmp/agentbus-m1-queues-before.log`). This genuinely reproduced alias
  acceptance, missing retry barriers, absent Windows validation and discarded
  mailbox records. Existing FIFO/directory rejection and normal controls passed.
- Initial repaired new module: **45 passed in 6.24s**, exit 0; expanded final
  new module: **58 passed in 8.53s**, exit 0.
- Expanded integration before correcting the explicit old blocking expectation:
  **1 failed, 207 passed, 153 deselected in 106.19s**, exit 1
  (`/tmp/agentbus-m1-queues-integration.log`). The single failure was the
  expected unrelated-mail starvation assertion described above. Its focused
  updated runner check then returned **1 passed in 1.91s**, exit 0.
- Final exact selection:

  ```sh
  .venv/bin/python -m pytest -q -ra \
    tests/test_m1_src_queues.py tests/test_wake_ingress.py \
    tests/test_durable_wakes.py tests/test_async_suspend.py \
    tests/test_review_direction_64265.py tests/test_review_64323_regressions.py \
    tests/test_review_direction_64297.py tests/test_final_py_a_regressions.py \
    tests/test_review_64332_partial.py tests/test_review_64392_partial.py \
    tests/test_candidate_review_64247.py tests/test_review_direction_64279.py \
    tests/test_batch_64444.py tests/test_batch_64472.py \
    -k 'queue or mailbox or wake or quarantine or resume or suspend'
  ```

  **208 passed, 153 deselected in 106.42s**, exit 0
  (`/tmp/agentbus-m1-queues-final.log`). This includes the entire new module,
  ingress, async-suspend and durable-wake modules. The durable-wake fixture
  rebuilt and exercised the actual required Go worker, with no skips.
- `/home/oni/.local/bin/ruff check src/agentbus/wake_queue.py
  src/agentbus/wake_mailbox.py tests/test_m1_src_queues.py
  tests/test_review_direction_64265.py`: all checks passed, exit 0.
  `git diff --check`: clean, exit 0.

This is scoped implementer development evidence, not independent QA or release
certification. Native Windows execution, full Go suites, the full release matrix
and fresh audits were not run. The full milestone gate remains the final handoff
worker's assignment. Native directory durability limitations and the disclosed
out-of-scope embedded-Python Go-installer migration are unchanged. The unrelated
pytest-asyncio loop-scope warning remains. No unresolved assigned finding remains.

Ordinal 37, Ordinal 13 Option 1 physical-close exclusion, intentional committed
delivery return, Windows paired restore/recovery ENOTSUP, WINDOWS RESTORE
DURABILITY HOLD, RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0 remain unchanged.
No Go source changes, persistent services, live bus operations, push, merge, tag,
publication or release occurred.

## Python src review continuation, 2026-12-01: archives and legacy accounting

Source-log findings **8, 11 and 13** were rechecked at starting commit
`72d5717` against the original review and historical budget changes.
The local implementation commit is titled **Scope archive recovery failures and refuse ambiguous legacy budget attribution**.

| Finding | Verified disposition and bounded repair | Focused evidence |
| --- | --- | --- |
| 8 | Valid: unreadable/unidentifiable contents under a damaged manifest globally blocked fresh wakes. Damaged manifests and unknown ownership now log and retain evidence without refusing unrelated work. Independent existing `owner-N.json` paths are examined even when the turn is missing; a known matching owner or readable matching checkpoint identity still refuses closed. Known unrelated owners are skipped. Malformed matching checkpoint structures/read failures become candidate refusals. | Owner/source failure matrix, missing-source matching owner, matching/unrelated checkpoint identity without owner, existing archive relocation and lost-checkpoint controls. |
| 11 | Partially fixed historically, now repaired: `105b054` fixed empty/new-chain strict-loader failure; `7a9a0f2` moved charged-event scanning off the ordinary modern path. Neither proved attribution for a same-chain legacy anonymous count. Restored `2059b5f` Claim 33's explicit reconciliation refusal before memory/snapshot/WAL mutation for unrecorded duplicate ACKs with anonymous historical count. No automatic attribution or double charge. Recorded events stay idempotent; zero/empty/new chains charge once. | Actual same-chain new turn publishes ACK, injected crash occurs before budget charge, two restarts refuse without adapter/done/success or budget change; unit memory/snapshot/existing-WAL preservation; recorded/zero/new-chain and modern no-scan controls. |
| 13 | Valid: archived-only EXPIRED outcomes were rejected before discovery. Event rehydration/authentication now precedes archived bookkeeping discovery. A non-PUBLISHED candidate requires a matching validated completion; processing cannot enter a fresh adapter turn if evidence is absent, mismatched, corrupt, malformed or disappears. Existing pending-source rejection and disappeared-live-checkpoint behavior remain compatible. | Protected-mode EXPIRED archive completes ACK/budget/done with zero adapter calls; negative evidence matrix and authentication-before-discovery test. |

Added `tests/test_m1_src_runner_recovery.py`, **32 cases**. Existing tests that
specifically encoded arbitrary legacy attribution were narrowly corrected in
`test_review_direction_64297.py` and `test_m2_64515.py`; empty/new-chain and
modern accounting controls remain. The recorded-owner archive regression in
`test_final_py_a_regressions.py` still refuses matching damage, but no longer
expects unidentifiable damage to block unrelated work.

The orchestrator-assigned Feature 3 Python fixture repair is complete:
`test_expiry_cursor_reopen_error_does_not_break_reads[poll,review_pending]`
uses `closing(open_source_connection(tmp_path))` in place of raw SQLite connect.
All assertions remain intact. The shared `test_sla_cursor_consistency.capture`
helper already supports managed/guarded connections and required no change.
Production source ownership is unchanged. The embedded-Python **Go-file**
installers remain out of scope and untouched.

### Executed archive/accounting development checks

All pytest commands ran from this worktree with `AGENTBUS_WORKSPACE`,
`PYTHONPATH`, `POSTHOG_API_KEY` and `POSTHOG_PROJECT_API_KEY` unset and
`LD_LIBRARY_PATH=/tmp/agentbus-64315-sqlite3513`. Init and an explicit runtime
probe reported SQLite **3.51.3**. Required-worker runs used the manifest's
cached Go **1.26.8**, `GOTOOLCHAIN=local`, `GOPROXY=off`, `GOSUMDB=off`,
and `AGENTBUS_REQUIRE_GO_WORKER=1`.

- Fresh existing baseline `tests/test_review_direction_64297.py
  tests/test_m2_64515.py`: **2 failed, 55 passed in 26.30s**, exit 1.
  Both failures were the assigned raw-source fixtures, before polling/review.
- Initial new 27-case module: **11 failed, 16 passed in 12.29s**, exit 1.
  Ten failures exposed archive global blocking, missing matching-owner handling,
  archived EXPIRED rejection and legacy attribution. One was a new authentication
  test's missing trust bootstrap, corrected before relying on that case.
- Initial repaired focused/existing selection: **84 passed in 38.33s**, exit 0.
  Protected-mode strengthening and absent-evidence coverage then passed
  **28 tests in 14.62s**, exit 0.
- An oversized 349-case exploratory combined run hit its **240-second limit**
  after reporting one failure, so it is not passing-suite evidence. Isolation
  identified the existing pending-status rejection now returning an extra
  `pending_checkpoint` result. The runner was corrected to preserve the original
  empty-result behavior without weakening its no-adapter check. The focused
  recovery/historical rejection/owner controls then passed **88 tests in
  75.90s**, exit 0.
- A separate broad runner/shared-helper exploration stopped with **1 failed,
  83 passed in 89.72s**, exit 1:
  `test_sla_cursor_consistency.py::test_restore_requires_matching_shadow_mode[True-False]`
  creates a DELETE-mode shadow inbox and now receives Feature 5's intentional
  WAL-only online backup refusal. This is outside the assigned raw-source
  fixture repair and was left unchanged for the orchestrator's scope decision.
  It is not claimed as a passing full SLA module.
- The two repaired expiry parameters plus affected shared capture controls
  (`future_uncleared_captured`, `definite_ineligible_adoption`,
  `claim_checks_observed`, `expired_tampered`, `adoption_crash`,
  `legacy_unknown_binding`, `definite_adoption_cleanup`):
  **23 passed, 21 deselected in 38.96s**, exit 0. Original receipt, cursor,
  transaction, retention and fencing assertions remain.
- Existing `test_review_direction_64279.py test_runner.py test_async_suspend.py
  test_durable_wakes.py test_task_backup.py`: **220 passed in 274.83s**, exit 0,
  with the real required Go worker rebuilt/exercised. The final combined rerun
  below also covers the later malformed-checkpoint guard.
- Final combined selection on the shipped code, **340 passed in 254.95s**,
  exit 0, no skips:

  ```sh
  .venv/bin/python -m pytest -q --tb=short \
    tests/test_m1_src_runner_recovery.py tests/test_review_direction_64297.py \
    tests/test_m2_64515.py tests/test_review_direction_64279.py \
    tests/test_runner.py tests/test_async_suspend.py tests/test_durable_wakes.py \
    tests/test_task_backup.py tests/test_final_py_a_regressions.py \
    tests/test_candidate_review_64247.py::test_checkpoint_removed_during_resume_never_starts_rejected_candidate \
    tests/test_sla_cursor_consistency.py::test_future_uncleared_captured_sla_pins_retention_until_resolution \
    tests/test_sla_cursor_consistency.py::test_definite_ineligible_adoption_releases_only_new_binding \
    tests/test_sla_cursor_consistency.py::test_claim_checks_observed_source_deadline_at_final_clock \
    tests/test_sla_cursor_consistency.py::test_expired_tampered_row_does_not_pin_protected_consumer \
    tests/test_sla_cursor_consistency.py::test_adoption_crash_retains_binding_and_replays_exact_receipt \
    tests/test_sla_cursor_consistency.py::test_legacy_unknown_binding_provenance_is_never_reclaimed \
    tests/test_sla_cursor_consistency.py::test_definite_adoption_cleanup_is_one_atomic_source_transaction
  ```

  This includes all 32 new cases, both guarded expiry fixtures, the unchanged
  capture-helper controls, existing archive/restore and pending-source controls,
  and the rebuilt required Go-worker integration flows.
- `/home/oni/.local/bin/ruff check src/agentbus/runner/loop.py
  src/agentbus/runner/budget.py tests/test_m1_src_runner_recovery.py
  tests/test_review_direction_64297.py tests/test_m2_64515.py
  tests/test_final_py_a_regressions.py`: all checks passed, exit 0.
  `git diff --check`: clean, exit 0.

These are scoped implementer development checks, not independent QA or release
certification. The full milestone gate remains the final handoff worker's
assignment. Native Windows execution, full Go/release matrices and fresh audits
were not run. The unrelated pytest-asyncio loop-scope warning remains.
No new pre-adapter execution-intent file, attribution registry or migration
protocol was introduced. Ordinal 37, Ordinal 13 Option 1 physical-close
exclusion, intentional committed-delivery return, Windows paired restore/recovery
ENOTSUP, WINDOWS RESTORE DURABILITY HOLD, RELEASE HOLD v0.29.0 and
MERGE HOLD v0.30.0 remain unchanged. No live bus, persistent service, Go source
edit, push, merge, tag, publication or release occurred.

## Python src review continuation, 2026-12-01: final affected-fixture compatibility

This is the orchestrator-authorized completion of Feature 5's Python fixture
compatibility, not a change to the WAL-only backup policy or Go edit scope.
At starting commit `1f8822a`, the entire existing parameterized
`tests/test_sla_cursor_consistency.py::test_restore_requires_matching_shadow_mode`
was run with SQLite 3.51.3 and workspace/Python/telemetry environment unset:
**2 failed, 2 passed in 4.54s**, exit 1. Both `[True-False]` and `[True-True]`
initialized a DELETE-mode shadow inbox and failed during snapshot setup with
`online paired backup requires WAL for both sources; found delete`, before
any restore assertions. The earlier Feature 8 run stopped after the first case;
its historical failure record above remains unchanged.

The shadow fixture now explicitly sets and asserts WAL after shadow
initialization and before online snapshot. All shadow mismatch refusal,
unchanged destination bytes, absent restore journal, matching-mode restore and
shadow claim refusal assertions remain intact. No product or Go code changed.
The entire parameterized test then passed: **4 passed in 4.28s**, exit 0.

The requested full-module check next exposed a separate affected Python fixture:
**1 failed, 41 passed in 27.69s**, exit 1.
`test_backup_rejects_capacity_paused_binding_to_another_inbox` relied on a newly
created destination intent surviving definitive capacity refusal, contrary to
finding 15's repaired contract. The fixture now explicitly commits a pre-existing
binding before routing and asserts that exact retained row. This preserves its
original different-inbox backup refusal, no published snapshot/staging and
unchanged binding assertions, rather than weakening the router.
Final full `tests/test_sla_cursor_consistency.py`: **42 passed in 24.89s**,
exit 0, no skips. Commands used `.venv/bin/python -m pytest -q -ra` with the
four variable unsets and SQLite library path documented above. The existing
pytest-asyncio unset loop-scope warning remains. These are existing tests with
narrow fixture updates, not newly invented regressions or release evidence.

## Python src review final development handoff, 2026-12-01

This appendix consolidates **all 26 findings in source-log order** from
`coderabbit-8d41291-src-vs-main.log`. It does not renumber or supersede the older
directed-review ordinals, erase their historical results, or certify a release.
Historical baseline is `7a9a0f231fc490485bfe878299167104cc67463b`.
The eight implementation sections above retain their exact successful,
failed, timed-out and unrun checks; their overlapping test counts must not be
summed as unique coverage. Inherited Feature 1 work was preserved and freshly
validated, not represented as clean-start or historical test-first evidence.

### Local implementation commit index

| Key | Exact local commit | Scope |
| --- | --- | --- |
| L | `b4e805f0844d0c5bf9e59e5624cd8aa862752569` | Anchored identity lifecycle, restore mutex, read-only inspection, reconciliation and streamer locking |
| S | `f5f1dd7fc9350581b60eabfdc638cfc4a9c87932` | Doctor, lease symlink refusal, notice rollback and redaction |
| O | `849df69ce95398702a8ae3df11fdb092af086ed1` | Source lifetime ownership and Python caller migration |
| D | `b7ad4b9124d056970d8556a8a9fefd245ea78f49` | Destination-binding provenance and post-commit expiry retirement |
| B | `90d342779eacd20daf3d7054afedf18a43c59739` | Owned restore staging, WAL-only online backups and checkpoint runtime gate |
| Q | `b31ee14f3bfd00c81775d7edcef62d86a6374571` | Validated queue descriptors, retry durability and mailbox isolation |
| W | `72d57171b8e3b3cdf0b50d5594562d0fe5b69864` | Durable wait registration, explicit queues and isolated per-wait scanning |
| R | `1f8822a3dea473f13fc2d5a726bbc2af8fd0b9f9` | Ownership-scoped archive recovery, authenticated bookkeeping and legacy budget refusal |
| F | `23ef1d0` | Final authorized SLA Python fixture compatibility; failures and repair recorded separately immediately above |

This appendix and the root README operating notes are committed locally as
**Consolidate all source findings and scoped development handoff**. Its exact
commit ID is in the worker handoff and local Git history, avoiding a self-referential
commit hash in its own contents. No commits were pushed or published.

### Complete finding disposition

All findings were valid at the historical baseline, except that finding 11
was **partially fixed**, not wholly unfixed or wholly resolved. Every residual
assigned defect is now repaired within the stated boundaries. Test names below
are in `tests/test_m1_src_<area>.py`; the full area modules are included in the
final gate. The earlier area sections retain additional controls and history.

| Finding | History and final disposition | Commit key; area and concrete regression |
| --- | --- | --- |
| 1 | Missing workspace restore mutex formerly allowed read-only SQLite open. Refuse actionably without creating state; initialized readers hold shared exclusion through close; standalone inspection remains supported. | L; locking: `test_workspace_reader_missing_mutex_refuses_before_sqlite`, `test_reader_holds_exclusion_through_close_and_standalone_still_works` |
| 2 | POSIX-only no-follow protection left Windows reparse opens unsafe. Shared acquisition/inspection opener validates regular single-link entries and closes rejected descriptors/handles. | L; locking: `test_restore_mutex_rejects_unsafe_entries`, `test_windows_restore_entry_rejection_closes_handle` |
| 3 | Raw doctor descriptor close could release the owner's SQLite process locks. Bounded isolated-child header probes preserve actual journal diagnostics and live locks. | S; store: `test_doctor_preserves_parent_sqlite_locks`, real cross-process writer controls |
| 4 | LeaseStore followed final DB symlinks. Refuse target/dangling links before connect/schema work and release constructor exclusion on failure. | S; store: `test_lease_store_rejects_final_symlink_before_connect_and_releases_lock` |
| 5 | Malformed UUID ValueError escaped CLI conversion. Return Click error without creating trust files or changing malformed ID. | L; locking: `test_identity_cli_malformed_uuid_is_click_error_without_trust` |
| 6 | One cursor-write OSError starved later waits. Log/retain failed wait, block global advance for that tick, still process later waits. | W; waits: `test_cursor_oserror_isolates_wait_and_blocks_global_advance` |
| 7 | Valid explicit queue with producer `team:worker` was rejected as a runtime component. Resolve explicit queue first, validate runtime-derived defaults and avoid unsafe compatibility paths. | W; waits: `test_explicit_queue_structured_producer_runner_round_trip`, unsafe-default controls |
| 8 | Unknown archive corruption under damaged manifest blocked unrelated work. Scope refusal to independently known matching owner/checkpoint identity; log and retain unknown evidence. | R; runner_recovery: `test_damaged_manifest_isolates_unknown_ownership`, `test_checkpoint_identity_scopes_damaged_manifest_without_owner` |
| 9 | One mailbox entry IO error discarded a readable lane. Isolate read/stat/quarantine errors per entry and repeat failed barriers on retry. | Q; queues: `test_mailbox_entry_errors_retain_other_entries_and_retry`, `test_existing_quarantine_io_failure_does_not_discard_readable_entries` |
| 10 | Visible wait registration was not necessarily durable, including uncertain retries. Sync registration under per-wait lock before ACK/done and reload concurrent progress on confirmation, without rerunning adapter. | W; waits: `test_runner_registration_retries_durability_before_ack_done`, `test_registration_retry_locks_and_preserves_concurrent_progress` |
| 11 | **Historically partially fixed:** `105b054` fixed empty/new-chain strict-loader behavior; `7a9a0f2` restored ordinary O(1). Residual same-chain anonymous legacy attribution was unsafe. R restores explicit reconciliation refusal before mutation/persistence, retaining checkpoint and no adapter/done; recorded/zero/new-chain controls remain. | R; runner_recovery: `test_legacy_ack_before_charge_crash_requires_unchanged_reconciliation`, `test_legacy_refusal_preserves_memory_snapshot_and_existing_wal`, `test_modern_record_does_not_scan_charged_events` |
| 12 | Earlier absent-versus-zero polling fix did not cover matching. Compute one effective boundary per wait and use it for both, preserving conservative topic/page barriers. | W; waits: `test_mixed_legacy_and_explicit_zero_boundaries_use_real_store` |
| 13 | Archived-only non-PUBLISHED/EXPIRED completion was rejected before discovery. Authenticate event first; require matching valid archived completion for bookkeeping only, never fresh adapter execution. | R; runner_recovery: `test_expired_archived_outcome_only_resumes_bookkeeping`, `test_authentication_precedes_archived_discovery` |
| 14 | Repeated path checks did not anchor identity operations. Pin verified directory for complete UUID lock/read/temp/publication/recovery/cleanup/sync lifecycle, retaining publication recovery. | L; locking: `test_uuid_directory_swap_cannot_redirect_child_io`, `test_uuid_fallback_lifecycle_stays_on_pinned_directory` |
| 15 | Definitive capacity refusal retained new binding. Remove only attempt-created intent atomically with pause; preserve prior/receipt/uncertain intent and recommit vanished intent before enqueue. | D; delivery: `test_capacity_refusal_releases_only_attempt_created_binding`, `test_uncertain_enqueue_retains_durable_destination`; F preserves backup-conflict fixture with prior binding |
| 16 | Canonical-install history did not prove ownership of alias staging. Journal versioned role-bound owned paths before creation; validate exact domain/layout before cleanup, retain unproven legacy files/sidecars. | B; backup: `test_recovery_cleans_only_initial_journal_owned_staging`, `test_legacy_journal_does_not_guess_staging_ownership`, invalid-path matrix |
| 17 | Other transaction guards did not protect duplicate notice ACK interruptions. Roll back BaseException during DELETE/commit and preserve receipt/retry. | S; store: `test_duplicate_notice_ack_rolls_back_interruptions` |
| 18 | Delivery-marker commit could consume lease. Conditionally retire only expired still-owned generation without crash charge. Preserve renewals/successors and intentional committed return after concurrent requeue. | D; delivery: `test_delivery_commit_expiry_retires_without_crash`, `test_post_commit_cleanup_preserves_renewal_and_successor`; unchanged broker regression below |
| 19 | UTF-8 decode exception details leaked payload prefixes. Fixed `malformed_text` plus event ID diagnostics preserve retention barriers and earliest divergence. | S; store: `test_chain_malformed_text_redacts_payload`, `test_retention_malformed_text_is_redacted_and_remains_a_barrier` |
| 20 | Long rollback readers could block live publisher commits. Restrict online paired backup to both sources WAL, checked before/under reservations; refuse without conversion, preserve common cut and live publisher busy budget. | B; backup: `test_online_backup_refuses_rollback_modes_without_conversion`, `test_paused_wal_copy_keeps_live_publish_within_busy_budget_and_common_cut`; F migrates shadow fixture |
| 21 | Filename equality did not prove connection lifetime exclusion. Managed/guarded capabilities acquire exclusion before connect through physical close; reject stale/raw/proxy/wrong-workspace connections. | O; source_lifetime: `test_raw_connection_open_before_real_restore_cannot_install_or_deliver`, `test_exclusion_precedes_sqlite_open_and_survives_until_physical_close`, active cursor/blob/backup controls |
| 22 | No-sidecar checkpoint branch bypassed WAL runtime gate. Query actual mode and gate before exclusive access, preserving safe-runtime/explicit override/DELETE controls. | B; backup: `test_checkpoint_runtime_gate_precedes_exclusive_probe` |
| 23 | Retry after visible truncate and failed fsync falsely succeeded on complete tail. Repair-only success repeats queue and parent barriers, including ingress seen-hit; missing queue stays absent. | Q; queues: `test_repair_retry_repeats_barriers_after_visible_truncate`, missing-queue control |
| 24 | Reconciliation omitted UUID init mutex. Hold it through final journal sync, ordered restore then streamer then init; preserve cursor/interruption recovery. | L; locking: `test_reconciliation_owns_init_mutex_through_final_sync`, `test_interrupted_reconciliation_blocks_opens_then_preserves_cursor_on_retry` |
| 25 | Queue pathname opens followed aliases. Validate no-follow nonblocking regular single-link descriptors before repair/append, including Windows handle branches; preserve dedupe/torn-tail behavior. | Q; queues: `test_queue_rejects_unsafe_entries_without_mutation`, `test_windows_queue_rejects_unsafe_handles`, normal controls |
| 26 | Review file attribution was wrong; actual StreamLock in posthog needed byte-zero seek before Windows lock. Failed acquisition retains PID bytes and closes handle. | L; locking: `test_windows_stream_mutex_uses_byte_zero_and_preserves_failed_pid` |

The intentional
`test_broker_returns_committed_delivery_even_after_concurrent_requeue` in
`tests/test_task_broker.py` remains byte-for-byte identical to historical base,
including `assert calls == 2`, as checked programmatically during finalization.
It is not a missed defect: committed capability return after concurrent requeue
is supported, while later completion is fenced. A programmatic `git diff
7a9a0f2 -- go-core` check was also empty; no Go files changed in this mission.

### Residual risks, explicit exclusions and supervisor follow-ups

- This Linux/WSL development evidence is **not independent QA or release
  certification**. Native Windows/macOS execution and power-loss guarantees
  remain unverified. Deterministic Windows API/no-follow/byte-offset tests do
  not certify native directory durability. Paired Windows restore/recovery
  remains ENOTSUP and WINDOWS RESTORE DURABILITY HOLD remains.
- **RELEASE HOLD v0.29.0 and MERGE HOLD v0.30.0 remain.** The supervisor owns the
  later full RC/release matrix, native-platform work, Go remediation, full Go
  suite/race/Windows vet, JS checks and any fresh CodeRabbit audits. None were
  run or represented as passing here.
- Required Python Go-worker fixtures are development integration evidence, not
  full Go validation. Embedded Python raw-source installers in
  `go-core/internal/store/init_lock_integration_test.go` and
  `go-core/internal/store/task_outbox_integration_test.go` still need guarded
  `open_source_connection` migration in a later authorized Go milestone.
  Do not weaken the source API to accommodate them. No Go edits or full-Go
  expansion were authorized.
- Preserve **Ordinal 37**, no pre-adapter execution-intent file, and
  **Ordinal 13 Option 1**, physical connection completion and close-before-unlock
  barrier with no deadline unlock. A failed physical close can retain exclusion
  until retry/process exit. No evidence registry, immutable seal, anonymous-event
  attribution or new persistent migration/generation protocol was added.
- Trusted workspace ancestors and non-hostile ordinary child access remain
  deployment boundaries, not whole-workspace hostile-writer protection.
  LeaseStore final-entry checks do not promise to defeat arbitrary post-check
  path swaps. Doctor retains its existing immutable integrity-view limitations.
- Online paired backups are WAL-only on a safe SQLite runtime; no mode
  auto-conversion or offline backup API was added. Legacy unproven staging is
  retained for inspection, not guessed/deleted. Preserve crash/reconciliation
  evidence on refusal. Anonymous same-chain legacy budget counts still require
  explicit reconciliation, intentionally unchanged-state rather than guessed
  accounting.
- Existing pytest-asyncio unset loop-scope warnings remain unrelated. No new
  dependencies, persistent services, fixed ports, live-workspace operations or
  coordination-file writes were needed. No bus polling/publication, push, merge,
  tag, release or supervisory coordination update was performed.


## Go core review final development handoff, 2026-12-01

This appendix consolidates **all 32 findings in source-log order** from
`coderabbit-8d41291-gocore-vs-main.log` plus migration of the embedded Python
raw-source installers in `go-core/internal/store/init_lock_integration_test.go`
and `go-core/internal/store/task_outbox_integration_test.go` to
`agentbus.source_connection.open_source_connection`. Baseline after Milestone 1
docs commit is `766569f`.

### Local implementation commit index

| Key | Exact local commit | Scope |
| --- | --- | --- |
| G1 | `d919e1d3c320d3fb8b08e4098fdfe6202134f89d` | Lazy query pointer/byte snapshots, journal `Rows.Close` propagation, failed-rollback session quarantine |
| G2 | `3c8988eb5e5dd661c8b856b365a78dda91a908b2` | SQL fixture stop cleanup, init retry handshake, Windows lock hardening, source-owned integration fixtures |
| G3 | `eabb151273564e1fbba1f9f53bb787127cef0c4a` | Symlink `..` resolution, Windows directory case rules, snapshot-lock reservation, external config admission, role-unique worker IDs |
| G4 | `a8667e2190db9677bb756a02005abfc81d16f7fa` | Mailbox workspace binding, foreign-snapshot refusal, legacy slot upgrade, ancestor directory durability |
| G5 | `65b1edfb...` (`65b1edf`) | Immutable event-bound wake progress, webhook identity across restore rewinds, legacy hold preservation |
| G6 | `e8931bda3d76dcc6d593997fb49ad9ca88cfa283` | Root-aware lease keys, fresh acquisition TTL, age-filter progress hold, monotonic `Wake(true)` skip coordination, test hygiene |

### Complete 32-finding `go-core/` disposition

| Finding | Source file & issue | Disposition & concrete verification |
| --- | --- | --- |
| 1 | `cmd/agentbus-go-worker/main_test.go:24` (bound helper subprocess lifetime) | G3: bounded `exec.CommandContext` with test deadline (`TestWorkerCommandHelper` + `admission_test.go`) |
| 2 | `internal/store/database.go:102-110` (preserve original defined pointer type in `Row` cloning) | G1: `TestLazyRowPreservesDefinedAndDirectPointerValuers` (`query_snapshots_regression_test.go`) |
| 3 | `internal/store/database.go:94-95` (copy bytes inside valid `sql.Null[[]byte]`) | G1: `TestLazyRowSnapshotsNullableBytes` (`query_snapshots_regression_test.go`) |
| 4 | `internal/store/event_64323_driver_test.go:33-35` (fixture stop channel for cleanup) | G2: `TestSQLFixtureStopReleasesBackgroundCallbackBeforeClose` (`fixture_cleanup_regression_test.go`) |
| 5 | `internal/store/init_lock_windows.go:18` (remove `FILE_SHARE_DELETE` on Windows init lock) | G2: `TestWindowsInitLockPreventsRenameAndAllowsContenders` (`lock_windows_test.go`; cross-vetted; native Windows unrun on WSL) |
| 6 | `internal/store/restore_lock_windows.go:14` (reject Windows reparse points & hard links at `restore.lock`) | G2: `TestWindowsRestoreLockRejectsAliases`, `TestWindowsRestoreLockSharedHoldersUseSeparateFile` (`lock_windows_test.go`) |
| 7 | `internal/store/sqlite_connector.go:160` (propagate `Rows.Close` error in journal helper) | G1: `TestJournalInitializationClosesRowsOnceAndPropagatesError` (`journal_completion_regression_test.go`) |
| 8 | `internal/store/sqlite_connector.go:250` (discard connection when failed rollback leaves `autocommit` off) | G1: `TestOrdinaryRollbackFailureDiscardsOpenTransaction` (`rollback_quarantine_regression_test.go`) |
| 9 | `internal/worker/batch_64460_test.go:172-175` (assert explicit worker `a` on original & takeover) | G6: updated `TestWebhookTakeoverAlignsHeaderWithBody` (`headers[i] == "a" && bodyIDs[i] == "a"`) |
| 10 | `internal/worker/batch_64340_test.go:52` (register overlap release/join cleanup before first dispatch) | G6: registered `t.Cleanup` releasing and joining both dispatch goroutines |
| 11 | `internal/store/startup_busy_timeout_test.go:122` (deterministic lock contention signal + budget) | G2: `TestInitializationLockRetryAndContext` |
| 12 | `internal/worker/batch_64340_test.go:49-54` (synchronize on second dispatch lock attempt, not 75ms wait) | G6: `publicDispatchLockAttempt` channel handshake in `TestPublicDispatchConcurrentSingleExecution` |
| 13 | `internal/store/store.go:838-840` (keep unfinished `requireDurableCapture` rejection tx out of pool) | G1: `TestCaptureRejectionRollbackFailureDiscardsAndRecovers` (`rollback_quarantine_regression_test.go`) |
| 14 | `internal/worker/candidate_review_test.go:173-175` (assert `effects == "run\n"` before obstruction removal) | G6: strengthened `TestReviewFileRetryDoesNotRepeatCompletedExec` |
| 15 | `internal/worker/direction_64297_test.go:71` (pass `ev` to negative `ownerWakesPersisted` check) | G6 verified already fixed at line 71 (`!ownerWakesPersisted(ws, "a", ev.EventID, ev)` preserved) |
| 16 | `internal/worker/direction_64297_test.go:176-177` (bound `ready` barrier in concurrent claim test) | G6: context deadline select in `TestDirection64297SameIdentityConcurrentExecUsesFreshFencedClaim` |
| 17 | `internal/worker/config.go:352` (resolve symlink components before `filepath.Clean` on `..`) | G3: `TestSymlinkDotDotMissingSuffixDispatch` (`destination_test.go`) |
| 18 | `internal/worker/config.go:264` (reserve `<path>.snapshot.lock` in collision checks) | G3: `TestSnapshotLockLaunchOrderings` (`admission_test.go`) |
| 19 | `internal/worker/config.go:177-178` (respect Windows destination directory case sensitivity) | G3: `TestWindowsDestinationDirectoryCaseRules` (`destination_windows_test.go`; cross-vetted on WSL) |
| 20 | `internal/worker/event_64323_claim_test.go:701` (nonblocking first webhook observation) | G6: `sync.Once` + nonblocking `observed <- err` in `TestEvent64323ProductionStartMarkerVisibleAtAction` |
| 21 | `internal/worker/config.go:318` (validate active worker configs including external `--config` launches) | G3: workspace admission registry (`admission.go`), `TestExternalActiveConfigAdmissionAndCrashRelease`, `TestConcurrentExternalLaunchAdmission` |
| 22 | `internal/worker/dispatch.go:676-677` (inspect snapshot workspace before higher-ID skip in `writeWake`) | G4: `TestForeignSnapshotRejectedBeforeEnqueue`, `TestMailboxSimultaneousWorkspaceFirstWriters` (`mailbox_ownership_test.go`) |
| 23 | `internal/worker/dispatch.go:135` (reject shared `worker_id` across distinct roles) | G3: enforced unique active/configured `worker_id` across roles (`admission_test.go`, `config_workspace_test.go`) |
| 24 | `internal/worker/lease_alias_test.go:45-47` (assert canonical `lease_id == "old"` and `owner_id == "owner"`) | G6: strengthened `TestLeaseAliasMigrationAndConflict` |
| 25 | `internal/worker/lease.go:264` (sample fresh timestamp before upsert after receipt reconciliation) | G6: `TestSlowReconciliationDoesNotConsumeAcquiredLeaseTTL` (`lease_reconciliation_unix_test.go`) |
| 26 | `internal/worker/lease.go:155` (root `/` canonical lease keys via `filepath.Join`) | G6: `TestRootWorkspaceLeaseReconciliation` (`cursor_lease_regression_test.go`) |
| 27 | `internal/worker/mailbox.go:56-57` (anchor dir sync outside created chain & always sync parents) | G4: `TestWakeDirectoryBarriersCoverCreatedAncestorsAndRetry`, `TestWakeDirectoryRetryCannotWaiveWritableSearchOnlyParent`, `TestWakeDirectoryBarrierErrorsAreNotWaived` |
| 28 | `internal/worker/mailbox.go:231` (bind mailbox workspace under snapshot lock before enqueue) | G4: `TestMailboxRejectsDifferentWorkspace`, `TestMailboxBindingSurvivesMissingSnapshot`, `TestMailboxUpgradeRefusesForeignExistingRecord` |
| 29 | `internal/worker/service.go:222-223` (hold cursor across `max_event_age` when progress needs reconciliation) | G6: `TestAgedProgressResumesWithoutRepeatingExec`, `TestAgedProgressConfigurationAndPeerReconciliation`, `TestAgedNeverDispatchedAndMismatchedProgressAreFilterable` |
| 30 | `internal/worker/service.go:288` (stop active `drain` from dispatching `Wake(true)` skipped events & keep `LastEventID` monotonic) | G6: `TestWakeSkipsAlreadyFetchedEvents`, `TestWakeWaitsForStartedEffectsBeforeCommittingSkip`, `TestIndependentCLIBacklogSkipExcludesFetchedPage` |
| 31 | `go-core/internal/worker/wake_progress.go:52` (bind wake receipts to immutable event identity across restore rewinds) | G5: `TestChangedEventCannotInheritProgress`, `TestChangedEventPeerCursorAndTakeover`, `TestChangedEventWebhookGetsFreshDeliveryIdentity`, `TestLegacyAndPublicationConflictsRemainHeld`, `test_restore_rewind_changed_event_cannot_inherit_worker_receipt` |
| 32 | `internal/worker/dispatch.go:676` (upgrade untagged legacy snapshot after archiving instead of blocking older wake) | G4: `TestNewerLegacySnapshotUpgradedButTaggedSnapshotRetained` (`mailbox_ownership_test.go`) |
