# Restore/routing integrity, assignment 63952

Implementation checkpoint against `420a83b`, branch `factory/coderabbit-63938`.
Development evidence only, not independent review, QA certification or release
authorization. No dependency changes are included.

## Claim dispositions and contracts

| Claim | Disposition and evidence |
| --- | --- |
| Accepted restore clock sample/generation | Implemented. Restore carries the live wall/continuous/boot sample and recovery generation, including into a snapshot without sample metadata. Within one generation the watermark remains `MAX`; a newer explicitly accepted recovery generation carries its own watermark, including an accepted backward correction. Existing lease invalidation and fence preservation remain. Tests cover both clock directions and empty/nonempty snapshots. |
| Terminal inbox redrive | Implemented. A quarantined `TIMEOUT_FAILED` envelope cannot transition to `READY` or report a successful redrive. Nonterminal recovery remains available. |
| Retention across valid ID gaps | Implemented. Stream retained rows in ID order, validating predecessor and immutable-envelope digest. Stop at an unexpired, pending-pinned or invalid row, without treating a numeric gap as a broken chain. Missing/unhashed post-checkpoint events are not silently accepted as legacy history. Tests cover valid gaps and unexpired/tampered/missing/unhashed barriers. |
| Stable macOS boot identity | Accessor implemented using `sysctlbyname("kern.bootsessionuuid")`, with UUID validation and conservative fallback on unsupported/error results. Mocked ABI success/failure and distinct-boot/longer-uptime behavior are covered. **Native macOS verification is deferred**, not claimed. |
| Atomic rejection/SLA notices | Implemented. A private publish callback runs the workflow transition/counters after the capture durability recheck under the same `BEGIN IMMEDIATE` as notice insertion. Insert/durability failures roll everything back; retry can publish exactly one notice. Internal notices do not use advisory content deduplication. Parent SLA clearance also shares the response transaction. |
| Durable restore-completion visibility | Implemented for cooperating POSIX Python and Go openers. Under the lifetime shared lock, check unresolved markers and sync the state directory before permitting SQLite sidecars. A visible-but-unsynced journal unlink cannot admit writers while directory sync fails. Injected unlink/final-sync failure and Go exclusion/release tests cover syscall ordering, **not physical power-loss durability**. Windows refusal is unchanged. |
| Quarantined timeout surviving pruning | Implemented. Additive `inbox_outbox_terminal` records terminal status per `(recipient,event_id)` in the source transaction before timeout update or source deletion. Installation, routing, adoption and retention lazily install/backfill it for existing v2 captures. Recipient-keyed retained-terminal lookup also enters the bounded paused-recipient priority stream. Route/adoption consult retained status after pruning. Tests cover timeout before/after conflict, redrive/adoption, existing capture upgrade, and nonexpired recovery. |
| Migrated unsigned pending handoffs | Implemented with quarantine, not legacy authorization. Routing and adoption require the persisted verified capture plus a structurally present signed identity envelope. Redrive cannot bypass this requirement. This does not introduce fresh historical signature/replay verification, nor invent identities for legacy records. |
| Signed destination identity on restore | Implemented. Read signed trust state without updating it; reject disagreement with the legacy destination UUID, even with cross-workspace override. No identity/cursor rewriting or automatic reconciliation. |
| Canonical inbox restore lock domain | Implemented. Inbox construction, paired backup, restore preflight and recovery reject an explicit workspace that conflicts with the inbox's nearest canonical workspace. Unambiguous custom paths remain supported. |
| Warm store initialization contention | Implemented. A committed schema-version fast path avoids migration writes on warm opens. Cold initialization uses a validated OS mutex with the existing busy-timeout budget, then runs actual schema migration in one writer transaction, version last. WAL/DELETE held-writer tests are deterministic; interruption rollback, bounded real migration contention, and eight-way cold startup are covered. No blanket retry or timeout increase. |

No assigned claim is dismissed as invalid. Unsupported platform/storage guarantees
are deferred rather than inferred from Linux or mocked results.

The Darwin accessor is grounded in Apple's XNU `kern_sysctl.c` declaration of
`bootsessionuuid`:
<https://github.com/apple-oss-distributions/xnu/blob/main/bsd/kern/kern_sysctl.c>.

## Backlog preservation

This ledger is additive. **Omission from a newer review never closes a finding.**
Canonical historical findings and their prior dispositions remain in the
coordination workspace's review logs, decisions and initiative status.

Source reviews, paths relative to the coordination root (not the product tree):

- `.agentbus/reviews/coderabbit-0bebc40-63922-retry.log`, all 40 findings below.
- `.agentbus/reviews/coderabbit-ca4762e-63894.log`, all 34 findings below.
- Earlier review/decision backlogs remain inherited in full; no closure is
  asserted for them by this checkpoint.

Legend: **D** = development implementation in this checkpoint, independent gates
pending; **N** = implementation with native verification deferred; **R** = retained
with its inherited disposition, not re-triaged or closed here. Review ordinals
refer to finding order in the corresponding JSON-lines log, not line numbers.

### 0bebc40 review

| # | Finding | Disposition |
| --- | --- | --- |
| 1 | Close failed fixture setup connections | R |
| 2 | Open simulation databases without creation | R |
| 3 | Cleanup ownership | R |
| 4 | Require split-store shadow DB | R |
| 5 | Later-page transition probe | R |
| 6 | Non-clobber readiness publication | R |
| 7 | Accepted clock sample/generation | D |
| 8 | Single-claim capability authorization | R |
| 9 | Terminal envelope redrive | D |
| 10 | Valid ID gaps in retention | D |
| 11 | macOS boot identity | N |
| 12 | Atomic rejection/timeout notice | D |
| 13 | Restore-completion writer admission | D, physical/native guarantees deferred |
| 14 | Invalid workspace UUID CLI diagnostic | R |
| 15 | Invalid UUID value disclosure | R |
| 16 | Terminal CANCELLED parity | R |
| 17 | Check release after first close | R |
| 18 | Contention-specific distill lock probe | R |
| 19 | Source receipt/terminal inbox body comparison | R |
| 20 | Both POSIX SQLite lock-contention errors | R |
| 21 | Concurrent workspace UUID directory sync | R, remains open |
| 22 | Retained quarantined timeout | D |
| 23 | Recipient-scoped live timeout lookup | R, existing live-event scan not changed; new retained lookup is recipient-indexed |
| 24 | Capture-time eligibility after timeout | R |
| 25 | Unsigned migrated pending handoffs | D |
| 26 | Identity operation clock patch | R |
| 27 | Windows journal startup test expectations | R |
| 28 | Non-vacuous clock-correction audit assertions | R |
| 29 | True default inbox CLI selection test | R |
| 30 | CLI refusal stderr | R |
| 31 | Outbox contention probe acquisition | R |
| 32 | One cold-start worker deadline | R |
| 33 | SQL-format-independent write assertions | R |
| 34 | Backup lock-contention proof | R |
| 35 | Retained artifact recreates missing inbox row | R |
| 36 | Windows backup restore-case skips | R |
| 37 | Windows CLI restore-success skips | R |
| 38 | Unsafe-runtime WAL test assumptions | R |
| 39 | Windows crash-phase matrix skip | R |
| 40 | Parent SLA clear/response atomicity | D |

### ca4762e review

| # | Finding | Disposition |
| --- | --- | --- |
| 1 | Symlink components before normalization | R |
| 2 | Pinned-snapshot transition probe | R |
| 3 | Recursive cleanup ownership | R |
| 4 | Hard-linked transition source | R |
| 5 | Crash child lifetime | R |
| 6 | Actual postcommit reopen | R |
| 7 | Go writer-reservation probe | R |
| 8 | Broker runtime status report | R |
| 9 | Signed restore destination identity | D |
| 10 | Stop non-cooperating SQLite clients for restore | R, requirement unchanged |
| 11 | One canonical restore lock per inbox | D |
| 12 | Clock generation/watermark | D |
| 13 | Guard rejection before commit | D |
| 14 | Timeout between inbox commit/source retry coverage | R |
| 15 | Shadow hard-link process-exit cleanup | R |
| 16 | Terminal CANCELLED parity | R |
| 17 | Retried workspace UUID directory sync | R, remains open |
| 18 | Paused-recipient unrelated timeout scan | R |
| 19 | Distill contention-specific probe | R |
| 20 | Earlier capture after SLA timeout | R |
| 21 | Terminal status through conflict recovery | D |
| 22 | Windows crash test skip | R |
| 23 | Identity implementation clock patch | R |
| 24 | Exact clock audit rows | R |
| 25 | Default workspace CLI selector coverage | R |
| 26 | Shared cold-start deadline | R |
| 27 | Caller-owned recovery lock coverage | R |
| 28 | Exclusive preflight coverage | R |
| 29 | Restore lock at source ACK | R |
| 30 | Partial worker startup cleanup | R |
| 31 | Windows positive restore CLI skip | R |
| 32 | Initial inbox unsafe-runtime override coverage | R |
| 33 | Windows refusal stderr | R |
| 34 | Windows staged-sync restore skip | R |

### Explicit holds and limitations

- Remaining two moderate npm advisory entries and the Node engine contract
  discrepancy (`>=18` versus dependency `>=18.14.1`) remain open. Only Node
  18.20.8 was previously smoke-tested; this checkpoint does not add Node evidence.
- Legacy identity/PostHog cursor reconciliation remains deferred with safe
  refusal. Already-pruned terminal state from before this metadata existed cannot
  be reconstructed automatically and requires historical/operator reconciliation.
- Windows restore durability remains unsupported. Native macOS verification and
  physical power-loss/storage guarantees require independent evidence.
- No fresh CodeRabbit, full independent suite, merge, push, tag, release or QA
  certification is supplied. Codex/Agy retain those gates and all existing holds.

## Development validation

New regressions live in `tests/test_restore_routing_review.py` and the Go restore
lock test. Existing affected store, inbox/outbox, identity, restore, CLI, parity,
SLA and crash/soak tests are also exercised. Raw-SQL executable handoff fixtures
use real signatures; scheduling-only fixtures use non-handoff topics. Legacy
retention fixtures run the authentic cutover rather than treating arbitrary
unchained post-checkpoint rows as trusted legacy history.

Commands use the existing patched SQLite 3.51.3 runtime via
`LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513`, without unsafe-runtime overrides.
Exact logs/counts are delivered with the local commit in the assignment handoff.

Final local evidence:

- Final affected selection: **614 passed, two native-Windows skips, three passing
  subtests**, 111.87 seconds. Log:
  `/tmp/agentbus-63952-development-final-green.log`.
- New regression file: **40 passed**, 3.37 seconds. Corrected same-file execution
  against an exported `420a83b` production tree: **31 failed, nine passed**,
  6.49 seconds. Those 31 include three tests whose setup intentionally requires
  the new metadata and two mocked Darwin ABI expectations, not 31 independent
  production defects. Logs: `/tmp/agentbus-63952-regressions-final.log` and
  `/tmp/agentbus-63952-baseline-corrected.log`.
- Existing routing measurement cases: **12 passed**, 23.57 seconds, exercising
  first calls at backlog 2,000/30,000 and page limits 1/1,000. At backlog 30,000,
  limit 1, worst source VM steps were **500** and worst observed routing time
  **0.452763 seconds**. At limit 1,000 the indexed case used **28,400 source VM
  steps**, below its existing 100,000 gate; rebuilding deliberately removed
  legacy indexes used **838,800 steps**, a separate uncapped migration case
  (0.076809 seconds). Log:
  `/tmp/agentbus-63952-routing-measurements-final.log`.
- Existing Go package checks plus the new restore sync regression:
  `go test -race -count=1 ./...`, exit 0.
  Log: `/tmp/agentbus-63952-go-final.log`.
- `ruff check .` and `git diff --check`, exit 0.

Earlier iteration logs include synthetic unsigned fixture incompatibilities and
a test clock held at the publication date during pruning. Those were corrected,
then the complete affected selection was rerun. They are not hidden as green
results. Temporary exported base source trees were removed.
