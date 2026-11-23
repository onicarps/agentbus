# Directed d499b21 review remediation, event 64279

Supervisor: Agy. Base `d499b2127bda7c0d5620f8f3e0694caf1d42460c`,
branch `factory/notice-fence-1861022`, only this isolated worktree.
Authority: coordination decision
`initiatives/agentbus/decisions/agy-candidate-d499b21-coderabbit-direction-claims-15-36-38-and-verification-accounting-decision-20261123.md`.
Development evidence only, not independent certification or gate clearance.
RELEASE HOLD v0.29.0, MERGE HOLD v0.30.0 and WINDOWS RESTORE DURABILITY HOLD
remain. No push, merge, tag, deployment or release.

## Changes and recovery constraints

- Capture the displaced lease owner under a SQLite writer reservation, inspect
  its execution receipt before takeover, refuse uncertain in-flight commands
  repeatedly, and inherit committed executions. Receipt and cursor publication
  validate the lease token/owner/expiry while excluding takeover. An external
  command already running cannot be stopped by this fencing.
- Fingerprint actions, webhook mode, URL and resolved token without storing
  their plaintext. Configuration changes require explicit reconciliation.
  Failed webhook-only deliveries remain incomplete absent durable escalation;
  both retry and peer paths reject old false-complete unsettled receipts.
- Set modernc SQLite `_pragma=synchronous(EXTRA)` on physical connection
  creation, including replacements, alongside its existing busy timeout.
- Keep directory anchors stable across retries for unmarked standalone paths.
  Marked workspace/repository boundaries remain bounded.
- Reuse the canonical UUID during the offline identity ceremony. Do not
  implement the separately held legacy identity/exporter-cursor migration.
- Bind both ordinary and finalized suspended checkpoints to canonical workspace
  ID, event-content SHA-256 and event headers. Transport timestamps and mutable
  status/verification diagnostics are excluded from event identity. Incoming
  authenticated content is never replaced by the checkpoint. Missing legacy
  bindings or mismatches refuse adoption without running the adapter.
- Register custom checkpoint namespaces before publishing checkpoints. Paired
  restore archives default and registered in-workspace checkpoints before
  swapping either database. The recovery journal references a role/digest-bound
  manifest before any move, so rollback restores the exact outcomes before
  unlocking. External checkpoint roots require explicit reconciliation.
  Pre-upgrade unregistered custom checkpoints still refuse adoption because
  they lack the binding; they are not silently migrated.
- Check fresh uncleared SLA deadlines before new adapter turns, escalate using
  the existing atomic SLA transition, and do not charge quota for expired work.
  Checkpoint-only accounting after source ineligibility remains supported.
- Record explicit wake-file provenance, restrict legacy runtime fallback, target
  resumes to the waiting runner identity, and ignore foreign-target envelopes.
  File-only delivery no longer depends on an unused queue.
- Quarantine actual JSON recursion overflow through the existing immutable
  `.corrupt-<sha256>` and replaceable legacy `.invalid-<sha256>` lanes.
  Storage failures remain blocking.
- Clean up the real MCP child and reader on initialization failure; condition
  the legacy successful-restore fixture on Windows restore support.

## Reproduction and development evidence

Added final tests:
`tests/test_review_direction_64279.py` and
`go-core/internal/worker/direction_64279_test.go`.
Extended existing physical-connection checks in
`go-core/internal/store/startup_busy_timeout_test.go`.
Existing runner, durable-wake, suspend, restore, identity and MCP suites are
also used, without weakening their assertions.

- Original-source Python reproduction: 17 failing cases, five controls in
  `/tmp/agentbus-64279-before-python.log`. The initial nested-array fixture was
  below Python 3.12's C decoder limit despite exceeding `sys.getrecursionlimit`.
  Its corrected 10,000-level fixture first asserts an actual `RecursionError`;
  all three original-source paths then failed in
  `/tmp/agentbus-64279-before-deep-json-final.log`.
- Original-source Go reproduction: webhook fingerprint changes, uncertain
  takeover, repeated completed exec, unsettled webhook, unstable standalone
  anchor and physical-connection synchronous setting all reproduced in
  `/tmp/agentbus-64279-before-go.log`.
- First broad Python regression exposed three checkpoint-recovery mistakes
  in this implementation: 257 successful cases, three errors in
  `/tmp/agentbus-64279-regression.log`. Both checkpoint write sites now carry
  identity fields, and checkpoint presence is captured once before hydration.
  The unchanged affected suite plus directed cases then returned 58 successful
  cases in 25.33s: `/tmp/agentbus-64279-recovery-rerun.log`.
- Expanded restore/quarantine rollback checks plus existing backup tests:
  119 successful cases in 55.70s,
  `/tmp/agentbus-64279-restore-recovery.log`.
- Final directed Python scenarios, including same-ID cross-workspace restore,
  repeated takeover refusal, foreign-target intake, and real child cleanup:
  26 successful cases in 12.22s,
  `/tmp/agentbus-64279-focused-final.log`.
- Final recovery/registration scenarios plus existing candidate tests:
  63 successful cases in 30.35s, `/tmp/agentbus-64279-recovery-final.log`.
  Checkpoint-root registration is durable before adapter effects.
- Initial uncached Go race suite clean across all packages with cross-runtime
  Python enabled: `/tmp/agentbus-64279-go-race.log`.
  Subsequent final-source checks are reported separately; initial evidence is
  not misattributed to a later source revision.
- Final-source uncached Go race suite: all packages clean, zero skips or races,
  `/tmp/agentbus-64279-go-race-final.log`, including false-complete legacy
  webhook receipts and ownership loss during a real subprocess.
- Ruff and patch whitespace checks are clean. One attempted Ruff invocation
  used a nonexistent executable in the safe Python environment; the installed
  `ruff` launcher was then used successfully. No checker was skipped.

Full frozen-candidate Python and fresh committed CodeRabbit must be run on the
follow-up commit. Their exact result and commit are recorded in
`/tmp/agentbus-64279-implementation-report.md`, not inferred from the previous
2,070-case d499b21 run. Native Windows/macOS, physical power-loss and independent
QA certification are not claimed.

## Exact d499b21 review accounting

Source of record: coordination
`.agentbus/reviews/coderabbit-d499b21-candidate.log`, 83 ordered findings,
13 major / 64 minor / six trivial. Ordinals below refer only to that log.
`Local` means a directed implementation plus development checks, not review
clearance. `Open` means retained without waiver, not a claim of reproduction.
Earlier checkpoint ledgers remain authoritative for their historical findings.

| # | Severity | Claim | Disposition |
| --- | --- | --- | --- |
| 1 | minor | Contradictory corruption guidance | Local, documentation aligned |
| 2 | minor | Observer event-ID unique-key validation | Open |
| 3 | trivial | Retried receipt-ID comparison | Open |
| 4 | trivial | Snapshot-transition probe distinction | Open |
| 5 | minor | Committed-source recovery completeness | Open |
| 6 | minor | Fixture store identity before recovery | Open |
| 7 | minor | Exclusive transition-source fixture validation | Open |
| 8 | minor | Fixture initialization cleanup | Open |
| 9 | minor | Owner-marker cleanup ordering | Open |
| 10 | trivial | Replay metadata comparison | Open |
| 11 | trivial | Verified-only capture positive control | Open |
| 12 | minor | Python checks under optimization | Open |
| 13 | minor | Database file identity versus spelling | Open |
| 14 | major | Webhook retry configuration fingerprint | Local, fail-closed digest |
| 15 | major | Displaced-owner execution reconciliation | Local, takeover gate and fenced writes |
| 16 | major | Replacement-connection synchronous EXTRA | Local, DSN pragma and connection replacement test |
| 17 | major | Unsettled webhook false completion | Local, delivery-evidence gates |
| 18 | minor | Progress checkpoint identity validation | Open |
| 19 | minor | Upgraded snapshots archived as legacy | Open |
| 20 | trivial | Archive-failure original-slot assertion | Open |
| 21 | major | Standalone parent-barrier retry | Local, stable anchors |
| 22 | minor | No-file completion receipt barriers | Open |
| 23 | minor | Snapshot validation through synced descriptor | Open |
| 24 | minor | Lease purge/release writer reservation | Open |
| 25 | minor | Strict done-ledger record separator | Open |
| 26 | minor | Lease telemetry outside connection mutex | Open |
| 27 | minor | Doctor rollback-mode startup | Open |
| 28 | minor | Windows initialization-lock explicit unlock | Open |
| 29 | minor | CLI SQLite-int64 task-ID bounds | Open |
| 30 | major | Offline ceremony workspace UUID reuse | Local, real signed-policy roundtrip |
| 31 | minor | Adoption final-component symlink check | Open |
| 32 | major | Pre-adapter SLA deadline | Local, fresh deadline escalation without quota |
| 33 | minor | Rollback recovery-copy cleanup | Open |
| 34 | minor | Audit-ID sequence during rebuild | Open |
| 35 | major | File resume dependency on queue append | Local, file-only delivery independent |
| 36 | major | Workspace/event checkpoint identity | Local, binding plus recoverable restore archive |
| 37 | minor | Non-string rejection summary | Open |
| 38 | major | Explicit versus legacy runtime fallback | Local, provenance and runner target |
| 39 | minor | Runner-ACK outbox capture exclusion | Open |
| 40 | minor | Competing runner no-state-load assertion | Open |
| 41 | major | JSON recursion overflow quarantine | Local, actual decoder overflow tests |
| 42 | minor | Early-unlock TTL assertion | Open |
| 43 | major | MCP initialization child cleanup | Local, real timeout child test |
| 44 | minor | Timed-out missing-capture parity assertion | Open |
| 45 | minor | Legacy control-index routing migration | Open |
| 46 | minor | Restart between same-chain turns | Open |
| 47 | minor | Temporary test-worker build directory | Open |
| 48 | minor | Elapsed clock applied to replay checks | Open |
| 49 | minor | Capacity contender synchronization | Open |
| 50 | minor | Remaining response budget assertion | Open |
| 51 | minor | Both sides of reported lease expiry | Open |
| 52 | minor | Capability-based readonly mailbox skip | Open |
| 53 | minor | SQLite-visible backup-refusal state | Open |
| 54 | minor | Compiled SQLite parameter limit | Open |
| 55 | minor | Foreign-destination reconciliation backlog | Open |
| 56 | minor | Successive restore replacement-fence reuse | Open |
| 57 | minor | Cancellation-audit rollback assertion | Open |
| 58 | minor | Pre-GC lock-release check | Open |
| 59 | minor | Restore-audit retained-proof binding | Open |
| 60 | minor | Descriptor-reuse test process isolation | Open |
| 61 | minor | Symlink host-capability fixture gate | Open |
| 62 | minor | Current timestamp in unexpired fixture | Open |
| 63 | minor | Nested-destination recovery-marker error | Open |
| 64 | minor | Windows lock-violation-specific assertion | Open |
| 65 | minor | Injected prune refusal reachability | Open |
| 66 | minor | Refused publish leaves no event | Open |
| 67 | minor | SQL-format-independent synchronous detector | Open |
| 68 | trivial | Distinct adoption crash cases | Open |
| 69 | minor | Intermediate directory-barrier assertions | Open |
| 70 | minor | Token eviction before stale completion | Open |
| 71 | minor | Independent round-robin reference cursor | Open |
| 72 | minor | Require audit rows before timestamps | Open |
| 73 | minor | Winner contents after publication race | Open |
| 74 | minor | Specific invalid-destination error | Open |
| 75 | minor | Crash fixture event-journal selection | Open |
| 76 | minor | Both POSIX journal defaults | Open |
| 77 | major | Windows legacy restore fixture gate | Local, consistent disabled-restore marker |
| 78 | minor | Inbox depth before initial drain | Open |
| 79 | minor | Workspace UUID unchanged across retry | Open |
| 80 | minor | Pending-approval counter after child exit | Open |
| 81 | minor | Windows refusal file permissions | Open |
| 82 | minor | Committed clock generation before claim | Open |
| 83 | minor | Retained versus destination clock sample | Open |
