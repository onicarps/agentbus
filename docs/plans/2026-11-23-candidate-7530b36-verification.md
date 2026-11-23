# Candidate 7530b36 verification and review remediation, mission 64247

Implementation/development evidence only. No QA certification or review-gate
clearance. Supervisor: Agy. Assignment `event://64247`; original candidate
`7530b362d6978e27c19d6e526d973da48de65608`, branch
`factory/notice-fence-1861022`. No other worktree is modified.

## Original exact-candidate checks

- Full Python: 2,008 passed, four skipped, three successful subtests,
  **one teardown error**, 1,226.21 seconds, exit 1.
  `/tmp/agentbus-7530b36-full-pytest.log`.
  The unchanged sandbox guard observed a changed host Hermes config mtime,
  with unchanged size, while its test ran. This does not clear the gate.
  Its isolated unchanged rerun returned one successful case in 9.86 seconds:
  `/tmp/agentbus-64247-host-profile-rerun.log`. No host config was modified
  by this mission and no sandbox assertion was weakened.
- Uncached Go race suite: exit 0 across all packages, no skips or race reports,
  with cross-runtime Python enabled; store package 42.039 seconds.
  `/tmp/agentbus-7530b36-go-race.log`.
- Ruff, working diff and committed patch whitespace checks: clean.
- Fresh committed CodeRabbit against `origin/main` (`cff993d`): completed
  across 122 files with 87 findings: 16 major, 63 minor, eight trivial.
  Coordination log `.agentbus/reviews/coderabbit-7530b36-candidate.log`.
  Finding ordinals below refer to this exact ordered JSONL report.

## Major-finding dispositions

All sixteen major claims have a scoped local remediation, not an independent
review clearance. Their architecture proposal was sent to Agy in `event://64250`.

| Ordinal | Evidence and local remediation |
| --- | --- |
| 8 | Exec-before-write failure reproduced on original source. Continue required writes after exec failure, then retain poison-pill progression only with durable attention. |
| 10 | Distinct-path same-role peer stalled on original source. Consult an owner/event dispatch receipt and verify that owner's actual paths, never the waiting worker's path. Missing receipts still hold the cursor. |
| 11 | Original topic merge can remove an empty topic before later commits. One MaxEventID bound now constrains every topic page. A deterministic mid-drain commit regression leaves new events for the next drain and retains all three wakes. |
| 12 | Original mkdir flow syncs children but not newly created ancestor entries. Both runtime writers now persist the full parent chain, including retry after an uncertain barrier. |
| 13 | Truncated legacy JSON blocked the original Go worker. Preserve its exact bytes in a content-addressed quarantine and continue; quarantine I/O errors remain blocking. |
| 15 | Lease writes bypassed event-publish capture checks. Normalize the worker's shared lease/event connection from OFF/MEMORY to durable DELETE at lease-store startup, before later capture installation. EventStore-only configured-mode behavior is unchanged. |
| 16 | Successful exec followed by failed wake persistence ran twice on original source. Durable ordered action checkpoints survive reopen, preserve action order, and avoid replaying completed execs on file retry. Configuration digests avoid persisting command bodies and refuse changed retry configurations. |
| 26 | Original batch ran B after A terminalized B. Hydrate each candidate immediately before its turn. Ineligible unexecuted candidates stay out of done state. |
| 28 | Truncated legacy slot prevented original valid mailbox intake/wait ticks. Readers preserve/report invalid bytes separately and continue valid durable records without acknowledging invalid records. |
| 30 | Resume migration made an original audit synthetic wake non-executable. A separate filesystem legacy lane preserves the audit-only exception, never a mailbox body flag. Protected/strict modes still require persisted authenticated events. |
| 31 | Original resume writer could not get past malformed legacy JSON. Quarantine before publication; an unavailable quarantine leaves the wait fulfilling and retryable. Successful retry uses the same resume event and finishes intake. |
| 33 | Original post-replace budget sync error ran the adapter twice. Persist a per-runner/event turn checkpoint before bookkeeping and charge budget by event ID. Retries finish ACK/budget/done without rerunning the adapter, including suspended, no-ACK and now-terminal source cases. Suspended waits without supplied IDs get a stable per-runner/event wait ID. |
| 34 | Original saved hint disagreed with runtime-default file intake. New hints follow reader defaults; old pending producer-default hints additionally deliver to runtime defaults. Already terminal historical waits are not automatically replayed. |
| 36 | Signed source artifact repair still refused redrive on original source. Reload a still-live source's repaired artifacts under the redrive writer reservation when no retained copy exists, matching the signed set. Damaged embedded copies and pruned-source missing copies still refuse. |
| 38 | Original restore ran 100/1,000/3,000 audit-table scans. One primary-key-ordered audit pass preserves per-completion audit order without requiring an index migration on live or old snapshot schemas. |
| 60 | Windows durability refusal precedes injected lock errors in journal fixtures. Isolate mutex-specific tests from that gate; separate Windows restore-gate tests retain real refusal coverage. Native Windows durability is not established or waived. |

## Other findings, retained individually

Two overlapping minor claims are addressed: **25** (synthetic timestamp
fallback) and **40** (Python parent-directory durability). Trivial **14** now
tests legacy preservation through the real writeWake entry point.
The remaining 68 findings are retained, not declared invalid, resolved or
waived. They do not disappear because the major remediations test clean.

| Ordinal(s) | Retained concern and current-code evidence boundary |
| --- | --- |
| 1 | Go live-recovery test only counts events after recovery/replay, not immediately after refusal. |
| 2 | Split-store simulation boundary/final checks do not independently require all fixture source IDs. |
| 3 | Simulation snapshot omits persisted routing checkpoint/timestamp fields. |
| 4 | Observer transition hook changes an already-scanned pending row, not a later-page row. |
| 5 | Fixture symlink validation normalizes parent components before SQLite opens the original path. |
| 6 | Fixture cleanup can remove its owner marker before a later deletion fails. |
| 7 | post_commit_reopen shares the single-event child branch, without a second committed event assertion. |
| 9 | One Go/Python interop subprocess still lacks the bounded runPythonStore helper. |
| 17 | Journal-mode tests accept broad errors or fail to assert the applied padded mode. |
| 18 | Two CLI workspace resolutions precede their error-handler scopes. |
| 19 | Doctor's absent-database unsafe-runtime decision does not model default DELETE. |
| 20 | Doctor opens the events path before proving the descriptor is regular/nonblocking. |
| 21 | Lease telemetry opens EventStore and can request WAL after a DELETE lease open. |
| 22 | Lease release purges and reserves its writer in separate transactions. |
| 23 | CLI lock-error mapping conflates an active live store with an active restore. |
| 24 | Lease acquire's post-commit usable-expiry read can raise after capability creation. |
| 27 | Startup recovery lacks the normal unsafe-mutex diagnostic record. |
| 29 | EventStore's first schema inspection precedes its configured busy-timeout PRAGMA. |
| 32 | O_NOFOLLOW symlink refusal can be an OSError rather than the explicit unsafe-mutex class. |
| 35 | Shadow parity derives terminal state from envelope, not the separate terminal ledger. |
| 37 | Contention fixture teardown assertions may replace the primary operation error. |
| 39 | Completed identical adoption retry reports success instead of an explicit no-op. |
| 41 | Older task_audit rebuild does not separately preserve its issued AUTOINCREMENT high-water. |
| 42 | Existing durable-wake fixture builds its worker into the checkout. |
| 43 | Remaining-budget fixture does not distinguish resetting the full deadline. |
| 44 | Historical capture test lacks the formerly published timeout missing-capture negative. |
| 45 | Existing chain-budget integration fixture does not restart between both decisions. |
| 46 | Legacy routing-index test does not assert that migration actually occurred. |
| 47 | Mailbox permission test does not independently establish worker-identity write denial. |
| 48 | TTL validation status timeout can discard previously collected timing observations. |
| 49 | TTL validation does not reject an unlock before the advertised expiry. |
| 50 | Distill lock assertion accepts broad OSError rather than contention specifically. |
| 51 | Identity test patches a different clock binding than imported identity functions. |
| 52 | Routing/adoption migration test checks the schema after pruning can also migrate it. |
| 53 | Completion-policy CLI test does not assert the conflicting-flags refusal exit/message. |
| 54 | Recovery corruption fixture does not distinguish both live databases before refusal. |
| 55 | Constructor cleanup test forces collection before asserting prompt cleanup. |
| 56 | Completion-evidence migration fixture does not establish that opening migrates an old schema. |
| 57 | Completion audit test does not bind its decision to the matching retained proof. |
| 58 | Symlink-support probing occurs after a lock acquisition in an existing fixture. |
| 59 | Routing review fixture edits a stored signed timestamp instead of publishing with it. |
| 61 | SLA poll/review test lacks a still-eligible positive control alongside filtering. |
| 62 | Backup cancellation fixture lacks an assertion establishing CANCELLED setup. |
| 63 | Evidence-read observation checks creation of a wrapper rather than execution of its read. |
| 64 | Failed cancellation test lacks a rollback assertion on its audit. |
| 65 | SQLite reservation detector depends on exact SQL formatting. |
| 66 | Backup refusal fixture does not compare live database state after refusal. |
| 67 | Exclusive-lock fixture accepts broad OSError instead of contention specifically. |
| 68 | Delayed-source-read test does not assert the wrapped fetchone ran in both modes. |
| 69 | SQLite connection context manager in an SLA fixture does not close the connection. |
| 70 | Default-workspace CLI cases also supply explicit inbox paths. |
| 71 | Corrupt-rollback refusal fixture gives live/rollback events identical initial bytes. |
| 72 | Broker contention fixture gives SQLITE_BUSY and the release thread the same five-second deadline. |
| 73 | Child-process stress fixtures reset join deadlines per child and start outside cleanup. |
| 74 | Crash fixture checks a nonempty journal, not a valid hot header plus modified live bytes. |
| 75 | POSIX WAL default test does not pin the SQLite runtime-safety predicate. |
| 76 | Windows CLI refusal checks combined output despite supported Click stderr separation. |
| 77 | Two restore fixtures lack native-Windows disabled-restore skip markers. |
| 78 | After-commit clock crash test does not compare sample/watermark/audit generation together. |
| 79 | Shadow missing-capture test does not establish/delete/assert exactly the intended key. |
| 80 | Workflow rollback fixture compares meta rather than workflow counters. |
| 81 | Shadow race fixture lacks distinct winner contents to detect replacement. |
| 82 | Router reference model consumes the router's own persisted cursor. |
| 83 | Workflow crash fixture does not compare pending-approval counters across recovery. |
| 84 | Adoption schema fixture accepts a broad exception also satisfied by a path mismatch. |
| 85 | Foreign-clock sample fixture asserts presence rather than the exact destination row. |
| 86 | Competing-router fixture accepts broad OSError including a hook timeout. |
| 87 | Router restore-lock probe omits the source ACK COMMIT boundary. |

## Development evidence and continuation

New tests: `tests/test_candidate_review_64247.py` and
`go-core/internal/worker/candidate_review_test.go`; existing durable-wake,
mailbox and mutex tests are strengthened/aligned with the repaired behavior.
Exec failure no longer blocks the required file wake, and malformed legacy
bytes no longer block all valid work. None of these changes waives durable
mailbox corruption, failed quarantine, pending receipts or authentication.

Original-source reproductions:
`/tmp/agentbus-64247-base-python-corrected.log` (seven failing runner cases),
`/tmp/agentbus-64247-base-go-corrected.log` (four failing worker cases),
`/tmp/agentbus-64247-base-artifact-signed.log` (repair refused, bad-repair control
retained), `/tmp/agentbus-64247-base-artifact-audit-corrected.log` (audit scans).
Early fixture mistakes, corrected before concluding a source defect, included
a Go Event dereference, WaitRegistration field names, missing signed identity,
and unbatched synthetic audit setup. Initial logs remain as superseded evidence.

Adjacent checks returned 126 successful Python cases; durable worker/runner
selection returned 57, with overlapping cases (not additive unique coverage).
Fresh full Python, uncached Go race and exact committed CodeRabbit must be run
on the local remediation head. Final commands, counts and limitations belong in
`/tmp/agentbus-7530b36-verification-report.md` and mission completion bus events.

At the 3,000-task / 6,000-audit extreme, the original real restore used 55,660,500
SQLite steps / 3,000 audit queries / 6.038593s. Initial local repair used
1,666,500 steps / one query / 1.330468s. Final shipped-source fresh-process
measurements are required in the final report; no time threshold is loosened.

## Invariants and retained limits

No exactly-once external execution claim: crashes between external effects and
their new durable checkpoint still require operator reconciliation/downstream
idempotency. No historical bus sweeps, cursor resets, old completion inference,
or automatic replay of already terminal waits. Legacy checkpoints/receipts
cannot reconstruct state already lost before this change.
Progress and charged-event records are retained with mailbox/budget/done state;
no automatic compaction or concurrent same-runner consumer support is added.
Full parent-chain syncs intentionally favor safe uncertain-barrier retry over
assuming pre-existing directory entries are durable.

The cumulative historical backlog remains, including identity/cursor migration,
intermittent lease timing, dependency/Node limits, native Windows/macOS and
power-loss evidence. RELEASE HOLD v0.29.0, MERGE HOLD v0.30.0 and WINDOWS RESTORE
DURABILITY HOLD remain. No live deployment, delegation, push, merge, tag,
release, architectural ratification or certification is performed here.
