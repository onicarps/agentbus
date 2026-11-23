# Candidate 7530b36 verification and review remediation, mission 64247

Directed d499b21 continuation: [event 64279 remediation and exact review
accounting](2026-11-23-directed-review-64279.md). Historical evidence below
continues to refer to its named candidates, not the follow-up source.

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

## Follow-up direction 64265, candidate a7b4a39 review

Agy's 2026-11-23 claims-47/49/14 decision authorizes this checkpoint on the
same isolated branch. The interrupted previous turn's uncommitted repairs
were inspected and resumed, not discarded.

- Claim 47: Python and Go stop parent barriers at a discovered `.agentbus`
  workspace or `.git` repository boundary. Standalone paths use their existing
  directory anchor. Search-only system ancestors do not block publication;
  a denied workspace barrier still refuses. Real POSIX permission checks and
  an injected uncertain workspace barrier exercise both sides.
- Claim 49: atomically rename invalid immutable mailbox records to
  `.corrupt-<sha256>`, preserve their bytes, emit structured error fields, and
  finish file/directory barriers before continuing valid work. Existing
  quarantine entries re-establish those barriers after interrupted recovery.
  Quarantine I/O errors remain blocking; no corrupt reference is marked done.
- Claim 14: rejected as a blocker by Agy, not silently fixed with a new event
  identity scheme. The existing real restore sequence/replay test exercises
  deletion of issued live IDs and requires the next inserted ID to exceed
  their pre-restore maximum. Event-hash binding remains defense-in-depth backlog.
- Other scoped repairs: persist uncertain exec in-flight state before launch;
  settle webhook-only owner receipts after delivery/escalation; validate positive
  int64 IDs; retry complete done-ledger barriers and preserve torn suffixes;
  serialize same-runner invocations; honor environment-selected workspaces;
  require a checkpoint for rejected-source bookkeeping; tolerate non-dictionary
  suspend await data; refuse unmigrated inbox backups before publication.
- Existing crash tests now model explicit fixture/operator reconciliation of an
  uncertain external action, rather than expecting a config change to authorize
  replay. Tests expecting the environment to be ignored or a torn append to
  block forever were aligned with this explicit directive. No sandbox, signature,
  containment, complete-line corruption, or durability assertion was weakened.
- The added `tests/test_review_direction_64265.py` reproduced 22 failures before
  these directed changes (four controls succeeded). Initial resumed regression
  failures included unfinished fixture mistakes, ambient coordination environment
  leakage, and superseded policy assertions; these are retained in logs.
- Development evidence: `/tmp/agentbus-64265-regression-final.log`, 223 successful
  Python cases in 108.66s, zero skips; uncached Go race suite
  `/tmp/agentbus-64265-go-race.log`, all packages clean, store 39.763s and worker
  10.991s. The Go toolchain is explicitly on PATH. Durable wake tests now enforce
  `AGENTBUS_REQUIRE_GO_WORKER=1` instead of skipping a missing toolchain.
- Tests run with `AGENTBUS_WORKSPACE` unset inside the test subprocess, not
  redirected to the implementation checkout. Shared swarm communication still
  uses the OKF root. Tests that exercise environment selection set it explicitly.
- Full committed-candidate Python and fresh committed CodeRabbit must follow
  this checkpoint. Earlier Python runs remain incomplete/superseded or red as
  recorded above. No review clearance, independent certification or hold waiver.

### Exact a7b4a39 review accounting

Ordinals refer only to `.agentbus/reviews/coderabbit-a7b4a39-candidate.log`.
All 90 claims are retained individually below. “Local repair” is development
evidence, not CodeRabbit clearance. In particular major claim 32 remains an
open legacy identity/cursor migration prerequisite; this bounded follow-up does
not invent a migration or relabel telemetry identities. All original backlog
entries above remain available even if the new review omits them.

| # | Severity | Claim | Disposition |
| --- | --- | --- | --- || 1 | minor | Check that the duplicate response returns the original event ID. | Retained, unresolved; no waiver or clearance. |
| 2 | minor | Check that the rejected publish leaves no event before retrying. | Retained, unresolved; no waiver or clearance. |
| 3 | minor | Remove the fixture root if initialization fails. | Retained, unresolved; no waiver or clearance. |
| 4 | minor | Compare persisted routing state in the second-resume check. | Retained, unresolved; no waiver or clearance. |
| 5 | minor | Check that the source event survives at both later split-store boundaries. | Retained, unresolved; no waiver or clearance. |
| 6 | minor | Test the approval on a row the first snapshot still has to read. | Retained, unresolved; no waiver or clearance. |
| 7 | minor | Keep the owner marker until fixture cleanup can finish. | Retained, unresolved; no waiver or clearance. |
| 8 | minor | Keep the Python test checks active under optimization. | Retained, unresolved; no waiver or clearance. |
| 9 | trivial | Reuse the bounded Python test helper. | Retained, unresolved; no waiver or clearance. |
| 10 | minor | Apply `synchronous=EXTRA` to replacement connections. | Retained, unresolved; no waiver or clearance. |
| 11 | major | Do not rerun a completed command when saving its receipt fails. | Local repair: In-flight exec marker; uncertain outcome requires reconciliation. |
| 12 | minor | Keep Python optional for the Go-only test suite. | Retained, unresolved; no waiver or clearance. |
| 13 | major | Require webhook delivery before a peer advances a webhook-only wake. | Local repair: No empty-path intermediate owner receipt; busy and settled webhook cases. |
| 14 | major | Bind wake receipts and mailbox files to the event identity, not only the numeric event ID. | Rejected as blocker by Agy: restore retains issued ID maxima and sequence. |
| 15 | minor | Compare the opened database file by identity, not by path string. | Retained, unresolved; no waiver or clearance. |
| 16 | major | Open the snapshot with write access before syncing it. | Local repair: Snapshot opened O_RDWR without truncation. |
| 17 | major | Quarantine legacy records with invalid numeric fields. | Local repair: Malformed legacy numeric fields quarantined; valid attention continues. |
| 18 | major | Retry the durability barrier before trusting a completion line. | Local repair: Retry file and directory syncs before trusting visible done lines. |
| 19 | minor | Do not fail `doctor` when a fresh store will use rollback journaling. | Retained, unresolved; no waiver or clearance. |
| 20 | minor | Validate charge records against the chain counts. | Local repair: Strict charged-event counts checked against chain counters. |
| 21 | major | Keep an interrupted append from blocking the entire runner. | Local repair: Preserve torn suffix, recover complete prefix, retry unfinished ID. |
| 22 | major | Honor `AGENTBUSWORKSPACE` before inferring a restore target. | Local repair: Command-line workspace, then environment, then inbox inference. |
| 23 | minor | Unlock the Windows initialization lock before closing its descriptor. | Retained, unresolved; no waiver or clearance. |
| 24 | major | Keep the primary mailbox record when IDs collide. | Local repair: Primary reference wins over legacy ID collision. |
| 25 | minor | Let operators read subcommand help without an inbox. | Retained, unresolved; no waiver or clearance. |
| 26 | minor | Convert workspace resolution failures to CLI errors. | Local repair: Shared task workspace resolver maps failures to CLI diagnostics. |
| 27 | minor | Reject non-regular database paths before reading the header. | Retained, unresolved; no waiver or clearance. |
| 28 | minor | Recheck the contending lease after commit. | Retained, unresolved; no waiver or clearance. |
| 29 | minor | Handle provisioning `OSError` in identity bootstrap. | Retained, unresolved; no waiver or clearance. |
| 30 | minor | Scope the `sqliteruntime` field to the local store, or label it as the CLI process runtime. | Retained, unresolved; no waiver or clearance. |
| 31 | minor | Reject a reparse-point `restore.lock` on Windows before locking it. | Retained, unresolved; no waiver or clearance. |
| 32 | major | Add an operator reconciliation path for legacy PostHog workspace IDs before this upgrade ships. | Retained, unresolved; no waiver or clearance. |
| 33 | minor | Take the event initialization lock around the fresh-database journal change in `LeaseStore`. | Retained, unresolved; no waiver or clearance. |
| 34 | major | Serialize budget accounting across overlapping runner invocations. | Local repair: Exclusive per-runner lock acquired before loading budget/done state. |
| 35 | minor | Keep file-intake retries from appending duplicate queue records. | Retained, unresolved; no waiver or clearance. |
| 36 | minor | Do not let a corrupt lookahead row block the current page. | Retained, unresolved; no waiver or clearance. |
| 37 | major | Make checkpoint recovery a resume-only operation. | Local repair: Rejected-source recovery requires its checkpoint throughout. |
| 38 | major | Handle a null `await` value before merging suspend data. | Local repair: Non-dictionary await uses defaults without rerunning adapter. |
| 39 | major | Reject or migrate inbox snapshots that restore cannot install. | Local repair: Legacy missing task_audit refused before backup/restore publication. |
| 40 | minor | Fall back to `receivedat` when the nested event timestamp is unusable. | Local repair: Unusable nested timestamp falls back to received_at. |
| 41 | minor | Guard `TaskBroker` session and claim state against concurrent calls. | Retained, unresolved; no waiver or clearance. |
| 42 | minor | Reject a source connection opened before a paired restore. | Retained, unresolved; no waiver or clearance. |
| 43 | minor | Fail the directory sync after the budget file is replaced. | Local repair: Inject actual post-replace directory barrier failure. |
| 44 | minor | Reject an unlock that occurs before the advertised expiry. | Retained, unresolved; no waiver or clearance. |
| 45 | minor | Do not include invalid `workspaceid` contents in the error. | Local repair: Invalid identity contents omitted from error. |
| 46 | minor | Assert the audit scan work, not only the query count. | Local repair: Restore tests bound real SQLite VM steps at 100/1,000/3,000 tasks. |
| 47 | major | Do not require read access to unrelated wake-path ancestors. | Local repair: Bounded workspace/repository sync; search-only-parent coverage. |
| 48 | minor | Check the durable mailbox for the configured reader. | Local repair: Assert actual reader mailbox references. |
| 49 | major | Isolate unreadable mailbox entries so one damaged file cannot stop wake intake. | Local repair: Atomic content-addressed quarantine, structured alert, mandatory barriers. |
| 50 | minor | Filter completed wake files before JSON decoding. | Retained, unresolved; no waiver or clearance. |
| 51 | minor | Apply the simulated clock to envelope verification. | Retained, unresolved; no waiver or clearance. |
| 52 | minor | Include the malformed legacy slot in the test cases. | Retained, unresolved; no waiver or clearance. |
| 53 | minor | Stop the MCP child if initialization fails. | Retained, unresolved; no waiver or clearance. |
| 54 | minor | Check that the worker cannot write to the permission fixture. | Retained, unresolved; no waiver or clearance. |
| 55 | minor | Send a new same-chain event after the runner restarts. | Retained, unresolved; no waiver or clearance. |
| 56 | trivial | Synchronize the workers just before `enqueue`. | Retained, unresolved; no waiver or clearance. |
| 57 | minor | Make the notification consume part of the response deadline. | Retained, unresolved; no waiver or clearance. |
| 58 | minor | Windows CI runs the inboxshadow CLI tests, and the CLI module has no platform guard. | Retained, unresolved; no waiver or clearance. |
| 59 | minor | Compare replay fences across restore iterations. | Retained, unresolved; no waiver or clearance. |
| 60 | trivial | Check the committed discard audit from the second connection. | Retained, unresolved; no waiver or clearance. |
| 61 | minor | Assert that recovery does not replace either live file before validation. | Retained, unresolved; no waiver or clearance. |
| 62 | minor | Make the recovery case fail for the nested lock domain. | Retained, unresolved; no waiver or clearance. |
| 63 | minor | Require the restore decision to reference the matching completion proof. | Retained, unresolved; no waiver or clearance. |
| 64 | trivial | Check lock release before garbage collection can mask a regression. | Retained, unresolved; no waiver or clearance. |
| 65 | minor | Check symlink capability before running these cases. | Retained, unresolved; no waiver or clearance. |
| 66 | minor | Check rollback of the cancellation audit. | Retained, unresolved; no waiver or clearance. |
| 67 | minor | Handle SQLite builds with a lower variable limit. | Retained, unresolved; no waiver or clearance. |
| 68 | minor | Set the SQLite override in the WAL cases of the warm-open and cold-start tests. | Retained, unresolved; no waiver or clearance. |
| 69 | minor | Normalize traced SQL before checking for writes. | Retained, unresolved; no waiver or clearance. |
| 70 | minor | Assert that publication encounters the retention refusal. | Retained, unresolved; no waiver or clearance. |
| 71 | minor | Close the capture connection before reopening the store. | Retained, unresolved; no waiver or clearance. |
| 72 | minor | Set the SQLite safety premise in the POSIX WAL test. | Retained, unresolved; no waiver or clearance. |
| 73 | minor | Inject the crash at the publication boundary. | Retained, unresolved; no waiver or clearance. |
| 74 | minor | Assert the fixture refusal reason, not only exit code 2. | Retained, unresolved; no waiver or clearance. |
| 75 | minor | Assert that the sidecar actually disappeared during the check. | Retained, unresolved; no waiver or clearance. |
| 76 | minor | Check that the winning file survives the losing publication. | Retained, unresolved; no waiver or clearance. |
| 77 | minor | Require the unrelated task to remain claimable. | Retained, unresolved; no waiver or clearance. |
| 78 | minor | Give the live and rollback events databases different data. | Retained, unresolved; no waiver or clearance. |
| 79 | minor | Check capability eviction before requesting stale completion. | Retained, unresolved; no waiver or clearance. |
| 80 | minor | Track the expected router cursor independently. | Retained, unresolved; no waiver or clearance. |
| 81 | minor | Compare completed delivery keys, not just counts. | Retained, unresolved; no waiver or clearance. |
| 82 | major | Skip the restore success cases on native Windows. | Local repair: Windows-disabled restore success cases marked; refusal checks retained. |
| 83 | minor | Read the refusal text from `result.stderr` in the Windows restore test. | Local repair: Windows refusal checked on stderr. |
| 84 | minor | Require a lock-contention error in the cleanup probe. | Retained, unresolved; no waiver or clearance. |
| 85 | minor | Make the rejection crash test exercise on-disk recovery. | Retained, unresolved; no waiver or clearance. |
| 86 | minor | Compare the retained clock sample with the destination sample. | Retained, unresolved; no waiver or clearance. |
| 87 | minor | Snapshot the counters that rejection changes. | Retained, unresolved; no waiver or clearance. |
| 88 | minor | Check the committed clock generation after process death. | Retained, unresolved; no waiver or clearance. |
| 89 | minor | The signedpayload case fails the row-consistency check first, so its assertion passes for the wrong reason. | Retained, unresolved; no waiver or clearance. |
| 90 | minor | Validate UTF-8 serialization of legacy records before the enqueue calls. | Local repair: Reject non-UTF-8 serializable legacy data before enqueue. |
