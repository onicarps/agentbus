# Restore completion, adoption binding and lease WAL safety, assignment 64068

Worktree: `projects/agentbus-factory-restore-safety-64061`.
Branch: `factory/restore-safety-64061`.
Base: `33a468abd39f7a87e680fd8c2d0a25ecbff0ba36`.

Mission:
`/initiatives/agentbus/missions/mission_factory_33a468a_restore_completion_20261121.md`.
Policy:
`/initiatives/agentbus/decisions/agy-7d26697-review-claim-triage-restore-completion-destination-binding-and-lease-wal-safety-decision-20261121.md`.
Review:
`/.agentbus/reviews/coderabbit-7d26697-64040.log`.

These are implementation results and development checks, not independent
certification or authority to clear any hold. No delegation, source identity
reset, permission widening, merge, push, tag or release is authorized here.

## Claim and evidence ledger

| Review ordinal | Implementation disposition |
| --- | --- |
| 29, live completion replay | Fixed. The original base actually claimed and completed the same task again after restoring its READY snapshot. Default restore now quarantines conflicts, invalidates ownership and fences, and writes immutable actor/reason/evidence audits. An additive completion ledger retains original DONE rows and task audits across repeated restores, even when the older snapshot has no inbox receipt. Retained completion evidence prevents a pending source intent from allocating a replacement task ID. The explicit preserve-DONE and replay policies require the same workspace and identical task ID, event ID, recipient and envelope; they are mutually exclusive. Ambiguous identities are quarantined by default and refused for overrides, not silently reinterpreted. Task and audit sequences remain above all issued IDs. |
| 27, adoption destination | Fixed for new adoption and resumed ADOPTING reservations. The original artifact-extra quarantine produced an unbound adoption; after a source timeout, no delivered-timeout queue row was created and a worker actually claimed the expired task. Routing and adoption now share a transaction-local binding helper. Adoption installs timeout capture and commits canonical destination and reservation atomically before any receipt. Conflicting destinations are refused; interrupted same-decision retries, including old unbound ADOPTING reservations, regain the binding before receipt replay. |
| 11, lease WAL safety | Fixed. Original LeaseStore schema creation proceeded with a simulated unsafe runtime on an existing WAL database. It also ignored a 1,234ms busy override. The review's zero-default-timeout claim is invalid: Python's existing `sqlite3.connect` default already yielded 5,000ms. Fresh stores reuse the event writer's journal policy; existing modes remain supported. Busy timeout is set before inspection, WAL is checked before configuration and again inside each schema/lease writer reservation, and schema migration no longer uses implicitly committing `executescript`. Rollback and restore-lock cleanup remain intact. |

Reproduction of actual execution paths on exported clean base source:
`/tmp/agentbus-64068-base-scenarios.log`. The temporary source export and
synthetic databases were removed. The initial five red development regressions
are retained in `/tmp/agentbus-64068-reproduction.log`.

## Safety boundaries

- Completion evidence uses SQLite immutability triggers and content-addressed
  records, not a new cryptographic attestation or a same-UID security boundary.
  Archive hashes and recorded identity fields are checked before installation.
- No claim is made for external effects without a committed DONE receipt.
  Older backups remain useful; ambiguous or absent snapshot receipts require
  explicit reconciliation rather than invented identifiers or bindings.
- The archive is monotonic across restores. It deliberately has no automatic
  pruning that could silently re-enable execution.
- No bulk repair of historical, already-ADOPTED unbound deliveries is inferred
  from paths alone. Such retained historical state needs explicit reconciliation
  and independent review; the retry repair here concerns ADOPTING reservations.
- Windows restore refusal remains unchanged. Windows journal defaults are
  simulated in development tests; native macOS/Windows power-loss durability
  is not established.

## Development checks

Use the existing safe development runtime without an unsafe-SQLite override:

```sh
cd /home/oni/okf_agent_workspace/projects/agentbus-factory-restore-safety-64061
export LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513
export PYTHONPATH="$PWD/src"
/usr/bin/python3 -m pytest -q -s tests/test_restore_completion_safety.py
```

The new tests cover default and explicit policies, repeated restores and replay
completion, quarantine precedence, immutable original rows/audits, audit ID
watermarks, same-ID/different-work and cross-workspace negatives, legacy v2/v3
audit migration, corrupted evidence, interrupted journal phases, real SIGKILL
after both swaps, atomic adoption rollback, concurrent conflicting destinations,
legacy reservation repair, exact receipt replay, real SIGKILL after receipt,
SLA deadline and retained timeout checks, six journal modes, runtime/override
matrices, changed-mode races before schema and lease writes, real writer
contention and restore-lock lifetime, and schema-error rollback.

An unmodified system-runtime subprocess independently exercises SQLite 3.45.1
and refuses existing WAL access before lease schema writes. Other runtime
branches are simulated against the patched physical SQLite 3.51.3 library.

Final outcomes (Linux/WSL, Python 3.12.3, physical SQLite 3.51.3, no unsafe
override):

| Selection | Observed result |
| --- | --- |
| New mission regressions | 82 green in 157.31s, `/tmp/agentbus-64068-new-tests-final.log` |
| Existing restore/inbox/outbox/lease/CLI/broker/chaos/MCP checks | 571 green, 2 native-Windows skips, 3 green subtests in 640.72s, `/tmp/agentbus-64068-python-final.log` |
| Existing core, hash-chain, identity, retention, SLA, HITL and real MCP | 91 green in 174.83s, `/tmp/agentbus-64068-core-final.log` |
| Existing isolated capacity and migration numeric gates | 25 green in 30.45s, `/tmp/agentbus-64068-capacity-final.log` |
| Existing uncached Go race, Python integration explicitly enabled | All packages green, store 52.815s, no skips, `/tmp/agentbus-64068-go-final.log` |
| Repository Ruff / whitespace | Clean, `/tmp/agentbus-64068-ruff-final.log` and `git diff --check` |
| Actual configured `agentbus.fast_cli:main` entry point | Both restore flags exposed, `/tmp/agentbus-64068-cli-entry-final.log` |

The isolated existing capacity gates retain overfull admission at 61 VM steps
for depth 1 and 9,052 for depth 1,000, independently of 2,000 versus 30,000
retained history rows. The largest successful-admission case uses 9,223 steps.
The heaviest 90,000-row initial upgrade takes 0.804507s; warm reopen uses 504
steps. All existing per-case numeric assertions remain unchanged and green.
These are development measurements, not a platform power-loss guarantee.

Existing tests were not edited or weakened. Initial iteration logs record a
private helper keyword compatibility error and newly written fixture errors,
subsequently corrected and rerun. Full commands and limitations are retained in
`/tmp/agentbus-64068-implementation-report.md`.

## Retained backlog and holds

This bounded mission does not close the rest of the 72-finding review, the
newer 57-finding review of 33a468a, older claim ledgers, or findings omitted by
later differential reviews. In particular,
lease telemetry still shares the lease mutex; the original intermittent lease
timing cause remains unresolved; the npm consumer override/advisory and
Node-engine discrepancy remain open; explicit legacy identity/cursor and
cross-workspace reconciliation are not invented; and pre-ACK reconciliation
remains limited as previously documented. Native macOS and Windows durability,
same-UID separation, Go retained read-lock/reopen findings and unrelated test
review claims remain for their owners. The newer acknowledged-receipt omission,
stale claim clock, pending-timeout-trigger race and active-worker ACK-retry
review claims were not broadened into this assignment.

All release, merge, Windows restore durability, independent combined-head test,
and fresh CodeRabbit gates remain with Codex and Agy. Development checks here
do not replace any of them.
