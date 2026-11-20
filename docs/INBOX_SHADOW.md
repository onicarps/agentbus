# Fixture-only durable inbox shadow prototype

Status: research prototype, not a production inbox.
Release status: frozen; this experiment does not authorize cutover or retirement of wake delivery.

This document covers `experiments/inbox_shadow/`. The code is deliberately outside
`src/agentbus/`; it is not imported by the shipped package and is not wired into the
AgentBus CLI.

## What it does

The command creates its own exclusive temporary fixture and runs four bounded checks:

1. **Snapshot observation** of synthetic `okf/handoff` rows under explicit integer
   bounds `(start_id, end_id]` in one pinned SQLite read transaction.
2. **Same-store simulation**: a synthetic eligible event and an identifier-only shadow
   row are committed in one SQLite transaction, with real child-process `SIGKILL` at a
   pre-commit and a post-commit boundary.
3. **Split-store simulation**: a synthetic event and outbox row commit in the source
   store, an identifier-only row is inserted idempotently into a separate shadow store,
   and the synthetic outbox is acknowledged. `SIGKILL` occurs after the source commit,
   after the shadow commit but before the outbox acknowledgement, and after the
   acknowledgement.
4. **Legacy synthetic burst comparison**: several eligible events are published in a
   fixture workspace, the existing non-LLM Go worker drains them, and the existing Python
   wake-file reader reads the single-slot wake file. The report compares declared IDs,
   snapshot candidates, and the single observed wake ID.

Everything is synthetic. Source payloads contain distinctive marker strings so tests can
assert those markers do not reach shadow artifacts, reports, or captured worker logs.

## What it is not

- Not a production inbox, router, or exactly-once delivery mechanism.
- Candidate selection is a documented approximation, not an authorization check and not
  proof that a worker would execute an event.
- A snapshot is point-in-time observation, not ongoing delivery or a durable subscription.
- A synthetic outbox acknowledgement is an internal routing simulation, never a task
  acknowledgement.
- It makes no claim about identity, expiry, budgets, retention, downstream effects,
  production incident rates, or production coverage.
- The legacy single-slot difference in this fixture is an observation about this fixture,
  not a production incident rate.
- It does not prove or measure latency or throughput. No performance comparison is made.
- It does not establish ACL or same-UID isolation; the private-directory check is a
  filesystem hygiene check, not a security boundary between users or processes.

## Requirements

- Python 3.11 or newer with the standard library (`sqlite3`, `subprocess`, `argparse`).
- POSIX for the crash simulations (`SIGKILL`). The prototype is implemented and
  validated on Linux; it is not validated on Windows.
- `--mode all` and `--mode legacy` require an existing `agentbus-go-worker` for
  successful verification; it is optional for `observe` and `simulate`. The prototype resolves, in order:
  `AGENTBUS_GO_WORKER`, the repository's `go-core/bin/`, the installed `agentbus`
  package's `bin/<platform>/`, and `PATH`. It records the selected binary path and
  SHA-256 in the report. If none is found, the legacy comparison uses a clearly labeled
  simulated single-slot wake fallback.
- No model runner, model adapter, network call, or production migration is used.

The repository's focused tests use whatever Python environment already has `pytest` and
this checkout on `PYTHONPATH`. On the development host used for this prototype:

```bash
cd <repository-root>
PYTHONPATH=src python3 -m pytest tests/test_inbox_shadow_*.py -q
```

## Run

The command accepts observation configuration only. There is no option for a live source
database, destination database, workspace, output database, or wake path.

```bash
cd <repository-root>
PYTHONPATH=.:src python3 -m experiments.inbox_shadow \
  --mode all \
  --recipient codex_probe \
  --allow-sender agy_probe \
  --allow-sender factory_probe \
  --start-id 100 \
  --end-id 200 \
  --keep
```

Modes:

| `--mode` | Runs |
| --- | --- |
| `all` | snapshot, both simulations, legacy comparison |
| `observe` | snapshot only |
| `simulate` | same-store and split-store simulations |
| `legacy` | legacy synthetic burst comparison |

Bounds are explicit: `start_id` is exclusive, `end_id` is inclusive. Invalid bounds,
invalid recipients, empty senders, broadcast/list destinations, and out-of-range page
settings fail closed before a fixture is created.

`--page-size` and `--max-pages` bound the snapshot scan. A run that reaches the page limit
is reported as incomplete with a nonzero exit code. The requested configuration
controls the reported observation. Separately, the reference fixture is checked against
its independent manifest using its own documented reference configuration; that reference
check is not an oracle for arbitrary requested filters.

`--keep` retains the private fixture. Without it, a complete fixture is removed before the
report is emitted so the result is recorded; an incomplete fixture is retained. The report
records `fixture.retained`, the private root path, and any `fixture.cleanup_error` (which
also makes the run incomplete).

Recursive cleanup is bound to the root inode and ownership marker captured by
the creating process, not a directory-name prefix or `0700` permissions alone.
Retained fixtures are not eligible for automatic cleanup by a later process.
Crash children validate the factory-recorded run, directory and database
identities, fixed database names, and readiness-path containment before opening
either store. SQLite opens use read-write, no-create mode. These checks prevent
accidental writes to compatible non-fixture databases; the manifests are not
authenticated protection against their own filesystem owner.

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | requested checks completed and verified |
| `2` | invalid configuration; JSON error report |
| `3` | incomplete observation, failed verification, or error within a check scope; inspect `errors` and checks |
| `4` | runtime or fixture-safety error before check scopes can report, such as failure creating the private root |

JSON goes to stdout. Step names go to stderr. Reports contain identifiers, counts, reason
codes, check results, and limitations, never synthetic event payloads.

## Snapshot semantics

The observer:

1. Opens the source with a read-only SQLite URI and `PRAGMA query_only=ON`.
2. Starts a deferred transaction, then performs the first read. That read pins the
   snapshot.
3. Records `MAX(event_id)` visible in that snapshot as `captured_max_event_id`.
4. Scans `(start_id, min(end_id, captured_max_event_id)]` with keyset pages ordered by
   event ID.
5. Rolls back/closes the read transaction without writing source rows or status.

`complete: true` means only the retained rows in that exact snapshot were scanned under
the declared filter and bounds. It does not imply historical completeness, later
visibility transitions, or that every event was routed or acted upon.

Noncontiguous event IDs are not treated as retention gaps. Out-of-bounds IDs are not
scanned. A stable ID cursor cannot see a row that was `PENDING_APPROVAL` when its ID was
scanned and became `PUBLISHED` afterwards. The `transition_probe` section demonstrates
this: the first snapshot excludes the row and reports it as pending at the snapshot;
a later snapshot sees it as a candidate after the synthetic approval. The later approval
is explicitly outside the first result.

The transition probe intentionally changes one **synthetic fixture** row from pending to
published on a separate connection so the snapshot behavior can be observed. This is not
the observer, which stays read-only, and it never occurs on a live store.

## Candidate filter

Within the pinned snapshot, a candidate row must be:

- topic exactly `okf/handoff`;
- status `PUBLISHED`;
- `payload` valid JSON and a JSON object;
- `payload.from`, `payload.to`, and `payload.summary` non-empty strings;
- `payload.to` exactly the configured recipient, not `*`/`all`/`swarm` and not a comma
  list;
- `payload.from` exactly on the sender allowlist;
- not a synthetic resume payload (a JSON object under `payload.resume`);
- summary not starting with a structural ops-noise prefix (`RUNNER_ACK`, `RUNNER_ERROR`,
  `RUNNER_SUSPEND`, `NO-OP`, `TERMINAL_IDLE`, `CHAIN_BREAK`, `SUPPRESS ACK`).

Excluded rows are counted under one bounded reason key. The fixture manifest declares the
expected candidate IDs and reason counts independently; the comparison does not call the
observer's classifier to build its expectations.

This predicate approximates observed v0.29.0 worker/runner conventions. It is not the
production filter, an authorization decision, or a claim about task execution.

## Crash simulations

The simulations use one source store for the same-store case and separate source and
shadow stores for the split-store case. They never attach to a real workspace, live bus,
or operator-supplied database.

Boundaries exercised with a real child process killed by `SIGKILL`:

| Mode | Boundary | Expected state at kill |
| --- | --- | --- |
| same-store | `pre_commit` | source row and shadow row absent after rollback |
| same-store | `post_commit` | source row and shadow row committed |
| same-store | `post_commit_reopen` | a second committed event confirms resume preserves earlier keys |
| split-store | `post_source_commit` | source event and pending outbox row; shadow row absent |
| split-store | `post_shadow_commit_pre_source_ack` | shadow row committed; outbox still pending |
| split-store | `post_ack` | shadow row committed; synthetic outbox acknowledged |

After each kill, the parent reopens the stores, runs the resume path twice, and checks
that the second pass makes no change. Final checks compare observed keys with the
manifest: committed keys appear once, rolled-back keys are absent, and no pending
synthetic outbox key is skipped. A duplicate routing test exercises idempotent insertion.

The internal outbox acknowledgement is marked in the report as
`scope: internal_synthetic_routing_only` and `is_task_acknowledgement: false`.

## Legacy burst comparison

The fixture publishes three eligible events to `codex_probe` plus one event for another
recipient. The existing Go worker performs one drain. Its cursor advances through all
rows, and the legacy wake file holds one slot. The existing Python reader reads that slot.
The report shows:

- declared candidate IDs from the independent manifest;
- snapshot candidate IDs;
- the single ID observed in the legacy wake file and reader;
- IDs not present in that single slot;
- the worker binary SHA-256, matched count, cursor, and spawn record.

If the worker is unavailable, the report labels the result
`simulated_single_slot_fallback`, and the report's worker section says it was not invoked.
The reader is still exercised against the simulated wake file, but legacy verification
is incomplete and modes `legacy` and `all` return exit code 3.

No model runner or network subprocess is started. The only subprocess in the legacy
comparison is the non-LLM Go worker. Tests inspect the spawned argv and require the
fixture as its working directory.

## Data minimization and paths

- The private run root is created with mode `0700`; the prototype rejects WSL/Windows
  bridge mounts and preexisting stores.
- SQLite databases and sidecars are forced to `0600` after fixture creation and after each
  killed child.
- The shadow table has exactly: `event_id`, `recipient`, `status`, `reason`, `checkpoint`,
  `observed_at`.
- The split-store shadow database can be scanned byte-for-byte; synthetic payload markers
  must be absent.
- The same-store simulation shares one database between source and shadow by design, so
  synthetic source payloads necessarily exist in that database. Its **shadow table** is
  still identifier-only, and tests assert markers are absent from shadow row values.
- A read-only snapshot can affect SQLite auxiliary shared-memory files. Tests compare
  source rows/status, not WAL/SHM byte identity.
- Source/destination aliasing and hard links are rejected. Symlinked store paths are
  rejected.

## Focused tests

```bash
cd <repository-root>
PYTHONPATH=src python3 -m pytest tests/test_inbox_shadow_observer.py tests/test_inbox_shadow_simulation.py tests/test_inbox_shadow_legacy.py tests/test_inbox_shadow_cli.py -q
```

The tests cover independent manifest equality, bounds and noncontiguous IDs, pending to
published approval after the snapshot, concurrent insertion outside the pinned snapshot,
invalid configuration, source unavailability, malformed schema, page-limit incompleteness,
duplicate routing, real SIGKILL/reopen boundaries, unwritable destinations, symlink and
hard-link rejection, private permissions, marker absence, and the legacy comparison.

## Known limitations and open risks

- This is synthetic SQLite behavior. It does not measure production incident rates,
  throughput, latency, or recovery time.
- The split-store simulation is not a distributed transaction. It demonstrates
  idempotent repair across two databases; a crash between commits leaves a state that
  must be reconciled by a real design.
- The same-store simulation proves only same-database transaction atomicity for the
  synthetic rows.
- The candidate predicate is an approximation and may differ from any future production
  eligibility policy, including identity, expiry, budget, approval, or authorization
  rules.
- A real prospective observer still needs an authoritative transition mechanism,
  access-control design, retention policy, reconciliation against independent evidence,
  and explicit approval.
- The prototype does not establish cross-user filesystem isolation, ACLs, or security
  against a same-UID process.
- The worker binary is resolved from the local environment. Its reported SHA-256
  records the file digest before execution; it does not prove the file remained unchanged or attest the build.
- The release freeze remains. Production inbox implementation and wake retirement are
  separate decisions.
