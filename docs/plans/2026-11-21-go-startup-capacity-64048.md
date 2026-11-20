# Go startup and bounded inbox capacity, assignment 64048

Repository: `projects/agentbus-factory-go-startup-64040`.
Branch: `factory/go-startup-64040`.
Base: `7d26697dee627193625b81b5a43e13569edb06be`.

This is implementation/development-check evidence, not independent certification.
No delegation, release, push, merge, tag, live runtime/configuration change,
identity/cursor reset, or permission widening was performed.

## Sources and dispositions

- Mission:
  `/initiatives/agentbus/missions/mission_factory_7d26697_go_startup_20261121.md`,
  dispatched in Event 64048.
- Independent red evidence: `/tmp/agentbus-7d26697-independent-go.log`.
- Retained review:
  `/.agentbus/reviews/coderabbit-0ccee7e-63968.log`, ordinal 30.
- Prior claim/evidence/backlog ledger:
  [assignment 64006](2026-11-20-restore-timeout-64006.md).
  That historical ledger is preserved, not rewritten.

### Go startup: obsolete refusal assertion, not a reproduced unsafe write

The original full uncached race command, explicitly enabling the optional Python
integration, reproduces both MEMORY/OFF red subtests on the clean base:
`/tmp/agentbus-64048-go-base.log`.

`initSchema` already switches the particular stale connection from MEMORY/OFF to
DELETE before `BEGIN IMMEDIATE`. This happens even when capture was absent at
configuration and installed by Python before migration. Therefore requiring a
`reopen` error rejects safe startup. No production Go change is needed for this
reported interleaving. The earlier 64006 Go evidence did **not** establish that
the optional cross-runtime test was enabled; it is not proof of that scenario.

The replacement test retains the original name and configuration boundary, but
now checks the security/transactional contract rather than merely accepting nil:

- The stale connection demonstrably remains MEMORY/OFF after the actual Python
  installer commits. A separate durable connection creates retained test data.
- The original Go driver's connection is inspected before writer reservation and
  every migration Exec, including COMMIT: journal DELETE, synchronous EXTRA.
- A second actual Python installer must receive SQLITE_BUSY/SQLITE_LOCKED while
  the migration owns its writer reservation, then succeed after it returns.
- A missing index and schema version 20 migrate together. An actual aborting
  SQLite trigger or a real shared reader blocking COMMIT causes both changes to
  roll back, preserves the previous schema, and propagates the specific error.
- Existing capture schema/triggers, receipt body/digest/state, route metadata,
  event hash/body, identity nonce/high-water, ledger metadata and counters remain
  unchanged. Integrity is checked, and real Open/Publish retain the unsigned
  capture gate after reopening.
- A denied CREATE TRIGGER in the actual Python installer rolls back its partial
  installation. Subsequent Go startup still uses durable migration, completes
  its index/version changes, and permits the capture-free requested mode only
  afterward. Retrying installation succeeds.

New non-optional negative cases cover both unsafe modes and three failures:
an injected journal-switch error must propagate unchanged without any startup
Exec, an actual in-memory SQLite database returning an unchanged unsafe mode must
refuse before reservation, and a real competing writer must return SQLITE_BUSY
before schema writes. Schema/version remain unchanged, and transaction cleanup
is verified. Existing unsafe-publisher refusal, startup reservation, failed
unique-index migration, WAL-with-active-reader, DSN and runtime tests remain.

The first attempt to model an unchanged journal response using a preexisting
file transaction was invalid: this SQLite runtime switched mode, then rejected
the nested BEGIN. That fixture was replaced with a real in-memory database that
cannot select DELETE. The red iteration is retained in
`/tmp/agentbus-64048-go-focused.log`; it is not counted as clean evidence.

### Review ordinal 30: valid, implemented

The base counts all active rows without a matching recipient/active-state index.
New tests through `enqueue`, before the product change, produce 14 red cases and
2 green controls: `/tmp/agentbus-64048-capacity-base.log`. At 30,000 same-recipient
terminal rows, 30,000 other-recipient active rows and 30,000 same-recipient active
rows, a rejected delivery consumes 465,040 VM steps, even at depth 1.

Initialization now installs a partial `task_active(recipient)` index with the
exact `status IN ('READY','CLAIMED')` predicate. It is additive for new and
existing v4 databases, runs transactionally, propagates creation errors, and is
not rebuilt on later opens. Older supported schema migrations also reach this
installation path; no schema-version or state rewrite is required.

Capacity counts a limited indexed subquery, stopping at `max_depth`. Reservation
and insertion remain in the same existing writer transaction. Replay/conflict
handling, terminal/control exemption and all status/fence/owner semantics remain
unchanged. Previously accepted Python integer limits beyond SQLite's signed
integer range remain accepted, with only the SQL LIMIT bound saturated.

Final measurements, all from the shipped implementation in a fresh pytest
process, are in `/tmp/agentbus-64048-capacity-verified.log`:

| Scenario | 2,000 history | 30,000 history |
|---|---:|---:|
| Accepted enqueue, depth 1 | 233 VM steps | 233 VM steps |
| Accepted enqueue, 999 active, depth 1,000 | 9,223 | 9,223 |
| Rejected enqueue, 30,000 active, depth 1 | 61 | 61 |
| Rejected enqueue, 30,000 active, depth 1,000 | 9,052 | 9,052 |
| Default router, room below depth 100, source + inbox | 2,142 | 2,142 |
| Default router, full at depth 100, source + inbox | 2,657 | 2,657 |
| First existing-v4 index build, all DONE | 8,478 | 120,478 |
| First build, plus 30,000 same-recipient active and history-sized unrelated active | 375,478 | 795,478 |
| Reopen after index build | 399 | 399 |

At 30,000 completed rows the first upgrade took 0.137277s. The heaviest first
upgrade, with 90,000 total rows, took 0.697508s; subsequent open took 0.004691s.
Maximum measured enqueue time was 0.023382s; default-router time 0.093685s.
These are host observations, not new latency guarantees. Work is
bounded by the configured admission limit, not a new global maximum; the default
remains 100 and no existing limit or test gate was relaxed. First index creation
is necessarily linear in retained rows and is separately accounted above.

## Reproduction commands

Runtime: Linux/WSL, Go 1.26.8, Python 3.12.3, patched Python SQLite 3.51.3.
The Go runtime uses its existing bundled modernc SQLite and existing runtime
safety test. No dependency upgrade or unsafe SQLite override is used.

```bash
cd /home/oni/okf_agent_workspace/projects/agentbus-factory-go-startup-64040
export LD_LIBRARY_PATH=/tmp/agentbus-63678-sqlite3513
export PYTHONPATH="$PWD/src"
export AGENTBUS_INBOX_TEST_PYTHON=/home/oni/okf_agent_workspace/projects/agentbus-factory-coderabbit-63673/.venv-safe/bin/python

/usr/bin/python3 -m pytest -q -s tests/test_inbox_capacity.py
# /tmp/agentbus-64048-capacity-verified.log

/usr/bin/python3 -m pytest -q \
  tests/test_task_inbox.py tests/test_task_outbox.py tests/test_task_backup.py \
  tests/test_restore_lock.py tests/test_task_broker.py \
  tests/test_durable_inbox_chaos.py tests/test_task_soak.py \
  tests/test_historical_integrity_review.py tests/test_restore_routing_review.py \
  tests/test_restore_timeout_mission.py tests/test_windows_restore_gate.py
# /tmp/agentbus-64048-python-regression.log

ruff check .
git diff --check

cd /home/oni/okf_agent_workspace/projects/agentbus-factory-go-startup-64040/go-core
/home/oni/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.8.linux-amd64/bin/go test -race -count=1 -v ./...
# /tmp/agentbus-64048-go-shipped.log
```

Final outcomes:

| Selection | Observed result |
|---|---|
| Capacity, migration and default-route checks | 25 passed in 29.25s |
| Existing Python regression selection | 485 passed, 2 skipped, 3 subtests passed in 522.55s |
| Full uncached Go race, Python integration enabled | All packages green, store 33.743s, no skips |
| Ruff and whitespace | Clean |

Both skips are existing native-Windows-only lock/cleanup checks on Linux.
No full-repository Python suite, native Windows/macOS run, or CodeRabbit review
was performed by this implementer; these remain independent-owner gates.

The 25 capacity cases and the Go journal-error/failed-installer cases are new.
The existing cross-runtime startup test is substantially strengthened.
The other Python selections and Go tests pre-existed this assignment.

## Retained limitations and gates

All prior historical review findings and their existing dispositions remain,
except the specifically verified capacity claim above. Owner-only initialization,
restore and router locks, timeout fencing and identity/cursor state are unchanged.
The unresolved historical lease-clock cause, pre-ACK reconciliation policy,
automatic foreign rebinding, live nested-domain migration, legacy identity and
telemetry reconciliation, npm advisory/Node compatibility issues, native macOS
proof and native Windows restore durability are not claimed fixed.

The evidence checks journal/sync configuration, transactional rollback,
cross-process lock interference and existing process-crash regressions. It does
not emulate physical power removal or certify native Windows/macOS durability.
The optional integration remains opt-in by its existing environment variable,
but is explicitly enabled in this assignment's full Go runs, with no integration
skip accepted as evidence.

Independent combined-head tests and a fresh immutable-head CodeRabbit review
remain Codex/Agy gates. RELEASE, MERGE and native restore durability holds remain
active. Coordination status/log projection is requested through the completion
handoff, leaving other agents' dirty coordination work untouched.
