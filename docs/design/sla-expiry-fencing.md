# SLA expiry fencing: verified inventory and fail-closed design

Status: design and inventory only. Nothing in this document makes workspace-wide SLA expiry safe. The product decision is that source SLA expiry is **HELD** everywhere, because the three preconditions for safe expiry (a complete inbox inventory, fencing of every writer, and rollback-proof restore provenance) cannot be established by a same-UID local SQLite tool.

All `file:line` references were checked against commit `7e1842b` (branch `factory/sla-end-to-end-20261222`). Paths are relative to the repository root. Line numbers point at the `def` line or at the exact statement named.

## Contents

1. Expiry routes that reach the source timeout writer
2. Inbox operations: admit, claim, start, renew, complete, reclaim, restore, redrive
3. Fail-closed contract
4. Resolved questions, with code evidence and probes
5. Schedule mapping: prototype schedules to production regressions
6. Unimplemented sidecar/shard arbitration protocol, trusted-deployment preconditions and residuals
7. Appendix: probe commands and outputs

---

## 1. Expiry routes that reach the source timeout writer

### 1.1 The writer

`EventStore.expire_sla_breaches` (`src/agentbus/store.py:979`) is the only code that turns a source event `PUBLISHED -> TIMEOUT_FAILED` and publishes the SLA dead letter.

| Step | Location | Behavior |
| --- | --- | --- |
| Signature | `store.py:979-982` | `expire_sla_breaches(*, _defer_notice_errors=False, inbox_event_id=None, _inbox_eligible=None, _inbox_fence=None, _deferred_out=None) -> list[int]` |
| Candidate select | `store.py:985-992` | `status='PUBLISHED' AND sla_cleared=0 AND sla_deadline IS NOT NULL AND sla_deadline < now`, optional `AND event_id=?` when targeted, ordered by `event_id`. Plain read on the store connection; no writer yet. |
| Eligibility callback | `store.py:995-998` | `_inbox_eligible(event_id)` false means skip and add to `_deferred_out`. |
| `transition()` | `store.py:1010-1028` | Runs inside publish's writer. Enters `_inbox_fence(event_id)` first (`1012-1019`), which takes the inbox writer; then `UPDATE events SET status='TIMEOUT_FAILED' ... WHERE status='PUBLISHED' AND sla_cleared=0 AND deadline elapsed` (`1020-1025`). Rowcount other than 1 raises `_NoLongerExpired`. |
| Dead-letter payload | `store.py:1035-1046` | `{"reason": "SLA_BREACH", "original_event_id": id, "original_event": {...}, "summary": "..."}`, validated by `validate_payload`. |
| Publish | `store.py:1047-1058` | `publish(topic='okf/dead-letter', producer_id='agentbus', causation_id=event_id, skip_intercept=True, skip_rbac=True, _before_insert=transition, _after_transaction=release_fence)`. |
| Error handling | `store.py:1059-1070` | `_NoLongerExpired` skips. `(sqlite3.DatabaseError, RetryExhaustedError, DurableJournalRequiredError, IdentityError)` is re-raised when `_defer_notice_errors=False`; otherwise it logs `SLA notice remains pending for event %s (%s)` and continues. |

Inside `publish` (`store.py:1122`): `BEGIN IMMEDIATE` at `store.py:1321`, `_require_durable_capture` at `1325`, `_before_insert()` at `1326-1329`, `_clear_sla(causation_id)` at `1330-1331` (body at `store.py:1074-1091`), event `INSERT` ending at `1399`, hash `UPDATE` at `1406-1409`, `COMMIT` at `1433`. An `sqlite3.IntegrityError` rolls back at `1435-1446` and is re-raised at `1461` unless a concurrent idempotency winner exists (the dead letter has no idempotency key, so it is always re-raised). The retry wrapper only retries lock/busy errors (`src/agentbus/retry.py:150-158`), so a trigger abort is not retried.

Lock order of the writer today: source writer (`BEGIN IMMEDIATE`, `store.py:1321`) then inbox writer (`_inbox_fence` -> `TaskInbox.sla_expiry_fence`, `BEGIN IMMEDIATE` at `src/agentbus/task_inbox.py:628`), all under the process's shared restore lifetime lock (`SourceLifetime`, `src/agentbus/source_connection.py:27-39`).

### 1.2 Routes

| # | Route | Entry (file:line) | Call into the writer (file:line) | Parameters | Inbox veto today |
| --- | --- | --- | --- | --- | --- |
| R1 | Direct store call | any `EventStore` user | `store.py:979` | caller-chosen | Only if the caller passes callbacks |
| R2 | `EventStore.poll` | `store.py:1692` | `store.py:1694-1695` (after `expire_pending` at `1693`) | `_defer_notice_errors=True`, caller's `_inbox_eligible`/`_inbox_fence` | Only if the caller passes callbacks |
| R3 | CLI `agentbus poll` | `src/agentbus/cli.py:969` | `cli.py:982` -> R2 | defer, no callbacks | None |
| R4 | MCP `agentbus_poll` | `src/agentbus/server.py:254` | `server.py:262` -> R2 | defer, no callbacks | None |
| R5 | Broker `poll` RPC | `src/agentbus/broker/server.py:219` | `broker/server.py:222-228` -> R2, under `_sla_completion_lock` (`221`) | defer, broker's single inbox callbacks when configured | Broker's configured inbox only |
| R6 | devex `poll_events_snapshot` | `src/agentbus/devex.py:516` | `devex.py:527` -> R2 | defer, no callbacks | None |
| R7 | doctor `check_isolated_publish_poll` | `src/agentbus/doctor.py:497` | `doctor.py:508` -> R2 | defer, no callbacks; runs in a `TemporaryDirectory` (`doctor.py:501`), not the user workspace | n/a |
| R8 | Jupyter `_poll_store` | `src/agentbus/jupyter/client.py:88` | `jupyter/client.py:93` -> R2 | defer, no callbacks | None |
| R9 | Runner wait tick | `src/agentbus/runner/wait_tick.py:592` (`tick_waits`, callbacks `601-602`) | `wait_tick.py:701` -> R2 | defer; callbacks forwarded when given (`697-700`) | Depends on caller: legacy `run_once` passes none (`src/agentbus/runner/loop.py:1387`); inbox runner passes its own inbox (`loop.py:1541-1542`) or uses broker `tick_waits` (`loop.py:1536`) |
| R10 | Broker `tick_waits` RPC | `broker/server.py:138-149` | `wait_tick.tick_waits` -> R9, under `_store_lock` then `_sla_completion_lock` (`146`) | broker inbox callbacks when configured | Broker's configured inbox only |
| R11 | `review_pending` | `store.py:1766` | `store.py:1768` | `_defer_notice_errors=True`, no callbacks | None |
| R12 | CLI `agentbus review` | `cli.py:3103` | `cli.py:3107` -> R11 | | None |
| R13 | MCP `agentbus_review` | `server.py:283` | `server.py:289` -> R11 | | None |
| R14 | `list_active_slas` | `store.py:2078` | `store.py:2079` | **`_defer_notice_errors=False`**, no callbacks | None |
| R15 | CLI `agentbus sla list` | `cli.py:1108` | `cli.py:1113` -> R14 | | None |
| R16 | Distill preflight `_collect` | `src/agentbus/distill.py:735` | `distill.py:742` (only when `maintain`, `740`) | `_defer_notice_errors=False`, no callbacks | None |
| R17 | `distill_workspace` / CLI `distill` | `distill.py:869`, `cli.py:2388` | `distill.py:911` sets `maintain=not (stdout or dry_run)` -> R16 | | None |
| R18 | Broker `expire_sla_breaches` RPC, untargeted | `broker/server.py:293` | `broker/server.py:304` (no inbox configured) or `305-308` (with callbacks), under `_sla_completion_lock` (`301`) | caller's `defer_notice_errors` | Broker's configured inbox only; none when no inbox |
| R19 | Broker `expire_sla_breaches` RPC, targeted | `broker/server.py:309-319` (caller must hold a CLAIMED task for the event in the broker inbox) | `broker/server.py:320-323` | `inbox_event_id`, `_inbox_fence(..., allow_claimed=True)` | Broker's configured inbox only |
| R20 | Broker client relay | `src/agentbus/client.py:372-379` | RPC R18/R19 (`client.py:376`); requires a list result (`378`) | | as R18/R19 |
| R21 | Runner `_sla_expiry_result` | `loop.py:661` | targeted `loop.py:670` (inbox mode), untargeted `loop.py:672` | `_defer_notice_errors=True`, no callbacks (the store may be the broker client, then R18/R19) | None when direct |
| R22 | Runner callers of R21 | `_final_start_gate` `loop.py:539` (calls at `564, 581, 599, 618`); `process_envelope` `loop.py:693` (calls at `797, 837, 912, 919, 925`) | -> R21 | | |

Non-routes, checked: `EventStore.poll_all` (`store.py:1737`) does not expire. The TUI is read-only (`src/agentbus/tui.py:154`, `174`). The broker client does not support `review_pending` (`client.py:396-397`) or `list_active_slas` (`client.py:405-406`). CLI `sla clear` (`cli.py:1123`, `_clear_sla` at `cli.py:1128`) and causation replies (`store.py:1330-1331`) clear an SLA; they never time it out. `rg` for `expire_sla_breaches` and `TIMEOUT_FAILED` in `go-core/` and `packages/` returns no hits.

Runner consumers of the result: `sla_pending` sets `retry = True` (`loop.py:1880-1881`); `sla_expired` counts as a terminal result for completion (`loop.py:1923-1926`); a source already `TIMEOUT_FAILED` short-circuits `process_envelope` (`loop.py:756-771`, `907-908`).

Related refusals that read the deadline but do not write the source: `task unstick` (`cli.py:1887`) opens the source under `source_operation` (`cli.py:1904`), then the inbox (`1907`), and refuses redrive when `_source_expiry` reports an elapsed deadline (`cli.py:1927-1934`).

---

## 2. Inbox operations

### 2.1 Identity, locks and visibility

- **Task identity:** `task_inbox.task_id INTEGER PRIMARY KEY AUTOINCREMENT` with `UNIQUE(event_id, recipient)` (`task_inbox.py:482-495`). A claim generation is the tuple `(task_id, owner, fence, event_id, recipient)` plus the inbox path (`claim.inbox_path == str(self.path)`). Every mutator re-checks the full tuple with `status='CLAIMED'` in the `UPDATE ... WHERE` (for example `renew` at `task_inbox.py:1344-1347`, `complete` at `1439-1442`).
- **Inbox writer:** `TaskInbox._write` (`task_inbox.py:634`) runs each operation in `BEGIN IMMEDIATE` (`655`) with a busy timeout from `AGENTBUS_INBOX_WRITE_TIMEOUT` (default 10 s).
- **Source reads from the inbox:** `_source_expiry` (`task_inbox.py:1227-1286`) opens `events.db` read-only with `timeout=0` (`1238`) while holding the inbox writer. A busy or damaged source aborts the claim rather than blocking, which avoids inversion with source-first writers.
- **Lock order (today):** shared restore lifetime lock (`src/agentbus/restore_lock.py:160`, startup variant `226`) -> source writer -> inbox writer. Routing (`task_outbox`) and expiry follow source -> inbox. The inbox claim path holds the inbox writer and only does a non-blocking read-only source read.
- **Poll barrier (visibility ordering):** `poll` stops the ordered page at the first row that is overdue, uncleared and authoritative, sets `has_more=False`, and returns `visibility_barrier=<event_id>` (`store.py:1718-1735`). `tick_waits` turns a barrier into a per-topic cursor ceiling `barrier-1` (`wait_tick.py:706-710`) and treats a failed poll as `cursor_blocked` (`702-705`).
- **Migration states (inbox):** `PRAGMA user_version` 0..8 (`task_inbox.py:344-346`). v0 with tables is refused as unversioned (`347-355`). v1/v2 rebuild `task_inbox` to change its CHECK constraint (`411` onward, new table at `422-433`); v3 rebuilds `task_audit`; v4-v6 add `delivered`, `target_runner` (`400-406`); v7 adds `pending_sla_reconcile` and backfills it from audit (`396-398`); v8 adds `delivery_target_runner` (`529-540`).
- **Broker:** one configured inbox per broker (`broker/server.py:72`). Thread locks `_store_lock` (RLock) and `_sla_completion_lock` (`broker/server.py:87-88`). Completion, defer and quarantine take `_sla_completion_lock` non-blocking and fail with `broker_store_busy` if expiry holds it (`broker/server.py:153-159`).

### 2.2 Operation table

| Operation | Location | Identity keys | Transaction / lock order | SLA interaction today | Crash recovery |
| --- | --- | --- | --- | --- | --- |
| Open / migrate inbox | `TaskInbox.__init__` `task_inbox.py:197`, `_initialize` `313` | path; `user_version` | startup restore lock (`restore_lock.py:226`), then inbox `BEGIN IMMEDIATE` migration | none | Migration is one transaction; a crash leaves the previous version |
| Admit (`enqueue`) | `task_inbox.py:692` (insert `799-803`, terminal update `772-777`) | `(event_id, recipient)` unique | inbox writer | envelope may carry `sla_deadline_ms`/`expires_at_ms` | Atomic insert; duplicate is idempotent |
| Admit via capture/route | `task_outbox.install_capture` `src/agentbus/task_outbox.py:334` (under `event_store_initialization_lock`, `363`), `_install_capture_locked` `398` (`BEGIN IMMEDIATE` `414`); `route_pending` `763`, `_route_pending_locked` `1115` | `(event_id, recipient)`, destination binding `(event_id, recipient, inbox_path)` | source `BEGIN IMMEDIATE` then inbox writes | `_source_timed_out` (`task_outbox.py:719`) decides from committed source `TIMEOUT_FAILED`; mirror triggers `_ensure_terminal_capture` (`170`, created at `188`) react to a committed status change | Source outbox row is the durable intent; re-route on next pass. Not wired by default (experimental) |
| Claim | `TaskInbox.claim` `task_inbox.py:934`; broker `TaskBroker.claim` `src/agentbus/task_broker.py:48` (`_deliver=False` then `_deliver_claim`) | task_id, new `fence=fence+1`, owner, lease | inbox writer; non-blocking ro source read inside | Cancels READY work as `CANCELLED` + audit `claim_timeout_cancelled` (`1090-1092`) when the envelope status is `TIMEOUT_FAILED`, an envelope `sla_deadline_ms`/`expires_at_ms` is due (`1000-1004`, `1012-1016`, `1077-1081`), or `_source_expiry` reports terminal or an elapsed uncleared deadline (`1007`, `1022`, `1075`, `1083`, `1024-1027`); `pending_sla_reconcile` suppresses deadline-only cancel for the reconciling runner (`1028-1033`) | Claim is one transaction (`UPDATE ... status='CLAIMED'` `1097-1104`) |
| Deliver / retract grant | `_deliver_claim` `task_inbox.py:1126`; `retract_undelivered_grant` `1202` | claim tuple | inbox writer | none | Undelivered grants are retracted or requeued as `undelivered` |
| Start (prestart marker) | `record_prestart_safe` `task_inbox.py:1413`; `record_checkpoint_owner` `1381` | claim tuple, `target_runner` | inbox writer | runner calls `_final_start_gate` (`loop.py:539`) which calls R21 | Audit rows are durable; checkpoint pins `target_runner` |
| Renew | `task_inbox.py:1333`; broker `task_broker.py:122` | claim tuple, `lease_until_ms > now` | inbox writer only | Blocked when an expiry route holds the inbox fence (base: renewal window consumed, repro I5) | Lease lapses; reclaim path below |
| Complete | `task_inbox.py:1431`; broker `task_broker.py:153` | claim tuple | inbox writer | broker takes `_sla_completion_lock` non-blocking | `DONE` is durable; late completion accepted until the generation is revoked |
| Defer retry | `task_inbox.py:1355`; broker `task_broker.py:134` | claim tuple | inbox writer | sets `pending_sla_reconcile` for non-checkpointed retries (`1368`) | Back to READY with `fence+1` |
| Reclaim expired | `list_expired` `task_inbox.py:1313`; `requeue_expired` `1458`; `quarantine_expired` `1523`; `quarantine_claim` `1496` | claim tuple; unknown outcome | inbox writer | none | Expired CLAIMED becomes READY (unknown outcome) or QUARANTINE |
| Redrive | `redrive_quarantined` `task_inbox.py:1565` (`_source_expiry` `1596`, refusal `1597`); CLI `task unstick` `cli.py:1887` | task_id | source op (CLI) then inbox writer | refuses on elapsed source deadline | Single transaction |
| Source timeout cancel | `cancel_source_timeout` `task_inbox.py:1288`; `sla_expiry_eligible` `612-623`; `sla_expiry_fence` `625-632` | `(event_id, recipient)` | inbox writer (fence held across source commit) | used by expiry callbacks | Fence released after the source transaction (`_after_transaction`) |
| Outbox redrive / discard / adopt | `task_outbox.py:1603`, `1658`, `1691` (`_adopt_open_inbox` `1715`) | `(event_id, recipient)` | source `BEGIN IMMEDIATE` then inbox | adoption and redrive consult source timeout state | Source quarantine row is the durable intent |
| Backup | `backup_paired_databases` `src/agentbus/task_backup.py:492` | manifest v2 with generation UUID and epochs (`validate_paired_backup` `283`, `_epochs` `260`) | shared restore lock, SQLite `backup()` | none | Staged then `os.replace` (`task_backup.py:604`) |
| Restore | `restore_paired_databases` `task_backup.py:1582` | journal states INITIALIZED -> ROLLBACK_STAGING -> ROLLBACK_DURABLE -> RESTORE_STAGED -> SWAPPING -> SWAPPED -> CLEANUP | exclusive restore lock; `os.replace` of staged files over live paths (`1662`), canonical events via `_materialize_canonical_events` (`682`, `os.replace` `702`) | Restored CLAIMED -> READY or QUARANTINE (`_prepare_restored_inbox` `193`); live completions carried as `task_restore_completions` (`_reconcile_live_completions` `1006`); live sequence and fences (`_preserve_live_inbox_sequence` `1087`); live event sequence/nonces only (`_preserve_live_event_state` `979`) | `recover_interrupted_restore` (`task_backup.py:1960`) resumes or rolls back from the journal at startup |
| Prune | `prune_terminal_tasks` `task_backup.py:1843` | cutoff | restore lock | deletes `inbox_outbox_sla_cleared` receipts with their events | Journaled like restore |

Envelope fields `sla_deadline_ms` and `expires_at_ms` are read only at `task_inbox.py:1003`, `1015` and `1080`. No code in `src/`, `go-core/` or `packages/` produces them; only tests set them. See 4.3.

---

## 3. Fail-closed contract

### 3.1 Authority evaluator

`src/agentbus/sla_authority.py` (to be built): `evaluate(conn) -> SlaExpiryDecision(allowed, conditions, authority_generation)`, read-only, never opens a writer, never raises for SQLite errors. In this product it can never return `allowed=True`. `to_dict()` returns `{"state": "HELD"|"ALLOWED", "conditions": [...], "authority_generation": n}`. Only the private hook `_product_preconditions` may be monkeypatched, in-process, by the opt-in test fixture `sla_expiry_test_authorization`. No API, CLI flag, config key, env var or DB value changes the outcome.

### 3.2 Closed condition vocabulary

| Code | Meaning | Source |
| --- | --- | --- |
| `inventory_unattested` | No attested complete inbox inventory. Always present here. | constant (no attestation API) |
| `writer_fence_unenforced` | Old or arbitrary same-UID writers cannot be excluded. | product capability constant |
| `restore_provenance_unverifiable` | Same-inode or out-of-band rollback cannot be detected. | product capability constant |
| `db_fence_missing` | The events.db trigger fence is absent or differs from the expected SQL. | `sqlite_master` read |
| `authority_record_missing` | `sla_expiry_authority` row `id=1` absent (not migrated, read-only open). | table read |
| `authority_unreadable` | Reading authority state raised; fail closed. | exception path |

Conditions are reported sorted. New codes require changing `sla_authority.py` and this document together.

### 3.3 Trigger fence

Stable names:

| Object | Definition |
| --- | --- |
| `sla_timeout_authorizations` | `(event_id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL, created_at TEXT NOT NULL)` |
| `agentbus_sla_timeout_status_fence` | `BEFORE UPDATE OF status ON events WHEN NEW.status='TIMEOUT_FAILED' AND OLD.status IS NOT 'TIMEOUT_FAILED' AND NOT EXISTS (authorization for NEW.event_id)` -> `RAISE(ABORT,'agentbus_sla_timeout_unauthorized')` |
| `agentbus_sla_timeout_insert_fence` | `BEFORE INSERT ON events WHEN NEW.status='TIMEOUT_FAILED' AND NOT EXISTS (authorization for NEW.event_id)` -> same abort (closes the insert-a-timed-out-row bypass) |
| `agentbus_sla_dead_letter_fence` | `BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' AND (CASE WHEN json_valid(NEW.payload) THEN json_extract(NEW.payload,'$.reason') END)='SLA_BREACH' AND NOT EXISTS (authorization with event_id = NEW.causation_id = payload original_event_id)` -> same abort |
| `sla_expiry_authority` | singleton `id=1`: `schema_version`, `inventory_state` (always `'UNATTESTED'`), `origin` (`'fresh'`/`'migrated'`), `installed_at`. Records state; never grants. |

Exact semantics:

- The triggers fire only on a transition into `TIMEOUT_FAILED`, on inserting a `TIMEOUT_FAILED` row, or on inserting an SLA-breach dead letter. HITL (`PENDING_APPROVAL -> PUBLISHED/REJECTED`), normal publishes, `RETRY_EXHAUSTED` and `WAIT_TIMEOUT` dead letters, hash updates and the Go store are unaffected (probe A, probe B).
- The `json_valid` guard is required. Without it, any later statement that evaluates `json_extract` over a non-JSON payload fails with `malformed JSON`, which would make the fence a denial of service on unrelated inserts. With the guard, a dead letter whose payload is not valid JSON is allowed; such a row is not an SLA dead letter by the stored format (4.4).
- `RAISE(ABORT)` rolls back the whole statement, including side effects of sibling `BEFORE` triggers (probe B), and the existing `task_outbox` mirror triggers never see an unauthorized change.
- **Authorization-row invariant:** the gate inserts the row inside the expiry source transaction (publish's `BEGIN IMMEDIATE`, `store.py:1321`) before the guarded `UPDATE`, keeps it through the dead-letter `INSERT` (ending `store.py:1399`), and deletes it before `COMMIT` (`store.py:1433`). No authorization row survives a commit. Because `publish` today offers only `_before_insert` and `_after_transaction`, the implementation needs a pre-commit step after the dead-letter insert to delete the row; a rollback removes it automatically.
- `install(conn)` runs inside the caller's write transaction on every writable `EventStore` open (alongside `_init_schema`/`_migrate_schema_locked`, `store.py:276-308`, under `event_store_initialization_lock`, `restore_lock.py:37`). It creates missing objects and recreates any trigger whose SQL differs. It must also recreate a dropped `sla_timeout_authorizations` table: with the triggers present and the table dropped, every insert into `events` fails with `no such table: main.sla_timeout_authorizations` (probe A). That is fail-closed for expiry but blocks all publishing until the table is restored.

### 3.4 Gate placement

Before the candidate select at `store.py:985`, before any writer and before `_inbox_eligible`/`_inbox_fence`: evaluate. If HELD, record the decision on the store, add every overdue candidate id to `_deferred_out` when given, and return `[]`. Nothing is written. If allowed (test-only), re-evaluate inside `transition()` on the same connection, insert the authorization row, run the guarded update, publish the dead letter, delete the row, commit. Existing inbox fences remain additional vetoes.

### 3.5 Hold surfaces

"Held" means: source status stays `PUBLISHED`, `sla_cleared` unchanged, zero SLA dead letters, inbox rows unchanged, no claim change, the ordered poll barrier preserved, and the hold reported.

| Surface | Held behavior |
| --- | --- |
| `poll` (R2-R10) | Keep the barrier at the first overdue uncleared row (`store.py:1718-1728`); add `sla_expiry` decision dict when the barrier is caused by a held row. Additive only. |
| `review_pending` (R11-R13) | Return the normal list; never raise for held. |
| `list_active_slas` / `agentbus sla list` (R14-R15) | Return rows plus HELD and conditions; never raise for held. |
| Distill preflight (R16-R17) | Proceed; report hold; never raise for held. |
| Broker RPC (R18-R20) | Evaluate first; return `expired: []`-compatible list plus `sla_expiry` decision; never take `_inbox_sla_fence` or `_sla_completion_lock` for expiry work under HELD. `client.py` relays the decision. |
| Runner (R21-R22) | A held overdue event is neither `sla_expired` nor `sla_pending`. Return or log `sla_held` with conditions and continue ordinary execution; completion and reply clear the SLA. Never cancel, quarantine or complete as timed out because of a held deadline. |
| Wait tick (R9-R10) | No source timeout. A wait's own `WAIT_TIMEOUT` (`wait_tick.py:438-469`) is unchanged. |
| `doctor` / status JSON | Report `sla_expiry: HELD` with conditions. |

### 3.6 Inbox deadline-only rule

`TaskInbox.claim` must not cancel READY work (`claim_timeout_cancelled`, `task_inbox.py:1090-1092`) on an SLA deadline alone (envelope `sla_deadline_ms` or a `_source_expiry` elapsed deadline) unless a read-only `sla_authority.evaluate` of the source returns allowed. It still cancels when the source row is already committed `TIMEOUT_FAILED` (the `terminal OR e.status='TIMEOUT_FAILED'` term at `task_inbox.py:1257`, `1281`) or when the envelope status is `TIMEOUT_FAILED`. An unreadable source counts as held and does not cancel. The same rule applies to `redrive_quarantined` (`1596-1597`), CLI `task unstick` (`cli.py:1927-1934`), `route_pending`, adoption and `cancel_source_timeout`. Non-SLA expiry (`expires_at_ms`, 4.3) keeps current behavior.

### 3.7 Lock-order rule

Unchanged order: shared restore lifetime lock -> source writer -> inbox writer. New rule: under HELD, expiry takes no writer at all (no source `BEGIN IMMEDIATE`, no inbox fence, no broker `_sla_completion_lock`). This removes expiry as a cause of renewal starvation (repro I5). SQLite's single-writer limit for unrelated writers remains a residual (6.4).

---

## 4. Resolved questions

### 4.1 HITL statuses vs TIMEOUT_FAILED

Status constants are `PUBLISHED`, `PENDING_APPROVAL`, `REJECTED`, `TIMEOUT_FAILED` (`store.py:63-66`; `SLA_BREACH_REASON` at `67`). HITL uses only the first three: `approve_event` (`store.py:1928`, writer at `1958`, `UPDATE` at `1970-1972`) moves `PENDING_APPROVAL -> PUBLISHED`; `reject_event` (`store.py:2001`, `UPDATE` at `2028-2030`) sets `REJECTED`; HITL expiry `expire_pending` (`store.py:780`) auto-rejects to `REJECTED`, either through `reject_event` or through `_defer_expired_rejection` (`store.py:833`, `UPDATE ... STATUS_REJECTED` at `861-862`). No HITL path writes `TIMEOUT_FAILED`. Probe B confirms approve and reject succeed with the fence installed.

### 4.2 Is there a second source `TIMEOUT_FAILED` writer?

No. The only `UPDATE events SET status=...TIMEOUT_FAILED` is `store.py:1020-1025`. `task_outbox` only reads committed timeouts (`task_outbox.py:719`) and mirrors them with triggers that react to an already-committed change (`170-193`). `TIMEOUT_FAILED` strings in the inbox are inside envelope JSON (`task_inbox.py:1000`), not `events.status`. Go and JS: no hits (4.5).

### 4.3 Envelope `expires_at_ms` vs SLA

They are distinct concepts, and neither has a producer. The source SLA is `events.sla_deadline` (ISO-8601 TEXT, compared at `store.py:986`), set from `sla_timeout_minutes`. `sla_deadline_ms` and `expires_at_ms` are optional envelope integers that `TaskInbox.claim` treats as cancel conditions (`task_inbox.py:1003`, `1015`, `1080`). `rg` finds no writer in `src/`, `go-core/` or `packages/`; only tests set them (`tests/test_task_inbox.py:1202` and others). Design consequence: `sla_deadline_ms` is an SLA deadline and falls under the deadline-only rule (3.6). `expires_at_ms` is a message TTL with no link to the source SLA and keeps its current cancel behavior.

### 4.4 SLA dead-letter stored format and trigger detection

The dead letter is a normal `events` row: `topic='okf/dead-letter'` (`store.py:61`), `producer_id='agentbus'`, `causation_id=<original event id>` (`store.py:1053`), `status='PUBLISHED'`, `payload` stored as `json.dumps(...)` TEXT (`store.py:1384`). The payload schema enumerates reasons `SLA_BREACH`, `WAIT_TIMEOUT`, `RETRY_EXHAUSTED` (`src/agentbus/schemas.py:27-43`). The trigger detects it with `NEW.topic='okf/dead-letter' AND json_valid(NEW.payload) AND json_extract(NEW.payload,'$.reason')='SLA_BREACH'` and keys the authorization on `NEW.causation_id`, which must equal `$.original_event_id`. `WAIT_TIMEOUT` dead letters (`wait_tick.py:438-469`, `causation_id=wait.origin_event_id` at `464`) carry a different reason and are not fenced; through publish's `_clear_sla` they clear the source SLA rather than time it out.

### 4.5 Go core and JS

`go-core/internal/store/store.go` creates `events` with `CREATE TABLE IF NOT EXISTS` (`store.go:358`), adds columns with `ALTER TABLE ... ADD COLUMN` (`413-424`), inserts events with `status=StatusPublished` (`878-886`, constant `"PUBLISHED"` at `store.go:27`), updates only the hash (`907`), and records schema version 21 (`438-441`). Non-test Go code contains no `DROP`, no trigger DDL, no status update and no `TIMEOUT_FAILED`. Go dead letters use `RETRY_EXHAUSTED` only (`go-core/internal/worker/dispatch.go:515-569`, reason at `555`, published with `causation_id` at `562-569`); worker leases use their own tables (`go-core/internal/worker/lease.go:58`, `65`). A Go `RETRY_EXHAUSTED` dead letter does not match the SLA trigger predicate. `packages/js` has no hits for `TIMEOUT_FAILED`, `expire_sla`, `sla_deadline_ms` or `expires_at_ms`. Go can neither drop the triggers nor recreate the events table, so the fence covers it.

### 4.6 How 7e1842b code reacts to a trigger abort

Measured with the base archive and the trigger set from 3.3 installed by raw SQL (probe A, appendix):

| Base route | Exception / result | State after |
| --- | --- | --- |
| `expire_sla_breaches(_defer_notice_errors=True)` on a handle opened before the trigger | `sqlite3.IntegrityError` (`SQLITE_CONSTRAINT_TRIGGER`) is caught at `store.py:1061`, logged as `SLA notice remains pending for event 1 (IntegrityError)`, returns `[]` | `PUBLISHED`, `sla_cleared=0`, 0 dead letters |
| `expire_sla_breaches()` (defer False) | raises `sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized` | unchanged |
| `poll` | returns; `visibility_barrier=1`, `has_more=False` | unchanged; barrier preserved |
| `review_pending` | returns `[]` | unchanged |
| `list_active_slas` | **raises** `IntegrityError` (defer False at `store.py:2079`) | unchanged |
| `distill._collect` | **raises** `IntegrityError` (defer False at `distill.py:742`) | unchanged |
| runner `_sla_expiry_result` | returns `{"status": "sla_pending"}`; the base runner then retries (`loop.py:1880-1881`) | unchanged |
| Fresh old-code launch, defer False | raises `IntegrityError` | unchanged |

SQLite re-prepares old handles after the schema cookie changes, so a process opened before installation is fenced too. Nothing is corrupted. The side effects of mixed versions are noisy failures of `agentbus sla list` and `distill` and a runner that keeps deferring an overdue claim; all are fail-closed. See 6.4 for the old-inbox residual.

### 4.7 Restore and the fence

Restore replaces `events.db` with a staged copy via `os.replace` (`task_backup.py:1662`, `702`). `_preserve_live_event_state` (`task_backup.py:979-1003`) carries only sequence and identity nonces from the live file, not triggers. Restoring a backup taken before the fence was installed therefore removes the fence until the next writable open of new code, which reinstalls it. Between those two points an old-code process could expire. This is a residual (6.4) and needs a regression (`test_restore_of_pre_fence_backup_reinstalls_fence_and_holds`).

---

## 5. Schedule mapping

Planned test files: `tests/test_sla_fail_closed_schedules.py` (S) and `tests/test_sla_fail_closed_restore_writers.py` (RW). "Held" has the meaning in 3.5. Every row must be a passing positive regression; residual rows assert that the residual exists and that new-version routes still hold.

### 5.1 Lease-fencing prototype (13 tests)

| # | Prototype test | Planned regression | File | Expected outcome |
| --- | --- | --- | --- | --- |
| L1 | `test_same_inbox_and_source_writers_do_not_block_sidecar_renewal` | `test_held_expiry_takes_no_writer_while_source_and_inbox_writers_are_held` | S | An independent process holds `BEGIN IMMEDIATE` on source and inbox; every expiry route returns promptly, held; callback spies not invoked; after release the claim renews and completes. |
| L2 | `test_lease_writer_is_an_exact_counterexample_to_absolute_progress` (residual a) | `test_unrelated_inbox_writer_stall_still_blocks_renewal_residual` | S | Residual asserted: a foreign writer holding the inbox makes `renew` fail before the deadline. Expiry routes during the stall return held and take no writer. |
| L3 | `test_cross_inbox_done_wins_even_before_inbox_projection` | `test_completion_in_second_inbox_preserved_under_held_expiry` | S | DONE in inbox B (not the broker inbox) stays DONE; source `PUBLISHED`; 0 SLA dead letters across direct and broker routes. |
| L4 | `test_stale_target_and_start_or_deadline_veto_reservation` | `test_elapsed_deadline_alone_does_not_cancel_or_time_out_claim` | S | Claim with an elapsed source deadline is granted, not `claim_timeout_cancelled`; `_final_start_gate` returns `sla_held`, not `sla_expired`; source `PUBLISHED`. |
| L5 | `test_commit_failure_retry_and_replay` | `test_authorized_commit_failure_rolls_back_and_held_replay_writes_nothing` | S | Under `sla_expiry_test_authorization`, an injected commit failure rolls back status, dead letter and authorization row together; replay without the fixture is held. |
| L6 | `test_source_clear_wins_after_consumption` | `test_reply_clears_held_sla_after_claim_completes` | S | Runner completes; causation reply sets `sla_cleared=1`; no dead letter; barrier lifts. |
| L7 | `test_process_death_before_and_after_arbitration_and_source_commit` | `test_kill_during_expiry_routes_leaves_source_published` | S | Processes running poll, expire, review and broker RPC are killed at barriers; source `PUBLISHED`, 0 dead letters, 0 authorization rows. |
| L8 | `test_process_death_before_and_after_each_task_and_projection_commit` | `test_kill_around_claim_and_complete_preserves_done_under_hold` | S | Kill before/after claim and complete commits; DONE preserved; no cancellation from a held deadline. |
| L9 | `test_cutover_rejects_partial_inventory_and_unsettled_legacy_work` | `test_migrated_workspace_with_partial_inventory_is_held` | S | Base-created workspace with source-less and second inboxes migrates to `origin='migrated'`, HELD with `inventory_unattested`; inbox rows unchanged. |
| L10 | `test_cutover_drains_old_handle_and_denies_same_old_sql_during_source_commit` | `test_old_open_handle_and_old_process_are_blocked_by_trigger_fence` | S | 7e1842b subprocess with a handle opened before migration, and a fresh 7e1842b launch: timeout and SLA dead-letter writes abort with `agentbus_sla_timeout_unauthorized`; source `PUBLISHED`. |
| L11 | `test_cutover_crash_at_each_commit_preserves_old_done` | `test_crash_during_fence_install_preserves_done_and_holds` | S | Kill during the install transaction; next open completes install; historical DONE preserved; HELD. |
| L12 | `test_same_path_copy_and_partial_backup_cannot_resume_reserved_timeout` | `test_restore_of_pre_fence_backup_reinstalls_fence_and_holds` | RW | Restoring a pre-fence backup or same-path copy; new open reinstalls the fence; routes held; 0 dead letters. |
| L13 | `test_out_of_band_in_place_sidecar_rollback_is_not_detected_by_file_identity` (residual b) | `test_same_inode_rollback_is_undetected_residual_and_still_held` | RW | Residual asserted: in-place rollback keeps the inode and is not detected. Evaluation still reports `restore_provenance_unverifiable` and routes hold. |

### 5.2 Reservation prototype schedule rows (12)

| # | Schedule row (prototype test) | Planned regression | File | Expected outcome |
| --- | --- | --- | --- | --- |
| V1 | B completes other recipient after prepare; plus blockers live/retained/checkpoint/same-inbox/stale-fence/expired-target (`test_other_recipient_can_complete_in_second_inbox_after_prepare`, `test_non_authoritative_target_or_other_recipient_defers`) | `test_other_recipient_completion_preserved_under_hold[blocker]` | S | Every blocker variant: held, B DONE preserved, A untouched, 0 dead letters. |
| V2 | Target renews before and during prepare (`test_renewal_before_and_during_prepare_then_progress_during_source_commit`) | `test_target_renewal_progresses_while_expiry_routes_are_held` | S | Renewals extend the lease while routes run concurrently; held. |
| V3 | Final source writer held (`test_inbox_writer_contention_is_retryable`) | `test_expiry_returns_held_while_source_writer_is_held` | S | Foreign source `BEGIN IMMEDIATE` held; expiry returns held without `SQLITE_BUSY`; unrelated renewals in both inboxes succeed. |
| V4 | Source COMMIT rejected by deferred FK (`test_real_commit_failure_leaves_retry_intent_and_claim_consumed`) | `test_authorized_commit_rejection_is_atomic` | S | Under the test fixture, a commit-time constraint failure rolls back status, dead letter and authorization row; source `PUBLISHED`. Held variant writes nothing. |
| V5 | Kill across durable steps (`test_process_death_across_durable_steps`, 8 phases) | `test_kill_across_authorized_expiry_steps_is_atomic[phase]` | S | Fixture-authorized expiry killed at each step: either fully committed or fully absent; never an orphan authorization row. Held variant: nothing written. |
| V6 | Kill after abort decision or cleanup (`test_replay_of_abort_never_removes_completed_work`) | `test_held_decision_replay_never_touches_completed_work` | S | Repeated held decisions and kills leave DONE rows and source unchanged. |
| V7 | Source reply wins after consumption (`test_source_clear_after_consumption_wins_without_replaying_the_claim`) | `test_reply_clears_held_sla_after_claim_completes` (shared with L6) | S | Clear wins; no restart of the consumed claim; 0 dead letters. |
| V8 | Untargeted expiry, both inboxes empty (`test_untargeted_empty_inventory_seals_both_inboxes_and_blocks_late_delivery`) | `test_untargeted_expiry_with_empty_inboxes_is_held` | S | An empty inventory is not an attested inventory: held; a late delivery is still admitted. |
| V9 | B replaced at the same path (`test_same_path_replacement_even_with_same_logical_identity_defers`) | `test_same_path_inbox_replacement_is_held` | RW | Replacement before or after any step: held, 0 dead letters. |
| V10 | Inventory incomplete, historical completion in an unenrolled DB (`test_incomplete_legacy_inventory_cannot_publish_a_timeout`) | `test_unenrolled_inbox_historical_completion_preserved` | S | Source `PUBLISHED`, no dead letter, historical DONE intact. |
| V11 | Old writer ignores seal (counterexample) (`test_nonparticipating_legacy_writer_is_a_cutover_counterexample`) | `test_old_writer_cannot_commit_timeout_through_trigger_fence` | S | Old 7e1842b process may still write its inbox, but its source timeout aborts at the trigger; source `PUBLISHED`. |
| V12 | Local writer holds A (counterexample) (`test_unbounded_local_writer_is_a_counterexample_to_absolute_renewal_progress`) | `test_unrelated_inbox_writer_stall_still_blocks_renewal_residual` (shared with L2) | S | Residual asserted; expiry is not the staller. |

### 5.3 Inventory-checkpoint repros

| # | Repro | Planned regression | File | Expected outcome |
| --- | --- | --- | --- | --- |
| I1 | `test_raw_source_preserves_completion_in_inbox_created_before_source[expire,targeted,poll,review,wait_tick]` | `test_direct_routes_hold_with_completion_in_pre_source_inbox[entry]` | S | Each entry: held, DONE preserved, source `PUBLISHED`, barrier at the event for poll/wait tick. |
| I2 | `test_broker_preserves_completion_in_second_inbox[expire,targeted,poll]` | `test_broker_routes_hold_with_completion_in_second_inbox[entry]` | S | Broker response carries `sla_expiry` HELD; `expired == []`; DONE in the second inbox preserved. |
| I3 | `test_broker_does_not_accept_empty_database_at_previously_used_path` | `test_broker_with_replaced_empty_inbox_holds` | RW | Held; no timeout from the empty replacement. |
| I4 | `test_pair_restore_cannot_prove_scope_when_another_inbox_holds_work` | `test_pair_restore_with_other_inbox_work_holds` | RW | After paired restore, routes held; other inbox's work preserved. |
| I5 | `test_source_commit_stall_consumes_renewal_window[commit,rollback x unrelated-lease,target-lease]` | `test_held_expiry_does_not_consume_renewal_window[...]` | S | Expiry takes no source or inbox writer, so the target and unrelated leases renew before their deadline (base: renewal returned False after the deadline). |

---

## 6. Unimplemented sidecar/shard arbitration protocol

This protocol is specified so that a future trusted deployment can evaluate it. It is **not** wired and must not be enabled in this product.

### 6.1 Protocol

1. **Per-event shards.** Arbitration state lives in a per-event sidecar shard keyed by `event_id`, separate from `events.db` and from every inbox. A writer stalled on one event's shard holds only that shard, so an unrelated claim never loses its lease because of another event's arbitration.
2. **Exact PRESTART reservation.** Before a runner starts work it commits a PRESTART reservation in the event's shard naming `(event_id, recipient, inbox identity, task_id, owner, fence)`. Expiry may reserve the timeout only if no live or consumed PRESTART exists for any recipient in the attested inventory.
3. **Completion veto at the linearization point.** The timeout decision and every completion decision linearize on the shard's single row. A completion committed before the timeout reservation vetoes it; a timeout committed first consumes the claim generation.
4. **Consumed claims stay dead.** A consumed claim generation is never renewed, restarted, replaced, redriven or re-delivered, including through restore or same-path replacement.
5. **Writer-generation membership.** Every process that may write the source, an inbox or a shard belongs to the current enrolled generation. Non-members cannot write. Cutover drains old handles before the generation is sealed.
6. **Epoch/manifest restore validation.** Each enrolled database carries a monotonic epoch and a manifest entry. Restore or startup refuses any database whose epoch or identity does not match the manifest, which must itself live outside the restorable domain.
7. The source transition then follows 3.4 with the authorization row, and the inbox fences stay as additional vetoes.

### 6.2 Preconditions a trusted deployment must provide

All of these must hold, proven by the deployment rather than configured, before `_product_preconditions` could ever return true:

1. An attested complete inventory of every database that can hold a claim or completion for the workspace, with no source-less or arbitrary-path inboxes outside it.
2. OS-enforced writer exclusion: only current-generation binaries can open `events.db`, inboxes and shards for writing (separate UID or mandatory access control). Same-UID raw SQL, old releases and copies of the files are excluded.
3. Rollback-proof provenance: a monotonic counter or witness outside the restorable domain, so in-place, same-inode and out-of-band rollback are detected.
4. A trigger fence that untrusted SQL cannot drop, which follows from 2.
5. Per-event shards whose progress does not depend on any unrelated writer.
6. A trusted clock for deadline comparison across all participants.

### 6.3 Why it cannot be enabled here

AgentBus is a same-UID local tool. Any process running as the user can open the SQLite files with raw SQL, run an old release, copy files over live paths, or roll back in place. None of preconditions 1-3 can be established, so the evaluator always reports `inventory_unattested`, `writer_fence_unenforced` and `restore_provenance_unverifiable`.

### 6.4 Residuals (documented, not fixed)

| Residual | Effect | Mitigation and regression |
| --- | --- | --- |
| SQLite single writer | An unrelated writer holding an inbox or the source can still delay renewal and completion. | Expiry no longer contributes (3.7). Asserted by `test_unrelated_inbox_writer_stall_still_blocks_renewal_residual`. |
| Raw SQL drops the triggers | A same-UID process can `DROP TRIGGER`; an old process could then expire until new code reopens. | New code reinstalls on every writable open and reports `db_fence_missing` when evaluation finds the fence absent. New-version routes hold regardless because the gate is evaluated first. Regression: `test_dropped_trigger_is_residual_reported_and_reinstalled`. |
| Raw SQL drops `sla_timeout_authorizations` only | All `events` inserts fail (`no such table`) until reinstall. | `install` recreates the table; evaluation reports `db_fence_missing`. Same regression. |
| Same-inode or out-of-band rollback | Not detectable by file identity. | Constant `restore_provenance_unverifiable`; L13. |
| Restore of a pre-fence backup | Fence absent until new code reopens; an old process could expire in that window. | Reinstall on open; L12. |
| Old 7e1842b inbox code | Base `TaskInbox.claim` still cancels READY work on an elapsed source deadline alone (`task_inbox.py:1024-1034`, `1090-1092`). The trigger does not stop this, because it writes only the inbox, not the source. No source timeout or dead letter results. | Only new code follows 3.6. Mixed-version deployments must upgrade inbox processes. |
| Old 7e1842b `sla list` / distill | Raise `IntegrityError` under the fence. | Fail-closed; upgrade. |
| Old 7e1842b runner | Gets `sla_pending` and keeps deferring an overdue claim. | Fail-closed; upgrade. New runner returns `sla_held` and proceeds. |

---

## 7. Appendix: probe commands and outputs

Base code was exported with `git archive 7e1842b | tar -x -C /tmp/sla-mission/base-7e1842b`. The probes created temp workspaces under `/tmp/sla-mission/`, installed the trigger set from 3.3 with raw SQL inside `BEGIN IMMEDIATE ... COMMIT`, backdated `sla_deadline` to `2000-01-01T00:00:00Z`, and exercised base routes. Probe files were deleted afterwards.

Environment prefix: `env -u AGENTBUS_WORKSPACE -u AGENTBUS_ALLOW_UNSAFE_SQLITE -u AGENTBUS_PRODUCER_ID LD_LIBRARY_PATH=/home/oni/.local/lib/agentbus-sqlite3513 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/tmp/sla-mission/base-7e1842b/src`, interpreter `/home/oni/okf_agent_workspace/projects/agentbus-inbox-e2e/.venv/bin/python`.

Trigger SQL used:

```sql
CREATE TABLE IF NOT EXISTS sla_timeout_authorizations(event_id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TRIGGER IF NOT EXISTS agentbus_sla_timeout_status_fence BEFORE UPDATE OF status ON events
 WHEN NEW.status='TIMEOUT_FAILED' AND OLD.status IS NOT 'TIMEOUT_FAILED'
  AND NOT EXISTS (SELECT 1 FROM sla_timeout_authorizations a WHERE a.event_id=NEW.event_id)
 BEGIN SELECT RAISE(ABORT,'agentbus_sla_timeout_unauthorized'); END;
CREATE TRIGGER IF NOT EXISTS agentbus_sla_timeout_insert_fence BEFORE INSERT ON events
 WHEN NEW.status='TIMEOUT_FAILED'
  AND NOT EXISTS (SELECT 1 FROM sla_timeout_authorizations a WHERE a.event_id=NEW.event_id)
 BEGIN SELECT RAISE(ABORT,'agentbus_sla_timeout_unauthorized'); END;
CREATE TRIGGER IF NOT EXISTS agentbus_sla_dead_letter_fence BEFORE INSERT ON events
 WHEN NEW.topic='okf/dead-letter'
  AND (CASE WHEN json_valid(NEW.payload) THEN json_extract(NEW.payload,'$.reason') END)='SLA_BREACH'
  AND NOT EXISTS (SELECT 1 FROM sla_timeout_authorizations a WHERE a.event_id=NEW.causation_id
                  AND a.event_id=(CASE WHEN json_valid(NEW.payload) THEN json_extract(NEW.payload,'$.original_event_id') END))
 BEGIN SELECT RAISE(ABORT,'agentbus_sla_timeout_unauthorized'); END;
```

### Probe A: base routes under the fence

Command: `cd /tmp/sla-mission && <env> <python> probe_trigger.py` (exit 0). The `store` handle was opened before the triggers were installed; `store2` is a fresh launch. Output:

```
agentbus from /tmp/sla-mission/base-7e1842b/src/agentbus/__init__.py sqlite 3.51.3
pre-trigger state (('PUBLISHED', 0), 0)
triggers ['agentbus_sla_dead_letter_fence', 'agentbus_sla_timeout_insert_fence', 'agentbus_sla_timeout_status_fence']
LOG WARNING agentbus.store: SLA notice remains pending for event 1 (IntegrityError)
[old-handle expire defer=True] returned []
state (('PUBLISHED', 0), 0)
[old-handle expire defer=False] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
state (('PUBLISHED', 0), 0)
LOG WARNING agentbus.store: SLA notice remains pending for event 1 (IntegrityError)
[poll] returned {'latest_id': 0, 'has_more': False, 'visibility_barrier': 1}
LOG WARNING agentbus.store: SLA notice remains pending for event 1 (IntegrityError)
[review_pending] returned []
[list_active_slas] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
[distill._collect] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
LOG WARNING agentbus.store: SLA notice remains pending for event 1 (IntegrityError)
[runner _sla_expiry_result] returned {'event_id': 1, 'status': 'sla_pending'}
state after all routes (('PUBLISHED', 0), 0)
[new-launch expire defer=False] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
state (('PUBLISHED', 0), 0)
[normal publish] returned 2
[RETRY_EXHAUSTED dead letter] returned 3
[public SLA_BREACH dead letter publish] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
state (('PUBLISHED', 0), 0)
[raw UPDATE TIMEOUT_FAILED] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
[raw INSERT SLA dead letter] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
[raw INSERT dead letter invalid JSON payload] returned 4
[raw INSERT status TIMEOUT_FAILED] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
state (('PUBLISHED', 0), 0)
[authorized txn (rolled back)] returned 1
state (('PUBLISHED', 0), 0) auth rows 0
[causation reply clears SLA] returned 5
state (('PUBLISHED', 1), 0)
[publish with auth table dropped] raised sqlite3.OperationalError: no such table: main.sla_timeout_authorizations (sqlite_errorname=SQLITE_ERROR)
[raw publish insert with auth table dropped] raised sqlite3.OperationalError: no such table: main.sla_timeout_authorizations (sqlite_errorname=SQLITE_ERROR)
```

`state` is `((status, sla_cleared), SLA dead-letter count)` for event 1. The "authorized txn" step inserted an authorization row, updated the status (rowcount 1), inserted an SLA dead letter and deleted the row in one transaction, then rolled back to keep the probe database unchanged. During development, a state query that used `json_extract` without the `json_valid` guard failed with `malformed JSON` once the invalid-JSON row existed, which is why the guard is mandatory.

### Probe B: HITL and statement rollback

Command: `cd /tmp/sla-mission && <env> <python> probe_hitl.py` (exit 0). Output:

```
agentbus from /tmp/sla-mission/base-7e1842b/src/agentbus/__init__.py sqlite 3.51.3
[approve_event (PENDING_APPROVAL->PUBLISHED)] returned 'PUBLISHED'
[reject_event (PENDING_APPROVAL->REJECTED)] returned 'REJECTED'
statuses [(1, 'PUBLISHED', 1), (2, 'REJECTED', 0), (3, 'PUBLISHED', 0)]
[raw UPDATE TIMEOUT_FAILED with sibling triggers] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
side rows after abort 0
[raw UPDATE PUBLISHED->DELIVERED-like other status] returned 1
side rows after allowed update 2
```

Two extra `BEFORE UPDATE OF status` triggers that insert into a side table were added before the aborted update; the abort rolled back their rows (0), while an allowed status change kept both (2).
