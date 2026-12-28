# SLA expiry fencing: verified inventory and fail-closed design

Refresh: this revision is the commit that follows `890822c`. It corrects the inbox migration summary, adds `enqueue(expired=True)`, `inbox_outbox_terminal`, the CLI task commands and `TaskInbox.recover_clock` to section 2, states the insert-fence behavior (3.3), adds the no-reinsert finding (4.8), and puts runnable probe source in the appendix. All line references are still pinned to `7e1842b`.

Status: design and inventory only. Nothing in this document makes workspace-wide SLA expiry safe. The product decision is that source SLA expiry is **HELD** everywhere, because the three preconditions for safe expiry (a complete inbox inventory, fencing of every writer, and rollback-proof restore provenance) cannot be established by a same-UID local SQLite tool.

All `file:line` references were checked against commit `7e1842b` (branch `factory/sla-end-to-end-20261222`). Paths are relative to the repository root. Line numbers point at the `def` line or at the exact statement named.

## Contents

1. Expiry routes that reach the source timeout writer
2. Inbox operations: admit, claim, start, renew, complete, reclaim, restore, redrive
3. Fail-closed contract
4. Resolved questions, with code evidence and probes
5. Schedule mapping: prototype schedules to production regressions
6. Unimplemented sidecar/shard arbitration protocol, trusted-deployment preconditions and residuals
7. Appendix: probe source, commands and outputs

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
- **Held SLA poll behavior (current implementation):** `poll` includes overdue, uncleared rows, reports their IDs in `held_sla_event_ids`, and returns `sla_expiry.status=HELD`. It returns `visibility_barrier=None` and advances `latest_id` normally, so later rows are visible in the same page (`store.py`, `tests/test_sla_authority.py`, `tests/test_broker_tasks.py`). `tick_waits` applies normal cursor advancement. This follows section 3.5 and the current tests; Agy disposition is requested before treating it as a final workspace ordering decision.
- **Migration states (inbox):** `PRAGMA user_version` 0..8 (`task_inbox.py:344-346`). A v0 file that already has tables is refused as unversioned (`347-355`, again at `457-464`). Versions 0-6 are upgraded to 7 inside one inbox writer transaction (`_write(initialize)`, `528`); 7 -> 8 is a second transaction (`529-541`); v7 and v8 run `initialize()` only to validate (`525-526`, checks `390-395`). Per starting version:

  | From | What `initialize()` does | Lines |
  | --- | --- | --- |
  | v0 (empty) | Creates `task_inbox`, an optional `task_prune_horizon` when a source exists, and `task_audit`; adds `delivered`, `target_runner`, `pending_sla_reconcile`; installs audit protection; sets 7 | `457-509`, `515-523` |
  | v1 | Rebuilds `task_inbox` through `task_inbox_new` to change its CHECK constraint and add `consecutive_crashes`/`consecutive_unknown`, keeping task ids and the `sqlite_sequence` high-water mark; creates `task_audit`; adds the three columns; sets 7 | `411-456`, `503-509`, `515-523` |
  | v2 | As v1, and first saves `task_audit` to a temp table and drops it (`417-421`), then recreates it and copies the rows back (`503-514`) | `411-456`, `503-523` |
  | v3 | Rebuilds `task_audit` only: saves and drops it (`409-410`), recreates it (`503-508`), copies rows back (`510-514`); then adds `delivered` (with `delivered=1` for `CLAIMED`), `target_runner`, `pending_sla_reconcile`; sets 7 | `409-410`, `503-523` |
  | v4 | Adds `delivered` and backfills `delivered=1` for `CLAIMED` (`400-402`), adds `target_runner` (`403-404`) and `pending_sla_reconcile` (`405-406`, no audit backfill); sets 7 (`407`) | `400-407` |
  | v5 | Requires `delivered` (`385-386`); adds `target_runner` (`403-404`) and `pending_sla_reconcile` (`405-406`); sets 7 | `403-407` |
  | v6 | Requires `target_runner` (`387-389`); adds `pending_sla_reconcile` (`396`) and backfills it to 1 for READY/CLAIMED tasks whose latest decisive audit is a non-checkpointed `retry_deferred` (`397`); sets 7 (`398`) | `396-398` |
  | v7 | Validates; then `migrate_delivery_target` adds `delivery_target_runner`, backfills it from `target_runner` unless a `checkpoint_owner`/`redrive` audit exists without `legacy_resume_target`, and sets 8 | `529-541` |
  | v8 | Validates only (`delivery_target_runner` and `pending_sla_reconcile` required) | `391-395` |

  So the column each schema version introduced is: v5 `delivered`, v6 `target_runner`, v7 `pending_sla_reconcile`, v8 `delivery_target_runner`. No inbox migration reads or writes source SLA state.
- **Broker:** one configured inbox per broker (`broker/server.py:72`). Thread locks `_store_lock` (RLock) and `_sla_completion_lock` (`broker/server.py:87-88`). Completion, defer and quarantine take `_sla_completion_lock` non-blocking and fail with `broker_store_busy` if expiry holds it (`broker/server.py:153-159`).

### 2.2 Operation table

| Operation | Location | Identity keys | Transaction / lock order | SLA interaction today | Crash recovery |
| --- | --- | --- | --- | --- | --- |
| Open / migrate inbox | `TaskInbox.__init__` `task_inbox.py:197`, `_initialize` `313` | path; `user_version` | startup restore lock (`restore_lock.py:226`), then inbox `BEGIN IMMEDIATE` migration | none | v0-v6 -> v7 is one transaction (`528`) and v7 -> v8 a second (`541`); a crash leaves the previous committed version |
| Admit (`enqueue`) | `task_inbox.py:692` (`expired` keyword at `694`; insert `799-803`, terminal update `772-777`) | `(event_id, recipient)` unique | inbox writer | Envelope may carry `sla_deadline_ms`/`expires_at_ms`. `enqueue(expired=True)` (`724-779`) rewrites the envelope `status` and `sla_status` to `TIMEOUT_FAILED` (`724-728`); a new row is inserted as `CANCELLED` (`802`); an existing row that is not `CLAIMED`/`DONE` and not a checkpointed retry is retired (`READY -> CANCELLED`, `fence+1`, audit `timeout_expired`, `767-779`). Callers set `expired` only from `_source_timed_out`, a committed-timeout signal (next row) | Atomic insert; a duplicate is idempotent, and an expired replay of the original body is accepted (`760-763`) |
| Admit via capture/route | `task_outbox.install_capture` `src/agentbus/task_outbox.py:334` (under `event_store_initialization_lock`, `363`), `_install_capture_locked` `398` (`BEGIN IMMEDIATE` `414`); `route_pending` `763`, `_route_pending_locked` `1115` | `(event_id, recipient)`, destination binding `(event_id, recipient, inbox_path)` | source `BEGIN IMMEDIATE` then inbox writes | `route_pending` calls `enqueue(..., expired=_source_timed_out(...) and not control)` (`task_outbox.py:1455-1460`). `_source_timed_out` (`719-724`) is true when `events.status='TIMEOUT_FAILED'` or the `inbox_outbox_terminal` table has a row for `(event_id, recipient)` (`720-723`). `inbox_outbox_terminal` (created `178-180`, `CHECK(status='TIMEOUT_FAILED')`) is filled only from committed source timeouts: a backfill (`181-185`), the mirror triggers `inbox_capture_timeout_new`/`_old` on `UPDATE OF status`/`DELETE` of `events` (`186-193`), and `inbox_timeout_pending_insert`/`_update` on `inbox_outbox` (`231-237`). Recover-receipt (`1307-1332`, `cancel_source_timeout` at `1332`) and adoption (`1788-1825`) use the same signal. None of these is deadline-only, so they already satisfy 3.6 | Source outbox row is the durable intent; re-route on next pass. Not wired by default (experimental) |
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
| CLI `task cutover` | `cli.py:1217` (command `1208`); `install_capture` at `1532`; `task_cutovers` insert at `1547` | `(recipient, sender, source_event_id)` | opens the inbox, then a source connection; `install_capture` takes `event_store_initialization_lock` and source `BEGIN IMMEDIATE` (`task_outbox.py:363`, `414`) | none: run while publishers and workers are stopped; reads no SLA deadline and writes no source status. The capture it installs adds the `inbox_outbox_terminal` mirror (Admit via capture/route) | `--dry-run` writes nothing (`1508`); a failure after capture is active reports that the watermark write failed (`1549`) |
| CLI `task capture-install` | `cli.py:1563` -> `install_capture` (`1577`) | `recipient:sender` routes | as `install_capture` | none: installs capture and the terminal-mirror triggers; the `inbox_outbox_terminal` backfill copies committed `TIMEOUT_FAILED` rows only | install is one source transaction (`task_outbox.py:414`) |
| CLI `task route` | `cli.py:1661` -> `route_pending(..., reclaim_expired=True)` (`1674-1675`) | `(event_id, recipient)` | as Admit via capture/route | committed-timeout signal only (`enqueue(expired=_source_timed_out(...))`). `reclaim_expired=True` also requeues or quarantines expired leases (`task_outbox.py:1210-1215`); that is lease expiry, not SLA | as Admit via capture/route |
| CLI `task clock-recover` / `TaskInbox.recover_clock` | `cli.py:1948` (command `1942`, call `1959`); `task_inbox.py:882` | inbox path; `task_clock_sample.recovery_generation` | one inbox writer transaction (`923`); never opens `events.db` | clock baseline: sets `task_clock.high_water_ms` to the current wall clock (`911-914`) and bumps `recovery_generation` (`902-910`), so `_check_clock` (`837`, re-baseline `851-857`) accepts the new clock. `claim` compares envelope deadlines and the source `sla_deadline` with this clock (`975`, `1011-1026`). It also quarantines every `CLAIMED` row with `fence+1` and audit `quarantine` (`893-901`). No source write | Single transaction; the `clock_recover` audit is immutable (`574`, written at `915-920`) |

Envelope fields `sla_deadline_ms` and `expires_at_ms` are read only at `task_inbox.py:1003`, `1015` and `1080`. No code in `src/`, `go-core/` or `packages/` produces them; only tests set them. See 4.3.

---

## 3. Fail-closed contract

### 3.1 Authority evaluator

`src/agentbus/sla_authority.py`: `evaluate(conn) -> SlaExpiryDecision(allowed, conditions, checked_at)` is read-only and never opens a writer. SQLite read errors become a held condition. In this product it can never return `allowed=True` outside the private test scope. `to_dict()` returns `{"status": "HELD"|"ALLOWED", "allowed": bool, "conditions": [...], "checked_at": timestamp}`. Only the private test authorization context may enable the test path. No public API, CLI flag, config key, environment variable or DB value changes the product outcome.

### 3.2 Closed condition vocabulary

| Code | Meaning | Source |
| --- | --- | --- |
| `inventory_unattested` | No attested complete inbox inventory. Always present here. | constant (no attestation API) |
| `writer_fence_unenforced` | Old or arbitrary same-UID writers cannot be excluded. | product capability constant |
| `restore_provenance_unverifiable` | Same-inode or out-of-band rollback cannot be detected. | product capability constant |
| `db_fence_missing` | The events.db trigger fence is absent or differs from the expected SQL. | `sqlite_master` read |
| `db_fence_unavailable` | Reading the events.db trigger fence raised a SQLite error; fail closed. | exception path |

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
- **The insert fence has raw-SQL exceptions.** SQLite defines `NEW.rowid` as undefined inside a `BEFORE INSERT` trigger when the insert omits the rowid alias `event_id`. In the tested SQLite 3.51.3 runtime, probe A observed `NEW.event_id = -1` for the omitted-rowid case. Both event writers omit it (`store.py:1370-1377`, `go-core/internal/store/store.go:879-883`), so a matching authorization for the intended positive event id does not authorize those inserts in this runtime. Probe A also measured two raw-SQL inserts that are accepted: an explicit `event_id` with a matching authorization row, and an omitted rowid with an authorization row keyed `-1`. No legitimate path inserts a `TIMEOUT_FAILED` row (4.8), and the production gate remains held because the workspace cannot attest writer exclusivity. The test-only authorized path changes an existing row with the guarded `UPDATE` (`store.py:1020-1025`), which `agentbus_sla_timeout_status_fence` checks. Both accepted raw-SQL cases remain part of the same-UID writer residual in 6.4. Adding `CHECK(event_id > 0)` to `sla_timeout_authorizations` closes the `-1` case but does not establish writer exclusivity.
- `RAISE(ABORT)` rolls back the whole statement, including side effects of sibling `BEFORE` triggers (probe B), and the existing `task_outbox` mirror triggers never see an unauthorized change.
- **Authorization-row invariant:** the gate inserts the row inside the expiry source transaction (publish's `BEGIN IMMEDIATE`, `store.py:1321`) before the guarded `UPDATE`, keeps it through the dead-letter `INSERT` (ending `store.py:1399`), and deletes it before `COMMIT` (`store.py:1433`). No authorization row survives a commit. Because `publish` today offers only `_before_insert` and `_after_transaction`, the implementation needs a pre-commit step after the dead-letter insert to delete the row; a rollback removes it automatically.
- `EventStore` compares authority tables and stored trigger SQL without taking a writer reservation; this fence inspection itself does not reserve the writer. Startup retention through `auto_prune=True` may still write when expired rows are eligible for pruning. Missing or changed authority objects take `BEGIN IMMEDIATE`; definitions are rechecked under that reservation before repair. A dropped `sla_timeout_authorizations` table is recreated transactionally; while absent, installed triggers fail closed and publishing is blocked.

### 3.4 Gate placement

Before the candidate select at `store.py:985`, before any writer and before `_inbox_eligible`/`_inbox_fence`: evaluate. If HELD, record the decision on the store, add every overdue candidate id to `_deferred_out` when given, and return `[]`. Nothing is written. If allowed (test-only), re-evaluate inside `transition()` on the same connection, insert the authorization row, run the guarded update, publish the dead letter, delete the row, commit. Existing inbox fences remain additional vetoes.

### 3.5 Hold surfaces

"Held" means: source status stays `PUBLISHED`, `sla_cleared` unchanged, zero SLA dead letters, and inbox rows unchanged. A due task remains claimable. Poll reports overdue IDs separately and advances its cursor so one overdue event cannot block later topic events. The hold and its conditions are reported.

| Surface | Held behavior |
| --- | --- |
| `poll` (R2-R10) | Return visible events in normal order, list overdue uncleared IDs in `held_sla_event_ids`, advance the cursor normally, and add the `sla_expiry` decision dict. |
| `review_pending` (R11-R13) | Return the normal list; never raise for held. |
| `list_active_slas` / `agentbus sla list` (R14-R15) | Return rows plus HELD and conditions; never raise for held. |
| Distill preflight (R16-R17) | Proceed; report hold; never raise for held. |
| Broker RPC (R18-R20) | `expire_sla_breaches` returns its list result (`[]` under HELD) and skips `_sla_completion_lock` and `_inbox_sla_fence` under HELD. The separate `sla_expiry_status` RPC returns the decision dict; `BrokerTransport.sla_expiry_status()` relays it. |
| Runner (R21-R22) | A held overdue event is neither `sla_expired` nor `sla_pending`. Log `sla_held` with conditions once and continue ordinary execution; completion and reply clear the SLA. Never cancel, quarantine or complete as timed out because of a held deadline. |
| Wait tick (R9-R10) | No source timeout. A wait's own `WAIT_TIMEOUT` (`wait_tick.py:438-469`) is unchanged. |
| `doctor` / status JSON | Report `sla_expiry: HELD` with conditions. |

### 3.8 Retention across a held SLA source

An unresolved `PUBLISHED` SLA row remains as the durable retry intent. Retention does not stop at that row: it continues validating the old hash-chain prefix, leaves the held source row in `events`, prunes later expired rows, and advances the checkpoint through the verified prefix. Workflow fields such as `sla_cleared` are excluded from the immutable event hash, so a later causation reply can still clear the retained source. New event IDs remain above the checkpoint high-water mark. A retention regression covers pruning a later old event while preserving the held source, then clearing and pruning that source after a reply.

### 3.6 Inbox deadline-only rule

`TaskInbox.claim` must not cancel READY work (`claim_timeout_cancelled`, `task_inbox.py:1090-1092`) on an SLA deadline alone (envelope `sla_deadline_ms` or a `_source_expiry` elapsed deadline) unless a read-only `sla_authority.evaluate` of the source returns allowed. It still cancels when the source row is already committed `TIMEOUT_FAILED` (the `terminal OR e.status='TIMEOUT_FAILED'` term at `task_inbox.py:1257`, `1281`) or when the envelope status is `TIMEOUT_FAILED`. An unreadable source counts as held and does not cancel. The same rule applies to `redrive_quarantined` (`1596-1597`), CLI `task unstick` (`cli.py:1927-1934`), `route_pending`, adoption and `cancel_source_timeout`. At `7e1842b` the last three already act only on the committed-timeout signal from `_source_timed_out` (events status or `inbox_outbox_terminal`, 2.2), including `enqueue(expired=True)`; they must stay that way. Non-SLA expiry (`expires_at_ms`, 4.3) keeps current behavior.

### 3.7 Lock-order rule

Unchanged order: shared restore lifetime lock -> source writer -> inbox writer. The direct `EventStore.expire_sla_breaches` path short-circuits under HELD before taking a source writer or inbox fence. Broker `poll` and `tick_waits` still hold `_sla_completion_lock` while running their normal handlers (R5 and R10); concurrent completion, defer, or quarantine calls can return `broker_store_busy` during those operations. Do not generalize the direct expiry no-writer guarantee to these sibling broker routes. SQLite's single-writer limit for unrelated writers remains a residual (6.4).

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
| `poll` | returns event 1 with `visibility_barrier=1`, cursor remains before 1, `has_more=False` | barrier event is runnable; later events remain ordered behind it |
| `review_pending` | returns `[]` | unchanged |
| `list_active_slas` | **raises** `IntegrityError` (defer False at `store.py:2079`) | unchanged |
| `distill._collect` | **raises** `IntegrityError` (defer False at `distill.py:742`) | unchanged |
| runner `_sla_expiry_result` | returns `{"status": "sla_pending"}`; the base runner then retries (`loop.py:1880-1881`) | unchanged |
| Fresh old-code launch, defer False | raises `IntegrityError` | unchanged |

SQLite re-prepares old handles after the schema cookie changes, so a process opened before installation is fenced too. Nothing is corrupted. The side effects of mixed versions are noisy failures of `agentbus sla list` and `distill` and a runner that keeps deferring an overdue claim; all are fail-closed. See 6.4 for the old-inbox residual.

### 4.7 Restore and the fence

Restore replaces `events.db` with a staged copy via `os.replace` (`task_backup.py:1662`, `702`). `_preserve_live_event_state` (`task_backup.py:979-1003`) carries only sequence and identity nonces from the live file, not triggers. Restoring a backup taken before the fence was installed therefore removes the fence until the next writable open of new code, which reinstalls it. Between those two points an old-code process could expire. This is a residual (6.4) and needs a regression (`test_restore_of_pre_fence_backup_reinstalls_fence_and_holds`).

### 4.8 Historical TIMEOUT_FAILED rows and SLA dead letters need no authorization backfill

The three triggers fire only on a new `INSERT` into `events` or on an `UPDATE OF status` into `TIMEOUT_FAILED` from another status. They never re-check existing rows. Rows written before the fence (historical `TIMEOUT_FAILED` sources and SLA dead letters) are affected only if a legitimate path copies them back into `events` with `INSERT` or rebuilds the table. At `7e1842b` no path does either:

| Path | Evidence (7e1842b) | Writes to `events` |
| --- | --- | --- |
| Publish | `store.py:1368-1399` (`INSERT INTO events` at `1370`) is the only Python insert and omits `event_id`. The status comes from the caller (`status or STATUS_PUBLISHED`, `store.py:1286`), but no product caller passes `status` (search 6) and the broker client refuses it (`client.py:263-265`). A direct in-process `publish(status='TIMEOUT_FAILED')` is exactly what the insert fence aborts. | New rows only |
| Go store | `go-core/internal/store/store.go:878-886` inserts with `status=StatusPublished` and omits `event_id`; `907` updates only `hash`. No `TIMEOUT_FAILED` or `SLA_BREACH` in `go-core/` (search 5). | New `PUBLISHED` rows only; Go dead letters are `RETRY_EXHAUSTED` (4.5) |
| Backup | `backup_paired_databases` copies with SQLite's online `backup()` (`task_backup.py:552`), then writes only `agentbus_snapshot_generation` in the copy (`553-555`). | None in the live file. The copy is page-for-page, so it carries whatever triggers the live file had |
| Restore, rollback, alias materialization | `_copy_restore_file` (`task_backup.py:912-920`), `_stage_rollback_pair` (`617-643`), `_restore_rollback_pair` (`646-676`) and `_materialize_canonical_events` (`682-705`) are `shutil.copyfileobj` byte copies installed with `os.replace` (`1662`, `641`, `674`, `702`). | None; whole-file replacement (4.7 covers the pre-fence-backup residual) |
| Restore state carry-over | `_preserve_live_event_state` (`task_backup.py:979-1003`) writes only `sqlite_sequence` (`990-992`), `identity_nonces` (`993-996`) and `identity_key_high_water` (`997-1001`) in the staged copy. | None |
| Prune | `_prune_expired_locked` (`store.py:623`) runs the only `DELETE FROM events` (`757-758`). `_finish_prune` (`task_backup.py:1743`, used by `prune_terminal_tasks` `1843`) deletes inbox rows (`1822-1823`) and the outbox tables `inbox_outbox`, `inbox_outbox_destinations`, `inbox_outbox_sla_cleared` (`1834-1838`), and upserts `task_resume_retirement` (`1831`). | `DELETE` only; the fence does not fire on `DELETE` |
| Schema migration | Python (`_migrate_schema_locked`, `store.py:308`) and Go (`store.go:413-424`) only `ALTER TABLE events ADD COLUMN` (search 3). The only backfills are `projected_to_log = 1` (`store.py:596`) and `status = 'PUBLISHED'` where status is NULL or empty (`598`). `CREATE TABLE IF NOT EXISTS events` (`store.py:326`, `store.go:358`) never replaces an existing table. | No row copy; no `TIMEOUT_FAILED` value |
| Other status updates | Every `UPDATE events SET status` writes `PUBLISHED` or `REJECTED` (`store.py:598`, `861`, `1969-1972`, `2028`) except the expiry writer (`1020-1025`). The `projected_to_log`, `sla_cleared` and `hash` updates do not touch `status` (search 2). | Not fenced; only a change into `TIMEOUT_FAILED` is |
| Non-product code | `experiments/inbox_shadow/fixture.py:354-374` inserts synthetic rows, some `TIMEOUT_FAILED` (`504`), into a database it creates itself with `O_EXCL` (`311-330`); `experiments/inbox_shadow/observer.py:530`, `545` set `PUBLISHED`/`REJECTED` in that fixture. `examples/04_sla_timeouts.py:34` only backdates `sla_deadline` and then uses the public expiry path. | Never a workspace `events.db` |

Consequences: installing the fence on an existing workspace needs no authorization backfill. Historical `TIMEOUT_FAILED` sources stay terminal, their SLA dead letters stay readable, and `inbox_outbox_terminal` rows derived from them keep cancelling inbox work through the committed-timeout term (3.6). Rewriting a row that is already `TIMEOUT_FAILED` does not fire the status fence (`OLD.status IS NOT 'TIMEOUT_FAILED'`). Pruning a historical `TIMEOUT_FAILED` row fires the `inbox_capture_timeout_old` mirror (`task_outbox.py:186-193`) but not the fence.

Searches, run in the base export (`git archive 7e1842b | tar -x -C /tmp/sla-mission/base-7e1842b`; `cd /tmp/sla-mission/base-7e1842b`). `X` stands for `-g '!tests/**' -g '!**/*_test.go' -g '!**/node_modules/**' -g '!*.md'`:

1. `rg -n -i 'into\s+"?(main\.)?events"?(\s|\(|$)' X .` -> `src/agentbus/store.py:1370`, `go-core/internal/store/store.go:879`, `experiments/inbox_shadow/fixture.py:359`.
2. `rg -n -i 'update\s+"?events"?(\s|$)' X .` -> `store.py:596, 598, 861, 1021, 1077, 1087, 1407, 1969, 2028, 2073`, `project_log.py:90`, `store.go:907`, `experiments/inbox_shadow/observer.py:530, 545`, `examples/04_sla_timeouts.py:34`.
3. `rg -n -i '(drop|alter)\s+table\s+(if exists\s+)?"?events"?(\s|$)|rename\s+to\s+"?events|events_new' X .` -> only `ALTER TABLE events ADD COLUMN` lines (`store.py:371-593`, `store.go:414-419`); no `DROP`, `RENAME` or `events_new`.
4. `rg -n -i 'create\s+table\s+(if not exists\s+)?"?events"?(\s|\(|$)' X .` -> `store.py:326`, `store.go:358`, `experiments/inbox_shadow/fixture.py:44`, all `IF NOT EXISTS`.
5. `rg -n 'TIMEOUT_FAILED|SLA_BREACH' go-core packages scripts deploy -g '!**/node_modules/**'` -> no hits (exit 1).
6. `rg -n -U -P '\.publish\((?:[^()]|\([^()]*\))*?[^_a-z]status\s*=' src` -> no hits (exit 1); the same pattern over `tests` does match, which shows the pattern works.
7. `rg -n -i 'delete\s+from\s+"?events"?(\s|$)' X .` -> `store.py:758` only.
8. `rg -n '\.backup\(|iterdump|VACUUM INTO' X src go-core` -> `task_backup.py:552` and the wrapper `source_connection.py:115`.
9. `rg -n 'copyfileobj|os\.replace\(' src/agentbus/task_backup.py` -> byte copies at `636`, `666`, `696`, `917`; replacements at `604`, `641`, `674`, `702`, `1662` (plus journal, marker and checkpoint files at `842`, `1235`, `1274`, `1693`).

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
| I1 | `test_raw_source_preserves_completion_in_inbox_created_before_source[expire,targeted,poll,review,wait_tick]` | `test_direct_routes_hold_with_completion_in_pre_source_inbox[entry]` | S | Each entry: held, DONE preserved, source `PUBLISHED`; poll and wait tick report the held event ID, return no visibility barrier, and advance the cursor normally. |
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

The SQLite triggers are defense in depth against legacy and non-forging callers. They do not protect against a same-UID database writer: any process running as the user can open `events.db` with raw SQL, write its own authorization row, or drop the triggers or `sla_timeout_authorizations`. The raw-SQL bypasses that the regressions below demonstrate are documented same-UID limitations. They are not an approved product path. The product expiry routes stay `HELD` because `sla_authority.evaluate` always denies expiry (6.3), not because the triggers exclude such a writer. The same-UID regressions run every adversarial step in a separate OS process (distinct PID, same UID) with its own `sqlite3` connection.

| Residual | Effect | Mitigation and regression |
| --- | --- | --- |
| SQLite single writer | An unrelated writer holding an inbox or the source can still delay renewal and completion. | Expiry no longer contributes (3.7). Asserted by `test_unrelated_inbox_writer_stall_still_blocks_renewal_residual`. |
| Raw SQL drops the triggers | A same-UID process can `DROP TRIGGER`. Until new code reopens the database, that process (or an old process) can commit an unauthorized `TIMEOUT_FAILED` update with no authorization row. | New code reinstalls the fence on every writable open and reports `db_fence_missing` while evaluation finds it absent. New-version routes hold throughout because the gate is evaluated first. After the reopen, a fresh process with a fresh connection is rejected with `agentbus_sla_timeout_unauthorized` again; the same writer can still drop the triggers again. Regressions: `test_same_uid_process_dropped_trigger_residual_is_held_then_repaired_on_reopen` (separate OS process) and `test_dropped_fence_is_reported_and_restored_on_next_open` (same connection). |
| Raw SQL writes its own authorization row | A same-UID process that inserts its own `sla_timeout_authorizations` row can commit a raw `UPDATE` to `TIMEOUT_FAILED` and a raw `SLA_BREACH` dead letter for that event. Without the row, the same raw writes are rejected. Insert-fence boundary (3.3): an omitted-rowid `TIMEOUT_FAILED` insert is still rejected when the row is keyed to the next positive `event_id`, but it is accepted with an explicit `event_id` plus a matching row, or with an omitted rowid plus a row keyed `-1`. | Same class as dropping the triggers: the fence does not stop same-UID raw SQL, which is why `writer_fence_unenforced` is constant. Even with a forged authorization row present for an overdue event, `expire_sla_breaches()` returns `[]`, `poll()` and `sla_expiry_status()` report `HELD` with the constant conditions, and the event stays `PUBLISHED` with no SLA dead letter. Regressions: `test_same_uid_process_raw_authorization_row_bypass_is_documented_residual_public_expiry_held` and `test_same_uid_process_raw_insert_fence_bypass_boundary_is_documented_residual_public_expiry_held`. |
| Raw SQL drops `sla_timeout_authorizations` only | While the remaining triggers reference the missing table, every `events` insert fails with `OperationalError` (`no such table`), including normal `EventStore.publish()`. This fails closed but blocks publishing until reinstall. | Evaluation reports `db_fence_missing` and public expiry stays `HELD`. A new-version open recreates the table, publishing works again, and a fresh process with a fresh connection is rejected with `agentbus_sla_timeout_unauthorized` on unauthorized timeout and dead-letter writes. Regressions: `test_same_uid_process_dropped_authorization_table_residual_fails_closed_then_repaired_on_reopen` (separate OS process) and `test_dropped_authorization_table_is_recreated_on_open` (same connection). |
| Same-inode or out-of-band rollback | Not detectable by file identity. | Constant `restore_provenance_unverifiable`; L13. |
| Restore of a pre-fence backup | Fence absent until new code reopens; an old process could expire in that window. | Reinstall on open; L12. |
| Old 7e1842b inbox code | Base `TaskInbox.claim` still cancels READY work on an elapsed source deadline alone (`task_inbox.py:1024-1034`, `1090-1092`). The trigger does not stop this, because it writes only the inbox, not the source. No source timeout or dead letter results. | Only new code follows 3.6. Mixed-version deployments must upgrade inbox processes. |
| Old 7e1842b `sla list` / distill | Raise `IntegrityError` under the fence. | Fail-closed; upgrade. |
| Old 7e1842b runner | Gets `sla_pending` and keeps deferring an overdue claim. | Fail-closed; upgrade. New runner returns `sla_held` and proceeds. |

---

## 7. Appendix: probe source, commands and outputs

The probes require the base code exported with `git archive 7e1842b`, Python with the AgentBus project dependencies available, and SQLite 3.51.3 loaded through the patched runtime library. Each probe creates a fresh workspace under its own directory, installs the trigger set from 3.3 with raw SQL inside `BEGIN IMMEDIATE ... COMMIT`, and exercises base routes. They never touch a real workspace. Save the four source files below in a probes directory and set the paths to the base export, patched SQLite library, and Python interpreter before running.

Command (both probes exited 0; replace `probe_trigger.py` with `probe_hitl.py` for probe B):

```sh
BASE_EXPORT=/tmp/sla-mission/base-7e1842b
PROBES_DIR=/tmp/sla-mission/probes
SQLITE_LIB_DIR=/home/oni/.local/lib/agentbus-sqlite3513
PYTHON=/home/oni/okf_agent_workspace/projects/agentbus-inbox-e2e/.venv/bin/python
cd "$PROBES_DIR" && env -u AGENTBUS_WORKSPACE -u AGENTBUS_ALLOW_UNSAFE_SQLITE -u AGENTBUS_PRODUCER_ID \
  LD_LIBRARY_PATH="$SQLITE_LIB_DIR" PYTHONDONTWRITEBYTECODE=1 \
  PYTHONPATH="$BASE_EXPORT/src:$PROBES_DIR" "$PYTHON" probe_trigger.py
```

### `sla_fence.sql`: trigger set from 3.3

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

### `probe_common.py`: shared helpers

```python
"""Shared helpers for the SLA fence probes (base 7e1842b on PYTHONPATH)."""
import logging, sqlite3, sys, tempfile
from pathlib import Path

import agentbus
from agentbus.store import EventStore

FENCE_SQL = (Path(__file__).parent / "sla_fence.sql").read_text()
logging.basicConfig(format="LOG %(levelname)s %(name)s: %(message)s", stream=sys.stdout)
print("agentbus from", agentbus.__file__, "sqlite", sqlite3.sqlite_version)


def workspace() -> Path:
    return Path(tempfile.mkdtemp(prefix="probe-", dir=Path(__file__).parent))


def publish(store, **kw):
    publish.n = getattr(publish, "n", 0) + 1  # unique payloads avoid duplicate suppression
    kw.setdefault("payload", {"from": "agy", "to": "codex", "summary": f"probe {publish.n}"})
    kw.setdefault("topic", "okf/handoff")
    return store.publish(producer_id="agy", schema_version="1.0", skip_rbac=True,
                         skip_intercept=True, **kw)[0].event_id


def raw(ws: Path) -> sqlite3.Connection:
    return sqlite3.connect(ws / ".agentbus" / "events.db", isolation_level=None, timeout=5)


def install_fence(ws: Path) -> None:
    with raw(ws) as conn:
        conn.execute("BEGIN IMMEDIATE")
        for stmt in FENCE_SQL.split(";\n"):
            if stmt.strip():
                conn.execute(stmt)
        conn.execute("COMMIT")


def step(label, fn):
    try:
        print(f"[{label}] returned {fn()!r}")
    except sqlite3.Error as exc:
        print(f"[{label}] raised sqlite3.{type(exc).__name__}: {exc} "
              f"(sqlite_errorname={getattr(exc, 'sqlite_errorname', '?')})")
```

### Probe A: base routes under the fence (`probe_trigger.py`)

The `store` handle is opened before the triggers are installed (an old open handle); `store2` is a fresh launch afterwards. `state` prints `((status, sla_cleared), SLA dead-letter count)` for event 1. Every step that writes inside an explicit transaction rolls back, so the probe database keeps its state between steps.

```python
"""Probe A: base 7e1842b SLA expiry routes against the trigger fence."""
import sqlite3
from types import SimpleNamespace

from probe_common import EventStore, install_fence, publish, raw, step, workspace
from agentbus import distill
from agentbus.runner import loop

ws = workspace()
DL = "SELECT count(*) FROM events WHERE topic='okf/dead-letter' AND " \
     "(CASE WHEN json_valid(payload) THEN json_extract(payload,'$.reason') END)='SLA_BREACH'"


def state(label="state"):
    row = conn.execute("SELECT status, sla_cleared FROM events WHERE event_id=1").fetchone()
    print(label, (row, conn.execute(DL).fetchone()[0]))


def dead_letter(reason, original):
    return {"reason": reason, "original_event_id": original, "original_event": {}, "summary": "probe"}


store = EventStore(ws, auto_prune=False)  # opened before the fence: the "old handle"
conn = raw(ws)
publish(store, sla_timeout_minutes=1)
conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=1")
state("pre-trigger state")
install_fence(ws)
print("triggers", [r[0] for r in conn.execute(
    "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'agentbus_sla_%' ORDER BY name")])
step("old-handle expire defer=True", lambda: store.expire_sla_breaches(_defer_notice_errors=True)); state()
step("old-handle expire defer=False", store.expire_sla_breaches); state()
step("poll", lambda: {k: v for k, v in store.poll("okf/handoff").items() if k != "events"})
step("review_pending", store.review_pending)
step("list_active_slas", store.list_active_slas)
step("distill._collect", lambda: distill._collect(store, high_water=0, limit=10))
step("runner _sla_expiry_result", lambda: loop._sla_expiry_result(store, SimpleNamespace(event_id=1)))
state("state after all routes")
store2 = EventStore(ws, auto_prune=False)  # fresh launch after the fence exists
step("new-launch expire defer=False", store2.expire_sla_breaches); state()
step("normal publish", lambda: publish(store2))
step("RETRY_EXHAUSTED dead letter", lambda: publish(
    store2, topic="okf/dead-letter", payload=dead_letter("RETRY_EXHAUSTED", 2)))
step("public SLA_BREACH dead letter publish", lambda: publish(
    store2, topic="okf/dead-letter", payload=dead_letter("SLA_BREACH", 1), causation_id=1)); state()
INS = "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,causation_id,status) " \
      "VALUES(?,?,'2000-01-01T00:00:00Z','1.0',?,?,?)"
step("raw UPDATE TIMEOUT_FAILED", lambda: conn.execute(
    "UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=1").rowcount)
step("raw INSERT SLA dead letter", lambda: conn.execute(
    INS, ("okf/dead-letter", "x", '{"reason":"SLA_BREACH","original_event_id":1}', 1, "PUBLISHED")).lastrowid)
step("raw INSERT dead letter invalid JSON payload", lambda: conn.execute(
    INS, ("okf/dead-letter", "x", "not json", None, "PUBLISHED")).lastrowid)
step("raw INSERT status TIMEOUT_FAILED", lambda: conn.execute(
    INS, ("okf/handoff", "x", "{}", None, "TIMEOUT_FAILED")).lastrowid); state()


def authorized_update():
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("INSERT INTO sla_timeout_authorizations VALUES(1,'probe','now')")
        n = conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=1").rowcount
        conn.execute(INS, ("okf/dead-letter", "agentbus", '{"reason":"SLA_BREACH","original_event_id":1}',
                           1, "PUBLISHED"))
        conn.execute("DELETE FROM sla_timeout_authorizations WHERE event_id=1")
        return n
    finally:
        conn.execute("ROLLBACK")  # keep the probe database unchanged


def authorized_insert(auth_id=None, explicit=False):
    nxt = conn.execute("SELECT seq + 1 FROM sqlite_sequence WHERE name='events'").fetchone()[0]
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute("INSERT INTO sla_timeout_authorizations VALUES(?,'probe','now')", (auth_id or nxt,))
        sql = INS.replace("events(", "events(event_id,").replace("VALUES(", f"VALUES({nxt},") if explicit else INS
        return conn.execute(sql, ("okf/handoff", "x", "{}", None, "TIMEOUT_FAILED")).lastrowid
    finally:
        conn.execute("ROLLBACK")


step("authorized txn (rolled back)", authorized_update); state()
print("auth rows", conn.execute("SELECT count(*) FROM sla_timeout_authorizations").fetchone()[0])
step("authorized INSERT status TIMEOUT_FAILED, rowid omitted (rolled back)", authorized_insert)
step("INSERT TIMEOUT_FAILED, rowid omitted, auth row -1 (rolled back)", lambda: authorized_insert(-1))
step("INSERT TIMEOUT_FAILED, explicit event_id, auth row (rolled back)", lambda: authorized_insert(explicit=True))
scratch = sqlite3.connect(":memory:")
scratch.executescript("CREATE TABLE t(id INTEGER PRIMARY KEY, s); CREATE TABLE seen(v);"
                      "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN INSERT INTO seen VALUES(NEW.id); END;"
                      "INSERT INTO t(s) VALUES('x');")
print("NEW.<rowid alias> in BEFORE INSERT with rowid omitted:", scratch.execute("SELECT v FROM seen").fetchone()[0])
step("causation reply clears SLA", lambda: publish(store2, causation_id=1)); state()
conn.execute("DROP TABLE sla_timeout_authorizations")
step("publish with auth table dropped", lambda: publish(store2))
step("raw publish insert with auth table dropped", lambda: conn.execute(
    INS, ("okf/handoff", "x", "{}", None, "PUBLISHED")).lastrowid)
```

Output:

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
state (('PUBLISHED', 0), 0)
auth rows 0
[authorized INSERT status TIMEOUT_FAILED, rowid omitted (rolled back)] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
[INSERT TIMEOUT_FAILED, rowid omitted, auth row -1 (rolled back)] returned 5
[INSERT TIMEOUT_FAILED, explicit event_id, auth row (rolled back)] returned 5
NEW.<rowid alias> in BEFORE INSERT with rowid omitted: -1
[causation reply clears SLA] returned 5
state (('PUBLISHED', 1), 0)
[publish with auth table dropped] raised sqlite3.OperationalError: no such table: main.sla_timeout_authorizations (sqlite_errorname=SQLITE_ERROR)
[raw publish insert with auth table dropped] raised sqlite3.OperationalError: no such table: main.sla_timeout_authorizations (sqlite_errorname=SQLITE_ERROR)
```

Reading the output: the base expiry writer never commits a timeout under the fence (defer True logs and returns `[]`; defer False, `list_active_slas` and `distill._collect` raise `IntegrityError` with `SQLITE_CONSTRAINT_TRIGGER`; the runner gets `sla_pending`). Normal publishes, `RETRY_EXHAUSTED` dead letters, a non-JSON dead letter and a causation reply that clears the SLA all succeed. "authorized txn" shows that an authorization row lets the guarded `UPDATE` and the SLA dead letter through in one transaction. The three `INSERT TIMEOUT_FAILED` steps and the scratch table support 3.3: with the rowid omitted, `NEW.event_id` is `-1`, so an authorization row for the real next id does not help, while an authorization row keyed `-1`, or an explicit `event_id` with its authorization row, passes. Dropping `sla_timeout_authorizations` while the triggers remain blocks every insert, which is why `install` must recreate the table. During the original run, a state query that used `json_extract` without the `json_valid` guard failed with `malformed JSON` once the non-JSON row existed, which is why the guard is mandatory.

### Probe B: HITL and statement rollback (`probe_hitl.py`)

```python
"""Probe B: HITL approve/reject under the fence, and statement rollback of sibling triggers."""
from probe_common import EventStore, install_fence, publish, raw, step, workspace

ws = workspace()
store = EventStore(ws, auto_prune=False)
conn = raw(ws)
install_fence(ws)
pending = [publish(store, status="PENDING_APPROVAL", pending_until="2999-01-01T00:00:00Z") for _ in range(2)]
sla = publish(store, sla_timeout_minutes=1)
step("approve_event (PENDING_APPROVAL->PUBLISHED)", lambda: store.approve_event(pending[0], "reviewer")["status"])
step("reject_event (PENDING_APPROVAL->REJECTED)", lambda: store.reject_event(pending[1], "reviewer")["status"])
print("statuses (event_id, status, has_sla)", conn.execute(
    "SELECT event_id, status, sla_deadline IS NOT NULL FROM events WHERE event_id IN (?,?,?)",
    (*pending, sla)).fetchall())
conn.execute("CREATE TABLE side(v)")
for name in ("side_a", "side_b"):
    conn.execute(f"CREATE TRIGGER {name} BEFORE UPDATE OF status ON events "
                 f"BEGIN INSERT INTO side VALUES('{name}'); END")
step("raw UPDATE TIMEOUT_FAILED with sibling triggers", lambda: conn.execute(
    "UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (sla,)).rowcount)
print("side rows after abort", conn.execute("SELECT count(*) FROM side").fetchone()[0])
step("raw UPDATE PUBLISHED->REJECTED (not fenced)", lambda: conn.execute(
    "UPDATE events SET status='REJECTED' WHERE event_id=?", (sla,)).rowcount)
print("side rows after allowed update", conn.execute("SELECT count(*) FROM side").fetchone()[0])
```

Output:

```
agentbus from /tmp/sla-mission/base-7e1842b/src/agentbus/__init__.py sqlite 3.51.3
[approve_event (PENDING_APPROVAL->PUBLISHED)] returned 'PUBLISHED'
[reject_event (PENDING_APPROVAL->REJECTED)] returned 'REJECTED'
statuses (event_id, status, has_sla) [(1, 'PUBLISHED', 0), (2, 'REJECTED', 0), (3, 'PUBLISHED', 1)]
[raw UPDATE TIMEOUT_FAILED with sibling triggers] raised sqlite3.IntegrityError: agentbus_sla_timeout_unauthorized (sqlite_errorname=SQLITE_CONSTRAINT_TRIGGER)
side rows after abort 0
[raw UPDATE PUBLISHED->REJECTED (not fenced)] returned 1
side rows after allowed update 2
```

Approve and reject work with the fence installed. Two extra `BEFORE UPDATE OF status` triggers insert into a side table; the aborted `TIMEOUT_FAILED` update rolled back their rows (0), while an unfenced status change kept both (2).
