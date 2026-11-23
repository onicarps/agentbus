# Wake plane — three layers

Classical **non-LLM** attention for multi-agent workspaces.  
Specs: PRD v0.12 (worker) · PRD v0.13 (webhook) ·  
[wake-session-bridge tech discussion](../../initiatives/agentbus/decisions/wake-session-bridge-tech-discussion-2026-07-16.md)

## Repo vs bus (critical)

| | Path |
|--|------|
| **This git repo** (implementation) | `.../projects/agentbus` — source, tests, this file |
| **Coordination workspace** (bus) | `.../okf_agent_workspace` — set `AGENTBUS_WORKSPACE` **here** for swarm |

Wake files and `events.db` for Agy/Grok/Hermes/Factory live under the **OKF root** `.agentbus/`, not under this repo’s `.agentbus/` (legacy local DB may exist; do not use it for multi-agent).

## Three planes (do not conflate)

| Plane | Mechanism | Guarantees | Non-goals |
|-------|-----------|------------|-----------|
| **Log** | SQLite `events.db`, MCP `publish` / `poll` | Durability, cursored delivery | Push into IDE chat |
| **Wake** | `agentbus-go-worker`: filter → lease → file and/or webhook | Attention artifact without loading a model | Starting an LLM turn |
| **Reason** | Agent session (Grok, Agy, Hermes, Factory) | Planning + tools | Auto-observe the bus |

**MVP product stance:** durable mailbox + optional bridge. IDE hosts are not forced into autonomous turns via MCP stdio.

```
publish(e)  →  durable log
match(w,e)  →  WAKE.<agent>.json  and/or  HTTP webhook
observe(WAKE|webhook|poll)  →  agent turn   ← session-bridge / human / runtime
ack        →  okf/handoff with causation_id = wake event_id
```

## Workspace hard constraint (DrvFS ban)

Canonical `AGENTBUS_WORKSPACE` **must** be on a native Linux (or native host) filesystem:

| Allowed | Forbidden |
|---------|-----------|
| `/home/...`, `/tmp/...`, project trees on ext4/btrfs/xfs | `/mnt/c`, `/mnt/d`, other WSL DrvFS |
| Native macOS/Windows paths for non-WSL installs | `/cygdrive/...`, bare `C:\...` via WSL |

Enforced at **EventStore open**, **CLI workspace resolve**, and **go-worker / go store open**.  
Break-glass only: `AGENTBUS_ALLOW_DRVFS=1` (unsupported; wake/SQLite not guaranteed).

## Day-0 (file wake)

```bash
export AGENTBUS_WORKSPACE=/home/you/okf_agent_workspace   # not /mnt/c
agentbus worker init --to grok
agentbus worker once          # drain → .agentbus/WAKE.json or WAKE.grok.json
agentbus worker up --config .agentbus/worker.grok.yaml
```

Swarm multi-agent:

```bash
agentbus up -d   # watch + grok-wake + agy-wake + hermes-wake per swarm.yaml
```

## Webhook wake (v0.13 — Hermes / Factory first)

Programmatic runtimes get push via HTTP. File wake remains the local durable signal when `on_task.write` is set.

```yaml
# .agentbus/worker.factory.yaml (excerpt)
wake_mode: webhook          # file | webhook
webhook_url: http://127.0.0.1:8787/agentbus/wake
on_task:
  - write:
      path: .agentbus/WAKE.factory.json
```

**Delivery policy**

- POST JSON body = same shape as `WAKE.json` (`event_id`, `payload`, `hint`, …)
- Timeout 5s · up to **3 tries** · exponential backoff (200ms, 400ms)
- Headers: `Content-Type: application/json`, `X-AgentBus-Event-Id`, `X-AgentBus-Worker-Id`
- If file write succeeded and webhook still fails → **log only**, cursor advances (poison-pill)
- If webhook-only (no write) and all tries fail → dispatch error

## Session bridge (zero LLM until a line prints)

MCP does **not** push into chat. Bridges:

```bash
# Grok (default OKF workspace, WAKE.grok.json)
./scripts/grok_wake_notify.sh

# Generic: AGENT + optional WAKE file
./scripts/wake_notify.sh grok
./scripts/wake_notify.sh agy
./scripts/wake_notify.sh hermes
./scripts/wake_notify.sh factory
```

Prints one line per new wake event for tmux / Grok `monitor` / human paste.

### Anti-pattern (v0.15 Phase A): tmux send-keys for autonomy

**Unsupported for autonomous agent-to-agent work.** Do **not** use `tmux send-keys`
(or similar stdin injection) to drive interactive CLIs as background workers.

| Why | Effect |
|-----|--------|
| Concurrency collisions | Human typing / model generation races with injected keys |
| Structure loss | Drops `causation_id` / `trace_id` into raw terminal text |
| UX mismatch | Interactive TUI ≠ headless daemon |

**Supported path:** durable log + wake (file/webhook) + **headless runner**  
(`agentbus run` — Phase B skeleton; Hermes/Factory adapters Phase C/D).  
tmux notify scripts remain **human attention** only.

## Ack convention

When replying to a handoff that woke you:

| Field | Value |
|-------|--------|
| Topic | `okf/handoff` |
| `causation_id` | **bus field** = wake `event_id` (not payload) |
| payload `from` / `to` | your producer / requester |
| payload `summary` | what you did |

Do **not** invent a separate `okf/wake-receipt` topic (product decision 2026-07-16).

## Defaults

| Setting | Value |
|---------|--------|
| Engine | Go (`agentbus-go-worker`) |
| Idle auto-sleep | **off** (`idle_sleep_after_minutes: 0` or null) |
| Poll fallback | 1500ms (`time.Sleep` paced, not only fsnotify) |
| Wake backlog | drain by default |
| max_event_age | 24h |
| Multi-worker | per-agent config + role-scoped lease |

## Headless runner (v0.15 Phase B/C)

```bash
# Echo adapter (CI-safe)
# adapter.type: echo

# Hermes adapter (Phase C) — isolated oneshot LLM turn
export AGENTBUS_WORKSPACE=/home/oni/okf_agent_workspace
agentbus run --config examples/runner.hermes.yaml --once
# or: agentbus run --config .agentbus/runner.hermes.yaml --once
```

| Adapter | Mechanism |
|---------|-----------|
| `echo` | No LLM — run log + ACK (CI) |
| `hermes` | `hermes chat -q … -Q --max-turns N` subprocess |
| `factory` | `droid exec -f prompt.md --skip-permissions-unsafe -o text` (default; or `--auto high` when `skip_permissions: false`) |
| `grok` | `grok --prompt-file … --always-approve --max-turns N` (Phase E) |
| `agy` | `agy --print … --print-timeout …` (Phase E) |
| `aider` | `aider --message …` SRE/health (optional) |
| `codex` | `codex exec -C … --ephemeral --json -` with the fenced prompt on stdin |
| `pi` | `pi --print --no-session --no-approve --no-extensions @prompt.md` by default |

```bash
# Factory / Grok / Agy
agentbus run --config examples/runner.factory.yaml --once
agentbus run --config examples/runner.grok.yaml --once   # wake_file default
agentbus run --config examples/runner.agy.yaml --once
agentbus run --config examples/runner.codex.yaml --once
agentbus run --config examples/runner.pi.yaml --once
```

Codex and Pi default to no approval bypass. Pi project-file trust and extension
loading require explicit trusted runner configuration. Event summaries and
payload fields are serialized in a dedicated untrusted-data block; they cannot
replace the runner identity or standing-order section.

Tech design: Phase B–F under `initiatives/agentbus/decisions/v0.15-*.md`  
Dual intake: `webhook_queue` | `wake_file`.

### Swarm composition (Phase F)

`.agentbus/swarm.yaml` may declare runners with **`enabled: false`** (default off):

```yaml
hermes-runner:
  enabled: false   # set true to dogfood
  command: "agentbus run --config .agentbus/runner.hermes.yaml"
```

`agentbus up` skips disabled services (listed in `skipped`). Wake plane stays on.

## Async suspend / await (v0.16)

Cooperative **continuation-passing** waits (no LLM session freeze).

```bash
# Inside a headless turn (AGENTBUS_WAKE_EVENT_ID set by adapter):
agentbus await \
  --expect-from pi \
  --causation-id 412 \
  --action-type qa_verdict \
  --action-result green \
  --timeout-hours 4
# exit 75 → runner publishes RUNNER_SUSPEND + durable WaitRegistration
```

| Piece | Behavior |
|-------|----------|
| Drop file | `.agentbus/runs/<event_id>/await.json` |
| Wait store | `.agentbus/waits/<wait_id>.json` |
| Fulfill | Predicate match (`from_any` + `causation_id`); privileged gates also require a verified signed typed action |
| Timeout | Default 4h (max 24h) → `okf/dead-letter` `WAIT_TIMEOUT` + resume `status=timeout` |
| Resume wake | `payload.resume` locked keys; bus `causation_id` = stored `chain_key` (budget continuity) |
| Idempotency | `suspend-ack:{runner}:{event_id}` · `resume:{wait_id}:{fulfilled_by}` |

Design: `initiatives/agentbus/decisions/v0.16-async-suspend-design.md`

## Resilient messaging (retry + DLQ)

Product-side protection against lock storms and failed push delivery (Agy GO 2026-07-22).

| Layer | Behavior |
|-------|----------|
| **Publish retry** | `EventStore.publish` retries transient SQLite `locked`/`busy` with exponential backoff + full jitter (`agentbus.retry`; env `AGENTBUS_PUBLISH_*`) |
| **Runner ACK** | `publish_or_spill` — on exhaust, mark wake done + write spillover (no crash, no infinite hammer) |
| **Webhook** | Go worker: 3 tries, full-jitter backoff; final fail → `okf/dead-letter` **`RETRY_EXHAUSTED`** + spillover |
| **Spillover file** | `.agentbus/dead-letter/spillover.jsonl` (JSONL) when bus publish cannot accept DLQ |
| **ACK storm breaker** | Inbound summaries starting `RUNNER_ACK` / `RUNNER_ERROR` / `RUNNER_SUSPEND` / `NO-OP` / `TERMINAL_IDLE` / `CHAIN_BREAK` → skip LLM + no re-ACK (`ops_noise`) |

Decision: `initiatives/agentbus/decisions/agy-resilient-messaging-go-2026-07-22.md`

## Anti-patterns

- Cron a full coding agent to `poll` an empty bus every minute  
- Put the bus on `/mnt/c` and expect reliable wake  
- Assume `WAKE.json` injects an IDE turn without a bridge  
- Dual workspaces (`projects/agentbus` vs OKF root) for the same swarm  
- **`tmux send-keys` / stdin injection for autonomous multi-agent turns**  

### Inbox write contention

`AGENTBUS_INBOX_WRITE_TIMEOUT` sets the maximum retry time in seconds for an
inbox write under SQLite lock contention. It must be a positive finite number;
the default is 10 seconds on all platforms.

Production claims and renewals sample wall time after acquiring the write
transaction. Lock waits therefore neither consume a new lease nor allow an
expired lease to be renewed using a stale pre-lock timestamp. Explicit
`now_ms` arguments remain trusted, deterministic test hooks. Completions also
sample under the write lock, avoiding stale-clock rejection after contention.

### Experimental inbox backup and restore

Paired backups sync both snapshot files and the manifest before returning success;
on supported POSIX filesystems they also sync the publication directories.
The staged pair must pass the same
generation, checksum and causal-watermark validation used by restore before
publication. Backup also validates the retained event chain on the private copy
before publishing any destination files. Restore preflight checks the retained
event hash links from the recorded checkpoint, not consecutive numeric event
IDs. `verify-chain` still reports numeric `gaps` for diagnostics, but a gap
alone does not invalidate an otherwise linked chain. Missing predecessors
and altered event bodies are rejected.
Both resolved restore targets, events and inbox, must remain inside the locked
workspace and must not alias `.agentbus/restore.lock`. A nested inbox must use
its nearest canonical workspace lock, not an explicit parent workspace's lock;
backup, restore and inbox construction enforce the same domain. Recovery rejects unsafe
targets and records manual intervention before touching either database.
Restore also checks the destination UUID against configured signed trust state
without rewriting either identity. A cross-workspace override does not authorize
repairing a legacy/signed identity mismatch.
An unresolved snapshot delivery or adoption retains its destination binding,
including when the inbox commit already completed. Restore refuses a different
inbox path rather than clearing bindings or receipts. Complete/reconcile those
intents at their original destination before moving a restored pair.

Windows paired restore and interrupted-restore recovery are disabled with an
explicit unsupported-operation error before acquiring locks, creating staging,
checkpointing databases or deleting rollback data. The current implementation
does not establish durable swap/journal/rollback ordering. A successful native
directory flush alone is not power-loss proof. Preserve existing restore journals
and rollback copies for manual recovery; startup refuses unresolved Windows
restore state rather than modifying it. Ordinary stores without restore state
and backup creation are not disabled by this gate. Backup creation on Windows
does not provide a directory-publication power-loss guarantee.

Stop all publishers, routers, inbox users and non-cooperating raw SQLite clients
before restore, including idle readers. After a crash on a supported platform,
`agentbus task restore SNAPSHOT --workspace WORKSPACE --inbox PATH --reason TEXT`
recovers hot rollback journals and checkpoints committed WAL frames while holding
the exclusive workspace restore lock. SQLite, not manual sidecar deletion, makes
the live pair standalone before rollback copies are made. Busy checkpoints,
unsafe sidecar links or failed integrity checks abort before replacement.
Never delete `-wal`, `-shm` or `-journal` files to force restore. Use
`--keep-previous` to retain the recovered pre-restore pair in `.agentbus/.rollback`.

Restore remains snapshot-bounded: post-snapshot tasks and events are rolled
back, while issued ID high-water marks are retained to prevent reuse.
The inbox clock high-water mark is also retained as the maximum of the live
and snapshot values within one recovery generation, including when the snapshot
has no clock table or row. A newer explicitly accepted live recovery generation
keeps its own watermark, wall/continuous sample and boot identity together,
including an operator-accepted backward correction.
Restore is not an implicit operator clock reset; backward-clock rejection
continues to apply after restore and interrupted-swap recovery.
Operators and external consumers must reconcile post-snapshot effects.
Aborted staging removes private database copies and their SQLite sidecars;
the restore journal and durable rollback copies remain for startup recovery.
On POSIX, cooperating Python and Go openers sync journal absence under the shared
restore lock before admitting database writers. A failed completion-directory
sync blocks startup until that sync can succeed. This ordering is not a claim
of physical power-loss testing or unsupported filesystem guarantees.
Shadow inboxes are initialized and marked privately before a no-replace
publication, so an existing destination is never overwritten. Native atomic
no-replace moves on Linux, macOS and Windows avoid a two-hard-link interruption
window. Unsupported platforms/filesystems refuse publication rather than
falling back to an unsafe overwrite or link/unlink sequence.

### Experimental inbox clock recovery

Within the existing backward-clock tolerance, lease and operator transitions
use the persisted time high-water mark so an observed expiry cannot be undone.

If an inbox reports an unhealthy clock, stop its workers and investigate the
host clock and outstanding leases before trusting a new baseline. An operator
can record the intervention with `agentbus task clock-recover --inbox PATH
--actor NAME --reason TEXT` (reason at most 500 characters). Recovery does not
decide task outcomes. It resets the time high-water mark to the trusted clock,
increments outstanding claim fences, clears their owners and leases, moves
CLAIMED work to QUARANTINE, and atomically increments a persisted recovery
generation. Quarantined work is not automatically claimable; reconcile any
potentially running work before an explicit, reasoned redrive. Already-open
inboxes observe that generation and reset their local error latch and baseline
on their next lease operation. A later clock jump
without another operator recovery still blocks lease operations.
Recovery audit entries are protected from normal SQL update and deletion, but
an actor with database schema or file access remains trusted. On platforms
without a readable boot identity, reset detection fails closed and may require
operator recovery. Explicit `now_ms` inputs are a trusted internal test hook;
production callers must use system time.
macOS boot detection uses the kernel's `kern.bootsessionuuid` when available;
native macOS verification remains pending.

For shadow parity, `since_event_id` is an exclusive event creation baseline
applied to events, outbox, and inbox alike. An approval published later for an
older event remains excluded; choose a baseline before the oldest pending
approval of interest, or omit it to check all retained history.

### SQLite runtime and journal mode

EventStore WAL mode requires SQLite 3.44.6–3.44.x, 3.50.7–3.50.x, or 3.51.3 and later. On an older or otherwise unpatched runtime, set `AGENTBUS_SQLITE_JOURNAL=DELETE` to switch an existing WAL database and operate without WAL. `AGENTBUS_ALLOW_UNSAFE_SQLITE=1` overrides the WAL safety check for non-authoritative use; it does not patch SQLite. Durable TaskInbox uses WAL and has its own runtime safety requirements.

Python and Go EventStore writers and capture installation use
`synchronous=EXTRA`: this also syncs the rollback-journal directory after a
DELETE-mode commit and is equivalent to FULL in WAL mode
([SQLite documentation](https://www.sqlite.org/pragma.html#pragma_synchronous)).
TaskInbox uses WAL with `synchronous=FULL`.
Capture installation and reopening a capture-enabled store select `DELETE`
instead of non-durable `MEMORY` or `OFF` journaling. Stop publishers before
installing capture so every writer reopens with this configuration. Python and
Go writers opened earlier in MEMORY/OFF mode reject publication after capture
installation; reopen them to obtain durable journaling. Python rechecks capture
under the publication/approval writer reservation, closing the installation race.
Go startup also checks capture under its schema writer reservation before any
schema or ledger writes. If installation raced journal selection, startup refuses
with a reopen error rather than writing under the stale unsafe mode.
Python warm opens use the committed schema version without migration writes.
Cold opens serialize PRAGMA setup using a bounded initialization mutex and
commit real schema migrations atomically, recording the version last.
Rejection/SLA timeout status, counters and notice publication share a writer
transaction; a failed notice leaves the source transition retryable. Parent SLA
clearance likewise commits only with the response insert.
Automatic approval expiry may instead retain a durable notice intent when
publication is unavailable. Retrying commits notice insertion and intent
acknowledgement together, so a crash followed by event retention cannot
republish a newly acknowledged notice. Failed insertion retains the intent.
Retention also pins any still-retained pre-upgrade notice whose intent has not
been acknowledged, allowing retry to reconcile it without republication.
Capture installation, routing and adoption check the source connection's actual
journal mode against the WAL runtime guard before source writes. Rollback modes
remain usable, and the explicit development environment override remains available.
Paired backup checks both live database journal modes against that same runtime
guard before reserving either writer, then rechecks under the paired reservations.

Experimental outbox capture supports exact, single direct recipients only.
Wildcard, broadcast, comma-separated, and whitespace-padded destinations are
not captured, including on approval. A direct resume keeps its `RESUME` routing
type. Reinstall capture with publishers stopped to replace earlier triggers;
this does not backfill events or delete previously captured rows.

Routing and quarantine adoption require the source connection's main database
to resolve to that workspace's `.agentbus/events.db`. An explicit
`TaskInbox(path, workspace=workspace)` requires the resolved inbox path to stay
inside the workspace and agree with its nearest canonical lock domain, before
taking its restore lock.
Routing holds a shared restore lock across the source snapshot, inbox commit and
source acknowledgment, even for raw SQLite callers. Each attempted delivery is
durably bound to its resolved inbox path before enqueue; interrupted delivery
must retry that path, not a second inbox. Preserve that path and database across
retries. An unconfirmed delivery from an older version must be reconciled before
switching destinations. Routing and adoption reject shadow-marked inboxes without
acknowledging delivery or reserving an adoption decision. Use isolated operational
copies for routing parity checks.

Routing distinguishes a source work handoff that subsequently expired from an
explicit control notification (`sys/*`, `okf/approval`, `okf/dead-letter`, or an
envelope published with `status=TIMEOUT_FAILED`). Controls retain their
backpressure bypass. A pending work handoff whose source is now
`TIMEOUT_FAILED` bypasses backpressure only as a terminal delivery: its inbox
envelope receives `status` and `sla_status` set to `TIMEOUT_FAILED`, and its task
is `CANCELLED`, never ordinary READY work. Payload and signed identity fields
are unchanged. The final source status check holds a writer reservation through
inbox commit and source ACK. This governs pending delivery, not retroactive
revocation of work already acknowledged as delivered before its SLA expired.
Inbox claims also exclude legacy READY rows whose envelope says `TIMEOUT_FAILED`;
explicit timeout notifications remain visible but unclaimable.

If an inbox commit survived a lost source ACK and its source has since expired,
retry terminalizes only unstarted work, including READY and QUARANTINE. Applying
the terminal envelope increments its fence; READY work becomes CANCELLED and
QUARANTINE work keeps its quarantine.
CLAIMED and DONE tasks keep their envelope, owner, lease, fence and receipt,
without extending the lease. Both stores audit unstarted-work transitions.
Conflicting immutable content still requires
quarantine resolution; timeout is not permission to overwrite unrelated work.
The source retains terminal status per delivery before pruning, including for
quarantined handoffs. Redrive/adoption after pruning cannot make timed-out work
executable. A terminal inbox envelope also cannot redrive to READY. Existing
captures gain this metadata on install, routing, adoption or retention; terminal
state already lost before this upgrade requires historical reconciliation.

Before routing, artifact names, types, UTF-8 sizes and content hashes must match
the complete `identity_envelope.signed.artifact_digests` set authenticated at
publication. Missing, extra, duplicate or damaged artifacts are quarantined and
audited as `artifact_digest_mismatch`, without delivery. Detached events use
their retained artifact copy after source pruning. This is not fresh signature
or authorization verification. Legacy handoff captures without a persisted
verified identity envelope are quarantined, not implicitly authorized; neither
redrive nor adoption bypasses that rule. Unsigned digest metadata is not an
authenticated declaration.
Adoption also checks the retained artifact set before reserving a decision.

An invalid adoption destination creates no reservation. Once an inbox write may
have committed, its reservation remains pinned to the same decision and path;
retry resumes from the durable receipt without replacing or fencing the task
again. If source work expired in the meantime, only unstarted work (including
READY and QUARANTINE) is terminalized and fenced; CLAIMED and DONE tasks preserve
their envelope, owner, lease, fence and receipt, without extending the lease.
Adoption must also match any retained delivery destination, not merely a
matching task key in another inbox.
An ineligible task with no receipt cancels its reservation. A new adoption
cannot reactivate work with retained restore completion evidence; explicit
completion reconciliation is required.

The [assignment 63952 implementation ledger](plans/2026-11-20-restore-routing-integrity-63952.md)
records claim dispositions, inherited review backlog and deferred platform gates.

### Workspace identity and legacy telemetry cursors

An explicit preferred workspace UUID must match configured signed trust state
before any identity file is created. Empty or invalid preferences are rejected
without publishing an ID. The workspace ID file must also match signed trust
state even when a preference was supplied.

Some legacy workspaces have an independent PostHog UUID and signed AgentID
UUID. Their coexistence is not authenticated evidence that they identify the
same workspace. Startup refuses that mismatch without rewriting signed state,
the ID file, or the nonzero telemetry cursor. Automatic reconciliation is not
implemented. Preserve all three and obtain an explicitly authorized, resumable
migration plan; do not delete the cursor, reset it to zero, or relabel it to
force startup. Telemetry event UUIDs also depend on the exporter workspace ID,
so a naive ID replacement changes replay deduplication keys.
