# Experimental paired-restore completion safety

Paired restore is offline and requires the exclusive workspace restore lock.
Existing store handles must close first. Windows paired restore remains disabled;
these changes do not establish native Windows or macOS power-loss guarantees.
Keep the original snapshot, recovery journal and rollback copies when recovery
reports an inconsistency. Never clear those artifacts to force writers to start.

## Completed work in an older snapshot

If a snapshot has READY or CLAIMED work that completed in the live inbox, the
default restore policy quarantines it. Its issued identifiers and envelope stay
unchanged, its fence advances, and its owner and lease are cleared. Inspect it:

```sh
agentbus task --inbox /workspace/inbox.db list --status QUARANTINE
```

Each reconciliation writes an immutable `task_audit` decision with the operator,
reason and evidence identifiers. `task_restore_completions` retains the original
DONE rows and their task audits, including completion evidence not present in
the older snapshot. The evidence is carried across subsequent restores, so
restoring the same snapshot again does not implicitly authorize replay.
If the snapshot predates the inbox receipt entirely, its restored pending source
intent cannot allocate a new task ID for the completed delivery. Redelivery is
quarantined as a source conflict and requires explicit reconciliation, rather
than fabricating a snapshot task or resetting its issued identifiers.

Two explicit policies are available, mutually exclusively:

```sh
agentbus task restore /backups/snapshot --workspace /workspace \
  --inbox /workspace/inbox.db --actor operator --reason "retain completed work" \
  --preserve-live-done

agentbus task restore /backups/snapshot --workspace /workspace \
  --inbox /workspace/inbox.db --actor operator --reason "intentional replay" \
  --allow-completed-replay
```

The corresponding library keywords on `restore_paired_databases` default to
`False`. Both overrides require the same workspace identity and identical task
ID, event ID, recipient and envelope in the completion evidence and snapshot.
Numeric-ID collisions alone
are not proof of work identity. Ambiguous work is quarantined by default;
override attempts refuse and require explicit identity reconciliation. A failed
staging attempt can leave a journal requiring `task restore --recover`.
Generic `task unstick` / `redrive_quarantined` does not reconcile retained
completion evidence, including ambiguous numeric-ID collisions. These tasks
stay quarantined. Use an explicit completion policy on a validated restore;
never delete the evidence to make generic redrive succeed.

`--quarantine-active` still quarantines all restored active work, including work
otherwise authorized for replay. It does not change preserved DONE work.
Recovery uses the recorded staged pair and its digests, rather than accepting a
different policy during recovery.

Completion evidence is not an exactly-once guarantee for external side effects,
work completed without a durable DONE receipt, or work whose evidence has been
lost outside the retained database pair. Application-level idempotency remains
necessary.

## Task fences across repeated restores

Restore carries forward per-task fence high-water marks in
`task_restore_fences`, even for task IDs absent from the installed snapshot.
Reinstating an older READY task cannot recycle a previously issued worker
fence. The private staged inbox merges both databases' retained history and
current task fences before the existing lease invalidation and completion
reconciliation. This metadata follows the same paired journal, digest,
rollback and recovery protocol, and is included in subsequent backups.
It has no task foreign key or automatic retention; deleting a task must not
erase its fence history while older snapshots can reinstate it.

Older inboxes and snapshots acquire this metadata during an upgraded restore,
without resetting the task schema version, identity or sequences. This cannot
reconstruct fences already lost through a pre-upgrade restore that removed
their last record. Reconcile and retire those old workers before restoring
such history. Fence validation does not stop external side effects already
in progress.

Cross-workspace restore keeps the destination clock sample, recovery generation
and rollback watermark, not the snapshot's unrelated clock history. This also
applies when the destination has only part of the clock guard, or no accepted
clock yet. Same-workspace recovery generations retain their existing ordering.
Importing a snapshot does not authorize an unapproved destination clock rollback.

## Operator clock recovery

`task clock-recover --actor ... --reason ...` accepts the corrected clock and
atomically advances the recovery generation. Previously CLAIMED tasks become
QUARANTINE with higher fences, cleared owners and cleared leases. Their old
workers can no longer renew or complete them, and idle workers cannot claim
them automatically. Independent READY work remains available. The immutable
clock-recovery audit retains the affected task identities and new fences.

This is distinct from healthy-clock source-ACK retries: clock recovery cannot
establish whether an old worker is still performing external actions. It does
not stop that worker or undo an external effect. Inspect the external outcome,
stop or reconcile old workers and establish safe downstream idempotency before
an explicit `task unstick` with the operator and reconciliation reason. A
clock-recovery reason alone is not a redrive decision. Completion-evidence
quarantines still require the separate completion reconciliation above.

## Adoption and leases

Adopting an unbound quarantined source delivery durably binds its canonical
inbox destination in the same source transaction as the ADOPTING reservation.
The binding precedes any inbox receipt and cannot be redirected on an ambiguous
retry. Its creation provenance is stored with the reservation, so a later
definite rejection (no replacement and no adoption receipt) can remove only a
binding created by that adoption. Reservation removal and binding cleanup share
one transaction. Pre-existing bindings, older reservations with unknown
provenance, and possibly committed receipts remain protected.
Normal delivered-timeout reconciliation and claim-time source expiry checks
therefore apply to adopted work as well.

`LeaseStore` uses the event writer's journal policy for fresh databases and
preserves existing supported journal modes. It enforces the existing runtime
safety check for WAL before schema or lease writes, including a mode change
after startup, and honors `AGENTBUS_SQLITE_BUSY_TIMEOUT`. An unsafe runtime does
not silently downgrade an existing WAL database to avoid the safety gate.
An explicit `AGENTBUS_ALLOW_UNSAFE_SQLITE=1` remains a non-authoritative
development/testing escape hatch, not a production remedy. A supported
rollback journal does not have WAL's runtime requirement; MEMORY/OFF modes do
not provide hard-crash durability.

Source acknowledgement retries do not cancel CLAIMED work or rewrite DONE
receipts when the source SLA elapses. The current lease, fence and immutable
envelope remain in force, without extending the lease. READY work is retired;
quarantined work keeps its terminal marker. A retained source timeout still
prevents a later requeued task from being claimed. Both normal routing and
adoption acknowledge the actual committed inbox envelope and digest.

Claim acquisition checks the committed owner, fence and current deadline after
the SQLite commit, before returning a grant; the broker repeats the same check
after token creation, before registering or returning the capability. An already
expired, undelivered grant returns no capability and is conditionally fenced back to READY with a
`claim_undelivered` audit, without counting a worker crash. A concurrent renewal
or replacement is not overwritten. Cleanup errors propagate without issuing a
capability. A process dying before delivery can leave a CLAIMED record; inspect
and reconcile it using the normal expired-claim controls. No finite check can
guarantee a lease remains live after the caller is scheduled again.

Quarantined source redrive validates the retained SHA-256 digest, captured
immutable identity, signed-field bindings and artifact digests inside its writer
transaction, sharing adoption's checks. An integrity error leaves the quarantine
OPEN and adds no redrive audit. This preserves prior authenticated capture, not
new authorization of a legacy unsigned envelope or a fresh replay-window check.

Configured EventStore `AGENTBUS_SQLITE_JOURNAL=OFF` selects DELETE instead:
workflow rollback must work even without inbox capture. A raw caller changing a
live connection to OFF is refused before guarded writes. MEMORY remains
rollback-capable but does not gain hard-crash durability; captured writes retain
their separate durable-journal requirement.

## Paired backup consistency and startup

Online paired backups require **both** live databases to use WAL, with a
WAL-safe SQLite runtime (or the explicit non-authoritative development override).
The API checks each mode before writer reservations and again while both
reservations protect the common snapshot cut. It refuses DELETE, TRUNCATE,
PERSIST and mixed WAL/rollback pairs, without converting either source or
publishing a snapshot. Long copy readers then do not block live publisher
commits; later events and inbox deliveries are excluded from the paired cut.
This does not eliminate ordinary brief writer contention while pinning that cut.
There is no separate offline backup API. An operator must deliberately configure
both sources for the supported WAL workload before retrying an online backup.

New restore journals durably record versioned, role-bound canonical staging
paths before staging creation. Normal cleanup and recovery remove only the
validated owned staging files and their sidecars, not similarly named files
beside an events alias. Unsafe ownership metadata refuses recovery and retains
the journal and rollback evidence. Legacy journals do not prove which staging
layout was owned, so recovery leaves those unproven staging artifacts untouched.
Retain and inspect such files rather than guessing their ownership or deleting
them to force a new restore. These rules do not lift the Windows restore hold.

Completion reconciliation reads live audits in one audit-ID-ordered pass, rather
than rescanning the audit table for every completed task. Audit order and retained
completion evidence are unchanged; this also works with pre-index snapshots.

Use the inbox that contains the source's acknowledged deliveries. Backup and
restore preflight require every DELIVERED key to have a matching inbox envelope
and digest, including when source retention has compacted the envelope. Adopted
deliveries also require their original adoption receipt. An empty second inbox
is not a valid replacement simply because its watermarks are lower. Inconsistent
pairs refuse before backup publication or live replacement. Do not clear a
destination binding, receipt or checksum to force acceptance.
Pending delivery bindings and all adoption reservation destinations must also
match the selected inbox before backup publication, not just during restore.
A capacity-paused intent can already be bound without a DELIVERED receipt.
Restore additionally requires matching shadow modes; it cannot convert a shadow
inbox into an operational one, or vice versa.

Startup persists journal absence under the shared restore lock even when
another restorer removed the journal before this opener acquired its lock.
A directory-sync error still refuses startup before SQLite can create sidecars.

An uncleared captured SLA pins source retention even before its deadline,
until a response clears it or its timeout outcome is durable. If its notice
cannot be published, polling other topics may continue, but the affected topic's
ordered page stops before that source. It neither exposes expired executable
work nor skips a source that a late reply could make visible again.
Explicit expiry calls still report publication errors. Resolve the
notice/storage/authority error rather than deleting the source to reclaim space.
Approval expiry notice retries rotate through at most 100 retained intents per
poll, with durable cursor progress; contention during cursor persistence keeps
the last committed cursor and does not discard queued notices or abort the
unrelated topic read. Other persistence errors still propagate.
Expired approval requests remain stored for expiry retry but do not occupy live
review pages. Pending requests with approval deadlines, future or elapsed, pin
the ordered retention suffix until approval or rejection commits. This also
protects expiry retries when authorization or durable notice publication is
unavailable. Legacy pending rows without a deadline keep their existing
retention policy.
Approval starts its SLA from a fresh clock sample after writer
reservation, also used for the approval-TTL check. Claim acquisition compares a
bound source's observed SLA deadline with its final effective clock without
invalidating an already active legitimate claim.
