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

`--quarantine-active` still quarantines all restored active work, including work
otherwise authorized for replay. It does not change preserved DONE work.
Recovery uses the recorded staged pair and its digests, rather than accepting a
different policy during recovery.

Completion evidence is not an exactly-once guarantee for external side effects,
work completed without a durable DONE receipt, or work whose evidence has been
lost outside the retained database pair. Application-level idempotency remains
necessary.

## Adoption and leases

Adopting an unbound quarantined source delivery durably binds its canonical
inbox destination in the same source transaction as the ADOPTING reservation.
The binding precedes any inbox receipt and cannot be redirected on retry.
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

## Paired backup consistency and startup

Use the inbox that contains the source's acknowledged deliveries. Backup and
restore preflight require every DELIVERED key to have a matching inbox envelope
and digest, including when source retention has compacted the envelope. Adopted
deliveries also require their original adoption receipt. An empty second inbox
is not a valid replacement simply because its watermarks are lower. Inconsistent
pairs refuse before backup publication or live replacement. Do not clear a
destination binding, receipt or checksum to force acceptance.

Startup persists journal absence under the shared restore lock even when
another restorer removed the journal before this opener acquired its lock.
A directory-sync error still refuses startup before SQLite can create sidecars.

An elapsed, uncleared captured SLA pins source retention until its outcome is
durable. If its notice cannot be published, ordinary polling may continue but
does not expose that expired source as executable work or claim its timeout has
committed. Explicit expiry calls still report publication errors. Resolve the
notice/storage/authority error rather than deleting the source to reclaim space.
Approval expiry notice retries rotate through at most 100 retained intents per
poll, with durable cursor progress; unsuccessful intents are not discarded.
