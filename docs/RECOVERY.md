# Source connections, inspection and recovery

Outbox capture and routing require a source connection that acquired shared
restore exclusion **before** opening SQLite and retains it until physical close.
Managed `EventStore` connections already do this. For lower-level integration
against an initialized workspace, use the guarded opener, not `sqlite3.connect`:

```python
from contextlib import closing
from agentbus.source_connection import open_source_connection
from agentbus.task_outbox import install_capture, route_pending

with closing(open_source_connection(workspace, autocommit=True)) as source:
    install_capture(source, [("codex", "agy")], workspace=workspace)
    route_pending(source, workspace / "inbox.db", workspace=workspace)
```

The opener does not initialize the event schema. Existing raw connections cannot
be retroactively enrolled, and SQLite's transaction context manager does not
close them. Close old handles and reopen through the supported API. A failed
physical close retains restore exclusion until a successful retry or process
exit; there is no deadline-based unlock.

Workspace-bound read-only inbox inspection requires an initialized
`.agentbus/restore.lock`; if absent, initialize the workspace through normal
`agentbus init --workspace /path/to/project` setup before retrying. Inspection
itself never creates the missing mutex. Standalone inbox inspection remains
supported. Malformed workspace UUIDs produce an error without creating trust
state. Offline UUID reconciliation uses
`agentbus doctor --workspace /path/to/project --reconcile-workspace-id
--expected-legacy-id UUID --expected-signed-id UUID`, serializes with normal
UUID opens and preserves the PostHog cursor. Retain a pending reconciliation
journal and resolve its diagnostic rather than deleting it to bypass refusal.

Online `backup_paired_databases` requires **both** the events DB and inbox DB to
already use WAL on a supported SQLite runtime. DELETE/TRUNCATE/PERSIST and mixed
pairs are refused, never silently converted. `AGENTBUS_SQLITE_JOURNAL=DELETE`
can support ordinary event-store use on an unpatched runtime, but cannot make an
online paired backup eligible. Provision or explicitly migrate both stores to
WAL under your maintenance procedure first; the API adds no offline backup path.
Paired restore remains offline, requires all existing handles closed, and is
disabled on Windows. Recovery deletes only validated restore-owned staging;
unproven legacy staging and crash evidence may require operator inspection.

Runner retries with an unrecorded duplicate ACK and anonymous same-chain legacy
budget counts refuse for explicit reconciliation, without changing accounting.
Do not assign anonymous counts to an event or discard checkpoint/budget evidence
to force a retry. Recorded events remain idempotent; empty/new-chain legacy
accounting and ordinary constant-time recording remain supported.

Paired restore is not supported on Windows. See [restore safety](RESTORE_SAFETY.md) for details.
