# AgentBus Go Core (Strangler Bus spike)

Optional high-performance control plane: SQLite event store + MCP stdio serve.

## Build

Requires Go 1.26+:

```bash
export PATH="$HOME/.local/go/bin:$PATH"   # if installed to user prefix
cd go-core
make tidy test build
# → bin/agentbus-go-serve
# → bin/agentbus-go-worker
```

## MCP serve (`--engine go`)

```bash
export AGENTBUS_WORKSPACE=/path/to/workspace
# optional: export AGENTBUS_GO_SERVE=$PWD/go-core/bin/agentbus-go-serve
agentbus serve --engine go
```

## Wake worker (PRD v0.12 — non-LLM)

```bash
export AGENTBUS_GO_WORKER=$PWD/go-core/bin/agentbus-go-worker
agentbus worker init --to grok
agentbus worker once          # → .agentbus/WAKE.json
agentbus worker up            # long-running fsnotify+poll
agentbus worker sleep|wake|status
```

See [docs/WAKE.md](../docs/WAKE.md).

Wake receipts under `.agentbus/wake-dispatch` bind progress to a versioned hash
of immutable event metadata and canonical JSON payload, not just the event ID.
After a database restore, retained receipts for changed events supply no prior
action or webhook progress; fresh progress replaces them under the existing
lease fences. Matching events retain completed actions and webhook delivery
identity, with no mandatory replay of byte-identical restored events. Unbound
legacy receipts, unsupported receipt identities, and conflicting snapshot or
mailbox records require explicit operator reconciliation and hold the cursor.
Restore does not automatically rewind operator-owned worker cursor files.

## Scope

| Implemented | Not yet |
|-------------|---------|
| EventStore Publish/Poll/Status | HITL, SLA, RBAC, mcpsafe on Go serve |
| Single-writer goroutine | Full MCP tool surface |
| **agentbus-go-worker** filter/cursor/WAKE/sleep/leases | MCP session notifications |
| Content-Length JSON-RPC stdio | Full pytest parity suite |

Module: `github.com/onicarps/agentbus-go`
