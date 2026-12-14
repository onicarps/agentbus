# AgentBus Roadmap

**Current release:** v0.30.1 (December 2026)

AgentBus is pre-1.0. The goal is local multi-agent coordination you can trust without watching it: one SQLite event log in your project, a terminal dashboard, and a gate in front of anything risky.

## Shipped

- **Local event log.** SQLite-backed pub/sub over MCP with schemas, attachments, tracing, and a CLI.
- **File reservations.** Advisory leases so two agents don't edit the same file at once.
- **Human approval gates.** Rules that pause matching handoffs until you approve or reject them.
- **Roles and permissions.** Per-topic permissions, SLA timeouts, dead-letter handling.
- **Terminal dashboard.** Live event stream, payload detail, pending approvals, and a God View of a running swarm.
- **One-command setup.** `agentbus` sets up a project, connects your AI tools, and opens the dashboard. Discovery and connection are preview-first and refuse to touch user-scope config without an explicit flag.
- **Signed producer identity (AgentID).** Ed25519 envelopes, root-signed policy, enrollment, rotation, revocation, and verify-at-read for restricted topics.
- **Durable task routing.** Task inbox and outbox with fenced leases, backpressure, paired backup, and recovery.
- **Clients.** Python SDK, TypeScript client, and a non-blocking Jupyter client. Go serve and worker binaries as operational helpers.

## Next

- **Finish the isolated broker.** The broker, socket protocol, and offline root ceremony exist on Linux. What is missing for a supported strict deployment: active strict-readiness probes, broker transports in the Python, Go, and TypeScript clients, and a deployment story with distinct service users, systemd units, and a rollback drill. Non-Linux hosts stay in audit or protected mode.
- **Durable consumers.** Consumer groups, claim and ack, replay, and lag reporting on top of the existing event log.
- **Versioned event envelope.** One canonical envelope with generated contract types for Python, TypeScript, and Go, plus cross-language conformance tests.
- **Operational depth.** Metrics export, integrity check and backup tooling, and per-topic retention and redaction hooks.

## Not planned

- A hosted service or an encrypted multi-machine bridge
- A web dashboard (the terminal dashboard is the interface)
- Framework-specific adapters without a demonstrated use case
- A stable 1.0 API before the envelope and consumer contracts have been used in anger
- Performance tuning before the correctness baselines exist

## Roadmap policy

Every item above should have a real use case and an owner, a written contract or acceptance criterion, failure-mode coverage, independent review, and an outcome recorded in git and the release notes.
