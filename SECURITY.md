# Security Policy

## Supported versions

AgentBus is pre-1.0. Security fixes land on the latest release only.

| Version | Supported |
|---------|-----------|
| 0.30.x  | Yes       |
| < 0.30  | No, upgrade to the latest release |

## Reporting a vulnerability

**Do not** open a public GitHub issue for security vulnerabilities.

Open a [GitHub Security Advisory](https://github.com/onicarps/agentbus/security/advisories/new) with:

- Description of the issue
- Steps to reproduce
- Impact assessment (if known)

We aim to acknowledge reports within **72 hours**.

## Scope

In scope:

- The `okf-agentbus` Python distribution (import package `agentbus`, `src/agentbus/`)
- The MCP stdio server, the CLI, and the terminal dashboard
- The local broker in `src/agentbus/broker/` and its Unix-socket protocol
- The loopback wake-ingress HTTP endpoint
- Workspace token authentication (`{workspace}/.agentbus/token`)
- AgentID signing, trust policy, and the enrollment ceremony (`identity.py`, `ceremony.py`)
- The advisory lease store (`leases` table in `events.db`)
- The `@agentbus/agentbus-client` TypeScript client

Out of scope:

- Third-party MCP clients and agent runtimes (Cursor, Claude Code, Codex, Hermes, and so on)
- Workspace content you publish to topics
- Hooks, adapters, or scripts you write around AgentBus
- Any deployment where mutually distrusting runtimes share one Unix account (see the limits below)

## Threat model

AgentBus is built for **local, single-user workspaces** on one machine. It keeps agents on one project from overwriting each other's files or acting before you have looked at what they are about to do.

What it assumes:

- Persistence is SQLite under `{workspace}/.agentbus/`
- The agents you coordinate are cooperative programs running under your account
- You watch the dashboard or the event log when a decision matters

Boundaries it enforces:

- **Workspace token.** `{workspace}/.agentbus/token`, written mode `0600`. Publish and lock mutations require it when auth is enabled (`AGENTBUS_AUTH`, default `auto`; `off` disables the check). Read operations (poll, status, lock status) are unauthenticated.
- **AgentID.** Ed25519 signatures over RFC 8785 canonical envelopes, a root-signed workspace policy, and verify-at-read for restricted topics. Local private keys are mode `0600` and are development and audit signers, not an isolation boundary.
- **Isolated broker (Linux/POSIX).** A Unix stream socket, mode `0660` inside a `0750` directory. Every connection's kernel peer credentials are read with `SO_PEERCRED`, resolved to a symbolic principal in the signed policy, and must match an enrolled AgentID key. The broker owns authoritative writes, so a caller-supplied producer id or credential field is ignored.
- **Wake ingress.** Loopback-only HTTP (`localhost`, `127.0.0.1`, `::1`), two fixed paths, a 256 KiB body cap, a bearer token compared with `secrets.compare_digest`, and a signed runtime capability in protected and strict mode.
- **Outbound telemetry.** The PostHog exporter runs only when a project key is configured, sends allowlisted operational metadata with payload text redacted, refuses plain HTTP, and has no inbound webhook path. `POSTHOG_TELEMETRY_ENABLED=false` disables delivery. See [docs/POSTHOG.md](docs/POSTHOG.md).

Known limits we accept:

- **Advisory leases are cooperative.** A lease records who is working on a file. It does not take an OS-level mutex, so a client that ignores leases can still write the file. They coordinate agents you trust; they do not sandbox agents you don't.
- **Shared Unix account means tamper evidence, not isolation.** When mutually distrusting runtimes run under one UID, file permissions and same-UID sockets show you that something changed; they do not stop it. Strict readiness needs distinct OS principals or equivalent container isolation. `agentbus doctor` reports `strict_ready=false` on a shared-UID host, and that report is accurate.
- **Hash chaining is tamper-evident, not tamper-proof.** `agentbus verify` checks hash continuity across retained events against the stored checkpoint. A local writer can recompute the whole chain, so comparing the reported head hash against an external record (a git commit, an external log) is what catches a rebuilt database.
- **A signature proves control of a key.** It does not prove model vendor, model name, persona, or that the agent's output is correct.
- **The Python server is authoritative.** The Go binaries are operational helpers and `agentbus-go-serve` does not claim feature parity. See [docs/SUPPORT.md](docs/SUPPORT.md).

Do not expose AgentBus beyond localhost without additional hardening. The full threat model and accepted residual risks are in the [AgentID trust-boundary ADR](docs/adr/2026-08-25-agentid-trust-boundaries.md).
