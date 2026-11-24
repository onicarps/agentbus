# PostHog outbound telemetry

AgentBus v1 exports allowlisted operational metadata from its durable event log.
It does not expose an inbound webhook or grant authority from PostHog alerts.

## Configure

```bash
export AGENTBUS_WORKSPACE=/path/to/workspace
export POSTHOG_PROJECT_API_KEY=phc_project_key
export POSTHOG_HOST=https://us.i.posthog.com  # default

agentbus posthog test
agentbus posthog status
agentbus posthog stream
```

## Read-only analytics queries

The optional analytics interface uses only PostHog's HogQL query endpoint. Set
`POSTHOG_PERSONAL_API_KEY` (preferred) or `POSTHOG_PROJECT_API_KEY`, plus the
numeric `POSTHOG_PROJECT_ID`. The key is sent as a bearer credential only to
the configured PostHog host and is never included in command output.

```bash
agentbus posthog query --preset swarm_health --time-range 7d --format summary
agentbus posthog query --preset agent_throughput --format table
agentbus posthog report --preset weekly_digest
```

Curated presets are the primary interface. Advanced `--sql` use is deliberately
restricted to read-only, time-bounded queries with allowlisted scalar telemetry
properties; raw `properties` dictionaries and wildcard projections are rejected.
All queries have a maximum 5 s request, a default 50-row limit and 100-row
ceiling. Event queries must carry a `timestamp >=` predicate; raw result fields
that could contain secrets or event payloads are removed before output.

`POSTHOG_TELEMETRY_ENABLED=false` disables delivery. Configuration is read only
from `AGENTBUS_WORKSPACE/.env` (when present), never from the current directory.
Query credentials are sent only to `*.posthog.com`, or a localhost development
receiver. Optional tuning variables
are `POSTHOG_BATCH_SIZE` (default 50) and `POSTHOG_POLL_INTERVAL_SECONDS`
(default 2). Plain HTTP is rejected. A local development receiver may be used
only with `POSTHOG_ALLOW_INSECURE_DEV=true` and a loopback hostname.

The cursor is atomically persisted at `.agentbus/posthog_cursor.json` after a
successful HTTP 200 response. Non-retryable 400/401/403/422 batches are recorded
without event content in `.agentbus/posthog_quarantine.jsonl`. A singleton lock
is held at `.agentbus/posthog_streamer.pid`.

## Reconcile a legacy workspace UUID

If the telemetry UUID predates a different signed AgentID workspace UUID,
normal store/exporter startup refuses the mismatch without changing the cursor.
Do not delete either UUID or reset `posthog_cursor.json`.

Stop all workspace clients and the PostHog streamer. Independently confirm the
legacy UUID in `.agentbus/workspace_id` and the intended signed UUID in the
verified identity policy, then explicitly bind them:

```bash
agentbus doctor --workspace /path/to/workspace --reconcile-workspace-id \
  --expected-legacy-id LEGACY-UUID --expected-signed-id SIGNED-UUID --json
```

The command verifies the signed trust state, excludes open database clients and
the streamer, journals the original cursor, and adopts the signed UUID while
preserving its event position, counts, timestamps, and unknown fields. It does
not rewrite trust policy, export data, or replay already exported events.
An interrupted repair blocks normal startup: rerun the exact command to finish.
The completed journal remains as `workspace_id_reconciliation.*.json`.
Future exported records use the signed UUID; historical remote UUIDs are not
rewritten. Invalid signatures, unexpected UUIDs, and conflicting cursors refuse
repair rather than guessing a binding.

## Privacy contract

The exporter uses a separate allowlist for each event taxonomy. Handoff summary
text, prompts, completions, stack traces, raw URLs, credentials, artifacts, and
person profiles are never serialized by v1. `POSTHOG_CAPTURE_PROMPTS` is parsed
for forward-compatible configuration but v1 remains metadata-only even when it
is set; content export requires a later, explicit privacy-reviewed schema.

Supported output events are `swarm_handoff_dispatched`, `swarm_qa_verdict`,
`$ai_generation`, and `swarm_lock_event`. UUIDv5 identifiers make restart replay
idempotent in PostHog.

## LLM generation telemetry

Runner turns emit `$ai_generation` records containing only model/provider,
numeric token counts, latency, deterministic USD estimate, error state,
and the causation event trace ID. Prompt and completion content is never put in
the event.

Cost estimates use the dynamic OpenRouter-backed catalog (`agentbus pricing sync`),
which caches 440+ models in `.agentbus/pricing_cache.json`. When offline, a static
fallback catalog (`agentbus_pricing_v1`) covers common frontier models across
OpenAI, Anthropic, Google, DeepSeek, Meta, and Qwen. An unknown model reports
`$ai_cost_usd: 0.0` with `$ai_cost_source: unpriced`.

Manage pricing via CLI:
```bash
agentbus pricing sync        # Fetch live rates from OpenRouter
agentbus pricing status      # View cache and model count
agentbus pricing estimate <model> --input-tokens N --output-tokens N
```
