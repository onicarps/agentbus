"""Exercise a causal swarm handoff in an isolated workspace.

The former standalone script hid its checks from pytest and targeted a fixed live
workspace. This test uses a temporary workspace and leaves live buses untouched.
"""

from agentbus.store import EventStore


def test_swarm_handoff_causation_and_idempotency(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        payload = {"from": "agy", "to": "codex", "summary": "Run diagnostics"}
        request, duplicate = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload=payload, idempotency_key="swarm-request", trace_id="swarm-trace",
        )
        repeated, duplicate_again = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={**payload, "summary": "A different retry payload"},
            idempotency_key="swarm-request", trace_id="swarm-trace",
        )
        reply, _ = store.publish(
            topic="okf/handoff", producer_id="codex", schema_version="1.0",
            payload={"from": "codex", "to": "agy", "summary": "Diagnostics complete"},
            causation_id=request.event_id, trace_id="swarm-trace",
        )
        assert not duplicate
        assert duplicate_again
        assert repeated.event_id == request.event_id
        assert repeated.payload == payload
        events = store.poll("okf/handoff", since_id=0)["events"]
        assert [event["event_id"] for event in events] == [request.event_id, reply.event_id]
        assert events[0]["payload"] == payload
        assert events[1]["causation_id"] == request.event_id
        assert [event["event_id"] for event in store.fetch_trace_events("swarm-trace")] == [
            request.event_id, reply.event_id,
        ]
