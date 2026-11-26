"""Pytest wrapper for factory MCP integration validation."""

from __future__ import annotations

import pytest

import io
import json
import queue
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent))
from factory_validate import MCPClient, _ensure_token, run_validation  # noqa: E402


@pytest.mark.integration
def test_factory_mcp_validation_green():
    results = run_validation()
    assert results.failed == 0, results.results


@pytest.mark.integration
def test_two_second_mcp_lease_after_exact_reported_wait(tmp_path):
    client = MCPClient(tmp_path, token=_ensure_token(tmp_path), label="ttl-controlled")
    client.start()
    try:
        for iteration in range(5):
            resource = str(tmp_path / f"ttl-{iteration}")
            acquired = client.call_tool("agentbus_lock_acquire", {
                "resource": resource, "owner_id": "droid-a", "ttl_seconds": 2,
            })
            assert acquired.get("acquired") is True, acquired
            expiry = datetime.fromisoformat(acquired["expires_at"].replace("Z", "+00:00"))
            wall, mono = datetime.now(timezone.utc), time.monotonic()
            deadline = time.monotonic() + 10
            while True:
                requested = datetime.now(timezone.utc)
                budget = deadline - time.monotonic()
                assert budget > 0, "lease expiry observation timed out"
                status = client.call_tool("agentbus_lock_status", {"resource": resource}, timeout_seconds=budget)
                if requested >= expiry or (status.get("locked") is False and datetime.now(timezone.utc) < expiry):
                    break
                remaining = (expiry - datetime.now(timezone.utc)).total_seconds()
                if remaining > 0:
                    time.sleep(min(0.1, remaining))
            evidence = {
                "iteration": iteration, "advertised_expiry": expiry.isoformat(),
                "response_at": wall.isoformat(), "requested_at": requested.isoformat(),
                "monotonic_elapsed": time.monotonic() - mono,
                "wall_elapsed": (requested - wall).total_seconds(), "status": status,
            }
            print(json.dumps(evidence, sort_keys=True))
            assert requested >= expiry, evidence
            assert status.get("locked") is False, evidence
            successor = client.call_tool("agentbus_lock_acquire", {
                "resource": resource, "owner_id": "droid-b", "ttl_seconds": 60,
            })
            assert successor.get("acquired") is True, successor
            assert successor["lease_id"] != acquired["lease_id"]
            assert client.call_tool("agentbus_lock_renew", {
                "resource": resource, "owner_id": "droid-a", "lease_id": acquired["lease_id"],
            }).get("renewed") is False
    finally:
        client.stop()


def test_validator_does_not_mistake_notifications_or_stale_responses_for_status():
    client = MCPClient(Path("/tmp/not-opened"))
    client._next_id = 3
    client._proc = SimpleNamespace(stdout=io.BytesIO(
        b'{"jsonrpc":"2.0","method":"notifications/progress"}\n'
        b'{"jsonrpc":"2.0","id":2,"result":{}}\n'))
    assert client._read_response()["id"] == 2
    client._reader.join(timeout=1)
    assert not client._reader.is_alive()
    client._responses.put({"jsonrpc": "2.0", "id": 1, "result": {}})
    # Discard the EOF queued after the first fake stream.
    assert client._responses.get_nowait() is None
    with pytest.raises(RuntimeError, match="unexpected MCP response id"):
        client._read_response()


def test_validator_response_wait_honors_remaining_budget_even_with_notifications(monkeypatch):
    client = MCPClient(Path("/tmp/not-opened"))
    client._proc = SimpleNamespace(stdout=object())
    client._reader = object()  # Deliberately no responding child.
    clock = [100.0]
    timeouts = []
    monkeypatch.setattr("factory_validate.time.monotonic", lambda: clock[0])

    class FakeQueue:
        def get(self, timeout):
            timeouts.append(timeout)
            if len(timeouts) == 1:
                clock[0] += 0.015
                return {"jsonrpc": "2.0", "method": "notifications/progress"}
            raise queue.Empty

    client._responses = FakeQueue()
    with pytest.raises(TimeoutError, match="MCP response deadline"):
        client._read_response(timeout_seconds=0.02)
    assert timeouts == pytest.approx([0.02, 0.005])


def test_validator_times_out_when_real_child_never_replies():
    client = MCPClient(Path("/tmp/not-opened"))
    client._proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        with pytest.raises(TimeoutError, match="MCP response deadline"):
            client._read_response(timeout_seconds=0.02)
    finally:
        client.stop()
    assert client._proc.returncode is not None


def test_validator_records_ttl_timeout_and_restarts_client(tmp_path, monkeypatch):
    import factory_validate

    clients = []

    class FakeClient:
        def __init__(self, workspace, *, token=None, label="client"):
            self.label = label
            self.stopped = False
            clients.append(self)

        def start(self):
            pass

        def stop(self):
            self.stopped = True

        def call_tool(self, name, arguments, **kwargs):
            if name == "agentbus_lock_status":
                raise TimeoutError("injected status timeout")
            if name == "agentbus_lock_renew":
                return {"renewed": True}
            if name == "agentbus_lock_acquire":
                if arguments.get("auth_token") or arguments["resource"].startswith("/tmp/outside"):
                    return {"acquired": False}
                if arguments.get("ttl_seconds") == 2:
                    return {"acquired": True, "lease_id": "short", "expires_at": datetime.now(timezone.utc).isoformat()}
                if arguments.get("owner_id") == "droid-b":
                    return {"acquired": False}
                return {"acquired": True, "lease_id": "lease"}
            return {}

    monkeypatch.setattr(factory_validate, "MCPClient", FakeClient)
    monkeypatch.setattr(factory_validate, "_ensure_token", lambda workspace: "token")
    monkeypatch.setattr(factory_validate.time, "sleep", lambda _: None)
    result = run_validation(tmp_path)
    ttl = [entry for entry in result.results if entry[1] == "TTL expired (no heartbeat)"]
    assert len(ttl) == 1 and ttl[0][0] == "FAIL" and "injected status timeout" in ttl[0][2]
    assert clients[0].stopped
    assert any(client.label == "primary-restarted" and client.stopped for client in clients)
    assert any(entry[1] == "Auth enforcement (wrong token)" for entry in result.results)
    assert any(entry[1] == "3+ concurrent droids hammer (no deadlock)" for entry in result.results)
