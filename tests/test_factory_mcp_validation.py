"""Pytest wrapper for factory MCP integration validation."""

from __future__ import annotations

import pytest

import io
import json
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
            time.sleep(2.5)
            requested = datetime.now(timezone.utc)
            status = client.call_tool("agentbus_lock_status", {"resource": resource})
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


def test_validator_response_wait_honors_remaining_budget_even_with_notifications():
    client = MCPClient(Path("/tmp/not-opened"))
    client._proc = SimpleNamespace(stdout=object())
    client._reader = object()  # Deliberately no responding child.
    client._responses.put({"jsonrpc": "2.0", "method": "notifications/progress"})
    with pytest.raises(TimeoutError, match="MCP response deadline"):
        client._read_response(timeout_seconds=0.02)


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