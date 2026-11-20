"""CLI lock acquire/release/status round-trip."""

from __future__ import annotations

import json

from click.testing import CliRunner

from agentbus.cli import main


def test_cli_lock_acquire_release_status(tmp_path):
    ws = str(tmp_path)
    resource = str(tmp_path / "log.md")
    runner = CliRunner()

    ensure = runner.invoke(main, ["token", "ensure", "--workspace", ws, "--quiet"])
    assert ensure.exit_code == 0, ensure.output

    acquire = runner.invoke(
        main,
        [
            "lock",
            "acquire",
            "--workspace",
            ws,
            "--resource",
            resource,
            "--owner-id",
            "hermes",
        ],
    )
    assert acquire.exit_code == 0, acquire.output
    data = json.loads(acquire.output)
    assert data["acquired"] is True
    lease_id = data["lease_id"]

    status = runner.invoke(
        main,
        ["lock", "status", "--workspace", ws, "--resource", resource],
    )
    assert status.exit_code == 0
    st = json.loads(status.output)
    assert st["locked"] is True
    assert st["current_owner"] == "hermes"

    conflict = runner.invoke(
        main,
        [
            "lock",
            "acquire",
            "--workspace",
            ws,
            "--resource",
            resource,
            "--owner-id",
            "grok",
        ],
    )
    assert conflict.exit_code == 0
    assert json.loads(conflict.output)["acquired"] is False

    release = runner.invoke(
        main,
        [
            "lock",
            "release",
            "--workspace",
            ws,
            "--resource",
            resource,
            "--lease-id",
            lease_id,
            "--owner-id",
            "hermes",
        ],
    )
    assert release.exit_code == 0
    assert json.loads(release.output)["released"] is True

    final = runner.invoke(
        main,
        ["lock", "status", "--workspace", ws, "--resource", resource],
    )
    assert json.loads(final.output)["locked"] is False


def test_cli_does_not_advertise_lease_expired_during_notification(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone

    from agentbus import leases

    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    def delayed_notification(*args, **kwargs):
        now[0] += timedelta(seconds=2)
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", delayed_notification)
    runner = CliRunner()
    assert runner.invoke(main, ["token", "ensure", "--workspace", str(tmp_path), "--quiet"]).exit_code == 0
    result = runner.invoke(main, [
        "lock", "acquire", "--workspace", str(tmp_path),
        "--resource", str(tmp_path / "resource"), "--owner-id", "codex", "--ttl-seconds", "1",
    ])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "acquired": False, "reason": "lease_expired", "resource": str(tmp_path / "resource"),
    }