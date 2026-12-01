"""Development regressions for Agy's bounded-sync and quarantine direction."""

import hashlib
import json
import logging
import os
from pathlib import Path

import pytest

from agentbus import wake_mailbox as mailbox
from agentbus.runner import loop
from agentbus.runner.intake import envelope_from_queue_record, envelope_from_wake_file
from test_durable_wakes import publish, setup


def test_sync_stops_at_workspace_even_below_search_only_ancestor(tmp_path, monkeypatch):
    workspace = tmp_path / "search-only/workspace"
    (workspace / ".agentbus").mkdir(parents=True)
    path = workspace / "notifications/agent/wake.json"
    synced = []
    real = mailbox.sync_directory

    def sync(directory):
        synced.append(directory)
        if directory not in (workspace, *path.parents[:2], Path(str(path) + ".d")):
            raise PermissionError("search-only system ancestor")
        real(directory)

    monkeypatch.setattr(mailbox, "sync_directory", sync)
    mailbox.enqueue_wake(path, {"event_id": 42})
    assert workspace in synced and path.parent in synced
    assert all(directory.is_relative_to(workspace) for directory in synced)


@pytest.mark.skipif(os.name == "nt", reason="POSIX search-only directory permissions")
def test_real_search_only_ancestor_and_mandatory_workspace_barrier(tmp_path):
    workspace = tmp_path / "workspace"
    (workspace / ".agentbus").mkdir(parents=True)
    path = workspace / "notifications/agent/wake.json"
    tmp_path.chmod(0o111)
    try:
        mailbox.enqueue_wake(path, {"event_id": 42})
        assert mailbox.read_mailbox(path) == [{"event_id": 42}]
    finally:
        tmp_path.chmod(0o700)
    if os.geteuid() == 0:
        pytest.skip("root bypasses permission denials")
    workspace.chmod(0o311)
    try:
        with pytest.raises(PermissionError):
            mailbox.enqueue_wake(path, {"event_id": 43})
    finally:
        workspace.chmod(0o700)


@pytest.mark.parametrize("raw", [
    b"{truncated", b"\xff", b"null", b'{"event_id":true}',
    b'{"event_id":9223372036854775808}', b'{"event_id":2}',
    b'{"event_id":1,"causation_id":Infinity}',
])
def test_corrupt_mailbox_is_durably_quarantined_without_blocking_valid_work(tmp_path, caplog, raw):
    cfg = setup(tmp_path)
    first = publish(tmp_path, "damaged attention reference")
    second = publish(tmp_path, "valid following work")
    path = tmp_path / ".agentbus/WAKE.hermes.json"
    mailbox.enqueue_wake(path, {"event_id": first})
    mailbox.enqueue_wake(path, {"event_id": second})
    entry = Path(str(path) + ".d") / f"{first:020d}.json"
    entry.write_bytes(raw)
    with caplog.at_level(logging.ERROR):
        rows = loop.run_once(tmp_path, cfg)
    assert [row["event_id"] for row in rows] == [second]
    quarantine = entry.with_name(entry.name + ".corrupt-" + hashlib.sha256(raw).hexdigest())
    assert not entry.exists() and quarantine.read_bytes() == raw
    alerts = [r for r in caplog.records if getattr(r, "alert", None) == "wake_mailbox_corruption"]
    assert len(alerts) == 1
    assert alerts[0].corrupt_path == str(entry) and alerts[0].quarantine_path == str(quarantine)
    assert mailbox.read_mailbox(path) == [{"event_id": second}]
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == {second}
    # Explicit operator redrive can reconstruct the attention reference.
    mailbox.enqueue_wake(path, {"event_id": first})
    assert [row["event_id"] for row in loop.run_once(tmp_path, cfg)] == [first]


def test_quarantine_barrier_error_retains_evidence_without_blocking_other_work(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "valid following work")
    path = tmp_path / ".agentbus/WAKE.hermes.json"
    mailbox.enqueue_wake(path, {"event_id": eid})
    directory = Path(str(path) + ".d")
    bad = directory / "00000000000000000000.json"
    bad.write_bytes(b"{torn")
    sync = mailbox.sync_directory
    blocked = [True]

    def interrupted(target):
        if target == directory and blocked[0]:
            raise OSError("quarantine directory barrier unavailable")
        sync(target)

    monkeypatch.setattr(mailbox, "sync_directory", interrupted)
    assert [row["event_id"] for row in loop.run_once(tmp_path, cfg)] == [eid]
    assert loop.run_once(tmp_path, cfg) == []
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == {eid}
    quarantine = next(directory.glob(bad.name + ".corrupt-*"))
    assert quarantine.read_bytes() == b"{torn"
    marker = mailbox._quarantine_marker(path, quarantine)
    assert not marker.exists()  # The failed barrier cannot be recorded as synced.
    blocked[0] = False
    assert loop.run_once(tmp_path, cfg) == []
    assert marker.exists()
    assert quarantine.read_bytes() == b"{torn"


@pytest.mark.parametrize("value", [True, 0, -1, 1.5, float("inf"), float("nan"), 2**63, str(2**63)])
@pytest.mark.parametrize("field", ["event_id", "causation_id"])
def test_intake_rejects_non_int64_identifiers(value, field):
    record = {"event_id": 42, field: value}
    assert envelope_from_queue_record(record) is None
    assert envelope_from_wake_file(record) is None


def test_intake_accepts_largest_int64_and_legacy_decimal_causation():
    record = {"event_id": 2**63 - 1, "causation_id": str(2**63 - 1)}
    assert envelope_from_queue_record(record).causation_id == 2**63 - 1
    assert envelope_from_wake_file(record).causation_id == 2**63 - 1
    assert json.loads(json.dumps(record)) == record
