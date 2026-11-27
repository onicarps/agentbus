import os
from types import SimpleNamespace

import pytest

from agentbus.runner.config import default_queue_path, validate_runtime
from agentbus.runner.wait_tick import _confine_to_workspace
from agentbus.wake_queue import _indexed_match


def test_windows_resume_index_accepts_mode_but_not_hardlinks(tmp_path, monkeypatch):
    import agentbus.wake_queue as queue

    path = tmp_path / "queue"
    path.write_bytes(b"")
    index = tmp_path / "queue.resume-index.sqlite3"
    index.touch(mode=0o644)
    monkeypatch.setattr(queue, "os", SimpleNamespace(**{**vars(os), "name": "nt"}))
    with path.open("r+b") as stream:
        assert not _indexed_match(path, stream, {"event_id": 1}, lambda _: False)
    os.link(index, tmp_path / "linked")
    with path.open("r+b") as stream, pytest.raises(ValueError, match="private regular file"):
        _indexed_match(path, stream, {"event_id": 1}, lambda _: False)


@pytest.mark.parametrize("runtime", ["../bad", "/absolute", "has space", "", ".hidden"])
def test_runtime_rejects_path_or_invalid_token(tmp_path, runtime):
    with pytest.raises(ValueError, match="intake.runtime"):
        validate_runtime(runtime)
    with pytest.raises(ValueError, match="intake.runtime"):
        default_queue_path(tmp_path, runtime)


def test_invalid_fallback_cannot_escape_workspace(tmp_path):
    with pytest.raises(ValueError, match="escapes workspace"):
        _confine_to_workspace(tmp_path, "../../bad", "../../fallback")


def test_wait_tick_continues_pages_and_stops_at_barrier(tmp_path, monkeypatch):
    from agentbus.runner import wait_tick
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a", from_any=["bob"]))
    calls = []
    barrier_active = True

    class Store:
        def poll(self, topic, *, since_id, limit):
            calls.append(since_id)
            if since_id == 1:
                return {"events": [], "latest_id": 500, "has_more": True}
            if barrier_active:
                return {"events": [{"event_id": 503, "topic": "a", "producer_id": "bob", "payload": {}}],
                        "latest_id": 503, "has_more": False, "visibility_barrier": 502}
            return {"events": [{"event_id": 502, "topic": "a", "producer_id": "bob", "payload": {}}],
                    "latest_id": 502, "has_more": False}

    matched = []
    monkeypatch.setattr(wait_tick, "fulfill_wait", lambda *a, **kw: matched.append(kw["fulfilled_by"]) or {})
    wait_tick.tick_waits(tmp_path, Store(), waits=waits)
    assert calls == [1]
    wait_tick.tick_waits(tmp_path, Store(), waits=waits)
    assert calls == [1, 500]
    assert matched == []
    assert waits.load(wait.wait_id).status == "pending"
    assert waits.load(wait.wait_id).scan_cursor < 502
    barrier_active = False
    wait_tick.tick_waits(tmp_path, Store(), waits=waits)
    assert matched == [502]


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFO unavailable")
def test_legacy_fifo_does_not_block_intake(tmp_path):
    from agentbus.runner.intake import read_file_intake

    path = tmp_path / "WAKE.json"
    os.mkfifo(path)
    assert read_file_intake(path, set()) == []


def test_primary_mailbox_error_preserves_legacy_intake(tmp_path, monkeypatch):
    import json
    from agentbus.runner import intake

    path = tmp_path / "WAKE.json"
    path.write_text(json.dumps({"event_id": 7, "payload": {}}))
    original = intake.read_mailbox

    def read(candidate, **kwargs):
        if candidate == path:
            raise OSError("unreadable")
        return original(candidate, **kwargs)

    monkeypatch.setattr(intake, "read_mailbox", read)
    assert [wake.event_id for wake in intake.read_file_intake(path, set())] == [7]


def test_long_corrupt_mailbox_name_is_quarantined(tmp_path):
    from agentbus.wake_mailbox import read_mailbox

    path = tmp_path / "WAKE.json"
    directory = tmp_path / "WAKE.json.d"
    directory.mkdir()
    (directory / ("x" * 240)).write_text("invalid")
    assert read_mailbox(path) == []
    assert len(list(directory.iterdir())) == 1
    assert ".corrupt-" in next(directory.iterdir()).name
    assert read_mailbox(path) == []


def test_enqueue_rejects_mailbox_symlink_outside_workspace(tmp_path):
    from agentbus.wake_mailbox import enqueue_wake

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    path = workspace / "wake.json"
    (workspace / "wake.json.d").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="escapes workspace"):
        enqueue_wake(path, {"event_id": 1}, workspace=workspace)
    assert list(outside.iterdir()) == []


def test_structured_producer_with_runtime_can_receive_resume(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.runner.wait_tick import deliver_resume_intake

    wait = WaitStore(tmp_path).create(
        runner_id="r", producer_id="parent/subagent/child", chain_key="1",
        origin_event_id=1, predicate=WaitPredicate(),
        intake_hint={"mode": "wake_file", "runtime": "codex"},
    )
    deliver_resume_intake(tmp_path, wait, resume_event_id=2, payload={}, causation_id=1)
    assert (tmp_path / ".agentbus/WAKE.codex.json").is_file()
