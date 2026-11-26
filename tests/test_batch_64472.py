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


def test_wait_tick_drains_pages_and_stops_at_barrier(tmp_path, monkeypatch):
    from agentbus.runner import wait_tick
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a", from_any=["bob"]))
    calls = []

    class Store:
        def poll(self, topic, *, since_id, limit):
            calls.append(since_id)
            if since_id == 0:
                return {"events": [], "latest_id": 500, "has_more": True}
            return {"events": [{"event_id": 501, "topic": "a", "producer_id": "bob", "payload": {}}],
                    "latest_id": 501, "has_more": False, "visibility_barrier": 502}

    matched = []
    monkeypatch.setattr(wait_tick, "fulfill_wait", lambda *a, **kw: matched.append(kw["fulfilled_by"]) or {})
    wait_tick.tick_waits(tmp_path, Store(), waits=waits)
    assert calls == [0, 500]
    assert matched == [501]
    assert waits.load(wait.wait_id).status == "pending"
