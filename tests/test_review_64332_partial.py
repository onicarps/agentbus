from pathlib import Path

import pytest

from agentbus import restore_lock
from agentbus.runner.intake import read_file_intake
from agentbus.wake_mailbox import enqueue_wake, read_mailbox


def test_initialization_lock_unlocks_before_close_even_on_error(tmp_path, monkeypatch):
    (tmp_path / ".agentbus").mkdir()
    unlocked = []
    original = restore_lock._unlock

    def record_unlock(fd):
        unlocked.append(fd)
        original(fd)

    monkeypatch.setattr(restore_lock, "_unlock", record_unlock)
    with pytest.raises(RuntimeError, match=r"^inside$"):
        with restore_lock.event_store_initialization_lock(tmp_path):
            raise RuntimeError("inside")
    assert len(unlocked) == 1
    with restore_lock.event_store_initialization_lock(tmp_path):
        pass


def test_done_mailbox_entries_are_not_read_or_deleted(tmp_path, monkeypatch):
    path = tmp_path / "wake.json"
    enqueue_wake(path, {"event_id": 1})
    enqueue_wake(path, {"event_id": 2})
    done_file = Path(str(path) + ".d") / "00000000000000000001.json"
    original = Path.read_bytes

    def guarded_read(entry):
        if entry == done_file:
            raise AssertionError("completed entry was read")
        return original(entry)

    monkeypatch.setattr(Path, "read_bytes", guarded_read)
    assert [r["event_id"] for r in read_mailbox(path, skip_ids={1})] == [2]
    assert [r.event_id for r in read_file_intake(path, {1})] == [2]
    assert done_file.exists()


def test_mailbox_skips_nonregular_entries_and_continues(tmp_path):
    path = tmp_path / "wake.json"
    enqueue_wake(path, {"event_id": 3})
    directory = tmp_path / "wake.json.d"
    (directory / "00000000000000000001.json").mkdir()
    (directory / "00000000000000000002.json").symlink_to(directory / "00000000000000000003.json")
    assert [record["event_id"] for record in read_mailbox(path)] == [3]
