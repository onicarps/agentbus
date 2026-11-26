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


def test_nonfinite_mailbox_writes_and_legacy_import_are_rejected(tmp_path):
    from agentbus.wake_mailbox import preserve_legacy_wake

    path = tmp_path / "wake.json"
    with pytest.raises(ValueError):
        enqueue_wake(path, {"event_id": 1, "value": float("nan")})
    path.write_text('{"event_id": 2, "value": NaN}')
    preserve_legacy_wake(path)
    assert list(tmp_path.glob("wake.json.invalid-*"))
    assert not list(tmp_path.glob("wake.json.legacy.d/*.json"))


def test_readonly_quarantine_is_synced(tmp_path):
    from agentbus.wake_mailbox import _sync_quarantine

    path = tmp_path / "quarantine"
    path.write_text("evidence")
    path.chmod(0o400)
    _sync_quarantine(path)


def test_resume_index_is_private_and_rebuilds_for_escaped_keys(tmp_path):
    import sqlite3

    from agentbus.wake_queue import append_resume_record

    path = tmp_path / "queue"
    record = {"event_id": 5, "target": "\udcff"}
    matches = lambda item: item == record  # noqa: E731
    path.write_bytes(b'{"event_id":5,"target":"\\udcff"}\n')
    assert not append_resume_record(path, record, matches=matches, indexed_identity=True)
    index = Path(str(path) + ".resume-index.sqlite3")
    assert index.stat().st_mode & 0o777 == 0o600
    with sqlite3.connect(index) as conn:
        conn.execute("PRAGMA user_version=0")
        conn.execute("DELETE FROM records")
    assert not append_resume_record(path, record, matches=matches, indexed_identity=True)
    assert len(path.read_bytes().splitlines()) == 1
    index.chmod(0o644)
    with pytest.raises(ValueError, match="private regular"):
        append_resume_record(path, record, matches=matches, indexed_identity=True)


def test_shadow_recovers_interrupted_publication_with_relative_path(tmp_path, monkeypatch):
    from agentbus import task_shadow

    monkeypatch.chdir(tmp_path)
    path = Path("shadow.db")
    sync = task_shadow.sync_directory

    def interrupted(directory):
        if path.exists():
            raise OSError("interrupted")
        sync(directory)

    with monkeypatch.context() as patch:
        patch.setattr(task_shadow, "sync_directory", interrupted)
        with pytest.raises(OSError, match="interrupted"):
            task_shadow.initialize_shadow(path)
    task_shadow.initialize_shadow(path)
    assert not Path(".shadow.db.init.pending.json").exists()
