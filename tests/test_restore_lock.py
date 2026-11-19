try:
    import fcntl
except ImportError:
    fcntl = None
import errno
import os
from unittest import mock

import pytest

from agentbus.task_inbox import TaskInbox
from agentbus.store import EventStore
from agentbus.restore_lock import acquire_exclusive_restore_lock, acquire_shared_restore_lock, release_restore_lock


@pytest.mark.parametrize("journal", [False, True])
@pytest.mark.parametrize("failure", ["open", "lock"])
def test_startup_preserves_filesystem_permission_error(tmp_path, monkeypatch, journal, failure):
    from agentbus import restore_lock

    state = tmp_path / ".agentbus"
    state.mkdir()
    if journal:
        (state / "restore_journal.json").write_text("{}")
    error = PermissionError(errno.EACCES, "filesystem access denied")

    def denied(*args, **kwargs):
        raise error

    monkeypatch.setattr(restore_lock.os if failure == "open" else restore_lock,
                        "open" if failure == "open" else "_lock", denied)
    with pytest.raises(PermissionError) as raised:
        restore_lock.acquire_startup_restore_lock(tmp_path)
    assert raised.value is error


@pytest.mark.parametrize("journal", [False, True])
def test_startup_translates_actual_restore_lock_contention(tmp_path, journal):
    from agentbus.restore_lock import DatabaseLockedError, acquire_startup_restore_lock

    fd = acquire_exclusive_restore_lock(tmp_path)
    try:
        if journal:
            (tmp_path / ".agentbus" / "restore_journal.json").write_text("{}")
        with pytest.raises(DatabaseLockedError, match="workspace restore in progress"):
            acquire_startup_restore_lock(tmp_path)
    finally:
        release_restore_lock(fd)


@pytest.mark.parametrize("journal", [False, True])
@pytest.mark.parametrize("winerror", [5, 33])
def test_startup_discriminates_windows_lock_error_codes(tmp_path, monkeypatch, journal, winerror):
    from agentbus import restore_lock

    state = tmp_path / ".agentbus"
    state.mkdir()
    if journal:
        (state / "restore_journal.json").write_text("{}")
    error = OSError(errno.EACCES, "injected Windows lock error")
    error.winerror = winerror

    def lock_error(*args, **kwargs):
        raise error

    monkeypatch.setattr(restore_lock, "_lock", lock_error)
    expected = restore_lock.DatabaseLockedError if winerror == 33 else OSError
    with pytest.raises(expected) as raised:
        restore_lock.acquire_startup_restore_lock(tmp_path)
    if winerror == 5:
        assert raised.value is error
    else:
        assert raised.value.__cause__ is error


def test_native_restore_lock_path_when_os_name_is_mocked(tmp_path):
    with mock.patch("os.name", "nt"):
        fd = acquire_shared_restore_lock(str(tmp_path))
        release_restore_lock(fd)
    assert (tmp_path / ".agentbus" / "restore.lock").is_file()


def test_exclusive_lock_conflicts_with_lifetime_shared_lock(tmp_path):
    shared = acquire_shared_restore_lock(tmp_path)
    try:
        with pytest.raises((BlockingIOError, PermissionError)):
            acquire_exclusive_restore_lock(tmp_path)
    finally:
        release_restore_lock(shared)
    exclusive = acquire_exclusive_restore_lock(tmp_path)
    try:
        with pytest.raises((BlockingIOError, PermissionError)):
            acquire_shared_restore_lock(tmp_path)
    finally:
        release_restore_lock(exclusive)


@pytest.mark.skipif(fcntl is None, reason="fcntl requires POSIX")
def test_external_inbox_holds_explicit_workspace_lock_until_close(tmp_path):
    workspace = tmp_path / "workspace"
    inbox = TaskInbox(tmp_path / "external.db", workspace=workspace)
    fd = os.open(workspace / ".agentbus" / "restore.lock", os.O_RDWR)
    try:
        with pytest.raises(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        inbox.close()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        inbox.close()
        os.close(fd)


def test_unresolved_journal_refuses_open_without_creating_inbox(tmp_path):
    directory = tmp_path / ".agentbus"
    directory.mkdir()
    (directory / "restore_journal.json").write_text("{}")
    with pytest.raises(RuntimeError, match="manual intervention"):
        TaskInbox(directory / "inbox.db")
    assert not (directory / "inbox.db").exists()


@pytest.mark.skipif(fcntl is None, reason="fcntl requires POSIX")
def test_event_store_lock_and_journal_guard(tmp_path):
    store = EventStore(tmp_path)
    directory = tmp_path / ".agentbus"
    fd = os.open(directory / "restore.lock", os.O_RDWR)
    try:
        with pytest.raises(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store.close()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        (directory / "restore_journal.json").write_text("{}")
        with pytest.raises(RuntimeError, match="manual intervention"):
            EventStore(tmp_path)
    finally:
        store.close()
        os.close(fd)
