try:
    import fcntl
except ImportError:
    fcntl = None
import os
from unittest import mock

import pytest

from agentbus.task_inbox import TaskInbox
from agentbus.store import EventStore
from agentbus.restore_lock import acquire_exclusive_restore_lock, acquire_shared_restore_lock, release_restore_lock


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
