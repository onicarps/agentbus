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


@pytest.fixture(autouse=True)
def isolate_mutex_errors_from_restore_platform_gate(monkeypatch):
    # These tests exercise mutex errors/recovery plumbing, not support for
    # durable Windows restores. The real gate stays covered independently in
    # test_windows_restore_gate.py, without this fixture.
    monkeypatch.setattr("agentbus.task_backup._require_restore_durability", lambda: None)


@pytest.mark.parametrize("exclusive", [False, True])
def test_restore_mutex_rejects_hard_links_before_locking(tmp_path, monkeypatch, exclusive):
    from agentbus import restore_lock

    state = tmp_path / ".agentbus"
    state.mkdir()
    target = tmp_path / "unrelated"
    target.write_bytes(b"unchanged")
    os.link(target, state / "restore.lock")
    monkeypatch.setattr(restore_lock, "_lock",
                        lambda *a, **kw: pytest.fail("unsafe descriptor reached locking"))
    with pytest.raises(ValueError, match="regular file without hard links"):
        restore_lock._acquire(tmp_path, exclusive=exclusive)
    assert target.read_bytes() == b"unchanged"


def test_release_closes_descriptor_even_if_explicit_unlock_errors(tmp_path, monkeypatch):
    from agentbus import restore_lock

    fd = acquire_shared_restore_lock(tmp_path)
    def interrupted(unlocking):
        assert unlocking == fd
        raise OSError("unlock interrupted")
    monkeypatch.setattr(restore_lock, "_unlock", interrupted, raising=False)
    with pytest.raises(OSError, match="unlock interrupted"):
        release_restore_lock(fd)
    with pytest.raises(OSError):
        os.fstat(fd)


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
def test_internal_inbox_holds_explicit_workspace_lock_until_close(tmp_path):
    workspace = tmp_path / "workspace"
    inbox = TaskInbox(workspace / "nested" / "inbox.db", workspace=workspace)
    fd = os.open(workspace / ".agentbus" / "restore.lock", os.O_RDWR)
    try:
        with pytest.raises(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        inbox.close()
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        inbox.close()
        os.close(fd)


@pytest.mark.parametrize("symlink", [False, True])
def test_external_inbox_rejected_before_restore_lock(tmp_path, monkeypatch, symlink):
    from agentbus import restore_lock

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside"
    path = outside / "inbox.db"
    if symlink:
        outside.mkdir()
        alias = workspace / "alias"
        try:
            alias.symlink_to(outside, target_is_directory=True)
        except OSError as exc:
            pytest.skip(f"symlink unavailable: {exc}")
        path = alias / "inbox.db"
    monkeypatch.setattr(restore_lock, "acquire_startup_restore_lock",
                        lambda *a: pytest.fail("restore lock acquired before containment check"))
    with pytest.raises(ValueError, match="inbox.*outside.*workspace"):
        TaskInbox(path, workspace=workspace)
    assert not path.exists()
    assert not (workspace / ".agentbus").exists()


def test_event_store_collection_releases_connection_and_restore_lock(tmp_path):
    import gc
    import weakref

    store = EventStore(tmp_path, auto_prune=False)
    connection = store._conn
    ref = weakref.ref(store)
    del store
    gc.collect()
    assert ref() is None
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)
    with pytest.raises(__import__("sqlite3").ProgrammingError, match="closed"):
        connection.execute("SELECT 1")


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("cycle", [False, True])
@pytest.mark.parametrize("owner", ["inbox", "events"])
def test_resource_owner_closes_sqlite_before_unlock(tmp_path, monkeypatch, explicit, cycle, owner):
    import gc
    import sqlite3
    import weakref

    real_connect = sqlite3.connect
    closed = []

    class TrackedConnection(sqlite3.Connection):
        def close(self):
            with pytest.raises(OSError):
                acquire_exclusive_restore_lock(tmp_path)
            super().close()
            closed.append(True)

    if owner == "events":
        from agentbus import source_connection

        physical_close = source_connection._physical_close
        def tracked_close(connection):
            with pytest.raises(OSError):
                acquire_exclusive_restore_lock(tmp_path)
            physical_close(connection)
            closed.append(True)
        monkeypatch.setattr(source_connection, "_physical_close", tracked_close)
    else:
        monkeypatch.setattr(sqlite3, "connect",
                            lambda *a, **kw: real_connect(*a, **kw, factory=TrackedConnection))
    instance = (TaskInbox(tmp_path / ".agentbus" / "task_inbox.db") if owner == "inbox"
                else EventStore(tmp_path, auto_prune=False))
    connection = instance._conn
    reference = weakref.ref(instance)
    if cycle:
        instance.cycle = instance
    gc.collect()
    assert reference() is instance and closed == []
    with pytest.raises(OSError):
        acquire_exclusive_restore_lock(tmp_path)
    if explicit:
        instance.close()
        instance.close()
    del instance
    gc.collect()
    assert reference() is None and closed == [True]
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


def test_inbox_close_error_is_reported_once_and_still_releases_lock(tmp_path, monkeypatch):
    import gc
    import sqlite3

    real_connect = sqlite3.connect
    calls = []
    class InterruptedClose(sqlite3.Connection):
        def close(self):
            super().close()
            calls.append(True)
            raise OSError("close interrupted")
    monkeypatch.setattr(sqlite3, "connect",
                        lambda *a, **kw: real_connect(*a, **kw, factory=InterruptedClose))
    inbox = TaskInbox(tmp_path / ".agentbus" / "task_inbox.db")
    with pytest.raises(OSError, match="close interrupted"):
        inbox.close()
    inbox.close()
    del inbox
    gc.collect()
    assert calls == [True]
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


def test_inbox_cycle_collection_on_another_thread_closes_sqlite(tmp_path, monkeypatch):
    import gc
    import sqlite3
    import sys
    import threading
    import weakref

    errors = []
    monkeypatch.setattr(sys, "unraisablehook", errors.append)
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        inbox = TaskInbox(tmp_path / ".agentbus" / "task_inbox.db")
        inbox.cycle = inbox
        connection = inbox._conn
        reference = weakref.ref(inbox)
        del inbox
        thread = threading.Thread(target=gc.collect)
        thread.start()
        thread.join(10)
        assert not thread.is_alive()
        assert reference() is None
        assert errors == []
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
        fd = acquire_exclusive_restore_lock(tmp_path)
        release_restore_lock(fd)
    finally:
        if was_enabled:
            gc.enable()


@pytest.mark.parametrize("exception", [False, True])
def test_event_store_context_closes_on_exit(tmp_path, exception):
    import sqlite3

    with pytest.raises(RuntimeError if exception else LookupError, match="context"):
        with EventStore(tmp_path, auto_prune=False) as store:
            connection = store._conn
            with pytest.raises(OSError):
                acquire_exclusive_restore_lock(tmp_path)
            if exception:
                raise RuntimeError("context error")
        raise LookupError("context exited")
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")
    store.close()
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


@pytest.mark.parametrize("stage", ["identity", "connect", "pragmas", "schema"])
def test_event_store_constructor_failure_releases_lock(tmp_path, monkeypatch, stage):
    from agentbus import store as store_module, workspace_identity

    def interrupted(*args, **kwargs):
        raise RuntimeError("constructor interrupted")

    target, name = {
        "identity": (workspace_identity, "ensure_workspace_id"),
        "connect": (store_module.sqlite3, "connect"),
        "pragmas": (EventStore, "_configure_pragmas"),
        "schema": (EventStore, "_init_schema"),
    }[stage]
    with monkeypatch.context() as patch:
        patch.setattr(target, name, interrupted)
        with pytest.raises(RuntimeError, match="constructor interrupted") as exc_info:
            EventStore(tmp_path, auto_prune=False)
    assert exc_info.traceback
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


def test_event_store_concurrent_close_and_finalization_do_not_close_reused_fd(tmp_path):
    import gc
    from concurrent.futures import ThreadPoolExecutor

    store = EventStore(tmp_path, auto_prune=False)
    old_fd = store._restore_lock_fd
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda instance: instance.close(), [store] * 40))
    # Prove close released the lock before dup2 can close the original fd.
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)
    # Explicitly reuse the old descriptor, rather than depend on OS allocation.
    replacement = os.open(tmp_path / ".agentbus" / "restore.lock", os.O_RDWR)
    if replacement != old_fd:
        os.dup2(replacement, old_fd)
        os.close(replacement)
    try:
        store.close()
        del store
        gc.collect()
        os.fstat(old_fd)
        fd = acquire_exclusive_restore_lock(tmp_path)
        release_restore_lock(fd)
    finally:
        os.close(old_fd)


@pytest.mark.parametrize("code", [errno.EAGAIN, errno.EACCES, 5, 33])
def test_startup_discriminates_downgrade_contention(tmp_path, monkeypatch, code):
    from agentbus import restore_lock, task_backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "restore_journal.json").write_text("{}")
    error = OSError(code if code in (errno.EAGAIN, errno.EACCES) else errno.EACCES, "downgrade")
    if code in (5, 33):
        error.winerror = code

    def recovered(*args, **kwargs):
        (state / "restore_journal.json").unlink()

    def interrupted(fd):
        raise error

    monkeypatch.setattr(task_backup, "recover_interrupted_restore", recovered)
    monkeypatch.setattr(restore_lock, "downgrade_exclusive_restore_lock", interrupted)
    expected = restore_lock.DatabaseLockedError if code in (errno.EAGAIN, 33) else OSError
    with pytest.raises(expected) as raised:
        restore_lock.acquire_startup_restore_lock(tmp_path)
    if expected is OSError:
        assert raised.value is error
    else:
        assert raised.value.__cause__ is error
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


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
