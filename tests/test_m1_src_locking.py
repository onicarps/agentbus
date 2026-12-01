"""Bounded M1 locking regressions, not native Windows certification."""

import os
import hashlib
import sys
import types
import uuid
import ctypes
import errno
import json
import threading
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from pathlib import PosixPath

import pytest
from click.testing import CliRunner

from agentbus import restore_lock, workspace_identity as wi
from agentbus.cli import main
from agentbus.posthog import StreamLock
from agentbus.task_inbox import TaskInbox, TaskInboxReader


def test_workspace_reader_missing_mutex_refuses_before_sqlite(tmp_path, monkeypatch):
    path = tmp_path / ".agentbus" / "inbox.db"
    with TaskInbox(path, workspace=tmp_path):
        pass
    (path.parent / "restore.lock").unlink()
    before = set(path.parent.iterdir())
    monkeypatch.setattr("agentbus.task_inbox.sqlite3.connect",
                        lambda *a, **kw: pytest.fail("SQLite opened without restore exclusion"))
    with pytest.raises(ValueError, match="initializ"):
        TaskInboxReader(path, workspace=tmp_path)
    assert set(path.parent.iterdir()) == before


def test_identity_cli_malformed_uuid_is_click_error_without_trust(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    target = state / "workspace_id"
    target.write_text("not-a-uuid\n")
    result = CliRunner().invoke(main, ["identity", "init", "--workspace", str(tmp_path)])
    assert result.exit_code == 1
    assert "Error:" in result.output and "valid UUID" in result.output
    assert target.read_text() == "not-a-uuid\n"
    assert not (state / "identity").exists()


@pytest.mark.parametrize("command", [["list"], ["show", "1"]])
def test_standalone_cli_inspection_does_not_invent_workspace(tmp_path, command):
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "worker", {"body": "standalone"})
    result = CliRunner().invoke(main, ["task", "--inbox", str(path), *command])
    assert result.exit_code == 0, result.output
    assert not (tmp_path / ".agentbus").exists()


@pytest.mark.parametrize("stage", ["mutex", "publish", "read"])
def test_uuid_directory_swap_cannot_redirect_child_io(tmp_path, monkeypatch, stage):
    from agentbus import task_shadow

    workspace, outside = tmp_path / "ws", tmp_path / "outside"
    workspace.mkdir()
    state = workspace / ".agentbus"
    state.mkdir()
    outside.mkdir()
    expected = str(uuid.uuid4())
    if stage == "read":
        (state / "workspace_id").write_text(expected + "\n")
        (outside / "workspace_id").write_text(str(uuid.uuid4()) + "\n")
    (outside / "sentinel").write_bytes(b"untouched")
    before = {p.name: p.read_bytes() for p in outside.iterdir()}
    swapped = False

    def swap():
        nonlocal swapped
        if not swapped:
            state.rename(workspace / "pinned-state")
            state.symlink_to(outside, target_is_directory=True)
            swapped = True

    if stage == "mutex":
        real = os.open

        def open_after_swap(path, flags, *a, **kw):
            if str(path).endswith("workspace_id.init.lock"):
                swap()
            return real(path, flags, *a, **kw)

        monkeypatch.setattr(os, "open", open_after_swap)
    elif stage == "publish":
        real = task_shadow._publish_noreplace

        def publish_after_swap(*a, **kw):
            swap()
            return real(*a, **kw)

        monkeypatch.setattr(task_shadow, "_publish_noreplace", publish_after_swap)
    else:
        real = wi._open_workspace_id

        def read_after_swap(*a, **kw):
            swap()
            return real(*a, **kw)

        monkeypatch.setattr(wi, "_open_workspace_id", read_after_swap)
    try:
        assert wi.ensure_workspace_id(workspace, preferred=None if stage == "read" else expected) == expected
    except (ValueError, OSError):
        pass  # Explicit refusal is also safe.
    assert swapped
    assert {p.name: p.read_bytes() for p in outside.iterdir()} == before


@pytest.mark.parametrize("stage", ["temporary", "marker", "link", "cleanup", "sync", "recovery"])
def test_uuid_fallback_lifecycle_stays_on_pinned_directory(tmp_path, monkeypatch, stage):
    from agentbus import task_shadow
    from agentbus.state_directory import StateDirectory, StateEntry

    workspace, outside = tmp_path / "ws", tmp_path / "outside"
    workspace.mkdir()
    outside.mkdir()
    state, pinned = workspace / ".agentbus", workspace / "pinned"
    state.mkdir()
    expected = str(uuid.uuid4())
    for name in ("workspace_id", "workspace_id.init.lock", ".workspace-id-link.pending.json"):
        (outside / name).write_bytes(b"outside sentinel")
    before = {p.name: p.read_bytes() for p in outside.iterdir()}

    def unsupported(*args):
        raise OSError(errno.ENOTSUP, "force hardlink publication")

    monkeypatch.setattr(task_shadow, "_publish_noreplace", unsupported)
    if stage == "recovery":
        unlink = StateEntry.unlink

        def crash(entry, **kwargs):
            if entry.name.startswith(".workspace-id-") and entry.name != ".workspace-id-link.pending.json":
                raise KeyboardInterrupt("crash after publication")
            return unlink(entry, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(StateEntry, "unlink", crash)
            with pytest.raises(KeyboardInterrupt):
                wi.ensure_workspace_id(workspace, preferred=expected)
        assert (state / "workspace_id").stat().st_nlink == 2
        assert (state / ".workspace-id-link.pending.json").exists()

    swapped = False

    def swap():
        nonlocal swapped
        if not swapped:
            state.rename(pinned)
            state.symlink_to(outside, target_is_directory=True)
            swapped = True

    def inject(cls, method, predicate=lambda *a, **kw: True):
        original = getattr(cls, method)

        def wrapped(*args, **kwargs):
            if predicate(*args, **kwargs):
                swap()
            return original(*args, **kwargs)

        monkeypatch.setattr(cls, method, wrapped)

    if stage == "temporary":
        inject(StateDirectory, "temporary")
    elif stage == "marker":
        inject(StateEntry, "replace", lambda source, target: target.name == ".workspace-id-link.pending.json")
    elif stage == "link":
        inject(StateEntry, "link")
    elif stage == "cleanup":
        inject(StateEntry, "unlink")
    elif stage == "sync":
        inject(StateDirectory, "sync")
    else:
        recover = wi._recover_workspace_id_link

        def recover_after_swap(*args):
            swap()
            return recover(*args)

        monkeypatch.setattr(wi, "_recover_workspace_id_link", recover_after_swap)
    assert wi.ensure_workspace_id(workspace, preferred=expected) == expected
    assert swapped
    assert {p.name: p.read_bytes() for p in outside.iterdir()} == before
    assert (pinned / "workspace_id").read_text() == expected + "\n"
    assert (pinned / "workspace_id").stat().st_nlink == 1
    assert sorted(p.name for p in pinned.iterdir()) == ["workspace_id", "workspace_id.init.lock"]


def test_directory_descriptor_validation_closes_failed_pin(tmp_path, monkeypatch):
    from agentbus.state_directory import StateDirectory, UnsafeStateDirectoryError

    target = tmp_path / "not-directory"
    target.touch()
    descriptor = os.open(target, os.O_RDONLY)
    monkeypatch.setattr("agentbus.state_directory.os.open", lambda *a, **kw: descriptor)
    with pytest.raises(UnsafeStateDirectoryError, match="must be a directory"):
        StateDirectory(tmp_path)
    with pytest.raises(OSError):
        os.fstat(descriptor)


@pytest.mark.parametrize("inspect", [False, True])
@pytest.mark.parametrize("entry", ["symlink", "dangling", "hardlink", "fifo", "directory"])
def test_restore_mutex_rejects_unsafe_entries(tmp_path, inspect, entry):
    state = tmp_path / ".agentbus"
    state.mkdir()
    target = tmp_path / "sentinel"
    target.write_bytes(b"unchanged")
    lock = state / "restore.lock"
    if entry in ("symlink", "dangling"):
        lock.symlink_to(target if entry == "symlink" else tmp_path / "absent")
    elif entry == "hardlink":
        os.link(target, lock)
    elif entry == "fifo":
        os.mkfifo(lock)
    else:
        lock.mkdir()
    acquire = restore_lock.inspect_restore_lock if inspect else restore_lock.acquire_exclusive_restore_lock
    with pytest.raises((restore_lock.UnsafeRestoreLockError, OSError)):
        acquire(tmp_path)
    assert target.read_bytes() == b"unchanged"


@pytest.mark.parametrize("fail", [False, True])
def test_windows_stream_mutex_uses_byte_zero_and_preserves_failed_pid(tmp_path, monkeypatch, fail):
    state = tmp_path / ".agentbus"
    state.mkdir()
    target = state / "posthog_streamer.pid"
    target.write_text("previous-pid\n")
    lock = StreamLock(tmp_path)
    offsets = []

    def locking(fd, mode, count):
        offsets.append(os.lseek(fd, 0, os.SEEK_CUR))
        assert count == 1
        if fail:
            raise OSError("occupied")

    monkeypatch.setitem(sys.modules, "msvcrt", types.SimpleNamespace(LK_NBLCK=1, locking=locking))
    # Do not alter global os.name, which changes pathlib's concrete path class.
    monkeypatch.setattr("agentbus.posthog.os", types.SimpleNamespace(
        name="nt", getpid=os.getpid, fsync=os.fsync))
    if fail:
        with pytest.raises(RuntimeError, match="already running"):
            lock.__enter__()
        assert lock.handle.closed
        assert target.read_text() == "previous-pid\n"
    else:
        with lock:
            assert target.read_text() == f"{os.getpid()}\n"
    assert offsets == [0]


def test_reader_holds_exclusion_through_close_and_standalone_still_works(tmp_path, tmp_path_factory):
    path = tmp_path / ".agentbus" / "inbox.db"
    with TaskInbox(path, workspace=tmp_path):
        pass
    with TaskInboxReader(path, workspace=tmp_path):
        with pytest.raises(BlockingIOError):
            restore_lock.acquire_exclusive_restore_lock(tmp_path)
    restore_lock.release_restore_lock(restore_lock.acquire_exclusive_restore_lock(tmp_path))
    standalone = tmp_path_factory.mktemp("standalone")
    with TaskInbox(standalone / "inbox.db"):
        pass
    with TaskInboxReader(standalone / "inbox.db") as reader:
        assert reader.workspace is None
    assert not (standalone / ".agentbus").exists()


class WindowsKernel:
    def __init__(self, *, attributes=0x80, links=1, file_type=1, failure=None):
        self.attributes, self.links, self.file_type = attributes, links, file_type
        self.failure, self.closed, self.opens = failure, [], []

    def CreateFileW(self, *args):
        self.opens.append(args)
        return ctypes.c_void_p(-1).value if self.failure == "create" else 4242

    def GetFileType(self, handle):
        return self.file_type

    def GetFileInformationByHandle(self, handle, ref):
        ref._obj.dwFileAttributes = self.attributes
        ref._obj.nNumberOfLinks = self.links
        return self.failure != "info"

    def CloseHandle(self, handle):
        self.closed.append(handle)


@pytest.mark.parametrize("inspection", [False, True])
@pytest.mark.parametrize("attributes,links,file_type", [
    (0x400, 1, 1), (0x410, 1, 1), (0x10, 1, 1), (0x80, 2, 1), (0x80, 1, 3),
])
def test_windows_restore_entry_rejection_closes_handle(
        tmp_path, monkeypatch, inspection, attributes, links, file_type):
    kernel = WindowsKernel(attributes=attributes, links=links, file_type=file_type)
    monkeypatch.setattr(wi, "_windows_kernel32", lambda: kernel)
    monkeypatch.setattr(wi, "_open_osfhandle", lambda *a: pytest.fail("unsafe handle transferred"))
    monkeypatch.setattr(restore_lock, "sys", types.SimpleNamespace(platform="win32"))
    monkeypatch.setattr(restore_lock, "WindowsPath", PosixPath)
    monkeypatch.setattr(restore_lock, "_lock", lambda *a, **kw: pytest.fail("unsafe handle locked"))
    if inspection:
        (tmp_path / ".agentbus").mkdir()
    call = restore_lock.inspect_restore_lock if inspection else restore_lock.acquire_exclusive_restore_lock
    with pytest.raises(restore_lock.UnsafeRestoreLockError):
        call(tmp_path)
    assert kernel.opens[0][5] & wi._FILE_FLAG_OPEN_REPARSE_POINT
    assert kernel.opens[0][4] == (wi._OPEN_EXISTING if inspection else 4)
    assert kernel.closed == [4242]


@pytest.mark.parametrize("failure", ["create", "info", "convert", "lock", None])
@pytest.mark.parametrize("inspection", [False, True])
def test_windows_restore_open_failure_and_valid_control(tmp_path, monkeypatch, failure, inspection):
    state = tmp_path / ".agentbus"
    state.mkdir()
    target = state / "restore.lock"
    target.touch()
    kernel = WindowsKernel(failure=failure)
    transferred = []
    monkeypatch.setattr(wi, "_windows_kernel32", lambda: kernel)

    def transfer(handle, flags=0):
        if failure == "convert":
            raise OSError(errno.EMFILE, "conversion failed")
        fd = os.open(target, flags)
        transferred.append(fd)
        return fd

    def locking(fd, **kwargs):
        if failure == "lock":
            raise OSError(errno.EACCES, "lock failed")

    monkeypatch.setattr(wi, "_open_osfhandle", transfer)
    monkeypatch.setattr(restore_lock, "sys", types.SimpleNamespace(platform="win32"))
    monkeypatch.setattr(restore_lock, "WindowsPath", PosixPath)
    monkeypatch.setattr(restore_lock, "_lock", locking)
    monkeypatch.setattr(restore_lock, "_unlock", lambda fd: None)
    call = restore_lock.inspect_restore_lock if inspection else restore_lock.acquire_exclusive_restore_lock
    if failure:
        with pytest.raises(OSError):
            call(tmp_path)
    else:
        restore_lock.release_restore_lock(call(tmp_path))
    assert kernel.closed == ([4242] if failure in ("info", "convert") else [])
    for fd in transferred:
        with pytest.raises(OSError):
            os.fstat(fd)


@pytest.mark.parametrize("attributes,file_type,failure", [
    (0x10, 1, None), (0x410, 1, None), (0x80, 1, None),
    (0x10, 3, None), (0x10, 1, "create"), (0x10, 1, "info"),
])
def test_windows_directory_pin_omits_delete_sharing_and_rejects_reparse(
        tmp_path, monkeypatch, attributes, file_type, failure):
    kernel = WindowsKernel(attributes=attributes, file_type=file_type, failure=failure)
    monkeypatch.setattr(wi, "_windows_kernel32", lambda: kernel)
    valid = attributes == 0x10 and file_type == 1 and failure is None
    if valid:
        assert wi._open_state_directory_windows(tmp_path) == 4242
    else:
        with pytest.raises((ValueError, OSError)):
            wi._open_state_directory_windows(tmp_path)
    assert kernel.opens[0][2] == 0x1 | 0x2
    assert kernel.opens[0][5] & wi._FILE_FLAG_OPEN_REPARSE_POINT
    assert kernel.closed == ([] if valid or failure == "create" else [4242])


def _legacy_workspace(workspace):
    from agentbus.identity import bootstrap_workspace_identity
    from agentbus.posthog import Cursor

    signed = bootstrap_workspace_identity(workspace).workspace_id
    legacy = str(uuid.uuid4())
    state = workspace / ".agentbus"
    (state / "workspace_id").write_text(legacy + "\n")
    Cursor(workspace_id=legacy, last_event_id=137, delivered_events_total=91).save(
        state / "posthog_cursor.json")
    return signed, legacy, json.loads((state / "posthog_cursor.json").read_text())


def test_reconciliation_owns_init_mutex_through_final_sync(tmp_path, monkeypatch):
    from agentbus import task_backup

    signed, legacy, cursor = _legacy_workspace(tmp_path)
    reached, release = threading.Event(), threading.Event()
    sync = task_backup._fsync_directory
    order = []
    locking = restore_lock._lock

    def record_lock(fd, **kwargs):
        order.append(os.readlink(f"/proc/self/fd/{fd}").rsplit("/", 1)[-1])
        locking(fd, **kwargs)

    def final_sync(directory):
        audit_key = hashlib.sha256(f"{legacy}\0{signed}".encode("utf-8")).hexdigest()
        if (tmp_path / ".agentbus" / f"workspace_id_reconciliation.{audit_key}.json").exists():
            reached.set()
            assert release.wait(10)
        sync(directory)

    monkeypatch.setattr(restore_lock, "_lock", record_lock)
    monkeypatch.setattr(task_backup, "_fsync_directory", final_sync)
    with ThreadPoolExecutor(max_workers=2) as pool:
        repair = pool.submit(wi.reconcile_workspace_id, tmp_path,
                             expected_legacy_id=legacy, expected_signed_id=signed)
        try:
            assert reached.wait(10)
            assert order[:3] == ["restore.lock", "posthog_streamer.pid", "workspace_id.init.lock"]
            opener = pool.submit(wi.ensure_workspace_id, tmp_path)
            with pytest.raises(TimeoutError):
                opener.result(timeout=0.2)
        finally:
            release.set()
        assert repair.result(timeout=10)["cursor_preserved"]
        assert opener.result(timeout=10) == signed
    assert json.loads((tmp_path / ".agentbus/posthog_cursor.json").read_text()) == {
        **cursor, "workspace_id": signed}


def test_interrupted_reconciliation_blocks_opens_then_preserves_cursor_on_retry(tmp_path, monkeypatch):
    signed, legacy, cursor = _legacy_workspace(tmp_path)
    replace = wi._replace_workspace_id
    with monkeypatch.context() as patch:
        def interrupt(*args):
            replace(*args)
            raise OSError("identity repair interrupted")
        patch.setattr(wi, "_replace_workspace_id", interrupt)
        with pytest.raises(OSError, match="repair interrupted"):
            wi.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=signed)
    with pytest.raises(ValueError, match="reconciliation interrupted"):
        wi.ensure_workspace_id(tmp_path)
    wi.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=signed)
    assert wi.ensure_workspace_id(tmp_path) == signed
    assert json.loads((tmp_path / ".agentbus/posthog_cursor.json").read_text()) == {
        **cursor, "workspace_id": signed}
