"""State-directory link rejection and workspace identity descriptor safety.

Development evidence only; no release or QA certification claims.
"""

from __future__ import annotations

import ctypes
import errno
import json
import os
import subprocess
import sys
import textwrap
import types
import uuid
from contextlib import closing
from pathlib import Path

import pytest

from agentbus import restore_lock, task_backup
from agentbus import workspace_identity as wi
from agentbus.identity import bootstrap_workspace_identity
from agentbus.posthog import Cursor
from agentbus.state_directory import UnsafeStateDirectoryError
from agentbus.store import EventStore

posix_only = pytest.mark.skipif(os.name != "posix", reason="POSIX symlink/FIFO semantics")


def _snapshot(root: Path) -> dict:
    if not root.exists():
        return {"<absent>": None}
    return {str(path.relative_to(root)): (path.read_bytes() if path.is_file() else None)
            for path in sorted(root.rglob("*"))}


def _linked_workspace(tmp_path: Path, kind: str) -> tuple[Path, Path]:
    workspace = tmp_path / "linked"
    workspace.mkdir()
    if kind == "populated":
        foreign = tmp_path / "foreign"
        foreign.mkdir()
        bootstrap_workspace_identity(foreign)
        with closing(EventStore(foreign, auto_prune=False)) as store:
            store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                          payload={"value": 1}, skip_rbac=True)
        target = foreign / ".agentbus"
        (target / "restore_journal.json").write_text(json.dumps(
            {"state": "SWAPPING", "inbox_path": str(foreign / "inbox.db"), "keep_previous": False}))
    else:
        target = tmp_path / "missing-state"
    (workspace / ".agentbus").symlink_to(target, target_is_directory=True)
    return workspace, target


def _entrypoints(workspace: Path, lock_path: Path):
    def supplied_lock_recovery():
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            task_backup.recover_interrupted_restore(workspace, lock_fd=fd)
        finally:
            os.fstat(fd)  # the supplied descriptor remains owned by the caller
            os.close(fd)

    def init_lock():
        with restore_lock.event_store_initialization_lock(workspace):
            pytest.fail("initialization lock acquired through linked state")

    legacy, signed = str(uuid.uuid4()), str(uuid.uuid4())
    return {
        "ensure_workspace_id": lambda: wi.ensure_workspace_id(workspace),
        "reconcile_workspace_id": lambda: wi.reconcile_workspace_id(
            workspace, expected_legacy_id=legacy, expected_signed_id=signed),
        "event_store": lambda: EventStore(workspace, auto_prune=False),
        "shared_lock": lambda: restore_lock.acquire_shared_restore_lock(workspace),
        "exclusive_lock": lambda: restore_lock.acquire_exclusive_restore_lock(workspace),
        "startup_lock": lambda: restore_lock.acquire_startup_restore_lock(workspace),
        "initialization_lock": init_lock,
        "recovery": lambda: task_backup.recover_interrupted_restore(workspace),
        "supplied_lock_recovery": supplied_lock_recovery,
        "restore": lambda: task_backup.restore_paired_databases(
            workspace, workspace / "inbox.db", workspace / "snapshot", actor="a", reason="r"),
    }


ENTRYPOINTS = list(_entrypoints(Path("/nonexistent"), Path("/nonexistent")))


@posix_only
@pytest.mark.parametrize("kind", ["populated", "dangling"])
@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
def test_linked_state_directory_rejected_before_state_io(tmp_path, monkeypatch, kind, entrypoint):
    workspace, target = _linked_workspace(tmp_path, kind)
    before = _snapshot(target)
    monkeypatch.setattr(restore_lock, "_lock",
                        lambda *a, **kw: pytest.fail("lock acquired through linked state"))
    monkeypatch.setattr(task_backup, "_mark_restore_corrupt",
                        lambda *a, **kw: pytest.fail("recovery marker written through linked state"))
    call = _entrypoints(workspace, tmp_path / "supplied.lock")[entrypoint]
    with pytest.raises(UnsafeStateDirectoryError, match="must not be a symbolic link"):
        call()
    assert _snapshot(target) == before
    assert (workspace / ".agentbus").is_symlink()
    assert os.readlink(workspace / ".agentbus") == str(target)


def test_state_directory_error_is_not_restore_lock_unsafety():
    # Recovery converts UnsafeRestoreLockError into an on-disk marker.
    assert issubclass(UnsafeStateDirectoryError, ValueError)
    assert not issubclass(UnsafeStateDirectoryError, restore_lock.UnsafeRestoreLockError)


def test_regular_state_directory_remains_usable(tmp_path):
    workspace_id = wi.ensure_workspace_id(tmp_path)
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                      payload={"value": 1}, skip_rbac=True)
    assert wi.ensure_workspace_id(tmp_path) == workspace_id
    assert not (tmp_path / ".agentbus").is_symlink()


# --- migrated cursor serialization ------------------------------------------


def _legacy_with_cursor(workspace: Path, extra_json: str) -> tuple[str, str, Path, Path]:
    trusted = bootstrap_workspace_identity(workspace).workspace_id
    legacy = str(uuid.uuid4())
    state = workspace / ".agentbus"
    (state / "workspace_id").write_text(legacy + "\n")
    cursor_path = state / "posthog_cursor.json"
    Cursor(workspace_id=legacy, last_event_id=40, delivered_events_total=7).save(cursor_path)
    raw = cursor_path.read_text(encoding="utf-8").rstrip()
    assert raw.endswith("}")
    cursor_path.write_text(raw[:-1] + ', "extra": ' + extra_json + "}", encoding="utf-8")
    Cursor.load(cursor_path, legacy)
    return trusted, legacy, state / "workspace_id", cursor_path


@pytest.mark.parametrize("extra_json", ["Infinity", "NaN", "-Infinity", '"\\ud800"', '{"k": ["\\udfff"]}'])
def test_unwritable_migrated_cursor_refused_before_pending_journal(tmp_path, extra_json):
    trusted, legacy, identity_path, cursor_path = _legacy_with_cursor(tmp_path, extra_json)
    pending = tmp_path / ".agentbus" / "workspace_id_reconciliation.pending.json"
    before = {path: path.read_bytes() for path in (identity_path, cursor_path)}
    with pytest.raises(ValueError, match="migrated PostHog cursor cannot be preserved"):
        wi.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert not pending.exists()
    assert not list((tmp_path / ".agentbus").glob("workspace_id_reconciliation.*"))
    assert {path: path.read_bytes() for path in before} == before
    # Without a pending journal, normal lookup reports the mismatch rather
    # than an interrupted reconciliation.
    with pytest.raises(ValueError, match="identity mismatch"):
        wi.ensure_workspace_id(tmp_path)


def test_serializable_unknown_cursor_fields_are_preserved(tmp_path):
    extra = {"nested": [1, 2.5, "é", None, True], "big": 2 ** 70}
    trusted, legacy, identity_path, cursor_path = _legacy_with_cursor(
        tmp_path, json.dumps(extra, ensure_ascii=False))
    original = json.loads(cursor_path.read_text(encoding="utf-8"))
    wi.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    migrated = json.loads(cursor_path.read_text(encoding="utf-8"))
    assert migrated == {**original, "workspace_id": trusted}
    assert migrated["extra"] == extra and migrated["last_event_id"] == 40
    assert Cursor.load(cursor_path, trusted).last_event_id == 40
    assert identity_path.read_text().strip() == trusted
    assert wi.ensure_workspace_id(tmp_path) == trusted


# --- POSIX descriptor-based identity reads ----------------------------------


@posix_only
def test_fifo_workspace_id_is_rejected_without_blocking(tmp_path):
    workspace = tmp_path / "ws"
    state = workspace / ".agentbus"
    state.mkdir(parents=True)
    fifo = state / "workspace_id"
    os.mkfifo(fifo)
    script = textwrap.dedent("""
        import sys
        from pathlib import Path
        from agentbus.workspace_identity import ensure_workspace_id
        try:
            ensure_workspace_id(Path(sys.argv[1]))
        except ValueError as exc:
            print("REJECTED", exc)
        else:
            print("ACCEPTED")
    """)
    result = subprocess.run([sys.executable, "-c", script, str(workspace)], env=dict(os.environ),
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    assert "REJECTED workspace identity must be a private regular file" in result.stdout
    assert fifo.is_fifo()


@posix_only
def test_identity_open_uses_nonblocking_nofollow_descriptor(tmp_path, monkeypatch):
    value = wi.ensure_workspace_id(tmp_path)
    flags = []
    real_open = os.open

    def recording_open(path, mode, *args, **kwargs):
        if Path(path).name == "workspace_id":
            flags.append(mode)
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(wi.os, "open", recording_open)
    assert wi.ensure_workspace_id(tmp_path) == value
    assert flags and all(f & os.O_NONBLOCK and f & os.O_NOFOLLOW for f in flags)


@posix_only
@pytest.mark.parametrize("entry", ["symlink", "hardlink"])
def test_identity_link_entries_remain_rejected(tmp_path, entry):
    state = tmp_path / ".agentbus"
    state.mkdir()
    real = tmp_path / "real_id"
    real.write_text(str(uuid.uuid4()) + "\n")
    target = state / "workspace_id"
    if entry == "symlink":
        target.symlink_to(real)
    else:
        os.link(real, target)
    before = real.read_bytes()
    with pytest.raises(ValueError, match="private regular file"):
        wi.ensure_workspace_id(tmp_path)
    assert real.read_bytes() == before
    assert target.is_symlink() == (entry == "symlink")


# --- Windows handle-based identity reads (deterministic API fakes) ---------


class _FakeKernel:
    def __init__(self, *, attributes=0x80, links=1, file_type=1, handle=4242,
                 create_ok=True, info_ok=True):
        self.attributes, self.links, self.file_type = attributes, links, file_type
        self.handle, self.create_ok, self.info_ok = handle, create_ok, info_ok
        self.calls: list = []
        self.closed: list = []

    def CreateFileW(self, name, access, share, security, disposition, flags, template):
        self.calls.append(("CreateFileW", name, access, share, disposition, flags))
        return self.handle if self.create_ok else ctypes.c_void_p(-1).value

    def GetFileType(self, handle):
        self.calls.append(("GetFileType", handle))
        return self.file_type

    def GetFileInformationByHandle(self, handle, ref):
        self.calls.append(("GetFileInformationByHandle", handle))
        if not self.info_ok:
            return 0
        ref._obj.dwFileAttributes = self.attributes
        ref._obj.nNumberOfLinks = self.links
        return 1

    def CloseHandle(self, handle):
        self.closed.append(handle)
        return 1


def _install_fake_windows(monkeypatch, kernel, osfhandle):
    monkeypatch.setattr(wi, "_windows_kernel32", lambda: kernel)
    monkeypatch.setattr(wi, "_open_osfhandle", osfhandle)


@pytest.mark.parametrize("attributes,links,file_type", [
    (0x80 | 0x400, 1, 1),   # reparse point (symlink) even though it names a file
    (0x20 | 0x400, 1, 1),
    (0x10, 1, 1),           # directory
    (0x80, 2, 1),           # unrelated hard link
    (0x80, 1, 2),           # character device / console
    (0x80, 1, 3),           # pipe
])
def test_windows_identity_rejects_unsafe_opened_handle(tmp_path, monkeypatch, attributes, links, file_type):
    kernel = _FakeKernel(attributes=attributes, links=links, file_type=file_type)
    _install_fake_windows(monkeypatch, kernel, lambda handle: pytest.fail("handle converted to fd"))
    with pytest.raises(ValueError, match="private regular file"):
        wi._open_workspace_id_windows(tmp_path / "workspace_id")
    create = kernel.calls[0]
    assert create[0] == "CreateFileW" and create[1] == str(tmp_path / "workspace_id")
    assert create[5] & wi._FILE_FLAG_OPEN_REPARSE_POINT
    assert create[4] == wi._OPEN_EXISTING
    assert kernel.closed == [kernel.handle]


def test_windows_identity_info_failure_closes_handle(tmp_path, monkeypatch):
    kernel = _FakeKernel(info_ok=False)
    _install_fake_windows(monkeypatch, kernel, lambda handle: pytest.fail("handle converted to fd"))
    with pytest.raises(OSError):
        wi._open_workspace_id_windows(tmp_path / "workspace_id")
    assert kernel.closed == [kernel.handle]


def test_windows_identity_open_failure_has_no_handle_to_close(tmp_path, monkeypatch):
    kernel = _FakeKernel(create_ok=False)
    _install_fake_windows(monkeypatch, kernel, lambda handle: pytest.fail("handle converted to fd"))
    with pytest.raises(OSError):
        wi._open_workspace_id_windows(tmp_path / "workspace_id")
    assert kernel.closed == []
    assert [call[0] for call in kernel.calls] == ["CreateFileW"]


def test_windows_identity_fd_conversion_failure_closes_handle(tmp_path, monkeypatch):
    kernel = _FakeKernel()

    def failing(handle):
        raise OSError(errno.EMFILE, "too many descriptors")

    _install_fake_windows(monkeypatch, kernel, failing)
    with pytest.raises(OSError, match="too many descriptors"):
        wi._open_workspace_id_windows(tmp_path / "workspace_id")
    assert kernel.closed == [kernel.handle]


def test_windows_identity_regular_file_is_read_through_validated_handle(tmp_path, monkeypatch):
    value = wi.ensure_workspace_id(tmp_path)
    target = tmp_path / ".agentbus" / "workspace_id"
    kernel = _FakeKernel()
    converted = []
    descriptor_source = tmp_path / "descriptor-identity"
    descriptor_source.write_text(value)
    target.write_text("12345678-1234-4234-8234-123456789abc")

    def osfhandle(handle):
        # Every validation call must precede the transfer of handle ownership.
        assert [call[0] for call in kernel.calls] == [
            "CreateFileW", "GetFileType", "GetFileInformationByHandle"]
        converted.append(handle)
        return os.open(descriptor_source, os.O_RDONLY)

    _install_fake_windows(monkeypatch, kernel, osfhandle)
    monkeypatch.setattr(wi, "sys", types.SimpleNamespace(platform="win32"))
    monkeypatch.setattr(wi, "_open_workspace_id_posix",
                        lambda *a, **kw: pytest.fail("POSIX open used on Windows"))
    assert wi.ensure_workspace_id(tmp_path) == value
    assert converted == [kernel.handle]
    assert kernel.closed == []  # the CRT descriptor owns and closes the handle
