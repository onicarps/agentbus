"""Persistent workspace identifier shared by backup and identity bootstrap."""

import os
import errno
import functools
import json
import stat
import sys
import tempfile
import uuid
from pathlib import Path


def ensure_workspace_id(workspace: Path, *, preferred: str | None = None) -> str:
    from agentbus.state_directory import ensure_state_directory
    from agentbus.wake_queue import _resume_lock

    ensure_state_directory(workspace)
    state = workspace / ".agentbus"
    with _resume_lock(state / "workspace_id", suffix=".init.lock"):
        return _ensure_workspace_id_locked(workspace, preferred=preferred)


def _ensure_workspace_id_locked(workspace: Path, *, preferred: str | None) -> str:
    from agentbus.identity import configured, load_trust_state
    from agentbus.state_directory import ensure_state_directory
    from agentbus.task_shadow import _publish_noreplace

    if preferred is not None:
        try:
            uuid.UUID(preferred)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("workspace_id must be a valid UUID") from exc
    trusted = load_trust_state(workspace).workspace_id if configured(workspace) else None
    if trusted is not None and preferred is not None and preferred != trusted:
        raise ValueError("preferred workspace_id does not match configured trust state")
    ensure_state_directory(workspace)
    state = workspace / ".agentbus"
    target = state / "workspace_id"
    if (state / "workspace_id_reconciliation.pending.json").exists():
        raise ValueError("workspace identity reconciliation interrupted; rerun doctor --reconcile-workspace-id")
    marker = state / ".workspace-id-link.pending.json"
    if marker.exists() or marker.is_symlink():
        _recover_workspace_id_link(target, marker)
    if not target.exists() and not target.is_symlink():
        value = preferred if preferred is not None else trusted or str(uuid.uuid4())
        try:
            uuid.UUID(value)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("workspace_id must be a valid UUID") from exc
        fd, name = tempfile.mkstemp(prefix=".workspace-id-", dir=state)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(value + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            try:
                try:
                    _publish_noreplace(Path(name), target)
                except OSError as exc:
                    if exc.errno not in (errno.ENOTSUP, errno.ENOSYS, errno.EINVAL):
                        raise
                    # Record the exact staging inode before publishing its link.
                    from agentbus.wake_mailbox import write_synced_json

                    info = os.stat(name, follow_symlinks=False)
                    write_synced_json(marker, {"name": Path(name).name,
                                               "dev": info.st_dev, "ino": info.st_ino})
                    os.link(name, target)
            except FileExistsError:
                pass
        finally:
            if os.path.exists(name):
                os.unlink(name)
            if marker.exists():
                from agentbus.task_backup import _fsync_directory

                _fsync_directory(state)
                marker.unlink()
    fd = _open_workspace_id(target)
    with os.fdopen(fd, encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("workspace identity must be a private regular file")
        value = stream.read().strip()
    try:
        uuid.UUID(value)
    except (ValueError, TypeError, AttributeError):
        raise ValueError(f"workspace_id in {target} is not a valid UUID") from None
    if trusted is not None and value != trusted:
        # A legacy telemetry UUID has no authenticated binding to the signed
        # workspace. Preserve both it and its cursor until explicitly reconciled.
        raise ValueError(
            "workspace identity mismatch between file and trust state; "
            "explicit legacy identity/cursor reconciliation is required"
        )
    if preferred is not None and value != preferred:
        raise ValueError("workspace identity mismatch or empty workspace_id")
    # A winning link may be visible before its creator syncs the directory,
    # including after a previous sync error. Every successful observer must
    # establish durability; never replace or regenerate the winning UUID.
    from agentbus.task_backup import _fsync_directory

    _fsync_directory(state)
    # Persist the .agentbus entry itself as well; retry on every observer in
    # case the creator published the UUID but could not sync its parent.
    _fsync_directory(workspace)
    return value

_PRIVATE_IDENTITY_ERROR = "workspace identity must be a private regular file"


def _open_workspace_id(target: Path) -> int:
    if sys.platform == "win32":
        return _open_workspace_id_windows(target)
    return _open_workspace_id_posix(target)


def _open_workspace_id_posix(target: Path) -> int:
    # O_NONBLOCK keeps a writerless FIFO from blocking under the init lock;
    # the opened descriptor is then validated before any read.
    flags = os.O_RDONLY | os.O_NONBLOCK | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(target, flags)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EMLINK):
            raise ValueError(_PRIVATE_IDENTITY_ERROR) from exc
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError(_PRIVATE_IDENTITY_ERROR)
    except BaseException:
        os.close(fd)
        raise
    return fd


_GENERIC_READ = 0x80000000
_FILE_SHARE_READ_WRITE_DELETE = 0x1 | 0x2 | 0x4
_OPEN_EXISTING = 3
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_FILE_ATTRIBUTE_DIRECTORY = 0x10
_FILE_ATTRIBUTE_REPARSE_POINT = 0x400
_FILE_TYPE_DISK = 1


@functools.cache
def _by_handle_file_information():
    from ctypes import Structure, wintypes

    class ByHandleFileInformation(Structure):
        _fields_ = [("dwFileAttributes", wintypes.DWORD), ("ftCreationTime", wintypes.FILETIME),
                    ("ftLastAccessTime", wintypes.FILETIME), ("ftLastWriteTime", wintypes.FILETIME),
                    ("dwVolumeSerialNumber", wintypes.DWORD), ("nFileSizeHigh", wintypes.DWORD),
                    ("nFileSizeLow", wintypes.DWORD), ("nNumberOfLinks", wintypes.DWORD),
                    ("nFileIndexHigh", wintypes.DWORD), ("nFileIndexLow", wintypes.DWORD)]

    return ByHandleFileInformation


def _windows_kernel32():
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                                   wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    kernel.CreateFileW.restype = wintypes.HANDLE
    kernel.GetFileType.argtypes = [wintypes.HANDLE]
    kernel.GetFileType.restype = wintypes.DWORD
    kernel.GetFileInformationByHandle.argtypes = [wintypes.HANDLE,
                                                  ctypes.POINTER(_by_handle_file_information())]
    kernel.GetFileInformationByHandle.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    return kernel


def _open_osfhandle(handle: int) -> int:
    import msvcrt

    return msvcrt.open_osfhandle(handle, os.O_RDONLY)


def _windows_error(action: str, target: Path) -> OSError:
    import ctypes

    code = getattr(ctypes, "get_last_error", lambda: 0)()
    return OSError(None, f"{action} failed for workspace identity", str(target), code)


def _open_workspace_id_windows(target: Path) -> int:
    """Open without following reparse points and validate the opened handle."""
    import ctypes

    kernel = _windows_kernel32()
    handle = kernel.CreateFileW(str(target), _GENERIC_READ, _FILE_SHARE_READ_WRITE_DELETE, None,
                                _OPEN_EXISTING, _FILE_FLAG_OPEN_REPARSE_POINT, None)
    if handle is None or handle == ctypes.c_void_p(-1).value:
        raise _windows_error("CreateFileW", target)
    try:
        if kernel.GetFileType(handle) != _FILE_TYPE_DISK:
            raise ValueError(_PRIVATE_IDENTITY_ERROR)
        info = _by_handle_file_information()()
        if not kernel.GetFileInformationByHandle(handle, ctypes.byref(info)):
            raise _windows_error("GetFileInformationByHandle", target)
        if (info.dwFileAttributes & (_FILE_ATTRIBUTE_DIRECTORY | _FILE_ATTRIBUTE_REPARSE_POINT)
                or info.nNumberOfLinks != 1):
            raise ValueError(_PRIVATE_IDENTITY_ERROR)
        return _open_osfhandle(handle)
    except BaseException:
        kernel.CloseHandle(handle)
        raise


def _recover_workspace_id_link(target: Path, marker: Path) -> None:
    from agentbus.task_backup import _fsync_directory

    info = marker.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or (os.name != "nt" and stat.S_IMODE(info.st_mode) != 0o600):
        raise ValueError("unsafe workspace identity staging record")
    try:
        record = json.loads(marker.read_text(encoding="utf-8"))
        name, dev, ino = record["name"], record["dev"], record["ino"]
        if (not isinstance(name, str) or not name.startswith(".workspace-id-")
                or Path(name).name != name or type(dev) is not int or type(ino) is not int):
            raise ValueError("invalid staging record")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("invalid workspace identity staging record") from exc
    alias = target.parent / name
    for path in (target, alias):
        if path.exists() or path.is_symlink():
            saved = path.lstat()
            if not stat.S_ISREG(saved.st_mode) or (saved.st_dev, saved.st_ino) != (dev, ino):
                raise ValueError("workspace identity staging inode mismatch")
    if target.exists() and target.stat().st_nlink != (2 if alias.exists() else 1):
        raise ValueError("workspace identity has unrelated hard links")
    if alias.exists():
        if alias.stat().st_nlink != (2 if target.exists() else 1):
            raise ValueError("workspace identity staging has unrelated hard links")
        alias.unlink()
        _fsync_directory(target.parent)
    marker.unlink()
    _fsync_directory(target.parent)

def reconcile_workspace_id(workspace: Path, *, expected_legacy_id: str,
                           expected_signed_id: str) -> dict:
    """Explicit offline adoption of a verified signed UUID, never a cursor reset."""
    from agentbus.identity import load_trust_state
    from agentbus.posthog import Cursor
    from agentbus.restore_lock import _lock, _unlock, acquire_exclusive_restore_lock, release_restore_lock
    from agentbus.state_directory import require_state_directory
    from agentbus.task_backup import _fsync_directory
    from agentbus.wake_mailbox import write_synced_json

    workspace = workspace.resolve(strict=True)
    for value in (expected_legacy_id, expected_signed_id):
        uuid.UUID(value)
    require_state_directory(workspace)
    fd = acquire_exclusive_restore_lock(workspace)
    streamer_fd = None
    streamer_locked = False
    try:
        state = workspace / ".agentbus"
        streamer_fd = os.open(state / "posthog_streamer.pid",
                              os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        info = os.fstat(streamer_fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unsafe PostHog streamer lock")
        _lock(streamer_fd, exclusive=True)
        streamer_locked = True
        trust = load_trust_state(workspace)
        if trust.workspace_id != expected_signed_id:
            raise ValueError("expected signed workspace identity does not match verified trust state")
        identity = state / "workspace_id"
        cursor_path = state / "posthog_cursor.json"
        pending = state / "workspace_id_reconciliation.pending.json"
        audit = state / f"workspace_id_reconciliation.{expected_legacy_id}.{expected_signed_id}.json"
        for path in (identity, cursor_path, pending, audit):
            if path.exists() or path.is_symlink():
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("reconciliation requires private regular state files")
        if pending.exists() or audit.exists():
            recovered = pending if pending.exists() else audit
            journal = json.loads(recovered.read_text(encoding="utf-8"))
            if (not isinstance(journal, dict) or journal.get("legacy_id") != expected_legacy_id
                    or journal.get("signed_id") != expected_signed_id):
                raise ValueError("reconciliation journal identity mismatch")
            _require_cursor_snapshot(journal.get("cursor_before"), expected_legacy_id)
            if recovered == audit:
                if identity.read_text(encoding="utf-8").strip() != expected_signed_id:
                    raise ValueError("workspace identity changed during reconciliation")
                if cursor_path.exists():
                    Cursor.load(cursor_path, expected_signed_id)
                elif journal.get("cursor_before") is not None:
                    raise ValueError("PostHog cursor disappeared during reconciliation")
                _fsync_directory(state)
                return {"workspace_id": expected_signed_id, "legacy_workspace_id": expected_legacy_id,
                        "cursor_preserved": True, "audit": str(audit)}
            if recovered == pending:
                # The interrupted run may have published the journal without
                # syncing it. Establish its durability before replaying any
                # cursor/identity update that depends on it.
                _fsync_file(pending)
                _fsync_directory(state)
        else:
            if identity.read_text(encoding="utf-8").strip() != expected_legacy_id:
                raise ValueError("expected legacy workspace identity does not match file")
            cursor_raw = cursor_path.read_text(encoding="utf-8") if cursor_path.exists() else None
            if cursor_raw is not None:
                Cursor.load(cursor_path, expected_legacy_id)
            _migrated_cursor(cursor_raw, expected_signed_id)
            journal = {"legacy_id": expected_legacy_id, "signed_id": expected_signed_id,
                       "cursor_before": cursor_raw}
            write_synced_json(pending, journal)
        if identity.read_text(encoding="utf-8").strip() not in {expected_legacy_id, expected_signed_id}:
            raise ValueError("workspace identity changed during reconciliation")
        original = journal["cursor_before"]
        updated = _migrated_cursor(original, expected_signed_id)
        if cursor_path.exists():
            current = json.loads(cursor_path.read_text(encoding="utf-8"))
            if original is None or current not in (json.loads(original), updated):
                raise ValueError("PostHog cursor changed during reconciliation")
        elif original is not None:
            raise ValueError("PostHog cursor disappeared during reconciliation")
        # Journal first, cursor second, identity last. Any intermediate state
        # blocks normal open; rerunning the exact command finishes idempotently.
        if updated is not None:
            write_synced_json(cursor_path, updated)
        _replace_workspace_id(identity, expected_signed_id)
        if pending.exists():
            if audit.exists() and json.loads(audit.read_text(encoding="utf-8")) != journal:
                raise ValueError("conflicting workspace identity reconciliation audit")
            os.replace(pending, audit)
        _fsync_directory(state)
        return {"workspace_id": expected_signed_id, "legacy_workspace_id": expected_legacy_id,
                "cursor_preserved": True, "audit": str(audit)}
    finally:
        try:
            if streamer_fd is not None:
                try:
                    if streamer_locked:
                        _unlock(streamer_fd)
                finally:
                    os.close(streamer_fd)
        finally:
            release_restore_lock(fd)


def _migrated_cursor(raw: str | None, signed_id: str) -> dict | None:
    """Return the migrated cursor, refusing what write_synced_json cannot write."""
    if raw is None:
        return None
    updated = {**json.loads(raw), "workspace_id": signed_id}
    try:
        json.dumps(updated, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f"migrated PostHog cursor cannot be preserved: {exc}") from exc
    return updated


def _require_cursor_snapshot(raw: object, legacy_id: str) -> None:
    if raw is None:
        return
    try:
        snapshot = json.loads(raw) if isinstance(raw, str) else None
    except json.JSONDecodeError:
        snapshot = None
    if not isinstance(snapshot, dict) or snapshot.get("workspace_id") != legacy_id:
        raise ValueError("reconciliation journal cursor snapshot is invalid")


def _fsync_file(path: Path) -> None:
    flags = (os.O_RDWR if os.name == "nt" else os.O_RDONLY) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _replace_workspace_id(path: Path, value: str) -> None:
    from agentbus.task_backup import _fsync_directory

    fd, name = tempfile.mkstemp(prefix=".workspace-id-reconcile-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(value + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        _fsync_directory(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)
