"""Cross-runtime workspace locks for offline paired restore."""

from __future__ import annotations

import errno
import os
import sqlite3
import stat
import sys
import time
from contextlib import contextmanager
from pathlib import Path, PosixPath, WindowsPath


class UnsafeRestoreLockError(ValueError):
    """The mutex descriptor is not a trustworthy workspace-local lock."""


def inbox_workspace(path: Path) -> Path | None:
    """Resolve one canonical restore lock domain for an inbox pathname."""
    path = Path(path).resolve()
    if path.parent.name == ".agentbus":
        return path.parent.parent
    return next((parent for parent in path.parents if (parent / ".agentbus").is_dir()), None)


def require_inbox_workspace(path: Path, workspace: Path) -> None:
    resolved, selected = Path(path).resolve(), Path(workspace).resolve()
    if not resolved.is_relative_to(selected):
        raise ValueError("inbox path is outside the selected workspace")
    canonical = inbox_workspace(resolved)
    if canonical is not None and canonical != selected:
        raise ValueError("inbox canonical workspace conflicts with selected restore lock domain")


@contextmanager
def event_store_initialization_lock(workspace: Path):
    """Serialize cold PRAGMA transitions and migrations, never warm readers."""
    from agentbus.state_directory import require_state_directory

    native_path = WindowsPath if sys.platform == "win32" else PosixPath
    require_state_directory(native_path(workspace))
    path = native_path(workspace) / ".agentbus" / "events_init.lock"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    acquired = False
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("event initialization lock must be a regular file without hard links")
        try:
            budget_ms = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
        except ValueError:
            budget_ms = 0
        if budget_ms <= 0:
            budget_ms = 10000 if os.name == "nt" else 5000
        deadline = time.monotonic() + budget_ms / 1000
        while True:
            try:
                _lock(fd, exclusive=True)
                acquired = True
                break
            except OSError as exc:
                if not _is_lock_contention(exc):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("event store initialization lock deadline exceeded") from exc
                time.sleep(min(0.01, remaining))
        yield
    finally:
        try:
            if acquired:
                _unlock(fd)
        finally:
            os.close(fd)


def _lock(fd: int, *, exclusive: bool) -> None:
    if sys.platform == "win32":
        import ctypes
        import msvcrt
        from ctypes import wintypes

        class Overlapped(ctypes.Structure):
            _fields_ = [("Internal", ctypes.c_size_t), ("InternalHigh", ctypes.c_size_t),
                        ("Offset", wintypes.DWORD), ("OffsetHigh", wintypes.DWORD),
                        ("hEvent", wintypes.HANDLE)]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        lock = kernel.LockFileEx
        lock.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
                         wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(Overlapped)]
        lock.restype = wintypes.BOOL
        overlap = Overlapped()
        flags = 1 | (2 if exclusive else 0)
        if not lock(msvcrt.get_osfhandle(fd), flags, 0, 1, 0, ctypes.byref(overlap)):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        import fcntl

        fcntl.flock(fd, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)


def _open_restore_mutex(path: Path, *, create: bool) -> int:
    """No-follow, validated final-entry open for both writers and inspectors."""
    flags = (os.O_RDWR | os.O_CREAT) if create else os.O_RDONLY
    try:
        if sys.platform == "win32":
            from agentbus.workspace_identity import _open_private_file_windows

            try:
                return _open_private_file_windows(path, flags)
            except ValueError as exc:
                raise UnsafeRestoreLockError("restore lock must be a private regular file, not a reparse point") from exc
        fd = os.open(path, flags | getattr(os, "O_NONBLOCK", 0)
                     | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0), 0o600)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EMLINK):
            raise UnsafeRestoreLockError("restore lock must not be a symlink") from exc
        if exc.errno == errno.EISDIR:
            raise UnsafeRestoreLockError("restore lock must be a regular file without hard links") from exc
        raise
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise UnsafeRestoreLockError("restore lock must be a regular file without hard links")
        return fd
    except BaseException:
        os.close(fd)
        raise


def _acquire(workspace: Path, *, exclusive: bool) -> int:
    # Path() consults os.name, which callers may mock independently of the host.
    from agentbus.state_directory import ensure_state_directory

    native_path = WindowsPath if sys.platform == "win32" else PosixPath
    ensure_state_directory(native_path(workspace))
    directory = native_path(workspace) / ".agentbus"
    fd = _open_restore_mutex(directory / "restore.lock", create=True)
    try:
        _lock(fd, exclusive=exclusive)
        if not exclusive and any((directory / name).exists() for name in (
            "restore_journal.json", "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"
        )):
            raise RuntimeError("Unresolved restore state requires recovery before opening the database")
        if not exclusive:
            from agentbus.task_backup import _fsync_directory

            # A failed final restore sync can leave journal absence visible but
            # not durable. Persist that absence under the shared lock before
            # any opener is permitted to create normal SQLite sidecars.
            _fsync_directory(directory)
        return fd
    except BaseException:
        os.close(fd)
        raise


def acquire_shared_restore_lock(workspace: Path) -> int:
    """Acquire a nonblocking lifetime lock, rejecting unresolved restore state."""
    return _acquire(workspace, exclusive=False)


def acquire_exclusive_restore_lock(workspace: Path) -> int:
    """Acquire a nonblocking lock for a restore or recovery operation."""
    return _acquire(workspace, exclusive=True)


def release_restore_lock(fd: int) -> None:
    """Release the lock and its descriptor, including on Windows."""
    try:
        _unlock(fd)
    finally:
        os.close(fd)


class DatabaseLockedError(OSError):
    """The workspace is in use by a restore or another store."""


class DatabaseInconsistentError(sqlite3.DatabaseError, RuntimeError):
    """Restore recovery requires manual intervention."""


def _is_lock_contention(exc: OSError) -> bool:
    # LockFileEx reports ERROR_LOCK_VIOLATION; access-denied (5 / EACCES)
    # is a filesystem error, not evidence that a restore owns the lock.
    winerror = getattr(exc, "winerror", None)
    if winerror is not None:
        return winerror == 33
    return exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)


def _unlock(fd: int) -> None:
    """Release explicitly: Windows handle-close lock release can be delayed."""
    if sys.platform == "win32":
        import ctypes
        import msvcrt
        from ctypes import wintypes

        class Overlapped(ctypes.Structure):
            _fields_ = [("Internal", ctypes.c_size_t), ("InternalHigh", ctypes.c_size_t),
                        ("Offset", wintypes.DWORD), ("OffsetHigh", wintypes.DWORD),
                        ("hEvent", wintypes.HANDLE)]

        unlock = ctypes.WinDLL("kernel32", use_last_error=True).UnlockFileEx
        unlock.argtypes = [wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
                           wintypes.DWORD, ctypes.POINTER(Overlapped)]
        unlock.restype = wintypes.BOOL
        overlap = Overlapped()
        if not unlock(msvcrt.get_osfhandle(fd), 0, 1, 0, ctypes.byref(overlap)):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_UN)


def downgrade_exclusive_restore_lock(fd: int) -> None:
    """Convert an exclusive restore lock to a nonblocking shared lock."""
    if sys.platform == "win32":
        _unlock(fd)
    _lock(fd, exclusive=False)


def acquire_startup_restore_lock(workspace: Path, inbox_path: Path | None = None) -> int:
    """Recover a pending restore before retaining a lifetime shared lock."""
    from agentbus.state_directory import require_state_directory

    native_path = WindowsPath if sys.platform == "win32" else PosixPath
    require_state_directory(native_path(workspace))
    state = native_path(workspace) / ".agentbus"
    journal = state / "restore_journal.json"
    marker = state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"
    if journal.exists():
        from agentbus.task_backup import _require_restore_durability, recover_interrupted_restore

        # Unsupported recovery must refuse before even creating restore.lock.
        _require_restore_durability()
        try:
            fd = acquire_exclusive_restore_lock(workspace)
        except OSError as exc:
            if not _is_lock_contention(exc):
                raise
            raise DatabaseLockedError("workspace restore in progress") from exc
        try:
            recover_interrupted_restore(workspace, inbox_path, lock_fd=fd)
            try:
                downgrade_exclusive_restore_lock(fd)
            except OSError as exc:
                if not _is_lock_contention(exc):
                    raise
                raise DatabaseLockedError("workspace restore in progress") from exc
            if marker.exists():
                raise DatabaseInconsistentError("database requires manual intervention: unrecoverable restore state")
            if journal.exists():
                raise DatabaseLockedError("workspace restore in progress")
            from agentbus.task_backup import _fsync_directory

            _fsync_directory(state)
            return fd
        except BaseException:
            release_restore_lock(fd)
            raise
    try:
        return acquire_shared_restore_lock(workspace)
    except RuntimeError as exc:
        if marker.exists():
            raise DatabaseInconsistentError("database requires manual intervention: unrecoverable restore state") from exc
        raise DatabaseLockedError("workspace restore in progress") from exc
    except OSError as exc:
        if not _is_lock_contention(exc):
            raise
        raise DatabaseLockedError("workspace restore in progress") from exc


def inspect_restore_lock(workspace: Path) -> int:
    """Hold a shared restore lock for read-only inspection without creating state.

    A missing lock requires explicit workspace initialization, never an
    unprotected SQLite open. Unresolved restore state is refused
    rather than recovered, so inspection never writes to the workspace.
    """
    from agentbus.state_directory import require_state_directory

    native_path = WindowsPath if sys.platform == "win32" else PosixPath
    require_state_directory(native_path(workspace))
    state = native_path(workspace) / ".agentbus"

    def refuse_unresolved() -> None:
        if (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists():
            raise DatabaseInconsistentError("database requires manual intervention: unrecoverable restore state")
        if (state / "restore_journal.json").exists():
            raise RuntimeError("Unresolved restore state requires recovery; run `agentbus task restore --recover` before inspection")

    refuse_unresolved()
    try:
        fd = _open_restore_mutex(state / "restore.lock", create=False)
    except FileNotFoundError as exc:
        raise ValueError("workspace restore lock is missing; initialize the workspace with `agentbus init` before inspection") from exc
    try:
        try:
            _lock(fd, exclusive=False)
        except OSError as exc:
            if not _is_lock_contention(exc):
                raise
            raise DatabaseLockedError("workspace restore in progress") from exc
        refuse_unresolved()
        return fd
    except BaseException:
        os.close(fd)
        raise
