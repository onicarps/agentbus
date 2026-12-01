"""Workspace state-directory entry validation shared by state entrypoints."""

from __future__ import annotations

import os
import stat
import sys
import uuid
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath

_FILE_ATTRIBUTE_REPARSE_POINT = 0x400


class UnsafeStateDirectoryError(ValueError):
    """The workspace ``.agentbus`` entry would redirect state elsewhere."""


def require_state_directory(workspace: Path) -> None:
    """Reject a symbolic-link or reparse-point ``.agentbus`` entry.

    A missing entry is accepted so callers can create it. Only the entry
    itself is inspected; the workspace path is resolved by callers.
    """
    path = os.path.join(os.fspath(workspace), ".agentbus")
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT:
        raise UnsafeStateDirectoryError("workspace state directory .agentbus must not be a symbolic link")


def ensure_state_directory(workspace: Path) -> None:
    """Create ``.agentbus`` if needed, never through a link."""
    require_state_directory(workspace)
    os.makedirs(os.path.join(os.fspath(workspace), ".agentbus"), exist_ok=True)
    # makedirs(exist_ok=True) accepts a link to a directory created meanwhile.
    require_state_directory(workspace)


class StateDirectory:
    """Pinned UUID state directory, not a pathname authorization check.

    POSIX children use dir_fd throughout. Windows pins a verified directory
    without delete sharing, so it cannot be renamed/replaced until close.
    Workspace ancestors are trusted, as at the other state entrypoints.
    """

    def __init__(self, workspace: Path):
        self.path = workspace / ".agentbus"
        self.fd = None
        self.handle = None
        ensure_state_directory(workspace)
        if sys.platform == "win32":
            from agentbus.workspace_identity import _open_state_directory_windows

            self.handle = _open_state_directory_windows(self.path)
        else:
            self.fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
                              | getattr(os, "O_CLOEXEC", 0))
            try:
                if not stat.S_ISDIR(os.fstat(self.fd).st_mode):
                    raise UnsafeStateDirectoryError("workspace state directory must be a directory")
            except BaseException:
                os.close(self.fd)
                raise

    def __enter__(self):
        return self

    def __str__(self):
        return str(self.path)

    def __exit__(self, *_):
        if self.fd is not None:
            os.close(self.fd)
        if self.handle is not None:
            from agentbus.workspace_identity import _windows_kernel32

            _windows_kernel32().CloseHandle(self.handle)

    def __truediv__(self, name: str):
        return StateEntry(self, name)

    def require_current(self):
        """Refuse pathname-based trust loading if the pinned entry was moved."""
        require_state_directory(self.path.parent)
        if self.fd is not None:
            info, current = os.fstat(self.fd), self.path.stat()
            if (info.st_dev, info.st_ino) != (current.st_dev, current.st_ino):
                raise UnsafeStateDirectoryError("workspace state directory changed")

    def temporary(self, prefix: str):
        while True:
            entry = self / (prefix + uuid.uuid4().hex)
            try:
                return entry.open_fd(os.O_WRONLY | os.O_CREAT | os.O_EXCL), entry
            except FileExistsError:
                continue

    def sync(self):
        if self.fd is not None:
            os.fsync(self.fd)
        # Windows directory durability is intentionally not claimed.

    @contextmanager
    def identity_lock(self):
        from agentbus.restore_lock import _is_lock_contention, _lock, _unlock
        import time

        fd = (self / "workspace_id.init.lock").open_fd(os.O_RDWR | os.O_CREAT)
        acquired = False
        try:
            try:
                budget = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
            except ValueError:
                budget = 0
            deadline = time.monotonic() + (budget / 1000 if budget > 0 else 10 if os.name == "nt" else 5)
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
                        raise TimeoutError("workspace identity initialization lock deadline exceeded") from exc
                    time.sleep(min(0.01, remaining))
            yield
        finally:
            try:
                if acquired:
                    _unlock(fd)
            finally:
                os.close(fd)


class StateEntry:
    """One child of a pinned directory; deliberately not os.PathLike."""

    def __init__(self, parent: StateDirectory, name: str):
        if (not name or name in (".", "..") or "/" in name or "\\" in name
                or Path(name).drive or PureWindowsPath(name).drive):
            raise ValueError("state entry must be a single filename")
        self.parent, self.name = parent, name

    def __str__(self):
        return str(self.parent.path / self.name)

    def open_fd(self, flags=os.O_RDONLY, *, private=True):
        from agentbus.workspace_identity import _open_private_file_windows

        if self.parent.fd is None:
            return _open_private_file_windows(self.parent.path / self.name, flags, private=private)
        fd = os.open(self.name, flags | os.O_NONBLOCK | os.O_NOFOLLOW
                     | getattr(os, "O_CLOEXEC", 0), 0o600, dir_fd=self.parent.fd)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or (private and info.st_nlink != 1):
                raise ValueError("workspace identity must be a private regular file")
            return fd
        except BaseException:
            os.close(fd)
            raise

    def lstat(self):
        if self.parent.fd is None:
            return (self.parent.path / self.name).lstat()
        return os.stat(self.name, dir_fd=self.parent.fd, follow_symlinks=False)

    stat = lstat

    def exists(self):
        try:
            self.lstat()
            return True
        except FileNotFoundError:
            return False

    def is_symlink(self):
        return self.exists() and stat.S_ISLNK(self.lstat().st_mode)

    def read_text(self, *, encoding="utf-8"):
        with os.fdopen(self.open_fd(), encoding=encoding) as stream:
            return stream.read()

    def unlink(self, *, missing_ok=False):
        try:
            if self.parent.fd is None:
                (self.parent.path / self.name).unlink()
            else:
                os.unlink(self.name, dir_fd=self.parent.fd)
        except FileNotFoundError:
            if not missing_ok:
                raise

    def replace(self, target):
        if self.parent is not target.parent:
            raise ValueError("state replacement crosses directories")
        if self.parent.fd is None:
            os.replace(self.parent.path / self.name, self.parent.path / target.name)
        else:
            os.replace(self.name, target.name, src_dir_fd=self.parent.fd, dst_dir_fd=self.parent.fd)

    def link(self, target):
        if self.parent is not target.parent:
            raise ValueError("state link crosses directories")
        if self.parent.fd is None:
            os.link(self.parent.path / self.name, self.parent.path / target.name, follow_symlinks=False)
        else:
            os.link(self.name, target.name, src_dir_fd=self.parent.fd, dst_dir_fd=self.parent.fd,
                    follow_symlinks=False)
