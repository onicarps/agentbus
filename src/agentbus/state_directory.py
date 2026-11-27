"""Workspace state-directory entry validation shared by state entrypoints."""

from __future__ import annotations

import os
import stat
from pathlib import Path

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
