"""Runtime guard for the SQLite WAL-reset defect."""

import os
import sqlite3


class UnsafeSQLiteRuntimeError(RuntimeError):
    """The loaded SQLite runtime is known to be vulnerable."""


def sqlite_runtime_safe(version: tuple[int, ...] | None = None) -> bool:
    version = sqlite3.sqlite_version_info if version is None else version
    return (version < (3, 7, 0) or version >= (3, 51, 3)
            or (version[:2] == (3, 50) and version >= (3, 50, 7))
            or (version[:2] == (3, 44) and version >= (3, 44, 6)))


def require_safe_sqlite(*, allow_unsafe_sqlite: bool = False, journal_mode: str = "WAL") -> None:
    if journal_mode.upper() != "WAL":
        return
    if not sqlite_runtime_safe() and not allow_unsafe_sqlite and os.getenv("AGENTBUS_ALLOW_UNSAFE_SQLITE") != "1":
        raise UnsafeSQLiteRuntimeError(
            f"SQLite version {sqlite3.sqlite_version} is vulnerable to the WAL-reset bug "
            "(requires >=3.51.3, 3.50.7+, or 3.44.6+ on the respective release branches). "
            "Set AGENTBUS_ALLOW_UNSAFE_SQLITE=1 for non-authoritative development/testing"
        )
