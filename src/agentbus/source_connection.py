"""Process-local proof of restore exclusion before source SQLite opens.

This is an ownership API, not an attestation API: existing connections cannot
be enrolled. SQLite must physically close before the lifetime lock is released.
"""

from __future__ import annotations

import sqlite3
import sys
import threading
import weakref
from contextlib import contextmanager
from pathlib import Path

from agentbus.restore_lock import acquire_startup_restore_lock, release_restore_lock
from agentbus.state_directory import ensure_state_directory


_owners = weakref.WeakKeyDictionary()


def _physical_close(connection: sqlite3.Connection) -> None:
    sqlite3.Connection.close(connection)


class SourceLifetime:
    """Internal pre-open owner, also used by EventStore during setup."""

    def __init__(self, workspace: Path):
        self.workspace = Path(workspace).resolve()
        self.mutex = threading.RLock()
        self.connection = None
        self.active_operations = 0
        self.cursors = weakref.WeakSet()
        # Blob lifetime is normally owned by its caller. Strong tracking here
        # would keep abandoned native handles alive for the whole connection.
        self.blobs = weakref.WeakSet()
        self.fd = acquire_startup_restore_lock(self.workspace)

    def connect(self, **kwargs) -> sqlite3.Connection:
        if self.fd is None or self.connection is not None:
            raise ValueError("source lifetime cannot be reopened")
        path = self.workspace / ".agentbus" / "events.db"
        if path.is_symlink():
            raise ValueError("events database must not be a symlink")

        # ``autocommit`` became a sqlite3.connect keyword in Python 3.12.
        # Emulate only its unambiguous True mode on our supported Python 3.11
        # floor.  In particular, do not silently turn False into an unrelated
        # legacy connection mode.
        if sys.version_info < (3, 12) and "autocommit" in kwargs:
            if kwargs["autocommit"] is not True:
                raise TypeError("autocommit requires Python 3.12 or later")
            kwargs.pop("autocommit")
            kwargs["isolation_level"] = None
            emulate_native_autocommit = True
        else:
            emulate_native_autocommit = False

        def factory(*args, **options):
            # SQLite disposes failed native constructors itself. Once open,
            # retain the connection for close-before-unlock on later failures.
            connection = _SourceConnection(*args, **options)
            connection._lifetime = self
            connection._emulate_native_autocommit = emulate_native_autocommit
            self.connection = connection
            return connection

        connection = sqlite3.connect(path, factory=factory, **kwargs)
        _owners[connection] = weakref.ref(self)
        return connection

    def close(self) -> None:
        with self.mutex:
            if self.active_operations:
                raise RuntimeError("source connection is in use; close after the operation completes")
            if self.connection is not None:
                # A failed close must remain retryable and must NOT unlock.
                # sqlite3_close_v2 alone leaves a zombie handle when an active
                # cursor/blob still owns a statement, including SQLite locks.
                for cursor in list(self.cursors):
                    cursor.close()
                for blob in list(self.blobs):
                    blob.close()
                _physical_close(self.connection)
                _owners.pop(self.connection, None)
                self.connection = None
            if self.fd is not None:
                fd = self.fd
                self.fd = None
                release_restore_lock(fd)


class _SourceConnection(sqlite3.Connection):
    def commit(self):
        if self._emulate_native_autocommit:
            return None
        return super().commit()

    def rollback(self):
        if self._emulate_native_autocommit:
            return None
        return super().rollback()

    def __exit__(self, exc_type, exc_value, traceback):
        if self._emulate_native_autocommit:
            return False
        return super().__exit__(exc_type, exc_value, traceback)

    def cursor(self, *args, **kwargs):
        with self._lifetime.mutex:
            cursor = super().cursor(*args, **kwargs)
            self._lifetime.cursors.add(cursor)
            return cursor

    def execute(self, *args, **kwargs):
        with self._lifetime.mutex:
            return self.cursor().execute(*args, **kwargs)

    def executemany(self, *args, **kwargs):
        with self._lifetime.mutex:
            return self.cursor().executemany(*args, **kwargs)

    def executescript(self, *args, **kwargs):
        with self._lifetime.mutex:
            if self._emulate_native_autocommit:
                if kwargs or len(args) != 1:
                    raise TypeError("executescript() takes exactly one argument")
                cursor = self.cursor()
                statement = ""
                for character in args[0]:
                    statement += character
                    if sqlite3.complete_statement(statement):
                        cursor.execute(statement)
                        statement = ""
                if statement.strip():
                    cursor.execute(statement)
                return cursor
            return self.cursor().executescript(*args, **kwargs)

    def blobopen(self, *args, **kwargs):
        with self._lifetime.mutex:
            blob = super().blobopen(*args, **kwargs)
            self._lifetime.blobs.add(blob)
            return blob

    def backup(self, *args, **kwargs):
        # A native backup handle can also defer sqlite3_close_v2 completion.
        with source_operation(self):
            return super().backup(*args, **kwargs)

    def close(self) -> None:
        self._lifetime.close()

    def __del__(self):
        try:
            self.close()
        except BaseException:
            # Fail closed if physical close cannot be established.
            pass


def open_source_connection(workspace: Path, **kwargs) -> sqlite3.Connection:
    """Open canonical events.db under lifetime exclusion.

    Use contextlib.closing (SQLite's own context manager only commits/rolls
    back). Connection options, including native autocommit, pass to SQLite.
    """
    from agentbus.workspace_guard import assert_workspace_supported

    workspace = assert_workspace_supported(workspace)
    ensure_state_directory(workspace)
    owner = SourceLifetime(workspace)
    try:
        return owner.connect(**kwargs)
    except BaseException:
        owner.close()
        raise


@contextmanager
def source_operation(connection: sqlite3.Connection, workspace: Path | None = None,
                     *, nonblocking: bool = False):
    """Borrow a minted live owner, serializing physical close with the operation."""
    reference = _owners.get(connection) if isinstance(connection, _SourceConnection) else None
    owner = reference() if reference is not None else None
    if owner is None:
        raise ValueError("source connection requires lifetime ownership; use EventStore or open_source_connection")
    if not owner.mutex.acquire(blocking=not nonblocking):
        raise RuntimeError("source connection operation is already active")
    try:
        if owner.connection is not connection or owner.fd is None:
            raise ValueError("source connection lifetime ownership is closed")
        if workspace is not None and Path(workspace).resolve() != owner.workspace:
            raise ValueError("source connection does not belong to the selected workspace")
        owner.active_operations += 1
        try:
            yield owner.workspace
        finally:
            owner.active_operations -= 1
    finally:
        owner.mutex.release()
