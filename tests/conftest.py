"""Shared development-test synchronization helpers."""

import sqlite3
import threading
from contextlib import contextmanager

import pytest


@pytest.fixture
def sqlite_contention(monkeypatch):
    """Release a real writer only after the operation observes SQLITE_BUSY."""
    @contextmanager
    def contend(inbox, path, on_release=lambda: None):
        connection = inbox._conn
        blocked = threading.Event()
        errors = []
        lock = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        lock.execute("BEGIN IMMEDIATE")

        class ObserveContention:
            def __getattr__(self, name):
                return getattr(connection, name)

            def execute(self, sql, *args):
                try:
                    return connection.execute(sql, *args)
                except sqlite3.OperationalError as exc:
                    if sql == "BEGIN IMMEDIATE" and exc.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY:
                        blocked.set()
                    raise

        def release():
            try:
                assert blocked.wait(5), "operation never observed the contended writer"
                on_release()
            except BaseException as exc:
                errors.append(exc)
            finally:
                lock.rollback()

        monkeypatch.setattr(inbox, "_conn", ObserveContention())
        thread = threading.Thread(target=release)
        thread.start()
        try:
            yield blocked
        finally:
            thread.join(10)
            assert not thread.is_alive()
            lock.close()
            inbox._conn = connection
            assert not errors, errors
        assert blocked.is_set()

    return contend
