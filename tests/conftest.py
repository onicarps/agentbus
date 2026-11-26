"""Shared development-test synchronization helpers."""

import sqlite3
import threading
from contextlib import contextmanager

import pytest


@pytest.fixture
def signed_handoff(tmp_path):
    """Real signatures for raw-SQL capture/chaos fixtures."""
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, sign_event_envelope

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    def sign(payload):
        return sign_event_envelope(tmp_path, topic="okf/handoff", producer_id="agy",
                                   schema_version="1.0", payload=payload)
    return sign


@pytest.fixture
def cutover_legacy_events():
    """Run the real cutover on explicitly unhashed, pre-chain test fixtures."""
    def migrate(store):
        store._conn.execute("DELETE FROM schema_version WHERE component='event_store'")
        store._conn.execute("DELETE FROM meta WHERE key IN "
                            "('checkpoint_event_id','checkpoint_hash','checkpoint_legacy')")
        store._conn.commit()
        store._init_schema()
    return migrate


@pytest.fixture
def sqlite_contention(monkeypatch):
    """Release a real writer only after the operation observes SQLITE_BUSY."""
    @contextmanager
    def contend(inbox, path, on_release=lambda: None):
        connection = inbox._conn
        prev_timeout = connection.execute("PRAGMA busy_timeout").fetchone()[0]
        connection.execute("PRAGMA busy_timeout = 10")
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
            connection.execute(f"PRAGMA busy_timeout = {prev_timeout}")
            assert not errors, errors
        assert blocked.is_set()

    return contend
