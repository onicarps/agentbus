"""Shared development-test synchronization helpers."""

import sqlite3
import re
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


@pytest.fixture
def sla_expiry_test_authorization():
    """Explicitly enable timeout commits only inside selected mechanics tests."""
    from agentbus.sla_authority import _reset_test_authorization, _test_authorization_scope

    @contextmanager
    def authorize():
        token = _test_authorization_scope()
        try:
            yield
        finally:
            _reset_test_authorization(token)

    return authorize


@pytest.fixture(autouse=True)
def _legacy_sla_mechanics_authorization(request, sla_expiry_test_authorization, monkeypatch):
    """Keep legacy timeout mechanics tests explicit and isolated from production."""
    modules = {
        "test_task_outbox", "test_task_inbox", "test_runner_task_inbox",
        "test_restore_timeout_mission", "test_restore_completion_safety",
        "test_retained_review_edges", "test_historical_integrity_review",
        "test_candidate_review_64247",
        "test_review_64323_regressions", "test_restore_routing_review",
        "test_retained_review_backlog",
        "test_review_safety_64180", "test_review_direction_64279",
    }
    if request.module.__name__.rsplit(".", 1)[-1] not in modules:
        yield
        return
    if request.node.get_closest_marker("sla_held") is not None:
        yield
        return
    if request.node.name.startswith("test_unbound_adoption_has_same_timeout_behavior_as_routing[deadline]"):
        yield
        return
    from agentbus.source_connection import _SourceConnection
    from agentbus.sla_authority import authorize

    real_execute = _SourceConnection.execute
    real_executemany = _SourceConnection.executemany

    def timeout_ids(conn, sql, parameters):
        update = re.search(r"\bUPDATE\s+events\s+SET\s+status\s*=\s*'TIMEOUT_FAILED'",
                           sql, flags=re.IGNORECASE)
        insert = (re.search(r"\bINSERT\s+INTO\s+events\b", sql, flags=re.IGNORECASE)
                  and "TIMEOUT_FAILED" in sql.upper())
        if not update and not insert:
            return []
        if insert:
            return [parameters[0]] if parameters and isinstance(parameters[0], int) else []
        match = re.search(r"\bWHERE\s+(.+)$", sql, flags=re.IGNORECASE | re.DOTALL)
        if match:
            rows = real_execute(conn, "SELECT event_id FROM events WHERE " + match.group(1), parameters).fetchall()
        else:
            rows = real_execute(conn, "SELECT event_id FROM events").fetchall()
        return [int(row[0]) for row in rows]

    def scoped_execute(conn, sql, *args, **kwargs):
        parameters = args[0] if args else kwargs.get("parameters", ())
        event_ids = timeout_ids(conn, sql, parameters)
        if not event_ids:
            return real_execute(conn, sql, *args, **kwargs)
        added_ids = []
        for event_id in event_ids:
            if real_execute(conn, "SELECT 1 FROM sla_timeout_authorizations WHERE event_id=?", (event_id,)).fetchone():
                continue
            authorize(conn, event_id, "legacy-test-mechanics")
            added_ids.append(event_id)
        try:
            return real_execute(conn, sql, *args, **kwargs)
        finally:
            for event_id in added_ids:
                real_execute(conn, "DELETE FROM sla_timeout_authorizations WHERE event_id=?", (event_id,))

    def scoped_executemany(conn, sql, seq_of_parameters):
        parameters = list(seq_of_parameters)
        event_ids = []
        for row in parameters:
            event_ids.extend(timeout_ids(conn, sql, row))
        event_ids = list(dict.fromkeys(event_ids))
        if not event_ids:
            return real_executemany(conn, sql, parameters)
        added_ids = []
        for event_id in event_ids:
            if real_execute(conn, "SELECT 1 FROM sla_timeout_authorizations WHERE event_id=?", (event_id,)).fetchone():
                continue
            authorize(conn, event_id, "legacy-test-mechanics")
            added_ids.append(event_id)
        try:
            return real_executemany(conn, sql, parameters)
        finally:
            for event_id in added_ids:
                real_execute(conn, "DELETE FROM sla_timeout_authorizations WHERE event_id=?", (event_id,))

    monkeypatch.setattr(_SourceConnection, "execute", scoped_execute)
    monkeypatch.setattr(_SourceConnection, "executemany", scoped_executemany)
    with sla_expiry_test_authorization():
        yield
