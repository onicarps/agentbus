import os
from contextlib import closing

import pytest

from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError, require_safe_sqlite, sqlite_runtime_safe
from agentbus.source_connection import open_source_connection


@pytest.mark.parametrize("operation", ["install", "route", "adopt"])
@pytest.mark.parametrize("mode", ["WAL", "DELETE", "TRUNCATE", "PERSIST"])
@pytest.mark.parametrize("override", [False, True])
def test_outbox_checks_source_runtime_before_writes(tmp_path, monkeypatch, operation, mode, override):
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import adopt_quarantined, install_capture, route_pending

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with EventStore(tmp_path, auto_prune=False) as store:
        if operation != "install":
            install_capture(store._conn, [("codex", "agy")])
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    with closing(open_source_connection(tmp_path)) as connection:
        assert connection.execute(f"PRAGMA journal_mode={mode}").fetchone()[0].upper() == mode
        connection.execute("PRAGMA synchronous=NORMAL")
        before = list(connection.iterdump())
        monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 6))
        if override:
            monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
        else:
            monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
        # A destination's independent WAL guard must not hide missing source
        # validation, even when the source has no deliveries to enqueue.
        monkeypatch.setattr("agentbus.task_outbox.TaskInbox",
                            lambda *a, **kw: TaskInbox(*a, **kw, allow_unsafe_sqlite=True))
        statements = []
        connection.set_trace_callback(statements.append)
        def invoke():
            if operation == "install":
                return install_capture(connection, [("codex", "agy")])
            if operation == "route":
                return route_pending(connection, path, workspace=tmp_path)
            return adopt_quarantined(connection, 1, "codex", workspace=tmp_path,
                                     inbox_path=path, actor="op", reason="runtime test")
        if mode == "WAL" and not override:
            with pytest.raises(UnsafeSQLiteRuntimeError):
                invoke()
            assert not any(sql.startswith(("BEGIN", "CREATE", "INSERT", "UPDATE", "DELETE",
                                           "PRAGMA synchronous=")) for sql in statements)
            assert list(connection.iterdump()) == before
            assert connection.execute("PRAGMA synchronous").fetchone()[0] == 1
        else:
            invoke()
            assert connection.execute("PRAGMA synchronous").fetchone()[0] == 3


@pytest.mark.parametrize(("version", "safe"), [
    ((3, 44, 5), False), ((3, 44, 6), True), ((3, 45, 0), False),
    ((3, 50, 6), False), ((3, 50, 7), True), ((3, 51, 2), False),
    ((3, 51, 3), True), ((3, 52, 0), True),
])
def test_sqlite_fixed_release_branches(version, safe):
    assert sqlite_runtime_safe(version) is safe


def test_unsafe_runtime_requires_explicit_override(monkeypatch):
    monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    with pytest.raises(UnsafeSQLiteRuntimeError):
        require_safe_sqlite()
    require_safe_sqlite(journal_mode="delete")
    require_safe_sqlite(allow_unsafe_sqlite=True)
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    require_safe_sqlite()


def test_store_journal_modes_respect_runtime_guard(tmp_path, monkeypatch):
    from agentbus.store import EventStore

    monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    store = EventStore(tmp_path, auto_prune=False)
    store.close()
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    with pytest.raises(UnsafeSQLiteRuntimeError):
        EventStore(tmp_path, auto_prune=False)


@pytest.mark.skipif(os.name == "nt", reason="Windows defaults to MEMORY journal mode")
def test_unset_journal_defaults_to_delete_on_unsafe_runtime(tmp_path, monkeypatch, caplog):
    from agentbus.store import EventStore

    monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
    monkeypatch.delenv("AGENTBUS_SQLITE_JOURNAL", raising=False)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    store = EventStore(tmp_path, auto_prune=False)
    try:
        assert store._journal_mode == "DELETE"
        assert "defaulting to DELETE" in caplog.text
    finally:
        store.close()


@pytest.mark.skipif(os.name == "nt", reason="Windows defaults to MEMORY journal mode")
def test_unsafe_runtime_opt_in_defaults_to_wal(tmp_path, monkeypatch):
    """The explicit CI/development opt-in selects the WAL path it permits."""
    from agentbus.store import EventStore

    monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
    monkeypatch.delenv("AGENTBUS_SQLITE_JOURNAL", raising=False)
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    store = EventStore(tmp_path, auto_prune=False)
    try:
        assert store._journal_mode == "WAL"
    finally:
        store.close()


def test_existing_wal_switches_to_delete_on_unpatched_runtime(tmp_path, monkeypatch):
    from agentbus.store import EventStore

    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    EventStore(tmp_path, auto_prune=False).close()
    monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE")
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    store = EventStore(tmp_path, auto_prune=False)
    try:
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"
    finally:
        store.close()


def test_unsafe_runtime_rejects_wal_retained_by_open_store(tmp_path, monkeypatch):
    from agentbus.store import EventStore

    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    store = EventStore(tmp_path, auto_prune=False)
    try:
        monkeypatch.setattr("agentbus.sqlite_safety.sqlite3.sqlite_version_info", (3, 50, 4))
        monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE")
        monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
        with pytest.raises(UnsafeSQLiteRuntimeError):
            EventStore(tmp_path, auto_prune=False)
    finally:
        store.close()
