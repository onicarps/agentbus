import os

import pytest

from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError, require_safe_sqlite, sqlite_runtime_safe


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
