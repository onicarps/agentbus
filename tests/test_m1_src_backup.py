"""Development regressions for staging ownership and WAL-only online backups."""

import json
import os
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path

import pytest

from agentbus import sqlite_safety, task_backup
from agentbus.restore_lock import DatabaseInconsistentError
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from test_task_backup import _internal_events_alias_workspace


SUFFIXES = ("", "-wal", "-shm", "-journal")


def _interrupted_alias_restore(tmp_path, monkeypatch):
    state, inbox, snapshot, alias = _internal_events_alias_workspace(tmp_path)
    owned = task_backup._restore_paths(state / "events.db", inbox)
    alias_staged = task_backup._restore_paths(alias, inbox)[0]
    sentinels = {Path(str(alias_staged) + suffix): b"unrelated alias" + suffix.encode()
                 for suffix in SUFFIXES}
    for path, data in sentinels.items():
        path.write_bytes(data)
    initial = []
    write = task_backup._write_restore_journal

    def record(directory, journal):
        if journal["state"] == "INITIALIZED":
            initial.append(journal.copy())
            assert all(not path.exists() for path in owned)
        return write(directory, journal)

    def crash(source, target):
        for path in owned:
            for suffix in SUFFIXES:
                Path(str(path) + suffix).write_bytes(b"partial owned copy")
        raise KeyboardInterrupt("crash during staging")

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_write_restore_journal", record)
        patch.setattr(task_backup, "_copy_restore_file", crash)
        # Model process death, which cannot execute the normal finally cleanup.
        patch.setattr(task_backup, "_remove_database_artifacts", lambda path: None)
        with pytest.raises(KeyboardInterrupt, match="crash during staging"):
            task_backup.restore_paired_databases(
                tmp_path, inbox, snapshot, actor="op", reason="ownership regression"
            )
    journal_path = state / "restore_journal.json"
    journal = json.loads(journal_path.read_text())
    assert journal["state"] == "ROLLBACK_DURABLE"
    return state, inbox, owned, sentinels, initial[0], journal


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_recovery_cleans_only_initial_journal_owned_staging(tmp_path, monkeypatch):
    state, inbox, owned, sentinels, initial, journal = _interrupted_alias_restore(tmp_path, monkeypatch)
    assert initial["staging_version"] == journal["staging_version"] == 1
    assert initial["owned_staging"] == {
        "events.db": str(owned[0]), "inbox.db": str(owned[1]),
    }
    assert task_backup.recover_interrupted_restore(tmp_path, inbox)
    assert all(path.read_bytes() == data for path, data in sentinels.items())
    assert all(not Path(str(path) + suffix).exists() for path in owned for suffix in SUFFIXES)
    assert not (state / ".rollback").exists()
    with closing(sqlite3.connect(state / "events.db")) as conn:
        assert conn.execute("SELECT topic FROM events ORDER BY event_id").fetchall() == [
            ("snapshot",), ("later",),
        ]


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_legacy_journal_does_not_guess_staging_ownership(tmp_path, monkeypatch):
    state, inbox, owned, sentinels, _, journal = _interrupted_alias_restore(tmp_path, monkeypatch)
    journal.pop("staging_version", None)
    journal.pop("owned_staging", None)
    (state / "restore_journal.json").write_text(json.dumps(journal))
    unknown = {Path(str(path) + suffix): Path(str(path) + suffix).read_bytes()
               for path in owned for suffix in SUFFIXES}
    assert task_backup.recover_interrupted_restore(tmp_path, inbox)
    assert all(path.read_bytes() == data for path, data in (sentinels | unknown).items())


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("interrupt", [False, True])
def test_normal_restore_cleanup_preserves_alias_staging(tmp_path, monkeypatch, interrupt):
    state, inbox, snapshot, alias = _internal_events_alias_workspace(tmp_path)
    alias_staged = task_backup._restore_paths(alias, inbox)[0]
    sentinels = {Path(str(alias_staged) + suffix): b"unrelated" for suffix in SUFFIXES}
    for path, data in sentinels.items():
        path.write_bytes(data)
    owned = task_backup._restore_paths(state / "events.db", inbox)
    if interrupt:
        def fail_copy(source, target):
            target.write_bytes(b"partial owned copy")
            Path(str(target) + "-wal").write_bytes(b"partial owned sidecar")
            raise OSError("staging failed")

        monkeypatch.setattr(task_backup, "_copy_restore_file", fail_copy)
        with pytest.raises(OSError, match="staging failed"):
            task_backup.restore_paired_databases(tmp_path, inbox, snapshot, actor="op", reason="test")
    else:
        task_backup.restore_paired_databases(tmp_path, inbox, snapshot, actor="op", reason="test")
    assert all(path.read_bytes() == data for path, data in sentinels.items())
    assert all(not Path(str(path) + suffix).exists() for path in owned for suffix in SUFFIXES)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("damage", [
    "outside", "inside_arbitrary", "roles", "version", "bool_version", "partial",
    "parent_alias", "sidecar_alias", "nested_domain",
])
def test_recovery_refuses_invalid_owned_staging_before_mutation(tmp_path, monkeypatch, damage):
    state, inbox, owned, sentinels, _, journal = _interrupted_alias_restore(tmp_path, monkeypatch)
    journal["staging_version"] = 1
    journal["owned_staging"] = {"events.db": str(owned[0]), "inbox.db": str(owned[1])}
    victim = tmp_path / "unrelated"
    victim.write_bytes(b"do not delete")
    if damage == "outside":
        journal["owned_staging"]["events.db"] = str(tmp_path.parent / ".outside.staged_rst")
    elif damage == "inside_arbitrary":
        journal["owned_staging"]["events.db"] = str(victim)
    elif damage == "roles":
        journal["owned_staging"] = {"events.db": str(owned[1]), "inbox.db": str(owned[0])}
    elif damage == "version":
        journal["staging_version"] = 42
    elif damage == "bool_version":
        journal["staging_version"] = True
    elif damage == "partial":
        del journal["owned_staging"]
    elif damage == "parent_alias":
        alias = tmp_path / "aliased-state"
        alias.symlink_to(state, target_is_directory=True)
        journal["owned_staging"]["events.db"] = str(alias / owned[0].name)
    elif damage == "nested_domain":
        nested = tmp_path / "nested"
        (nested / ".agentbus").mkdir(parents=True)
        journal["inbox_path"] = str(nested / "inbox.db")
        journal["owned_staging"]["inbox.db"] = str(nested / ".inbox.db.staged_rst")
    else:
        sidecar = Path(str(owned[0]) + "-wal")
        sidecar.unlink()
        sidecar.symlink_to(victim)
    path = state / "restore_journal.json"
    path.write_text(json.dumps(journal))
    before = {p: p.read_bytes() for p in [inbox, state / "events.db", state / ".rollback/events.db",
                                         state / ".rollback/inbox.db", victim, *sentinels]}
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path, inbox)
    assert all(p.read_bytes() == data for p, data in before.items())
    assert json.loads(path.read_text()) == journal
    assert all(p.exists() for p in owned)


@pytest.mark.parametrize("modes", [
    ("delete", "delete"), ("truncate", "truncate"), ("persist", "persist"),
    ("wal", "delete"), ("delete", "wal"), ("wal", "truncate"), ("persist", "wal"),
])
def test_online_backup_refuses_rollback_modes_without_conversion(tmp_path, modes):
    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(inbox):
            pass
    with closing(sqlite3.connect(events)) as a, closing(sqlite3.connect(inbox)) as b:
        for conn, mode in zip((a, b), modes, strict=True):
            assert conn.execute(f"PRAGMA journal_mode={mode}").fetchone()[0] == mode
        # Admission must refuse before attempting this already-held reservation.
        a.execute("BEGIN IMMEDIATE")
        start = time.monotonic()
        with pytest.raises(ValueError, match="requires WAL"):
            task_backup.backup_paired_databases(events, inbox, tmp_path / "backup")
        assert time.monotonic() - start < 1
        assert a.in_transaction
        assert [conn.execute("PRAGMA journal_mode").fetchone()[0] for conn in (a, b)] == list(modes)
    assert not (tmp_path / "backup").exists()
    assert not list(tmp_path.glob(".agentbus-backup-*"))


@pytest.mark.parametrize("changed_source", ["events", "inbox"])
def test_online_backup_rechecks_wal_under_both_reservations(tmp_path, monkeypatch, changed_source):
    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(inbox):
            pass
    connect = task_backup._connect
    reservations = []

    class Reader:
        def __init__(self, conn, path):
            self.conn = conn
            self.path = path

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, sql):
            if sql == "PRAGMA journal_mode":
                assert len(reservations) == 2 and all(c.in_transaction for c in reservations)
                # Deterministic mode-race observation at the reserved recheck.
                if self.path == (events if changed_source == "events" else inbox):
                    return ModeCursor()
            return self.conn.execute(sql)

    class ModeCursor:
        def fetchone(self):
            return ("delete",)

    def opened(path, *, readonly=False):
        conn = connect(path, readonly=readonly)
        if readonly:
            return Reader(conn, path)
        reservations.append(conn)
        return conn

    monkeypatch.setattr(task_backup, "_connect", opened)
    with pytest.raises(ValueError, match="requires WAL"):
        task_backup.backup_paired_databases(events, inbox, tmp_path / "backup")
    assert not (tmp_path / "backup").exists()


def test_paused_wal_copy_keeps_live_publish_within_busy_budget_and_common_cut(tmp_path, monkeypatch):
    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        store.publish(topic="before", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox) as tasks:
            tasks.enqueue(1, "codex", {"body": "before"})
        connect = task_backup._connect
        paused, resume = threading.Event(), threading.Event()
        errors = []

        class Reader:
            def __init__(self, conn):
                self.conn = conn

            def __getattr__(self, name):
                return getattr(self.conn, name)

            def backup(self, target):
                paused.set()
                assert resume.wait(5)
                self.conn.backup(target)

        def opened(path, *, readonly=False):
            conn = connect(path, readonly=readonly)
            return Reader(conn) if readonly else conn

        def backup():
            try:
                task_backup.backup_paired_databases(store.db_path, inbox, tmp_path / "backup")
            except BaseException as exc:
                errors.append(exc)

        monkeypatch.setattr(task_backup, "_connect", opened)
        thread = threading.Thread(target=backup)
        thread.start()
        try:
            assert paused.wait(5)
            store._conn.execute("PRAGMA busy_timeout=250")
            start = time.monotonic()
            store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
            elapsed = time.monotonic() - start
            assert elapsed < 0.250
            with TaskInbox(inbox) as tasks:
                tasks.enqueue(2, "codex", {"body": "later"})
            # Keep the copy paused longer than the publisher's entire busy budget.
            assert not resume.wait(0.350)
        finally:
            resume.set()
            thread.join(10)
        assert not thread.is_alive() and not errors
    snapshot = tmp_path / "backup"
    task_backup.validate_paired_backup(snapshot)
    with closing(sqlite3.connect(snapshot / "events.db.bak")) as conn:
        assert conn.execute("SELECT topic FROM events").fetchall() == [("before",)]
    with closing(sqlite3.connect(snapshot / "inbox.db.bak")) as conn:
        assert conn.execute("SELECT event_id FROM task_inbox").fetchall() == [(1,)]


@pytest.mark.parametrize("mode,sidecars,safe,override", [
    ("wal", False, False, False), ("wal", True, False, False),
    ("wal", False, True, False), ("wal", False, False, True),
    ("delete", False, False, False),
])
def test_checkpoint_runtime_gate_precedes_exclusive_probe(tmp_path, monkeypatch, mode, sidecars, safe, override):
    path = tmp_path / "live.db"
    conn = sqlite3.connect(path)
    conn.execute(f"PRAGMA journal_mode={mode}")
    conn.execute("CREATE TABLE sample(value)")
    conn.execute("INSERT INTO sample VALUES('retained')")
    conn.commit()
    if not sidecars:
        conn.close()
        assert not any(Path(str(path) + suffix).exists() for suffix in SUFFIXES[1:])
    before = path.read_bytes()
    statements = []
    connect = task_backup._connect

    def opened(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(task_backup, "_connect", opened)
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: safe)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    if override:
        monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    try:
        if mode == "wal" and not safe and not override:
            with pytest.raises(sqlite_safety.UnsafeSQLiteRuntimeError):
                task_backup._checkpoint_live_database(path)
            assert "BEGIN EXCLUSIVE" not in statements
            assert path.read_bytes() == before
            if sidecars:
                assert Path(str(path) + "-wal").exists()
        else:
            task_backup._checkpoint_live_database(path)
            assert "BEGIN EXCLUSIVE" in statements
        with closing(sqlite3.connect(path)) as reader:
            assert reader.execute("SELECT value FROM sample").fetchall() == [("retained",)]
    finally:
        conn.close()
