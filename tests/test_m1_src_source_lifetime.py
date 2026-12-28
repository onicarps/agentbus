"""Finding 21 development regressions, using real isolated source connections."""

import gc
import os
import sqlite3
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from agentbus import source_connection
from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock
from agentbus.source_connection import open_source_connection
from agentbus.store import EventStore
from agentbus.task_backup import backup_paired_databases, restore_paired_databases
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


def assert_excluded(workspace):
    with pytest.raises(OSError):
        fd = acquire_exclusive_restore_lock(workspace)
        release_restore_lock(fd)


def assert_released(workspace):
    release_restore_lock(acquire_exclusive_restore_lock(workspace))


def invoke(operation, connection, workspace):
    if operation == "install":
        return install_capture(connection, [("codex", "agy")], workspace=workspace)
    return route_pending(connection, workspace / "inbox.db", workspace=workspace)


@pytest.mark.parametrize("operation", ["install", "route"])
def test_unproven_raw_source_refused_before_protected_work(tmp_path, operation):
    with EventStore(tmp_path, auto_prune=False) as store:
        path = store.db_path
    with closing(sqlite3.connect(path)) as raw:
        before = list(raw.iterdump())
        statements = []
        raw.set_trace_callback(statements.append)
        with pytest.raises(ValueError, match="lifetime ownership"):
            invoke(operation, raw, tmp_path)
        assert not statements
        assert list(raw.iterdump()) == before
    assert not (tmp_path / "inbox.db").exists()
    assert not (tmp_path / ".agentbus" / "outbox_router.lock").exists()


@pytest.mark.skipif(os.name == "nt", reason="paired restore remains unsupported on Windows")
@pytest.mark.parametrize("operation", ["install", "route"])
def test_raw_connection_open_before_real_restore_cannot_install_or_deliver(tmp_path, signed_handoff, operation):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(path, workspace=tmp_path):
            pass
        snapshot = backup_paired_databases(store.db_path, path, tmp_path / "backup")
        store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "not in snapshot"},
            skip_rbac=True, skip_intercept=True,
        )
        database = store.db_path
    # An idle rollback-mode connection does not itself prevent replacement.
    # The snapshot was taken online in WAL mode; do not weaken that policy.
    with closing(sqlite3.connect(database)) as mode:
        assert mode.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
    with closing(sqlite3.connect(database)) as stale:
        assert stale.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 1
        old_inode = database.stat().st_ino
        restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="lifetime regression")
        assert database.stat().st_ino != old_inode
        with pytest.raises(ValueError, match="lifetime ownership"):
            invoke(operation, stale, tmp_path)
        with EventStore(tmp_path, auto_prune=False) as current:
            assert current._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0
        with TaskInbox(path, workspace=tmp_path) as inbox:
            assert inbox.list_tasks() == []


@pytest.mark.parametrize("managed", [False, True])
def test_exclusion_precedes_sqlite_open_and_survives_until_physical_close(tmp_path, monkeypatch, managed):
    connect = sqlite3.connect
    physical_close = source_connection._physical_close
    observed = []

    def open_checked(*args, **kwargs):
        assert_excluded(tmp_path)
        observed.append("open")
        return connect(*args, **kwargs)

    def close_checked(connection):
        assert_excluded(tmp_path)
        assert connection.execute("SELECT 1").fetchone()[0] == 1
        physical_close(connection)
        assert_excluded(tmp_path)
        observed.append("closed")

    monkeypatch.setattr(source_connection.sqlite3, "connect", open_checked)
    monkeypatch.setattr(source_connection, "_physical_close", close_checked)
    handle = EventStore(tmp_path, auto_prune=False) if managed else open_source_connection(tmp_path)
    assert_excluded(tmp_path)
    handle.close()
    assert observed == ["open", "closed"]
    assert_released(tmp_path)


@pytest.mark.parametrize("operation", ["install", "route"])
def test_managed_and_guarded_connections_route_and_refuse_wrong_workspace(tmp_path, signed_handoff, operation):
    foreign = tmp_path / "foreign"
    with EventStore(tmp_path, auto_prune=False) as store:
        with pytest.raises(ValueError, match="selected workspace"):
            invoke(operation, store._conn, foreign)
        install_capture(store._conn, [("codex", "agy")])
        store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "guarded routing"},
            skip_rbac=True, skip_intercept=True,
        )
    source_options = {"autocommit": True} if sys.version_info >= (3, 12) else {}
    with closing(open_source_connection(tmp_path, **source_options)) as guarded:
        with pytest.raises(ValueError, match="selected workspace"):
            invoke(operation, guarded, foreign)
        install_capture(guarded, [("codex", "agy")])
        assert route_pending(guarded, tmp_path / "inbox.db", workspace=tmp_path) == 1
        assert not guarded.in_transaction
        assert_excluded(tmp_path)
    with TaskInbox(tmp_path / "inbox.db", workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 1
    assert not foreign.exists()
    assert_released(tmp_path)


@pytest.mark.parametrize("managed", [False, True])
def test_close_failure_retains_live_source_lock_and_is_retryable(tmp_path, monkeypatch, managed):
    handle = EventStore(tmp_path, auto_prune=False) if managed else open_source_connection(tmp_path)
    connection = handle._conn if managed else handle
    close = source_connection._physical_close

    def interrupted(_connection):
        raise OSError("physical close interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(source_connection, "_physical_close", interrupted)
        with pytest.raises(OSError, match="physical close interrupted"):
            handle.close()
        assert connection.execute("SELECT 1").fetchone()[0] == 1
        assert_excluded(tmp_path)
    handle.close()
    assert_released(tmp_path)
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")
    assert source_connection._physical_close is close


@pytest.mark.parametrize("managed", [False, True])
def test_constructor_open_failure_releases_exclusion(tmp_path, managed):
    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "events.db").mkdir()
    with pytest.raises(sqlite3.OperationalError):
        if managed:
            EventStore(tmp_path, auto_prune=False)
        else:
            open_source_connection(tmp_path)
    assert_released(tmp_path)


def test_python311_autocommit_adapter_preserves_or_rejects_semantics(tmp_path, monkeypatch):
    monkeypatch.setattr(source_connection.sys, "version_info", (3, 11, 9))
    with pytest.raises(TypeError, match="requires Python 3.12"):
        open_source_connection(tmp_path, autocommit=True, isolation_level="DEFERRED")
    with pytest.raises(TypeError, match="requires Python 3.12"):
        open_source_connection(tmp_path, autocommit=False, isolation_level=None)
    assert_released(tmp_path)


def test_explicit_sql_transaction_options_work_on_python311_and_312(tmp_path, monkeypatch):
    monkeypatch.setattr(source_connection.sys, "version_info", (3, 11, 9))
    opts_311 = source_connection.explicit_sql_transaction_options()
    assert opts_311 == {"isolation_level": None}
    with closing(open_source_connection(tmp_path, **opts_311)) as connection:
        connection.execute("CREATE TABLE explicit_tx(value INTEGER)")
        connection.execute("INSERT INTO explicit_tx VALUES (1)")
        assert not connection.in_transaction
        connection.execute("BEGIN IMMEDIATE")
        assert connection.in_transaction
        connection.execute("INSERT INTO explicit_tx VALUES (2)")
        connection.execute("ROLLBACK")
        assert not connection.in_transaction
        connection.execute("BEGIN IMMEDIATE")
        connection.execute("INSERT INTO explicit_tx VALUES (3)")
        connection.execute("COMMIT")
        assert connection.execute("SELECT value FROM explicit_tx ORDER BY value").fetchall() == [
            (1,), (3,)
        ]
    monkeypatch.setattr(source_connection.sys, "version_info", (3, 12, 3))
    assert source_connection.explicit_sql_transaction_options() == {"autocommit": True}
    assert_released(tmp_path)


def test_setup_failure_and_failed_cleanup_cannot_unlock_live_sqlite(tmp_path, monkeypatch):
    retained = []
    close = source_connection._physical_close

    def fail_setup(store, **kwargs):
        retained.append(store)
        raise RuntimeError("setup interrupted")

    def fail_close(connection):
        raise OSError("cleanup interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(EventStore, "_configure_pragmas", fail_setup)
        patch.setattr(source_connection, "_physical_close", fail_close)
        with pytest.raises(OSError, match="cleanup interrupted"):
            EventStore(tmp_path, auto_prune=False)
        assert retained[0]._conn.execute("SELECT 1").fetchone()[0] == 1
        assert_excluded(tmp_path)
    assert source_connection._physical_close is close
    retained[0].close()
    assert_released(tmp_path)


@pytest.mark.parametrize("managed", [False, True])
def test_active_cursors_and_blob_cannot_outlive_exclusion(tmp_path, monkeypatch, managed):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    handle = EventStore(tmp_path, auto_prune=False) if managed else open_source_connection(tmp_path)
    connection = handle._conn if managed else handle
    connection.execute("PRAGMA journal_mode=DELETE")
    connection.execute("CREATE TABLE lifetime_test (payload BLOB)")
    connection.executemany("INSERT INTO lifetime_test VALUES(?)", [(b"a",), (b"b",)])
    connection.commit()
    cursors = [
        connection.execute("SELECT * FROM lifetime_test"),
        connection.cursor().execute("SELECT * FROM lifetime_test"),
    ]
    blob = connection.blobopen("lifetime_test", "payload", 1, readonly=True)
    handle.close()
    assert_released(tmp_path)
    # Independent process checks actual SQLite lock release, not just Python's
    # logical Connection.closed state after sqlite3_close_v2.
    result = subprocess.run(
        [sys.executable, "-c",
         "import sqlite3,sys; c=sqlite3.connect(sys.argv[1],timeout=0); "
         "c.execute('BEGIN EXCLUSIVE'); c.rollback(); c.close()",
         str(tmp_path / ".agentbus" / "events.db")],
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr
    for cursor in cursors:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            cursor.fetchone()
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        blob.read()


@pytest.mark.parametrize("managed", [False, True])
def test_abandoned_owner_closes_before_releasing_lock(tmp_path, managed):
    handle = EventStore(tmp_path, auto_prune=False) if managed else open_source_connection(tmp_path)
    assert_excluded(tmp_path)
    del handle
    gc.collect()
    assert_released(tmp_path)


@pytest.mark.parametrize("operation", ["install", "route"])
def test_closed_guarded_connection_is_not_reusable(tmp_path, operation):
    with EventStore(tmp_path, auto_prune=False):
        pass
    connection = open_source_connection(tmp_path)
    connection.close()
    with pytest.raises((ValueError, sqlite3.ProgrammingError), match="lifetime ownership|closed"):
        invoke(operation, connection, tmp_path)
    assert_released(tmp_path)


@pytest.mark.skipif(os.name == "nt", reason="paired restore remains unsupported on Windows")
@pytest.mark.parametrize("managed", [False, True])
def test_real_restore_refuses_until_source_connection_closes(tmp_path, managed):
    path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(path, workspace=tmp_path):
            pass
        snapshot = backup_paired_databases(store.db_path, path, tmp_path / "backup")
    handle = EventStore(tmp_path, auto_prune=False) if managed else open_source_connection(tmp_path)
    try:
        before = (tmp_path / ".agentbus" / "events.db").stat().st_ino
        with pytest.raises(OSError):
            restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="live source")
        assert (tmp_path / ".agentbus" / "events.db").stat().st_ino == before
        assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    finally:
        handle.close()
    restore_paired_databases(tmp_path, path, snapshot, actor="op", reason="closed source")
    assert_released(tmp_path)


@pytest.mark.parametrize("operation", ["install", "route"])
def test_proxy_lock_assertions_do_not_prove_source_ownership(tmp_path, operation):
    with EventStore(tmp_path, auto_prune=False) as store:
        class AssertedOwner:
            shared_restore_lock = True
            _restore_lock_fd = store._restore_lock_fd

            def __getattr__(self, name):
                return getattr(store._conn, name)

        with pytest.raises(ValueError, match="lifetime ownership"):
            invoke(operation, AssertedOwner(), tmp_path)


def test_close_waits_for_in_progress_routing_without_early_unlock(tmp_path, monkeypatch):
    from agentbus import task_outbox

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
    connection = open_source_connection(tmp_path, check_same_thread=False)
    entered, release, closing_started, closed = (threading.Event() for _ in range(4))
    route = task_outbox._route_pending_locked

    def paused(*args, **kwargs):
        entered.set()
        assert release.wait(10)
        assert_excluded(tmp_path)
        return route(*args, **kwargs)

    def close():
        closing_started.set()
        connection.close()
        closed.set()

    monkeypatch.setattr(task_outbox, "_route_pending_locked", paused)
    with ThreadPoolExecutor(max_workers=2) as pool:
        routing = pool.submit(invoke, "route", connection, tmp_path)
        try:
            assert entered.wait(10)
            closing = pool.submit(close)
            assert closing_started.wait(10)
            assert not closed.wait(0.05)
            assert_excluded(tmp_path)
        finally:
            release.set()
        assert routing.result(timeout=10) == 0
        closing.result(timeout=10)
    assert closed.is_set()
    assert_released(tmp_path)


def test_reentrant_close_during_routing_refuses_without_releasing(tmp_path, monkeypatch):
    from agentbus import task_outbox

    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        route = task_outbox._route_pending_locked

        def reentrant(*args, **kwargs):
            with pytest.raises(RuntimeError, match="in use"):
                store.close()
            assert_excluded(tmp_path)
            return route(*args, **kwargs)

        monkeypatch.setattr(task_outbox, "_route_pending_locked", reentrant)
        assert invoke("route", store._conn, tmp_path) == 0
    assert_released(tmp_path)


def test_native_backup_handle_completes_before_source_unlock(tmp_path):
    connection = open_source_connection(tmp_path, check_same_thread=False)
    connection.execute("CREATE TABLE backup_test(payload BLOB)")
    connection.execute("INSERT INTO backup_test VALUES(zeroblob(20000))")
    connection.commit()
    entered, release, closing_started, closed = (threading.Event() for _ in range(4))

    def progress(*args):
        if not entered.is_set():
            with pytest.raises(RuntimeError, match="in use"):
                connection.close()
            entered.set()
            assert release.wait(10)
            assert_excluded(tmp_path)

    def close():
        closing_started.set()
        connection.close()
        closed.set()

    with closing(sqlite3.connect(tmp_path / "copy.db", check_same_thread=False)) as target:
        with ThreadPoolExecutor(max_workers=2) as pool:
            copying = pool.submit(connection.backup, target, pages=1, progress=progress)
            try:
                assert entered.wait(10)
                close_future = pool.submit(close)
                assert closing_started.wait(10)
                assert not closed.wait(0.05)
                assert_excluded(tmp_path)
            finally:
                release.set()
            copying.result(timeout=10)
            close_future.result(timeout=10)
        assert target.execute("SELECT length(payload) FROM backup_test").fetchone()[0] == 20000
    assert closed.is_set()
    assert_released(tmp_path)
