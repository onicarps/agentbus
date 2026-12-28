import json
import os
import sqlite3
from contextlib import closing

import pytest

from agentbus.task_backup import _advance_prune_horizon, _prune_horizon, _validate_prune_horizon


def _database(path, horizon=None):
    with closing(sqlite3.connect(path)) as conn, conn:
        if horizon is not None:
            conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER PRIMARY KEY, "
                         "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL)")
            conn.execute("INSERT INTO task_prune_horizon VALUES (1, ?, ?)", horizon)


def test_advance_migrates_scoped_horizon_without_losing_rows(tmp_path):
    events, inbox, other = tmp_path / 'events', tmp_path / 'inbox', tmp_path / 'other'
    _database(events)
    _database(inbox)
    with sqlite3.connect(events) as conn:
        conn.execute('CREATE TABLE task_inbox_prune_horizons (inbox_path TEXT PRIMARY KEY, max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL)')
        conn.execute('INSERT INTO task_inbox_prune_horizons VALUES (?, ?, ?)', (str(inbox.resolve()), 9, 90))
        conn.execute('INSERT INTO task_inbox_prune_horizons VALUES (?, ?, ?)', (str(other.resolve()), 7, 70))
    assert _advance_prune_horizon(events, inbox, 10, 100, 2) == (10, 100, 2)
    with sqlite3.connect(events) as conn:
        assert conn.execute('SELECT max_event_id,cutoff_ms,prune_generation FROM task_inbox_prune_horizons WHERE inbox_path=?', (str(inbox.resolve()),)).fetchone() == (10, 100, 2)
        assert conn.execute('SELECT max_event_id,cutoff_ms,prune_generation FROM task_inbox_prune_horizons WHERE inbox_path=?', (str(other.resolve()),)).fetchone() == (7, 70, 0)


def test_snapshot_must_cover_both_live_watermarks(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    _database(events, (10, 100))
    _database(inbox, (8, 200))
    _database(snapshot / "events.db.bak", (10, 200))
    _database(snapshot / "inbox.db.bak", (10, 199))
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)
    with closing(sqlite3.connect(snapshot / "inbox.db.bak")) as conn, conn:
        conn.execute("UPDATE task_prune_horizon SET cutoff_ms=200")
    _validate_prune_horizon(events, inbox, snapshot)
    with closing(sqlite3.connect(snapshot / "events.db.bak")) as conn, conn:
        conn.execute("UPDATE task_prune_horizon SET max_event_id=9")
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)


def test_legacy_snapshots_rejected_only_after_pruning(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    for path in (events, inbox, snapshot / "events.db.bak", snapshot / "inbox.db.bak"):
        _database(path)
    _validate_prune_horizon(events, inbox, snapshot)
    with closing(sqlite3.connect(events)) as conn, conn:
        conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER PRIMARY KEY, "
                     "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL)")
        conn.execute("INSERT INTO task_prune_horizon VALUES (1, 1, 1)")
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)


def test_snapshot_with_stale_max_event_id_rejected(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    for path in (events, inbox):
        _database(path, (20, 200))
        assert _prune_horizon(path) == (20, 200, 0)
    for path in (snapshot / "events.db.bak", snapshot / "inbox.db.bak"):
        _database(path, (19, 200))
        assert _prune_horizon(path) == (19, 200, 0)
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)
    for path in (snapshot / "events.db.bak", snapshot / "inbox.db.bak"):
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute("UPDATE task_prune_horizon SET max_event_id=20")
        assert _prune_horizon(path) == (20, 200, 0)
    _validate_prune_horizon(events, inbox, snapshot)


def test_horizon_retry_reconciles_partial_write_and_never_regresses(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    _database(events, (20, 100))
    _database(inbox, (10, 200))
    assert _advance_prune_horizon(events, inbox, 5, 50) == (20, 200, 0)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (20, 200, 0)
    assert _advance_prune_horizon(events, inbox, 25, 150, 1) == (25, 200, 1)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (25, 200, 1)
    with closing(sqlite3.connect(inbox)) as conn, conn:
        conn.execute("UPDATE task_prune_horizon SET prune_generation=0")
    assert _advance_prune_horizon(events, inbox, 25, 200, 0) == (25, 200, 1)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (25, 200, 1)


def test_horizon_commits_use_extra_synchronous(tmp_path, monkeypatch):
    from agentbus import task_backup

    events, inbox = tmp_path / 'events', tmp_path / 'inbox'
    _database(events)
    _database(inbox)
    original = task_backup._connect
    settings = {events: [], inbox: []}
    def connect(*args, **kwargs):
        conn = original(*args, **kwargs)
        conn.set_trace_callback(lambda sql: settings[args[0]].append(sql))
        return conn
    monkeypatch.setattr(task_backup, '_connect', connect)
    _advance_prune_horizon(events, inbox, 1, 1)
    for statements in settings.values():
        assert statements.index('PRAGMA synchronous=EXTRA') < statements.index('BEGIN IMMEDIATE')


def test_snapshot_with_same_watermark_but_older_generation_rejected(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    for path in (events, inbox):
        _database(path, (20, 200))
    _advance_prune_horizon(events, inbox, 20, 200, 0)
    for source, destination in ((events, snapshot / "events.db.bak"), (inbox, snapshot / "inbox.db.bak")):
        with closing(sqlite3.connect(source)) as live, closing(sqlite3.connect(destination)) as saved:
            live.backup(saved)
    _validate_prune_horizon(events, inbox, snapshot)
    _advance_prune_horizon(events, inbox, 20, 200, 1)
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)


@pytest.mark.parametrize("timeout", [False, True])
@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_recovery_and_protected_records(tmp_path, monkeypatch, timeout):
    import agentbus.task_backup as backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    events, inbox = state / "events.db", state / "inbox.db"
    with closing(sqlite3.connect(events)) as conn, conn:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
            INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED'),(2,'a','DELIVERED'),
                (3,'a','DELIVERED'),(4,'a','DELIVERED'),(5,'a','DELIVERED');
            INSERT INTO inbox_outbox_adoption VALUES(3,'a');
        """)
        conn.executemany("INSERT INTO inbox_outbox_destinations VALUES(?,'a',?)",
                         [(i, str(inbox)) for i in range(1, 6)])
    with closing(sqlite3.connect(inbox)) as conn, conn:
        conn.executescript("""
            CREATE TABLE task_inbox(task_id INTEGER PRIMARY KEY,event_id INTEGER,recipient TEXT,status TEXT);
            CREATE TABLE task_audit(task_id INTEGER REFERENCES task_inbox(task_id),at_ms INTEGER,operation TEXT);
            INSERT INTO task_inbox VALUES(1,1,'a','DONE'),(2,2,'a','DONE'),
                (3,3,'a','DONE'),(4,4,'a','READY'),(5,5,'a','DONE');
            INSERT INTO task_audit VALUES(1,10,'complete'),(2,10,'complete'),
                (2,11,'redrive'),(3,10,'complete'),(4,10,'complete'),(5,20,'complete');
        """)
    with closing(sqlite3.connect(inbox)) as conn, conn:
        conn.execute("ALTER TABLE task_inbox ADD COLUMN envelope_json TEXT")
        conn.execute("UPDATE task_inbox SET envelope_json=? WHERE task_id=1", (json.dumps({
            "producer_id": "agentbus", "payload": {"to": "a", "resume": {"wait_id": "wait-1"}}
        }),))
    if timeout:
        with closing(sqlite3.connect(inbox)) as conn, conn:
            conn.execute("UPDATE task_inbox SET status='CANCELLED' WHERE task_id=1")
            conn.execute("UPDATE task_audit SET operation='timeout_expired' WHERE task_id=1")
    assert backup.prune_terminal_tasks(tmp_path, inbox, 20, dry_run=True)["tasks"] == 1
    assert backup._prune_horizon(events) == (0, 0, 0)
    original = backup._finish_prune
    def crash(*args):
        raise RuntimeError("simulated interruption")
    monkeypatch.setattr(backup, "_finish_prune", crash)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        backup.prune_terminal_tasks(tmp_path, inbox, 20)
    with closing(sqlite3.connect(inbox)) as conn:
        assert conn.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_task_audit_task_id'").fetchone()
    assert json.loads((state / "restore_journal.json").read_text())["retired_resumes"] == [{"event_id": 1, "recipient": "a", "wait_id": "wait-1"}]
    monkeypatch.setattr(backup, "_finish_prune", original)
    connect = backup._connect
    def crash_after_inbox(path, *, readonly=False):
        if path == events and not readonly:
            with closing(connect(inbox, readonly=True)) as check:
                if check.execute("SELECT count(*) FROM task_inbox WHERE task_id=1").fetchone()[0] == 0:
                    raise RuntimeError("interrupted after inbox commit")
        return connect(path, readonly=readonly)

    monkeypatch.setattr(backup, "_connect", crash_after_inbox)
    with pytest.raises(RuntimeError, match="after inbox commit"):
        backup.recover_interrupted_restore(tmp_path, inbox)
    with closing(sqlite3.connect(inbox)) as conn, conn:
        assert conn.execute("SELECT count(*) FROM task_inbox WHERE task_id=1").fetchone()[0] == 0
    assert (state / "restore_journal.json").exists()
    monkeypatch.setattr(backup, "_connect", connect)
    synced = []
    sync = backup._fsync_directory
    finish = backup._finish_prune

    def record_sync(path):
        synced.append(path)
        return sync(path)

    def finish_after_sync(*args):
        assert synced and synced[0] == (state / "restore_journal.json").parent
        return finish(*args)

    monkeypatch.setattr(backup, "_fsync_directory", record_sync)
    monkeypatch.setattr(backup, "_finish_prune", finish_after_sync)
    assert backup.recover_interrupted_restore(tmp_path, inbox)
    assert not backup.recover_interrupted_restore(tmp_path, inbox)
    assert backup._prune_horizon(events) == backup._prune_horizon(inbox) == (1, 20, 1)
    with closing(sqlite3.connect(inbox)) as conn, conn:
        assert conn.execute("SELECT task_id FROM task_inbox ORDER BY task_id").fetchall() == [(2,), (3,), (4,), (5,)]
        assert conn.execute("SELECT count(*) FROM task_audit WHERE task_id=2").fetchone()[0] == 2
        assert conn.execute("SELECT at_ms FROM task_audit WHERE task_id=5").fetchall() == [(20,)]
    with closing(sqlite3.connect(events)) as conn, conn:
        assert conn.execute("SELECT event_id FROM inbox_outbox ORDER BY event_id").fetchall() == [(2,), (3,), (4,), (5,)]
        assert conn.execute("SELECT event_id, recipient, wait_id, prune_generation, workspace_id FROM task_resume_retirement").fetchall() == [(1, "a", "wait-1", 1, (state / "workspace_id").read_text().strip())]


@pytest.fixture
def two_prune_inboxes(tmp_path, signed_handoff):
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture, route_pending

    state = tmp_path / ".agentbus"
    inbox_a, inbox_b = state / "inbox-a.db", state / "inbox-b.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        ids = []
        for path, recipient in ((inbox_a, "codex"), (inbox_b, "factory")):
            payload = {"from": "agy", "to": recipient, "summary": "test task"}
            event, _ = store.publish(
                topic="okf/handoff", producer_id="agy", schema_version="1.0",
                payload=payload, skip_rbac=True, skip_intercept=True,
            )
            assert route_pending(store._conn, path, workspace=tmp_path, event_id=event.event_id) == 1
            ids.append(event.event_id)
        with TaskInbox(inbox_a, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "runner-a", runner_id="runner-a")
            assert claim is not None and inbox.complete(claim)
            inbox._conn.execute("UPDATE task_audit SET at_ms=10 WHERE task_id=?", (claim.task_id,))
    return inbox_a, inbox_b, ids


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("boundary", ["journal", "inbox_commit", "outbox_commit"])
def test_other_inbox_startup_recovers_prune(tmp_path, monkeypatch, two_prune_inboxes, boundary):
    from agentbus import task_backup as backup
    from agentbus.restore_lock import (
        DatabaseLockedError, acquire_exclusive_restore_lock, acquire_shared_restore_lock, release_restore_lock,
    )
    from agentbus.task_inbox import TaskInbox

    inbox_a, inbox_b, (event_a, event_b) = two_prune_inboxes
    events = inbox_a.parent / "events.db"
    journal = inbox_a.parent / "restore_journal.json"

    def interrupted(*args):
        raise OSError("simulated interruption")

    connect, unlink = backup._connect, type(journal).unlink

    def stop_after_inbox(path, *, readonly=False):
        if path == events and not readonly:
            with closing(connect(inbox_a, readonly=True)) as conn:
                if not conn.execute("SELECT 1 FROM task_inbox").fetchone():
                    interrupted()
        return connect(path, readonly=readonly)

    def stop_after_outbox(path, *args, **kwargs):
        if path == journal:
            interrupted()
        return unlink(path, *args, **kwargs)

    def outbox_rows():
        with closing(sqlite3.connect(events)) as conn:
            return (
                conn.execute("SELECT event_id, state FROM inbox_outbox ORDER BY event_id").fetchall(),
                conn.execute("SELECT event_id, inbox_path FROM inbox_outbox_destinations ORDER BY event_id").fetchall(),
            )

    with monkeypatch.context() as patch:
        if boundary == "journal":
            patch.setattr(backup, "_finish_prune", interrupted)
        elif boundary == "inbox_commit":
            patch.setattr(backup, "_connect", stop_after_inbox)
        else:
            patch.setattr(type(journal), "unlink", stop_after_outbox)
        with pytest.raises(OSError, match="simulated interruption"):
            backup.prune_terminal_tasks(tmp_path, inbox_a, 20)
    assert json.loads(journal.read_text())["inbox_path"] == str(inbox_a)
    with closing(sqlite3.connect(inbox_a)) as conn:
        assert conn.execute("SELECT event_id FROM task_inbox").fetchall() == (
            [(event_a,)] if boundary == "journal" else []
        )
    tasks, destinations = outbox_rows()
    assert ((event_a, "DELIVERED") in tasks) == (boundary != "outbox_commit")
    assert ((event_a, str(inbox_a)) in destinations) == (boundary != "outbox_commit")

    fd = acquire_exclusive_restore_lock(tmp_path)
    try:
        with pytest.raises(DatabaseLockedError, match="restore in progress"):
            TaskInbox(inbox_b, workspace=tmp_path)
        assert journal.exists()
        assert outbox_rows() == (tasks, destinations)
    finally:
        release_restore_lock(fd)

    finish = backup._finish_prune
    initialize = TaskInbox._initialize

    def finish_exclusively(state, source, inbox, data):
        assert inbox == inbox_a
        # A second descriptor must be blocked by the OS lock, not by the
        # unresolved-journal check that runs after shared lock acquisition.
        with pytest.raises(BlockingIOError):
            acquire_shared_restore_lock(tmp_path)
        return finish(state, source, inbox, data)

    def initialize_after_recovery(self, path):
        assert path == inbox_b
        assert not journal.exists()
        assert outbox_rows() == ([(event_b, "DELIVERED")], [(event_b, str(inbox_b))])
        return initialize(self, path)

    with monkeypatch.context() as patch:
        patch.setattr(backup, "_finish_prune", finish_exclusively)
        patch.setattr(TaskInbox, "_initialize", initialize_after_recovery)
        for _ in range(2):
            with TaskInbox(inbox_b, workspace=tmp_path) as inbox:
                assert [row["event_id"] for row in inbox.list_tasks(status="READY")] == [event_b]
                assert not journal.exists()
            assert outbox_rows() == ([(event_b, "DELIVERED")], [(event_b, str(inbox_b))])
            assert backup._inbox_prune_horizon(events, inbox_a) == _prune_horizon(inbox_a) == (event_a, 20, 1)
            assert backup._inbox_prune_horizon(events, inbox_b) == _prune_horizon(inbox_b) == (0, 0, 0)
    with TaskInbox(inbox_a, workspace=tmp_path) as inbox:
        assert not inbox.list_tasks()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize(("invalid", "diagnostic"), [
    ("foreign", "inbox path is outside locked workspace"),
    ("nested", "conflicts with selected restore lock domain"),
    ("symlink", "inbox path is outside locked workspace"),
    ("lock", "must not alias the restore lock"),
    ("local_copy", "delivery does not match its inbox destination"),
    ("missing", None),
    ("unbound", "delivery does not match its inbox destination"),
    ("missing_task", "task missing without committed horizons"),
])
def test_other_inbox_startup_rejects_invalid_prune_evidence(tmp_path, monkeypatch, two_prune_inboxes, invalid, diagnostic):
    from shutil import copyfile

    from agentbus import task_backup as backup
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.task_inbox import TaskInbox

    inbox_a, inbox_b, (event_a, event_b) = two_prune_inboxes
    state, events = inbox_a.parent, inbox_a.parent / "events.db"
    journal = state / "restore_journal.json"

    def interrupted(*args):
        raise OSError("simulated interruption")

    with monkeypatch.context() as patch:
        patch.setattr(backup, "_finish_prune", interrupted)
        with pytest.raises(OSError, match="simulated interruption"):
            backup.prune_terminal_tasks(tmp_path, inbox_a, 20)

    target = inbox_a
    if invalid in {"foreign", "symlink"}:
        foreign = tmp_path.with_name(tmp_path.name + "-foreign")
        foreign.mkdir()
        copyfile(inbox_a, foreign / inbox_a.name)
        if invalid == "symlink":
            link = tmp_path / "foreign-link"
            link.symlink_to(foreign, target_is_directory=True)
            target = link / inbox_a.name
        else:
            target = foreign / inbox_a.name
    elif invalid == "nested":
        child = tmp_path / "child" / ".agentbus"
        child.mkdir(parents=True)
        target = child / inbox_a.name
        copyfile(inbox_a, target)
    elif invalid == "lock":
        target = state / "restore.lock"
    elif invalid == "local_copy":
        target = state / "copy.db"
        copyfile(inbox_a, target)
    elif invalid == "missing":
        inbox_a.unlink()
    elif invalid == "unbound":
        with closing(sqlite3.connect(events)) as conn, conn:
            conn.execute("DELETE FROM inbox_outbox_destinations WHERE event_id=?", (event_a,))
    else:
        with closing(sqlite3.connect(inbox_a)) as conn, conn:
            conn.execute("DELETE FROM task_audit")
            conn.execute("DELETE FROM task_inbox")
    if target != inbox_a:
        journal.write_text(json.dumps({**json.loads(journal.read_text()), "inbox_path": str(target)}))

    before = journal.read_bytes()
    databases = [path for path in {events, inbox_a, inbox_b, target} if path.is_file()]
    contents = {path: path.read_bytes() for path in databases}
    with pytest.raises(FileNotFoundError if invalid == "missing" else DatabaseInconsistentError):
        TaskInbox(inbox_b, workspace=tmp_path)
    if diagnostic is not None:
        marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
        assert diagnostic in marker["errors"][0]
    assert journal.read_bytes() == before
    assert {path: path.read_bytes() for path in databases} == contents
    with closing(sqlite3.connect(events)) as conn:
        assert conn.execute("SELECT event_id FROM inbox_outbox ORDER BY event_id").fetchall() == [(event_a,), (event_b,)]


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_cli_prune_dry_run_and_live(tmp_path):
    import json

    from click.testing import CliRunner

    from agentbus.cli import main

    state = tmp_path / ".agentbus"
    state.mkdir()
    events, inbox = state / "events.db", state / "inbox.db"
    with closing(sqlite3.connect(events)) as conn, conn:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
            INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED');
        """)
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(1,'a',?)", (str(inbox),))
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(2,'b',?)", (str(inbox),))
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(2,'b',?)", (str(inbox),))
    with closing(sqlite3.connect(inbox)) as conn, conn:
        conn.executescript("""
            CREATE TABLE task_inbox(task_id INTEGER PRIMARY KEY,event_id INTEGER,recipient TEXT,status TEXT);
            CREATE TABLE task_audit(task_id INTEGER REFERENCES task_inbox(task_id),at_ms INTEGER,operation TEXT);
            INSERT INTO task_inbox VALUES(1,1,'a','DONE');
            INSERT INTO task_audit VALUES(1,10,'complete');
        """)
    args = ["task", "--workspace", str(tmp_path), "--inbox", str(inbox), "prune", "--older-than-days", "1"]
    runner = CliRunner()
    dry = runner.invoke(main, args + ["--dry-run"])
    assert dry.exit_code == 0, dry.output
    assert json.loads(dry.output) == {"tasks": 1, "outbox": 1}
    with closing(sqlite3.connect(inbox)) as conn, conn:
        assert conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1
    assert _prune_horizon(events) == (0, 0, 0)
    live = runner.invoke(main, args)
    assert live.exit_code == 0, live.output
    assert json.loads(live.output) == {"tasks": 1, "outbox": 1}
    with closing(sqlite3.connect(inbox)) as conn, conn:
        assert conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
    with closing(sqlite3.connect(events)) as conn, conn:
        assert conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 0


def test_cli_prune_errors(tmp_path, monkeypatch):
    from click.testing import CliRunner

    from agentbus import task_backup
    from agentbus.cli import main

    inbox = tmp_path / "inbox.db"
    inbox.touch()
    args = ["task", "--workspace", str(tmp_path), "--inbox", str(inbox), "prune", "--older-than-days"]
    runner = CliRunner()
    for age in ("0", "-1", "999999999999999999999"):
        result = runner.invoke(main, args + [age])
        assert result.exit_code != 0
        assert "--older-than-days" in result.output
    def error(*args, **kwargs):
        raise ValueError("unresolved restore state requires recovery")
    monkeypatch.setattr(task_backup, "prune_terminal_tasks", error)
    result = runner.invoke(main, args + ["1"])
    assert result.exit_code != 0
    assert "unresolved restore state requires recovery" in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_without_capture_is_empty(tmp_path, dry_run):
    from agentbus.task_backup import prune_terminal_tasks
    from agentbus.task_inbox import TaskInbox
    from agentbus.store import EventStore

    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False), TaskInbox(inbox, workspace=tmp_path):
        pass
    assert prune_terminal_tasks(tmp_path, inbox, 10, dry_run=dry_run) == {"tasks": 0, "outbox": 0}


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_recovery_syncs_journal_before_finishing(tmp_path, monkeypatch):
    import json
    import agentbus.task_backup as backup
    state = tmp_path / ".agentbus"
    state.mkdir()
    inbox = tmp_path / "inbox.db"
    (state / "restore_journal.json").write_text(json.dumps({"operation": "prune", "inbox_path": str(inbox)}))
    _database(state / "events.db")
    _database(inbox)
    calls = []
    monkeypatch.setattr(backup, "_fsync_directory", lambda path: calls.append(("sync", path)))
    monkeypatch.setattr(backup, "_finish_prune", lambda *args: calls.append(("finish", (state / "restore_journal.json").parent)))
    assert backup.recover_interrupted_restore(tmp_path, inbox)
    assert calls == [
        ("sync", (state / "restore_journal.json").parent),
        ("finish", (state / "restore_journal.json").parent),
    ]


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_rejects_incomplete_capture_even_without_tasks(tmp_path):
    from agentbus.task_backup import prune_terminal_tasks
    from agentbus.task_inbox import TaskInbox
    from agentbus.store import EventStore

    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(inbox, workspace=tmp_path):
        store._conn.execute("CREATE TABLE inbox_outbox(event_id INTEGER)")
        store._conn.commit()
    with pytest.raises(ValueError, match="incomplete inbox capture"):
        prune_terminal_tasks(tmp_path, inbox, 10, dry_run=True)


def test_prune_horizon_validation_rejects_corrupt_or_negative_inputs(tmp_path):
    empty_table = tmp_path / "empty.db"
    neg_table = tmp_path / "neg.db"
    bad_type = tmp_path / "type.db"
    with closing(sqlite3.connect(empty_table)) as conn, conn:
        conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER, max_event_id INTEGER, cutoff_ms INTEGER)")
    _database(neg_table, (-1, 0))
    _database(bad_type, ("bad", 0))
    for bad in (empty_table, neg_table, bad_type):
        with pytest.raises(ValueError, match="invalid task prune horizon"):
            _prune_horizon(bad)
    ev, ib = tmp_path / "ev.db", tmp_path / "ib.db"
    _database(ev, (1, 1))
    _database(ib, (1, 1))
    with pytest.raises(ValueError):
        _advance_prune_horizon(ev, ib, -1, 1)
    with pytest.raises(ValueError):
        _advance_prune_horizon(ev, ib, 1, 1, True)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_removes_destination_bindings_and_keeps_busy_wal_retryable(tmp_path, monkeypatch):
    import json
    import agentbus.task_backup as backup
    from agentbus.task_inbox import TaskInbox

    state = tmp_path / ".agentbus"
    state.mkdir()
    inbox = state / "inbox.db"
    events = state / "events.db"
    with closing(sqlite3.connect(events)) as conn, conn:
        conn.execute("CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT)")
        conn.execute("CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT)")
        conn.execute("CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT)")
        conn.execute("CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT)")
        conn.execute("INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED')")
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(1,'a',?)", (str(inbox),))
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(2,'b',?)", (str(inbox),))
    with TaskInbox(inbox, workspace=tmp_path) as ti:
        tid = ti.enqueue(1, "a", {"ok": True})
        ti._conn.execute("UPDATE task_inbox SET status='DONE' WHERE task_id=?", (tid,))
        ti._conn.execute("INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,10,'op','complete','{}')", (tid,))
        ti._conn.execute("UPDATE task_audit SET at_ms=10 WHERE task_id=?", (tid,))
        ti._conn.commit()
    assert backup.prune_terminal_tasks(tmp_path, inbox, 20) == {"tasks": 1, "outbox": 1}
    with closing(sqlite3.connect(events)) as conn, conn:
        assert conn.execute("SELECT event_id, recipient FROM inbox_outbox_destinations").fetchall() == [(2, "b")]

    # Busy WAL during prune journal recovery preserves journal instead of marking corrupt
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    wal_conn = sqlite3.connect(events)
    wal_conn.execute("PRAGMA journal_mode=WAL")
    wal_conn.execute("CREATE TABLE wal_probe (value INTEGER)")
    wal_conn.commit()
    (state / "restore_journal.json").write_text(json.dumps({"operation": "prune", "inbox_path": str(inbox), "target_horizon": [1, 20, 0], "task_ids": [], "outbox_keys": []}))
    # A live writer prevents SQLite's TRUNCATE checkpoint from succeeding.
    wal_conn.execute("BEGIN IMMEDIATE")
    wal_conn.execute("INSERT INTO wal_probe VALUES (1)")
    original_connect = backup._connect
    def bounded_connect(path, *, readonly=False):
        conn = original_connect(path, readonly=readonly)
        conn.execute("PRAGMA busy_timeout=100")
        return conn
    monkeypatch.setattr(backup, "_connect", bounded_connect)
    try:
        with pytest.raises(ValueError, match="checkpoint is busy"):
            backup.recover_interrupted_restore(tmp_path, inbox)
        assert (state / "restore_journal.json").exists()
        assert not (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists()
    finally:
        wal_conn.rollback()
        wal_conn.close()
    monkeypatch.setattr(backup, "_connect", original_connect)
    assert backup.recover_interrupted_restore(tmp_path, inbox)
    assert not (state / "restore_journal.json").exists()


@pytest.mark.parametrize('event_id,recipient,wait_id,workspace,expected', [(42, 'codex', 'wait1', 'local', 'fulfilled'),
    (42, 'codex', 'wait1', 'foreign', 'pending'), (42, 'codex', 'wait1', None, 'pending'),
    (42, 'other', 'wait1', 'local', 'pending'), (43, 'codex', 'wait1', 'local', 'pending'),
    (42, 'codex', 'other', 'local', 'pending')])
def test_retirement_reconciliation_uses_exact_identity(tmp_path, event_id, recipient, wait_id, workspace, expected):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
    from agentbus.store import EventStore
    from agentbus.task_backup import _reconcile_restored_waits

    waits = WaitStore(tmp_path)
    waits.save(WaitRegistration(wait_id='wait1', runner_id='runner', producer_id='codex',
                                chain_key='chain', origin_event_id=1, suspended_at='', timeout_at='',
                                reason='', predicate=WaitPredicate(), status='fulfilled', resume_event_id=42))
    with EventStore(tmp_path, auto_prune=False) as store:
        from agentbus.workspace_identity import ensure_workspace_id
        local_id = ensure_workspace_id(tmp_path)
        store._conn.execute('CREATE TABLE task_resume_retirement (event_id INTEGER, recipient TEXT, wait_id TEXT, prune_generation INTEGER, workspace_id TEXT)')
        store._conn.execute('INSERT INTO task_resume_retirement VALUES (?, ?, ?, 9, ?)',
                            (event_id, recipient, wait_id, local_id if workspace == 'local' else workspace))
        _reconcile_restored_waits(tmp_path, store._conn, journal={})
    assert waits.load('wait1').status == expected


@pytest.mark.parametrize("crash_recover", [False, True])
@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_retention_prune_backup_and_restore_preserves_retired_resume(tmp_path, monkeypatch, crash_recover):
    import os
    from datetime import datetime, timedelta, timezone
    from agentbus import store as store_module, task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture, route_pending
    from agentbus.workspace_identity import ensure_workspace_id

    if os.name == "nt":
        pytest.skip("Windows restore remains disabled")

    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(timezone.utc) - timedelta(days=10)

    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agentbus", capabilities=("message",), topics=("okf/handoff",))
    ensure_workspace_id(tmp_path)
    inbox = tmp_path / ".agentbus" / "task_inbox.db"
    waits = WaitStore(tmp_path)
    with closing(EventStore(tmp_path, auto_prune=False, retention_days=7)) as store, TaskInbox(inbox, workspace=tmp_path) as ti:
        install_capture(store._conn, [("codex", "agentbus")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            res_ev, _ = store.publish(
                topic="okf/handoff", producer_id="agentbus", schema_version="1.0",
                payload={
                    "from": "agentbus", "to": "codex", "summary": "RESUME: wait_id=wait-retired status=ok",
                    "resume": {"wait_id": "wait-retired", "chain_key": "chain-1", "origin_event_id": 1, "fulfilled_by": 2, "status": "ok"},
                },
                skip_rbac=True, skip_intercept=True,
            )
        waits.save(WaitRegistration(
            wait_id="wait-retired", runner_id="runner-1", producer_id="codex", chain_key="chain-1",
            origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
            status="fulfilled", resume_event_id=res_ev.event_id, resume_published=True, intake_delivered=True,
        ))
        waits.save(WaitRegistration(
            wait_id="wait-lost", runner_id="runner-1", producer_id="codex", chain_key="chain-2",
            origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
            status="fulfilled", resume_event_id=res_ev.event_id + 99, resume_published=True, intake_delivered=True,
        ))
        assert route_pending(store._conn, inbox, workspace=tmp_path) == 1
        claim = ti.claim("codex", "runner-1", runner_id="runner-1")
        assert claim is not None and ti.complete(claim)
        ti._conn.execute("UPDATE task_audit SET at_ms=10 WHERE task_id=?", (claim.task_id,))
        ti._conn.commit()
        assert store.prune_expired() == 1
        assert store._conn.execute(
            "SELECT envelope_json FROM inbox_outbox WHERE event_id=? AND recipient='codex'", (res_ev.event_id,),
        ).fetchone()[0] is None

    if crash_recover:
        events_path = tmp_path / ".agentbus/events.db"
        with closing(sqlite3.connect(events_path)) as conn:
            events_mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
        orig_connect = task_backup._connect

        class _CrashAfterInbox(BaseException):
            pass

        def fail_on_events(db_path, *, readonly=False):
            if not readonly and str(db_path).endswith("events.db") and (tmp_path / ".agentbus/restore_journal.json").exists():
                with closing(orig_connect(inbox, readonly=True)) as check:
                    if check.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0:
                        raise _CrashAfterInbox("simulated crash before events retirement")
            return orig_connect(db_path, readonly=readonly)

        monkeypatch.setattr(task_backup, "_connect", fail_on_events)
        with pytest.raises(_CrashAfterInbox):
            task_backup.prune_terminal_tasks(tmp_path, inbox, 20)
        monkeypatch.setattr(task_backup, "_connect", orig_connect)
        assert (tmp_path / ".agentbus/restore_journal.json").exists()
        with pytest.raises(RuntimeError, match="Unresolved restore state"):
            task_backup.backup_paired_databases(events_path, inbox, tmp_path / "premature-backup")
        assert not (tmp_path / "premature-backup").exists()
        assert task_backup.recover_interrupted_restore(tmp_path, inbox)
        for db in (tmp_path / ".agentbus/events.db", inbox):
            with closing(sqlite3.connect(db)) as conn:
                expected = events_mode if db == events_path else "wal"
                assert conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == expected
    else:
        assert task_backup.prune_terminal_tasks(tmp_path, inbox, 20) == {"tasks": 1, "outbox": 1}

    snapshot = task_backup.backup_paired_databases(tmp_path / ".agentbus/events.db", inbox, tmp_path / "backup")
    task_backup.restore_paired_databases(tmp_path, inbox, snapshot, actor="op", reason="post-prune restore")
    assert waits.load("wait-retired").status == "fulfilled"
    assert waits.load("wait-retired").resume_event_id == res_ev.event_id
    assert waits.load("wait-lost").status == "pending"
    assert waits.load("wait-lost").resume_event_id is None
    assert waits.load("wait-lost").resume_published is False
    assert waits.load("wait-lost").intake_delivered is False


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("operation", ["prune", "recover"])
@pytest.mark.parametrize("target", ["events", "inbox"])
@pytest.mark.parametrize("alias", ["hardlink", "symlink", "wal", "shm", "journal"])
def test_prune_rejects_unsafe_live_paths(tmp_path, operation, target, alias):
    from agentbus import task_backup as backup
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False), TaskInbox(inbox, workspace=tmp_path):
        pass
    state = tmp_path / ".agentbus"
    events = state / "events.db"
    path = events if target == "events" else inbox
    if alias == "hardlink":
        other = tmp_path / "alias"
        os.link(path, other)
        original_inode = path.stat().st_ino
    elif alias == "symlink":
        other = tmp_path / "original"
        path.rename(other)
        path.symlink_to(other)
    else:
        sidecar = path.with_name(path.name + "-" + alias)
        sidecar.symlink_to(path)
    journal = state / "restore_journal.json"
    if operation == "recover":
        journal.write_text(json.dumps({"operation": "prune", "inbox_path": str(inbox)}))
    with pytest.raises(ValueError, match="unsafe live database or sidecar"):
        if operation == "prune":
            backup.prune_terminal_tasks(tmp_path, inbox, 1, dry_run=True)
        else:
            backup.recover_interrupted_restore(tmp_path, inbox)
    if operation == "recover":
        assert journal.exists()
    if alias == "hardlink":
        assert path.stat().st_ino == other.stat().st_ino == original_inode
    elif alias == "symlink":
        assert path.is_symlink() and os.readlink(path) == str(other)
    else:
        assert sidecar.is_symlink() and os.readlink(sidecar) == str(path)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("code", [sqlite3.SQLITE_IOERR, sqlite3.SQLITE_IOERR | (2 << 8)])
def test_prune_recovery_io_error_preserves_journal(tmp_path, monkeypatch, code):
    from agentbus import task_backup as backup
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    inbox = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False), TaskInbox(inbox, workspace=tmp_path):
        pass
    state = tmp_path / ".agentbus"
    journal = state / "restore_journal.json"
    journal.write_text(json.dumps({"operation": "prune", "inbox_path": str(inbox), "target_horizon": [1, 20, 0], "task_ids": [], "outbox_keys": []}))
    original = journal.read_bytes()

    def io_error(path):
        error = sqlite3.OperationalError("disk I/O error")
        error.sqlite_errorcode = code
        raise error

    monkeypatch.setattr(backup, "_checkpoint_prune_database", io_error)
    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        backup.recover_interrupted_restore(tmp_path, inbox)
    assert journal.read_bytes() == original
    assert not (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_legacy_resume_audit_blocks_selection_and_recovery_horizon(tmp_path):
    from agentbus import task_backup as backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    events, inbox = state / "events.db", state / "inbox.db"
    with closing(sqlite3.connect(events)) as conn, conn:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
            INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED');
        """)
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(1,'a',?)", (str(inbox),))
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(2,'b',?)", (str(inbox),))
    with closing(sqlite3.connect(inbox)) as conn, conn:
        conn.executescript("""
            CREATE TABLE task_inbox(task_id INTEGER PRIMARY KEY,event_id INTEGER,recipient TEXT,status TEXT);
            CREATE TABLE task_audit(task_id INTEGER,at_ms INTEGER,operation TEXT);
            INSERT INTO task_inbox VALUES(1,1,'a','DONE');
            INSERT INTO task_audit VALUES(1,10,'complete'),(1,11,'legacy_resume_target');
        """)
    assert backup.prune_terminal_tasks(tmp_path, inbox, 20) == {"tasks": 0, "outbox": 0}
    journal = {"target_horizon": [1, 20, 1], "task_ids": [1], "outbox_keys": [[1, "a"]]}
    with pytest.raises(ValueError, match="protected audit"):
        backup._finish_prune(state, events, inbox, journal)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (0, 0, 0)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("unsafe_target", ["events", "inbox"])
def test_prune_checks_both_sqlite_modes_before_selection(tmp_path, monkeypatch, unsafe_target):
    import agentbus.task_backup as backup
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    inbox = tmp_path / ".agentbus" / "inbox.db"
    with EventStore(tmp_path, auto_prune=False), TaskInbox(inbox, workspace=tmp_path):
        pass
    events = tmp_path / ".agentbus" / "events.db"
    for path, mode in ((events, "delete"), (inbox, "wal")):
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(f"PRAGMA journal_mode={mode}").fetchone()[0].lower() == mode
    calls = []
    modes = []
    original = backup._connect

    def connect(path, **kwargs):
        calls.append(path)
        return original(path, **kwargs)

    def check(*, journal_mode):
        modes.append(journal_mode)
        expected = {events: "delete", inbox: "wal"}
        assert journal_mode == expected[calls[-1]]
        if calls[-1] == (events if unsafe_target == "events" else inbox):
            raise RuntimeError("unsafe runtime")

    monkeypatch.setattr(backup, "_connect", connect)
    monkeypatch.setattr(backup, "require_safe_sqlite", check)
    with pytest.raises(RuntimeError, match="unsafe runtime"):
        backup.prune_terminal_tasks(tmp_path, inbox, 10, dry_run=True)
    assert calls == ([events] if unsafe_target == "events" else [events, inbox])
    assert modes == (["delete"] if unsafe_target == "events" else ["delete", "wal"])
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_replacement_inbox_backup_respects_creation_horizon(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    from agentbus import task_backup as backup
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture, route_pending
    from agentbus.workspace_identity import ensure_workspace_id

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agentbus", capabilities=("message",), topics=("okf/handoff",))
    ensure_workspace_id(tmp_path)
    state = tmp_path / ".agentbus"
    events, original, replacement = state / "events.db", state / "inbox-a.db", state / "inbox-b.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store, TaskInbox(original, workspace=tmp_path) as ti:
        install_capture(store._conn, [("codex", "agentbus")])
        store.publish(topic="okf/handoff", producer_id="agentbus", schema_version="1.0",
                      payload={"from": "agentbus", "to": "codex", "summary": "task"},
                      skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, original, workspace=tmp_path) == 1
        claim = ti.claim("codex", "runner-1", runner_id="runner-1")
        assert claim is not None and ti.complete(claim)
        ti._conn.execute("UPDATE task_audit SET at_ms=10 WHERE task_id=?", (claim.task_id,))
    stale = state / "stale.db"
    with TaskInbox(stale, workspace=tmp_path):
        pass
    old = backup.backup_paired_databases(events, original, tmp_path / "old")
    assert backup.prune_terminal_tasks(tmp_path, original, 20)["tasks"] == 1
    horizon = _prune_horizon(events)
    assert horizon != (0, 0, 0)
    with TaskInbox(replacement, workspace=tmp_path):
        assert _prune_horizon(replacement) == horizon
    fresh = backup.backup_paired_databases(events, replacement, tmp_path / "fresh")
    with pytest.raises(ValueError, match="snapshot predates task prune horizon"):
        backup.restore_paired_databases(tmp_path, original, old, actor="op", reason="old snapshot")
    backup.restore_paired_databases(tmp_path, replacement, fresh, actor="op", reason="fresh snapshot")
    assert _prune_horizon(replacement) == horizon
    import shutil
    shutil.copy2(old / "inbox.db.bak", original)
    with pytest.raises(ValueError, match="inbox predates task prune horizon"):
        backup.backup_paired_databases(events, original, tmp_path / "stale-orig")
    assert not (tmp_path / "stale-orig").exists()

@pytest.mark.parametrize('event_id,recipient,status', [(2, 'a', 'DONE'), (1, 'b', 'DONE'), (1, 'a', 'READY')])
def test_prune_changed_task_cannot_advance_horizon(tmp_path, event_id, recipient, status):
    from agentbus.task_backup import _finish_prune

    events, inbox = tmp_path / 'events.db', tmp_path / 'inbox.db'
    with sqlite3.connect(events):
        pass
    with sqlite3.connect(inbox) as conn:
        conn.executescript('CREATE TABLE task_inbox(task_id INTEGER, event_id INTEGER, recipient TEXT, status TEXT); CREATE TABLE task_audit(task_id INTEGER, operation TEXT);')
        conn.execute('INSERT INTO task_inbox VALUES (1, ?, ?, ?)', (event_id, recipient, status))
    journal = {'target_horizon': [1, 20, 1], 'task_ids': [1], 'outbox_keys': [[1, 'a']]}
    with pytest.raises(ValueError, match='task changed'):
        _finish_prune(tmp_path, events, inbox, journal)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (0, 0, 0)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_prune_recovery_marks_corrupt_in_checkpoint_named_directory(tmp_path, monkeypatch):
    from agentbus import task_backup as backup
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    workspace = tmp_path / "checkpoint-tests"
    workspace.mkdir()
    inbox = workspace / ".agentbus" / "inbox.db"
    with EventStore(workspace, auto_prune=False), TaskInbox(inbox, workspace=workspace):
        pass
    state = workspace / ".agentbus"
    (state / "restore_journal.json").write_text(json.dumps({"operation": "prune", "inbox_path": str(inbox), "target_horizon": [1, 20, 0], "task_ids": [], "outbox_keys": []}))

    def corrupt(path):
        raise ValueError(f"database integrity check failed: {path}")

    monkeypatch.setattr(backup, "_checkpoint_prune_database", corrupt)
    with pytest.raises(DatabaseInconsistentError, match="database corruption"):
        backup.recover_interrupted_restore(workspace, inbox)
    assert (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists()


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
@pytest.mark.parametrize('source_open', [False, True])
def test_recreated_inbox_uses_its_own_scoped_horizon(tmp_path, source_open):
    from contextlib import ExitStack
    from agentbus.store import EventStore
    from agentbus.task_backup import backup_paired_databases
    from agentbus.task_inbox import TaskInbox

    first, second = tmp_path / 'first.db', tmp_path / 'second.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(first, workspace=tmp_path), TaskInbox(second, workspace=tmp_path):
            pass
    assert _advance_prune_horizon(events, first, 10, 100, 1) == (10, 100, 1)
    assert _advance_prune_horizon(events, second, 20, 200, 2) == (20, 200, 2)
    first.unlink()
    with ExitStack() as stack:
        if source_open:
            stack.enter_context(EventStore(tmp_path, auto_prune=False))
        with TaskInbox(first, workspace=tmp_path):
            pass
        assert _prune_horizon(first) == (10, 100, 1)
    backup_paired_databases(events, first, tmp_path / 'snapshot')


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
@pytest.mark.parametrize('code', [sqlite3.SQLITE_READONLY, sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_READONLY | (4 << 8)])
def test_prune_recovery_access_error_preserves_journal(tmp_path, monkeypatch, code):
    from agentbus import task_backup as backup
    from agentbus.store import EventStore
    from agentbus.task_inbox import TaskInbox

    inbox = tmp_path / 'inbox.db'
    with EventStore(tmp_path, auto_prune=False), TaskInbox(inbox, workspace=tmp_path):
        pass
    state = tmp_path / '.agentbus'
    journal = state / 'restore_journal.json'
    journal.write_text(json.dumps({'operation': 'prune', 'inbox_path': str(inbox), 'target_horizon': [1, 20, 0], 'task_ids': [], 'outbox_keys': []}))
    original = journal.read_bytes()
    def denied(path):
        error = sqlite3.OperationalError('temporary access error')
        error.sqlite_errorcode = code
        raise error
    monkeypatch.setattr(backup, '_checkpoint_prune_database', denied)
    with pytest.raises(sqlite3.OperationalError, match='temporary access error'):
        backup.recover_interrupted_restore(tmp_path, inbox)
    assert journal.read_bytes() == original
    assert not (state / 'RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION').exists()
