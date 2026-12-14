import sqlite3

import pytest

from agentbus.task_backup import _advance_prune_horizon, _prune_horizon, _validate_prune_horizon


def _database(path, horizon=None):
    with sqlite3.connect(path) as conn:
        if horizon is not None:
            conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER PRIMARY KEY, "
                         "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL)")
            conn.execute("INSERT INTO task_prune_horizon VALUES (1, ?, ?)", horizon)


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
    with sqlite3.connect(snapshot / "inbox.db.bak") as conn:
        conn.execute("UPDATE task_prune_horizon SET cutoff_ms=200")
    _validate_prune_horizon(events, inbox, snapshot)


def test_legacy_snapshots_rejected_only_after_pruning(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    for path in (events, inbox, snapshot / "events.db.bak", snapshot / "inbox.db.bak"):
        _database(path)
    _validate_prune_horizon(events, inbox, snapshot)
    with sqlite3.connect(events) as conn:
        conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER PRIMARY KEY, "
                     "max_event_id INTEGER NOT NULL, cutoff_ms INTEGER NOT NULL)")
        conn.execute("INSERT INTO task_prune_horizon VALUES (1, 1, 1)")
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)


def test_horizon_retry_reconciles_partial_write_and_never_regresses(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    _database(events, (20, 100))
    _database(inbox, (10, 200))
    assert _advance_prune_horizon(events, inbox, 5, 50) == (20, 200, 0)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (20, 200, 0)
    assert _advance_prune_horizon(events, inbox, 25, 150, 1) == (25, 200, 1)
    assert _prune_horizon(events) == _prune_horizon(inbox) == (25, 200, 1)


def test_snapshot_with_same_watermark_but_older_generation_rejected(tmp_path):
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    for path in (events, inbox, snapshot / "events.db.bak", snapshot / "inbox.db.bak"):
        _database(path, (20, 200))
    _advance_prune_horizon(events, inbox, 20, 200, 1)
    with pytest.raises(ValueError, match="predates task prune horizon"):
        _validate_prune_horizon(events, inbox, snapshot)


def test_prune_recovery_and_protected_records(tmp_path, monkeypatch):
    import agentbus.task_backup as backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    events, inbox = state / "events.db", state / "inbox.db"
    with sqlite3.connect(events) as conn:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
            INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED'),(2,'a','DELIVERED'),
                (3,'a','DELIVERED'),(4,'a','DELIVERED');
            INSERT INTO inbox_outbox_adoption VALUES(3,'a');
        """)
        conn.executemany("INSERT INTO inbox_outbox_destinations VALUES(?,'a',?)",
                         [(i, str(inbox)) for i in range(1, 5)])
    with sqlite3.connect(inbox) as conn:
        conn.executescript("""
            CREATE TABLE task_inbox(task_id INTEGER PRIMARY KEY,event_id INTEGER,recipient TEXT,status TEXT);
            CREATE TABLE task_audit(task_id INTEGER REFERENCES task_inbox(task_id),at_ms INTEGER,operation TEXT);
            INSERT INTO task_inbox VALUES(1,1,'a','DONE'),(2,2,'a','DONE'),
                (3,3,'a','DONE'),(4,4,'a','READY');
            INSERT INTO task_audit VALUES(1,10,'complete'),(2,10,'complete'),
                (2,11,'redrive'),(3,10,'complete'),(4,10,'complete');
        """)
    assert backup.prune_terminal_tasks(tmp_path, inbox, 20, dry_run=True)["tasks"] == 1
    assert backup._prune_horizon(events) == (0, 0, 0)
    original = backup._finish_prune
    def crash(*args):
        raise RuntimeError("simulated interruption")
    monkeypatch.setattr(backup, "_finish_prune", crash)
    with pytest.raises(RuntimeError, match="simulated interruption"):
        backup.prune_terminal_tasks(tmp_path, inbox, 20)
    assert (state / "restore_journal.json").exists()
    monkeypatch.setattr(backup, "_finish_prune", original)
    connect = backup._connect
    writes = 0

    def crash_after_inbox(path, *, readonly=False):
        nonlocal writes
        if path == events and not readonly:
            writes += 1
            if writes == 2:
                raise RuntimeError("interrupted after inbox commit")
        return connect(path, readonly=readonly)

    monkeypatch.setattr(backup, "_connect", crash_after_inbox)
    with pytest.raises(RuntimeError, match="after inbox commit"):
        backup.recover_interrupted_restore(tmp_path, inbox)
    with sqlite3.connect(inbox) as conn:
        assert conn.execute("SELECT count(*) FROM task_inbox WHERE task_id=1").fetchone()[0] == 0
    assert (state / "restore_journal.json").exists()
    monkeypatch.setattr(backup, "_connect", connect)
    assert backup.recover_interrupted_restore(tmp_path, inbox)
    assert not backup.recover_interrupted_restore(tmp_path, inbox)
    assert backup._prune_horizon(events) == backup._prune_horizon(inbox) == (1, 20, 1)
    with sqlite3.connect(inbox) as conn:
        assert conn.execute("SELECT task_id FROM task_inbox ORDER BY task_id").fetchall() == [(2,), (3,), (4,)]
        assert conn.execute("SELECT count(*) FROM task_audit WHERE task_id=2").fetchone()[0] == 2
    with sqlite3.connect(events) as conn:
        assert conn.execute("SELECT event_id FROM inbox_outbox ORDER BY event_id").fetchall() == [(2,), (3,), (4,)]
