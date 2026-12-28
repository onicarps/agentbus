import hashlib
import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest

from agentbus.store import EventStore
from agentbus.source_connection import open_source_connection
from agentbus.task_backup import (
    _prepare_restored_inbox,
    _validate_restore_preflight,
    backup_paired_databases,
    validate_paired_backup,
)
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture


def _symlink_or_skip(link, target):
    try:
        link.symlink_to(target)
    except OSError as exc:
        if os.name == "nt" and getattr(exc, "winerror", None) == 1314:
            pytest.skip("Windows test account lacks symlink privilege")
        raise


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("snapshot_clock", [None, 1000, 40000])
@pytest.mark.parametrize("interrupt", [False, True])
def test_review_restore_preserves_inbox_clock_high_water(tmp_path, monkeypatch, snapshot_clock, interrupt):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            if snapshot_clock is not None:
                assert inbox.claim("codex", "worker", now_ms=snapshot_clock) is None
        snapshot = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            inbox._clock_tables()
            inbox._conn.execute("INSERT INTO task_clock VALUES(1,20000) ON CONFLICT(id) DO UPDATE SET high_water_ms=20000")
    if interrupt:
        advance = task_backup._advance_restore_journal
        def stop_after_swap(state, journal, phase):
            if phase == "SWAPPED":
                raise OSError("interrupted after both swaps")
            return advance(state, journal, phase)
        with monkeypatch.context() as patch:
            patch.setattr(task_backup, "_advance_restore_journal", stop_after_swap)
            with pytest.raises(OSError, match="interrupted"):
                task_backup.restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="clock test")
        assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    else:
        task_backup.restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="clock test")
    high = max(snapshot_clock or 0, 20000)
    with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock WHERE id=1").fetchone()[0] == high
        with pytest.raises(ValueError, match="moved backwards"):
            inbox.claim("codex", "worker", now_ms=high - 5001)
        assert inbox.claim("codex", "worker", now_ms=high) is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
def test_restore_refuses_sidecar_free_database_with_raw_reader(tmp_path, monkeypatch):
    import select
    import subprocess
    import sys

    from agentbus import task_backup

    # Snapshot online in WAL, then exercise the unchanged DELETE restore probe.
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    inbox_path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(inbox_path):
            pass
        snapshot = backup_paired_databases(events, inbox_path, tmp_path / "backup")
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with closing(sqlite3.connect(events)) as connection:
        assert connection.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
    original_connect = task_backup._connect
    def no_wait(*a, **kw):
        conn = original_connect(*a, **kw)
        conn.execute("PRAGMA busy_timeout=0")
        return conn
    monkeypatch.setattr(task_backup, "_connect", no_wait)
    before = events.read_bytes(), inbox_path.read_bytes()
    code = """
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1], isolation_level=None)
conn.execute("BEGIN")
conn.execute("SELECT * FROM events").fetchall()
print("LOCKED", flush=True)
assert sys.stdin.readline() == "release\\n"
conn.rollback()
conn.close()
"""
    reader = subprocess.Popen(
        [sys.executable, "-c", code, str(events)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert select.select([reader.stdout], [], [], 10)[0], "reader did not acquire its lock"
        assert reader.stdout.readline() == "LOCKED\n"
        # Independent evidence of an OS-held lock, not just SQLite's in-memory
        # transaction flag. This process may read baseline bytes safely now.
        with closing(sqlite3.connect(events, isolation_level=None, timeout=0)) as probe:
            with pytest.raises(sqlite3.OperationalError) as caught:
                probe.execute("BEGIN EXCLUSIVE")
            assert caught.value.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY
        assert not any(Path(str(events) + suffix).exists()
                       for suffix in ("-wal", "-shm", "-journal"))
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            task_backup.restore_paired_databases(
                tmp_path, inbox_path, snapshot, actor="op", reason="raw reader")
        assert before == (events.read_bytes(), inbox_path.read_bytes())
        assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    finally:
        if reader.poll() is None:
            try:
                _, stderr = reader.communicate("release\n", timeout=10)
            except subprocess.TimeoutExpired:
                reader.kill()
                reader.communicate()
                raise
            assert reader.returncode == 0, stderr
        else:
            _, stderr = reader.communicate()
            assert reader.returncode == 0, stderr
    task_backup.restore_paired_databases(
        tmp_path, inbox_path, snapshot, actor="op", reason="reader stopped")

def test_backup_rejects_causally_inconsistent_pair_before_publication(tmp_path):
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(11, "codex", {})
        before = [path.read_bytes() for path in (store.db_path, inbox_path)]
        with pytest.raises(ValueError, match="causal generation mismatch"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
        assert not list(tmp_path.glob(".agentbus-backup-*"))
        assert [path.read_bytes() for path in (store.db_path, inbox_path)] == before


@pytest.mark.skipif(os.name != "posix", reason="abrupt child exit leaves real SQLite sidecars")
@pytest.mark.parametrize("journal", ["WAL", "DELETE"])
def test_restore_recovers_crashed_live_pair_without_discarding_commits(tmp_path, journal):
    import subprocess
    import sys
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events_path = store.db_path
        store.publish(topic="snapshot", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"snapshot": True})
        snapshot = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
    code = """
import os, sqlite3, sys
from pathlib import Path
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
root=Path(sys.argv[1])
s=EventStore(root, auto_prune=False)
s.publish(topic='post-snapshot', producer_id='codex', schema_version='1.0', payload={}, skip_rbac=True)
i=TaskInbox(root/'inbox.db')
i.enqueue(2, 'codex', {'committed': True})
if sys.argv[2] == 'DELETE':
    i.close()
    c=sqlite3.connect(root/'inbox.db')
    c.execute('PRAGMA journal_mode=DELETE')
    c.execute('PRAGMA cache_size=1')
    c.execute('BEGIN IMMEDIATE')
    # Spill pages so startup must actually replay a hot rollback journal.
    c.execute("UPDATE task_inbox SET envelope_json=?", ('x'*200000,))
os._exit(0)
"""
    subprocess.run([sys.executable, "-c", code, str(tmp_path), journal], check=True, timeout=30)
    suffix = "-wal" if journal == "WAL" else "-journal"
    assert Path(str(inbox_path) + suffix).stat().st_size > 0
    restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="recover crash", keep_previous=True)
    rollback = tmp_path / ".agentbus" / ".rollback"
    with closing(sqlite3.connect(rollback / "inbox.db")) as inbox:
        assert [json.loads(row[0]) for row in inbox.execute("SELECT envelope_json FROM task_inbox ORDER BY task_id")] == [{"snapshot": True}, {"committed": True}]
    with closing(sqlite3.connect(rollback / "events.db")) as events:
        assert events.execute("SELECT topic FROM events ORDER BY event_id").fetchall() == [("snapshot",), ("post-snapshot",)]
    with closing(EventStore(tmp_path, auto_prune=False)) as restored:
        assert restored.verify_chain()["ok"]
        event = restored.publish(topic="after-restore", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)[0]
        assert event.event_id > 2
    with TaskInbox(inbox_path) as inbox:
        assert inbox.enqueue(3, "codex", {}) > 2


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_busy_checkpoint_preserves_live_data_and_can_retry(tmp_path, monkeypatch):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events_path = store.db_path
        store.publish(topic="snapshot", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {})
        snapshot = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
        store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    connect = task_backup._connect
    def quick_connect(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.execute("PRAGMA busy_timeout=50")
        return conn
    monkeypatch.setattr(task_backup, "_connect", quick_connect)
    with closing(sqlite3.connect(inbox_path)) as reader:
        reader.execute("BEGIN")
        assert reader.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(2, "codex", {"committed": True})
        with pytest.raises(ValueError, match="checkpoint is busy"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="test")
        state = tmp_path / ".agentbus"
        assert not (state / "restore_journal.json").exists()
        assert not (state / ".rollback").exists()
        assert Path(str(inbox_path) + "-wal").exists()
        with closing(sqlite3.connect(inbox_path)) as fresh:
            assert fresh.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 2
        reader.rollback()
    task_backup.restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="retry",
                                        keep_previous=True)
    with closing(sqlite3.connect(state / ".rollback" / "inbox.db")) as previous:
        assert previous.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 2


@pytest.mark.skipif(os.name == "nt", reason="POSIX link security")
@pytest.mark.parametrize("kind", ["symlink", "hardlink"])
def test_restore_refuses_unsafe_crash_sidecar_before_recovery(tmp_path, kind):
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events_path = store.db_path
        with TaskInbox(inbox_path):
            pass
        snapshot = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
    before = [path.read_bytes() for path in (events_path, inbox_path)]
    external = tmp_path / "unrelated"
    external.write_bytes(b"must remain unchanged")
    sidecar = Path(str(inbox_path) + "-wal")
    if kind == "symlink":
        sidecar.symlink_to(external)
    else:
        sidecar.hardlink_to(external)
    with pytest.raises(ValueError, match="unsafe live database or sidecar"):
        restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="test")
    assert external.read_bytes() == b"must remain unchanged"
    assert [path.read_bytes() for path in (events_path, inbox_path)] == before
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()
    assert not (tmp_path / ".agentbus" / ".rollback").exists()



@pytest.mark.parametrize("operation", ["backup", "prepare", "event_state", "inbox_sequence",
    pytest.param("restore", marks=pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled"))])
def test_staged_files_are_synced_through_nontruncating_writable_handles(tmp_path, monkeypatch, operation):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="codex", schema_version="1.0",
                      payload={"keep": "snapshot content"}, skip_rbac=True)
        events_path = store.db_path
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"keep": "inbox content"})
        backup = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
    opened, synced = {}, []
    real_open, real_sync = Path.open, os.fsync

    def track_open(path, *args, **kwargs):
        stream = real_open(path, *args, **kwargs)
        opened[stream.fileno()] = stream
        return stream

    def require_writable(fd):
        stream = opened.get(fd)
        if stream is not None and not stream.closed:
            assert stream.writable(), "staged-file fsync requires Windows-compatible write access"
            synced.append(stream.name)
        real_sync(fd)

    monkeypatch.setattr(Path, "open", track_open)
    monkeypatch.setattr(task_backup.os, "fsync", require_writable)
    if operation == "backup":
        backup = backup_paired_databases(events_path, inbox_path, tmp_path / "second")
        validate_paired_backup(backup)
        assert len(synced) == 3
    elif operation == "restore":
        task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="op", reason="test")
        assert synced == [
            str(tmp_path / ".agentbus" / ".rollback.staging" / "events.db"),
            str(tmp_path / ".agentbus" / ".rollback.staging" / "inbox.db"),
            str(events_path.with_name(".events.db.staged_rst")),
            str(inbox_path.with_name(".inbox.db.staged_rst")),
            str(inbox_path.with_name(".inbox.db.staged_rst")),
        ]
        with closing(EventStore(tmp_path, auto_prune=False)) as store:
            assert store.verify_chain()["ok"]
        with sqlite3.connect(inbox_path) as inbox:
            assert inbox.execute("SELECT count(*) FROM task_audit WHERE operation='restore'").fetchone()[0] == 1
    else:
        staged = backup / ("events.db.bak" if operation == "event_state" else "inbox.db.bak")
        if operation == "prepare":
            _prepare_restored_inbox(staged, actor="op", reason="test", snapshot_timestamp="snapshot")
        elif operation == "event_state":
            task_backup._preserve_live_event_state(events_path, staged)
        else:
            task_backup._preserve_live_inbox_sequence(inbox_path, staged)
        assert synced == [str(staged)]
    with closing(sqlite3.connect(backup / "events.db.bak")) as events:
        assert json.loads(events.execute("SELECT payload FROM events").fetchone()[0]) == {
            "keep": "snapshot content"
        }
    with closing(sqlite3.connect(backup / "inbox.db.bak")) as inbox:
        assert json.loads(inbox.execute("SELECT envelope_json FROM task_inbox").fetchone()[0]) == {
            "keep": "inbox content"
        }


@pytest.mark.parametrize("point", [
    "_preserve_live_event_state", "_preserve_live_inbox_sequence", "_prepare_restored_inbox_transaction",
])
@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_staged_sync_error_preserves_live_pair_and_recovery(tmp_path, monkeypatch, point):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events_path = store.db_path
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
        store.publish(topic="test", producer_id="codex", schema_version="1.0",
                      payload={"keep": "newer live content"}, skip_rbac=True)
    before = [path.read_bytes() for path in (events_path, inbox_path)]
    original = getattr(task_backup, point)

    def interrupt(*args, **kwargs):
        def fail_sync(fd):
            raise OSError("staged sync interrupted")
        with monkeypatch.context() as patch:
            patch.setattr(task_backup.os, "fsync", fail_sync)
            return original(*args, **kwargs)

    monkeypatch.setattr(task_backup, point, interrupt)
    with pytest.raises(OSError, match="staged sync interrupted"):
        task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="op", reason="test")
    assert [path.read_bytes() for path in (events_path, inbox_path)] == before
    state = tmp_path / ".agentbus"
    assert json.loads((state / "restore_journal.json").read_text())["state"] == "ROLLBACK_DURABLE"
    assert (state / ".rollback" / "events.db").read_bytes() == before[0]
    assert (state / ".rollback" / "inbox.db").read_bytes() == before[1]
    assert not list(tmp_path.rglob("*.staged_rst*"))
    assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    assert [path.read_bytes() for path in (events_path, inbox_path)] == before
    assert not (state / "restore_journal.json").exists()


def test_backup_fsyncs_files_before_publication_and_directories_after(tmp_path, monkeypatch):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    backup = tmp_path / "backup"
    synced = []
    trace = []
    fsync, replace = os.fsync, os.replace
    expected = {"events.db.bak", "inbox.db.bak", "manifest.json"}

    def sync(fd):
        info = os.fstat(fd)
        synced.append((info.st_dev, info.st_ino))
        trace.append(("sync", (info.st_dev, info.st_ino)))
        fsync(fd)

    def publish(source, target):
        assert {((source.parent / name).stat().st_dev,
                 (source.parent / name).stat().st_ino)
                for name in expected if (source.parent / name).exists()} <= set(synced)
        replace(source, target)
        trace.append(("replace", target))

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        with TaskInbox(inbox_path):
            pass
        monkeypatch.setattr(task_backup.os, "fsync", sync)
        monkeypatch.setattr(task_backup.os, "replace", publish)
        backup_paired_databases(store.db_path, inbox_path, backup)
    for path in [backup / name for name in expected] + ([backup, tmp_path] if os.name != "nt" else []):
        assert (path.stat().st_dev, path.stat().st_ino) in synced
    manifest_index = trace.index(("replace", backup / "manifest.json"))
    for name in ("events.db.bak", "inbox.db.bak"):
        assert trace.index(("replace", backup / name)) < manifest_index
    if os.name != "nt":
        for path in (backup, tmp_path):
            inode = (path.stat().st_dev, path.stat().st_ino)
            assert ("sync", inode) in trace[manifest_index + 1:]


def test_backup_fsync_error_does_not_publish_manifest(tmp_path, monkeypatch):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        with TaskInbox(inbox_path):
            pass
        def fail_sync(fd):
            raise OSError("sync interrupted")
        monkeypatch.setattr(task_backup.os, "fsync", fail_sync)
        with pytest.raises(OSError, match="sync interrupted"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    assert not (tmp_path / "backup").exists()
    assert not list(tmp_path.glob(".agentbus-backup-*"))


@pytest.mark.parametrize("checkpoint", ["genesis", "pruned", "legacy"])
@pytest.mark.parametrize("damage", ["missing_predecessor", "tampered_payload"])
def test_restore_preflight_rejects_broken_hash_chain(tmp_path, checkpoint, damage):
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events = [store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                payload={"n": n}, skip_rbac=True)[0] for n in range(4)]
        if checkpoint != "genesis":
            digest = store._conn.execute("SELECT hash FROM events WHERE event_id=1").fetchone()[0]
            store._set_meta("checkpoint_event_id", "1")
            store._set_meta("checkpoint_hash", digest)
            store._set_meta("checkpoint_legacy", "1" if checkpoint == "legacy" else "0")
            if checkpoint == "pruned":
                store._conn.execute("DELETE FROM events WHERE event_id=1")
            store._conn.commit()
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    _validate_restore_preflight(tmp_path, inbox_path, backup, actor="op", reason="valid chain")
    target = backup / "events.db.bak"
    with closing(sqlite3.connect(target)) as conn:
        if damage == "missing_predecessor":
            conn.execute("DELETE FROM events WHERE event_id=?", (events[2].event_id,))
        else:
            conn.execute("UPDATE events SET payload='{}' WHERE event_id=?", (events[2].event_id,))
        conn.commit()
    # Recomputed file checksums alone cannot detect a causally incomplete copy.
    manifest_path = backup / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["checksums"]["events.db"] = hashlib.sha256(target.read_bytes()).hexdigest()
    manifest_path.write_text(json.dumps(manifest))
    validate_paired_backup(backup)
    before = (tmp_path / ".agentbus" / "events.db").read_bytes()
    with pytest.raises(ValueError, match="event chain"):
        _validate_restore_preflight(tmp_path, inbox_path, backup, actor="op", reason="test")
    assert (tmp_path / ".agentbus" / "events.db").read_bytes() == before
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_accepts_hash_linked_numeric_gaps_and_preserves_future_ids(tmp_path):
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        first = store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)[0]
        store._conn.execute("UPDATE sqlite_sequence SET seq=10 WHERE name='events'")
        store._conn.commit()
        second = store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={"n": 2}, skip_rbac=True)[0]
        assert (first.event_id, second.event_id) == (1, 11)
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        later = store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={"n": 3}, skip_rbac=True)[0]
    restore_paired_databases(tmp_path, inbox_path, backup, actor="op", reason="test")
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        current = store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={"n": 4}, skip_rbac=True)[0]
        assert current.event_id > later.event_id
        report = store.verify_chain()
        assert report["ok"] and report["divergence"] is None
        assert report["gaps"]


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restored_legacy_inbox_keeps_issued_ids_and_immutable_audit(tmp_path, version):
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / "inbox.db"
    with closing(sqlite3.connect(inbox_path)) as connection:
        # Preserve the legacy schema while opting into supported online backup.
        assert connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        connection.executescript("""
            CREATE TABLE task_inbox (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,
                recipient TEXT NOT NULL, envelope_json TEXT NOT NULL, status TEXT NOT NULL,
                available_ms INTEGER NOT NULL, owner TEXT, lease_until_ms INTEGER,
                fence INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                UNIQUE(event_id,recipient));
            CREATE TABLE task_audit (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER REFERENCES task_inbox(task_id),
                at_ms INTEGER NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL, detail_json TEXT NOT NULL);
        """)
        if version == 3:
            connection.execute("ALTER TABLE task_inbox ADD COLUMN consecutive_crashes INTEGER NOT NULL DEFAULT 0")
            connection.execute("ALTER TABLE task_inbox ADD COLUMN consecutive_unknown INTEGER NOT NULL DEFAULT 0")
        connection.executemany(
            "INSERT INTO task_inbox(event_id,recipient,envelope_json,status,available_ms) VALUES(?,'codex','{}','DONE',0)",
            [(n,) for n in range(1, 11)],
        )
        connection.execute("INSERT INTO task_audit VALUES(1,1,0,'worker','complete','{}')")
        connection.execute(f"PRAGMA user_version={version}")
        connection.commit()
    inbox_path.chmod(0o600)
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        for n in range(10):
            store.publish(topic="snapshot", producer_id="codex", schema_version="1.0", payload={"n": n}, skip_rbac=True)
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        for n in range(10, 20):
            store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={"n": n}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        for n in range(11, 21):
            assert inbox.enqueue(n, "codex", {}) == n
    restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="legacy snapshot")
    with closing(sqlite3.connect(inbox_path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == version
        assert connection.execute("SELECT max(task_id) FROM task_inbox").fetchone()[0] == 10
        assert connection.execute("SELECT seq FROM sqlite_sequence WHERE name='task_inbox'").fetchone()[0] == 20
    with TaskInbox(inbox_path) as inbox:
        assert inbox.enqueue(21, "codex", {}) == 21
        assert inbox._conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='restore'").fetchone()[0] == 1
        for sql in ("UPDATE task_audit SET actor='changed' WHERE operation='restore'",
                    "DELETE FROM task_audit WHERE operation='restore'"):
            with pytest.raises(sqlite3.IntegrityError, match="immutable"):
                inbox._conn.execute(sql)
            inbox._conn.rollback()


@pytest.mark.parametrize("point", ["copy", "prepare"])
def test_aborted_restore_removes_owned_staging_sidecars_and_recovers(tmp_path, monkeypatch, point):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    name = "_copy_restore_file" if point == "copy" else "_prepare_restored_inbox"
    original = getattr(task_backup, name)
    def interrupt(*args, **kwargs):
        staged = args[1] if point == "copy" else args[0]
        for suffix in ("", "-wal", "-shm", "-journal"):
            staged.with_name(staged.name + suffix).write_bytes(b"partial")
        raise OSError("staging interrupted")
    monkeypatch.setattr(task_backup, name, interrupt)
    with pytest.raises(OSError, match="staging interrupted"):
        task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="op", reason="test")
    assert not list(tmp_path.rglob("*.staged_rst*"))
    assert (tmp_path / ".agentbus" / "restore_journal.json").exists()
    monkeypatch.setattr(task_backup, name, original)
    assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    assert not list(tmp_path.rglob("*.staged_rst*"))


def test_workspace_identity_rejects_invalid_preferred_id(tmp_path):
    from agentbus.workspace_identity import ensure_workspace_id

    with pytest.raises(ValueError, match="valid UUID"):
        ensure_workspace_id(tmp_path, preferred="not-a-uuid")
    assert not (tmp_path / ".agentbus" / "workspace_id").exists()


def test_workspace_identity_validates_existing_and_generates_uuid(tmp_path):
    import uuid
    from agentbus.workspace_identity import ensure_workspace_id

    value = ensure_workspace_id(tmp_path)
    assert str(uuid.UUID(value)) == value
    target = tmp_path / ".agentbus" / "workspace_id"
    target.write_text("invalid\n")
    with pytest.raises(ValueError, match="not a valid UUID"):
        ensure_workspace_id(tmp_path)


def test_restore_does_not_reuse_live_claim_fence(tmp_path):
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {})
        snapshot = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    with TaskInbox(inbox_path) as inbox:
        stale = inbox.claim("codex", "worker")
        assert stale is not None
    restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="test")
    with TaskInbox(inbox_path) as inbox:
        current = inbox.claim("codex", "worker")
        assert current is not None and current.fence > stale.fence
        assert not inbox.complete(stale, now_ms=int(time.time() * 1000))
        assert inbox.task_details(current.task_id)["status"] == "CLAIMED"


def test_backup_without_optional_outbox(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        watermarks = validate_paired_backup(backup)["watermarks"]
        assert watermarks["oldest_pending_event_id"] is None
        assert watermarks["latest_delivered_event_id"] is None
    finally:
        store.close()


def test_restore_rejects_external_inbox_even_with_identity_override(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    external = tmp_path / "external.db"
    external.write_bytes(b"unchanged")
    store = EventStore(workspace, auto_prune=False)
    try:
        with pytest.raises(ValueError, match="inside the locked workspace"):
            _validate_restore_preflight(workspace, external, tmp_path / "missing", actor="operator", reason="test", allow_cross_workspace_restore=True)
        assert external.read_bytes() == b"unchanged"
    finally:
        store.close()


@pytest.mark.parametrize("phase", ["preflight", "INITIALIZED", "SWAPPING"])
def test_restore_rejects_events_symlink_outside_locked_workspace(tmp_path, phase):
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.task_backup import recover_interrupted_restore, restore_paired_databases

    workspace = tmp_path / "workspace"
    external = tmp_path / "other-workspace" / "events.db"
    external.parent.mkdir()
    external.write_bytes(b"external database must remain untouched")
    inbox_path = workspace / "inbox.db"
    with closing(EventStore(workspace, auto_prune=False)) as store:
        events_path = store.db_path
        with TaskInbox(inbox_path):
            pass
        snapshot = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
    events_path.unlink()
    _symlink_or_skip(events_path, external)
    state = workspace / ".agentbus"
    before = inbox_path.read_bytes()
    if phase == "preflight":
        with pytest.raises(ValueError, match="events path must be inside the locked workspace"):
            restore_paired_databases(workspace, inbox_path, snapshot, actor="op", reason="test",
                                     allow_cross_workspace_restore=True)
        assert not (state / "restore_journal.json").exists()
        assert not (state / ".rollback").exists()
        assert not (state / ".rollback.staging").exists()
    else:
        (state / "restore_journal.json").write_text(json.dumps({
            "state": phase, "keep_previous": False, "inbox_path": str(inbox_path),
        }))
        with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
            recover_interrupted_restore(workspace, inbox_path)
        marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
        assert marker["reason"] == "invalid restore journal paths"
        assert marker["errors"] == ["events path is outside locked workspace"]
        assert (state / "restore_journal.json").exists()
    assert external.read_bytes() == b"external database must remain untouched"
    assert inbox_path.read_bytes() == before
    assert events_path.is_symlink()
    assert not list(external.parent.glob(".*staged*"))


def test_restore_preflight_accepts_events_symlink_inside_locked_workspace(tmp_path):
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        events_path = store.db_path
        with TaskInbox(inbox_path):
            pass
        snapshot = backup_paired_databases(events_path, inbox_path, tmp_path / "backup")
    target = tmp_path / "internal-events.db"
    events_path.rename(target)
    _symlink_or_skip(events_path, target)
    fd = acquire_exclusive_restore_lock(tmp_path)
    try:
        events, inbox, _ = _validate_restore_preflight(tmp_path, inbox_path, snapshot,
                                                      actor="op", reason="test")
        assert events == target and inbox == inbox_path
    finally:
        release_restore_lock(fd)

def _internal_events_alias_workspace(tmp_path):
    inbox_path = tmp_path / "inbox.db"
    state = tmp_path / ".agentbus"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="snapshot", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(2, "codex", {"body": "later"})
    target = tmp_path / "data" / "internal-events.db"
    target.parent.mkdir()
    (state / "events.db").rename(target)
    _symlink_or_skip(state / "events.db", target)
    return state, inbox_path, backup, target


def _assert_regular_canonical_events(state, inbox_path, topics, inbox_events):
    import stat

    canonical = state / "events.db"
    assert stat.S_ISREG(canonical.lstat().st_mode)
    with closing(EventStore(state.parent, auto_prune=False)) as store:
        assert [row[0] for row in store._conn.execute("SELECT topic FROM events ORDER BY event_id")] == topics
    with TaskInbox(inbox_path) as inbox:
        assert [row["event_id"] for row in inbox.list_tasks()] == inbox_events
    assert not (state / "restore_journal.json").exists()
    assert not list(state.glob(".*staged_rst*")) and not list(state.glob(".events.db.*"))


def _legacy_swapped_alias(state, target):
    # Earlier releases swapped the resolved target and left the alias in place.
    target.unlink()
    (state / "events.db").rename(target)
    _symlink_or_skip(state / "events.db", target)


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
@pytest.mark.parametrize("interrupt", [None, "events", "inbox", "SWAPPED"])
def test_restore_materializes_internal_events_alias(tmp_path, monkeypatch, interrupt):
    from agentbus import task_backup

    state, inbox_path, backup, target = _internal_events_alias_workspace(tmp_path)
    target_before = target.read_bytes()
    if interrupt is None:
        task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
    else:
        real_replace, real_advance = task_backup.os.replace, task_backup._advance_restore_journal

        def replace(source, destination):
            if str(source).endswith(f".{interrupt}.db.staged_rst"):
                raise OSError("simulated interruption")
            return real_replace(source, destination)

        def advance(directory, journal, phase):
            if phase == interrupt:
                raise OSError("simulated interruption")
            return real_advance(directory, journal, phase)

        with monkeypatch.context() as patch:
            patch.setattr(task_backup.os, "replace", replace)
            patch.setattr(task_backup, "_advance_restore_journal", advance)
            with pytest.raises(OSError, match="simulated interruption"):
                task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
        assert json.loads((state / "restore_journal.json").read_text())["state"] == "SWAPPING"
        assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    rolled_back = interrupt in ("events", "inbox")
    _assert_regular_canonical_events(
        state, inbox_path, ["snapshot", "later"] if rolled_back else ["snapshot"], [1, 2] if rolled_back else [1],
    )
    assert target.read_bytes() == target_before
    assert not (state / ".rollback").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
@pytest.mark.parametrize("phase", ["SWAPPING", "SWAPPED"])
def test_recovery_materializes_swapped_events_alias(tmp_path, monkeypatch, phase):
    from agentbus import task_backup

    state, inbox_path, backup, target = _internal_events_alias_workspace(tmp_path)
    real_advance = task_backup._advance_restore_journal

    def advance(directory, journal, new_state):
        if new_state == "SWAPPED":
            raise OSError("interrupted after swap")
        return real_advance(directory, journal, new_state)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_advance_restore_journal", advance)
        with pytest.raises(OSError, match="interrupted after swap"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
    _legacy_swapped_alias(state, target)
    journal_path = state / "restore_journal.json"
    journal_path.write_text(json.dumps({**json.loads(journal_path.read_text()), "state": phase}))
    trace = []
    real_sync, real_replace = task_backup._fsync_directory, task_backup.os.replace

    def sync(directory):
        trace.append(("sync", Path(directory)))
        real_sync(directory)

    def replace(source, destination):
        trace.append(("replace", Path(destination)))
        real_replace(source, destination)

    def record(directory, journal, new_state):
        trace.append(("phase", new_state))
        return real_advance(directory, journal, new_state)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_fsync_directory", sync)
        patch.setattr(task_backup.os, "replace", replace)
        patch.setattr(task_backup, "_advance_restore_journal", record)
        assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    materialized = trace.index(("replace", state / "events.db"))
    assert trace[materialized + 1] == ("sync", state)
    assert materialized < trace.index(("phase", "CLEANUP"))
    if phase == "SWAPPING":
        assert trace.index(("phase", "SWAPPED")) < materialized
    _assert_regular_canonical_events(state, inbox_path, ["snapshot"], [1])


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
@pytest.mark.parametrize("evidence", ["rollback_digest", "staged_digest"])
def test_recovery_refuses_corrupt_evidence_without_materializing_alias(tmp_path, monkeypatch, evidence):
    from agentbus import task_backup
    from agentbus.restore_lock import DatabaseInconsistentError

    state, inbox_path, backup, target = _internal_events_alias_workspace(tmp_path)
    real_replace, real_advance = task_backup.os.replace, task_backup._advance_restore_journal

    def replace(source, destination):
        if evidence == "rollback_digest" and str(source).endswith(".events.db.staged_rst"):
            raise OSError("simulated interruption")
        return real_replace(source, destination)

    def advance(directory, journal, new_state):
        if evidence == "staged_digest" and new_state == "SWAPPED":
            raise OSError("simulated interruption")
        return real_advance(directory, journal, new_state)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup.os, "replace", replace)
        patch.setattr(task_backup, "_advance_restore_journal", advance)
        with pytest.raises(OSError, match="simulated interruption"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
    journal_path = state / "restore_journal.json"
    journal = json.loads(journal_path.read_text())
    if evidence == "rollback_digest":
        journal["rollback_digests"]["events.db"] = "0" * 64
        reason = "invalid rollback database"
    else:
        _legacy_swapped_alias(state, target)
        journal["state"] = "SWAPPED"
        journal["staged_digests"][0] = "0" * 64
        reason = "invalid swapped database"
    journal_path.write_text(json.dumps(journal))
    target_before, inbox_before = target.read_bytes(), inbox_path.read_bytes()
    rollback_before = {name: (state / ".rollback" / name).read_bytes() for name in ("events.db", "inbox.db")}
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    assert json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())["reason"] == reason
    assert (state / "events.db").is_symlink() and (state / "events.db").resolve() == target
    assert target.read_bytes() == target_before and inbox_path.read_bytes() == inbox_before
    assert journal_path.exists()
    assert {name: (state / ".rollback" / name).read_bytes() for name in rollback_before} == rollback_before
    assert not list(state.glob(".events.db.*"))


def _legacy_terminal_alias(tmp_path, monkeypatch, direction):
    """Leave a durable CLEANUP journal whose installed events sit behind the alias."""
    from agentbus import task_backup

    state, inbox_path, backup, target = _internal_events_alias_workspace(tmp_path)

    def interrupted_cleanup(*args, **kwargs):
        raise OSError("simulated cleanup interruption")

    if direction == "forward":
        with monkeypatch.context() as patch:
            patch.setattr(task_backup, "_cleanup_restore_artifacts", interrupted_cleanup)
            with pytest.raises(OSError, match="cleanup interruption"):
                task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
    else:
        real_replace = task_backup.os.replace

        def replace(source, destination):
            if str(source).endswith(".events.db.staged_rst"):
                raise OSError("simulated interruption")
            return real_replace(source, destination)

        with monkeypatch.context() as patch:
            patch.setattr(task_backup.os, "replace", replace)
            with pytest.raises(OSError, match="simulated interruption"):
                task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
        with monkeypatch.context() as patch:
            patch.setattr(task_backup, "_cleanup_restore_artifacts", interrupted_cleanup)
            with pytest.raises(OSError, match="cleanup interruption"):
                task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    journal = json.loads((state / "restore_journal.json").read_text())
    assert journal["state"] == "CLEANUP"
    assert bool(journal.get("recovering_rollback")) is (direction == "rollback")
    _legacy_swapped_alias(state, target)
    return state, inbox_path, target


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
@pytest.mark.parametrize("sources_removed", [False, True])
@pytest.mark.parametrize("direction", ["forward", "rollback"])
def test_recovery_materializes_legacy_cleanup_events_alias(tmp_path, monkeypatch, direction, sources_removed):
    import shutil

    from agentbus import task_backup

    state, inbox_path, target = _legacy_terminal_alias(tmp_path, monkeypatch, direction)
    if sources_removed:
        # Cleanup may already have discarded rollback copies before interruption.
        shutil.rmtree(state / ".rollback")
    target_before = target.read_bytes()
    trace = []
    real_sync, real_replace = task_backup._fsync_directory, task_backup.os.replace
    real_reconcile, real_restore = task_backup._reconcile_runner_checkpoints, task_backup._restore_runner_checkpoints

    def sync(directory):
        trace.append(("sync", Path(directory)))
        real_sync(directory)

    def replace(source, destination):
        trace.append(("replace", Path(destination)))
        real_replace(source, destination)

    def reconcile(*args, **kwargs):
        trace.append(("checkpoints",))
        return real_reconcile(*args, **kwargs)

    def restore(*args, **kwargs):
        trace.append(("checkpoints",))
        return real_restore(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_fsync_directory", sync)
        patch.setattr(task_backup.os, "replace", replace)
        patch.setattr(task_backup, "_reconcile_runner_checkpoints", reconcile)
        patch.setattr(task_backup, "_restore_runner_checkpoints", restore)
        assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    materialized = trace.index(("replace", state / "events.db"))
    assert trace[materialized + 1] == ("sync", state)
    assert materialized < trace.index(("checkpoints",))
    rolled_back = direction == "rollback"
    _assert_regular_canonical_events(
        state, inbox_path, ["snapshot", "later"] if rolled_back else ["snapshot"], [1, 2] if rolled_back else [1],
    )
    assert target.read_bytes() == target_before
    assert not (state / ".rollback").exists()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
@pytest.mark.parametrize("fault", ["wrong", "missing"])
@pytest.mark.parametrize("direction", ["forward", "rollback"])
def test_recovery_refuses_legacy_cleanup_alias_without_applicable_evidence(tmp_path, monkeypatch, direction, fault):
    from agentbus import task_backup
    from agentbus.restore_lock import DatabaseInconsistentError

    state, inbox_path, target = _legacy_terminal_alias(tmp_path, monkeypatch, direction)
    journal_path = state / "restore_journal.json"
    journal = json.loads(journal_path.read_text())
    key = "rollback_digests" if direction == "rollback" else "staged_digests"
    if fault == "missing":
        del journal[key]
    elif direction == "rollback":
        journal[key]["events.db"] = "0" * 64
    else:
        journal[key][0] = "0" * 64
    journal_path.write_text(json.dumps(journal))
    journal_before, target_before, inbox_before = journal_path.read_bytes(), target.read_bytes(), inbox_path.read_bytes()
    rollback_before = {name: (state / ".rollback" / name).read_bytes() for name in ("events.db", "inbox.db")}
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
    assert marker["reason"] == "invalid terminal database"
    assert (state / "events.db").is_symlink() and (state / "events.db").resolve() == target
    assert target.read_bytes() == target_before and inbox_path.read_bytes() == inbox_before
    assert journal_path.read_bytes() == journal_before
    assert {name: (state / ".rollback" / name).read_bytes() for name in rollback_before} == rollback_before
    assert not list(state.glob(".events.db.*"))


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
def test_interrupted_legacy_cleanup_materialization_retains_retryable_journal(tmp_path, monkeypatch):
    from agentbus import task_backup

    state, inbox_path, target = _legacy_terminal_alias(tmp_path, monkeypatch, "forward")
    journal_before = (state / "restore_journal.json").read_bytes()
    real_replace = task_backup.os.replace

    def replace(source, destination):
        if Path(destination) == state / "events.db":
            raise OSError("interrupted materialization")
        return real_replace(source, destination)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup.os, "replace", replace)
        with pytest.raises(OSError, match="interrupted materialization"):
            task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    assert (state / "restore_journal.json").read_bytes() == journal_before
    assert (state / "events.db").is_symlink() and (state / ".rollback").is_dir()
    assert not list(state.glob(".events.db.*"))
    assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    _assert_regular_canonical_events(state, inbox_path, ["snapshot"], [1])


@pytest.mark.skipif(os.name == "nt", reason="Windows restore is disabled")
def test_recovery_accepts_minimal_legacy_cleanup_journal_with_regular_events(tmp_path):
    from agentbus.task_backup import recover_interrupted_restore

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="kept", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(1, "codex", {"body": "kept"})
    state = tmp_path / ".agentbus"
    (state / "restore_journal.json").write_text(json.dumps(
        {"state": "CLEANUP", "keep_previous": False, "inbox_path": str(inbox_path)}))
    assert recover_interrupted_restore(tmp_path, inbox_path)
    _assert_regular_canonical_events(state, inbox_path, ["kept"], [1])

def test_recovery_rejects_external_journal_path(tmp_path):
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.task_backup import recover_interrupted_restore

    state = tmp_path / ".agentbus"
    state.mkdir()
    external = tmp_path.parent / (tmp_path.name + "-external.db")
    external.write_bytes(b"unchanged")
    (state / "restore_journal.json").write_text(json.dumps({"state": "INITIALIZED", "keep_previous": False, "inbox_path": str(external)}))
    try:
        with pytest.raises(DatabaseInconsistentError):
            recover_interrupted_restore(tmp_path)
        assert external.read_bytes() == b"unchanged"
    finally:
        external.unlink()


def test_restore_preflight_identity_and_unresolved_state(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        identity = tmp_path / ".agentbus" / "workspace_id"
        identity.write_text("12345678-1234-4234-8234-123456789abc\n")
        with TaskInbox(inbox_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    finally:
        store.close()
    kwargs = {"actor": "operator", "reason": "recovery"}
    assert _validate_restore_preflight(tmp_path, inbox_path, backup, **kwargs)[2]["workspace_id"] == "12345678-1234-4234-8234-123456789abc"
    retained = tmp_path / ".agentbus" / ".rollback"
    retained.mkdir()
    (retained / "events.db").write_bytes(b"retained")
    with pytest.raises(ValueError, match="move or archive"):
        _validate_restore_preflight(tmp_path, inbox_path, backup, **kwargs)
    assert (retained / "events.db").read_bytes() == b"retained"
    (retained / "events.db").unlink()
    retained.rmdir()
    identity.write_text("other\n")
    with pytest.raises(ValueError, match="identity"):
        _validate_restore_preflight(tmp_path, inbox_path, backup, **kwargs)
    _validate_restore_preflight(tmp_path, inbox_path, backup, allow_cross_workspace_restore=True, **kwargs)
    identity.unlink()
    with pytest.raises(ValueError, match="identity"):
        _validate_restore_preflight(tmp_path, inbox_path, backup, **kwargs)
    journal = tmp_path / ".agentbus" / "restore_journal.json"
    journal.write_text("{}")
    with pytest.raises(ValueError, match="unresolved"):
        _validate_restore_preflight(tmp_path, inbox_path, backup, allow_cross_workspace_restore=True, **kwargs)
    journal.unlink()
    with pytest.raises(ValueError, match="distinct"):
        _validate_restore_preflight(tmp_path, tmp_path / ".agentbus" / "events.db", backup, **kwargs)


@pytest.mark.parametrize("quarantine", [False, True])
def test_restore_staging_invalidates_claims_and_audits(tmp_path, quarantine):
    path = tmp_path / "staged.db"
    with TaskInbox(path) as inbox:
        claimed = inbox.enqueue(1, "codex", {"body": "claimed"})
        ready = inbox.enqueue(2, "codex", {"body": "ready"})
        claim = inbox.claim("codex", "worker", now_ms=100)
        assert claim is not None and claim.task_id == claimed
        fence = claim.fence
    _prepare_restored_inbox(path, actor="operator", reason="recovery",
                            snapshot_timestamp="2026-11-05T00:00:00Z", quarantine_active=quarantine)
    with closing(sqlite3.connect(path)) as conn:
        rows = conn.execute("SELECT task_id,status,owner,lease_until_ms,fence FROM task_inbox ORDER BY task_id").fetchall()
        assert rows == [(claimed, "QUARANTINE" if quarantine else "READY", None, None, fence + 1),
                        (ready, "QUARANTINE" if quarantine else "READY", None, None, int(quarantine))]
        actor, detail = conn.execute("SELECT actor,detail_json FROM task_audit WHERE operation='restore'").fetchone()
        assert actor == "operator"
        assert json.loads(detail) == {"reason": "recovery", "snapshot_timestamp": "2026-11-05T00:00:00Z", "quarantine_active": quarantine}
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("DELETE FROM task_audit WHERE operation='restore'")


def test_restore_staging_discards_copy_when_audit_insert_fails(tmp_path):
    path = tmp_path / "staged.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        inbox.claim("codex", "worker", now_ms=100)
        inbox._conn.execute("CREATE TRIGGER deny_restore BEFORE INSERT ON task_audit WHEN NEW.operation='restore' BEGIN SELECT RAISE(ABORT,'denied'); END")
    with pytest.raises(sqlite3.IntegrityError, match="denied"):
        _prepare_restored_inbox(path, actor="operator", reason="recovery", snapshot_timestamp="now")
    assert not any(path.with_name(path.name + suffix).exists()
                   for suffix in ("", "-wal", "-shm", "-journal"))


def test_snapshot_manifest_and_existing_destination(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "work"})
        out = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        manifest = json.loads((out / "manifest.json").read_text())
        assert validate_paired_backup(out) == manifest
        for name in ("events.db", "inbox.db"):
            path = out / (name + ".bak")
            assert hashlib.sha256(path.read_bytes()).hexdigest() == manifest["checksums"][name]
            with closing(sqlite3.connect(path)) as conn:
                assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
                assert conn.execute("PRAGMA user_version").fetchone()[0] == manifest["schema_version"][name]
        assert manifest["watermarks"]["latest_inbox_task_id"] == 1
        with pytest.raises(ValueError, match="already exists"):
            backup_paired_databases(store.db_path, inbox_path, out)
        manifest["schema_version"]["inbox.db"] += 1
        (out / "manifest.json").write_text(json.dumps(manifest))
        with pytest.raises(ValueError, match="schema version mismatch"):
            validate_paired_backup(out)
        manifest["schema_version"]["inbox.db"] -= 1
        (out / "manifest.json").write_text(json.dumps(manifest))
        with (out / "inbox.db.bak").open("ab") as stream:
            stream.write(b"corruption")
        with pytest.raises(ValueError, match="checksum mismatch"):
            validate_paired_backup(out)
    finally:
        store.close()


def test_recombined_backups_rejected_even_with_updated_checksum(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(inbox_path):
            pass
        first = backup_paired_databases(store.db_path, inbox_path, tmp_path / "first")
        second = backup_paired_databases(store.db_path, inbox_path, tmp_path / "second")
        (first / "inbox.db.bak").write_bytes((second / "inbox.db.bak").read_bytes())
        manifest = json.loads((first / "manifest.json").read_text())
        manifest["checksums"]["inbox.db"] = hashlib.sha256((first / "inbox.db.bak").read_bytes()).hexdigest()
        (first / "manifest.json").write_text(json.dumps(manifest))
        with pytest.raises(ValueError, match="snapshot generation mismatch"):
            validate_paired_backup(first)
    finally:
        store.close()


def test_backup_rejects_inbox_ahead_of_events(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "work"})
        with pytest.raises(ValueError, match="causal generation mismatch"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
    finally:
        store.close()


def test_checkpoint_watermark_allows_pruned_events_and_records_workspace(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._set_meta("checkpoint_event_id", "10")
        store._conn.commit()
        (tmp_path / ".agentbus" / "workspace_id").write_text("12345678-1234-4234-8234-123456789abc\n")
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(10, "codex", {"body": "pruned"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        manifest = validate_paired_backup(backup)
        assert manifest["store_epochs"]["events"]["checkpoint_event_id"] == 10
        assert manifest["workspace_id"] == "12345678-1234-4234-8234-123456789abc"
    finally:
        store.close()


@pytest.mark.parametrize("state", ["PENDING", "DELIVERED"])
def test_backup_rejects_outbox_ahead_of_known_events(tmp_path, state):
    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._conn.execute(
            "INSERT INTO inbox_outbox(event_id, recipient, envelope_json, envelope_digest, state) VALUES(?, ?, ?, ?, ?)",
            (10, "codex", None if state == "DELIVERED" else "{}", "digest" if state == "DELIVERED" else None, state),
        )
        store._conn.commit()
        with TaskInbox(inbox_path):
            pass
        with pytest.raises(ValueError, match="causal generation mismatch"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
    finally:
        store.close()


def test_stage_rollback_pair_preserves_live_data_and_refuses_existing_artifacts(tmp_path):
    from agentbus.task_backup import _stage_rollback_pair

    state = tmp_path / "state"
    state.mkdir()
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    for path, value in ((events, "event"), (inbox, "task")):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker (value TEXT)")
            conn.execute("INSERT INTO marker VALUES (?)", (value,))
            conn.commit()
    rollback = _stage_rollback_pair(state, events, inbox)
    for name, value in (("events.db", "event"), ("inbox.db", "task")):
        with closing(sqlite3.connect(rollback / name)) as conn:
            assert conn.execute("SELECT value FROM marker").fetchone() == (value,)
    with pytest.raises(ValueError, match="artifacts already exist"):
        _stage_rollback_pair(state, events, inbox)
    assert events.exists() and inbox.exists()


def test_stage_rollback_pair_interrupted_copy_leaves_live_pair_untouched(tmp_path, monkeypatch):
    import shutil

    from agentbus.task_backup import _stage_rollback_pair

    state = tmp_path / "state"
    state.mkdir()
    events, inbox = tmp_path / "events", tmp_path / "inbox"
    for path in (events, inbox):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker (value TEXT)")
    before = (events.read_bytes(), inbox.read_bytes())
    copy = shutil.copyfileobj
    calls = 0

    def interrupt_second(source, target):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("interrupted")
        copy(source, target)

    monkeypatch.setattr(shutil, "copyfileobj", interrupt_second)
    with pytest.raises(OSError, match="interrupted"):
        _stage_rollback_pair(state, events, inbox)
    assert (events.read_bytes(), inbox.read_bytes()) == before
    assert (state / ".rollback.staging").is_dir()
    assert not (state / ".rollback").exists()


def test_rollback_pair_can_retry_after_crash_between_replacements(tmp_path, monkeypatch):
    import os

    from agentbus.task_backup import _digest, _restore_rollback_pair

    def database(path, value):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker (value TEXT)")
            conn.execute("INSERT INTO marker VALUES (?)", (value,))
            conn.commit()

    events, inbox, old_events, old_inbox = (tmp_path / name for name in
                                            ("events", "inbox", "old-events", "old-inbox"))
    for path, value in ((events, "new-events"), (inbox, "new-inbox"),
                        (old_events, "old-events"), (old_inbox, "old-inbox")):
        database(path, value)
    digests = {"events.db": _digest(old_events), "inbox.db": _digest(old_inbox)}
    replace = os.replace
    calls = 0

    def crash_second(source, target):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("simulated crash")
        replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", crash_second)
        with pytest.raises(OSError, match="simulated crash"):
            _restore_rollback_pair(events, inbox, old_events, old_inbox, digests=digests)
    assert old_events.exists() and old_inbox.exists()
    _restore_rollback_pair(events, inbox, old_events, old_inbox, digests=digests)
    for path, expected in ((events, "old-events"), (inbox, "old-inbox")):
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute("SELECT value FROM marker").fetchone() == (expected,)


def test_rollback_pair_checks_both_sources_before_replacement(tmp_path):
    from agentbus.task_backup import _digest, _restore_rollback_pair

    events, inbox, old_events, old_inbox = (tmp_path / name for name in
                                            ("events", "inbox", "old-events", "old-inbox"))
    for path in (events, inbox, old_events):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker (value TEXT)")
    old_inbox.write_bytes(b"corrupt")
    before = (events.read_bytes(), inbox.read_bytes())
    with pytest.raises(sqlite3.DatabaseError):
        _restore_rollback_pair(events, inbox, old_events, old_inbox,
                               digests={"events.db": _digest(old_events), "inbox.db": _digest(old_inbox)})
    assert (events.read_bytes(), inbox.read_bytes()) == before


def test_restore_journal_transition_is_atomic_and_preserves_old_record(tmp_path, monkeypatch):
    import os

    from agentbus.task_backup import _advance_restore_journal, _write_restore_journal

    journal = {"state": "SWAPPED", "inbox": "/external/inbox.db"}
    _write_restore_journal(tmp_path, journal)
    path = tmp_path / "restore_journal.json"
    assert json.loads(path.read_text()) == journal
    with monkeypatch.context() as patch:
        def interrupted(*args):
            raise OSError("interrupted before replace")
        patch.setattr(os, "replace", interrupted)
        with pytest.raises(OSError, match="interrupted"):
            _advance_restore_journal(tmp_path, journal, "CLEANUP")
    assert json.loads(path.read_text()) == journal
    assert list(tmp_path.glob(".restore-journal-*")) == []
    updated = _advance_restore_journal(tmp_path, journal, "CLEANUP")
    assert journal["state"] == "SWAPPED"
    assert json.loads(path.read_text()) == updated
    with pytest.raises(ValueError, match="transition"):
        _advance_restore_journal(tmp_path, updated, "SWAPPING")


def test_restore_journal_supports_recovery_commit_only_after_rollback_is_durable(tmp_path):
    from agentbus.task_backup import _advance_restore_journal, _write_restore_journal

    journal = {"state": "ROLLBACK_STAGING"}
    _write_restore_journal(tmp_path, journal)
    with pytest.raises(ValueError, match="transition"):
        _advance_restore_journal(tmp_path, journal, "CLEANUP")
    journal = _advance_restore_journal(tmp_path, journal, "ROLLBACK_DURABLE")
    journal = _advance_restore_journal(tmp_path, journal, "CLEANUP")
    assert json.loads((tmp_path / "restore_journal.json").read_text())["state"] == "CLEANUP"


@pytest.mark.parametrize("keep_previous", [True, False])
def test_terminal_cleanup_honors_retention_and_removes_staging(tmp_path, keep_previous):
    from agentbus.task_backup import _cleanup_restore_artifacts, _write_restore_journal

    rollback = tmp_path / ".rollback"
    rollback.mkdir()
    (rollback / "events.db").write_bytes(b"previous events")
    (rollback / "inbox.db").write_bytes(b"previous inbox")
    staging = tmp_path / ".rollback.staging"
    staging.mkdir()
    staged = tmp_path / ".events.db.staged_rst"
    staged.write_bytes(b"staged")
    journal = {"state": "CLEANUP", "keep_previous": keep_previous}
    _write_restore_journal(tmp_path, journal)
    _cleanup_restore_artifacts(tmp_path, journal, (staged,))
    assert not staged.exists() and not staging.exists()
    assert not (tmp_path / "restore_journal.json").exists()
    assert rollback.exists() == keep_previous
    if keep_previous:
        assert (rollback / "events.db").read_bytes() == b"previous events"
        assert (rollback / "inbox.db").read_bytes() == b"previous inbox"


def test_terminal_cleanup_retains_journal_on_removal_error(tmp_path, monkeypatch):
    import shutil

    from agentbus.task_backup import _cleanup_restore_artifacts, _write_restore_journal

    (tmp_path / ".rollback").mkdir()
    journal = {"state": "CLEANUP", "keep_previous": False}
    _write_restore_journal(tmp_path, journal)
    original = shutil.rmtree

    def interrupted(path):
        raise OSError("cleanup interrupted")

    monkeypatch.setattr(shutil, "rmtree", interrupted)
    with pytest.raises(OSError, match="cleanup interrupted"):
        _cleanup_restore_artifacts(tmp_path, journal)
    assert json.loads((tmp_path / "restore_journal.json").read_text()) == journal
    monkeypatch.setattr(shutil, "rmtree", original)
    _cleanup_restore_artifacts(tmp_path, journal)
    assert not (tmp_path / "restore_journal.json").exists()


def test_terminal_cleanup_requires_explicit_retention_flag(tmp_path):
    from agentbus.task_backup import _cleanup_restore_artifacts

    with pytest.raises(ValueError, match="invalid terminal"):
        _cleanup_restore_artifacts(tmp_path, {"state": "CLEANUP"})


def test_cleanup_syncs_visible_terminal_journal_before_removing_rollback(tmp_path, monkeypatch):
    from agentbus import task_backup

    state = tmp_path / ".agentbus"
    state.mkdir()
    events, inbox = state / "events.db", tmp_path / "inbox.db"
    for path in (events, inbox):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker(value)")
    rollback = state / ".rollback"
    rollback.mkdir()
    (rollback / "retained").write_bytes(b"rollback data")
    journal = {"state": "SWAPPING", "recovering_rollback": True,
               "keep_previous": False, "inbox_path": str(inbox)}
    task_backup._write_restore_journal(state, journal)
    sync = task_backup._fsync_directory

    def interrupted(path):
        raise OSError("directory sync interrupted")

    # Model a visible CLEANUP rename whose directory sync did not complete.
    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_fsync_directory", interrupted)
        with pytest.raises(OSError, match="directory sync interrupted"):
            task_backup._advance_restore_journal(state, journal, "CLEANUP")
        with pytest.raises(OSError, match="directory sync interrupted"):
            task_backup._cleanup_restore_artifacts(
                state, json.loads((state / "restore_journal.json").read_text()),
            )
    assert (rollback / "retained").read_bytes() == b"rollback data"
    assert json.loads((state / "restore_journal.json").read_text())["state"] == "CLEANUP"
    trace = []
    remove = task_backup.shutil.rmtree

    def synced(path):
        trace.append(("sync", path))
        sync(path)

    def removed(path):
        trace.append(("remove", path))
        remove(path)

    monkeypatch.setattr(task_backup, "_fsync_directory", synced)
    monkeypatch.setattr(task_backup.shutil, "rmtree", removed)
    assert task_backup.recover_interrupted_restore(tmp_path, inbox)
    assert trace.index(("sync", state)) < trace.index(("remove", rollback))
    assert not rollback.exists()
    assert not task_backup.recover_interrupted_restore(tmp_path, inbox)


@pytest.mark.parametrize("phase", [[], {}, None, 1, True])
def test_non_string_restore_journal_state_requires_manual_intervention(tmp_path, phase):
    from agentbus import task_backup
    from agentbus.restore_lock import DatabaseInconsistentError

    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "restore_journal.json").write_text(json.dumps({
        "state": phase, "keep_previous": False, "inbox_path": str(tmp_path / "inbox.db"),
    }))
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path)
    marker = state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION"
    assert json.loads(marker.read_text())["reason"] == "invalid restore journal"
    assert not (state / "events.db").exists()
    assert not (tmp_path / "inbox.db").exists()
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        task_backup.recover_interrupted_restore(tmp_path)


@pytest.mark.parametrize("state", ["INITIALIZED", "ROLLBACK_STAGING"])
def test_early_abort_removes_staging_and_post_rename_rollback(tmp_path, state):
    from agentbus.task_backup import _abort_early_restore, _write_restore_journal

    events, inbox = tmp_path / "events.db", tmp_path / "inbox.db"
    for path in (events, inbox):
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("CREATE TABLE marker(value TEXT)")
    for name in (".rollback.staging", ".rollback"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "partial").write_bytes(b"data")
    journal = {"state": state, "keep_previous": True}
    _write_restore_journal(tmp_path, journal)
    _abort_early_restore(tmp_path, journal, events, inbox)
    assert events.exists() and inbox.exists()
    assert not (tmp_path / ".rollback.staging").exists()
    assert not (tmp_path / ".rollback").exists()
    assert not (tmp_path / "restore_journal.json").exists()


def test_early_abort_retains_evidence_if_live_pair_is_corrupt(tmp_path):
    from agentbus.task_backup import _abort_early_restore, _write_restore_journal

    events, inbox = tmp_path / "events.db", tmp_path / "inbox.db"
    with closing(sqlite3.connect(events)) as conn:
        conn.execute("CREATE TABLE marker(value TEXT)")
    inbox.write_bytes(b"corrupt")
    rollback = tmp_path / ".rollback"
    rollback.mkdir()
    journal = {"state": "ROLLBACK_STAGING", "keep_previous": False}
    _write_restore_journal(tmp_path, journal)
    with pytest.raises(sqlite3.DatabaseError):
        _abort_early_restore(tmp_path, journal, events, inbox)
    assert rollback.exists() and (tmp_path / "restore_journal.json").exists()


@pytest.mark.parametrize("interrupt", [False, True])
def test_paired_restore_and_interrupted_swap_recovery(tmp_path, monkeypatch, interrupt):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        (tmp_path / ".agentbus" / "workspace_id").write_text("12345678-1234-4234-8234-123456789abc\n")
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(2, "codex", {"body": "new"})
    if interrupt:
        real_replace = task_backup.os.replace

        def stop_during_swap(source, target):
            if str(source).endswith(".inbox.db.staged_rst"):
                raise OSError("simulated interruption")
            return real_replace(source, target)

        monkeypatch.setattr(task_backup.os, "replace", stop_during_swap)
        with pytest.raises(OSError, match="simulated"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
        monkeypatch.setattr(task_backup.os, "replace", real_replace)
        assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    else:
        task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test", keep_previous=True)
        assert (tmp_path / ".agentbus" / ".rollback" / "inbox.db").exists()
    with closing(sqlite3.connect(inbox_path)) as conn:
        assert conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == (2 if interrupt else 1)
        assert conn.execute("SELECT count(*) FROM task_audit WHERE operation='restore'").fetchone()[0] == (0 if interrupt else 1)
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as conn:
        assert conn.execute("SELECT topic FROM events ORDER BY event_id").fetchall() == (
            [("test",), ("later",)] if interrupt else [("test",)]
        )
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


def test_recovery_infers_external_inbox_and_preserves_caller_lock(tmp_path):
    from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock
    from agentbus.task_backup import _write_restore_journal, recover_interrupted_restore

    inbox_path = tmp_path / "outside" / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)):
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
    state = tmp_path / ".agentbus"
    _write_restore_journal(state, {"state": "INITIALIZED", "inbox_path": str(inbox_path), "keep_previous": False})
    journal = state / "restore_journal.json"
    original = journal.read_bytes()
    wrong_inbox = tmp_path / "wrong.db"
    with pytest.raises(ValueError, match="inbox path mismatch with restore journal"):
        TaskInbox(wrong_inbox, workspace=tmp_path)
    assert not wrong_inbox.exists()
    assert journal.read_bytes() == original
    fd = acquire_exclusive_restore_lock(tmp_path)
    try:
        with pytest.raises(ValueError, match="inbox path mismatch"):
            recover_interrupted_restore(tmp_path, wrong_inbox, lock_fd=fd)
        assert recover_interrupted_restore(tmp_path, lock_fd=fd)
        os.fstat(fd)
    finally:
        release_restore_lock(fd)


@pytest.mark.parametrize("sync_error", [None, "events", "inbox"])
def test_forward_recovery_syncs_both_target_directories_before_swapped(tmp_path, monkeypatch, sync_error):
    from agentbus import task_backup

    inbox_path = tmp_path / "separate" / "inbox.db"
    state = tmp_path / ".agentbus"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="snapshot", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(2, "codex", {"body": "later"})
    real_sync, real_replace = task_backup._fsync_directory, os.replace
    swapped_inbox = False

    def replace(source, target):
        nonlocal swapped_inbox
        real_replace(source, target)
        if target == inbox_path:
            swapped_inbox = True

    def interrupt(directory):
        if swapped_inbox:
            raise OSError("interrupted after both replacements")
        real_sync(directory)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup.os, "replace", replace)
        patch.setattr(task_backup, "_fsync_directory", interrupt)
        with pytest.raises(OSError, match="after both replacements"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="operator", reason="test")
    journal_path = state / "restore_journal.json"
    journal = json.loads(journal_path.read_text())
    assert journal["state"] == "SWAPPING"
    assert [task_backup._digest(path) for path in (state / "events.db", inbox_path)] == journal["staged_digests"]
    with closing(sqlite3.connect(inbox_path)) as connection:
        assert connection.execute("SELECT event_id FROM task_inbox").fetchall() == [(1,)]
    trace = []
    real_advance = task_backup._advance_restore_journal
    failed_directory = {"events": state, "inbox": inbox_path.parent}.get(sync_error)

    def sync(directory):
        trace.append(("sync", directory))
        if directory == failed_directory:
            raise OSError("target directory sync error")
        real_sync(directory)

    def advance(directory, record, phase):
        if phase == "SWAPPED":
            assert trace == [("sync", state), ("sync", inbox_path.parent)]
        trace.append(("phase", phase))
        return real_advance(directory, record, phase)

    with monkeypatch.context() as patch:
        patch.setattr(task_backup, "_fsync_directory", sync)
        patch.setattr(task_backup, "_advance_restore_journal", advance)
        if sync_error:
            with pytest.raises(OSError, match="target directory sync error"):
                task_backup.recover_interrupted_restore(tmp_path)
            assert json.loads(journal_path.read_text()) == journal
            assert (state / ".rollback" / "events.db").exists()
            assert (state / ".rollback" / "inbox.db").exists()
            assert not any(kind == "phase" for kind, _ in trace)
        else:
            assert task_backup.recover_interrupted_restore(tmp_path)
    if sync_error:
        assert task_backup.recover_interrupted_restore(tmp_path)
    assert not journal_path.exists()
    assert not (state / ".rollback").exists()
    with closing(sqlite3.connect(state / "events.db")) as connection:
        assert connection.execute("SELECT topic FROM events ORDER BY event_id").fetchall() == [("snapshot",)]
    with TaskInbox(inbox_path) as inbox:
        assert [row["event_id"] for row in inbox.list_tasks()] == [1]
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='restore'").fetchone()[0] == 1


def test_missing_rollback_creates_durable_marker_and_blocks_both_stores(tmp_path):
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.task_backup import _write_restore_journal

    inbox_path = tmp_path / "external.db"
    with closing(EventStore(tmp_path, auto_prune=False)):
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
    state = tmp_path / ".agentbus"
    _write_restore_journal(state, {"state": "ROLLBACK_DURABLE", "inbox_path": str(inbox_path), "keep_previous": False})
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        EventStore(tmp_path)
    marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
    assert marker["journal"]["state"] == "ROLLBACK_DURABLE"
    assert marker["errors"] and marker["timestamp"]
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        TaskInbox(inbox_path, workspace=tmp_path)


def test_backup_pins_pair_and_allows_writes_during_copy(tmp_path, monkeypatch):
    import agentbus.task_backup as backup_module
    from agentbus.restore_lock import acquire_exclusive_restore_lock

    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    store.publish(topic="before", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(1, "codex", {"body": "before"})
    db_path = store.db_path
    concurrent_event_write = os.name == "posix" and store._journal_mode == "WAL"
    store.close()
    original_connect = backup_module._connect
    copied = False

    class Reader:
        def __init__(self, connection):
            self.connection = connection

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def backup(self, target):
            nonlocal copied
            if not copied:
                copied = True
                with pytest.raises(OSError):
                    acquire_exclusive_restore_lock(tmp_path)
                with TaskInbox(inbox_path) as writer:
                    writer.enqueue(2, "codex", {"body": "after"})
                if concurrent_event_write:
                    with closing(EventStore(tmp_path, auto_prune=False)) as writer:
                        writer.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
            self.connection.backup(target)

    def connect(path, *, readonly=False):
        conn = original_connect(path, readonly=readonly)
        return Reader(conn) if readonly else conn

    monkeypatch.setattr(backup_module, "_connect", connect)
    snapshot = backup_paired_databases(db_path, inbox_path, tmp_path / "backup")
    validate_paired_backup(snapshot)
    assert copied
    with closing(sqlite3.connect(snapshot / "inbox.db.bak")) as conn:
        assert conn.execute("SELECT event_id FROM task_inbox").fetchall() == [(1,)]
    if concurrent_event_write:
        with closing(sqlite3.connect(snapshot / "events.db.bak")) as conn:
            assert conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
    with TaskInbox(inbox_path) as inbox:
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 2


def test_recovery_completes_swap_after_both_replacements(tmp_path, monkeypatch):
    from agentbus import task_backup

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        (tmp_path / ".agentbus" / "workspace_id").write_text("12345678-1234-4234-8234-123456789abc\n")
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="later", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(2, "codex", {"body": "later"})
    advance = task_backup._advance_restore_journal

    def interrupt(state, journal, new_state):
        if new_state == "SWAPPED":
            raise OSError("interrupted after swap")
        return advance(state, journal, new_state)

    monkeypatch.setattr(task_backup, "_advance_restore_journal", interrupt)
    with pytest.raises(OSError, match="interrupted after swap"):
        task_backup.restore_paired_databases(
            tmp_path, inbox_path, backup, actor="operator", reason="test", keep_previous=True
        )
    monkeypatch.setattr(task_backup, "_advance_restore_journal", advance)
    assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    with closing(sqlite3.connect(inbox_path)) as conn:
        assert conn.execute("SELECT event_id FROM task_inbox").fetchall() == [(1,)]
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as conn:
        assert conn.execute("SELECT topic FROM events ORDER BY event_id").fetchall() == [("test",)]
    assert (tmp_path / ".agentbus" / ".rollback" / "inbox.db").exists()
    assert not (tmp_path / ".agentbus" / "restore_journal.json").exists()


def test_paired_backup_refuses_rollback_journals(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path) as inbox:
            inbox.enqueue(1, "codex", {"body": "snapshot"})
        with closing(sqlite3.connect(inbox_path)) as conn:
            assert conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        with pytest.raises(ValueError, match="requires WAL"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
        assert store._conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert store._conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
        with closing(sqlite3.connect(inbox_path)) as inbox:
            assert inbox.execute("SELECT COUNT(*) FROM task_inbox").fetchone()[0] == 1


@pytest.mark.skipif(os.name != "posix", reason="POSIX advisory locks permit SQLite data in the lock inode")
@pytest.mark.parametrize("alias", ["direct", "symlink", "hardlink"])
def test_restore_rejects_lock_destination_before_touching_live_pair(tmp_path, alias):
    from agentbus.task_backup import restore_paired_databases

    lock = tmp_path / ".agentbus" / "restore.lock"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        # This was a valid custom inbox path before restore preflight rejected it.
        with TaskInbox(lock, workspace=tmp_path):
            pass
        snapshot = backup_paired_databases(store.db_path, lock, tmp_path / "backup")
    target = lock
    if alias != "direct":
        target = tmp_path / "alias.db"
        if alias == "symlink":
            _symlink_or_skip(target, lock)
        else:
            os.link(lock, target)
    events = tmp_path / ".agentbus" / "events.db"
    before = [p.read_bytes() for p in (events, lock)]
    with pytest.raises(ValueError, match="restore lock"):
        restore_paired_databases(tmp_path, target, snapshot, actor="op", reason="test")
    assert [p.read_bytes() for p in (events, lock)] == before
    assert not (lock.parent / "restore_journal.json").exists()
    assert not (lock.parent / ".rollback").exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX advisory locks permit SQLite data in the lock inode")
@pytest.mark.parametrize("alias", ["direct", "symlink", "hardlink"])
def test_recovery_rejects_lock_destination_without_replacing_its_inode(tmp_path, alias):
    from agentbus.restore_lock import DatabaseInconsistentError
    from agentbus.task_backup import recover_interrupted_restore, _stage_rollback_pair

    state = tmp_path / ".agentbus"
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    lock = state / "restore.lock"
    with TaskInbox(lock, workspace=tmp_path):
        pass
    _stage_rollback_pair(state, state / "events.db", lock)
    target = lock
    if alias != "direct":
        target = tmp_path / "alias.db"
        if alias == "symlink":
            _symlink_or_skip(target, lock)
        else:
            os.link(lock, target)
    inode = lock.stat().st_ino
    (state / "restore_journal.json").write_text(json.dumps({
        "state": "SWAPPING", "inbox_path": str(target), "keep_previous": False,
    }))
    with pytest.raises(DatabaseInconsistentError, match="manual intervention"):
        recover_interrupted_restore(tmp_path)
    assert lock.stat().st_ino == inode
    marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
    assert "restore lock" in str(marker)
    assert (state / "restore_journal.json").exists()


@pytest.mark.parametrize("inbox_committed", [False, True])
def test_restore_keeps_pending_destination_and_committed_task_identity(tmp_path, inbox_committed):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_backup import restore_paired_databases
    from agentbus.task_outbox import route_pending, _bind_delivery_destination

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    original = tmp_path / "original.db"
    other = tmp_path / "other.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                              payload={"from": "agy", "to": "codex", "summary": "restore binding"},
                              skip_rbac=True, skip_intercept=True)[0]
        with TaskInbox(original):
            pass
        with TaskInbox(other):
            pass
        if inbox_committed:
            store._conn.execute("CREATE TRIGGER stop_ack BEFORE UPDATE OF state ON inbox_outbox "
                                "WHEN NEW.state='DELIVERED' BEGIN SELECT RAISE(ABORT,'stop ack'); END")
            store._conn.commit()
            with pytest.raises(sqlite3.IntegrityError, match="stop ack"):
                route_pending(store._conn, original, workspace=tmp_path)
            store._conn.execute("DROP TRIGGER stop_ack")
            store._conn.commit()
            with TaskInbox(original) as inbox:
                claim = inbox.claim("codex", "worker")
                assert inbox.complete(claim)
                original_task = inbox.task_details(claim.task_id)
        else:
            _bind_delivery_destination(store._conn, event.event_id, "codex", original.resolve())
        snapshot = backup_paired_databases(store.db_path, original, tmp_path / "backup")
    events = tmp_path / ".agentbus" / "events.db"
    before = [p.read_bytes() for p in (events, original, other)]
    with pytest.raises(ValueError, match="snapshot.*bound.*different inbox"):
        restore_paired_databases(tmp_path, other, snapshot, actor="op", reason="wrong target")
    assert [p.read_bytes() for p in (events, original, other)] == before
    assert not (events.parent / "restore_journal.json").exists()
    restore_paired_databases(tmp_path, original, snapshot, actor="op", reason="same target")
    with closing(open_source_connection(tmp_path)) as source:
        assert source.execute("SELECT inbox_path FROM inbox_outbox_destinations").fetchone() == (str(original),)
        assert route_pending(source, original, workspace=tmp_path) == 1
    with TaskInbox(original) as inbox:
        details = inbox.task_details(1)
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 1
        if inbox_committed:
            assert details["status"] == "DONE"
            assert details["task_id"] == original_task["task_id"]
            assert details["envelope"] == original_task["envelope"]
            assert inbox.claim("codex", "another") is None


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
def test_restore_preserves_live_sequence_and_replay_state(tmp_path):
    from agentbus.task_backup import restore_paired_databases

    store = EventStore(tmp_path, auto_prune=False)
    inbox_path = tmp_path / "inbox.db"
    store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
    with TaskInbox(inbox_path) as inbox:
        inbox.enqueue(1, "codex", {"snapshot": True})
    (tmp_path / ".agentbus" / "workspace_id").write_text("12345678-1234-4234-8234-123456789abc\n")
    snapshot = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    with TaskInbox(inbox_path) as inbox:
        live_id = inbox.enqueue(1, "agy", {"live": True})
    store._conn.execute("INSERT INTO identity_nonces VALUES ('key', 'nonce', '2026-01-01', NULL)")
    store._conn.execute("INSERT INTO identity_key_high_water VALUES ('key', '2026-01-01')")
    store._conn.execute("INSERT INTO events(topic, producer_id, timestamp, schema_version, payload) VALUES ('t', 'p', '2026', '1', '{}')")
    high = store._conn.execute("SELECT MAX(event_id) FROM events").fetchone()[0]
    store._conn.execute("DELETE FROM events")
    store._conn.commit()
    store.close()
    restore_paired_databases(tmp_path, inbox_path, snapshot, actor="op", reason="test")
    with TaskInbox(inbox_path) as inbox:
        assert inbox.enqueue(1, "pi", {"after": True}) > live_id
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as conn:
        assert conn.execute("SELECT nonce FROM identity_nonces WHERE key_id='key'").fetchone() == ("nonce",)
        assert conn.execute("SELECT max_timestamp FROM identity_key_high_water WHERE key_id='key'").fetchone() == ("2026-01-01",)
        cursor = conn.execute("INSERT INTO events(topic, producer_id, timestamp, schema_version, payload) VALUES ('t', 'p', '2026', '1', '{}')")
        assert cursor.lastrowid > high


def test_workspace_id_is_bootstrapped_and_used_for_same_workspace_restore(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity

    inbox_path = tmp_path / ".agentbus" / "task_inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        workspace_id = (tmp_path / ".agentbus" / "workspace_id").read_text().strip()
        assert workspace_id
        assert bootstrap_workspace_identity(tmp_path).workspace_id == workspace_id
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert json.loads((backup / "manifest.json").read_text())["workspace_id"] == workspace_id
        _validate_restore_preflight(tmp_path, inbox_path, backup, actor="operator", reason="test", allow_cross_workspace_restore=False)


def test_backup_rejects_mixed_pending_outbox_ahead_of_events(tmp_path):
    store = EventStore(tmp_path, auto_prune=False)
    try:
        install_capture(store._conn, [("codex", "agy")])
        store._set_meta("checkpoint_event_id", "1")
        for event_id in (1, 10):
            store._conn.execute(
                "INSERT INTO inbox_outbox(event_id, recipient, envelope_json, state) VALUES(?, ?, ?, ?)",
                (event_id, "codex", "{}", "PENDING"),
            )
        store._conn.commit()
        inbox_path = tmp_path / "inbox.db"
        with TaskInbox(inbox_path):
            pass
        with pytest.raises(ValueError, match="causal generation mismatch"):
            backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
        assert not (tmp_path / "backup").exists()
    finally:
        store.close()


@pytest.mark.skipif(os.name == "nt", reason="Windows restore remains disabled")
@pytest.mark.parametrize("role", ["events", "inbox"])
def test_swapped_recovery_rejects_changed_database_before_reconciliation(tmp_path, monkeypatch, role):
    from agentbus import task_backup
    from agentbus.restore_lock import DatabaseInconsistentError

    inbox_path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        store.publish(topic="test", producer_id="codex", schema_version="1.0", payload={}, skip_rbac=True)
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
        backup = backup_paired_databases(store.db_path, inbox_path, tmp_path / "backup")
    with monkeypatch.context() as patch:
        def interrupted(*args):
            raise OSError("interrupted before reconciliation")
        patch.setattr(task_backup, "_reconcile_runner_checkpoints", interrupted)
        with pytest.raises(OSError, match="before reconciliation"):
            task_backup.restore_paired_databases(tmp_path, inbox_path, backup, actor="op", reason="test")
    state = tmp_path / ".agentbus"
    assert json.loads((state / "restore_journal.json").read_text())["state"] == "SWAPPED"
    target = state / "events.db" if role == "events" else inbox_path
    with closing(sqlite3.connect(target)) as connection:
        connection.execute("CREATE TABLE changed_after_swap (id INTEGER)")
        connection.commit()
    called = []
    monkeypatch.setattr(task_backup, "_reconcile_runner_checkpoints", lambda *args: called.append(True))
    with pytest.raises(DatabaseInconsistentError):
        task_backup.recover_interrupted_restore(tmp_path, inbox_path)
    assert not called
    assert (state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").exists()


def test_restore_reconciles_erased_wait_resumes(tmp_path):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.store import EventStore

    with EventStore(tmp_path) as events:
        event, _ = events.publish(topic="okf/handoff", producer_id="alice", schema_version="1.0", payload={"from": "alice", "to": "bob", "summary": "test"})
    waits = WaitStore(tmp_path)
    for name, resume_id in (("survives", event.event_id), ("erased", event.event_id + 10)):
        wait = waits.create(runner_id="runner", producer_id="bob", chain_key="1", origin_event_id=event.event_id,
                            predicate=WaitPredicate(), wait_id=name, scan_from_event_id=event.event_id + 10)
        wait.status = "fulfilled"
        wait.resume_event_id = resume_id
        wait.resume_published = wait.intake_delivered = True
        waits.save(wait)
    waits.set_cursor(event.event_id + 10)
    task_backup._reconcile_runner_checkpoints(tmp_path, {})
    # The surviving event is ordinary work, not this wait's resume.
    assert waits.load("survives").status == "pending"
    recovered = waits.load("erased")
    assert recovered.status == "pending"
    assert recovered.resume_event_id is None and not recovered.resume_published and not recovered.intake_delivered
    assert recovered.scan_from_event_id == waits.get_cursor() == event.event_id


def test_early_recovery_materializes_events_alias(tmp_path):
    from agentbus.task_backup import _write_restore_journal, recover_interrupted_restore

    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        sent, _ = store.publish(topic="test", producer_id="codex", schema_version="1.0",
                                payload={"summary": "sentinel"}, skip_rbac=True)
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
    state = tmp_path / ".agentbus"
    canonical = state / "events.db"
    alias_target = state / "legacy-events.db"
    expected_bytes = canonical.read_bytes()
    canonical.rename(alias_target)
    canonical.symlink_to(alias_target.name)
    _write_restore_journal(state, {"state": "INITIALIZED", "inbox_path": str(inbox_path), "keep_previous": False})
    assert recover_interrupted_restore(tmp_path)
    assert canonical.is_file() and not canonical.is_symlink()
    assert alias_target.is_file() and alias_target.read_bytes() == expected_bytes
    with closing(EventStore(tmp_path, auto_prune=False)) as reopened:
        events = reopened.poll("test")["events"]
        assert [ev["event_id"] for ev in events] == [sent.event_id]
        assert events[0]["payload"]["summary"] == "sentinel"
def test_prune_horizon_snapshot_immutable_live_reads_wal(tmp_path, monkeypatch):
    import sqlite3

    from agentbus.task_backup import _prune_horizon

    live = tmp_path / "live.db"
    snapshot = tmp_path / "snapshot.db"
    with closing(sqlite3.connect(live)) as conn:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
        conn.execute("CREATE TABLE task_prune_horizon (singleton INTEGER, max_event_id INTEGER, cutoff_ms INTEGER)")
        conn.execute("INSERT INTO task_prune_horizon VALUES (1, 3, 4)")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("PRAGMA wal_autocheckpoint=0")
        with closing(sqlite3.connect(snapshot)) as dest:
            conn.backup(dest)
        conn.execute("UPDATE task_prune_horizon SET max_event_id=5")
        conn.commit()
        assert _prune_horizon(live) == (5, 4, 0)
        original_connect = sqlite3.connect
        checked = []

        class SnapshotConnection(sqlite3.Connection):
            def close(self):
                assert not (tmp_path / "snapshot.db-shm").exists()
                assert not (tmp_path / "snapshot.db-wal").exists()
                checked.append(True)
                super().close()

        def connect_checked(*args, **kwargs):
            assert args[0] == snapshot.as_uri() + "?mode=ro&immutable=1"
            assert kwargs.get("uri") is True
            return original_connect(*args, **kwargs, factory=SnapshotConnection)

        monkeypatch.setattr(sqlite3, "connect", connect_checked)
        assert _prune_horizon(snapshot, immutable=True) == (3, 4, 0)
        assert checked == [True]


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
def test_cross_workspace_restore_refuses_live_resume_retirement(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    monkeypatch.setenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", "1")
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / 'inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        with TaskInbox(inbox_path):
            pass
        snapshot = backup_paired_databases(store.db_path, inbox_path, tmp_path / 'backup')
        store._conn.execute('CREATE TABLE task_resume_retirement(event_id INTEGER, recipient TEXT, wait_id TEXT, prune_generation INTEGER)')
        store._conn.execute("INSERT INTO task_resume_retirement VALUES (1, 'codex', 'w', 1)")
        store._conn.commit()
    (tmp_path / '.agentbus/workspace_id').write_text('different-workspace', encoding='utf-8')
    with pytest.raises(ValueError, match='discard local resume retirements'):
        restore_paired_databases(tmp_path, inbox_path, snapshot, actor='op', reason='test', allow_cross_workspace_restore=True)
    with sqlite3.connect(tmp_path / '.agentbus/events.db') as conn:
        assert conn.execute('SELECT wait_id FROM task_resume_retirement').fetchone() == ('w',)


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
@pytest.mark.parametrize('other_recipient', [False, True])
@pytest.mark.parametrize('mismatch', [None, 'digest', 'body'])
def test_prune_sla_marker_only_after_last_delivery(tmp_path, other_recipient, mismatch):
    from agentbus.task_backup import prune_terminal_tasks

    state = tmp_path / '.agentbus'
    state.mkdir()
    inbox = state / 'inbox.db'
    events = state / 'events.db'
    with sqlite3.connect(events) as conn:
        conn.executescript("""
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT, envelope_digest TEXT, envelope_json TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_sla_cleared(event_id INTEGER);
            INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED',NULL,NULL);
            INSERT INTO inbox_outbox_sla_cleared VALUES(1);
        """)
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(1,'a',?)", (str(inbox),))
        if other_recipient:
            conn.execute("INSERT INTO inbox_outbox VALUES(1,'b','PENDING',NULL,NULL)")
    with TaskInbox(inbox, workspace=tmp_path) as ti:
        tid = ti.enqueue(1, 'a', {'ok': True})
        ti._conn.execute("UPDATE task_inbox SET status='DONE' WHERE task_id=?", (tid,))
        ti._conn.execute("INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,10,'op','complete','{}')", (tid,))
        ti._conn.execute('UPDATE task_audit SET at_ms=10 WHERE task_id=?', (tid,))
        ti._conn.commit()
        envelope = ti._conn.execute('SELECT envelope_json FROM task_inbox WHERE task_id=?', (tid,)).fetchone()[0]
    import hashlib
    with sqlite3.connect(events) as conn:
        conn.execute("UPDATE inbox_outbox SET envelope_digest=?, envelope_json=? WHERE recipient='a'", (hashlib.sha256(envelope.encode()).hexdigest(), envelope))
    if mismatch:
        with sqlite3.connect(events) as conn:
            if mismatch == 'digest':
                conn.execute("UPDATE inbox_outbox SET envelope_digest=? WHERE recipient='a'", ('0' * 64,))
            else:
                conn.execute("UPDATE inbox_outbox SET envelope_json=? WHERE recipient='a'", ('{}',))
            before_rows = conn.execute('SELECT * FROM inbox_outbox ORDER BY recipient').fetchall()
            before_sla = conn.execute('SELECT * FROM inbox_outbox_sla_cleared').fetchall()
        with sqlite3.connect(inbox) as conn:
            before_inbox = conn.execute("SELECT * FROM task_inbox ORDER BY task_id").fetchall()
            before_audit = conn.execute("SELECT * FROM task_audit ORDER BY audit_id").fetchall()
        from agentbus.task_backup import _prune_horizon
        horizons = [_prune_horizon(path) for path in (events, inbox)]
        for dry_run in (True, False):
            with pytest.raises(ValueError, match='receipt mismatch'):
                prune_terminal_tasks(tmp_path, inbox, 20, dry_run=dry_run)
            assert [_prune_horizon(path) for path in (events, inbox)] == horizons
            with sqlite3.connect(events) as conn:
                assert conn.execute("SELECT * FROM inbox_outbox ORDER BY recipient").fetchall() == before_rows
                assert conn.execute("SELECT * FROM inbox_outbox_sla_cleared").fetchall() == before_sla
            with sqlite3.connect(inbox) as conn:
                assert conn.execute("SELECT * FROM task_inbox ORDER BY task_id").fetchall() == before_inbox
                assert conn.execute("SELECT * FROM task_audit ORDER BY audit_id").fetchall() == before_audit
        assert not (state / 'restore_journal.json').exists()
        with sqlite3.connect(events) as conn:
            assert conn.execute('SELECT * FROM inbox_outbox ORDER BY recipient').fetchall() == before_rows
            assert conn.execute('SELECT * FROM inbox_outbox_sla_cleared').fetchall() == before_sla
        with sqlite3.connect(inbox) as conn:
            assert conn.execute('SELECT count(*) FROM task_inbox').fetchone()[0] == 1
        return
    prune_terminal_tasks(tmp_path, inbox, 20)
    with sqlite3.connect(events) as conn:
        assert conn.execute("SELECT event_id,recipient,state FROM inbox_outbox ORDER BY recipient").fetchall() == ([(1, "b", "PENDING")] if other_recipient else [])
        assert conn.execute('SELECT count(*) FROM inbox_outbox_sla_cleared').fetchone()[0] == int(other_recipient)


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
def test_prune_keeps_completed_task_while_source_sla_is_live(tmp_path):
    from agentbus.task_backup import prune_terminal_tasks

    state = tmp_path / '.agentbus'
    state.mkdir()
    inbox_path, events = state / 'inbox.db', state / 'events.db'
    with sqlite3.connect(events) as conn:
        conn.executescript("""
            CREATE TABLE events(event_id INTEGER PRIMARY KEY, status TEXT, sla_cleared INTEGER, sla_deadline TEXT);
            INSERT INTO events VALUES(1,'PUBLISHED',0,'2000-01-01T00:00:00Z');
            CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT, envelope_digest TEXT, envelope_json TEXT);
            CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);
            CREATE TABLE inbox_outbox_adoption(event_id INTEGER, recipient TEXT);
            CREATE TABLE inbox_outbox_timeout_delivered(event_id INTEGER, recipient TEXT);
        """)
    with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        task = inbox.enqueue(1, 'a', {'ok': True})
        inbox._conn.execute("UPDATE task_inbox SET status='DONE' WHERE task_id=?", (task,))
        inbox._conn.execute("INSERT INTO task_audit(task_id,at_ms,actor,operation,detail_json) VALUES(?,10,'op','complete','{}')", (task,))
        inbox._conn.execute("UPDATE task_audit SET at_ms=10 WHERE task_id=?", (task,))
        receipt = inbox._conn.execute('SELECT envelope_json FROM task_inbox WHERE task_id=?', (task,)).fetchone()[0]
    with sqlite3.connect(events) as conn:
        conn.execute("INSERT INTO inbox_outbox VALUES(1,'a','DELIVERED',?,?)", (hashlib.sha256(receipt.encode()).hexdigest(), receipt))
        conn.execute("INSERT INTO inbox_outbox_destinations VALUES(1,'a',?)", (str(inbox_path),))
    assert prune_terminal_tasks(tmp_path, inbox_path, 20) == {'tasks': 0, 'outbox': 0}
    with sqlite3.connect(inbox_path) as conn:
        assert conn.execute('SELECT status FROM task_inbox').fetchone() == ('DONE',)


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore is disabled')
def test_backup_rejects_inbox_horizon_ahead_of_scoped_source(tmp_path):
    from agentbus.task_backup import _advance_prune_horizon

    inbox_path = tmp_path / 'inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
    _advance_prune_horizon(events, inbox_path, 5, 50, 1)
    with sqlite3.connect(inbox_path) as conn:
        conn.execute('UPDATE task_prune_horizon SET max_event_id=6 WHERE singleton=1')
    destination = tmp_path / 'snapshot'
    with pytest.raises(ValueError, match='source predates task prune horizon'):
        backup_paired_databases(events, inbox_path, destination)
    assert not destination.exists()


@pytest.mark.parametrize("status", ["READY", "QUARANTINE", "DONE"])
def test_reconcile_keeps_queued_resume_after_event_pruned(tmp_path, status):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    inbox_path = tmp_path / "inbox.db"
    waits = WaitStore(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        wait = waits.create(runner_id="runner", producer_id="bob", chain_key="chain", origin_event_id=1,
                            predicate=WaitPredicate(), wait_id="queued")
        wait.status, wait.resume_event_id, wait.resume_published = "fulfilled", 50, True
        waits.save(wait)
        envelope = {"producer_id": "agentbus", "payload": {"to": "bob", "resume": {
            "wait_id": "queued", "chain_key": "chain", "origin_event_id": 1}}}
        inbox.enqueue(50, "bob", envelope)
        receipt = inbox._conn.execute("SELECT envelope_json FROM task_inbox").fetchone()[0]
        inbox._conn.execute("UPDATE task_inbox SET status=?", (status,))
        store._conn.executescript("CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT, envelope_digest TEXT, envelope_json TEXT); CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);")
        store._conn.execute("INSERT INTO inbox_outbox VALUES(50,'bob','DELIVERED',?,?)", (hashlib.sha256(receipt.encode()).hexdigest(), receipt))
        store._conn.execute("INSERT INTO inbox_outbox_destinations VALUES(50,'bob',?)", (str(inbox_path),))
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"inbox_path": str(inbox_path)})
        restored = waits.load("queued")
        assert restored.status == "fulfilled" and restored.resume_published and restored.resume_event_id == 50
        assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == status
        store._conn.execute("UPDATE inbox_outbox SET envelope_digest='invalid'")
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"inbox_path": str(inbox_path)})
        assert waits.load("queued").status == "pending"


def test_reconcile_keeps_wait_when_receipt_lookup_is_unavailable(tmp_path, monkeypatch):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    inbox_path = tmp_path / "inbox.db"
    waits = WaitStore(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        wait = waits.create(runner_id="runner", producer_id="bob", chain_key="chain", origin_event_id=1,
                            predicate=WaitPredicate(), wait_id="queued")
        wait.status, wait.resume_event_id, wait.resume_published = "fulfilled", 50, True
        waits.save(wait)
        inbox.enqueue(50, "bob", {"producer_id": "agentbus", "payload": {"to": "bob", "resume": {
            "wait_id": "queued", "chain_key": "chain", "origin_event_id": 1}}})
        original_connect = task_backup._connect

        def unavailable(path, **kwargs):
            if path == inbox_path:
                raise sqlite3.OperationalError("receipt temporarily unavailable")
            return original_connect(path, **kwargs)

        monkeypatch.setattr(task_backup, "_connect", unavailable)
        with pytest.raises(sqlite3.OperationalError, match="receipt temporarily unavailable"):
            task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"inbox_path": str(inbox_path)})
        assert waits.load("queued").status == "fulfilled"
        assert inbox.list_tasks()[0]["status"] == "READY"


@pytest.mark.parametrize("status", ["READY", "QUARANTINE", "POISON_QUARANTINE", "DONE"])
@pytest.mark.parametrize("outbox_tables", [False, True])
@pytest.mark.parametrize("alter", [None, "no_producer", "source", "topic", "to", "wait_id", "chain_key", "origin_event_id", "fulfilled_by", "target_runner", "causation_missing", "causation_id"])
def test_reconcile_direct_resume_receipt(tmp_path, status, alter, outbox_tables):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitStore, build_resume_payload

    inbox_path = tmp_path / "inbox.db"
    waits = WaitStore(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store, TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        wait = waits.create(runner_id="runner", producer_id="bob", chain_key="chain", origin_event_id=1,
                            predicate=WaitPredicate(), wait_id="direct")
        wait.status, wait.resume_event_id, wait.fulfilled_by = "fulfilled", 50, 7
        waits.save(wait)
        envelope = {"source": "resume", "topic": "okf/handoff", "producer_id": "agentbus",
                    "causation_id": 1, "payload": build_resume_payload(
                        wait, fulfilled_by=7, status=wait.claim_resume_status, reason=wait.claim_reason)}
        if alter == "causation_missing":
            del envelope["causation_id"]
        if alter == "no_producer":
            del envelope["producer_id"]
        elif alter in ("source", "topic", "causation_id"):
            envelope[alter] = "wrong"
        elif alter == "to":
            envelope["payload"][alter] = "wrong"
        elif alter in ("wait_id", "chain_key", "origin_event_id", "fulfilled_by"):
            envelope["payload"]["resume"][alter] = "wrong"
        inbox.enqueue(50, "bob", envelope, target_runner="wrong" if alter == "target_runner" else "runner")
        inbox._conn.execute("UPDATE task_inbox SET status=?", (status,))
        if outbox_tables:
            store._conn.executescript("CREATE TABLE inbox_outbox(event_id INTEGER, recipient TEXT, state TEXT, envelope_digest TEXT, envelope_json TEXT); CREATE TABLE inbox_outbox_destinations(event_id INTEGER, recipient TEXT, inbox_path TEXT);")
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={"inbox_path": str(inbox_path)})
        assert waits.load("direct").status == ("fulfilled" if alter in (None, "no_producer") else "pending")


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore is disabled')
def test_restore_checks_staged_horizon_before_swap(tmp_path, monkeypatch):
    from agentbus import task_backup

    inbox_path = tmp_path / 'inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        events = store.db_path
        with TaskInbox(inbox_path, workspace=tmp_path):
            pass
        snapshot = backup_paired_databases(events, inbox_path, tmp_path / 'backup')
    task_backup._advance_prune_horizon(events, inbox_path, 3, 4)
    before = [path.read_bytes() for path in (events, inbox_path)]
    validate = task_backup._validate_prune_horizon
    checks = []

    def check(events_path, inbox_file, snapshot_path, **kwargs):
        checks.append(bool(kwargs.get('staged')))
        if kwargs.get('staged'):
            validate(events_path, inbox_file, snapshot_path, **kwargs)

    monkeypatch.setattr(task_backup, '_validate_prune_horizon', check)
    with pytest.raises(ValueError, match='predates task prune horizon'):
        task_backup.restore_paired_databases(tmp_path, inbox_path, snapshot, actor='op', reason='test')
    assert checks == [False, True]
    assert [path.read_bytes() for path in (events, inbox_path)] == before
    assert task_backup.recover_interrupted_restore(tmp_path, inbox_path)


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore is disabled')
def test_cross_workspace_restore_checks_sqlite_safety_before_retirement_query(tmp_path, monkeypatch):
    from agentbus import task_backup

    src_ws = tmp_path / 'src'
    dst_ws = tmp_path / 'dst'
    src_inbox = src_ws / 'inbox.db'
    dst_inbox = dst_ws / 'inbox.db'
    with EventStore(src_ws, auto_prune=False) as s_store, TaskInbox(src_inbox, workspace=src_ws):
        snapshot = backup_paired_databases(s_store.db_path, src_inbox, tmp_path / 'snap')
    with EventStore(dst_ws, auto_prune=False), TaskInbox(dst_inbox, workspace=dst_ws):
        pass
    queried = []
    orig_connect = task_backup._connect

    def guarded_connect(path, *args, **kwargs):
        if Path(path) == dst_ws / '.agentbus' / 'events.db' and not kwargs.get('readonly'):
            queried.append(True)
        return orig_connect(path, *args, **kwargs)

    monkeypatch.setattr(task_backup, '_connect', guarded_connect)
    monkeypatch.setattr(task_backup, '_checkpoint_live_database', lambda p: (_ for _ in ()).throw(ValueError('unsafe sidecar')))
    with pytest.raises(ValueError, match='unsafe sidecar'):
        task_backup.restore_paired_databases(
            dst_ws, dst_inbox, snapshot, actor='op', reason='test', allow_cross_workspace_restore=True,
        )
    assert queried == []


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore is disabled')
def test_pruning_one_inbox_keeps_other_inbox_backup_and_restore_compatible(tmp_path):
    from agentbus import task_backup
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending
    from agentbus.workspace_identity import ensure_workspace_id

    ws = tmp_path / 'ws'
    bootstrap_workspace_identity(ws)
    enroll_identity(ws, 'agentbus', capabilities=('message',), topics=('okf/handoff',))
    ensure_workspace_id(ws)
    inbox_a = ws / '.agentbus' / 'inbox_a.db'
    inbox_b = ws / '.agentbus' / 'inbox_b.db'
    with EventStore(ws, auto_prune=False) as store, \
         TaskInbox(inbox_a, workspace=ws) as ia, TaskInbox(inbox_b, workspace=ws) as ib:
        events = store.db_path
        install_capture(store._conn, [('codex', 'agentbus')])
        ev1, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                               payload={'from': 'agentbus', 'to': 'codex', 'summary': 'task-a'},
                               skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, inbox_a, workspace=ws) == 1
        ca = ia.claim('codex', 'w1', now_ms=10)
        assert ca is not None and ia.complete(ca, now_ms=10)
        ia._conn.execute('UPDATE task_audit SET at_ms=10 WHERE task_id=?', (ca.task_id,))
        install_capture(store._conn, [('factory', 'agentbus')], replace_routes=True)
        ev2, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                               payload={'from': 'agentbus', 'to': 'factory', 'summary': 'task-b'},
                               skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, inbox_b, workspace=ws) == 1
        assert ev1.event_id < ev2.event_id and ib.list_tasks(recipient='factory')[0]['event_id'] == ev2.event_id
    assert task_backup.prune_terminal_tasks(ws, inbox_a, 20)['tasks'] == 1
    post_snap_b = backup_paired_databases(events, inbox_b, tmp_path / 'post_prune_b')
    stale_snap = tmp_path / 'stale_b'
    stale_snap.mkdir()
    for fname in ('events.db.bak', 'inbox.db.bak', 'manifest.json'):
        (stale_snap / fname).write_bytes((post_snap_b / fname).read_bytes())
    manifest = json.loads((stale_snap / 'manifest.json').read_text(encoding='utf-8'))
    with sqlite3.connect(stale_snap / 'events.db.bak') as sconn:
        sconn.execute('PRAGMA journal_mode=DELETE')
        sconn.execute('UPDATE task_inbox_prune_horizons SET max_event_id=0, cutoff_ms=0, prune_generation=0')
        sconn.execute('UPDATE task_prune_horizon SET max_event_id=0, cutoff_ms=0, prune_generation=0')
        sconn.commit()
    manifest['checksums']['events.db'] = task_backup._digest(stale_snap / 'events.db.bak')
    (stale_snap / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(ValueError, match='predates task prune horizon'):
        task_backup.restore_paired_databases(ws, inbox_b, stale_snap, actor='op', reason='rewound')
    task_backup.restore_paired_databases(ws, inbox_b, post_snap_b, actor='op', reason='valid')
    with TaskInbox(inbox_b, workspace=ws) as ib:
        assert ib.list_tasks(recipient='factory')[0]['event_id'] == ev2.event_id


def test_reconcile_wait_handles_legacy_inbox_without_target_runner(tmp_path):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    inbox_path = tmp_path / 'legacy.db'
    with closing(sqlite3.connect(inbox_path)) as inbox, inbox:
        inbox.execute('CREATE TABLE task_inbox(event_id INTEGER, recipient TEXT, envelope_json TEXT, status TEXT)')
        inbox.execute('PRAGMA user_version=5')
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='runner', producer_id='bob', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(), wait_id='legacy')
    wait.status, wait.resume_event_id, wait.resume_published = 'fulfilled', 50, True
    waits.save(wait)
    with EventStore(tmp_path, auto_prune=False) as store:
        task_backup._reconcile_restored_waits(tmp_path, store._conn, journal={'inbox_path': str(inbox_path)})
    restored = waits.load('legacy')
    assert restored.status == 'pending' and restored.resume_event_id is None


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
def test_restore_legacy_inbox_reconciles_erased_resume(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.task_backup import restore_paired_databases

    inbox_path = tmp_path / 'legacy.db'
    with closing(sqlite3.connect(inbox_path)) as inbox, inbox:
        assert inbox.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
        inbox.executescript('''
            CREATE TABLE task_inbox (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,
                recipient TEXT NOT NULL, envelope_json TEXT NOT NULL, status TEXT NOT NULL,
                available_ms INTEGER NOT NULL, owner TEXT, lease_until_ms INTEGER,
                fence INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                consecutive_crashes INTEGER NOT NULL DEFAULT 0, consecutive_unknown INTEGER NOT NULL DEFAULT 0,
                delivered INTEGER NOT NULL DEFAULT 0, UNIQUE(event_id,recipient));
            CREATE TABLE task_audit (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER REFERENCES task_inbox(task_id),
                at_ms INTEGER NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL, detail_json TEXT NOT NULL);
            PRAGMA user_version=5;
        ''')
    inbox_path.chmod(0o600)
    with EventStore(tmp_path, auto_prune=False) as store:
        snapshot = backup_paired_databases(store.db_path, inbox_path, tmp_path / 'backup')
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='runner', producer_id='bob', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(), wait_id='legacy-restore')
    wait.status, wait.resume_event_id, wait.resume_published = 'fulfilled', 50, True
    waits.save(wait)
    restore_paired_databases(tmp_path, inbox_path, snapshot, actor='operator', reason='test legacy recovery')
    recovered = waits.load('legacy-restore')
    assert recovered.status == 'pending' and recovered.resume_event_id is None
    assert not (tmp_path / '.agentbus' / 'restore_journal.json').exists()
