"""Focused store/doctor/lease development regressions for findings 3/4/17/19."""

import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import doctor, leases, sqlite_safety
from agentbus import store as store_module
from agentbus.leases import LeaseStore
from agentbus.restore_lock import acquire_exclusive_restore_lock, release_restore_lock
from agentbus.store import EventStore


def _publish(store, summary="control", **kwargs):
    return store.publish(
        topic="test", producer_id="test", schema_version="1.0",
        payload={"summary": summary}, skip_rbac=True, skip_intercept=True, **kwargs,
    )[0]


def _contender(db):
    child = subprocess.run(
        [sys.executable, "-c", """
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1], timeout=0)
try:
    conn.execute("BEGIN EXCLUSIVE")
except sqlite3.OperationalError as exc:
    assert "locked" in str(exc), str(exc)
    print("locked")
else:
    conn.rollback()
    print("unlocked")
finally:
    conn.close()
""", str(db)], capture_output=True, text=True, timeout=10,
    )
    assert child.returncode == 0, child.stderr
    return child.stdout.strip()


@pytest.mark.skipif(os.name == "nt", reason="POSIX process-scoped SQLite lock regression")
@pytest.mark.parametrize("probe", [doctor.check_database, doctor.check_sqlite_runtime])
@pytest.mark.parametrize("transaction", ["IMMEDIATE", "EXCLUSIVE"])
def test_doctor_preserves_parent_sqlite_locks(tmp_path, monkeypatch, probe, transaction):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
    with EventStore(tmp_path, auto_prune=False) as store:
        _publish(store)
        store._conn.execute(f"BEGIN {transaction}")
        try:
            assert _contender(store.db_path) == "locked"
            result = probe(tmp_path)
            assert result.status in {"OK", "WARN"}
            assert store._conn.in_transaction
            assert _contender(store.db_path) == "locked"
        finally:
            store._conn.rollback()
        assert _contender(store.db_path) == "unlocked"


@pytest.mark.parametrize("mode", ["DELETE", "WAL"])
def test_doctor_header_reports_real_mode_without_writes(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", mode)
    with EventStore(tmp_path, auto_prune=False) as store:
        _publish(store)
    db = tmp_path / ".agentbus" / "events.db"
    before = {p.name: p.read_bytes() for p in db.parent.iterdir() if p.is_file()}
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    result = doctor.check_sqlite_runtime(tmp_path)
    assert result.details["events_journal"] == ("WAL" if mode == "WAL" else "non-WAL")
    assert result.status == ("FAIL" if mode == "WAL" else "WARN")
    result = doctor.check_database(tmp_path)
    assert result.details["journal_mode"] == ("WAL" if mode == "WAL" else "ROLLBACK")
    after = {p.name: p.read_bytes() for p in db.parent.iterdir() if p.is_file()}
    for name, contents in before.items():
        assert after[name] == contents
    assert set(after) - set(before) <= {"events.db-shm", "events.db-wal"}
    if "events.db-wal" not in before:
        assert len(after.get("events.db-wal", b"")) <= 32


def test_doctor_missing_and_corrupt_are_read_only(tmp_path):
    assert doctor.check_database(tmp_path).status == "WARN"
    assert doctor.check_sqlite_runtime(tmp_path).details["events_journal"] is None
    assert not list(tmp_path.iterdir())
    state = tmp_path / ".agentbus"
    state.mkdir()
    db = state / "events.db"
    db.write_bytes(b"not a sqlite database" * 10)
    before = db.read_bytes()
    assert doctor.check_database(tmp_path).status == "FAIL"
    doctor.check_sqlite_runtime(tmp_path)
    assert db.read_bytes() == before
    assert list(state.iterdir()) == [db]


@pytest.mark.parametrize("probe", [doctor.check_database, doctor.check_sqlite_runtime])
def test_doctor_header_timeout_is_bounded_and_reported(tmp_path, monkeypatch, probe):
    state = tmp_path / ".agentbus"
    state.mkdir()
    db = state / "events.db"
    db.write_bytes(b"unchanged")
    calls = []

    def timeout(args, **kwargs):
        calls.append((args, kwargs))
        raise subprocess.TimeoutExpired(args, kwargs["timeout"])

    monkeypatch.setattr(doctor.subprocess, "run", timeout)
    result = probe(tmp_path)
    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args[:3] == [sys.executable, "-I", "-c"]
    assert args[-1] == str(db)
    assert kwargs["timeout"] == 5
    if probe is doctor.check_database:
        assert result.status == "FAIL"
        assert "timed out" in result.message
    else:
        assert result.details["events_journal"] is None
    assert db.read_bytes() == b"unchanged"


@pytest.mark.skipif(os.name == "nt", reason="POSIX FIFO entry")
def test_doctor_header_special_file_does_not_block(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    db = state / "events.db"
    os.mkfifo(db)
    assert doctor.check_database(tmp_path).status == "WARN"
    assert doctor.check_sqlite_runtime(tmp_path).details["events_journal"] is None
    with pytest.raises(OSError, match="header probe failed"):
        doctor._read_database_header(db)
    assert list(state.iterdir()) == [db]


@pytest.mark.parametrize("dangling", [False, True])
def test_lease_store_rejects_final_symlink_before_connect_and_releases_lock(
    tmp_path, monkeypatch, dangling,
):
    workspace = tmp_path / "workspace"
    state = workspace / ".agentbus"
    state.mkdir(parents=True)
    target = tmp_path / "target.db"
    if not dangling:
        conn = sqlite3.connect(target)
        conn.execute("CREATE TABLE sentinel(value)")
        conn.commit()
        conn.close()
    before = target.read_bytes() if target.exists() else None
    (state / "events.db").symlink_to(target)
    connects = []
    original = leases.sqlite3.connect

    def connect(*args, **kwargs):
        connects.append(args)
        return original(*args, **kwargs)

    monkeypatch.setattr(leases.sqlite3, "connect", connect)
    try:
        with pytest.raises(ValueError, match="symlink"):
            LeaseStore(workspace)
        assert not connects
        assert (target.read_bytes() if target.exists() else None) == before
    finally:
        fd = acquire_exclusive_restore_lock(workspace)
        release_restore_lock(fd)


def test_lease_store_regular_database_still_works(tmp_path, monkeypatch):
    monkeypatch.setattr(LeaseStore, "_emit_lock_event", lambda *args, **kwargs: None)
    store = LeaseStore(tmp_path)
    try:
        result = store.lock_acquire(str(tmp_path / "resource"), "owner")
        assert result["acquired"]
        assert store.lock_release(str(tmp_path / "resource"), result["lease_id"], "owner")["released"]
    finally:
        store.close()
    fd = acquire_exclusive_restore_lock(tmp_path)
    release_restore_lock(fd)


@pytest.mark.parametrize("exception", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("boundary", ["delete", "commit"])
def test_duplicate_notice_ack_rolls_back_interruptions(tmp_path, monkeypatch, exception, boundary):
    with EventStore(tmp_path, auto_prune=False) as store:
        payload = {"from": "hitl", "to": "test", "summary": "expiry"}
        event, duplicate = store.publish(
            topic="okf/handoff", producer_id="hitl", schema_version="1.0", payload=payload,
            causation_id=100, idempotency_key="hitl-expiry-notice:100",
            skip_rbac=True, skip_intercept=True,
        )
        assert not duplicate
        raw = store._conn
        raw.execute("CREATE TABLE hitl_expiry_notices "
                    "(event_id INTEGER PRIMARY KEY, schema_version TEXT, payload TEXT)")
        raw.execute("INSERT INTO hitl_expiry_notices VALUES(100,'1.0',?)", (json.dumps(payload),))
        raw.commit()
        before = [tuple(r) for r in raw.execute("SELECT * FROM events")]

        class Interrupt:
            fired = False

            def __getattr__(self, name):
                return getattr(raw, name)

            def execute(self, sql, *args):
                result = raw.execute(sql, *args)
                if not self.fired and boundary == "delete" and sql.startswith("DELETE FROM hitl_expiry_notices"):
                    self.fired = True
                    raise exception()
                return result

            def commit(self):
                if (not self.fired and boundary == "commit" and raw.in_transaction
                        and raw.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0):
                    self.fired = True
                    raise exception()
                return raw.commit()

        proxy = Interrupt()
        monkeypatch.setattr(store, "_conn", proxy)
        with pytest.raises(exception):
            store._retry_expiry_notices()
        assert proxy.fired
        assert not raw.in_transaction
        assert raw.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 1
        assert [tuple(r) for r in raw.execute("SELECT * FROM events")] == before
        _publish(store, "subsequent write")
        store._retry_expiry_notices()
        assert not raw.in_transaction
        assert raw.execute("SELECT count(*) FROM hitl_expiry_notices").fetchone()[0] == 0
        assert raw.execute("SELECT count(*) FROM events WHERE producer_id='hitl'").fetchone()[0] == 1
        assert store.get_event(event.event_id) is not None
        assert store.verify_chain()["ok"]


SECRET = b"InvalidUTF8_PRIVATE_PREFIX"


@pytest.mark.parametrize("legacy", [False, True])
def test_chain_malformed_text_redacts_payload(tmp_path, legacy):
    with EventStore(tmp_path, auto_prune=False) as store:
        first = _publish(store, "first")
        second = _publish(store, "second")
        if legacy:
            store._set_meta("checkpoint_event_id", str(first.event_id))
            store._set_meta("checkpoint_hash", "0" * 64)
            store._set_meta("checkpoint_legacy", "1")
        event_id = first.event_id if legacy else second.event_id
        store._conn.execute("UPDATE events SET payload=CAST(? AS TEXT) WHERE event_id=?",
                            (SECRET + b"\x80", event_id))
        store._conn.commit()
        report = store.verify_chain()
        assert not report["ok"]
        assert report["divergence"]["event_id"] == event_id
        assert report["divergence"]["reason"] == "malformed_text"
        assert SECRET.decode() not in json.dumps(report)
        assert not store._conn.in_transaction


def test_chain_earlier_divergence_precedes_redacted_malformed_text(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        first = _publish(store, "first")
        second = _publish(store, "second")
        store._conn.execute("UPDATE events SET topic='tampered' WHERE event_id=?",
                            (first.event_id,))
        store._conn.execute("UPDATE events SET payload=CAST(? AS TEXT) WHERE event_id=?",
                            (SECRET + b"\x80", second.event_id))
        store._conn.commit()
        report = store.verify_chain()
        assert not report["ok"]
        assert report["divergence"]["event_id"] == first.event_id
        assert report["divergence"]["reason"] == "hash_mismatch"
        assert SECRET.decode() not in json.dumps(report)


def test_retention_malformed_text_is_redacted_and_remains_a_barrier(tmp_path, caplog, monkeypatch):
    class OldDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(timezone.utc) - timedelta(days=10)

    with EventStore(tmp_path, auto_prune=False, retention_days=1) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", OldDatetime)
            first = _publish(store, "first")
            second = _publish(store, "second")
            third = _publish(store, "third")
        store._conn.execute("UPDATE events SET payload=CAST(? AS TEXT) WHERE event_id=?",
                            (SECRET + b"\x80", second.event_id))
        store._conn.commit()
        assert store.prune_expired() == 1
        assert [r[0] for r in store._conn.execute("SELECT event_id FROM events ORDER BY event_id")] == [
            second.event_id, third.event_id,
        ]
        assert store._meta("checkpoint_event_id") == str(first.event_id)
        assert f"event {second.event_id}" in caplog.text
        assert "malformed_text" in caplog.text
        assert SECRET.decode() not in caplog.text
        caplog.clear()
        assert store.prune_expired() == 0
        assert "malformed_text" in caplog.text
        assert SECRET.decode() not in caplog.text
