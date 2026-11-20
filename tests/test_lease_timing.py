"""Lease liveness and fencing under controlled storage/notification delays."""

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from agentbus import leases


@pytest.mark.parametrize("operation", ["acquire", "renew"])
@pytest.mark.parametrize("stage", ["commit", "notification"])
def test_expired_operation_does_not_report_usable_capability(tmp_path, monkeypatch, operation, stage):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    first = store.lock_acquire(resource, "codex", 60) if operation == "renew" else None
    connection = store._conn
    class SlowCommit:
        def __getattr__(self, name):
            return getattr(connection, name)

        def commit(self):
            result = connection.commit()
            now[0] += timedelta(seconds=2)
            return result
    if stage == "commit":
        store._conn = SlowCommit()
    else:
        monkeypatch.setattr(store, "_emit_lock_event", lambda **k: now.__setitem__(0, now[0] + timedelta(seconds=2)))
    try:
        result = (store.lock_acquire(resource, "codex", 1) if operation == "acquire"
                  else store.lock_renew(resource, first["lease_id"], "codex", 1))
        assert result["acquired" if operation == "acquire" else "renewed"] is False
        assert result["reason"] == "lease_expired"
        assert "lease_id" not in result
    finally:
        store.close()


@pytest.mark.parametrize("stage", ["notification", "commit"])
def test_real_delayed_operation_can_expire_one_second_lease(tmp_path, monkeypatch, stage):
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event",
                        lambda *a, **k: time.sleep(1.1) if stage == "notification" else None)
    store = leases.LeaseStore(tmp_path)
    connection = store._conn
    class SlowCommit:
        def __getattr__(self, name):
            return getattr(connection, name)
        def commit(self):
            connection.commit()
            time.sleep(1.1)
    if stage == "commit":
        store._conn = SlowCommit()
    try:
        got = store.lock_acquire(str(tmp_path / "resource"), "codex", 1)
        assert got["acquired"] is False
        assert got["reason"] == "lease_expired"
        store._conn = connection
        assert not store.lock_status(str(tmp_path / "resource"))["locked"]
    finally:
        store.close()


def test_acquisition_timestamps_follow_writer_reservation(tmp_path, monkeypatch):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    connection = store._conn
    reservations = []
    class WaitForWriter:
        def __getattr__(self, name):
            return getattr(connection, name)

        def execute(self, sql, *args):
            if sql == "BEGIN IMMEDIATE":
                now[0] += timedelta(seconds=5)
                reservations.append(now[0])
            return connection.execute(sql, *args)
    store._conn = WaitForWriter()
    try:
        got = store.lock_acquire(str(tmp_path / "resource"), "codex", 1)
        assert reservations
        assert got["acquired"]
        assert leases._parse(got["expires_at"]) == reservations[0] + timedelta(seconds=1)
    finally:
        store.close()


@pytest.mark.parametrize("shared_connection", [False, True])
def test_competing_acquisitions_are_serialized_and_old_id_is_fenced(tmp_path, monkeypatch, shared_connection):
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    initial = leases.LeaseStore(tmp_path)
    if not shared_connection:
        initial.close()
    barrier = threading.Barrier(4)
    resource = str(tmp_path / "resource")
    def contend(number):
        store = initial if shared_connection else leases.LeaseStore(tmp_path)
        try:
            barrier.wait(timeout=10)
            return number, store.lock_acquire(resource, f"worker{number}", 60)
        finally:
            if not shared_connection:
                store.close()
    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(contend, range(4)))
    finally:
        if shared_connection:
            initial.close()
    winners = [(n, r) for n, r in results if r["acquired"]]
    assert len(winners) == 1
    winner, result = winners[0]
    store = leases.LeaseStore(tmp_path)
    try:
        # Real expiry of the old persisted capability, then a new lease ID.
        store._conn.execute("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'")
        store._conn.commit()
        replacement = store.lock_acquire(resource, "successor", 60)
        assert replacement["acquired"]
        assert replacement["lease_id"] != result["lease_id"]
        assert not store.lock_renew(resource, result["lease_id"], f"worker{winner}", 60)["renewed"]
        store.lock_release(resource, result["lease_id"], f"worker{winner}")
        assert store.lock_status(resource)["lease_id"] == replacement["lease_id"]
    finally:
        store.close()


@pytest.mark.parametrize("operation", ["acquire", "renew"])
def test_real_writer_wait_precedes_expiry_decision(tmp_path, monkeypatch, operation):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    first = store.lock_acquire(resource, "codex", 1) if operation == "renew" else None
    writer = sqlite3.connect(store.db_path, isolation_level=None, check_same_thread=False)
    writer.execute("BEGIN IMMEDIATE")
    attempted = threading.Event()
    errors = []
    def release():
        try:
            assert attempted.wait(5)
            now[0] += timedelta(seconds=2)
        except BaseException as exc:
            errors.append(exc)
        finally:
            writer.execute("ROLLBACK")
    connection = store._conn
    class ObserveBegin:
        def __getattr__(self, name):
            return getattr(connection, name)
        def execute(self, sql, *args):
            if sql == "BEGIN IMMEDIATE":
                attempted.set()
            return connection.execute(sql, *args)
    store._conn = ObserveBegin()
    thread = threading.Thread(target=release)
    thread.start()
    try:
        if operation == "acquire":
            got = store.lock_acquire(resource, "codex", 1)
            assert got["acquired"]
            assert leases._parse(got["expires_at"]) == now[0] + timedelta(seconds=1)
        else:
            assert not store.lock_renew(resource, first["lease_id"], "codex", 60)["renewed"]
        assert not connection.in_transaction
    finally:
        thread.join(10)
        assert not thread.is_alive()
        writer.close()
        store.close()
    assert not errors
    assert attempted.is_set()


@pytest.mark.parametrize("operation", ["acquire", "renew"])
def test_expiry_during_notification_never_releases_successor(tmp_path, monkeypatch, operation):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store, successor = leases.LeaseStore(tmp_path), leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    first = store.lock_acquire(resource, "codex", 60) if operation == "renew" else None
    replacement = []
    def expire_and_replace(**kwargs):
        now[0] += timedelta(seconds=2)
        replacement.append(successor.lock_acquire(resource, "successor", 60))
    monkeypatch.setattr(store, "_emit_lock_event", expire_and_replace)
    try:
        got = (store.lock_acquire(resource, "codex", 1) if operation == "acquire"
               else store.lock_renew(resource, first["lease_id"], "codex", 1))
        assert not got["acquired" if operation == "acquire" else "renewed"]
        assert replacement[0]["acquired"]
        assert successor.lock_status(resource)["lease_id"] == replacement[0]["lease_id"]
    finally:
        store.close()
        successor.close()


def test_status_does_not_return_a_capability_expired_during_its_own_commit(tmp_path, monkeypatch):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    assert store.lock_acquire(resource, "codex", 1)["acquired"]
    connection = store._conn
    class DelayedPurge:
        def __getattr__(self, name):
            return getattr(connection, name)
        def commit(self):
            connection.commit()
            now[0] += timedelta(seconds=2)
    store._conn = DelayedPurge()
    try:
        assert store.lock_status(resource) == {"locked": False, "resource": resource}
    finally:
        store.close()


def test_concurrent_renewal_response_uses_current_live_expiry(tmp_path, monkeypatch):
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store, other = leases.LeaseStore(tmp_path), leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    def another_renewal(**kwargs):
        now[0] += timedelta(seconds=0.5)
        assert other.lock_renew(resource, kwargs["lease_id"], "codex", 60)["renewed"]
        now[0] += timedelta(seconds=2)
    monkeypatch.setattr(store, "_emit_lock_event", another_renewal)
    try:
        result = store.lock_acquire(resource, "codex", 1)
        assert result["acquired"]
        assert leases._parse(result["expires_at"]) > now[0]
        assert result["expires_at"] == other.lock_status(resource)["expires_at"]
    finally:
        store.close()
        other.close()


def test_wall_clock_rollback_explains_elapsed_wait_without_changing_expiry(tmp_path, monkeypatch):
    """A controlled clock scenario, not proof of the historical MCP cause."""
    now = [datetime(2026, 11, 20, tzinfo=timezone.utc)]
    monkeypatch.setattr(leases, "_utc_now", lambda: now[0])
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    try:
        lease = store.lock_acquire(resource, "codex", 2)
        assert lease["acquired"]
        # Model 2.5s of elapsed time with a 1s UTC correction. LeaseStore's
        # declared expiry is UTC, so neither sleep nor monotonic time alone
        # establishes that the stored timestamp has passed.
        now[0] += timedelta(seconds=2.5) - timedelta(seconds=1)
        status = store.lock_status(resource)
        assert status["locked"] is True
        assert status["expires_at"] == lease["expires_at"]
        now[0] = leases._parse(lease["expires_at"])
        assert store.lock_status(resource)["locked"] is False
    finally:
        store.close()


@pytest.mark.parametrize("operation", ["purge", "release"])
def test_lease_write_error_rolls_back_before_next_request(tmp_path, monkeypatch, operation):
    monkeypatch.setattr(leases.LeaseStore, "_emit_lock_event", lambda *a, **k: None)
    store = leases.LeaseStore(tmp_path)
    resource = str(tmp_path / "resource")
    lease = store.lock_acquire(resource, "codex", 60)
    assert lease["acquired"]
    connection = store._conn
    class BrokenCommit:
        broken = False
        release = False
        def __getattr__(self, name):
            return getattr(connection, name)
        def execute(self, sql, *args):
            if sql.startswith("DELETE FROM leases WHERE lease_id"):
                self.release = True
            return connection.execute(sql, *args)
        def commit(self):
            if not self.broken and (operation == "purge" or self.release):
                self.broken = True
                raise sqlite3.OperationalError("injected commit contention")
            return connection.commit()
    store._conn = BrokenCommit()
    try:
        with pytest.raises(sqlite3.OperationalError, match="commit contention"):
            if operation == "purge":
                store.lock_status(resource)
            else:
                store.lock_release(resource, lease["lease_id"], "codex")
        assert not connection.in_transaction
        assert store.lock_renew(resource, lease["lease_id"], "codex", 60)["renewed"]
        assert store.lock_release(resource, lease["lease_id"], "codex")["released"]
        assert not store.lock_status(resource)["locked"]
    finally:
        store.close()
