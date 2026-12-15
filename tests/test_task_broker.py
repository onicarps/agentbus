from dataclasses import replace

import pytest

from agentbus.task_broker import BrokerClaim, TaskBroker
from agentbus.task_inbox import TaskInbox


def test_review_eviction_error_cannot_orphan_new_claim(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        first = inbox.enqueue(1, "alice", {})
        second = inbox.enqueue(2, "alice", {})
        assert broker.claim(session, "alice", "worker").claim.task_id == first
        def interrupted():
            raise OSError("eviction interrupted")
        with monkeypatch.context() as patch:
            patch.setattr(broker, "_evict_inactive_claims", interrupted)
            with pytest.raises(OSError, match="eviction interrupted"):
                broker.claim(session, "alice", "worker")
        assert inbox.task_details(second)["status"] == "READY"
        assert broker.claim(session, "alice", "worker").claim.task_id == second


@pytest.mark.parametrize("transition", ["quarantine", "complete", "recover"])
def test_broker_evicts_inactive_distinct_tasks_on_next_claim(tmp_path, monkeypatch, transition):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        stale = []
        for event_id in range(1, 21):
            inbox.enqueue(event_id, "alice", {"body": "x" * 10000})
            cap = broker.claim(session, "alice", "worker", lease_ms=1)
            assert cap is not None
            if transition == "complete":
                assert inbox.complete(cap.claim)
            elif transition == "recover":
                inbox.recover_clock(actor="op", reason="verified clock correction")
                assert inbox.task_details(cap.claim.task_id)["status"] == "QUARANTINE"
                assert inbox.claim("alice", "external") is None
                assert not inbox.redrive_quarantined(
                    cap.claim.task_id, now_ms=int(wall[0] * 1000), actor="op",
                    reason="unreconciled", reconciled_unknown_outcome=False,
                )
                assert inbox.task_details(cap.claim.task_id)["status"] == "QUARANTINE"
                assert inbox.redrive_quarantined(
                    cap.claim.task_id, now_ms=int(wall[0] * 1000), actor="op",
                    reason="old worker stopped; external outcome reconciled", reconciled_unknown_outcome=True,
                )
                replacement = inbox.claim("alice", "external")
                assert replacement is not None
                assert replacement.fence != cap.claim.fence
                assert inbox.complete(replacement)
            else:
                wall[0] += 0.002
                continuity[0] += 0.002
                assert inbox.quarantine_expired(
                    cap.claim, now_ms=int(wall[0] * 1000), actor="op", reason="investigated"
                )
            stale.append(cap)
            # Even an empty poll must release capabilities for distinct tasks.
            assert broker.claim(session, "alice", "idle") is None
            assert not broker._claims
        for cap in stale:
            with pytest.raises(PermissionError):
                broker.complete(session, cap)


def test_broker_cleanup_preserves_renewed_claim_and_evicts_foreign_fence(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        inbox.enqueue(2, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        renewed = broker.claim(session, "alice", "worker", lease_ms=1)
        stale = broker.claim(session, "alice", "worker", lease_ms=1)
        assert broker.renew(session, renewed, lease_ms=10000)
        wall[0] += 0.002
        continuity[0] += 0.002
        assert inbox.requeue_expired(stale.claim, now_ms=int(wall[0] * 1000), actor="op")
        # Another broker/caller owns the new generation, still CLAIMED.
        external = inbox.claim("alice", "external")
        assert external is not None and external.task_id == stale.claim.task_id
        assert broker.claim(session, "alice", "idle") is None
        assert set(broker._claims) == {renewed.claim_token}
        with pytest.raises(PermissionError):
            broker.complete(session, stale)
        assert broker.complete(session, renewed)
        assert inbox.complete(external)


def test_broker_evicts_superseded_claim_generations_but_keeps_renewed(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        inbox.enqueue(2, "alice", {})
        broker = TaskBroker(inbox)
        first_session = broker.open_session("alice")
        second_session = broker.open_session("alice")
        renewed = broker.claim(first_session, "alice", "worker", lease_ms=10)
        assert broker.renew(first_session, renewed, lease_ms=10000)
        old = None
        for _ in range(20):
            cap = broker.claim(second_session, "alice", "worker", lease_ms=1)
            assert cap is not None
            if old is not None:
                with pytest.raises(PermissionError):
                    broker.complete(second_session, old)
            assert set(broker._claims) == {renewed.claim_token, cap.claim_token}
            wall[0] += 0.002
            continuity[0] += 0.002
            assert inbox.requeue_expired(cap.claim, now_ms=int(wall[0] * 1000), actor="op")
            if inbox.task_details(cap.claim.task_id)["status"] == "POISON_QUARANTINE":
                assert inbox.redrive_quarantined(cap.claim.task_id, now_ms=int(wall[0] * 1000),
                                                actor="op", reason="investigated",
                                                reconciled_unknown_outcome=True)
            old = cap
        assert broker.complete(first_session, renewed)


@pytest.mark.parametrize("caller", ["broker", "inbox", "explicit_stale", "explicit_future"])
def test_completion_samples_after_contended_write_lock(tmp_path, monkeypatch, caller):
    import sqlite3
    import threading

    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        cap = broker.claim(session, "alice", "worker")
        assert cap is not None
        connection = inbox._conn
        blocked = threading.Event()
        errors = []
        lock = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        lock.execute("BEGIN IMMEDIATE")

        class ObserveContention:
            def __getattr__(self, name):
                return getattr(connection, name)

            def execute(self, sql, *args):
                if sql.startswith("PRAGMA busy_timeout") and not blocked.is_set():
                    sql = "PRAGMA busy_timeout = 10"
                try:
                    return connection.execute(sql, *args)
                except sqlite3.OperationalError as exc:
                    if sql == "BEGIN IMMEDIATE" and exc.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY:
                        blocked.set()
                    raise

        inbox._conn = ObserveContention()

        def release():
            try:
                assert blocked.wait(5), "completion did not reach the contended write lock"
                wall[0] += 6
                continuity[0] += 6
                lock.execute("UPDATE task_clock SET high_water_ms=1006000")
                lock.commit()
            except BaseException as exc:
                errors.append(exc)
                lock.rollback()

        thread = threading.Thread(target=release)
        thread.start()
        try:
            if caller == "broker":
                assert broker.complete(session, cap)
                with pytest.raises(PermissionError):
                    broker.complete(session, cap)
            elif caller == "inbox":
                assert inbox.complete(cap.claim)
            elif caller == "explicit_stale":
                with pytest.raises(ValueError, match="clock moved backwards"):
                    inbox.complete(cap.claim, now_ms=1_000_000)
                assert inbox.task_details(cap.claim.task_id)["status"] == "CLAIMED"
                assert connection.execute("SELECT count(*) FROM task_audit WHERE operation='complete'").fetchone()[0] == 0
                assert inbox.complete(cap.claim, now_ms=1_006_000)
            else:
                assert inbox.complete(cap.claim, now_ms=1_007_000)
            assert blocked.is_set()
            assert inbox.task_details(cap.claim.task_id)["status"] == "DONE"
            expected = 1_007_000 if caller == "explicit_future" else 1_006_000
            assert connection.execute("SELECT at_ms FROM task_audit WHERE operation='complete'").fetchone()[0] == expected
            assert connection.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == expected
        finally:
            thread.join(10)
            assert not thread.is_alive()
            lock.close()
        assert not errors, errors


@pytest.mark.parametrize("expired", [False, True])
def test_broker_renew_uses_transaction_acquisition_time(tmp_path, expired, monkeypatch, sqlite_contention):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    def advance():
        wall[0] += 0.25
        continuity[0] += 0.25

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        cap = broker.claim(session, "alice", "worker", lease_ms=100 if expired else 3000)
        with sqlite_contention(inbox, path, advance):
            assert broker.renew(session, cap, lease_ms=5000) is not expired
            details = inbox.task_details(cap.claim.task_id)
            if expired:
                assert details["lease_until_ms"] == cap.claim.lease_until_ms
                assert not broker.renew(session, cap, lease_ms=5000)
            else:
                assert details["lease_until_ms"] == 1_005_250


def test_session_capabilities_and_audit(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        alice = broker.open_session("alice")
        other_alice = broker.open_session("alice")
        bob = broker.open_session("bob")
        with pytest.raises(PermissionError):
            broker.claim(bob, "alice", "worker")
        with pytest.raises(TypeError):
            broker.claim(alice, "alice", "worker", now_ms=9_999_999_999_999)
        cap = broker.claim(alice, "alice", "worker", lease_ms=10000)
        assert cap is not None
        with pytest.raises(TypeError):
            broker.renew(alice, cap, now_ms=9_999_999_999_999, lease_ms=1)
        with pytest.raises(TypeError):
            broker.complete(alice, cap, now_ms=9_999_999_999_999)
        for session, forged in [
            (bob, cap), (other_alice, cap),
            (alice, BrokerClaim(cap.claim, "forged")),
            (alice, BrokerClaim(replace(cap.claim, fence=cap.claim.fence + 1), cap.claim_token)),
        ]:
            with pytest.raises(PermissionError):
                broker.complete(session, forged)
        assert broker.renew(alice, cap, lease_ms=10000)
        assert broker.complete(alice, cap)
        assert [row[0] for row in inbox._conn.execute(
            "SELECT operation FROM task_audit ORDER BY audit_id"
        )] == ["enqueue", "claim", "renew", "complete"]
        with pytest.raises(PermissionError):
            broker.complete(alice, cap)


def test_closed_session_and_stale_fence(tmp_path, monkeypatch):
    wall = [1000.0]
    monkeypatch.setattr("agentbus.task_inbox.time.time", lambda: wall[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        cap = broker.claim(session, "alice", "worker", lease_ms=5)
        assert cap is not None
        wall[0] += 0.005
        assert inbox.requeue_expired(cap.claim, now_ms=1_000_005, actor="operator")
        replacement = broker.claim(session, "alice", "worker")
        assert replacement is not None
        with pytest.raises(PermissionError):
            broker.complete(session, cap)
        broker.close_session(session)
        with pytest.raises(PermissionError):
            broker.renew(session, replacement, lease_ms=5)
        with pytest.raises(PermissionError):
            broker.claim(session, "alice", "worker")


def test_forward_wall_clock_jump_latches_and_preserves_lease(tmp_path, monkeypatch, caplog):
    from agentbus import task_inbox

    wall = [1000.0]
    mono = [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox.time, "monotonic", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: mono[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        claim = inbox.claim("alice", "worker", now_ms=1_000_000, lease_ms=1000)
        assert claim is not None
        wall[0] += 120
        mono[0] += 1
        with pytest.raises(ValueError, match="clock is unhealthy"):
            inbox.list_expired(now_ms=1_120_000)
        assert "inbox forward clock jump detected" in caplog.text
        wall[0] -= 119
        with pytest.raises(ValueError, match="clock is unhealthy"):
            inbox.requeue_expired(claim, now_ms=1_120_000, actor="operator")
        assert inbox.task_details(claim.task_id)["status"] == "CLAIMED"


def test_forward_jump_detected_after_inbox_reopen(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, mono = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox.time, "monotonic", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: mono[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "alice", {})
        claim = inbox.claim("alice", "worker", now_ms=1_000_000, lease_ms=1000)
        assert claim is not None
    wall[0] += 120
    mono[0] += 1
    with TaskInbox(path) as inbox:
        with pytest.raises(ValueError, match="clock is unhealthy"):
            inbox.list_expired(now_ms=1_120_000)
        assert inbox.task_details(claim.task_id)["status"] == "CLAIMED"


def test_reboot_baseline_and_backward_wall(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, mono, boot = [1000.0], [500.0], ["old"]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox.time, "monotonic", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: mono[0])
    monkeypatch.setattr(task_inbox, "_boot_id", lambda: boot[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.claim("alice", "worker", now_ms=1_000_000)
    boot[0], wall[0], mono[0] = "new", 999.0, 5.0
    with TaskInbox(path) as inbox:
        with pytest.raises(ValueError, match="backwards"):
            inbox.claim("alice", "worker", now_ms=1_000_000)
    wall[0] = 1100.0
    with TaskInbox(path) as inbox:
        assert inbox.claim("alice", "worker", now_ms=1_100_000) is None
        assert inbox._conn.execute("SELECT boot_id FROM task_clock_sample").fetchone()[0] == "new"


def test_unknown_boot_identity_rebaselines_after_clock_reset(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    monkeypatch.setattr(task_inbox, "_boot_id", lambda: None)
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.claim("alice", "worker", now_ms=1_000_000)
    wall[0], continuity[0] = 1100.0, 5.0
    with TaskInbox(path) as inbox:
        assert inbox.claim("alice", "worker", now_ms=1_100_000) is None


def test_suspend_uses_continuity_clock(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.claim("alice", "worker", now_ms=1_000_000)
        wall[0] += 120
        continuity[0] += 120
        assert inbox.claim("alice", "worker", now_ms=1_120_000) is None


def test_recover_clock_is_audited_atomic_and_resets_high_water(tmp_path, monkeypatch):
    import sqlite3
    from agentbus import task_inbox

    wall, mono = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox.time, "monotonic", lambda: mono[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.claim("alice", "worker", now_ms=1_500_000)
        wall[0] += 120
        with pytest.raises(ValueError, match="unhealthy"):
            inbox.claim("alice", "worker", now_ms=1_500_001)
        inbox._conn.execute("CREATE TRIGGER refuse_recovery BEFORE INSERT ON task_audit BEGIN SELECT RAISE(ABORT, 'no audit'); END")
        with pytest.raises(sqlite3.IntegrityError):
            inbox.recover_clock(actor="op", reason="verified")
        assert inbox._clock_unhealthy
        assert inbox._conn.execute("SELECT wall FROM task_clock_sample").fetchone()[0] == 1000
        inbox._conn.execute("DROP TRIGGER refuse_recovery")
        inbox.recover_clock(actor="op", reason="verified")
        assert not inbox._clock_unhealthy
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == 1_120_000
        row = inbox._conn.execute("SELECT task_id,actor,detail_json FROM task_audit WHERE operation='clock_recover'").fetchone()
        assert row[0] is None and row[1] == "op" and 'verified' in row[2]
        assert inbox.claim("alice", "worker", now_ms=1_120_000) is None
        for actor, reason in [(" ", "ok"), ("op", " "), ("op", "x" * 501)]:
            with pytest.raises(ValueError):
                inbox.recover_clock(actor=actor, reason=reason)


def test_clock_recovery_fences_claims_and_rolls_back_on_audit_error(tmp_path, monkeypatch):
    import json
    import sqlite3

    from agentbus import task_inbox

    wall = [1000.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        claim = inbox.claim("alice", "worker", now_ms=1_000_000)
        assert claim is not None
        wall[0] = 900.0
        inbox._conn.execute("CREATE TRIGGER refuse_recovery BEFORE INSERT ON task_audit BEGIN SELECT RAISE(ABORT, 'no audit'); END")
        with pytest.raises(sqlite3.IntegrityError):
            inbox.recover_clock(actor="op", reason="clock corrected")
        row = inbox._conn.execute("SELECT status, fence FROM task_inbox").fetchone()
        assert tuple(row) == ("CLAIMED", claim.fence)
        assert inbox._conn.execute("SELECT high_water_ms FROM task_clock").fetchone()[0] == 1_000_000
        inbox._conn.execute("DROP TRIGGER refuse_recovery")
        inbox.recover_clock(actor="op", reason="clock corrected")
        row = inbox._conn.execute("SELECT status, fence FROM task_inbox").fetchone()
        assert tuple(row) == ("QUARANTINE", claim.fence + 1)
        detail = json.loads(inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='clock_recover'").fetchone()[0])
        assert (detail["old_high_water_ms"], detail["new_high_water_ms"], detail["invalidated_claims"]) == (1_000_000, 900_000, 1)
        assert not inbox.complete(claim, now_ms=900_000)
        assert inbox.claim("alice", "next", now_ms=900_000) is None
        assert not inbox.redrive_quarantined(
            claim.task_id, now_ms=900_000, actor="op", reason="unreconciled", reconciled_unknown_outcome=False,
        )
        assert inbox.task_details(claim.task_id)["status"] == "QUARANTINE"
        assert inbox.redrive_quarantined(
            claim.task_id, now_ms=900_000, actor="op", reason="reconciled external outcome", reconciled_unknown_outcome=True,
        )
        assert inbox.claim("alice", "next", now_ms=900_000) is not None


def test_v3_clock_and_audit_migrate_without_losing_history(tmp_path):
    import sqlite3

    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "alice", {})
        inbox._conn.execute("DROP TRIGGER task_clock_audit_no_update")
        inbox._conn.execute("DROP TRIGGER task_clock_audit_no_delete")
        inbox._conn.execute("ALTER TABLE task_audit RENAME TO old_audit")
        inbox._conn.execute("CREATE TABLE task_audit (audit_id INTEGER PRIMARY KEY AUTOINCREMENT, task_id INTEGER NOT NULL REFERENCES task_inbox(task_id), at_ms INTEGER NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL, detail_json TEXT NOT NULL)")
        inbox._conn.execute("INSERT INTO task_audit SELECT * FROM old_audit")
        inbox._conn.execute("DROP TABLE old_audit")
        inbox._conn.execute("CREATE TABLE task_clock_sample (id INTEGER PRIMARY KEY, wall REAL NOT NULL, mono REAL NOT NULL)")
        inbox._conn.execute("PRAGMA user_version=3")
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT operation FROM task_audit").fetchone()[0] == "enqueue"
        inbox.recover_clock(actor="op", reason="migrated")
        assert "boot_id" in {r[1] for r in inbox._conn.execute("PRAGMA table_info(task_clock_sample)")}
        with pytest.raises(sqlite3.IntegrityError):
            inbox._conn.execute("DELETE FROM task_audit WHERE operation='clock_recover'")


@pytest.mark.parametrize("operation", ["renew", "complete"])
def test_lost_claim_releases_capability(tmp_path, monkeypatch, operation):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        claim = broker.claim(session, "alice", "worker")
        assert claim is not None
        monkeypatch.setattr(inbox, operation, lambda *args, **kwargs: False)
        result = broker.renew(session, claim, lease_ms=1000) if operation == "renew" else broker.complete(session, claim)
        assert result is False
        if operation == "renew":
            assert broker.complete(session, claim)
        else:
            with pytest.raises(PermissionError):
                broker.complete(session, claim)


def test_broker_race_before_delivery_does_not_count_crashes(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        deliver = inbox._deliver_claim

        def expire_before_handoff(claim, **kwargs):
            wall[0] += 0.011
            continuity[0] += 0.011
            expired = peer.list_expired(now_ms=int(wall[0] * 1000))[0]
            assert peer.requeue_expired(expired, now_ms=int(wall[0] * 1000), actor="operator")
            return deliver(claim, **kwargs)

        monkeypatch.setattr(inbox, "_deliver_claim", expire_before_handoff)
        assert broker.claim(session, "alice", "worker", lease_ms=10) is None
        row = inbox._conn.execute(
            "SELECT status,consecutive_crashes,consecutive_unknown FROM task_inbox"
        ).fetchone()
        assert tuple(row) == ("READY", 0, 0)
        assert not broker._claims


def test_broker_returns_committed_delivery_even_after_concurrent_requeue(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall, continuity = [1000.0], [500.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: wall[0])
    monkeypatch.setattr(task_inbox, "_continuity_time", lambda: continuity[0])
    path = tmp_path / "inbox.db"
    with TaskInbox(path) as inbox, TaskInbox(path) as peer:
        inbox.enqueue(1, "alice", {})
        broker = TaskBroker(inbox)
        session = broker.open_session("alice")
        write = inbox._write
        calls = 0

        def race_after_mark(operation):
            nonlocal calls
            result = write(operation)
            calls += 1
            if calls == 2:
                wall[0] += 0.011
                continuity[0] += 0.011
                expired = peer.list_expired(now_ms=int(wall[0] * 1000))[0]
                assert peer.requeue_expired(expired, now_ms=int(wall[0] * 1000), actor="operator")
            return result

        monkeypatch.setattr(inbox, "_write", race_after_mark)
        capability = broker.claim(session, "alice", "worker", lease_ms=10)
        assert capability is not None
        assert capability.claim.lease_until_ms == 1000010
        assert calls == 2
        with pytest.raises(PermissionError):
            broker.complete(session, capability)
        assert inbox._conn.execute("SELECT status FROM task_inbox").fetchone()[0] == "READY"
