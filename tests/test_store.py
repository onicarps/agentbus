"""Event store unit tests."""

from __future__ import annotations

import functools
import os
import shlex
import sqlite3
import subprocess
import sys
import tempfile

import pytest

from agentbus.schemas import validate_payload
from agentbus.sqlite_safety import sqlite_runtime_safe
from agentbus.store import EventStore


def process_timeout(test):
    """Run lock-sensitive cases in a killable pytest process."""
    @functools.wraps(test)
    def run(*args, **kwargs):
        if os.environ.get("AGENTBUS_LOCK_TEST_CHILD") == test.__name__:
            return test(*args, **kwargs)
        env = os.environ.copy()
        opts = iter(shlex.split(env.pop("PYTEST_ADDOPTS", "")))
        policy = []
        for opt in opts:
            if opt in ("-W", "--pythonwarnings", "-o", "--override-ini"):
                policy.extend((opt, next(opts)))
            elif opt.startswith(("-W", "--pythonwarnings=", "--override-ini=")):
                policy.append(opt)
        env["PYTEST_ADDOPTS"] = shlex.join(policy)
        env["AGENTBUS_LOCK_TEST_CHILD"] = test.__name__
        try:
            with tempfile.TemporaryDirectory() as td:
                result = subprocess.run(
                    [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                     f"--basetemp={td}/pytest", f"{__file__}::{test.__name__}"],
                    env=env, capture_output=True, text=True, timeout=12,
                )
        except subprocess.TimeoutExpired:
            pytest.fail(f"{test.__name__} exceeded the process timeout")
        assert result.returncode == 0, result.stdout + result.stderr
    return run


@pytest.fixture
def store(tmp_path):
    s = EventStore(tmp_path)
    yield s
    s.close()


def test_publish_and_poll(store):
    payload = {"from": "grok", "to": "agy", "summary": "hello"}
    validate_payload("okf/handoff", payload)
    event, dup = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
    )
    assert not dup
    assert event.event_id == 1

    result = store.poll("okf/handoff", since_id=0)
    assert len(result["events"]) == 1
    assert result["latest_id"] == 1
    assert result["has_more"] is False


def test_content_dedup_within_window(store):
    payload = {"from": "grok", "to": "hermes", "summary": "same content"}
    e1, dup1 = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
    )
    e2, dup2 = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
    )
    assert not dup1
    assert dup2
    assert e1.event_id == e2.event_id


def test_status_aliases(store):
    payload = {"from": "grok", "to": "agy", "summary": "status aliases"}
    store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
    )
    st = store.status()
    assert st["event_count"] == st["total_events"] == 1
    assert st["pending_approval_count"] == st["pending_count"] == 0


def test_idempotency(store):
    payload = {"from": "grok", "to": "hermes", "summary": "dup test"}
    e1, _ = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
        idempotency_key="key-1",
    )
    e2, dup = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload=payload,
        idempotency_key="key-1",
    )
    assert dup
    assert e1.event_id == e2.event_id


def test_idempotency_is_scoped_to_verified_producer(store):
    first, first_dup = store.publish(
        topic="okf/handoff",
        producer_id="grok",
        schema_version="1.0",
        payload={"from": "grok", "to": "agy", "summary": "grok result"},
        idempotency_key="shared-key",
    )
    second, second_dup = store.publish(
        topic="okf/handoff",
        producer_id="hermes",
        schema_version="1.0",
        payload={"from": "hermes", "to": "agy", "summary": "hermes result"},
        idempotency_key="shared-key",
    )
    assert first_dup is False
    assert second_dup is False
    assert first.event_id != second.event_id


def test_poll_empty(store):
    result = store.poll("okf/handoff", since_id=0)
    assert result["events"] == []
    assert result["latest_id"] == 0


def test_invalid_payload_rejected():
    with pytest.raises(ValueError, match="invalid_payload"):
        validate_payload("okf/handoff", {"from": "grok"})


@pytest.mark.skipif(not sqlite_runtime_safe(), reason="WAL requires a safe SQLite runtime")
def test_existing_wal_remains_usable_when_switch_is_locked(tmp_path, monkeypatch, caplog):
    from agentbus.store import EventStore

    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    first = EventStore(tmp_path, auto_prune=False)
    try:
        monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "DELETE")
        second = EventStore(tmp_path, auto_prune=False)
        try:
            assert second._journal_mode == "WAL"
            assert "SQLite retained journal mode" in caplog.text
            event, _ = second.publish(topic="okf/handoff", producer_id="grok", schema_version="1.0",
                                      payload={"from": "grok", "to": "agy", "summary": "fallback"})
            assert first.poll("okf/handoff", since_id=0)["events"][0]["event_id"] == event.event_id
        finally:
            second.close()
    finally:
        first.close()


@process_timeout
def test_concurrent_verification_transactions_are_serialized(store, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    event, _ = store.publish(topic="okf/handoff", producer_id="codex", schema_version="1.0",
                             payload={"from": "codex", "to": "agy", "summary": "work"}, skip_rbac=True)
    entered = threading.Event()
    release = threading.Event()
    second_attempted = threading.Event()
    second_entered = threading.Event()
    original = store._verify_loaded_event

    def verify(event):
        if not entered.is_set():
            entered.set()
            assert release.wait(5)
        else:
            assert store._conn.in_transaction
            second_entered.set()
        return original(event)

    class ContentionLock:
        def __init__(self, lock):
            self.lock = lock

        def __enter__(self):
            if not self.lock.acquire(blocking=False):
                second_attempted.set()
                self.lock.acquire()
            return self

        def __exit__(self, *args):
            self.lock.release()

    monkeypatch.setattr(store._source_lifetime, "mutex", ContentionLock(store._source_lifetime.mutex))

    monkeypatch.setattr(store, "_verify_loaded_event", verify)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(store.get_verified_event, event.event_id)
        assert entered.wait(5)
        second = pool.submit(store.get_verified_event, event.event_id)
        try:
            assert second_attempted.wait(5)
            assert not second_entered.wait(0.1)
            assert not second.done()
        finally:
            release.set()
        assert first.result(timeout=5)[0].event_id == event.event_id
        assert second.result(timeout=5)[0].event_id == event.event_id
        assert second_entered.is_set()


def test_verified_event_uses_authoritative_verdict_after_revocation(store, monkeypatch):
    from types import SimpleNamespace

    from agentbus.identity import VerificationResult

    event, _ = store.publish(topic="okf/handoff", producer_id="codex", schema_version="1.0",
                             payload={"from": "codex", "to": "agy", "summary": "work"}, skip_rbac=True)
    store._conn.execute("UPDATE events SET identity_envelope='{}' WHERE event_id=?", (event.event_id,))
    revoked = VerificationResult(False, "codex", "key", 1, "key_revoked")
    def unexpected_diagnostic(event):
        pytest.fail("authoritative verdict should avoid duplicate verification")

    monkeypatch.setattr(store, "_verify_loaded_event", unexpected_diagnostic)
    monkeypatch.setattr("agentbus.store.identity_configured", lambda workspace: True)
    monkeypatch.setattr("agentbus.store.load_trust_state", lambda *a, **kw: SimpleNamespace(mode="audit"))
    monkeypatch.setattr("agentbus.store.verify_envelope", lambda *a, **kw: revoked)
    loaded, verdict = store.get_verified_event(event.event_id)
    assert verdict == revoked
    assert loaded.verification_status == "unverified"
    assert loaded.verification_reason == "key_revoked"


@process_timeout
def test_failed_publish_does_not_rollback_concurrent_verification(store, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    event, _ = store.publish(topic="okf/handoff", producer_id="codex", schema_version="1.0",
                             payload={"from": "codex", "to": "agy", "summary": "first"}, skip_rbac=True)
    entered, release, rollback_attempted = threading.Event(), threading.Event(), threading.Event()
    ready, begin = threading.Event(), threading.Event()
    original = store._verify_loaded_event
    mutex = store._source_lifetime.mutex

    class ObservedMutex:
        def __enter__(self):
            if entered.is_set() and threading.current_thread().name != reader_name[0]:
                rollback_attempted.set()
            return mutex.__enter__()

        def __exit__(self, *args):
            if failed_begin.is_set() and threading.current_thread().name != reader_name[0]:
                released_after_begin.set()
            return mutex.__exit__(*args)

    reader_name = [None]
    failed_begin = threading.Event()
    released_after_begin = threading.Event()
    rollback_observations = []
    monkeypatch.setattr(store._source_lifetime, "mutex", ObservedMutex())

    def verify(event):
        reader_name[0] = threading.current_thread().name
        entered.set()
        assert release.wait(5)
        assert store._conn.in_transaction
        return original(event)

    monkeypatch.setattr(store, "_verify_loaded_event", verify)

    def paused_retry(operation, **kwargs):
        ready.set()
        assert begin.wait(5)
        return operation()

    monkeypatch.setattr("agentbus.store.call_with_retry", paused_retry)
    import sqlite3
    from agentbus.source_connection import _SourceConnection

    execute = _SourceConnection.execute

    def fail_begin(connection, sql, *args, **kwargs):
        if sql == "BEGIN IMMEDIATE" and entered.is_set():
            assert mutex._is_owned()
            failed_begin.set()
            raise sqlite3.OperationalError("simulated transaction failure")
        return execute(connection, sql, *args, **kwargs)

    rollback = _SourceConnection.rollback
    def observe_rollback(connection):
        if failed_begin.is_set():
            rollback_observations.append((mutex._is_owned(), released_after_begin.is_set()))
        return rollback(connection)

    monkeypatch.setattr(_SourceConnection, "rollback", observe_rollback)
    monkeypatch.setattr(_SourceConnection, "execute", fail_begin)
    with ThreadPoolExecutor(max_workers=2) as pool:
        write = pool.submit(store.publish, topic="okf/handoff", producer_id="codex", schema_version="1.0",
                            payload={"from": "codex", "to": "agy", "summary": "second"}, skip_rbac=True)
        assert ready.wait(5)
        read = pool.submit(store.verify_event, event.event_id)
        assert entered.wait(5)
        begin.set()
        try:
            assert rollback_attempted.wait(5)
            assert not write.done()
        finally:
            release.set()
        assert read.result(timeout=5).reason == "legacy_unverified"
        with pytest.raises(sqlite3.OperationalError, match="transaction"):
            write.result(timeout=5)
    assert failed_begin.is_set()
    assert all(owned and not released for owned, released in rollback_observations)


@process_timeout
def test_post_write_rollback_holds_source_mutex(store, monkeypatch):
    from agentbus.source_connection import _SourceConnection

    observations = []
    original_rollback = _SourceConnection.rollback

    def observe_rollback(connection):
        observations.append(store._source_lifetime.mutex._is_owned())
        return original_rollback(connection)

    def fail_after_write(*args, **kwargs):
        assert store._conn.in_transaction
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
        raise RuntimeError("post-write failure")

    monkeypatch.setattr(_SourceConnection, "rollback", observe_rollback)
    with monkeypatch.context() as context:
        context.setattr(store, "_save_artifacts", fail_after_write)
        with pytest.raises(RuntimeError, match="post-write failure"):
            store.publish(topic="okf/handoff", producer_id="codex", schema_version="1.0",
                          payload={"from": "codex", "to": "agy", "summary": "rolled back"}, skip_rbac=True)
    assert observations and all(observations)
    assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 0
    store.publish(topic="okf/handoff", producer_id="codex", schema_version="1.0",
                  payload={"from": "codex", "to": "agy", "summary": "subsequent"}, skip_rbac=True)
    assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1


@process_timeout
def test_concurrent_publish_and_verified_read_same_store(store):
    from concurrent.futures import ThreadPoolExecutor
    import threading

    event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                             payload={'from': 'codex', 'to': 'agy', 'summary': 'seed'}, skip_rbac=True)
    barrier = threading.Barrier(2)

    def publish():
        barrier.wait()
        ids = []
        for i in range(30):
            published, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                         payload={'from': 'codex', 'to': 'agy', 'summary': str(i)}, skip_rbac=True)
            ids.append(published.event_id)
        return ids

    def read():
        barrier.wait()
        for _ in range(30):
            assert store.get_verified_event(event.event_id)[0].event_id == event.event_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(publish), pool.submit(read)]
        for future in futures:
            future.result(timeout=10)
    ids = futures[0].result()
    assert len(set(ids)) == 30 and event.event_id not in ids
    persisted = {row[0]: row[1] for row in store._conn.execute(
        "SELECT event_id, json_extract(payload, '$.summary') FROM events"
    )}
    assert [persisted[event_id] for event_id in ids] == [str(i) for i in range(30)]


def test_prune_holds_source_mutex_during_precheck(store, monkeypatch):
    import threading

    class ObservableRLock:
        def __init__(self):
            self.lock = threading.RLock()

        def __enter__(self):
            return self.lock.__enter__()

        def __exit__(self, *args):
            return self.lock.__exit__(*args)

        def locked(self):
            return self.lock._is_owned()

    mutex = ObservableRLock()
    monkeypatch.setattr(store._source_lifetime, "mutex", mutex)
    store.retention_days = 1
    observed = []

    connection = store._conn
    original_execute = type(connection).execute

    def execute(conn, sql, *args, **kwargs):
        if conn is connection and sql.startswith("SELECT 1 FROM events WHERE timestamp <"):
            observed.append(mutex.locked())
        return original_execute(conn, sql, *args, **kwargs)

    monkeypatch.setattr(type(connection), "execute", execute)
    store.prune_expired()
    assert observed == [True]



@process_timeout
def test_approve_serializes_transaction_with_verified_read(store):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from agentbus.store import STATUS_PENDING, STATUS_PUBLISHED

    event, _ = store.publish(topic='example', producer_id='agy', schema_version='1.0',
                             payload={}, status=STATUS_PENDING, skip_rbac=True)
    original_counter = store._counter
    ownership = []
    entered, release, read_attempted = threading.Event(), threading.Event(), threading.Event()
    original_mutex = store._source_lifetime.mutex

    class ObservedMutex:
        def __enter__(self):
            if threading.current_thread().name.startswith('verified'):
                acquired = original_mutex.acquire(blocking=False)
                if acquired:
                    original_mutex.release()
                else:
                    read_attempted.set()
            return original_mutex.__enter__()

        def __exit__(self, *args):
            return original_mutex.__exit__(*args)

        def _is_owned(self):
            return original_mutex._is_owned()

    store._source_lifetime.mutex = ObservedMutex()

    def counter(*args):
        ownership.append(store._source_lifetime.mutex._is_owned())
        entered.set()
        assert release.wait(3)
        return original_counter(*args)

    store._counter = counter
    try:
        with ThreadPoolExecutor(max_workers=1) as approvals, ThreadPoolExecutor(max_workers=1, thread_name_prefix='verified') as reads:
            approval = approvals.submit(store.approve_event, event.event_id, reviewer_id='human')
            try:
                assert entered.wait(2)
                verified = reads.submit(store.get_verified_event, event.event_id)
                assert read_attempted.wait(2)
                assert not verified.done()
            finally:
                release.set()
            approval.result(timeout=2)
            loaded, _ = verified.result(timeout=2)
            assert loaded.event_id == event.event_id and loaded.status == STATUS_PUBLISHED
    finally:
        release.set()
        store._source_lifetime.mutex = original_mutex
    assert ownership and all(ownership)
    assert store.get_event(event.event_id).status == STATUS_PUBLISHED


@process_timeout
def test_mark_projected_waits_for_source_transaction_mutex(store, monkeypatch):
    import threading
    from agentbus.source_connection import _SourceConnection

    event, _ = store.publish(
        topic='okf/handoff', producer_id='grok', schema_version='1.0',
        payload={'from': 'grok', 'to': 'agy', 'summary': 'projection'},
    )
    operations = []
    original_execute = _SourceConnection.execute
    original_executemany = _SourceConnection.executemany
    original_commit = _SourceConnection.commit
    def execute(conn, *args, **kwargs):
        operations.append(('execute', store._source_lifetime.mutex._is_owned()))
        return original_execute(conn, *args, **kwargs)
    def executemany(conn, *args, **kwargs):
        operations.append(('executemany', store._source_lifetime.mutex._is_owned()))
        return original_executemany(conn, *args, **kwargs)
    def commit(conn, *args, **kwargs):
        operations.append(('commit', store._source_lifetime.mutex._is_owned()))
        return original_commit(conn, *args, **kwargs)
    monkeypatch.setattr(_SourceConnection, 'execute', execute)
    monkeypatch.setattr(_SourceConnection, 'executemany', executemany)
    monkeypatch.setattr(_SourceConnection, 'commit', commit)
    entered = threading.Event()
    finished = threading.Event()
    def project():
        entered.set()
        store.mark_projected([event.event_id])
        finished.set()
    with store._source_lifetime.mutex:
        worker = threading.Thread(target=project)
        worker.start()
        assert entered.wait(2)
        assert not finished.wait(0.1)
    worker.join(2)
    assert finished.is_set()
    assert operations and operations[0][0] in ('execute', 'executemany')
    assert operations[-1][0] == 'commit'
    assert all(owned for _, owned in operations)
    assert store._conn.execute('SELECT projected_to_log FROM events WHERE event_id=?', (event.event_id,)).fetchone()[0] == 1


@pytest.mark.parametrize('summary', ['RUNNER_ACK: done', 'RUNNER_SUSPEND: waiting'])
def test_duplicate_stored_ack_ignores_expired_replay_window(store, monkeypatch, summary):
    from types import SimpleNamespace
    from agentbus.identity import VerificationResult

    from agentbus.runner.loop import companion_ack_payload
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(1, 'okf/handoff', 'agy', 'codex', 'work', {}, 'wake_file')
    payload = companion_ack_payload(producer_id='codex', reply_to='agy', summary=summary, wake=wake)
    args = dict(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                payload=payload,
                idempotency_key='runner-ack:codex:1', causation_id=1, skip_rbac=True)
    event, _ = store.publish(**args)
    ordinary_args = {**args, 'payload': {'from': 'codex', 'to': 'agy', 'summary': 'ordinary'},
                     'idempotency_key': 'ordinary-key'}
    ordinary, _ = store.publish(**ordinary_args)
    store._conn.execute("UPDATE events SET identity_envelope='{}' WHERE event_id IN (?, ?)",
                        (event.event_id, ordinary.event_id))
    replay_checks = []
    monkeypatch.setattr('agentbus.store.load_trust_state', lambda *a, **k: SimpleNamespace(mode='protected'))
    monkeypatch.setattr('agentbus.store.topic_restricted', lambda *a: True)
    def verify(*args, **kwargs):
        replay_checks.append(kwargs.get('enforce_replay_window', True))
        good = not replay_checks[-1]
        return VerificationResult(good, 'codex', 'key', 1, None if good else 'expired')
    monkeypatch.setattr('agentbus.store.verify_envelope', verify)
    original = store._authoritative_event_from_row
    def stored(row, **kwargs):
        with monkeypatch.context() as patch:
            patch.setattr('agentbus.store.identity_configured', lambda workspace: True)
            return original(row, **kwargs)
    monkeypatch.setattr(store, '_authoritative_event_from_row', stored)
    duplicate, repeated = store.publish(**args)
    assert repeated and duplicate.event_id == event.event_id
    assert duplicate.verification_status == 'verified'
    from agentbus.identity import IdentityError
    monkeypatch.setattr('agentbus.store.verify_envelope', lambda *a, **k: VerificationResult(
        False, 'codex', 'key', 1, 'key_revoked'
    ))
    with pytest.raises(IdentityError):
        store.publish(**args)
    monkeypatch.setattr('agentbus.store.verify_envelope', verify)
    with pytest.raises(IdentityError):
        store.publish(**ordinary_args)
    assert replay_checks[-1] is True


@pytest.mark.parametrize('ack,revoked,ordinary_valid', [(True, False, False), (True, True, False), (False, False, False), (False, False, True)])
def test_concurrent_duplicate_lookup_ignores_replay_window(store, monkeypatch, ack, revoked, ordinary_valid):
    from agentbus.runner.loop import companion_ack_payload
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(1, 'okf/handoff', 'agy', 'codex', 'work', {}, 'wake_file')
    payload = companion_ack_payload(producer_id='codex', reply_to='agy', summary='RUNNER_ACK: done', wake=wake)
    if not ack:
        payload = {'from': 'codex', 'to': 'agy', 'summary': 'ordinary'}
    args = dict(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                payload=payload,
                idempotency_key='runner-ack:codex:1', causation_id=1, skip_rbac=True)
    winner, _ = store.publish(**args)
    from types import SimpleNamespace
    from agentbus.identity import VerificationResult
    store._conn.execute("UPDATE events SET identity_envelope='{}' WHERE event_id=?", (winner.event_id,))
    store._conn.commit()
    monkeypatch.setattr('agentbus.store.load_trust_state', lambda *a, **k: SimpleNamespace(mode='protected'))
    monkeypatch.setattr('agentbus.store.topic_restricted', lambda *a: True)
    valid = not revoked and (ack or ordinary_valid)
    monkeypatch.setattr('agentbus.store.verify_envelope', lambda *a, **k: VerificationResult(
        valid, 'codex', 'key', 1, None if valid else ('key_revoked' if revoked else 'expired')
    ))
    conn = store._conn
    class Empty:
        def fetchone(self):
            return None
    class RaceConnection:
        missed = False
        conflict = False
        winner_lookup = False
        def __getattr__(self, name):
            return getattr(conn, name)
        def execute(self, sql, *args):
            if not self.missed and 'SELECT * FROM events' in sql and 'scoped_idempotency_key' in sql:
                self.missed = True
                return Empty()
            if 'SELECT event_id FROM events' in sql and self.conflict:
                self.winner_lookup = True
            try:
                return conn.execute(sql, *args)
            except sqlite3.IntegrityError:
                self.conflict = True
                raise
    race = RaceConnection()
    monkeypatch.setattr(store, '_conn', race)
    original = store._authoritative_event_from_row
    calls = []
    def verify(row, **kwargs):
        calls.append(kwargs)
        with monkeypatch.context() as patch:
            patch.setattr('agentbus.store.identity_configured', lambda *a: True)
            return original(row, **kwargs)
    monkeypatch.setattr(store, '_authoritative_event_from_row', verify)
    if valid:
        duplicate, repeated = store.publish(**args)
        assert repeated and duplicate.event_id == winner.event_id
    else:
        from agentbus.identity import IdentityError
        with pytest.raises(IdentityError):
            store.publish(**args)
    assert race.missed and race.conflict and race.winner_lookup
    assert calls == [{'enforce_replay_window': not ack}]


@process_timeout
def test_verify_chain_serializes_shared_connection(store, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    entered, release, attempted = threading.Event(), threading.Event(), threading.Event()
    class ContentionLock:
        def __init__(self, lock):
            self.lock = lock
        def __enter__(self):
            if not self.lock.acquire(blocking=False):
                attempted.set()
                self.lock.acquire()
            return self
        def __exit__(self, *args):
            self.lock.release()
    monkeypatch.setattr(store._source_lifetime, 'mutex', ContentionLock(store._source_lifetime.mutex))
    original = store._verify_chain_snapshot
    def snapshot(**kwargs):
        entered.set()
        assert release.wait(3)
        return original(**kwargs)
    monkeypatch.setattr(store, '_verify_chain_snapshot', snapshot)
    def read():
        return store.verify_event(1)
    with ThreadPoolExecutor(max_workers=2) as pool:
        chain = pool.submit(store.verify_chain)
        try:
            assert entered.wait(2)
            reader = pool.submit(read)
            assert attempted.wait(2)
            assert not reader.done()
        finally:
            release.set()
        chain.result(timeout=3)
        reader.result(timeout=3)


@process_timeout
def test_expiry_retry_waits_for_verified_event_transaction(store, monkeypatch):
    import json
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                             payload={'from': 'codex', 'to': 'agy', 'summary': 'work'}, skip_rbac=True)
    store._conn.execute('CREATE TABLE IF NOT EXISTS hitl_expiry_notices '
                        '(event_id INTEGER PRIMARY KEY, schema_version TEXT NOT NULL, payload TEXT NOT NULL)')
    store._conn.execute('INSERT INTO hitl_expiry_notices VALUES (?, ?, ?)', (event.event_id, '1.0', json.dumps({})))
    store._conn.commit()
    entered, release, attempted = threading.Event(), threading.Event(), threading.Event()
    original_verify = store._verify_loaded_event
    mutex = store._source_lifetime.mutex

    class ObservedMutex:
        def __enter__(self):
            if threading.current_thread().name.startswith('retry'):
                acquired = mutex.acquire(blocking=False)
                if acquired:
                    mutex.release()
                else:
                    attempted.set()
            return mutex.__enter__()

        def __exit__(self, *args):
            return mutex.__exit__(*args)

    def verify(loaded):
        entered.set()
        assert release.wait(5)
        assert store._conn.in_transaction
        return original_verify(loaded)

    monkeypatch.setattr(store._source_lifetime, 'mutex', ObservedMutex())
    monkeypatch.setattr(store, '_verify_loaded_event', verify)
    published = []
    monkeypatch.setattr(store, 'publish', lambda **kwargs: (published.append(kwargs) or SimpleNamespace(event_id=event.event_id), True))
    with ThreadPoolExecutor(max_workers=1) as reads, ThreadPoolExecutor(max_workers=1, thread_name_prefix='retry') as retries:
        read = reads.submit(store.get_verified_event, event.event_id)
        try:
            assert entered.wait(5)
            retry = retries.submit(store._retry_expiry_notices)
            assert attempted.wait(5)
            assert not retry.done()
        finally:
            release.set()
        assert read.result(timeout=5)[0].event_id == event.event_id
        retry.result(timeout=5)
    assert published[0]['causation_id'] == event.event_id
    assert store._conn.execute('SELECT count(*) FROM hitl_expiry_notices').fetchone()[0] == 1


@process_timeout
def test_deferred_rejection_hides_uncommitted_state(store, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                             payload={'from': 'codex', 'to': 'agy', 'summary': 'pending'}, skip_rbac=True)
    store._conn.execute("UPDATE events SET status='PENDING_APPROVAL', pending_until='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
    store._conn.commit()
    entered, release = threading.Event(), threading.Event()
    original = store._counter
    def pause(name, amount):
        if name == 'pending_approval':
            entered.set()
            assert release.wait(5)
        return original(name, amount)
    monkeypatch.setattr(store, '_counter', pause)
    monkeypatch.setattr('agentbus.store.check_approve_rbac', lambda *args, **kwargs: None)
    original_mutex = store._source_lifetime.mutex
    contended = threading.Event()
    class ObservedMutex:
        def __enter__(self):
            if threading.current_thread().name.startswith('verified'):
                acquired = original_mutex.acquire(blocking=False)
                if acquired:
                    original_mutex.release()
                else:
                    contended.set()
            return original_mutex.__enter__()
        def __exit__(self, *args):
            return original_mutex.__exit__(*args)
        def _is_owned(self):
            return original_mutex._is_owned()
    monkeypatch.setattr(store._source_lifetime, 'mutex', ObservedMutex())
    with ThreadPoolExecutor(max_workers=1) as pool, ThreadPoolExecutor(max_workers=1, thread_name_prefix='verified') as readers:
        expiry = pool.submit(store._defer_expired_rejection, event.event_id, '2026-01-01T00:00:00Z')
        try:
            assert entered.wait(5)
            reader = readers.submit(store.get_verified_event, event.event_id)
            assert contended.wait(5)
            assert not reader.done()
        finally:
            release.set()
        assert expiry.result(timeout=5)
        assert reader.result(timeout=5)[0].status == 'REJECTED'


@pytest.mark.parametrize('key,source,causation,producer,expected', [
    ('runner-ack:runner:7', '7', 7, 'codex', True),
    ('suspend-ack:runner:7', '7', 7, 'codex', True),
    ('ordinary-key', '7', 7, 'codex', False),
    ('runner-ack:runner:8', '7', 7, 'codex', False),
    ('runner-ack:runner:7', '7', 8, 'codex', False),
    ('runner-ack:runner:7', '7', 7, 'other', False),
    ('runner-ack:runner:07', '07', 7, 'codex', False),
    ('runner-ack:runner:7', '9' * 5000, 7, 'codex', False),
])
def test_companion_ack_replay_exception_requires_bound_identity(key, source, causation, producer, expected):
    import json
    row = {'topic': 'okf/handoff', 'idempotency_key': None, 'scoped_idempotency_key': key,
           'causation_id': causation, 'producer_id': producer,
           'payload': json.dumps({'from': 'codex', 'to': 'agy', 'summary': 'ack',
                                  'action': {'type': 'runner_ack', 'status': 'ops_only', 'source_event_id': source}})}
    assert EventStore._is_companion_ack_row(row) is expected


def test_stale_ack_shaped_event_with_ordinary_key_is_rejected(store, monkeypatch):
    from types import SimpleNamespace
    from agentbus.identity import IdentityError, VerificationResult
    from agentbus.runner.loop import companion_ack_payload
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(1, 'okf/handoff', 'agy', 'codex', 'work', {}, 'wake_file')
    payload = companion_ack_payload(producer_id='codex', reply_to='agy', summary='ordinary', wake=wake)
    args = dict(topic='okf/handoff', producer_id='codex', schema_version='1.0', payload=payload,
                causation_id=1, idempotency_key='ordinary-key', skip_rbac=True)
    event, _ = store.publish(**args)
    store._conn.execute("UPDATE events SET identity_envelope='{}' WHERE event_id=?", (event.event_id,))
    store._conn.commit()
    monkeypatch.setattr('agentbus.store.load_trust_state', lambda *a, **k: SimpleNamespace(mode='protected'))
    monkeypatch.setattr('agentbus.store.topic_restricted', lambda *a: True)
    checks = []
    def verify(*args, **kwargs):
        checks.append(kwargs['enforce_replay_window'])
        return VerificationResult(not checks[-1], 'codex', 'key', 1, 'envelope_stale' if checks[-1] else None)
    monkeypatch.setattr('agentbus.store.verify_envelope', verify)
    original = store._authoritative_event_from_row
    def stored(row, **kwargs):
        with monkeypatch.context() as patch:
            patch.setattr('agentbus.store.identity_configured', lambda *_: True)
            return original(row, **kwargs)
    monkeypatch.setattr(store, '_authoritative_event_from_row', stored)
    with pytest.raises(IdentityError, match='unverified_duplicate_record'):
        store.publish(**args)
    assert checks == [True]
