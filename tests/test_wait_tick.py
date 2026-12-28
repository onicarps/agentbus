import hashlib
import json

import pytest

from agentbus.runner import wait_tick
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.store import EventStore


@pytest.mark.parametrize('value', ['abc', '42', True, 1.5, [], {}])
def test_await_drop_rejects_noninteger_causation(tmp_path, value):
    waits = WaitStore(tmp_path)
    with pytest.raises(ValueError, match='causation_id must be an integer'):
        wait_tick.register_wait_from_await_drop(
            tmp_path, runner_id='runner', producer_id='codex', chain_key='1', origin_event_id=1,
            await_data={'causation_id': value, 'expect_from': ['agy']}, waits=waits,
        )
    assert waits.list_waits() == []


def test_wait_predicate_accepts_null_and_integer_causation():
    assert WaitPredicate.from_dict({}).causation_id is None
    assert WaitPredicate.from_dict({'causation_id': None}).causation_id is None
    assert WaitPredicate.from_dict({'causation_id': 42}).causation_id == 42


def test_producer_tick_preserves_legacy_cursor_for_other_producer(tmp_path, monkeypatch):
    waits = WaitStore(tmp_path)
    for producer in ('a', 'b'):
        wait = waits.create(
            runner_id=producer, producer_id=producer, chain_key=producer,
            origin_event_id=100, predicate=WaitPredicate(from_any=['sender' if producer == 'a' else 'other']),
            wait_id=producer, timeout_hours=1,
        )
        wait.scan_from_event_id = None
        waits.save(wait)
    monkeypatch.setattr(
        wait_tick, 'fulfill_wait',
        lambda workspace, store, waits, wait, **kw: {
            'wait_id': wait.wait_id, 'fulfilled_by': kw['fulfilled_by'],
        },
    )
    with EventStore(tmp_path) as store:
        event, _ = store.publish(
            topic='okf/handoff', producer_id='sender', schema_version='1.0',
            payload={'from': 'sender', 'to': 'a', 'summary': 'reply'},
            skip_rbac=True, skip_intercept=True,
        )
        assert wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id='b') == []
        assert waits.get_cursor() == 0
        reply, _ = store.publish(
            topic='okf/handoff', producer_id='other', schema_version='1.0',
            payload={'from': 'other', 'to': 'b', 'summary': 'reply'},
            skip_rbac=True, skip_intercept=True,
        )
        result = wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id='b')
        assert [(item['wait_id'], item['fulfilled_by']) for item in result] == [('b', reply.event_id)]
        assert waits.get_cursor() == 0
        result = wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id='a')
        assert [(item['wait_id'], item['fulfilled_by']) for item in result] == [('a', event.event_id)]


def test_delivered_unbound_outbox_does_not_duplicate_resume(tmp_path):
    from agentbus.task_outbox import install_capture
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "sender", capabilities=("message",), topics=("okf/handoff",))
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="r", producer_id="r", chain_key="r", origin_event_id=1,
                        predicate=WaitPredicate(from_any=["sender"]), wait_id="w", timeout_hours=1,
                        intake_hint={"mode": "task_inbox", "inbox_path": ".agentbus/inbox.db"})
    with EventStore(tmp_path) as store:
        install_capture(store._conn, [("r", "sender")])
        event, _ = store.publish(topic="okf/handoff", producer_id="sender", schema_version="1.0",
                                 payload={"from": "sender", "to": "r", "summary": "reply"},
                                 skip_rbac=True, skip_intercept=True)
        envelope = store._conn.execute("SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0]
        digest = hashlib.sha256(envelope.encode("utf-8")).hexdigest()
        assert store._conn.execute("UPDATE inbox_outbox SET state='DELIVERED', envelope_digest=? WHERE event_id=?",
                                   (digest, event.event_id)).rowcount == 1
        store._conn.commit()
        with pytest.raises(ValueError, match="delivery unavailable"):
            wait_tick.deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id, payload={}, causation_id=None)
        assert store._conn.execute("SELECT count(*) FROM events").fetchone()[0] == 1
    assert waits.load("w").status == "pending"
    assert not (tmp_path / ".agentbus" / "inbox.db").exists()


@pytest.mark.parametrize("data,expected", [(b"\xff", UnicodeDecodeError), (b"{", json.JSONDecodeError),
                                         (b"[]", ValueError), (b'{"wait_id":"w"}', ValueError),
                                         (b"[" * 10000, ValueError)])
def test_corrupt_wait_is_not_overwritten(tmp_path, data, expected):
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="r", producer_id="r", chain_key="c", origin_event_id=1,
                        predicate=WaitPredicate(), wait_id="w")
    path = waits.path_for("w")
    path.write_bytes(data)
    loaded = waits.load("w")
    if data == b'{"wait_id":"w"}':
        assert loaded is not None and loaded.wait_id == "w"
    else:
        assert loaded is None
    for action in (
        lambda: waits.create(runner_id="r", producer_id="r", chain_key="c", origin_event_id=1,
                             predicate=WaitPredicate(), wait_id="w"),
        lambda: waits.mark_terminal(wait, status="fulfilled"),
        lambda: waits.confirm_registration("w"),
        lambda: waits.save(wait),
    ):
        with pytest.raises(expected) as error:
            action()
        assert type(error.value) is expected
        assert path.read_bytes() == data
    with EventStore(tmp_path) as event_store:
        assert wait_tick.tick_waits(tmp_path, event_store, waits=waits) == []
    assert path.read_bytes() == data


def test_tick_skips_wait_with_non_string_status(tmp_path):
    import json
    waits = WaitStore(tmp_path)
    for wait_id in ('w', 'control'):
        waits.create(runner_id='r', producer_id='r', chain_key='c', origin_event_id=0,
                     predicate=WaitPredicate(from_any=['sender']), wait_id=wait_id, timeout_hours=1)
    path = waits.path_for('w')
    data = json.loads(path.read_text())
    data['status'] = []
    path.write_text(json.dumps(data))
    with EventStore(tmp_path) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='sender', schema_version='1.0',
                                 payload={'from': 'sender', 'to': 'r', 'summary': 'reply'},
                                 skip_rbac=True, skip_intercept=True)
        result = wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id='r')
    assert len(result) == 1 and result[0]['fulfilled_by'] == event.event_id
    assert waits.load('control').status == 'fulfilled'
    with pytest.raises(ValueError, match='invalid wait status'):
        waits._load_strict('w')
    assert json.loads(path.read_text())['status'] == []


@pytest.mark.parametrize('field', ['resume_published', 'intake_delivered'])
def test_load_strict_rejects_non_bool_progress_flags(tmp_path, field):
    import json
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='c', origin_event_id=1,
                 predicate=WaitPredicate(), wait_id='w')
    path = waits.path_for('w')
    data = json.loads(path.read_text())
    data[field] = 'false'
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match=field):
        waits._load_strict('w')


def test_tick_threads_high_water_mark_to_fulfillment(tmp_path, monkeypatch):
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='c', origin_event_id=0,
                 predicate=WaitPredicate(from_any=['sender']), wait_id='w', timeout_hours=1)
    seen = []
    def fulfill(workspace, store, waits, wait, **kwargs):
        seen.append(kwargs['high_water_mark'])
        return None
    monkeypatch.setattr(wait_tick, 'fulfill_wait', fulfill)
    with EventStore(tmp_path) as store:
        store.publish(topic='okf/handoff', producer_id='sender', schema_version='1.0',
                      payload={'from': 'sender', 'to': 'r', 'summary': 'reply'},
                      skip_rbac=True, skip_intercept=True)
        wait_tick.tick_waits(tmp_path, store, waits=waits, high_water_mark=7)
    assert seen == [7]


@pytest.mark.parametrize('corruption', ['deep', 'predicate_type'])
def test_tick_skips_wait_corrupted_during_scan(tmp_path, monkeypatch, corruption):
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='c', origin_event_id=0,
                 predicate=WaitPredicate(from_any=['other']), wait_id='w', timeout_hours=1)
    path = waits.path_for('w')
    if corruption == 'deep':
        corrupted = '[' * 10000 + ']' * 10000
    else:
        data = json.loads(path.read_text())
        data['predicate']['from_any'] = 7
        corrupted = json.dumps(data)
    original = waits.advance_scan_cursor
    def corrupt_before_advance(wait_id, cursor):
        path.write_text(corrupted)
        original(wait_id, cursor)
    monkeypatch.setattr(waits, 'advance_scan_cursor', corrupt_before_advance)
    with EventStore(tmp_path) as store:
        store.publish(topic='okf/handoff', producer_id='sender', schema_version='1.0',
                      payload={'from': 'sender', 'to': 'r', 'summary': 'reply'},
                      skip_rbac=True, skip_intercept=True)
        assert wait_tick.tick_waits(tmp_path, store, waits=waits) == []
    assert path.read_text() == corrupted


def test_blank_legacy_runner_claims_producer_delivery(tmp_path):
    waits = WaitStore(tmp_path)
    with pytest.raises(ValueError, match="runner_id"):
        waits.create(runner_id="", producer_id="r", chain_key="c", origin_event_id=1, predicate=WaitPredicate())
    wait = waits.create(runner_id="r", producer_id="r", chain_key="c", origin_event_id=0, predicate=WaitPredicate(from_any=["sender"]), wait_id="legacy")
    path = waits.path_for(wait.wait_id)
    data = json.loads(path.read_text())
    data["runner_id"] = ""
    path.write_text(json.dumps(data))
    with EventStore(tmp_path) as store:
        event, _ = store.publish(topic="okf/handoff", producer_id="sender", schema_version="1.0", payload={"from": "sender", "to": "r", "summary": "reply"}, skip_rbac=True, skip_intercept=True)
        result = wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id="r")
    assert result and result[0]["fulfilled_by"] == event.event_id
    assert waits.load("legacy").status == "fulfilled"


@pytest.mark.parametrize('case', ['valid', 'revoked', 'payload', 'causation'])
def test_aged_resume_retry_requires_exact_currently_trusted_event(tmp_path, monkeypatch, case):
    from types import SimpleNamespace
    from agentbus.identity import IdentityError, VerificationResult
    from agentbus.runner.wait_store import build_resume_payload, resume_idempotency_key

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='r', producer_id='r', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(from_any=['sender']), wait_id='w', timeout_hours=1)
    payload = build_resume_payload(wait, fulfilled_by=7, status='ok', reason='reply')
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                                 payload=payload, causation_id=1,
                                 idempotency_key=resume_idempotency_key(wait.wait_id, 7),
                                 skip_rbac=True, skip_intercept=True)
        store._conn.execute("UPDATE events SET identity_envelope='{}' WHERE event_id=?", (event.event_id,))
        if case == 'payload':
            store._conn.execute("UPDATE events SET payload='{}' WHERE event_id=?", (event.event_id,))
        elif case == 'causation':
            store._conn.execute('UPDATE events SET causation_id=2 WHERE event_id=?', (event.event_id,))
        store._conn.commit()
        def stale(*args, **kwargs):
            raise IdentityError('403 Forbidden: unverified_duplicate_record')
        monkeypatch.setattr(store, 'publish', stale)
        monkeypatch.setattr('agentbus.store.identity_configured', lambda *_: True)
        monkeypatch.setattr('agentbus.store.load_trust_state', lambda *a, **k: SimpleNamespace(mode='protected'))
        monkeypatch.setattr('agentbus.store.topic_restricted', lambda *a: True)
        checks = []
        def verify(*args, **kwargs):
            checks.append(kwargs['enforce_replay_window'])
            valid = case != 'revoked'
            return VerificationResult(valid, 'agentbus', 'key', 1, None if valid else 'key_revoked')
        monkeypatch.setattr('agentbus.store.verify_envelope', verify)
        if case == 'valid':
            recovered, duplicate = wait_tick._publish_resume(store, wait, fulfilled_by=7, status='ok', reason='reply')
            assert duplicate and recovered.event_id == event.event_id
        else:
            with pytest.raises(IdentityError, match='unverified_duplicate_record'):
                wait_tick._publish_resume(store, wait, fulfilled_by=7, status='ok', reason='reply')
        assert checks == ([] if case in ('payload', 'causation') else [False])


@pytest.mark.parametrize('case', ['valid', 'revoked', 'tampered'])
def test_protected_aged_resume_recovers_after_progress_write_failure(tmp_path, monkeypatch, case):
    from datetime import datetime, timedelta
    import agentbus.identity as identity
    from agentbus.identity import IdentityError, bootstrap_workspace_identity, enroll_identity, revoke_identity_key, set_policy_mode
    from agentbus.task_inbox import TaskInbox
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agentbus', capabilities=('message',), topics=('okf/handoff',))
    set_policy_mode(tmp_path, 'protected')
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='r', producer_id='r', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(from_any=['sender']), wait_id='aged', timeout_hours=1,
                        intake_hint={'mode': 'task_inbox', 'inbox_path': '.agentbus/task_inbox.db'})
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('r', 'agentbus')], workspace=tmp_path)
        original_save = waits.save_progress
        def fail_save(current):
            raise OSError('progress unavailable')
        monkeypatch.setattr(waits, 'save_progress', fail_save)
        with pytest.raises(OSError, match='progress unavailable'):
            wait_tick.fulfill_wait(tmp_path, store, waits, wait, fulfilled_by=7, status='ok', reason='reply')
        row = store._conn.execute("SELECT event_id,identity_envelope FROM events WHERE producer_id='agentbus'").fetchone()
        assert row is not None
        original_id = row[0]
        key_id = json.loads(row[1])['signed']['key_id']
        assert waits.load('aged').status == 'fulfilling' and not waits.load('aged').resume_published
        monkeypatch.setattr(waits, 'save_progress', original_save)
        class FutureDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(hours=2)
        monkeypatch.setattr(identity, 'datetime', FutureDateTime)
        assert store.get_verified_event(original_id)[1].reason == 'envelope_stale'
        if case != 'valid':
            if case == 'revoked':
                revoke_identity_key(tmp_path, key_id)
            else:
                envelope = json.loads(row[1])
                envelope['signed']['nonce'] = 'tampered'
                store._conn.execute('UPDATE events SET identity_envelope=? WHERE event_id=?', (json.dumps(envelope), original_id))
                store._conn.commit()
            with pytest.raises(IdentityError):
                wait_tick.fulfill_wait(tmp_path, store, waits, waits.load('aged'),
                                       fulfilled_by=7, status='ok', reason='reply')
            recovered = waits.load('aged')
            assert recovered.status == 'fulfilling' and not recovered.intake_delivered
            with TaskInbox(tmp_path / '.agentbus' / 'task_inbox.db', workspace=tmp_path) as inbox:
                assert inbox.list_tasks() == []
        else:
            result = wait_tick.fulfill_wait(tmp_path, store, waits, waits.load('aged'),
                                            fulfilled_by=7, status='ok', reason='reply')
            assert result is not None and result['resume_event_id'] == original_id
            assert waits.load('aged').status == 'fulfilled'
            with TaskInbox(tmp_path / '.agentbus' / 'task_inbox.db', workspace=tmp_path) as inbox:
                assert [task['event_id'] for task in inbox.list_tasks()] == [original_id]
        assert store._conn.execute("SELECT count(*) FROM events WHERE producer_id='agentbus'").fetchone()[0] == 1


@pytest.mark.parametrize('published,delivered,event_id', [(False, True, None), (True, False, None), (True, True, 0)])
def test_corrupt_fulfillment_progress_never_drops_wake(tmp_path, published, delivered, event_id):
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='1', origin_event_id=1,
                 predicate=WaitPredicate(from_any=['sender']), wait_id='corrupt', timeout_hours=1)
    path = waits.path_for('corrupt')
    data = json.loads(path.read_text())
    data.update(status='fulfilling', fulfilled_by=7, resume_published=published,
                intake_delivered=delivered, resume_event_id=event_id)
    raw = json.dumps(data)
    path.write_text(raw)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert wait_tick.tick_waits(tmp_path, store, waits=waits) == []
        assert store._conn.execute('SELECT count(*) FROM events').fetchone()[0] == 0
    assert path.read_text() == raw
    with pytest.raises(ValueError):
        waits._load_strict('corrupt')


def test_recovery_rejects_fulfilling_wait_without_fulfillment_id(tmp_path):
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='1', origin_event_id=1,
                 predicate=WaitPredicate(), wait_id='corrupt', timeout_hours=1)
    path = waits.path_for('corrupt')
    data = json.loads(path.read_text())
    data.update(status='fulfilling', fulfilled_by=None)
    raw = json.dumps(data)
    path.write_text(raw)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert wait_tick.tick_waits(tmp_path, store, waits=waits) == []
        assert store._conn.execute('SELECT count(*) FROM events').fetchone()[0] == 0
    assert path.read_text() == raw


def test_wait_listing_rejects_filename_identity_mismatch(tmp_path):
    waits = WaitStore(tmp_path)
    waits.create(runner_id='b', producer_id='b', chain_key='b', origin_event_id=1,
                 predicate=WaitPredicate(), wait_id='b', timeout_hours=1)
    record = json.loads(waits.path_for('b').read_text())
    record['producer_id'] = 'a'
    waits.path_for('a').write_text(json.dumps(record))
    assert [(wait.wait_id, wait.producer_id) for wait in waits.list_waits()] == [('b', 'b')]
