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
