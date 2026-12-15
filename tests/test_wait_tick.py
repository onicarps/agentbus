import pytest

from agentbus.runner import wait_tick
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.store import EventStore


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
    import sqlite3
    import pytest

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="r", producer_id="r", chain_key="r", origin_event_id=1,
                        predicate=WaitPredicate(from_any=["sender"]), wait_id="w", timeout_hours=1,
                        intake_hint={"mode": "task_inbox", "inbox_path": ".agentbus/inbox.db"})
    with EventStore(tmp_path):
        pass
    with sqlite3.connect(tmp_path / ".agentbus" / "events.db") as db:
        db.execute("CREATE TABLE inbox_outbox (event_id INTEGER, recipient TEXT, state TEXT)")
        db.execute("INSERT INTO inbox_outbox VALUES (2, 'r', 'DELIVERED')")
    with pytest.raises(ValueError, match="delivery unavailable"):
        wait_tick.deliver_resume_intake(tmp_path, wait, resume_event_id=2, payload={}, causation_id=None)
    assert not (tmp_path / ".agentbus" / "inbox.db").exists()


@pytest.mark.parametrize("data", [b"\xff", b"{", b"[]", b'{"wait_id":"w"}', b"[" * 2000])
def test_corrupt_wait_is_not_overwritten(tmp_path, data):
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="r", producer_id="r", chain_key="c", origin_event_id=1,
                        predicate=WaitPredicate(), wait_id="w")
    path = waits.path_for("w")
    path.write_bytes(data)
    if data != b'{"wait_id":"w"}':
        assert waits.load("w") is None
    for action in (
        lambda: waits.create(runner_id="r", producer_id="r", chain_key="c", origin_event_id=1,
                             predicate=WaitPredicate(), wait_id="w"),
        lambda: waits.mark_terminal(wait, status="fulfilled"),
        lambda: waits.confirm_registration("w"),
        lambda: waits.save(wait),
    ):
        with pytest.raises((ValueError, RecursionError)):
            action()
        assert path.read_bytes() == data


def test_tick_skips_wait_with_non_string_status(tmp_path):
    import json
    waits = WaitStore(tmp_path)
    waits.create(runner_id='r', producer_id='r', chain_key='c', origin_event_id=1,
                 predicate=WaitPredicate(), wait_id='w')
    path = waits.path_for('w')
    data = json.loads(path.read_text())
    data['status'] = []
    path.write_text(json.dumps(data))
    with EventStore(tmp_path) as store:
        assert wait_tick.tick_waits(tmp_path, store, waits=waits, producer_id='r') == []
    with pytest.raises(ValueError, match='invalid wait status'):
        waits._load_strict('w')
    assert json.loads(path.read_text())['status'] == []
