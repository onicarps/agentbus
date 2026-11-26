import pytest

from agentbus.runner import loop
from agentbus.runner.intake import iter_queue_envelopes, read_file_intake
from agentbus.runner.types import TurnResult
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake
from test_durable_wakes import publish, setup


def test_bad_json_intake_is_quarantined_or_skipped(tmp_path):
    path = tmp_path / 'WAKE.json'
    enqueue_wake(path, {'event_id': 1})
    entry = next((tmp_path / 'WAKE.json.d').glob('*.json'))
    entry.write_text('{"event_id":1,"payload":{"x":NaN}}')
    path.write_text('{"event_id":2,"payload":{"x":Infinity}}')
    assert read_file_intake(path, set()) == []
    assert list(entry.parent.glob('*.corrupt-*'))
    queue = tmp_path / 'queue'
    queue.write_text('{"event_id":2,"payload":{"x":NaN}}\n' + '[' * 2000 + '0' + ']' * 2000 + '\n' + '{"event_id":3}\n')
    assert [wake.event_id for wake in iter_queue_envelopes(queue, set())] == [3]
    from agentbus.wake_queue import _complete_records
    assert len(list(_complete_records(queue.read_bytes()))) == 2


def test_batch_continues_after_invalid_candidate(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    ids = [publish(tmp_path, str(i)) for i in range(2)]
    for eid in ids:
        enqueue_wake(tmp_path / '.agentbus/WAKE.hermes.json', {'event_id': eid})
    original = loop.process_envelope
    def process(*args, **kwargs):
        if args[2].event_id == ids[0]:
            raise ValueError('invalid')
        return original(*args, **kwargs)
    monkeypatch.setattr(loop, 'process_envelope', process)
    ticks = []
    monkeypatch.setattr(loop, 'tick_waits', lambda *a: ticks.append(True) or [])
    assert [x['event_id'] for x in loop.run_once(tmp_path, cfg)] == ids[1:]
    assert ticks == [True]


def test_signed_payload_numeric_types_differ():
    from agentbus.task_outbox import _handoff_payload_matches_signature
    envelope = {'topic': 'okf/handoff', 'payload': {'x': 1},
                'identity_envelope': {'signed': {'payload': {'x': True}}}}
    assert not _handoff_payload_matches_signature(envelope)
    envelope['payload']['x'] = True
    assert _handoff_payload_matches_signature(envelope)


@pytest.mark.parametrize('suppress,snapshot_after', [(False, False), (False, True), (True, False)])
def test_restore_done_checkpoint_ack_reconciliation(tmp_path, monkeypatch, suppress, snapshot_after):
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox
    cfg = setup(tmp_path)
    eid = publish(tmp_path, 'work')
    enqueue_wake(tmp_path / '.agentbus/WAKE.hermes.json', {'event_id': eid})
    with TaskInbox(tmp_path / 'inbox.db'):
        pass
    def snapshot():
        with EventStore(tmp_path) as store:
            return task_backup.backup_paired_databases(store.db_path, tmp_path / 'inbox.db', tmp_path / 'snapshot')
    if not snapshot_after:
        snap = snapshot()
    class Adapter:
        def start_turn(self, *a, **kw):
            return TurnResult(summary='finished', suppress_ack=suppress)
    monkeypatch.setattr(loop, 'get_adapter', lambda *a, **kw: Adapter())
    loop.run_once(tmp_path, cfg)
    if snapshot_after:
        snap = snapshot()
    task_backup.restore_paired_databases(tmp_path, tmp_path / 'inbox.db', snap, actor='op', reason='test')
    monkeypatch.setattr(loop, 'get_adapter', lambda *a, **kw: pytest.fail('turn re-executed'))
    results = loop.run_once(tmp_path, cfg)
    assert bool(results) is (not suppress and not snapshot_after)
    with EventStore(tmp_path) as store:
        ack = store._conn.execute('SELECT count(*) FROM events WHERE scoped_idempotency_key=?', (f'runner-ack:{cfg.runner_id}:{eid}',)).fetchone()[0]
    assert ack == (0 if suppress else 1)


def test_quarantine_rejects_type_coercion_in_signed_payload():
    import hashlib
    import json
    from agentbus.task_outbox import _validate_quarantine_body
    signed = {'topic': 'okf/handoff', 'producer_id': 'agy', 'schema_version': '1.0',
              'trace_id': None, 'causation_id': None,
              'payload': {'from': 'agy', 'to': 'codex', 'flag': True}}
    body = json.dumps({'event_id': 1, 'topic': 'okf/handoff', 'producer_id': 'agy',
                       'schema_version': '1.0', 'verification_status': 'verified',
                       'payload': {'from': 'agy', 'to': 'codex', 'flag': 1},
                       'identity_envelope': {'signed': signed, 'signature': 'sig'}})
    with pytest.raises(ValueError, match='identity mismatch'):
        _validate_quarantine_body(body, hashlib.sha256(body.encode()).hexdigest(), 1, 'codex', body)
