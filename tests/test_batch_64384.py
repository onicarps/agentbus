import json
import os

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


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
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


def _restore_ack_marker(tmp_path, cfg, eid):
    return loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id}, eid, fallback_runner_id=cfg.runner_id,
    ) / 'restore-ack.json'


def _companion_acks(tmp_path, eid):
    with EventStore(tmp_path) as store:
        rows = store._conn.execute(
            "SELECT event_id, payload FROM events WHERE causation_id=? AND producer_id='hermes' AND topic='okf/handoff'", (eid,)).fetchall()
    return [(row[0], json.loads(row[1])['summary']) for row in rows]


def _restored_suspend(tmp_path, monkeypatch, register):
    """Run one suspended turn after a snapshot, then restore that snapshot."""
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox
    cfg = setup(tmp_path)
    eid = publish(tmp_path, 'work')
    enqueue_wake(tmp_path / '.agentbus/WAKE.hermes.json', {'event_id': eid})
    with TaskInbox(tmp_path / 'inbox.db'):
        pass
    with EventStore(tmp_path) as store:
        snap = task_backup.backup_paired_databases(store.db_path, tmp_path / 'inbox.db', tmp_path / 'snapshot')
    calls = []

    class Adapter:
        def start_turn(self, wake, **kw):
            calls.append(wake.event_id)
            return TurnResult(ok=True, status='suspended', summary='waiting', detail={'await': {}})
    monkeypatch.setattr(loop, 'get_adapter', lambda *a, **kw: Adapter())
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', register)
    loop.run_once(tmp_path, cfg)
    task_backup.restore_paired_databases(tmp_path, tmp_path / 'inbox.db', snap, actor='op', reason='test')
    marker = _restore_ack_marker(tmp_path, cfg, eid)
    assert marker.exists()
    assert _companion_acks(tmp_path, eid) == []
    return cfg, eid, marker, calls


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
def test_restored_suspend_ack_waits_for_checkpoint_wait_registration(tmp_path, monkeypatch):
    from agentbus.runner.wait_store import WaitStore
    register = loop.register_wait_from_await_drop

    def unavailable(*args, **kwargs):
        raise OSError('temporary failure')
    cfg, eid, marker, calls = _restored_suspend(tmp_path, monkeypatch, unavailable)
    assert calls == [eid]
    assert WaitStore(tmp_path).list_waits(status=None) == []
    with EventStore(tmp_path) as store:
        assert loop._reconcile_restore_acks(tmp_path, cfg, store) == []
    assert marker.exists()
    assert _companion_acks(tmp_path, eid) == []
    loop.run_once(tmp_path, cfg)
    assert marker.exists()
    assert _companion_acks(tmp_path, eid) == []
    assert calls == [eid]

    acks_at_registration = []

    def recorded(*args, **kwargs):
        acks_at_registration.append(_companion_acks(tmp_path, eid))
        return register(*args, **kwargs)
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', recorded)
    results = [r for r in loop.run_once(tmp_path, cfg) if r['status'] != 'wait_tick']
    assert [(r['event_id'], r['status']) for r in results] == [(eid, 'suspended')]
    assert acks_at_registration == [[]]
    assert calls == [eid]
    waits = WaitStore(tmp_path).list_waits(status=None)
    assert [(w.wait_id, w.origin_event_id) for w in waits] == [(results[0]['wait_id'], eid)]
    acks = _companion_acks(tmp_path, eid)
    assert len(acks) == 1 and acks[0][1].startswith('RUNNER_SUSPEND:')
    loop.run_once(tmp_path, cfg)
    assert not marker.exists()
    assert _companion_acks(tmp_path, eid) == acks
    assert calls == [eid]


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
@pytest.mark.parametrize('registration', ['matching', 'foreign_origin', 'foreign_runner', 'missing', 'different_wait'])
def test_restored_suspend_ack_requires_matching_wait_registration(tmp_path, monkeypatch, registration):
    from agentbus.runner.wait_store import WaitStore
    cfg, eid, marker, calls = _restored_suspend(tmp_path, monkeypatch, loop.register_wait_from_await_drop)
    waits = WaitStore(tmp_path)
    [wait] = waits.list_waits(status=None)
    if registration == 'foreign_origin':
        wait.origin_event_id = eid + 100
        waits.save(wait)
    elif registration == 'foreign_runner':
        wait.runner_id = 'other-runner'
        waits.save(wait)
    elif registration in ('missing', 'different_wait'):
        waits.path_for(wait.wait_id).unlink()
        if registration == 'different_wait':
            wait.wait_id = 'different-wait'
            waits.save(wait)
    monkeypatch.setattr(loop, 'get_adapter', lambda *a, **kw: pytest.fail('turn re-executed'))
    results = [r for r in loop.run_once(tmp_path, cfg) if r['status'] != 'wait_tick']
    acks = _companion_acks(tmp_path, eid)
    if registration == 'matching':
        assert len(acks) == 1 and acks[0][1].startswith('RUNNER_SUSPEND:')
        assert [(r['event_id'], r['status'], r['turn_status']) for r in results] == [
            (eid, 'restored_ack', 'suspended')]
        assert results[0]['ack_event_id'] == acks[0][0]
        assert not marker.exists()
    else:
        assert acks == []
        assert results == []
        assert marker.exists()
    assert calls == [eid]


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


@pytest.mark.skipif(os.name == 'nt', reason='Windows restore remains disabled')
def test_restore_ack_after_source_retention_prunes_event(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone
    from agentbus import task_backup
    from agentbus.task_inbox import TaskInbox
    import agentbus.store as store_module

    cfg = setup(tmp_path)
    eid = publish(tmp_path, 'work')
    enqueue_wake(tmp_path / '.agentbus/WAKE.hermes.json', {'event_id': eid})
    with TaskInbox(tmp_path / 'inbox.db'):
        pass
    with EventStore(tmp_path) as store:
        snap = task_backup.backup_paired_databases(store.db_path, tmp_path / 'inbox.db', tmp_path / 'snapshot')
    class Adapter:
        def start_turn(self, *args, **kwargs):
            return TurnResult(summary='finished')
    monkeypatch.setattr(loop, 'get_adapter', lambda *a, **kw: Adapter())
    loop.run_once(tmp_path, cfg)
    task_backup.restore_paired_databases(tmp_path, tmp_path / 'inbox.db', snap, actor='op', reason='test')
    marker = _restore_ack_marker(tmp_path, cfg, eid)
    assert marker.exists()
    class Future(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(timezone.utc) + timedelta(days=30)
    with EventStore(tmp_path, auto_prune=False) as store:
        with monkeypatch.context() as patch:
            patch.setattr(store_module, 'datetime', Future)
            assert store.prune_expired() > 0
        assert store.get_verified_event(eid)[0] is None
        reconciled = loop._reconcile_restore_acks(tmp_path, cfg, store)
        assert len(reconciled) == 1
    assert not marker.exists()
    acks = _companion_acks(tmp_path, eid)
    assert len(acks) == 1
    assert reconciled[0]['ack_event_id'] == acks[0][0]
    assert 'finished' in acks[0][1]
