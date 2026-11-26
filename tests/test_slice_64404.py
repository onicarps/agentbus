from dataclasses import replace

import pytest

from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.task_broker import TaskBroker
from agentbus.task_inbox import TaskInbox


def test_broker_handoff_marks_only_once(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'alice', {})
        broker = TaskBroker(inbox)
        session = broker.open_session('alice')
        original = inbox._deliver_claim
        calls = []

        def deliver(claim, **kwargs):
            calls.append(claim)
            return original(claim, **kwargs)

        monkeypatch.setattr(inbox, '_deliver_claim', deliver)
        assert broker.claim(session, 'alice', 'worker') is not None
        assert len(calls) == 1


def test_wait_progress_merges_stale_copies_and_rejects_conflicts(tmp_path):
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='r', producer_id='p', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(from_any=['agy']), reason='test', timeout_hours=1)
    current = waits.claim_fulfillment(wait.wait_id, fulfilled_by=2, resume_status='ok', reason='matched')
    stale = replace(current)
    current.resume_published = True
    current.resume_event_id = 99
    waits.save_progress(current)
    stale.intake_delivered = True
    merged = waits.save_progress(stale)
    assert merged.resume_published and merged.intake_delivered and merged.resume_event_id == 99
    stale.resume_event_id = 100
    with pytest.raises(ValueError, match='resume_event_id'):
        waits.save_progress(stale)
    assert waits.load(wait.wait_id).resume_event_id == 99


def test_malformed_checkpoint_does_not_block_other_wakes(tmp_path, monkeypatch):
    from agentbus.runner import loop
    from agentbus.wake_mailbox import enqueue_wake
    from test_durable_wakes import publish, setup

    cfg = setup(tmp_path)
    first, second = publish(tmp_path, 'first'), publish(tmp_path, 'second')
    path = tmp_path / '.agentbus/WAKE.hermes.json'
    enqueue_wake(path, {'event_id': first})
    enqueue_wake(path, {'event_id': second})
    checkpoint = loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id}, first,
        fallback_runner_id=cfg.runner_id,
    ) / 'turn.json'
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    checkpoint.write_text('null')
    ticks = []
    monkeypatch.setattr(loop, 'tick_waits', lambda *args: ticks.append(True) or [])
    results = loop.run_once(tmp_path, cfg)
    assert [r['event_id'] for r in results] == [second]
    assert checkpoint.read_text() == 'null'
    assert ticks == [True]


def test_failed_broker_handoff_leaves_grant_undelivered(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'alice', {})
        broker = TaskBroker(inbox)
        session = broker.open_session('alice')
        grants = []

        def interrupted(claim, **kwargs):
            grants.append(claim)
            return None

        monkeypatch.setattr(inbox, '_deliver_claim', interrupted)
        assert broker.claim(session, 'alice', 'worker') is None
        grant = grants[0]
        assert inbox.requeue_expired(grant, now_ms=grant.lease_until_ms, actor='operator')
        details = inbox.task_details(grant.task_id)
        assert details['consecutive_crashes'] == details['consecutive_unknown'] == 0
        assert not broker._claims and not broker._task_tokens


def test_transient_wait_registration_preserves_suspended_checkpoint(tmp_path, monkeypatch):
    import json
    from agentbus.runner import loop
    from agentbus.runner.types import TurnResult
    from agentbus.wake_mailbox import enqueue_wake
    from test_durable_wakes import publish, setup

    cfg = setup(tmp_path)
    eid = publish(tmp_path, 'suspend')
    enqueue_wake(tmp_path / '.agentbus/WAKE.hermes.json', {'event_id': eid})
    calls = []

    class Adapter:
        def start_turn(self, *args, **kwargs):
            calls.append(True)
            return TurnResult(status='suspended', summary='suspended', detail={'await': {}})

    monkeypatch.setattr(loop, 'get_adapter', lambda *args, **kwargs: Adapter())
    original = loop.register_wait_from_await_drop

    def unavailable(*args, **kwargs):
        raise OSError('temporary')

    monkeypatch.setattr(loop, 'register_wait_from_await_drop', unavailable)
    with pytest.raises(OSError, match='temporary'):
        loop.run_once(tmp_path, cfg)
    checkpoint = loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id}, eid,
        fallback_runner_id=cfg.runner_id,
    ) / 'turn.json'
    assert json.loads(checkpoint.read_text())['result']['status'] == 'suspended'
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', original)
    assert loop.run_once(tmp_path, cfg)[0]['status'] == 'suspended'
    assert calls == [True]
