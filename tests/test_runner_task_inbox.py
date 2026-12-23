from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import threading
import time

import pytest

from agentbus.broker.server import BrokerApplication, BrokerServer
from agentbus.client import BrokerTransport
from agentbus.runner import load_runner_config, run_once
from agentbus.runner import loop
from agentbus.runner.adapters.echo import EchoAdapter
from agentbus.runner.types import TurnResult
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from test_broker import _workspace
from test_runner import _write_runner_yaml


@pytest.fixture
def broker_start(request):
    socket_dir = tempfile.TemporaryDirectory(prefix='ab-')
    request.addfinalizer(socket_dir.cleanup)

    def start(app):
        request.addfinalizer(app.close)
        server = BrokerServer(Path(socket_dir.name) / 's', app)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        def cleanup():
            server.shutdown()
            server.server_close()
            thread.join()
        request.addfinalizer(cleanup)
        return server, thread
    return start


def setup_task(ws, recipient='hermes'):
    store = EventStore(ws)
    try:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': recipient, 'summary': 'work'}, skip_rbac=True)
    finally:
        store.close()
    inbox = TaskInbox(ws / '.agentbus/task_inbox.db', workspace=ws)
    inbox.enqueue(event.event_id, recipient, event.to_dict())
    inbox.close()
    return event.event_id


def config(ws, **intake):
    return load_runner_config(_write_runner_yaml(ws / 'runner.yaml', intake={'mode': 'task_inbox', **intake}))


def patch_main_thread_renew(monkeypatch, hook):
    """Route only calling-thread renewals through hook(call_index, renew).

    Heartbeat renewals run on another thread and must not consume the
    synchronous call index a test assigns to a specific lease check.
    """
    orig_renew = TaskInbox.renew
    main = threading.get_ident()
    calls = 0

    def renew(self, claim, **kwargs):
        nonlocal calls
        if threading.get_ident() != main:
            return orig_renew(self, claim, **kwargs)
        calls += 1
        return hook(calls, lambda: orig_renew(self, claim, **kwargs))

    monkeypatch.setattr(TaskInbox, 'renew', renew)


def setup_signed_task(ws, mode='protected'):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode

    bootstrap_workspace_identity(ws)
    for producer in ('agy', 'hermes'):
        enroll_identity(ws, producer, capabilities=('message',), topics=('okf/handoff',))
    if mode != 'audit':
        set_policy_mode(ws, mode)
    with EventStore(ws) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'signed work'})
        assert store.verify_event(event.event_id).verified
    with TaskInbox(ws / '.agentbus/task_inbox.db', workspace=ws) as inbox:
        inbox.enqueue(event.event_id, 'hermes', event.to_dict())
    return event

def test_config_and_path(tmp_path):
    cfg = config(tmp_path)
    assert cfg.intake.lease_ms == 60000
    assert cfg.intake.inbox_path == '.agentbus/task_inbox.db'
    cfg.intake.inbox_path = '../outside.db'
    with pytest.raises(ValueError, match='confined'):
        run_once(tmp_path, cfg)
    with pytest.raises(ValueError, match='lease'):
        config(tmp_path, lease_ms=10, renew_interval_ms=10)


def test_inbox_runner_rejects_external_artifact_root_before_claim(tmp_path):
    setup_task(tmp_path)
    cfg = config(tmp_path)
    cfg.runs_dir = str(tmp_path.parent / 'external-runs')
    with pytest.raises(ValueError, match='runs_dir must be confined'):
        run_once(tmp_path, cfg)
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'


@pytest.mark.parametrize('complete', [False, True])
def test_direct_inbox_wait_tick_preserves_completed_task_sla(tmp_path, complete):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        claim = inbox.claim('hermes', 'worker')
        if complete:
            assert inbox.complete(claim)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event_id,))
        store._conn.commit()
    WaitStore(tmp_path).create(runner_id='waiter', producer_id='hermes', chain_key='1', origin_event_id=1,
                               predicate=WaitPredicate(from_any=['agy']), wait_id='pending', scan_from_event_id=0)
    run_once(tmp_path, cfg)
    assert WaitStore(tmp_path).load('pending').status == 'pending'
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == 'PUBLISHED'
        assert store._conn.execute("SELECT count(*) FROM events WHERE topic='okf/dead-letter'").fetchone()[0] == 0


def test_direct_and_heartbeat(tmp_path, monkeypatch):
    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=1000, renew_interval_ms=30)
    original = loop.process_envelope
    def slow(*args, **kwargs):
        deadline = time.monotonic() + 5
        with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
            initial = inbox.list_tasks()[0]
            original_lease = initial['lease_until_ms']
            while time.monotonic() < deadline:
                task = inbox.list_tasks()[0]
                now_ms = int(time.time() * 1000)
                if now_ms > original_lease and task['lease_until_ms'] > now_ms:
                    break
                time.sleep(.01)
            else:
                pytest.fail('claim was not kept alive past its original lease deadline')
            assert task['status'] == 'CLAIMED'
            assert task['owner'] == initial['owner']
            assert task['fence'] == initial['fence']
            assert task['lease_until_ms'] > original_lease
        return original(*args, **kwargs)
    monkeypatch.setattr(loop, 'process_envelope', slow)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    inbox = TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
    try:
        assert inbox.list_tasks()[0]['status'] == 'DONE'
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='renew'").fetchone()[0] > 0
    finally:
        inbox.close()
    assert not list(tmp_path.rglob('*.done.ids'))
    assert not list(tmp_path.rglob('WAKE.*.json'))
    assert run_once(tmp_path, cfg) == []


def test_error_quarantines(tmp_path, monkeypatch):
    setup_task(tmp_path)
    def broken(*args, **kwargs):
        raise RuntimeError('turn broke')
    monkeypatch.setattr(loop, 'process_envelope', broken)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'quarantined'
    inbox = TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
    try:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'
    finally:
        inbox.close()


def test_rehydrate_oserror_defers_claim(tmp_path, monkeypatch):
    setup_task(tmp_path)
    def unavailable(*args, **kwargs):
        raise OSError('temporary storage error')
    monkeypatch.setattr(loop, 'rehydrate_wake', unavailable)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_deferred'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        task = inbox.list_tasks()[0]
        assert task['status'] == 'READY'
        counters = inbox._conn.execute('SELECT consecutive_crashes,consecutive_unknown FROM task_inbox').fetchone()
        assert tuple(counters) == (0, 0)
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='retry_deferred'").fetchone()[0] == 1


def test_missing_source_without_receipt_is_quarantined(tmp_path):
    event_id = setup_task(tmp_path)
    with EventStore(tmp_path) as store:
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event_id,))
        store._conn.commit()
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'quarantined'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


def test_pruned_delivered_receipt_runs_locally(tmp_path, monkeypatch):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        route_pending(store._conn, tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
        store._conn.commit()
    with EventStore(tmp_path, auto_prune=False) as check_store:
        assert check_store.get_event(event.event_id) is None
    wakes = []
    monkeypatch.setattr(loop, 'process_envelope', lambda workspace, cfg, wake, *a, **k: wakes.append(wake) or {'status': 'processed', 'ok': True})
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'processed'
    assert [(w.event_id, w.from_agent, w.to, w.summary, w.identity_verified) for w in wakes] == [(event.event_id, 'agy', 'hermes', 'work', True)]


def test_lost_lease_before_adapter_prevents_effect(tmp_path, monkeypatch):
    setup_task(tmp_path)
    called = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: called.append(True))
    original = loop.process_envelope
    def lose(*args, **kwargs):
        kwargs['lease_lost'].set()
        return original(*args, **kwargs)
    monkeypatch.setattr(loop, 'process_envelope', lose)
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert called == []
    assert not list(tmp_path.rglob('turn.json'))
    assert not list(tmp_path.rglob('result.json'))
    with EventStore(tmp_path) as store:
        assert store.latest_event_id() == 1
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


def test_stale_fence_rejected(tmp_path, monkeypatch):
    setup_task(tmp_path)
    def revoke(*args, **kwargs):
        inbox = TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
        try:
            inbox._conn.execute("UPDATE task_inbox SET fence=fence+1")
        finally:
            inbox.close()
        return {'status': 'processed', 'ok': True}
    monkeypatch.setattr(loop, 'process_envelope', revoke)
    with pytest.raises(RuntimeError, match='fence rejected'):
        run_once(tmp_path, config(tmp_path))


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_mode(tmp_path, monkeypatch, broker_start):
    ws, _, _ = _workspace(tmp_path)
    setup_task(ws, 'codex')
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    server, _ = broker_start(app)
    cfg = config(ws, broker_socket=str(server.socket_path))
    cfg.producer_id = 'codex'
    cfg.accept_to = ['codex']
    monkeypatch.setattr(loop, 'rehydrate_wake', lambda ws, store, wake, **kw: wake)
    used = []
    monkeypatch.setattr(loop, 'EventStore', lambda *a: pytest.fail('local event store opened'))
    monkeypatch.setattr(loop, 'process_envelope', lambda *a, **k: used.append(k['store']) or {'status': 'processed', 'ok': True})
    monkeypatch.setattr(loop, 'tick_waits', lambda *a: pytest.fail('local wait tick'))
    assert run_once(ws, cfg)[0]['status'] == 'processed'
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'
    assert isinstance(used[0], BrokerTransport)
    assert run_once(ws, cfg) == []


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_pruned_delivered_receipt(tmp_path, monkeypatch, broker_start):
    from agentbus.task_outbox import install_capture, route_pending

    ws, key, _ = _workspace(tmp_path)
    with EventStore(ws, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'codex')])
        event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                 payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True, signing_key_path=key)
        route_pending(store._conn, ws / '.agentbus/task_inbox.db', workspace=ws)
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
        store._conn.commit()
    with EventStore(ws, auto_prune=False) as check_store:
        assert check_store.get_event(event.event_id) is None
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    server, _ = broker_start(app)
    cfg = config(ws, broker_socket=str(server.socket_path))
    cfg.producer_id = 'codex'
    cfg.accept_to = ['codex']
    wakes = []
    monkeypatch.setattr(loop, 'process_envelope', lambda workspace, cfg, wake, *a, **k: wakes.append(wake) or {'status': 'processed', 'ok': True})
    monkeypatch.setattr(loop, 'tick_waits', lambda *a: [])
    assert run_once(ws, cfg)[0]['status'] == 'processed'
    assert [(w.event_id, w.from_agent, w.to, w.summary, w.identity_verified) for w in wakes] == [(event.event_id, 'codex', 'codex', 'work', True)]


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_processes_signed_task_with_real_callbacks(tmp_path, broker_start):
    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    result = run_once(ws, cfg)
    assert len(result) == 1 and result[0]['status'] == 'processed' and result[0]['ok']
    record = json.loads((ws / '.agentbus/runs/test-runner-1' / str(event.event_id) / 'result.json').read_text())
    assert record['result']['detail']['adapter'] == 'echo'
    assert record['result']['detail']['wake_summary'] == 'signed work'
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'
    with EventStore(ws) as store:
        events = store.poll('okf/handoff', since_id=event.event_id)['events']
        assert any(e['causation_id'] == event.event_id and e['payload'].get('action', {}).get('type') == 'runner_ack' for e in events)


def test_wait_tick_on_processing_and_idle(tmp_path, monkeypatch):
    setup_task(tmp_path)
    calls = []
    def tick(ws, store, **kwargs):
        assert callable(kwargs['_inbox_eligible']) and callable(kwargs['_inbox_fence'])
        calls.append(store)
        return [{'wait_id': 'w'}]
    monkeypatch.setattr(loop, 'tick_waits', tick)
    cfg = config(tmp_path)
    assert [r['status'] for r in run_once(tmp_path, cfg)] == ['processed', 'wait_tick']
    assert [r['status'] for r in run_once(tmp_path, cfg)] == ['wait_tick']
    assert len(calls) == 2


def test_wait_registration_retry_uses_checkpoint(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    calls = []
    def suspend(self, wake, budget_remaining):
        calls.append(wake.event_id)
        return TurnResult(ok=True, status='suspended', summary='waiting', detail={'await': {}})
    monkeypatch.setattr(EchoAdapter, 'start_turn', suspend)
    register = loop.register_wait_from_await_drop
    def unavailable(*args, **kwargs):
        raise OSError('temporary failure')
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', unavailable)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    inbox = TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
    try:
        assert inbox.list_tasks()[0]['status'] == 'READY'
        inbox._conn.execute("UPDATE task_inbox SET available_ms=0")
        inbox._conn.commit()
    finally:
        inbox.close()
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', register)
    assert run_once(tmp_path, cfg)[0]['status'] == 'suspended'
    assert calls == [event_id]


@pytest.mark.parametrize(('reason', 'expected'), [
    ('broker_unavailable', 'retry_deferred'),
    ('broker_store_busy', 'retry_deferred'),
    ('invalid_broker_response', 'quarantined'),
])
def test_broker_rehydration_errors_are_classified(tmp_path, monkeypatch, reason, expected):
    from agentbus.client import BrokerTransportError

    setup_task(tmp_path)
    def broken(*args, **kwargs):
        raise BrokerTransportError(reason)
    monkeypatch.setattr(loop, 'rehydrate_wake', broken)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == expected
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == ('READY' if expected == 'retry_deferred' else 'QUARANTINE')


def test_resume_delivery_to_configured_inbox_is_idempotent(tmp_path):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake

    cfg = config(tmp_path, inbox_path='.agentbus/custom.db')
    wait = SimpleNamespace(intake_hint=loop._intake_hint(cfg), producer_id=cfg.producer_id, runner_id='runner-a')
    args = dict(resume_event_id=123, payload={'from': 'agentbus', 'to': cfg.producer_id, 'summary': 'resume'}, causation_id=1)
    deliver_resume_intake(tmp_path, wait, **args)
    deliver_resume_intake(tmp_path, wait, **args)
    with TaskInbox(tmp_path / '.agentbus/custom.db', workspace=tmp_path) as inbox:
        tasks = inbox.list_tasks()
        assert len(tasks) == 1
        assert tasks[0]['event_id'] == 123
        assert tasks[0]['status'] == 'READY'
        assert inbox.claim(cfg.producer_id, 'foreign', runner_id='runner-b') is None
        assert inbox.claim(cfg.producer_id, 'owner', runner_id='runner-a') is not None
    assert not list(tmp_path.rglob('WAKE.*.json'))


def test_direct_resume_rejects_shadow_inbox(tmp_path):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.task_shadow import initialize_shadow

    cfg = config(tmp_path, inbox_path='.agentbus/custom.db')
    path = tmp_path / '.agentbus/custom.db'
    initialize_shadow(path, workspace=tmp_path)
    wait = SimpleNamespace(intake_hint=loop._intake_hint(cfg), producer_id=cfg.producer_id, runner_id='runner-a')
    with pytest.raises(ValueError, match='shadow inbox'):
        deliver_resume_intake(tmp_path, wait, resume_event_id=123,
                              payload={'from': 'agentbus', 'to': cfg.producer_id, 'summary': 'resume'}, causation_id=1)
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks() == []


def test_final_gate_rechecks_lease_after_sla_io(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    sla_read = []
    def lease_check():
        if sla_read:
            raise loop._LeaseLostError('lease expired during SLA read')
    def read_sla(*args, **kwargs):
        sla_read.append(True)
        return None
    monkeypatch.setattr(loop, '_sla_expiry_result', read_sla)
    with pytest.raises(loop._LeaseLostError, match='during SLA'):
        loop._final_start_gate(None, SimpleNamespace(source='resume'), '',
            deadline=datetime.now(timezone.utc) - timedelta(seconds=1), cleared=False,
            retained=False, inbox=True, retained_wake_check=None, lease_check=lease_check, lease_lost=None)


def test_final_gate_checks_sla_after_last_renewal(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    checks = []
    deadline = datetime.now(timezone.utc) + timedelta(seconds=30)
    class Clock:
        @staticmethod
        def now(tz):
            return deadline + timedelta(seconds=1) if len(checks) == 1 else deadline - timedelta(seconds=1)
    monkeypatch.setattr(loop, 'datetime', Clock)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: {'status': 'sla_expired'})
    result = loop._final_start_gate(None, SimpleNamespace(source='resume'), '',
        deadline=deadline, cleared=False, retained=False, inbox=True,
        retained_wake_check=None, lease_check=lambda: checks.append(True), lease_lost=None)
    assert result == {'status': 'sla_expired'}


def test_sla_read_error_is_local_only_for_legacy():
    from types import SimpleNamespace
    class Store:
        def expire_sla_breaches(self, **kwargs):
            pass
        def get_verified_event(self, *args, **kwargs):
            raise OSError('unavailable')
    with pytest.raises(loop._LegacyLiveReadError):
        loop._sla_expiry_result(Store(), SimpleNamespace(event_id=1))
    with pytest.raises(OSError):
        loop._sla_expiry_result(Store(), SimpleNamespace(event_id=1), inbox=True)


@pytest.mark.parametrize('tampered', [False, True])
def test_pruned_direct_resume_requires_matching_wait(tmp_path, tampered):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore, build_resume_payload
    from agentbus.runner.wait_tick import deliver_resume_intake

    cfg = config(tmp_path)
    wait = WaitRegistration(
        wait_id='wait-1', runner_id=cfg.runner_id, producer_id=cfg.producer_id,
        chain_key='1', origin_event_id=1, suspended_at='', timeout_at='', reason='',
        predicate=WaitPredicate(), status='fulfilled', fulfilled_by=2,
        intake_hint=loop._intake_hint(cfg), claim_resume_status='ok', claim_reason='matched',
        resume_event_id=123, resume_published=True, intake_delivered=True,
    )
    WaitStore(tmp_path).save(wait)
    payload = build_resume_payload(wait, fulfilled_by=2, status='ok', reason='matched')
    if tampered:
        payload['resume']['reason'] = 'forged'
    deliver_resume_intake(tmp_path, wait, resume_event_id=123, payload=payload, causation_id=1)
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == ('quarantined' if tampered else 'processed')


def test_pruned_direct_resume_rejects_malformed_publication_flag(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore, build_resume_payload
    from agentbus.runner.wait_tick import deliver_resume_intake

    cfg = config(tmp_path)
    waits = WaitStore(tmp_path)
    wait = WaitRegistration(
        wait_id='wait-bad', runner_id=cfg.runner_id, producer_id=cfg.producer_id,
        chain_key='1', origin_event_id=1, suspended_at='', timeout_at='', reason='',
        predicate=WaitPredicate(), status='fulfilled', fulfilled_by=2,
        intake_hint=loop._intake_hint(cfg), claim_resume_status='ok', claim_reason='matched',
        resume_event_id=123, resume_published=True, intake_delivered=True,
    )
    waits.save(wait)
    payload = build_resume_payload(wait, fulfilled_by=2, status='ok', reason='matched')
    deliver_resume_intake(tmp_path, wait, resume_event_id=123, payload=payload, causation_id=1)
    path = waits.path_for(wait.wait_id)
    data = json.loads(path.read_text())
    data['resume_published'] = 'false'
    path.write_text(json.dumps(data))
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'quarantined'


def _symlink_or_skip(link: Path, target: str, *, target_is_directory: bool = False) -> None:
    import os

    if not hasattr(os, 'symlink'):
        pytest.skip('symlinks unavailable')
    try:
        link.symlink_to(target, target_is_directory=target_is_directory)
    except OSError as exc:
        if getattr(exc, 'winerror', None) in (1314,) or isinstance(exc, PermissionError):
            pytest.skip(f'symlink privilege required: {exc}')
        raise


def test_configured_inbox_symlink_is_rejected(tmp_path):
    setup_task(tmp_path)
    alias = tmp_path / '.agentbus' / 'alias.db'
    _symlink_or_skip(alias, 'task_inbox.db')
    cfg = config(tmp_path, inbox_path=str(alias))
    with pytest.raises(ValueError, match='regular file'):
        run_once(tmp_path, cfg)


def test_resume_delivery_rejects_final_symlink(tmp_path):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake

    setup_task(tmp_path)
    alias = tmp_path / '.agentbus' / 'alias.db'
    _symlink_or_skip(alias, 'task_inbox.db')
    wait = SimpleNamespace(intake_hint={'mode': 'task_inbox', 'inbox_path': str(alias)},
                           producer_id='hermes', runner_id='runner-a')
    with pytest.raises(ValueError, match='regular file'):
        deliver_resume_intake(tmp_path, wait, resume_event_id=123,
                              payload={'from': 'agentbus', 'to': 'hermes', 'summary': 'resume'},
                              causation_id=1)


def test_lease_lost_during_adapter_creation_never_starts_turn(tmp_path, monkeypatch):
    setup_task(tmp_path)
    started = []
    original_process = loop.process_envelope
    original_adapter = loop.get_adapter

    def process(*args, **kwargs):
        lost = kwargs['lease_lost']
        def adapter(*a, **kw):
            result = original_adapter(*a, **kw)
            lost.set()
            return result
        monkeypatch.setattr(loop, 'get_adapter', adapter)
        return original_process(*args, **kwargs)

    monkeypatch.setattr(loop, 'process_envelope', process)
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **kw: started.append(True))
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert not started
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


def test_captured_resume_routes_once_to_waiting_runner(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore, build_resume_payload
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agentbus', capabilities=('message',), topics=('okf/handoff',))
    cfg = config(tmp_path)
    wait = WaitRegistration(
        wait_id='wait-captured', runner_id='runner-a', producer_id=cfg.producer_id,
        chain_key='1', origin_event_id=1, suspended_at='', timeout_at='', reason='',
        predicate=WaitPredicate(), intake_hint=loop._intake_hint(cfg),
    )
    WaitStore(tmp_path).save(wait)
    payload = build_resume_payload(wait, fulfilled_by=2, status='ok', reason='matched')
    path = tmp_path / '.agentbus/task_inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [(cfg.producer_id, 'agentbus')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        assert store._conn.execute('SELECT count(*) FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0] == 1
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id, payload=payload, causation_id=1)
        assert path.exists()
        assert route_pending(store._conn, path, workspace=tmp_path) == 0
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 1
        assert inbox.claim(cfg.producer_id, 'foreign', runner_id='runner-b') is None
        assert inbox.claim(cfg.producer_id, 'owner', runner_id='runner-a') is not None


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_ticks_expired_wait_and_delivers_resume(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
    from test_broker import _peer

    ws, _, username = _workspace(tmp_path)
    cfg = config(ws)
    cfg.producer_id = 'codex'
    wait = WaitRegistration(
        wait_id='wait-broker', runner_id='runner-a', producer_id='codex',
        chain_key='1', origin_event_id=1, suspended_at='2020-01-01T00:00:00Z',
        timeout_at='2020-01-01T00:00:01Z', reason='', predicate=WaitPredicate(),
        intake_hint=loop._intake_hint(cfg),
    )
    WaitStore(ws).save(wait)
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    try:
        results = app.handle(_peer(username), 'tick_waits', {})
        assert len(results) == 1 and results[0]['status'] == 'timeout'
        assert WaitStore(ws).load(wait.wait_id).status == 'timeout'
        assert app.inbox.claim('codex', 'other', runner_id='runner-b') is None
        assert app.inbox.claim('codex', 'owner', runner_id='runner-a') is not None
    finally:
        app.close()


def test_retained_wake_digest_matches_live(tmp_path):
    from agentbus.runner.intake import envelope_from_queue_record, rehydrate_wake

    event_id = setup_task(tmp_path)
    with EventStore(tmp_path) as store:
        event, verification = store.get_verified_event(event_id)
        record = event.to_dict()
        candidate = envelope_from_queue_record(record)
        candidate.source = "task_inbox"
        live = rehydrate_wake(tmp_path, store, candidate, observation=(event, verification))
        assert loop._wake_digest(live) == loop._wake_digest(candidate)


def test_deferred_claim_revokes_fence(tmp_path):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        claim = inbox.claim("codex", "worker", now_ms=100, lease_ms=1000)
        assert inbox.defer_retry(claim, now_ms=110, delay_ms=50)
        assert not inbox.complete(claim, now_ms=110)
        assert inbox.claim("codex", "worker", now_ms=159, lease_ms=1000) is None
        next_claim = inbox.claim("codex", "worker", now_ms=160, lease_ms=1000)
        assert next_claim.fence > claim.fence
        assert not inbox.defer_retry(claim, now_ms=160)
        assert inbox.complete(next_claim, now_ms=160)


def test_lost_lease_before_suppress_ack_skips_budget(tmp_path, monkeypatch):
    from agentbus.runner.budget import ChainBudget

    event_id = setup_task(tmp_path)
    called = []
    monkeypatch.setattr(
        EchoAdapter, 'start_turn',
        lambda self, wake, **k: called.append(wake.event_id) or TurnResult(ok=True, summary='NO-OP', suppress_ack=True),
    )
    # Main-thread renewals: pre-turn check, final pre-adapter check, ACK phase.
    patch_main_thread_renew(monkeypatch, lambda call, renew: False if called else renew())
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert called == [event_id]
    budget = ChainBudget(loop.runner_state_path(tmp_path, 'test-runner-1'), 5, strict=True)
    assert budget.remaining(str(event_id)) == 5
    budget.record(str(event_id), event_id=event_id)
    assert budget.remaining(str(event_id)) == 4


def test_pruned_checkpoint_resumes_with_matching_wake_digest(tmp_path, monkeypatch):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 idempotency_key='idem-123',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) == 1
    started = []
    orig_start = EchoAdapter.start_turn
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or orig_start(self, wake, **k))
    orig_ack = loop.publish_companion_ack

    def ack_unavailable(*args, **kwargs):
        raise OSError('ack storage unavailable')

    # First run: the live source drives the turn, the checkpoint is written,
    # and the ACK fails before the claim can complete.
    monkeypatch.setattr(loop, 'publish_companion_ack', ack_unavailable)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    checkpoints = list(tmp_path.rglob('turn.json'))
    assert len(checkpoints) == 1
    assert started == [event.event_id]

    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
        store._conn.commit()
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient='hermes'", (event.event_id,),
        ).fetchone()[0] == 'DELIVERED'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'
        envelope_json = inbox._conn.execute('SELECT envelope_json FROM task_inbox').fetchone()[0]
        inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
        inbox._conn.commit()
    retained = loop.envelope_from_queue_record(json.loads(envelope_json))
    retained.source = 'task_inbox'
    assert loop._wake_digest(retained) == json.loads(checkpoints[0].read_text())['wake_digest']

    # Retry through the retained receipt replays the checkpoint, not the adapter.
    monkeypatch.setattr(loop, 'publish_companion_ack', orig_ack)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event.event_id]
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_defer_retry_schedules_future_available_ms_for_successor(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        first_id = inbox.enqueue(1, 'codex', {})
        second_id = inbox.enqueue(2, 'codex', {})
        first = inbox.claim('codex', 'w1', now_ms=100, lease_ms=1000)
        assert first.task_id == first_id
        assert inbox.defer_retry(first, now_ms=200, delay_ms=500)
        nxt = inbox.claim('codex', 'w2', now_ms=250, lease_ms=1000)
        assert nxt.task_id == second_id
        assert inbox.claim('codex', 'w3', now_ms=699, lease_ms=1000) is None
        retried = inbox.claim('codex', 'w3', now_ms=700, lease_ms=1000)
        assert retried is not None and retried.task_id == first_id


@pytest.mark.parametrize('reason', ['broker_unavailable', 'broker_store_busy'])
def test_preturn_lease_broker_unavailable_defers_without_checkpoint(tmp_path, monkeypatch, reason):
    from agentbus.client import BrokerTransportError

    setup_task(tmp_path)
    def fail_on_preturn(call, renew):
        if call == 1:
            raise BrokerTransportError(reason)
        return renew()

    patch_main_thread_renew(monkeypatch, fail_on_preturn)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_deferred'
    assert not list(tmp_path.rglob('turn.json'))


def test_audit_mode_retained_receipt_preserves_diagnostics(tmp_path, monkeypatch):
    import hashlib
    from agentbus.identity import bootstrap_workspace_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)  # audit mode by default
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        record = {
            'event_id': 99, 'topic': 'okf/handoff', 'producer_id': 'agy',
            'timestamp': '2026-01-01T00:00:00Z', 'schema_version': '1.0',
            'payload': {'from': 'agy', 'to': 'hermes', 'summary': 'audit'},
        }
        raw_json = json.dumps(record, sort_keys=True, separators=(',', ':'))
        digest = hashlib.sha256(raw_json.encode()).hexdigest()
        store._conn.execute(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json,envelope_digest,state) VALUES(99,'hermes',NULL,?,'DELIVERED')",
            (digest,),
        )
        store._conn.commit()
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(99, 'hermes', json.loads(raw_json))
    wakes = []
    monkeypatch.setattr(loop, 'process_envelope',
                        lambda root, cfg, wake, **k: wakes.append(wake) or {'status': 'processed', 'ok': True})
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'processed'
    assert len(wakes) == 1
    assert wakes[0].event_id == 99 and wakes[0].source == 'task_inbox'
    assert wakes[0].identity_verified is False
    assert wakes[0].verification_reason == 'legacy_unverified'

def test_synthetic_wake_ignores_nested_event_headers():
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(
        event_id=1, topic='okf/handoff', from_agent='agy', to='codex',
        summary='work', payload={}, source='wake_file',
        raw={'event': {'status': 'TIMEOUT_FAILED'}},
    )
    assert loop._event_headers(wake) == {}


def test_get_verified_event_event_not_found_uses_receipt_check(tmp_path, monkeypatch):
    from agentbus.identity import VerificationResult

    event_id = setup_task(tmp_path)
    receipt_calls = []
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event_id,))
        store._conn.commit()
    orig_verify = EventStore.verify_inbox_receipt
    def spy_receipt(self, eid, recipient, env_json):
        receipt_calls.append((eid, recipient))
        return orig_verify(self, eid, recipient, env_json)
    monkeypatch.setattr(EventStore, 'verify_inbox_receipt', spy_receipt)
    monkeypatch.setattr(EventStore, 'get_verified_event',
                        lambda self, eid, **kwargs: (None, VerificationResult(False, None, None, None, 'event_not_found')))
    run_once(tmp_path, config(tmp_path))
    assert receipt_calls == [(event_id, 'hermes')]
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


def test_lease_lost_during_start_turn_keeps_checkpoint_and_fences_ack(tmp_path, monkeypatch):
    from agentbus.runner.budget import ChainBudget

    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    # Main-thread renewals: pre-turn check, final pre-adapter check, ACK phase.
    patch_main_thread_renew(monkeypatch, lambda call, renew: False if started else renew())
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert started == [event_id]
    assert list(tmp_path.rglob('turn.json'))
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.latest_event_id() == event_id
    budget = ChainBudget(loop.runner_state_path(tmp_path, 'test-runner-1'), 5, strict=True)
    assert budget.remaining(str(event_id)) == 5
    budget.record(str(event_id), event_id=event_id)
    assert budget.remaining(str(event_id)) == 4


def test_direct_resume_retry_is_idempotent_after_source_pruned(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore, build_resume_payload
    from agentbus.runner.wait_tick import deliver_resume_intake

    cfg = config(tmp_path)
    wait = WaitRegistration(
        wait_id='w-prune-retry', runner_id=cfg.runner_id, producer_id=cfg.producer_id,
        chain_key='1', origin_event_id=1, suspended_at='', timeout_at='', reason='',
        predicate=WaitPredicate(), intake_hint=loop._intake_hint(cfg),
    )
    WaitStore(tmp_path).save(wait)
    payload = build_resume_payload(wait, fulfilled_by=2, status='ok', reason='matched')
    with EventStore(tmp_path, auto_prune=False) as store:
        ev, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                              payload=payload, skip_rbac=True, skip_intercept=True)
        deliver_resume_intake(tmp_path, wait, resume_event_id=ev.event_id, payload=payload, causation_id=1)
        store._conn.execute('DELETE FROM events WHERE event_id=?', (ev.event_id,))
        store._conn.commit()
    deliver_resume_intake(tmp_path, wait, resume_event_id=ev.event_id, payload=payload, causation_id=1)
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert len(inbox.list_tasks()) == 1


def test_live_source_timeout_rechecked_after_preturn_lease_check(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(
        EchoAdapter, 'start_turn',
        lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'),
    )
    original_adapter = loop.get_adapter
    observed = []

    def timeout_after_rehydration(*args, **kwargs):
        with EventStore(tmp_path, auto_prune=False) as store:
            observed.append(store.get_event(event_id).status)
            store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
            store._conn.commit()
        return original_adapter(*args, **kwargs)

    monkeypatch.setattr(loop, 'get_adapter', timeout_after_rehydration)
    res = run_once(tmp_path, config(tmp_path))
    assert res[0]['status'] == 'sla_expired'
    assert started == []
    assert observed == ['PUBLISHED']
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'

@pytest.mark.parametrize('notice_fails', [True, False])
def test_sla_expiry_completes_only_after_timeout_commits(
    tmp_path, monkeypatch, notice_fails, sla_expiry_test_authorization
):
    import sqlite3

    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    orig_publish = EventStore.publish

    def publish(self, *args, **kwargs):
        if notice_fails and kwargs.get('topic') == 'okf/dead-letter':
            raise sqlite3.DatabaseError('notice journal unavailable')
        return orig_publish(self, *args, **kwargs)

    monkeypatch.setattr(EventStore, 'publish', publish)

    def expire_deadline(call, renew):
        res = renew()
        if call == 1:
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute("UPDATE events SET sla_cleared=0, sla_deadline='2000-01-01T00:00:00Z' "
                                    "WHERE event_id=?", (event_id,))
                store._conn.commit()
        return res

    patch_main_thread_renew(monkeypatch, expire_deadline)
    with sla_expiry_test_authorization():
        res = run_once(tmp_path, config(tmp_path))
    assert started == []
    with EventStore(tmp_path, auto_prune=False) as store:
        status = store.get_event(event_id).status
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        task = inbox.list_tasks()[0]['status']
    if notice_fails:
        assert res[0]['status'] == 'retry_deferred'
        assert status == 'PUBLISHED'
        assert task == 'READY'
    else:
        assert res[0]['status'] == 'sla_expired'
        assert status == 'TIMEOUT_FAILED'
        assert task == 'DONE'


def _captured_handoff(ws, cfg):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(ws)
    enroll_identity(ws, 'agy', capabilities=('message',), topics=('okf/handoff',))
    path = ws / '.agentbus/task_inbox.db'
    with EventStore(ws, auto_prune=False) as store:
        install_capture(store._conn, [(cfg.producer_id, 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': cfg.producer_id, 'summary': 'work'})
        assert route_pending(store._conn, path, workspace=ws) == 1
    return event.event_id


@pytest.mark.sla_held
def test_sla_held_deadline_does_not_block_claim_or_adapter(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    event_id = _captured_handoff(tmp_path, cfg)
    started = []
    monkeypatch.setattr(
        EchoAdapter, 'start_turn',
        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'),
    )

    def expire_deadline(call, renew):
        result = renew()
        if call == 1:
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute(
                    "UPDATE events SET sla_cleared=0, sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?",
                    (event_id,),
                )
                store._conn.commit()
        return result

    patch_main_thread_renew(monkeypatch, expire_deadline)
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'processed' and result[0]['ok']
    assert started == [event_id]
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == 'PUBLISHED'
        assert store.poll('okf/dead-letter', since_id=0)['events'] == []
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.sla_held
def test_unclaimed_captured_task_past_held_deadline_remains_claimable(tmp_path):
    cfg = config(tmp_path)
    event_id = _captured_handoff(tmp_path, cfg)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute("UPDATE events SET sla_cleared=0, sla_deadline='2000-01-01T00:00:00Z' "
                            "WHERE event_id=?", (event_id,))
        store._conn.commit()
        changed = store.get_event(event_id)
        assert changed.sla_cleared is False
        assert changed.sla_deadline == '2000-01-01T00:00:00Z'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        claim = inbox.claim(cfg.producer_id, 'worker')
        assert claim is not None and claim.event_id == event_id
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


@pytest.mark.sla_held
def test_skip_completes_wake_while_source_sla_is_held(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute(
            "UPDATE events SET sla_cleared=0,sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?",
            (event_id,),
        )
        store._conn.commit()
    monkeypatch.setattr(loop, "should_skip", lambda *_: "test_skip")
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]["status"] == "skipped"
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == "PUBLISHED"
    with TaskInbox(tmp_path / ".agentbus/task_inbox.db", workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]["status"] == "DONE"


@pytest.mark.sla_held
def test_suppress_ack_completes_wake_while_source_sla_is_held(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    with EventStore(tmp_path, auto_prune=False) as store:
        before = store._conn.execute("SELECT COALESCE(MAX(event_id),0) FROM events").fetchone()[0]
        store._conn.execute(
            "UPDATE events SET sla_cleared=0,sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?",
            (event_id,),
        )
        store._conn.commit()
    monkeypatch.setattr(
        EchoAdapter, "start_turn",
        lambda self, wake, **kwargs: TurnResult(ok=True, summary="NO-OP", suppress_ack=True),
    )
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]["status"] == "processed"
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == "PUBLISHED"
        assert store.poll("okf/dead-letter", since_id=0)["events"] == []
        later = store.poll("okf/handoff", since_id=before)["events"]
        assert not any(
            item.get("payload", {}).get("action", {}).get("type") in {"runner_ack", "runner_error"}
            for item in later
        )
    with TaskInbox(tmp_path / ".agentbus/task_inbox.db", workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]["status"] == "DONE"


@pytest.mark.parametrize('checkpoint', [None, 'malformed'])
def test_timeout_committed_before_rehydration_completes_held_claim(tmp_path, monkeypatch, checkpoint):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    if checkpoint == 'malformed':
        turn = loop.runner_artifact_dir(
            tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
            event_id, fallback_runner_id=cfg.runner_id,
        ) / 'turn.json'
        turn.parent.mkdir(parents=True, exist_ok=True)
        turn.write_text('[]', encoding='utf-8')
    orig_claim = TaskInbox.claim

    def timeout_after_claim(self, *args, **kwargs):
        claim = orig_claim(self, *args, **kwargs)
        if claim is not None:
            # A concurrent expiry sweep commits after the claim's source check.
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
                store._conn.commit()
        return claim

    monkeypatch.setattr(TaskInbox, 'claim', timeout_after_claim)
    res = run_once(tmp_path, cfg)
    assert started == []
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        task = inbox.list_tasks()[0]['status']
    if checkpoint is None:
        assert res[0]['status'] == 'sla_expired'
        assert task == 'DONE'
    else:
        # An existing checkpoint is still validated, not bypassed.
        assert res[0]['status'] == 'quarantined'
        assert 'malformed runner completion checkpoint' in res[0]['reason']
        assert task == 'QUARANTINE'


@pytest.mark.parametrize(('mode', 'damage'), [
    ('protected', 'revoked'),
    ('protected', 'tampered'),
    # Audit mode still refuses a wake that verified at rehydration.
    ('audit', 'revoked'),
])
def test_unverified_live_event_never_starts_adapter(tmp_path, monkeypatch, mode, damage):
    from agentbus.identity import revoke_identity_key

    event = setup_signed_task(tmp_path, mode)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))

    def damage_after_preturn_check(call, renew):
        res = renew()
        if call == 1:
            if damage == 'revoked':
                revoke_identity_key(tmp_path, event.identity_envelope['signed']['key_id'])
            else:
                with EventStore(tmp_path, auto_prune=False) as store:
                    forged = json.dumps({'from': 'agy', 'to': 'hermes', 'summary': 'forged work'})
                    store._conn.execute('UPDATE events SET payload=? WHERE event_id=?', (forged, event.event_id))
                    store._conn.commit()
        return res

    patch_main_thread_renew(monkeypatch, damage_after_preturn_check)
    res = run_once(tmp_path, config(tmp_path))
    assert res[0]['status'] == 'quarantined'
    assert 'unauthorized' in res[0]['reason']
    assert started == []
    assert not list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


def test_live_event_withheld_after_stale_verification_never_starts_adapter(tmp_path, monkeypatch):
    from agentbus import store as store_module
    from agentbus.identity import revoke_identity_key

    event = setup_signed_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_read = EventStore.get_verified_event
    orig_verify = store_module.verify_envelope
    main = threading.get_ident()
    reads = 0
    revoke_next = []
    revoked = []
    live = []

    def revoke_then_verify(*args, **kwargs):
        if revoke_next and threading.get_ident() == main:
            revoke_next.clear()
            # The live read verifies the event once, inside its read
            # transaction, and its visibility check reuses that verdict. The
            # revocation commits inside that verification, after the stale
            # rehydrated wake was accepted but before the verdict is decided.
            revoke_identity_key(tmp_path, event.identity_envelope['signed']['key_id'])
            revoked.append(True)
        return orig_verify(*args, **kwargs)

    def live_read(self, eid, **kwargs):
        nonlocal reads
        if threading.get_ident() == main:
            reads += 1
            if reads == 2:  # the live read inside process_envelope
                revoke_next.append(True)
                res = orig_read(self, eid, **kwargs)
                live.append(res)
                return res
        return orig_read(self, eid, **kwargs)

    monkeypatch.setattr(store_module, 'verify_envelope', revoke_then_verify)
    monkeypatch.setattr(EventStore, 'get_verified_event', live_read)
    res = run_once(tmp_path, config(tmp_path))
    assert revoked == [True]
    assert started == []
    assert res[0]['status'] == 'quarantined'
    assert len(live) == 1
    live_event, live_verification = live[0]
    assert live_event is None and not live_verification.verified
    assert not list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


def test_verified_live_event_runs_under_protected_mode(tmp_path, monkeypatch):
    event = setup_signed_task(tmp_path)
    started = []
    orig_start = EchoAdapter.start_turn

    def spy(self, wake, **kwargs):
        started.append((wake.event_id, wake.identity_verified))
        return orig_start(self, wake, **kwargs)

    monkeypatch.setattr(EchoAdapter, 'start_turn', spy)
    res = run_once(tmp_path, config(tmp_path))
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [(event.event_id, True)]
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_lease_lost_after_live_read_prevents_adapter(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_read = EventStore.get_verified_event
    main = threading.get_ident()
    reads = 0

    def steal_on_live_read(self, eid, **kwargs):
        nonlocal reads
        res = orig_read(self, eid, **kwargs)
        if threading.get_ident() == main:
            reads += 1
            if reads == 2:  # the live read inside process_envelope
                with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
                    inbox._conn.execute('UPDATE task_inbox SET fence=fence+1')
        return res

    monkeypatch.setattr(EventStore, 'get_verified_event', steal_on_live_read)
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert reads == 2
    assert started == []
    assert not list(tmp_path.rglob('turn.json'))
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.latest_event_id() == event_id

def test_transient_sqlite_lock_before_turn_defers_retry(tmp_path, monkeypatch):
    import sqlite3

    setup_task(tmp_path)
    def locked(*args, **kwargs):
        raise sqlite3.OperationalError('database is locked')
    monkeypatch.setattr(EventStore, 'get_verified_event', locked)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_deferred'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'


def _make_task_available(ws):
    with TaskInbox(ws / '.agentbus/task_inbox.db', workspace=ws) as inbox:
        inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
        inbox._conn.commit()


def test_transient_sqlite_lock_on_live_read_defers_retry(tmp_path, monkeypatch):
    import sqlite3

    setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_read = EventStore.get_verified_event
    main = threading.get_ident()
    reads = 0

    def locked_live_read(self, eid, **kwargs):
        nonlocal reads
        if threading.get_ident() == main:
            reads += 1
            if reads == 2:  # the live read inside process_envelope
                raise sqlite3.OperationalError('database is locked')
        return orig_read(self, eid, **kwargs)

    monkeypatch.setattr(EventStore, 'get_verified_event', locked_live_read)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_deferred'
    assert reads == 2
    assert started == []
    assert not list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'


def test_final_lease_broker_unavailable_defers_before_adapter(tmp_path, monkeypatch):
    from agentbus.client import BrokerTransportError

    setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))

    def fail_final_check(call, renew):
        if call == 2:  # the final check immediately before start_turn
            raise BrokerTransportError('broker_unavailable')
        return renew()

    patch_main_thread_renew(monkeypatch, fail_final_check)
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_deferred'
    assert started == []
    assert not list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'


@pytest.mark.parametrize('failure', [
    OSError('fsync failed'),
    __import__('sqlite3').OperationalError('database is locked'),
])
def test_checkpoint_failure_after_adapter_quarantines(tmp_path, monkeypatch, failure):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_write = loop.write_synced_json

    def fail_checkpoint(path, data):
        if Path(path).name == 'turn.json':
            raise failure
        return orig_write(path, data)

    monkeypatch.setattr(loop, 'write_synced_json', fail_checkpoint)
    cfg = config(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'quarantined'
    assert 'adapter outcome unknown' in res[0]['reason']
    assert started == [event_id]
    assert not list(tmp_path.rglob('turn.json'))
    # The unknown outcome keeps its replay block after quarantine.
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1
    assert len(_intent_files(tmp_path)) == 1
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'
    _make_task_available(tmp_path)
    monkeypatch.setattr(loop, 'write_synced_json', orig_write)
    assert run_once(tmp_path, cfg) == []
    assert started == [event_id]


def test_checkpoint_directory_sync_failure_quarantines_after_rename(tmp_path, monkeypatch):
    import agentbus.wake_mailbox as wake_mailbox

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    acks = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original_ack = loop.publish_companion_ack
    monkeypatch.setattr(loop, 'publish_companion_ack', lambda *a, **k: acks.append(True) or original_ack(*a, **k))
    original_sync = wake_mailbox.sync_directory
    failed = []

    def fail_after_rename(path):
        if not failed and list(tmp_path.rglob('turn.json')):
            failed.append(True)
            raise OSError('checkpoint directory fsync failed')
        return original_sync(path)

    monkeypatch.setattr(wake_mailbox, 'sync_directory', fail_after_rename)
    result = run_once(tmp_path, cfg)
    assert failed == [True]
    assert result[0]['status'] == 'quarantined'
    assert len(list(tmp_path.rglob('turn.json'))) == 1
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        task = inbox.list_tasks()[0]
        assert task['status'] == 'QUARANTINE'
        assert inbox.redrive_quarantined(task['task_id'], now_ms=int(time.time() * 1000), actor='op', reason='reconciled',
                                        reconciled_unknown_outcome=True)
    _make_task_available(tmp_path)
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'quarantined'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'
    assert len(list(tmp_path.rglob('turn.json'))) == 1
    assert started == [event_id]
    assert acks == []
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1


@pytest.mark.parametrize('failure', ['oserror', 'broker_unavailable'])
def test_failure_after_durable_checkpoint_retries_and_completes_once(tmp_path, monkeypatch, failure):
    from agentbus.client import BrokerTransportError

    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    failed = []
    orig_ack = loop.publish_companion_ack
    if failure == 'oserror':
        def ack_once(*args, **kwargs):
            if not failed:
                failed.append(True)
                raise OSError('ack storage unavailable')
            return orig_ack(*args, **kwargs)

        monkeypatch.setattr(loop, 'publish_companion_ack', ack_once)
    else:
        def fail_ack_check(call, renew):
            if started and list(tmp_path.rglob('turn.json')) and not failed:
                failed.append(True)
                raise BrokerTransportError('broker_unavailable')
            return renew()

        patch_main_thread_renew(monkeypatch, fail_ack_check)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    assert failed == [True]
    assert list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'
    _make_task_available(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event_id]
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('failure', ['oserror', 'broker_unavailable'])
def test_unknown_outcome_survives_unreachable_broker_quarantine(tmp_path, monkeypatch, failure, broker_start):
    from agentbus.client import BrokerTransportError
    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_write = loop.write_synced_json

    def fail_checkpoint(path, data):
        if Path(path).name == 'turn.json':
            raise OSError('fsync failed') if failure == 'oserror' else BrokerTransportError('broker_unavailable')
        return orig_write(path, data)

    def unreachable(self, capability, *, reason, unknown_outcome=False):
        raise BrokerTransportError('broker_unavailable')

    monkeypatch.setattr(loop, 'write_synced_json', fail_checkpoint)
    monkeypatch.setattr(BrokerTransport, 'task_quarantine', unreachable)
    # The adapter ran, the checkpoint failed and the broker is gone: the
    # claim stays CLAIMED, but the unknown outcome is durably recorded.
    with pytest.raises(BrokerTransportError, match='broker_unavailable'):
        run_once(ws, cfg)
    assert started == [event.event_id]
    assert not list(ws.rglob('turn.json'))
    assert len(list(ws.rglob('outcome-unknown.json'))) == 1
    assert app.inbox.list_tasks()[0]['status'] == 'CLAIMED'

    # Lease expiry returns the generation to READY for another claim.
    now_ms = int(time.time() * 1000)
    app.inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now_ms - 1,))
    app.inbox._conn.commit()
    expired = app.inbox.list_expired(now_ms=now_ms)
    assert app.inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
    app.inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
    app.inbox._conn.commit()
    assert app.inbox.list_tasks()[0]['status'] == 'READY'

    monkeypatch.undo()
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    res = run_once(ws, cfg)
    assert res[0]['status'] == 'quarantined'
    assert res[0]['reason'] == 'adapter outcome unknown: checkpoint not durable'
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'QUARANTINE'
    assert len(list(ws.rglob('outcome-unknown.json'))) == 1
    task_id = app.inbox.list_tasks()[0]['task_id']
    assert not app.inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
    assert app.inbox.list_tasks()[0]['status'] == 'QUARANTINE'

@pytest.mark.parametrize('failure', [
    TimeoutError('inbox write contention deadline exceeded'),
    OSError('disk flush failed'),
    __import__('sqlite3').OperationalError('database is locked'),
])
def test_completion_failure_after_checkpoint_retries_and_completes_once(tmp_path, monkeypatch, failure):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_complete = TaskInbox.complete
    failed = []

    def fail_complete_once(self, claim, **kwargs):
        if not failed:
            failed.append(True)
            raise failure
        return orig_complete(self, claim, **kwargs)

    monkeypatch.setattr(TaskInbox, 'complete', fail_complete_once)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    assert failed == [True]
    assert started == [event_id]
    assert list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'
    def acknowledgements():
        with EventStore(tmp_path, auto_prune=False) as store:
            return [e['event_id'] for e in store.poll('okf/handoff', since_id=event_id)['events']
                    if e['causation_id'] == event_id and e['payload'].get('action', {}).get('type') == 'runner_ack']
    ack_before = acknowledgements()
    assert len(ack_before) == 1
    _make_task_available(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event_id]
    assert acknowledgements() == ack_before
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def _broker_signed_inbox(tmp_path, broker_start):
    from agentbus.identity import _active_key, load_trust_state

    ws, key, _ = _workspace(tmp_path)
    key_id = _active_key(load_trust_state(ws), 'codex')['key_id']
    default_key = ws / '.agentbus' / 'identity' / 'private' / f'{key_id}.pem'
    default_key.parent.mkdir(parents=True, exist_ok=True)
    default_key.write_bytes(key.read_bytes())
    default_key.chmod(0o600)
    with EventStore(ws) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                 payload={'from': 'codex', 'to': 'codex', 'summary': 'signed work'},
                                 skip_rbac=True, signing_key_path=key)
    with TaskInbox(ws / '.agentbus/task_inbox.db', workspace=ws) as inbox:
        inbox.enqueue(event.event_id, 'codex', event.to_dict())
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    server, thread = broker_start(app)
    cfg = config(ws, broker_socket=str(server.socket_path))
    cfg.producer_id = 'codex'
    cfg.accept_to = ['codex']
    return ws, event, app, server, thread, cfg


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_completion_unavailable_rechecks_and_defers(tmp_path, monkeypatch, broker_start):
    from agentbus.client import BrokerTransportError

    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_complete = BrokerTransport.task_complete
    failed = []

    def unavailable_once(self, capability):
        if not failed:
            failed.append(True)
            raise BrokerTransportError('broker_unavailable')
        return orig_complete(self, capability)

    monkeypatch.setattr(BrokerTransport, 'task_complete', unavailable_once)
    # The re-check observes the claim still held, so the completion was
    # not applied and the durable checkpoint can replay.
    assert run_once(ws, cfg)[0]['status'] == 'retry_deferred'
    assert failed == [True]
    assert started == [event.event_id]
    assert list(ws.rglob('turn.json'))
    assert app.inbox.list_tasks()[0]['status'] == 'READY'
    app.inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
    app.inbox._conn.commit()
    res = run_once(ws, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_completion_unverifiable_holds_claim(tmp_path, monkeypatch, broker_start):
    from agentbus.client import BrokerTransportError

    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))

    def unavailable(self, capability):
        raise BrokerTransportError('broker_unavailable')

    def unavailable_show(self, task_id):
        raise BrokerTransportError('broker_unavailable')

    monkeypatch.setattr(BrokerTransport, 'task_complete', unavailable)
    monkeypatch.setattr(BrokerTransport, 'task_show', unavailable_show)
    # The remote completion is ambiguous and cannot be re-checked: the
    # claim stays held instead of being retried or quarantined.
    assert run_once(ws, cfg)[0]['status'] == 'retry_pending'
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'CLAIMED'

    monkeypatch.undo()
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    now_ms = int(time.time() * 1000)
    app.inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now_ms - 1,))
    app.inbox._conn.commit()
    expired = app.inbox.list_expired(now_ms=now_ms)
    assert app.inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
    app.inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
    app.inbox._conn.commit()
    res = run_once(ws, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.parametrize("source_timeout", [False, True])
@pytest.mark.parametrize("adapter_ok", [False, True])
def test_ack_spillover_defers_for_checkpoint_replay(tmp_path, monkeypatch, source_timeout, adapter_ok):
    import sqlite3

    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=adapter_ok, summary='done'))
    orig_publish = EventStore.publish
    main = threading.get_ident()
    failed = []

    def locked_ack_publish(self, **kwargs):
        if (threading.get_ident() == main and not failed
                and (kwargs.get('idempotency_key') or '').startswith('runner-ack:')):
            failed.append(True)
            raise sqlite3.OperationalError('database is locked')
        return orig_publish(self, **kwargs)

    monkeypatch.setattr(EventStore, 'publish', locked_ack_publish)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    assert failed == [True]
    assert started == [event_id]
    assert list(tmp_path.rglob('turn.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'
    def acknowledgements():
        with EventStore(tmp_path, auto_prune=False) as store:
            return [e for e in store.poll('okf/handoff', since_id=event_id)['events']
                    if e['causation_id'] == event_id and e['payload'].get('action', {}).get('type') == 'runner_ack']
    assert acknowledgements() == []
    _make_task_available(tmp_path)
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.claim(cfg.producer_id, 'other:worker', runner_id='other') is None
        if source_timeout:
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
                store._conn.commit()
            inbox.cancel_source_timeout(event_id, cfg.producer_id)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == ('processed' if adapter_ok else 'quarantined')
    assert started == [event_id]
    assert len(acknowledgements()) == 1
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == ('DONE' if adapter_ok else 'QUARANTINE')


def test_unknown_outcome_marker_quarantines_successor_runner(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_write = loop.write_synced_json

    def fail_checkpoint(path, data):
        if Path(path).name == 'turn.json':
            raise OSError('fsync failed')
        return orig_write(path, data)

    monkeypatch.setattr(loop, 'write_synced_json', fail_checkpoint)
    monkeypatch.setattr(TaskInbox, 'quarantine_claim', lambda *a, **k: False)
    cfg = config(tmp_path)
    with pytest.raises(RuntimeError, match='quarantine fence'):
        run_once(tmp_path, cfg)
    assert started == [event_id]
    markers = list(tmp_path.rglob('outcome-unknown.json'))
    assert len(markers) == 1 and cfg.runner_id in str(markers[0])
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'
        now_ms = int(time.time() * 1000)
        inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now_ms - 1,))
        inbox._conn.commit()
        expired = inbox.list_expired(now_ms=now_ms)
        assert inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
        inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
        inbox._conn.commit()
        assert inbox.list_tasks()[0]['status'] == 'READY'

    monkeypatch.undo()
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    successor = config(tmp_path)
    successor.runner_id = 'test-runner-2'
    res = run_once(tmp_path, successor)
    assert res[0]['status'] == 'quarantined'
    assert res[0]['reason'] == 'adapter outcome unknown: checkpoint not durable'
    assert started == [event_id]
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'
        task_id = inbox.list_tasks()[0]['task_id']
        assert not inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1

def test_deliver_resume_intake_binds_unbound_pending_row(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore, build_resume_payload
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agentbus', capabilities=('message',), topics=('okf/handoff',))
    cfg = config(tmp_path)
    wait = WaitRegistration(
        wait_id='wait-bind', runner_id='runner-a', producer_id=cfg.producer_id,
        chain_key='1', origin_event_id=1, suspended_at='', timeout_at='', reason='',
        predicate=WaitPredicate(), intake_hint=loop._intake_hint(cfg),
    )
    WaitStore(tmp_path).save(wait)
    payload = build_resume_payload(wait, fulfilled_by=2, status='ok', reason='matched')
    expected_path = tmp_path / '.agentbus/task_inbox.db'
    other_path = tmp_path / '.agentbus/other_inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [(cfg.producer_id, 'agentbus')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id, payload=payload, causation_id=1)
        assert expected_path.exists()
        assert route_pending(store._conn, other_path, workspace=tmp_path) == 0
        with TaskInbox(other_path, workspace=tmp_path) as other:
            assert other.list_tasks() == []
        assert store._conn.execute(
            "SELECT count(*) FROM inbox_outbox_audit WHERE operation='destination_conflict'"
        ).fetchone()[0] == 0
        assert route_pending(store._conn, expected_path, workspace=tmp_path) == 0


def test_resume_retirement_prevents_direct_enqueue(tmp_path):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.workspace_identity import ensure_workspace_id

    cfg = config(tmp_path)
    wait = SimpleNamespace(intake_hint=loop._intake_hint(cfg), producer_id=cfg.producer_id,
                           runner_id=cfg.runner_id, wait_id='retired')
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute('CREATE TABLE task_resume_retirement (event_id INTEGER, recipient TEXT, wait_id TEXT, workspace_id TEXT)')
        store._conn.execute('INSERT INTO task_resume_retirement VALUES (?, ?, ?, ?)',
                            (123, cfg.producer_id, wait.wait_id, ensure_workspace_id(tmp_path)))
        store._conn.commit()
    deliver_resume_intake(tmp_path, wait, resume_event_id=123, payload={}, causation_id=1)
    assert not (tmp_path / '.agentbus/task_inbox.db').exists()


def test_resume_destination_conflict_does_not_enqueue(tmp_path):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.task_outbox import install_capture, _bind_delivery_destination_transaction

    cfg = config(tmp_path)
    wait = SimpleNamespace(intake_hint=loop._intake_hint(cfg), producer_id=cfg.producer_id,
                           runner_id=cfg.runner_id, wait_id='wait')
    payload = {'from': 'agentbus', 'to': cfg.producer_id, 'summary': 'resume'}
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [(cfg.producer_id, 'agentbus')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agentbus', schema_version='1.0',
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        store._conn.execute("INSERT OR IGNORE INTO inbox_outbox(event_id, recipient, envelope_json, state) VALUES (?, ?, '{}', 'PENDING')", (event.event_id, cfg.producer_id))
        _bind_delivery_destination_transaction(store._conn, event.event_id, cfg.producer_id, tmp_path / '.agentbus/other.db')
        store._conn.commit()
        with pytest.raises(ValueError, match='destination conflict'):
            deliver_resume_intake(tmp_path, wait, resume_event_id=event.event_id, payload=payload, causation_id=1)
    assert not (tmp_path / '.agentbus/task_inbox.db').exists()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_completion_lost_reply_observes_done(tmp_path, monkeypatch, broker_start):
    from agentbus.client import BrokerTransportError

    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    started, completed, shown = [], [], []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original = BrokerTransport.task_complete
    original_show = BrokerTransport.task_show
    def lost_reply(self, capability):
        completed.append(original(self, capability))
        raise BrokerTransportError('broker_unavailable')
    def show(self, task_id):
        result = original_show(self, task_id)
        shown.append(result)
        return result
    monkeypatch.setattr(BrokerTransport, 'task_complete', lost_reply)
    monkeypatch.setattr(BrokerTransport, 'task_show', show)
    result = run_once(ws, cfg)
    assert result[0]['status'] == 'processed'
    assert started == [event.event_id] and len(completed) == 1 and len(shown) == 1
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'
    assert run_once(ws, cfg) == []


def test_sla_expires_during_final_lease_renewal(tmp_path, monkeypatch, sla_expiry_test_authorization):
    from datetime import datetime, timedelta, timezone
    event_id = setup_task(tmp_path)
    clock = [datetime.now(timezone.utc)]
    deadline = (clock[0] + timedelta(seconds=1)).isoformat()
    class ControlledDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]
    monkeypatch.setattr(loop, 'datetime', ControlledDateTime)
    monkeypatch.setattr('agentbus.store.datetime', ControlledDateTime)
    original_claim = TaskInbox.claim
    def claim_at_start(self, *args, **kwargs):
        kwargs['now_ms'] = int(clock[0].timestamp() * 1000)
        return original_claim(self, *args, **kwargs)
    monkeypatch.setattr(TaskInbox, 'claim', claim_at_start)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute('UPDATE events SET sla_cleared=0, sla_deadline=? WHERE event_id=?', (deadline, event_id))
        store._conn.commit()
    started, calls = [], []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    def expire(call, renew):
        result = renew()
        calls.append(call)
        if call == 2:
            clock[0] += timedelta(seconds=2)
        return result
    patch_main_thread_renew(monkeypatch, expire)
    with sla_expiry_test_authorization():
        result = run_once(tmp_path, config(tmp_path))
    assert calls[:2] == [1, 2]
    assert result[0]['status'] == 'sla_expired' and not started
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == 'TIMEOUT_FAILED'
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_sla_cleared_after_live_read_continues_task(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original = EventStore.get_verified_event
    reads = 0

    def read_then_clear(self, event_id_arg, *args, **kwargs):
        nonlocal reads
        result = original(self, event_id_arg, *args, **kwargs)
        if event_id_arg == event_id:
            reads += 1
            if reads == 1:
                with EventStore(tmp_path, auto_prune=False) as other:
                    other._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event_id,))
                    other._conn.commit()
            elif reads == 2:
                event, _ = result
                assert event.sla_deadline == '2000-01-01T00:00:00Z' and not event.sla_cleared
                with EventStore(tmp_path, auto_prune=False) as other:
                    other._conn.execute('UPDATE events SET sla_cleared=1 WHERE event_id=?', (event_id,))
                    other._conn.commit()
        return result

    monkeypatch.setattr(EventStore, 'get_verified_event', read_then_clear)
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]['status'] == 'processed'
    assert started == [event_id]
    assert reads >= 3

@pytest.mark.parametrize('mode', ['audit', 'protected'])
@pytest.mark.parametrize('receipt', [True, False])
def test_pruned_during_claim_requires_matching_receipt(tmp_path, monkeypatch, mode, receipt):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    for producer in ('agy', 'hermes'):
        enroll_identity(tmp_path, producer, capabilities=('message',), topics=('okf/handoff',))
    if mode == 'protected':
        set_policy_mode(tmp_path, mode)
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'})
        route_pending(store._conn, tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'))
    def prune(call, renew):
        result = renew()
        if call == 1:
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
                if not receipt:
                    store._conn.execute('DELETE FROM inbox_outbox WHERE event_id=?', (event.event_id,))
                store._conn.commit()
        return result
    patch_main_thread_renew(monkeypatch, prune)
    result = run_once(tmp_path, config(tmp_path))
    assert bool(started) is receipt
    assert result[0]['status'] == ('processed' if receipt else 'quarantined')

def test_stale_retained_source_runs_but_default_read_rejects(tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    import agentbus.identity as identity

    event = setup_signed_task(tmp_path, 'protected')
    class FutureDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(hours=2)
    monkeypatch.setattr(identity, 'datetime', FutureDateTime)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_verified_event(event.event_id)[1].reason == 'envelope_stale'
        assert store.get_verified_event(event.event_id, enforce_replay_window=False)[1].verified
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'))
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]['status'] == 'processed'
    assert started == [True]


@pytest.mark.sla_held
def test_stale_inbox_source_sla_remains_held(tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    import agentbus.identity as identity
    import agentbus.store as store_module
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode

    bootstrap_workspace_identity(tmp_path)
    for producer in ('agy', 'hermes'):
        enroll_identity(tmp_path, producer, capabilities=('message',), topics=('okf/handoff',))
    set_policy_mode(tmp_path, 'protected')
    with EventStore(tmp_path, auto_prune=False) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'},
                                 sla_timeout_minutes=1)
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(event.event_id, 'hermes', event.to_dict())

    class FutureDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(hours=2)

    monkeypatch.setattr(identity, 'datetime', FutureDateTime)
    monkeypatch.setattr(store_module, 'datetime', FutureDateTime)
    monkeypatch.setattr(loop, 'datetime', FutureDateTime)
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_verified_event(event.event_id)[1].reason == 'envelope_stale'
        assert store.expire_sla_breaches() == []
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **kwargs: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]['status'] == 'processed'
    assert started == [event.event_id]
    with EventStore(tmp_path, auto_prune=False) as store:
        source, verification = store.get_verified_event(event.event_id, enforce_replay_window=False)
        assert verification.verified
        assert source.status == 'PUBLISHED'
        assert store.poll('okf/dead-letter', since_id=0)['events'] == []
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_execution_intent_quarantines_across_runs_dirs(tmp_path, monkeypatch):
    import hashlib

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    inbox_path = (tmp_path / cfg.intake.inbox_path).resolve()
    key = hashlib.sha256(f'{inbox_path}\0{cfg.producer_id}\0{event_id}'.encode()).hexdigest()
    marker = tmp_path / '.agentbus' / 'execution-intents' / f'{key}.json'
    loop.write_synced_json(marker, {'event_id': event_id, 'recipient': cfg.producer_id})
    cfg.runs_dir = '.agentbus/other-runs'
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'quarantined'
    assert result[0]['reason'] == 'adapter outcome unknown: checkpoint not durable'
    assert not started
    assert marker.exists()
    with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        task_id = inbox.list_tasks()[0]['task_id']
        assert not inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


def test_execution_intent_survives_crash_after_adapter_across_runs_dirs(tmp_path, monkeypatch):
    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=1000, renew_interval_ms=100)
    effects = []

    def crash(*args, **kwargs):
        effects.append('effect')
        raise SystemExit('simulated process death')

    monkeypatch.setattr(EchoAdapter, 'start_turn', crash)
    with pytest.raises(SystemExit, match='simulated process death'):
        run_once(tmp_path, cfg)
    assert not list(tmp_path.rglob('turn.json'))
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        task = inbox.list_tasks()[0]
        now_ms = task['lease_until_ms'] + 1
        expired = inbox.list_expired(now_ms=now_ms)
        assert inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
    _make_task_available(tmp_path)
    cfg.runs_dir = '.agentbus/other-runs'
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'quarantined'
    assert result[0]['reason'] == 'adapter outcome unknown: checkpoint not durable'
    assert effects == ['effect']


@pytest.mark.skipif(sys.platform == 'win32', reason='paired restore unsupported on Windows')
def test_restore_ack_preserve_live_done_without_claim(tmp_path, monkeypatch):
    from agentbus import task_backup

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    path = tmp_path / cfg.intake.inbox_path
    with EventStore(tmp_path) as store:
        backup = task_backup.backup_paired_databases(store.db_path, path, tmp_path / 'backup')
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    task_backup.restore_paired_databases(
        tmp_path, path, backup, actor='operator', reason='recover', preserve_live_done=True,
    )
    marker = loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
        event_id, fallback_runner_id=cfg.runner_id,
    ) / 'restore-ack.json'
    assert marker.exists()
    original_claim = TaskInbox.claim
    def no_claim(self, *args, **kwargs):
        claim = original_claim(self, *args, **kwargs)
        assert claim is None or claim.event_id != event_id, 'completed task was claimed'
        return claim
    monkeypatch.setattr(TaskInbox, 'claim', no_claim)
    assert run_once(tmp_path, cfg) == []
    assert run_once(tmp_path, cfg) == []
    assert not marker.exists()
    with EventStore(tmp_path) as store:
        rows = store._conn.execute('SELECT count(*) FROM events WHERE causation_id=?', (event_id,)).fetchone()[0]
        assert rows == 1
    with TaskInbox(path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.skipif(sys.platform == 'win32', reason='paired restore unsupported on Windows')
def test_restored_suspend_ack_waits_for_inbox_checkpoint_wait_registration(tmp_path, monkeypatch):
    from agentbus import task_backup
    from agentbus.runner.wait_store import WaitStore

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    path = tmp_path / cfg.intake.inbox_path
    with EventStore(tmp_path) as store:
        backup = task_backup.backup_paired_databases(store.db_path, path, tmp_path / 'backup')
    calls = []
    def suspend(self, wake, budget_remaining):
        calls.append(wake.event_id)
        return TurnResult(ok=True, status='suspended', summary='waiting', detail={'await': {}})
    monkeypatch.setattr(EchoAdapter, 'start_turn', suspend)
    register = loop.register_wait_from_await_drop
    def unavailable(*args, **kwargs):
        raise OSError('temporary failure')
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', unavailable)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    task_backup.restore_paired_databases(tmp_path, path, backup, actor='operator', reason='recover')
    marker = loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
        event_id, fallback_runner_id=cfg.runner_id,
    ) / 'restore-ack.json'
    assert marker.exists()
    assert WaitStore(tmp_path).list_waits(status=None) == []

    def acks():
        with EventStore(tmp_path) as store:
            rows = store._conn.execute(
                "SELECT payload FROM events WHERE causation_id=? AND producer_id='hermes'", (event_id,)).fetchall()
        return [json.loads(row[0])['summary'] for row in rows]
    with EventStore(tmp_path) as store:
        loop._reconcile_restore_acks(tmp_path, cfg, store)
    assert marker.exists()
    assert acks() == []

    acks_at_registration = []
    def recorded(*args, **kwargs):
        acks_at_registration.append(acks())
        return register(*args, **kwargs)
    monkeypatch.setattr(loop, 'register_wait_from_await_drop', recorded)
    result = run_once(tmp_path, cfg)
    assert [r['status'] for r in result] == ['suspended']
    assert acks_at_registration == [[]]
    assert calls == [event_id]
    assert [w.origin_event_id for w in WaitStore(tmp_path).list_waits(status=None)] == [event_id]
    published = acks()
    assert len(published) == 1 and published[0].startswith('RUNNER_SUSPEND:')
    assert run_once(tmp_path, cfg) == []
    assert not marker.exists()
    assert acks() == published
    assert calls == [event_id]


def _intent_files(ws):
    return sorted((ws / '.agentbus' / 'execution-intents').glob('*.json'))


def _hook_intent_sync(monkeypatch, hook):
    """Run hook() right after the execution intent is durably written."""
    orig_write = loop.write_synced_json
    synced = []

    def write(path, body):
        orig_write(path, body)
        if Path(path).parent.name == 'execution-intents':
            synced.append(Path(path))
            assert Path(path).exists()
            hook()

    monkeypatch.setattr(loop, 'write_synced_json', write)
    return synced


@pytest.mark.parametrize('signal', ['event', 'fence'])
def test_lease_lost_during_intent_sync_never_starts_adapter(tmp_path, monkeypatch, signal):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    lost = []
    original = loop.process_envelope

    def capture(*args, **kwargs):
        lost.append(kwargs['lease_lost'])
        return original(*args, **kwargs)

    def lose():
        if signal == 'event':
            lost[0].set()
        else:
            with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
                inbox._conn.execute('UPDATE task_inbox SET fence=fence+1')

    monkeypatch.setattr(loop, 'process_envelope', capture)
    orig_write = loop.write_synced_json
    synced = _hook_intent_sync(monkeypatch, lose)
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, cfg)
    assert len(synced) == 1
    assert started == []
    assert _intent_files(tmp_path) == []
    assert not list(tmp_path.rglob('turn.json'))
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'
        # Let the retained claim lapse without moving the inbox clock.
        now_ms = int(time.time() * 1000)
        inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now_ms - 1,))
        expired = inbox.list_expired(now_ms=now_ms)
        assert inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
    # The halted claim is a safe retry: a successor runs the adapter once.
    monkeypatch.setattr(loop, 'process_envelope', original)
    monkeypatch.setattr(loop, 'write_synced_json', orig_write)
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'processed'
    assert started == [event_id]
    assert _intent_files(tmp_path) == []
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_lease_loss_during_started_intent_write_never_starts_adapter(tmp_path, monkeypatch):
    setup_task(tmp_path)
    cfg = config(tmp_path)
    started, lost = [], []
    original_process = loop.process_envelope
    original_write = loop.write_synced_json

    def capture(*args, **kwargs):
        lost.append(kwargs['lease_lost'])
        return original_process(*args, **kwargs)

    def write(path, body):
        original_write(path, body)
        if Path(path).parent.name == 'execution-intents' and body.get('stage') == 'started':
            lost[0].set()

    monkeypatch.setattr(loop, 'process_envelope', capture)
    monkeypatch.setattr(loop, 'write_synced_json', write)
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *args, **kwargs: started.append(True))
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, cfg)
    assert started == []
    assert _intent_files(tmp_path) == []


@pytest.mark.parametrize('stage', [pytest.param('reserved', marks=pytest.mark.sla_held),
                                   pytest.param('started', marks=pytest.mark.sla_held)])
def test_sla_deadline_during_intent_sync_runs_under_hold(tmp_path, monkeypatch, stage):
    from datetime import datetime, timedelta, timezone
    event_id = setup_task(tmp_path)
    clock = [datetime.now(timezone.utc)]
    deadline = (clock[0] + timedelta(seconds=1)).isoformat()

    class ControlledDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0]

    monkeypatch.setattr(loop, 'datetime', ControlledDateTime)
    monkeypatch.setattr('agentbus.store.datetime', ControlledDateTime)
    original_claim = TaskInbox.claim
    def claim_at_start(self, *args, **kwargs):
        kwargs['now_ms'] = int(clock[0].timestamp() * 1000)
        return original_claim(self, *args, **kwargs)
    monkeypatch.setattr(TaskInbox, 'claim', claim_at_start)
    with EventStore(tmp_path, auto_prune=False) as store:
        store._conn.execute('UPDATE events SET sla_cleared=0, sla_deadline=? WHERE event_id=?', (deadline, event_id))
        store._conn.commit()
    started = []
    monkeypatch.setattr(
        EchoAdapter, 'start_turn',
        lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'),
    )

    synced = []
    original_write = loop.write_synced_json
    def write(path, body):
        original_write(path, body)
        if Path(path).parent.name == 'execution-intents' and body.get('stage') == stage:
            synced.append(path)
            clock[0] += timedelta(seconds=2)
    monkeypatch.setattr(loop, 'write_synced_json', write)
    result = run_once(tmp_path, config(tmp_path))
    assert len(synced) == 1
    assert result[0]['status'] == 'processed' and result[0]['ok'] and started
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with EventStore(tmp_path, auto_prune=False) as store:
        assert store.get_event(event_id).status == 'PUBLISHED'
        assert store.poll('okf/dead-letter', since_id=0)['events'] == []
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def _retained_signed_task(ws, mode, idempotency_key=None, legacy_envelope=False):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(ws)
    for producer in ('agy', 'hermes'):
        enroll_identity(ws, producer, capabilities=('message',), topics=('okf/handoff',))
    if mode == 'protected':
        set_policy_mode(ws, mode)
    with EventStore(ws, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'}, idempotency_key=idempotency_key)
        if idempotency_key:
            # Model an older row with distinct signed and scoped keys; the
            # capture trigger must preserve both values in the retained wake.
            columns = [row[1] for row in store._conn.execute('PRAGMA table_info(events)')
                       if row[1] not in ('event_id', 'idempotency_key', 'scoped_idempotency_key')]
            names = ','.join(columns)
            values = ','.join('NULL' if name == 'hash' else name for name in columns)
            cursor = store._conn.execute(
                f'INSERT INTO events ({names},idempotency_key,scoped_idempotency_key) '
                f'SELECT {values},?,? FROM events WHERE event_id=?',
                (idempotency_key, 'different-scoped-key', event.event_id),
            )
            store._conn.execute('DELETE FROM inbox_outbox WHERE event_id=?', (event.event_id,))
            store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
            from types import SimpleNamespace
            event = SimpleNamespace(event_id=cursor.lastrowid)
            store._conn.commit()
        if legacy_envelope:
            store._conn.execute("UPDATE inbox_outbox SET envelope_json=json_remove(envelope_json, '$.idempotency_key', '$.signed_idempotency_key') WHERE event_id=?", (event.event_id,))
            store._conn.commit()
        assert route_pending(store._conn, ws / '.agentbus/task_inbox.db', workspace=ws) == 1
        # Pruned before the claim, so the wake is retained from the receipt.
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
        store._conn.commit()
    return event


@pytest.mark.parametrize('mode', ['audit', 'protected'])
def test_retained_wake_revoked_during_adapter_setup_fails_closed(tmp_path, monkeypatch, mode):
    from agentbus.identity import revoke_identity_key

    event = _retained_signed_task(tmp_path, mode)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake) or TurnResult(ok=True, summary='done'))
    sources = []
    original_process = loop.process_envelope
    original_adapter = loop.get_adapter

    def process(root, cfg, wake, **kwargs):
        sources.append((wake.source, wake.identity_verified))
        return original_process(root, cfg, wake, **kwargs)

    def adapter(*args, **kwargs):
        result = original_adapter(*args, **kwargs)
        revoke_identity_key(tmp_path, event.identity_envelope['signed']['key_id'])
        return result

    monkeypatch.setattr(loop, 'process_envelope', process)
    monkeypatch.setattr(loop, 'get_adapter', adapter)
    res = run_once(tmp_path, config(tmp_path))
    assert sources == [('task_inbox', True)]
    assert started == []
    assert res[0]['status'] == 'quarantined'
    assert 'retained' in res[0]['reason']
    assert _intent_files(tmp_path) == []
    assert not list(tmp_path.rglob('turn.json'))
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'


@pytest.mark.parametrize('missing', ['trust-root.json', 'policy.json', 'registry.json'])
def test_retained_wake_rejects_incomplete_identity_set(tmp_path, monkeypatch, missing):
    _retained_signed_task(tmp_path, 'protected')
    (tmp_path / '.agentbus' / 'identity' / missing).unlink()
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *args, **kwargs: started.append(True))
    result = run_once(tmp_path, config(tmp_path))
    assert not started
    assert result[0]['status'] == 'quarantined'
    assert 'incomplete workspace identity' in result[0]['reason']


def test_retained_wake_policy_tightened_during_intent_sync_fails_closed(tmp_path, monkeypatch):
    import hashlib
    from datetime import datetime, timezone
    from agentbus.identity import bootstrap_workspace_identity, set_policy_mode
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)  # audit: an unsigned retained wake may run
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        record = {
            'event_id': 99, 'topic': 'okf/handoff', 'producer_id': 'agy',
            'timestamp': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), 'schema_version': '1.0',
            'payload': {'from': 'agy', 'to': 'hermes', 'summary': 'legacy'},
        }
        raw_json = json.dumps(record, sort_keys=True, separators=(',', ':'))
        digest = hashlib.sha256(raw_json.encode()).hexdigest()
        store._conn.execute(
            "INSERT INTO inbox_outbox(event_id,recipient,envelope_json,envelope_digest,state) VALUES(99,'hermes',NULL,?,'DELIVERED')",
            (digest,),
        )
        store._conn.commit()
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(99, 'hermes', json.loads(raw_json))
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake) or TurnResult(ok=True, summary='done'))
    synced = _hook_intent_sync(monkeypatch, lambda: set_policy_mode(tmp_path, 'protected'))
    res = run_once(tmp_path, config(tmp_path))
    assert len(synced) == 1
    assert started == []
    assert res[0]['status'] == 'quarantined'
    assert 'retained inbox identity rejected' in res[0]['reason']
    assert _intent_files(tmp_path) == []
    assert not list(tmp_path.rglob('turn.json'))
    assert not list(tmp_path.rglob('outcome-unknown.json'))


def test_retained_wake_still_trusted_runs_after_final_recheck(tmp_path, monkeypatch):
    event = _retained_signed_task(tmp_path, 'protected', idempotency_key='caller-key')
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append((wake.event_id, wake.source, wake.identity_verified))
                        or TurnResult(ok=True, summary='done'))
    receipts = []
    original_receipt = EventStore.verify_inbox_receipt

    def receipt(self, *args, **kwargs):
        receipts.append(len(_intent_files(tmp_path)))
        return original_receipt(self, *args, **kwargs)

    monkeypatch.setattr(EventStore, 'verify_inbox_receipt', receipt)
    res = run_once(tmp_path, config(tmp_path))
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [(event.event_id, 'task_inbox', True)]
    # Checked at claim and repeatedly before and after the started-intent write.
    assert len(receipts) >= 7
    assert receipts[0] == 0 and all(count == 1 for count in receipts[1:])
    assert _intent_files(tmp_path) == []
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_budget_exceeded_without_intent_dir_does_not_sync_missing_dir(tmp_path, monkeypatch):
    from agentbus.runner.budget import ChainBudget

    event_id = setup_task(tmp_path)
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml', intake={'mode': 'task_inbox'},
                                                budget={'max_turns_per_chain': 1}))
    budget = ChainBudget(loop.runner_state_path(tmp_path, cfg.runner_id), 1, strict=True)
    budget.record(str(event_id))
    assert budget.would_exceed(str(event_id))
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    intents = tmp_path / '.agentbus' / 'execution-intents'
    assert not intents.exists()
    res = run_once(tmp_path, cfg)
    assert started == []
    assert res[0]['status'] == 'quarantined'
    assert res[0]['reason'] == 'runner outcome: processed'
    assert not intents.exists()
    checkpoint = json.loads(next(tmp_path.rglob('turn.json')).read_text())
    assert checkpoint['result']['summary'].startswith('RUNNER_ERROR: budget exceeded')
    with EventStore(tmp_path, auto_prune=False) as store:
        acks = store._conn.execute('SELECT payload FROM events WHERE causation_id=?', (event_id,)).fetchall()
    assert len(acks) == 1 and 'budget exceeded' in acks[0][0]


def test_task_inbox_rejects_symlinked_execution_intent_dir_preserving_unknown_marker(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml', intake={'mode': 'task_inbox'}))
    checkpoint = loop.runner_artifact_dir(
        tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id}, event_id,
        fallback_runner_id=cfg.runner_id,
    ) / 'turn.json'
    unknown_marker = checkpoint.with_name(loop._UNKNOWN_OUTCOME)
    unknown_marker.parent.mkdir(parents=True, exist_ok=True)
    unknown_marker.write_text('{"event_id": 1}', encoding='utf-8')
    outside = tmp_path.parent / f'{tmp_path.name}-intent-outside'
    outside.mkdir()
    intents = tmp_path / '.agentbus' / 'execution-intents'
    intents.parent.mkdir(parents=True, exist_ok=True)
    intents.symlink_to(outside, target_is_directory=True)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    result = run_once(tmp_path, cfg)
    assert started == []
    assert result[0]['status'] == 'quarantined'
    assert str(result[0]['reason']).startswith(loop._UNKNOWN_OUTCOME_REASON)
    assert unknown_marker.is_file()
    assert list(outside.iterdir()) == []


def test_clear_execution_intent_syncs_parent_only_after_unlink(tmp_path, monkeypatch):
    synced = []
    monkeypatch.setattr(loop, 'sync_directory', synced.append)
    missing = tmp_path / 'never-created' / 'intent.json'
    assert loop._clear_execution_intent(missing) is False
    assert synced == [] and not missing.parent.exists()
    present = tmp_path / 'intents' / 'intent.json'
    present.parent.mkdir()
    absent = present.parent / 'other.json'
    assert loop._clear_execution_intent(absent) is False
    assert synced == []
    present.write_text('{}')
    assert loop._clear_execution_intent(present) is True
    assert not present.exists() and synced == [present.parent]


def _expire_and_requeue(ws, cfg, inbox=None):
    """Lapse the held claim and requeue it as a reaper would (target unchanged)."""
    def requeue(inbox):
        now_ms = int(time.time() * 1000)
        inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now_ms - 1,))
        inbox._conn.commit()
        expired = inbox.list_expired(now_ms=now_ms)
        assert inbox.requeue_expired(expired[0], now_ms=now_ms, actor='reaper')
        inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
        inbox._conn.commit()
        assert inbox.list_tasks()[0]['status'] == 'READY'

    if inbox is not None:
        return requeue(inbox)
    with TaskInbox(ws / cfg.intake.inbox_path, workspace=ws) as opened:
        requeue(opened)


def _crash_after_intent_removal(monkeypatch):
    original = loop._clear_execution_intent

    def crash(intent, *args, **kwargs):
        original(intent, *args, **kwargs)
        raise SystemExit('simulated process death')

    monkeypatch.setattr(loop, '_clear_execution_intent', crash)
    return original



def test_checkpoint_owner_survives_crash_between_intent_removal_and_finalize(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original_clear = _crash_after_intent_removal(monkeypatch)
    with pytest.raises(SystemExit, match='simulated process death'):
        run_once(tmp_path, cfg)
    assert started == [event_id]
    assert _intent_files(tmp_path) == []
    assert len(list(tmp_path.rglob('turn.json'))) == 1
    _expire_and_requeue(tmp_path, cfg)

    monkeypatch.setattr(loop, '_clear_execution_intent', original_clear)
    successor = config(tmp_path)
    successor.runner_id = 'test-runner-2'
    successor.runs_dir = '.agentbus/other-runs'
    # The successor has neither the checkpoint nor the removed intent; it
    # must not be able to claim the task and repeat the adapter turn.
    assert run_once(tmp_path, successor) == []
    assert started == [event_id]
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        task = inbox.task_details(inbox.list_tasks()[0]['task_id'])
        assert task['status'] == 'READY'
        assert task['target_runner'] == cfg.runner_id

    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event_id]
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'
    with EventStore(tmp_path, auto_prune=False) as store:
        acks = store._conn.execute('SELECT count(*) FROM events WHERE causation_id=?', (event_id,)).fetchone()[0]
    assert acks == 1


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_checkpoint_owner_survives_crash_between_intent_removal_and_finalize(
        tmp_path, monkeypatch, broker_start):
    ws, event, app, server, thread, _ = _broker_signed_inbox(tmp_path, broker_start)

    def runner_config(runner_id, runs_dir=None):
        cfg = config(ws, broker_socket=str(server.socket_path))
        cfg.producer_id = 'codex'
        cfg.accept_to = ['codex']
        cfg.runner_id = runner_id
        if runs_dir:
            cfg.runs_dir = runs_dir
        return cfg

    cfg = runner_config('test-runner-1')
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original_clear = _crash_after_intent_removal(monkeypatch)
    with pytest.raises(SystemExit, match='simulated process death'):
        run_once(ws, cfg)
    assert started == [event.event_id]
    assert _intent_files(ws) == []
    assert app.inbox.task_details(app.inbox.list_tasks()[0]['task_id'])['target_runner'] == cfg.runner_id
    _expire_and_requeue(ws, cfg, inbox=app.inbox)

    monkeypatch.setattr(loop, '_clear_execution_intent', original_clear)
    assert run_once(ws, runner_config('test-runner-2', '.agentbus/other-runs')) == []
    assert started == [event.event_id]
    res = run_once(ws, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'


def test_lease_loss_halt_keeps_successor_execution_intent(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    lost = []
    original = loop.process_envelope

    def capture(*args, **kwargs):
        lost.append(kwargs['lease_lost'])
        return original(*args, **kwargs)

    monkeypatch.setattr(loop, 'process_envelope', capture)
    successor = {'event_id': event_id, 'recipient': cfg.producer_id,
                 'owner': 'test-runner-2:successor-claim', 'fence': 99}
    written = []

    def successor_takes_over():
        # The lease lapsed; a successor reclaimed the task and synced its own
        # intent at the shared per-event path before this runner noticed.
        [path] = _intent_files(tmp_path)
        written.append(json.loads(path.read_text()))
        path.write_text(json.dumps(successor))
        lost[0].set()

    _hook_intent_sync(monkeypatch, successor_takes_over)
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, cfg)
    assert started == []
    [mine] = written
    assert mine['owner'].startswith(f'{cfg.runner_id}:') and type(mine['fence']) is int
    assert [json.loads(path.read_text()) for path in _intent_files(tmp_path)] == [successor]


def test_reserve_execution_intent_write_failure_and_existing_intent(tmp_path, monkeypatch):
    intent = tmp_path / 'intent.json'
    body = {'event_id': 1, 'recipient': 'hermes'}
    original_dump = loop.json.dump

    def fail_write(data, stream):
        stream.write('{')
        raise OSError('staging write failed')

    monkeypatch.setattr(loop.json, 'dump', fail_write)
    with pytest.raises(OSError, match='staging write failed'):
        loop._reserve_execution_intent(intent, body)
    assert list(tmp_path.iterdir()) == [tmp_path / "intent.json.lock"]

    monkeypatch.setattr(loop.json, 'dump', original_dump)
    intent.write_text('existing')
    with pytest.raises(FileExistsError):
        loop._reserve_execution_intent(intent, body)
    assert intent.read_text() == 'existing'
    assert set(tmp_path.iterdir()) == {intent, tmp_path / "intent.json.lock"}


def test_clear_execution_intent_expected_body_only_removes_matching_intent(tmp_path, monkeypatch):
    synced = []
    monkeypatch.setattr(loop, 'sync_directory', synced.append)
    intent = tmp_path / 'intents' / 'intent.json'
    intent.parent.mkdir()
    mine = {'event_id': 1, 'recipient': 'hermes', 'owner': 'runner:a', 'fence': 1}
    intent.write_text(json.dumps({**mine, 'owner': 'runner:b', 'fence': 2}))
    assert loop._clear_execution_intent(intent, expected=mine) is False
    intent.write_text('{not json')
    assert loop._clear_execution_intent(intent, expected=mine) is False
    assert intent.exists() and synced == []
    assert loop._clear_execution_intent(tmp_path / 'intents' / 'absent.json', expected=mine) is False
    intent.write_text(json.dumps(mine))
    assert loop._clear_execution_intent(intent, expected=mine) is True
    assert not intent.exists() and synced == [intent.parent]


def test_unknown_outcome_quarantine_keeps_evidence_and_blocks_generic_redrive(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_write = loop.write_synced_json

    def fail_checkpoint(path, data):
        if Path(path).name == 'turn.json':
            raise OSError('fsync failed')
        return orig_write(path, data)

    monkeypatch.setattr(loop, 'write_synced_json', fail_checkpoint)
    cfg = config(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'quarantined'
    assert res[0]['reason'].startswith(loop._UNKNOWN_OUTCOME_REASON)
    assert started == [event_id]
    assert len(_intent_files(tmp_path)) == 1
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        task_id = inbox.list_tasks()[0]['task_id']
        assert not inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
        assert inbox.list_tasks()[0]['status'] == 'QUARANTINE'
        assert inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op',
                                         reason='effects reconciled', reconciled_unknown_outcome=True)
    monkeypatch.setattr(loop, 'write_synced_json', orig_write)
    _make_task_available(tmp_path)
    # Reconciling the queue alone does not erase the runner's evidence: the
    # task is held again instead of repeating the adapter turn.
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'quarantined'
    assert res[0]['reason'] == loop._UNKNOWN_OUTCOME_REASON
    assert started == [event_id]
    assert len(_intent_files(tmp_path)) == 1
    assert len(list(tmp_path.rglob('outcome-unknown.json'))) == 1


def test_pre_execution_quarantine_clears_own_intent_and_stays_redrivable(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_write = loop.write_synced_json

    def reject():
        raise ValueError('intent sync rejected')

    _hook_intent_sync(monkeypatch, reject)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'quarantined' and res[0]['reason'] == 'intent sync rejected'
    assert started == []
    assert _intent_files(tmp_path) == []
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        task_id = inbox.list_tasks()[0]['task_id']
        assert inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
    monkeypatch.setattr(loop, 'write_synced_json', orig_write)
    _make_task_available(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event_id]


def test_intent_directory_sync_failure_clears_own_intent_and_retries_once(tmp_path, monkeypatch):
    import agentbus.wake_mailbox as wake_mailbox

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    orig_sync = wake_mailbox.sync_directory
    failed = []

    def failing_sync(path):
        # The intent is already renamed into place when its directory sync
        # fails, so the failed write leaves this claim's intent on disk.
        if Path(path).name == 'execution-intents' and not failed:
            failed.append(Path(path))
            assert len(_intent_files(tmp_path)) == 1
            raise OSError('directory fsync failed')
        return orig_sync(path)

    monkeypatch.setattr(wake_mailbox, 'sync_directory', failing_sync)
    res = run_once(tmp_path, cfg)
    assert failed
    assert res[0]['status'] == 'retry_deferred'
    assert started == []
    assert _intent_files(tmp_path) == []
    assert not list(tmp_path.rglob('outcome-unknown.json'))
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'
    _make_task_available(tmp_path)
    res = run_once(tmp_path, cfg)
    assert res[0]['status'] == 'processed' and res[0]['ok']
    assert started == [event_id]
    assert _intent_files(tmp_path) == []
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


@pytest.mark.parametrize('sqlite_busy', [False, True])
def test_failed_unused_intent_cleanup_releases_claim_and_retains_when_defer_fails(tmp_path, monkeypatch, sqlite_busy):
    import agentbus.wake_mailbox as wake_mailbox
    import sqlite3
    from agentbus.task_inbox import TaskInbox

    setup_task(tmp_path)
    cfg = config(tmp_path)
    original_sync = wake_mailbox.sync_directory
    def failing_sync(path):
        if Path(path).name == 'execution-intents':
            raise OSError('intent sync unavailable')
        return original_sync(path)
    def failing_clear(*args, **kwargs):
        raise OSError('intent cleanup unavailable')
    monkeypatch.setattr(wake_mailbox, 'sync_directory', failing_sync)
    monkeypatch.setattr(loop, '_clear_execution_intent', failing_clear)
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_deferred'
    assert len(_intent_files(tmp_path)) == 1
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'READY'

    _make_task_available(tmp_path)
    error = sqlite3.OperationalError('database is locked') if sqlite_busy else OSError('defer unavailable')
    monkeypatch.setattr(TaskInbox, 'defer_retry', lambda *a, **kw: (_ for _ in ()).throw(error))
    assert run_once(tmp_path, cfg)[0]['status'] == 'retry_pending'
    with TaskInbox(tmp_path / cfg.intake.inbox_path, workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


def test_prestart_defer_busy_returns_retry_pending(tmp_path, monkeypatch):
    import sqlite3
    import agentbus.wake_mailbox as wake_mailbox

    setup_task(tmp_path)
    original_sync = wake_mailbox.sync_directory
    def failing_sync(path):
        if Path(path).name == 'execution-intents':
            raise OSError('intent sync unavailable')
        return original_sync(path)
    monkeypatch.setattr(wake_mailbox, 'sync_directory', failing_sync)
    monkeypatch.setattr(loop, '_clear_execution_intent', lambda *a, **kw: (_ for _ in ()).throw(OSError('cleanup unavailable')))
    monkeypatch.setattr(TaskInbox, 'defer_retry', lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError('database is locked')))
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'retry_pending'
    with TaskInbox(tmp_path / '.agentbus' / 'task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'


@pytest.mark.parametrize('via_broker', [False, pytest.param(
    True, marks=pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX'))])
def test_started_intent_sync_failure_releases_claim_without_lease_expiry(tmp_path, monkeypatch, broker_start, via_broker):
    import agentbus.wake_mailbox as mailbox

    app = server = thread = None
    if via_broker:
        ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
        event_id = event.event_id
    else:
        ws = tmp_path
        event_id = setup_task(ws)
        cfg = config(ws)
    original_sync = mailbox.sync_directory
    started = []
    fail_second_sync = {'seen_reserved': False}

    def sync(path):
        if Path(path).name == 'execution-intents':
            if not fail_second_sync['seen_reserved']:
                fail_second_sync['seen_reserved'] = True
                return original_sync(path)
            raise OSError('started intent dir sync failed')
        return original_sync(path)

    monkeypatch.setattr(mailbox, 'sync_directory', sync)
    monkeypatch.setattr(TaskInbox, 'record_prestart_safe',
                        lambda *a, **kw: (_ for _ in ()).throw(OSError('attestation unavailable')))
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **kw: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    try:
        assert run_once(ws, cfg)[0]['status'] == 'retry_deferred'
        assert not _intent_files(ws)
        with TaskInbox(ws / cfg.intake.inbox_path, workspace=ws) as inbox:
            task = inbox.list_tasks()[0]
            assert task['status'] == 'READY'
            assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE task_id=? AND operation='prestart_safe'", (task['task_id'],)).fetchone()[0] == 0
        assert started == []
        _make_task_available(ws)
        monkeypatch.setattr(mailbox, 'sync_directory', original_sync)
        assert run_once(ws, cfg)[0]['status'] == 'processed'
        assert started == [event_id]
        assert not _intent_files(ws)
    finally:
        if server:
            server.shutdown()
            server.server_close()
            thread.join()
            app.close()


@pytest.mark.parametrize('via_broker', [False, pytest.param(
    True, marks=pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX'))])
def test_prestart_intent_recovery_across_expiry(tmp_path, monkeypatch, broker_start, via_broker):
    import agentbus.wake_mailbox as mailbox

    app = server = thread = None
    if via_broker:
        ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
        event_id = event.event_id
    else:
        ws = tmp_path
        event_id = setup_task(ws)
        cfg = config(ws)
    original_sync = mailbox.sync_directory
    original_clear = loop._clear_execution_intent
    started = []
    def sync(path):
        if Path(path).name == 'execution-intents':
            raise OSError('intent sync unavailable')
        return original_sync(path)
    def clear(*args, **kwargs):
        raise OSError('cleanup unavailable')
    monkeypatch.setattr(mailbox, 'sync_directory', sync)
    monkeypatch.setattr(loop, '_clear_execution_intent', clear)
    if via_broker:
        from agentbus.client import BrokerTransport, BrokerTransportError

        monkeypatch.setattr(BrokerTransport, 'task_defer_retry', lambda *a, **kw: (_ for _ in ()).throw(BrokerTransportError('broker_unavailable')))
    else:
        monkeypatch.setattr(TaskInbox, 'defer_retry', lambda *a, **kw: (_ for _ in ()).throw(OSError('defer unavailable')))
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **kw: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    try:
        for _ in range(2):
            assert run_once(ws, cfg)[0]['status'] == 'retry_pending'
            with TaskInbox(ws / cfg.intake.inbox_path, workspace=ws) as inbox:
                now = int(time.time() * 1000)
                inbox._conn.execute('UPDATE task_inbox SET lease_until_ms=?', (now - 1,))
                claim = inbox.list_expired(now_ms=now)[0]
                assert inbox.requeue_expired(claim, now_ms=now, actor='router', safe_reclaim=True)
        monkeypatch.setattr(mailbox, 'sync_directory', original_sync)
        monkeypatch.setattr(loop, '_clear_execution_intent', original_clear)
        monkeypatch.undo()
        monkeypatch.setattr(EchoAdapter, 'start_turn',
                            lambda self, wake, **kw: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
        assert run_once(ws, cfg)[0]['status'] == 'processed'
        assert started == [event_id]
        assert not _intent_files(ws)
    finally:
        if server:
            server.shutdown()
            server.server_close()
            thread.join()
            app.close()


def test_prestart_safe_survives_multiple_expiries(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        safe = []
        for now, owner in ((100, 'one'), (112, 'two')):
            claim = inbox.claim('codex', owner, now_ms=now, lease_ms=10)
            assert list(claim.prestart_safe) == safe
            assert inbox.record_prestart_safe(claim, now_ms=now + 1)
            assert inbox.record_prestart_safe(claim, now_ms=now + 1)
            safe.append({'owner': owner, 'fence': claim.fence})
            assert inbox.requeue_expired(claim, now_ms=now + 11, actor='router', safe_reclaim=True)
        third = inbox.claim('codex', 'three', now_ms=124, lease_ms=10)
        assert list(third.prestart_safe) == safe
        assert not inbox.record_prestart_safe(claim, now_ms=125)
        assert not inbox.requeue_expired(third, now_ms=135, actor='router', safe_reclaim=True)
        assert inbox.task_details(task)['status'] == 'CLAIMED'
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='prestart_safe'").fetchone()[0] == 2


def test_intent_sync_failure_with_lease_loss_cleans_reservation(tmp_path, monkeypatch):
    import agentbus.wake_mailbox as mailbox

    setup_task(tmp_path)
    lost = []
    original_process = loop.process_envelope
    original_sync = mailbox.sync_directory
    started = []

    def process(*args, **kwargs):
        lost.append(kwargs['lease_lost'])
        return original_process(*args, **kwargs)

    def sync(path):
        if Path(path).name == 'execution-intents' and _intent_files(tmp_path):
            lost[0].set()
            raise OSError('intent sync failed')
        return original_sync(path)

    monkeypatch.setattr(loop, 'process_envelope', process)
    monkeypatch.setattr(mailbox, 'sync_directory', sync)
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    with pytest.raises(RuntimeError, match='lease renewal lost'):
        run_once(tmp_path, config(tmp_path))
    assert not started
    assert not _intent_files(tmp_path)


def test_intent_existing_successor_is_not_overwritten(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    successor = {'event_id': event_id, 'recipient': cfg.producer_id, 'owner': 'successor', 'fence': 99}
    original_link = loop.os.link
    started = []
    collisions = []

    def race(source, destination, *args, **kwargs):
        path = Path(destination)
        if path.parent.name == 'execution-intents' and path.suffix == '.json':
            assert len(path.stem) == 64 and all(c in '0123456789abcdef' for c in path.stem)
            collisions.append(path)
            path.write_text(json.dumps(successor))
        return original_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(loop.os, 'link', race)
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    run_once(tmp_path, cfg)
    assert len(collisions) == 1
    assert not started
    assert [json.loads(p.read_text()) for p in _intent_files(tmp_path)] == [successor]


def test_store_wake_revoked_after_live_read_fails_final_start(tmp_path, monkeypatch):
    from agentbus.identity import revoke_identity_key

    event = setup_signed_task(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    _hook_intent_sync(monkeypatch, lambda: revoke_identity_key(tmp_path, event.identity_envelope['signed']['key_id']))
    result = run_once(tmp_path, config(tmp_path))
    assert not started
    assert result[0]['status'] == 'quarantined'
    assert not _intent_files(tmp_path)


def test_successor_recovers_checkpoint_before_owner_record(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original = TaskInbox.record_checkpoint_owner
    monkeypatch.setattr(TaskInbox, 'record_checkpoint_owner',
                        lambda *args, **kwargs: (_ for _ in ()).throw(SystemExit('crash')))
    with pytest.raises(SystemExit, match='crash'):
        run_once(tmp_path, cfg)
    assert json.loads(_intent_files(tmp_path)[0].read_text())['runner_id'] == cfg.runner_id
    assert json.loads(_intent_files(tmp_path)[0].read_text())['runs_dir'] == cfg.runs_dir
    _expire_and_requeue(tmp_path, cfg)
    monkeypatch.setattr(TaskInbox, 'record_checkpoint_owner', original)
    successor = config(tmp_path)
    successor.runner_id = 'test-runner-2'
    successor.runs_dir = '.agentbus/other-runs'
    result = run_once(tmp_path, successor)
    assert result[0]['status'] == 'processed' and result[0]['ok']
    assert started == [event_id]
    assert not _intent_files(tmp_path)


@pytest.mark.parametrize('outside', ['../outside', 'symlink'])
def test_successor_rejects_checkpoint_outside_workspace(tmp_path, monkeypatch, outside):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    monkeypatch.setattr(TaskInbox, 'record_checkpoint_owner',
                        lambda *args, **kwargs: (_ for _ in ()).throw(SystemExit('crash')))
    with pytest.raises(SystemExit, match='crash'):
        run_once(tmp_path, cfg)
    [intent] = _intent_files(tmp_path)
    data = json.loads(intent.read_text())
    checkpoint = tmp_path / cfg.runs_dir / cfg.runner_id / str(event_id) / 'turn.json'
    outside_dir = tmp_path.parent / f'{tmp_path.name}-outside'
    external_checkpoint = outside_dir / cfg.runner_id / str(event_id) / 'turn.json'
    external_checkpoint.parent.mkdir(parents=True)
    external_checkpoint.write_bytes(checkpoint.read_bytes())
    if outside == 'symlink':
        _symlink_or_skip(tmp_path / 'escape', str(outside_dir), target_is_directory=True)
        outside = 'escape'
    else:
        outside = f'../{outside_dir.name}'
    data['runs_dir'] = outside
    intent.write_text(json.dumps(data))
    _expire_and_requeue(tmp_path, cfg)
    successor = config(tmp_path)
    successor.runner_id = 'test-runner-2'
    successor.runs_dir = '.agentbus/other-runs'
    result = run_once(tmp_path, successor)
    assert result[0]['status'] == 'quarantined'
    assert result[0]['reason'] == 'adapter outcome unknown: checkpoint not durable'


def test_retained_wake_trust_unavailable_at_final_check(tmp_path, monkeypatch):
    import agentbus.identity as identity

    _retained_signed_task(tmp_path, 'audit')
    started = []
    original = loop.get_adapter
    def adapter(*args, **kwargs):
        value = original(*args, **kwargs)
        monkeypatch.setattr(identity, 'configured', lambda root: False)
        return value
    monkeypatch.setattr(loop, 'get_adapter', adapter)
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **k: started.append(wake.identity_verified) or TurnResult(ok=True, summary='done'))
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]['status'] == 'quarantined'
    assert started == []


@pytest.mark.parametrize('retirement_scope,delivered', [('local', False), ('foreign', True), (None, True)])
def test_resume_retirement_shortcut_requires_local_workspace(tmp_path, retirement_scope, delivered):
    from types import SimpleNamespace
    from agentbus.runner.wait_tick import deliver_resume_intake
    from agentbus.workspace_identity import ensure_workspace_id

    cfg = config(tmp_path, inbox_path='.agentbus/custom.db')
    wait = SimpleNamespace(intake_hint=loop._intake_hint(cfg), producer_id=cfg.producer_id,
                           runner_id='runner-a', wait_id='wait-one')
    with EventStore(tmp_path, auto_prune=False) as store:
        local_id = ensure_workspace_id(tmp_path)
        store._conn.execute('CREATE TABLE task_resume_retirement (event_id INTEGER, recipient TEXT, wait_id TEXT, workspace_id TEXT)')
        store._conn.execute('INSERT INTO task_resume_retirement VALUES (?, ?, ?, ?)',
                            (123, cfg.producer_id, wait.wait_id, local_id if retirement_scope == 'local' else retirement_scope))
        store._conn.commit()
    deliver_resume_intake(tmp_path, wait, resume_event_id=123,
                          payload={'from': 'agentbus', 'to': cfg.producer_id, 'summary': 'resume'}, causation_id=1)
    assert (tmp_path / '.agentbus/custom.db').exists() == delivered
    if delivered:
        with TaskInbox(tmp_path / '.agentbus/custom.db') as inbox:
            rows = inbox._conn.execute('SELECT event_id, recipient, status FROM task_inbox').fetchall()
            assert [tuple(row) for row in rows] == [(123, cfg.producer_id, 'READY')]


def test_final_gate_checks_live_status_and_lease_after_last_read(monkeypatch):
    import threading
    from types import SimpleNamespace

    lost = threading.Event()
    reads = []
    class Store:
        workspace = None
        def get_verified_event(self, *args, **kwargs):
            reads.append(1)
            status = 'PUBLISHED' if len(reads) == 1 else 'TIMEOUT_FAILED'
            return SimpleNamespace(status=status, sla_deadline=None, sla_cleared=False), SimpleNamespace(verified=True)
    wake = SimpleNamespace(source='wake:store', event_id=1, identity_verified=True)
    monkeypatch.setattr(loop, 'rehydrate_wake', lambda *a, **k: wake)
    monkeypatch.setattr(loop, '_wake_digest', lambda wake: '')
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: {'status': 'sla_expired'})
    assert loop._final_start_gate(Store(), wake, '', deadline=None, cleared=False,
        retained=False, inbox=True, retained_wake_check=None, lease_check=None, lease_lost=lost) == {'status': 'sla_expired'}
    assert len(reads) == 2
    reads.clear()
    def check():
        lost.set()
    original = Store.get_verified_event
    def final_read(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        if len(reads) == 2:
            check()
        return result
    monkeypatch.setattr(Store, 'get_verified_event', final_read)
    with pytest.raises(loop._LeaseLostError):
        loop._final_start_gate(Store(), wake, '', deadline=None, cleared=False,
            retained=False, inbox=True, retained_wake_check=None, lease_check=None, lease_lost=lost)


def test_cleared_sla_survives_source_pruning(tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    import agentbus.store as store_module
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    for producer in ('agy', 'hermes'):
        enroll_identity(tmp_path, producer, capabilities=('message',), topics=('okf/handoff',))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [('hermes', 'agy')])
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'hermes', 'summary': 'work'},
                                 sla_timeout_minutes=1)
        route_pending(store._conn, tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path)
        store._clear_sla(event.event_id)
        store._conn.commit()

        class FutureDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(days=9)

        monkeypatch.setattr(store_module, 'datetime', FutureDateTime)
        store.retention_days = 7
        assert store.prune_expired() == 1
        assert store.inbox_sla_cleared(event.event_id)
        assert loop._sla_expiry_result(store, type('Wake', (), {'event_id': event.event_id})(), inbox=True) is None
        assert loop._sla_expiry_result(store, type('Wake', (), {'event_id': event.event_id + 100})(), inbox=True)['status'] == 'sla_expired'
    monkeypatch.setattr(loop, 'datetime', FutureDateTime)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'))
    cfg = config(tmp_path)
    cfg.budget.max_event_age_hours = 0
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    assert started == [True]


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_cleared_sla_survives_pruning(tmp_path, monkeypatch, broker_start):
    from datetime import datetime, timedelta
    import agentbus.store as store_module
    from agentbus.identity import _active_key, load_trust_state
    from agentbus.task_outbox import install_capture, route_pending

    ws, key, _ = _workspace(tmp_path)
    key_id = _active_key(load_trust_state(ws), 'codex')['key_id']
    default_key = ws / '.agentbus' / 'identity' / 'private' / f'{key_id}.pem'
    default_key.parent.mkdir(parents=True, exist_ok=True)
    default_key.write_bytes(key.read_bytes())
    default_key.chmod(0o600)
    with EventStore(ws, auto_prune=False) as store:
        install_capture(store._conn, [('codex', 'codex')])
        event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                 payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                 sla_timeout_minutes=1, skip_rbac=True, skip_intercept=True, signing_key_path=key)
        route_pending(store._conn, ws / '.agentbus/task_inbox.db', workspace=ws)
        store._clear_sla(event.event_id)
        store._conn.commit()

        class FutureDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(days=9)

        monkeypatch.setattr(store_module, 'datetime', FutureDateTime)
        store.retention_days = 7
        assert store.prune_expired() == 1
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    server, _ = broker_start(app)
    cfg = config(ws, broker_socket=str(server.socket_path))
    cfg.producer_id = 'codex'
    cfg.accept_to = ['codex']
    cfg.budget.max_event_age_hours = 0
    monkeypatch.setattr(loop, 'datetime', FutureDateTime)
    monkeypatch.setattr(loop, 'tick_waits', lambda *a: [])
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True) or TurnResult(ok=True, summary='done'))
    assert run_once(ws, cfg)[0]['status'] == 'processed'
    assert started == [True]


def test_final_gate_rechecks_lease_after_final_sla_clear(monkeypatch):
    from types import SimpleNamespace
    event = SimpleNamespace(status='TIMEOUT_FAILED', sla_deadline=None, sla_cleared=False)
    monkeypatch.setattr(loop, '_verify_final_trust', lambda *a, **k: event)
    reconciled = []
    def reconcile(*args, **kwargs):
        reconciled.append(True)
        return None
    monkeypatch.setattr(loop, '_sla_expiry_result', reconcile)
    def check():
        if reconciled:
            raise loop._LeaseLostError('lost during final SLA check')
    with pytest.raises(loop._LeaseLostError, match='final SLA'):
        loop._final_start_gate(None, SimpleNamespace(source='resume'), '', deadline=None, cleared=False,
            retained=False, inbox=True, retained_wake_check=None, lease_check=check, lease_lost=None)
    assert reconciled == [True]


def test_final_sla_renewal_rechecks_trust(monkeypatch):
    from types import SimpleNamespace
    event = SimpleNamespace(status='TIMEOUT_FAILED', sla_deadline=None, sla_cleared=False)
    renewals = []
    def verify(*args, **kwargs):
        if len(renewals) == 4:
            raise ValueError('revoked during SLA renewal')
        return event
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: None)
    with pytest.raises(ValueError, match='revoked during SLA renewal'):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
            cleared=False, retained=False, inbox=True, retained_wake_check=None,
            lease_check=lambda: renewals.append(True), lease_lost=None)


def test_restore_ack_recipient_mismatch_preserves_marker(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    marker = artifact / 'restore-ack.json'
    marker.write_text(json.dumps({'event_id': event_id}))
    cfg.producer_id = 'codex'
    published = []
    monkeypatch.setattr(loop, 'publish_companion_ack', lambda *a, **k: published.append(True))
    with EventStore(tmp_path) as store:
        assert loop._reconcile_restore_acks(tmp_path, cfg, store) == []
    assert marker.exists()
    assert not published


def test_foreground_renewal_extends_heartbeat_deadline(tmp_path, monkeypatch):
    import sqlite3
    from types import SimpleNamespace
    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=40_000, renew_interval_ms=40)
    original_renew = TaskInbox.renew
    original_process = loop.process_envelope
    heartbeat_errors = []
    heartbeat_allowed = threading.Event()
    heartbeat_observed = threading.Event()
    clock = [time.monotonic()]
    waits = []
    def wait_for_heartbeat(stop, interval):
        if not waits:
            waits.append(True)
            assert heartbeat_allowed.wait(5)
            return stop.is_set()
        heartbeat_observed.set()
        return stop.wait(5)
    def renew(self, *args, **kwargs):
        if threading.current_thread() is not threading.main_thread():
            heartbeat_errors.append(True)
            raise sqlite3.OperationalError('busy')
        return original_renew(self, *args, **kwargs)
    def process(*args, **kwargs):
        clock[0] += 25
        kwargs['lease_check']()
        clock[0] += 25
        heartbeat_allowed.set()
        assert heartbeat_observed.wait(5)
        assert not kwargs['lease_lost'].is_set()
        return original_process(*args, **kwargs)
    monkeypatch.setattr(loop, 'time', SimpleNamespace(
        monotonic=lambda: clock[0], time=time.time, perf_counter=time.perf_counter))
    monkeypatch.setattr(loop, '_wait_for_heartbeat', wait_for_heartbeat)
    monkeypatch.setattr(TaskInbox, 'renew', renew)
    monkeypatch.setattr(loop, 'process_envelope', process)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    assert heartbeat_errors


def test_restore_ack_skips_non_dict_wake_raw(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    checkpoint = artifact / 'turn.json'
    saved = json.loads(checkpoint.read_text())
    saved['wake']['raw'] = []
    checkpoint.write_text(json.dumps(saved))
    (artifact / 'restore-ack.json').write_text(json.dumps({'event_id': event_id}))
    with EventStore(tmp_path) as store:
        assert loop._reconcile_restore_acks(tmp_path, cfg, store) == []
    assert (artifact / 'restore-ack.json').exists()


def test_final_gate_rechecks_lease_after_last_trust_read(monkeypatch):
    from types import SimpleNamespace
    import threading

    reads = []
    lost = threading.Event()
    def verify(*args, **kwargs):
        reads.append(True)
        if len(reads) == 2:
            lost.set()
        return None
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    with pytest.raises(loop._LeaseLostError):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
            cleared=False, retained=False, inbox=True, retained_wake_check=None,
            lease_check=lambda: None, lease_lost=lost)


def test_final_gate_detects_revocation_during_final_renewal(monkeypatch):
    from types import SimpleNamespace

    checks = []
    def verify(*args, **kwargs):
        if len(checks) == 2:
            raise ValueError('revoked during renewal')
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    with pytest.raises(ValueError, match='revoked during renewal'):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
            cleared=False, retained=False, inbox=True, retained_wake_check=None,
            lease_check=lambda: checks.append(True), lease_lost=None)


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_busy_completion_defers_checkpoint_and_ticks(tmp_path, monkeypatch, broker_start):
    from agentbus.client import BrokerTransportError

    ws, event, app, server, thread, cfg = _broker_signed_inbox(tmp_path, broker_start)
    started, ticks = [], []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **k: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original = BrokerTransport.task_complete
    def busy(self, capability):
        if not ticks:
            raise BrokerTransportError('broker_store_busy')
        return original(self, capability)
    monkeypatch.setattr(BrokerTransport, 'task_complete', busy)
    monkeypatch.setattr(BrokerTransport, 'tick_waits', lambda self: ticks.append(True) or [])
    assert run_once(ws, cfg)[0]['status'] == 'retry_deferred'
    assert ticks and list(ws.rglob('turn.json'))
    assert app.inbox.list_tasks()[0]['status'] == 'READY'
    app.inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
    app.inbox._conn.commit()
    assert run_once(ws, cfg)[0]['status'] == 'processed'
    assert started == [event.event_id]
    assert app.inbox.list_tasks()[0]['status'] == 'DONE'


def test_reservation_survives_stage_unlink_error(tmp_path, monkeypatch):
    intent = tmp_path / 'intent'
    unlink = Path.unlink
    intercepted = []
    def refuse_stage(self, *args, **kwargs):
        if self.name.startswith('.intent-'):
            intercepted.append(self)
            raise OSError('cleanup denied')
        return unlink(self, *args, **kwargs)
    monkeypatch.setattr(Path, 'unlink', refuse_stage)
    loop._reserve_execution_intent(intent, {'event_id': 1})
    assert intercepted
    assert json.loads(intent.read_text()) == {'event_id': 1}


def test_final_gate_rechecks_sla_after_second_renewal(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    deadline = datetime.now(timezone.utc) + timedelta(seconds=30)
    renewals = []
    class Clock:
        @staticmethod
        def now(tz):
            return deadline + timedelta(seconds=1) if len(renewals) >= 2 else deadline - timedelta(seconds=1)
    monkeypatch.setattr(loop, 'datetime', Clock)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: {'status': 'sla_expired'})
    result = loop._final_start_gate(None, SimpleNamespace(source='resume'), '', deadline=deadline,
        cleared=False, retained=False, inbox=True, retained_wake_check=None,
        lease_check=lambda: renewals.append(True), lease_lost=None)
    assert result == {'status': 'sla_expired'}


def test_final_gate_lost_during_final_trust_without_deadline(monkeypatch):
    from types import SimpleNamespace
    lost = threading.Event()
    reads = []
    def verify(*args, **kwargs):
        reads.append(True)
        if len(reads) == 2:
            lost.set()
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    with pytest.raises(loop._LeaseLostError):
        loop._final_start_gate(None, SimpleNamespace(source='resume'), '', deadline=None,
            cleared=False, retained=False, inbox=True, retained_wake_check=None,
            lease_check=lambda: None, lease_lost=lost)
    assert len(reads) == 2


def test_heartbeat_wait_chunks_and_stops(monkeypatch):
    monkeypatch.setattr(loop.threading, 'TIMEOUT_MAX', 0.01)
    stop = threading.Event()
    waits = []
    original = stop.wait
    def wait(timeout):
        waits.append(timeout)
        if len(waits) == 2:
            stop.set()
        return original(timeout)
    monkeypatch.setattr(stop, 'wait', wait)
    assert loop._wait_for_heartbeat(stop, 1)
    assert len(waits) == 2 and max(waits) <= 0.01


def test_wait_tick_transport_error_keeps_claim_result(tmp_path, monkeypatch, caplog):
    from agentbus.client import BrokerTransportError
    setup_task(tmp_path)
    cfg = config(tmp_path)
    def broken(*args, **kwargs):
        raise BrokerTransportError('broker_unavailable')
    monkeypatch.setattr(loop, 'tick_waits', broken)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    assert 'inbox wait tick transport failure' in caplog.text


def test_restored_suspended_ack_finalizes_summary(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    checkpoint = artifact / 'turn.json'
    saved = json.loads(checkpoint.read_text())
    saved['result'].update(status='suspended', summary='waiting', detail={'await': {'wait_id': 'wait-1'}})
    checkpoint.write_text(json.dumps(saved))
    (artifact / 'restore-ack.json').write_text(json.dumps({'event_id': event_id}))
    monkeypatch.setattr(loop, '_restored_wait_registered', lambda *args: True)
    published = []
    def publish(*args, **kwargs):
        published.append(kwargs)
        return {'ok': True, 'duplicate': True}
    monkeypatch.setattr(loop, 'publish_companion_ack', publish)
    with EventStore(tmp_path) as store:
        loop._reconcile_restore_acks(tmp_path, cfg, store)
    assert published[0]['summary'] == f'RUNNER_SUSPEND: event_id={event_id} wait_id=wait-1'


def test_heartbeat_retries_transient_renewal(tmp_path, monkeypatch):
    import sqlite3

    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=3000, renew_interval_ms=600)
    original_renew = TaskInbox.renew
    original_process = loop.process_envelope
    failures = []
    delays = []
    original_wait = loop._wait_for_heartbeat
    def wait(stop, delay):
        delays.append(delay)
        return original_wait(stop, delay)
    renewed = threading.Event()
    def renew(self, *args, **kwargs):
        if threading.current_thread() is not threading.main_thread() and not failures:
            failures.append(True)
            raise sqlite3.OperationalError('database is locked')
        result = original_renew(self, *args, **kwargs)
        if threading.current_thread() is not threading.main_thread() and failures and result is True:
            renewed.set()
        return result
    def slow(*args, **kwargs):
        assert renewed.wait(timeout=5), 'background renewal did not recover'
        return original_process(*args, **kwargs)
    monkeypatch.setattr(loop, '_wait_for_heartbeat', wait)
    monkeypatch.setattr(TaskInbox, 'renew', renew)
    monkeypatch.setattr(loop, 'process_envelope', slow)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    assert failures == [True]
    assert delays[0] > 0.5
    assert delays[1] <= 0.1


def test_broker_turn_holds_shared_restore_lock(tmp_path, monkeypatch):
    from agentbus import client, restore_lock

    cfg = config(tmp_path, broker_socket='.agentbus/fake.sock')
    class Broker:
        def __init__(self, *args):
            pass
        def close(self):
            pass
        def tick_waits(self):
            return []
    def claim(*args):
        with pytest.raises((OSError, RuntimeError)):
            restore_lock.acquire_exclusive_restore_lock(tmp_path)
        return []
    monkeypatch.setattr(client, 'BrokerTransport', Broker)
    monkeypatch.setattr(loop, '_reconcile_restore_acks', lambda *args: [])
    monkeypatch.setattr(loop, '_process_inbox_claim', claim)
    assert loop._run_inbox_once(tmp_path, cfg) == []
    fd = restore_lock.acquire_exclusive_restore_lock(tmp_path)
    restore_lock.release_restore_lock(fd)


def test_restore_ack_transport_error_keeps_marker(tmp_path, monkeypatch):
    from agentbus.client import BrokerTransportError
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    marker = artifact / 'restore-ack.json'
    marker.write_text(json.dumps({'event_id': event_id}))
    reads = []
    with EventStore(tmp_path) as store:
        def unavailable(requested, **kwargs):
            reads.append(requested)
            raise BrokerTransportError('broker_unavailable')
        monkeypatch.setattr(store, 'get_verified_event', unavailable)
        assert loop._reconcile_restore_acks(tmp_path, cfg, store) == []
    assert marker.exists()
    assert reads == [event_id]


@pytest.mark.parametrize('error,propagates', [
    (sqlite_error, propagates) for sqlite_error, propagates in [
        ('database is locked', False), ('database disk image is malformed', True),
    ]
])
def test_restore_ack_sqlite_errors_keep_marker(tmp_path, monkeypatch, error, propagates):
    import sqlite3
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    marker = artifact / 'restore-ack.json'
    marker.write_text(json.dumps({'event_id': event_id}))
    with EventStore(tmp_path) as store:
        def unavailable(*args, **kwargs):
            raise sqlite3.OperationalError(error)
        monkeypatch.setattr(store, 'get_verified_event', unavailable)
        if propagates:
            with pytest.raises(sqlite3.OperationalError):
                loop._reconcile_restore_acks(tmp_path, cfg, store)
        else:
            assert loop._reconcile_restore_acks(tmp_path, cfg, store) == []
    assert marker.exists()


@pytest.mark.parametrize('bad_file', ['turn.json', 'restore-ack.json'])
def test_restore_ack_deep_nesting_keeps_bad_marker_and_continues(tmp_path, bad_file):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    artifact = loop.runner_artifact_dir(tmp_path, {'runs_dir': cfg.runs_dir, '_runner_id': cfg.runner_id},
                                       event_id, fallback_runner_id=cfg.runner_id)
    bad = artifact.parent / '0'
    bad.mkdir()
    (bad / 'turn.json').write_text('{}')
    (bad / 'restore-ack.json').write_text('{}')
    (bad / bad_file).write_text('[' * 2000 + '0' + ']' * 2000)
    marker = artifact / 'restore-ack.json'
    marker.write_text(json.dumps({'event_id': event_id}))
    with EventStore(tmp_path) as store:
        loop._reconcile_restore_acks(tmp_path, cfg, store)
    assert (bad / 'restore-ack.json').exists()
    assert not marker.exists()


def test_pinned_checkpoint_missing_after_runs_dir_change(tmp_path, monkeypatch):
    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **kw: started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    original_clear = _crash_after_intent_removal(monkeypatch)
    with pytest.raises(SystemExit):
        run_once(tmp_path, cfg)
    _expire_and_requeue(tmp_path, cfg)
    monkeypatch.setattr(loop, '_clear_execution_intent', original_clear)
    cfg.runs_dir = '.agentbus/changed-runs'
    result = run_once(tmp_path, cfg)
    assert result[0]['status'] == 'quarantined'
    assert 'pinned runner checkpoint missing' in result[0]['reason']
    assert started == [event_id]


def test_synthetic_final_trust_rechecks_protected_mode(tmp_path, monkeypatch):
    from types import SimpleNamespace
    wake = SimpleNamespace(source='legacy', event_id=1)
    store = SimpleNamespace(workspace=tmp_path)
    monkeypatch.setattr(loop, 'protected_trust', lambda workspace: False)
    assert loop._verify_final_trust(store, wake, '', retained=False, inbox=False, retained_wake_check=None) is None
    monkeypatch.setattr(loop, 'protected_trust', lambda workspace: True)
    with pytest.raises(ValueError, match='synthetic wake unauthorized'):
        loop._verify_final_trust(store, wake, '', retained=False, inbox=False, retained_wake_check=None)


def test_claimed_timeout_survives_source_prune(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    event_id = _captured_handoff(tmp_path, cfg)
    original_claim = TaskInbox.claim
    def timeout_after_claim(self, *args, **kwargs):
        claim = original_claim(self, *args, **kwargs)
        if claim is not None:
            with EventStore(tmp_path, auto_prune=False) as store:
                store._conn.execute("UPDATE events SET status='TIMEOUT_FAILED' WHERE event_id=?", (event_id,))
                store._conn.commit()
        return claim
    monkeypatch.setattr(TaskInbox, 'claim', timeout_after_claim)
    get_verified = EventStore.get_verified_event
    reads = []
    def pruned(self, requested, **kwargs):
        if requested == event_id:
            reads.append(requested)
            if len(reads) > 1:
                self._conn.execute('DELETE FROM events WHERE event_id=?', (event_id,))
                self._conn.commit()
        return get_verified(self, requested, **kwargs)
    monkeypatch.setattr(EventStore, 'get_verified_event', pruned)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda *a, **k: started.append(True))
    assert run_once(tmp_path, cfg)[0]['status'] == 'sla_expired'
    assert len(reads) >= 2 and not started
    with TaskInbox(tmp_path / '.agentbus/task_inbox.db') as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'


def test_legacy_retained_envelope_verifies_without_key_fields(tmp_path, monkeypatch):
    event = _retained_signed_task(tmp_path, 'protected', idempotency_key='caller-key', legacy_envelope=True)
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn',
                        lambda self, wake, **kw: started.append(wake.identity_verified)
                        or TurnResult(ok=True, summary='done'))
    result = run_once(tmp_path, config(tmp_path))
    assert result[0]['status'] == 'processed' and result[0]['ok']
    assert started == [True]
    assert event.event_id


def test_intent_clear_serializes_successor_reservation(tmp_path, monkeypatch):
    import threading
    from agentbus.runner import loop

    intent = tmp_path / "intent.json"
    old, new = {"owner": "old"}, {"owner": "new"}
    loop._reserve_execution_intent(intent, old)
    entered, release, reserved, contended = (threading.Event() for _ in range(4))
    from agentbus import restore_lock
    original_lock = restore_lock._lock
    def observed_lock(*args, **kwargs):
        try:
            return original_lock(*args, **kwargs)
        except OSError as exc:
            if restore_lock._is_lock_contention(exc):
                contended.set()
            raise
    monkeypatch.setattr(restore_lock, "_lock", observed_lock)
    original_unlink = Path.unlink

    def paused_unlink(path, *args, **kwargs):
        if path == intent:
            entered.set()
            assert release.wait(5)
        return original_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", paused_unlink)
    clear_results = []
    def clear_old():
        clear_results.append(loop._clear_execution_intent(intent, expected=old))
    clear = threading.Thread(target=clear_old)
    def reserve():
        loop._reserve_execution_intent(intent, new)
        reserved.set()
    clear.start()
    assert entered.wait(5)
    successor = threading.Thread(target=reserve)
    successor.start()
    assert contended.wait(5)
    assert not reserved.is_set()
    release.set()
    clear.join(5)
    successor.join(5)
    assert not clear.is_alive() and not successor.is_alive()
    assert clear_results == [True]
    assert reserved.is_set()
    assert json.loads(intent.read_text()) == new


@pytest.mark.parametrize("sla_path", [False, True])
@pytest.mark.parametrize("renewal_ok", [False, True])
def test_final_gate_renews_after_last_trust_read(monkeypatch, sla_path, renewal_ok):
    from types import SimpleNamespace
    reads = []
    event = SimpleNamespace(status='TIMEOUT_FAILED' if sla_path else 'PUBLISHED', sla_deadline=None, sla_cleared=False)
    def verify(*args, **kwargs):
        reads.append(True)
        return event
    def renew():
        if len(reads) == (4 if sla_path else 3) and not renewal_ok:
            raise loop._LeaseLostError('lease no longer owned')
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: None)
    def run():
        return loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
            cleared=False, retained=False, inbox=True, retained_wake_check=None,
            lease_check=renew, lease_lost=None)
    if renewal_ok:
        assert run() is None
    else:
        with pytest.raises(loop._LeaseLostError):
            run()


def test_inbox_rejects_excessive_lease_before_open(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    cfg.intake.lease_ms = 10**12 + 1
    monkeypatch.setattr(loop, 'EventStore', lambda *args: pytest.fail('store opened'))
    with pytest.raises(ValueError, match='lease'):
        loop._run_inbox_once(tmp_path, cfg)


@pytest.mark.parametrize('field', ['topic', 'producer_id', 'payload'])
def test_live_recheck_rejects_changed_wake_identity(tmp_path, monkeypatch, field):
    import copy
    from agentbus.runner.intake import envelope_from_queue_record, rehydrate_wake

    event_id = setup_task(tmp_path)
    with EventStore(tmp_path) as store:
        event, verification = store.get_verified_event(event_id)
        candidate = envelope_from_queue_record(event.to_dict())
        candidate.source = 'task_inbox'
        wake = rehydrate_wake(tmp_path, store, candidate, observation=(event, verification))
        changed = copy.copy(event)
        setattr(changed, field, {'from': 'agy', 'to': 'hermes', 'summary': 'changed'} if field == 'payload' else 'changed')
        monkeypatch.setattr(store, 'get_verified_event', lambda *a, **k: (changed, verification))
        with pytest.raises(ValueError, match='live event mismatch'):
            loop._verify_final_trust(store, wake, loop._wake_digest(wake), retained=False,
                                     inbox=True, retained_wake_check=None)


def test_heartbeat_waits_for_inflight_foreground_renewal(tmp_path, monkeypatch):
    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=60000, renew_interval_ms=1000)
    observed = []
    heartbeat_entered = threading.Event()
    foreground = threading.Event()
    heartbeat_ready = threading.Event()
    contended = threading.Event()
    original_renew = TaskInbox.renew
    original_lock_factory = loop._deadline_lock_factory

    def observed_lock_factory():
        raw = original_lock_factory()

        class ObservedDeadlineLock:
            def __enter__(self):
                if threading.current_thread() is not threading.main_thread() and foreground.is_set():
                    acquired = raw.acquire(blocking=False)
                    if acquired:
                        raw.release()
                    else:
                        contended.set()
                        heartbeat_ready.set()
                return raw.__enter__()

            def __exit__(self, *args):
                return raw.__exit__(*args)

        return ObservedDeadlineLock()

    def renew(self, claim, **kwargs):
        if threading.current_thread() is threading.main_thread() and not observed:
            observed.append('started')
            result = original_renew(self, claim, **kwargs)
            foreground.set()
            try:
                assert heartbeat_ready.wait(2)
            finally:
                heartbeat_ready.set()
            return result
        return original_renew(self, claim, **kwargs)

    def process(*args, **kwargs):
        assert heartbeat_entered.wait(2)
        kwargs['lease_check']()
        observed.append(kwargs['lease_lost'].is_set())
        raise ValueError('stop after lease observation')

    def wait_for_heartbeat(stop, delay):
        heartbeat_entered.set()
        if not foreground.wait(2):
            return True
        return stop.is_set()

    monkeypatch.setattr(loop, '_deadline_lock_factory', observed_lock_factory)
    monkeypatch.setattr(TaskInbox, 'renew', renew)
    monkeypatch.setattr(loop, '_wait_for_heartbeat', wait_for_heartbeat)
    monkeypatch.setattr(loop, 'process_envelope', process)
    results = run_once(tmp_path, cfg)
    assert results[0]['status'] == 'quarantined'
    assert results[0]['reason'] == 'stop after lease observation'
    assert contended.is_set()
    assert observed == ['started', False]


@pytest.mark.parametrize('sla_path', [False, True])
def test_final_gate_revokes_trust_during_final_renewal(monkeypatch, sla_path):
    from types import SimpleNamespace
    reads = []
    revoked = threading.Event()
    event = SimpleNamespace(status='TIMEOUT_FAILED' if sla_path else 'PUBLISHED', sla_deadline=None, sla_cleared=False)

    def verify(*args, **kwargs):
        reads.append(True)
        if revoked.is_set():
            raise ValueError('trust revoked')
        return event

    def renew():
        if len(reads) == (3 if sla_path else 2):
            revoked.set()

    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: None)
    with pytest.raises(ValueError, match='trust revoked'):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
                               cleared=False, retained=False, inbox=True, retained_wake_check=None,
                               lease_check=renew, lease_lost=None)
    assert len(reads) == (4 if sla_path else 3)


def test_final_gate_rechecks_deadline_after_last_trust_read(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    now = datetime.now(timezone.utc)
    future = (now + timedelta(minutes=1)).isoformat()
    past = (now - timedelta(minutes=1)).isoformat()
    reads, renewals = [], []

    def verify(*args, **kwargs):
        reads.append(True)
        return SimpleNamespace(status='PUBLISHED', sla_cleared=False,
                               sla_deadline=past if len(reads) == 3 else future)

    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **kw: {'status': 'expired'})
    result = loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '',
                                   deadline=now + timedelta(minutes=1), cleared=False,
                                   retained=False, inbox=True, retained_wake_check=None,
                                   lease_check=lambda: renewals.append(True), lease_lost=None)
    assert result == {'status': 'expired'}
    assert len(reads) == 3 and len(renewals) == 3


def test_retained_signed_handoff_without_from_matches_live_digest(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity, set_policy_mode
    from agentbus.runner.intake import envelope_from_queue_record, rehydrate_wake
    from agentbus.task_outbox import install_capture, route_pending
    import agentbus.store as store_module

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff', 'okf/custom'))
    enroll_identity(tmp_path, 'hermes', capabilities=('message',), topics=('okf/handoff',))
    set_policy_mode(tmp_path, 'protected')
    inbox_path = tmp_path / '.agentbus' / 'task_inbox.db'
    with EventStore(tmp_path, auto_prune=False) as store:
        # 1) Signed payload without "from" matches producer_id across rehydrate_wake & envelope_from_queue_record.
        custom, _ = store.publish(
            topic='okf/custom', producer_id='agy', schema_version='1.0',
            payload={'to': 'codex', 'summary': 'no-from'},
            idempotency_key='k-custom', trace_id='tr-custom',
            skip_rbac=True, skip_intercept=True,
        )
        custom, custom_ver = store.get_verified_event(custom.event_id)
        custom_live = rehydrate_wake(tmp_path, store, envelope_from_queue_record(custom.to_dict()), observation=(custom, custom_ver))
        custom_queue = envelope_from_queue_record(custom.to_dict(), producer_fallback=True)
        assert custom_live is not None and custom_queue is not None
        custom_queue.source = 'task_inbox'
        assert custom_live.from_agent == custom_queue.from_agent == 'agy'
        assert loop._wake_digest(custom_queue) == loop._wake_digest(custom_live)

        # 2) Captured okf/handoff with scoped idempotency_key and trace_id stays runnable across retention prune.
        install_capture(store._conn, [('hermes', 'agy')], workspace=tmp_path)
        ev, _ = store.publish(
            topic='okf/handoff', producer_id='agy', schema_version='1.0',
            payload={'from': 'agy', 'to': 'hermes', 'summary': 'scoped'},
            idempotency_key='k1', trace_id='tr-1',
            skip_rbac=True, skip_intercept=True,
        )
        ev, ver = store.get_verified_event(ev.event_id)
        live = rehydrate_wake(tmp_path, store, envelope_from_queue_record(ev.to_dict()), observation=(ev, ver))
        assert live is not None
        assert route_pending(store._conn, inbox_path, workspace=tmp_path) == 1
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            claim = inbox.claim('hermes', 'w', runner_id='hermes')
            record = json.loads(claim.envelope_json)
        retained = envelope_from_queue_record(record, producer_fallback=True)
        assert retained is not None
        retained.source = 'task_inbox'
        assert loop._wake_digest(retained) == loop._wake_digest(live)

        class Future(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(timezone.utc) + timedelta(days=30)

        with monkeypatch.context() as patch:
            patch.setattr(store_module, 'datetime', Future)
            assert store.prune_expired() > 0
        assert store.get_verified_event(ev.event_id)[0] is None
        assert store.verify_inbox_receipt(ev.event_id, 'hermes', claim.envelope_json)
    with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
        assert inbox.defer_retry(claim, delay_ms=0)
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **kw: TurnResult(ok=True, summary='done'))
    assert run_once(tmp_path, config(tmp_path))[0]['status'] == 'processed'


def test_synthetic_queue_sender_compatibility_and_inbox_fallback():
    from agentbus.runner.intake import envelope_from_queue_record

    record = {'event_id': 1, 'producer_id': 'agy', 'payload': {'to': 'codex', 'summary': 'work'}}
    assert envelope_from_queue_record(record).from_agent == ''
    assert envelope_from_queue_record(record, producer_fallback=True).from_agent == 'agy'


@pytest.mark.parametrize('sla_path', [False, True])
def test_final_renewal_revocation_sets_lost(monkeypatch, sla_path):
    from types import SimpleNamespace
    reads = []
    lost = threading.Event()
    event = SimpleNamespace(status='TIMEOUT_FAILED' if sla_path else 'PUBLISHED', sla_deadline=None, sla_cleared=False)
    def verify(*args, **kwargs):
        reads.append(True)
        return event
    def renew():
        if len(reads) == (3 if sla_path else 2):
            lost.set()
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', lambda *a, **k: None)
    with pytest.raises(loop._LeaseLostError):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
                               cleared=False, retained=False, inbox=True, retained_wake_check=None,
                               lease_check=renew, lease_lost=lost)


def test_reserved_intent_survives_lost_lease_and_successor_retries(tmp_path, monkeypatch):
    import hashlib

    event_id = setup_task(tmp_path)
    cfg = config(tmp_path)
    path = (tmp_path / cfg.intake.inbox_path).resolve()
    key = hashlib.sha256(f'{path}\0{cfg.producer_id}\0{event_id}'.encode()).hexdigest()
    intent = tmp_path / '.agentbus' / 'execution-intents' / f'{key}.json'
    intent.parent.mkdir(parents=True, exist_ok=True)
    intent.write_text(json.dumps({'event_id': event_id, 'recipient': cfg.producer_id,
                                  'owner': 'expired', 'fence': 1, 'stage': 'reserved'}))
    started = []
    monkeypatch.setattr(EchoAdapter, 'start_turn', lambda self, wake, **kw:
                        started.append(wake.event_id) or TurnResult(ok=True, summary='done'))
    assert run_once(tmp_path, cfg)[0]['status'] == 'processed'
    assert started == [event_id]
    assert not intent.exists()


@pytest.mark.parametrize('failure', ['revoked_on_final_renewal', 'lease_expires_during_trust'])
def test_final_gate_checks_trust_then_confirmed_lease_without_renewing(monkeypatch, failure):
    from types import SimpleNamespace

    reads = []
    revoked = []
    expired = []
    event = SimpleNamespace(status='PUBLISHED', sla_deadline=None, sla_cleared=False)

    def verify(*args, **kwargs):
        reads.append(True)
        if revoked:
            raise ValueError('trust revoked')
        if len(reads) == 4 and failure == 'lease_expires_during_trust':
            expired.append(True)
        return event

    def renew():
        if len(reads) == 3 and failure == 'revoked_on_final_renewal':
            revoked.append(True)

    def assert_lease():
        if expired:
            raise loop._LeaseLostError('confirmed lease expired')

    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    error = ValueError if failure == 'revoked_on_final_renewal' else loop._LeaseLostError
    with pytest.raises(error):
        loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
                               cleared=False, retained=False, inbox=True, retained_wake_check=None,
                               lease_check=renew, lease_lost=None, lease_assert=assert_lease)
    assert len(reads) == 4


def test_final_gate_finishes_with_local_lease_check_after_trust(monkeypatch):
    from types import SimpleNamespace

    order = []
    event = SimpleNamespace(status='PUBLISHED', sla_deadline=None, sla_cleared=False)
    def verify(*args, **kwargs):
        order.append('trust')
        return event
    def renew():
        assert 'local' not in order
        order.append('renew')
    def assert_lease():
        order.append('local')
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    assert loop._final_start_gate(None, SimpleNamespace(source='task_inbox'), '', deadline=None,
                                  cleared=False, retained=False, inbox=True, retained_wake_check=None,
                                  lease_check=renew, lease_lost=None, lease_assert=assert_lease) is None
    assert order[-3:] == ['renew', 'trust', 'local']
