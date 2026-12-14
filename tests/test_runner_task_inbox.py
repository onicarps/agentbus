from __future__ import annotations

import threading
import time

import pytest

from agentbus.broker.server import BrokerApplication, BrokerServer
from agentbus.runner import load_runner_config, run_once
from agentbus.runner import loop
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from test_broker import _workspace
from test_runner import _write_runner_yaml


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


def test_config_and_path(tmp_path):
    cfg = config(tmp_path)
    assert cfg.intake.lease_ms == 60000
    assert cfg.intake.inbox_path == '.agentbus/task_inbox.db'
    cfg.intake.inbox_path = '../outside.db'
    with pytest.raises(ValueError, match='confined'):
        run_once(tmp_path, cfg)
    with pytest.raises(ValueError, match='lease'):
        config(tmp_path, lease_ms=10, renew_interval_ms=10)


def test_direct_and_heartbeat(tmp_path, monkeypatch):
    setup_task(tmp_path)
    cfg = config(tmp_path, lease_ms=1000, renew_interval_ms=30)
    original = loop.process_envelope
    def slow(*args, **kwargs):
        time.sleep(.12)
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


def test_broker_mode(tmp_path, monkeypatch):
    ws, _, _ = _workspace(tmp_path)
    setup_task(ws, 'codex')
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus/task_inbox.db')
    sockdir = tmp_path / 'socket'
    sockdir.mkdir(mode=0o700)
    server = BrokerServer(sockdir / 's', app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    cfg = config(ws, broker_socket=str(server.socket_path))
    cfg.producer_id = 'codex'
    cfg.accept_to = ['codex']
    monkeypatch.setattr(loop, 'rehydrate_wake', lambda ws, store, wake, **kw: wake)
    monkeypatch.setattr(loop, 'process_envelope', lambda *a, **k: {'status': 'processed', 'ok': True})
    try:
        assert run_once(ws, cfg)[0]['status'] == 'processed'
        assert app.inbox.list_tasks()[0]['status'] == 'DONE'
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
