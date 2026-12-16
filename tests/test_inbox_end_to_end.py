import inspect
import json
import sys
import tempfile
import threading
import time
from contextlib import closing
from pathlib import Path

import pytest
from click.testing import CliRunner

from agentbus.broker.server import BrokerApplication, BrokerServer
from agentbus.cli import main
from agentbus.runner import load_runner_config, run_once
from agentbus.runner.adapters.echo import EchoAdapter
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from test_broker import _workspace
from test_runner import _write_runner_yaml

pytestmark = pytest.mark.skipif(sys.platform == 'win32', reason='broker peer credentials require POSIX')


@pytest.mark.parametrize('broker', [False, True], ids=['direct', 'broker'])
def test_inbox_end_to_end(tmp_path, monkeypatch, broker, request):
    workspace, key, _ = _workspace(tmp_path)
    options = {"mix_stderr": False} if "mix_stderr" in inspect.signature(CliRunner).parameters else {}
    cli = CliRunner(**options)
    task = ['task', '--workspace', str(workspace)]

    def invoke(args):
        result = cli.invoke(main, args)
        assert result.exit_code == 0, (result.output, result.exception)
        return json.loads(result.stdout)

    with closing(EventStore(workspace, auto_prune=False)) as store:
        store.publish(topic='test', producer_id='agy', schema_version='1.0', payload={}, skip_rbac=True)
    assert invoke(task + ['cutover', '--recipient', 'codex', '--sender', 'codex'])['source_event_id'] == 1
    task += ['--inbox', str(workspace / '.agentbus/task_inbox.db')]
    with closing(EventStore(workspace, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                 payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, signing_key_path=key)
    assert invoke(task + ['route', '--once'])['routed'] == 1
    server = thread = None
    renewed = threading.Event()
    turn_started = threading.Event()
    audit_before_turn = []
    handled = []
    intake = {'mode': 'task_inbox', 'inbox_path': '.agentbus/task_inbox.db', 'lease_ms': 60000, 'renew_interval_ms': 30}
    from agentbus.identity import _active_key, load_trust_state

    key_id = _active_key(load_trust_state(workspace), 'codex')['key_id']
    default_key = workspace / '.agentbus' / 'identity' / 'private' / f'{key_id}.pem'
    default_key.parent.mkdir(parents=True, exist_ok=True)
    default_key.write_bytes(key.read_bytes())
    default_key.chmod(0o600)
    if broker:
        app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus/task_inbox.db')
        request.addfinalizer(app.close)
        socket_dir = tempfile.TemporaryDirectory(prefix='ab-')
        request.addfinalizer(socket_dir.cleanup)
        handle = app.handle

        def record_handle(peer, operation, body):
            started = turn_started.is_set()
            result = handle(peer, operation, body)
            handled.append((operation, result))
            if operation == 'task_renew' and result and started:
                renewed.set()
            return result

        monkeypatch.setattr(app, 'handle', record_handle)
        server = BrokerServer(Path(socket_dir.name) / 's', app)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        intake['broker_socket'] = str(server.socket_path)
    try:
        cfg = load_runner_config(_write_runner_yaml(workspace / '.agentbus/runner.e2e.yaml', intake=intake,
                                                    producer_id='codex', accept_to=['codex']))
        original = EchoAdapter.start_turn

        if not broker:
            renew = TaskInbox.renew

            def record_renew(*args, **kwargs):
                started = turn_started.is_set()
                result = renew(*args, **kwargs)
                if result and started:
                    renewed.set()
                return result

            monkeypatch.setattr(TaskInbox, 'renew', record_renew)

        def slow(*args, **kwargs):
            with closing(TaskInbox(workspace / '.agentbus/task_inbox.db', workspace=workspace)) as inbox:
                row = inbox.list_tasks()[0]
                task_id, deadline = row['task_id'], row['lease_until_ms']
                audit_before_turn.append(inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='renew'").fetchone()[0])
                turn_started.set()
                timeout = time.monotonic() + 5
                while time.monotonic() < timeout:
                    if renewed.is_set() and inbox.task_details(task_id)['lease_until_ms'] > deadline:
                        break
                    time.sleep(0.01)
                else:
                    pytest.fail('lease deadline did not advance during adapter turn')
            return original(*args, **kwargs)

        monkeypatch.setattr(EchoAdapter, 'start_turn', slow)
        result = run_once(workspace, cfg)
        assert result[0]['status'] == 'processed' and result[0]['ok']
        if broker:
            assert any(op == 'task_claim' and value for op, value in handled)
            assert any(op == 'task_renew' and value is True for op, value in handled)
            assert any(op == 'task_complete' and value is True for op, value in handled)
    finally:
        if server:
            server.shutdown()
            server.server_close()
            thread.join()
    with closing(TaskInbox(workspace / '.agentbus/task_inbox.db', workspace=workspace)) as inbox:
        assert inbox.list_tasks()[0]['status'] == 'DONE'
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='renew'").fetchone()[0] > audit_before_turn[0]
    with closing(EventStore(workspace, auto_prune=False)) as store:
        events = store.poll('okf/handoff', since_id=event.event_id)['events']
        assert any(
            e['causation_id'] == event.event_id
            and 'RUNNER_ACK' in e['payload']['summary']
            and (e['payload'].get('action') or {}).get('type') == 'runner_ack'
            for e in events
        )
    status = invoke(task + ['capture-status'])
    assert status['installed'] and status['routes'] == [['codex', 'codex']]
    assert status['pinned_event_id'] is None
    doctor = cli.invoke(main, ['doctor', '--workspace', str(workspace), '--json'])
    report = json.loads(doctor.stdout)
    inbox_check = next(check for check in report['checks'] if check['name'] == 'task_inbox')
    assert inbox_check['status'] == 'OK'
    assert inbox_check['details']['capture'] and inbox_check['details']['inbox']
    assert str(workspace / intake['inbox_path']) in inbox_check['details']['inbox_paths']
    pruned = invoke(task + ['prune', '--older-than-days', '1'])
    assert pruned['tasks'] == pruned['outbox'] == 0
    with closing(TaskInbox(workspace / '.agentbus/task_inbox.db', workspace=workspace)) as inbox:
        assert [row['status'] for row in inbox.list_tasks()] == ['DONE']
