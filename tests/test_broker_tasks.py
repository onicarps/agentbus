from __future__ import annotations

import copy
import sys
import threading
import time
from pathlib import Path

import pytest

from agentbus.broker.server import BrokerApplication, BrokerServer
from agentbus.client import BrokerTransport, BrokerTransportError
from agentbus.task_inbox import TaskInbox
from test_broker import _peer, _workspace


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_relative_broker_inbox_is_workspace_relative(tmp_path, monkeypatch):
    workspace, _, username = _workspace(tmp_path)
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    app = BrokerApplication(workspace, inbox_path=Path('.agentbus/tasks.db'))
    try:
        assert app.inbox.path == workspace / '.agentbus' / 'tasks.db'
        app.inbox.enqueue(1, 'codex', {'message': 'work'})
        claim = app.handle(_peer(username), 'task_claim', {
            'recipient': 'codex', 'worker_id': 'worker', 'expected_inbox': '.agentbus/tasks.db',
        })
        assert claim is not None
        assert not (elsewhere / '.agentbus' / 'tasks.db').exists()
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_socket_store_saturation_reserves_lease_capacity(tmp_path):
    from agentbus.broker.protocol import PROTOCOL_VERSION, recv_frame, send_frame
    import socket

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    app.inbox.enqueue(1, 'codex', {'message': 'one'})
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=3)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    sockets = []
    try:
        cap = client.task_claim('codex', 'worker')
        deadline = time.monotonic() + 2
        while server._connection_slots._value < server.max_connections and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server._connection_slots._value == server.max_connections
        with app._store_lock:
            for i in range(2):
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.settimeout(2)
                sock.connect(str(server.socket_path))
                send_frame(sock, {'protocol_version': PROTOCOL_VERSION, 'request_id': str(i),
                                  'operation': 'get_event', 'body': {'event_id': 1}})
                sockets.append(sock)
            deadline = time.monotonic() + 2
            while server._store_slots._value and time.monotonic() < deadline:
                time.sleep(0.01)
            assert server._store_slots._value == 0
            slow = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            slow.connect(str(server.socket_path))
            sockets.append(slow)
            deadline = time.monotonic() + 2
            while server._connection_slots._value and time.monotonic() < deadline:
                time.sleep(0.01)
            assert server._connection_slots._value == 0
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as extra:
                extra.settimeout(2)
                extra.connect(str(server.socket_path))
                send_frame(extra, {'protocol_version': PROTOCOL_VERSION, 'request_id': 'extra',
                                   'operation': 'get_event', 'body': {'event_id': 1}})
                assert recv_frame(extra)['error']['code'] == 'broker_store_busy'
            assert client.task_renew(cap, lease_ms=30000)
    finally:
        for sock in sockets:
            sock.close()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_show_oversized_quarantined_task_returns_framed_error(tmp_path):
    from agentbus.broker.protocol import MAX_FRAME_BYTES

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    task_id = app.inbox.enqueue(1, 'codex', {'message': 'small'})
    app.inbox._conn.execute(
        "UPDATE task_inbox SET status='QUARANTINE', envelope_json=? WHERE task_id=?",
        ('{"message":"' + 'x' * MAX_FRAME_BYTES + '"}', task_id),
    )
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    try:
        with pytest.raises(BrokerTransportError, match='task_show_frame_too_large'):
            client.task_show(task_id)
        assert client.task_list()[0]['status'] == 'QUARANTINE'
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_socket_task_lifecycle_and_isolation(tmp_path):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    app.inbox.enqueue(1, 'codex', {'message': 'one'})
    app.inbox.enqueue(2, 'codex', {'message': 'two'})
    app.inbox.enqueue(3, 'agy', {'message': 'private'})
    foreign_id = app.inbox.list_tasks(recipient='agy')[0]['task_id']
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    try:
        assert len(client.task_list()) == 2
        with pytest.raises(BrokerTransportError, match='task_recipient_not_authorized'):
            client.task_list(recipient='agy')
        assert client.task_show(foreign_id) is None
        assert client.task_show(999999) is None
        with pytest.raises(BrokerTransportError, match='task_recipient_not_authorized'):
            client.task_claim('agy', 'worker')
        with pytest.raises(BrokerTransportError, match="inbox_identity_mismatch"):
            client.task_claim("codex", "worker", expected_inbox=".agentbus/wrong.db")
        assert len(client.task_list(status="READY")) == 2
        cap = client.task_claim('codex', 'worker')
        assert client.task_show(cap['claim']['task_id'])['recipient'] == 'codex'
        assert client.task_renew(cap, lease_ms=30000)
        for key in ('fence', 'owner'):
            forged = copy.deepcopy(cap)
            forged['claim'][key] = 999 if key == 'fence' else 'forged'
            with pytest.raises(BrokerTransportError, match='invalid_task_capability'):
                client.task_complete(forged)
        forged = copy.deepcopy(cap)
        forged['claim_token'] = 'forged'
        with pytest.raises(BrokerTransportError, match='invalid_task_capability'):
            client.task_complete(forged)
        assert client.task_complete(cap)
        with pytest.raises(BrokerTransportError, match='invalid_task_capability'):
            client.task_complete(cap)
        other = client.task_claim('codex', 'worker')
        for reason in (' ', 'x' * 501):
            with pytest.raises(BrokerTransportError, match='bounded reason'):
                client.task_quarantine(other, reason=reason)
        assert client.task_quarantine(other, reason='\x00' * 500)
        assert client.task_show(other['claim']['task_id'])['status'] == 'QUARANTINE'
        with pytest.raises(BrokerTransportError, match='invalid_task_capability'):
            client.task_renew(other, lease_ms=1000)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_binding_and_missing_inbox(tmp_path):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace)
    try:
        with pytest.raises(Exception, match='broker_inbox_not_configured'):
            app.handle(_peer(username), 'task_list', {})
        with pytest.raises(Exception, match='peer_principal_not_authorized'):
            from agentbus.broker.server import PeerCredentials
            app.handle(PeerCredentials(1, 1, 1, 'unknown-user', 'unknown'), 'task_list', {})
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_runner_store_operations_over_socket(tmp_path, monkeypatch):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace)
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    calls = []
    monkeypatch.setattr(app.store, 'expire_sla_breaches', lambda **kw: calls.append(kw) or [7])
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'agy', 'summary': 'work'}, skip_rbac=True)
        assert event.event_id > 0
        assert client.latest_event_id() == event.event_id
        assert client.expire_sla_breaches() == []
        assert client.expire_sla_breaches(_defer_notice_errors=True) == []
        assert calls == []
        with pytest.raises(BrokerTransportError, match='invalid_broker_operation_fields'):
            client.request('expire_sla_breaches', {'defer_notice_errors': 'yes'})
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('operation', ['task_complete', 'task_renew', 'task_quarantine', 'task_defer_retry',
                                       'task_record_checkpoint', 'task_record_prestart_safe'])
def test_other_principal_cannot_use_claim(tmp_path, monkeypatch, operation):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    try:
        app.inbox.enqueue(1, 'codex', {})
        cap = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w', 'runner_id': 'runner-a'})
        monkeypatch.setattr(app, '_binding', lambda peer: ('agy', {}))
        extra = {'reason': 'test'} if operation == 'task_quarantine' else {}
        if operation == 'task_renew':
            extra['lease_ms'] = 30000
        if operation == 'task_record_checkpoint':
            extra['checkpoint_runner_id'] = 'runner-a'
        before = app.inbox.task_details(cap['claim']['task_id'])
        audit_before = app.inbox._conn.execute(
            "SELECT count(*) FROM task_audit WHERE operation='checkpoint_owner'"
        ).fetchone()[0]
        with pytest.raises(Exception, match='invalid_task_capability'):
            app.handle(peer, operation, {**cap, **extra})
        assert app.inbox.task_details(cap['claim']['task_id']) == before
        assert app.inbox._conn.execute(
            "SELECT count(*) FROM task_audit WHERE operation='checkpoint_owner'"
        ).fetchone()[0] == audit_before
        def prestart_audits():
            return app.inbox._conn.execute(
                "SELECT count(*) FROM task_audit WHERE task_id=? AND operation='prestart_safe' "
                "AND actor=? AND json_extract(detail_json, '$.fence')=?",
                (cap['claim']['task_id'], cap['claim']['owner'], cap['claim']['fence']),
            ).fetchone()[0]
        assert prestart_audits() == 0
        if operation in {'task_record_checkpoint', 'task_record_prestart_safe'}:
            monkeypatch.undo()
            assert app.handle(peer, operation, {**cap, **extra}) is True
            if operation == 'task_record_prestart_safe':
                assert prestart_audits() == 1
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_revoked_claim_and_restart_refuse_capability(tmp_path, monkeypatch):
    from agentbus import task_inbox

    wall = [1000.0]
    monkeypatch.setattr(task_inbox.time, 'time', lambda: wall[0])
    workspace, _, username = _workspace(tmp_path)
    path = workspace / '.agentbus' / 'tasks.db'
    peer = _peer(username)
    app = BrokerApplication(workspace, inbox_path=path)
    try:
        app.inbox.enqueue(1, 'codex', {})
        cap = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w', 'lease_ms': 5})
        wall[0] += 0.01
        expired = app.inbox.list_expired(now_ms=1_000_010)[0]
        assert app.inbox.requeue_expired(expired, now_ms=1_000_010, actor='operator')
        replacement = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w'})
        with pytest.raises(Exception, match='invalid_task_capability'):
            app.handle(peer, 'task_quarantine', {**cap, 'reason': 'stale'})
    finally:
        app.close()
    app = BrokerApplication(workspace, inbox_path=path)
    try:
        with pytest.raises(Exception, match='invalid_task_capability'):
            app.handle(peer, 'task_complete', replacement)
    finally:
        app.close()


def test_stale_quarantine_cannot_affect_reclaimed_task(tmp_path):
    with TaskInbox(tmp_path / 'tasks.db') as inbox:
        inbox.enqueue(1, 'codex', {})
        old = inbox.claim('codex', 'worker', lease_ms=1000)
        assert old is not None
        assert inbox.requeue_expired(old, now_ms=old.lease_until_ms, actor='operator')
        replacement = inbox.claim('codex', 'worker', now_ms=old.lease_until_ms, lease_ms=60000)
        assert replacement is not None and replacement.fence != old.fence
        assert not inbox.quarantine_claim(old, actor='worker', reason='stale claim')
        assert inbox.list_tasks()[0]['status'] == 'CLAIMED'
        assert inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='quarantine'").fetchone()[0] == 0


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_verify_receipt_recipient_and_oversized_claim_guard(tmp_path, monkeypatch):
    from agentbus.broker import server as broker_server

    ws, _, username = _workspace(tmp_path)
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    try:
        with pytest.raises(Exception, match='task_recipient_not_authorized'):
            app.handle(peer, 'verify_inbox_receipt', {'event_id': 1, 'recipient': 'agy', 'envelope_json': '{}'})
        app.inbox.enqueue(1, 'codex', {'blob': 'x' * 1024})
        monkeypatch.setattr(broker_server, 'encode_frame', lambda *a, **k: (_ for _ in ()).throw(
            broker_server.BrokerProtocolError('invalid_broker_frame_size')
        ))
        with pytest.raises(broker_server.BrokerProtocolError, match='task_claim_frame_too_large'):
            app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w'})
        tasks = app.inbox.list_tasks()
        assert tasks[0]['status'] == 'QUARANTINE'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_claim_reserves_quarantine_frame_headroom(tmp_path, monkeypatch):
    from agentbus.broker import server as broker_server
    from agentbus.broker.protocol import encode_frame

    ws, _, username = _workspace(tmp_path)
    app = BrokerApplication(ws, inbox_path=ws / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    frames = []

    def limited(frame):
        frames.append(frame)
        return encode_frame(frame, max_bytes=5000)

    monkeypatch.setattr(broker_server, 'encode_frame', limited)
    try:
        app.inbox.enqueue(1, 'codex', {'blob': 'x' * 2500})
        with pytest.raises(broker_server.BrokerProtocolError, match='task_claim_frame_too_large'):
            app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w'})
        assert frames[0]['ok'] is True
        assert len(encode_frame({**frames[0], 'request_id': '😀' * 128})) <= len(encode_frame(frames[0]))
        assert frames[1]['body']['reason'] == '\x00' * 500
        assert app.inbox.list_tasks()[0]['status'] == 'QUARANTINE'
    finally:
        app.close()


def test_lifecycle_request_frames_fit_quarantine_preflight():
    from agentbus.broker.protocol import PROTOCOL_VERSION, encode_frame

    capability = {'claim': {'task_id': 2**53 - 1, 'recipient': '\x00' * 500},
                  'claim_token': '\x00' * 500}
    frame = {'protocol_version': PROTOCOL_VERSION, 'request_id': 'x' * 128}
    quarantine = encode_frame({**frame, 'operation': 'task_quarantine',
                               'body': {**capability, 'reason': '\x00' * 500, 'unknown_outcome': True}})
    for operation, extra in [('task_renew', {'lease_ms': 2**53 - 1}),
                             ('task_defer_retry', {'checkpoint_runner_id': '\x00' * 500}),
                             ('task_record_checkpoint', {'checkpoint_runner_id': '\x00' * 500}),
                             ('task_complete', {})]:
        assert len(encode_frame({**frame, 'operation': operation,
                                 'body': {**capability, **extra}})) <= len(quarantine)


@pytest.mark.skipif(sys.platform.startswith("win"), reason="broker peer credentials require POSIX")
def test_generic_broker_claim_keeps_elapsed_held_sla_ready(tmp_path, monkeypatch):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    try:
        app.inbox.enqueue(1, 'codex', {})
        cap = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'codex:worker'})
        assert app.handle(peer, 'task_defer_retry', cap)
        app.inbox._conn.execute('UPDATE task_inbox SET available_ms=0')
        monkeypatch.setattr(app.inbox, '_source_expiry', lambda *args: (False, 1.0))
        claim = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'generic', 'runner_id': 'codex'})
        assert claim is not None
        assert app.inbox.list_tasks()[0]['status'] == 'CLAIMED'
    finally:
        app.close()


def test_broker_reconciles_deferred_sla_for_another_runner(tmp_path, monkeypatch):
    from agentbus.task_broker import TaskBroker

    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        task = inbox.enqueue(1, 'codex', {})
        broker = TaskBroker(inbox)
        session = broker.open_session('codex')
        first = broker.claim(session, 'codex', 'runner-a:uuid', runner_id='runner-a')
        assert broker.defer_retry(session, first)
        audit = inbox._conn.execute("SELECT detail_json FROM task_audit WHERE operation='retry_deferred'").fetchone()[0]
        import json
        assert json.loads(audit)['runner_id'] == 'runner-a'
        inbox._conn.execute('UPDATE task_inbox SET available_ms=0 WHERE task_id=?', (task,))
        monkeypatch.setattr(inbox, '_source_expiry', lambda *_: (False, 2_440_587.5))
        retry = broker.claim(session, 'codex', 'runner-b:uuid', runner_id='runner-b', reconcile_sla=True)
        assert retry.claim.task_id == task


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_expire_sla_breaches_restricts_inbox_event_id(
    tmp_path, monkeypatch, sla_expiry_test_authorization
):
    from agentbus.identity import IdentityError

    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    try:
        ev, _ = app.store.publish(
            topic='okf/handoff', producer_id='codex', schema_version='1.0',
            payload={'from': 'codex', 'to': 'codex', 'summary': 'sla'},
            skip_rbac=True, skip_intercept=True,
        )
        with pytest.raises(IdentityError, match='task_recipient_not_authorized'):
            app.handle(peer, 'expire_sla_breaches', {'inbox_event_id': ev.event_id})
        app.inbox.enqueue(ev.event_id, 'codex', {'event_id': ev.event_id})
        with pytest.raises(IdentityError, match='task_recipient_not_authorized'):
            app.handle(peer, 'expire_sla_breaches', {'inbox_event_id': ev.event_id})
        claim = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w1', 'runner_id': 'r1'})
        assert claim is not None
        ev2, _ = app.store.publish(
            topic='okf/handoff', producer_id='codex', schema_version='1.0',
            payload={'from': 'codex', 'to': 'codex', 'summary': 'other'},
            skip_rbac=True, skip_intercept=True,
        )
        app.store._conn.execute(
            "UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id IN (?, ?)",
            (ev.event_id, ev2.event_id),
        )
        app.store._conn.commit()
        calls = []
        original = app.store.expire_sla_breaches
        def track_expiry(**kwargs):
            assert not app._lock._is_owned()
            assert app._sla_completion_lock.locked()
            calls.append(kwargs)
            return original(**kwargs)
        monkeypatch.setattr(app.store, 'expire_sla_breaches', track_expiry)
        with sla_expiry_test_authorization():
            assert app.handle(peer, 'expire_sla_breaches', {'inbox_event_id': ev.event_id}) == [ev.event_id]
        assert calls[0]['inbox_event_id'] == ev.event_id
        assert app.store.get_event(ev.event_id).status == 'TIMEOUT_FAILED'
        assert app.store.get_event(ev2.event_id).status == 'PUBLISHED'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_broker_records_checkpoint_owner_and_unknown_outcome_quarantine(tmp_path):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    try:
        task_id = app.inbox.enqueue(1, 'codex', {})
        cap = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w', 'runner_id': 'runner-a'})
        assert app.handle(peer, 'task_record_checkpoint', {**cap, 'checkpoint_runner_id': 'runner-a'}) is True
        task = app.inbox.task_details(task_id)
        assert task['status'] == 'CLAIMED' and task['target_runner'] == 'runner-a'
        with pytest.raises(Exception, match='invalid_broker_operation_fields'):
            app.handle(peer, 'task_record_checkpoint', cap)
        with pytest.raises(Exception, match='invalid_broker_operation_fields'):
            app.handle(peer, 'task_quarantine', {**cap, 'reason': 'unknown', 'unknown_outcome': 'yes'})
        assert app.inbox.task_details(task_id)['status'] == 'CLAIMED'
        assert app.handle(peer, 'task_quarantine', {**cap, 'reason': 'unknown', 'unknown_outcome': True})
        assert not app.inbox.redrive_quarantined(task_id, now_ms=int(time.time() * 1000), actor='op', reason='retry')
        assert app.inbox.task_details(task_id)['status'] == 'QUARANTINE'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('response', [b'', b'\x00\x00\x00\x10{"ok":'])
def test_complete_eof_is_broker_unavailable(tmp_path, response):
    import socket

    from agentbus.broker.protocol import recv_frame

    path = tmp_path / 'broker.sock'
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(path))
    listener.listen(1)
    listener.settimeout(3)
    errors = []

    def serve():
        try:
            with listener:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(3)
                    recv_frame(conn)
                    conn.sendall(response)
        except Exception as exc:
            errors.append(exc)

    thread = threading.Thread(target=serve)
    thread.start()
    try:
        with pytest.raises(BrokerTransportError, match='^broker_unavailable$'):
            BrokerTransport(tmp_path, path).request('task_complete', {})
    finally:
        thread.join(timeout=5)
    assert not thread.is_alive()
    assert not errors


@pytest.mark.parametrize('issued', [None, 'runner-a'])
def test_broker_checkpoint_requires_issued_runner(tmp_path, issued):
    from agentbus.task_broker import TaskBroker

    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'codex', {})
        broker = TaskBroker(inbox)
        session = broker.open_session('codex')
        claim = broker.claim(session, 'codex', 'worker', runner_id=issued)
        with pytest.raises(PermissionError):
            broker.record_checkpoint_owner(session, claim, runner_id='runner-b')
        with pytest.raises(PermissionError):
            broker.defer_retry(session, claim, checkpoint_runner_id='runner-b')
        assert broker.defer_retry(session, claim)


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_single_connection_broker_serves_store_request(tmp_path):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace)
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=1)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        assert BrokerTransport(workspace, server.socket_path).get_event(999999) is None
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('operation', ['task_claim', 'status'])
def test_socket_response_releases_store_slot_and_retracts_failed_claim(tmp_path, monkeypatch, operation):
    import socket
    from agentbus.broker.protocol import PROTOCOL_VERSION, send_frame

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    task_id = app.inbox.enqueue(1, 'codex', {'message': 'one'})
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=2)
    entered, release = threading.Event(), threading.Event()
    original = socket.socket.sendall
    responses = []

    def intercept(sock, data, *args):
        if b'"request_id":"held"' in data and b'"ok":' in data:
            import json
            responses.append(json.loads(data[4:]))
            entered.set()
            assert release.wait(3)
            raise BrokenPipeError('injected send failure')
        return original(sock, data, *args)

    monkeypatch.setattr(socket.socket, 'sendall', intercept)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(3)
            client.connect(str(server.socket_path))
            body = {'recipient': 'codex', 'worker_id': 'worker'} if operation == 'task_claim' else {}
            send_frame(client, {'protocol_version': PROTOCOL_VERSION, 'request_id': 'held',
                                'operation': operation, 'body': body})
            assert entered.wait(3)
            assert responses[0]['ok'] is True
            assert server._store_slots._value == 1
            assert server._connection_slots._value == 1
            release.set()
            assert client.recv(1) == b''
        deadline = time.monotonic() + 3
        while server._connection_slots._value < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server._connection_slots._value == 2
        assert server._store_slots._value == 1
        if operation == 'task_claim':
            row = app.inbox.task_details(task_id)
            assert row['status'] == 'READY' and row['owner'] is None and row['fence'] == 2
            assert app.inbox._conn.execute("SELECT count(*) FROM task_audit WHERE operation='claim_undelivered'").fetchone()[0] == 1
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_retract_undelivered_grant_holds_lock_and_respects_close(tmp_path, monkeypatch):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    claim = object()
    def retract(value):
        assert value is claim
        assert app._lock._is_owned()
        return True
    monkeypatch.setattr(app.inbox, 'retract_undelivered_grant', retract)
    assert app.retract_undelivered_grant(claim) is True
    app.close()
    assert app.retract_undelivered_grant(claim) is False


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
@pytest.mark.parametrize('operation', ['inbox_sla_cleared', 'expire_sla_breaches'])
def test_sla_store_allows_renew_but_fences_completion(tmp_path, monkeypatch, operation):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    entered, release, contended = threading.Event(), threading.Event(), threading.Event()
    lock = app._sla_completion_lock
    class ObservedLock:
        def acquire(self, *args, **kwargs):
            acquired = lock.acquire(*args, **kwargs)
            if not acquired:
                contended.set()
            return acquired
        def release(self):
            lock.release()
        def __enter__(self):
            self.acquire()
            return self
        def __exit__(self, *args):
            self.release()
    monkeypatch.setattr(app, '_sla_completion_lock', ObservedLock())
    try:
        app.inbox.enqueue(1, 'codex', {})
        cap = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w'})
        def blocked(*args, **kwargs):
            entered.set()
            assert release.wait(3)
            return False
        if operation == 'expire_sla_breaches':
            original_status = app.store.sla_expiry_status
            def paused_status():
                entered.set()
                assert release.wait(3)
                return original_status()
            monkeypatch.setattr(app.store, 'sla_expiry_status', paused_status)
        else:
            monkeypatch.setattr(app.store, operation, blocked)
        body = {'event_id': 1} if operation == 'inbox_sla_cleared' else {'inbox_event_id': 1}
        with ThreadPoolExecutor(max_workers=3) as pool:
            sla = pool.submit(app.handle, peer, operation, body)
            try:
                if operation == 'expire_sla_breaches':
                    assert entered.wait(2)
                    assert app.handle(peer, 'task_renew', {**cap, 'lease_ms': 30000})
                    assert app.handle(peer, 'task_complete', cap)
                    assert not contended.is_set()
                    assert not sla.done()
                    release.set()
                    assert sla.result(timeout=2) == []
                    return
                assert entered.wait(3)
                completion = pool.submit(app.handle, peer, 'task_complete', cap)
                renewal = pool.submit(app.handle, peer, 'task_renew', {**cap, 'lease_ms': 30000})
                assert renewal.result(timeout=2)
                assert contended.wait(2)
                from agentbus.broker.protocol import BrokerProtocolError
                with pytest.raises(BrokerProtocolError, match="broker_store_busy"):
                    completion.result(timeout=2)
            finally:
                release.set()
            sla.result(timeout=3)
            assert app.handle(peer, "task_complete", cap)
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_single_connection_rejects_inbox(tmp_path):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        with pytest.raises(ValueError, match='broker_inbox_requires_two_connections'):
            BrokerServer(tmp_path / 'socket' / 's', app, max_connections=1)
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_broker_tick_waits_scopes_pending_and_recovery(tmp_path, monkeypatch):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from agentbus.runner import wait_tick
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace)
    waits = WaitStore(workspace)
    for producer in ('codex', 'agy'):
        for state in ('pending', 'fulfilling'):
            wait = waits.create(
                runner_id=producer, producer_id=producer, chain_key=state,
                origin_event_id=1, predicate=WaitPredicate(), wait_id=f'{producer}-{state}',
                timeout_hours=1, now=datetime(2000, 1, 1, tzinfo=timezone.utc),
            )
            if state == 'fulfilling':
                wait.status = state
                waits.save(wait)
    seen = []
    def fulfill(_workspace, _store, _waits, wait, **kwargs):
        seen.append(wait.wait_id)
        return {'wait_id': wait.wait_id, 'status': kwargs['status'], 'resume_event_id': 12}
    monkeypatch.setattr(wait_tick, 'fulfill_wait', fulfill)
    dead_letters = []
    def publish_dead_letter(_store, wait):
        dead_letters.append(wait.wait_id)
        return SimpleNamespace(event_id=1)
    monkeypatch.setattr(wait_tick, '_publish_wait_timeout_dead_letter', publish_dead_letter)
    try:
        result = app.handle(_peer(username), 'tick_waits', {})
        expected = ['codex-fulfilling', 'codex-pending']
        assert sorted(seen) == expected
        assert dead_letters == ['codex-pending']
        assert sorted(row['wait_id'] for row in result) == expected
        assert waits.load('agy-pending').status == 'pending'
        assert waits.load('agy-fulfilling').status == 'fulfilling'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_socket_completion_busy_leaves_capacity_for_renewal(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    app.inbox.enqueue(1, 'codex', {})
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=2)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    entered, release = threading.Event(), threading.Event()
    def blocked(*args, **kwargs):
        entered.set()
        assert release.wait(4)
        return False
    monkeypatch.setattr(app.store, 'inbox_sla_cleared', blocked)
    try:
        cap = client.task_claim('codex', 'worker')
        with ThreadPoolExecutor(max_workers=1) as pool:
            sla = pool.submit(client.request, 'inbox_sla_cleared', {'event_id': 1})
            try:
                assert entered.wait(2)
                with pytest.raises(BrokerTransportError, match='broker_store_busy'):
                    client.task_complete(cap)
                deadline = time.monotonic() + 2
                while server._connection_slots._value < 1 and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert server._connection_slots._value >= 1
                assert client.task_renew(cap, lease_ms=30000)
            finally:
                release.set()
            assert sla.result(timeout=3) is False
        assert client.task_complete(cap)
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_renewal_has_reserved_capacity_when_task_responses_stall(tmp_path, monkeypatch):
    import socket
    from agentbus.broker import server as server_module
    from agentbus.broker.protocol import PROTOCOL_VERSION, send_frame

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    app.inbox.enqueue(1, 'codex', {})
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=2)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = BrokerTransport(workspace, server.socket_path)
    release, all_entered = threading.Event(), threading.Event()
    calls, lock = [], threading.Lock()
    clients = []
    held = 0
    try:
        cap = client.task_claim('codex', 'worker')
        original = server_module._BrokerHandler
        def blocked(request, address, broker, **kwargs):
            frame = kwargs.get('frame') or {}
            if frame.get('operation') == 'task_list':
                with lock:
                    calls.append(True)
                    if len(calls) == 2:
                        all_entered.set()
                assert release.wait(5)
                return None
            return original(request, address, broker, **kwargs)

        monkeypatch.setattr(server_module, '_BrokerHandler', blocked)
        deadline = time.monotonic() + 5
        while server._connection_slots._value < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server._connection_slots._value == 2
        assert server._connection_slots.acquire(blocking=False)
        held += 1
        assert server._connection_slots.acquire(blocking=False)
        held += 1
        for index in range(2):
            conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            conn.connect(str(server.socket_path))
            send_frame(conn, {'protocol_version': PROTOCOL_VERSION, 'request_id': str(index),
                              'operation': 'task_list', 'body': {}})
            clients.append(conn)
        assert all_entered.wait(5)
        assert server._task_slots._value == 0
        assert client.task_renew(cap, lease_ms=30000)
    finally:
        release.set()
        for conn in clients:
            conn.close()
        for _ in range(held):
            server._connection_slots.release()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_renew_retries_only_explicit_busy(tmp_path, monkeypatch):
    from agentbus.broker.protocol import PROTOCOL_VERSION
    from agentbus import client as client_module

    attempts = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, timeout): pass
        def connect(self, path): pass
    def send(conn, request):
        attempts.append(request.copy())
    def receive(conn):
        request = attempts[-1]
        if len(attempts) == 1:
            return {"protocol_version": PROTOCOL_VERSION, "request_id": "unknown",
                    "ok": False, "error": {"code": "broker_busy"}}
        return {"protocol_version": PROTOCOL_VERSION, "request_id": request["request_id"],
                "ok": True, "result": True}
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', send)
    monkeypatch.setattr(client_module, 'recv_frame', receive)
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=1)
    assert client.task_renew({}, lease_ms=1000)
    assert len(attempts) == 2
    attempts.clear()
    with pytest.raises(BrokerTransportError, match='broker_busy'):
        client.request('task_complete', {})
    assert len(attempts) == 1


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('unknown_id', [True, False])
@pytest.mark.parametrize('expire', [True, False])
def test_renew_retry_deadline_and_socket_budget(tmp_path, monkeypatch, unknown_id, expire):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION

    now = [0.0]
    timeouts = []
    requests = []

    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, timeout): timeouts.append(timeout)
        def connect(self, path): pass

    def receive(_conn):
        if len(requests) == 1:
            now[0] = 0.99 if expire else 0.5
            return {'protocol_version': PROTOCOL_VERSION,
                    'request_id': 'unknown' if unknown_id else requests[-1]['request_id'],
                    'ok': False, 'error': {'code': 'broker_busy'}}
        return {'protocol_version': PROTOCOL_VERSION, 'request_id': requests[-1]['request_id'],
                'ok': True, 'result': True}

    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', lambda _conn, request: requests.append(request))
    monkeypatch.setattr(client_module, 'recv_frame', receive)
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=30)
    if expire:
        with pytest.raises(BrokerTransportError, match='broker_busy'):
            client.task_renew({}, lease_ms=1000)
        assert timeouts == [30, 30, 30]
    else:
        assert client.task_renew({}, lease_ms=1000)
        assert timeouts == pytest.approx([30, 30, 30, 30, 29.48, 29.48])


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('operation,error,retries', [
    ('task_renew', BrokenPipeError, True),
    ('task_renew', ConnectionResetError, True),
    ('task_renew', TimeoutError, True),
    ('task_renew', FileNotFoundError, False),
    ('task_renew', ConnectionRefusedError, False),
    ('task_claim', BrokenPipeError, False),
    ('task_complete', BrokenPipeError, False),
])
def test_transport_retry_scope(tmp_path, monkeypatch, operation, error, retries):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION

    requests = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, timeout): pass
        def connect(self, path): pass

    def send(_conn, request):
        requests.append(request)
        if len(requests) == 1:
            raise error()

    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', send)
    monkeypatch.setattr(client_module, 'recv_frame', lambda _conn: {
        'protocol_version': PROTOCOL_VERSION, 'request_id': requests[-1]['request_id'],
        'ok': True, 'result': True})
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=1)
    if retries:
        assert client.request(operation, {}) is True
        assert len(requests) == 2
        assert requests[0]['request_id'] == requests[1]['request_id']
    else:
        with pytest.raises(BrokerTransportError, match='broker_unavailable'):
            client.request(operation, {})
        assert len(requests) == 1


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_policy_import_holds_binding_lock(tmp_path, monkeypatch):
    import threading
    from agentbus.broker import server as server_module

    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace)
    entered = threading.Event()
    release = threading.Event()
    acquired = threading.Event()
    attempted = threading.Event()
    candidate = workspace / '.agentbus' / 'identity' / 'incoming' / 'bundle.json'

    def import_policy(_workspace, _candidate):
        entered.set()
        assert release.wait(3)
        return {'ok': True}

    def read_binding():
        locked = app._lock.acquire(blocking=False)
        if locked:
            app._lock.release()
        attempted.set()
        assert not locked
        with app._lock:
            acquired.set()

    monkeypatch.setattr(server_module, 'import_signed_policy', import_policy)
    from concurrent.futures import ThreadPoolExecutor
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            importing = pool.submit(app._handle_store, 'identity-admin', 'admin_import',
                                    {'bundle_path': str(candidate)})
            assert entered.wait(3)
            reader = pool.submit(read_binding)
            try:
                assert attempted.wait(3)
                assert not acquired.wait(0.1)
            finally:
                release.set()
            assert importing.result(timeout=3) == {'ok': True}
            reader.result(timeout=3)
            assert acquired.is_set()
    finally:
        release.set()
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_get_event_replay_bypass_requires_recipient_delivery(tmp_path, monkeypatch):
    from types import SimpleNamespace

    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    flags = []
    def verify(event_id, *, enforce_replay_window):
        flags.append((event_id, enforce_replay_window))
        return None, SimpleNamespace(verified=False, reason='test')
    monkeypatch.setattr(app.store, 'get_verified_event', verify)
    try:
        app.handle(_peer(username), 'get_event', {'event_id': 1, 'enforce_replay_window': False})
        app.inbox.enqueue(1, 'agy', {})
        app.handle(_peer(username), 'get_event', {'event_id': 1, 'enforce_replay_window': False})
        app.inbox.enqueue(1, 'codex', {})
        app.handle(_peer(username), 'get_event', {'event_id': 1, 'enforce_replay_window': False})
        app.handle(_peer(username), 'get_event', {'event_id': 1})
        app.inbox._conn.execute('CREATE TABLE task_restore_completions(event_id INTEGER, recipient TEXT)')
        app.inbox._conn.execute("INSERT INTO task_restore_completions VALUES (2, 'codex')")
        app.inbox._has_restore_completions = True
        app.handle(_peer(username), 'get_event', {'event_id': 2, 'enforce_replay_window': False})
        assert flags == [(1, True), (1, True), (1, False), (1, True), (2, False)]
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_renew_response_timeout_is_not_retried(tmp_path, monkeypatch):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION

    now, timeouts, requests = [0.0], [], []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, value): timeouts.append(value)
        def connect(self, path): pass
    def receive(_conn):
        if len(requests) == 1:
            now[0] += timeouts[-1]
            raise TimeoutError()
        return {'protocol_version': PROTOCOL_VERSION, 'request_id': requests[-1]['request_id'],
                'ok': True, 'result': True}
    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', lambda _conn, request: requests.append(request))
    monkeypatch.setattr(client_module, 'recv_frame', receive)
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=4)
    with pytest.raises(BrokerTransportError, match='broker_unavailable'):
        client.task_renew({}, lease_ms=1000)
    assert len(requests) == 1
    assert timeouts == [4, 4, 4]


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_renew_busy_then_stall_is_bounded_by_confirmed_lease(tmp_path, monkeypatch):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION

    now, timeouts, requests = [0.0], [], []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, value): timeouts.append(value)
        def connect(self, path): pass
    def receive(_conn):
        if len(requests) == 1:
            return {'protocol_version': PROTOCOL_VERSION, 'request_id': 'unknown',
                    'ok': False, 'error': {'code': 'broker_busy'}}
        now[0] += timeouts[-1]
        raise TimeoutError()
    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.time, 'sleep', lambda seconds: now.__setitem__(0, now[0] + seconds))
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', lambda _conn, request: requests.append(request))
    monkeypatch.setattr(client_module, 'recv_frame', receive)
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=4)
    with pytest.raises(BrokerTransportError, match='broker_unavailable'):
        client.task_renew({}, lease_ms=1000, deadline=0.05)
    assert len(requests) == 2 and now[0] == pytest.approx(0.05)
    assert all(value <= 0.05 for value in timeouts if value != 4)


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_renew_checks_lease_deadline_after_encoding(tmp_path, monkeypatch):
    from agentbus import client as client_module
    from agentbus.broker import protocol

    now, sent = [0.0], []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, value): pass
        def connect(self, path): pass
        def sendall(self, data): sent.append(data)
    def encode(request):
        now[0] = 0.1
        return b'encoded'
    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(protocol, 'encode_frame', encode)
    client = BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=4)
    with pytest.raises(BrokerTransportError, match='broker_unavailable'):
        client.task_renew({}, lease_ms=1000, deadline=0.05)
    assert sent == []


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_event_only_server_keeps_full_store_capacity(tmp_path):
    from types import SimpleNamespace
    app = SimpleNamespace(inbox=None, close=lambda: None)
    server = BrokerServer(tmp_path / 's', app, max_connections=3)
    try:
        assert [server._store_slots.acquire(blocking=False) for _ in range(4)] == [True, True, True, False]
    finally:
        server.server_close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_unscoped_expiry_preserves_finished_inbox_task(tmp_path, sla_expiry_test_authorization):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        app.inbox._conn.execute("UPDATE task_inbox SET status='DONE' WHERE event_id=?", (event.event_id,))
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        assert app.handle(_peer(username), 'expire_sla_breaches', {}) == []
        app.handle(_peer(username), 'poll', {'topic': 'okf/handoff'})
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
        with sla_expiry_test_authorization():
            assert app.handle(_peer(username), 'expire_sla_breaches', {}) == []
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
        assert app.store._conn.execute("SELECT count(*) FROM events WHERE topic='okf/dead-letter'").fetchone()[0] == 0
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_sla_excludes_pruned_restore_completions(tmp_path):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        assert app._inbox_sla_eligible(17)
        app.inbox._conn.execute('CREATE TABLE task_restore_completions(event_id INTEGER, recipient TEXT)')
        app.inbox._conn.execute("INSERT INTO task_restore_completions VALUES (17, 'codex')")
        assert not app._inbox_sla_eligible(17)
        assert app._inbox_sla_eligible(18)
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('targeted', [False, True])
def test_held_sla_expiry_does_not_take_inbox_fence(tmp_path, monkeypatch, targeted):
    from agentbus.task_inbox import TaskInbox

    workspace, _, username = _workspace(tmp_path)
    path = workspace / '.agentbus' / 'tasks.db'
    app = BrokerApplication(workspace, inbox_path=path)
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
        claim = None
        if targeted:
            app.inbox.enqueue(event.event_id, 'codex', {})
            claim = app.inbox.claim('codex', 'worker', lease_ms=60000)
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        original = app._inbox_sla_fence
        with TaskInbox(path, workspace=workspace) as direct:
            injected = []
            def complete_before_fence(candidate, **kwargs):
                injected.append(True)
                return original(candidate, **kwargs)

            monkeypatch.setattr(app, '_inbox_sla_fence', complete_before_fence)
            body = {'inbox_event_id': event.event_id} if targeted else {}
            assert app.handle(_peer(username), 'expire_sla_breaches', body) == []
            assert injected == []
            current = claim
            if not targeted:
                direct.enqueue(event.event_id, 'codex', {})
                current = direct.claim('codex', 'worker', lease_ms=60000)
            assert direct.complete(current)
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
        assert app.store._conn.execute("SELECT count(*) FROM events WHERE topic='okf/dead-letter'").fetchone()[0] == 0
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_held_sla_expiry_does_not_block_direct_completion(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from agentbus.task_inbox import TaskInbox

    workspace, _, username = _workspace(tmp_path)
    path = workspace / '.agentbus' / 'tasks.db'
    app = BrokerApplication(workspace, inbox_path=path)
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        claim = app.inbox.claim('codex', 'worker', lease_ms=60000)
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        entered, release = threading.Event(), threading.Event()
        original = app.store.sla_expiry_status

        def pause_status():
            entered.set()
            assert release.wait(5)
            return original()

        monkeypatch.setattr(app.store, 'sla_expiry_status', pause_status)
        with TaskInbox(path, workspace=workspace) as direct, ThreadPoolExecutor(max_workers=2) as pool:
            try:
                expiry = pool.submit(
                    app.handle, _peer(username), 'expire_sla_breaches', {'inbox_event_id': event.event_id}
                )
                assert entered.wait(5)
                completion = pool.submit(direct.complete, claim)
                assert completion.result(timeout=2)
            finally:
                release.set()
            assert expiry.result(timeout=5) == []
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_held_sla_expiry_does_not_start_source_transition(tmp_path, monkeypatch):
    from agentbus.task_inbox import TaskInbox

    workspace, _, username = _workspace(tmp_path)
    path = workspace / '.agentbus' / 'tasks.db'
    app = BrokerApplication(workspace, inbox_path=path)
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        claim = app.inbox.claim('codex', 'worker', lease_ms=60000)
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        monkeypatch.setattr(app.store, '_counter', lambda *a, **kw: (_ for _ in ()).throw(RuntimeError('unexpected source write')))
        assert app.handle(_peer(username), 'expire_sla_breaches', {'inbox_event_id': event.event_id}) == []
        with TaskInbox(path, workspace=workspace) as direct:
            assert direct.complete(claim)
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_held_expiry_does_not_lock_out_task_operations(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    entered, release = threading.Event(), threading.Event()
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'race'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        claim = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w', 'runner_id': 'r'})
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        original_status = app.store.sla_expiry_status
        def delayed_status():
            entered.set()
            assert release.wait(5)
            return original_status()
        monkeypatch.setattr(app.store, 'sla_expiry_status', delayed_status)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(app.handle, peer, 'expire_sla_breaches', {'inbox_event_id': event.event_id})
            try:
                assert entered.wait(5)
                assert app.handle(peer, 'task_renew', {**claim, 'lease_ms': 30000})
                assert app.handle(peer, 'task_defer_retry', {**claim, 'checkpoint_runner_id': 'r'})
                assert not future.done()
            finally:
                release.set()
            assert future.result(timeout=5) == []
    finally:
        release.set()
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_poll_reports_held_sla_and_advances_topic_cursor(tmp_path):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        def publish(summary):
            return app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': summary},
                                     skip_rbac=True, skip_intercept=True)[0]
        first, later = publish('overdue'), publish('later')
        app.inbox.enqueue(first.event_id, 'codex', {})
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (first.event_id,))
        app.store._conn.commit()
        result = app.handle(_peer(username), 'poll', {'topic': 'okf/handoff'})
        assert result['visibility_barrier'] is None
        assert result['held_sla_event_ids'] == [first.event_id]
        assert [event['event_id'] for event in result['events']] == [first.event_id, later.event_id]
        assert result['latest_id'] == later.event_id
        app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                          payload={'from': 'codex', 'to': 'codex', 'summary': 'reply'},
                          causation_id=first.event_id, skip_rbac=True, skip_intercept=True)
        resumed = app.handle(_peer(username), 'poll', {'topic': 'okf/handoff'})
        assert resumed['held_sla_event_ids'] == []
        assert [event['event_id'] for event in resumed['events']][:2] == [first.event_id, later.event_id]
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
@pytest.mark.parametrize('step', [2.1, 4.1])
def test_renew_rejects_frame_finishing_after_deadline(tmp_path, monkeypatch, step):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION, encode_frame

    now = [0.0]
    timeouts = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, timeout):
            self.timeout = timeout
            timeouts.append(timeout)
        def connect(self, path): pass
        def sendall(self, data):
            import json
            request = json.loads(data[4:])
            self.data = encode_frame({'protocol_version': PROTOCOL_VERSION, 'request_id': request['request_id'],
                                      'ok': True, 'result': True})
        def recv(self, size):
            now[0] += step
            data, self.data = self.data[:size], self.data[size:]
            return data
    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    with pytest.raises(BrokerTransportError, match='broker_unavailable'):
        BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=4).task_renew({}, lease_ms=1000)
    if step == 2.1:
        assert timeouts[-2:] == pytest.approx([4.0, 1.9])


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_renew_response_can_exceed_admission_budget(tmp_path, monkeypatch):
    from agentbus import client as client_module
    from agentbus.broker.protocol import PROTOCOL_VERSION
    now = [0.0]
    request = {}
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def settimeout(self, timeout): pass
        def connect(self, path): pass
    def receive(_conn):
        now[0] = 2.0
        return {'protocol_version': PROTOCOL_VERSION, 'request_id': request['request_id'],
                'ok': True, 'result': True}
    monkeypatch.setattr(client_module.time, 'monotonic', lambda: now[0])
    monkeypatch.setattr(client_module.socket, 'socket', lambda *args: Socket())
    monkeypatch.setattr(client_module, 'send_frame', lambda conn, value: request.update(value))
    monkeypatch.setattr(client_module, 'recv_frame', receive)
    assert BrokerTransport(tmp_path, tmp_path / 's', timeout_seconds=4).task_renew({}, lease_ms=1000)


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_poll_rechecks_deferred_inbox_eligibility(tmp_path, sla_expiry_test_authorization):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'race'},
                                     skip_rbac=True, skip_intercept=True)
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        calls = []
        def eligible(event_id):
            calls.append(event_id)
            return len(calls) > 1
        with sla_expiry_test_authorization():
            result = app.store.poll('okf/handoff', _inbox_eligible=eligible)
        assert result['visibility_barrier'] is None
        assert result['held_sla_event_ids'] == [event.event_id]
        assert not result['events']
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_silent_overflow_does_not_take_task_slots(tmp_path, monkeypatch):
    import socket
    from agentbus.broker import server as server_module
    entered, release = threading.Event(), threading.Event()
    original_recv = server_module.recv_frame
    def paused_recv(conn):
        if "_preflight" in threading.current_thread().name:
            entered.set()
            assert release.wait(3)
        return original_recv(conn)
    monkeypatch.setattr(server_module, "recv_frame", paused_recv)
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    socket_dir = tmp_path / 'socket'
    socket_dir.mkdir(mode=0o700)
    server = BrokerServer(socket_dir / 's', app, max_connections=2)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    sockets = []
    try:
        for _ in range(4):
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.connect(str(server.socket_path))
            sockets.append(sock)
        deadline = time.monotonic() + 2
        while server._preflight_slots._value == 2 and time.monotonic() < deadline:
            time.sleep(0.001)
        assert entered.wait(2)
        assert server._preflight_slots._value < 2
        assert server._task_slots._value == 2
    finally:
        release.set()
        for sock in sockets:
            sock.close()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_poll_expiry_between_scans_holds_ineligible_inbox(tmp_path, monkeypatch):
    workspace, _, _ = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        events = [app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                    payload={'from': 'codex', 'to': 'codex', 'summary': str(i)},
                                    skip_rbac=True, skip_intercept=True)[0] for i in range(2)]
        app.inbox.enqueue(events[0].event_id, 'codex', {})
        original = app.store.expire_sla_breaches
        def expire(**kwargs):
            result = original(**kwargs)
            app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (events[0].event_id,))
            app.store._conn.commit()
            return result
        monkeypatch.setattr(app.store, 'expire_sla_breaches', expire)
        result = app.store.poll('okf/handoff', _inbox_eligible=app._inbox_sla_eligible)
        assert result['visibility_barrier'] is None
        assert result['held_sla_event_ids'] == [events[0].event_id]
        assert [item['event_id'] for item in result['events']] == [events[0].event_id, events[1].event_id]
        assert result['latest_id'] == events[1].event_id
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix broker requires POSIX')
def test_tick_waits_preserves_overdue_ineligible_inbox(tmp_path, sla_expiry_test_authorization):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'done'},
                                     skip_rbac=True, skip_intercept=True)
        eligible, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                        payload={'from': 'codex', 'to': 'codex', 'summary': 'eligible'},
                                        skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        app.inbox._conn.execute("UPDATE task_inbox SET status='DONE' WHERE event_id=?", (event.event_id,))
        app.inbox._conn.commit()
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id IN (?, ?)",
                                (event.event_id, eligible.event_id))
        app.store._conn.commit()
        WaitStore(workspace).create(runner_id='codex', producer_id='codex', chain_key='test',
                                    origin_event_id=event.event_id, predicate=WaitPredicate(),
                                    wait_id='inbox-tick', timeout_hours=1)
        with sla_expiry_test_authorization():
            app.handle(_peer(username), 'tick_waits', {})
        rows = dict(app.store._conn.execute(
            'SELECT event_id, status FROM events WHERE event_id IN (?, ?)', (event.event_id, eligible.event_id)
        ).fetchall())
        assert rows == {event.event_id: 'PUBLISHED', eligible.event_id: 'TIMEOUT_FAILED'}
    finally:
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_tick_waits_holds_sla_completion_lock(tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from agentbus.broker.protocol import BrokerProtocolError
    from agentbus.runner.wait_store import WaitPredicate, WaitStore

    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    peer = _peer(username)
    entered, release = threading.Event(), threading.Event()
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'tick-race'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {})
        claim = app.handle(peer, 'task_claim', {'recipient': 'codex', 'worker_id': 'w', 'runner_id': 'r'})
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        WaitStore(workspace).create(runner_id='codex', producer_id='codex', chain_key='test',
                                    origin_event_id=event.event_id, predicate=WaitPredicate(),
                                    wait_id='tick-lock', timeout_hours=1)
        original = app.store.expire_sla_breaches

        def delayed(**kwargs):
            entered.set()
            assert release.wait(5)
            return original(**kwargs)

        monkeypatch.setattr(app.store, 'expire_sla_breaches', delayed)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(app.handle, peer, 'tick_waits', {})
            try:
                assert entered.wait(5)
                with pytest.raises(BrokerProtocolError, match='broker_store_busy'):
                    app.handle(peer, 'task_complete', claim)
                assert app.handle(peer, 'task_renew', {**claim, 'lease_ms': 30000})
            finally:
                release.set()
            assert isinstance(future.result(timeout=5), list)
        row = app.store._conn.execute('SELECT status FROM events WHERE event_id=?', (event.event_id,)).fetchone()
        assert row[0] == 'PUBLISHED'
        assert app.inbox.list_tasks()[0]['status'] == 'CLAIMED'
        assert app.store._conn.execute("SELECT count(*) FROM events WHERE topic='okf/dead-letter'").fetchone()[0] == 0
    finally:
        release.set()
        app.close()


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix domain broker sockets require POSIX')
def test_claim_timeout_reports_held_source_without_blocking_poll(tmp_path):
    workspace, _, username = _workspace(tmp_path)
    app = BrokerApplication(workspace, inbox_path=workspace / '.agentbus' / 'tasks.db')
    try:
        event, _ = app.store.publish(topic='okf/handoff', producer_id='codex', schema_version='1.0',
                                     payload={'from': 'codex', 'to': 'codex', 'summary': 'work'},
                                     skip_rbac=True, skip_intercept=True)
        app.inbox.enqueue(event.event_id, 'codex', {'expires_at_ms': 1})
        app.store._conn.execute("UPDATE events SET sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (event.event_id,))
        app.store._conn.commit()
        assert app.inbox.claim('codex', 'worker') is None
        assert app.inbox.list_tasks()[0]['status'] == 'CANCELLED'
        page = app.handle(_peer(username), 'poll', {'topic': 'okf/handoff'})
        assert page['visibility_barrier'] is None
        assert page['held_sla_event_ids'] == [event.event_id]
        assert [item['event_id'] for item in page['events']] == [event.event_id]
        assert app.store.get_event(event.event_id).status == 'PUBLISHED'
        assert app.store.poll('okf/dead-letter', since_id=0)['events'] == []
    finally:
        app.close()
