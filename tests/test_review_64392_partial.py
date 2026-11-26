import os
from dataclasses import replace

import pytest

from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.task_broker import TaskBroker
from agentbus.task_inbox import TaskInbox
from agentbus.workspace_identity import ensure_workspace_id


def test_failed_eviction_probe_requeues_capability(tmp_path):
    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        inbox.enqueue(1, 'alice', {})
        broker = TaskBroker(inbox)
        session = broker.open_session('alice')
        claim = broker.claim(session, 'alice', 'worker')
        conn = inbox._conn
        class Broken:
            def execute(self, *args):
                raise RuntimeError('probe')
        inbox._conn = Broken()
        try:
            with pytest.raises(RuntimeError, match='probe'):
                broker._evict_inactive_claims()
        finally:
            inbox._conn = conn
        assert list(broker._eviction_queue) == [claim.claim_token]
        assert inbox.complete(claim.claim)
        broker._evict_inactive_claims()
        assert not broker._claims


def test_terminal_wait_cannot_be_overwritten_by_stale_progress(tmp_path):
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id='r', producer_id='p', chain_key='1', origin_event_id=1,
                        predicate=WaitPredicate(from_any=['agy']), reason='test', timeout_hours=1)
    claimed = waits.claim_fulfillment(wait.wait_id, fulfilled_by=2, resume_status='ok', reason='matched')
    stale = replace(claimed)
    waits.mark_terminal(claimed, status='fulfilled')
    with pytest.raises(ValueError, match='no longer fulfilling'):
        waits.save_progress(stale)
    assert waits.load(wait.wait_id).status == 'fulfilled'


@pytest.mark.parametrize('kind', ['symlink', 'hardlink'])
def test_linked_workspace_identity_is_rejected(tmp_path, kind):
    state = tmp_path / '.agentbus'
    state.mkdir()
    source = tmp_path / 'identity'
    source.write_text('19a7d594-2c97-433d-a968-4a8b1d436c0c\n')
    target = state / 'workspace_id'
    if kind == 'symlink':
        target.symlink_to(source)
    else:
        os.link(source, target)
    with pytest.raises(ValueError, match='private regular file'):
        ensure_workspace_id(tmp_path)


def test_synced_quarantine_is_not_read_again(tmp_path, monkeypatch):
    from agentbus import wake_mailbox
    path = tmp_path / 'WAKE.json'
    directory = tmp_path / 'WAKE.json.d'
    directory.mkdir()
    (directory / 'bad.json').write_bytes(b'{bad')
    assert wake_mailbox.read_mailbox(path) == []
    monkeypatch.setattr(wake_mailbox, '_sync_quarantine', lambda path: pytest.fail('repeated sync'))
    assert wake_mailbox.read_mailbox(path) == []


def test_ingress_commit_error_rolls_back_seen(tmp_path):
    import sqlite3
    from agentbus.wake_ingress import IngressStore

    ingress = IngressStore(tmp_path, 'hermes')
    real = ingress._conn
    class CommitError:
        def execute(self, *args):
            return real.execute(*args)
        def commit(self):
            raise sqlite3.OperationalError('busy')
        def rollback(self):
            real.rollback()
    ingress._conn = CommitError()
    try:
        with pytest.raises(sqlite3.OperationalError, match='busy'):
            ingress.mark_and_enqueue(9, {'event_id': 9})
        assert real.execute('SELECT 1 FROM seen WHERE event_id=9').fetchone() is None
        ingress._conn = real
        assert not ingress.mark_and_enqueue(9, {'event_id': 9})
        assert ingress.seen(9)
    finally:
        ingress._conn = real
        ingress.close()


def test_resume_index_replays_unindexed_tail_without_rescanning_history(tmp_path, monkeypatch):
    import json
    from agentbus import wake_queue
    path = tmp_path / 'queue.jsonl'
    def append(event_id):
        record = {'event_id': event_id, 'target': 'runner'}
        return wake_queue.append_resume_record(
            path, record, indexed_identity=True,
            matches=lambda item: item.get('event_id') == event_id and item.get('target') == 'runner')
    assert append(1)
    assert append(2)  # indexes the previously committed but unindexed record
    parsed = []
    original = wake_queue._complete_records
    def observe(raw):
        parsed.append(raw)
        yield from original(raw)
    monkeypatch.setattr(wake_queue, '_complete_records', observe)
    assert not append(2)  # replays the crash window after append and before indexing
    assert len(parsed) == 1 and json.loads(parsed[0])['event_id'] == 2
    parsed.clear()
    assert not append(1)
    assert parsed == []
    path.write_text('{"event_id": 3, "target": "runner"}\n')
    assert not append(3)  # in-place replacement invalidates stale index


def test_implicit_wal_busy_keeps_existing_durable_journal(tmp_path, monkeypatch):
    import sqlite3
    from agentbus.store import EventStore

    monkeypatch.setenv('AGENTBUS_SQLITE_JOURNAL', 'DELETE')
    with EventStore(tmp_path, auto_prune=False):
        pass
    reader = sqlite3.connect(tmp_path / '.agentbus' / 'events.db')
    reader.execute('BEGIN')
    reader.execute('SELECT * FROM events').fetchall()
    monkeypatch.delenv('AGENTBUS_SQLITE_JOURNAL')
    monkeypatch.setenv('AGENTBUS_SQLITE_BUSY_TIMEOUT', '10')
    try:
        with EventStore(tmp_path, auto_prune=False) as store:
            assert store._journal_mode == 'DELETE'
    finally:
        reader.close()
