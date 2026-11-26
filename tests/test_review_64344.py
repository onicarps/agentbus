import sqlite3
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from agentbus import cli, task_shadow
from agentbus.task_outbox import discard_quarantined, redrive_quarantined


@pytest.mark.parametrize('operation', [discard_quarantined, redrive_quarantined])
def test_quarantine_operations_reject_nondurable_journal(operation):
    with sqlite3.connect(':memory:') as conn:
        with pytest.raises(ValueError, match='durable source journaling'):
            operation(conn, 1, 'codex', actor='op', reason='repair')
        assert not conn.in_transaction


def test_status_distinguishes_cli_sqlite_runtime(monkeypatch):
    class Remote:
        def status(self, **kwargs):
            return {'sqlite_runtime': {'version': 'remote'}}
        def close(self):
            pass
    monkeypatch.setattr(cli, '_open_store', lambda *args: Remote())
    result = CliRunner().invoke(cli.main, ['status'])
    assert result.exit_code == 0, result.output
    import json
    report = json.loads(result.output)
    assert report['sqlite_runtime']['version'] == 'remote'
    assert report['cli_sqlite_runtime']['scope'] == 'cli'


def test_shadow_syncs_published_directory(tmp_path):
    path = tmp_path / 'new' / 'shadow.db'
    original = task_shadow.sync_directory

    def sync_published(*args, **kwargs):
        assert path.exists()
        return original(*args, **kwargs)

    with patch.object(task_shadow, 'sync_directory', side_effect=sync_published) as sync:
        task_shadow.initialize_shadow(path)
        sync.assert_called_once_with(path.parent)
    assert path.exists()


def test_resume_dedupe_repeats_durability_barriers(tmp_path):
    from agentbus import wake_queue

    path = tmp_path / 'queue.jsonl'
    record = {'event_id': 7}
    assert wake_queue.append_resume_record(path, record, matches=lambda item: item == record)
    target = path.stat()
    original_fsync = wake_queue.os.fsync
    original_sync = wake_queue.sync_directory
    queue_synced = False

    def record_fsync(fd):
        nonlocal queue_synced
        info = wake_queue.os.fstat(fd)
        if (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
            queue_synced = True
        return original_fsync(fd)

    def sync_after_queue(directory):
        assert queue_synced
        return original_sync(directory)

    with patch.object(wake_queue.os, 'fsync', side_effect=record_fsync):
        with patch.object(wake_queue, 'sync_directory', side_effect=sync_after_queue) as sync:
            assert not wake_queue.append_resume_record(path, record, matches=lambda item: item == record)
            sync.assert_called_once_with(tmp_path)


def test_broker_eviction_checks_only_tracked_tasks_in_bounded_batches(tmp_path):
    from agentbus.task_broker import TaskBroker
    from agentbus.task_inbox import TaskInbox

    with TaskInbox(tmp_path / 'inbox.db') as inbox:
        broker = TaskBroker(inbox)
        session = broker.open_session('alice')
        for event_id in range(1, 71):
            inbox.enqueue(event_id, 'alice', {})
            assert broker.claim(session, 'alice', 'worker')
        queries = []
        inbox._conn.set_trace_callback(queries.append)
        broker._evict_inactive_claims()
        inbox._conn.set_trace_callback(None)
        reads = [q for q in queries if q.startswith('SELECT task_id,owner,fence')]
        assert len(reads) == 1
        assert 'task_id IN (' in reads[0]
        assert len(reads[0].split(' IN (')[1].split(',')) == 64
        broker.close_session(session)
        assert not broker._claims and not broker._task_tokens
