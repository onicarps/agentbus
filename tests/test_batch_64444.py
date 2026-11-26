import os
import sqlite3

import pytest
from click.testing import CliRunner

from agentbus import cli
from agentbus.doctor import check_sqlite_runtime
from agentbus.runner.budget import ChainBudget
from agentbus.runner.intake import read_file_intake


def test_doctor_distinguishes_existing_journal_from_request(tmp_path, monkeypatch):
    state = tmp_path / '.agentbus'
    state.mkdir()
    with sqlite3.connect(state / 'events.db') as conn:
        conn.execute('CREATE TABLE t (x)')
    monkeypatch.setenv('AGENTBUS_SQLITE_JOURNAL', 'WAL')
    details = check_sqlite_runtime(tmp_path).details
    assert details['events_journal'] == 'non-WAL'
    assert details['requested_journal'] == 'WAL'


def test_identity_init_handles_workspace_id_oserror(tmp_path, monkeypatch):
    def broken(*args, **kwargs):
        raise OSError('identity disk error')
    monkeypatch.setattr('agentbus.workspace_identity.ensure_workspace_id', broken)
    result = CliRunner().invoke(cli.main, ['identity', 'init', '--workspace', str(tmp_path)])
    assert result.exit_code == 1
    assert 'identity disk error' in result.output
    assert 'Traceback' not in result.output


def test_restore_handles_runtime_error(tmp_path, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError('unsafe runtime')
    monkeypatch.setattr('agentbus.task_backup.recover_interrupted_restore', broken)
    result = CliRunner().invoke(cli.main, ['task', 'restore', '--workspace', str(tmp_path), '--recover'])
    assert result.exit_code == 1
    assert 'unsafe runtime' in result.output
    assert 'Traceback' not in result.output


@pytest.mark.skipif(not hasattr(os, 'mkfifo'), reason='FIFO unavailable')
def test_fifo_compatibility_wake_is_ignored(tmp_path):
    path = tmp_path / 'WAKE.json'
    os.mkfifo(path)
    assert read_file_intake(path, set()) == []


def test_legacy_mailbox_value_error_is_isolated(tmp_path, monkeypatch):
    path = tmp_path / 'WAKE.json'
    def read(candidate, **kwargs):
        if str(candidate).endswith('.legacy'):
            raise ValueError('bad mailbox')
        return []
    monkeypatch.setattr('agentbus.runner.intake.read_mailbox', read)
    assert read_file_intake(path, set()) == []


def test_non_strict_budget_uses_durable_write(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr('agentbus.runner.budget.write_synced_json', lambda path, data: calls.append((path, data)))
    budget = ChainBudget(tmp_path / 'budget.json', 3)
    budget.record('chain', event_id=1)
    assert calls[0][1] == {'chains': {'chain': 1}, 'charged_events': {'1': 'chain'}}
