import pytest

from agentbus.store import EventStore
from agentbus.task_backup import _validate_restore_preflight


def test_event_store_rejects_events_symlink(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "events.db").symlink_to(tmp_path / "missing.db")
    with pytest.raises(ValueError, match="symlink"):
        EventStore(tmp_path, auto_prune=False)


def test_restore_preflight_rejects_events_symlink(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    (state / "events.db").symlink_to(tmp_path / "missing.db")
    with pytest.raises(ValueError, match="symlink"):
        _validate_restore_preflight(tmp_path, tmp_path / "inbox.db", tmp_path / "backup", actor="op", reason="test")
