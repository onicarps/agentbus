import json
import uuid

import pytest

from agentbus.identity import bootstrap_workspace_identity, load_trust_state
from agentbus.posthog import Cursor, PostHogConfig, PostHogExporter
from agentbus.store import EventStore
from agentbus.workspace_identity import ensure_workspace_id


@pytest.mark.parametrize("existing", [False, True])
def test_review_preferred_id_cannot_override_signed_trust(tmp_path, existing):
    trusted = bootstrap_workspace_identity(tmp_path).workspace_id
    target = tmp_path / ".agentbus" / "workspace_id"
    if not existing:
        target.unlink()
    before = target.read_bytes() if existing else None
    with pytest.raises(ValueError, match="trust state"):
        ensure_workspace_id(tmp_path, preferred=str(uuid.uuid4()))
    assert (target.read_bytes() if target.exists() else None) == before
    assert load_trust_state(tmp_path).workspace_id == trusted
    assert ensure_workspace_id(tmp_path, preferred=trusted) == trusted


@pytest.mark.parametrize("preferred", ["", "invalid"])
def test_review_invalid_preference_leaves_no_identity_file(tmp_path, preferred):
    with pytest.raises(ValueError, match="valid UUID"):
        ensure_workspace_id(tmp_path, preferred=preferred)
    assert not (tmp_path / ".agentbus" / "workspace_id").exists()
    valid = str(uuid.uuid4())
    assert ensure_workspace_id(tmp_path, preferred=valid) == valid


def test_review_ambiguous_legacy_ids_preserve_trust_and_nonzero_cursor(tmp_path):
    trusted = bootstrap_workspace_identity(tmp_path).workspace_id
    state = tmp_path / ".agentbus"
    legacy = str(uuid.uuid4())
    (state / "workspace_id").write_text(legacy + "\n")
    cursor_path = state / "posthog_cursor.json"
    Cursor(workspace_id=legacy, last_event_id=137, delivered_events_total=91).save(cursor_path)
    protected = [state / "workspace_id", cursor_path, *sorted((state / "identity").rglob("*.json"))]
    before = {path: path.read_bytes() for path in protected}
    for open_workspace in (
        lambda: ensure_workspace_id(tmp_path),
        lambda: ensure_workspace_id(tmp_path, preferred=trusted),
        lambda: EventStore(tmp_path, auto_prune=False),
        lambda: PostHogExporter(tmp_path, PostHogConfig("phc_test")),
    ):
        with pytest.raises(ValueError, match="identity mismatch"):
            open_workspace()
        assert {path: path.read_bytes() for path in protected} == before
    assert load_trust_state(tmp_path).workspace_id == trusted
    assert Cursor.load(cursor_path, legacy).last_event_id == 137
    with pytest.raises(ValueError, match="different workspace"):
        Cursor.load(cursor_path, trusted)
    assert json.loads(cursor_path.read_text())["delivered_events_total"] == 91


def test_workspace_id_retries_parent_directory_sync_without_replacing_id(tmp_path, monkeypatch):
    from agentbus import task_backup

    synced = []
    def sync(path):
        path = getattr(path, "path", path)  # pinned directory capability
        synced.append(path)
        if path == tmp_path and synced.count(path) == 1:
            raise OSError("parent sync interrupted")

    monkeypatch.setattr(task_backup, "_fsync_directory", sync)
    with pytest.raises(OSError, match="parent sync interrupted"):
        ensure_workspace_id(tmp_path)
    existing = (tmp_path / ".agentbus" / "workspace_id").read_text().strip()
    assert ensure_workspace_id(tmp_path) == existing
    assert synced == [tmp_path / ".agentbus", tmp_path, tmp_path / ".agentbus", tmp_path]
