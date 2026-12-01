"""Scoped development regressions for archive recovery and legacy accounting."""

import copy
import hashlib
import json
from pathlib import Path

import pytest

from agentbus.runner import loop
from agentbus.runner.budget import ChainBudget
from agentbus.runner.config import runner_state_path
from agentbus.runner.types import TurnResult
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake
from test_durable_wakes import publish, set_test_mode, setup
from test_review_direction_64279 import interrupted_turn


def archive_turn(workspace, cfg, eid):
    checkpoint = workspace / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    body = checkpoint.read_bytes()
    archive = workspace / ".agentbus/quarantine/runner-checkpoints-test"
    (archive / "0").mkdir(parents=True)
    checkpoint.rename(archive / "0/turn.json")
    (archive / "owner-0.json").write_text(json.dumps({"path": str(checkpoint)}))
    (archive / "manifest.json").write_text(json.dumps({"paths": [
        {"path": str(checkpoint), "sha256": hashlib.sha256(body).hexdigest()},
    ]}))
    return checkpoint, archive, body


def expire(workspace, eid):
    with EventStore(workspace) as store:
        store._conn.execute("UPDATE events SET status='EXPIRED' WHERE event_id=?", (eid,))
        store._conn.commit()


@pytest.mark.parametrize("owner", ["absent", "malformed", "unreadable", "unrelated", "matching"])
@pytest.mark.parametrize("damage", ["corrupt", "unreadable", "missing"])
def test_damaged_manifest_isolates_unknown_ownership(tmp_path, monkeypatch, caplog, owner, damage):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "unrelated fresh work")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-damaged"
    (archive / "0").mkdir(parents=True)
    (archive / "manifest.json").write_text("{")
    source = archive / "0/turn.json"
    if damage != "missing":
        source.write_text("{")
    owner_path = archive / "owner-0.json"
    if owner != "absent":
        owner_path.write_text("{" if owner == "malformed" else json.dumps({
            "path": str(checkpoint if owner == "matching" else checkpoint.with_name("other.json")),
        }))
        if owner == "unrelated":
            owner_path.write_text(json.dumps({"path": str(checkpoint.parent.parent / "999/turn.json")}))
    read_text = Path.read_text

    def read(path, *args, **kwargs):
        if (path == source and damage == "unreadable") or (path == owner_path and owner == "unreadable"):
            raise PermissionError("injected archive read failure")
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read)
    calls = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            calls.append(wake.event_id)
            return TurnResult(summary="fresh execution")

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    results = loop.run_once(tmp_path, cfg)
    if owner == "matching":
        assert not results
        assert calls == []
        assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
        assert "archive" in caplog.text
    else:
        assert results[0]["status"] == "processed"
        assert calls == [eid]
        if damage != "missing" and owner != "unrelated":
            assert "archive" in caplog.text
    assert (archive / "manifest.json").read_bytes() == b"{"
    assert source.exists() is (damage != "missing")


@pytest.mark.parametrize("evidence", ["valid", "absent", "missing", "mismatch", "corrupt", "malformed", "disappearing"])
def test_expired_archived_outcome_only_resumes_bookkeeping(tmp_path, monkeypatch, evidence):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    cfg = setup(tmp_path)
    bootstrap_workspace_identity(tmp_path)
    for producer in ("agy", "hermes"):
        enroll_identity(tmp_path, producer, capabilities=("message",), topics=("okf/handoff",))
    set_test_mode(tmp_path, "protected")
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    saved = json.loads(checkpoint.read_text())
    # Exercise ACK as well as budget/done on recovery.
    saved["result"]["suppress_ack"] = False
    if evidence == "mismatch":
        saved["workspace_id"] = "foreign"
    elif evidence == "malformed":
        saved = []
    checkpoint.write_text(json.dumps(saved))
    checkpoint, archive, body = archive_turn(tmp_path, cfg, eid)
    if evidence == "absent":
        (archive / "0/turn.json").unlink()
        (archive / "manifest.json").unlink()
        (archive / "owner-0.json").unlink()
    elif evidence == "missing":
        (archive / "0/turn.json").unlink()
    elif evidence == "corrupt":
        (archive / "0/turn.json").write_text("{")
    expire(tmp_path, eid)
    if evidence == "disappearing":
        read_text = Path.read_text

        def read(path, *args, **kwargs):
            if path == checkpoint:
                path.unlink(missing_ok=True)
            return read_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read)
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    results = loop.run_once(tmp_path, cfg)
    assert calls == []
    done = loop.load_done_ids(loop._done_path(tmp_path, cfg))
    with EventStore(tmp_path) as store:
        acks = store._conn.execute(
            "SELECT event_id FROM events WHERE producer_id='hermes' AND causation_id=?", (eid,),
        ).fetchall()
    if evidence == "valid":
        assert results[0]["status"] == "processed"
        assert eid in done and len(acks) == 1
        assert ChainBudget(runner_state_path(tmp_path, cfg.runner_id), 10, strict=True)._charged == {str(eid): str(eid)}
    else:
        assert eid not in done and acks == []
        assert not any(r.get("status") == "processed" for r in results)
    if evidence not in {"absent", "missing", "corrupt"}:
        assert (archive / "0/turn.json").read_bytes() == body


def test_authentication_precedes_archived_discovery(tmp_path, monkeypatch):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    cfg = setup(tmp_path)
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    archive_turn(tmp_path, cfg, eid)
    set_test_mode(tmp_path, "protected")
    with EventStore(tmp_path) as store:
        store._conn.execute("UPDATE events SET payload='{}' WHERE event_id=?", (eid,))
        store._conn.commit()
    calls = []
    monkeypatch.setattr(loop, "_recover_archived_checkpoint", lambda *a: calls.append("archive"))
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append("adapter"))
    assert loop.run_once(tmp_path, cfg) == []
    assert calls == []


@pytest.mark.parametrize("matching", [False, True])
def test_checkpoint_identity_scopes_damaged_manifest_without_owner(tmp_path, monkeypatch, matching):
    cfg = setup(tmp_path)
    eid = interrupted_turn(tmp_path, cfg, monkeypatch)
    checkpoint, archive, _ = archive_turn(tmp_path, cfg, eid)
    (archive / "manifest.json").write_text("{")
    (archive / "owner-0.json").unlink()
    saved = json.loads((archive / "0/turn.json").read_text())
    if not matching:
        saved["runner_id"] = "other-runner"
    # Identity remains usable even when result validation is impossible.
    saved["result"] = None
    (archive / "0/turn.json").write_text(json.dumps(saved))
    wake = loop.WakeEnvelope(**saved["wake"])
    if matching:
        with pytest.raises(ValueError, match="damaged archive manifest"):
            loop._recover_archived_checkpoint(tmp_path, checkpoint, wake, saved["workspace_id"], cfg.runner_id)
    else:
        loop._recover_archived_checkpoint(tmp_path, checkpoint, wake, saved["workspace_id"], cfg.runner_id)
    assert not checkpoint.exists()


def test_legacy_ack_before_charge_crash_requires_unchanged_reconciliation(tmp_path, monkeypatch, caplog):
    cfg = setup(tmp_path)
    root = publish(tmp_path, "previously charged chain root")
    eid = publish(tmp_path, "new turn in old chain", causation_id=root)
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    path = runner_state_path(tmp_path, cfg.runner_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    original = json.dumps({"chains": {str(root): 1}}).encode()
    path.write_bytes(original)
    calls = []

    class Adapter:
        def start_turn(self, *args, **kwargs):
            calls.append(True)
            return TurnResult(summary="completed once")

    def crash(*args, **kwargs):
        raise OSError("ACK committed before budget charge")

    with monkeypatch.context() as patch:
        patch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
        patch.setattr(ChainBudget, "record", crash)
        with pytest.raises(OSError, match="ACK committed"):
            loop.run_once(tmp_path, cfg)
    assert calls == [True]
    checkpoint = tmp_path / f".agentbus/runs/{cfg.runner_id}/{eid}/turn.json"
    body = checkpoint.read_bytes()
    wal = path.with_name(path.name + ".events.jsonl")
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: pytest.fail("replayed adapter"))
    for _ in range(2):
        assert loop.run_once(tmp_path, cfg) == []
        assert path.read_bytes() == original and not wal.exists()
        assert checkpoint.read_bytes() == body
        assert eid not in loop.load_done_ids(loop._done_path(tmp_path, cfg))
    assert "explicit reconciliation" in caplog.text
    with EventStore(tmp_path) as store:
        assert store._conn.execute(
            "SELECT count(*) FROM events WHERE producer_id='hermes' AND causation_id=?", (eid,),
        ).fetchone()[0] == 1


def test_legacy_refusal_preserves_memory_snapshot_and_existing_wal(tmp_path):
    path = tmp_path / "budget.json"
    path.write_text(json.dumps({"chains": {"old": 1}}))
    budget = ChainBudget(path, 20, strict=True)
    budget.record("new", event_id=10, duplicate_ack=True)
    budget.record("new", event_id=11)
    wal = path.with_name(path.name + ".events.jsonl")
    snapshot, journal = path.read_bytes(), wal.read_bytes()
    before = copy.deepcopy(budget.__dict__)
    for _ in range(2):
        with pytest.raises(ValueError, match="explicit reconciliation"):
            budget.record("old", event_id=42, duplicate_ack=True)
        assert budget.__dict__ == before
        assert path.read_bytes() == snapshot and wal.read_bytes() == journal
    assert budget.record("new", event_id=11, duplicate_ack=True) == 2


@pytest.mark.parametrize("chains", [{}, {"old": 0}, {"other": 1}])
def test_empty_zero_and_new_legacy_chains_charge_once(tmp_path, chains):
    path = tmp_path / "budget.json"
    path.write_text(json.dumps({"chains": chains}))
    assert ChainBudget(path, 10, strict=True).record("old", event_id=42, duplicate_ack=True) == 1
    assert ChainBudget(path, 10, strict=True).record("old", event_id=42, duplicate_ack=True) == 1


def test_fully_recorded_legacy_chain_can_charge_an_unrecorded_ack(tmp_path):
    path = tmp_path / "budget.json"
    path.write_text(json.dumps({
        "chains": {"old": 1}, "charged_events": {"1": "old"}, "legacy_charged_events": True,
    }))
    budget = ChainBudget(path, 10, strict=True)
    assert budget.record("old", event_id=1, duplicate_ack=True) == 1
    assert budget.record("old", event_id=2, duplicate_ack=True) == 2
    assert ChainBudget(path, 10, strict=True).record("old", event_id=2, duplicate_ack=True) == 2


def test_modern_record_does_not_scan_charged_events(tmp_path):
    class NoScan(dict):
        def values(self):
            pytest.fail("modern record scanned charged events")

    budget = ChainBudget(tmp_path / "budget.json", 100000, strict=True)
    budget.record("chain", event_id=1)
    budget._charged = NoScan(budget._charged)
    assert budget.record("chain", event_id=2, duplicate_ack=True) == 2
    assert budget.record("chain", event_id=2, duplicate_ack=True) == 2
