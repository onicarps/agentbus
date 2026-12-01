import json
import os

import pytest

from agentbus.runner.intake import read_file_intake
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake, read_mailbox


def test_poll_does_not_decode_lookahead_payload(tmp_path):
    with EventStore(tmp_path, auto_prune=False) as store:
        for summary in ("first", "second"):
            store.publish(topic="test", producer_id="codex", schema_version="1.0",
                          payload={"summary": summary}, skip_rbac=True)
        store._conn.execute("UPDATE events SET payload='{' WHERE event_id=2")
        store._conn.commit()
        page = store.poll("test", limit=1)
        assert page["events"][0]["payload"]["summary"] == "first"
        assert page["has_more"] is True


@pytest.mark.skipif(os.name == "nt", reason="symlink and FIFO semantics are POSIX")
def test_legacy_symlink_regular_file_and_fifo(tmp_path):
    path = tmp_path / "wake"
    source = tmp_path / "source"
    source.write_text(json.dumps({"event_id": 9}))
    path.symlink_to(source)
    assert [w.event_id for w in read_file_intake(path, set())] == [9]
    path.unlink()
    os.mkfifo(path)
    assert read_file_intake(path, set()) == []


def test_damaged_quarantine_does_not_block_mailbox(tmp_path):
    path = tmp_path / "wake"
    enqueue_wake(path, {"event_id": 2})
    directory = tmp_path / "wake.d"
    (directory / ("00000000000000000001.json.corrupt-" + "a" * 64)).write_text("damaged")
    assert [entry["event_id"] for entry in read_mailbox(path)] == [2]


def test_restored_resume_event_must_identify_wait(tmp_path):
    from agentbus.runner.wait_store import WaitPredicate, WaitStore, build_resume_payload
    from agentbus.task_backup import _reconcile_restored_waits

    with EventStore(tmp_path, auto_prune=False) as store:
        waits = WaitStore(tmp_path)
        valid = waits.create(runner_id="runner", producer_id="codex", chain_key="1",
                             origin_event_id=1, predicate=WaitPredicate(), wait_id="valid")
        collision = waits.create(runner_id="runner", producer_id="codex", chain_key="1",
                                 origin_event_id=1, predicate=WaitPredicate(), wait_id="collision")
        payload = build_resume_payload(valid, fulfilled_by=3, status="ok", reason="")
        event, _ = store.publish(topic="okf/handoff", producer_id="agentbus", schema_version="1.0",
                                 payload=payload, skip_rbac=True, skip_intercept=True)
        for wait in (valid, collision):
            wait.status = "fulfilled"
            wait.resume_event_id = event.event_id
            wait.resume_published = wait.intake_delivered = True
            waits.save(wait)
        _reconcile_restored_waits(tmp_path, store._conn, journal={})
        assert waits.load("valid").status == "fulfilled"
        assert waits.load("collision").status == "pending"


@pytest.mark.parametrize("nested", [False, True])
def test_completed_suspended_resume_requires_registered_child(tmp_path, nested):
    from dataclasses import asdict

    from agentbus.runner.loop import _wake_digest
    from agentbus.runner.types import WakeEnvelope
    from agentbus.runner.wait_store import WaitPredicate, WaitStore
    from agentbus.task_backup import _completed_resume
    from agentbus.workspace_identity import ensure_workspace_id

    workspace_id = ensure_workspace_id(tmp_path)
    waits = WaitStore(tmp_path)
    parent = waits.create(runner_id="runner", producer_id="codex", chain_key="1",
                          origin_event_id=1, predicate=WaitPredicate(), wait_id="parent")
    parent.resume_event_id = 42
    payload = {"resume": {"wait_id": "parent"}}
    wake = WakeEnvelope(42, "okf/handoff", "agentbus", "codex", "resume",
                        {} if nested else payload, "resume",
                        raw={"wake": {"payload": payload}} if nested else {})
    checkpoint = tmp_path / ".agentbus/runs/runner/42/turn.json"
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text(json.dumps({"workspace_id": workspace_id, "runner_id": "runner",
                                      "wake": asdict(wake), "wake_digest": _wake_digest(wake),
                                      "result": {"summary": "wait", "status": "suspended",
                                                 "detail": {"await": {"wait_id": "child"}}}}))
    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-empty"
    archive.mkdir(parents=True)
    assert not _completed_resume(tmp_path, parent, {})
    waits.create(runner_id="runner", producer_id="codex", chain_key="1", origin_event_id=42,
                 predicate=WaitPredicate(), wait_id="child")
    assert _completed_resume(tmp_path, parent, {})


def test_verify_chain_uses_one_read_snapshot(tmp_path, monkeypatch):
    with EventStore(tmp_path, auto_prune=False) as reader, EventStore(tmp_path, auto_prune=False) as writer:
        if reader._journal_mode != "WAL":
            # Only WAL lets the writer commit while the reader holds its snapshot.
            pytest.skip(f"concurrent snapshot commit requires WAL, got {reader._journal_mode}")
        writer.publish(topic="test", producer_id="codex", schema_version="1.0",
                       payload={"summary": "before"}, skip_rbac=True)
        original = reader._meta
        published = False

        def meta(key):
            nonlocal published
            value = original(key)
            if not published:
                published = True
                writer.publish(topic="test", producer_id="codex", schema_version="1.0",
                               payload={"summary": "during"}, skip_rbac=True)
            return value

        monkeypatch.setattr(reader, "_meta", meta)
        report = reader.verify_chain()
        assert report["ok"] and report["events_checked"] == 1
        assert reader.verify_chain()["events_checked"] == 2


def test_doctor_rejects_explicit_unsafe_wal_for_nonwal_database(tmp_path, monkeypatch):
    import sqlite3

    from agentbus import sqlite_safety
    from agentbus.doctor import check_sqlite_runtime

    state = tmp_path / ".agentbus"
    state.mkdir()
    with sqlite3.connect(state / "events.db") as connection:
        connection.execute("CREATE TABLE example (value INTEGER)")
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    assert check_sqlite_runtime(tmp_path).status == "FAIL"


def test_corrupt_archives_are_isolated_by_recorded_owner_path(tmp_path):
    import json

    import pytest

    from agentbus.runner.loop import _recover_archived_checkpoint
    from agentbus.runner.types import WakeEnvelope

    archive = tmp_path / ".agentbus/quarantine/runner-checkpoints-damaged"
    (archive / "0").mkdir(parents=True)
    (archive / "manifest.json").write_text("{")
    (archive / "0/turn.json").write_text("{")
    checkpoint = tmp_path / ".agentbus/runners/one/turn.json"
    other = tmp_path / ".agentbus/runners/two/turn.json"
    owner = archive / "owner-0.json"
    owner.write_text(json.dumps({"path": str(other)}))
    wake = WakeEnvelope(42, "okf/handoff", "agy", "codex", "work", {}, "wake_file")
    _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "one")
    owner.write_text(json.dumps({"path": str(checkpoint)}))
    with pytest.raises(ValueError, match="damaged archive manifest"):
        _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "one")
    owner.write_text("{")
    # Unidentifiable corruption is retained but cannot block unrelated work.
    _recover_archived_checkpoint(tmp_path, checkpoint, wake, "workspace", "one")
    assert (archive / "0/turn.json").read_text() == "{"
