"""Event 64323 P1 Python core regressions: ordinals 31, 41, 44, 53 and 56.

Authority: agy-candidate-2059b5f-coderabbit-105-triage-20261125.md.
Development evidence only; no release or QA certification claims.
"""

from __future__ import annotations

import errno
import json
import os
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agentbus import restore_lock
from agentbus import store as store_module
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


posix_only = pytest.mark.skipif(os.name != "posix", reason="POSIX O_NOFOLLOW/flock semantics")


def _enroll_sender(workspace: Path) -> str:
    trusted = bootstrap_workspace_identity(workspace).workspace_id
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))
    return trusted


def _publish_handoff(store: EventStore, summary: str = "work", **options):
    payload = {"from": "agy", "to": "codex", "summary": summary}
    if "artifacts" in options:
        payload["artifacts"] = options.pop("artifacts")
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0", payload=payload,
        skip_rbac=True, skip_intercept=True, **options,
    )[0]


# --- ordinal 31: symlinked restore.lock -------------------------------------


def _symlink_restore_lock(workspace: Path) -> tuple[Path, Path]:
    state = workspace / ".agentbus"
    state.mkdir(parents=True, exist_ok=True)
    lock = state / "restore.lock"
    lock.unlink(missing_ok=True)
    target = workspace.parent / f"{workspace.name}-external.lock"
    target.write_bytes(b"unchanged external bytes")
    lock.symlink_to(target)
    return lock, target


def _fail_restore_lock_open(monkeypatch, error: int):
    real_open = os.open
    attempts = []

    def fake_open(path, flags, *args, **kwargs):
        if Path(path).name == "restore.lock":
            attempts.append(flags)
            raise OSError(error, os.strerror(error), str(path))
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(restore_lock.os, "open", fake_open)
    return attempts


@posix_only
@pytest.mark.parametrize("exclusive", [False, True])
@pytest.mark.parametrize("rejection", ["real_eloop", "simulated_emlink"])
def test_ord_031_symlinked_restore_lock_is_unsafe_without_following(tmp_path, monkeypatch, exclusive, rejection):
    workspace = tmp_path / "ws"
    lock, target = _symlink_restore_lock(workspace)
    monkeypatch.setattr(restore_lock, "_lock",
                        lambda *a, **kw: pytest.fail("unsafe descriptor reached locking"))
    attempts = None
    if rejection == "simulated_emlink":
        # FreeBSD/macOS report an O_NOFOLLOW symlink rejection as EMLINK.
        attempts = _fail_restore_lock_open(monkeypatch, errno.EMLINK)
    acquire = (restore_lock.acquire_exclusive_restore_lock if exclusive
               else restore_lock.acquire_shared_restore_lock)
    with pytest.raises(restore_lock.UnsafeRestoreLockError, match="must not be a symlink") as raised:
        acquire(workspace)
    assert isinstance(raised.value.__cause__, OSError)
    assert raised.value.__cause__.errno == (errno.ELOOP if rejection == "real_eloop" else errno.EMLINK)
    if attempts is not None:
        assert attempts and all(flags & os.O_NOFOLLOW for flags in attempts)
    assert lock.is_symlink() and os.readlink(lock) == str(target)
    assert target.read_bytes() == b"unchanged external bytes"


@posix_only
@pytest.mark.parametrize("error", [errno.EACCES, errno.ENOSPC, errno.EROFS])
def test_ord_031_unrelated_open_errors_keep_their_meaning(tmp_path, monkeypatch, error):
    workspace = tmp_path / "ws"
    (workspace / ".agentbus").mkdir(parents=True)
    _fail_restore_lock_open(monkeypatch, error)
    for acquire in (restore_lock.acquire_shared_restore_lock, restore_lock.acquire_exclusive_restore_lock):
        with pytest.raises(OSError) as raised:
            acquire(workspace)
        assert not isinstance(raised.value, restore_lock.UnsafeRestoreLockError)
        assert raised.value.errno == error


@posix_only
def test_ord_031_recovery_records_manual_intervention_for_symlinked_lock(tmp_path):
    from agentbus.task_backup import recover_interrupted_restore

    workspace = tmp_path / "ws"
    workspace.mkdir()
    inbox_path = workspace / "inbox.db"
    with closing(EventStore(workspace, auto_prune=False)) as store:
        store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                      payload={"value": 1}, skip_rbac=True)
        events_path = store.db_path
    with TaskInbox(inbox_path, workspace=workspace) as inbox:
        inbox.enqueue(1, "codex", {"body": "retained"})
    state = workspace / ".agentbus"
    journal = state / "restore_journal.json"
    journal.write_text(json.dumps({"state": "SWAPPING", "inbox_path": str(inbox_path),
                                   "keep_previous": False}))
    lock, target = _symlink_restore_lock(workspace)
    before = {path: path.read_bytes() for path in (events_path, inbox_path, journal, target)}

    with pytest.raises(restore_lock.DatabaseInconsistentError, match="manual intervention"):
        recover_interrupted_restore(workspace)

    marker = json.loads((state / "RESTORE_CORRUPT_REQUIRES_MANUAL_INTERVENTION").read_text())
    assert marker["reason"] == "unsafe restore lock"
    assert marker["errors"] == ["restore lock must not be a symlink"]
    assert {path: path.read_bytes() for path in before} == before
    assert lock.is_symlink() and os.readlink(lock) == str(target)
    assert not (state / ".rollback").exists()


# --- ordinal 41: unresolved SLA retention pin -------------------------------


class _Year2000(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2000, 1, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize("capture", [False, True])
@pytest.mark.parametrize("resolution", ["timeout", "reply"])
def test_ord_041_unresolved_sla_retry_intent_survives_unrelated_prune(tmp_path, monkeypatch, capture, resolution):
    _enroll_sender(tmp_path)
    inbox_path = tmp_path / "inbox.db"
    with EventStore(tmp_path, auto_prune=False) as store:
        if capture:
            install_capture(store._conn, [("codex", "agy")])
        with monkeypatch.context() as patch:
            patch.setattr(store_module, "datetime", _Year2000)
            source = _publish_handoff(store, sla_timeout_minutes=1)
        if capture:
            # A delivered capture no longer pins the prefix through the outbox.
            assert route_pending(store._conn, inbox_path, workspace=tmp_path) == 1
            assert store._conn.execute("SELECT state FROM inbox_outbox").fetchone()[0] == "DELIVERED"
        store._conn.execute(
            "CREATE TRIGGER reject_notice BEFORE INSERT ON events WHEN NEW.topic='okf/dead-letter' "
            "BEGIN SELECT RAISE(ABORT,'injected notice rejection'); END")
        store._conn.commit()

        def source_row():
            row = store._conn.execute(
                "SELECT status, sla_cleared, sla_deadline FROM events WHERE event_id=?",
                (source.event_id,)).fetchone()
            return None if row is None else tuple(row)

        # The deferred notice failure rolls back, leaving the source as intent.
        assert store.poll("test/routine")["events"] == []
        unrelated, _ = store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                                     payload={"value": 1}, skip_rbac=True)
        assert store.prune_expired() == 0
        assert source_row() == ("PUBLISHED", 0, "2000-01-01T00:01:00Z")
        assert store._conn.execute(
            "SELECT count(*) FROM events WHERE topic='okf/dead-letter'").fetchone()[0] == 0

        if resolution == "timeout":
            store._conn.execute("DROP TRIGGER reject_notice")
            store._conn.commit()
            assert store.expire_sla_breaches() == [source.event_id]
        else:
            store.publish(topic="test/routine", producer_id="test", schema_version="1.0",
                          payload={"value": 2}, causation_id=source.event_id, skip_rbac=True)
        store.prune_expired()  # Resolution's own publish may already have pruned.
        assert source_row() is None
        assert store.get_event(unrelated.event_id) is not None


# --- ordinal 44: retained handoff payload vs signed payload -----------------


def _tamper_retained(store: EventStore, event_id: int, mutate) -> dict:
    envelope = json.loads(store._conn.execute(
        "SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event_id,)).fetchone()[0])
    identity = json.dumps(envelope["identity_envelope"], sort_keys=True)
    mutate(envelope["payload"])
    store._conn.execute("UPDATE inbox_outbox SET envelope_json=? WHERE event_id=?",
                        (json.dumps(envelope), event_id))
    store._conn.commit()
    # Identity metadata and signature remain exactly as captured.
    assert envelope["verification_status"] == "verified"
    assert json.dumps(envelope["identity_envelope"], sort_keys=True) == identity
    return envelope


@pytest.mark.parametrize("damage,reason", [
    ("summary", "signed_payload_mismatch"),
    ("added_key", "signed_payload_mismatch"),
    ("removed_key", "signed_payload_mismatch"),
    ("artifact_row", "artifact_digest_mismatch"),
])
def test_ord_044_router_quarantines_retained_payload_differing_from_signature(tmp_path, damage, reason):
    _enroll_sender(tmp_path)
    artifact = {"type": "file_content", "name": "evidence.txt", "content": "signed bytes"}
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = _publish_handoff(store, "original", artifacts=[artifact],
                                 causation_id=None)
        if damage == "summary":
            _tamper_retained(store, event.event_id, lambda p: p.update(summary="tampered"))
        elif damage == "added_key":
            _tamper_retained(store, event.event_id, lambda p: p.update(priority="urgent"))
        elif damage == "removed_key":
            _tamper_retained(store, event.event_id, lambda p: p.pop("summary"))
        else:
            # The payload comparison omits artifacts; their digests stay authoritative.
            store._conn.execute("UPDATE artifacts SET content_blob='tampered' WHERE event_id=?",
                                (event.event_id,))
            store._conn.commit()
        healthy = _publish_handoff(store, "healthy next task")

        assert route_pending(store._conn, inbox_path, workspace=tmp_path) == 1
        assert dict(store._conn.execute("SELECT event_id,state FROM inbox_outbox")) == {
            event.event_id: "QUARANTINED_DETACHED", healthy.event_id: "DELIVERED",
        }
        audit = store._conn.execute(
            "SELECT event_id,actor,operation,reason FROM inbox_outbox_audit").fetchall()
        assert [tuple(row) for row in audit] == [(event.event_id, "router", "quarantine", reason)]
        assert store._conn.execute(
            "SELECT resolution FROM inbox_outbox_quarantine WHERE event_id=?",
            (event.event_id,)).fetchone()[0] == "OPEN"
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            assert [tuple(row) for row in inbox._conn.execute(
                "SELECT event_id,status FROM task_inbox")] == [(healthy.event_id, "READY")]
        assert route_pending(store._conn, inbox_path, workspace=tmp_path) == 0
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit").fetchone()[0] == 1


def test_ord_044_untampered_signed_payload_with_hydrated_artifacts_routes(tmp_path):
    _enroll_sender(tmp_path)
    artifacts = [{"type": "file_content", "name": "b.txt", "content": "second"},
                 {"type": "file_content", "name": "a.txt", "content": "first é"}]
    inbox_path = tmp_path / "inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy")])
        event = _publish_handoff(store, "signed with artifacts", artifacts=artifacts)
        retained = json.loads(store._conn.execute(
            "SELECT envelope_json FROM inbox_outbox WHERE event_id=?", (event.event_id,)).fetchone()[0])
        # Artifacts are stored separately and hydrated only at routing time.
        assert "artifacts" not in retained["payload"]
        assert retained["identity_envelope"]["signed"]["payload"] == retained["payload"]
        assert route_pending(store._conn, inbox_path, workspace=tmp_path) == 1
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox_audit").fetchone()[0] == 0
        with TaskInbox(inbox_path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker", now_ms=0)
            assert claim is not None and claim.event_id == event.event_id
            delivered = json.loads(claim.envelope_json)
        assert delivered["payload"]["artifacts"] == artifacts
        assert delivered["payload"]["summary"] == "signed with artifacts"


# --- ordinal 53: recovered pending journal durability -----------------------


def _legacy_workspace(workspace: Path, *, last_event_id: int = 137) -> tuple[str, str, Path, Path]:
    from agentbus.posthog import Cursor

    trusted = bootstrap_workspace_identity(workspace).workspace_id
    legacy = str(uuid.uuid4())
    state = workspace / ".agentbus"
    (state / "workspace_id").write_text(legacy + "\n")
    cursor_path = state / "posthog_cursor.json"
    Cursor(workspace_id=legacy, last_event_id=last_event_id, delivered_events_total=91).save(cursor_path)
    return trusted, legacy, state / "workspace_id", cursor_path


def _recovered_pending_journal(workspace: Path, monkeypatch, legacy: str, trusted: str) -> Path:
    """Leave a visible pending journal whose directory entry was never synced."""
    from agentbus import wake_mailbox
    from agentbus.workspace_identity import reconcile_workspace_id

    pending = workspace / ".agentbus" / "workspace_id_reconciliation.pending.json"
    real_sync = wake_mailbox.sync_directory

    def interrupted(path):
        if pending.exists():
            raise OSError("pending journal directory sync interrupted")
        real_sync(path)

    with monkeypatch.context() as patch:
        patch.setattr(wake_mailbox, "sync_directory", interrupted)
        with pytest.raises(OSError, match="pending journal directory sync"):
            reconcile_workspace_id(workspace, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert pending.exists()
    return pending


def _record_durability_order(monkeypatch, sequence: list, fail: str | None = None):
    from agentbus import task_backup, wake_mailbox
    from agentbus import workspace_identity as identity

    real_fsync, real_dir = os.fsync, task_backup._fsync_directory
    real_write, real_replace = wake_mailbox.write_synced_json, identity._replace_workspace_id

    def fsync(fd):
        name = Path(os.readlink(f"/proc/self/fd/{fd}")).name
        sequence.append(("fsync", name))
        if fail == "pending_file" and name == "workspace_id_reconciliation.pending.json":
            raise OSError("pending journal file sync interrupted")
        real_fsync(fd)

    def sync_directory(path):
        sequence.append(("dir", Path(path).name))
        if fail == "directory":
            raise OSError("pending journal directory sync interrupted")
        real_dir(path)

    def write(path, body):
        sequence.append(("write", Path(path).name))
        real_write(path, body)

    def replace(path, value):
        sequence.append(("identity", Path(path).name))
        real_replace(path, value)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(task_backup, "_fsync_directory", sync_directory)
    monkeypatch.setattr(wake_mailbox, "write_synced_json", write)
    monkeypatch.setattr(identity, "_replace_workspace_id", replace)


@posix_only
@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc descriptor names")
def test_ord_053_recovered_pending_journal_is_synced_before_replay(tmp_path, monkeypatch):
    from agentbus.workspace_identity import ensure_workspace_id, reconcile_workspace_id

    trusted, legacy, identity_path, cursor_path = _legacy_workspace(tmp_path)
    original = json.loads(cursor_path.read_text())
    pending = _recovered_pending_journal(tmp_path, monkeypatch, legacy, trusted)
    sequence: list = []
    with monkeypatch.context() as patch:
        _record_durability_order(patch, sequence)
        reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    first_mutation = min(i for i, step in enumerate(sequence) if step[0] in ("write", "identity"))
    assert sequence[first_mutation] == ("write", "posthog_cursor.json")
    barrier = sequence[:first_mutation]
    assert ("fsync", pending.name) in barrier
    assert ("dir", ".agentbus") in barrier
    assert barrier.index(("fsync", pending.name)) < barrier.index(("dir", ".agentbus"))
    assert not pending.exists()
    assert identity_path.read_text().strip() == trusted
    assert json.loads(cursor_path.read_text()) == {**original, "workspace_id": trusted}
    assert ensure_workspace_id(tmp_path) == trusted


@posix_only
@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc descriptor names")
@pytest.mark.parametrize("fail", ["pending_file", "directory"])
def test_ord_053_failed_pending_barrier_leaves_state_unchanged_and_retryable(tmp_path, monkeypatch, fail):
    from agentbus import workspace_identity as identity

    trusted, legacy, identity_path, cursor_path = _legacy_workspace(tmp_path)
    original = json.loads(cursor_path.read_text())
    pending = _recovered_pending_journal(tmp_path, monkeypatch, legacy, trusted)
    protected = (identity_path, cursor_path, pending)
    before = {path: path.read_bytes() for path in protected}
    sequence: list = []
    with monkeypatch.context() as patch:
        _record_durability_order(patch, sequence, fail=fail)
        with pytest.raises(OSError, match="sync interrupted"):
            identity.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert not any(step[0] in ("write", "identity") for step in sequence)
    assert {path: path.read_bytes() for path in protected} == before

    # A later interruption after the barrier is still recoverable by rerun.
    real_replace = identity._replace_workspace_id
    with monkeypatch.context() as patch:
        def interrupted(path, value):
            real_replace(path, value)
            raise OSError("interrupted identity repair")
        patch.setattr(identity, "_replace_workspace_id", interrupted)
        with pytest.raises(OSError, match="interrupted identity repair"):
            identity.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert pending.exists()
    identity.reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert not pending.exists()
    assert identity_path.read_text().strip() == trusted
    assert json.loads(cursor_path.read_text()) == {**original, "workspace_id": trusted}


@pytest.mark.parametrize("damage", ["foreign_cursor", "cursor_not_object", "journal_not_object"])
def test_ord_053_invalid_recovered_journal_is_rejected_before_mutation(tmp_path, monkeypatch, damage):
    from agentbus.workspace_identity import reconcile_workspace_id

    trusted, legacy, identity_path, cursor_path = _legacy_workspace(tmp_path)
    pending = _recovered_pending_journal(tmp_path, monkeypatch, legacy, trusted)
    journal = json.loads(pending.read_text())
    if damage == "foreign_cursor":
        journal["cursor_before"] = json.dumps({**json.loads(journal["cursor_before"]),
                                               "workspace_id": str(uuid.uuid4())})
    elif damage == "cursor_not_object":
        journal["cursor_before"] = json.dumps([1, 2, 3])
    else:
        journal = [journal]
    pending.write_text(json.dumps(journal))
    before = {path: path.read_bytes() for path in (identity_path, cursor_path, pending)}
    with pytest.raises(ValueError, match="reconciliation journal"):
        reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert {path: path.read_bytes() for path in before} == before


# --- ordinal 56: streamer identity resolved only under StreamLock -----------


def _streamer_lock_held(path: Path) -> bool:
    import fcntl

    try:
        fd = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


@posix_only
def test_ord_056_streamer_resolves_identity_only_after_stream_lock(tmp_path, monkeypatch):
    from agentbus import posthog
    from agentbus.workspace_identity import reconcile_workspace_id

    trusted, legacy, identity_path, cursor_path = _legacy_workspace(tmp_path, last_event_id=0)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    pid_path = tmp_path / ".agentbus" / "posthog_streamer.pid"
    entered: list = []
    requests: list = []
    real_exporter, real_workspace_id, real_load = (
        posthog.PostHogExporter, posthog.workspace_id, posthog.Cursor.load.__func__)

    def send(_url, body, _timeout):
        requests.append(json.loads(body))
        return posthog.HTTPResult(200, {})

    class RecordingExporter(real_exporter):
        def __init__(self, workspace, config, **kwargs):
            entered.append(("exporter", _streamer_lock_held(pid_path)))
            super().__init__(workspace, config, send=send, **kwargs)
            entered.append(("ws_id", self.ws_id))

    def recording_workspace_id(workspace):
        entered.append(("workspace_id", _streamer_lock_held(pid_path)))
        return real_workspace_id(workspace)

    def recording_load(cls, path, expected):
        if Path(path) == cursor_path:
            entered.append(("cursor_load", _streamer_lock_held(pid_path)))
        return real_load(cls, path, expected)

    monkeypatch.setattr(posthog, "PostHogExporter", RecordingExporter)
    monkeypatch.setattr(posthog, "workspace_id", recording_workspace_id)
    monkeypatch.setattr(posthog.Cursor, "load", classmethod(recording_load))
    config = posthog.PostHogConfig("dummy_posthog_key")
    before = {path: path.read_bytes() for path in (identity_path, cursor_path)}

    holder = posthog.StreamLock(tmp_path)
    holder.__enter__()
    try:
        with pytest.raises(RuntimeError, match="already running"):
            posthog.run_stream(tmp_path, config, once=True)
    finally:
        holder.__exit__(None, None, None)
    assert entered == []
    assert {path: path.read_bytes() for path in before} == before

    reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event = _publish_handoff(store, "telemetry metadata only")
    entered.clear()
    posthog.run_stream(tmp_path, config, once=True)

    assert entered == [("exporter", True), ("workspace_id", True), ("cursor_load", True),
                       ("ws_id", trusted)]
    cursor = json.loads(cursor_path.read_text())
    assert cursor["workspace_id"] == trusted and cursor["last_event_id"] == event.event_id
    assert cursor["delivered_events_total"] == 91 + 1
    assert [item["properties"]["distinct_id"].split(":")[1]
            for item in requests[0]["batch"]] == [trusted]
    assert not pid_path.exists()
