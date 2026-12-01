"""Event 64323 P1 Python core regressions.

Covers ordinals 31, 41, 44, 53, 56 and the runner ordinals 28, 32, 36, 39, 45.

Authority: agy-candidate-2059b5f-coderabbit-105-triage-20261125.md.
Development evidence only; no release or QA certification claims.
"""

from __future__ import annotations

import errno
import http.client
import json
import logging
import os
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest

from agentbus import restore_lock
from agentbus import store as store_module
from agentbus import wake_mailbox
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.runner import wait_tick
from agentbus.runner.intake import iter_queue_envelopes, load_done_ids, read_file_intake
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending
from agentbus.wake_ingress import WakeIngressServer
from agentbus.wake_mailbox import enqueue_wake, preserve_legacy_wake
from agentbus.wake_queue import append_resume_record
from test_durable_wakes import publish, setup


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
    assert raised.value.__cause__.errno in (
        (errno.ELOOP, errno.EMLINK) if rejection == "real_eloop" else (errno.EMLINK,)
    )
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
        sequence.append(("dir", Path(str(path)).name))
        if fail == "directory":
            raise OSError("pending journal directory sync interrupted")
        real_dir(path)

    def write(path, body):
        sequence.append(("write", Path(str(path)).name))
        real_write(path, body)

    def replace(path, value):
        sequence.append(("identity", Path(str(path)).name))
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
        if Path(str(path)) == cursor_path:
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


# --- ordinal 28: strict LF-framed done ledger -------------------------------


def test_ord_028_strict_done_accepts_lf_and_crlf(tmp_path):
    path = tmp_path / "done.ids"
    path.write_bytes(b"1\n2\r\n3\n\n4\r\n")
    assert load_done_ids(path, strict=True) == {1, 2, 3, 4}
    # Fully LF-framed input is trusted as-is; nothing is truncated.
    assert path.read_bytes() == b"1\n2\r\n3\n\n4\r\n"


@pytest.mark.parametrize("payload", [
    b"42\x0b43\n",                  # vertical tab
    b"42\x0c43\n",                  # form feed
    b"42\r43\n",                    # bare carriage return
    "42\u202843\n".encode(),  # Unicode line separator
    b"42\xc2\x8543\n",              # NEXT LINE
    b"\xc2\xa043\n",                # non-breaking space int() strips
    "42\uff14\uff13\n".encode(),  # Unicode digits int() accepts
    b" +43\n",                      # sign int() accepts
    b" 42\n",                       # leading ASCII whitespace
    b"42\t\n",                      # trailing ASCII whitespace
    b"4_3\n",                       # underscore int() accepts
    b"9223372036854775808\n",       # beyond signed int64
    b"0\n",                         # nonpositive
    b"-1\n",                        # negative
])
def test_ord_028_strict_done_rejects_non_lf_framing_and_int_edges(tmp_path, payload):
    path = tmp_path / "done.ids"
    path.write_bytes(payload)
    with pytest.raises(ValueError, match="corrupt runner done ledger"):
        load_done_ids(path, strict=True)


def test_ord_028_compatibility_mode_keeps_lenient_parsing(tmp_path):
    path = tmp_path / "done.ids"
    path.write_bytes(b"42\x0b43\nnot-a-number\n7")
    assert load_done_ids(path) == {42, 43, 7}
    # Lenient mode never repairs or rejects; strict mode is the only writer.
    assert path.read_bytes() == b"42\x0b43\nnot-a-number\n7"


def test_ord_028_strict_done_quarantines_unterminated_tail(tmp_path):
    path = tmp_path / "done.ids"
    path.write_bytes(b"5\n6")
    assert load_done_ids(path, strict=True) == {5}
    assert path.read_bytes() == b"5\n"
    archives = list(tmp_path.glob("done.ids.invalid-*"))
    assert len(archives) == 1 and archives[0].read_bytes() == b"5\n6"


# --- ordinal 32: legacy quarantine failure keeps durable lanes --------------


@pytest.mark.parametrize("failure", [OSError, ValueError])
def test_ord_032_failed_legacy_quarantine_keeps_durable_mailbox_lanes(
    tmp_path, monkeypatch, caplog, failure
):
    path = tmp_path / "WAKE.json"
    enqueue_wake(path, {"event_id": 1})
    enqueue_wake(Path(str(path) + ".legacy"), {"event_id": 2})
    path.write_bytes(b"{not-valid-json")

    def broken(p, body):
        raise failure("injected quarantine failure")

    monkeypatch.setattr("agentbus.runner.intake.quarantine_legacy_wake", broken)
    with caplog.at_level(logging.ERROR, logger="agentbus.runner"):
        wakes = read_file_intake(path, set())
    assert [w.event_id for w in wakes] == [1, 2]
    assert "quarantine failed" in caplog.text
    # The invalid slot is left untouched so a later read can retry quarantine.
    assert path.read_bytes() == b"{not-valid-json"


def test_ord_032_write_side_quarantine_failure_still_raises(tmp_path, monkeypatch):
    path = tmp_path / "WAKE.json"
    path.write_bytes(b"{not-valid-json")

    def broken(p, body):
        raise OSError("injected quarantine failure")

    monkeypatch.setattr(wake_mailbox, "quarantine_legacy_wake", broken)
    with pytest.raises(OSError, match="injected quarantine failure"):
        preserve_legacy_wake(path)
    assert path.read_bytes() == b"{not-valid-json"


# --- ordinal 36: per-wait failure isolation in every tick phase -------------


def _ord036_wait(tmp_path, waits, cfg, origin, *, wait_id, timeout_at=None):
    wait = waits.create(
        runner_id=cfg.runner_id, producer_id="hermes", chain_key=str(origin),
        origin_event_id=origin, predicate=WaitPredicate(from_any=["agy"]),
        reason="event 64323 development check", timeout_hours=4, wait_id=wait_id,
        intake_hint={"mode": "webhook_queue", "runtime": "hermes"},
    )
    if timeout_at is not None:
        wait.timeout_at = timeout_at
        waits.save(wait)
    return wait


def _fail_delivery_for(monkeypatch, wait_id):
    real_deliver = wait_tick.deliver_resume_intake

    def faulty(workspace, wait, **kwargs):
        if wait.wait_id == wait_id:
            raise OSError("injected delivery failure")
        return real_deliver(workspace, wait, **kwargs)

    monkeypatch.setattr(wait_tick, "deliver_resume_intake", faulty)


def test_ord_036_failed_recovery_leaves_healthy_waits_progressing(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait_a = _ord036_wait(tmp_path, waits, cfg, origin, wait_id="wait-aaa")
    wait_b = _ord036_wait(tmp_path, waits, cfg, origin, wait_id="wait-bbb")
    _fail_delivery_for(monkeypatch, wait_a.wait_id)
    with EventStore(tmp_path) as store:
        # Direct fulfill_wait callers still see the delivery failure.
        with pytest.raises(OSError, match="injected delivery failure"):
            wait_tick.fulfill_wait(tmp_path, store, waits, wait_a,
                                   fulfilled_by=origin, status="ok", reason="matched")
        claimed = waits.load(wait_a.wait_id)
        assert claimed.status == "fulfilling" and claimed.resume_published
        assert claimed.resume_event_id is not None and not claimed.intake_delivered
        publish(tmp_path, "healthy matcher")
        results = wait_tick.tick_waits(tmp_path, store, waits=waits)
        assert [r["wait_id"] for r in results] == [wait_b.wait_id]
        assert waits.load(wait_b.wait_id).status == "fulfilled"
        still = waits.load(wait_a.wait_id)
        assert still.status == "fulfilling"
        assert still.resume_event_id == claimed.resume_event_id
    monkeypatch.undo()
    with EventStore(tmp_path) as store:
        retry = wait_tick.tick_waits(tmp_path, store, waits=waits)
    # The failed claim stays retryable and reuses its durable resume event.
    assert [r["wait_id"] for r in retry] == [wait_a.wait_id]
    assert retry[0]["resume_event_id"] == claimed.resume_event_id
    assert waits.load(wait_a.wait_id).status == "fulfilled"


def test_ord_036_failed_timeout_leaves_later_timeouts_progressing(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait_c = _ord036_wait(tmp_path, waits, cfg, origin,
                          wait_id="wait-ccc", timeout_at="2000-01-01T00:00:00Z")
    wait_d = _ord036_wait(tmp_path, waits, cfg, origin,
                          wait_id="wait-ddd", timeout_at="2000-01-01T00:00:00Z")
    _fail_delivery_for(monkeypatch, wait_c.wait_id)
    with EventStore(tmp_path) as store:
        results = wait_tick.tick_waits(tmp_path, store, waits=waits)
        assert [r["wait_id"] for r in results] == [wait_d.wait_id]
        assert results[0]["status"] == "timeout"
        assert waits.load(wait_d.wait_id).status == "timeout"
        failed = waits.load(wait_c.wait_id)
        assert failed.status == "fulfilling" and failed.resume_event_id is not None
    monkeypatch.undo()
    with EventStore(tmp_path) as store:
        retry = wait_tick.tick_waits(tmp_path, store, waits=waits)
    assert [r["wait_id"] for r in retry] == [wait_c.wait_id]
    assert waits.load(wait_c.wait_id).status == "timeout"


def test_ord_036_failed_match_leaves_cursor_before_unclaimed_event(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait_e = _ord036_wait(tmp_path, waits, cfg, origin, wait_id="wait-eee")
    wait_f = _ord036_wait(tmp_path, waits, cfg, origin, wait_id="wait-fff")
    match = publish(tmp_path, "shared matcher")
    real_claim = WaitStore.claim_fulfillment

    def faulty_claim(self, wait_id, **kwargs):
        if wait_id == wait_e.wait_id:
            raise OSError("injected claim failure")
        return real_claim(self, wait_id, **kwargs)

    monkeypatch.setattr(WaitStore, "claim_fulfillment", faulty_claim)
    with EventStore(tmp_path) as store:
        results = wait_tick.tick_waits(tmp_path, store, waits=waits)
        assert [r["wait_id"] for r in results] == [wait_f.wait_id]
        unclaimed = waits.load(wait_e.wait_id)
        assert unclaimed.status == "pending" and unclaimed.resume_event_id is None
        # The cursor cannot advance past the unclaimed matching event.
        assert waits.get_cursor() == 0
    monkeypatch.undo()
    with EventStore(tmp_path) as store:
        retry = wait_tick.tick_waits(tmp_path, store, waits=waits)
    assert [r["wait_id"] for r in retry] == [wait_e.wait_id]
    assert waits.load(wait_e.wait_id).status == "fulfilled"
    assert waits.get_cursor() >= match


# --- ordinal 39: torn UTF-8 queue tail recovery ------------------------------


def _ord039_queue(tmp_path):
    queue = tmp_path / ".agentbus" / "ingress" / "hermes_wake_queue.jsonl"
    queue.parent.mkdir(parents=True, exist_ok=True)
    return queue


def test_ord_039_torn_tail_quarantined_and_truncated_before_append(tmp_path):
    queue = _ord039_queue(tmp_path)
    first = json.dumps({"event_id": 1, "target": "runner-a"}, ensure_ascii=False).encode()
    raw = first + b"\n" + b"\xff\xfe not json\n" + b'{"event_id": 2, "summary": "caf\xc3'
    queue.write_bytes(raw)
    wait_tick._append_resume_queue(queue, {"event_id": 3, "target": "runner-a"})
    repaired = queue.read_bytes()
    assert repaired.endswith(b"\n")
    assert repaired[:repaired.rfind(b"\n", 0, len(repaired) - 1) + 1] == (
        raw[:raw.rfind(b"\n") + 1]
    )
    archives = list(queue.parent.glob(queue.name + ".invalid-*"))
    assert len(archives) == 1 and archives[0].read_bytes() == raw[raw.rfind(b"\n") + 1:]
    lines = [ln for ln in repaired.split(b"\n") if ln]
    # Complete damaged evidence stays in place; only the torn tail is removed.
    assert len(lines) == 3
    assert json.loads(lines[0])["event_id"] == 1
    assert json.loads(lines[2])["event_id"] == 3
    assert [e.event_id for e in iter_queue_envelopes(queue, set())] == [1, 3]


def test_ord_039_dedupe_hit_still_repairs_torn_tail(tmp_path):
    queue = _ord039_queue(tmp_path)
    first = json.dumps({"event_id": 1, "target": "runner-a"}, ensure_ascii=False).encode()
    raw = first + b"\n" + b'{"event_id": 9, "target": "runner-a"'
    queue.write_bytes(raw)
    wait_tick._append_resume_queue(queue, {"event_id": 1, "target": "runner-a"})
    # Repair precedes the dedupe early return: no duplicate, tail removed.
    assert queue.read_bytes() == first + b"\n"
    archives = list(queue.parent.glob(queue.name + ".invalid-*"))
    assert len(archives) == 1 and archives[0].read_bytes() == raw[raw.rfind(b"\n") + 1:]


def test_queue_repairs_large_tail_and_indexes_escaped_surrogate(tmp_path):
    queue = _ord039_queue(tmp_path)
    prefix = b'{"event_id": 1, "target": "runner-a", "summary": "\\ud800"}\n'
    tail = b"x" * 70000
    queue.write_bytes(prefix + tail)
    wait_tick._append_resume_queue(queue, {"event_id": 1, "target": "runner-a"})
    assert queue.read_bytes() == prefix
    archives = list(queue.parent.glob(queue.name + ".invalid-*"))
    assert len(archives) == 1 and archives[0].read_bytes() == tail


# --- ordinal 45: one shared resume lock for ingress and wait writers --------


_WAIT_WRITER_BLOCKED = """
import sys
from pathlib import Path
from agentbus.runner.wait_tick import _append_resume_queue
from agentbus import restore_lock
queue, ready, done = (Path(p) for p in sys.argv[1:4])
real_lock = restore_lock._lock
def signal_lock(*args, **kwargs):
    try:
        return real_lock(*args, **kwargs)
    except OSError as exc:
        if restore_lock._is_lock_contention(exc):
            ready.write_text("ready")
        raise
restore_lock._lock = signal_lock
_append_resume_queue(queue, {"event_id": 77, "target": "subprocess-writer"})
done.write_text("done")
"""

_WAIT_WRITER_MANY = """
import sys
from pathlib import Path
from agentbus.runner.wait_tick import _append_resume_queue
queue = Path(sys.argv[1])
start, count = int(sys.argv[2]), int(sys.argv[3])
for event_id in range(start, start + count):
    _append_resume_queue(queue, {"event_id": event_id, "target": "subprocess-writer"})
print("appended", count)
"""


def _ingress_server(workspace):
    server = WakeIngressServer(
        "127.0.0.1", 0, workspace=workspace, runtime="hermes", token=None, dev=True,
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def _stop_ingress(server, thread):
    server.shutdown()
    server.store.close()
    server.server_close()
    thread.join(timeout=5)


def _post_wake(port: int, body: dict, timeout: float = 15.0):
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/agentbus/wake",
        data=data, method="POST", headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode())


def _isolated_env():
    env = {k: v for k, v in os.environ.items()
           if k not in ("AGENTBUS_WORKSPACE", "PYTHONPATH")}
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    return env


def test_ord_045_ingress_and_wait_writers_share_resume_lock(tmp_path, monkeypatch):
    server, thread = _ingress_server(tmp_path)
    try:
        queue = server.store.queue_path
        port = server.server_address[1]
        first = json.dumps({"event_id": 1, "runtime": "hermes"}, ensure_ascii=False).encode()
        torn = first + b"\n" + b'{"event_id": 2, "summary": "caf\xc3'
        queue.write_bytes(torn)
        with server.store._lock:
            server.store._conn.execute(
                "INSERT INTO seen(event_id, received_at) VALUES(?, ?)",
                (7, "2026-01-01T00:00:00Z"),
            )
            server.store._conn.commit()
        # Repair precedes the seen hit: the deduped POST still fixes the tail.
        status, body = _post_wake(port, {"event_id": 7, "topic": "okf/handoff", "payload": {}})
        assert status == 200 and body["deduped"] is True
        assert queue.read_bytes() == first + b"\n"
        archives = list(queue.parent.glob(queue.name + ".invalid-*"))
        assert len(archives) == 1 and archives[0].read_bytes() == torn[torn.rfind(b"\n") + 1:]

        # Both writers block on the identical <queue>.resume.lock.
        ready, done = tmp_path / "writer-ready", tmp_path / "writer-done"
        lock_fd = os.open(str(queue) + ".resume.lock", os.O_RDWR | os.O_CREAT, 0o600)
        restore_lock._lock(lock_fd, exclusive=True)
        writer = None
        attempted = threading.Event()
        original_lock = restore_lock._lock

        def signal_lock(fd, **kwargs):
            try:
                return original_lock(fd, **kwargs)
            except OSError as exc:
                if restore_lock._is_lock_contention(exc):
                    attempted.set()
                raise

        monkeypatch.setattr(restore_lock, "_lock", signal_lock)
        posted: dict = {}

        def post():
            posted["resp"] = _post_wake(
                port,
                {"event_id": 42, "topic": "okf/handoff",
                 "payload": {"from": "agy", "to": "hermes", "summary": "hello"}},
            )

        poster = threading.Thread(target=post, daemon=True)
        try:
            writer = subprocess.Popen(
                [sys.executable, "-c", _WAIT_WRITER_BLOCKED, str(queue), str(ready), str(done)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=_isolated_env(),
            )
            poster.start()
            deadline = time.monotonic() + 30
            while not ready.exists():
                if writer.poll() is not None:
                    out, err = writer.communicate()
                    raise AssertionError(f"writer exited early: {out} {err}")
                if time.monotonic() > deadline:
                    raise AssertionError("writer never reached the queue append")
                time.sleep(0.01)
            assert attempted.wait(10), "HTTP writer never attempted the lock"
            assert not done.exists() and writer.poll() is None
            assert poster.is_alive() and "resp" not in posted
        finally:
            restore_lock._unlock(lock_fd)
            os.close(lock_fd)
            if writer is not None:
                if sys.exc_info()[0] is not None and writer.poll() is None:
                    writer.kill()
                try:
                    out, err = writer.communicate(timeout=30)
                except subprocess.TimeoutExpired:
                    writer.kill()
                    writer.communicate()
                    raise
        assert writer.returncode == 0, err
        poster.join(timeout=30)
        assert not poster.is_alive() and "resp" in posted
        status, body = posted["resp"]
        assert status == 200 and body["deduped"] is False
        raw = queue.read_bytes()
        assert raw.endswith(b"\n")
        ids = [json.loads(ln)["event_id"] for ln in raw.split(b"\n") if ln]
        assert ids[0] == 1 and sorted(ids) == [1, 42, 77]
        assert server.store.seen(42)
    finally:
        _stop_ingress(server, thread)


def test_ord_045_concurrent_http_and_subprocess_writers_never_splice(tmp_path):
    server, thread = _ingress_server(tmp_path)
    try:
        queue = server.store.queue_path
        port = server.server_address[1]
        errors: list = []

        def post(event_id):
            try:
                _post_wake(port, {"event_id": event_id, "topic": "okf/handoff",
                                  "payload": {"from": "agy", "to": "hermes",
                                              "summary": f"w{event_id}"}})
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        posters = [threading.Thread(target=post, args=(eid,), daemon=True)
                   for eid in range(100, 115)]
        writer = subprocess.Popen(
            [sys.executable, "-c", _WAIT_WRITER_MANY, str(queue), "200", "15"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=_isolated_env(),
        )
        try:
            for poster in posters:
                poster.start()
            out, err = writer.communicate(timeout=60)
        finally:
            if writer.poll() is None:
                writer.kill()
                writer.communicate()
        for poster in posters:
            poster.join(timeout=30)
        assert writer.returncode == 0, err
        assert not errors
        raw = queue.read_bytes()
        assert raw.endswith(b"\n")
        lines = [ln for ln in raw.split(b"\n") if ln]
        assert len(lines) == 30
        ids = {json.loads(ln)["event_id"] for ln in lines}
        assert ids == set(range(100, 115)) | set(range(200, 215))
    finally:
        _stop_ingress(server, thread)


def test_ord_045_failed_append_marks_nothing_seen_and_retry_finds_durable_record(tmp_path):
    server, thread = _ingress_server(tmp_path)
    try:
        queue = server.store.queue_path
        port = server.server_address[1]
        # A failed append (queue path obstructed) must not mark the event seen.
        queue.mkdir()
        with pytest.raises((OSError, http.client.HTTPException)):
            _post_wake(port, {"event_id": 55, "topic": "okf/handoff", "payload": {}})
        assert not server.store.seen(55)
        queue.rmdir()
        status, body = _post_wake(
            port, {"event_id": 55, "topic": "okf/handoff",
                   "payload": {"from": "agy", "to": "hermes", "summary": "retried"}})
        assert status == 200 and body["deduped"] is False
        assert server.store.seen(55)
        records = [json.loads(ln) for ln in queue.read_bytes().split(b"\n") if ln]
        assert [r["event_id"] for r in records] == [55]

        # A durably queued record whose seen commit was lost is not duplicated.
        append_resume_record(queue, {"event_id": 66, "runtime": "hermes"},
                             matches=lambda item: item.get("event_id") == 66)
        assert not server.store.seen(66)
        status, body = _post_wake(
            port, {"event_id": 66, "topic": "okf/handoff",
                   "payload": {"from": "agy", "to": "hermes", "summary": "retry"}})
        assert status == 200
        assert server.store.seen(66)
        records = [json.loads(ln) for ln in queue.read_bytes().split(b"\n") if ln]
        assert [r["event_id"] for r in records] == [55, 66]
    finally:
        _stop_ingress(server, thread)


def test_completed_identity_reconciliation_accepts_advanced_cursor(tmp_path):
    from agentbus.posthog import Cursor
    from agentbus.workspace_identity import reconcile_workspace_id

    trusted, legacy, _, cursor_path = _legacy_workspace(tmp_path)
    reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    Cursor(workspace_id=trusted, last_event_id=999, delivered_events_total=100).save(cursor_path)
    before = cursor_path.read_bytes()
    reconcile_workspace_id(tmp_path, expected_legacy_id=legacy, expected_signed_id=trusted)
    assert cursor_path.read_bytes() == before


def test_paginated_wait_claim_failure_keeps_cursor_for_retry(tmp_path, monkeypatch):
    cfg = setup(tmp_path)
    origin = publish(tmp_path, "origin")
    waits = WaitStore(tmp_path)
    wait = _ord036_wait(tmp_path, waits, cfg, origin, wait_id="wait-paged")
    publish(tmp_path, "first page")
    publish(tmp_path, "second page")
    real_claim = WaitStore.claim_fulfillment
    pages = []
    with EventStore(tmp_path) as store:
        real_poll = store.poll

        def small_page(topic, **kwargs):
            kwargs["limit"] = 1
            page = real_poll(topic, **kwargs)
            pages.append(page)
            return page

        def fail_claim(self, wait_id, **kwargs):
            raise OSError("claim failed")

        monkeypatch.setattr(store, "poll", small_page)
        monkeypatch.setattr(WaitStore, "claim_fulfillment", fail_claim)
        assert wait_tick.tick_waits(tmp_path, store, waits=waits) == []
        assert len(pages) == 1 and pages[0]["has_more"]
        assert waits.get_cursor() == 0 and waits.load(wait.wait_id).status == "pending"
        assert waits.load(wait.wait_id).scan_cursor == origin
        monkeypatch.setattr(WaitStore, "claim_fulfillment", real_claim)
        result = wait_tick.tick_waits(tmp_path, store, waits=waits)
        assert [entry["wait_id"] for entry in result] == [wait.wait_id]
        assert waits.load(wait.wait_id).status == "fulfilled"
