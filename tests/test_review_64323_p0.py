"""Event 64323 P0 blocker regressions: ordinals 24, 38, 42 and 55.

Authority: agy-candidate-2059b5f-coderabbit-105-triage-20261125.md.
Development evidence only; no release or QA certification claims.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from agentbus import task_inbox
from agentbus import wake_mailbox
from agentbus.leases import LeaseStore, normalize_resource
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.wake_mailbox import enqueue_wake, read_mailbox
from test_durable_wakes import publish, setup


@pytest.fixture(scope="module")
def go_worker_binary():
    root = Path(__file__).resolve().parents[1]
    binary = root / "go-core/bin/agentbus-go-worker"
    go = os.environ.get("AGENTBUS_TEST_GO", "go")
    if not shutil.which(go):
        if os.environ.get("AGENTBUS_REQUIRE_GO_WORKER") == "1":
            pytest.fail("Go toolchain required for durable wake integration tests")
        pytest.skip("Go toolchain unavailable, as for existing worker integration tests")
    subprocess.run(
        [go, "build", "-o", str(binary), "./cmd/agentbus-go-worker"],
        cwd=root / "go-core", check=True, capture_output=True, text=True, timeout=120,
    )
    return binary


def _lease_row(db_path, resource):
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT * FROM leases WHERE resource=?", (resource,)).fetchone()
        except sqlite3.OperationalError:
            return None  # The Go worker creates the table at startup.
        return dict(row) if row is not None else None


def _python_lock_cli(workspace, *args):
    env = {k: v for k, v in os.environ.items() if k not in ("AGENTBUS_WORKSPACE", "PYTHONPATH")}
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    return subprocess.run(
        [sys.executable, "-c", "from agentbus.cli import main; main()", *args],
        capture_output=True, text=True, timeout=60, env=env,
    )


@pytest.mark.parametrize("separator", ["slash", "backslash"])
def test_ord_024_advisory_methods_reject_go_wake_lock_namespace(tmp_path, separator):
    if separator == "slash":
        resource = str(tmp_path / ".agentbus/wake-locks/okf/handoff/17/hermes")
    else:
        # Windows spelling inside the workspace; on POSIX the backslashes stay
        # in one path component, so only the namespace guard can reject it.
        resource = os.path.join(str(tmp_path), r".agentbus\wake-locks\okf\handoff\17\hermes")
    store = LeaseStore(tmp_path)
    try:
        # An expired Go takeover tombstone at the exact normalized key: renew
        # would extend it and release would delete it if either reached SQL.
        stored = normalize_resource(tmp_path, resource)
        expired = "2000-01-01T00:00:00Z"
        store._conn.execute(
            "INSERT INTO leases (lease_id, resource, owner_id, acquired_at, expires_at) "
            "VALUES (?,?,?,?,?)",
            ("go-lease", stored, "a", expired, expired),
        )
        store._conn.commit()

        def snapshot():
            return [tuple(row) for row in store._conn.execute(
                "SELECT * FROM leases ORDER BY lease_id")]

        before = snapshot()
        with pytest.raises(ValueError, match="wake-locks"):
            store.lock_acquire(resource, "tester", 60)
        with pytest.raises(ValueError, match="wake-locks"):
            store.lock_renew(resource, "go-lease", "a", 60)
        with pytest.raises(ValueError, match="wake-locks"):
            store.lock_release(resource, "go-lease", "a")
        with pytest.raises(ValueError, match="wake-locks"):
            store.lock_status(resource)
        assert snapshot() == before
        assert before[0][1] == stored and before[0][4] == expired
    finally:
        store.close()


@pytest.mark.parametrize("style", ["posix", "windows"])
def test_ord_024_expiry_purge_preserves_go_rows_purges_ordinary(tmp_path, style):
    store = LeaseStore(tmp_path)
    try:
        if style == "posix":
            go_resource = str(tmp_path / ".agentbus/wake-locks/okf/handoff/17/hermes")
        else:
            # Rows persisted by a Windows Go worker carry backslash separators.
            go_resource = str(tmp_path) + "\\.agentbus\\wake-locks\\okf\\handoff\\17\\hermes"
        ordinary = str(tmp_path / "ordinary.txt")
        expired = "2000-01-01T00:00:00Z"
        for lease_id, resource in (("go-lease", go_resource), ("ordinary-lease", ordinary)):
            store._conn.execute(
                "INSERT INTO leases (lease_id, resource, owner_id, acquired_at, expires_at) "
                "VALUES (?,?,?,?,?)",
                (lease_id, resource, "worker", expired, expired),
            )
        store._conn.commit()
        # Every advisory entry point purges expired rows as a side effect.
        assert store.lock_status(str(tmp_path / "probe.txt"))["locked"] is False
        rows = {
            row["lease_id"]: dict(row)
            for row in store._conn.execute("SELECT * FROM leases")
        }
        assert set(rows) == {"go-lease"}
        assert rows["go-lease"]["expires_at"] == expired
    finally:
        store.close()


@pytest.mark.skipif(os.name == "nt", reason="POSIX shell fixture")
def test_ord_024_python_cli_ops_leave_go_fence_and_takeover_stays_blocked(tmp_path, go_worker_binary):
    setup(tmp_path)  # Runner/worker configuration parity for the shared workspace.
    eid = publish(tmp_path, "python cleanup must not erase the Go fence")
    barrier = tmp_path / "release-exec"
    db_path = tmp_path / ".agentbus/events.db"
    resource = str(tmp_path / ".agentbus/wake-locks/okf/handoff" / str(eid) / "hermes")
    progress = (
        tmp_path / ".agentbus/wake-dispatch"
        / hashlib.sha256(b"a").hexdigest() / f"{eid:020d}.json"
    )
    worker_yaml = tmp_path / ".agentbus/worker.yaml"
    config = yaml.safe_load(worker_yaml.read_text())
    config["worker_id"] = "a"
    config["on_task"] = [{"exec": {"command": [
        "/bin/sh", "-c",
        'while [ ! -f "$1" ]; do sleep 0.05; done; echo run >> "$2"',
        "sh", str(barrier), str(tmp_path / "effects"),
    ]}}]
    worker_yaml.write_text(yaml.safe_dump(config))
    owner = subprocess.Popen(
        [str(go_worker_binary), "-workspace", str(tmp_path), "-cmd", "once"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 30
        expired_row = None
        while time.monotonic() < deadline:
            inflight = ""
            try:
                receipt = json.loads(progress.read_text())
                # A pending claim has not started its exec and is recoverable;
                # only a started claim is the protected in-flight state.
                if not receipt.get("claim_pending", False):
                    inflight = receipt.get("in_flight", "")
            except (OSError, json.JSONDecodeError):
                pass
            row = _lease_row(db_path, resource)
            if inflight and row:
                with closing(sqlite3.connect(db_path)) as conn:
                    conn.execute("UPDATE leases SET expires_at='2000-01-01T00:00:00Z'")
                    conn.commit()
                expired_row = _lease_row(db_path, resource)
                break
            time.sleep(0.05)
        assert expired_row is not None, "Go worker never held an in-flight exec lease"

        other = str(tmp_path / "unrelated.txt")
        status = _python_lock_cli(
            tmp_path, "lock", "status", "--workspace", str(tmp_path), "--resource", other)
        assert status.returncode == 0, status.stderr
        acquired = _python_lock_cli(
            tmp_path, "lock", "acquire", "--workspace", str(tmp_path), "--resource", other,
            "--owner-id", "tester", "--ttl-seconds", "300")
        assert acquired.returncode == 0, acquired.stderr
        lease_id = json.loads(acquired.stdout)["lease_id"]
        renewed = _python_lock_cli(
            tmp_path, "lock", "renew", "--workspace", str(tmp_path), "--resource", other,
            "--owner-id", "tester", "--lease-id", lease_id, "--ttl-seconds", "300")
        assert renewed.returncode == 0, renewed.stderr
        released = _python_lock_cli(
            tmp_path, "lock", "release", "--workspace", str(tmp_path), "--resource", other,
            "--owner-id", "tester", "--lease-id", lease_id)
        assert released.returncode == 0, released.stderr
        rejected = _python_lock_cli(
            tmp_path, "lock", "status", "--workspace", str(tmp_path), "--resource", resource)
        assert rejected.returncode != 0
        assert "wake-locks" in rejected.stderr + rejected.stdout

        after = _lease_row(db_path, resource)
        assert {key: after[key] for key in expired_row} == expired_row

        config["worker_id"] = "b"
        config["cursor_path"] = ".agentbus/b.cursor"
        config["state_path"] = ".agentbus/b.state.json"
        config["on_task"] = [{"exec": {"command": [
            "/bin/sh", "-c", 'echo run-b >> "$1"', "sh", str(tmp_path / "effects"),
        ]}}]
        worker_yaml.write_text(yaml.safe_dump(config))
        rival = subprocess.run(
            [str(go_worker_binary), "-workspace", str(tmp_path), "-cmd", "once"],
            capture_output=True, text=True, timeout=60,
        )
        assert rival.returncode != 0
        assert "takeover refused" in rival.stderr + rival.stdout
    finally:
        barrier.write_text("go")
        try:
            out, err = owner.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            os.killpg(owner.pid, signal.SIGKILL)
            owner.communicate()
            raise
    assert owner.returncode == 0, err
    assert (tmp_path / "effects").read_text() == "run\n"


def _publish_sla_event(tmp_path, store):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    install_capture(store._conn, [("codex", "agy")])
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": "codex", "summary": "work"},
        skip_rbac=True, skip_intercept=True,
    )[0]


def _instrument_source_race(tmp_path, monkeypatch, store, event, *, clear):
    """Route one task, then drive a deterministic reply/crossing race.

    The wrapped source connection commits the concurrent SLA clear (when
    requested) and crosses the stale deadline exactly after the first real
    inbox_outbox_destinations read, before the claim refreshes its clock.
    """
    from agentbus.task_outbox import route_pending

    path = tmp_path / "inbox.db"
    assert route_pending(store._conn, path, workspace=tmp_path) == 1
    store._conn.execute(
        "UPDATE events SET sla_cleared=0, sla_deadline='1970-01-01T00:16:41Z' WHERE event_id=?",
        (event.event_id,),
    )
    store._conn.commit()
    clock = [1000.0]
    monkeypatch.setattr(task_inbox.time, "time", lambda: clock[0])
    reads = []
    real_connect = sqlite3.connect

    class SourceRead:
        def __init__(self, conn):
            object.__setattr__(self, "conn", conn)

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def __setattr__(self, name, value):
            setattr(self.conn, name, value)

        def execute(self, sql, *args):
            cursor = self.conn.execute(sql, *args)
            if "FROM inbox_outbox_destinations d" not in sql:
                return cursor

            class Lookup:
                def fetchone(self):
                    result = cursor.fetchone()
                    reads.append(result)
                    if len(reads) == 1:
                        if clear:
                            store._conn.execute(
                                "UPDATE events SET sla_cleared=1 WHERE event_id=?",
                                (event.event_id,),
                            )
                            store._conn.commit()
                        clock[0] = 1002.0
                    return result

            return Lookup()

    monkeypatch.setattr(
        task_inbox.sqlite3, "connect", lambda *a, **kw: SourceRead(real_connect(*a, **kw))
    )
    return path, reads


@pytest.mark.parametrize("cleared", [True, False])
def test_ord_038_claim_rereads_source_sla_after_clock_crossing(tmp_path, monkeypatch, cleared):
    with EventStore(tmp_path, auto_prune=False) as store:
        event = _publish_sla_event(tmp_path, store)
        path, reads = _instrument_source_race(tmp_path, monkeypatch, store, event, clear=cleared)
        with TaskInbox(path, workspace=tmp_path) as inbox:
            claim = inbox.claim("codex", "worker")
            if cleared:
                # The reply cleared the SLA before the refreshed clock crossed
                # the stale deadline, so the task must survive.
                assert claim is not None
                assert inbox.task_details(1)["status"] == "CLAIMED"
            else:
                # Product expiry is held, so an uncleared source deadline is
                # observed but cannot cancel a task or claim.
                assert claim is not None
                assert inbox.task_details(1)["status"] == "CLAIMED"
            assert len(reads) == 2


def test_ord_038_envelope_expiry_still_cancels_without_source_reread(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {"expires_at_ms": 1_001_500})
        clock = [1000.0]
        monkeypatch.setattr(task_inbox.time, "time", lambda: clock[0])
        reads = []
        real_expiry = inbox._source_expiry

        def spy(*args, **kwargs):
            reads.append(1)
            clock[0] = 1002.0
            return real_expiry(*args, **kwargs)

        monkeypatch.setattr(inbox, "_source_expiry", spy)
        assert inbox.claim("codex", "worker") is None
        assert inbox.task_details(1)["status"] == "CANCELLED"
        assert len(reads) == 1


def test_ord_038_explicit_now_ms_keeps_single_source_read(tmp_path, monkeypatch):
    with TaskInbox(tmp_path / "inbox.db") as inbox:
        inbox.enqueue(1, "codex", {})
        reads = []

        def spy(*args, **kwargs):
            reads.append(1)
            return False, 2_440_587.5 + 1001 / 86_400

        monkeypatch.setattr(inbox, "_source_expiry", spy)
        claim = inbox.claim("codex", "worker", now_ms=1_002_000)
        assert claim is not None
        assert inbox.task_details(1)["status"] == "CLAIMED"
        assert len(reads) == 1


def _interrupted_artifact_turn(tmp_path, cfg, monkeypatch, eid):
    from agentbus.runner import loop
    from agentbus.runner.types import TurnResult

    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})

    class Adapter:
        def start_turn(self, wake, **kwargs):
            assert [a["name"] for a in wake.payload["artifacts"]] == [
                "second.diff", "first.txt",
            ]
            return TurnResult(summary="recorded", suppress_ack=True)

    def interrupted(*args, **kwargs):
        raise OSError("post-turn accounting interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
        patch.setattr(loop.ChainBudget, "record", interrupted)
        with pytest.raises(OSError, match="accounting interrupted"):
            loop.run_once(tmp_path, cfg)
    checkpoint = tmp_path / ".agentbus/runs" / cfg.runner_id / str(eid) / "turn.json"
    saved = json.loads(checkpoint.read_text())
    assert [a["name"] for a in saved["wake"]["payload"]["artifacts"]] == [
        "second.diff", "first.txt",
    ]
    # The checkpoint binds the runner's observation of the verified signed event.
    assert saved["wake"]["identity_verified"] is True
    assert saved["wake"]["raw"]["event"]["identity_envelope"]["signed"]["producer_id"] == "agy"
    return checkpoint


def _publish_artifact_event(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    # EventStore only auto-signs once a workspace identity is configured and
    # the producer is enrolled; without this the fixture is legacy unsigned.
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path) as store:
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={
                "from": "agy", "to": "hermes", "summary": "artifact task",
                "artifacts": [
                    {"type": "git_diff", "name": "second.diff", "content": "diff-b"},
                    {"type": "file_content", "name": "first.txt", "content": "body-a"},
                ],
            },
        )
        row = store._conn.execute(
            "SELECT identity_envelope, verification_status FROM events WHERE event_id=?",
            (event.event_id,),
        ).fetchone()
    assert event.identity_envelope is not None
    assert event.verification_status == "verified"
    signed_digests = {
        d["name"]: d["sha256"] for d in event.identity_envelope["signed"]["artifact_digests"]
    }
    assert signed_digests == {
        "second.diff": hashlib.sha256(b"diff-b").hexdigest(),
        "first.txt": hashlib.sha256(b"body-a").hexdigest(),
    }
    assert row[0] is not None and json.loads(row[0]) == event.identity_envelope
    assert row[1] == "verified"
    return event.event_id


def _snapshot_and_restore(tmp_path, monkeypatch):
    from agentbus import task_backup

    with EventStore(tmp_path) as store:
        with TaskInbox(tmp_path / "inbox.db"):
            pass
        snapshot = task_backup.backup_paired_databases(
            store.db_path, tmp_path / "inbox.db", tmp_path / "snapshot")
    task_backup.restore_paired_databases(
        tmp_path, tmp_path / "inbox.db", snapshot, actor="op", reason="artifact restore")


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_ord_042_restore_reconciles_artifact_bearing_checkpoint(tmp_path, monkeypatch):
    from agentbus.runner import loop

    cfg = setup(tmp_path)
    eid = _publish_artifact_event(tmp_path)
    checkpoint = _interrupted_artifact_turn(tmp_path, cfg, monkeypatch, eid)
    original = checkpoint.read_bytes()
    _snapshot_and_restore(tmp_path, monkeypatch)
    assert checkpoint.read_bytes() == original
    calls = []
    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: calls.append(True))
    assert loop.run_once(tmp_path, cfg)[0]["event_id"] == eid
    assert calls == []
    assert eid in loop.load_done_ids(loop._done_path(tmp_path, cfg))


@pytest.mark.skipif(os.name == "nt", reason="Windows paired restore remains disabled")
def test_ord_042_changed_artifact_evidence_stays_rejected(tmp_path, monkeypatch):
    from agentbus.runner import loop
    from agentbus.runner.types import TurnResult

    cfg = setup(tmp_path)
    eid = _publish_artifact_event(tmp_path)
    checkpoint = _interrupted_artifact_turn(tmp_path, cfg, monkeypatch, eid)
    original = checkpoint.read_bytes()
    with EventStore(tmp_path) as store:
        store._conn.execute(
            "UPDATE artifacts SET content_blob='tampered' WHERE event_id=? AND name='first.txt'",
            (eid,),
        )
        store._conn.commit()
    _snapshot_and_restore(tmp_path, monkeypatch)
    assert not checkpoint.exists()
    archived = list((tmp_path / ".agentbus/quarantine").glob("runner-checkpoints-*/*/turn.json"))
    assert [p.read_bytes() for p in archived] == [original], (
        "changed evidence must stay quarantined unaltered, not vanish")
    calls = []

    def replaying(*args, **kwargs):
        calls.append(True)

        class Adapter:
            def start_turn(self, wake, **kwargs):
                return TurnResult(summary="replayed", suppress_ack=True)

        return Adapter()

    monkeypatch.setattr(loop, "get_adapter", replaying)
    assert loop.run_once(tmp_path, cfg)[0]["event_id"] == eid
    assert calls == [True]


_STALE_READER = r"""
import os, sys, time
from pathlib import Path

import agentbus.wake_mailbox as wm

mailbox, ready, release = map(Path, sys.argv[1:4])


def pause():
    ready.write_text("ready")
    deadline = time.monotonic() + 30
    while not release.exists():
        if time.monotonic() > deadline:
            raise SystemExit("release signal timeout")
        time.sleep(0.01)


if hasattr(wm, "_acquire_quarantine_lock"):
    real_acquire = wm._acquire_quarantine_lock

    def wrapped(path):
        pause()
        fd = real_acquire(path)
        # Directory state observed by the locked reread that follows.
        listing = sorted(os.listdir(str(path) + ".d"))
        print("locked:" + ",".join(listing))
        return fd

    wm._acquire_quarantine_lock = wrapped
else:
    real_replace = os.replace

    def wrapped_replace(src, dst):
        pause()
        return real_replace(src, dst)

    os.replace = wrapped_replace

records = wm.read_mailbox(mailbox)
print(len(records))
"""


def _corrupt_mailbox(tmp_path):
    mailbox = tmp_path / "WAKE.json"
    directory = tmp_path / "WAKE.json.d"
    directory.mkdir()
    corrupt = b"corrupt-not-json"
    entry = directory / f"{42:020d}.json"
    entry.write_bytes(corrupt)
    digest = hashlib.sha256(corrupt).hexdigest()
    destination = directory / f"{entry.name}.corrupt-{digest}"
    return mailbox, directory, entry, destination, corrupt


def _start_stale_reader(tmp_path, mailbox):
    """Start a reader that has read and rejected the entry, paused before the lock."""
    ready, release = tmp_path / "reader-ready", tmp_path / "reader-release"
    env = {k: v for k, v in os.environ.items() if k not in ("AGENTBUS_WORKSPACE", "PYTHONPATH")}
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    reader = subprocess.Popen(
        [sys.executable, "-c", _STALE_READER, str(mailbox), str(ready), str(release)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
    )
    try:
        deadline = time.monotonic() + 30
        while not ready.exists():
            if reader.poll() is not None:
                out, err = reader.communicate()
                raise AssertionError(f"reader exited early: {out} {err}")
            if time.monotonic() > deadline:
                raise AssertionError("reader never reached its quarantine decision")
            time.sleep(0.01)
    except BaseException:
        release.write_text("go")
        if reader.poll() is None:
            reader.kill()
        reader.communicate()
        raise
    return reader, release


def test_ord_055_locked_reread_never_quarantines_fresh_replacement(tmp_path):
    mailbox, directory, entry, destination, corrupt = _corrupt_mailbox(tmp_path)
    reader, release = _start_stale_reader(tmp_path, mailbox)
    try:
        # A peer runner quarantines the same corrupt bytes first.
        assert read_mailbox(mailbox) == []
        assert destination.read_bytes() == corrupt
        # A producer publishes a fresh valid wake at the freed slot.
        enqueue_wake(mailbox, {"event_id": 42})
        assert json.loads(entry.read_text())["event_id"] == 42
        release.write_text("go")
        out, err = reader.communicate(timeout=30)
        assert reader.returncode == 0, err
    finally:
        release.write_text("go")
        if reader.poll() is None:
            reader.kill()
            reader.communicate()
    # The stale reader must not have moved the fresh bytes under the
    # corruption name, and the peer's quarantine evidence stays intact.
    assert destination.read_bytes() == corrupt
    assert [p for p in directory.iterdir() if ".corrupt-" in p.name] == [destination]
    assert [r["event_id"] for r in read_mailbox(mailbox)] == [42]
    # The serializing mutex is stable and lives outside the .d directory.
    assert (tmp_path / "WAKE.json.quarantine.lock").exists()


def test_ord_055_entry_vanishing_before_locked_reread_is_tolerated(tmp_path):
    mailbox, directory, entry, destination, corrupt = _corrupt_mailbox(tmp_path)
    reader, release = _start_stale_reader(tmp_path, mailbox)
    try:
        # The paused reader already read and rejected the corrupt bytes. A peer
        # quarantines them before its locked reread, and no producer republishes.
        assert read_mailbox(mailbox) == []
        assert not entry.exists()
        assert destination.read_bytes() == corrupt
        release.write_text("go")
        out, err = reader.communicate(timeout=30)
    finally:
        release.write_text("go")
        if reader.poll() is None:
            reader.kill()
            reader.communicate()
    assert reader.returncode == 0, err
    # Under the lock the entry was already gone, so the reread hit
    # FileNotFoundError; the reader returned cleanly with no records.
    assert out.splitlines() == [f"locked:{destination.name}", "0"]
    assert sorted(p.name for p in directory.iterdir()) == [destination.name]
    assert destination.read_bytes() == corrupt
    # Retained evidence still re-validates against its digest name.
    assert read_mailbox(mailbox) == []


def test_ord_055_peer_reader_blocks_on_quarantine_lock(tmp_path, monkeypatch):
    mailbox = tmp_path / "WAKE.json"
    directory = tmp_path / "WAKE.json.d"
    directory.mkdir()
    (directory / f"{3:020d}.json").write_bytes(b"junk")
    fd = wake_mailbox._acquire_quarantine_lock(mailbox)
    finished = threading.Event()
    attempted = threading.Event()
    acquire = wake_mailbox._acquire_quarantine_lock

    def signal_attempt(path):
        attempted.set()
        return acquire(path)

    monkeypatch.setattr(wake_mailbox, "_acquire_quarantine_lock", signal_attempt)
    outcome = {}

    def peer():
        try:
            outcome["records"] = read_mailbox(mailbox)
        finally:
            finished.set()

    thread = threading.Thread(target=peer)
    thread.start()
    try:
        assert attempted.wait(10), "peer did not attempt the mailbox lock"
        assert not finished.wait(0.5), "peer quarantine proceeded without the mailbox lock"
    finally:
        wake_mailbox._release_quarantine_lock(fd)
    thread.join(timeout=10)
    assert finished.is_set()
    assert outcome["records"] == []
    digest = hashlib.sha256(b"junk").hexdigest()
    assert (directory / f"{3:020d}.json.corrupt-{digest}").read_bytes() == b"junk"


def test_ord_055_entry_vanishing_between_listing_and_read_is_tolerated(tmp_path, monkeypatch):
    mailbox = tmp_path / "WAKE.json"
    enqueue_wake(mailbox, {"event_id": 7})
    ghost = tmp_path / "WAKE.json.d" / f"{9:020d}.json"
    real_iterdir = Path.iterdir

    def wrapped(self):
        entries = real_iterdir(self)
        if self == tmp_path / "WAKE.json.d":
            return [*entries, ghost]
        return entries

    monkeypatch.setattr(Path, "iterdir", wrapped)
    assert [r["event_id"] for r in read_mailbox(mailbox)] == [7]
