"""Bounded adversarial development probes for the durable inbox candidate."""

import json
import os
import select
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest

from agentbus.errors import IdentityError
from agentbus.identity import (
    bootstrap_workspace_identity,
    enroll_identity,
    sign_event_envelope,
)
from agentbus.store import EventStore
from agentbus.task_backup import backup_paired_databases, recover_interrupted_restore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending


_WORKER = """
import json, os, sys, time
from pathlib import Path
from agentbus.task_inbox import TaskInbox
path, mode, worker = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
print("ready", flush=True)
assert sys.stdin.readline().strip() == "go"
before = len(os.listdir("/proc/self/fd"))
start = time.monotonic()
cpu_start = time.process_time()
done = 0
try:
    with TaskInbox(path) as inbox:
        if mode == "work":
            for i in range(100):
                claim = inbox.claim("codex", worker, lease_ms=30000)
                assert claim is not None
                # Use production sampling inside the acquired transaction.
                # An explicit pre-lock timestamp goes stale under contention.
                assert inbox.renew(claim, lease_ms=30000)
                if i % 10 == 0:
                    with TaskInbox(path):
                        pass
                assert inbox.complete(claim)
                done += 1
except BaseException as error:
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if frame.f_code.co_name == "_secure_sidecars" and "info" in frame.f_locals:
            info = frame.f_locals["info"]
            print(json.dumps({"sidecar": str(frame.f_locals["sidecar"]),
                              "mode": oct(info.st_mode), "nlink": info.st_nlink,
                              "inode": info.st_ino}), file=sys.stderr, flush=True)
        trace = trace.tb_next
    raise
after = len(os.listdir("/proc/self/fd"))
assert after == before, (before, after)
print(json.dumps({"done": done, "fd_delta": after-before,
                  "cpu_seconds": round(time.process_time()-cpu_start, 4),
                  "seconds": round(time.monotonic()-start, 4)}), flush=True)
"""


def _workers(path, mode, count):
    processes = []
    try:
        for worker in range(count):
            processes.append(subprocess.Popen(
                [sys.executable, "-c", _WORKER, str(path), mode, str(worker)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True,
            ))
        for process in processes:
            assert select.select([process.stdout], [], [], 30)[0], "worker not ready"
            assert process.stdout.readline().strip() == "ready"
        for process in processes:
            process.stdin.write("go\n")
            process.stdin.flush()
        # Twelve FULL-synchronous WAL writers measured 40-43s in isolation;
        # the old 45s limit also expired on unchanged base under suite load.
        # Use one work-phase budget, not a fresh timeout for every worker.
        deadline = time.monotonic() + (75 if mode == "work" else 45)
        results = []
        for process in processes:
            output, error = process.communicate(timeout=max(0, deadline - time.monotonic()))
            row = json.loads(output) if process.returncode == 0 else {}
            results.append({**row, "exit_code": process.returncode, "stderr": error})
        return results
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux fd accounting")
def test_twenty_synchronized_cold_start_trials(tmp_path):
    start = time.monotonic()
    failures = []
    for trial in range(20):
        path = tmp_path / str(trial) / ".agentbus" / "task_inbox.db"
        results = _workers(path, "cold", 16)
        assert len(results) == 16
        bad = [row for row in results if row["exit_code"] != 0]
        failures.extend(bad)
        print(json.dumps({"trial": trial, "exit_codes": [r["exit_code"] for r in results],
                          "errors": bad}), flush=True)
        assert all(row["fd_delta"] == 0 for row in results if row["exit_code"] == 0)
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    print(json.dumps({"cold_trials": 20, "processes": 320,
                      "child_errors": len(failures),
                      "seconds": round(time.monotonic()-start, 3)}))
    assert not failures, failures


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux fd accounting")
def test_twelve_workers_claim_renew_complete_and_reopen(tmp_path):
    start = time.monotonic()
    path = tmp_path / ".agentbus" / "task_inbox.db"
    with TaskInbox(path) as inbox:
        for event_id in range(1, 1201):
            inbox.enqueue(event_id, "codex", {"event": event_id})
    seeded_seconds = time.monotonic() - start
    results = _workers(path, "work", 12)
    bad = [row for row in results if row["exit_code"] != 0]
    assert not bad, bad
    assert sum(row["done"] for row in results) == 1200
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute(
            "SELECT status,count(*) FROM task_inbox GROUP BY status"
        ).fetchall()[0][:] == ("DONE", 1200)
        assert inbox._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    print(json.dumps({"workers": 12, "completed": 1200, "nested_reopens": 120,
                      "seed_seconds": round(seeded_seconds, 4),
                      "total_worker_cpu_seconds": round(sum(row["cpu_seconds"] for row in results), 4),
                      "max_worker_seconds": max(row["seconds"] for row in results),
                      "fd_deltas": [row["fd_delta"] for row in results]}))


@pytest.mark.skipif(os.name != "posix", reason="POSIX SQLite record locks")
def test_actual_sqlite_locks_survive_security_checks_and_nested_open(tmp_path):
    path = tmp_path / ".agentbus" / "task_inbox.db"
    probe = """
import errno, fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
try:
    fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 1, int(sys.argv[2]))
except OSError as exc:
    if exc.errno in (errno.EACCES, errno.EAGAIN):
        sys.exit(73)
    raise
sys.exit(0)
"""

    def assert_locked():
        for target, offset in ((path, 0x40000002), (Path(str(path) + "-shm"), 120)):
            result = subprocess.run(
                [sys.executable, "-c", probe, str(target), str(offset)],
                capture_output=True, text=True, timeout=10,
            )
            assert result.returncode == 73, (target.name, result.returncode, result.stderr)

    with TaskInbox(path) as inbox:
        inbox.enqueue(1, "codex", {})
        inbox._conn.execute("BEGIN IMMEDIATE")
        try:
            assert_locked()
            TaskInbox._secure_sidecars(path)
            assert_locked()
            with TaskInbox(path):
                assert_locked()
            assert_locked()
        finally:
            inbox._conn.rollback()
    print("SQLite main-db shared and shm write locks retained at all four checkpoints")


def _publish(store, recipient, summary):
    return store.publish(
        topic="okf/handoff", producer_id="agy", schema_version="1.0",
        payload={"from": "agy", "to": recipient, "summary": summary},
        skip_rbac=True, skip_intercept=True,
    )[0].event_id


def _complete(path, recipient):
    with TaskInbox(path) as inbox:
        claim = inbox.claim(recipient, "worker")
        assert claim is not None
        assert inbox.complete(claim, now_ms=int(time.time() * 1000))
        return claim.event_id


def _outbox_workspace(workspace):
    bootstrap_workspace_identity(workspace)
    enroll_identity(workspace, "agy", capabilities=("message",), topics=("okf/handoff",))


def test_paused_stream_never_leapfrogs_and_rotates(tmp_path):
    _outbox_workspace(tmp_path)
    path = tmp_path / ".agentbus" / "task_inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        first = _publish(store, "codex", "first")
        second = _publish(store, "codex", "paused second")
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        third = _publish(store, "codex", "must follow second")
        for _ in range(4):
            assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 0
        assert [tuple(row) for row in store._conn.execute(
            "SELECT event_id,state FROM inbox_outbox ORDER BY event_id"
        )] == [(first, "DELIVERED"), (second, "PENDING"), (third, "PENDING")]
        assert _complete(path, "codex") == first
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        assert _complete(path, "codex") == second
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 1
        assert _complete(path, "codex") == third
        for recipient in ("codex", "factory"):
            _publish(store, recipient, "fill")
            _publish(store, recipient, "pause")
        assert route_pending(store._conn, path, workspace=tmp_path, high_water_mark=1) == 2
        assert _complete(path, "factory")
        delivered = [route_pending(store._conn, path, workspace=tmp_path,
                                   high_water_mark=1, limit=1) for _ in range(2)]
        assert sum(delivered) == 1
        assert _complete(path, "factory")
    print("No per-recipient leapfrogging; freed paused peer resumed within two pages")


@pytest.mark.parametrize("page_size", [1, 100])
def test_freed_paused_stream_is_not_starved_by_fresh_stream(tmp_path, page_size):
    _outbox_workspace(tmp_path)
    path = tmp_path / ".agentbus" / "task_inbox.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        first = [_publish(store, "codex", f"fill {i}") for i in range(page_size)]
        paused = _publish(store, "codex", "paused")

        def route():
            options = {"limit": 1, "high_water_mark": 1} if page_size == 1 else {}
            return route_pending(store._conn, path, workspace=tmp_path, **options)

        assert route() == page_size
        assert route() == 0
        assert [_complete(path, "codex") for _ in range(page_size)] == first
        deliveries = []
        for page in range(12):
            fresh = [_publish(store, "factory", f"fresh {page}-{i}")
                     for i in range(page_size)]
            assert route() == page_size
            deliveries.append(store._conn.execute(
                "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient='codex'",
                (paused,),
            ).fetchone()[0])
            if deliveries[-1] == "DELIVERED":
                break
            assert [_complete(path, "factory") for _ in range(page_size)] == fresh
        print(json.dumps({"page_size": page_size,
                          "freed_paused_stream_states": deliveries}))
        assert "DELIVERED" in deliveries, "freed stream starved behind 12 fresh pages"


_CRASH_RESTORE = """
import os, sys
from pathlib import Path
from agentbus import task_backup as tb
workspace, phase = Path(sys.argv[1]), sys.argv[2]
write = tb._write_restore_journal
replace = tb.os.replace
def crash_write(state, journal):
    write(state, journal)
    if journal["state"] == phase:
        os._exit(91)
def crash_replace(source, target):
    replace(source, target)
    if phase == "AFTER_FIRST_SWAP" and str(source).endswith(".events.db.staged_rst"):
        os._exit(91)
    if phase == "AFTER_BOTH_SWAPS" and str(source).endswith(".task_inbox.db.staged_rst"):
        os._exit(91)
tb._write_restore_journal = crash_write
tb.os.replace = crash_replace
tb.restore_paired_databases(workspace, workspace/".agentbus"/"task_inbox.db",
                           workspace/"backup", actor="operator",
                           reason="chaos crash", keep_previous=True)
raise AssertionError("crash point was not reached")
"""


@pytest.mark.parametrize("phase", [
    "INITIALIZED", "ROLLBACK_STAGING", "ROLLBACK_DURABLE", "RESTORE_STAGED",
    "SWAPPING", "AFTER_FIRST_SWAP", "AFTER_BOTH_SWAPS", "SWAPPED", "CLEANUP",
])
def test_restore_process_death_preserves_pair_ids_and_signed_replay_guard(tmp_path, phase):
    _outbox_workspace(tmp_path)
    path = tmp_path / ".agentbus" / "task_inbox.db"
    events = tmp_path / ".agentbus" / "events.db"
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        _publish(store, "codex", "snapshot")
        with TaskInbox(path) as inbox:
            inbox.enqueue(1, "codex", {"snapshot": True})
        backup_paired_databases(events, path, tmp_path / "backup")
        live_only = _publish(store, "codex", "retained live-only event")
        payload = {"from": "agy", "to": "codex", "summary": "post-snapshot signed"}
        envelope = sign_event_envelope(
            tmp_path, topic="okf/handoff", producer_id="agy",
            schema_version="1.0", payload=payload,
        )
        signed_event = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload=payload, identity_envelope=envelope,
            skip_rbac=True, skip_intercept=True,
        )[0]
        event_high = signed_event.event_id
        nonces = [tuple(row) for row in store._conn.execute(
            "SELECT key_id,nonce,timestamp,event_id FROM identity_nonces ORDER BY key_id,nonce"
        )]
        high_water = [tuple(row) for row in store._conn.execute(
            "SELECT key_id,max_timestamp FROM identity_key_high_water ORDER BY key_id"
        )]
        assert nonces and high_water
        # Sequence preservation must not depend on MAX(event_id) of surviving rows.
        store._conn.execute("DELETE FROM events WHERE event_id=?", (event_high,))
        store._conn.commit()
    with TaskInbox(path) as inbox:
        task_high = inbox.enqueue(event_high, "codex", {"live": True})
    result = subprocess.run(
        [sys.executable, "-c", _CRASH_RESTORE, str(tmp_path), phase],
        capture_output=True, text=True, timeout=20,
    )
    assert result.returncode == 91, (result.returncode, result.stdout, result.stderr)
    state = tmp_path / ".agentbus"
    journal = json.loads((state / "restore_journal.json").read_text())
    rollback = state / ".rollback"
    before = {p.name: p.read_bytes() for p in rollback.iterdir()} if rollback.exists() else {}
    assert set(before) == (set() if phase in ("INITIALIZED", "ROLLBACK_STAGING")
                           else {"events.db", "inbox.db"})
    # Exercise automatic startup recovery through both real entry points.
    if phase in ("ROLLBACK_STAGING", "RESTORE_STAGED", "AFTER_FIRST_SWAP", "SWAPPED"):
        with TaskInbox(path):
            pass
    else:
        with closing(EventStore(tmp_path, auto_prune=False)):
            pass
    assert not (state / "restore_journal.json").exists()
    assert recover_interrupted_restore(tmp_path, path) is False
    if before:
        assert {p.name: p.read_bytes() for p in rollback.iterdir()} == before
    forward = phase in ("AFTER_BOTH_SWAPS", "SWAPPED", "CLEANUP")
    with TaskInbox(path) as inbox:
        assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == (1 if forward else 2)
        assert inbox._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert inbox.enqueue(event_high + 1, "codex", {"after": True}) > task_high
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        assert bool(store._conn.execute(
            "SELECT 1 FROM events WHERE event_id=?", (live_only,)
        ).fetchone()) is not forward
        assert [tuple(row) for row in store._conn.execute(
            "SELECT key_id,nonce,timestamp,event_id FROM identity_nonces ORDER BY key_id,nonce"
        )] == nonces
        assert [tuple(row) for row in store._conn.execute(
            "SELECT key_id,max_timestamp FROM identity_key_high_water ORDER BY key_id"
        )] == high_water
        assert store._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        with pytest.raises(IdentityError, match="identity_nonce_replay"):
            store.publish(
                topic="okf/handoff", producer_id="agy", schema_version="1.0",
                payload=payload, identity_envelope=envelope,
                skip_rbac=True, skip_intercept=True,
            )
        assert _publish(store, "codex", "after restore") > event_high
    print(json.dumps({"crash": phase, "journal": journal["state"], "forward": forward,
                      "rollback_byte_identical": bool(before),
                      "nonce_replay_rejected": True, "id_high_water_preserved": True}))
