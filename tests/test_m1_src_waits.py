"""Focused development regressions for src findings 6, 7, 10 and 12."""

import json
import os
import stat
from contextlib import contextmanager

import pytest

from agentbus.runner import loop
from agentbus.runner.types import TurnResult
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.runner.wait_tick import (
    deliver_resume_intake,
    register_wait_from_await_drop,
    tick_waits,
)
from agentbus.store import EventStore
from agentbus.wake_mailbox import enqueue_wake
from test_durable_wakes import publish, setup


def create_wait(waits, wait_id, **kwargs):
    return waits.create(
        runner_id="durable-test", producer_id="hermes", chain_key="100",
        origin_event_id=100, predicate=WaitPredicate(from_any=["factory"]),
        wait_id=wait_id, **kwargs,
    )


@pytest.mark.skipif(os.name == "nt", reason="POSIX file and directory fsync contract")
@pytest.mark.parametrize("barrier", ["file", "directory"])
def test_runner_registration_retries_durability_before_ack_done(tmp_path, monkeypatch, barrier):
    cfg = setup(tmp_path)
    eid = publish(tmp_path, "suspend once")
    enqueue_wake(tmp_path / ".agentbus/WAKE.hermes.json", {"event_id": eid})
    turns = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            turns.append(wake.event_id)
            return TurnResult(status="suspended", summary="await factory", detail={
                "await": {"predicate": {"from_any": ["factory"]}},
            })

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    waits = WaitStore(tmp_path)
    original = os.fsync
    failed = []
    observed = []
    armed = [True]
    registering = [False]
    register = loop.register_wait_from_await_drop

    def registration(*args, **kwargs):
        registering[0] = True
        try:
            return register(*args, **kwargs)
        finally:
            registering[0] = False

    monkeypatch.setattr(loop, "register_wait_from_await_drop", registration)

    def fsync(fd):
        if not registering[0]:
            return original(fd)
        info = os.fstat(fd)
        kind = None
        if stat.S_ISREG(info.st_mode):
            kind = "file"
        elif stat.S_ISDIR(info.st_mode):
            directory = waits.waits_dir.stat()
            if (info.st_dev, info.st_ino) == (directory.st_dev, directory.st_ino):
                kind = "directory"
        if kind:
            observed.append(kind)
        if kind == barrier and armed[0]:
            failed.append(kind)
            raise OSError("registration durability uncertain")
        original(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    for attempt in range(2):
        assert not any(r.get("status") == "suspended" for r in loop.run_once(tmp_path, cfg))
        assert len(failed) == attempt + 1
        assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == set()
        with EventStore(tmp_path) as store:
            assert store._conn.execute(
                "SELECT count(*) FROM events WHERE idempotency_key=?",
                (f"suspend-ack:{cfg.runner_id}:{eid}",),
            ).fetchone()[0] == 0
    existing_ids = [w.wait_id for w in waits.list_waits(status=None)]
    armed[0] = False
    observed.clear()
    result = next(r for r in loop.run_once(tmp_path, cfg) if r.get("status") == "suspended")
    assert {"file", "directory"} <= set(observed)
    assert turns == [eid]
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg)) == {eid}
    assert [w.wait_id for w in waits.list_waits(status=None)] == [result["wait_id"]]
    if existing_ids:
        assert existing_ids == [result["wait_id"]]


@pytest.mark.parametrize("has_hint", [False, True])
@pytest.mark.parametrize("terminal", [False, True])
def test_registration_retry_locks_and_preserves_concurrent_progress(
    tmp_path, monkeypatch, has_hint, terminal,
):
    from agentbus import wake_queue

    waits = WaitStore(tmp_path)
    hint = {"mode": "webhook_queue", "runtime": "hermes"}
    wait = create_wait(waits, "w_retry", intake_hint=hint if has_hint else None)
    original = wake_queue._resume_lock
    entered = []

    @contextmanager
    def racing_lock(path, **kwargs):
        # A fulfillment writer wins just before registration acquires the mutex.
        if not entered:
            entered.append(path)
            peer = WaitStore(tmp_path)
            with monkeypatch.context() as patch:
                patch.setattr(wake_queue, "_resume_lock", original)
                peer.advance_scan_cursor(wait.wait_id, 117)
                current = peer.claim_fulfillment(
                    wait.wait_id, fulfilled_by=150, resume_status="ok", reason="peer",
                )
                current.resume_event_id = 151
                current.resume_published = True
                current = peer.save_progress(current)
                if terminal:
                    peer.mark_terminal(current, status="fulfilled")
        with original(path, **kwargs):
            yield

    monkeypatch.setattr(wake_queue, "_resume_lock", racing_lock)
    current = register_wait_from_await_drop(
        tmp_path, runner_id="durable-test", producer_id="hermes", chain_key="100",
        origin_event_id=100, await_data={"wait_id": wait.wait_id},
        intake_hint=hint, waits=waits,
    )
    assert entered == [waits.path_for(wait.wait_id)]
    assert current.status == ("fulfilled" if terminal else "fulfilling")
    assert current.resume_published and current.resume_event_id == 151
    assert current.scan_cursor == 117
    saved = waits.load(wait.wait_id)
    assert saved.to_dict() == current.to_dict()
    assert saved.intake_hint == hint


def test_explicit_queue_structured_producer_runner_round_trip(tmp_path, monkeypatch):
    queue = tmp_path / ".agentbus/ingress/custom.jsonl"
    cfg = setup(
        tmp_path, producer_id="team:worker", accept_to=["team:worker"],
        intake={"mode": "webhook_queue", "queue_path": str(queue.relative_to(tmp_path))},
    )
    eid = publish(tmp_path, "wait for factory", to="team:worker")
    queue.parent.mkdir(parents=True)
    queue.write_text(json.dumps({"event_id": eid}) + "\n")
    turns = []

    class Adapter:
        def start_turn(self, wake, **kwargs):
            turns.append(wake.event_id)
            return TurnResult(status="suspended", summary="await factory", detail={
                "await": {"predicate": {"from_any": ["factory"]}},
            })

    monkeypatch.setattr(loop, "get_adapter", lambda *a, **kw: Adapter())
    suspended = next(r for r in loop.run_once(tmp_path, cfg) if r.get("status") == "suspended")
    match = publish(tmp_path, "ready", producer_id="factory", frm="factory", to="team:worker")
    with EventStore(tmp_path) as store:
        outcomes = tick_waits(tmp_path, store)
    assert len(outcomes) == 1 and outcomes[0]["fulfilled_by"] == match
    wait = WaitStore(tmp_path).load(suspended["wait_id"])
    assert wait.status == "fulfilled" and wait.intake_delivered
    records = [json.loads(line) for line in queue.read_text().splitlines()]
    assert records[-1]["raw"]["payload"]["resume"]["wait_id"] == wait.wait_id
    assert records[-1]["to"] == "team:worker"
    assert not list((tmp_path / ".agentbus").glob("*team:worker*"))
    assert turns == [eid]


def test_runtime_compatibility_skips_unsafe_producer_derived_wake(tmp_path):
    waits = WaitStore(tmp_path)
    wait = create_wait(waits, "w_compat", intake_hint={
        "mode": "wake_file", "runtime": "hermes",
        "wake_file": ".agentbus/WAKE.team:worker.json",
    })
    wait.producer_id = "team:worker"
    deliver_resume_intake(
        tmp_path, wait, resume_event_id=101, payload={"summary": "resume"}, causation_id=100,
    )
    safe = tmp_path / ".agentbus/WAKE.hermes.json"
    assert json.loads(safe.read_text())["event_id"] == 101
    assert not list(safe.parent.glob("*team:worker*"))


@pytest.mark.parametrize("hint", [
    {"mode": "webhook_queue"},
    {"mode": "webhook_queue", "queue_path": "../outside.jsonl"},
    {"mode": "webhook_queue", "runtime": "../unsafe", "queue_path": "safe.jsonl"},
])
def test_structured_producer_never_supplies_unsafe_default_path(tmp_path, hint):
    waits = WaitStore(tmp_path)
    wait = create_wait(waits, "w_unsafe", intake_hint=hint)
    wait.producer_id = "team:worker"
    before = sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*"))
    with pytest.raises(ValueError):
        deliver_resume_intake(
            tmp_path, wait, resume_event_id=101, payload={"summary": "resume"}, causation_id=100,
        )
    assert sorted(p.relative_to(tmp_path) for p in tmp_path.rglob("*")) == before


def test_cursor_oserror_isolates_wait_and_blocks_global_advance(tmp_path, monkeypatch, caplog):
    from agentbus.runner import wait_store

    waits = WaitStore(tmp_path)
    first = create_wait(waits, "w_a", scan_from_event_id=0)
    first.predicate.from_any = ["other"]
    waits.save(first)
    later = create_wait(waits, "w_b", scan_from_event_id=0)
    waits.set_cursor(0)
    eid = publish(tmp_path, "ready", producer_id="factory", frm="factory")
    original = wait_store.write_synced_json

    def write(path, body):
        if path == waits.path_for(first.wait_id) and body["scan_cursor"] > 0:
            raise OSError("cursor unavailable")
        original(path, body)

    monkeypatch.setattr(wait_store, "write_synced_json", write)
    with EventStore(tmp_path) as store:
        results = tick_waits(tmp_path, store, waits=waits)
    assert [r["wait_id"] for r in results] == [later.wait_id]
    assert waits.load(later.wait_id).fulfilled_by == eid
    assert waits.get_cursor() == 0
    assert waits.load(first.wait_id).scan_cursor == 0
    assert waits.load(first.wait_id).status == "pending"
    assert first.wait_id in caplog.text and "cursor" in caplog.text
    monkeypatch.setattr(wait_store, "write_synced_json", original)
    match = publish(tmp_path, "retry ready", producer_id="other", frm="other")
    with EventStore(tmp_path) as store:
        assert tick_waits(tmp_path, store, waits=waits)[0]["fulfilled_by"] == match


def test_mixed_legacy_and_explicit_zero_boundaries_use_real_store(tmp_path):
    waits = WaitStore(tmp_path)
    legacy = create_wait(waits, "w_legacy")
    raw = legacy.to_dict()
    raw.pop("scan_from_event_id")
    waits.path_for(legacy.wait_id).write_text(json.dumps(raw))
    create_wait(waits, "w_zero", scan_from_event_id=0)
    waits.set_cursor(99)
    with EventStore(tmp_path) as store:
        # Actual IDs 1..550 cover the mixed first page and continuation.
        matches = {}
        for n in range(1, 551):
            event, _ = store.publish(
                topic="okf/handoff", producer_id="factory" if n in (50, 550) else "agy",
                schema_version="1.0",
                payload={"from": "factory" if n in (50, 550) else "agy",
                         "to": "hermes", "summary": f"event {n}"},
                skip_rbac=True, skip_intercept=True,
            )
            if n in (50, 550):
                matches[n] = event.event_id
        assert matches == {50: 50, 550: 550}
        first = tick_waits(tmp_path, store, waits=waits)
        assert [(r["wait_id"], r["fulfilled_by"]) for r in first] == [("w_zero", 50)]
        assert waits.load("w_legacy").status == "pending"
        assert waits.load("w_legacy").scan_from_event_id is None
        assert waits.load("w_zero").scan_from_event_id == 0
        second = tick_waits(tmp_path, store, waits=waits)
        assert [(r["wait_id"], r["fulfilled_by"]) for r in second] == [("w_legacy", 550)]
