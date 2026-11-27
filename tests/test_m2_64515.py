import json

import pytest

from agentbus.runner.budget import ChainBudget
from agentbus.runner.wait_store import WaitPredicate, WaitStore
from agentbus.runner.wait_tick import tick_waits


def test_budget_incremental_compaction_and_replay(tmp_path):
    path = tmp_path / "budget.json"
    budget = ChainBudget(path, 1000, strict=True)
    budget.record("chain", event_id=1)
    initial = path.read_bytes()
    for event in range(2, 501):
        budget.record("chain", event_id=event)
    assert path.read_bytes() == initial
    recovered = ChainBudget(path, 1000, strict=True)
    assert recovered.record("chain", event_id=2) == 500
    recovered.record("chain", event_id=501)
    snapshot = json.loads(path.read_text())
    assert snapshot["ledger_sequence"] == 500
    # A crash after snapshot replace but before WAL truncation is replay-safe.
    wal = path.with_name(path.name + ".events.jsonl")
    wal.write_text(json.dumps({"seq": 500, "chain": "chain", "count": 501, "event": "501"}) + "\n")
    restored = ChainBudget(path, 1000, strict=True)
    assert restored.record("chain", event_id=1) == 501
    assert restored.record("chain", event_id=501) == 501
    assert restored.record("chain", event_id=502) == 502


def test_incomplete_budget_ledger_is_preserved_and_repaired(tmp_path):
    path = tmp_path / "budget.json"
    budget = ChainBudget(path, 10, strict=True)
    budget.record("a", event_id=1)
    path.with_name(path.name + ".events.jsonl").write_text('{"seq":')
    restored = ChainBudget(path, 10, strict=True)
    wal = path.with_name(path.name + ".events.jsonl")
    assert wal.read_bytes() == b""
    assert [p.read_bytes() for p in tmp_path.glob("*.damaged-*")] == [b'{"seq":']
    assert restored.record("a", event_id=2) == 2


def test_wait_retry_cursor_stops_before_unclaimed_match(tmp_path, monkeypatch):
    from agentbus.runner import wait_tick

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a", from_any=["bob"]))
    calls = []

    class Store:
        def poll(self, topic, *, since_id, limit):
            calls.append((since_id, limit))
            return {"events": [{"event_id": 10, "topic": "a", "producer_id": "bob",
                                "payload": {"from": "bob"}}], "latest_id": 20}

    def interrupted(*args, **kwargs):
        raise OSError("before claim")

    monkeypatch.setattr(wait_tick, "fulfill_wait", interrupted)
    tick_waits(tmp_path, Store(), waits=waits)
    assert waits.load(wait.wait_id).scan_cursor == 9
    tick_waits(tmp_path, Store(), waits=waits)
    assert calls == [(1, 500), (9, 500)]
    assert waits.load(wait.wait_id).scan_cursor == 9


def test_cursor_update_does_not_replace_claim(tmp_path):
    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a"))
    waits.claim_fulfillment(wait.wait_id, fulfilled_by=2, resume_status="ok", reason="match")
    waits.advance_scan_cursor(wait.wait_id, 100)
    current = waits.load(wait.wait_id)
    assert current.status == "fulfilling"
    assert current.scan_cursor == 0


def test_restore_clamps_wait_cursor(tmp_path):
    import sqlite3

    from agentbus.task_backup import _reconcile_restored_waits

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a"))
    waits.advance_scan_cursor(wait.wait_id, 100)
    with sqlite3.connect(":memory:") as connection:
        connection.execute("CREATE TABLE events (event_id INTEGER)")
        connection.execute("INSERT INTO events VALUES (7)")
        _reconcile_restored_waits(tmp_path, connection, journal={})
    assert waits.load(wait.wait_id).scan_cursor == 7


def test_budget_rejects_incremental_ledger_without_snapshot(tmp_path):
    path = tmp_path / "budget.json"
    path.with_name(path.name + ".events.jsonl").write_text("{}\n")
    with pytest.raises(ValueError, match="snapshot missing"):
        ChainBudget(path, 10)


def test_budget_retry_after_ambiguous_append_is_idempotent(tmp_path, monkeypatch):
    from agentbus.runner import budget as budget_module

    path = tmp_path / "budget.json"
    budget = ChainBudget(path, 10, strict=True)
    budget.record("a", event_id=1)
    real_sync = budget_module.sync_directory
    calls = []

    def interrupted(directory):
        if not calls:
            calls.append(True)
            raise OSError("directory sync interrupted")
        real_sync(directory)

    monkeypatch.setattr(budget_module, "sync_directory", interrupted)
    with pytest.raises(OSError, match="interrupted"):
        budget.record("a", event_id=2)
    assert budget.record("a", event_id=2) == 2
    assert ChainBudget(path, 10, strict=True).record("a", event_id=2) == 2


def test_unavailable_wait_claim_keeps_match_retryable(tmp_path, monkeypatch):
    from agentbus.runner import wait_tick

    waits = WaitStore(tmp_path)
    wait = waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                        origin_event_id=1, predicate=WaitPredicate(topic="a", from_any=["bob"]))

    class Store:
        def poll(self, topic, *, since_id, limit):
            return {"events": [{"event_id": 10, "topic": "a", "producer_id": "bob",
                                "payload": {"from": "bob"}}], "latest_id": 20}

    monkeypatch.setattr(wait_tick, "fulfill_wait", lambda *args, **kwargs: None)
    tick_waits(tmp_path, Store(), waits=waits)
    assert waits.load(wait.wait_id).scan_cursor == 9


def test_wait_barrier_applies_only_to_its_topic(tmp_path, monkeypatch):
    from agentbus.runner import wait_tick

    waits = WaitStore(tmp_path)
    waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                 origin_event_id=1, predicate=WaitPredicate(topic="a"))
    other = waits.create(runner_id="runner", producer_id="alice", chain_key="2",
                         origin_event_id=1, predicate=WaitPredicate(topic="b", from_any=["bob"]))

    class Store:
        def poll(self, topic, *, since_id, limit):
            if topic == "a":
                return {"events": [], "latest_id": 5, "visibility_barrier": 6}
            return {"events": [{"event_id": 10, "topic": "b", "producer_id": "bob",
                                "payload": {"from": "bob"}}], "latest_id": 10}

    matched = []
    monkeypatch.setattr(wait_tick, "fulfill_wait",
                        lambda *args, **kwargs: matched.append(kwargs["fulfilled_by"]) or {"ok": True})
    tick_waits(tmp_path, Store(), waits=waits)
    assert matched == [10]
    assert waits.load(other.wait_id).scan_cursor == 10


def test_budget_reload_error_aborts_candidate_batch(tmp_path, monkeypatch):
    from agentbus.runner.budget import BudgetReloadError

    path = tmp_path / "budget.json"
    budget = ChainBudget(path, 10, strict=True)
    budget.record("a", event_id=1)

    def broken_sync(_path):
        raise OSError("ambiguous write")

    def broken_load():
        raise ValueError("corrupt ledger")

    monkeypatch.setattr("agentbus.runner.budget.sync_directory", broken_sync)
    monkeypatch.setattr(budget, "_load", broken_load)
    with pytest.raises(BudgetReloadError, match="cannot reload"):
        budget.record("a", event_id=2)


def test_legacy_duplicate_ack_does_not_charge_again(tmp_path):
    path = tmp_path / "budget.json"
    path.write_text(json.dumps({"chains": {"chain": 2}}))
    budget = ChainBudget(path, 10, strict=True)
    assert budget.record("chain", event_id=9, duplicate_ack=True) == 2
    assert ChainBudget(path, 10, strict=True).record("chain", event_id=9) == 2
    assert ChainBudget(path, 10, strict=True).record("chain", event_id=10, duplicate_ack=True) == 2
    assert ChainBudget(path, 10, strict=True).record("chain", event_id=11, duplicate_ack=True) == 3
    assert ChainBudget(path, 10, strict=True).record("new", event_id=42, duplicate_ack=True) == 1
    reloaded = ChainBudget(path, 10, strict=True)
    assert reloaded.remaining("chain") == 7 and reloaded.remaining("new") == 9

    empty = tmp_path / "empty_legacy.json"
    empty.write_text(json.dumps({"chains": {}}))
    assert ChainBudget(empty, 10, strict=True).record("new", event_id=42, duplicate_ack=True) == 1
    assert ChainBudget(empty, 10, strict=True).remaining("new") == 9

    current = tmp_path / "current.json"
    current.write_text(json.dumps({"chains": {"chain": 2}, "charged_events": {}}))
    assert ChainBudget(current, 10, strict=True).record("chain", event_id=10, duplicate_ack=True) == 3


def test_explicit_zero_scan_boundary_is_distinct_from_missing():
    from agentbus.runner.wait_store import WaitRegistration

    assert WaitRegistration.from_dict({"scan_from_event_id": 0}).scan_from_event_id == 0
    assert WaitRegistration.from_dict({}).scan_from_event_id is None
    assert WaitRegistration.from_dict(WaitRegistration.from_dict({}).to_dict()).scan_from_event_id is None


def test_wait_explicit_zero_scans_from_zero_even_with_advanced_global_cursor(tmp_path):
    waits = WaitStore(tmp_path)
    waits.create(runner_id="runner", producer_id="alice", chain_key="1",
                 origin_event_id=100, scan_from_event_id=0,
                 predicate=WaitPredicate(topic="a"))
    waits.set_cursor(50)
    seen = []

    class Store:
        def poll(self, topic, *, since_id, limit):
            seen.append(since_id)
            return {"events": [], "latest_id": 50}

    tick_waits(tmp_path, Store(), waits=waits)
    assert seen == [0]
