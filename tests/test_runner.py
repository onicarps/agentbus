"""Phase B headless runner tests (echo adapter, dual intake)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from agentbus.runner import load_runner_config, run_once
from agentbus.runner.loop import run_loop
from agentbus.runner.types import TurnResult
from agentbus.runner.adapters import get_adapter
from agentbus.store import EventStore


def _write_runner_yaml(path: Path, **overrides) -> Path:
    data = {
        "version": "1.0",
        "runner_id": "test-runner-1",
        "producer_id": "hermes",
        "intake": {"mode": "webhook_queue", "runtime": "hermes"},
        "adapter": {"type": "echo"},
        "accept_to": ["hermes", "devops"],
        "allow_broadcast": False,
        "budget": {"max_turns_per_chain": 10},
        "poll_interval_ms": 50,
    }
    # deep merge shallow overrides
    for k, v in overrides.items():
        if isinstance(v, dict) and isinstance(data.get(k), dict):
            data[k] = {**data[k], **v}
        else:
            data[k] = v
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def _enqueue(
    ws: Path,
    event_id: int,
    *,
    to: str = "hermes",
    frm: str = "agy",
    summary: str = "do work",
    received_at: str | None = None,
):
    qdir = ws / ".agentbus" / "ingress"
    qdir.mkdir(parents=True, exist_ok=True)
    ts = received_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rec = {
        "received_at": ts,
        "event_id": event_id,
        "runtime": "hermes",
        "from": frm,
        "to": to,
        "summary": summary,
        "topic": "okf/handoff",
        "raw": {
            "event_id": event_id,
            "topic": "okf/handoff",
            "payload": {"from": frm, "to": to, "summary": summary},
        },
    }
    with (qdir / "hermes_wake_queue.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\n")


@pytest.mark.parametrize("mode", ["wake_file", "webhook_queue"])
def test_legacy_runner_rejects_captured_recipient(tmp_path: Path, mode: str):
    from agentbus.task_outbox import install_capture

    cfg = load_runner_config(_write_runner_yaml(tmp_path / "runner.yaml", intake={"mode": mode}))
    store = EventStore(tmp_path)
    try:
        install_capture(store._conn, [("hermes", "agy")], workspace=tmp_path)
    finally:
        store.close()
    with pytest.raises(ValueError, match="legacy runner conflicts"):
        run_once(tmp_path, cfg)


def test_echo_queue_once(tmp_path: Path):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    _enqueue(tmp_path, 42, to="hermes", frm="agy", summary="ops check")
    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)
    assert len(results) == 1
    assert results[0]["status"] == "processed"
    assert results[0]["ok"] is True
    assert results[0]["event_id"] == 42

    done = (tmp_path / ".agentbus" / "ingress" / "hermes_wake_done.ids").read_text()
    assert "42" in done

    store = EventStore(tmp_path)
    try:
        polled = store.poll("okf/handoff", since_id=0)
        assert len(polled["events"]) == 1
        ack = polled["events"][0]
        assert ack["causation_id"] == 42
        assert ack["payload"]["from"] == "hermes"
        assert ack["payload"]["to"] == "agy"
        assert "RUNNER_ACK" in ack["payload"]["summary"]
    finally:
        store.close()

    run_log = tmp_path / ".agentbus" / "runs" / "test-runner-1" / "42" / "result.json"
    assert run_log.is_file()

    # second drain: already done
    results2 = run_once(tmp_path, cfg)
    assert results2 == []


def test_drop_broadcast(tmp_path: Path):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    _enqueue(tmp_path, 7, to="all", frm="grok", summary="broadcast")
    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)
    assert results[0]["status"] == "skipped"
    assert results[0]["reason"] == "broadcast"
    store = EventStore(tmp_path)
    try:
        assert store.poll("okf/handoff", since_id=0)["events"] == []
    finally:
        store.close()


def test_accept_to_filter(tmp_path: Path):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    _enqueue(tmp_path, 8, to="factory", frm="agy", summary="wrong target")
    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)
    assert results[0]["status"] == "skipped"
    assert "to_not_accepted" in results[0]["reason"]


def test_budget_exceeded(tmp_path: Path):
    cfg_path = _write_runner_yaml(
        tmp_path / "runner.yaml",
        budget={"max_turns_per_chain": 2},
    )
    cfg = load_runner_config(cfg_path)
    # same causation chain root: use causation_id=1 on all, distinct event ids
    for eid in (101, 102, 103):
        qdir = tmp_path / ".agentbus" / "ingress"
        qdir.mkdir(parents=True, exist_ok=True)
        rec = {
            "event_id": eid,
            "from": "agy",
            "to": "hermes",
            "summary": f"task {eid}",
            "topic": "okf/handoff",
            "causation_id": 1,
            "raw": {
                "event_id": eid,
                "causation_id": 1,
                "payload": {"from": "agy", "to": "hermes", "summary": f"task {eid}"},
            },
        }
        with (qdir / "hermes_wake_queue.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")

    results = run_once(tmp_path, cfg)
    assert len(results) == 3
    oks = [r for r in results if r.get("ok") is True]
    errs = [r for r in results if r.get("ok") is False]
    assert len(oks) == 2
    assert len(errs) == 1
    assert "RUNNER_ERROR" in errs[0]["summary"]
    assert "budget" in errs[0]["summary"]


def test_wake_file_intake(tmp_path: Path):
    cfg_path = _write_runner_yaml(
        tmp_path / "runner.yaml",
        intake={"mode": "wake_file", "wake_file": ".agentbus/WAKE.hermes.json"},
        accept_to=["hermes"],
    )
    wake_path = tmp_path / ".agentbus" / "WAKE.hermes.json"
    wake_path.parent.mkdir(parents=True, exist_ok=True)
    wake_path.write_text(
        json.dumps(
            {
                "event_id": 55,
                "topic": "okf/handoff",
                "payload": {
                    "from": "agy",
                    "to": "hermes",
                    "summary": "file wake task",
                },
            }
        ),
        encoding="utf-8",
    )
    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)
    assert len(results) == 1
    assert results[0]["status"] == "processed"
    assert results[0]["event_id"] == 55

    store = EventStore(tmp_path)
    try:
        events = store.poll("okf/handoff", since_id=0)["events"]
        assert len(events) == 1
        assert events[0]["causation_id"] == 55
    finally:
        store.close()


def test_runner_config_rejects_unknown_adapter(tmp_path: Path):
    cfg_path = _write_runner_yaml(
        tmp_path / "runner.yaml", adapter={"type": "unknown"}
    )
    with pytest.raises(ValueError, match="adapter.type"):
        load_runner_config(cfg_path)


def test_codex_and_pi_are_registered(tmp_path: Path):
    assert type(get_adapter("codex", workspace=tmp_path)).__name__ == "CodexAdapter"
    assert type(get_adapter("pi", workspace=tmp_path)).__name__ == "PiAdapter"


def test_unknown_adapter_is_contained_and_marked_done(tmp_path: Path):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    _enqueue(tmp_path, 404, to="hermes", frm="agy", summary="poison adapter")
    cfg = load_runner_config(cfg_path)
    cfg.adapter.type = "unknown"  # bypass loader to exercise runtime containment

    results = run_once(tmp_path, cfg)

    assert results[0]["status"] == "processed"
    assert results[0]["ok"] is False
    assert "RUNNER_ERROR: adapter exception" in results[0]["summary"]
    done = tmp_path / ".agentbus" / "ingress" / "hermes_wake_done.ids"
    assert "404" in done.read_text(encoding="utf-8")
    store = EventStore(tmp_path)
    try:
        events = store.poll("okf/handoff")["events"]
        assert events[0]["payload"]["summary"].startswith("RUNNER_ERROR")
    finally:
        store.close()


def test_idempotent_ack(tmp_path: Path):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    _enqueue(tmp_path, 99, to="hermes", frm="agy")
    cfg = load_runner_config(cfg_path)
    r1 = run_once(tmp_path, cfg)
    assert r1[0]["status"] == "processed"
    # Force re-process by clearing done but keeping same idempotency key path
    done_path = tmp_path / ".agentbus" / "ingress" / "hermes_wake_done.ids"
    done_path.write_text("", encoding="utf-8")
    r2 = run_once(tmp_path, cfg)
    assert r2[0]["status"] == "processed"
    assert r2[0]["duplicate_ack"] is True

    store = EventStore(tmp_path)
    try:
        events = store.poll("okf/handoff", since_id=0)["events"]
        assert len(events) == 1
    finally:
        store.close()


def test_companion_ack_does_not_copy_wake_links(tmp_path: Path):
    """Operational companion ACKs do not copy source transport links."""
    cfg_path = _write_runner_yaml(
        tmp_path / "runner.yaml",
        producer_id="grok",
        intake={"mode": "webhook_queue", "runtime": "grok"},
        accept_to=["grok"],
    )
    qdir = tmp_path / ".agentbus" / "ingress"
    qdir.mkdir(parents=True, exist_ok=True)
    link = "telegram://C123/1710000000.000100"
    rec = {
        "received_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "event_id": 1877,
        "runtime": "grok",
        "from": "telegram",
        "to": "grok",
        "summary": "please fix",
        "topic": "okf/handoff",
        "raw": {
            "event_id": 1877,
            "topic": "okf/handoff",
            "payload": {
                "from": "telegram",
                "to": "grok",
                "summary": "please fix",
                "links": [link],
            },
        },
        "payload": {
            "from": "telegram",
            "to": "grok",
            "summary": "please fix",
            "links": [link],
        },
    }
    with (qdir / "grok_wake_queue.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\n")

    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)
    assert results[0]["status"] == "processed"

    store = EventStore(tmp_path)
    try:
        events = store.poll("okf/handoff", since_id=0)["events"]
        assert len(events) == 1
        ack = events[0]
        assert ack["payload"]["to"] == "telegram"
        assert "links" not in ack["payload"]
        assert "RUNNER_ACK" in ack["payload"]["summary"]
    finally:
        store.close()


def test_rbac_rejected_adapter_output_uses_safe_ack_and_runner_marks_done(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Regression: forbidden adapter prose must not kill the Codex runner."""
    from agentbus.rbac import ensure_default_roles
    from agentbus.runner.adapters.echo import EchoAdapter

    ensure_default_roles(tmp_path)
    cfg_path = _write_runner_yaml(
        tmp_path / "runner.yaml",
        producer_id="codex",
        intake={"mode": "webhook_queue", "runtime": "codex"},
        accept_to=["codex"],
    )
    _enqueue(tmp_path, 10049, to="codex", frm="agy")
    source = tmp_path / ".agentbus" / "ingress" / "hermes_wake_queue.jsonl"
    target = tmp_path / ".agentbus" / "ingress" / "codex_wake_queue.jsonl"
    source.replace(target)

    monkeypatch.setattr(
        EchoAdapter,
        "start_turn",
        lambda self, wake, budget_remaining: TurnResult(
            ok=True,
            summary="RUNNER_ACK: analysis says PASS and must stay in run record",
        ),
    )
    cfg = load_runner_config(cfg_path)
    results = run_once(tmp_path, cfg)

    assert results[0]["status"] == "processed"
    done = tmp_path / ".agentbus" / "ingress" / "codex_wake_done.ids"
    assert "10049" in done.read_text(encoding="utf-8")
    run_record = json.loads(
        (
            tmp_path
            / ".agentbus"
            / "runs"
            / "test-runner-1"
            / "10049"
            / "result.json"
        ).read_text()
    )
    assert "PASS" in run_record["result"]["summary"]
    store = EventStore(tmp_path)
    try:
        events = store.poll("okf/handoff")["events"]
    finally:
        store.close()
    assert len(events) == 1
    assert "PASS" not in events[0]["payload"]["summary"]
    assert "output withheld by RBAC" in events[0]["payload"]["summary"]


def test_run_loop_contains_unexpected_iteration_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    cfg_path = _write_runner_yaml(tmp_path / "runner.yaml")
    cfg = load_runner_config(cfg_path)
    calls = 0

    def fake_run_once(_workspace: Path, _cfg):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("poison turn")
        raise KeyboardInterrupt

    monkeypatch.setattr("agentbus.runner.loop.run_once", fake_run_once)
    monkeypatch.setattr("agentbus.runner.loop.time.sleep", lambda _seconds: None)
    with pytest.raises(KeyboardInterrupt):
        run_loop(tmp_path, cfg)
    assert calls == 2


@pytest.mark.parametrize("mode", ["direct", "broker"])
def test_lease_upper_bound(tmp_path, mode):
    intake = {"mode": "task_inbox", "lease_ms": 10**12}
    if mode == "broker":
        intake["broker_socket"] = str(tmp_path / "broker.sock")
    path = _write_runner_yaml(tmp_path / "runner.yaml", intake=intake)
    loaded = load_runner_config(path).intake
    assert loaded.lease_ms == 10**12
    assert loaded.broker_socket == intake.get("broker_socket")
    intake["lease_ms"] += 1
    path = _write_runner_yaml(path, intake=intake)
    with pytest.raises(ValueError, match="lease"):
        load_runner_config(path)


@pytest.mark.parametrize('fail_at', [1, 2])
def test_legacy_candidate_live_read_oserror_keeps_pending_and_ticks(tmp_path, monkeypatch, fail_at):
    from agentbus.runner import loop

    with EventStore(tmp_path) as store:
        events = [store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                payload={'from': 'agy', 'to': 'hermes', 'summary': f'work {i}'},
                                skip_rbac=True)[0] for i in range(2)]
    for event in events:
        _enqueue(tmp_path, event.event_id)
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml'))
    from agentbus.runner.adapters.echo import EchoAdapter
    original_start = EchoAdapter.start_turn
    started = []
    def start(self, wake, **kwargs):
        started.append(wake.event_id)
        return original_start(self, wake, **kwargs)
    monkeypatch.setattr(EchoAdapter, 'start_turn', start)
    original_collect = loop.collect_pending
    original_read = EventStore.get_verified_event
    collected = []
    reads = []
    failed_ids = []
    def collect(*args):
        result = original_collect(*args)
        collected.append(True)
        return result
    def read(self, event_id):
        if collected and event_id == events[0].event_id:
            reads.append(True)
            if len(reads) == fail_at:
                failed_ids.append(event_id)
                raise OSError('temporary source read failure')
        return original_read(self, event_id)
    ticks = []
    monkeypatch.setattr(loop, 'collect_pending', collect)
    monkeypatch.setattr(EventStore, 'get_verified_event', read)
    monkeypatch.setattr(loop, 'tick_waits', lambda *args: ticks.append(True) or [])
    result = run_once(tmp_path, cfg)
    assert failed_ids == [events[0].event_id]
    assert started == [events[1].event_id]
    assert [item['event_id'] for item in result] == [events[1].event_id]
    assert result[0]['status'] == 'processed'
    assert result[0]['ok'] is True
    with EventStore(tmp_path) as store:
        acks = store.poll('okf/handoff', since_id=events[1].event_id)['events']
        assert any(e['causation_id'] == events[1].event_id and e['payload'].get('action', {}).get('type') == 'runner_ack' for e in acks)
    assert ticks == [True]
    done = loop.load_done_ids(loop._done_path(tmp_path, cfg), strict=True)
    assert events[0].event_id not in done and events[1].event_id in done
    monkeypatch.setattr(EventStore, 'get_verified_event', original_read)
    result = run_once(tmp_path, cfg)
    assert [(item['event_id'], item['status']) for item in result] == [(events[0].event_id, 'processed')]
    assert started == [events[1].event_id, events[0].event_id]


@pytest.mark.parametrize('field', ['max_turns_per_chain', 'max_event_age_hours'])
def test_runner_rejects_nonfinite_budget(tmp_path, field):
    config = _write_runner_yaml(tmp_path / 'runner.yaml', budget={field: float('inf')})
    with pytest.raises(ValueError, match='finite'):
        load_runner_config(config)


def test_legacy_sla_read_error_isolates_candidate_and_ticks(tmp_path, monkeypatch):
    from agentbus.runner import loop

    with EventStore(tmp_path) as store:
        events = [store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                payload={'from': 'agy', 'to': 'hermes', 'summary': f'work {i}'},
                                skip_rbac=True)[0] for i in range(2)]
    for event in events:
        _enqueue(tmp_path, event.event_id)
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml'))
    original = EventStore.get_verified_event
    original_collect = loop.collect_pending
    def collect(*args):
        result = original_collect(*args)
        with EventStore(tmp_path) as store:
            store._conn.execute("UPDATE events SET sla_cleared=0, sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (events[0].event_id,))
            store._conn.commit()
        return result
    monkeypatch.setattr(loop, 'collect_pending', collect)
    monkeypatch.setattr(EventStore, 'expire_sla_breaches', lambda *args, **kwargs: None)
    in_sla = []
    failed_ids = []
    original_sla = loop._sla_expiry_result
    def sla(store, wake, **kwargs):
        in_sla.append(wake.event_id)
        try:
            return original_sla(store, wake, **kwargs)
        finally:
            in_sla.pop()
    def read(self, event_id, *args, **kwargs):
        if in_sla and event_id == events[0].event_id:
            failed_ids.append(event_id)
            raise OSError('temporary SLA read failure')
        return original(self, event_id, *args, **kwargs)
    ticks = []
    monkeypatch.setattr(loop, '_sla_expiry_result', sla)
    monkeypatch.setattr(EventStore, 'get_verified_event', read)
    monkeypatch.setattr(loop, 'tick_waits', lambda *args: ticks.append(True) or [])
    result = run_once(tmp_path, cfg)
    assert failed_ids == [events[0].event_id]
    assert [(r['event_id'], r['status']) for r in result] == [(events[1].event_id, 'processed')]
    assert ticks == [True]
    done = loop.load_done_ids(loop._done_path(tmp_path, cfg), strict=True)
    assert events[0].event_id not in done and events[1].event_id in done


def test_final_gate_rechecks_retained_trust_after_renewal():
    from agentbus.runner import loop
    from agentbus.runner.types import WakeEnvelope

    wake = WakeEnvelope(1, 'okf/handoff', 'agy', 'hermes', 'work', {}, 'inbox', identity_verified=True)
    revoked = [False]
    def check():
        return WakeEnvelope(1, 'okf/handoff', 'agy', 'hermes', 'work', {}, 'inbox', identity_verified=not revoked[0])
    def renew():
        revoked[0] = True
    with pytest.raises(ValueError, match='unauthorized'):
        loop._final_start_gate(None, wake, loop._wake_digest(wake), deadline=None, cleared=False,
                               retained=True, inbox=True, retained_wake_check=check,
                               lease_check=renew, lease_lost=None)


def test_legacy_expire_oserror_isolates_candidate_and_ticks(tmp_path, monkeypatch):
    from agentbus.runner import loop

    with EventStore(tmp_path) as store:
        events = [store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                payload={'from': 'agy', 'to': 'hermes', 'summary': str(i)},
                                skip_rbac=True)[0] for i in range(2)]
    for event in events:
        _enqueue(tmp_path, event.event_id)
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml'))
    collect = loop.collect_pending
    def set_deadline(*args):
        result = collect(*args)
        with EventStore(tmp_path) as store:
            store._conn.execute("UPDATE events SET sla_cleared=0, sla_deadline='2000-01-01T00:00:00Z' WHERE event_id=?", (events[0].event_id,))
            store._conn.commit()
        return result
    monkeypatch.setattr(loop, 'collect_pending', set_deadline)
    expiry_calls = []
    active_candidate = []
    candidate_expiry = loop._sla_expiry_result
    def record_candidate(store, wake, **kwargs):
        active_candidate.append(wake.event_id)
        try:
            return candidate_expiry(store, wake, **kwargs)
        finally:
            active_candidate.pop()
    monkeypatch.setattr(loop, "_sla_expiry_result", record_candidate)
    def expire(*args, **kwargs):
        if active_candidate:
            expiry_calls.append(active_candidate[-1])
        raise OSError('notice unavailable')
    monkeypatch.setattr(EventStore, 'expire_sla_breaches', expire)
    ticks = []
    monkeypatch.setattr(loop, 'tick_waits', lambda *args: ticks.append(True) or [])
    result = run_once(tmp_path, cfg)
    assert [(item['event_id'], item['status']) for item in result] == [(events[1].event_id, 'processed')]
    assert ticks == [True]
    assert events[0].event_id in expiry_calls
    assert loop.load_done_ids(loop._done_path(tmp_path, cfg), strict=True) == {events[1].event_id}


def test_wake_file_ignores_unused_inbox_settings(tmp_path):
    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml', intake={
        'mode': 'wake_file', 'inbox_path': 42, 'broker_socket': '',
        'lease_ms': 'unused', 'renew_interval_ms': -1,
    }))
    assert cfg.intake.mode == 'wake_file'


@pytest.mark.parametrize("mode", ["wake_file", "webhook_queue"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), 42, "  "])
def test_legacy_inbox_path_invalid_defaults(tmp_path, mode, value):
    cfg = load_runner_config(_write_runner_yaml(tmp_path / "runner.yaml", intake={"mode": mode, "inbox_path": value}))
    assert cfg.intake.inbox_path == ".agentbus/task_inbox.db"


def test_legacy_candidate_transient_sqlite_error_continues_batch(tmp_path, monkeypatch):
    import sqlite3
    from types import SimpleNamespace
    from agentbus.runner import loop

    cfg = load_runner_config(_write_runner_yaml(tmp_path / 'runner.yaml'))
    candidates = [SimpleNamespace(event_id=1), SimpleNamespace(event_id=2)]
    monkeypatch.setattr(loop, 'collect_pending', lambda workspace, cfg, done, store: [c for c in candidates if c.event_id not in done])
    monkeypatch.setattr(loop, '_reconcile_restore_acks', lambda *args: [])
    def rehydrate(workspace, store, candidate, **kwargs):
        if candidate.event_id == 1:
            raise sqlite3.OperationalError('database is locked')
        return candidate
    monkeypatch.setattr(loop, 'rehydrate_wake', rehydrate)
    monkeypatch.setattr(loop, '_event_headers', lambda wake: {})
    processed = []
    def process(workspace, cfg, wake, **kwargs):
        processed.append(wake.event_id)
        loop._mark_done(cfg, kwargs['done_path'], wake.event_id)
        kwargs['done'].add(wake.event_id)
        return {'status': 'processed'}
    monkeypatch.setattr(loop, 'process_envelope', process)
    monkeypatch.setattr(loop, 'tick_waits', lambda *args: [{'id': 'tick'}])
    results = run_once(tmp_path, cfg)
    assert results == [{'status': 'processed'}, {'status': 'wait_tick', 'id': 'tick'}]
    assert processed == [2]
    assert 1 not in loop.load_done_ids(loop._done_path(tmp_path, cfg), strict=True)
    monkeypatch.setattr(loop, 'rehydrate_wake', lambda workspace, store, candidate, **kwargs: candidate)
    run_once(tmp_path, cfg)
    assert processed == [2, 1]

@pytest.mark.parametrize('runner_id,valid', [('a' * 208, True), ('a' * 224, True), ('a' * 225, False), ('é' * 112, True), ('é' * 112 + 'a', False)])
def test_runner_id_state_filename_limit(tmp_path, runner_id, valid):
    from agentbus.runner.config import runner_state_path
    path = _write_runner_yaml(tmp_path / 'runner.yaml', runner_id=runner_id)
    if valid:
        assert load_runner_config(path).runner_id == runner_id
        from agentbus.runner.budget import ChainBudget
        state = runner_state_path(tmp_path, runner_id)
        budget = ChainBudget(state, 10)
        budget.record('a', event_id=1)
        run_once(tmp_path, load_runner_config(path))
        wal = state.with_name(state.name + '.events.jsonl')
        wal.write_text('{"seq":', encoding='utf-8')
        ChainBudget(state, 10, strict=True)
        assert wal.read_bytes() == b''
        assert len(list(state.parent.glob('*.damaged-*'))) == 1
    else:
        with pytest.raises(ValueError, match='255'):
            load_runner_config(path)
        with pytest.raises(ValueError, match='255'):
            runner_state_path(tmp_path, runner_id)


def test_direct_intake_uses_lease_derived_renewal(tmp_path):
    from agentbus.runner.config import IntakeConfig
    direct = IntakeConfig(mode="task_inbox", lease_ms=90)
    loaded = load_runner_config(_write_runner_yaml(tmp_path / "runner.yaml", intake={"mode": "task_inbox", "lease_ms": 90}))
    assert direct.renew_interval_ms == loaded.intake.renew_interval_ms == 30
    null_value = load_runner_config(_write_runner_yaml(tmp_path / "runner.yaml", intake={"mode": "task_inbox", "lease_ms": 90, "renew_interval_ms": None}))
    assert null_value.intake.renew_interval_ms == 30


@pytest.mark.parametrize("runner_id,valid", [("CON", False), ("nul.txt", False), ("COM¹", False), ("LPT².log", False), ("worker.", False), ("worker.v2", True), ("équipe", True)])
def test_runner_device_names(tmp_path, runner_id, valid):
    from agentbus.runner.artifacts import runner_artifact_dir
    from agentbus.runner.config import validate_runner_id

    if valid:
        validate_runner_id(runner_id)
        assert runner_artifact_dir(tmp_path, {"_runner_id": runner_id}, 1, fallback_runner_id="r").parent.name == runner_id
    else:
        with pytest.raises(ValueError):
            validate_runner_id(runner_id)
        with pytest.raises(ValueError):
            runner_artifact_dir(tmp_path, {"_runner_id": runner_id}, 1, fallback_runner_id="r")


def test_runner_artifact_dir_rejects_symlinked_runner_namespace(tmp_path):
    from agentbus.runner.artifacts import runner_artifact_dir

    outside = tmp_path.parent / f"{tmp_path.name}-outside"
    outside.mkdir()
    runs = tmp_path / ".agentbus" / "runs"
    runs.mkdir(parents=True)
    (runs / "worker").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="confined"):
        runner_artifact_dir(tmp_path, {"_runner_id": "worker"}, 1, fallback_runner_id="r")


@pytest.mark.parametrize('revoked', [False, True])
def test_legacy_final_gate_rechecks_trust_after_sla_clears(monkeypatch, revoked):
    from types import SimpleNamespace
    from agentbus.runner import loop

    reads = []
    reconciled = []
    def verify(*args, **kwargs):
        reads.append(True)
        if reconciled and revoked:
            raise ValueError('trust revoked')
        return SimpleNamespace(status='TIMEOUT_FAILED' if len(reads) == 3 else 'PUBLISHED',
                               sla_deadline=None, sla_cleared=bool(reconciled))
    def reconcile(*args, **kwargs):
        reconciled.append(True)
        return None
    monkeypatch.setattr(loop, '_verify_final_trust', verify)
    monkeypatch.setattr(loop, '_sla_expiry_result', reconcile)
    def run():
        return loop._final_start_gate(None, SimpleNamespace(source='wake:store'), '',
            deadline=None, cleared=False, retained=False, inbox=False, retained_wake_check=None,
            lease_check=None, lease_lost=None)
    if revoked:
        with pytest.raises(ValueError, match='trust revoked'):
            run()
    else:
        assert run() is None
    assert len(reads) == 4 and reconciled == [True]
