import json
import os
from contextlib import closing

from test_task_cli import _runner

from agentbus.cli import main
from agentbus.store import EventStore


def test_cutover_checks_and_installs(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="agy", schema_version="1.0", payload={}, skip_rbac=True)
    state = tmp_path / ".agentbus"
    wake = state / "WAKE.codex.json"
    done = state / "done.ids"
    inbox = state / "task_inbox.db"
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--done-file", str(done)]
    runner = _runner()
    wake.write_text(json.dumps({"event_id": 1}))
    result = runner.invoke(main, args)
    assert result.exit_code != 0
    assert "undrained wake event 1" in result.stderr
    done.write_text("1\n")
    state_file = state / "swarm.state.json"
    state_file.write_text(json.dumps({"services": {"runner": {"pid": os.getpid()}}}))
    result = runner.invoke(main, args)
    assert result.exit_code != 0
    assert "swarm has live services; stop all publishers and workers" in result.stderr
    state_file.unlink()
    result = runner.invoke(main, args + ["--dry-run"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["done_max"] == 1
    assert not inbox.exists()
    result = runner.invoke(main, args)
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["source_event_id"] == 1
    import sqlite3
    with closing(sqlite3.connect(inbox)) as db:
        assert db.execute("SELECT recipient, sender, source_event_id, done_max FROM task_cutovers").fetchone() == ("codex", "agy", 1, 1)
    second = args.copy()
    second[second.index("codex")] = "factory"
    second += ["--wake-file", str(state / "missing-wake")]
    result = runner.invoke(main, second)
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["routes"] == 2
    directory = state / "WAKE.codex.json.d"
    directory.mkdir()
    (directory / "00000000000000000002.json").write_text('{"event_id":2}')
    result = runner.invoke(main, args)
    assert result.exit_code != 0
    assert "undrained wake event 2" in result.stderr


def test_cutover_install_error_does_not_write_watermark(tmp_path, monkeypatch):
    import sqlite3
    from agentbus import task_outbox

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="agy", schema_version="1.0", payload={}, skip_rbac=True)

    called = []

    def broken(*args, **kwargs):
        called.append(True)
        raise RuntimeError("capture installation error")

    monkeypatch.setattr(task_outbox, "install_capture", broken)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy"])
    assert result.exit_code != 0
    assert called
    assert "capture installation error" in result.stderr
    inbox = tmp_path / ".agentbus" / "task_inbox.db"
    if inbox.exists():
        with closing(sqlite3.connect(inbox)) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='task_cutovers'").fetchone()


def test_cutover_invalid_inbox_does_not_install_capture(tmp_path):
    import sqlite3

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    inbox = tmp_path / ".agentbus" / "task_inbox.db"
    inbox.write_bytes(b"not a database")
    inbox.chmod(0o600)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy"])
    assert result.exit_code != 0
    assert "not a database" in (result.output + result.stderr).lower()
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='inbox_capture_routes'").fetchone()
