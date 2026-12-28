import json
import os
from contextlib import closing

import pytest

from test_task_cli import _runner

from agentbus.cli import main
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("kind", ["shadow", "corrupt", "permissions", "hardlink", "schema", "nested"])
def test_cutover_rejects_ineligible_existing_inbox(tmp_path, monkeypatch, dry_run, kind):
    from agentbus import task_outbox

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    inbox = tmp_path / ".agentbus" / "task_inbox.db"
    if kind == "nested":
        nested = tmp_path / "nested"
        inbox = nested / ".agentbus" / "task_inbox.db"
        with TaskInbox(inbox, workspace=nested):
            pass
    else:
        with TaskInbox(inbox, workspace=tmp_path) as db:
            if kind == "shadow":
                db._conn.execute("CREATE TABLE task_shadow_mode (id INTEGER)")
            elif kind == "schema":
                db._conn.execute("PRAGMA user_version = 9999")
        if kind == "corrupt":
            inbox.write_bytes(b"not a database")
        elif kind == "permissions":
            if os.name == "nt":
                pytest.skip("POSIX permissions are unavailable on Windows")
            inbox.chmod(0o644)
        elif kind == "hardlink":
            os.link(inbox, inbox.with_suffix(".link"))
    called = []
    monkeypatch.setattr(task_outbox, "install_capture", lambda *a, **kw: called.append(True))
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--inbox", str(inbox)]
    result = _runner().invoke(main, args + (["--dry-run"] if dry_run else []))
    assert result.exit_code != 0, result.output
    diagnostic = {"shadow": "shadow", "corrupt": "not a database", "permissions": "permissions", "hardlink": "hard links", "schema": "schema version", "nested": "workspace"}[kind]
    assert diagnostic in result.stderr.lower(), result.stderr
    assert not called


@pytest.mark.parametrize("dry_run", [True, False])
def test_cutover_accepts_valid_explicit_inbox(tmp_path, dry_run):
    import sqlite3

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    inbox = tmp_path / ".agentbus" / "selected.db"
    with TaskInbox(inbox, workspace=tmp_path):
        pass
    before = inbox.read_bytes()
    with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as db:
        schema_before = db.execute("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name").fetchall()
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--inbox", str(inbox)]
    result = _runner().invoke(main, args + (["--dry-run"] if dry_run else []))
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["routes"] == 1
    assert not (tmp_path / ".agentbus" / "task_inbox.db").exists()
    if dry_run:
        assert inbox.read_bytes() == before
        with closing(sqlite3.connect(tmp_path / ".agentbus" / "events.db")) as db:
            assert db.execute("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name").fetchall() == schema_before
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            for table in ("inbox_capture_routes", "inbox_cutover_pending"):
                if table in tables:
                    assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    else:
        with sqlite3.connect(inbox) as db:
            assert db.execute("SELECT recipient, sender FROM task_cutovers").fetchall() == [("codex", "agy")]
        with sqlite3.connect(tmp_path / ".agentbus" / "events.db") as db:
            assert db.execute("SELECT recipient, sender FROM inbox_capture_routes").fetchall() == [("codex", "agy")]


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("drained", [True, False])
def test_cutover_webhook_queue(tmp_path, monkeypatch, dry_run, drained):
    from agentbus import task_outbox

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / ".agentbus"
    (state / "runner.codex.yaml").write_text(
        "runner_id: codex\nproducer_id: codex\naccept_to: [codex]\n"
        "intake:\n  mode: webhook_queue\n  queue_path: .agentbus/queue.jsonl\n"
        "  done_path: .agentbus/queue.done\n"
    )
    (state / "queue.jsonl").write_text(json.dumps({"event_id": 42, "to": "codex"}) + "\n")
    if drained:
        (state / "queue.done").write_text("42\n")
    original = task_outbox.install_capture
    called = []

    def track(*args, **kwargs):
        called.append(True)
        return original(*args, **kwargs)

    monkeypatch.setattr(task_outbox, "install_capture", track)
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy"]
    result = _runner().invoke(main, args + (["--dry-run"] if dry_run else []))
    assert (result.exit_code == 0) == drained, result.output
    assert bool(called) == (drained and not dry_run)
    if not drained:
        assert "undrained webhook event 42" in result.stderr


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
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='task_cutovers'").fetchone():
                assert not db.execute("SELECT 1 FROM task_cutovers LIMIT 1").fetchone()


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


def test_cutover_retry_preserves_interrupted_watermark(tmp_path):
    import sqlite3
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic="test", producer_id="agy", schema_version="1.0", payload={}, skip_rbac=True)
    path = tmp_path / ".agentbus" / "task_inbox.db"
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox._conn.execute("CREATE TABLE task_cutovers (recipient TEXT, sender TEXT, source_event_id INTEGER, done_max INTEGER, timestamp TEXT)")
        inbox._conn.execute("CREATE TRIGGER reject_cutover BEFORE INSERT ON task_cutovers BEGIN SELECT RAISE(ABORT, 'interrupted'); END")
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy"]
    interrupted = _runner().invoke(main, args)
    assert interrupted.exit_code != 0
    assert "cutover watermark write failed" in interrupted.stderr
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM task_cutovers").fetchone()[0] == 0
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic="okf/handoff", producer_id="agy", schema_version="1.0",
                                 payload={"from": "agy", "to": "codex", "summary": "captured"}, skip_rbac=True)
        assert store._conn.execute("SELECT 1 FROM inbox_outbox WHERE event_id=? AND recipient=?",
                                   (event.event_id, "codex")).fetchone()
    with closing(sqlite3.connect(path)) as db:
        db.execute("DROP TRIGGER reject_cutover")
    result = _runner().invoke(main, args)
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["source_event_id"] == 1
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT source_event_id FROM task_cutovers").fetchone() == (1,)


@pytest.mark.parametrize("accept_all", [True, False])
def test_cutover_broadcast_queue_respects_runner_destinations(tmp_path, accept_all):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / ".agentbus"
    recipients = "codex, all" if accept_all else "codex"
    (state / "runner.codex.yaml").write_text(
        f"runner_id: codex\nproducer_id: codex\naccept_to: [{recipients}]\n"
        "intake:\n  mode: webhook_queue\n  queue_path: .agentbus/queue.jsonl\n"
        "  done_path: .agentbus/queue.done\n"
    )
    (state / "queue.jsonl").write_text(json.dumps({"event_id": 42, "to": "all"}) + "\n")
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy"])
    assert (result.exit_code != 0) == accept_all, result.output
    if accept_all:
        assert "undrained webhook event 42" in result.stderr


def test_cutover_retry_after_watermark_insert(tmp_path):
    import sqlite3

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store.publish(topic='test', producer_id='agy', schema_version='1.0', payload={}, skip_rbac=True)
    state = tmp_path / '.agentbus'
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    runner = _runner()
    first = runner.invoke(main, args)
    assert first.exit_code == 0, first.output
    with closing(sqlite3.connect(state / 'events.db')) as db:
        db.execute('INSERT INTO inbox_cutover_pending VALUES (?,?,?,?)', ('codex', 'agy', str((state / 'task_inbox.db').resolve()), 1))
        db.commit()
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='test', producer_id='agy', schema_version='1.0', payload={'sequence': 2}, skip_rbac=True)
        assert event.event_id == 2
    second = runner.invoke(main, args)
    assert second.exit_code == 0, second.output
    assert json.loads(second.output)['source_event_id'] == 1
    with closing(sqlite3.connect(state / 'events.db')) as db:
        assert db.execute('SELECT * FROM inbox_cutover_pending').fetchall() == []
    with closing(sqlite3.connect(state / 'task_inbox.db')) as db:
        assert db.execute('SELECT source_event_id FROM task_cutovers').fetchall() == [(1,)]


def test_cutover_dry_run_validates_new_inbox_lock_domain(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--dry-run", "--inbox"]
    invalid = tmp_path / "nested" / ".agentbus" / "new.db"
    result = _runner().invoke(main, args + [str(invalid)])
    assert result.exit_code != 0
    assert "lock domain" in result.stderr
    valid = tmp_path / "new.db"
    result = _runner().invoke(main, args + [str(valid)])
    assert result.exit_code == 0, result.output
    assert not valid.exists()


def test_cutover_standalone_runner_configs(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    config = tmp_path / "runner.yaml"
    config.write_text("runner_id: codex\nproducer_id: codex\naccept_to: [codex]\n"
                      "intake:\n  mode: webhook_queue\n  queue_path: .agentbus/queue.jsonl\n"
                      "  done_path: .agentbus/queue.done\n")
    state = tmp_path / ".agentbus"
    (state / "queue.jsonl").write_text(json.dumps({"event_id": 42, "to": "codex"}) + "\n")
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--dry-run", "--runner-config", str(config), "--runner-config", str(config)]
    result = _runner().invoke(main, args)
    assert result.exit_code != 0
    assert "undrained webhook event 42" in result.stderr
    (state / "queue.done").write_text("42\n")
    result = _runner().invoke(main, args)
    assert result.exit_code == 0, result.output


def test_cutover_dry_run_rejects_symlinked_events(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    source = tmp_path / '.agentbus' / 'events.db'
    target = source.with_name('other.db')
    source.rename(target)
    from test_runner_task_inbox import _symlink_or_skip

    _symlink_or_skip(source, str(target))
    result = _runner().invoke(main, ['task', '--workspace', str(tmp_path), 'cutover',
                                    '--recipient', 'codex', '--sender', 'agy', '--dry-run'])
    assert result.exit_code != 0
    assert 'symlink' in result.stderr


@pytest.mark.parametrize("body", [b'{bad}\n', b'{"event_id": 42}', b'\xff\n', b'{}\n'])
def test_cutover_rejects_corrupt_queue(tmp_path, body):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / ".agentbus"
    (state / "runner.codex.yaml").write_text(
        "runner_id: codex\nproducer_id: codex\naccept_to: [codex]\n"
        "intake:\n  mode: webhook_queue\n  queue_path: .agentbus/queue.jsonl\n"
        "  done_path: .agentbus/queue.done\n"
    )
    (state / "queue.jsonl").write_bytes(body)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--dry-run"])
    assert result.exit_code != 0
    assert "queue.jsonl line 1" in result.stderr


@pytest.mark.parametrize('name,content,ok', [
    ('.wake-staging.tmp', 'incomplete', True),
    ('committed.json', '{"event_id": 1, "value": NaN}', False),
    ('committed.json', '{"event_id": 42}', False),
])
def test_cutover_wake_staging_and_strict_json(tmp_path, name, content, ok):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    directory = tmp_path / '.agentbus' / 'WAKE.codex.json.d'
    directory.mkdir()
    (directory / name).write_text(content)
    if "NaN" in content:
        (tmp_path / ".agentbus" / "runner.codex.done.ids").write_text("1\n")
    result = _runner().invoke(main, ['task', '--workspace', str(tmp_path), 'cutover',
                                    '--recipient', 'codex', '--sender', 'agy', '--dry-run'])
    assert (result.exit_code == 0) == ok, result.output
    if 'NaN' in content:
        assert 'invalid JSON constant: NaN' in result.stderr
        (directory / name).write_text('{"event_id": 1, "value": 0}')
        control = _runner().invoke(main, ['task', '--workspace', str(tmp_path), 'cutover',
                                         '--recipient', 'codex', '--sender', 'agy', '--dry-run'])
        assert control.exit_code == 0, control.output


def test_cutover_checks_shared_wake_against_each_runner_ledger(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / '.agentbus'
    wake = state / 'shared.json'
    wake.write_text(json.dumps({'event_id': 42, 'to': 'codex'}))
    for name in ('one', 'two'):
        (state / f'runner.{name}.yaml').write_text(
            f'runner_id: {name}\nproducer_id: codex\naccept_to: [codex]\n'
            f'intake:\n  mode: wake_file\n  wake_file: .agentbus/shared.json\n  done_path: .agentbus/{name}.done\n')
    (state / 'one.done').write_text('42\n')
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy', '--dry-run']
    result = _runner().invoke(main, args)
    assert result.exit_code != 0 and 'undrained wake event 42' in result.stderr
    (state / 'two.done').write_text('42\n')
    result = _runner().invoke(main, args)
    assert result.exit_code == 0, result.output


def test_cutover_dry_run_checks_wal_runtime_without_mutation(tmp_path, monkeypatch):
    import sqlite3
    from agentbus import sqlite_safety

    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    source = tmp_path / ".agentbus" / "events.db"
    with closing(sqlite3.connect(source)) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    before = source.read_bytes()
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.setattr(sqlite_safety, "sqlite_runtime_safe", lambda: False)
    result = _runner().invoke(main, ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--dry-run"])
    assert result.exit_code != 0
    assert "WAL-reset" in result.stderr
    assert source.read_bytes() == before
    with closing(sqlite3.connect(source)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_cutover_default_wake_uses_owning_runner_ledger(tmp_path):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / ".agentbus"
    wake = state / "WAKE.codex.json"
    wake.write_text(json.dumps({"event_id": 42, "to": "codex"}))
    (state / "runner.other.yaml").write_text(
        "runner_id: other\nproducer_id: codex\naccept_to: [codex]\n"
        "intake:\n  mode: wake_file\n  wake_file: .agentbus/WAKE.codex.json\n  done_path: .agentbus/other.done\n"
    )
    (state / "other.done").write_text("42\n")
    args = ["task", "--workspace", str(tmp_path), "cutover", "--recipient", "codex", "--sender", "agy", "--dry-run"]
    result = _runner().invoke(main, args)
    assert result.exit_code == 0
    assert json.loads(result.output)['done_max'] == 42
    installed = _runner().invoke(main, args[:-1])
    assert installed.exit_code == 0, installed.output
    with TaskInbox(state / 'task_inbox.db', workspace=tmp_path) as inbox:
        assert inbox._conn.execute('SELECT done_max FROM task_cutovers').fetchone()[0] == 42
    explicit = _runner().invoke(main, [*args, "--wake-file", str(wake)])
    assert explicit.exit_code != 0
    assert "undrained wake event 42" in explicit.stderr
    explicit_done = _runner().invoke(main, [*args, "--wake-file", str(wake), "--done-file", str(state / "other.done")])
    assert explicit_done.exit_code == 0, explicit_done.output


@pytest.mark.parametrize('dry_run', [True, False])
def test_cutover_refuses_unaccounted_eligible_source(tmp_path, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert f'unaccounted eligible source event {event.event_id}' in result.stderr
    if not dry_run:
        import sqlite3
        with sqlite3.connect(tmp_path / '.agentbus' / 'events.db') as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN "
                                  "('inbox_capture_routes', 'inbox_cutover_pending', 'inbox_capture_insert')").fetchall()
        with closing(EventStore(tmp_path, auto_prune=False)) as store:
            store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                          payload={'from': 'agy', 'to': 'codex', 'summary': 'new work'},
                          skip_rbac=True, skip_intercept=True)


def test_cutover_accounting_holds_writer_lock_and_rolls_back(tmp_path):
    import sqlite3
    from agentbus.task_outbox import install_capture

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        db_path = tmp_path / '.agentbus' / 'events.db'
        def refuse(connection, watermark, routes):
            assert connection.in_transaction
            assert watermark == 0
            assert routes == [('codex', 'agy')]
            with sqlite3.connect(db_path, timeout=0) as concurrent:
                with pytest.raises(sqlite3.OperationalError, match='locked'):
                    concurrent.execute('BEGIN IMMEDIATE')
            raise ValueError('unaccounted')
        with pytest.raises(ValueError, match='unaccounted'):
            install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path,
                            watermark_out={}, cutover_key=('codex', 'agy', 'inbox'),
                            before_commit=refuse)
        assert not store._conn.execute("SELECT 1 FROM sqlite_master WHERE name IN "
                                       "('inbox_capture_routes', 'inbox_capture_insert', "
                                       "'inbox_cutover_pending')").fetchall()


@pytest.mark.parametrize('dry_run', [True, False])
def test_cutover_preserves_prior_route_evidence(tmp_path, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
    done = tmp_path / 'done'
    done.write_text(f'{event.event_id}\n')
    base = ['task', '--workspace', str(tmp_path), 'cutover', '--sender', 'agy']
    first = _runner().invoke(main, [*base, '--recipient', 'codex', '--done-file', str(done)])
    assert first.exit_code == 0, first.output
    import sqlite3
    inbox = tmp_path / '.agentbus' / 'task_inbox.db'
    events_db = tmp_path / '.agentbus' / 'events.db'
    with sqlite3.connect(inbox) as db:
        original = db.execute("SELECT * FROM task_cutovers WHERE recipient='codex'").fetchall()
    with sqlite3.connect(events_db) as src:
        orig_routes = src.execute("SELECT recipient, sender FROM inbox_capture_routes ORDER BY recipient, sender").fetchall()
        orig_pending = src.execute("SELECT * FROM inbox_cutover_pending ORDER BY 1, 2").fetchall()
    second = _runner().invoke(main, [*base, '--recipient', 'factory'] + (['--dry-run'] if dry_run else []))
    assert second.exit_code == 0, second.output
    with sqlite3.connect(inbox) as db:
        assert db.execute("SELECT * FROM task_cutovers WHERE recipient='codex'").fetchall() == original
        if dry_run:
            assert not db.execute("SELECT * FROM task_cutovers WHERE recipient='factory'").fetchall()
        else:
            assert db.execute("SELECT sender,source_event_id FROM task_cutovers WHERE recipient='factory'").fetchall() == [
                ('agy', json.loads(second.output)['source_event_id'])
            ]
    with sqlite3.connect(events_db) as src:
        routes_after = src.execute("SELECT recipient, sender FROM inbox_capture_routes ORDER BY recipient, sender").fetchall()
        pending_after = src.execute("SELECT * FROM inbox_cutover_pending ORDER BY 1, 2").fetchall()
        if dry_run:
            assert routes_after == orig_routes
            assert pending_after == orig_pending
        else:
            assert routes_after == sorted(set(orig_routes) | {('factory', 'agy')})


@pytest.mark.parametrize('target', ['state', 'done', 'queue'])
def test_cutover_rejects_special_evidence_files(tmp_path, target):
    if os.name == 'nt':
        pytest.skip('POSIX FIFO test')
    import subprocess
    import sys
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    ab = tmp_path / '.agentbus'
    ab.mkdir(exist_ok=True)
    queue_file = ab / 'queue.jsonl'
    (ab / 'runner.q.yaml').write_text(
        f'runner_id: q\nproducer_id: codex\naccept_to: [codex]\n'
        f'intake:\n  mode: webhook_queue\n  queue_path: {queue_file}\n'
    )
    special = {'state': ab / 'swarm.state.json', 'done': ab / 'runner.codex.done.ids', 'queue': queue_file}[target]
    os.mkfifo(special)
    command = [sys.executable, '-m', 'agentbus.cli', 'task', '--workspace', str(tmp_path),
               'cutover', '--recipient', 'codex', '--sender', 'agy', '--dry-run']
    result = subprocess.run(command, capture_output=True, text=True, timeout=15)
    assert result.returncode != 0
    assert str(special) in result.stderr and 'not a regular file' in result.stderr
    special.unlink()
    special.write_text('{"services": {}}' if target == 'state' else '')
    result = subprocess.run(command, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize('dry_run', [True, False])
@pytest.mark.parametrize('with_receipt', [False, True])
def test_cutover_rejects_outbox_bound_to_other_inbox(tmp_path, dry_run, with_receipt):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        store._conn.execute('INSERT INTO inbox_outbox_destinations VALUES (?,?,?)',
                            (event.event_id, 'codex', str(tmp_path / 'other.db')))
        store._conn.commit()
    if with_receipt:
        with TaskInbox(tmp_path / '.agentbus/task_inbox.db', workspace=tmp_path) as inbox:
            inbox.enqueue(event.event_id, 'codex', event.to_dict())
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert f'unaccounted eligible source event {event.event_id}' in result.stderr


@pytest.mark.parametrize('dry_run', [True, False])
def test_cutover_checks_existing_recipient_ledger_without_cross_recipient_credit(tmp_path, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
    state = tmp_path / '.agentbus'
    (state / 'runner.legacy.yaml').write_text(
        'runner_id: legacy\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: wake_file\n  done_path: .agentbus/legacy.done\n')
    (state / 'runner.factory.done.ids').write_text(f'{event.event_id}\n')
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'factory', '--sender', 'agy']
    args += ['--dry-run'] if dry_run else []
    result = _runner().invoke(main, args)
    assert result.exit_code != 0
    assert f'unaccounted eligible source event {event.event_id}' in result.stderr
    (state / 'legacy.done').write_text(f'{event.event_id}\n')
    result = _runner().invoke(main, args)
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize('dry_run', [True, False])
def test_repeated_cutover_rejects_foreign_binding_below_watermark(tmp_path, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    first = _runner().invoke(main, args)
    assert first.exit_code == 0, first.output
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store._conn.execute('INSERT INTO inbox_outbox_destinations VALUES (?,?,?)',
                            (event.event_id, 'codex', str(tmp_path / 'other.db')))
        store._conn.commit()
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert f'unaccounted eligible source event {event.event_id}' in result.stderr


@pytest.mark.parametrize('previous_cutover', [False, True])
@pytest.mark.parametrize('dry_run', [False, True])
def test_cutover_rejects_pending_delivery_already_completed_by_legacy(tmp_path, previous_cutover, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    if previous_cutover:
        first = _runner().invoke(main, args)
        assert first.exit_code == 0, first.output
    (tmp_path / '.agentbus' / 'runner.codex.done.ids').write_text(f'{event.event_id}\n')
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert 'legacy-completed source event' in result.stderr and 'pending delivery' in result.stderr


@pytest.mark.parametrize('dry_run', [True, False])
@pytest.mark.parametrize('stale_watermark', [False, True])
def test_cutover_refuses_history_pruned_before_capture(tmp_path, dry_run, stale_watermark):
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'pruned'},
                                 skip_rbac=True, skip_intercept=True)
        store._conn.execute('DELETE FROM events WHERE event_id=?', (event.event_id,))
        store._conn.commit()
        assert store._conn.execute("SELECT seq FROM sqlite_sequence WHERE name='events'").fetchone()[0] == event.event_id
        if stale_watermark:
            store._conn.execute("CREATE TABLE inbox_cutover_pending (recipient TEXT, sender TEXT, inbox TEXT, source_event_id INTEGER, PRIMARY KEY(recipient,sender,inbox))")
            store._conn.execute("INSERT INTO inbox_cutover_pending VALUES (?,?,?,0)",
                                ('codex', 'agy', str(tmp_path / '.agentbus' / 'task_inbox.db')))
            store._conn.commit()
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0 and 'missing event history' in result.stderr


@pytest.mark.parametrize('dry_run', [False, True])
def test_cutover_uses_explicit_done_ledger_for_selected_wake(tmp_path, dry_run):
    with closing(EventStore(tmp_path, auto_prune=False)):
        pass
    state = tmp_path / '.agentbus'
    wake = state / 'WAKE.codex.json'
    wake.write_text(json.dumps({'event_id': 42, 'to': 'codex'}))
    (state / 'runner.old.yaml').write_text(
        'runner_id: old\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: wake_file\n  wake_file: .agentbus/WAKE.codex.json\n  done_path: .agentbus/old.done\n')
    (state / 'old.done').write_text('41\n')
    explicit = state / 'reconciled.done'
    explicit.write_text('42\n')
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy',
            '--wake-file', str(wake), '--done-file', str(explicit)]
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)['done_max'] == 42


@pytest.mark.parametrize('dry_run', [False, True])
def test_cutover_does_not_credit_replaced_wake_ledger(tmp_path, dry_run):
    from agentbus.task_outbox import install_capture

    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'not completed'},
                                 skip_rbac=True, skip_intercept=True)
        store._conn.execute("UPDATE events SET verification_status='verified' WHERE event_id=?", (event.event_id,))
        store._conn.commit()
    state = tmp_path / '.agentbus'
    wake = state / 'WAKE.codex.json'
    wake.write_text(json.dumps({'event_id': 42, 'to': 'codex'}))
    (state / 'runner.old.yaml').write_text(
        'runner_id: old\nproducer_id: codex\naccept_to: [codex]\n'
        'intake:\n  mode: wake_file\n  wake_file: .agentbus/WAKE.codex.json\n  done_path: .agentbus/old.done\n')
    (state / 'old.done').write_text(f'{event.event_id}\n42\n')
    explicit = state / 'reconciled.done'
    explicit.write_text('42\n')
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy',
            '--wake-file', str(wake), '--done-file', str(explicit)]
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert f'unaccounted eligible source event {event.event_id}' in result.stderr


@pytest.mark.parametrize('status,allowed', [('READY', False), ('CLAIMED', False), ('QUARANTINE', False), ('DONE', True), ('CANCELLED', True)])
@pytest.mark.parametrize('dry_run', [True, False])
def test_cutover_checks_inbox_copy_for_legacy_completed_event(tmp_path, status, allowed, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    path = tmp_path / '.agentbus' / 'task_inbox.db'
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        import hashlib
        body = store._conn.execute('SELECT envelope_json FROM inbox_outbox WHERE event_id=?', (event.event_id,)).fetchone()[0]
        digest = hashlib.sha256(body.encode('utf-8')).hexdigest()
        store._conn.execute("UPDATE inbox_outbox SET state='DELIVERED', envelope_digest=? WHERE event_id=?", (digest, event.event_id))
        store._conn.execute('INSERT INTO inbox_outbox_destinations VALUES (?,?,?)', (event.event_id, 'codex', str(path)))
        store._conn.commit()
    with TaskInbox(path, workspace=tmp_path) as inbox:
        inbox.enqueue(event.event_id, 'codex', event.to_dict())
        if status in {'CLAIMED', 'QUARANTINE', 'DONE'}:
            claim = inbox.claim('codex', 'worker', lease_ms=60000)
            assert claim is not None
            if status == 'QUARANTINE':
                assert inbox.quarantine_claim(claim, actor='worker', reason='review')
            elif status == 'DONE':
                assert inbox.complete(claim)
        elif status == 'CANCELLED':
            inbox._conn.execute("UPDATE task_inbox SET status='CANCELLED' WHERE event_id=?", (event.event_id,))
    with TaskInbox(path, workspace=tmp_path) as inbox:
        receipt = inbox._conn.execute('SELECT envelope_json FROM task_inbox WHERE event_id=?', (event.event_id,)).fetchone()[0]
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        store._conn.execute('UPDATE inbox_outbox SET envelope_json=?,envelope_digest=? WHERE event_id=?',
                            (receipt, hashlib.sha256(receipt.encode('utf-8')).hexdigest(), event.event_id))
        store._conn.commit()
    (tmp_path / '.agentbus' / 'runner.codex.done.ids').write_text(f'{event.event_id}\n')
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert (result.exit_code == 0) == allowed, result.output
    if not allowed:
        assert 'legacy-completed source event' in result.stderr and 'inbox copy' in result.stderr


@pytest.mark.parametrize('case', ['matching', 'missing', 'mismatch'])
@pytest.mark.parametrize('dry_run', [True, False])
@pytest.mark.parametrize('previous_cutover', [True, False])
def test_cutover_requires_evidence_for_delivered_outbox(tmp_path, case, dry_run, previous_cutover):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    path = tmp_path / '.agentbus' / 'task_inbox.db'
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    if previous_cutover:
        initial = _runner().invoke(main, args)
        assert initial.exit_code == 0, initial.output
    if case == 'mismatch':
        with closing(EventStore(tmp_path, auto_prune=False)) as store:
            store._conn.execute("UPDATE inbox_outbox SET envelope_digest=? WHERE event_id=?", ('0' * 64, event.event_id))
            store._conn.commit()
    if case == 'missing':
        path.unlink()
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert (result.exit_code == 0) == (case == 'matching'), result.output
    if case != 'matching':
        assert 'no matching inbox evidence' in result.stderr


def test_cutover_accepts_matching_retained_completion_evidence(tmp_path):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    path = tmp_path / '.agentbus' / 'task_inbox.db'
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, path, workspace=tmp_path) == 1
    with TaskInbox(path, workspace=tmp_path) as inbox:
        row = inbox._conn.execute('SELECT task_id,event_id,recipient,envelope_json FROM task_inbox').fetchone()
        inbox._conn.execute('CREATE TABLE task_restore_completions(evidence_digest TEXT PRIMARY KEY, task_id INTEGER, event_id INTEGER, recipient TEXT, envelope_json TEXT, detail_json TEXT)')
        inbox._conn.execute("INSERT INTO task_restore_completions VALUES('evidence',?,?,?,?, '{}')", tuple(row))
        inbox._conn.execute('DELETE FROM task_audit WHERE task_id=?', (row[0],))
        inbox._conn.execute('DELETE FROM task_inbox WHERE task_id=?', (row[0],))
    result = _runner().invoke(main, ['task', '--workspace', str(tmp_path), 'cutover',
                                    '--recipient', 'codex', '--sender', 'agy', '--dry-run'])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize('dry_run', [True, False])
def test_cutover_rejects_delivered_event_bound_to_another_inbox(tmp_path, dry_run):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity
    from agentbus.task_outbox import install_capture, route_pending

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    other = tmp_path / 'other.db'
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        install_capture(store._conn, [('codex', 'agy')], workspace=tmp_path)
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
        assert route_pending(store._conn, other, workspace=tmp_path) == 1
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    assert result.exit_code != 0
    assert f'delivered source event {event.event_id}' in result.stderr and 'bound to another inbox' in result.stderr


@pytest.mark.parametrize('dry_run', [True, False])
@pytest.mark.parametrize('matching', [True, False])
def test_cutover_checks_unbound_receipt_against_source(tmp_path, dry_run, matching):
    from agentbus.identity import bootstrap_workspace_identity, enroll_identity

    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, 'agy', capabilities=('message',), topics=('okf/handoff',))
    with closing(EventStore(tmp_path, auto_prune=False)) as store:
        event, _ = store.publish(topic='okf/handoff', producer_id='agy', schema_version='1.0',
                                 payload={'from': 'agy', 'to': 'codex', 'summary': 'work'},
                                 skip_rbac=True, skip_intercept=True)
    envelope = event.to_dict()
    if not matching:
        envelope['payload'] = {'from': 'agy', 'to': 'codex', 'summary': 'different work'}
    with TaskInbox(tmp_path / '.agentbus' / 'task_inbox.db', workspace=tmp_path) as inbox:
        inbox.enqueue(event.event_id, 'codex', envelope)
    args = ['task', '--workspace', str(tmp_path), 'cutover', '--recipient', 'codex', '--sender', 'agy']
    result = _runner().invoke(main, args + (['--dry-run'] if dry_run else []))
    if matching:
        assert result.exit_code == 0, result.output
    else:
        assert result.exit_code != 0 and 'mismatched inbox evidence' in result.stderr
