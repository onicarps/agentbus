"""Shadow guard and coverage oracle against real capture triggers."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from agentbus.runner.wait_store import WaitPredicate, WaitRegistration, WaitStore
from agentbus.store import EventStore
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending
from agentbus.task_shadow import initialize_shadow, verify_inbox_shadow_parity


def _save_resume_wait(workspace: Path, recipient: str) -> str:
    # The router targets a RESUME only through a durable wait owned by the recipient.
    wait_id = f"wait-{recipient}"
    WaitStore(workspace).save(WaitRegistration(
        wait_id=wait_id, runner_id=f"runner-{recipient}", producer_id=recipient, chain_key="1",
        origin_event_id=1, suspended_at="", timeout_at="", reason="", predicate=WaitPredicate(),
    ))
    return wait_id


@pytest.mark.parametrize("symlink", [False, True])
def test_shadow_containment_is_checked_before_creating_parents(tmp_path, symlink):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside"
    path = outside / "new" / "shadow.db"
    if symlink:
        outside.mkdir()
        alias = workspace / "alias"
        try:
            alias.symlink_to(outside, target_is_directory=True)
        except OSError as exc:
            pytest.skip(f"symlinks unavailable: {exc}")
        path = alias / "new" / "shadow.db"
    with pytest.raises(ValueError, match="outside.*workspace"):
        initialize_shadow(path, workspace=workspace)
    assert not path.parent.exists()


def test_shadow_is_absent_until_marked_database_is_linked(tmp_path, monkeypatch):
    from agentbus import task_shadow

    path = tmp_path / "shadow.db"
    original = TaskInbox._write
    observed = []
    def observe(self, operation):
        if operation.__name__ == "mark":
            assert not path.exists()
            observed.append(True)
        result = original(self, operation)
        if operation.__name__ == "mark":
            assert not path.exists()
        return result
    monkeypatch.setattr(task_shadow.TaskInbox, "_write", observe)
    initialize_shadow(path)
    assert observed == [True]
    assert not list(tmp_path.glob(".shadow.db.init-*"))
    assert path.stat().st_nlink == 1
    with TaskInbox(path) as inbox:
        with pytest.raises(ValueError, match="claims are disabled"):
            inbox.claim("codex", "worker")


def test_shadow_publication_loses_race_without_overwriting_winner(tmp_path, monkeypatch):
    from agentbus import task_shadow

    path = tmp_path / "shadow.db"
    link = task_shadow._publish_noreplace
    def publish(source, target):
        if target == path:
            path.write_bytes(b"unrelated winner")
        return link(source, target)

    monkeypatch.setattr(task_shadow, "_publish_noreplace", publish)
    with pytest.raises(ValueError, match="must not exist"):
        initialize_shadow(path)
    assert path.read_bytes() == b"unrelated winner"
    assert path.stat().st_nlink == 1
    assert not list(tmp_path.glob(".shadow.db.init-*"))


def test_shadow_failure_removes_private_database_and_sidecars(tmp_path, monkeypatch):
    from agentbus import task_shadow

    def fail_mark(self, operation):
        staged = Path(self._conn.execute("PRAGMA database_list").fetchone()[2])
        for suffix in ("-journal",):
            Path(str(staged) + suffix).write_bytes(b"partial")
        raise RuntimeError("initialization interrupted")
    # Fail after TaskInbox construction so a real initialized WAL database exists.
    original = TaskInbox._write
    def write(self, operation):
        return fail_mark(self, operation) if operation.__name__ == "mark" else original(self, operation)
    monkeypatch.setattr(task_shadow.TaskInbox, "_write", write)
    with pytest.raises(RuntimeError, match="initialization interrupted"):
        initialize_shadow(tmp_path / "shadow.db")
    assert [p.name for p in tmp_path.iterdir()] == ["shadow.db.init.lock"]


def test_shadow_refuses_unsupported_atomic_publication_without_fallback(tmp_path, monkeypatch):
    import errno

    from agentbus import task_shadow

    source, target = tmp_path / "source", tmp_path / "target"
    source.write_bytes(b"complete staged file")
    monkeypatch.setattr(task_shadow.sys, "platform", "unsupported")
    with pytest.raises(OSError) as caught:
        task_shadow._publish_noreplace(source, target)
    assert caught.value.errno == errno.ENOTSUP
    assert source.read_bytes() == b"complete staged file"
    assert source.stat().st_nlink == 1
    assert not target.exists()


def test_parity_oracle_routes_and_detects_damage(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        install_capture(store._conn, [("codex", "agy"), ("pi", "agy")])
        with TaskInbox(path):
            pass
        for number in range(300):
            for recipient in ("codex", "pi"):
                payload = {"from": "agy", "to": recipient, "summary": f"task {number}"}
                if number == 1:
                    payload["resume"] = {"event_id": 1, "wait_id": _save_resume_wait(tmp_path, recipient)}
                store._conn.execute(
                    "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) VALUES(?,?,?,?,?,?,?,?)",
                    ("okf/handoff", "agy", "2026-01-01", "1.0", json.dumps(payload), "PUBLISHED", "verified",
                     json.dumps(signed_handoff(payload))),
                )
        store._conn.commit()
        for _ in range(6):
            route_pending(store._conn, workspace=tmp_path, inbox_path=path, limit=100, high_water_mark=1000)
        with TaskInbox(path) as inbox:
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 600
            assert {tuple(row) for row in inbox._conn.execute(
                "SELECT recipient, target_runner FROM task_inbox WHERE json_type(envelope_json, '$.payload.resume') = 'object'"
            )} == {("codex", "runner-codex"), ("pi", "runner-pi")}
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox WHERE json_type(envelope_json, '$.payload.resume') IS NULL AND target_runner IS NULL").fetchone()[0] == 598
            assert not inbox._conn.execute("SELECT 1 FROM sqlite_master WHERE name='task_shadow_mode'").fetchone()
            report = verify_inbox_shadow_parity(store._conn, inbox._conn)
            assert not any(vars(report).values())
            store._conn.execute("UPDATE inbox_outbox SET envelope_json=NULL WHERE state='DELIVERED'")
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox._conn)).values())
            key1 = tuple(inbox._conn.execute("SELECT event_id,recipient FROM task_inbox WHERE task_id=1").fetchone())
            key2 = tuple(inbox._conn.execute("SELECT event_id,recipient FROM task_inbox WHERE task_id=2").fetchone())
            key3 = tuple(inbox._conn.execute("SELECT event_id,recipient FROM task_inbox WHERE task_id=3").fetchone())
            key4 = tuple(inbox._conn.execute("SELECT event_id,recipient FROM task_inbox WHERE task_id=4").fetchone())
            inbox._conn.execute("UPDATE task_inbox SET envelope_json='{}' WHERE task_id=1")
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).digest_mismatch == (key1,)
            inbox._conn.execute("PRAGMA foreign_keys=OFF")
            inbox._conn.execute("DELETE FROM task_inbox WHERE task_id=2")
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).missing_inbox == (key2,)
            inbox._conn.execute("UPDATE task_inbox SET status='QUARANTINE' WHERE task_id=3")
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).state_divergence == (key3,)
            store._conn.execute("DELETE FROM inbox_outbox WHERE event_id=? AND recipient=?", key4)
            assert verify_inbox_shadow_parity(store._conn, inbox._conn).orphan_inbox == (key4,)
        with pytest.raises(ValueError, match="must not exist"):
            initialize_shadow(path)
    finally:
        store.close()


def test_shadow_detects_missing_capture(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        initialize_shadow(path)
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2026-01-01", "1.0", json.dumps({"from": "agy", "to": "codex", "summary": "work"}), "PUBLISHED", "verified"),
        )
        event_id = store._conn.execute("SELECT MAX(event_id) FROM events").fetchone()[0]
        store._conn.execute("DELETE FROM inbox_outbox")
        store._conn.commit()
        with closing(sqlite3.connect(path)) as inbox:
            assert verify_inbox_shadow_parity(store._conn, inbox).missing_capture == ((event_id, "codex"),)
    finally:
        store.close()


def test_shadow_detects_unexpected_capture(tmp_path: Path) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        initialize_shadow(path)
        store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status) VALUES(?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2026-01-01", "1.0", json.dumps({"from": "agy", "to": "codex", "summary": "work"}), "PUBLISHED", "verified"),
        )
        event_id = store._conn.execute("SELECT MAX(event_id) FROM events").fetchone()[0]
        store._conn.execute(
            "INSERT INTO inbox_outbox(event_id,recipient,state,envelope_json) "
            "SELECT event_id,'factory',state,envelope_json FROM inbox_outbox WHERE event_id=? AND recipient='codex'",
            (event_id,),
        )
        store._conn.commit()
        with TaskInbox(path) as inbox:
            report = verify_inbox_shadow_parity(store._conn, inbox._conn)
            assert report.unexpected_capture == ((event_id, "factory"),)
    finally:
        store.close()


def test_watermark_and_route_archetypes(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        def insert(payload: dict, status: str = "PUBLISHED", verification: str = "verified") -> int:
            cursor = store._conn.execute(
                "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) VALUES(?,?,?,?,?,?,?,?)",
                ("okf/handoff", "agy", "2026-01-01", "1.0", json.dumps(payload), status, verification,
                 json.dumps(signed_handoff(payload)) if verification == "verified" else None),
            )
            return cursor.lastrowid

        historical = insert({"from": "agy", "to": "codex", "summary": "old"})
        store._conn.commit()
        install_capture(store._conn, [("codex", "agy"), ("pi", "agy")])
        with TaskInbox(path):
            pass
        approval = insert({"from": "agy", "to": "codex", "summary": "approve"}, "PENDING_APPROVAL")
        broadcast = insert({"from": "agy", "to": "*", "summary": "broadcast"})
        multi = insert({"from": "agy", "to": "codex, pi", "summary": "multi-recipient"})
        assert store._conn.execute("SELECT count(*) FROM event_recipients WHERE event_id IN (?,?)",
                                   (broadcast, multi)).fetchone()[0] == 0
        insert({"from": "agy", "to": "pi", "summary": "resume",
                "resume": {"event_id": 1, "wait_id": _save_resume_wait(tmp_path, "pi")}})
        insert({"from": "agy", "to": "codex", "summary": "RUNNER_ACK: control"})
        insert({"from": "agy", "to": "codex", "summary": "unverified"}, verification="legacy_unverified")
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox WHERE event_id=?", (approval,)).fetchone()[0] == 0
        store._conn.execute("UPDATE events SET status='PUBLISHED' WHERE event_id=?", (approval,))
        store._conn.commit()
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 2
        with closing(sqlite3.connect(path)) as inbox:
            assert {tuple(row) for row in inbox.execute(
                "SELECT recipient, target_runner FROM task_inbox"
            )} == {("codex", None), ("pi", "runner-pi")}
            assert verify_inbox_shadow_parity(store._conn, inbox).missing_capture == ((historical, "codex"),)
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox, since_event_id=historical)).values())
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox, since_event_id=approval)).values())
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox, since_event_id=1 << 80)).values())
            with pytest.raises(ValueError, match="since_event_id"):
                verify_inbox_shadow_parity(store._conn, inbox, since_event_id=-1)
        assert store._conn.execute("SELECT count(*) FROM inbox_outbox").fetchone()[0] == 2
    finally:
        store.close()


def test_untargeted_resume_is_quarantined_and_parity_stays_clean(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        install_capture(store._conn, [("codex", "agy")])
        with TaskInbox(path):
            pass
        _save_resume_wait(tmp_path, "codex")
        payload = {"from": "agy", "to": "codex", "summary": "resume", "resume": {"event_id": 1}}
        event_id = store._conn.execute(
            "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) VALUES(?,?,?,?,?,?,?,?)",
            ("okf/handoff", "agy", "2026-01-01", "1.0", json.dumps(payload), "PUBLISHED", "verified",
             json.dumps(signed_handoff(payload))),
        ).lastrowid
        store._conn.commit()
        assert store._conn.execute(
            "SELECT routing_type FROM event_recipients WHERE event_id=?", (event_id,)
        ).fetchone()[0] == "RESUME"
        assert route_pending(store._conn, workspace=tmp_path, inbox_path=path) == 0
        # A resume without a wait cannot be targeted, so it is retained for an
        # operator instead of being delivered to any runner of the recipient.
        assert store._conn.execute(
            "SELECT state FROM inbox_outbox WHERE event_id=? AND recipient='codex'", (event_id,)
        ).fetchone()[0] == "QUARANTINED_DETACHED"
        assert store._conn.execute(
            "SELECT resolution FROM inbox_outbox_quarantine WHERE event_id=? AND recipient='codex'", (event_id,)
        ).fetchone()[0] == "OPEN"
        assert store._conn.execute(
            "SELECT reason FROM inbox_outbox_audit WHERE event_id=? AND operation='quarantine'", (event_id,)
        ).fetchone()[0] == "missing_resume_wait_id"
        with TaskInbox(path) as inbox:
            assert inbox._conn.execute("SELECT count(*) FROM task_inbox").fetchone()[0] == 0
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox._conn)).values())
    finally:
        store.close()


def test_shadow_rejects_existing_empty_inbox(tmp_path: Path) -> None:
    path = tmp_path / "inbox.db"
    with TaskInbox(path):
        pass
    with pytest.raises(ValueError, match="must not exist"):
        initialize_shadow(path)
    with TaskInbox(path) as inbox:
        assert not inbox._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='task_shadow_mode'"
        ).fetchone()


def test_shadow_initialization_cleans_up_on_failure(tmp_path, monkeypatch):
    from agentbus import task_shadow

    path = tmp_path / "shadow.db"
    original = task_shadow.TaskInbox._write
    def fail_mark(self, operation):
        if operation.__name__ == "mark":
            raise RuntimeError("mark failed")
        return original(self, operation)

    monkeypatch.setattr(task_shadow.TaskInbox, "_write", fail_mark)
    with pytest.raises(RuntimeError, match="mark failed"):
        initialize_shadow(path)
    assert not any(Path(str(path) + suffix).exists() for suffix in ("", "-wal", "-shm", "-journal"))
    monkeypatch.setattr(task_shadow.TaskInbox, "_write", original)
    initialize_shadow(path)


def test_shadow_matches_sqlite_json_and_whitespace(tmp_path: Path, signed_handoff) -> None:
    store = EventStore(tmp_path, auto_prune=False)
    path = tmp_path / "shadow.db"
    try:
        install_capture(store._conn, [("codex", "agy"), ("factory", "agy")])
        with TaskInbox(path):
            pass
        for payload in (
            '{"from":"agy","to":"codex,\\tfactory","summary":"work"}',
            '{"from":"agy","to":"codex","summary":"work","value":NaN}',
            '{"from":"agy","to":"codex","summary":"\\nRUNNER_ACK work"}',
            '{"from":"agy","to":"codex","summary":"work"}',
            '{"from":"agy","to":"codex","summary":"\\t"}',
            '{"from":"agy","to":"codex","summary":"\\tRUNNER_ACK work"}',
            '{"from":"agy","to":"codex","summary":"\\tordinary work"}',
            '{"from":"agy","to":"codex","summary":"\\u0000work"}',
            '{"from":"agy","to":"codex","summary":"\\t\\u0000work"}',
            '{"from":"agy","to":"codex","summary":"work\\u0000tail"}',
        ):
            store._conn.execute(
                "INSERT INTO events(topic,producer_id,timestamp,schema_version,payload,status,verification_status,identity_envelope) VALUES(?,?,?,?,?,?,?,?)",
                ("okf/handoff", "agy", "2026-01-01", "1.0", payload, "PUBLISHED", "verified",
                 json.dumps(signed_handoff(json.loads(payload))) if "NaN" not in payload else None),
            )
        store._conn.commit()
        route_pending(store._conn, workspace=tmp_path, inbox_path=path, limit=100, high_water_mark=1000)
        with TaskInbox(path) as inbox:
            assert not any(vars(verify_inbox_shadow_parity(store._conn, inbox._conn)).values())
            # ASCII-whitespace-prefixed controls and blank summaries are not
            # runnable; ordinary handoffs retain their original event keys.
            expected = [(4, "codex"), (7, "codex"), (10, "codex")]
            assert [tuple(row) for row in store._conn.execute(
                "SELECT event_id,recipient FROM inbox_outbox ORDER BY event_id,recipient"
            )] == expected
            assert [tuple(row) for row in inbox._conn.execute(
                "SELECT event_id,recipient FROM task_inbox ORDER BY event_id,recipient"
            )] == expected
    finally:
        store.close()


def test_shadow_recovers_failed_publication_directory_sync(tmp_path, monkeypatch):
    from agentbus import task_shadow

    path = tmp_path / "recover.db"
    sync = task_shadow.sync_directory
    calls = []

    def interrupted(directory):
        calls.append(directory)
        if path.exists() and len(calls) == 1:
            raise OSError("interrupted sync")
        sync(directory)

    monkeypatch.setattr(task_shadow, "sync_directory", interrupted)
    with pytest.raises(OSError, match="interrupted sync"):
        initialize_shadow(path)
    assert path.exists()
    initialize_shadow(path)
    with pytest.raises(ValueError, match="must not exist"):
        initialize_shadow(path)


def test_shadow_recovers_final_sync_with_receipt_and_rejects_other_database(tmp_path, monkeypatch):
    from agentbus import task_shadow

    path = tmp_path / "recover.db"
    marker = tmp_path / ".recover.db.init.pending.json"
    receipt = tmp_path / ".recover.db.init.receipt.json"
    sync = task_shadow.sync_directory
    failed = False

    def interrupted(directory):
        nonlocal failed
        if path.exists() and receipt.exists() and not marker.exists() and not failed:
            failed = True
            raise OSError("final sync interrupted")
        sync(directory)

    monkeypatch.setattr(task_shadow, "sync_directory", interrupted)
    with pytest.raises(OSError, match="final sync interrupted"):
        initialize_shadow(path)
    assert failed and receipt.is_file() and not marker.exists()
    original = path.read_bytes()
    path.unlink()
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE unrelated (id INTEGER)")
    with pytest.raises(ValueError, match="must not exist"):
        initialize_shadow(path)
    path.write_bytes(original)
    initialize_shadow(path)
    assert not receipt.exists()
    with pytest.raises(ValueError, match="must not exist"):
        initialize_shadow(path)
