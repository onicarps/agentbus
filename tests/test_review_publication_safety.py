"""Regression evidence for the bounded 63922 review assignment."""

import os
import shutil
import signal
import sqlite3
import subprocess
import sys
from contextlib import closing

import pytest

from agentbus.store import EventStore
from agentbus.source_connection import open_source_connection
from agentbus.identity import bootstrap_workspace_identity, enroll_identity
from agentbus.task_backup import backup_paired_databases
from agentbus.task_inbox import TaskInbox
from agentbus.task_outbox import install_capture, route_pending
from experiments.inbox_shadow.errors import PrototypeError
from experiments.inbox_shadow.fixture import (
    SOURCE_SCHEMA,
    SHADOW_SCHEMA,
    close_and_harden,
    create_exclusive_db,
    create_private_root,
    create_same_store_fixture,
    create_split_store_fixture,
    make_private_subdir,
)
from experiments.inbox_shadow.runner import cleanup_fixture


def test_cleanup_refuses_unowned_matching_private_directory(tmp_path):
    root = tmp_path / "agentbus-inbox-shadow-not-owned"
    root.mkdir(mode=0o700)
    keep = root / "keep"
    keep.write_text("not a fixture")
    with pytest.raises(PrototypeError, match="owned|identity"):
        cleanup_fixture(root)
    assert keep.read_text() == "not a fixture"


def test_cleanup_refuses_replaced_owned_root(tmp_path):
    root = create_private_root(base=tmp_path)
    retained = root.with_name("retained-original")
    root.rename(retained)
    root.mkdir(mode=0o700)
    (root / "keep").write_text("replacement")
    with pytest.raises(PrototypeError, match="identity"):
        cleanup_fixture(root)
    assert (root / "keep").read_text() == "replacement"
    shutil.rmtree(retained)


@pytest.mark.skipif(os.name != "posix", reason="SIGKILL crash child is POSIX-only")
def test_child_refuses_compatible_nonfixture_without_writing(tmp_path):
    source = tmp_path / "store.db"
    close_and_harden(create_exclusive_db(source, SOURCE_SCHEMA + SHADOW_SCHEMA), source)
    before = source.read_bytes()
    proc = subprocess.Popen(
        [sys.executable, "-m", "experiments.inbox_shadow.sim_child",
         "--mode", "same_store", "--boundary", "post_commit",
         "--source-db", str(source), "--event-id", "202",
         "--recipient", "codex_probe", "--marker", "synthetic",
         "--ready-file", str(tmp_path / "ready-post_commit.json")],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        try:
            proc.communicate(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate(timeout=5)
        assert proc.returncode == 2
        assert source.read_bytes() == before
        assert not (tmp_path / "ready-post_commit.json").exists()
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate(timeout=5)


@pytest.mark.skipif(os.name != "posix", reason="crash child is POSIX-only")
@pytest.mark.parametrize("mode", ["same_store", "split_store"])
@pytest.mark.parametrize("damage", [
    "replaced_source", "missing_source", "symlink_source", "hardlink_source",
    "outside_ready", "existing_ready", "symlink_ready_tmp", "bad_manifest",
    "different_shadow",
])
def test_child_validates_every_path_before_opening_any_database(tmp_path, monkeypatch, mode, damage):
    from experiments.inbox_shadow import sim_child

    root = create_private_root(base=tmp_path)
    directory = make_private_subdir(root, mode)
    factory = create_same_store_fixture if mode == "same_store" else create_split_store_fixture
    fixture = factory(directory, run_token="adversarial")
    boundary, event_id = fixture.boundaries[1]
    source, shadow = fixture.source_db, fixture.shadow_db
    ready = directory / f"ready-{boundary}.json"
    outside = tmp_path / "unrelated"
    outside.write_bytes(b"must remain unchanged")
    if damage == "replaced_source":
        old = source.with_suffix(".original")
        source.rename(old)
        shutil.copyfile(old, source)
    elif damage == "missing_source":
        source.unlink()
    elif damage in ("symlink_source", "hardlink_source"):
        source.unlink()
        if damage == "symlink_source":
            source.symlink_to(outside)
        else:
            source.hardlink_to(outside)
    elif damage == "outside_ready":
        ready = tmp_path / ready.name
    elif damage == "existing_ready":
        ready.write_text("do not overwrite")
    elif damage == "symlink_ready_tmp":
        ready.with_name(ready.name + ".tmp").symlink_to(outside)
    elif damage == "bad_manifest":
        fixture.manifest_path.write_text("{}")
    else:
        if mode == "same_store":
            pytest.skip("same-store has no separate shadow argument")
        shadow = outside
    def no_open(*a, **k):
        raise AssertionError("opened a database before validating all fixture paths")
    monkeypatch.setattr(sim_child, "_connect", no_open)
    args = ["--mode", mode, "--boundary", boundary, "--source-db", str(source),
            "--shadow-db", str(shadow), "--event-id", str(event_id),
            "--recipient", fixture.recipient, "--marker", "synthetic", "--ready-file", str(ready)]
    assert sim_child.main(args) == 2
    assert outside.read_bytes() == b"must remain unchanged"
    if damage == "existing_ready":
        assert ready.read_text() == "do not overwrite"
    else:
        assert not ready.exists()


def test_child_database_open_never_creates_missing_file(tmp_path):
    from experiments.inbox_shadow.sim_child import _connect

    missing = tmp_path / "missing.db"
    with pytest.raises(sqlite3.OperationalError):
        _connect(missing)
    assert not missing.exists()


@pytest.mark.parametrize("damage", ["payload", "predecessor"])
def test_backup_refuses_invalid_event_chain_before_publication(tmp_path, damage):
    inbox = tmp_path / "inbox.db"
    target = tmp_path / "backup"
    with EventStore(tmp_path, auto_prune=False) as store:
        ids = [store.publish(topic="test", producer_id="codex", schema_version="1.0",
                             payload={"n": n}, skip_rbac=True)[0].event_id for n in range(3)]
        if damage == "payload":
            store._conn.execute("UPDATE events SET payload='{}' WHERE event_id=?", (ids[-1],))
        else:
            store._conn.execute("DELETE FROM events WHERE event_id=?", (ids[1],))
        store._conn.commit()
        assert store._conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        with TaskInbox(inbox):
            pass
        with pytest.raises(ValueError, match="event chain"):
            backup_paired_databases(store.db_path, inbox, target)
    assert not target.exists()
    assert not list(tmp_path.glob(".agentbus-backup-*"))


@pytest.mark.skipif(sys.version_info < (3, 12), reason="native autocommit added in 3.12")
@pytest.mark.parametrize("autocommit", [True, sqlite3.LEGACY_TRANSACTION_CONTROL] if sys.version_info >= (3, 12) else [True])
@pytest.mark.parametrize("fail", [False, True])
def test_raw_capture_install_finalizes_explicit_transaction(tmp_path, monkeypatch, autocommit, fail):
    from agentbus import task_outbox

    with EventStore(tmp_path, auto_prune=False) as store:
        path = store.db_path
    with closing(open_source_connection(tmp_path, autocommit=autocommit)) as conn:
        if fail:
            def reject(_conn):
                raise RuntimeError("injected install interruption")
            monkeypatch.setattr(task_outbox, "_routing_indexes", reject)
            with pytest.raises(RuntimeError, match="interruption"):
                install_capture(conn, [("codex", "agy")])
        else:
            install_capture(conn, [("codex", "agy")])
        assert not conn.in_transaction
        with closing(sqlite3.connect(path, timeout=0)) as other:
            assert bool(other.execute("SELECT 1 FROM sqlite_master WHERE name='inbox_outbox'").fetchone()) is not fail
            other.execute("BEGIN IMMEDIATE")
            other.rollback()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="native autocommit added in 3.12")
def test_raw_autocommit_router_finalizes_all_reservations(tmp_path):
    bootstrap_workspace_identity(tmp_path)
    enroll_identity(tmp_path, "agy", capabilities=("message",), topics=("okf/handoff",))
    with EventStore(tmp_path, auto_prune=False) as store:
        install_capture(store._conn, [("codex", "agy")])
        event, _ = store.publish(
            topic="okf/handoff", producer_id="agy", schema_version="1.0",
            payload={"from": "agy", "to": "codex", "summary": "work"},
            skip_rbac=True, skip_intercept=True,
        )
        assert event.verification_status == "verified"
        path = store.db_path
    with closing(open_source_connection(tmp_path, autocommit=True)) as conn:
        assert route_pending(conn, tmp_path / "inbox.db", workspace=tmp_path) == 1
        assert not conn.in_transaction
        with closing(sqlite3.connect(path, timeout=0)) as other:
            assert other.execute("SELECT state FROM inbox_outbox").fetchone() == ("DELIVERED",)
            other.execute("BEGIN IMMEDIATE")
            other.rollback()


@pytest.mark.skipif(os.name != "posix", reason="abrupt process interruption requires POSIX")
def test_shadow_abrupt_publication_never_exposes_two_links(tmp_path):
    """Exit at the exact link/unlink window, or after an atomic no-replace move."""
    code = """
import os, sys
from pathlib import Path
from agentbus import task_shadow
path = Path(sys.argv[1])
if hasattr(task_shadow, '_publish_noreplace'):
    publish = task_shadow._publish_noreplace
    def stop(source, target):
        publish(source, target)
        os.kill(os.getpid(), 9)
    task_shadow._publish_noreplace = stop
else:
    link = os.link
    def stop(source, target):
        link(source, target)
        os.kill(os.getpid(), 9)
    os.link = stop
task_shadow.initialize_shadow(path)
"""
    target = tmp_path / "shadow.db"
    proc = subprocess.run([sys.executable, "-c", code, str(target)], timeout=15, check=False)
    assert proc.returncode == -signal.SIGKILL
    assert target.stat().st_nlink == 1
    with TaskInbox(target) as inbox:
        assert inbox._conn.execute("SELECT * FROM task_shadow_mode").fetchone()
        with pytest.raises(ValueError, match="claims are disabled"):
            inbox.claim("codex", "worker")


@pytest.mark.parametrize("failure", ["harden", "commit", "seed_observer", "seed_legacy"])
def test_fixture_failure_closes_connection_without_partial_seed(tmp_path, monkeypatch, failure):
    from experiments.inbox_shadow import fixture

    connect = sqlite3.connect
    connections = []
    class Tracked(sqlite3.Connection):
        fail_commit = False
        def commit(self):
            if self.fail_commit:
                raise OSError("injected commit error")
            return super().commit()
    def tracked(path):
        conn = connect(path, factory=Tracked)
        connections.append(conn)
        return conn
    monkeypatch.setattr(fixture.sqlite3, "connect", tracked)
    path = tmp_path / "fixture.db"
    if failure == "harden":
        monkeypatch.setattr(fixture, "harden_file_permissions",
                            lambda path: (_ for _ in ()).throw(OSError("injected harden error")))
        with pytest.raises(OSError, match="injected"):
            fixture.create_exclusive_db(path, fixture.SOURCE_SCHEMA)
    elif failure == "commit":
        conn = fixture.create_exclusive_db(path, fixture.SOURCE_SCHEMA)
        conn.execute("INSERT INTO events(topic,producer_id,timestamp,schema_version,payload) VALUES('t','p','now','1','{}')")
        conn.fail_commit = True
        with pytest.raises(OSError, match="injected"):
            fixture.close_and_harden(conn, path)
        with closing(connect(path)) as reader:
            assert reader.execute("SELECT count(*) FROM events").fetchone()[0] == 0
    else:
        insert = fixture.insert_events
        def partial(conn, events):
            insert(conn, list(events)[:1])
            raise OSError("injected seed error")
        monkeypatch.setattr(fixture, "insert_events", partial)
        root = fixture.create_private_root(base=tmp_path)
        target = fixture.make_private_subdir(root, "seed")
        factory = fixture.create_observer_fixture if failure == "seed_observer" else fixture.create_legacy_fixture
        with pytest.raises(OSError, match="injected"):
            factory(target, run_token="seed")
        path = target / ("source.db" if failure == "seed_observer" else ".agentbus/events.db")
        with closing(connect(path)) as reader:
            assert reader.execute("SELECT count(*) FROM events").fetchone()[0] == 0
    assert connections
    for conn in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            conn.execute("SELECT 1")
