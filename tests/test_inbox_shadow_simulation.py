"""Focused tests for the same-store and split-store SIGKILL simulations."""

from __future__ import annotations

import dataclasses
import os
import sqlite3
import stat
from contextlib import closing
from pathlib import Path

import pytest

from experiments.inbox_shadow.constants import SHADOW_COLUMNS
from experiments.inbox_shadow.errors import FixtureSafetyError, SimulationError
from experiments.inbox_shadow.fixture import (
    assert_private_dir,
    create_private_root,
    create_same_store_fixture,
    create_split_store_fixture,
    make_private_subdir,
    scan_for_marker,
    shadow_rows_contain_marker,
    shadow_sidecars,
)
from experiments.inbox_shadow.simulate import ensure_shadow_row, resume, run_simulation

pytestmark = pytest.mark.skipif(os.name != "posix", reason="real SIGKILL requires POSIX")


@pytest.mark.parametrize("mode,boundary", [
    ("same_store", "typo"), ("split_store", "typo"),
    ("same_store", "post_ack"), ("split_store", "pre_commit"),
])
def test_child_rejects_invalid_boundary_before_opening_stores(tmp_path, monkeypatch, mode, boundary):
    from experiments.inbox_shadow import sim_child

    opened = []
    def unexpected_open(*args, **kwargs):
        opened.append(args)
        raise AssertionError("opened source before validating boundary")
    monkeypatch.setattr(sim_child, "_connect", unexpected_open)
    with pytest.raises(SystemExit) as error:
        sim_child.main(["--mode", mode, "--boundary", boundary,
                        "--source-db", str(tmp_path / "source.db"),
                        "--shadow-db", str(tmp_path / "shadow.db"),
                        "--event-id", "1", "--recipient", "codex_probe",
                        "--marker", "synthetic", "--ready-file", str(tmp_path / "ready")])
    assert error.value.code == 2
    assert not opened
    assert not list(tmp_path.iterdir())


def test_marker_scan_finds_value_across_read_boundary(tmp_path: Path) -> None:
    marker = "synthetic-marker-across-boundary"
    data = tmp_path / "fixture.bin"
    data.write_bytes(b"x" * (1024 * 1024 - 5) + marker.encode() + b"z")
    assert scan_for_marker((data,), marker) is True
    assert scan_for_marker((data,), "not-present") is False


def test_fixture_requires_confirmed_wal_mode(tmp_path, monkeypatch):
    from experiments.inbox_shadow import fixture

    original = sqlite3.connect
    closed = []

    class RefuseWAL(sqlite3.Connection):
        def execute(self, sql, *args, **kwargs):
            if sql == "PRAGMA journal_mode = WAL":
                return super().execute("PRAGMA journal_mode=DELETE")
            return super().execute(sql, *args, **kwargs)

        def close(self):
            closed.append(True)
            super().close()

    monkeypatch.setattr(fixture.sqlite3, "connect", lambda path: original(path, factory=RefuseWAL))
    with pytest.raises(FixtureSafetyError, match="WAL"):
        fixture.create_exclusive_db(tmp_path / "fixture.db", "CREATE TABLE should_not_exist(id)")
    assert closed == [True]
    with closing(original(tmp_path / "fixture.db")) as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name='should_not_exist'").fetchone()


def _sim(tmp_path: Path, mode: str):
    base = tmp_path / mode / "base"
    base.mkdir(parents=True, exist_ok=True)
    base.chmod(0o700)
    root = create_private_root(base=base)
    env = make_private_subdir(root, mode)
    factory = create_same_store_fixture if mode == "same_store" else create_split_store_fixture
    return factory(env, run_token="test-sim")


def test_same_store_crash_boundaries_and_rolled_back_key(tmp_path: Path) -> None:
    fixture = _sim(tmp_path, "same_store")
    result = run_simulation(fixture)

    assert result["verification"]["ok"] is True, result["verification"]["checks"]
    assert result["observed_keys"] == ["202:codex_probe", "203:codex_probe"]
    assert result["unique_key_count"] == 2
    assert result["duplicate_keys"] == []
    assert result["restart"]["result"] == "idempotent_reopen_and_resume"
    assert result["outbox"]["is_task_acknowledgement"] is False
    assert result["outbox"]["scope"] == "internal_synthetic_routing_only"

    by_name = {record["name"]: record for record in result["boundaries"]}
    assert by_name["pre_commit"]["child_exit"] == "signal:SIGKILL"
    assert 201 not in by_name["pre_commit"]["state_at_kill"]["event_ids"]
    assert by_name["post_commit"]["state_at_kill"]["event_ids"] == [202]
    assert by_name["post_commit_reopen"]["state_at_kill"]["event_ids"] == [202, 203]


def test_split_store_crash_boundaries_cover_source_shadow_and_ack(tmp_path: Path) -> None:
    fixture = _sim(tmp_path, "split_store")
    result = run_simulation(fixture)

    assert result["verification"]["ok"] is True, result["verification"]["checks"]
    assert result["observed_keys"] == [
        "301:codex_probe",
        "302:codex_probe",
        "303:codex_probe",
    ]
    assert result["unique_key_count"] == 3
    assert result["duplicate_keys"] == []

    by_name = {record["name"]: record for record in result["boundaries"]}
    post_source = by_name["post_source_commit"]["state_at_kill"]
    assert post_source["shadow_keys"] == []
    assert post_source["outbox_by_key"]["301:codex_probe"] == "PENDING"

    pre_ack = by_name["post_shadow_commit_pre_source_ack"]["state_at_kill"]
    assert pre_ack["shadow_keys"] == ["301:codex_probe", "302:codex_probe"]
    assert pre_ack["outbox_by_key"]["302:codex_probe"] == "PENDING"

    post_ack = by_name["post_ack"]["state_at_kill"]
    assert post_ack["shadow_keys"] == [
        "301:codex_probe",
        "302:codex_probe",
        "303:codex_probe",
    ]
    assert post_ack["outbox_by_key"]["303:codex_probe"] == "ACKNOWLEDGED"

    assert all(
        check["ok"]
        for record in result["boundaries"]
        for check in record["checks"]
    )
    assert result["outbox"]["by_key"]["303:codex_probe"] == "ACKNOWLEDGED"


def test_shadow_artifacts_are_identifier_only_and_marker_free(tmp_path: Path) -> None:
    for mode in ("same_store", "split_store"):
        fixture = _sim(tmp_path / mode, mode)
        result = run_simulation(fixture)

        assert result["data_minimization"]["ok"] is True
        conn = sqlite3.connect(fixture.shadow_db)
        try:
            columns = [row[1] for row in conn.execute("PRAGMA table_info(shadow_events)")]
            assert columns == list(SHADOW_COLUMNS)
            for marker in fixture.markers:
                assert shadow_rows_contain_marker(conn, marker) is False
        finally:
            conn.close()

        if mode == "split_store":
            for marker in fixture.markers:
                assert (
                    scan_for_marker(shadow_sidecars(fixture.shadow_db), marker)
                    is False
                )


def test_simulations_use_separate_private_fixtures(tmp_path: Path) -> None:
    same = _sim(tmp_path / "same", "same_store")
    split = _sim(tmp_path / "split", "split_store")

    assert same.root != split.root
    assert same.source_db != split.source_db
    assert same.shadow_db == same.source_db  # same-store is intentionally one database
    assert split.shadow_db != split.source_db
    assert split.source_db.stat().st_ino != split.shadow_db.stat().st_ino

    for directory in (same.root, split.root, split.root.parent):
        assert_private_dir(directory)
    for database in (same.source_db, split.source_db, split.shadow_db):
        assert stat.S_IMODE(database.stat().st_mode) & 0o077 == 0


def test_duplicate_routing_is_idempotent(tmp_path: Path) -> None:
    fixture = _sim(tmp_path, "split_store")
    for _ in range(3):
        ensure_shadow_row(
            fixture.shadow_db,
            event_id=900,
            recipient=fixture.recipient,
            checkpoint="test-duplicate",
        )
    conn = sqlite3.connect(fixture.shadow_db)
    try:
        count = conn.execute(
            "SELECT COUNT(*) FROM shadow_events WHERE event_id = 900"
        ).fetchone()[0]
    finally:
        conn.close()
    assert count == 1


def test_symlinked_and_hardlinked_destinations_are_rejected(tmp_path: Path) -> None:
    source_fixture = _sim(tmp_path / "source", "split_store")

    # Symlinked shadow DB.
    aliases = tmp_path / "aliases"
    aliases.mkdir()
    alias_root = create_private_root(base=aliases)
    symlink_dir = make_private_subdir(alias_root, "symlink")
    symlink_fixture = dataclasses.replace(
        source_fixture,
        root=symlink_dir,
        source_db=symlink_dir / "source.db",
        shadow_db=symlink_dir / "shadow.db",
    )
    symlink_fixture.source_db.write_bytes(source_fixture.source_db.read_bytes())
    symlink_fixture.source_db.chmod(0o600)
    symlink_fixture.shadow_db.symlink_to(source_fixture.source_db)
    with pytest.raises((FixtureSafetyError, SimulationError)):
        resume(symlink_fixture)
    with pytest.raises(SimulationError):
        ensure_shadow_row(
            symlink_fixture.shadow_db,
            event_id=1,
            recipient="codex_probe",
            checkpoint="test",
        )

    # Hard-linked shadow DB.
    hardlink_dir = make_private_subdir(alias_root, "hardlink")
    hardlink_fixture = dataclasses.replace(
        source_fixture,
        root=hardlink_dir,
        source_db=hardlink_dir / "source.db",
        shadow_db=hardlink_dir / "shadow.db",
    )
    hardlink_fixture.source_db.write_bytes(source_fixture.source_db.read_bytes())
    hardlink_fixture.source_db.chmod(0o600)
    os.link(hardlink_fixture.source_db, hardlink_fixture.shadow_db)
    with pytest.raises(FixtureSafetyError):
        resume(hardlink_fixture)
    with pytest.raises(SimulationError):
        ensure_shadow_row(hardlink_fixture.shadow_db, event_id=1, recipient="codex_probe", checkpoint="test")


@pytest.mark.skipif(os.name == "posix" and os.geteuid() == 0, reason="root bypasses directory permissions")
def test_unwritable_destination_is_reported(tmp_path: Path) -> None:
    fixture = _sim(tmp_path, "split_store")
    fixture.shadow_db.chmod(0o600)
    fixture.root.chmod(0o500)
    try:
        with pytest.raises(SimulationError):
            ensure_shadow_row(
                fixture.shadow_db,
                event_id=901,
                recipient="codex_probe",
                checkpoint="test-unwritable",
            )
    finally:
        fixture.root.chmod(0o700)


def test_split_outbox_acknowledges_only_one_recipient(tmp_path: Path) -> None:
    from experiments.inbox_shadow.simulate import _ack_outbox

    fixture = _sim(tmp_path, "split_store")
    with sqlite3.connect(fixture.source_db) as conn:
        conn.executemany(
            "INSERT INTO outbox(event_id,recipient,status,created_at) VALUES (?,?,?,?)",
            [(42, "alice", "PENDING", "now"), (42, "bob", "PENDING", "now")],
        )
    _ack_outbox(fixture.source_db, event_id=42, recipient="alice")
    with sqlite3.connect(fixture.source_db) as conn:
        assert conn.execute("SELECT recipient,status FROM outbox ORDER BY recipient").fetchall() == [
            ("alice", "ACKNOWLEDGED"), ("bob", "PENDING"),
        ]


def test_replay_snapshot_detects_value_changes_under_existing_keys(tmp_path: Path) -> None:
    from experiments.inbox_shadow.simulate import state_snapshot

    fixture = _sim(tmp_path, "split_store")
    run_simulation(fixture)
    before = state_snapshot(fixture)
    with sqlite3.connect(fixture.shadow_db) as conn:
        conn.execute("UPDATE shadow_events SET checkpoint = 'changed'")
    after_shadow = state_snapshot(fixture)
    assert before["shadow_keys"] == after_shadow["shadow_keys"]
    assert before != after_shadow
    with sqlite3.connect(fixture.source_db) as conn:
        conn.execute("UPDATE outbox SET attempts = attempts + 1")
        conn.execute("UPDATE events SET topic = 'changed'")
    after_source = state_snapshot(fixture)
    assert after_source["outbox_by_key"] == after_shadow["outbox_by_key"]
    assert after_source["event_ids"] == after_shadow["event_ids"]
    assert after_source["outbox_values"] != after_shadow["outbox_values"]
    assert after_source["event_values"] != after_shadow["event_values"]
