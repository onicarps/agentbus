"""Focused tests for the fixture-only snapshot observer."""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
from pathlib import Path

import pytest

from experiments.inbox_shadow.constants import (
    EXCLUSION_REASONS,
    PAYLOAD_MARKER_PREFIX,
    payload_marker,
)
from experiments.inbox_shadow.errors import ConfigError, FixtureSafetyError
from experiments.inbox_shadow.fixture import (
    SyntheticEvent,
    create_observer_fixture,
    create_private_root,
    insert_events,
    make_private_subdir,
    observer_payload,
    read_manifest,
)
from experiments.inbox_shadow.observer import (
    ObservationConfig,
    observe_snapshot,
    run_observer_experiment,
    run_transition_probe,
)


def _fixture(tmp_path: Path):
    root = create_private_root(base=tmp_path)
    fixture_dir = make_private_subdir(root, "observe")
    fixture = create_observer_fixture(fixture_dir, run_token="test")
    return fixture, read_manifest(fixture.manifest_path)


def _config(**overrides) -> ObservationConfig:
    values = {
        "recipient": "codex_probe",
        "sender_allowlist": ("agy_probe", "factory_probe"),
        "start_id": 100,
        "end_id": 200,
        "page_size": 4,
        "max_pages": 200,
    }
    values.update(overrides)
    return ObservationConfig(**values)


def test_observer_matches_independent_manifest(tmp_path: Path) -> None:
    fixture, manifest = _fixture(tmp_path)

    experiment = run_observer_experiment(
        source_db=fixture.source_db, manifest=manifest, fixture_root=fixture.root
    )

    observation = experiment["observation"]
    assert observation["complete"] is True
    assert observation["errors"] == []
    assert observation["candidate_ids"] == manifest["expected_candidate_ids"]
    assert observation["candidate_count"] == 3
    assert observation["excluded_reason_counts"] == manifest["expected_excluded_reason_counts"]
    assert observation["rows_scanned"] == manifest["expected_rows_scanned"]
    assert observation["bounds"] == {
        "start_id_exclusive": 100,
        "end_id_inclusive": 200,
        "interval": "(start_id, end_id]",
    }
    assert experiment["verification"]["ok"] is True


def test_bounds_are_pinned_and_noncontiguous_ids_are_not_gaps(tmp_path: Path) -> None:
    fixture, manifest = _fixture(tmp_path)
    result = observe_snapshot(fixture.source_db, _config(), fixture_root=fixture.root)

    assert result.complete is True
    assert result.candidate_ids == [101, 102, 118]
    assert 90 not in result.candidate_ids  # below the exclusive lower bound
    assert 500 not in result.candidate_ids  # above the inclusive upper bound
    assert result.captured_max_event_id == 500
    assert result.scan_upper_bound == 200
    # The fixture intentionally skips 115-117; scanned rows equal the manifest.
    assert result.rows_scanned == 16
    assert manifest["expected_noncontiguous_ids"] == [
        101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 118, 120
    ]
    assert result.excluded_reason_counts["pending_approval_at_snapshot"] == 1


def test_full_final_page_at_the_upper_bound_is_complete(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    result = observe_snapshot(
        fixture.source_db, _config(end_id=120, page_size=4), fixture_root=fixture.root
    )
    assert result.complete is True
    assert result.scan_upper_bound == 120
    assert result.errors == []
    assert result.candidate_ids == [101, 102, 118]
    assert result.rows_scanned == 16


def test_sender_allowlist_is_frozen_before_the_first_page(tmp_path):
    fixture, _ = _fixture(tmp_path)
    senders = ["agy_probe"]

    def mutate_after_page(page_index, page_ids):
        senders[:] = ["factory_probe"]

    result = observe_snapshot(fixture.source_db, _config(sender_allowlist=senders, page_size=1),
                              fixture_root=fixture.root, on_page=mutate_after_page)
    assert result.candidate_ids == [101, 118]
    assert result.config.sender_allowlist == ("agy_probe",)
    assert result.config.as_dict()["sender_allowlist"] == ["agy_probe"]


def test_pending_to_published_after_snapshot_is_unobserved_then_visible(tmp_path: Path) -> None:
    fixture, manifest = _fixture(tmp_path)
    experiment = run_observer_experiment(
        source_db=fixture.source_db, manifest=manifest, fixture_root=fixture.root
    )
    probe = experiment["transition_probe"]

    assert probe["approval"]["applied"] is True
    assert probe["approval"]["applied_at_page"] is not None
    assert probe["approval"]["pages_after_approval"] >= 1
    assert probe["first_snapshot"]["includes_event"] is False
    assert probe["first_snapshot"]["excluded_reason"] == "pending_approval_at_snapshot"
    assert probe["first_snapshot"]["excluded_reason_count"] == 1
    assert probe["later_snapshot"]["includes_event"] is True
    assert probe["result"] == "unobserved_in_first_snapshot"
    assert probe["unscanned_transition"]["applied"]
    assert probe["unscanned_transition"]["first_includes_event"]
    assert not probe["unscanned_transition"]["later_includes_event"]

    conn = sqlite3.connect(fixture.source_db)
    try:
        status = conn.execute(
            "SELECT status FROM events WHERE event_id = ?", (probe["event_id"],)
        ).fetchone()[0]
    finally:
        conn.close()
    assert status == "PUBLISHED"


def test_approval_on_final_page_records_no_later_pages(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    probe = run_transition_probe(
        source_db=fixture.source_db,
        config=_config(end_id=103, page_size=4),
        transition_event_id=103,
        fixture_root=fixture.root,
    )
    assert probe["approval"]["applied"] is True
    assert probe["approval"]["pages_after_approval"] == 0


def test_concurrent_insert_is_outside_the_pinned_snapshot(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    marker = payload_marker("test-concurrent", 99)
    inserted: list[int] = []

    def insert_after_first_page(page_index: int, page_ids: tuple[int, ...]) -> None:
        if page_index != 1 or inserted:
            return
        conn = sqlite3.connect(fixture.source_db)
        try:
            insert_events(
                conn,
                [
                    SyntheticEvent(
                        event_id=115,
                        topic="okf/handoff",
                        status="PUBLISHED",
                        payload=observer_payload(
                            sender="agy_probe",
                            recipient="codex_probe",
                            summary="synthetic concurrent 115",
                            marker=marker,
                        ),
                        marker=marker,
                    )
                ],
            )
            conn.commit()
            inserted.append(115)
        finally:
            conn.close()

    first = observe_snapshot(
        fixture.source_db,
        _config(page_size=2),
        on_page=insert_after_first_page,
        fixture_root=fixture.root,
    )
    later = observe_snapshot(
        fixture.source_db, _config(page_size=2), fixture_root=fixture.root
    )

    assert inserted == [115]
    assert first.complete is True
    assert 115 not in first.candidate_ids
    assert first.rows_scanned == 16
    assert later.complete is True
    assert 115 in later.candidate_ids
    assert later.rows_scanned == 17


def test_invalid_configuration_fails_closed(tmp_path: Path) -> None:
    _fixture(tmp_path)
    bad_configs = [
        {"recipient": "all"},
        {"recipient": "codex,other"},
        {"recipient": ""},
        {"recipient": "codex_probe\n"},
        {"sender_allowlist": ()},
        {"sender_allowlist": ("agy_probe", "agy_probe")},
        {"sender_allowlist": ("all",)},
        {"sender_allowlist": ("agy_probe\n",)},
        {"start_id": 200, "end_id": 200},
        {"start_id": 201, "end_id": 200},
        {"start_id": -1, "end_id": 200},
        {"page_size": 0},
        {"max_pages": 0},
    ]
    for overrides in bad_configs:
        with pytest.raises(ConfigError):
            _config(**overrides).validated()


def test_source_unavailable_is_incomplete(tmp_path: Path) -> None:
    root = create_private_root(base=tmp_path)
    result = observe_snapshot(root / "missing.db", _config(), fixture_root=root)
    assert result.complete is False
    assert result.errors == [{"code": "source_unavailable"}]


def test_malformed_schema_is_incomplete(tmp_path: Path) -> None:
    root = create_private_root(base=tmp_path)
    db = root / "broken.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE events(event_id INTEGER PRIMARY KEY)")
    conn.commit()
    conn.close()
    db.chmod(0o600)

    result = observe_snapshot(db, _config(), fixture_root=root)
    assert result.complete is False
    assert result.errors == [{"code": "malformed_schema"}]


def test_page_limit_marks_run_incomplete(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    result = observe_snapshot(
        fixture.source_db,
        _config(page_size=2, max_pages=2),
        fixture_root=fixture.root,
    )
    assert result.complete is False
    assert result.errors == [{"code": "page_limit_reached"}]
    assert result.pages_scanned == 2
    assert result.rows_scanned == 4


def test_final_full_page_at_limit_is_complete(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    result = observe_snapshot(
        fixture.source_db, _config(page_size=4, max_pages=4), fixture_root=fixture.root
    )
    assert result.complete is True
    assert result.pages_scanned == 4
    assert result.rows_scanned == 16


def test_source_rows_are_not_logically_mutated(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    conn = sqlite3.connect(fixture.source_db)
    try:
        before = conn.execute(
            "SELECT event_id, status, payload FROM events ORDER BY event_id"
        ).fetchall()
    finally:
        conn.close()

    result = observe_snapshot(fixture.source_db, _config(), fixture_root=fixture.root)
    assert result.complete is True

    conn = sqlite3.connect(fixture.source_db)
    try:
        after = conn.execute(
            "SELECT event_id, status, payload FROM events ORDER BY event_id"
        ).fetchall()
    finally:
        conn.close()
    assert before == after


def test_payload_markers_do_not_appear_in_report(tmp_path: Path) -> None:
    fixture, manifest = _fixture(tmp_path)
    experiment = run_observer_experiment(
        source_db=fixture.source_db, manifest=manifest, fixture_root=fixture.root
    )
    rendered = json.dumps(experiment)
    for marker in fixture.markers:
        assert marker not in rendered
    assert PAYLOAD_MARKER_PREFIX not in rendered
    assert set(experiment["observation"]["excluded_reason_counts"]) == set(EXCLUSION_REASONS)


def test_observer_uses_no_subprocess_and_no_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture, manifest = _fixture(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("observer attempted a subprocess or network call")

    monkeypatch.setattr(subprocess, "Popen", forbidden)
    monkeypatch.setattr(subprocess, "run", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(os, "system", forbidden)

    experiment = run_observer_experiment(
        source_db=fixture.source_db, manifest=manifest, fixture_root=fixture.root
    )
    assert experiment["verification"]["ok"] is True


def test_symlinked_source_is_rejected(tmp_path: Path) -> None:
    fixture, _manifest = _fixture(tmp_path)
    alias = fixture.root / "linked.db"
    alias.symlink_to(fixture.source_db)
    with pytest.raises(FixtureSafetyError):
        observe_snapshot(alias, _config(), fixture_root=fixture.root)


def test_duplicate_event_id_schema_is_incomplete(tmp_path: Path) -> None:
    root = create_private_root(base=tmp_path)
    db = root / "duplicates.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE events(event_id INTEGER, topic TEXT, status TEXT, payload TEXT)")
    conn.executemany("INSERT INTO events VALUES (1, 'okf/handoff', 'PUBLISHED', '{}')", [(), ()])
    conn.commit()
    conn.close()
    db.chmod(0o600)
    result = observe_snapshot(db, _config(page_size=1), fixture_root=root)
    assert not result.complete
    assert result.errors == [{"code": "malformed_schema"}]
