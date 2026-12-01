"""Focused queue safety/durability and per-entry mailbox regressions."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import types

import pytest

from agentbus import wake_mailbox as mailbox, wake_queue as queue
from agentbus import workspace_identity as identity
from agentbus.runner.intake import read_file_intake
from agentbus.wake_ingress import IngressStore
from test_m1_src_locking import WindowsKernel


def append(path, *, indexed=False):
    return queue.append_resume_record(
        path, {"event_id": 1}, matches=lambda item: item.get("event_id") == 1,
        indexed_identity=indexed,
    )


@pytest.mark.parametrize("operation", ["repair", "append"])
@pytest.mark.parametrize("kind", ["symlink", "dangling", "hardlink", "directory", "fifo"])
def test_queue_rejects_unsafe_entries_without_mutation(tmp_path, operation, kind):
    path, target = tmp_path / "queue", tmp_path / "outside"
    original = b'{"event_id": 7}\ntorn'
    if kind != "dangling":
        target.write_bytes(original)
    if kind in ("symlink", "dangling"):
        path.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, path)
    elif kind == "directory":
        path.mkdir()
    else:
        os.mkfifo(path)
    if kind == "fifo":
        # A regression must fail boundedly, never hang pytest opening a FIFO.
        program = (
            "from pathlib import Path; from agentbus.wake_queue import "
            "repair_resume_queue, append_resume_record; "
            f"p=Path({str(path)!r}); "
            + ("repair_resume_queue(p)" if operation == "repair" else
               "append_resume_record(p, {'event_id':1}, matches=lambda _: False)")
        )
        result = subprocess.run(
            [sys.executable, "-c", program], capture_output=True, timeout=3,
        )
        assert result.returncode != 0
        assert stat.S_ISFIFO(path.lstat().st_mode)
    else:
        with pytest.raises((OSError, ValueError)):
            queue.repair_resume_queue(path) if operation == "repair" else append(path)
    if kind == "dangling":
        assert not target.exists()
        assert path.is_symlink()
    else:
        assert target.read_bytes() == original
    assert not list(tmp_path.glob("queue.invalid-*"))


@pytest.mark.parametrize("prefix", [b"", b'{"event_id": 7}\n'])
@pytest.mark.parametrize("barrier", ["file", "parent"])
@pytest.mark.parametrize("ingress", [False, True])
def test_repair_retry_repeats_barriers_after_visible_truncate(
        tmp_path, monkeypatch, prefix, barrier, ingress):
    store = IngressStore(tmp_path, "hermes") if ingress else None
    try:
        path = store.queue_path if store else tmp_path / "queue"
        if store:
            assert store.mark_and_enqueue(1, {"event_id": 1})
            assert store.seen(1)
        path.write_bytes(prefix + b"torn")
        info = path.stat()
        real_fsync, real_sync = os.fsync, queue.sync_directory
        calls = []
        fail = True

        def fsync(fd):
            nonlocal fail
            current = os.fstat(fd)
            if (current.st_dev, current.st_ino) == (info.st_dev, info.st_ino):
                calls.append("file")
                if fail and barrier == "file":
                    fail = False
                    raise OSError("queue fsync interrupted")
            return real_fsync(fd)

        def sync(parent):
            nonlocal fail
            calls.append("parent")
            if fail and barrier == "parent":
                fail = False
                raise OSError("parent fsync interrupted")
            return real_sync(parent)

        monkeypatch.setattr(queue.os, "fsync", fsync)
        monkeypatch.setattr(queue, "sync_directory", sync)

        def repair():
            if store:
                assert store.mark_and_enqueue(1, {"event_id": 1}) is False
            else:
                queue.repair_resume_queue(path)

        with pytest.raises(OSError, match="fsync interrupted"):
            repair()
        assert path.read_bytes() == prefix
        calls.clear()
        repair()
        assert calls == ["file", "parent"]
        assert path.read_bytes() == prefix
        assert next(path.parent.glob(path.name + ".invalid-*")).read_bytes() == b"torn"
    finally:
        if store:
            store.close()


def test_missing_queue_repair_does_not_create_queue_or_sync(tmp_path, monkeypatch):
    monkeypatch.setattr(queue.os, "fsync", lambda _: pytest.fail("missing file sync"))
    monkeypatch.setattr(queue, "sync_directory", lambda _: pytest.fail("missing parent sync"))
    path = tmp_path / "queue"
    queue.repair_resume_queue(path)
    assert not path.exists()


@pytest.mark.parametrize("indexed", [False, True])
def test_valid_append_dedupe_and_torn_tail(tmp_path, indexed):
    path = tmp_path / "queue"
    assert append(path, indexed=indexed)
    complete = path.read_bytes()
    path.write_bytes(complete + b"torn")
    assert not append(path, indexed=indexed)
    assert path.read_bytes() == complete
    assert next(tmp_path.glob("queue.invalid-*")).read_bytes() == b"torn"
    assert queue.append_resume_record(path, {"event_id": 2}, matches=lambda _: False)
    assert [json.loads(line)["event_id"] for line in path.read_bytes().splitlines()] == [1, 2]


@pytest.mark.parametrize("operation", ["repair", "append"])
@pytest.mark.parametrize("attributes,links,file_type", [
    (0x400, 1, 1), (0x410, 1, 1), (0x10, 1, 1), (0x80, 2, 1), (0x80, 1, 3),
])
def test_windows_queue_rejects_unsafe_handles(
        tmp_path, monkeypatch, operation, attributes, links, file_type):
    kernel = WindowsKernel(attributes=attributes, links=links, file_type=file_type)
    path = tmp_path / "queue"
    path.write_bytes(b"torn")
    monkeypatch.setattr(identity, "_windows_kernel32", lambda: kernel)
    monkeypatch.setattr(identity, "_open_osfhandle", lambda *a: pytest.fail("unsafe transfer"))
    # Replace only this module's platform reference, not the host's pathlib.
    monkeypatch.setattr(queue, "sys", types.SimpleNamespace(platform="win32"), raising=False)
    with pytest.raises((ValueError, OSError)):
        queue.repair_resume_queue(path) if operation == "repair" else append(path)
    assert kernel.opens[0][5] & identity._FILE_FLAG_OPEN_REPARSE_POINT
    assert kernel.closed == [4242]
    assert path.read_bytes() == b"torn"


@pytest.mark.parametrize("operation", ["repair", "append"])
def test_windows_queue_valid_open_does_not_truncate(tmp_path, monkeypatch, operation):
    path = tmp_path / "queue"
    path.write_bytes(b'{"event_id": 7}\ntorn')
    kernel = WindowsKernel()
    transferred = []

    def transfer(handle, flags=0):
        assert handle == 4242
        fd = os.open(path, flags)
        transferred.append(fd)
        return fd

    monkeypatch.setattr(identity, "_windows_kernel32", lambda: kernel)
    monkeypatch.setattr(identity, "_open_osfhandle", transfer)
    monkeypatch.setattr(queue, "sys", types.SimpleNamespace(platform="win32"))
    if operation == "repair":
        queue.repair_resume_queue(path)
        assert path.read_bytes() == b'{"event_id": 7}\n'
    else:
        assert append(path)
        assert [json.loads(line)["event_id"] for line in path.read_bytes().splitlines()] == [7, 1]
    assert kernel.opens[0][4] == (3 if operation == "repair" else 4)
    assert kernel.closed == []  # Ownership transferred to the CRT descriptor.
    with pytest.raises(OSError):
        os.fstat(transferred[0])


@pytest.mark.parametrize("failure", ["create", "info", "convert"])
def test_windows_queue_open_failure_cleanup(tmp_path, monkeypatch, failure):
    path = tmp_path / "queue"
    path.write_bytes(b"torn")
    kernel = WindowsKernel(failure=failure)
    monkeypatch.setattr(identity, "_windows_kernel32", lambda: kernel)

    def transfer(*args):
        raise OSError("conversion failed")

    monkeypatch.setattr(identity, "_open_osfhandle", transfer)
    monkeypatch.setattr(queue, "sys", types.SimpleNamespace(platform="win32"))
    with pytest.raises(OSError):
        append(path)
    assert kernel.closed == ([] if failure == "create" else [4242])
    assert path.read_bytes() == b"torn"


def test_posix_queue_open_validates_nonblocking_descriptor_and_closes_on_failure(
        tmp_path, monkeypatch):
    path = tmp_path / "queue"
    path.write_bytes(b"torn")
    original_open = os.open
    opened = []

    def open_file(entry, flags, mode=0o777):
        assert flags & os.O_NONBLOCK
        assert flags & os.O_NOFOLLOW
        assert not flags & os.O_TRUNC
        fd = original_open(entry, flags, mode)
        opened.append(fd)
        return fd

    def fstat(fd):
        raise OSError("stat interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(queue.os, "open", open_file)
        patch.setattr(queue.os, "fstat", fstat)
        with pytest.raises(OSError, match="stat interrupted"):
            queue._open_queue(path, create=True)
    with pytest.raises(OSError):
        os.fstat(opened[0])
    assert path.read_bytes() == b"torn"


@pytest.mark.parametrize("lane", ["primary", "compatibility"])
@pytest.mark.parametrize("failure", ["read", "stat", "quarantine_lock", "quarantine_read",
                                     "quarantine_replace", "quarantine_sync", "quarantine_stat",
                                     "quarantine_marker"])
def test_mailbox_entry_errors_retain_other_entries_and_retry(
        tmp_path, monkeypatch, caplog, lane, failure):
    path = tmp_path / "WAKE.json"
    selected = path if lane == "primary" else Path(str(path) + ".legacy")
    other = Path(str(path) + ".legacy") if lane == "primary" else path
    for eid in (1, 2, 3):
        mailbox.enqueue_wake(selected, {"event_id": eid})
    mailbox.enqueue_wake(other, {"event_id": 4})
    middle = Path(str(selected) + ".d") / f"{2:020d}.json"
    malformed = failure.startswith("quarantine")
    if malformed:
        middle.write_bytes(b"not json")
    raw = middle.read_bytes()
    destination = middle.with_name(middle.name + ".corrupt-" + hashlib.sha256(raw).hexdigest())
    original_read, original_stat = Path.read_bytes, Path.lstat
    original_replace = os.replace
    attempts = 0

    def read(entry):
        nonlocal attempts
        if entry == middle:
            attempts += 1
            if failure == "read" or (failure == "quarantine_read" and attempts == 2):
                raise PermissionError("transient read")
        return original_read(entry)

    def lstat(entry, *args, **kwargs):
        if (failure == "stat" and entry == middle
                or failure == "quarantine_stat" and entry == destination):
            raise PermissionError("transient stat")
        return original_stat(entry, *args, **kwargs)

    def replace(source, dest):
        if source == middle:
            raise PermissionError("transient rename")
        return original_replace(source, dest)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "read_bytes", read)
        patch.setattr(Path, "lstat", lstat)
        if failure == "quarantine_lock":
            patch.setattr(mailbox, "_acquire_quarantine_lock",
                          lambda _: (_ for _ in ()).throw(PermissionError("transient lock")))
        if failure == "quarantine_replace":
            patch.setattr(mailbox.os, "replace", replace)
        if failure == "quarantine_sync":
            patch.setattr(mailbox, "_sync_quarantine",
                          lambda _: (_ for _ in ()).throw(PermissionError("transient sync")))
        if failure == "quarantine_marker":
            patch.setattr(mailbox, "write_synced_json",
                          lambda *a: (_ for _ in ()).throw(PermissionError("transient marker")))
        assert {env.event_id for env in read_file_intake(path, set())} == {1, 3, 4}
    assert "wake mailbox entry" in caplog.text
    retained = destination if destination.exists() else middle
    assert retained.read_bytes() == raw
    if malformed:
        assert {env.event_id for env in read_file_intake(path, set())} == {1, 3, 4}
        assert not middle.exists()
        assert mailbox._quarantine_marker(selected, destination).exists()
    else:
        assert {env.event_id for env in read_file_intake(path, set())} == {1, 2, 3, 4}
        assert not destination.exists()


@pytest.mark.parametrize("failure", ["stat", "read", "marker_read", "sync", "marker_write"])
def test_existing_quarantine_io_failure_does_not_discard_readable_entries(
        tmp_path, monkeypatch, failure):
    path = tmp_path / "WAKE.json"
    for eid in (1, 3):
        mailbox.enqueue_wake(path, {"event_id": eid})
    raw = b"invalid"
    entry = Path(str(path) + ".d") / ("00000000000000000002.json.corrupt-" +
                                    hashlib.sha256(raw).hexdigest())
    entry.write_bytes(raw)
    marker = mailbox._quarantine_marker(path, entry)
    original_read, original_stat, original_text = Path.read_bytes, Path.lstat, Path.read_text

    def read(current):
        if current == entry:
            raise PermissionError("transient quarantine read")
        return original_read(current)

    def lstat(current, *args, **kwargs):
        if current == entry:
            raise PermissionError("transient quarantine stat")
        return original_stat(current, *args, **kwargs)

    def text(current, *args, **kwargs):
        if current == marker:
            raise PermissionError("transient marker read")
        return original_text(current, *args, **kwargs)

    with monkeypatch.context() as patch:
        if failure == "read":
            patch.setattr(Path, "read_bytes", read)
        if failure == "stat":
            patch.setattr(Path, "lstat", lstat)
        if failure == "marker_read":
            patch.setattr(Path, "read_text", text)
        if failure == "sync":
            patch.setattr(mailbox, "_sync_quarantine",
                          lambda _: (_ for _ in ()).throw(PermissionError("transient sync")))
        if failure == "marker_write":
            patch.setattr(mailbox, "write_synced_json",
                          lambda *a: (_ for _ in ()).throw(PermissionError("transient marker")))
        assert [record["event_id"] for record in mailbox.read_mailbox(path)] == [1, 3]
    assert entry.read_bytes() == raw
    assert not marker.exists()
    assert [record["event_id"] for record in mailbox.read_mailbox(path)] == [1, 3]
    assert marker.exists()
