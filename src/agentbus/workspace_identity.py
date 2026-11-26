"""Persistent workspace identifier shared by backup and identity bootstrap."""

import os
import errno
import json
import stat
import tempfile
import uuid
from pathlib import Path


def ensure_workspace_id(workspace: Path, *, preferred: str | None = None) -> str:
    from agentbus.wake_queue import _resume_lock

    state = workspace / ".agentbus"
    state.mkdir(parents=True, exist_ok=True)
    with _resume_lock(state / "workspace_id", suffix=".init.lock"):
        return _ensure_workspace_id_locked(workspace, preferred=preferred)


def _ensure_workspace_id_locked(workspace: Path, *, preferred: str | None) -> str:
    from agentbus.identity import configured, load_trust_state
    from agentbus.task_shadow import _publish_noreplace

    if preferred is not None:
        try:
            uuid.UUID(preferred)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("workspace_id must be a valid UUID") from exc
    trusted = load_trust_state(workspace).workspace_id if configured(workspace) else None
    if trusted is not None and preferred is not None and preferred != trusted:
        raise ValueError("preferred workspace_id does not match configured trust state")
    state = workspace / ".agentbus"
    state.mkdir(parents=True, exist_ok=True)
    target = state / "workspace_id"
    if (state / "workspace_id_reconciliation.pending.json").exists():
        raise ValueError("workspace identity reconciliation interrupted; rerun doctor --reconcile-workspace-id")
    marker = state / ".workspace-id-link.pending.json"
    if marker.exists() or marker.is_symlink():
        _recover_workspace_id_link(target, marker)
    if not target.exists() and not target.is_symlink():
        value = preferred if preferred is not None else trusted or str(uuid.uuid4())
        try:
            uuid.UUID(value)
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("workspace_id must be a valid UUID") from exc
        fd, name = tempfile.mkstemp(prefix=".workspace-id-", dir=state)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(value + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            try:
                try:
                    _publish_noreplace(Path(name), target)
                except OSError as exc:
                    if exc.errno not in (errno.ENOTSUP, errno.ENOSYS, errno.EINVAL):
                        raise
                    # Record the exact staging inode before publishing its link.
                    from agentbus.wake_mailbox import write_synced_json

                    info = os.stat(name, follow_symlinks=False)
                    write_synced_json(marker, {"name": Path(name).name,
                                               "dev": info.st_dev, "ino": info.st_ino})
                    os.link(name, target)
            except FileExistsError:
                pass
        finally:
            if os.path.exists(name):
                os.unlink(name)
            if marker.exists():
                from agentbus.task_backup import _fsync_directory

                _fsync_directory(state)
                marker.unlink()
    try:
        fd = os.open(target, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EMLINK):
            raise ValueError("workspace identity must be a private regular file") from exc
        raise
    with os.fdopen(fd, encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("workspace identity must be a private regular file")
        value = stream.read().strip()
    try:
        uuid.UUID(value)
    except (ValueError, TypeError, AttributeError):
        raise ValueError(f"workspace_id in {target} is not a valid UUID") from None
    if trusted is not None and value != trusted:
        # A legacy telemetry UUID has no authenticated binding to the signed
        # workspace. Preserve both it and its cursor until explicitly reconciled.
        raise ValueError(
            "workspace identity mismatch between file and trust state; "
            "explicit legacy identity/cursor reconciliation is required"
        )
    if preferred is not None and value != preferred:
        raise ValueError("workspace identity mismatch or empty workspace_id")
    # A winning link may be visible before its creator syncs the directory,
    # including after a previous sync error. Every successful observer must
    # establish durability; never replace or regenerate the winning UUID.
    from agentbus.task_backup import _fsync_directory

    _fsync_directory(state)
    # Persist the .agentbus entry itself as well; retry on every observer in
    # case the creator published the UUID but could not sync its parent.
    _fsync_directory(workspace)
    return value



def _recover_workspace_id_link(target: Path, marker: Path) -> None:
    from agentbus.task_backup import _fsync_directory

    info = marker.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError("unsafe workspace identity staging record")
    try:
        record = json.loads(marker.read_text(encoding="utf-8"))
        name, dev, ino = record["name"], record["dev"], record["ino"]
        if (not isinstance(name, str) or not name.startswith(".workspace-id-")
                or Path(name).name != name or type(dev) is not int or type(ino) is not int):
            raise ValueError("invalid staging record")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise ValueError("invalid workspace identity staging record") from exc
    alias = target.parent / name
    for path in (target, alias):
        if path.exists() or path.is_symlink():
            saved = path.lstat()
            if not stat.S_ISREG(saved.st_mode) or (saved.st_dev, saved.st_ino) != (dev, ino):
                raise ValueError("workspace identity staging inode mismatch")
    if target.exists() and target.stat().st_nlink != (2 if alias.exists() else 1):
        raise ValueError("workspace identity has unrelated hard links")
    if alias.exists():
        if alias.stat().st_nlink != (2 if target.exists() else 1):
            raise ValueError("workspace identity staging has unrelated hard links")
        alias.unlink()
        _fsync_directory(target.parent)
    marker.unlink()
    _fsync_directory(target.parent)

def reconcile_workspace_id(workspace: Path, *, expected_legacy_id: str,
                           expected_signed_id: str) -> dict:
    """Explicit offline adoption of a verified signed UUID, never a cursor reset."""
    from agentbus.identity import load_trust_state
    from agentbus.posthog import Cursor
    from agentbus.restore_lock import _lock, acquire_exclusive_restore_lock, release_restore_lock
    from agentbus.task_backup import _fsync_directory
    from agentbus.wake_mailbox import write_synced_json

    workspace = workspace.resolve(strict=True)
    for value in (expected_legacy_id, expected_signed_id):
        uuid.UUID(value)
    fd = acquire_exclusive_restore_lock(workspace)
    streamer_fd = None
    try:
        state = workspace / ".agentbus"
        streamer_fd = os.open(state / "posthog_streamer.pid",
                              os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        info = os.fstat(streamer_fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("unsafe PostHog streamer lock")
        _lock(streamer_fd, exclusive=True)
        trust = load_trust_state(workspace)
        if trust.workspace_id != expected_signed_id:
            raise ValueError("expected signed workspace identity does not match verified trust state")
        identity = state / "workspace_id"
        cursor_path = state / "posthog_cursor.json"
        pending = state / "workspace_id_reconciliation.pending.json"
        audit = state / f"workspace_id_reconciliation.{expected_legacy_id}.{expected_signed_id}.json"
        for path in (identity, cursor_path, pending, audit):
            if path.exists() or path.is_symlink():
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("reconciliation requires private regular state files")
        if pending.exists() or audit.exists():
            recovered = pending if pending.exists() else audit
            journal = json.loads(recovered.read_text(encoding="utf-8"))
            if (not isinstance(journal, dict) or journal.get("legacy_id") != expected_legacy_id
                    or journal.get("signed_id") != expected_signed_id):
                raise ValueError("reconciliation journal identity mismatch")
            _require_cursor_snapshot(journal.get("cursor_before"), expected_legacy_id)
            if recovered == audit:
                if identity.read_text(encoding="utf-8").strip() != expected_signed_id:
                    raise ValueError("workspace identity changed during reconciliation")
                if cursor_path.exists():
                    Cursor.load(cursor_path, expected_signed_id)
                elif journal.get("cursor_before") is not None:
                    raise ValueError("PostHog cursor disappeared during reconciliation")
                _fsync_directory(state)
                return {"workspace_id": expected_signed_id, "legacy_workspace_id": expected_legacy_id,
                        "cursor_preserved": True, "audit": str(audit)}
            if recovered == pending:
                # The interrupted run may have published the journal without
                # syncing it. Establish its durability before replaying any
                # cursor/identity update that depends on it.
                _fsync_file(pending)
                _fsync_directory(state)
        else:
            if identity.read_text(encoding="utf-8").strip() != expected_legacy_id:
                raise ValueError("expected legacy workspace identity does not match file")
            cursor_raw = cursor_path.read_text(encoding="utf-8") if cursor_path.exists() else None
            if cursor_raw is not None:
                Cursor.load(cursor_path, expected_legacy_id)
            journal = {"legacy_id": expected_legacy_id, "signed_id": expected_signed_id,
                       "cursor_before": cursor_raw}
            write_synced_json(pending, journal)
        if identity.read_text(encoding="utf-8").strip() not in {expected_legacy_id, expected_signed_id}:
            raise ValueError("workspace identity changed during reconciliation")
        original = journal["cursor_before"]
        updated = {**json.loads(original), "workspace_id": expected_signed_id} if original is not None else None
        if cursor_path.exists():
            current = json.loads(cursor_path.read_text(encoding="utf-8"))
            if original is None or current not in (json.loads(original), updated):
                raise ValueError("PostHog cursor changed during reconciliation")
        elif original is not None:
            raise ValueError("PostHog cursor disappeared during reconciliation")
        # Journal first, cursor second, identity last. Any intermediate state
        # blocks normal open; rerunning the exact command finishes idempotently.
        if updated is not None:
            write_synced_json(cursor_path, updated)
        _replace_workspace_id(identity, expected_signed_id)
        if pending.exists():
            if audit.exists() and json.loads(audit.read_text(encoding="utf-8")) != journal:
                raise ValueError("conflicting workspace identity reconciliation audit")
            os.replace(pending, audit)
        _fsync_directory(state)
        return {"workspace_id": expected_signed_id, "legacy_workspace_id": expected_legacy_id,
                "cursor_preserved": True, "audit": str(audit)}
    finally:
        if streamer_fd is not None:
            os.close(streamer_fd)
        release_restore_lock(fd)


def _require_cursor_snapshot(raw: object, legacy_id: str) -> None:
    if raw is None:
        return
    try:
        snapshot = json.loads(raw) if isinstance(raw, str) else None
    except json.JSONDecodeError:
        snapshot = None
    if not isinstance(snapshot, dict) or snapshot.get("workspace_id") != legacy_id:
        raise ValueError("reconciliation journal cursor snapshot is invalid")


def _fsync_file(path: Path) -> None:
    flags = (os.O_RDWR if os.name == "nt" else os.O_RDONLY) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _replace_workspace_id(path: Path, value: str) -> None:
    from agentbus.task_backup import _fsync_directory

    fd, name = tempfile.mkstemp(prefix=".workspace-id-reconcile-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(value + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        _fsync_directory(path.parent)
    finally:
        Path(name).unlink(missing_ok=True)
