"""Persistent workspace identifier shared by backup and identity bootstrap."""

import os
import tempfile
import uuid
from pathlib import Path


def ensure_workspace_id(workspace: Path, *, preferred: str | None = None) -> str:
    from agentbus.identity import configured, load_trust_state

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
    if not target.exists():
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
                os.link(name, target)
            except FileExistsError:
                pass
        finally:
            os.unlink(name)
    value = target.read_text(encoding="utf-8").strip()
    try:
        uuid.UUID(value)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"workspace_id in {target} is not a valid UUID: {value!r}") from exc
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
