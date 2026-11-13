"""Persistent workspace identifier shared by backup and identity bootstrap."""

import os
import tempfile
import uuid
from pathlib import Path


def ensure_workspace_id(workspace: Path, *, preferred: str | None = None) -> str:
    state = workspace / ".agentbus"
    state.mkdir(parents=True, exist_ok=True)
    target = state / "workspace_id"
    if not target.exists():
        if preferred is None:
            from agentbus.identity import configured, load_trust_state

            if configured(workspace):
                preferred = load_trust_state(workspace).workspace_id
        value = preferred or str(uuid.uuid4())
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
                from agentbus.task_backup import _fsync_directory

                _fsync_directory(state)
            except FileExistsError:
                pass
        finally:
            os.unlink(name)
    value = target.read_text(encoding="utf-8").strip()
    try:
        uuid.UUID(value)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"workspace_id in {target} is not a valid UUID: {value!r}") from exc
    if preferred is None:
        from agentbus.identity import configured, load_trust_state

        if configured(workspace) and value != load_trust_state(workspace).workspace_id:
            raise ValueError("workspace identity mismatch between file and trust state")
    if preferred is not None and value != preferred:
        raise ValueError("workspace identity mismatch or empty workspace_id")
    return value
