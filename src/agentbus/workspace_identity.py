"""Persistent workspace identifier shared by backup and identity bootstrap."""

import os
import secrets
import tempfile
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
        value = preferred or secrets.token_hex(16)
        fd, name = tempfile.mkstemp(prefix=".workspace-id-", dir=state)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(value + "\n")
            try:
                os.link(name, target)
            except FileExistsError:
                pass
        finally:
            os.unlink(name)
    value = target.read_text(encoding="utf-8").strip()
    if not value or (preferred is not None and value != preferred):
        raise ValueError("workspace identity mismatch or empty workspace_id")
    return value
