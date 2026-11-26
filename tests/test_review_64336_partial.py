import errno
import os
import subprocess
import sys

import pytest

from agentbus.cli import _task_error
from agentbus.doctor import check_sqlite_runtime
from experiments.inbox_shadow import fixture, runner


def test_failed_fixture_initialization_removes_root(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(fixture, "write_manifest", fail)
    with pytest.raises(OSError, match="disk full"):
        fixture.create_private_root(base=tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_progress_logging_is_best_effort(monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("closed")

    monkeypatch.setattr("builtins.print", fail)
    runner._log("step")


def test_restore_contention_message():
    message = str(_task_error(BlockingIOError(errno.EAGAIN, "locked")))
    assert "live workspace store" in message
    assert "another restore" in message


def test_fresh_workspace_uses_safe_default(tmp_path, monkeypatch):
    monkeypatch.setattr("agentbus.sqlite_safety.sqlite_runtime_safe", lambda: False)
    monkeypatch.delenv("AGENTBUS_ALLOW_UNSAFE_SQLITE", raising=False)
    monkeypatch.delenv("AGENTBUS_SQLITE_JOURNAL", raising=False)
    assert check_sqlite_runtime(tmp_path).status == "WARN"
    monkeypatch.setenv("AGENTBUS_SQLITE_JOURNAL", "WAL")
    assert check_sqlite_runtime(tmp_path).status == "FAIL"


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFO unavailable")
def test_doctor_does_not_block_on_fifo(tmp_path):
    state = tmp_path / ".agentbus"
    state.mkdir()
    os.mkfifo(state / "events.db")
    subprocess.run(
        [sys.executable, "-c",
         ("from pathlib import Path; from agentbus.doctor import check_sqlite_runtime; "
          "import sys; check_sqlite_runtime(Path(sys.argv[1]))"), str(tmp_path)],
        check=True, timeout=10,
    )
