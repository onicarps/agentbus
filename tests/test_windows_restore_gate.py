"""The refusal contract also runs under portable native Python, without pytest."""

import errno
import gc
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from agentbus import task_backup


class WindowsRestoreGateTests(unittest.TestCase):
    @unittest.skipUnless(sys.platform == "win32", "native msvcrt and LockFileEx/UnlockFileEx")
    def test_native_distill_and_event_store_ordered_cleanup(self):
        import sqlite3

        from agentbus import distill, restore_lock
        from agentbus.scaffold import scaffold_workspace
        from agentbus.store import EventStore

        self.assertIsNone(distill.fcntl)
        self.assertIs(distill.msvcrt, __import__("msvcrt"))
        real_connect = sqlite3.connect
        real_unlock = restore_lock._unlock
        connections = []
        cleanup = []
        case = self

        class TrackedConnection(sqlite3.Connection):
            def close(self):
                with case.assertRaises(OSError):
                    restore_lock.acquire_exclusive_restore_lock(root)
                super().close()
                cleanup.append("sqlite")

        def connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs, factory=TrackedConnection)
            connections.append(connection)
            return connection

        def unlock(fd):
            os.fstat(fd)
            for connection in connections:
                with self.assertRaises(sqlite3.ProgrammingError):
                    connection.execute("SELECT 1")
            real_unlock(fd)
            cleanup.append("unlock")

        # The workspace guard also rejects native drive-letter paths. Override
        # it only for disposable native data, never the coordination workspace.
        with tempfile.TemporaryDirectory() as name, patch.dict(os.environ, {"AGENTBUS_ALLOW_DRVFS": "1"}):
            root = Path(name)
            scaffold_workspace(root)
            with patch.object(sqlite3, "connect", connect), patch.object(restore_lock, "_unlock", unlock):
                with EventStore(root, auto_prune=False) as store:
                    fd = store._restore_lock_fd
                    store.publish(
                        topic="okf/handoff", producer_id="codex", schema_version="1.0",
                        payload={"from": "codex", "to": "factory", "summary": "native distill"},
                    )
                store.close()
                with self.assertRaises(OSError):
                    os.fstat(fd)
                self.assertEqual(distill.distill_workspace(root)["count"], 1)
                with patch.object(distill, "_collect", side_effect=RuntimeError("collect interrupted")):
                    with self.assertRaisesRegex(RuntimeError, "collect interrupted"):
                        distill.distill_workspace(root)
                self.assertEqual(distill.distill_workspace(root)["count"], 0)
            self.assertEqual(cleanup, ["sqlite", "unlock"] * 4)
            exclusive = restore_lock.acquire_exclusive_restore_lock(root)
            restore_lock.release_restore_lock(exclusive)
            self.assertEqual(list(root.rglob("*.tmp")), [])
            self.assertTrue((root / "okf" / "log.md").is_file())
            self.assertTrue((root / ".agentbus" / distill.STATE_NAME).is_file())

    @unittest.skipUnless(sys.platform == "win32", "native LockFileEx/UnlockFileEx")
    def test_native_restore_locks_release_immediately_and_inbox_collection(self):
        from agentbus.restore_lock import (
            acquire_exclusive_restore_lock, acquire_shared_restore_lock,
            release_restore_lock,
        )
        from agentbus.task_inbox import TaskInbox

        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            for _ in range(100):
                shared = acquire_shared_restore_lock(root)
                with self.assertRaises(OSError):
                    acquire_exclusive_restore_lock(root)
                release_restore_lock(shared)
                exclusive = acquire_exclusive_restore_lock(root)
                release_restore_lock(exclusive)
            # This is a disposable inbox, not an AgentBus coordination bus.
            inbox = TaskInbox(root / ".agentbus" / "task_inbox.db", allow_unsafe_sqlite=True)
            connection = inbox._conn
            with self.assertRaises(OSError):
                acquire_exclusive_restore_lock(root)
            del inbox
            gc.collect()
            exclusive = acquire_exclusive_restore_lock(root)
            release_restore_lock(exclusive)
            with self.assertRaises(__import__("sqlite3").ProgrammingError):
                connection.execute("SELECT 1")
            target = root / "unrelated"
            target.write_bytes(b"unchanged")
            (root / ".agentbus" / "restore.lock").unlink()
            os.link(target, root / ".agentbus" / "restore.lock")
            with self.assertRaises(ValueError):
                acquire_shared_restore_lock(root)
            self.assertEqual(target.read_bytes(), b"unchanged")

    def test_restore_and_recovery_refuse_before_any_filesystem_mutation(self):
        for operation in ("restore", "recovery", "startup"):
            with self.subTest(operation=operation), tempfile.TemporaryDirectory() as name:
                root = Path(name)
                state = root / ".agentbus"
                state.mkdir()
                # Include interrupted-restore evidence and a rollback pair.
                (state / "restore_journal.json").write_text('{"state":"CLEANUP"}')
                (state / ".rollback").mkdir()
                (state / ".rollback" / "events.db").write_bytes(b"rollback events")
                (state / ".rollback" / "inbox.db").write_bytes(b"rollback inbox")
                (state / "events.db").write_bytes(b"live events")
                (state / "task_inbox.db").write_bytes(b"live inbox")
                def snapshot():
                    return {str(p.relative_to(root)): p.read_bytes() if p.is_file() else None
                            for p in root.rglob("*")}
                before = snapshot()
                with patch.object(task_backup, "sys", SimpleNamespace(platform="win32"), create=True):
                    with self.assertRaises(OSError) as raised:
                        if operation == "restore":
                            task_backup.restore_paired_databases(
                                root, state / "task_inbox.db", root / "missing-snapshot",
                                actor="op", reason="test")
                        elif operation == "recovery":
                            task_backup.recover_interrupted_restore(root)
                        else:
                            from agentbus.restore_lock import acquire_startup_restore_lock
                            acquire_startup_restore_lock(root)
                self.assertEqual(raised.exception.errno, errno.ENOTSUP)
                self.assertIn("Windows paired restore is disabled", str(raised.exception))
                self.assertEqual(snapshot(), before)

    def test_restore_refuses_before_creating_a_missing_workspace(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name) / "missing"
            with patch.object(task_backup, "sys", SimpleNamespace(platform="win32"), create=True):
                with self.assertRaises(OSError) as raised:
                    task_backup.restore_paired_databases(
                        root, root / "inbox.db", root / "snapshot", actor="op", reason="test")
            self.assertEqual(raised.exception.errno, errno.ENOTSUP)
            self.assertFalse(root.exists())


if __name__ == "__main__":
    unittest.main()
