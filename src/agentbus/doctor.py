"""Read-only diagnostics for an AgentBus workspace and isolated runtime probes."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import platform
import shutil
import sqlite3
import stat
import struct
import subprocess
import sys
import tempfile
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

from agentbus.bin_resolve import resolve_go_binary
from agentbus.identity import (
    configured as identity_configured,
    load_recovery_ledger,
    load_trust_state,
)
from agentbus.rbac import RbacConfig
from agentbus.swarm import _pid_alive, state_path
from agentbus.workspace_guard import diagnose_workspace


@dataclass
class DiagnosticCheck:
    name: str
    status: str
    message: str
    details: dict[str, Any] | None = None


@dataclass
class DoctorReport:
    workspace: str
    overall_status: str
    checks: list[DiagnosticCheck]

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspace": self.workspace,
            "overall_status": self.overall_status,
            "checks": [asdict(check) for check in self.checks],
        }


def check_workspace(workspace: Path) -> DiagnosticCheck:
    if not workspace.is_dir():
        return DiagnosticCheck("workspace", "FAIL", f"workspace does not exist: {workspace}")
    ok, reason = diagnose_workspace(workspace)
    if not ok:
        return DiagnosticCheck("workspace", "FAIL", reason, {"path": str(workspace)})
    if not os.access(workspace, os.R_OK | os.W_OK | os.X_OK):
        return DiagnosticCheck("workspace", "FAIL", "workspace is not readable and writable")
    details: dict[str, Any] = {"path": str(workspace)}
    # F7: root-owned workspaces break multi-user / multi-agent setups — other
    # agents cannot write to the bus and every publish fails at open time.
    try:
        st = workspace.stat()
        details["uid"] = st.st_uid
        details["mode"] = oct(st.st_mode & 0o777)
        effective_uid = os.geteuid()
        if st.st_uid != effective_uid and (st.st_mode & 0o022) == 0:
            owner = "root" if st.st_uid == 0 else f"uid {st.st_uid}"
            return DiagnosticCheck(
                "workspace", "WARN",
                f"workspace is owned by {owner} but you run as uid {effective_uid} "
                "and it is not group/other writable; other agents or runners will "
                "fail to write the bus. Fix ownership, e.g.: "
                f"chown -R {effective_uid} {workspace}",
                details,
            )
    except OSError:
        pass
    marker = workspace / ".agentbus" / "workspace"
    if marker.is_file():
        configured = marker.read_text(encoding="utf-8").strip()
        if configured and Path(configured).expanduser().resolve() != workspace.resolve():
            return DiagnosticCheck(
                "workspace", "FAIL", "workspace marker resolves to a different directory",
                {"marker": configured, "resolved": str(workspace.resolve())},
            )
    return DiagnosticCheck("workspace", "OK", "workspace resolution and filesystem are usable")


def _read_database_header(db: Path) -> tuple[bool, bytes]:
    # POSIX closes release *all* of a process's record locks on that inode.
    # Even a short raw read must therefore run outside any SQLite owner's
    # process. Read only 20 bytes, reject special files without blocking, and
    # bound child lifetime. Immutable SQLite PRAGMAs cannot report WAL mode.
    program = """
import json, os, stat, sys
try:
    fd = os.open(sys.argv[1], os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
except FileNotFoundError:
    print(json.dumps([-1, ""]))
else:
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise OSError("database is not a regular file")
        print(json.dumps([info.st_size, os.read(fd, 20).hex()]))
    finally:
        os.close(fd)
"""
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-c", program, str(db)],
            capture_output=True, text=True, check=True, timeout=5,
        )
    except subprocess.TimeoutExpired:
        raise OSError("database header probe timed out") from None
    except (OSError, subprocess.CalledProcessError):
        raise OSError("database header probe failed") from None
    try:
        lines = [line for line in result.stdout.splitlines() if line.strip()]
        size, header = json.loads(lines[-1])
    except (IndexError, TypeError, ValueError) as exc:
        raise OSError("database header probe returned invalid data") from exc
    return size <= 0, bytes.fromhex(header)


def check_sqlite_runtime(workspace: Path | None = None) -> DiagnosticCheck:
    from agentbus.sqlite_safety import sqlite_runtime_safe

    safe = sqlite_runtime_safe()
    override = os.getenv("AGENTBUS_ALLOW_UNSAFE_SQLITE") == "1"
    from agentbus.store import _sqlite_windows_defaults

    journal = None
    empty = workspace is None
    if workspace is not None:
        try:
            empty, header = _read_database_header(workspace / ".agentbus" / "events.db")
            if len(header) == 20:
                journal = "WAL" if header[18:20] == b"\x02\x02" else "non-WAL"
        except OSError:
            pass
    configured = os.getenv("AGENTBUS_SQLITE_JOURNAL", "").strip().upper()
    mode = (configured if configured in {"WAL", "MEMORY", "DELETE", "TRUNCATE", "PERSIST", "OFF"}
            else "MEMORY" if _sqlite_windows_defaults() else "WAL" if safe else "DELETE")
    effective_journal = ("WAL" if mode == "WAL" else "non-WAL") if empty else journal
    status = "OK" if safe else "WARN" if override or (configured != "WAL" and effective_journal == "non-WAL") else "FAIL"
    message = f"SQLite {sqlite3.sqlite_version}: {'safe' if safe else 'vulnerable'}"
    if not safe and journal == "non-WAL":
        message += "; events database is non-WAL, but WAL inboxes remain affected"
    return DiagnosticCheck("sqlite_runtime", status, message,
                           {"version": sqlite3.sqlite_version, "safe": safe, "override": override,
                            "events_journal": journal, "requested_journal": mode})


def _require_regular_runner_config(path: Path) -> None:
    if not stat.S_ISREG(path.stat().st_mode):
        raise ValueError(f"invalid runner configuration path: {path}")


def _broker_only_source(workspace: Path) -> bool:
    """Return true only when all configured runners access the source through a broker."""
    from agentbus.runner.config import load_runner_config

    found = False
    try:
        for path in (workspace / ".agentbus").glob("runner.*.yaml"):
            _require_regular_runner_config(path)
            raw = yaml.safe_load(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return False
            cfg = load_runner_config(path)
            if cfg.intake.mode != "task_inbox" or not cfg.intake.broker_socket:
                return False
            found = True
    except (OSError, ValueError, TypeError, yaml.YAMLError):
        return False
    return found


def _source_unreadable(source: Path) -> bool:
    missing_sidecar = False
    for index, path in enumerate((source, Path(str(source) + "-wal"), Path(str(source) + "-shm"))):
        try:
            present = index == 0 or path.exists() or path.is_symlink()
        except OSError:
            return True
        if present and not os.access(path, os.R_OK):
            return True
        if index and not present:
            missing_sidecar = True
    if missing_sidecar and not os.access(source.parent, os.W_OK | os.X_OK):
        try:
            _, header = _read_database_header(source)
            return header[18:20] == b"\x02\x02"
        except (OSError, ValueError):
            return False
    return False


def check_database(workspace: Path) -> DiagnosticCheck:
    db = workspace / ".agentbus" / "events.db"
    if not db.is_file():
        return DiagnosticCheck("database", "WARN", "events.db is not initialized", {"path": str(db)})
    if _broker_only_source(workspace) and _source_unreadable(db):
        return DiagnosticCheck("database", "WARN", "broker source is unreadable; health was not verified")
    try:
        _, header = _read_database_header(db)
        with closing(sqlite3.connect(
            f"{db.resolve().as_uri()}?mode=ro", uri=True, timeout=5
        )) as conn:
            integrity = [row[0] for row in conn.execute("PRAGMA integrity_check").fetchall()]
            tables = {
                row[0] for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            columns = {row[1] for row in conn.execute("PRAGMA table_info(events)").fetchall()}
            from agentbus.sla_authority import evaluate as evaluate_sla_expiry

            sla_expiry = evaluate_sla_expiry(conn).to_dict()
        journal = "WAL" if header[18:20] == b"\x02\x02" else "ROLLBACK"
        try:
            configured_busy = int(os.environ.get("AGENTBUS_SQLITE_BUSY_TIMEOUT") or "0")
        except ValueError:
            configured_busy = 0
        busy = configured_busy if configured_busy > 0 else (10000 if os.name == "nt" else 5000)
    except (OSError, sqlite3.Error) as exc:
        if isinstance(exc, sqlite3.OperationalError) and "locked" in str(exc).lower():
            return DiagnosticCheck(
                "database", "WARN", "database inspection deferred while another process holds a SQLite lock",
                {"path": str(db)},
            )
        if (isinstance(exc, (OSError, sqlite3.OperationalError))
                and _source_unreadable(db) and _broker_only_source(workspace)):
            return DiagnosticCheck("database", "WARN", "broker source is unreadable; health was not verified")
        return DiagnosticCheck("database", "FAIL", f"database inspection failed: {exc}")
    required_columns = {
        "event_id", "topic", "producer_id", "timestamp", "schema_version", "payload",
        "status", "trace_id", "span_id", "parent_span_id", "identity_envelope",
        "verification_status", "scoped_idempotency_key",
    }
    required_tables = {"events", "artifacts", "identity_nonces", "identity_key_high_water", "schema_version"}
    missing = sorted(required_columns - columns)
    expected_journal = "ROLLBACK" if os.name == "nt" else "WAL"
    details = {
        "integrity": integrity,
        "journal_mode": journal,
        "busy_timeout_ms": busy,
        "tables": sorted(tables),
        "missing_event_columns": missing,
        "missing_identity_tables": sorted(required_tables - tables),
        "sla_expiry": sla_expiry,
    }
    if integrity != ["ok"] or required_tables - tables or missing:
        return DiagnosticCheck("database", "FAIL", "integrity or schema/migration check failed", details)
    if journal != expected_journal or busy < (10000 if os.name == "nt" else 5000):
        return DiagnosticCheck("database", "WARN", "SQLite runtime settings differ from defaults", details)
    return DiagnosticCheck("database", "OK", "database integrity, schema, journal and timeout verified", details)


def check_rbac(workspace: Path) -> DiagnosticCheck:
    path = workspace / ".agentbus" / "roles.yaml"
    if not path.is_file():
        return DiagnosticCheck("rbac", "WARN", "roles.yaml is absent; no producer role map is active")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("root must be a mapping")
        for key in ("roles", "producers", "token_roles"):
            if key in raw and not isinstance(raw[key], dict):
                raise ValueError(f"{key} must be a mapping")
        config = RbacConfig.from_dict(raw)
        unknown = sorted(
            {role for role in [*config.producers.values(), *config.token_roles.values()] if role not in config.roles}
        )
        for name, role in config.roles.items():
            if not name or not all(isinstance(topic, str) for topic in role.can_publish_topics):
                raise ValueError(f"role {name!r} has invalid publish topics")
        if unknown:
            raise ValueError(f"producer/token mappings reference unknown roles: {', '.join(unknown)}")
    except (OSError, yaml.YAMLError, TypeError, ValueError) as exc:
        return DiagnosticCheck("rbac", "FAIL", f"RBAC configuration invalid: {exc}")
    return DiagnosticCheck(
        "rbac", "OK", "RBAC syntax and role references verified",
        {"roles": sorted(config.roles), "producers": sorted(config.producers)},
    )


_IDENTITY_CUTOVER_STEPS = [
    "agentbus identity root          # create offline root material (offline admin machine)",
    "agentbus identity init          # initialize the workspace identity policy",
    "agentbus identity key           # generate a peer signing key per producer",
    "agentbus identity enroll        # enroll the public key in the workspace registry",
    "agentbus identity mode          # raise the workspace identity mode (audit -> protected -> strict)",
    "agentbus identity reference-monitor  # bind a signed policy to the broker (strict mode)",
]


def check_identity(workspace: Path) -> DiagnosticCheck:
    """Verify AgentID trust state and report isolation claims honestly."""
    if not identity_configured(workspace):
        return DiagnosticCheck(
            "identity",
            "WARN",
            "AgentID is not initialized; events have no cryptographic producer "
            "binding. This is the safe default on shared-UID hosts. To move to "
            "cryptographic identity, follow the staged cutover steps in details.",
            {
                "configured": False,
                "strict_ready": False,
                "strict_cutover_steps": _IDENTITY_CUTOVER_STEPS,
            },
        )
    try:
        state = load_trust_state(workspace, update_high_water=False)
        keys = state.registry.get("keys") or []
        if not isinstance(keys, list):
            raise ValueError("registry keys must be a list")
        active = sorted(
            str(item.get("key_id"))
            for item in keys
            if isinstance(item, dict) and item.get("state") == "active"
        )
        revoked = sorted(str(x) for x in state.registry.get("revoked_key_ids") or [])
        recovery = load_recovery_ledger(workspace)
        from agentbus.runner.adapters.prompt_common import scrub_child_environment

        scrubbed = scrub_child_environment(
            {
                "PATH": "/bin",
                "AGENTBUS_IDENTITY_PRIVATE_KEY": "/private/key",
                "AGENTBUS_TOKEN": "secret",
                "AGENTBUS_BROKER_SOCKET": "/run/broker.sock",
                "SSH_AUTH_SOCK": "/run/ssh.sock",
            }
        )
        child_scrub_ok = scrubbed == {"PATH": "/bin"}
        same_uid = True if os.name != "nt" and hasattr(os, "geteuid") else None
        isolated_monitor = state.policy.get("reference_monitor") not in {
            None,
            "local_audit",
        }
        # A policy assertion is not an isolation receipt. This local process
        # cannot prove that the broker and peers run as distinct principals.
        strict_ready = False
        details = {
            "configured": True,
            "workspace_id": state.workspace_id,
            "mode": state.mode,
            "policy_version": state.policy_version,
            "registry_version": state.registry_version,
            "active_key_ids": active,
            "revoked_key_ids": revoked,
            "recovery_version": int(recovery["recovery_version"]),
            "recovery_events": len(recovery["events"]),
            "child_credential_scrub": child_scrub_ok,
            "reference_monitor": state.policy.get("reference_monitor"),
            "same_uid_shared_host": same_uid,
            "strict_ready": strict_ready,
            "strict_readiness_reason": (
                "external_isolation_receipt_unavailable"
                if isolated_monitor
                else "isolated_reference_monitor_not_configured"
            ),
        }
    except Exception as exc:
        return DiagnosticCheck(
            "identity", "FAIL", f"AgentID policy/registry verification failed: {exc}"
        )
    if not child_scrub_ok:
        return DiagnosticCheck(
            "identity", "FAIL", "child credential scrubbing self-check failed", details
        )
    if not active:
        return DiagnosticCheck(
            "identity", "WARN", "AgentID registry has no active producer keys", details
        )
    if not strict_ready:
        return DiagnosticCheck(
            "identity",
            "WARN",
            "AgentID integrity is active; local doctor cannot prove distinct-principal broker isolation",
            details,
        )
    return DiagnosticCheck(
        "identity", "OK", "AgentID policy, registry and strict isolation verified", details
    )


def check_schema_registry(workspace: Path) -> DiagnosticCheck:
    db = workspace / ".agentbus" / "events.db"
    try:
        if not db.is_file():
            return DiagnosticCheck("schema_registry", "WARN", "schema registry is not initialized")
        if _broker_only_source(workspace) and _source_unreadable(db):
            return DiagnosticCheck("schema_registry", "WARN", "broker-only schema source is unreadable")
        conn = sqlite3.connect(
            f"{db.resolve().as_uri()}?mode=ro&immutable=1", uri=True, timeout=5
        )
        present = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='topic_schemas'"
        ).fetchone()
        if not present:
            conn.close()
            return DiagnosticCheck("schema_registry", "WARN", "topic_schemas table is absent")
        rows = conn.execute("SELECT topic_name, json_schema FROM topic_schemas").fetchall()
        conn.close()
        for topic, raw_schema in rows:
            Draft202012Validator.check_schema(json.loads(raw_schema))
            if not isinstance(topic, str) or not topic:
                raise ValueError("empty topic name")
    except Exception as exc:
        if (isinstance(exc, (OSError, sqlite3.OperationalError))
                and _source_unreadable(db) and _broker_only_source(workspace)):
            return DiagnosticCheck("schema_registry", "WARN", "broker-only schema source is unreadable")
        return DiagnosticCheck("schema_registry", "FAIL", f"schema registry invalid: {exc}")
    return DiagnosticCheck("schema_registry", "OK", f"validated {len(rows)} registered schema(s)")


def _binary_arch(path: Path) -> str | None:
    data = path.read_bytes()[:64]
    if data[:4] == b"\x7fELF" and len(data) >= 20:
        endian = "<" if data[5] == 1 else ">"
        return {62: "x86_64", 183: "arm64"}.get(struct.unpack(endian + "H", data[18:20])[0])
    if data[:2] == b"MZ" and len(data) >= 64:
        pe_offset = struct.unpack("<I", data[60:64])[0]
        with path.open("rb") as stream:
            stream.seek(pe_offset + 4)
            return {0x8664: "x86_64", 0xAA64: "arm64"}.get(struct.unpack("<H", stream.read(2))[0])
    magic = data[:4]
    if magic in {b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf"} and len(data) >= 8:
        endian = "<" if magic == b"\xcf\xfa\xed\xfe" else ">"
        return {0x01000007: "x86_64", 0x0100000C: "arm64"}.get(struct.unpack(endian + "I", data[4:8])[0])
    return None


def check_go_binaries() -> DiagnosticCheck:
    expected = platform.machine().lower()
    expected = "x86_64" if expected in {"amd64", "x86_64"} else "arm64" if expected in {"aarch64", "arm64"} else expected
    details: dict[str, Any] = {}
    missing: list[str] = []
    failures: list[str] = []
    unknown_arch: list[str] = []
    for name, env_var in (("agentbus-go-worker", "AGENTBUS_GO_WORKER"), ("agentbus-go-serve", "AGENTBUS_GO_SERVE")):
        try:
            path = resolve_go_binary(name, env_var=env_var)
            arch = _binary_arch(path)
            details[name] = {"path": str(path), "architecture": arch, "executable": os.access(path, os.X_OK)}
            if not os.access(path, os.X_OK) or (arch is not None and arch != expected):
                failures.append(name)
            elif arch is None:
                unknown_arch.append(name)
        except (FileNotFoundError, OSError) as exc:
            missing.append(f"{name}: {exc}")
    if failures:
        return DiagnosticCheck("go_binaries", "FAIL", f"unusable or wrong-architecture binaries: {', '.join(failures)}", details)
    if missing:
        return DiagnosticCheck("go_binaries", "WARN", "optional Go helpers not found", {**details, "missing": missing})
    if unknown_arch:
        return DiagnosticCheck(
            "go_binaries", "WARN",
            f"could not identify binary architecture: {', '.join(unknown_arch)}",
            details,
        )
    return DiagnosticCheck("go_binaries", "OK", "Go helpers are executable and match the host architecture", details)


def check_process_state(workspace: Path) -> DiagnosticCheck:
    path = state_path(workspace)
    if not path.is_file():
        return DiagnosticCheck("process_state", "OK", "no managed process state recorded")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        services = data.get("services", {})
        if not isinstance(services, dict):
            raise ValueError("services must be a mapping")
        stale = sorted(
            name for name, record in services.items()
            if not isinstance(record, dict) or not _pid_alive(int(record.get("pid") or 0))
        )
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
        return DiagnosticCheck("process_state", "FAIL", f"process metadata invalid: {exc}")
    if stale:
        return DiagnosticCheck("process_state", "WARN", f"stale process records: {', '.join(stale)}", {"state": str(path)})
    return DiagnosticCheck("process_state", "OK", f"verified {len(services)} live process record(s)")


def check_disk(workspace: Path) -> DiagnosticCheck:
    try:
        usage = shutil.disk_usage(workspace)
        free_mb = usage.free // (1024 * 1024)
    except OSError as exc:
        return DiagnosticCheck("disk", "FAIL", f"disk inspection failed: {exc}")
    status = "FAIL" if free_mb < 200 else "WARN" if free_mb < 1000 else "OK"
    return DiagnosticCheck("disk", status, f"{free_mb} MiB free", {"free_bytes": usage.free})


def check_isolated_publish_poll() -> DiagnosticCheck:
    from agentbus.store import EventStore

    try:
        with tempfile.TemporaryDirectory(prefix="agentbus-doctor-") as directory:
            store = EventStore(Path(directory))
            event, duplicate = store.publish(
                topic="okf/handoff", producer_id="doctor", schema_version="1.0",
                payload={"from": "doctor", "to": "doctor", "summary": "isolated diagnostic"},
                skip_rbac=True,
            )
            result = store.poll("okf/handoff")
            store.close()
            if duplicate or [item["event_id"] for item in result["events"]] != [event.event_id]:
                raise RuntimeError("round trip returned unexpected events")
    except Exception as exc:
        return DiagnosticCheck("isolated_publish_poll", "FAIL", f"isolated round trip failed: {exc}")
    return DiagnosticCheck("isolated_publish_poll", "OK", "isolated publish/poll round trip passed")


async def _mcp_probe() -> tuple[int, str]:
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    with tempfile.TemporaryDirectory(prefix="agentbus-mcp-doctor-") as directory:
        env = os.environ.copy()
        env["AGENTBUS_PRODUCER_ID"] = "doctor"
        params = StdioServerParameters(
            command=sys.executable,
            args=["-m", "agentbus.cli", "--quiet", "serve", "--workspace", directory],
            env=env,
        )
        async with asyncio.timeout(10):
            async with stdio_client(params) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    names = {tool.name for tool in tools.tools}
                    required = {"agentbus_publish", "agentbus_poll", "agentbus_status"}
                    if not required <= names:
                        raise RuntimeError(f"missing tools: {sorted(required - names)}")
                    return len(names), "protocol initialization and tools/list succeeded"


def check_mcp_stdio() -> DiagnosticCheck:
    try:
        count, message = asyncio.run(_mcp_probe())
    except Exception as exc:
        return DiagnosticCheck(
            "mcp_stdio", "FAIL",
            f"MCP stdio probe failed ({type(exc).__name__}): {exc}",
        )
    return DiagnosticCheck("mcp_stdio", "OK", message, {"tool_count": count})


def check_versions() -> DiagnosticCheck:
    packages = {}
    for name in ("okf-agentbus", "mcp", "click", "jsonschema"):
        try:
            packages[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            packages[name] = "not-installed"
    return DiagnosticCheck(
        "versions", "OK", "runtime versions collected (environment values are not emitted)",
        {"python": platform.python_version(), "platform": platform.platform(), "packages": packages},
    )


def check_hitl_reviewers(workspace: Path) -> DiagnosticCheck:
    """Warn when RBAC is on but no role grants can_approve (F3).

    Hand-rolled roles.yaml files routinely omit an approving role, which makes
    every approve/reject fail with 403. HITL is flagship functionality; a
    workspace configured for intercepts but unable to ever approve should say
    so before the first blocked review, not after.
    """
    from agentbus.rbac import load_rbac_config

    config = load_rbac_config(workspace)
    if config is None:
        return DiagnosticCheck(
            "hitl_reviewers", "OK", "RBAC not configured; HITL review unrestricted"
        )
    approving = sorted(name for name, role in config.roles.items() if role.can_approve)
    if not approving:
        return DiagnosticCheck(
            "hitl_reviewers", "WARN",
            "no role grants can_approve; approve/reject will fail with 403. "
            "Add to .agentbus/roles.yaml:  roles: {approver: {can_approve: true}} "
            "producers: {<reviewer-id>: approver}   (or run: agentbus config init-rbac)",
            {"approving_roles": []},
        )
    return DiagnosticCheck(
        "hitl_reviewers", "OK",
        "HITL approver roles present: " + ", ".join(approving),
        {"approving_roles": approving},
    )


def check_optional_extras(workspace: Path) -> DiagnosticCheck:
    """Report optional 'obs' extras against what the workspace actually configures.

    Silent degradation (a configured ``watch`` service exiting, or ``monitor``
    falling back to plain polling without saying why) is a reliability defect,
    not a feature. This check makes the missing-dependency state visible.
    """
    extras = {"rich": "monitor TUI rendering", "textual": "monitor TUI", "watchdog": "watch service"}
    missing: dict[str, str] = {}
    for module, purpose in extras.items():
        try:
            __import__(module)
        except ImportError:
            missing[module] = purpose
    configured_watch = False
    swarm_yaml = workspace / ".agentbus" / "swarm.yaml"
    if swarm_yaml.is_file():
        try:
            data = yaml.safe_load(swarm_yaml.read_text(encoding="utf-8")) or {}
            services = data.get("services")
            if isinstance(services, dict):
                for record in services.values():
                    if not isinstance(record, dict):
                        continue
                    enabled = record.get("enabled", True)
                    command = " ".join(
                        str(part) for part in (record.get("command") or [])
                    )
                    if enabled and (" watch" in f" {command}" or command.endswith(" watch")):
                        configured_watch = True
        except (OSError, yaml.YAMLError):
            pass
    if missing and configured_watch:
        return DiagnosticCheck(
            "optional_extras",
            "WARN",
            "configured services need missing optional extras: "
            + ", ".join(f"{name} ({missing[name]})" for name in sorted(missing))
            + ". Install with: pip install 'okf-agentbus[obs]'",
            {"missing": missing, "swarm_configures_watch": True},
        )
    if missing:
        return DiagnosticCheck(
            "optional_extras",
            "OK",
            "optional extras absent but nothing configured requires them "
            f"({', '.join(sorted(missing))}); install 'okf-agentbus[obs]' for the "
            "watch service (rich and textual monitor TUI are built-in)",
            {"missing": missing, "swarm_configures_watch": False},
        )
    return DiagnosticCheck(
        "optional_extras", "OK", "extras (rich, textual, watchdog) importable"
    )


def check_runtime_consistency(workspace: Path) -> DiagnosticCheck:
    """Detect import-path drift between checkouts (A7).

    The recurring failure mode: the active runtime imports agentbus from a
    mirror checkout (e.g. ``projects/agentbus-<branch>``) while fixes land in
    the canonical ``projects/agentbus``. Both get patched, drift recurs. This
    check names the drift instead of letting processes disagree silently.
    """
    details: dict[str, Any] = {}
    import agentbus as _agentbus  # local import: report the module actually loaded

    loaded = Path(_agentbus.__file__ or "").resolve()
    loaded_str = str(loaded)
    details["loaded_module"] = loaded_str
    details["loaded_version"] = getattr(_agentbus, "__version__", "unknown")
    # Drift means loading from a NON-canonical checkout (a mirror worktree like
    # projects/agentbus-<branch>). Two states are healthy: the canonical
    # checkout itself, or an installed release from site-packages.
    canonical = workspace / "projects" / "agentbus" / "src" / "agentbus" / "__init__.py"
    if canonical.is_file():
        details["canonical_module"] = str(canonical.resolve())
    if "projects/agentbus-" in loaded_str and loaded != canonical.resolve():
        return DiagnosticCheck(
            "runtime_consistency",
            "WARN",
            "runtime imports agentbus from a non-canonical checkout; fixes "
            "landed in projects/agentbus may not be live. Point the runtime "
            "venv at projects/agentbus/src or reinstall from canonical.",
            details,
        )
    drift: list[str] = []
    state = state_path(workspace)
    if state.is_file():
        try:
            data = json.loads(state.read_text(encoding="utf-8"))
            for name, record in (data.get("services") or {}).items():
                if not isinstance(record, dict):
                    continue
                cmd = " ".join(str(part) for part in (record.get("cmdline") or record.get("command") or []))
                if "agentbus" in cmd and "projects/agentbus-" in cmd.replace("\\", "/"):
                    drift.append(name)
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            pass
    if drift:
        return DiagnosticCheck(
            "runtime_consistency",
            "WARN",
            "running services reference a mirror checkout: " + ", ".join(sorted(drift)),
            details,
        )
    return DiagnosticCheck(
        "runtime_consistency", "OK", "runtime imports resolve to canonical agentbus", details
    )


def check_task_inbox(workspace: Path) -> DiagnosticCheck:
    """Inspect configured capture and the default inbox without creating either."""
    source = workspace / ".agentbus" / "events.db"
    inbox = workspace / ".agentbus" / "task_inbox.db"
    inboxes: set[Path] = set()
    broker_inboxes: set[Path] = set()
    direct_inboxes: set[Path] = set()
    runner_configured = False
    details: dict[str, Any] = {"capture": False, "inbox": False}
    try:
        from agentbus.runner.config import load_runner_config

        for config_path in (workspace / ".agentbus").glob("runner.*.yaml"):
            _require_regular_runner_config(config_path)
            cfg = load_runner_config(config_path)
            if cfg.intake.mode != "task_inbox":
                continue
            runner_configured = True
            raw_inbox = cfg.intake.inbox_path
            if not raw_inbox:
                raise ValueError("configured inbox path is missing")
            raw_path = Path(raw_inbox)
            joined = raw_path if raw_path.is_absolute() else workspace / raw_path
            configured = joined.parent.resolve() / joined.name
            if not configured.is_relative_to(workspace.resolve()):
                raise ValueError("configured inbox must be inside workspace")
            if not cfg.intake.broker_socket:
                from agentbus.restore_lock import require_inbox_workspace
                require_inbox_workspace(configured, workspace)
            inboxes.add(configured)
            if cfg.intake.broker_socket:
                broker_inboxes.add(configured)
            else:
                direct_inboxes.add(configured)
        if inbox not in inboxes and (inbox.exists() or inbox.is_symlink()):
            inboxes.add(inbox)
        details["inbox_paths"] = [str(path) for path in sorted(inboxes)]
        if source.is_symlink():
            raise ValueError("events database must not be a symlink")
        source_unreadable = False
        source_unsafe_runtime = False
        if source.exists() and _broker_only_source(workspace) and _source_unreadable(source):
            source_unreadable = True
        elif source.exists():
            try:
                from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError, require_safe_sqlite

                _, header = _read_database_header(source)
                if len(header) != 20:
                    raise ValueError("cannot determine events database journal mode")
                try:
                    require_safe_sqlite(journal_mode="WAL" if header[18:20] == b"\x02\x02" else "DELETE")
                except UnsafeSQLiteRuntimeError:
                    if not _broker_only_source(workspace):
                        raise
                    source_unsafe_runtime = True
                if not source_unsafe_runtime:
                    with closing(sqlite3.connect(f"{source.absolute().as_uri()}?mode=ro", uri=True, timeout=5)) as conn:
                        objects = {(row[0], row[1]) for row in conn.execute(
                            "SELECT type,name FROM sqlite_master WHERE type IN ('table','trigger')"
                        )}
                        capture_tables = {"inbox_capture_meta", "inbox_capture_routes", "inbox_outbox",
                                          "inbox_outbox_destinations", "inbox_outbox_adoption",
                                          "inbox_outbox_timeout_delivered"}
                        capture_triggers = {"inbox_capture_insert", "inbox_capture_approval", "inbox_capture_retain"}
                        present = ({("table", name) for name in capture_tables}
                                   | {("trigger", name) for name in capture_triggers}) & objects
                        if present:
                            details["capture"] = True
                            required = {("table", name) for name in capture_tables} | {
                                ("trigger", name) for name in (
                                    "inbox_capture_insert", "inbox_capture_approval", "inbox_capture_retain")
                            }
                            if not required <= objects:
                                raise ValueError("capture schema or triggers are incomplete")
                            columns = {row[1] for row in conn.execute("PRAGMA table_info(inbox_outbox)")}
                            if not {"event_id", "recipient", "envelope_json", "envelope_digest", "state"} <= columns:
                                raise ValueError("capture outbox schema is incomplete")
                            versions = conn.execute("SELECT singleton,version FROM inbox_capture_meta").fetchall()
                            if versions != [(1, 2)]:
                                raise ValueError("capture metadata is missing or unsupported")
                            details["routes"] = conn.execute("SELECT count(*) FROM inbox_capture_routes").fetchone()[0]
                            if not details["routes"]:
                                raise ValueError("capture has no routes")
            except (OSError, sqlite3.OperationalError):
                if (not _broker_only_source(workspace)
                        or not _source_unreadable(source)):
                    raise
                source_unreadable = True
        shadow = False
        unreadable = []
        inaccessible_lock = []
        unsafe_runtime = []
        from agentbus.task_inbox import TaskInboxReader
        from agentbus.sqlite_safety import UnsafeSQLiteRuntimeError
        found_inbox = False
        for inbox in sorted(inboxes):
            try:
                try:
                    info = inbox.lstat()
                except FileNotFoundError:
                    continue
                found_inbox = True
                import stat
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError("inbox is not a regular unlinked database")
                if os.name == "posix" and info.st_mode & 0o7777 != 0o600:
                    raise ValueError("inbox permissions must be 0600")
                reader_context = TaskInboxReader(inbox, workspace=workspace)
            except UnsafeSQLiteRuntimeError:
                if inbox not in broker_inboxes or inbox in direct_inboxes:
                    raise
                unsafe_runtime.append(str(inbox))
                continue
            except (PermissionError, sqlite3.OperationalError) as exc:
                if inbox not in broker_inboxes or inbox in direct_inboxes:
                    raise
                lock_path = workspace.resolve() / ".agentbus" / "restore.lock"
                if isinstance(exc, PermissionError) and exc.filename and Path(exc.filename) == lock_path:
                    inaccessible_lock.append(str(inbox))
                elif _source_unreadable(inbox):
                    unreadable.append(str(inbox))
                else:
                    raise
                continue
            try:
                with reader_context as reader:
                    conn = reader._conn
                    integrity = [row[0] for row in conn.execute("PRAGMA integrity_check")]
                    version = conn.execute("PRAGMA user_version").fetchone()[0]
                    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                    shadow = shadow or "task_shadow_mode" in tables
                    details.update(integrity=integrity, inbox_version=version)
                    if integrity != ["ok"]:
                        raise ValueError("inbox integrity check failed")
            except (PermissionError, sqlite3.OperationalError):
                if inbox not in broker_inboxes or inbox in direct_inboxes or not _source_unreadable(inbox):
                    raise
                unreadable.append(str(inbox))
                continue
        details["inbox"] = found_inbox
        if inaccessible_lock:
            details["inaccessible_restore_lock_inboxes"] = sorted(inaccessible_lock)
        if unsafe_runtime:
            details["unsafe_runtime_inboxes"] = sorted(unsafe_runtime)
        if unreadable:
            details["unreadable_inboxes"] = sorted(unreadable)
        if source_unsafe_runtime:
            return DiagnosticCheck("task_inbox", "WARN", "local SQLite runtime prevented broker source verification", details)
        if source_unreadable:
            return DiagnosticCheck("task_inbox", "WARN", "broker source is unreadable; health was not verified", details)
        if inaccessible_lock:
            return DiagnosticCheck("task_inbox", "WARN", "restore lock is unreadable; broker inbox health was not verified", details)
        if unsafe_runtime:
            return DiagnosticCheck("task_inbox", "WARN", "local SQLite runtime prevented broker inbox verification", details)
        if unreadable:
            return DiagnosticCheck("task_inbox", "WARN", "broker-configured inbox is unreadable; health was not verified", details)
        if shadow:
            return DiagnosticCheck("task_inbox", "WARN", "shadow inbox available for inspection only; unavailable for live routing", details)
        if details["capture"] and not inboxes:
            return DiagnosticCheck("task_inbox", "WARN", "capture configured; inbox destination unknown", details)
        if runner_configured and any(not path.is_file() for path in inboxes):
            return DiagnosticCheck("task_inbox", "WARN", "a configured inbox is missing", details)
    except (OSError, sqlite3.Error, TypeError, ValueError, RuntimeError, yaml.YAMLError) as exc:
        return DiagnosticCheck("task_inbox", "FAIL", str(exc), details)
    return DiagnosticCheck("task_inbox", "OK", "inbox and capture inspected" if details["capture"] or details["inbox"] else "inbox not configured", details)


def run_doctor(workspace: Path) -> DoctorReport:
    checks = [
        check_workspace(workspace), check_sqlite_runtime(workspace), check_database(workspace), check_rbac(workspace),
        check_identity(workspace),
        check_schema_registry(workspace), check_go_binaries(), check_process_state(workspace),
        check_optional_extras(workspace), check_runtime_consistency(workspace),
        check_hitl_reviewers(workspace),
        check_disk(workspace), check_task_inbox(workspace), check_isolated_publish_poll(), check_mcp_stdio(), check_versions(),
    ]
    overall = "FAIL" if any(c.status == "FAIL" for c in checks) else "WARN" if any(c.status == "WARN" for c in checks) else "OK"
    return DoctorReport(str(workspace.resolve()), overall, checks)
