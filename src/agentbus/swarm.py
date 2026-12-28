"""Swarm orchestration — agentbus up/down/ps/logs (v0.10.0).

Reads ``.agentbus/swarm.yaml`` (Compose-style), spawns background services with
cross-OS process groups so Ctrl+C / ``agentbus down`` does not orphan agents.
"""

from __future__ import annotations

import json
import ntpath
import os
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from collections.abc import Collection
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, IO

import yaml

SWARM_FILENAME = "swarm.yaml"
STATE_FILENAME = "swarm.state.json"
LOG_DIRNAME = "logs"

# Windows creation flag (avoid importing subprocess.CREATE_* on POSIX type-checkers)
_CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
_IS_WINDOWS = sys.platform == "win32"


@dataclass
class ServiceSpec:
    name: str
    command: str
    env: dict[str, str] = field(default_factory=dict)
    cwd: str | None = None
    enabled: bool = True


@dataclass
class SwarmConfig:
    version: str
    services: dict[str, ServiceSpec]
    path: Path


def swarm_dir(workspace: Path) -> Path:
    return workspace.resolve() / ".agentbus"


def swarm_yaml_path(workspace: Path) -> Path:
    return swarm_dir(workspace) / SWARM_FILENAME


def state_path(workspace: Path) -> Path:
    return swarm_dir(workspace) / STATE_FILENAME


def logs_dir(workspace: Path) -> Path:
    return swarm_dir(workspace) / LOG_DIRNAME


def load_swarm_config(workspace: Path, *, validate_inbox: bool = True) -> SwarmConfig:
    path = swarm_yaml_path(workspace)
    if not path.is_file():
        raise FileNotFoundError(
            f"missing {path} — create a swarm.yaml (see docs / examples/swarm.yaml)"
        )
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError("swarm.yaml root must be a mapping")
    version = str(raw.get("version") or "1.0")
    services_raw = raw.get("services") or {}
    if not isinstance(services_raw, dict) or not services_raw:
        raise ValueError("swarm.yaml must define a non-empty 'services' mapping")
    services: dict[str, ServiceSpec] = {}
    for name, defn in services_raw.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"invalid service name: {name!r}")
        # Prevent path traversal into log/state paths
        if any(ch in name for ch in ("/", "\\", "..")) or name in {".", ".."}:
            raise ValueError(f"invalid service name (path-unsafe): {name!r}")
        if isinstance(defn, str):
            command = defn
            env: dict[str, str] = {}
            cwd = None
            enabled = True
        elif isinstance(defn, dict):
            # enabled: false → defined but not started by `agentbus up` (v0.15 Phase F)
            enabled = bool(defn.get("enabled", True))
            command = defn.get("command")
            if not command or not isinstance(command, str):
                raise ValueError(f"service '{name}' requires string 'command'")
            env = {str(k): str(v) for k, v in (defn.get("env") or {}).items()}
            cwd = defn.get("cwd")
            if cwd is not None:
                cwd = str(cwd)
        else:
            raise ValueError(f"service '{name}' must be a string command or mapping")
        services[name] = ServiceSpec(
            name=name, command=command, env=env, cwd=cwd, enabled=enabled
        )
    if not any(s.enabled for s in services.values()):
        raise ValueError(
            "swarm.yaml has no enabled services "
            "(all entries set enabled: false — flip at least one to true)"
        )
    config = SwarmConfig(version=version, services=services, path=path)
    if validate_inbox:
        _validate_inbox_exclusivity(workspace, config)
    return config


def _validate_inbox_exclusivity(workspace: Path, config: SwarmConfig) -> None:
    """Reject configured legacy consumers for any durable-inbox recipient."""
    from agentbus.runner.config import load_runner_config

    inbox: set[str] = set()
    legacy: set[str] = set()
    go_recipients: set[str] = set()
    wildcard = False
    for service in config.services.values():
        if not service.enabled:
            continue
        configured_argv = _parse_command(service.command)
        args, module = _command_target(configured_argv, strict=True)
        is_agentbus = bool(args) and (
            (_executable(args[0]) == "agentbus" and module in (None, "agentbus"))
            or module == "agentbus.cli"
        )
        if is_agentbus:
            index = 1
            while index < len(args) and args[index] in {"-q", "--quiet"}:
                index += 1
            if index < len(args) and args[index] == "--":
                index += 1
            args = [args[0], *args[index:]]
            if args[1:2] and args[1].startswith("-") and any(
                token in {"run", "worker"} for token in args[2:]
            ):
                raise ValueError(f"service {service.name} has an unsupported agentbus global option")
        is_runner = is_agentbus and args[1:2] == ["run"]
        is_worker = is_agentbus and args[1:3] in (["worker", "up"], ["worker", "once"])
        if not (is_runner or is_worker):
            if not is_agentbus and (
                _shell_wraps_agentbus_consumer(configured_argv)
                or re.search(
                    r"(?:^|[ /])agentbus(?:\s+run\b|\s+worker\s+(?:up|once)\b)",
                    " ".join(configured_argv),
                )
            ):
                raise ValueError(f"service {service.name} has an unsupported agentbus launcher")
            continue
        cwd = workspace.resolve()
        if service.cwd:
            service_cwd = Path(service.cwd)
            cwd = (service_cwd if service_cwd.is_absolute() else cwd / service_cwd).resolve()
        workspace_args = [i for i, token in enumerate(args) if token == "--workspace" or token.startswith("--workspace=")]
        if workspace_args:
            index = workspace_args[-1]
            token = args[index]
            value = token.split("=", 1)[1] if "=" in token else (args[index + 1] if index + 1 < len(args) else "")
            if not value or (cwd / Path(value).expanduser()).resolve() != workspace.resolve():
                raise ValueError(f"service {service.name} has a workspace different from the swarm root")
        name = _config_argument(args)
        if not name and is_worker:
            path = workspace.resolve() / ".agentbus" / "worker.yaml"
        else:
            if not name:
                raise ValueError(f"service {service.name} requires an explicit config")
            path = Path(name)
            if not path.is_absolute():
                cwd = workspace.resolve()
                if service.cwd:
                    service_cwd = Path(service.cwd)
                    cwd = service_cwd if service_cwd.is_absolute() else cwd / service_cwd
                path = cwd.resolve() / path
        if is_runner:
            runner = load_runner_config(path)
            if runner.intake.mode == "task_inbox":
                inbox.add(runner.producer_id)
            else:
                legacy.update(runner.accept_to)
        else:
            try:
                raw = yaml.safe_load(path.read_text(encoding="utf-8"))
            except FileNotFoundError as exc:
                raise ValueError(f"worker config does not exist: {path}") from exc
            if not isinstance(raw, dict) or not isinstance(raw.get("subscribe"), list):
                raise ValueError(f"invalid worker config: {path}")
            for subscription in raw["subscribe"]:
                if not isinstance(subscription, dict) or not isinstance(subscription.get("to", []), list):
                    raise ValueError(f"invalid worker subscription: {path}")
                if subscription.get("topic", "") not in ("", "okf/handoff"):
                    continue
                # Go workers match * and all only to broadcasts; an empty list matches all recipients.
                recipients = subscription.get("to", [])
                if not recipients:
                    wildcard = True
                else:
                    go_recipients.update(value.strip().lower() for value in recipients if isinstance(value, str) and value.strip().lower() not in {"", "*", "all"})
    if not legacy and not go_recipients and not wildcard:
        return
    db = workspace / ".agentbus" / "events.db"
    if db.exists():
        try:
            with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
                if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_capture_routes'").fetchone():
                    inbox.update(row[0] for row in conn.execute("SELECT DISTINCT recipient FROM inbox_capture_routes"))
                if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_outbox'").fetchone():
                    inbox.update(row[0] for row in conn.execute("SELECT DISTINCT recipient FROM inbox_outbox"))
        except sqlite3.Error as exc:
            raise ValueError(f"unreadable events database {db}: {exc}") from exc
    conflict = {recipient for recipient in inbox if wildcard or recipient in legacy or recipient.strip().lower() in go_recipients}
    if conflict:
        raise ValueError("inbox and legacy services overlap for recipient(s): " + ", ".join(sorted(conflict)))


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_state(workspace: Path) -> dict[str, Any]:
    path = state_path(workspace)
    if not path.is_file():
        return {"workspace": str(workspace.resolve()), "services": {}, "updated_at": None}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {"workspace": str(workspace.resolve()), "services": {}, "updated_at": None}
    if not isinstance(data, dict):
        return {"workspace": str(workspace.resolve()), "services": {}, "updated_at": None}
    data.setdefault("services", {})
    return data


def _write_state(workspace: Path, state: dict[str, Any]) -> None:
    path = state_path(workspace)
    path.parent.mkdir(parents=True, exist_ok=True)
    state["workspace"] = str(workspace.resolve())
    state["updated_at"] = _now_iso()
    # Replace the state file atomically.  A supervisor interruption must not
    # leave a valid-looking but empty file that makes `ps` forget live services.
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            tmp.write(json.dumps(state, indent=2) + "\n")
            tmp.flush()
            os.fsync(tmp.fileno())
        try:
            os.chmod(tmp_path, 0o600)
        except OSError:
            pass
        os.replace(tmp_path, path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform.startswith("win"):
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel.CloseHandle.restype = wintypes.BOOL
        handle = kernel.OpenProcess(0x00100000, False, pid)
        if not handle:
            return ctypes.get_last_error() == 5
        try:
            return kernel.WaitForSingleObject(handle, 0) == 0x102
        finally:
            kernel.CloseHandle(handle)
    if not _IS_WINDOWS:
        # Prefer /proc when present (Linux) so zombies (state Z) count as dead.
        # Fall back to os.kill(0) on macOS/BSD where /proc is unavailable.
        stat_path = Path(f"/proc/{pid}/stat")
        if stat_path.is_file():
            try:
                raw = stat_path.read_text(encoding="utf-8", errors="replace")
                rparen = raw.rfind(")")
                if rparen != -1 and len(raw) > rparen + 2:
                    state = raw[rparen + 2]
                    if state in {"Z", "X"}:  # zombie / dead
                        return False
                return True
            except OSError:
                pass
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _proc_environment(pid: int) -> dict[str, str]:
    """Read a Linux process environment without requiring optional psutil."""
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes()
    except (OSError, PermissionError):
        return {}
    result: dict[str, str] = {}
    for item in raw.split(b"\0"):
        if b"=" not in item:
            continue
        key, value = item.split(b"=", 1)
        try:
            result[key.decode()] = value.decode()
        except UnicodeDecodeError:
            continue
    return result


def _proc_command(pid: int) -> list[str]:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except (OSError, PermissionError):
        return []
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part]


def _proc_started_at(pid: int) -> str | None:
    """Return a process start timestamp on Linux, if available."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rparen = raw.rfind(")")
        if rparen == -1:
            return None
        fields = raw[rparen + 2 :].split()
        # fields starts at proc stat field 3; starttime is field 22.
        start_ticks = int(fields[19])
        clk_tck = os.sysconf("SC_CLK_TCK")
        boot_time = None
        for line in Path("/proc/stat").read_text(encoding="utf-8").splitlines():
            if line.startswith("btime "):
                boot_time = int(line.split()[1])
                break
        if boot_time is None or clk_tck <= 0:
            return None
        return datetime.fromtimestamp(
            boot_time + (start_ticks / clk_tck), tz=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OSError, ValueError, IndexError, TypeError):
        return None


def _config_argument(argv: list[str]) -> str | None:
    result = None
    for index, token in enumerate(argv):
        if token == "--config" and index + 1 < len(argv):
            result = argv[index + 1]
        if token.startswith("--config="):
            result = token.split("=", 1)[1]
    return result


def _executable(token: str) -> str:
    name = ntpath.basename(token)
    if os.name == "nt" or sys.platform == "win32":
        return name.lower().removesuffix(".exe")
    return name


def _command_target(argv: list[str], *, strict: bool = False) -> tuple[list[str], str | None]:
    argv, split = _unwrap_launchers(argv, strict=strict)
    module = None
    if len(argv) >= 2 and re.fullmatch(r"python(?:[0-9.]+)?", _executable(argv[0])):
        index = 1
        options = True
        while index < len(argv):
            flag = argv[index]
            if flag == "--":
                index += 1
                options = False
                break
            if re.fullmatch(r"-[diuBbEOsSIqvPR]+", flag):
                index += 1
            elif flag in {"-W", "-X"} and index + 1 < len(argv):
                index += 2
            elif (flag.startswith("-W") or flag.startswith("-X")) and len(flag) > 2:
                index += 1
            else:
                break
        if options and index + 1 < len(argv) and argv[index] == "-m":
            module = argv[index + 1]
            argv = argv[index + 1:]
        elif index < len(argv) and not argv[index].startswith("-"):
            argv = argv[index:]
    if split and argv and _executable(argv[0]) in {"agentbus", "agentbus.__main__"}:
        if strict:
            raise ValueError("unsupported env split-string launcher for agentbus")
        return [], None
    return argv, module


def _is_agentbus_consumer(argv: list[str]) -> bool:
    args, module = _command_target(argv, strict=True)
    if not args or not (
        (_executable(args[0]) == "agentbus" and module in (None, "agentbus"))
        or module == "agentbus.cli"
    ):
        return False
    index = 1
    while index < len(args) and args[index] in {"-q", "--quiet"}:
        index += 1
    if index < len(args) and args[index] == "--":
        index += 1
    return (index < len(args) and args[index] in {"run", "worker"}) or any(
        token in {"run", "worker"} for token in args[index + 1 :]
    )


def _shell_wraps_agentbus_consumer(argv: list[str]) -> bool:
    args, _ = _command_target(argv, strict=True)
    if not args or _executable(args[0]) not in {"sh", "bash", "dash", "zsh", "ash", "ksh"}:
        return False
    for index, token in enumerate(args[1:-1], start=1):
        if token == "-c":
            return _is_agentbus_consumer(_parse_command(args[index + 1]))
    return False


def _command_matches(actual: list[str], expected: list[str], *, prefix: bool = False, strict: bool = False) -> bool:
    """Match executable and arguments after supported launcher prefixes."""
    actual, actual_module = _command_target(actual, strict=strict)
    expected, expected_module = _command_target(expected, strict=strict)
    if ((actual_module is not None and actual_module != "agentbus")
            or (expected_module is not None and expected_module != "agentbus")):
        if actual_module != expected_module:
            return False
    if not actual or not expected or _executable(actual[0]) != _executable(expected[0]):
        return False
    return actual[1 : len(expected)] == expected[1:] if prefix else actual[1:] == expected[1:]


_SUPERVISOR_PREFIXES = frozenset({
    "tini", "tini-static", "dumb-init", "catatonit", "docker-init",
    "setsid", "nohup", "nice", "ionice", "timeout", "stdbuf",
    "taskset", "chpst", "setpriv", "su-exec", "gosu",
})
_TINI_LAUNCHERS = frozenset({"tini", "tini-static", "docker-init"})
# Only allow options with known arity and no identity-changing behavior.
_SUPERVISOR_FLAGS = {
    "tini": {"-g", "-s", "-v", "-w"},
    "dumb-init": {"-c", "--single-child", "-v", "--verbose"},
    "catatonit": {"-g"},
    "setsid": {"-c", "--ctty", "-f", "--fork", "-w", "--wait"},
    "ionice": {"-t", "--ignore"},
    "timeout": {"--foreground", "--preserve-status", "-v", "--verbose"},
    "taskset": {"-c", "--cpu-list"},
    "setpriv": {"--no-new-privs", "--nnp"},
}
_DURATION = r"[0-9]+(?:\.[0-9]+)?[smhd]?"
_SIGNAL = r"[A-Z][A-Z0-9]*|[0-9]+"
_INTEGER = r"[+-]?[0-9]+"
_IO_CLASS = r"[0-3]|none|realtime|best-effort|idle"
_SUPERVISOR_VALUES = {
    "tini": {"-p": r"SIG[A-Z][A-Z0-9]*"},
    "nice": {"-n": _INTEGER, "--adjustment": _INTEGER},
    "ionice": {"-c": _IO_CLASS, "--class": _IO_CLASS, "-n": r"[0-7]", "--classdata": r"[0-7]"},
    "timeout": {"-k": _DURATION, "--kill-after": _DURATION, "-s": _SIGNAL, "--signal": _SIGNAL},
    "stdbuf": dict.fromkeys(
        ("-i", "-o", "-e", "--input", "--output", "--error"),
        r"L|[0-9]+(?:[kKMGTPEZYRQ](?:i?B)?)?",
    ),
}


def _launcher_option(token: str, short_values: Collection[str]) -> tuple[str, str | None]:
    """Split a long option or a short option with a known value operand."""
    if token.startswith("--"):
        option, separator, value = token.partition("=")
        return option, value if separator else None
    if len(token) > 2 and token[:2] in short_values:
        return token[:2], token[2:]
    return token, None


def _require_child(launcher: str, args: list[str]) -> list[str]:
    if not args or not args[0]:
        raise ValueError(f"{launcher} launcher requires a child command")
    return args


def _supervisor_child(launcher: str, args: list[str], *, discovery: bool) -> list[str]:
    if launcher in {"su-exec", "gosu"}:
        if not args or not re.fullmatch(r"[\w.][\w.-]*(?::[\w.][\w.-]*)?", args[0]):
            raise ValueError(f"{launcher} launcher requires a user or user:group")
        return _require_child(launcher, args[1:])

    kind = "tini" if launcher in _TINI_LAUNCHERS else launcher
    flags = _SUPERVISOR_FLAGS.get(kind, set())
    values = _SUPERVISOR_VALUES.get(kind, {})
    index = 0
    delimited = False
    seen_flags = set()
    while index < len(args) and args[index].startswith("-"):
        token = args[index]
        index += 1
        if token == "--":
            delimited = True
            break
        if token in flags:
            seen_flags.add(token)
            continue
        if kind == "nice" and re.fullmatch(r"-[+-]?[0-9]+", token):
            continue
        option, value = _launcher_option(token, values)
        if option not in values:
            raise ValueError(f"unsupported {launcher} launcher option: {option}")
        if value is None:
            if index == len(args):
                raise ValueError(f"incomplete {launcher} launcher option: {option}")
            value = args[index]
            index += 1
        if not re.fullmatch(values[option], value) or (option in {"-i", "--input"} and value == "L"):
            raise ValueError(f"invalid value for {launcher} launcher option: {option}")

    if kind in {"timeout", "taskset"}:
        if kind == "timeout":
            pattern, operand = _DURATION, "a duration"
        elif seen_flags & {"-c", "--cpu-list"}:
            cpu_range = r"[0-9]+(?:-[0-9]+(?::[0-9]+)?)?"
            pattern, operand = rf"{cpu_range}(?:,{cpu_range})*", "a CPU list"
        else:
            pattern, operand = r"(?:0[xX])?[a-fA-F0-9]+", "a CPU mask"
        if index == len(args) or not re.fullmatch(pattern, args[index]):
            raise ValueError(f"{launcher} launcher requires {operand} before its child command")
        index += 1
    if kind == "stdbuf" and index == int(delimited):
        raise ValueError("stdbuf launcher requires a buffering option")
    child = _require_child(launcher, args[index:])
    if kind in {"tini", "catatonit", "chpst"} and not delimited:
        # getopt may permute options past the child on some builds. Don't rely
        # on that at launch. For legacy Tini discovery a long first child
        # option indicates stop-at-child parsing: Tini uses short getopt.
        first_option = next((arg for arg in child if arg.startswith("-") and arg != "-"), None)
        if first_option is not None and not (
            discovery and kind == "tini" and first_option.startswith("--") and first_option != "--"
        ):
            raise ValueError(f"{launcher} launcher requires -- before a child with options")
    return child


_SWARM_MARKERS = frozenset({"AGENTBUS_WORKSPACE", "AGENTBUS_SWARM_SERVICE"})
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class _UnsupportedEnvOption(ValueError):
    pass


def _env_child(args: list[str], *, protect_identity: bool) -> tuple[list[str], bool]:
    index = 0
    split = False
    # GNU env stops processing options at the first assignment or command.
    while index < len(args) and args[index].startswith("-") and args[index] != "-":
        token = args[index]
        index += 1
        if token == "--":
            break
        if token in {"-i", "--ignore-environment"}:
            if protect_identity:
                raise ValueError("env launcher cannot clear or obscure swarm identity")
            continue
        option, value = _launcher_option(token, {"-u", "-S"})
        if option not in {"-u", "--unset", "-S", "--split-string"}:
            raise _UnsupportedEnvOption(f"unsupported env launcher option: {option}")
        if value is None:
            if index == len(args):
                raise ValueError(f"incomplete env launcher option: {option}")
            value = args[index]
            index += 1
        if option in {"-u", "--unset"}:
            if not _ENV_NAME.fullmatch(value):
                raise ValueError("env launcher has an unsupported unset name")
            if protect_identity and value in _SWARM_MARKERS:
                raise ValueError("env launcher cannot unset swarm identity")
        else:
            # Accept only literal quoting, not GNU env -S expansion, escapes
            # or comments, which shlex would interpret differently.
            if any(ch in value for ch in "$\\#\r\n\v\f\0"):
                raise ValueError("env launcher cannot obscure swarm identity")
            words = shlex.split(value)
            if not words:
                raise ValueError("env launcher cannot resolve an empty split string")
            args = words + args[index:]
            index = 0
            split = True
    if index < len(args) and args[index] == "-":
        if protect_identity:
            raise ValueError("env launcher cannot clear swarm identity")
        index += 1
    while index < len(args) and "=" in args[index]:
        key = args[index].split("=", 1)[0]
        if not _ENV_NAME.fullmatch(key):
            raise ValueError("env launcher has an unsupported assignment")
        if protect_identity and key in _SWARM_MARKERS:
            raise ValueError("env launcher cannot replace swarm identity")
        index += 1
    child = _require_child("env", args[index:])
    if child[0].startswith("-"):
        raise ValueError("env launcher requires an unambiguous child command")
    return child, split


def _unwrap_launchers(
    argv: list[str], *, strict: bool = False, protect_identity: bool = False
) -> tuple[list[str], bool]:
    split = False
    try:
        while argv:
            launcher = _executable(argv[0])
            if launcher == "env":
                argv, used_split = _env_child(argv[1:], protect_identity=protect_identity)
                split |= used_split
            elif launcher in _SUPERVISOR_PREFIXES:
                argv = _supervisor_child(launcher, argv[1:], discovery=not (strict or protect_identity))
            else:
                break
    except _UnsupportedEnvOption:
        # Preserve config loading for unrelated services with unknown env
        # options. Launch preflight still rejects them before any service runs.
        if protect_identity or (strict and any(
            re.search(r"(?:^|[ /=])agentbus(?:\.__main__)?(?:$|[ /])", token) for token in argv
        )):
            raise
        return [], False
    except ValueError:
        if strict or protect_identity:
            raise
        return [], False
    return argv, split


def _service_match_score(
    env: dict[str, str], actual: list[str], spec: ServiceSpec
) -> int:
    """Return a confidence score for assigning a process to a service."""
    marker = env.get("AGENTBUS_SWARM_SERVICE")
    if marker is not None:
        return 100 if marker == spec.name else 0
    expected = _parse_command(spec.command)
    if _command_matches(actual, expected):
        return 90
    actual, _ = _unwrap_launchers(actual)
    expected, _ = _unwrap_launchers(expected)
    leader = _executable(actual[0]) if actual else ""
    # A kernel shebang inserts its interpreter before the configured script.
    if expected and re.fullmatch(r"(?:sh|bash|dash|zsh|ksh|python(?:[0-9.]+)?)", leader):
        index = 1
        interpreter_flags = r"-[diuBbEOsSIqvPR]+" if leader.startswith("python") else r"-[eufvx]+"
        while index < len(actual) and re.fullmatch(interpreter_flags, actual[index]):
            index += 1
        if (index < len(actual) and ntpath.basename(actual[index]) == ntpath.basename(expected[0])
                and actual[index + 1:] == expected[1:]):
            return 90
    # Older launchers did not set AGENTBUS_SWARM_SERVICE and the Go worker
    # replaces `agentbus worker up` in argv.  Its workspace-scoped config path
    # plus producer identity is still a strong, unambiguous service key.
    expected_config = _config_argument(expected)
    actual_config = _config_argument(actual)
    if (
        leader == "agentbus-go-worker"
        and _command_matches(expected, ["agentbus", "worker", "up"], prefix=True)
        and expected_config
        and expected_config == actual_config
        and spec.env
        and all(env.get(key) == value for key, value in spec.env.items())
    ):
        return 80
    return 0


def discover_processes(workspace: Path, config: SwarmConfig) -> dict[str, dict[str, Any]]:
    """Recover live services whose supervisor state was lost or went stale.

    `agentbus up` marks children with the workspace and service name.  The
    workspace match prevents cross-workspace adoption; command/config matching
    preserves compatibility with processes started before the service marker
    existed.  On non-/proc platforms the durable state file remains the source
    of truth.
    """
    if _IS_WINDOWS or not Path("/proc").is_dir():
        return {}

    root = str(workspace.resolve())
    processes: list[tuple[int, dict[str, str], list[str]]] = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        env = _proc_environment(pid)
        if env.get("AGENTBUS_WORKSPACE") != root:
            continue
        actual = _proc_command(pid)
        if actual:
            processes.append((pid, env, actual))

    recovered: dict[str, dict[str, Any]] = {}
    used_pids: set[int] = set()
    for name, spec in config.services.items():
        if not spec.enabled:
            continue
        best: tuple[int, int, dict[str, str], list[str]] | None = None
        for pid, env, actual in processes:
            if pid in used_pids:
                continue
            score = _service_match_score(env, actual, spec)
            candidate = (score, -pid, env, actual)
            if score and (best is None or candidate[:2] > best[:2]):
                best = candidate
        if best is None:
            continue
        _, _, _, actual = best
        used_pids.add(-best[1])
        recovered[name] = {
            "name": name,
            "pid": -best[1],
            "pgid": -best[1] if not _IS_WINDOWS else None,
            "command": spec.command,
            "argv": actual,
            "started_at": _proc_started_at(-best[1]),
            "stdout_log": str(logs_dir(workspace) / f"{name}.stdout.log"),
            "stderr_log": str(logs_dir(workspace) / f"{name}.stderr.log"),
            "cwd": root,
            "discovered": True,
        }
    return recovered


def _parse_command(command: str) -> list[str]:
    if _IS_WINDOWS:
        # posix=False keeps outer quotes on tokens — strip them for Popen
        tokens = shlex.split(command, posix=False)
        cleaned: list[str] = []
        for tok in tokens:
            if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in {'"', "'"}:
                cleaned.append(tok[1:-1])
            else:
                cleaned.append(tok)
        return cleaned
    return shlex.split(command)


def _popen_kwargs() -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if _IS_WINDOWS:
        kwargs["creationflags"] = _CREATE_NEW_PROCESS_GROUP
    else:
        # New process group so killpg can wipe the tree
        kwargs["start_new_session"] = True
    return kwargs


def _service_log_paths(workspace: Path, name: str) -> tuple[Path, Path]:
    d = logs_dir(workspace)
    d.mkdir(parents=True, exist_ok=True)
    return d / f"{name}.stdout.log", d / f"{name}.stderr.log"


def _validate_env_launchers(argv: list[str]) -> None:
    """Keep service discovery markers intact through supported launchers."""
    _unwrap_launchers(argv, protect_identity=True)


def start_service(
    workspace: Path,
    spec: ServiceSpec,
    *,
    extra_env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Spawn one service; return state record."""
    argv = _parse_command(spec.command)
    if not argv:
        raise ValueError(f"empty command for service '{spec.name}'")
    _validate_env_launchers(argv)

    env = os.environ.copy()
    env["AGENTBUS_WORKSPACE"] = str(workspace.resolve())
    env.update(spec.env)
    if extra_env:
        env.update(extra_env)
    # Keep a durable identity on the child so `ps` can recover it after the
    # supervisor is restarted or its state file is rebuilt.
    env["AGENTBUS_WORKSPACE"] = str(workspace.resolve())
    env["AGENTBUS_SWARM_SERVICE"] = spec.name

    # Automatically prepend the current venv's bin directory to PATH
    import sys
    venv_bin = os.path.join(sys.prefix, "bin")
    if os.path.isdir(venv_bin):
        env["PATH"] = f"{venv_bin}{os.pathsep}{env.get('PATH', '')}"

    cwd = workspace.resolve()
    if spec.cwd:
        cwd = (workspace / spec.cwd).resolve() if not Path(spec.cwd).is_absolute() else Path(spec.cwd)

    out_path, err_path = _service_log_paths(workspace, spec.name)
    for log_path in (out_path, err_path):
        try:
            if not log_path.exists():
                log_path.touch()
            os.chmod(log_path, 0o600)
        except OSError:
            pass
    out_fp = open(out_path, "a", encoding="utf-8")  # noqa: SIM115
    err_fp = open(err_path, "a", encoding="utf-8")  # noqa: SIM115
    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(cwd),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=out_fp,
            stderr=err_fp,
            **_popen_kwargs(),
        )
    except Exception:
        out_fp.close()
        err_fp.close()
        raise
    # Parent keeps files open only for child inherit; close our handles
    out_fp.close()
    err_fp.close()

    return {
        "name": spec.name,
        "pid": proc.pid,
        "pgid": proc.pid if not _IS_WINDOWS else None,
        "command": spec.command,
        "argv": argv,
        "started_at": _now_iso(),
        "stdout_log": str(out_path),
        "stderr_log": str(err_path),
        "cwd": str(cwd),
    }


def stop_pid(pid: int, *, timeout: float = 5.0) -> str:
    """Gracefully stop a process / process group. Returns status string."""
    if not _pid_alive(pid):
        return "already_dead"

    def _sig_tree(sig: int | None, *, force: bool = False) -> None:
        if _IS_WINDOWS:
            if not force:
                try:
                    os.kill(pid, signal.CTRL_BREAK_EVENT)  # type: ignore[attr-defined]
                    return
                except (AttributeError, OSError):
                    pass
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                check=False,
            )
            return
        assert sig is not None
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            raise
        except OSError:
            os.kill(pid, sig)

    try:
        _sig_tree(signal.SIGTERM, force=False)
    except ProcessLookupError:
        return "already_dead"

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return "terminated"
        time.sleep(0.05)

    try:
        # SIGKILL is POSIX-only; Windows force path uses taskkill /F
        if _IS_WINDOWS:
            _sig_tree(None, force=True)
        else:
            _sig_tree(signal.SIGKILL, force=True)
    except ProcessLookupError:
        return "terminated"
    # brief wait for reaper
    for _ in range(20):
        if not _pid_alive(pid):
            return "killed"
        time.sleep(0.05)
    return "killed"


def stop_all(workspace: Path) -> list[dict[str, Any]]:
    # Prune dead from existing state, then discover any running swarm children
    # so that untracked/orphan processes are terminated even if state was lost.
    state = prune_dead(workspace)
    try:
        config = load_swarm_config(workspace, validate_inbox=False)
    except (FileNotFoundError, OSError, ValueError):
        config = None
    if config is not None:
        recovered = discover_processes(workspace, config)
        services = state.setdefault("services", {})
        for name, record in recovered.items():
            if name not in services:
                services[name] = record

    results: list[dict[str, Any]] = []
    services = dict(state.get("services") or {})
    for name, rec in services.items():
        pid = int(rec.get("pid") or 0)
        status = stop_pid(pid) if pid else "no_pid"
        results.append({"name": name, "pid": pid, "status": status})
    state["services"] = {}
    _write_state(workspace, state)
    return results


def prune_dead(workspace: Path) -> dict[str, Any]:
    state = _read_state(workspace)
    alive: dict[str, Any] = {}
    for name, rec in (state.get("services") or {}).items():
        pid = int(rec.get("pid") or 0)
        if pid and _pid_alive(pid):
            alive[name] = rec
    state["services"] = alive
    _write_state(workspace, state)
    return state


def list_processes(workspace: Path) -> list[dict[str, Any]]:
    state = prune_dead(workspace)
    try:
        config = load_swarm_config(workspace, validate_inbox=False)
    except (FileNotFoundError, OSError, ValueError):
        config = None
    if config is not None:
        recovered = discover_processes(workspace, config)
        services = state.setdefault("services", {})
        changed = False
        for name, record in recovered.items():
            current = services.get(name)
            current_pid = int(current.get("pid") or 0) if isinstance(current, dict) else 0
            if not current_pid or not _pid_alive(current_pid):
                services[name] = record
                changed = True
        if changed:
            _write_state(workspace, state)
    rows: list[dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    for name, rec in sorted((state.get("services") or {}).items()):
        started = rec.get("started_at")
        uptime = ""
        if started:
            try:
                ts = datetime.fromisoformat(started.replace("Z", "+00:00"))
                secs = int((now - ts).total_seconds())
                uptime = f"{secs // 3600:02d}:{(secs % 3600) // 60:02d}:{secs % 60:02d}"
            except ValueError:
                uptime = "?"
        rows.append(
            {
                "name": name,
                "pid": rec.get("pid"),
                "uptime": uptime,
                "command": rec.get("command", ""),
                "started_at": started,
            }
        )
    return rows


def swarm_up(
    workspace: Path,
    *,
    detach: bool = False,
    config: SwarmConfig | None = None,
    run_monitor: bool = True,
) -> dict[str, Any]:
    """Start all services. If not detach and run_monitor, block in monitor until exit."""
    cfg = config or load_swarm_config(workspace)
    if config is not None:
        _validate_inbox_exclusivity(workspace, cfg)
    for spec in cfg.services.values():
        if spec.enabled:
            argv = _parse_command(spec.command)
            if not argv:
                raise ValueError(f"empty command for service '{spec.name}'")
            _validate_env_launchers(argv)
    # Stop any prior managed services for clean restart
    stop_all(workspace)

    state = _read_state(workspace)
    started: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    try:
        for name, spec in cfg.services.items():
            if not spec.enabled:
                skipped.append({"name": name, "reason": "enabled:false"})
                continue
            rec = start_service(workspace, spec)
            state.setdefault("services", {})[name] = rec
            started.append(rec)
        state["config_path"] = str(cfg.path)
        state["version"] = cfg.version
        _write_state(workspace, state)
    except Exception:
        # Roll back partially started services so none are left orphaned
        for rec in started:
            pid = int(rec.get("pid") or 0)
            if pid:
                stop_pid(pid)
        state["services"] = {}
        _write_state(workspace, state)
        raise

    result: dict[str, Any] = {
        "started": [{"name": r["name"], "pid": r["pid"]} for r in started],
        "skipped": skipped,
        "detach": detach,
        "state": str(state_path(workspace)),
    }

    if detach or not run_monitor:
        return result

    # Foreground monitor; on exit, tear down children.
    # Do NOT install custom SIGINT/SIGTERM handlers here — they steal Ctrl+C
    # from Textual and hang the TUI in raw mode (Agy #188). Textual exits via
    # KeyboardInterrupt / normal app quit; finally always stop_all().
    try:
        from agentbus.devex import run_monitor as _run_monitor

        _run_monitor(workspace, topic=None, interval=1.0, once=False, plain=False)
    except KeyboardInterrupt:
        pass
    finally:
        stop_all(workspace)
        result["shutdown"] = "ok"
    return result


def tail_service_logs(
    workspace: Path,
    service_name: str,
    *,
    follow: bool = False,
    lines: int = 50,
    stream: IO[str] | None = None,
) -> int:
    """Print service logs; return 0 ok, 1 missing."""
    out = stream or sys.stdout
    state = _read_state(workspace)
    rec = (state.get("services") or {}).get(service_name)
    # Logs may exist even if process dead
    out_path, err_path = _service_log_paths(workspace, service_name)
    if rec:
        out_path = Path(rec.get("stdout_log") or out_path)
        err_path = Path(rec.get("stderr_log") or err_path)

    if not out_path.is_file() and not err_path.is_file():
        print(f"no logs for service '{service_name}'", file=sys.stderr)
        return 1

    def _read_tail(path: Path, n: int) -> list[str]:
        if not path.is_file():
            return []
        try:
            data = path.read_text(encoding="utf-8", errors="replace").splitlines()
            return data[-n:] if n > 0 else data
        except OSError:
            return []

    for line in _read_tail(out_path, lines):
        print(f"[stdout] {line}", file=out)
    for line in _read_tail(err_path, lines):
        print(f"[stderr] {line}", file=out)

    if not follow:
        return 0

    # Follow both files
    fps: list[tuple[str, Any]] = []
    for label, path in (("stdout", out_path), ("stderr", err_path)):
        if path.is_file():
            fp = open(path, "r", encoding="utf-8", errors="replace")  # noqa: SIM115
            fp.seek(0, os.SEEK_END)
            fps.append((label, fp))
    try:
        while True:
            any_data = False
            for label, fp in fps:
                line = fp.readline()
                while line:
                    any_data = True
                    print(f"[{label}] {line.rstrip()}", file=out)
                    out.flush()
                    line = fp.readline()
            if not any_data:
                time.sleep(0.3)
    except KeyboardInterrupt:
        return 0
    finally:
        for _, fp in fps:
            try:
                fp.close()
            except OSError:
                pass


def write_example_swarm(workspace: Path, *, force: bool = False) -> Path:
    """Write a starter swarm.yaml if missing."""
    path = swarm_yaml_path(workspace)
    if path.is_file() and not force:
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        """# AgentBus swarm — declarative multi-service DX
# v0.15: headless runners support enabled: false (skipped by agentbus up)
version: "1.0"
services:
  watch:
    command: "agentbus watch --no-shell"
  # Create the inbox and install capture before enabling this service.
  # task-router:
  #   enabled: false
  #   command: "agentbus task --inbox .agentbus/task_inbox.db route"
  # --- v0.15 headless reason-plane (opt-in) ---
  # Requires runner configs under .agentbus/runner.*.yaml
  # hermes-runner:
  #   enabled: false
  #   command: "agentbus run --config .agentbus/runner.hermes.yaml"
  #   env:
  #     AGENTBUS_PRODUCER_ID: "hermes"
  # factory-runner:
  #   enabled: false
  #   command: "agentbus run --config .agentbus/runner.factory.yaml"
  #   env:
  #     AGENTBUS_PRODUCER_ID: "factory"
  # grok-runner:
  #   enabled: false
  #   command: "agentbus run --config .agentbus/runner.grok.yaml"
  #   env:
  #     AGENTBUS_PRODUCER_ID: "grok"
  # agy-runner:
  #   enabled: false
  #   command: "agentbus run --config .agentbus/runner.agy.yaml"
  #   env:
  #     AGENTBUS_PRODUCER_ID: "agy"
""",
        encoding="utf-8",
    )
    return path
