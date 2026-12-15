"""Runner YAML config loader."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import math
import re
from typing import Any

import yaml

SUPPORTED_ADAPTERS = frozenset(
    {
        "echo",
        "hermes",
        "factory",
        "grok",
        "agy",
        "aider",
        "codex",
        "pi",
        "freebuff",
    }
)


def validate_runtime(runtime: str) -> str:
    if not isinstance(runtime, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", runtime) is None:
        raise ValueError("invalid intake.runtime")
    return runtime


@dataclass
class IntakeConfig:
    mode: str  # webhook_queue | wake_file
    runtime: str | None = None
    queue_path: str | None = None
    done_path: str | None = None
    wake_file: str | None = None
    inbox_path: str = ".agentbus/task_inbox.db"
    broker_socket: str | None = None
    lease_ms: int = 60_000
    renew_interval_ms: int | None = None

    def __post_init__(self) -> None:
        if self.renew_interval_ms is None:
            self.renew_interval_ms = max(1, self.lease_ms // 3) if type(self.lease_ms) is int else 0


@dataclass
class AdapterConfig:
    type: str = "echo"
    options: dict[str, Any] = field(default_factory=dict)


@dataclass
class BudgetConfig:
    max_turns_per_chain: int = 10
    max_event_age_hours: int = 24


@dataclass
class RunnerConfig:
    version: str
    runner_id: str
    producer_id: str
    intake: IntakeConfig
    adapter: AdapterConfig
    accept_to: list[str] = field(default_factory=list)
    allow_broadcast: bool = False
    budget: BudgetConfig = field(default_factory=BudgetConfig)
    poll_interval_ms: int = 1000
    runs_dir: str = ".agentbus/runs"
    path: Path | None = None

    def resolve(self, workspace: Path, rel: str | None) -> Path | None:
        if not rel:
            return None
        p = Path(rel)
        if p.is_absolute():
            return p
        return (workspace / p).resolve()


def load_runner_config(path: Path) -> RunnerConfig:
    path = path.resolve()
    if not path.is_file():
        raise FileNotFoundError(f"runner config not found: {path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ValueError("runner config root must be a mapping")

    runner_id = str(raw.get("runner_id") or "").strip()
    producer_id = str(raw.get("producer_id") or "").strip()
    validate_runner_id(runner_id)
    if not producer_id:
        raise ValueError("producer_id required")

    intake_raw = raw.get("intake") or {}
    if not isinstance(intake_raw, dict):
        raise ValueError("intake must be a mapping")
    mode = str(intake_raw.get("mode") or "").strip()
    if mode not in {"webhook_queue", "wake_file", "task_inbox"}:
        raise ValueError("intake.mode must be webhook_queue, wake_file or task_inbox")
    runtime = intake_raw.get("runtime")
    if isinstance(runtime, str):
        runtime = runtime.strip() or None
    if runtime is not None:
        runtime = validate_runtime(runtime)
    if mode == "webhook_queue" and not runtime and not intake_raw.get("queue_path"):
        raise ValueError("intake.runtime or intake.queue_path required for webhook_queue")

    lease_ms = intake_raw.get("lease_ms", 60_000)
    renew_ms = intake_raw.get("renew_interval_ms", max(1, lease_ms // 3) if type(lease_ms) is int else 0)
    if mode == "task_inbox" and (type(lease_ms) is not int or type(renew_ms) is not int or not 1 < lease_ms <= 10**12 or not 0 < renew_ms < lease_ms):
        raise ValueError("invalid intake lease or renewal interval")

    adapter_raw = raw.get("adapter") or {}
    if not isinstance(adapter_raw, dict):
        adapter_raw = {"type": str(adapter_raw)}
    adapter_type = str(adapter_raw.get("type") or "echo").strip()
    if adapter_type.lower() not in SUPPORTED_ADAPTERS:
        raise ValueError(
            f"adapter.type must be one of: {', '.join(sorted(SUPPORTED_ADAPTERS))}"
        )
    # All adapter keys except type become options (command, timeout, dry_run, …)
    adapter_options = {
        str(k): v for k, v in adapter_raw.items() if k != "type"
    }

    budget_raw = raw.get("budget") or {}
    if not isinstance(budget_raw, dict):
        budget_raw = {}

    accept_to = raw.get("accept_to") or []
    if not isinstance(accept_to, list) or not accept_to:
        raise ValueError("accept_to must be a non-empty list")

    inbox_path = intake_raw.get("inbox_path", ".agentbus/task_inbox.db")
    if mode == "task_inbox" and not isinstance(inbox_path, str):
        raise ValueError("intake.inbox_path must be a string")

    broker_socket = intake_raw.get("broker_socket")
    if mode == "task_inbox" and "broker_socket" in intake_raw and (not isinstance(broker_socket, str) or not broker_socket.strip()):
        raise ValueError("intake.broker_socket must be a non-empty string")

    for name, value in (("budget.max_turns_per_chain", budget_raw.get("max_turns_per_chain", 10)),
                        ("budget.max_event_age_hours", budget_raw.get("max_event_age_hours", 24)),
                        ("poll_interval_ms", raw.get("poll_interval_ms", 1000))):
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"{name} must be finite")

    return RunnerConfig(
        version=str(raw.get("version") or "1.0"),
        runner_id=runner_id,
        producer_id=producer_id,
        intake=IntakeConfig(
            mode=mode,
            runtime=str(runtime).strip() if runtime else None,
            queue_path=intake_raw.get("queue_path"),
            done_path=intake_raw.get("done_path"),
            wake_file=intake_raw.get("wake_file"),
            inbox_path=inbox_path if isinstance(inbox_path, str) and inbox_path.strip() else ".agentbus/task_inbox.db",
            broker_socket=broker_socket,
            lease_ms=lease_ms,
            renew_interval_ms=renew_ms,
        ),
        adapter=AdapterConfig(type=adapter_type, options=adapter_options),
        accept_to=[str(x) for x in accept_to],
        allow_broadcast=bool(raw.get("allow_broadcast", False)),
        budget=BudgetConfig(
            max_turns_per_chain=int(
                budget_raw.get("max_turns_per_chain", 10)
            ),
            max_event_age_hours=int(budget_raw.get("max_event_age_hours", 24)),
        ),
        poll_interval_ms=int(raw.get("poll_interval_ms", 1000)),
        runs_dir=str(raw.get("runs_dir") or ".agentbus/runs"),
        path=path,
    )


def default_queue_path(workspace: Path, runtime: str) -> Path:
    validate_runtime(runtime)
    return workspace / ".agentbus" / "ingress" / f"{runtime}_wake_queue.jsonl"


def default_done_path(workspace: Path, runtime: str) -> Path:
    validate_runtime(runtime)
    return workspace / ".agentbus" / "ingress" / f"{runtime}_wake_done.ids"


def runner_done_path(workspace: Path, runner_id: str) -> Path:
    return workspace / ".agentbus" / f"runner.{runner_id}.done.ids"


def validate_runner_id(runner_id: str) -> None:
    from agentbus.runner.artifacts import is_reserved_runner_id

    if not isinstance(runner_id, str) or not re.fullmatch(r"[^\W_][\w.-]*", runner_id) or is_reserved_runner_id(runner_id) or len(f"runner.{runner_id}.state.json.events.jsonl".encode("utf-8")) > 255:
        raise ValueError("runner_id required and state ledger filename must fit 255 UTF-8 bytes")


def runner_state_path(workspace: Path, runner_id: str) -> Path:
    validate_runner_id(runner_id)
    return workspace / ".agentbus" / f"runner.{runner_id}.state.json"
