"""Command-line entry point for the fixture-only shadow prototype.

The command accepts only observation configuration. It creates its own
exclusive private fixture; there is deliberately no option for a live or
operator-supplied source/destination database path.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from . import SCHEMA_VERSION
from .constants import DEFAULT_MAX_PAGES, DEFAULT_PAGE_SIZE
from .errors import ConfigError, PrototypeError
from .observer import ObservationConfig
from .runner import MODES, build_report, cleanup_fixture, emit


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:  # pragma: no cover - argparse path
        flags = ("--mode", "--recipient", "--allow-sender", "--start-id", "--end-id", "--page-size", "--max-pages", "--keep")
        involved = [flag for flag in flags if flag in message]
        detail = ", ".join(involved) if involved else "required options or argument types"
        raise ConfigError(f"invalid command line: check {detail}")


def _parser() -> _Parser:
    parser = _Parser(
        prog="python -m experiments.inbox_shadow",
        description=(
            "Create a private synthetic fixture and run bounded snapshot, "
            "crash-recovery, and legacy single-slot comparisons. This is not "
            "a production inbox."
        ),
    )
    parser.add_argument("--mode", choices=MODES, default="all")
    parser.add_argument("--recipient", required=True, help="one exact synthetic recipient")
    parser.add_argument(
        "--allow-sender",
        action="append",
        dest="allow_senders",
        required=True,
        help="exact synthetic sender; repeat for more than one",
    )
    parser.add_argument("--start-id", type=int, required=True, help="exclusive lower event id")
    parser.add_argument("--end-id", type=int, required=True, help="inclusive upper event id")
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    parser.add_argument(
        "--keep",
        action="store_true",
        help="retain the private fixture for inspection (default: remove after a complete run)",
    )
    return parser


def _error_report(mode: str, status: str, code: str) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "prototype": "fixture-only research prototype; not a production inbox",
        "mode": mode,
        "fixture": None,
        "observation": None,
        "simulations": {},
        "legacy_comparison": None,
        "verification": {"ok": False, "checks": []},
        "status": status,
        "errors": [{"code": code, "scope": "command"}],
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    mode = "unknown"
    try:
        args = parser.parse_args(list(argv) if argv is not None else None)
        mode = args.mode
        config = ObservationConfig(
            recipient=args.recipient,
            sender_allowlist=tuple(args.allow_senders),
            start_id=args.start_id,
            end_id=args.end_id,
            page_size=args.page_size,
            max_pages=args.max_pages,
        ).validated()
    except ConfigError as exc:
        print(f"[inbox-shadow] invalid configuration: {exc.message}", file=sys.stderr, flush=True)
        emit(_error_report(mode, "invalid_config", "invalid_config"))
        return 2

    try:
        report = build_report(mode=mode, config=config, log=True)
    except PrototypeError as exc:
        emit(_error_report(mode, "error", exc.code))
        return 4
    except Exception:  # noqa: BLE001 - keep unexpected errors out of the JSON report
        emit(_error_report(mode, "error", "internal_error"))
        return 4

    retained = True
    if report["status"] == "complete" and not args.keep:
        try:
            cleanup_fixture(report["fixture"]["root"])
            retained = False
        except (PrototypeError, OSError):
            report["fixture"]["cleanup_error"] = "fixture_cleanup_failed"
            report["status"] = "incomplete"
            report["verification"]["ok"] = False
    report["fixture"]["retained"] = retained
    emit(report)
    return 0 if report["status"] == "complete" else 3


if __name__ == "__main__":
    raise SystemExit(main())
