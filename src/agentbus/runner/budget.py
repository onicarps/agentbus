"""Per-causation-chain turn budget for runners."""

from __future__ import annotations

import json
import os
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any

from agentbus.wake_mailbox import sync_directory, write_synced_json


class BudgetReloadError(RuntimeError):
    """An ambiguous ledger write could not be safely reloaded."""


class ChainBudget:
    def __init__(self, path: Path, max_turns: int, *, strict: bool = False) -> None:
        self.path = path
        self.max_turns = max_turns
        self.strict = strict
        self._counts: dict[str, int] = {}
        self._charged: dict[str, str] = {}
        self._sequence = 0
        self._snapshot_needed = True
        self._legacy_snapshot = False
        self._wal_entries = 0
        self._wal_path = path.with_name(path.name + ".events.jsonl")
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            if self._wal_path.exists():
                raise ValueError(f"runner budget snapshot missing for {self._wal_path}")
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            if self.strict or self._wal_path.exists():
                raise
            return
        if not isinstance(data, dict):
            if self.strict or self._wal_path.exists():
                raise ValueError(f"corrupt runner chain budget {self.path}")
            return
        chains = data.get("chains") if isinstance(data, dict) else None
        # Once an incremental ledger exists, its snapshot must be complete:
        # otherwise a malformed base can silently undercount untouched chains.
        if (self.strict or self._wal_path.exists()) and (
            not isinstance(chains, dict)
            or any(type(v) is not int or v < 0 for v in chains.values())
        ):
            raise ValueError(f"corrupt runner chain budget {self.path}")
        if isinstance(chains, dict):
            self._counts = {str(k): int(v) for k, v in chains.items()}
        charged = data.get("charged_events", {}) if isinstance(data, dict) else {}
        if not isinstance(charged, dict) or any(not isinstance(v, str) for v in charged.values()):
            raise ValueError(f"corrupt runner charged-event ledger {self.path}")
        self._charged = charged
        self._wal_entries = 0
        self._legacy_snapshot = "charged_events" not in data or data.get("legacy_charged_events") is True
        self._snapshot_needed = "charged_events" not in data
        self._sequence = data.get("ledger_sequence", 0)
        if type(self._sequence) is not int or self._sequence < 0:
            raise ValueError(f"corrupt runner chain budget {self.path}")
        if self.strict or self._wal_path.exists():
            if any(self._counts.get(chain, 0) < count for chain, count in Counter(charged.values()).items()):
                raise ValueError(f"inconsistent runner charged-event ledger {self.path}")

        self._replay_wal()

    def _replay_wal(self) -> None:
        if not self._wal_path.exists():
            return
        with self._wal_path.open("r+b") as stream:
            while True:
                offset = stream.tell()
                line = stream.readline()
                if not line:
                    break
                if not line.endswith(b"\n"):
                    max_prefix = 255 - len(".damaged-") - 8
                    prefix = self._wal_path.name.encode("utf-8")[:max_prefix].decode("utf-8", errors="ignore")
                    fd, _name = tempfile.mkstemp(prefix=f"{prefix}.damaged-", dir=self._wal_path.parent)
                    with os.fdopen(fd, "wb") as damaged:
                        damaged.write(line)
                        damaged.flush()
                        os.fsync(damaged.fileno())
                    sync_directory(self._wal_path.parent)
                    stream.truncate(offset)
                    stream.flush()
                    os.fsync(stream.fileno())
                    break
                try:
                    entry = json.loads(line)
                    seq, chain, count, event = (entry[k] for k in ("seq", "chain", "count", "event"))
                    if (type(seq) is not int or seq <= 0 or not isinstance(chain, str)
                            or type(count) is not int or count < 1
                            or (event is not None and not isinstance(event, str))):
                        raise ValueError("invalid ledger entry")
                    if seq <= self._sequence:
                        continue
                    if seq != self._sequence + 1 or count != self._counts.get(chain, 0) + 1:
                        raise ValueError("inconsistent ledger entry")
                    if event is not None:
                        if event in self._charged:
                            raise ValueError("duplicate ledger event")
                        self._charged[event] = chain
                    self._counts[chain] = count
                    self._sequence = seq
                    self._wal_entries += 1
                except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                    raise ValueError(f"corrupt runner incremental ledger {self._wal_path}") from exc

    def _append(self, chain: str, event: str | None) -> None:
        entry = {"seq": self._sequence + 1, "chain": chain,
                 "count": self._counts.get(chain, 0) + 1, "event": event}
        encoded = (json.dumps(entry, separators=(",", ":")) + "\n").encode("utf-8")
        fd = os.open(self._wal_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            with os.fdopen(fd, "ab") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            sync_directory(self._wal_path.parent)
        except BaseException:
            # An ambiguous write must be reloaded before any further charge.
            try:
                self._load()
            except Exception as reload_error:
                raise BudgetReloadError("cannot reload runner budget after ambiguous write") from reload_error
            raise
        self._sequence += 1
        self._wal_entries += 1
        self._counts[chain] = entry["count"]
        if event is not None:
            self._charged[event] = chain
        if self._wal_entries >= 500:
            self.save()
            # Snapshot sequence makes a crash before truncation replay-safe.
            with self._wal_path.open("wb") as stream:
                stream.flush()
                os.fsync(stream.fileno())
            self._wal_entries = 0

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {"chains": self._counts, "charged_events": self._charged}
        if self._legacy_snapshot:
            payload["legacy_charged_events"] = True
        if self._sequence:
            payload["ledger_sequence"] = self._sequence
        write_synced_json(self.path, payload)
        self._snapshot_needed = False

    def chain_key(self, event_id: int, causation_id: int | None) -> str:
        return str(causation_id if causation_id is not None else event_id)

    def remaining(self, chain_key: str) -> int:
        used = self._counts.get(chain_key, 0)
        return max(0, self.max_turns - used)

    def would_exceed(self, chain_key: str) -> bool:
        return self.remaining(chain_key) <= 0

    def record(self, chain_key: str, *, event_id: int | None = None,
               duplicate_ack: bool = False) -> int:
        key = str(event_id) if event_id is not None else None
        if key in self._charged and self._charged[key] != chain_key:
            raise ValueError("runner completion chain mismatch")
        unassigned = 0
        if (
            self._legacy_snapshot
            and duplicate_ack
            and (key is None or key not in self._charged)
        ):
            unassigned = self._counts.get(chain_key, 0) - sum(
                1 for chain in self._charged.values() if chain == chain_key
            )
        if unassigned > 0:
            # Anonymous historical counts cannot identify this ACK's event.
            # Refuse before changing memory, snapshot or incremental ledger.
            raise ValueError("legacy runner budget requires explicit reconciliation before charging duplicate ACK")
        if self._snapshot_needed:
            if key is None or key not in self._charged:
                self._counts[chain_key] = self._counts.get(chain_key, 0) + 1
                if key is not None:
                    self._charged[key] = chain_key
            self.save()
        elif key is None or key not in self._charged:
            self._append(chain_key, key)
        else:
            # Retry durability after an uncertain prior append.
            if self._wal_path.exists():
                with self._wal_path.open("rb") as stream:
                    os.fsync(stream.fileno())
                sync_directory(self._wal_path.parent)
            else:
                self.save()
        return self._counts.get(chain_key, 0)
