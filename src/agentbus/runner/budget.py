"""Per-causation-chain turn budget for runners."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

from agentbus.wake_mailbox import write_synced_json


class ChainBudget:
    def __init__(self, path: Path, max_turns: int, *, strict: bool = False) -> None:
        self.path = path
        self.max_turns = max_turns
        self.strict = strict
        self._counts: dict[str, int] = {}
        self._charged: dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            if self.strict:
                raise
            return
        chains = data.get("chains") if isinstance(data, dict) else None
        if self.strict and (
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
        if self.strict:
            if any(self._counts.get(chain, 0) < count for chain, count in Counter(charged.values()).items()):
                raise ValueError(f"inconsistent runner charged-event ledger {self.path}")

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {"chains": self._counts, "charged_events": self._charged}
        if self.strict:
            write_synced_json(self.path, payload)
            return
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.path)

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
        if (duplicate_ack and key not in self._charged
                and self._counts.get(chain_key, 0) > Counter(self._charged.values())[chain_key]):
            raise ValueError("legacy runner budget requires explicit reconciliation before charging duplicate ACK")
        if key is None or key not in self._charged:
            self._counts[chain_key] = self._counts.get(chain_key, 0) + 1
            if key is not None:
                self._charged[key] = chain_key
        # Repeat the persistence barrier even if the last replace succeeded
        # but its directory fsync raised.
        self.save()
        return self._counts[chain_key]
