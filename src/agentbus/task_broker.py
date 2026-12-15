"""In-process coordination for cooperative callers of the experimental inbox.

The embedding application must authenticate principals before opening sessions.
This is not an isolation boundary against processes with access to the database,
or against untrusted code in the broker process. Sessions do not survive restart.
"""

from __future__ import annotations

import secrets
from collections import deque
from dataclasses import dataclass

from agentbus.task_inbox import Claim, TaskInbox


@dataclass(frozen=True)
class BrokerClaim:
    claim: Claim
    claim_token: str


class TaskBroker:
    """Bind claim capabilities to sessions supplied by a trusted embedding app."""

    def __init__(self, inbox: TaskInbox) -> None:
        self._inbox = inbox
        self._sessions: dict[str, str] = {}
        self._claims: dict[str, tuple[str, Claim]] = {}
        self._task_tokens: dict[int, str] = {}
        self._claim_runners: dict[str, str | None] = {}
        self._eviction_queue: deque[str] = deque()

    def open_session(self, principal: str) -> str:
        """Open a session for an identity authenticated by the embedding app."""
        if not isinstance(principal, str) or not principal.strip():
            raise ValueError("principal is required")
        token = secrets.token_urlsafe(32)
        self._sessions[token] = principal
        return token

    def close_session(self, session: str) -> None:
        self._sessions.pop(session, None)
        for token, entry in list(self._claims.items()):
            if entry[0] == session:
                self._remove_claim(token)

    def claim(
        self, session: str, recipient: str, worker_id: str, *,
        lease_ms: int = 60_000, runner_id: str | None = None, reconcile_sla: bool = False,
    ) -> BrokerClaim | None:
        principal = self._sessions.get(session)
        if principal is None or principal != recipient:
            raise PermissionError("session is not authorized for recipient")
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id is required")
        # A distinct owner prevents workers using the same label from sharing a lease.
        owner = f"{worker_id}:{secrets.token_urlsafe(16)}"
        self._evict_inactive_claims()
        claim = self._inbox.claim(recipient, owner, lease_ms=lease_ms, runner_id=runner_id, reconcile_sla=reconcile_sla, _deliver=False)
        if claim is None:
            return None
        token = secrets.token_urlsafe(32)
        claim = self._inbox._deliver_claim(claim)
        if claim is None:
            return None
        previous = self._task_tokens.get(claim.task_id)
        if previous is not None:
            self._remove_claim(previous)
        self._claims[token] = (session, claim)
        self._claim_runners[token] = runner_id
        self._task_tokens[claim.task_id] = token
        self._eviction_queue.append(token)
        return BrokerClaim(claim, token)

    def _remove_claim(self, token: str) -> None:
        entry = self._claims.pop(token, None)
        self._claim_runners.pop(token, None)
        if entry is not None and self._task_tokens.get(entry[1].task_id) == token:
            del self._task_tokens[entry[1].task_id]

    def _evict_inactive_claims(self) -> None:
        tokens = []
        for _ in range(min(64, len(self._eviction_queue))):
            token = self._eviction_queue.popleft()
            if token in self._claims:
                tokens.append(token)
        if not tokens:
            return
        ids = [self._claims[token][1].task_id for token in tokens]
        placeholders = ",".join("?" for _ in ids)
        try:
            active = {tuple(row) for row in self._inbox._conn.execute(
                f"SELECT task_id,owner,fence FROM task_inbox WHERE status='CLAIMED' AND task_id IN ({placeholders})", ids,
            )}
        except BaseException:
            self._eviction_queue.extendleft(reversed(tokens))
            raise
        for token in tokens:
            claim = self._claims[token][1]
            if (claim.task_id, claim.owner, claim.fence) in active:
                self._eviction_queue.append(token)
            else:
                self._remove_claim(token)

    def _authorize(self, session: str, capability: BrokerClaim) -> Claim:
        if session not in self._sessions or self._claims.get(capability.claim_token) != (session, capability.claim):
            raise PermissionError("invalid session or claim capability")
        claim = capability.claim
        # Heartbeats authorize one capability, not every active task. Bulk
        # eviction remains on claim acquisition; the inbox still checks the
        # lease and fence transactionally after acquiring its writer lock.
        row = self._inbox._conn.execute(
            "SELECT owner,fence FROM task_inbox WHERE task_id=? AND status='CLAIMED'",
            (claim.task_id,),
        ).fetchone()
        if row is None or tuple(row) != (claim.owner, claim.fence):
            self._remove_claim(capability.claim_token)
            raise PermissionError("invalid session or claim capability")
        return claim

    def renew(self, session: str, capability: BrokerClaim, *, lease_ms: int) -> bool:
        claim = self._authorize(session, capability)
        result = self._inbox.renew(claim, lease_ms=lease_ms)
        if not result:
            row = self._inbox._conn.execute(
                "SELECT owner,fence FROM task_inbox WHERE task_id=? AND status='CLAIMED'",
                (claim.task_id,),
            ).fetchone()
            if row is None or tuple(row) != (claim.owner, claim.fence):
                self._remove_claim(capability.claim_token)
        return result

    def defer_retry(self, session: str, capability: BrokerClaim, *, checkpoint_runner_id: str | None = None) -> bool:
        claim = self._authorize(session, capability)
        if checkpoint_runner_id is not None and checkpoint_runner_id != self._claim_runners.get(capability.claim_token):
            raise PermissionError("checkpoint runner does not match claim")
        result = self._inbox.defer_retry(claim, checkpoint_runner_id=checkpoint_runner_id,
                                         runner_id=self._claim_runners.get(capability.claim_token))
        self._remove_claim(capability.claim_token)
        return result

    def record_checkpoint_owner(self, session: str, capability: BrokerClaim, *, runner_id: str) -> bool:
        # The claim stays held: the runner still has to complete or defer it.
        claim = self._authorize(session, capability)
        if not runner_id or runner_id != self._claim_runners.get(capability.claim_token):
            raise PermissionError("checkpoint runner does not match claim")
        return self._inbox.record_checkpoint_owner(claim, runner_id=runner_id)

    def record_prestart_safe(self, session: str, capability: BrokerClaim) -> bool:
        return self._inbox.record_prestart_safe(self._authorize(session, capability))

    def complete(self, session: str, capability: BrokerClaim) -> bool:
        claim = self._authorize(session, capability)
        result = self._inbox.complete(claim)
        self._remove_claim(capability.claim_token)
        return result

    def quarantine(self, session: str, capability: BrokerClaim, *, reason: str, unknown_outcome: bool = False) -> bool:
        claim = self._authorize(session, capability)
        result = self._inbox.quarantine_claim(claim, actor=claim.owner, reason=reason, unknown_outcome=unknown_outcome)
        self._remove_claim(capability.claim_token)
        return result
