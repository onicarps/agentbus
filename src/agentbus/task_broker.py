"""In-process coordination for cooperative callers of the experimental inbox.

The embedding application must authenticate principals before opening sessions.
This is not an isolation boundary against processes with access to the database,
or against untrusted code in the broker process. Sessions do not survive restart.
"""

from __future__ import annotations

import secrets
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

    def open_session(self, principal: str) -> str:
        """Open a session for an identity authenticated by the embedding app."""
        if not isinstance(principal, str) or not principal.strip():
            raise ValueError("principal is required")
        token = secrets.token_urlsafe(32)
        self._sessions[token] = principal
        return token

    def close_session(self, session: str) -> None:
        self._sessions.pop(session, None)
        self._claims = {token: entry for token, entry in self._claims.items() if entry[0] != session}

    def claim(
        self, session: str, recipient: str, worker_id: str, *,
        lease_ms: int = 60_000,
    ) -> BrokerClaim | None:
        principal = self._sessions.get(session)
        if principal is None or principal != recipient:
            raise PermissionError("session is not authorized for recipient")
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id is required")
        # A distinct owner prevents workers using the same label from sharing a lease.
        owner = f"{worker_id}:{secrets.token_urlsafe(16)}"
        self._evict_inactive_claims()
        claim = self._inbox.claim(recipient, owner, lease_ms=lease_ms)
        if claim is None:
            return None
        # A newly acquired fence supersedes every old session's capability for
        # this task. Do not use the original lease deadline: renew may extend it.
        self._claims = {
            token: entry for token, entry in self._claims.items()
            if entry[1].task_id != claim.task_id
        }
        token = secrets.token_urlsafe(32)
        claim = self._inbox._deliver_claim(claim)
        if claim is None:
            return None
        self._claims[token] = (session, claim)
        return BrokerClaim(claim, token)

    def _evict_inactive_claims(self) -> None:
        if not self._claims:
            return
        # The claimed-only index keeps this independent of completed history.
        # Read current owner/fence, not the original (possibly renewed) deadline.
        active = {
            tuple(row) for row in self._inbox._conn.execute(
                "SELECT task_id,owner,fence FROM task_inbox WHERE status='CLAIMED'"
            )
        }
        self._claims = {
            token: entry for token, entry in self._claims.items()
            if (entry[1].task_id, entry[1].owner, entry[1].fence) in active
        }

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
            self._claims.pop(capability.claim_token, None)
            raise PermissionError("invalid session or claim capability")
        return claim

    def renew(self, session: str, capability: BrokerClaim, *, lease_ms: int) -> bool:
        claim = self._authorize(session, capability)
        result = self._inbox.renew(claim, lease_ms=lease_ms)
        if not result:
            self._claims.pop(capability.claim_token, None)
        return result

    def complete(self, session: str, capability: BrokerClaim) -> bool:
        claim = self._authorize(session, capability)
        result = self._inbox.complete(claim)
        self._claims.pop(capability.claim_token, None)
        return result
