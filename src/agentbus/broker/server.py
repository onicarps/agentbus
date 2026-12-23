"""Authenticated Unix-domain AgentBus broker server."""

from __future__ import annotations

import hashlib
import logging
import os
import socket
import socketserver
import stat
import struct
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from agentbus.broker.protocol import (
    BrokerProtocolError,
    PROTOCOL_VERSION,
    encode_frame,
    recv_frame,
    send_frame,
    validate_request,
)
from agentbus.ceremony import import_signed_policy
from agentbus.identity import (
    IdentityError,
    configured as identity_configured,
    load_trust_state,
)
from agentbus.store import EventStore
from agentbus.task_broker import BrokerClaim, TaskBroker
from agentbus.task_inbox import Claim, TaskInbox


_BIND_UMASK_LOCK = threading.Lock()
DEFAULT_READ_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_CONNECTIONS = 64


@dataclass(frozen=True)
class PeerCredentials:
    pid: int
    uid: int
    gid: int
    username: str
    groupname: str


def peer_credentials(conn: socket.socket) -> PeerCredentials:
    if not hasattr(socket, "SO_PEERCRED"):
        raise BrokerProtocolError("peer_credentials_unavailable")
    import grp
    import pwd
    size = struct.calcsize("3i")
    pid, uid, gid = struct.unpack(
        "3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size)
    )
    try:
        username = pwd.getpwuid(uid).pw_name
        groupname = grp.getgrgid(gid).gr_name
    except KeyError as exc:
        raise BrokerProtocolError("peer_principal_unresolvable") from exc
    return PeerCredentials(pid, uid, gid, username, groupname)


class BrokerApplication:
    """Policy/authentication boundary around one serialized EventStore."""

    def __init__(self, workspace: Path, *, broker_uid: int | None = None, inbox_path: Path | None = None) -> None:
        self.workspace = workspace.resolve()
        self.broker_uid = os.geteuid() if broker_uid is None else broker_uid
        self.store = EventStore(self.workspace, auto_prune=False)
        try:
            selected_inbox = Path(inbox_path) if inbox_path is not None else None
            if selected_inbox is not None and not selected_inbox.is_absolute():
                selected_inbox = self.workspace / selected_inbox
            self.inbox = TaskInbox(selected_inbox, workspace=self.workspace) if selected_inbox is not None else None
        except BaseException:
            self.store.close()
            raise
        self.task_broker = TaskBroker(self.inbox) if self.inbox is not None else None
        self._task_sessions: dict[str, str] = {}
        self._lock = threading.RLock()
        self._store_lock = threading.RLock()
        self._sla_completion_lock = threading.Lock()
        self._closed = False

    def close(self) -> None:
        with self._store_lock, self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                if self.inbox is not None:
                    self.inbox.close()
            finally:
                self.store.close()

    def retract_undelivered_grant(self, claim: Claim) -> bool:
        with self._lock:
            if self._closed or self.inbox is None:
                return False
            return self.inbox.retract_undelivered_grant(claim)

    def _binding(self, peer: PeerCredentials) -> tuple[str, dict]:
        if not identity_configured(self.workspace):
            raise IdentityError("identity_not_configured")
        state = load_trust_state(self.workspace, update_high_water=False)
        principals = state.policy.get("principals") or {}
        if not isinstance(principals, dict):
            raise IdentityError("invalid_principal_policy")
        matches = [
            (str(producer), binding)
            for producer, binding in principals.items()
            if isinstance(binding, dict)
            and binding.get("username") == peer.username
        ]
        if len(matches) != 1:
            raise IdentityError("peer_principal_not_authorized")
        return matches[0]

    @staticmethod
    def _require_fields(body: dict, allowed: set[str], required: set[str]) -> None:
        unknown = set(body) - allowed
        missing = required - set(body)
        if unknown or missing:
            raise BrokerProtocolError("invalid_broker_operation_fields")

    def handle(self, peer: PeerCredentials, operation: str, body: dict) -> Any:
        if operation.startswith("task_"):
            return self._handle_locked(peer, operation, body)
        # Acquire this before the task lock: a blocked event-store operation must
        # never prevent task renewals. It also pins the store through close().
        with self._store_lock:
            if operation == "tick_waits":
                with self._lock:
                    if self._closed:
                        raise BrokerProtocolError("broker_shutdown")
                    producer, _ = self._binding(peer)
                    self._require_fields(body, set(), set())
                from agentbus.runner.wait_tick import tick_waits

                with self._sla_completion_lock:
                    return tick_waits(self.workspace, self.store, producer_id=producer,
                                      _inbox_eligible=self._inbox_sla_eligible if self.inbox is not None else None,
                                      _inbox_fence=self._inbox_sla_fence if self.inbox is not None else None)
            return self._handle_locked(peer, operation, body)

    def _handle_locked(self, peer: PeerCredentials, operation: str, body: dict) -> Any:
        if operation in {"task_complete", "task_defer_retry", "task_quarantine"}:
            if not self._sla_completion_lock.acquire(blocking=False):
                raise BrokerProtocolError("broker_store_busy")
            try:
                return self._handle_locked_inner(peer, operation, body)
            finally:
                self._sla_completion_lock.release()
        return self._handle_locked_inner(peer, operation, body)

    def _handle_locked_inner(self, peer: PeerCredentials, operation: str, body: dict) -> Any:
        with self._lock:
            if self._closed:
                raise BrokerProtocolError("broker_shutdown")
            producer, _binding = self._binding(peer)
            if operation.startswith("task_"):
                return self._handle_task(producer, operation, body)
        return self._handle_store(producer, operation, body)

    def _inbox_sla_eligible(self, candidate: int) -> bool:
        with self._lock:
            return self.inbox.sla_expiry_eligible(candidate)

    @contextmanager
    def _inbox_sla_fence(self, candidate: int, *, allow_claimed: bool = False):
        """Fence direct inbox writers until the source timeout commits."""
        with self._lock:
            if self._closed or self.inbox is None:
                raise BrokerProtocolError("broker_shutdown")
            with self.inbox.sla_expiry_fence(candidate, allow_claimed=allow_claimed) as eligible:
                yield eligible

    def _handle_store(self, producer: str, operation: str, body: dict) -> Any:
        if operation == "publish":
            allowed = {
                "topic",
                "producer_id",
                "schema_version",
                "payload",
                "causation_id",
                "idempotency_key",
                "sla_timeout_minutes",
                "trace_id",
                "parent_span_id",
                "identity_envelope",
                "action",
            }
            self._require_fields(
                body, allowed, {"topic", "producer_id", "schema_version", "payload"}
            )
            if body["producer_id"] != producer:
                raise IdentityError("peer_producer_mismatch")
            event, duplicate = self.store.publish(
                topic=body["topic"],
                producer_id=producer,
                schema_version=body["schema_version"],
                payload=body["payload"],
                causation_id=body.get("causation_id"),
                idempotency_key=body.get("idempotency_key"),
                sla_timeout_minutes=body.get("sla_timeout_minutes"),
                trace_id=body.get("trace_id"),
                parent_span_id=body.get("parent_span_id"),
                identity_envelope=body.get("identity_envelope"),
                action=body.get("action"),
                auto_sign=False,
            )
            return {"event": event.to_dict(), "duplicate": duplicate}
        if operation == "poll":
            self._require_fields(body, {"topic", "since_id", "limit"}, {"topic"})
            with self._sla_completion_lock:
                return self.store.poll(
                    str(body["topic"]),
                    since_id=int(body.get("since_id", 0)),
                    limit=int(body.get("limit", 50)),
                    _inbox_eligible=self._inbox_sla_eligible if self.inbox is not None else None,
                    _inbox_fence=self._inbox_sla_fence if self.inbox is not None else None,
                )
        if operation == "get_event":
            self._require_fields(body, {"event_id", "enforce_replay_window"}, {"event_id"})
            enforce = body.get("enforce_replay_window", True)
            if type(enforce) is not bool:
                raise BrokerProtocolError("invalid_broker_operation_fields")
            event_id = int(body["event_id"])
            if not enforce:
                with self._lock:
                    if self._closed:
                        raise BrokerProtocolError("broker_shutdown")
                    delivered = self.inbox is not None and (
                        self.inbox._conn.execute(
                            "SELECT 1 FROM task_inbox WHERE event_id=? AND recipient=? LIMIT 1",
                            (event_id, producer),
                        ).fetchone()
                        or (self.inbox._has_restore_completions and self.inbox._conn.execute(
                            "SELECT 1 FROM task_restore_completions WHERE event_id=? AND recipient=? LIMIT 1",
                            (event_id, producer),
                        ).fetchone())
                    )
                    enforce = not bool(delivered)
            event, verification = self.store.get_verified_event(
                event_id, enforce_replay_window=enforce
            )
            return {
                "event": event.to_dict() if event is not None else None,
                "verified": verification.verified,
                "reason": verification.reason,
            }
        if operation == "verify_inbox_receipt":
            self._require_fields(body, {"event_id", "recipient", "envelope_json"}, {"event_id", "recipient", "envelope_json"})
            if body["recipient"] != producer:
                raise IdentityError("task_recipient_not_authorized")
            if type(body["event_id"]) is not int or not isinstance(body["envelope_json"], str):
                raise BrokerProtocolError("invalid_broker_operation_fields")
            return self.store.verify_inbox_receipt(body["event_id"], producer, body["envelope_json"])
        if operation == "verify_event":
            self._require_fields(body, {"event_id"}, {"event_id"})
            result = self.store.verify_event(int(body["event_id"]))
            return {
                "verified": result.verified,
                "producer_id": result.producer_id,
                "key_id": result.key_id,
                "policy_version": result.policy_version,
                "reason": result.reason,
            }
        if operation == "latest_event_id":
            self._require_fields(body, set(), set())
            return self.store.latest_event_id()
        if operation == "inbox_sla_cleared":
            self._require_fields(body, {"event_id"}, {"event_id"})
            event_id = body["event_id"]
            if type(event_id) is not int or event_id <= 0:
                raise BrokerProtocolError("invalid_broker_operation_fields")
            with self._sla_completion_lock:
                with self._lock:
                    if self._closed:
                        raise BrokerProtocolError("broker_shutdown")
                    if self.inbox is None or not self.inbox._conn.execute(
                        "SELECT 1 FROM task_inbox WHERE event_id=? AND recipient=? AND status='CLAIMED' LIMIT 1",
                        (event_id, producer),
                    ).fetchone():
                        raise IdentityError("task_recipient_not_authorized")
                return self.store.inbox_sla_cleared(event_id)
        if operation == "expire_sla_breaches":
            self._require_fields(body, {"defer_notice_errors", "inbox_event_id"}, set())
            defer = body.get("defer_notice_errors", False)
            if type(defer) is not bool:
                raise BrokerProtocolError("invalid_broker_operation_fields")
            event_id = body.get("inbox_event_id")
            if event_id is not None and (type(event_id) is not int or event_id <= 0):
                raise BrokerProtocolError("invalid_broker_operation_fields")
            if event_id is not None:
                with self._lock:
                    if self._closed:
                        raise BrokerProtocolError("broker_shutdown")
                    if self.inbox is None or not self.inbox._conn.execute(
                        "SELECT 1 FROM task_inbox WHERE event_id=? AND recipient=? "
                        "AND status='CLAIMED' LIMIT 1",
                        (event_id, producer),
                    ).fetchone():
                        raise IdentityError("task_recipient_not_authorized")
            # A held expiry must not wait behind completion or take an inbox
            # writer; otherwise the policy check itself could consume a live
            # claim's lease window.
            if self.store.sla_expiry_status()["status"] == "HELD":
                return []
            with self._sla_completion_lock:
                if event_id is None:
                    if self.inbox is None:
                        return self.store.expire_sla_breaches(_defer_notice_errors=defer)
                    return self.store.expire_sla_breaches(
                        _defer_notice_errors=defer, _inbox_eligible=self._inbox_sla_eligible,
                        _inbox_fence=self._inbox_sla_fence,
                    )
                with self._lock:
                    if self._closed:
                        raise BrokerProtocolError("broker_shutdown")
                    if self.inbox is None:
                        raise IdentityError("broker_inbox_not_configured")
                    claimed = self.inbox._conn.execute(
                        "SELECT 1 FROM task_inbox WHERE event_id=? AND recipient=? AND status='CLAIMED' LIMIT 1",
                        (event_id, producer),
                    ).fetchone()
                    if claimed is None:
                        raise IdentityError("task_recipient_not_authorized")
                return self.store.expire_sla_breaches(
                    _defer_notice_errors=defer, inbox_event_id=event_id,
                    _inbox_fence=lambda candidate: self._inbox_sla_fence(candidate, allow_claimed=True),
                )
        if operation == "sla_expiry_status":
            self._require_fields(body, set(), set())
            return self.store.sla_expiry_status()
        if operation == "status":
            self._require_fields(body, set(), set())
            return self.store.status(producer_id=producer)
        if operation == "wake_notify":
            self._require_fields(body, {"event_id"}, {"event_id"})
            event, verification = self.store.get_verified_event(
                int(body["event_id"])
            )
            if event is None or not verification.verified:
                raise IdentityError("wake_event_not_verified")
            return {"accepted": True, "event_id": event.event_id}
        if operation == "admin_import":
            self._require_fields(body, {"bundle_path"}, {"bundle_path"})
            if producer != "identity-admin":
                raise IdentityError("identity_admin_principal_required")
            candidate = Path(str(body["bundle_path"])).resolve()
            staging = (self.workspace / ".agentbus" / "identity" / "incoming").resolve()
            if staging not in candidate.parents:
                raise IdentityError("admin_bundle_outside_staging")
            with self._lock:
                return import_signed_policy(self.workspace, candidate)
        raise BrokerProtocolError("unsupported_broker_operation")

    def _handle_task(self, principal: str, operation: str, body: dict) -> Any:
        if self.inbox is None or self.task_broker is None:
            raise IdentityError("broker_inbox_not_configured")
        broker = self.task_broker
        if operation == "task_list":
            self._require_fields(body, {"recipient", "status", "after_id", "limit"}, set())
            if body.get("recipient", principal) != principal:
                raise IdentityError("task_recipient_not_authorized")
            return self.inbox.list_tasks(recipient=principal, status=body.get("status"), after_id=body.get("after_id", 0), limit=body.get("limit", 100))
        if operation == "task_show":
            self._require_fields(body, {"task_id"}, {"task_id"})
            if type(body["task_id"]) is not int or body["task_id"] <= 0:
                raise ValueError("invalid_task_id")
            task = self.inbox.task_details(body["task_id"])
            if task is not None and task["recipient"] != principal:
                return None
            return task
        if operation == "task_claim":
            self._require_fields(body, {"recipient", "worker_id", "lease_ms", "expected_inbox", "runner_id", "reconcile_sla"}, {"recipient", "worker_id"})
            reconcile_sla = body.get("reconcile_sla", False)
            if type(reconcile_sla) is not bool:
                raise BrokerProtocolError("invalid_broker_operation_fields")
            expected = body.get("expected_inbox")
            if expected is not None:
                if not isinstance(expected, str) or not expected:
                    raise IdentityError("inbox_identity_mismatch")
                expected_path = Path(expected)
                if not expected_path.is_absolute():
                    expected_path = self.workspace / expected_path
                if expected_path.is_symlink() or expected_path.parent.resolve() / expected_path.name != self.inbox.path:
                    raise IdentityError("inbox_identity_mismatch")
            if body["recipient"] != principal:
                raise IdentityError("task_recipient_not_authorized")
            session = self._task_sessions.get(principal)
            if session is None:
                session = broker.open_session(principal)
                self._task_sessions[principal] = session
            result = broker.claim(
                session, principal, body["worker_id"], lease_ms=body.get("lease_ms", 60_000),
                runner_id=body.get("runner_id"),
                reconcile_sla=bool(reconcile_sla and expected is not None and body.get("runner_id")),
            )
            if result is None:
                return None
            payload = asdict(result)
            payload["claim"]["prestart_safe"] = list(payload["claim"]["prestart_safe"])
            try:
                encode_frame({
                    "protocol_version": PROTOCOL_VERSION,
                    "request_id": "\x00" * 128,
                    "ok": True,
                    "result": payload,
                })
                encode_frame({
                    "protocol_version": PROTOCOL_VERSION,
                    "request_id": "\x00" * 128,
                    "operation": "task_quarantine",
                    "body": {**payload, "reason": "\x00" * 500, "unknown_outcome": True},
                })
                encode_frame({
                    "protocol_version": PROTOCOL_VERSION,
                    "request_id": "\x00" * 128,
                    "operation": "task_defer_retry",
                    "body": {**payload, "checkpoint_runner_id": "\x00" * 500},
                })
                encode_frame({
                    "protocol_version": PROTOCOL_VERSION,
                    "request_id": "\x00" * 128,
                    "operation": "task_record_checkpoint",
                    "body": {**payload, "checkpoint_runner_id": "\x00" * 500},
                })
            except BrokerProtocolError as exc:
                if str(exc) == "invalid_broker_frame_size":
                    broker.quarantine(session, result, reason="task_claim response exceeds broker MAX_FRAME_BYTES")
                    raise BrokerProtocolError("task_claim_frame_too_large") from exc
                raise
            return payload
        if operation in {"task_renew", "task_complete", "task_quarantine", "task_defer_retry", "task_record_checkpoint", "task_record_prestart_safe"}:
            required = {"claim", "claim_token"}
            if operation == "task_renew":
                required.add("lease_ms")
            if operation == "task_quarantine":
                required.add("reason")
            if operation == "task_record_checkpoint":
                required.add("checkpoint_runner_id")
            optional = ({"checkpoint_runner_id"} if operation == "task_defer_retry"
                        else {"unknown_outcome"} if operation == "task_quarantine" else set())
            self._require_fields(body, required | optional, required)
            if "unknown_outcome" in body and type(body["unknown_outcome"]) is not bool:
                raise BrokerProtocolError("invalid_broker_operation_fields")
            try:
                if not isinstance(body["claim"], dict) or not isinstance(body["claim_token"], str):
                    raise IdentityError("invalid_task_capability")
                capability = BrokerClaim(Claim(**body["claim"]), body["claim_token"])
                if any(type(getattr(capability.claim, key)) is not int for key in ("task_id", "event_id", "fence", "lease_until_ms", "attempts")):
                    raise IdentityError("invalid_task_capability")
                session = self._task_sessions.get(principal, "")
                if operation == "task_renew":
                    return broker.renew(session, capability, lease_ms=body["lease_ms"])
                if operation == "task_record_prestart_safe":
                    return broker.record_prestart_safe(session, capability)
                if operation == "task_record_checkpoint":
                    return broker.record_checkpoint_owner(session, capability, runner_id=body["checkpoint_runner_id"])
                if operation == "task_defer_retry":
                    result = broker.defer_retry(session, capability, checkpoint_runner_id=body.get("checkpoint_runner_id"))
                elif operation == "task_complete":
                    result = broker.complete(session, capability)
                else:
                    result = broker.quarantine(session, capability, reason=body["reason"],
                                               unknown_outcome=body.get("unknown_outcome", False))
                return result
            except (PermissionError, TypeError) as exc:
                raise IdentityError("invalid_task_capability") from exc
        raise BrokerProtocolError("unsupported_broker_operation")

    def receipt(self, socket_path: Path) -> dict:
        """Return broker-local facts; ABUS-021-004 will validate them externally."""
        binary = Path(__file__).resolve()
        return {
            "protocol_version": PROTOCOL_VERSION,
            "workspace": str(self.workspace),
            "broker_uid": self.broker_uid,
            "socket_path": str(socket_path),
            "broker_module_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        }


class _BrokerHandler(socketserver.BaseRequestHandler):
    server: "BrokerServer"

    def __init__(self, request, client_address, server, *, task_only=False, frame=None):
        self.task_only = task_only
        self.frame = frame
        super().__init__(request, client_address, server)

    def handle(self) -> None:
        request_id = "unknown"
        operation = ""
        result = None
        try:
            self.request.settimeout(self.server.read_timeout_seconds)
            peer = peer_credentials(self.request)
            frame = self.frame if self.frame is not None else recv_frame(self.request)
            request_id, operation, body = validate_request(frame)
            if operation.startswith("task_"):
                result = self.server.application.handle(peer, operation, body)
            else:
                if self.task_only:
                    raise BrokerProtocolError("broker_store_busy")
                if not self.server._store_slots.acquire(blocking=False):
                    raise BrokerProtocolError("broker_store_busy")
                try:
                    result = self.server.application.handle(peer, operation, body)
                finally:
                    self.server._store_slots.release()
            response = {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": request_id,
                "ok": True,
                "result": result,
            }
            try:
                encoded_response = encode_frame(response)
            except BrokerProtocolError as exc:
                if operation == "task_show" and str(exc) == "invalid_broker_frame_size":
                    raise BrokerProtocolError("task_show_frame_too_large") from exc
                raise
        except Exception as exc:
            if isinstance(exc, (IdentityError, BrokerProtocolError, ValueError)):
                code = str(exc) or type(exc).__name__
            else:
                code = "broker_internal_error"
            response = {
                "protocol_version": PROTOCOL_VERSION,
                "request_id": request_id,
                "ok": False,
                "error": {"code": code[:256]},
            }
        try:
            if response["ok"]:
                self.request.sendall(encoded_response)
            else:
                send_frame(self.request, response)
        except OSError:
            if operation == "task_claim" and response["ok"] and result is not None:
                try:
                    self.server.application.retract_undelivered_grant(Claim(**result["claim"]))
                except Exception:
                    logging.getLogger(__name__).exception("failed to retract undelivered task claim")


class BrokerServer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    allow_reuse_address = False

    def __init__(
        self,
        socket_path: Path,
        application: BrokerApplication,
        *,
        force: bool = False,
        read_timeout_seconds: float = DEFAULT_READ_TIMEOUT_SECONDS,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
    ) -> None:
        if read_timeout_seconds <= 0:
            raise ValueError("broker_read_timeout_must_be_positive")
        if max_connections <= 0:
            raise ValueError("broker_max_connections_must_be_positive")
        if application.inbox is not None and max_connections < 2:
            raise ValueError("broker_inbox_requires_two_connections")
        # Resolve the containing directory separately. Resolving the complete path
        # would follow an attacker-planted symlink in the socket leaf.
        raw_path = Path(os.path.abspath(os.fspath(socket_path)))
        self.socket_path = raw_path.parent.resolve() / raw_path.name
        self.application = application
        self.socket_path.parent.mkdir(parents=True, mode=0o750, exist_ok=True)
        self._validate_socket_directory()
        self._prepare_socket_path(force=force)
        self.read_timeout_seconds = float(read_timeout_seconds)
        self.max_connections = int(max_connections)
        self._connection_slots = threading.BoundedSemaphore(self.max_connections)
        # Bound concurrently dispatched store requests, leaving capacity for task requests.
        self._store_slots = threading.BoundedSemaphore(
            self.max_connections if application.inbox is None else max(1, self.max_connections - 1)
        )
        self._task_slots = threading.BoundedSemaphore(self.max_connections) if application.inbox is not None else None
        self._renew_slots = threading.BoundedSemaphore(self.max_connections) if application.inbox is not None else None
        self._preflight_slots = threading.BoundedSemaphore(self.max_connections)

        # Unix sockets are created from mode 0777. Apply 0117 at bind time so the
        # path is 0660 from its first observable instant, with no bind/chmod gap.
        with _BIND_UMASK_LOCK:
            previous_umask = os.umask(0o117)
            try:
                super().__init__(str(self.socket_path), _BrokerHandler)
            finally:
                os.umask(previous_umask)
        os.chmod(self.socket_path, 0o660)

    def _validate_socket_directory(self) -> None:
        try:
            parent_stat = os.lstat(self.socket_path.parent)
        except OSError as exc:
            raise IdentityError("broker_socket_directory_invalid") from exc
        if not stat.S_ISDIR(parent_stat.st_mode):
            raise IdentityError("broker_socket_directory_invalid")
        if parent_stat.st_uid != os.geteuid():
            raise IdentityError("broker_socket_directory_wrong_owner")
        if stat.S_IMODE(parent_stat.st_mode) & 0o022:
            raise IdentityError("broker_socket_directory_insecure_mode")

    def _prepare_socket_path(self, *, force: bool) -> None:
        if not os.path.lexists(self.socket_path):
            return
        try:
            before = os.lstat(self.socket_path)
        except OSError as exc:
            raise IdentityError("broker_socket_inspection_failed") from exc
        if not force:
            raise IdentityError("broker_socket_already_exists")
        if not stat.S_ISSOCK(before.st_mode):
            raise IdentityError("broker_socket_reclaim_not_socket")
        if before.st_uid != os.geteuid():
            raise IdentityError("broker_socket_reclaim_wrong_owner")

        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        probe.settimeout(0.25)
        try:
            probe.connect(str(self.socket_path))
        except ConnectionRefusedError:
            pass
        except FileNotFoundError:
            return
        except OSError as exc:
            # Timeouts, permission errors, and other ambiguous outcomes must not
            # authorize unlinking a possibly live security boundary.
            raise IdentityError("broker_socket_reclaim_probe_failed") from exc
        else:
            raise IdentityError("broker_socket_in_use")
        finally:
            probe.close()

        try:
            after = os.lstat(self.socket_path)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise IdentityError("broker_socket_inspection_failed") from exc
        if (
            not stat.S_ISSOCK(after.st_mode)
            or after.st_uid != os.geteuid()
            or (after.st_dev, after.st_ino) != (before.st_dev, before.st_ino)
        ):
            raise IdentityError("broker_socket_changed_during_reclaim")
        self.socket_path.unlink()

    def process_request(self, request: socket.socket, client_address: Any) -> None:
        slots = self._connection_slots
        task_only = False
        if not slots.acquire(blocking=False):
            if self._task_slots is None or not self._preflight_slots.acquire(blocking=False):
                self._reject_busy(request)
                return
            try:
                thread = threading.Thread(target=self._preflight, args=(request, client_address),
                                          daemon=self.daemon_threads)
                thread.start()
            except Exception:
                self._preflight_slots.release()
                raise
            return
        try:
            thread = threading.Thread(target=self._serve_admitted, args=(request, client_address, slots, task_only),
                                      daemon=self.daemon_threads)
            thread.start()
        except Exception:
            slots.release()
            raise

    @staticmethod
    def _reject_busy(request: socket.socket) -> None:
        try:
            request.settimeout(0.05)
            send_frame(request, {"protocol_version": PROTOCOL_VERSION, "request_id": "unknown",
                                 "ok": False, "error": {"code": "broker_busy"}})
        except OSError:
            pass
        finally:
            request.close()

    def _preflight(self, request: socket.socket, client_address: Any) -> None:
        deadline = time.monotonic() + min(0.1, self.read_timeout_seconds)
        preflight_held = True
        class Reader:
            def recv(self, size):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError()
                request.settimeout(remaining)
                return request.recv(size)
        try:
            frame = recv_frame(Reader())
            request_id, operation, _ = validate_request(frame)
            if not operation.startswith("task_"):
                send_frame(request, {"protocol_version": PROTOCOL_VERSION, "request_id": request_id,
                                     "ok": False, "error": {"code": "broker_store_busy"}})
            else:
                slots = self._renew_slots if operation == "task_renew" else self._task_slots
                # Classification capacity is for reading requests, not for
                # slow response consumers. Renewals have separate dispatch slots.
                self._preflight_slots.release()
                preflight_held = False
                if not slots.acquire(blocking=False):
                    self._reject_busy(request)
                    return
                try:
                    _BrokerHandler(request, client_address, self, task_only=True, frame=frame)
                finally:
                    slots.release()
        except (OSError, ValueError, IdentityError):
            pass
        finally:
            self.shutdown_request(request)
            if preflight_held:
                self._preflight_slots.release()

    def _serve_admitted(self, request: socket.socket, client_address: Any,
                        slots: threading.BoundedSemaphore, task_only: bool) -> None:
        try:
            try:
                _BrokerHandler(request, client_address, self, task_only=task_only)
            except Exception:
                self.handle_error(request, client_address)
            finally:
                self.shutdown_request(request)
        finally:
            slots.release()

    def server_close(self) -> None:
        try:
            super().server_close()
        finally:
            try:
                self.socket_path.unlink()
            except FileNotFoundError:
                pass
            self.application.close()


def run_broker(workspace: Path, socket_path: Path, *, force: bool = False, inbox_path: Path | None = None) -> None:
    application = BrokerApplication(workspace, inbox_path=inbox_path)
    try:
        server = BrokerServer(socket_path, application, force=force)
    except Exception:
        application.close()
        raise
    try:
        server.serve_forever(poll_interval=0.25)
    finally:
        server.server_close()
