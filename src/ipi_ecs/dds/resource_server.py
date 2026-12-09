"""Server-side routing and lifecycle barriers for DDS resource ownership.

The registry makes authority decisions. This adapter correlates provider
acknowledgements with those decisions and never invokes application cleanup.
"""

from dataclasses import dataclass, field
import threading
import time
import uuid

import segment_bytes

from ipi_ecs.core.transactions import TransactionManager
from ipi_ecs.dds.magics import (
    RESOURCE_PROTOCOL_VERSION, TRANSACT_RRESOURCE, TRANSOP_STATE_OK,
    TRANSOP_STATE_REJ,
)
from ipi_ecs.dds.resource_registry import ResourceRegistry, ResourceError
from ipi_ecs.dds.resources import (
    CLAIM_ACQUIRING, CLAIM_ACTIVE, CLAIM_RELEASED, CLAIM_RELEASING,
    ResourceDescriptor, ResourceRequirement, decode_segments,
)


@dataclass
class _PendingAction:
    action: object
    connection_id: uuid.UUID
    deadline: float
    callbacks: list = field(default_factory=list)


@dataclass
class _Command:
    requester_uuid: uuid.UUID
    connection_id: uuid.UUID
    provider_uuid: uuid.UUID
    provider_connection_id: uuid.UUID
    context: object
    transaction: object


@dataclass
class _Cancellation:
    provider_connection_id: uuid.UUID
    requester_connection_id: uuid.UUID
    transaction: object
    deadline: float


class ResourceServer:
    """Resource extension attached to one DDS server incarnation."""

    def __init__(self, server, registry=None, *, action_timeout=30.0, clock=time.monotonic):
        self.server = server
        self.registry = registry if registry is not None else ResourceRegistry()
        self.clock = clock
        self.action_timeout = action_timeout
        self._lock = threading.RLock()
        self._pending = {}
        self._commands = {}
        self._cancellations = {}
        self._seen_operations = set()
        self._claim_waiters = {}
        self._published_statuses = {}
        self._last_publication_error = None
        self._closed = False

    def is_protected(self, provider_uuid, kind, endpoint):
        return self.registry.is_protected(provider_uuid, kind, endpoint)

    @staticmethod
    def _reply(transaction, ok, data=b""):
        transaction.ret(bytes([TRANSOP_STATE_OK if ok else TRANSOP_STATE_REJ]) + data)

    @staticmethod
    def _reason(exc):
        return str(exc).encode("utf-8", errors="replace")

    @staticmethod
    def _fields(parts, count):
        if len(parts) != count:
            raise ValueError("Invalid resource request field count.")

    def handle_request(self, connection, transaction, payload):
        try:
            if self._closed:
                raise ValueError("Resource authority is closed.")
            parts = decode_segments(payload)
            if len(parts) < 2:
                raise ValueError("Invalid resource request.")
            op, requester_bytes = parts[:2]
            requester = uuid.UUID(bytes=requester_bytes)
            if not self.server.validate_requester(connection, requester):
                raise ValueError("Requester is not registered on this connection.")
            connection_id = connection.get_connection_id()
            if op != b"capabilities":
                if len(parts) < 4:
                    raise ValueError("Missing resource authority session header.")
                if (uuid.UUID(bytes=parts[2]) != self.registry.server_epoch
                        or uuid.UUID(bytes=parts[3]) != connection_id):
                    raise ValueError("Resource request belongs to a stale authority or connection.")
                parts = parts[:2] + parts[4:]
            if op == b"capabilities":
                self._fields(parts, 2)
                connection.enable_resource_updates()
                self._reply(transaction, True, segment_bytes.encode([
                    str(RESOURCE_PROTOCOL_VERSION).encode("ascii"), self.registry.server_epoch.bytes, connection_id.bytes,
                ]))
                self._publish_statuses(connection=connection)
            elif op == b"register":
                self._fields(parts, 4)
                descriptors = tuple(ResourceDescriptor.decode(item) for item in decode_segments(parts[2]))
                requirements = {}
                for item in decode_segments(parts[3]):
                    kind, endpoint, packed = decode_segments(item, 3)
                    if kind not in (b"kv_read", b"kv_write", b"event"):
                        raise ValueError("Invalid protected endpoint kind.")
                    if (kind, endpoint) in requirements:
                        raise ValueError("Duplicate protected endpoint.")
                    requirements[kind, endpoint] = tuple(ResourceRequirement.decode(value) for value in decode_segments(packed))
                result = self.registry.register_provider(requester, connection_id, descriptors, requirements=requirements)
                for kind, endpoint in requirements:
                    if kind == b"kv_read":
                        self.server.clear_protected_cache(requester, endpoint)
                self._publish_statuses()
                self._run_actions(result.actions, lambda ok, reason: self._reply(
                    transaction, ok,
                    segment_bytes.encode([self.registry.get_status(requester, item.name).encode() for item in descriptors]) if ok else reason,
                ))
            elif op == b"claim":
                self._fields(parts, 8)
                provider = uuid.UUID(bytes=parts[2])
                result = self.registry.reserve(
                    requester, connection_id, provider, parts[3], parts[4],
                    uuid.UUID(bytes=parts[5]), owner_name=parts[6].decode("utf-8"), binding=parts[7],
                )
                claim_id = result.value.claim_id
                self._publish_statuses()
                self._watch_claim(claim_id, CLAIM_ACTIVE, transaction)
                self._run_actions(result.actions, lambda _ok, _reason: self._flush_claim_waiters(claim_id))
            elif op == b"release":
                self._fields(parts, 5)
                claim_id = uuid.UUID(bytes=parts[2])
                result = self.registry.release(requester, connection_id, claim_id, uuid.UUID(bytes=parts[3]), reason=parts[4])
                self._publish_statuses()
                self._watch_claim(claim_id, CLAIM_RELEASED, transaction)
                self._run_actions(result.actions, lambda _ok, _reason: self._flush_claim_waiters(claim_id))
            elif op == b"renew":
                self._fields(parts, 3)
                result = self.registry.renew(requester, connection_id, uuid.UUID(bytes=parts[2]))
                self._reply(transaction, True, result.value.encode())
            elif op == b"status":
                self._fields(parts, 4)
                self._reply(transaction, True, self.registry.get_status(uuid.UUID(bytes=parts[2]), parts[3]).encode())
            elif op == b"describe":
                self._fields(parts, 3)
                self._reply(transaction, True, segment_bytes.encode([
                    item.encode() for item in self.registry.get_descriptors(uuid.UUID(bytes=parts[2]))
                ]))
            elif op == b"claim_status":
                self._fields(parts, 3)
                claim = self.registry.get_claim(uuid.UUID(bytes=parts[2]))
                if claim.requester_uuid != requester or claim.connection_id != connection_id:
                    raise ValueError("Claim belongs to another connection.")
                self._reply(transaction, True, claim.encode())
            elif op == b"recover":
                self._fields(parts, 3)
                result = self.registry.recover(requester, connection_id, parts[2])
                self._publish_statuses()
                self._run_actions(result.actions, lambda ok, reason: self._reply(
                    transaction, ok, self.registry.get_status(requester, parts[2]).encode() if ok else reason,
                ))
            elif op == b"unavailable":
                self._fields(parts, 4)
                result = self.registry.set_unavailable(requester, connection_id, parts[2], parts[3])
                self._publish_statuses()
                self._run_actions(result.actions, lambda ok, reason: self._reply(
                    transaction, ok, self.registry.get_status(requester, parts[2]).encode() if ok else reason,
                ))
            elif op in (b"kv_set", b"kv_get", b"event"):
                self._fields(parts, 8)
                provider = uuid.UUID(bytes=parts[2])
                kind = {b"kv_set": b"kv_write", b"kv_get": b"kv_read", b"event": b"event"}[op]
                operation_id = uuid.UUID(bytes=parts[6])
                context = self.registry.authorize(
                    requester, connection_id, provider, kind, parts[3],
                    tuple(uuid.UUID(bytes=value) for value in decode_segments(parts[4])),
                    uuid.UUID(bytes=parts[5]), operation_id=operation_id,
                )
                self._command(connection_id, requester, provider, op, parts[3], context, parts[7], transaction)
            elif op == b"cancel":
                self._fields(parts, 4)
                self._cancel(connection_id, requester, uuid.UUID(bytes=parts[2]), parts[3], transaction)
            elif op == b"feedback":
                self._fields(parts, 4)
                self._feedback(connection_id, requester, uuid.UUID(bytes=parts[2]), parts[3])
                self._reply(transaction, True)
            else:
                raise ValueError("Unknown resource operation.")
        except (ValueError, TypeError, KeyError, OverflowError, ResourceError) as exc:
            self._reply(transaction, False, self._reason(exc))

    def _publish_statuses(self, connection=None):
        # Serialize snapshot publication so a slower caller cannot publish an
        # earlier revision after a later one from a concurrent lifecycle reply.
        try:
            with self._lock:
                for status in self.registry.list_status():
                    key = (status.provider_uuid, status.resource_name)
                    encoded = status.encode()
                    changed = self._published_statuses.get(key) != encoded
                    if connection is not None or changed:
                        self.server.publish_resource_status(status, connection=connection)
                        if connection is None:
                            self._published_statuses[key] = encoded
            self._last_publication_error = None
        except Exception as exc:
            # Telemetry must never suppress an already committed revocation or
            # its cleanup dispatch. Leave the snapshot unpublished for retry.
            error = (type(exc).__name__, str(exc))
            if error != self._last_publication_error:
                self._last_publication_error = error
                try:
                    self.server.handle_exception(exc)
                except Exception:
                    pass

    def _watch_claim(self, claim_id, desired_state, transaction):
        with self._lock:
            self._claim_waiters.setdefault(claim_id, []).append((desired_state, transaction))
        self._flush_claim_waiters(claim_id)

    def _flush_claim_waiters(self, claim_id=None):
        replies = []
        with self._lock:
            claim_ids = tuple(self._claim_waiters) if claim_id is None else (claim_id,)
            for identifier in claim_ids:
                waiters = self._claim_waiters.pop(identifier, ())
                if not waiters:
                    continue
                claim = self.registry.get_claim(identifier)
                for desired, transaction in waiters:
                    pending = CLAIM_ACQUIRING if desired == CLAIM_ACTIVE else CLAIM_RELEASING
                    if claim.state == desired:
                        replies.append((transaction, True, claim.encode()))
                    elif claim.state == pending:
                        self._claim_waiters.setdefault(identifier, []).append((desired, transaction))
                    else:
                        replies.append((transaction, False, claim.reason or b"Claim lifecycle did not reach the requested state."))
        for transaction, ok, data in replies:
            self._reply(transaction, ok, data)

    def _provider(self, provider_uuid):
        subsystem = self.server.find_subsystem(s_uuid=provider_uuid)
        connection = None if subsystem is None else subsystem.get_client()
        if connection is None or connection.closed():
            raise ValueError("Resource provider is disconnected.")
        return connection

    def _run_actions(self, actions, complete):
        if self._closed:
            complete(False, b"DDS server closed.")
            return
        actions = tuple(actions)
        if not actions:
            complete(True, b"")
            return
        aggregate_lock = threading.Lock()
        remaining = len(actions)
        errors = []

        def finished(ok, reason):
            nonlocal remaining
            with aggregate_lock:
                if not ok:
                    errors.append(reason)
                remaining -= 1
                done = remaining == 0
            if done:
                complete(not errors, b"; ".join(errors))

        for action in actions:
            self._action(action, finished)

    @staticmethod
    def _action_key(action):
        return action.operation_id

    def _action(self, action, complete):
        key = self._action_key(action)
        try:
            connection = self._provider(action.provider_uuid)
        except ValueError as exc:
            subsystem = self.server.find_subsystem(s_uuid=action.provider_uuid)
            disconnected = None if subsystem is None else subsystem.get_client()
            if disconnected is not None:
                self.disconnect(disconnected.get_connection_id())
            complete(False, self._reason(exc))
            return
        with self._lock:
            existing = self._pending.get(key)
            if existing is not None:
                existing.callbacks.append(complete)
                return
            self._pending[key] = _PendingAction(action, connection.get_connection_id(), self.clock() + self.action_timeout, [complete])
        packet = bytes([TRANSACT_RRESOURCE]) + segment_bytes.encode([
            action.kind, action.provider_uuid.bytes, action.encode(), b"",
        ])

        def returned(handle):
            state = handle.get_state()
            if state in (TransactionManager.OutgoingTransactionHandle.STATE_PENDING, TransactionManager.OutgoingTransactionHandle.STATE_ACK):
                return
            data = handle.get_result() if state == TransactionManager.OutgoingTransactionHandle.STATE_RET else None
            self._finish_action(key, bool(data is not None and len(data) >= 1 and data[0] == TRANSOP_STATE_OK), data[1:] if data else b"Provider lifecycle request failed.")

        connection.get_transactions().send_transaction(packet).then(returned)

    def _finish_action(self, key, ok, reason):
        with self._lock:
            pending = self._pending.pop(key, None)
        if pending is None:
            return
        if not isinstance(reason, bytes) or len(reason) > 16384:
            ok, reason = False, b"Provider returned an invalid lifecycle response."
        if ok and self.clock() >= pending.deadline:
            ok, reason = False, b"Provider lifecycle acknowledgement arrived after its deadline."
        action = pending.action
        try:
            args = (action.provider_uuid, pending.connection_id, action.resource_name, action.provider_epoch)
            if action.kind == b"recover":
                result = self.registry.ack_recovery(*args, ok=ok, reason=reason, operation_id=action.operation_id)
            elif action.kind == b"acquire":
                result = self.registry.ack_acquire(*args, action.claim_id, ok=ok, reason=reason)
            elif action.kind == b"release":
                result = self.registry.ack_release(*args, action.claim_id, ok=ok, reason=reason)
            else:
                raise ValueError("Unknown provider lifecycle action.")
            if result.actions:
                self._run_actions(result.actions, lambda _ok, _reason: None)
        except (ValueError, ResourceError) as exc:
            ok, reason = False, self._reason(exc)
        self._publish_statuses()
        if action.claim_id is not None:
            self._flush_claim_waiters(action.claim_id)
        for callback in pending.callbacks:
            callback(ok, reason)

    def _command(self, connection_id, requester, provider, op, endpoint, context, value, transaction):
        connection = self._provider(provider)
        payload = segment_bytes.encode([
            op, provider.bytes, context.encode(), segment_bytes.encode([endpoint, value]),
        ])
        decode_segments(payload)  # Apply the receiver's record limit before dispatch bookkeeping.
        packet = bytes([TRANSACT_RRESOURCE]) + payload
        with self._lock:
            if context.operation_id in self._seen_operations:
                raise ValueError("Duplicate protected operation ID.")
            self._seen_operations.add(context.operation_id)
            self._commands[context.operation_id] = _Command(
                requester, connection_id, provider, connection.get_connection_id(), context, transaction,
            )
        def returned(handle):
            state = handle.get_state()
            if state in (TransactionManager.OutgoingTransactionHandle.STATE_PENDING, TransactionManager.OutgoingTransactionHandle.STATE_ACK):
                return
            with self._lock:
                command = self._commands.pop(context.operation_id, None)
            if command is None:
                return
            data = handle.get_result() if state == TransactionManager.OutgoingTransactionHandle.STATE_RET else None
            if data is None or len(data) < 1:
                self._reply(transaction, False, b"Provider operation failed.")
            else:
                if data[0] == TRANSOP_STATE_OK:
                    try:
                        self.registry.authorize(
                            requester, connection_id, provider, context.kind, context.endpoint,
                            tuple(claim.claim_id for claim in context.claims), context.server_epoch,
                            operation_id=context.operation_id,
                        )
                    except (ValueError, ResourceError) as exc:
                        self._reply(transaction, False, self._reason(exc))
                        return
                transaction.ret(data)

        connection.get_transactions().send_transaction(packet).then(returned)

    def _feedback(self, connection_id, provider_uuid, operation_id, reason):
        if not isinstance(reason, bytes) or len(reason) > 16384:
            raise ValueError("Resource feedback must contain at most 16384 bytes.")
        with self._lock:
            command = self._commands.get(operation_id)
        if command is None:
            raise ValueError("Operation is no longer active.")
        if command.provider_uuid != provider_uuid or command.provider_connection_id != connection_id:
            raise ValueError("Operation belongs to another provider or connection.")
        # Progress describes outstanding work, including cancellation/drain. It
        # does not renew claims or extend a cancellation/recovery deadline.
        self.server.send_resource_feedback(
            command.requester_uuid, command.connection_id, operation_id, reason,
        )

    def _cancel(self, connection_id, requester, operation_id, reason, transaction):
        with self._lock:
            command = self._commands.get(operation_id)
        if command is None:
            raise ValueError("Operation is no longer active.")
        if command.connection_id != connection_id or command.requester_uuid != requester:
            raise ValueError("Operation belongs to another connection.")
        connection = self._provider(command.provider_uuid)
        payload = segment_bytes.encode([
            b"cancel", command.provider_uuid.bytes, command.context.encode(), reason,
        ])
        decode_segments(payload)
        packet = bytes([TRANSACT_RRESOURCE]) + payload
        cancellation_id = uuid.uuid4()
        with self._lock:
            self._cancellations[cancellation_id] = _Cancellation(
                connection.get_connection_id(), connection_id, transaction,
                self.clock() + self.action_timeout,
            )
        def returned(handle):
            state = handle.get_state()
            if state in (TransactionManager.OutgoingTransactionHandle.STATE_PENDING, TransactionManager.OutgoingTransactionHandle.STATE_ACK):
                return
            result = handle.get_result() if state == TransactionManager.OutgoingTransactionHandle.STATE_RET else None
            self._finish_cancellation(cancellation_id, result)

        connection.get_transactions().send_transaction(packet).then(returned)

    def _finish_cancellation(self, cancellation_id, result=None, reason=b"Provider cancellation failed."):
        with self._lock:
            cancellation = self._cancellations.pop(cancellation_id, None)
        if cancellation is None:
            return
        if self.clock() >= cancellation.deadline:
            result = None
            reason = b"Cancellation acknowledgement timed out; operation outcome is unconfirmed."
        if not isinstance(result, bytes) or not result or result[0] not in (TRANSOP_STATE_OK, TRANSOP_STATE_REJ):
            self._reply(cancellation.transaction, False, reason)
        else:
            cancellation.transaction.ret(result)

    def disconnect(self, connection_id):
        result = self.registry.disconnect(connection_id)
        self._publish_statuses()
        self._flush_claim_waiters()
        self._run_actions(result.actions, lambda _ok, _reason: None)
        with self._lock:
            actions = [key for key, pending in self._pending.items() if pending.connection_id == connection_id]
            cancellations = [key for key, pending in self._cancellations.items()
                             if connection_id in (pending.provider_connection_id, pending.requester_connection_id)]
            commands = []
        for key in cancellations:
            self._finish_cancellation(key, reason=b"Connection was lost before cancellation was confirmed.")
        for key in actions:
            self._finish_action(key, False, b"Provider disconnected during lifecycle operation.")
        # Provider disconnects invalidate operations even when their requester survives.
        with self._lock:
            for key, command in tuple(self._commands.items()):
                if command.provider_connection_id == connection_id:
                    self._commands.pop(key, None)
                    commands.append((key, command))
        for _, command in commands:
            self._reply(command.transaction, False, b"Provider disconnected during operation.")

    def tick(self):
        if self._closed:
            return
        with self._lock:
            expired = [key for key, pending in self._pending.items() if self.clock() >= pending.deadline]
            cancelled = [key for key, pending in self._cancellations.items() if self.clock() >= pending.deadline]
        for key in cancelled:
            self._finish_cancellation(key)
        for key in expired:
            self._finish_action(key, False, b"Provider lifecycle acknowledgement timed out; recovery is required.")
        result = self.registry.tick()
        self._publish_statuses()
        self._flush_claim_waiters()
        self._run_actions(result.actions, lambda _ok, _reason: None)

    def close(self):
        self._closed = True
        with self._lock:
            keys = tuple(self._pending)
            cancellations = tuple(self._cancellations)
        for key in cancellations:
            self._finish_cancellation(key, reason=b"DDS server closed before cancellation was confirmed.")
        for key in keys:
            self._finish_action(key, False, b"DDS server closed.")
        with self._lock:
            commands = tuple(self._commands.values())
            self._commands.clear()
            waiters = [transaction for values in self._claim_waiters.values() for _, transaction in values]
            self._claim_waiters.clear()
        for command in commands:
            self._reply(command.transaction, False, b"DDS server closed.")
        for transaction in waiters:
            self._reply(transaction, False, b"DDS server closed.")
