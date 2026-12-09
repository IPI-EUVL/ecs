"""Client handles for the optional DDS resource protocol.

The wire models are in resources.py. These handles retain local operation state;
the server, rather than a client-side flag, decides who holds a resource.
"""
from __future__ import annotations

import threading
import time
import uuid
from dataclasses import replace

import mt_events
import segment_bytes

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds import resources
from ipi_ecs.dds.magics import (
    TRANSOP_STATE_OK, TRANSOP_STATE_REJ, OP_OK,
    EVENT_PENDING, EVENT_IN_PROGRESS, EVENT_OK, EVENT_REJ,
)


def _reason(value):
    return value if isinstance(value, bytes) else str(value).encode("utf-8")


class _ResourceOperation:
    def __init__(self, operation_id=None):
        self.__uuid = operation_id or uuid.uuid4()
        self.__state = "pending"
        self.__reason = b""
        self.__result = None
        self.__completion = Completion()
        self.__data = mt_events.Event()
        self.__cancel = None
        self.__lock = threading.Lock()
        self.__t_initiated = time.time()
        self.__last_update = self.__t_initiated
        self.__feedback_revision = 0
        self.__feedback_handler = None

    def get_uuid(self):
        return self.__uuid

    def get_state(self):
        return self.__state

    def get_reason(self):
        return self.__reason

    def get_result(self):
        return self.__result

    def get_time_initiated(self):
        return self.__t_initiated

    def get_last_update(self):
        return self.__last_update

    def is_in_progress(self):
        return self.__state == "pending"

    def after(self):
        return self.__completion.get_handle()

    def on_data(self):
        return self.__data

    def _set_cancel(self, callback):
        self.__cancel = callback

    def _set_feedback_handler(self, callback):
        with self.__lock:
            self.__feedback_handler = callback
            latest = ((self.__reason, self.__last_update, self.__feedback_revision)
                      if self.__state == "pending" and self.__feedback_revision else None)
        if latest is not None:
            callback(*latest)

    def _feedback(self, reason):
        with self.__lock:
            if self.__state != "pending":
                return
            self.__reason = _reason(reason)
            self.__last_update = time.time()
            self.__feedback_revision += 1
            latest = self.__reason, self.__last_update, self.__feedback_revision
            callback = self.__feedback_handler
        if callback is not None:
            callback(*latest)
        self.__data.call()

    def cancel(self, reason=b"Cancelled"):
        if self.__cancel is None:
            raise ValueError("This operation does not support cancellation.")
        return self.__cancel(_reason(reason))

    def _ret(self, value=None):
        with self.__lock:
            if self.__state != "pending":
                return
            self.__state = "complete"
            self.__result = value
            self.__reason = b""
            self.__last_update = time.time()
        self.__data.call()
        self.__completion.call(value)

    def _fail(self, state=TRANSOP_STATE_REJ, reason=b"Resource operation failed"):
        with self.__lock:
            if self.__state != "pending":
                return
            self.__state = "failed"
            self.__reason = _reason(reason)
            self.__last_update = time.time()
        self.__data.call()
        self.__completion.throw(state=state, reason=self.__reason)


class _ResourceClaim(_ResourceOperation):
    def __init__(self, owner, provider_uuid, name, mode, purpose, binding):
        super().__init__()
        self.__owner = owner
        self.__provider = provider_uuid
        self.__name = name
        self.__mode = mode
        self.__purpose = purpose
        self.__binding = binding
        self.__info = None
        self.__claim_state = b"acquiring"
        self.__release = None
        self.__cancel_reason = None
        self.__lost = False
        self.__claim_lock = threading.RLock()
        self._set_cancel(self.__cancel_claim)

    def get_request_uuid(self):
        return super().get_uuid()

    def get_uuid(self):
        return None if self.__info is None else self.__info.get_uuid()

    def get_state(self):
        return self.__claim_state

    def get_info(self):
        return self.__info

    def get_resource(self):
        return self.__provider, self.__name

    def get_mode(self):
        return self.__mode

    def get_owner(self):
        return self.__owner.get_uuid()

    def _update(self, info):
        with self.__claim_lock:
            if self.__lost or self.__claim_state == b"released":
                return
            if self.__release is not None and info.get_state() in (b"acquiring", b"active"):
                return
            self.__info = info
            self.__claim_state = info.get_state()
        self.on_data().call()

    def _acquired(self, encoded):
        self._update(resources.ResourceClaimInfo.decode(encoded))
        self._ret(self)
        if self.__cancel_reason is not None:
            self.release(self.__cancel_reason)

    def _fail(self, state=TRANSOP_STATE_REJ, reason=b"Claim failed"):
        with self.__claim_lock:
            if not self.__lost:
                self.__claim_state = b"unconfirmed" if self.__info is not None else b"rejected"
        super()._fail(state, reason)
        self.on_data().call()

    def _lost(self):
        with self.__claim_lock:
            self.__lost = True
            self.__claim_state = b"invalid"
        super()._fail(reason=b"DDS connection lost; the claim cannot be reused.")
        self.on_data().call()

    def is_active(self):
        with self.__claim_lock:
            return (self.__claim_state == b"active" and self.__release is None
                    and self.__cancel_reason is None and self.__owner.is_ready())

    def renew(self):
        if not self.is_active():
            raise ValueError("Only an active claim can be renewed.")
        result = Completion()

        def renewed(data):
            self._update(resources.ResourceClaimInfo.decode(data))
            result.call(self)

        self.__owner.request(b"renew", self.get_uuid().bytes).then(renewed).catch(result.throw)
        return result.get_handle()

    def refresh(self):
        if self.get_uuid() is None:
            raise ValueError("The claim has not been admitted yet.")
        result = Completion()

        def updated(data):
            self._update(resources.ResourceClaimInfo.decode(data))
            result.call(self)

        self.__owner.request(b"claim_status", self.get_uuid().bytes).then(updated).catch(result.throw)
        return result.get_handle()

    def release(self, reason=b"Released"):
        with self.__claim_lock:
            if self.__release is not None:
                return self.__release
            if self.get_uuid() is None:
                return self.__cancel_claim(_reason(reason))
            operation = self.__release = _ResourceOperation()
            if not self.__lost:
                self.__claim_state = b"releasing"
        self.on_data().call()

        def released(data):
            self._update(resources.ResourceClaimInfo.decode(data))
            operation._ret(self)

        def failed(state=TRANSOP_STATE_REJ, reason=b"Release unconfirmed"):
            with self.__claim_lock:
                if not self.__lost:
                    self.__claim_state = b"cleanup_failed"
            self.on_data().call()
            operation._fail(state, reason)

        self.__owner.request(
            b"release", self.get_uuid().bytes, operation.get_uuid().bytes, _reason(reason)
        ).then(released).catch(failed)
        return operation

    def __cancel_claim(self, reason):
        if self.get_uuid() is not None:
            return self.release(reason)
        self.__cancel_reason = reason
        operation = _ResourceOperation()

        def acquired(_claim):
            self.release(reason).after().then(operation._ret).catch(operation._fail)

        self.after().then(acquired).catch(operation._fail)
        return operation


class _RemoteResource:
    def __init__(self, owner, provider_uuid, descriptor):
        self.__owner = owner
        self.__provider = provider_uuid
        self.__descriptor = descriptor
        self.__status = None
        self.__data = mt_events.Event()

    def get_descriptor(self):
        return self.__descriptor

    def get_name(self):
        return self.__descriptor.get_name()

    def on_data(self):
        return self.__data

    def get_last_status(self):
        return self.__status

    def get_status(self):
        result = Completion()

        def received(data):
            self._observe(resources.ResourceStatus.decode(data))
            result.call(self.__status)

        self.__owner.request(b"status", self.__provider.bytes, self.get_name()).then(received).catch(result.throw)
        return result.get_handle()

    def _observe(self, status):
        previous = self.__status
        if (previous is not None and previous.get_server_epoch() == status.get_server_epoch()
                and previous.get_provider_epoch() == status.get_provider_epoch()
                and previous.get_revision() >= status.get_revision()):
            return
        self.__status = status
        self.__data.call()

    def claim(self, mode=b"exclusive", purpose="", binding=b""):
        if not isinstance(mode, bytes) or not isinstance(binding, bytes):
            raise TypeError("Resource mode and binding must be bytes.")
        claim = _ResourceClaim(self.__owner, self.__provider, self.get_name(), mode, purpose, binding)
        self.__owner.claims.append(claim)
        self.__owner.request(
            b"claim", self.__provider.bytes, self.get_name(), mode,
            claim.get_request_uuid().bytes, purpose.encode("utf-8"), binding,
        ).then(claim._acquired).catch(claim._fail)
        return claim


class _ProtectedEvent:
    """The ordinary per-target event handle surface over protected requests."""
    def __init__(self, owner, name, targets, value, return_type, claims):
        if not targets or len(set(targets)) != len(targets):
            raise ValueError("Protected events require explicit, unique targets.")
        self.__uuid = uuid.uuid4()
        self.__name = name
        self.__completion = Completion()
        self.__data = mt_events.Event()
        self.__results = {target: (EVENT_PENDING, None) for target in targets}
        self.__operations = {}
        self.__progress_revisions = {target: 0 for target in targets}
        self.__lock = threading.RLock()
        self.__t_initiated = time.time()
        self.__last_update = (self.__t_initiated, None)

        def finished(target, state, result):
            with self.__lock:
                self.__results[target] = (state, result)
                self.__last_update = (time.time(), target)
                done = all(s in (EVENT_OK, EVENT_REJ) for s, _ in self.__results.values())
                failed = any(s == EVENT_REJ for s, _ in self.__results.values())
            self.__data.call()
            if done:
                if failed:
                    self.__completion.throw(state=EVENT_REJ, reason=self.get_reason())
                else:
                    self.__completion.call(self)

        def progressed(reason, observed_at, revision, target):
            with self.__lock:
                if (self.__results[target][0] not in (EVENT_PENDING, EVENT_IN_PROGRESS)
                        or revision <= self.__progress_revisions[target]):
                    return
                self.__progress_revisions[target] = revision
                self.__results[target] = (EVENT_IN_PROGRESS, reason)
                self.__last_update = (max(self.__last_update[0], observed_at), target)
            self.__data.call()

        claims = tuple(claims)
        if any(not claim.is_active() or claim.get_owner() != owner.get_uuid()
               or claim.get_resource()[0] not in targets for claim in claims):
            for target in targets:
                finished(target, EVENT_REJ, b"An event requires active claims belonging to its subsystem and targets.")
            return

        for target in targets:
            target_claims = [claim for claim in claims if claim.get_resource()[0] == target]
            operation = owner.command(b"event", target, name, value, target_claims)
            self.__operations[target] = operation
            operation._set_feedback_handler(
                lambda reason, observed_at, revision, target=target:
                    progressed(reason, observed_at, revision, target)
            )

            def returned(data, target=target):
                try:
                    finished(target, EVENT_OK, return_type.parse(data))
                except Exception as exc:
                    finished(target, EVENT_REJ, _reason(exc))

            operation.after().then(returned).catch(
                lambda state=TRANSOP_STATE_REJ, reason=b"Event failed", target=target:
                    finished(target, EVENT_REJ, reason)
            )

    def get_uuid(self): return self.__uuid
    def get_name(self): return self.__name
    def after(self): return self.__completion.get_handle()
    def on_data(self): return self.__data
    def get_result(self, target): return self.__results.get(target, (None, None))[1]
    def get_state(self, target): return self.__results.get(target, (None, None))[0]
    def get_states(self): return self.__results.copy()
    def get_time_initiated(self): return self.__t_initiated
    def get_last_update(self): return self.__last_update
    def abort(self): return self.cancel()
    def is_in_progress(self): return any(state in (EVENT_PENDING, EVENT_IN_PROGRESS) for state, _ in self.__results.values())
    def get_event_state(self):
        if self.is_in_progress(): return EVENT_IN_PROGRESS
        return EVENT_REJ if any(state == EVENT_REJ for state, _ in self.__results.values()) else EVENT_OK
    def get_reason(self):
        return b"; ".join(_reason(reason) for state, reason in self.__results.values() if state == EVENT_REJ)
    def cancel(self, reason=b"Cancelled"):
        result = Completion()
        remaining = [op for op in self.__operations.values() if op.is_in_progress()]
        if not remaining:
            result.call(self)
            return result.get_handle()
        count = len(remaining)
        def acknowledged(_data):
            nonlocal count
            with self.__lock:
                count -= 1
                done = count == 0
            if done:
                # The cancellation request being acknowledged is not execution
                # completion. The original operations must also finish.
                self.after().then(lambda _event: result.call(self)).catch(result.throw)
        for operation in remaining:
            operation.cancel(reason).then(acknowledged).catch(result.throw)
        return result.get_handle()


class _CommandContext:
    """Per-request cancellation and drain tracking, retained by queued work."""
    def __init__(self, owner, wire):
        self.__owner = owner
        self.__wire = wire
        self.__cancelled = False
        self.__finished = False
        self.__started = False
        self.__cancel_event = mt_events.Event()

    def get_requester(self):
        return self.__wire.get_requester_uuid()

    def get_uuid(self):
        return self.__wire.get_operation_id()

    def get_claim_ids(self):
        return self.__wire.get_claim_ids()

    def get_wire(self):
        return self.__wire

    def on_cancelled(self):
        return self.__cancel_event

    def is_cancelled(self):
        with self.__owner.lock:
            return self.__cancelled or not self.__owner.is_ready()

    def check_active(self):
        with self.__owner.lock:
            if self.__cancelled or self.__finished or not self.__owner.context_active(self.__wire):
                raise RuntimeError("Resource command is cancelled or its claim is no longer active.")

    def begin(self):
        with self.__owner.lock:
            self.check_active()
            if self.__started:
                raise RuntimeError("Resource command has already begun.")
            self.__started = True

    def _cancel(self):
        with self.__owner.lock:
            self.__cancelled = True
        self.__cancel_event.call()

    def finish(self):
        with self.__owner.lock:
            self.__finished = True
        self.__owner.command_finished(self)


class _IncomingResourceHandle:
    def __init__(self, owner, transaction, context=None, on_success=None, on_finished=None):
        self.__owner = owner
        self.__transaction = transaction
        self.__context = context
        self.__on_success = on_success
        self.__on_finished = on_finished
        self.__finished = False
        self.__lock = threading.Lock()

    def get_context(self):
        return self.__context

    def ret(self, value=OP_OK):
        self.__complete(True, value)

    def fail(self, reason):
        self.__complete(False, _reason(reason))

    def feedback(self, reason):
        with self.__lock:
            if self.__finished:
                return
        if self.__context is None:
            # Lifecycle acknowledgments remain distinct from command progress.
            self.__transaction.ack()
            return
        reason = _reason(reason)
        resources._bytes(reason, "feedback", maximum=16384)
        return self.__owner.request(b"feedback", self.__context.get_uuid().bytes, reason)

    def __complete(self, ok, value):
        if not isinstance(value, bytes):
            ok, value = False, b"Resource handlers must return encoded bytes."
        with self.__lock:
            if self.__finished:
                return
            self.__finished = True
        if self.__context is not None:
            self.__context.finish()
        if ok and self.__on_success is not None:
            try:
                self.__on_success()
            except Exception as exc:
                ok, value = False, _reason(exc)
        if self.__on_finished is not None:
            self.__on_finished()
        self.__transaction.ret(bytes([TRANSOP_STATE_OK if ok else TRANSOP_STATE_REJ]) + value)


class _Resource:
    def __init__(self, owner, name, policy=None):
        self.__owner = owner
        self.__name = name
        self.__policy = policy or resources.ExclusiveResourcePolicy()
        self.__callbacks = {}
        self.__data = mt_events.Event()
        self.__status = None

    def get_name(self):
        return self.__name

    def get_descriptor(self):
        return resources.ResourceDescriptor(self.__name, self.__policy)

    def set_policy(self, policy):
        if self.__owner.registered:
            raise ValueError("Declare resource policies before registering resources.")
        self.__policy = policy
        return self

    def on_claim(self, callback):
        self.__callbacks[b"acquire"] = callback
        return self

    def on_release(self, callback):
        self.__callbacks[b"release"] = callback
        return self

    def on_recover(self, callback):
        self.__callbacks[b"recover"] = callback
        return self

    def on_data(self):
        return self.__data

    def get_last_status(self):
        return self.__status

    def _observe(self, status):
        self.__status = status
        self.__data.call()

    def get_status(self):
        result = Completion()
        self.__owner.request(b"status", self.__owner.get_uuid().bytes, self.__name).then(
            lambda data: result.call(resources.ResourceStatus.decode(data))
        ).catch(result.throw)
        return result.get_handle()

    def recover(self):
        return self.__owner.request(b"recover", self.__name)

    def set_unavailable(self, reason):
        return self.__owner.request(b"unavailable", self.__name, _reason(reason))

    def _call(self, kind, action, handle):
        callback = self.__callbacks.get(kind)
        self.__data.call()
        if callback is None:
            handle.ret()
        elif kind == b"acquire":
            claim = action.get_claim()
            callback(claim.get_requester_uuid(), claim, handle)
        elif kind == b"release":
            callback(action.get_claim(), action.get_reason(), handle)
        else:
            callback(action, handle)


class _SubsystemResources:
    def __init__(self, subsystem):
        self.__subsystem = subsystem
        self.__client = subsystem.get_client()
        self.lock = threading.RLock()
        self.local = {}
        self.claims = []
        self.registered = False
        self.__epoch = None
        self.__connection_id = None
        self.__generation = 0
        self.__provider_epochs = {}
        self.__active_claims = {}
        self.__revoked_claims = set()
        self.__contexts = {}
        self.__operations = {}
        self.__drains = []
        self.__lifecycle_work = {}
        self.__lifecycle_waiters = []
        self.__pending = set()
        self.__last_authority_reply = time.monotonic()
        self.__watchdog_tripped = False
        self.__remote = {}
        self.__observed = {}
        self.__stop = threading.Event()
        self.__client.add_connection_epoch_listener(self.__connection_changed, replay_current=False)
        threading.Thread(target=self.__maintain, name="DDS resource liveness", daemon=True).start()

    def close(self):
        self.__stop.set()

    def __maintain(self):
        # Renewal keeps authority bounded by a live connection. Providers also
        # query status so an unresponsive authority cannot authorize cached work
        # indefinitely. A watchdog trip requires explicit registration/recovery.
        while not self.__stop.wait(5.0):
            self.__maintain_once()

    def __maintain_once(self):
        if not self.is_ready():
            return
        if time.monotonic() - self.__last_authority_reply > 20.0:
            self.__watchdog_tripped = True
            self.__connection_changed(type("Lost", (), {"ready": False})())
            return
        requested = False
        for claim in tuple(self.claims):
            if claim.is_active():
                try:
                    claim.renew().catch(lambda state, reason, c=claim: c._lost())
                    requested = True
                except Exception:
                    claim._lost()
        for name in tuple(self.local):
            if self.registered:
                self.request(b"status", self.get_uuid().bytes, name)
                requested = True
        if not requested:
            # Requester-only clients remain connected between activities, with
            # no claims to renew or local resource status to query. Probe the
            # authority rather than treating that deliberate silence as loss.
            # Only a reply refreshes liveness; a real timeout remains latched.
            self.request(b"capabilities")

    def get_uuid(self):
        return self.__subsystem.get_uuid()

    def is_ready(self):
        return self.__client.is_ready() and self.__epoch is not None and not self.__watchdog_tripped

    def __connection_changed(self, event):
        if event.ready:
            if self.registered:
                self.register()
            return
        with self.lock:
            self.__generation += 1
            self.__epoch = None
            self.__connection_id = None
            installed = tuple(self.__active_claims.values())
            self.__active_claims.clear()
            contexts = tuple(self.__contexts.values())
            operations = tuple(self.__operations.values())
            self.__operations.clear()
            pending = tuple(self.__pending)
        for context in contexts:
            context._cancel()
        for claim in self.claims:
            claim._lost()
        for operation in operations:
            operation._fail(reason=b"DDS connection lost; operation outcome is unconfirmed.")
        for completion in pending:
            completion.throw(state=TRANSOP_STATE_REJ, reason=b"DDS connection lost; operation outcome is unconfirmed.")
        # Local cleanup is still required if the authority cannot deliver a
        # release message. Reconciliation on reconnect remains a separate gate.
        class DisconnectedTransaction:
            def ack(self): pass
            def ret(self, _data): pass
        for info in installed:
            resource = self.local.get(info.get_resource_name())
            if resource is not None:
                info = replace(info, state=resources.CLAIM_RELEASING, reason=b"DDS connection lost.")
                action = resources.ResourceAction(b"release", self.get_uuid(), info.get_provider_epoch(),
                                                  info.get_resource_name(), info, b"DDS connection lost.")
                try:
                    self.__call_lifecycle(resource, action, DisconnectedTransaction())
                except Exception as exc:
                    self.__subsystem.log(f"Resource disconnect cleanup failed: {exc}", level="ERROR")

    def request(self, op, *fields):
        result = Completion()
        with self.lock:
            generation = self.__generation
            self.__pending.add(result)

        def failed(state=TRANSOP_STATE_REJ, reason=b"Resource protocol failed"):
            with self.lock:
                self.__pending.discard(result)
            result.throw(state=state, reason=reason)

        def done(data):
            with self.lock:
                self.__pending.discard(result)
            if generation != self.__generation:
                failed(reason=b"Response belongs to an old DDS connection.")
                return
            self.__last_authority_reply = time.monotonic()
            result.call(data)

        def send(_data=None):
            try:
                if generation != self.__generation:
                    failed(reason=b"DDS connection changed before request dispatch.")
                    return
                envelope = fields if op == b"capabilities" else (self.__epoch.bytes, self.__connection_id.bytes, *fields)
                self.__client.resource_request(self.get_uuid(), op, envelope).then(done).catch(failed)
            except Exception as exc:
                failed(reason=_reason(exc))

        if self.__epoch is None and op != b"capabilities":
            def negotiated(data):
                try:
                    version, epoch, connection_id = resources.decode_segments(data, 3)
                    if version != b"1":
                        raise ValueError("Unsupported DDS resource protocol.")
                    with self.lock:
                        if generation != self.__generation:
                            raise ValueError("DDS connection changed during negotiation.")
                        self.__epoch = uuid.UUID(bytes=epoch)
                        self.__connection_id = uuid.UUID(bytes=connection_id)
                    send()
                except Exception as exc:
                    failed(reason=_reason(exc))
            self.request(b"capabilities").then(negotiated).catch(failed)
        else:
            send()
        return result.get_handle()

    def add(self, name, policy=None):
        if self.registered:
            raise ValueError("Declare resources before registering their manifest.")
        if name in self.local:
            raise ValueError("Resource is already declared.")
        resource = _Resource(self, name, policy)
        resource.get_descriptor()  # Validate immediately.
        self.local[name] = resource
        return resource

    def register(self):
        self.registered = True
        tripped = self.__watchdog_tripped
        self.__watchdog_tripped = False
        descriptors = segment_bytes.encode([item.get_descriptor().encode() for item in self.local.values()])
        requirements = self.__subsystem.get_resource_requirements()
        encoded = segment_bytes.encode([
            segment_bytes.encode([kind, name, segment_bytes.encode([r.encode() for r in rules])])
            for (kind, name), rules in requirements.items() if rules
        ])
        if not tripped or not self.local:
            return self.request(b"register", descriptors, encoded)
        # If transport stayed up while authority stopped responding, the server
        # may still remember our old grants. Quarantine them before reconciling.
        result = Completion()
        names = iter(tuple(self.local))
        def next_resource(*_args, **_kwargs):
            name = next(names, None)
            if name is None:
                self.request(b"register", descriptors, encoded).then(result.call).catch(result.throw)
            else:
                def reconcile(_data):
                    self.request(b"recover", name).then(next_resource).catch(result.throw)
                self.request(b"unavailable", name, b"Local authority watchdog expired.").then(reconcile).catch(result.throw)
        next_resource()
        return result.get_handle()

    def get(self, provider_uuid, name):
        result = Completion()

        def received(data):
            status = resources.ResourceStatus.decode(data)
            remote = self.add_remote(provider_uuid, status.get_descriptor())
            remote._observe(status)
            result.call(remote)

        self.request(b"status", provider_uuid.bytes, name).then(received).catch(result.throw)
        return result.get_handle()

    def add_remote(self, provider_uuid, descriptor):
        remote = _RemoteResource(self, provider_uuid, descriptor)
        with self.lock:
            self.__remote.setdefault((provider_uuid, descriptor.get_name()), []).append(remote)
        return remote

    def describe(self, provider_uuid):
        result = Completion()
        self.request(b"describe", provider_uuid.bytes).then(
            lambda data: result.call(tuple(resources.ResourceDescriptor.decode(item) for item in segment_bytes.decode(data)))
        ).catch(result.throw)
        return result.get_handle()

    def observe(self, status):
        key = status.get_provider_uuid(), status.get_name()
        with self.lock:
            if self.__epoch is not None and status.get_server_epoch() != self.__epoch:
                return
            previous = self.__observed.get(key)
            if (previous is not None and previous.get_server_epoch() == status.get_server_epoch()
                    and previous.get_provider_epoch() == status.get_provider_epoch()
                    and previous.get_revision() >= status.get_revision()):
                return
            self.__observed[key] = status
            remotes = tuple(self.__remote.get(key, ()))
        for remote in remotes:
            remote._observe(status)
        for claim in tuple(self.claims):
            if claim.get_resource() == key and claim.get_uuid() is not None:
                for info in status.get_claims():
                    if info.get_uuid() == claim.get_uuid():
                        claim._update(info)
                        break
        if key[0] == self.get_uuid() and key[1] in self.local:
            self.local[key[1]]._observe(status)

    def command(self, kind, provider_uuid, endpoint, value, claims):
        operation = _ResourceOperation()
        claim_ids = []
        for claim in claims:
            if not claim.is_active() or claim.get_owner() != self.get_uuid():
                operation._fail(reason=b"A command requires active claims belonging to its subsystem.")
                return operation
            claim_ids.append(claim.get_uuid().bytes)
        with self.lock:
            epoch = self.__epoch
            if epoch is not None:
                self.__operations[operation.get_uuid()] = operation
        if epoch is None:
            operation._fail(reason=b"Resource protocol is not ready.")
            return operation

        def finished(data):
            with self.lock:
                self.__operations.pop(operation.get_uuid(), None)
            operation._ret(data)

        def failed(state=TRANSOP_STATE_REJ, reason=b"Resource command failed"):
            with self.lock:
                self.__operations.pop(operation.get_uuid(), None)
            operation._fail(state, reason)

        operation._set_cancel(lambda reason: self.request(b"cancel", operation.get_uuid().bytes, reason))
        self.request(
            kind, provider_uuid.bytes, endpoint, segment_bytes.encode(claim_ids),
            epoch.bytes, operation.get_uuid().bytes, value,
        ).then(finished).catch(failed)
        return operation

    def feedback(self, operation_id, reason):
        resources._bytes(reason, "feedback", maximum=16384)
        with self.lock:
            operation = self.__operations.get(operation_id)
        if operation is not None:
            operation._feedback(reason)

    def context_active(self, wire):
        def same_grant(info):
            installed = self.__active_claims.get(info.get_uuid())
            return installed is not None and all((
                installed.get_server_epoch() == info.get_server_epoch(),
                installed.get_provider_epoch() == info.get_provider_epoch(),
                installed.get_resource() == info.get_resource(),
                installed.get_requester_uuid() == info.get_requester_uuid(),
                installed.get_connection_id() == info.get_connection_id(),
                installed.get_mode() == info.get_mode(),
                installed.get_binding() == info.get_binding(),
                installed.get_request_id() == info.get_request_id(),
            ))
        return (
            self.is_ready()
            and wire.get_server_epoch() == self.__epoch
            and all(same_grant(info) for info in wire.get_claims())
        )

    def command_finished(self, context):
        with self.lock:
            self.__contexts.pop(context.get_uuid(), None)
            ready = []
            waiting = []
            for predicate, callback in self.__drains:
                if any(predicate(c) for c in self.__contexts.values()):
                    waiting.append((predicate, callback))
                else:
                    ready.append(callback)
            self.__drains = waiting
        for callback in ready:
            callback()

    def incoming(self, transaction, kind, encoded_context, value):
        handle = None
        try:
            if kind in (b"recover", b"acquire", b"release"):
                action = resources.ResourceAction.decode(encoded_context)
                self.__lifecycle(transaction, kind, action)
                return
            wire = resources.ResourceCommandContext.decode(encoded_context)
            if kind == b"cancel":
                with self.lock:
                    context = self.__contexts.get(wire.get_operation_id())
                if context is not None:
                    context._cancel()
                transaction.ret(bytes([TRANSOP_STATE_OK]))
                return
            expected_kind = {b"kv_set": b"kv_write", b"kv_get": b"kv_read", b"event": b"event"}.get(kind)
            if expected_kind != wire.get_kind() or wire.get_provider_uuid() != self.get_uuid():
                raise ValueError("Resource command kind or provider does not match its context.")
            context = _CommandContext(self, wire)
            with self.lock:
                context.check_active()
                self.__contexts[context.get_uuid()] = context
            handle = _IncomingResourceHandle(self, transaction, context)
            self.__subsystem.dispatch_resource_command(kind, wire, value, handle)
        except Exception as exc:
            if handle is not None:
                handle.fail(_reason(exc))
            else:
                transaction.ret(bytes([TRANSOP_STATE_REJ]) + _reason(exc))

    def __lifecycle(self, transaction, kind, action):
        if action.get_kind() != kind or action.get_provider_uuid() != self.get_uuid():
            raise ValueError("Resource action kind or provider does not match its envelope.")
        resource = self.local.get(action.get_resource_name())
        if resource is None:
            raise ValueError("Resource is not declared by this provider.")
        provider_epoch = action.get_provider_epoch()
        if action.get_server_epoch() != self.__epoch or not self.is_ready():
            raise ValueError("Resource action belongs to an old authority incarnation.")
        generation = self.__generation
        if kind == b"recover":
            with self.lock:
                self.__provider_epochs[action.get_resource_name()] = provider_epoch
                def belongs(context):
                    return any(c.get_resource_name() == action.get_resource_name() for c in context.get_wire().get_claims())
                for context in tuple(self.__contexts.values()):
                    if not belongs(context):
                        continue
                    context._cancel()
                for claim_id, info in tuple(self.__active_claims.items()):
                    if info.get_resource_name() == action.get_resource_name():
                        self.__revoked_claims.add(claim_id)
                        del self.__active_claims[claim_id]
            self.__call_lifecycle(resource, action, self.__drain_transaction(transaction, belongs))
            return
        if self.__provider_epochs.get(action.get_resource_name()) != provider_epoch:
            raise ValueError("Resource action belongs to an old provider incarnation.")
        claim = action.get_claim()
        claim_id = claim.get_uuid()
        if kind == b"acquire":
            def installed():
                with self.lock:
                    if generation != self.__generation or claim_id in self.__revoked_claims:
                        raise ValueError("Claim admission completed after revocation.")
                    # The action contains acquiring state; command contexts carry
                    # active state, so comparison uses the stable grant fields.
                    self.__active_claims[claim_id] = claim
            self.__call_lifecycle(resource, action, transaction, on_success=installed)
            return
        with self.lock:
            self.__active_claims.pop(claim_id, None)
            self.__revoked_claims.add(claim_id)
            contexts = [c for c in self.__contexts.values() if claim_id in c.get_claim_ids()]
        for context in contexts:
            context._cancel()

        self.__call_lifecycle(
            resource, action, self.__drain_transaction(transaction, lambda c: claim_id in c.get_claim_ids())
        )

    def __call_lifecycle(self, resource, action, transaction, on_success=None):
        # A deadline revokes authority, but cannot stop an application callback.
        # Reconcile only after older callbacks can no longer change the device.
        # Release also follows its own admission, so cleanup cannot be undone by
        # a delayed admission callback. Other shared holders remain independent.
        operation_id = action.get_operation_id()
        with self.lock:
            if operation_id in self.__lifecycle_work:
                raise ValueError("Resource lifecycle operation is already in progress.")
            predecessors = {
                identifier for identifier, previous in self.__lifecycle_work.items()
                if previous.get_resource_name() == action.get_resource_name()
                and (action.get_kind() == b"recover"
                     or (action.get_kind() == b"release" and previous.get_kind() in (b"acquire", b"release")
                         and previous.get_claim_id() == action.get_claim_id()))
            }
            self.__lifecycle_work[operation_id] = action

        def finished():
            with self.lock:
                self.__lifecycle_work.pop(operation_id, None)
                ready, waiting = [], []
                for dependencies, callback in self.__lifecycle_waiters:
                    if dependencies.intersection(self.__lifecycle_work):
                        waiting.append((dependencies, callback))
                    else:
                        ready.append(callback)
                self.__lifecycle_waiters = waiting
            for callback in ready:
                callback()

        handle = _IncomingResourceHandle(self, transaction, on_success=on_success, on_finished=finished)

        def invoke():
            try:
                resource._call(action.get_kind(), action, handle)
            except Exception as exc:
                handle.fail(_reason(exc))

        with self.lock:
            busy = bool(predecessors.intersection(self.__lifecycle_work))
            if busy:
                self.__lifecycle_waiters.append((predecessors, invoke))
        if not busy:
            invoke()

    def __drain_transaction(self, transaction, predicate):
        def finish(data):
            if data[0] != TRANSOP_STATE_OK:
                transaction.ret(data)
                return
            with self.lock:
                busy = any(predicate(c) for c in self.__contexts.values())
                if busy:
                    self.__drains.append((predicate, lambda: transaction.ret(data)))
            if not busy:
                transaction.ret(data)

        class DrainTransaction:
            def ack(self):
                transaction.ack()

            def ret(_self, data):
                finish(data)
        return DrainTransaction()
