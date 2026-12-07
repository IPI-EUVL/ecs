"""Provider/client lifecycle tests with deterministic transactions, no sockets."""

from dataclasses import replace
from types import SimpleNamespace
import uuid

import pytest
import segment_bytes

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.client import DDSClient, _EventHandler
from ipi_ecs.dds import resource_client
from ipi_ecs.dds.resource_client import _ProtectedEvent, _ResourceClaim, _ResourceOperation, _SubsystemResources
from ipi_ecs.dds.magics import EVENT_OK, EVENT_PENDING, EVENT_REJ
from ipi_ecs.dds.types import ByteTypeSpecifier
from ipi_ecs.dds.resources import (
    CLAIM_ACTIVE, CLAIM_RELEASING, ResourceAction, ResourceClaimInfo,
    ResourceCommandContext, ResourceDescriptor, ResourceRequirement, ResourceStatus,
    SharedExclusiveResourcePolicy,
)


class Transaction:
    def __init__(self):
        self.results = []
        self.acknowledgments = 0

    def ret(self, value):
        self.results.append(value)

    def ack(self):
        self.acknowledgments += 1


class FakeClient:
    def __init__(self):
        self.ready = True
        self.listener = None
        self.requests = []

    def is_ready(self):
        return self.ready

    def add_connection_epoch_listener(self, callback, *, replay_current=False):
        self.listener = callback

    def resource_request(self, requester, op, fields):
        completion = Completion()
        self.requests.append((requester, op, fields, completion))
        return completion.get_handle()

    def disconnect(self):
        self.ready = False
        self.listener(SimpleNamespace(ready=False))


class FakeSubsystem:
    # Exercise the actual endpoint dispatcher against fake DDS transport.
    dispatch_resource_command = DDSClient._RegisteredSubsystem.dispatch_resource_command
    get_resource_requirements = DDSClient._RegisteredSubsystem.get_resource_requirements

    def __init__(self, client):
        self.client = client
        self.identifier = uuid.uuid4()
        self._RegisteredSubsystem__event_handlers = {}
        self._RegisteredSubsystem__kv_providers = {}
        self.messages = []

    def get_client(self): return self.client
    def get_uuid(self): return self.identifier
    def check_resource_configuration(self): pass
    def invalidate(self): pass
    def log(self, message, **_kwargs): self.messages.append(message)


class Harness:
    def __init__(self):
        self.client = FakeClient()
        self.subsystem = FakeSubsystem(self.client)
        self.owner = _SubsystemResources(self.subsystem)
        # Stop the maintenance worker immediately; all liveness is steered here.
        self.owner.close()
        self.authority = uuid.uuid4()
        self.provider_epoch = uuid.uuid4()
        self.provider = self.subsystem.get_uuid()
        self.set_negotiated()
        self.resources = {}
        self.calls = []

    def set_negotiated(self):
        self.client.ready = True
        self.owner._SubsystemResources__epoch = self.authority
        self.owner._SubsystemResources__connection_id = uuid.uuid4()

    def add(self, name=b"control", endpoint=b"run"):
        local = self.owner.add(name, SharedExclusiveResourcePolicy())
        self.resources[name] = local
        handler = _EventHandler(self.subsystem, endpoint)
        handler.set_resources((ResourceRequirement(name, (b"exclusive", b"shared")),))
        handler.on_call(lambda requester, value, handle: self.calls.append((requester, value, handle)))
        self.subsystem._RegisteredSubsystem__event_handlers[endpoint] = handler
        recovered = self.action(b"recover", name=name)
        assert recovered.results and recovered.results[0][0] == 0
        return local

    def info(self, name=b"control", mode=b"shared", *, requester=None, binding=b"settings"):
        return ResourceClaimInfo(uuid.uuid4(), uuid.uuid4(), self.authority, self.provider, name,
                                 self.provider_epoch, requester or uuid.uuid4(), uuid.uuid4(),
                                 "test", mode, binding=binding)

    def action(self, kind, *, claim=None, name=b"control", provider_epoch=None):
        if claim is not None:
            name = claim.resource_name
        action = ResourceAction(kind, self.provider, provider_epoch or self.provider_epoch,
                                name, claim, server_epoch=self.authority)
        transaction = Transaction()
        self.owner.incoming(transaction, kind, action.encode(), b"")
        return transaction

    def active(self, name=b"control", **kwargs):
        pending = self.info(name, **kwargs)
        admitted = self.action(b"acquire", claim=pending)
        assert admitted.results and admitted.results[0][0] == 0
        return replace(pending, state=CLAIM_ACTIVE, reason=b"Provider confirmed admission.")

    def command(self, info, *, endpoint=b"run", kind=b"event", wire_kind=b"event", operation_id=None):
        context = ResourceCommandContext(self.authority, info.provider_epoch, operation_id or uuid.uuid4(),
                                         info.requester_uuid, (info,), wire_kind, endpoint)
        transaction = Transaction()
        self.owner.incoming(transaction, kind, context.encode(), segment_bytes.encode([endpoint, b"payload"]))
        return transaction


def test_shared_release_cancels_only_its_holder_and_waits_for_that_work_to_drain():
    h = Harness()
    h.add()
    first, second = h.active(), h.active()
    first_command, second_command = h.command(first), h.command(second)
    first_handle, second_handle = h.calls[0][2], h.calls[1][2]
    first_context, second_context = first_handle.get_context(), second_handle.get_context()
    first_context.begin()
    second_context.begin()

    released = h.action(b"release", claim=replace(first, state=CLAIM_RELEASING))
    assert released.results == []
    assert first_context.is_cancelled()
    assert not second_context.is_cancelled()
    second_context.check_active()
    with pytest.raises(RuntimeError):
        first_context.check_active()

    first_handle.fail(b"Stopped")
    assert first_command.results == [b"\x01Stopped"]
    assert len(released.results) == 1 and released.results[0][0] == 0
    assert second_command.results == []
    second_context.check_active()
    second_handle.ret(b"done")
    assert second_command.results == [b"\x00done"]


def test_delayed_admission_callback_cannot_install_a_revoked_claim():
    h = Harness()
    resource = h.add()
    callbacks = []
    resource.on_claim(lambda _requester, _claim, handle: callbacks.append(handle))
    pending = h.info()
    admission = h.action(b"acquire", claim=pending)
    assert admission.results == []
    released = h.action(b"release", claim=replace(pending, state=CLAIM_RELEASING))
    assert released.results == []  # Admission callback may still be changing equipment.
    callbacks[0].ret()
    assert admission.results[0][0] == 1
    assert released.results[0][0] == 0
    command = h.command(replace(pending, state=CLAIM_ACTIVE))
    assert command.results[0][0] == 1
    assert h.calls == []


def test_delayed_admission_callback_after_disconnect_cannot_install_on_reconnect():
    h = Harness()
    resource = h.add()
    callbacks = []
    resource.on_claim(lambda _requester, _claim, handle: callbacks.append(handle))
    pending = h.info()
    admission = h.action(b"acquire", claim=pending)
    h.client.disconnect()
    h.set_negotiated()
    callbacks[0].ret()
    assert admission.results[0][0] == 1
    assert h.command(replace(pending, state=CLAIM_ACTIVE)).results[0][0] == 1


def test_reconnect_recovery_ack_waits_for_pre_disconnect_execution_to_finish():
    h = Harness()
    h.add()
    claim = h.active()
    operation = h.command(claim)
    handle = h.calls[0][2]
    context = handle.get_context()
    context.begin()
    h.client.disconnect()
    assert context.is_cancelled()
    h.set_negotiated()
    h.provider_epoch = uuid.uuid4()
    recovery = h.action(b"recover")
    assert recovery.results == []
    assert operation.results == []
    with pytest.raises(RuntimeError):
        context.check_active()
    handle.fail(b"Stopped old work")
    assert operation.results == [b"\x01Stopped old work"]
    assert len(recovery.results) == 1 and recovery.results[0][0] == 0
    assert h.command(claim).results[0][0] == 1


def test_recovery_is_scoped_to_its_resource_and_ignores_other_resource_work():
    h = Harness()
    h.add(b"first", b"run_first")
    h.add(b"second", b"run_second")
    first, second = h.active(b"first"), h.active(b"second")
    h.command(first, endpoint=b"run_first")
    h.command(second, endpoint=b"run_second")
    first_handle, second_handle = h.calls[0][2], h.calls[1][2]
    first_context, second_context = first_handle.get_context(), second_handle.get_context()
    recovery = h.action(b"recover", name=b"first")
    assert first_context.is_cancelled()
    assert not second_context.is_cancelled()
    second_context.begin()
    assert recovery.results == []
    first_handle.fail(b"First stopped")
    assert len(recovery.results) == 1 and recovery.results[0][0] == 0
    second_context.check_active()
    second_handle.ret(b"Second finished")


def test_local_grant_validation_rejects_substituted_requester_and_binding():
    h = Harness()
    h.add()
    claim = h.active()
    for altered in (replace(claim, requester_uuid=uuid.uuid4()), replace(claim, binding=b"different settings")):
        rejected = h.command(altered)
        assert rejected.results and rejected.results[0][0] == 1
    assert h.calls == []


def test_wire_operation_kind_cannot_select_different_rules_than_executed_endpoint():
    h = Harness()
    h.add()
    claim = h.active()
    rejected = h.command(claim, kind=b"event", wire_kind=b"kv_read")
    assert rejected.results and rejected.results[0][0] == 1
    assert h.calls == []


def test_borrower_rejects_foreign_claim_before_sending_command():
    h = Harness()
    foreign = SimpleNamespace(is_active=lambda: True, get_owner=uuid.uuid4)
    operation = h.owner.command(b"event", uuid.uuid4(), b"run", b"", [foreign])
    assert operation.get_state() == "failed"
    assert h.client.requests == []


def test_late_request_response_after_connection_loss_is_not_delivered_as_success():
    h = Harness()
    success, errors = [], []
    operation = h.owner.request(b"status", h.provider.bytes, b"control")
    operation.then(success.append).catch(lambda **kwargs: errors.append(kwargs))
    pending = h.client.requests[-1][3]
    h.client.disconnect()
    h.set_negotiated()
    pending.call(b"old response")
    assert success == []
    assert len(errors) == 1


def test_pending_command_cancellation_is_observable_and_blocks_later_begin():
    h = Harness()
    h.add()
    claim = h.active()
    transaction = h.command(claim)
    handle = h.calls[0][2]
    context = handle.get_context()
    cancellation = Transaction()
    h.owner.incoming(cancellation, b"cancel", context.get_wire().encode(), b"stop")
    assert cancellation.results == [b"\x00"]
    assert context.is_cancelled()
    assert transaction.results == []  # Cancel acceptance is not completion.
    with pytest.raises(RuntimeError):
        context.begin()
    handle.fail(b"Cancelled")
    assert transaction.results == [b"\x01Cancelled"]


def test_delayed_status_snapshot_cannot_revive_a_disconnected_borrower_claim():
    h = Harness()
    info = replace(h.info(requester=h.provider), state=CLAIM_ACTIVE,
                   connection_id=h.owner._SubsystemResources__connection_id)
    claim = _ResourceClaim(h.owner, info.provider_uuid, info.resource_name, info.mode, "test", info.binding)
    h.owner.claims.append(claim)
    claim._acquired(info.encode())
    assert claim.is_active()
    h.client.disconnect()
    assert not claim.is_active()
    delayed = ResourceStatus(info.provider_uuid, ResourceDescriptor(info.resource_name, SharedExclusiveResourcePolicy()),
                             info.server_epoch, info.provider_epoch, b"ready", claims=(info,), revision=5)
    h.owner.observe(delayed)
    h.set_negotiated()
    assert not claim.is_active()
    # Even a second observation delivered after negotiation must not revive it.
    h.owner.observe(replace(delayed, revision=6))
    assert not claim.is_active()


def test_idle_requester_probes_authority_between_activities(monkeypatch):
    h = Harness()
    now = [100.0]
    monkeypatch.setattr(resource_client, "time", SimpleNamespace(monotonic=lambda: now[0]))
    h.owner._SubsystemResources__last_authority_reply = now[0]
    for _ in range(8):
        now[0] += 5
        h.owner._SubsystemResources__maintain_once()
        assert h.owner.is_ready()
        _, operation, fields, reply = h.client.requests[-1]
        assert operation == b"capabilities" and fields == ()
        reply.call(segment_bytes.encode([b"1", h.authority.bytes,
                                          h.owner._SubsystemResources__connection_id.bytes]))
        assert h.owner._SubsystemResources__last_authority_reply == now[0]
    assert len(h.client.requests) == 8
    assert not h.owner._SubsystemResources__watchdog_tripped


@pytest.mark.parametrize("owns_resource", [False, True])
def test_missing_authority_replies_still_latch_watchdog(monkeypatch, owns_resource):
    h = Harness()
    if owns_resource:
        h.add()
        h.owner.registered = True
    now = [100.0]
    monkeypatch.setattr(resource_client, "time", SimpleNamespace(monotonic=lambda: now[0]))
    h.owner._SubsystemResources__last_authority_reply = now[0]
    for _ in range(5):
        now[0] += 5
        h.owner._SubsystemResources__maintain_once()
    assert not h.owner.is_ready()
    assert h.owner._SubsystemResources__watchdog_tripped
    assert len(h.client.requests) == 4
    assert {operation for _, operation, _, _ in h.client.requests} == {
        b"status" if owns_resource else b"capabilities"}
    # A late successful probe cannot authorize cached work or undo the trip.
    h.client.requests[-1][3].call(b"late")
    h.owner._SubsystemResources__maintain_once()
    assert len(h.client.requests) == 4
    assert not h.owner.is_ready()


def test_active_requester_renews_claim_without_redundant_idle_probe():
    h = Harness()
    info = replace(h.info(requester=h.provider), state=CLAIM_ACTIVE,
                   connection_id=h.owner._SubsystemResources__connection_id)
    claim = _ResourceClaim(h.owner, info.provider_uuid, info.resource_name, info.mode, "test", info.binding)
    h.owner.claims.append(claim)
    claim._acquired(info.encode())
    h.owner._SubsystemResources__maintain_once()
    assert [operation for _, operation, _, _ in h.client.requests] == [b"renew"]
    h.client.requests[-1][3].throw(state=EVENT_REJ, reason=b"Authority unavailable")
    assert not claim.is_active()


def test_delayed_renewal_cannot_reactivate_claim_after_release_requested():
    h = Harness()
    info = replace(h.info(requester=h.provider), state=CLAIM_ACTIVE,
                   connection_id=h.owner._SubsystemResources__connection_id)
    claim = _ResourceClaim(h.owner, info.provider_uuid, info.resource_name, info.mode, "test", info.binding)
    h.owner.claims.append(claim)
    claim._acquired(info.encode())
    claim.renew()
    renewal = h.client.requests[-1][3]
    release = claim.release(b"Done")
    assert not claim.is_active()
    renewal.call(info.encode())
    assert not claim.is_active()
    assert release.is_in_progress()


def test_pending_claim_cancellation_never_exposes_an_active_grant_to_callbacks():
    h = Harness()
    info = replace(h.info(requester=h.provider), state=CLAIM_ACTIVE,
                   connection_id=h.owner._SubsystemResources__connection_id)
    claim = _ResourceClaim(h.owner, info.provider_uuid, info.resource_name, info.mode, "test", info.binding)
    h.owner.claims.append(claim)
    visible_active = []
    claim.after().then(lambda admitted: visible_active.append(admitted.is_active()))
    cancellation = claim.cancel(b"No longer needed")
    claim._acquired(info.encode())
    assert visible_active == [False]
    assert not claim.is_active()
    assert cancellation.is_in_progress()
    assert h.client.requests[-1][1] == b"release"


class EventOwner:
    def __init__(self):
        self.identifier = uuid.uuid4()
        self.calls = []
        self.operations = {}

    def get_uuid(self):
        return self.identifier

    def claim(self, target, name=b"control", *, active=True, owner=None):
        return SimpleNamespace(get_resource=lambda: (target, name), is_active=lambda: active,
                               get_owner=lambda: self.identifier if owner is None else owner)

    def command(self, kind, target, name, value, claims):
        operation = _ResourceOperation()
        self.calls.append((kind, target, name, value, tuple(claims)))
        self.operations[target] = operation
        return operation


def test_protected_event_preserves_native_state_and_timing_handle_surface():
    owner = EventOwner()
    first, second = uuid.uuid4(), uuid.uuid4()
    claims = [owner.claim(first), owner.claim(second)]
    event = _ProtectedEvent(owner, b"run", [first, second], b"payload", ByteTypeSpecifier(), claims)
    assert event.get_states() == {first: (EVENT_PENDING, None), second: (EVENT_PENDING, None)}
    assert event.get_time_initiated() > 0
    assert event.get_last_update()[0] >= event.get_time_initiated()
    owner.operations[first]._ret(b"first result")
    assert event.get_states()[first] == (EVENT_OK, b"first result")
    assert event.get_result(first) == b"first result"
    assert event.get_state(first) == EVENT_OK
    assert event.get_last_update()[1] == first
    assert event.is_in_progress()
    owner.operations[second]._fail(reason=b"second failed")
    assert event.get_states()[second] == (EVENT_REJ, b"second failed")
    assert event.get_last_update()[1] == second
    assert not event.is_in_progress()
    assert event.get_event_state() == EVENT_REJ
    snapshot = event.get_states()
    snapshot.clear()
    assert len(event.get_states()) == 2


def test_multi_target_protected_event_sends_only_each_targets_claims():
    owner = EventOwner()
    first, second = uuid.uuid4(), uuid.uuid4()
    first_claim = owner.claim(first)
    second_claim = owner.claim(second)
    _ProtectedEvent(owner, b"run", [first, second], b"payload", ByteTypeSpecifier(), [first_claim, second_claim])
    assert owner.calls[0][1] == first and owner.calls[0][4] == (first_claim,)
    assert owner.calls[1][1] == second and owner.calls[1][4] == (second_claim,)


def test_invalid_foreign_claim_prevents_partial_multi_target_dispatch():
    owner = EventOwner()
    first, second = uuid.uuid4(), uuid.uuid4()
    claims = [owner.claim(first), owner.claim(second, owner=uuid.uuid4())]
    event = _ProtectedEvent(owner, b"run", [first, second], b"", ByteTypeSpecifier(), claims)
    assert owner.calls == []
    assert event.get_event_state() == EVENT_REJ
    assert not event.is_in_progress()
    errors = []
    event.after().catch(lambda **kwargs: errors.append(kwargs))
    assert len(errors) == 1


def test_lifecycle_envelope_kind_and_provider_match_before_any_local_revocation():
    h = Harness()
    h.add()
    claim = h.active()
    invalid_actions = (
        (b"recover", ResourceAction(b"recover", uuid.uuid4(), h.provider_epoch, b"control", server_epoch=h.authority)),
        (b"recover", ResourceAction(b"acquire", h.provider, h.provider_epoch, b"control", claim=claim)),
    )
    for kind, action in invalid_actions:
        rejected = Transaction()
        h.owner.incoming(rejected, kind, action.encode(), b"")
        assert rejected.results and rejected.results[0][0] == 1
    valid = h.command(claim)
    assert valid.results == []
    handle = h.calls[-1][2]
    handle.get_context().begin()
    handle.ret(b"still valid")
    assert valid.results == [b"\x00still valid"]


def test_watchdog_reregistration_recovers_each_resource_before_final_manifest():
    h = Harness()
    h.add(b"first", b"run_first")
    h.add(b"second", b"run_second")
    h.owner.registered = True
    h.owner._SubsystemResources__watchdog_tripped = True
    h.owner._SubsystemResources__connection_changed(SimpleNamespace(ready=False))
    completion = h.owner.register()
    success, errors = [], []
    completion.then(success.append).catch(lambda **kwargs: errors.append(kwargs))
    seen = []
    index = 0
    while index < len(h.client.requests) and index < 12:
        _requester, operation, fields, pending = h.client.requests[index]
        index += 1
        if operation == b"capabilities":
            pending.call(segment_bytes.encode([b"1", h.authority.bytes, uuid.uuid4().bytes]))
        elif operation in (b"unavailable", b"recover"):
            name = fields[2]  # Authority and connection epochs precede fields.
            seen.append((operation, name))
            status = ResourceStatus(h.provider, h.resources[name].get_descriptor(), h.authority,
                                     h.provider_epoch, b"failed" if operation == b"unavailable" else b"ready")
            pending.call(status.encode())
        elif operation == b"register":
            seen.append((operation, None))
            pending.call(segment_bytes.encode([]))
        else:
            pytest.fail(f"Unexpected watchdog recovery operation: {operation!r}")
    assert errors == [] and len(success) == 1
    assert seen[-1] == (b"register", None)
    for name in (b"first", b"second"):
        assert seen.index((b"unavailable", name)) < seen.index((b"recover", name)) < len(seen) - 1


def test_release_callback_waits_until_pending_admission_callback_has_finished():
    h = Harness()
    resource = h.add()
    pending_callbacks = []
    events = []

    def acquiring(_requester, _claim, handle):
        events.append("acquire started")
        pending_callbacks.append(handle)

    def releasing(_claim, _reason, handle):
        events.append("release started")
        handle.ret()

    resource.on_claim(acquiring).on_release(releasing)
    claim = h.info()
    admission = h.action(b"acquire", claim=claim)
    release = h.action(b"release", claim=replace(claim, state=CLAIM_RELEASING))
    assert events == ["acquire started"]
    assert release.results == []
    events.append("acquire side effects finished")
    pending_callbacks[0].ret()
    assert events == ["acquire started", "acquire side effects finished", "release started"]
    assert admission.results[0][0] == 1  # It was revoked before it could become active.
    assert release.results[0][0] == 0


def test_recovery_retry_waits_for_the_old_provider_callback_even_after_authority_timeout():
    h = Harness()
    resource = h.add()
    callbacks = []
    events = []

    def recover(action, handle):
        events.append(action.operation_id)
        callbacks.append(handle)

    resource.on_recover(recover)
    original = h.action(b"recover")
    assert len(callbacks) == 1
    # The authority may have timed out the first RPC. The provider still owns
    # its unfinished callback and must not overlap the retry's physical effects.
    retry = h.action(b"recover")
    assert len(callbacks) == 1
    assert original.results == retry.results == []
    callbacks[0].ret()
    assert len(callbacks) == 2 and events[0] != events[1]
    assert retry.results == []
    callbacks[1].ret()
    assert original.results[0][0] == retry.results[0][0] == 0


def test_recovery_after_disconnect_waits_for_old_lifecycle_callback_to_finish():
    h = Harness()
    resource = h.add()
    acquire_callbacks, recover_callbacks = [], []
    resource.on_claim(lambda _requester, _claim, handle: acquire_callbacks.append(handle))
    resource.on_recover(lambda _action, handle: recover_callbacks.append(handle))
    pending = h.info()
    admission = h.action(b"acquire", claim=pending)
    h.client.disconnect()
    h.set_negotiated()
    h.provider_epoch = uuid.uuid4()
    recovery = h.action(b"recover")
    assert recover_callbacks == []
    assert recovery.results == []
    acquire_callbacks[0].ret()
    assert admission.results[0][0] == 1
    assert len(recover_callbacks) == 1
    recover_callbacks[0].ret()
    assert recovery.results[0][0] == 0


def test_reconnect_recovery_waits_for_disconnect_triggered_local_cleanup():
    h = Harness()
    resource = h.add()
    claim = h.active()
    release_callbacks, recover_callbacks = [], []
    resource.on_release(lambda _claim, _reason, handle: release_callbacks.append(handle))
    resource.on_recover(lambda _action, handle: recover_callbacks.append(handle))
    h.client.disconnect()
    assert len(release_callbacks) == 1
    h.set_negotiated()
    h.provider_epoch = uuid.uuid4()
    recovery = h.action(b"recover")
    assert recover_callbacks == []
    assert recovery.results == []
    assert h.command(claim).results[0][0] == 1
    release_callbacks[0].ret()
    assert len(recover_callbacks) == 1
    assert recovery.results == []
    recover_callbacks[0].ret()
    assert recovery.results[0][0] == 0
