"""Authority routing tests without sockets or application side effects."""

import uuid

import segment_bytes
import pytest

from ipi_ecs.dds.magics import TRANSACT_RRESOURCE, MAGIC_RESOURCE_UPDATE
from ipi_ecs.dds.resource_registry import ResourceRegistry
from ipi_ecs.dds.resource_server import ResourceServer
from ipi_ecs.dds.resources import (
    CLAIM_ACTIVE, CLAIM_RELEASED, RESOURCE_READY, RESOURCE_RECOVERING,
    ResourceAction, ResourceClaimInfo, ResourceCommandContext, ResourceDescriptor,
    ResourceRequirement, ResourceStatus, SharedExclusiveResourcePolicy,
)
from ipi_ecs.dds.server import _DDSServer
from ipi_ecs.dds.subsystem import SubsystemInfo


class Reply:
    def __init__(self):
        self.results = []

    def ret(self, value):
        self.results.append(value)


class Outgoing:
    def __init__(self, packet):
        self.packet = packet
        self.callback = None
        self.state = 0
        self.result = None

    def then(self, callback):
        self.callback = callback

    def get_state(self):
        return self.state

    def get_result(self):
        return self.result

    def acknowledge(self):
        self.state = 1
        self.callback(self)

    def finish(self, result=b"\x00"):
        self.state, self.result = 3, result
        self.callback(self)


class Connection:
    def __init__(self):
        self.connection_id = uuid.uuid4()
        self.client_id = uuid.uuid4()
        self.sent = []
        self.is_closed = False
        self.updates_enabled = False
        self.messages = []

    def get_connection_id(self): return self.connection_id
    def get_uuid(self): return self.client_id
    def closed(self): return self.is_closed
    def ok(self): return not self.is_closed
    def get_transactions(self): return self
    def close(self): self.is_closed = True
    def enable_resource_updates(self): self.updates_enabled = True
    def resource_updates_enabled(self): return self.updates_enabled
    def send(self, value): self.messages.append(value)

    def send_transaction(self, packet):
        outgoing = Outgoing(packet)
        self.sent.append(outgoing)
        return outgoing


class Harness:
    def __init__(self):
        self.now = 100.0
        self.server = object.__new__(_DDSServer)
        self.server._DDSServer__subsystems = {}
        self.server._DDSServer__logger = None
        self.server._DDSServer__pending_subscribers = []
        self.server._DDSServer__clients_uuid = {}
        self.server._DDSServer__clients = []
        self.resources = ResourceServer(self.server, ResourceRegistry(clock=lambda: self.now), clock=lambda: self.now)
        self.server._DDSServer__resources = self.resources
        self.provider, self.provider_connection = self.add_client()
        self.owner, self.owner_connection = self.add_client()
        self.other, self.other_connection = self.add_client()

    def add_client(self):
        identifier, connection = uuid.uuid4(), Connection()
        subsystem = _DDSServer._SubsystemClient(SubsystemInfo(identifier, "test"))
        subsystem.bind_client(connection)
        self.server._DDSServer__subsystems[identifier] = subsystem
        self.server._DDSServer__clients_uuid[connection.client_id] = connection
        self.server._DDSServer__clients.append(connection)
        return identifier, connection

    def request(self, op, *fields, requester=None, connection=None):
        reply = Reply()
        requester = requester or self.owner
        connection = connection or self.owner_connection
        header = [] if op == b"capabilities" else [self.resources.registry.server_epoch.bytes, connection.connection_id.bytes]
        self.resources.handle_request(connection, reply, segment_bytes.encode([op, requester.bytes, *header, *fields]))
        return reply

    def register(self, *, shared=False, read=False):
        descriptor = ResourceDescriptor(b"control", SharedExclusiveResourcePolicy()) if shared else ResourceDescriptor(b"control")
        modes = (b"shared", b"exclusive") if shared else (b"exclusive",)
        requirement = segment_bytes.encode([ResourceRequirement(b"control", modes).encode()])
        kinds = [b"kv_write", b"event"] + ([b"kv_read"] if read else [])
        manifest = segment_bytes.encode([segment_bytes.encode([kind, b"value", requirement]) for kind in kinds])
        return self.request(b"register", segment_bytes.encode([descriptor.encode()]), manifest, requester=self.provider, connection=self.provider_connection)

    def ready(self, **kwargs):
        reply = self.register(**kwargs)
        self.provider_connection.sent[-1].finish()
        assert reply.results[0][0] == 0

    def claim(self, *, shared=False, other=False):
        reply = self.request(
            b"claim", self.provider.bytes, b"control", b"shared" if shared else b"exclusive",
            uuid.uuid4().bytes, b"test owner", b"configuration",
            requester=self.other if other else self.owner,
            connection=self.other_connection if other else self.owner_connection,
        )
        assert not reply.results
        self.provider_connection.sent[-1].finish()
        assert reply.results[0][0] == 0
        return ResourceClaimInfo.decode(reply.results[0][1:])

    def command(self, claim, *, other=False, op=b"kv_set"):
        return self.request(
            op, self.provider.bytes, b"value", segment_bytes.encode([claim.claim_id.bytes]),
            claim.server_epoch.bytes, uuid.uuid4().bytes, b"new-value",
            requester=self.other if other else self.owner,
            connection=self.other_connection if other else self.owner_connection,
        )


def test_registration_and_claim_wait_for_provider_completion_not_delivery_ack():
    h = Harness()
    reply = h.register()
    remote = h.provider_connection.sent[-1]
    assert remote.packet[0] == TRANSACT_RRESOURCE
    action = ResourceAction.decode(segment_bytes.decode(remote.packet[1:])[2])
    assert action.kind == b"recover"
    assert h.resources.registry.get_status(h.provider, b"control").state == RESOURCE_RECOVERING
    remote.acknowledge()
    assert not reply.results
    remote.finish()
    assert reply.results[0][0] == 0
    assert h.resources.registry.get_status(h.provider, b"control").state == RESOURCE_READY
    assert h.claim().state == CLAIM_ACTIVE


def test_forged_requester_and_other_owner_claim_are_rejected():
    h = Harness()
    h.ready()
    claim = h.claim()
    forged = h.request(b"capabilities", requester=h.owner, connection=h.other_connection)
    assert forged.results[0][0] == 1
    stolen = h.command(claim, other=True)
    assert stolen.results[0][0] == 1
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_ACTIVE


def test_protected_command_context_and_real_cancellation_route_to_provider():
    h = Harness()
    h.ready()
    claim = h.claim()
    operation = h.command(claim)
    original = h.provider_connection.sent[-1]
    op, provider, encoded_context, packed_value = segment_bytes.decode(original.packet[1:])
    context = ResourceCommandContext.decode(encoded_context)
    assert (op, provider) == (b"kv_set", h.provider.bytes)
    assert segment_bytes.decode(packed_value) == [b"value", b"new-value"]
    cancellation = h.request(b"cancel", context.operation_id.bytes, b"stop")
    cancel_remote = h.provider_connection.sent[-1]
    assert segment_bytes.decode(cancel_remote.packet[1:])[0] == b"cancel"
    assert not cancellation.results and not operation.results
    original.finish(b"\x01Cancelled")
    cancel_remote.finish()
    assert operation.results == [b"\x01Cancelled"]
    assert cancellation.results == [b"\x00"]


def test_shared_release_does_not_revoke_survivor_or_release_before_cleanup():
    h = Harness()
    h.ready(shared=True)
    first, second = h.claim(shared=True), h.claim(shared=True, other=True)
    release = h.request(b"release", first.claim_id.bytes, uuid.uuid4().bytes, b"done")
    pending_release = h.provider_connection.sent[-1]
    assert not release.results
    survivor = h.command(second, other=True)
    h.provider_connection.sent[-1].finish(b"\x00ok")
    assert survivor.results == [b"\x00ok"]
    pending_release.finish()
    assert ResourceClaimInfo.decode(release.results[0][1:]).state == CLAIM_RELEASED
    assert h.resources.registry.get_claim(second.claim_id).state == CLAIM_ACTIVE


def test_legacy_reads_writes_events_and_old_subscriptions_cannot_bypass_manifest():
    h = Harness()
    subsystem = h.server.find_subsystem(s_uuid=h.provider)
    subsystem.on_set_kv_request(h.provider, Reply(), b"value", b"cached-secret")
    subsystem.subscribe(h.owner_connection, b"value")
    h.ready(read=True)
    assert b"value" not in subsystem._SubsystemClient__kv_store
    assert b"value" not in subsystem._SubsystemClient__kv_subscribers
    for action in (
        lambda reply: h.server.get_kv(reply, h.owner, h.provider, b"value"),
        lambda reply: h.server.set_kv(reply, h.owner, h.provider, b"value", b"bad"),
        lambda reply: h.server.set_kv(reply, h.provider, h.provider, b"value", b"bad"),
        lambda reply: h.server.call_event(reply, h.owner, [h.provider], b"value", b"bad"),
    ):
        reply = Reply()
        action(reply)
        assert reply.results[0][0] == 1
    h.server.subscribe(h.owner_connection.client_id, h.provider, b"value")
    assert b"value" not in subsystem._SubsystemClient__kv_subscribers


def test_late_lifecycle_completion_does_not_clear_timeout_failure():
    h = Harness()
    reply = h.register()
    remote = h.provider_connection.sent[-1]
    h.now += 31.0
    h.resources.tick()
    assert reply.results[0][0] == 1
    before = h.resources.registry.get_status(h.provider, b"control")
    assert before.state != RESOURCE_READY
    remote.finish()
    assert h.resources.registry.get_status(h.provider, b"control") == before
    assert len(reply.results) == 1


def test_truncated_resource_envelope_is_rejected_without_admission():
    h = Harness()
    reply = Reply()
    h.resources.handle_request(h.owner_connection, reply, b"\x00\x10short")
    assert reply.results[0][0] == 1
    assert not h.provider_connection.sent


def test_stale_authority_or_connection_header_cannot_register_resources():
    h = Harness()
    for server_id, connection_id in (
        (uuid.uuid4(), h.provider_connection.connection_id),
        (h.resources.registry.server_epoch, uuid.uuid4()),
    ):
        reply = Reply()
        h.resources.handle_request(h.provider_connection, reply, segment_bytes.encode([
            b"register", h.provider.bytes, server_id.bytes, connection_id.bytes,
            segment_bytes.encode([ResourceDescriptor(b"control").encode()]), b"",
        ]))
        assert reply.results[0][0] == 1
    assert not h.provider_connection.sent


def test_retry_pending_claim_does_not_report_granted_before_admission():
    h = Harness()
    h.ready()
    request_id = uuid.uuid4()
    fields = (h.provider.bytes, b"control", b"exclusive", request_id.bytes, b"owner", b"")
    first = h.request(b"claim", *fields)
    remote = h.provider_connection.sent[-1]
    count = len(h.provider_connection.sent)
    retry = h.request(b"claim", *fields)
    assert not first.results and not retry.results
    assert len(h.provider_connection.sent) == count
    remote.finish()
    assert first.results == retry.results
    assert ResourceClaimInfo.decode(first.results[0][1:]).state == CLAIM_ACTIVE


def test_owner_loss_during_admission_rejects_late_success_and_requires_cleanup():
    h = Harness()
    h.ready()
    pending = h.request(b"claim", h.provider.bytes, b"control", b"exclusive", uuid.uuid4().bytes, b"owner", b"")
    acquire = h.provider_connection.sent[-1]
    claim = ResourceAction.decode(segment_bytes.decode(acquire.packet[1:])[2]).claim
    h.resources.disconnect(h.owner_connection.connection_id)
    cleanup = h.provider_connection.sent[-1]
    assert pending.results[0][0] == 1
    acquire.finish()
    assert h.resources.registry.get_claim(claim.claim_id).state != CLAIM_ACTIVE
    assert len(pending.results) == 1
    cleanup.finish()
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED


def test_duplicate_live_client_identity_cannot_replace_connection_binding():
    h = Harness()
    duplicate = Connection()
    duplicate.client_id = h.owner_connection.client_id
    assert h.server.got_client_uuid(duplicate) is False
    assert duplicate.closed()
    assert h.server._DDSServer__clients_uuid[duplicate.client_id] is h.owner_connection
    assert h.server.validate_requester(h.owner_connection, h.owner)
    assert not h.server.validate_requester(duplicate, h.owner)


def test_provider_unavailable_revokes_claims_and_stays_unavailable_after_cleanup():
    h = Harness()
    h.ready()
    claim = h.claim()
    unavailable = h.request(b"unavailable", b"control", b"provider condition", requester=h.provider, connection=h.provider_connection)
    assert not unavailable.results
    assert h.command(claim).results[0][0] == 1
    h.provider_connection.sent[-1].finish()
    assert unavailable.results[0][0] == 0
    assert h.resources.registry.get_status(h.provider, b"control").state != RESOURCE_READY
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED


def test_completed_operation_id_cannot_be_replayed_for_another_effect():
    h = Harness()
    h.ready()
    claim = h.claim()
    operation = h.command(claim)
    remote = h.provider_connection.sent[-1]
    context = ResourceCommandContext.decode(segment_bytes.decode(remote.packet[1:])[2])
    remote.finish()
    assert operation.results == [b"\x00"]
    count = len(h.provider_connection.sent)
    replay = h.request(b"kv_set", h.provider.bytes, b"value", segment_bytes.encode([claim.claim_id.bytes]),
                       claim.server_epoch.bytes, context.operation_id.bytes, b"new-value")
    assert replay.results[0][0] == 1
    assert len(h.provider_connection.sent) == count


def test_provider_ack_after_deadline_is_rejected_even_before_next_tick():
    h = Harness()
    reply = h.register()
    h.now += 31
    h.provider_connection.sent[-1].finish()
    assert reply.results[0][0] == 1
    assert h.resources.registry.get_status(h.provider, b"control").state != RESOURCE_READY


def test_provider_disconnect_fails_pending_command_and_new_incarnation_needs_recovery():
    h = Harness()
    h.ready()
    claim = h.claim()
    operation = h.command(claim)
    old_command = h.provider_connection.sent[-1]
    h.provider_connection.is_closed = True
    h.resources.disconnect(h.provider_connection.connection_id)
    assert operation.results[0][0] == 1
    assert h.resources.registry.get_status(h.provider, b"control").state != RESOURCE_READY
    h.provider_connection = Connection()
    h.server.find_subsystem(s_uuid=h.provider).bind_client(h.provider_connection)
    registration = h.register()
    assert not registration.results
    h.provider_connection.sent[-1].finish()
    assert registration.results[0][0] == 0
    assert h.resources.registry.get_status(h.provider, b"control").provider_epoch != claim.provider_epoch
    assert h.command(claim).results[0][0] == 1
    old_command.finish()
    assert len(operation.results) == 1


def test_expired_owner_lease_revokes_and_retains_reservation_until_provider_cleanup():
    h = Harness()
    h.ready()
    claim = h.claim()
    h.now += 31
    h.resources.tick()
    cleanup = h.provider_connection.sent[-1]
    action = ResourceAction.decode(segment_bytes.decode(cleanup.packet[1:])[2])
    assert action.kind == b"release"
    assert action.claim_id == claim.claim_id
    blocked = h.request(b"claim", h.provider.bytes, b"control", b"exclusive", uuid.uuid4().bytes, b"other", b"",
                        requester=h.other, connection=h.other_connection)
    assert blocked.results[0][0] == 1
    cleanup.finish()
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED


def test_status_push_is_negotiated_replays_and_preserves_shared_survivors():
    h = Harness()
    h.ready(shared=True)
    assert not h.owner_connection.messages and not h.other_connection.messages
    capability = h.request(b"capabilities")
    assert segment_bytes.decode(capability.results[0][1:]) == [
        b"1", h.resources.registry.server_epoch.bytes, h.owner_connection.connection_id.bytes,
    ]
    assert h.owner_connection.messages[-1][0] == MAGIC_RESOURCE_UPDATE
    initial = ResourceStatus.decode(h.owner_connection.messages[-1][1:])
    first, second = h.claim(shared=True), h.claim(shared=True, other=True)
    release = h.request(b"release", first.claim_id.bytes, uuid.uuid4().bytes, b"done")
    h.provider_connection.sent[-1].finish()
    assert release.results[0][0] == 0
    latest = ResourceStatus.decode(h.owner_connection.messages[-1][1:])
    assert latest.revision > initial.revision
    assert [(item.claim_id, item.state) for item in latest.claims] == [(second.claim_id, CLAIM_ACTIVE)]
    assert not h.other_connection.messages
    h.request(b"capabilities", requester=h.other, connection=h.other_connection)
    assert ResourceStatus.decode(h.other_connection.messages[-1][1:]) == latest
    revisions = [ResourceStatus.decode(packet[1:]).revision for packet in h.owner_connection.messages]
    assert revisions == sorted(revisions)


def test_resource_discovery_returns_declared_policy_without_claiming():
    h = Harness()
    h.ready(shared=True)
    reply = h.request(b"describe", h.provider.bytes)
    assert reply.results[0][0] == 0
    descriptors = tuple(ResourceDescriptor.decode(item) for item in segment_bytes.decode(reply.results[0][1:]))
    assert descriptors == (ResourceDescriptor(b"control", SharedExclusiveResourcePolicy()),)
    assert not h.resources.registry.get_status(h.provider, b"control").claims


def test_multi_resource_endpoint_requires_every_claim_and_recovery_barrier_waits_all():
    h = Harness()
    descriptors = (ResourceDescriptor(b"first"), ResourceDescriptor(b"second"))
    requirements = segment_bytes.encode([ResourceRequirement(item.name).encode() for item in descriptors])
    manifest = segment_bytes.encode([segment_bytes.encode([b"event", b"value", requirements])])
    registration = h.request(b"register", segment_bytes.encode([item.encode() for item in descriptors]), manifest,
                             requester=h.provider, connection=h.provider_connection)
    first_recovery, second_recovery = h.provider_connection.sent[-2:]
    first_recovery.finish()
    assert not registration.results
    admission = h.request(b"claim", h.provider.bytes, b"first", b"exclusive", uuid.uuid4().bytes, b"owner", b"")
    h.provider_connection.sent[-1].finish()
    claim = ResourceClaimInfo.decode(admission.results[0][1:])
    sent = len(h.provider_connection.sent)
    incomplete = h.command(claim, op=b"event")
    assert incomplete.results[0][0] == 1
    assert len(h.provider_connection.sent) == sent
    second_recovery.finish(b"\x01Resource not ready")
    assert registration.results[0][0] == 1
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_ACTIVE
    assert h.resources.registry.get_status(h.provider, b"second").state != RESOURCE_READY


def test_telemetry_failure_does_not_skip_fault_cleanup_dispatch_or_completion():
    h = Harness()
    h.ready()
    claim = h.claim()
    errors = []
    h.server.handle_exception = errors.append

    def fail_publication(*_args, **_kwargs):
        raise OverflowError("simulated oversized telemetry")

    h.server.publish_resource_status = fail_publication
    request = h.request(b"unavailable", b"control", b"fault", requester=h.provider, connection=h.provider_connection)
    action = ResourceAction.decode(segment_bytes.decode(h.provider_connection.sent[-1].packet[1:])[2])
    assert action.kind == b"release" and action.claim_id == claim.claim_id
    assert not request.results
    h.provider_connection.sent[-1].finish()
    assert request.results[0][0] == 0
    assert h.resources.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED
    assert len(errors) == 1


@pytest.mark.parametrize("failure", ["provider_loss", "server_close", "timeout"])
def test_pending_cancellation_fails_once_when_confirmation_becomes_unavailable(failure):
    h = Harness()
    h.ready()
    claim = h.claim()
    operation = h.command(claim)
    context = ResourceCommandContext.decode(segment_bytes.decode(h.provider_connection.sent[-1].packet[1:])[2])
    cancellation = h.request(b"cancel", context.operation_id.bytes, b"stop")
    remote_cancel = h.provider_connection.sent[-1]
    assert not cancellation.results
    if failure == "provider_loss":
        h.provider_connection.is_closed = True
        h.resources.disconnect(h.provider_connection.connection_id)
    elif failure == "server_close":
        h.resources.close()
    else:
        h.now += 31
        h.resources.tick()
    assert len(cancellation.results) == 1 and cancellation.results[0][0] == 1
    remote_cancel.finish()
    assert len(cancellation.results) == 1
    if failure != "timeout":
        assert operation.results[0][0] == 1


def test_empty_provider_cancellation_response_is_a_terminal_failure():
    h = Harness()
    h.ready()
    h.command(h.claim())
    context = ResourceCommandContext.decode(segment_bytes.decode(h.provider_connection.sent[-1].packet[1:])[2])
    cancellation = h.request(b"cancel", context.operation_id.bytes, b"stop")
    h.provider_connection.sent[-1].finish(b"")
    assert cancellation.results == [b"\x01Provider cancellation failed."]


def test_oversized_forwarded_context_creates_no_phantom_operation_or_cancel():
    h = Harness()
    h.ready()
    admission = h.request(b"claim", h.provider.bytes, b"control", b"exclusive", uuid.uuid4().bytes, b"owner", b"b" * 8000)
    h.provider_connection.sent[-1].finish()
    claim = ResourceClaimInfo.decode(admission.results[0][1:])
    count = len(h.provider_connection.sent)
    rejected = h.request(b"event", h.provider.bytes, b"value", segment_bytes.encode([claim.claim_id.bytes]),
                         claim.server_epoch.bytes, uuid.uuid4().bytes, b"v" * 60000)
    assert rejected.results[0][0] == 1
    assert len(h.provider_connection.sent) == count
    assert not h.resources._commands and not h.resources._seen_operations
    h.command(claim)
    context = ResourceCommandContext.decode(segment_bytes.decode(h.provider_connection.sent[-1].packet[1:])[2])
    count = len(h.provider_connection.sent)
    cancel = h.request(b"cancel", context.operation_id.bytes, b"r" * 60000)
    assert cancel.results[0][0] == 1
    assert len(h.provider_connection.sent) == count
    assert not h.resources._cancellations
    assert context.operation_id in h.resources._commands


def test_duplicate_recovery_does_not_supersede_pending_provider_callback():
    h = Harness()
    registration = h.register()
    original = h.provider_connection.sent[-1]
    count = len(h.provider_connection.sent)
    duplicate = h.request(b"recover", b"control", requester=h.provider, connection=h.provider_connection)
    assert duplicate.results[0][0] == 1
    assert len(h.provider_connection.sent) == count
    assert not registration.results
    original.finish()
    assert registration.results[0][0] == 0
    assert h.resources.registry.get_status(h.provider, b"control").state == RESOURCE_READY


def test_recovery_retry_waits_for_its_own_ack_and_ignores_previous_late_ack():
    h = Harness()
    original_request = h.register()
    original = h.provider_connection.sent[-1]
    h.now += 31
    h.resources.tick()
    assert original_request.results[0][0] == 1
    retry = h.request(b"recover", b"control", requester=h.provider, connection=h.provider_connection)
    current = h.provider_connection.sent[-1]
    assert not retry.results
    original.finish()
    assert not retry.results
    assert h.resources.registry.get_status(h.provider, b"control").state == RESOURCE_RECOVERING
    current.finish()
    assert retry.results[0][0] == 0
    assert h.resources.registry.get_status(h.provider, b"control").state == RESOURCE_READY
