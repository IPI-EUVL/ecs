"""Resource-session routing and explicit recovery through loopback DDS."""

import pytest

from ipi_ecs.dds.resource_session import ResourceSession
from ipi_ecs.dds.magics import EVENT_OK
from ipi_ecs.dds.resources import ActivityResourcePolicy, ResourceRequirement, RESOURCE_ACTIVITY, RESOURCE_OPERATOR
from ipi_ecs.dds.subsystem import KVDescriptor
from ipi_ecs.dds.types import ByteTypeSpecifier

from test_resource_integration import network, _await, _rejected


def test_acquisition_only_event_claims_real_provider_without_lifecycle_handlers(network):
    device = provider(network)
    owner = network.peer("Procedure without lifecycle participants")
    _await(owner.handle.register_resources())
    session = ResourceSession(owner.handle, [(device.uuid, b"control")], mode=RESOURCE_ACTIVITY)
    event = session.acquire_event()
    assert _await(event) is event
    assert event.get_event_state() == EVENT_OK
    assert session.is_active()
    assert any(claim.get_state() == b"active" for claim in _await(device.resource.get_status()).get_claims())
    competitor = network.peer("Competing procedure")
    _await(competitor.handle.register_resources())
    other = ResourceSession(competitor.handle, [(device.uuid, b"control")], mode=RESOURCE_ACTIVITY)
    assert _rejected(other.acquire_event())
    _await(session.release())


def provider(network, *, fail_release=False, subsystem_id=None):
    peer = network.peer("Session provider", subsystem_id)
    peer.resource = peer.handle.add_resource(b"control", ActivityResourcePolicy())
    peer.resource.on_recover(lambda _action, handle: handle.ret())
    peer.resource.on_claim(lambda _requester, _claim, handle: handle.ret())
    peer.resource.on_release(lambda _claim, _reason, handle:
                             handle.fail(b"cleanup unconfirmed") if fail_release else handle.ret())
    peer.value = peer.handle.get_kv_property(b"setting")
    peer.value.value = b"initial"
    peer.value.set_write_resources([ResourceRequirement(b"control", (RESOURCE_ACTIVITY, RESOURCE_OPERATOR))])
    _await(peer.handle.register_resources())
    return peer


def test_session_kv_write_filters_claims_across_real_providers(network):
    first, second = provider(network), provider(network)
    owner = network.peer("Session owner")
    _await(owner.handle.register_resources())
    remote = owner.handle.add_remote_kv(second.uuid, KVDescriptor(ByteTypeSpecifier(), b"setting", False, True, True))
    assert remote.get_provider_uuid() == second.uuid
    session = ResourceSession(owner.handle, [(first.uuid, b"control"), (second.uuid, b"control")])
    _await(session.set(remote, b"second only"))
    assert first.value.value == b"initial"
    assert second.value.value == b"second only"
    _await(session.release())


@pytest.mark.parametrize("reconnect", [False, True])
def test_failed_release_requires_explicit_provider_recovery_and_reconciliation(network, reconnect):
    device = provider(network, fail_release=True)
    owner = network.peer("Activity owner")
    _await(owner.handle.register_resources())
    session = ResourceSession(owner.handle, [(device.uuid, b"control")], mode=RESOURCE_ACTIVITY)
    _await(session.acquire())
    release = session.release()
    _rejected(release)
    assert session.get_state() == "failed"
    _rejected(session.reconcile())
    assert session.get_state() == "failed"
    old_epoch = _await(device.resource.get_status()).get_provider_epoch()
    if reconnect:
        network.remove(device)
        device = provider(network, subsystem_id=device.uuid)
        assert _await(device.resource.get_status()).get_provider_epoch() != old_epoch
    else:
        _await(device.resource.recover())
    assert _await(session.reconcile()) is session
    assert session.get_state() == "released"
    _rejected(release)  # Historical failures are not rewritten into successes.
    _rejected(session.acquire())
