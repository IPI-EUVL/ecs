"""Protected heartbeat tests with the actual SDK command context, no sockets."""
from dataclasses import FrozenInstanceError, replace
import threading
from types import SimpleNamespace
import uuid

import pytest
import segment_bytes

from ipi_ecs.dds.command_watchdog import CommandBinding, CommandHeartbeat, CommandWatchdog
from ipi_ecs.dds.resource_client import _CommandContext
from ipi_ecs.dds.resources import CLAIM_ACTIVE, ResourceClaimInfo, ResourceCommandContext


class Harness:
    def __init__(self):
        self.now = 10.0
        self.active = True
        self.ready = True
        self.claim = ResourceClaimInfo(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), b"control",
                                       uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), mode=b"activity", state=CLAIM_ACTIVE)
        self.owner = SimpleNamespace(lock=threading.RLock(), is_ready=lambda: self.ready,
                                     context_active=lambda _wire: self.active and self.ready, command_finished=lambda _context: None)
        self.watchdog = CommandWatchdog(clock=lambda: self.now)
        self.session = uuid.uuid4()

    def context(self, claim=None, *, claims=None):
        claim = self.claim if claim is None else claim
        wire = ResourceCommandContext(claim.server_epoch, claim.provider_epoch, uuid.uuid4(),
                                      claim.requester_uuid, (claim,) if claims is None else claims,
                                      b"kv_write", b"control_heartbeat")
        return _CommandContext(self.owner, wire)

    def accept(self, sequence=0, allowed=True, *, session=None, context=None):
        return self.watchdog.accept(self.context() if context is None else context,
                                   CommandHeartbeat(self.session if session is None else session, sequence, allowed).encode())


def test_heartbeat_round_trip_and_immutable_native_getters():
    value = CommandHeartbeat(uuid.uuid4(), 2 ** 64 - 1, False)
    assert CommandHeartbeat.decode(value.encode()) == value
    assert value.get_session_id() == value.session_id
    assert value.get_sequence() == 2 ** 64 - 1
    assert value.get_allowed() is False
    with pytest.raises(FrozenInstanceError):
        value.allowed = True


@pytest.mark.parametrize("sequence", [-1, 2 ** 64, True, 1.5, "1"])
def test_heartbeat_rejects_invalid_sequence(sequence):
    with pytest.raises(ValueError):
        CommandHeartbeat(uuid.uuid4(), sequence)


@pytest.mark.parametrize("allowed", [None, 0, 1, "true"])
def test_heartbeat_rejects_nonboolean_permission(allowed):
    with pytest.raises(TypeError):
        CommandHeartbeat(uuid.uuid4(), 0, allowed)


def test_heartbeat_rejects_nonuuid_session():
    with pytest.raises(TypeError):
        CommandHeartbeat(str(uuid.uuid4()), 0)


@pytest.mark.parametrize("mutation", ["version", "truncated", "extra", "short_session", "short_sequence", "bad_boolean"])
def test_heartbeat_strict_wire_framing(mutation):
    wire = CommandHeartbeat(uuid.uuid4(), 0).encode()
    fields = segment_bytes.decode(wire)
    if mutation == "version":
        fields[0] = b"\x02"
    elif mutation == "truncated":
        wire = wire[:-1]
    elif mutation == "extra":
        fields.append(b"extra")
    elif mutation == "short_session":
        fields[1] = fields[1][:-1]
    elif mutation == "short_sequence":
        fields[2] = b"\x00"
    else:
        fields[3] = b"\x02"
    if mutation != "truncated":
        wire = segment_bytes.encode(fields)
    with pytest.raises(ValueError):
        CommandHeartbeat.decode(wire)


def test_initial_watchdog_is_unbound_and_does_not_request_output_change():
    h = Harness()
    assert not h.watchdog.is_permitted()
    assert not h.watchdog.needs_stop()
    assert h.watchdog.get_binding() is None
    assert h.watchdog.get_last_sequence() is None
    assert h.watchdog.get_last_received_at() is None
    assert h.watchdog.get_remaining_seconds() == 0
    assert not h.watchdog.invalidate()


def test_receipt_time_lease_outlives_completed_command_context_but_expires():
    h = Harness()
    context = h.context()
    binding = h.accept(context=context)
    context.finish()
    assert isinstance(binding, CommandBinding)
    assert h.watchdog.get_binding() == binding
    assert binding.get_claim_id() == h.claim.claim_id
    assert binding.get_requester_uuid() == h.claim.requester_uuid
    assert binding.get_connection_id() == h.claim.connection_id
    assert binding.get_provider_epoch() == h.claim.provider_epoch
    assert binding.get_server_epoch() == h.claim.server_epoch
    assert binding.get_session_id() == h.session
    assert h.watchdog.get_last_received_at() == 10.0
    assert h.watchdog.is_permitted()
    h.now = 10.75
    assert h.watchdog.get_remaining_seconds() == 0.25
    h.now = 11.0
    assert not h.watchdog.is_permitted()
    assert h.watchdog.needs_stop()
    assert h.watchdog.get_remaining_seconds() == 0


def test_increasing_heartbeats_extend_lease_but_replays_do_not():
    h = Harness()
    h.accept(3)
    h.now = 10.75
    for sequence in (2, 3):
        with pytest.raises(ValueError, match="sequence"):
            h.accept(sequence)
    assert h.watchdog.get_last_received_at() == 10.0
    h.accept(4)
    assert h.watchdog.get_last_received_at() == 10.75
    h.now = 11.25
    assert h.watchdog.is_permitted()


def test_expired_session_cannot_revive_even_before_a_watchdog_poll():
    h = Harness()
    h.accept()
    h.now = 11.0
    with pytest.raises(ValueError, match="expired"):
        h.accept(1)
    assert h.watchdog.needs_stop()
    fresh = uuid.uuid4()
    h.accept(0, session=fresh)
    assert not h.watchdog.is_permitted()  # Fresh token cannot erase OFF.
    assert h.watchdog.acknowledge_stop()
    assert h.watchdog.is_permitted()
    with pytest.raises(ValueError, match="expired"):
        h.accept(2)


def test_false_then_true_keeps_same_session_but_does_not_erase_pending_stop():
    h = Harness()
    h.accept(0, False)
    assert h.watchdog.needs_stop() and not h.watchdog.is_permitted()
    h.accept(1, True)
    assert h.watchdog.needs_stop() and not h.watchdog.is_permitted()
    h.watchdog.acknowledge_stop()
    assert h.watchdog.is_permitted()
    assert h.watchdog.get_binding().session_id == h.session


def test_repeated_false_does_not_reissue_acknowledged_off_until_permission_changes():
    h = Harness()
    h.accept(0, False)
    h.watchdog.acknowledge_stop()
    h.accept(1, False)
    assert not h.watchdog.needs_stop() and not h.watchdog.is_permitted()
    h.accept(2, True)
    assert h.watchdog.is_permitted()
    h.accept(3, False)
    assert h.watchdog.needs_stop()


def test_acknowledging_stop_never_revives_expired_authority():
    h = Harness()
    h.accept()
    h.now += 2
    assert h.watchdog.acknowledge_stop()
    assert not h.watchdog.is_permitted()
    assert not h.watchdog.needs_stop()
    assert not h.watchdog.acknowledge_stop()


def test_operator_and_wrong_resource_claims_cannot_refresh_activity_owner():
    h = Harness()
    h.accept()
    h.now += 0.5
    for claim in (replace(h.claim, mode=b"operator"), replace(h.claim, resource_name=b"other")):
        with pytest.raises(ValueError, match="activity claim"):
            h.accept(1, context=h.context(claim))
    assert h.watchdog.get_last_sequence() == 0
    assert h.watchdog.get_last_received_at() == 10.0


def test_multiple_claims_for_same_resource_are_rejected_as_ambiguous():
    h = Harness()
    another = replace(h.claim, claim_id=uuid.uuid4(), mode=b"operator")
    with pytest.raises(ValueError, match="exactly one"):
        h.accept(context=h.context(claims=(h.claim, another)))


def test_other_resource_claims_do_not_prevent_unambiguous_selected_activity():
    h = Harness()
    another = replace(h.claim, claim_id=uuid.uuid4(), resource_name=b"other", mode=b"operator")
    h.accept(context=h.context(claims=(h.claim, another)))
    assert h.watchdog.is_permitted()


@pytest.mark.parametrize("revocation", ["cancelled", "finished", "disconnected", "claim_revoked"])
def test_revoked_sdk_context_cannot_authorize_heartbeat(revocation):
    h = Harness()
    context = h.context()
    if revocation == "cancelled":
        context._cancel()
    elif revocation == "finished":
        context.finish()
    elif revocation == "disconnected":
        h.ready = False
    else:
        h.active = False
    with pytest.raises(RuntimeError):
        h.accept(context=context)
    assert not h.watchdog.is_permitted()
    assert h.watchdog.get_binding() is None


def test_raw_wire_or_cached_payload_has_no_execution_authority():
    h = Harness()
    with pytest.raises(TypeError, match="protected"):
        h.accept(context=h.context().get_wire())
    with pytest.raises(TypeError, match="SDK"):
        h.accept(context=SimpleNamespace(check_active=lambda: None, get_wire=lambda: None))


def test_matching_release_invalidates_only_its_claim_and_requires_fresh_nonce():
    h = Harness()
    h.accept()
    assert not h.watchdog.invalidate(uuid.uuid4())
    assert h.watchdog.is_permitted()
    assert h.watchdog.invalidate(h.claim.claim_id)
    assert h.watchdog.needs_stop()
    h.watchdog.acknowledge_stop()
    with pytest.raises(ValueError, match="invalidated"):
        h.accept(1)
    h.accept(0, session=uuid.uuid4())
    assert h.watchdog.is_permitted()


@pytest.mark.parametrize("field", ["claim_id", "connection_id", "provider_epoch", "server_epoch"])
def test_new_valid_authority_binding_cannot_be_replaced_by_delayed_old_binding(field):
    h = Harness()
    old = h.context()
    h.accept(context=old)
    changed = replace(h.claim, **{field: uuid.uuid4()})
    h.accept(0, context=h.context(changed))
    assert getattr(h.watchdog.get_binding(), field) == getattr(changed, field)
    with pytest.raises(ValueError, match="invalidated"):
        h.accept(1, context=h.context())


def test_explicit_new_claim_can_use_same_nonce_after_prior_claim_expired():
    h = Harness()
    h.accept()
    h.now += 2
    h.watchdog.acknowledge_stop()
    changed = replace(h.claim, claim_id=uuid.uuid4())
    h.accept(0, context=h.context(changed))
    assert h.watchdog.is_permitted()


def test_monotonic_clock_regression_expires_existing_session():
    h = Harness()
    h.accept()
    h.now -= 1
    assert not h.watchdog.is_permitted()
    assert h.watchdog.needs_stop()


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True])
def test_watchdog_requires_finite_positive_timeout(timeout):
    with pytest.raises(ValueError):
        CommandWatchdog(timeout)
