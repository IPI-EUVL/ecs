from concurrent.futures import ThreadPoolExecutor
import threading
import uuid

import pytest

from ipi_ecs.dds.resource_registry import ResourceRegistry
from ipi_ecs.dds.resources import (
    CLAIM_ACQUIRING, CLAIM_ACTIVE, CLAIM_CLEANUP_FAILED, CLAIM_RELEASED, CLAIM_RELEASING,
    RESOURCE_FAILED, RESOURCE_OFFLINE, RESOURCE_READY, RESOURCE_RECOVERING,
    E_RESOURCE_CONFLICT, E_RESOURCE_INVALID, E_RESOURCE_NOT_OWNER, E_RESOURCE_REQUEST_CONFLICT, E_RESOURCE_STALE,
    ActivityResourcePolicy, ResourceDescriptor, ResourceError, ResourceRequirement, SharedExclusiveResourcePolicy,
)


class Harness:
    def __init__(self, *, shared=False, activity=False):
        self.now = 100.0
        self.registry = ResourceRegistry(clock=lambda: self.now, lease_seconds=10, operation_timeout=5)
        self.provider, self.connection = uuid.uuid4(), uuid.uuid4()
        self.owner, self.owner_connection = uuid.uuid4(), uuid.uuid4()
        self.other, self.other_connection = uuid.uuid4(), uuid.uuid4()
        self.descriptor = (ResourceDescriptor(b"control", ActivityResourcePolicy()) if activity else
                           ResourceDescriptor(b"control", SharedExclusiveResourcePolicy()) if shared
                           else ResourceDescriptor(b"control"))
        modes = self.descriptor.policy.get_modes()
        self.requirements = {(b"event", b"run"): ResourceRequirement(b"control", modes),
                             (b"kv_write", b"power"): ResourceRequirement(
                                 b"control", (b"activity",) if activity else (b"exclusive",))}
        self.registration = self.registry.register_provider(self.provider, self.connection, [self.descriptor], self.requirements)

    def ready(self):
        action = self.registration.actions[0]
        return self.registry.ack_recovery(self.provider, self.connection, b"control", action.provider_epoch,
                                          operation_id=action.operation_id)

    def reserve(self, *, other=False, mode=b"exclusive", binding=b"", request_id=None):
        return self.registry.reserve(self.other if other else self.owner,
                                      self.other_connection if other else self.owner_connection,
                                      self.provider, b"control", mode, request_id or uuid.uuid4(), "Manual", binding)

    def active(self, **kwargs):
        result = self.reserve(**kwargs)
        return self.registry.ack_acquire(self.provider, self.connection, b"control", result.value.provider_epoch,
                                         result.value.claim_id).value

    def release(self, claim):
        return self.registry.release(claim.requester_uuid, claim.connection_id, claim.claim_id, uuid.uuid4())

    def released(self, claim, ok=True):
        return self.registry.ack_release(self.provider, self.connection, b"control", claim.provider_epoch,
                                         claim.claim_id, ok=ok).value

    def authorize(self, claim, endpoint=b"run", kind=b"event"):
        return self.registry.authorize(claim.requester_uuid, claim.connection_id, self.provider, kind, endpoint,
                                        [claim.claim_id], claim.server_epoch, operation_id=uuid.uuid4())


def test_provider_recovery_and_claim_activation_are_separate_barriers():
    h = Harness()
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_RECOVERING
    with pytest.raises(ResourceError):
        h.reserve()
    h.ready()
    claim = h.reserve().value
    assert claim.state == CLAIM_ACQUIRING
    with pytest.raises(ResourceError):
        h.authorize(claim)
    active = h.registry.ack_acquire(h.provider, h.connection, b"control", claim.provider_epoch, claim.claim_id).value
    assert active.state == CLAIM_ACTIVE
    assert h.authorize(active).claims == (active,)
    with pytest.raises(ResourceError) as exc:
        h.reserve(other=True)
    assert exc.value.code == E_RESOURCE_CONFLICT


@pytest.mark.parametrize("activity", [False, True])
def test_simultaneous_exclusive_or_activity_requests_have_exactly_one_winner(activity):
    h = Harness(activity=activity)
    h.ready()
    barrier = threading.Barrier(8)

    def attempt(_):
        barrier.wait()
        try:
            return h.registry.reserve(uuid.uuid4(), uuid.uuid4(), h.provider, b"control",
                                      b"activity" if activity else b"exclusive", uuid.uuid4())
        except ResourceError:
            return None

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(attempt, range(8)))
    assert sum(result is not None for result in results) == 1
    assert len(h.registry.get_status(h.provider, b"control").claims) == 1


def test_shared_claims_require_equal_binding_and_release_preserves_peer_authority():
    h = Harness(shared=True)
    h.ready()
    first = h.active(mode=b"shared", binding=b"configuration")
    second = h.active(mode=b"shared", binding=b"configuration", other=True)
    with pytest.raises(ResourceError):
        h.reserve(mode=b"shared", binding=b"different")
    with pytest.raises(ResourceError):
        h.reserve(mode=b"exclusive")
    with pytest.raises(ResourceError):
        h.authorize(first, b"power", b"kv_write")
    release = h.release(first)
    assert release.value.state == CLAIM_RELEASING
    assert h.authorize(second).claims == (second,)
    with pytest.raises(ResourceError):
        h.authorize(first)
    with pytest.raises(ResourceError):
        h.reserve(mode=b"shared", binding=b"configuration")
    assert h.released(first).state == CLAIM_RELEASED
    assert h.authorize(second).provider_epoch == second.provider_epoch
    assert h.reserve(mode=b"shared", binding=b"configuration").value.state == CLAIM_ACQUIRING


def test_activity_reservation_excludes_a_second_procedure_even_for_the_same_gui():
    h = Harness(activity=True)
    h.ready()
    request = uuid.uuid4()
    first = h.reserve(mode=b"activity", request_id=request)
    assert h.reserve(mode=b"activity", request_id=request).value == first.value
    with pytest.raises(ResourceError) as exc:
        h.reserve(mode=b"activity")
    assert exc.value.code == E_RESOURCE_CONFLICT
    h.registry.ack_acquire(h.provider, h.connection, b"control", first.value.provider_epoch, first.value.claim_id)
    with pytest.raises(ResourceError):
        h.reserve(mode=b"activity", other=True)


def test_activity_and_multiple_operators_coexist_without_matching_bindings():
    h = Harness(activity=True)
    h.ready()
    activity = h.active(mode=b"activity", binding=b"exposure")
    operator = h.active(mode=b"operator", binding=b"phase tuning", other=True)
    another = h.active(mode=b"operator", binding=b"stage adjustment", other=True)
    assert len(h.registry.get_status(h.provider, b"control").claims) == 3
    for claim in (activity, operator, another):
        assert h.authorize(claim).claims == (claim,)
    assert h.authorize(activity, b"power", b"kv_write").claims == (activity,)
    with pytest.raises(ResourceError):
        h.authorize(operator, b"power", b"kv_write")


def test_activity_can_start_with_operators_present_but_never_before_prior_activity_cleanup():
    h = Harness(activity=True)
    h.ready()
    operator = h.active(mode=b"operator", other=True)
    activity = h.active(mode=b"activity")
    h.release(activity)
    assert h.authorize(operator).claims == (operator,)
    joined = h.active(mode=b"operator", other=True)
    with pytest.raises(ResourceError):
        h.reserve(mode=b"activity")
    h.released(activity)
    successor = h.active(mode=b"activity")
    assert h.authorize(successor).claims == (successor,)
    assert h.authorize(joined).claims == (joined,)


def test_operator_cleanup_does_not_block_activity_or_other_operators():
    h = Harness(activity=True)
    h.ready()
    operator = h.active(mode=b"operator", other=True)
    h.release(operator)
    activity = h.active(mode=b"activity")
    joined = h.active(mode=b"operator", other=True)
    h.released(operator)
    assert h.authorize(activity).claims == (activity,)
    assert h.authorize(joined).claims == (joined,)
    with pytest.raises(ResourceError):
        h.authorize(operator)


def test_activity_owner_disconnect_preserves_operator_authority_and_retains_reservation():
    h = Harness(activity=True)
    h.ready()
    activity = h.active(mode=b"activity")
    operator = h.active(mode=b"operator", other=True)
    result = h.registry.disconnect(h.owner_connection)
    assert [action.claim_id for action in result.actions] == [activity.claim_id]
    assert h.authorize(operator).claims == (operator,)
    assert h.reserve(mode=b"operator", other=True).value.state == CLAIM_ACQUIRING
    with pytest.raises(ResourceError):
        h.reserve(mode=b"activity", other=True)


def test_failed_activity_cleanup_blocks_all_new_admissions():
    h = Harness(activity=True)
    h.ready()
    activity = h.active(mode=b"activity")
    h.release(activity)
    assert h.released(activity, ok=False).state == CLAIM_CLEANUP_FAILED
    for mode in (b"activity", b"operator"):
        with pytest.raises(ResourceError) as exc:
            h.reserve(mode=mode, other=True)
        assert exc.value.code == E_RESOURCE_CONFLICT


@pytest.mark.parametrize("mode", [b"shared", b"exclusive"])
def test_activity_resource_rejects_modes_from_other_policies(mode):
    h = Harness(activity=True)
    h.ready()
    with pytest.raises(ResourceError) as exc:
        h.reserve(mode=mode)
    assert exc.value.code == E_RESOURCE_INVALID


def test_endpoint_requirement_modes_must_be_declared_by_the_resource_policy():
    registry = ResourceRegistry()
    for descriptor, mode in ((ResourceDescriptor(b"control"), b"activity"),
                             (ResourceDescriptor(b"control", ActivityResourcePolicy()), b"exclusive")):
        with pytest.raises(ValueError, match="not supported"):
            registry.register_provider(uuid.uuid4(), uuid.uuid4(), [descriptor], {
                (b"event", b"run"): ResourceRequirement(b"control", (mode,)),
            })


def test_owner_connection_incarnation_is_part_of_the_grant():
    h = Harness()
    h.ready()
    claim = h.active()
    for owner, connection in ((h.other, h.owner_connection), (h.owner, uuid.uuid4())):
        with pytest.raises(ResourceError) as exc:
            h.registry.release(owner, connection, claim.claim_id, uuid.uuid4())
        assert exc.value.code == E_RESOURCE_NOT_OWNER
        with pytest.raises(ResourceError):
            h.registry.authorize(owner, connection, h.provider, b"event", b"run", [claim.claim_id], claim.server_epoch)
    with pytest.raises(ResourceError) as exc:
        h.registry.authorize(h.owner, h.owner_connection, h.provider, b"event", b"run", [claim.claim_id], uuid.uuid4())
    assert exc.value.code == E_RESOURCE_STALE


def test_logical_request_replay_never_duplicates_claims_or_resends_actions():
    h = Harness()
    h.ready()
    request = uuid.uuid4()
    first = h.reserve(request_id=request)
    replay = h.reserve(request_id=request)
    assert replay.value == first.value and replay.actions == ()
    with pytest.raises(ResourceError) as exc:
        h.reserve(request_id=request, binding=b"changed")
    assert exc.value.code == E_RESOURCE_REQUEST_CONFLICT
    release_request = uuid.uuid4()
    release = h.registry.release(h.owner, h.owner_connection, first.value.claim_id, release_request, b"done")
    assert len(release.actions) == 1
    assert h.registry.release(h.owner, h.owner_connection, first.value.claim_id, release_request, b"done").actions == ()
    h.released(first.value)
    assert h.reserve(request_id=request).value.state == CLAIM_RELEASED


def test_rejected_request_outcome_does_not_turn_into_success_after_conflict_clears():
    h = Harness()
    h.ready()
    held = h.active()
    rejected_id = uuid.uuid4()
    with pytest.raises(ResourceError) as before:
        h.reserve(other=True, request_id=rejected_id)
    h.release(held)
    h.released(held)
    with pytest.raises(ResourceError) as after:
        h.reserve(other=True, request_id=rejected_id)
    assert after.value.code == before.value.code
    assert h.reserve(other=True).value.state == CLAIM_ACQUIRING


def test_admission_failure_and_timeout_require_cleanup_before_readmission():
    h = Harness()
    h.ready()
    pending = h.reserve().value
    failed = h.registry.ack_acquire(h.provider, h.connection, b"control", pending.provider_epoch,
                                    pending.claim_id, ok=False, reason=b"setup failed")
    assert failed.value.state == CLAIM_RELEASING
    assert failed.actions[0].kind == b"release"
    h.now += 6
    h.registry.tick()
    assert h.registry.get_claim(pending.claim_id).state == CLAIM_CLEANUP_FAILED
    with pytest.raises(ResourceError):
        h.reserve(other=True)
    # Late admission may report its outcome, but cannot resurrect authority.
    late = h.registry.ack_acquire(h.provider, h.connection, b"control", pending.provider_epoch, pending.claim_id)
    assert late.value.state == CLAIM_CLEANUP_FAILED
    with pytest.raises(ResourceError):
        h.released(pending)
    recovery = h.registry.recover(h.provider, h.connection, b"control").actions[0]
    h.registry.ack_recovery(h.provider, h.connection, b"control", recovery.provider_epoch,
                            operation_id=recovery.operation_id)
    assert h.registry.get_claim(pending.claim_id).state == CLAIM_RELEASED
    assert h.reserve(other=True).value.state == CLAIM_ACQUIRING


def test_lease_expiry_revokes_without_freeing_and_renewal_does_not_resurrect():
    h = Harness()
    h.ready()
    claim = h.active()
    h.now += 9
    h.registry.renew(h.owner, h.owner_connection, claim.claim_id)
    h.now += 9
    assert h.registry.tick().actions == ()
    h.now += 2
    with pytest.raises(ResourceError):
        h.authorize(claim)
    with pytest.raises(ResourceError):
        h.registry.renew(h.owner, h.owner_connection, claim.claim_id)
    result = h.registry.tick()
    assert result.actions[0].kind == b"release"
    assert h.registry.get_claim(claim.claim_id).state == CLAIM_RELEASING
    with pytest.raises(ResourceError):
        h.reserve(other=True)


def test_owner_disconnect_revokes_only_its_shared_claim():
    h = Harness(shared=True)
    h.ready()
    first, second = h.active(mode=b"shared"), h.active(mode=b"shared", other=True)
    result = h.registry.disconnect(h.owner_connection)
    assert [action.claim_id for action in result.actions] == [first.claim_id]
    assert h.registry.get_claim(first.claim_id).state == CLAIM_RELEASING
    assert h.authorize(second).claims == (second,)


@pytest.mark.parametrize("mode", [b"exclusive", b"activity", b"operator"])
def test_provider_reconnect_requires_new_epoch_and_cleanup_recovery(mode):
    h = Harness(activity=mode != b"exclusive")
    h.ready()
    claim = h.active(mode=mode)
    assert h.registry.disconnect(h.connection).actions == ()
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_OFFLINE
    assert h.registry.get_claim(claim.claim_id).state == CLAIM_CLEANUP_FAILED
    old_connection = h.connection
    h.connection = uuid.uuid4()
    h.registration = h.registry.register_provider(h.provider, h.connection, [h.descriptor], h.requirements)
    action = h.registration.actions[0]
    assert action.provider_epoch != claim.provider_epoch
    with pytest.raises(ResourceError):
        h.registry.ack_release(h.provider, old_connection, b"control", claim.provider_epoch, claim.claim_id)
    h.ready()
    assert h.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED
    with pytest.raises(ResourceError):
        h.authorize(claim)
    assert h.reserve(mode=mode).value.provider_epoch == action.provider_epoch


def test_old_recovery_ack_cannot_complete_a_new_recovery_attempt():
    h = Harness()
    old = h.registration.actions[0]
    h.now += 6
    h.registry.tick()
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_FAILED
    newer = h.registry.recover(h.provider, h.connection, b"control").actions[0]
    with pytest.raises(ResourceError):
        h.registry.ack_recovery(h.provider, h.connection, b"control", old.provider_epoch, operation_id=old.operation_id)
    h.registry.ack_recovery(h.provider, h.connection, b"control", newer.provider_epoch, operation_id=newer.operation_id)
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_READY


def test_recovery_cannot_supersede_a_pending_callback_but_failure_can_be_retried():
    h = Harness()
    first = h.registration.actions[0]
    before = h.registry.get_status(h.provider, b"control")
    with pytest.raises(ResourceError) as exc:
        h.registry.recover(h.provider, h.connection, b"control")
    assert exc.value.code == E_RESOURCE_CONFLICT
    assert h.registry.get_status(h.provider, b"control") == before
    h.registry.ack_recovery(h.provider, h.connection, b"control", first.provider_epoch,
                            ok=False, reason=b"Equipment remains unknown.", operation_id=first.operation_id)
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_FAILED
    second = h.registry.recover(h.provider, h.connection, b"control").actions[0]
    assert second.operation_id != first.operation_id
    with pytest.raises(ResourceError):
        h.registry.ack_recovery(h.provider, h.connection, b"control", first.provider_epoch,
                                operation_id=first.operation_id)
    h.registry.ack_recovery(h.provider, h.connection, b"control", second.provider_epoch,
                            operation_id=second.operation_id)
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_READY


def test_explicit_recovery_clears_failed_cleanup_only_after_ack():
    h = Harness()
    h.ready()
    claim = h.active()
    h.release(claim)
    h.released(claim, ok=False)
    recovery = h.registry.recover(h.provider, h.connection, b"control")
    with pytest.raises(ResourceError):
        h.reserve(other=True)
    action = recovery.actions[0]
    h.registry.ack_recovery(h.provider, h.connection, b"control", action.provider_epoch, operation_id=action.operation_id)
    assert h.registry.get_claim(claim.claim_id).state == CLAIM_RELEASED
    assert h.reserve(other=True).value.state == CLAIM_ACQUIRING


def test_registration_refresh_preserves_active_claim_and_never_weakens_protection():
    h = Harness()
    h.ready()
    claim = h.active()
    refreshed = h.registry.register_provider(h.provider, h.connection, [h.descriptor], h.requirements)
    assert refreshed.actions == ()
    assert h.authorize(claim).claims == (claim,)
    assert h.registry.is_protected(h.provider, b"event", b"run")
    with pytest.raises(ResourceError):
        h.registry.register_provider(h.provider, h.connection, [h.descriptor], {})
    with pytest.raises(ResourceError):
        h.registry.register_provider(h.provider, h.connection, [], {})
    with pytest.raises(ResourceError):
        h.registry.register_provider(h.provider, uuid.uuid4(), [h.descriptor], h.requirements)
    assert h.authorize(claim).claims == (claim,)


def test_authority_restarts_invalidate_old_claim_ids_without_restoration():
    h = Harness()
    h.ready()
    claim = h.active()
    restarted = ResourceRegistry()
    assert restarted.server_epoch != claim.server_epoch
    with pytest.raises(ResourceError):
        restarted.get_claim(claim.claim_id)


def test_provider_fault_revokes_shared_holders_and_requires_explicit_recovery():
    h = Harness(shared=True)
    h.ready()
    first, second = h.active(mode=b"shared"), h.active(mode=b"shared", other=True)
    result = h.registry.set_unavailable(h.provider, h.connection, b"control", b"Interlock opened.")
    assert result.value.state == RESOURCE_FAILED
    assert {action.claim_id for action in result.actions} == {first.claim_id, second.claim_id}
    for claim in (first, second):
        with pytest.raises(ResourceError):
            h.authorize(claim)
        h.released(claim)
    with pytest.raises(ResourceError):
        h.reserve()
    action = h.registry.recover(h.provider, h.connection, b"control").actions[0]
    h.registry.ack_recovery(h.provider, h.connection, b"control", action.provider_epoch,
                            operation_id=action.operation_id)
    assert h.reserve().value.state == CLAIM_ACQUIRING


def test_acknowledgment_deadlines_are_enforced_without_waiting_for_tick():
    h = Harness()
    action = h.registration.actions[0]
    h.now += 6
    with pytest.raises(ResourceError):
        h.registry.ack_recovery(h.provider, h.connection, b"control", action.provider_epoch,
                                operation_id=action.operation_id)
    assert h.registry.get_status(h.provider, b"control").state == RESOURCE_FAILED
    action = h.registry.recover(h.provider, h.connection, b"control").actions[0]
    h.registry.ack_recovery(h.provider, h.connection, b"control", action.provider_epoch,
                            operation_id=action.operation_id)
    pending = h.reserve().value
    h.now += 6
    late = h.registry.ack_acquire(h.provider, h.connection, b"control", pending.provider_epoch, pending.claim_id)
    assert late.value.state == CLAIM_RELEASING
    assert late.actions[0].kind == b"release"
    h.now += 6
    with pytest.raises(ResourceError):
        h.released(pending)
    assert h.registry.get_claim(pending.claim_id).state == CLAIM_CLEANUP_FAILED


def test_large_shared_bindings_and_fault_reasons_remain_publishable_during_revocation():
    h = Harness(shared=True)
    h.ready()
    claims = []
    for _ in range(5):
        result = h.registry.reserve(uuid.uuid4(), uuid.uuid4(), h.provider, b"control", b"shared",
                                     uuid.uuid4(), binding=b"x" * 8000)
        claims.append(h.registry.ack_acquire(h.provider, h.connection, b"control", result.value.provider_epoch,
                                              result.value.claim_id).value)
    assert len(h.registry.get_status(h.provider, b"control").encode()) < 65535
    fault = h.registry.set_unavailable(h.provider, h.connection, b"control", b"failure details " * 500)
    assert len(fault.actions) == len(claims)
    assert len(fault.value.encode()) < 65535
    assert len(fault.value.reason) <= 1024
    assert all(len(claim.reason) <= 1024 for claim in fault.value.claims)
    for action in fault.actions:
        assert action.encode()
        result = h.registry.ack_release(h.provider, h.connection, b"control", action.provider_epoch,
                                        action.claim_id, ok=False, reason=b"cleanup details " * 500)
        assert result.value.state == CLAIM_CLEANUP_FAILED
    assert h.registry.get_status(h.provider, b"control").encode()


def test_admission_reserves_terminal_reason_space_before_mutating_claims():
    h = Harness(shared=True)
    h.ready()
    accepted = []
    for _ in range(12):
        try:
            result = h.registry.reserve(uuid.uuid4(), uuid.uuid4(), h.provider, b"control", b"shared",
                                         uuid.uuid4(), binding=b"x" * 8000)
            accepted.append(result.value)
        except ResourceError:
            break
    else:
        pytest.fail("Unbounded claim status was admitted.")
    assert len(h.registry.get_status(h.provider, b"control").claims) == len(accepted)
    fault = h.registry.set_unavailable(h.provider, h.connection, b"control", b"x" * 100000)
    assert fault.value.encode()
    assert len(fault.actions) == len(accepted)
