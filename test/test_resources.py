from dataclasses import FrozenInstanceError, replace
import uuid

import pytest
import segment_bytes

from ipi_ecs.dds.resources import (
    CLAIM_ACTIVE, RESOURCE_READY, ActivityResourcePolicy, ExclusiveResourcePolicy, ResourceAction,
    ResourceClaimInfo, ResourceCommandContext, ResourceDescriptor,
    ResourceRequirement, ResourceStatus, SharedExclusiveResourcePolicy,
    decode_policy, decode_segments,
)


def claim():
    return ResourceClaimInfo(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), b"control",
                             uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "Manual control",
                             b"shared", CLAIM_ACTIVE, b"", b"\x00configuration\xff")


def records():
    value = claim()
    return (
        ResourceDescriptor(b"control"),
        ResourceDescriptor(b"control", SharedExclusiveResourcePolicy()),
        ResourceDescriptor(b"control", ActivityResourcePolicy()),
        ResourceRequirement(b"control", (b"shared", b"exclusive")),
        ResourceRequirement(b"control", (b"activity", b"operator")),
        value,
        replace(value, mode=b"activity"),
        replace(value, mode=b"operator"),
        ResourceStatus(value.provider_uuid, ResourceDescriptor(b"control", SharedExclusiveResourcePolicy()),
                       value.server_epoch, value.provider_epoch, RESOURCE_READY, claims=(value,), revision=12),
        ResourceAction(b"acquire", value.provider_uuid, value.provider_epoch, value.resource_name, value),
        ResourceAction(b"recover", value.provider_uuid, value.provider_epoch, value.resource_name,
                       server_epoch=value.server_epoch),
        ResourceCommandContext(value.server_epoch, value.provider_epoch, uuid.uuid4(), value.requester_uuid,
                               (value,), b"event", b"acquire_samples"),
    )


@pytest.mark.parametrize("record", records())
def test_resource_records_round_trip_native_wire_and_public_dict(record):
    assert type(record).decode(record.encode()) == record
    assert type(record).from_dict(record.to_dict()) == record
    with pytest.raises(FrozenInstanceError):
        record.unexpected = True


@pytest.mark.parametrize("record", records())
def test_resource_records_reject_bad_version_extra_field_and_truncation(record):
    encoded = record.encode()
    fields = segment_bytes.decode(encoded)
    fields[0] = b"\x02"
    with pytest.raises(ValueError, match="version"):
        type(record).decode(segment_bytes.encode(fields))
    with pytest.raises(ValueError):
        type(record).decode(encoded + segment_bytes.encode([b"extra"]))
    with pytest.raises(ValueError):
        type(record).decode(encoded[:-1])


@pytest.mark.parametrize("payload", [b"\x00", b"\x00\x08short", b"\x00\x00\xff"])
def test_resource_framing_rejects_incomplete_headers_and_bodies(payload):
    with pytest.raises(ValueError, match="Truncated"):
        decode_segments(payload)


@pytest.mark.parametrize("name", [b"", b" leading", b"trailing ", b"line\nbreak", b"\xff", "text", b"a" * 257])
def test_resource_names_are_bounded_trimmed_utf8_bytes(name):
    with pytest.raises(ValueError):
        ResourceDescriptor(name)


def test_policies_define_explicit_modes_and_binding_compatibility():
    exclusive = ExclusiveResourcePolicy()
    shared = SharedExclusiveResourcePolicy()
    assert exclusive.get_modes() == (b"exclusive",)
    assert not exclusive.compatible(b"exclusive", b"", b"exclusive", b"")
    assert shared.compatible(b"shared", b"same", b"shared", b"same")
    assert not shared.compatible(b"shared", b"one", b"shared", b"two")
    assert not shared.compatible(b"exclusive", b"same", b"shared", b"same")
    with pytest.raises(ValueError):
        ResourceRequirement(b"control", (b"exclusive", b"exclusive"))
    with pytest.raises(ValueError):
        ResourceRequirement(b"control", (b"invented",))


@pytest.mark.parametrize("requested", [b"activity", b"operator", b"shared", b"exclusive"])
@pytest.mark.parametrize("held", [b"activity", b"operator", b"shared", b"exclusive"])
def test_activity_policy_admits_one_activity_and_independent_operators(requested, held):
    policy = ActivityResourcePolicy()
    expected = requested in policy.get_modes() and held in policy.get_modes() and (
        requested != b"activity" or held != b"activity")
    assert policy.get_modes() == (b"activity", b"operator")
    assert policy.compatible(requested, b"first session", held, b"second session") == expected
    assert policy.compatible_while_releasing(requested, b"first", held, b"second") == expected


def test_existing_policies_keep_their_conservative_release_barrier():
    assert not ExclusiveResourcePolicy().compatible_while_releasing(b"exclusive", b"", b"exclusive", b"")
    assert not SharedExclusiveResourcePolicy().compatible_while_releasing(b"shared", b"same", b"shared", b"same")


def test_unknown_resource_policies_and_modes_fail_closed():
    with pytest.raises(ValueError, match="policy"):
        decode_policy(b"future_policy")
    with pytest.raises(ValueError, match="policy"):
        ResourceDescriptor.decode(segment_bytes.encode([b"\x01", b"control", b"future_policy"]))
    with pytest.raises(ValueError, match="mode"):
        ResourceRequirement(b"control", (bytearray(b"activity"),))


def test_resource_status_rejects_claim_modes_not_declared_by_its_policy():
    value = replace(claim(), mode=b"activity")
    with pytest.raises(ValueError, match="mode"):
        ResourceStatus(value.provider_uuid, ResourceDescriptor(b"control"), value.server_epoch,
                       value.provider_epoch, RESOURCE_READY, claims=(value,))


def test_command_context_cannot_mix_requesters_epochs_or_inactive_claims():
    value = claim()
    context = ResourceCommandContext(value.server_epoch, value.provider_epoch, uuid.uuid4(), value.requester_uuid,
                                     (value,), b"kv_write", b"power")
    assert context.get_claim_ids() == (value.claim_id,)
    assert context.get_operation_uuid() == context.get_operation_id()
    for update in ({"requester_uuid": uuid.uuid4()}, {"server_epoch": uuid.uuid4()},
                   {"provider_epoch": uuid.uuid4()}, {"claims": (replace(value, state=b"released"),)},
                   {"claims": (value, value)}, {"kind": b"unknown"}):
        with pytest.raises(ValueError):
            replace(context, **update)


def test_resource_action_epoch_is_inferred_only_from_matching_claim():
    value = claim()
    action = ResourceAction(b"release", value.provider_uuid, value.provider_epoch, value.resource_name, value)
    assert action.server_epoch == value.server_epoch
    with pytest.raises(ValueError):
        replace(action, provider_epoch=uuid.uuid4())
    with pytest.raises(ValueError):
        ResourceAction(b"recover", value.provider_uuid, value.provider_epoch, value.resource_name)
