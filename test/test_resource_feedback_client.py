"""Protected progress keeps the native event surface and works through DDS."""

import queue
from types import SimpleNamespace
import uuid

import mt_events

from ipi_ecs.dds.magics import EVENT_IN_PROGRESS, EVENT_OK, EVENT_PENDING
from ipi_ecs.dds.resource_client import _ProtectedEvent, _ResourceOperation
from ipi_ecs.dds.types import ByteTypeSpecifier

from test_resource_client import EventOwner, Harness
from test_resource_integration import network, _await, _claim, _provider, _requester


def test_command_feedback_notifies_data_and_is_ignored_after_completion():
    operation = _ResourceOperation()
    updates = mt_events.EventConsumer()
    operation.on_data().bind(updates, "changed")
    operation._feedback(b"Saving captures")
    assert updates.get(block=False) == "changed"
    assert operation.get_reason() == b"Saving captures"
    assert operation.get_last_update() >= operation.get_time_initiated()
    assert operation.is_in_progress()
    operation._ret(b"saved")
    assert updates.get(block=False) == "changed"
    finished = operation.get_last_update()
    operation._feedback(b"Late progress")
    assert updates.get(block=False) is None
    assert operation.get_last_update() == finished
    assert operation.get_result() == b"saved"
    assert operation.get_reason() == b""


def test_event_feedback_updates_only_its_target_and_retains_native_timing():
    owner = EventOwner()
    first, second = uuid.uuid4(), uuid.uuid4()
    event = _ProtectedEvent(owner, b"run", [first, second], b"", ByteTypeSpecifier(),
                            [owner.claim(first), owner.claim(second)])
    owner.operations[first]._feedback(b"Importing 500 captures")
    assert event.get_states() == {
        first: (EVENT_IN_PROGRESS, b"Importing 500 captures"),
        second: (EVENT_PENDING, None),
    }
    assert event.get_last_update() == (owner.operations[first].get_last_update(), first)
    owner.operations[first]._ret(b"first complete")
    snapshot = event.get_states()
    owner.operations[first]._feedback(b"Late first progress")
    assert event.get_states() == snapshot
    owner.operations[second]._feedback(b"Finalizing")
    assert event.get_state(first) == EVENT_OK
    assert event.get_last_update()[1] == second
    assert event.is_in_progress()
    owner.operations[second]._ret(b"second complete")
    assert event.get_event_state() == EVENT_OK


def test_feedback_arriving_before_event_attaches_is_replayed():
    class ImmediateOwner(EventOwner):
        def command(self, *args):
            operation = super().command(*args)
            operation._feedback(b"Already preparing")
            return operation

    owner = ImmediateOwner()
    target = uuid.uuid4()
    event = _ProtectedEvent(owner, b"run", [target], b"", ByteTypeSpecifier(), [owner.claim(target)])
    assert event.get_states() == {target: (EVENT_IN_PROGRESS, b"Already preparing")}


def test_outbound_operation_tracking_discards_feedback_on_disconnect_and_completion():
    h = Harness()
    claim = SimpleNamespace(is_active=lambda: True, get_owner=h.owner.get_uuid, get_uuid=uuid.uuid4)
    operation = h.owner.command(b"event", uuid.uuid4(), b"run", b"", [claim])
    h.owner.feedback(operation.get_uuid(), b"working")
    assert operation.get_reason() == b"working"
    h.client.requests[-1][3].call(b"done")
    h.owner.feedback(operation.get_uuid(), b"late")
    assert operation.get_state() == "complete" and operation.get_reason() == b""
    pending = h.owner.command(b"event", uuid.uuid4(), b"run", b"", [claim])
    h.client.disconnect()
    assert pending.get_state() == "failed"
    reason = pending.get_reason()
    h.set_negotiated()
    h.owner.feedback(pending.get_uuid(), b"old connection progress")
    assert pending.get_reason() == reason


def test_incoming_progress_uses_protected_feedback_and_stops_after_return():
    h = Harness()
    h.add()
    h.command(h.active())
    handle = h.calls[-1][2]
    operation_id = handle.get_context().get_uuid()
    handle.feedback("Saving captures")
    requester, kind, fields, _completion = h.client.requests[-1]
    assert requester == h.provider and kind == b"feedback"
    assert fields[2:] == (operation_id.bytes, b"Saving captures")
    handle.ret(b"complete")
    count = len(h.client.requests)
    assert handle.feedback(b"Too late") is None
    assert len(h.client.requests) == count


def test_protected_event_feedback_crosses_live_dds_and_keeps_completion_separate(network):
    incoming = queue.Queue()

    def operate(_requester_id, _payload, handle):
        handle.get_context().begin()
        incoming.put(handle)

    provider = _provider(network, on_operate=operate)
    _await(provider.registered)
    owner = _requester(network, "Progress owner", provider)
    claim = _claim(owner)
    event = owner.event.call(b"capture", target=[provider.uuid], claims=[claim])
    handle = incoming.get(timeout=5)
    updates = mt_events.EventConsumer()
    event.on_data().bind(updates, "progress")
    before = event.get_last_update()[0]
    _await(handle.feedback(b"Importing capture 250 of 500"))
    assert updates.get(timeout=5) == "progress"
    assert event.get_states() == {provider.uuid: (EVENT_IN_PROGRESS, b"Importing capture 250 of 500")}
    assert event.get_last_update()[0] >= before
    assert event.get_last_update()[1] == provider.uuid
    assert event.is_in_progress()
    handle.ret(b"saved")
    assert _await(event) is event
    assert event.get_states() == {provider.uuid: (EVENT_OK, b"saved")}
    _await(claim.release())
