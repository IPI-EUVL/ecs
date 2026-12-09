"""Protected-command progress is routed only between its original peers."""

import uuid

import pytest
import segment_bytes

from ipi_ecs.dds.magics import MAGIC_RESOURCE_FEEDBACK
from ipi_ecs.dds.resources import ResourceCommandContext

from test_resource_server import Connection, Harness, Reply


def pending_command():
    harness = Harness()
    harness.ready()
    claim = harness.claim()
    result = harness.command(claim, op=b"event")
    outgoing = harness.provider_connection.sent[-1]
    context = ResourceCommandContext.decode(segment_bytes.decode(outgoing.packet[1:])[2])
    return harness, result, outgoing, context


def feedback(harness, context, reason=b"Importing captures", **kwargs):
    return harness.request(
        b"feedback", context.operation_id.bytes, reason,
        requester=kwargs.get("requester", harness.provider),
        connection=kwargs.get("connection", harness.provider_connection),
    )


def test_protected_progress_reaches_original_requester_without_completing_command():
    h, result, outgoing, context = pending_command()
    response = feedback(h, context)
    assert response.results == [b"\x00"]
    assert not result.results
    assert h.owner_connection.messages == [bytes([MAGIC_RESOURCE_FEEDBACK]) + segment_bytes.encode([
        h.owner.bytes, context.operation_id.bytes, b"Importing captures",
    ])]
    assert not h.other_connection.messages and not h.provider_connection.messages
    outgoing.finish(b"\x00finished")
    assert result.results == [b"\x00finished"]


def test_feedback_rejects_a_different_registered_provider_even_on_same_connection():
    h, _result, _outgoing, context = pending_command()
    h.other_connection.close()
    h.server.find_subsystem(s_uuid=h.other).bind_client(h.provider_connection)
    assert h.server.validate_requester(h.provider_connection, h.other)
    response = feedback(h, context, requester=h.other)
    assert response.results[0][0] == 1
    assert not h.owner_connection.messages


def test_feedback_rejects_forged_provider_and_new_provider_connection():
    h, _result, _outgoing, context = pending_command()
    assert feedback(h, context, connection=h.other_connection).results[0][0] == 1
    replacement = Connection()
    h.provider_connection.close()
    h.server.find_subsystem(s_uuid=h.provider).bind_client(replacement)
    assert h.server.validate_requester(replacement, h.provider)
    assert feedback(h, context, connection=replacement).results[0][0] == 1
    assert feedback(h, context).results[0][0] == 1
    assert not h.owner_connection.messages


@pytest.mark.parametrize("replaced", [False, True])
def test_feedback_never_leaks_to_reconnected_or_disconnected_requester(replaced):
    h, _result, _outgoing, context = pending_command()
    replacement = Connection()
    h.owner_connection.close()
    if replaced:
        h.server.find_subsystem(s_uuid=h.owner).bind_client(replacement)
        assert h.server.validate_requester(replacement, h.owner)
    assert feedback(h, context).results[0][0] == 1
    assert not h.owner_connection.messages and not replacement.messages


def test_feedback_rejects_finished_unknown_and_lifecycle_operations():
    h, _result, outgoing, context = pending_command()
    outgoing.finish()
    assert feedback(h, context).results[0][0] == 1
    unknown = h.request(b"feedback", uuid.uuid4().bytes, b"unknown",
                        requester=h.provider, connection=h.provider_connection)
    assert unknown.results[0][0] == 1
    assert not h.owner_connection.messages


def test_feedback_validates_authority_session_and_payload_bounds():
    h, _result, _outgoing, context = pending_command()
    for epoch, connection_id in ((uuid.uuid4(), h.provider_connection.connection_id),
                                 (h.resources.registry.server_epoch, uuid.uuid4())):
        response = Reply()
        h.resources.handle_request(h.provider_connection, response, segment_bytes.encode([
            b"feedback", h.provider.bytes, epoch.bytes, connection_id.bytes,
            context.operation_id.bytes, b"progress",
        ]))
        assert response.results[0][0] == 1
    assert feedback(h, context, b"x" * 16385).results[0][0] == 1
    assert not h.owner_connection.messages


def test_progress_during_cancellation_does_not_extend_its_deadline():
    h, _result, _outgoing, context = pending_command()
    cancellation = h.request(b"cancel", context.operation_id.bytes, b"stop")
    h.now += 29
    assert feedback(h, context, b"Draining captures").results == [b"\x00"]
    assert not cancellation.results
    h.now += 2
    h.resources.tick()
    assert len(cancellation.results) == 1
    assert cancellation.results[0][0] == 1
    assert b"timed out" in cancellation.results[0]
