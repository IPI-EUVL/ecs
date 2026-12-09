"""Resource authority tests through real loopback DDS client/server sockets."""

import queue
import threading
import time
from types import SimpleNamespace
import uuid

import mt_events
import pytest
import segment_bytes

from ipi_ecs.dds.client import DDSClient
from ipi_ecs.dds.resources import (
    CLAIM_ACTIVE,
    CLAIM_RELEASED,
    RESOURCE_EXCLUSIVE,
    RESOURCE_OFFLINE,
    RESOURCE_READY,
    RESOURCE_SHARED,
    ResourceRequirement,
    SharedExclusiveResourcePolicy,
)
from ipi_ecs.dds.server import _DDSServer


class _Logger:
    def log(self, *_args, **_kwargs):
        pass


def _outcome(operation, timeout=5):
    """Subscribe without polling; retained completion also handles fast replies."""
    completion = operation.after() if hasattr(operation, "after") else operation
    result = []
    finished = threading.Event()

    def success(*args, **kwargs):
        result.append((True, args, kwargs))
        finished.set()

    def failure(*args, **kwargs):
        result.append((False, args, kwargs))
        finished.set()

    completion.then(success).catch(failure)
    assert finished.wait(timeout), "DDS operation did not complete within the test deadline"
    assert len(result) == 1, result
    return result[0]


def _await(operation):
    ok, args, kwargs = _outcome(operation)
    assert ok, (args, kwargs)
    assert not kwargs, kwargs
    return args[0] if args else None


def _rejected(operation):
    ok, args, kwargs = _outcome(operation)
    assert not ok, (args, kwargs)
    assert kwargs.get("reason") or args, "Rejection omitted its reason"
    return kwargs.get("reason", args)


def _close(client):
    finished = threading.Event()
    errors = []

    def close():
        try:
            client.close()
        except Exception as exc:
            errors.append(exc)
        finally:
            finished.set()

    worker = threading.Thread(target=close, daemon=True)
    worker.start()
    assert finished.wait(5), "DDS client did not close cleanly"
    assert not errors, errors


@pytest.fixture
def network():
    logger = _Logger()
    server = _DDSServer("127.0.0.1", port=0, logger=logger)
    server.start()
    # DDS has no public bound-address accessor; port 0 avoids a reserve/bind race.
    port = server._DDSServer__server._TCPServer__socket.getsockname()[1]
    peers = []

    def peer(name, subsystem_id=None):
        client = DDSClient(uuid.uuid4(), "127.0.0.1", logger=logger, port=port)
        peers.append(client)
        ready = threading.Event()
        client.add_connection_epoch_listener(lambda event: ready.set() if event.ready else None)
        assert ready.wait(5), "DDS connection did not become ready"
        subsystem_id = subsystem_id or uuid.uuid4()
        handle = client.register_subsystem(name, subsystem_id)
        return SimpleNamespace(client=client, handle=handle, uuid=subsystem_id)

    def remove(peer):
        _close(peer.client)
        peers.remove(peer.client)

    yield SimpleNamespace(server=server, peer=peer, remove=remove)
    for client in reversed(peers):
        _close(client)
    server.close()


def _provider(network, *, on_release=None, on_recover=None, on_operate=None, subsystem_id=None):
    peer = network.peer("Resource provider", subsystem_id)
    resource = peer.handle.add_resource(b"instrument")
    resource.set_policy(SharedExclusiveResourcePolicy())
    resource.on_recover(on_recover or (lambda _action, handle: handle.ret()))
    resource.on_claim(lambda _requester, _claim, handle: handle.ret())
    resource.on_release(on_release or (lambda _claim, _reason, handle: handle.ret()))

    value = peer.handle.get_kv_property(b"setting")
    value.value = b"initial"
    value.set_write_resources([ResourceRequirement(b"instrument", (RESOURCE_SHARED, RESOURCE_EXCLUSIVE))])

    event_calls = []
    event = peer.handle.add_event_handler(b"operate")
    event.set_resources([ResourceRequirement(b"instrument", (RESOURCE_SHARED, RESOURCE_EXCLUSIVE))])

    def operate(requester, payload, handle):
        handle.get_context().begin()
        event_calls.append((requester, payload))
        handle.ret(b"result:" + payload)

    event.on_called(on_operate or operate)
    peer.resource = resource
    peer.value = value
    peer.event_calls = event_calls
    peer.registered = peer.handle.register_resources()
    return peer


def _requester(network, name, provider):
    peer = network.peer(name)
    peer.event = peer.handle.add_event_provider(b"operate")
    _await(peer.handle.register_resources())
    peer.remote = _await(peer.handle.get_resource(provider.uuid, b"instrument"))
    return peer


def _claim(peer, mode=RESOURCE_EXCLUSIVE):
    claim = peer.remote.claim(mode=mode, purpose="integration test", binding=b"same setup")
    assert _await(claim) is claim
    assert claim.get_state() == CLAIM_ACTIVE
    return claim


def _event_value(result, provider_uuid):
    # Native event handles expose per-target results; resource operations may
    # expose the single provider's result directly.
    return result.get_result(provider_uuid) if hasattr(result, "get_result") else result


def test_shared_claims_keep_independent_authority_and_exclude_exclusive(network):
    provider = _provider(network)
    _await(provider.registered)
    first = _requester(network, "First owner", provider)
    second = _requester(network, "Second owner", provider)
    first_claim = _claim(first, RESOURCE_SHARED)
    second_claim = _claim(second, RESOURCE_SHARED)

    _rejected(first.remote.claim(mode=RESOURCE_EXCLUSIVE))
    _await(first.handle.set_kv(provider.uuid, b"setting", b"first", claims=[first_claim]))
    _await(first_claim.release())
    assert first_claim.get_state() == CLAIM_RELEASED

    # Releasing A must not change B's token or prevent B's protected commands.
    assert second_claim.is_active()
    _await(second.handle.set_kv(provider.uuid, b"setting", b"second", claims=[second_claim]))
    assert provider.value.value == b"second"
    _rejected(first.remote.claim(mode=RESOURCE_EXCLUSIVE))
    _await(second_claim.release())
    exclusive = _claim(first)
    _await(exclusive.release())


def test_protected_kv_and_events_reject_missing_and_wrong_owner_claims(network):
    provider = _provider(network)
    _await(provider.registered)
    owner = _requester(network, "Owner", provider)
    stranger = _requester(network, "Other owner", provider)
    claim = _claim(owner)

    # Legacy messages contain no credentials and cannot bypass protection.
    _rejected(owner.handle.set_kv(provider.uuid, b"setting", b"legacy"))
    _rejected(owner.event.call(b"legacy", target=[provider.uuid]))
    # The public SDK also refuses somebody else's otherwise active handle.
    _rejected(stranger.handle.set_kv(provider.uuid, b"setting", b"wrong", claims=[claim]))
    _rejected(stranger.event.call(b"wrong", target=[provider.uuid], claims=[claim]))

    # Bypass the SDK handle check to prove the broker checks ownership too.
    version, server_epoch, connection_id = segment_bytes.decode(
        _await(stranger.client.resource_request(stranger.uuid, b"capabilities"))
    )
    assert version == b"1"
    for kind, endpoint in ((b"kv_set", b"setting"), (b"event", b"operate")):
        fields = (
            server_epoch, connection_id,
            provider.uuid.bytes, endpoint, segment_bytes.encode([claim.get_uuid().bytes]),
            claim.get_info().get_server_epoch().bytes, uuid.uuid4().bytes, b"forged",
        )
        reason = _rejected(stranger.client.resource_request(stranger.uuid, kind, fields))
        assert "another requester or connection" in str(reason)

    assert provider.value.value == b"initial"
    assert provider.event_calls == []
    _await(owner.handle.set_kv(provider.uuid, b"setting", b"authorized", claims=[claim]))
    result = _await(owner.event.call(b"authorized", target=[provider.uuid], claims=[claim]))
    assert _event_value(result, provider.uuid) == b"result:authorized"
    assert provider.event_calls == [(owner.uuid, b"authorized")]
    _await(claim.release())


def test_provider_release_acknowledgment_is_required_before_reuse(network):
    releases = queue.Queue()
    provider = _provider(network, on_release=lambda claim, reason, handle: releases.put((claim, reason, handle)))
    _await(provider.registered)
    owner = _requester(network, "Owner", provider)
    next_owner = _requester(network, "Next owner", provider)
    claim = _claim(owner)

    release = claim.release(b"test cleanup")
    released_claim, reason, handle = releases.get(timeout=5)
    assert released_claim.get_uuid() == claim.get_uuid()
    assert reason == b"test cleanup"
    assert release.is_in_progress()
    _rejected(next_owner.remote.claim())
    _rejected(owner.handle.set_kv(provider.uuid, b"setting", b"too late", claims=[claim]))

    handle.ret()
    _await(release)
    next_claim = _claim(next_owner)
    next_release = next_claim.release()
    _, _, handle = releases.get(timeout=5)
    handle.ret()
    _await(next_release)


def test_release_invalidates_queued_work_and_waits_for_its_completion(network):
    queued = queue.Queue()
    release_requested = threading.Event()

    def release(_claim, _reason, handle):
        release_requested.set()
        handle.ret()

    provider = _provider(
        network,
        on_release=release,
        on_operate=lambda _requester, _payload, handle: queued.put(handle),
    )
    _await(provider.registered)
    owner = _requester(network, "Owner", provider)
    next_owner = _requester(network, "Next owner", provider)
    claim = _claim(owner)
    operation = owner.event.call(b"queued", target=[provider.uuid], claims=[claim])
    incoming = queued.get(timeout=5)
    context = incoming.get_context()

    retiring = claim.release()
    assert release_requested.wait(5)
    assert retiring.is_in_progress()
    assert context.is_cancelled()
    with pytest.raises(RuntimeError, match="cancelled|active"):
        context.begin()
    _rejected(next_owner.remote.claim())

    # A provider's cleanup ACK cannot free the claim until accepted work ends.
    incoming.fail(b"Queued command cancelled before execution")
    _rejected(operation)
    _await(retiring)
    next_claim = _claim(next_owner)
    _await(next_claim.release())


def test_provider_reconnect_requires_recovery_and_rejects_old_claim(network):
    provider = _provider(network)
    _await(provider.registered)
    owner = _requester(network, "Owner", provider)
    old_claim = _claim(owner)
    provider_id = provider.uuid
    old_epoch = old_claim.get_info().get_provider_epoch()
    network.remove(provider)

    deadline = time.monotonic() + 5
    while _await(owner.remote.get_status()).get_state() != RESOURCE_OFFLINE:
        assert time.monotonic() < deadline, "Provider disconnection was not observed"
        threading.Event().wait(0.01)

    recovery = queue.Queue()
    replacement = _provider(
        network, subsystem_id=provider_id,
        on_recover=lambda action, handle: recovery.put((action, handle)),
    )
    action, handle = recovery.get(timeout=5)
    assert action.get_provider_epoch() != old_epoch
    _rejected(owner.remote.claim())
    _rejected(owner.handle.set_kv(provider_id, b"setting", b"stale", claims=[old_claim]))
    assert replacement.value.value == b"initial"

    handle.ret()
    _await(replacement.registered)
    assert _await(owner.remote.get_status()).get_state() == RESOURCE_READY
    _rejected(owner.handle.set_kv(provider_id, b"setting", b"still stale", claims=[old_claim]))
    new_claim = _claim(owner)
    assert new_claim.get_info().get_provider_epoch() != old_epoch
    _await(owner.handle.set_kv(provider_id, b"setting", b"new owner", claims=[new_claim]))
    assert replacement.value.value == b"new owner"
    _await(new_claim.release())


def test_resource_discovery_and_status_pushes_reach_descriptor_handles(network):
    provider = _provider(network)
    _await(provider.registered)
    owner = _requester(network, "Owner", provider)
    observer = _requester(network, "Observer", provider)

    descriptors = _await(observer.handle.get_resources(provider.uuid))
    assert descriptors == (provider.resource.get_descriptor(),)
    descriptor = _await(observer.handle.get_resource_desc(provider.uuid, b"instrument"))
    assert descriptor == descriptors[0]
    remote = observer.handle.add_remote_resource(provider.uuid, descriptor)
    initial = _await(remote.get_status())
    assert initial.get_state() == RESOURCE_READY

    updates = mt_events.EventConsumer()
    remote.on_data().bind(updates, "resource changed")
    claim = _claim(owner)
    # The observer issues no status request until a server push wakes it.
    assert updates.get(timeout=5) == "resource changed"
    held = _await(remote.get_status())
    assert held.get_revision() > initial.get_revision()
    assert any(info.get_uuid() == claim.get_uuid() and info.get_state() == CLAIM_ACTIVE for info in held.get_claims())

    while updates.get(block=False) is not None:
        pass
    _await(claim.release())
    assert updates.get(timeout=5) == "resource changed"
    released = _await(remote.get_status())
    assert released.get_revision() > held.get_revision()
    assert not any(info.get_uuid() == claim.get_uuid() and info.get_state() == CLAIM_ACTIVE for info in released.get_claims())


def test_protected_event_routes_each_targets_own_claim(network):
    first_provider = _provider(network)
    second_provider = _provider(network)
    _await(first_provider.registered)
    _await(second_provider.registered)
    owner = _requester(network, "Owner", first_provider)
    first_claim = _claim(owner)
    second_remote = _await(owner.handle.get_resource(second_provider.uuid, b"instrument"))
    second_claim = second_remote.claim(purpose="second provider")
    _await(second_claim)

    targets = [first_provider.uuid, second_provider.uuid]
    event = owner.event.call(b"both", target=targets, claims=[first_claim, second_claim])
    completed = _await(event)
    assert completed is event
    assert not event.is_in_progress()
    for provider in (first_provider, second_provider):
        assert completed.get_result(provider.uuid) == b"result:both"
        assert provider.event_calls == [(owner.uuid, b"both")]

    _await(first_claim.release())
    _await(second_claim.release())
