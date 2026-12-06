"""Rejected validation and cancellation through a private loopback DDS server."""
import queue
import threading
from types import SimpleNamespace

from ipi_ecs.dds.resource_session import ResourceSession
from ipi_ecs.dds.resources import ActivityResourcePolicy, ResourceRequirement, RESOURCE_ACTIVITY
from ipi_ecs.subsystems.experiment_controller import ExperimentController, RunSettings, RunState

from test_experiment_resource_ownership import aborted_controller, Reply
from test_resource_integration import network, _await, _rejected


def protected_provider(network, validate, release):
    device = network.peer("Validation test device")
    resource = device.handle.add_resource(b"control", ActivityResourcePolicy())
    resource.on_recover(lambda _action, handle: handle.ret())
    resource.on_claim(lambda _requester, _claim, handle: handle.ret())
    resource.on_release(release)
    for name in (b"can_begin_test", b"preinit_test", b"init_test"):
        handler = device.handle.add_event_handler(name)
        handler.set_resources([ResourceRequirement(b"control", (RESOURCE_ACTIVITY,))])
        def called(_requester, payload, handle, name=name):
            handle.get_context().begin()
            if name == b"can_begin_test":
                validate(payload, handle)
            else:
                handle.ret(b"ready")
        handler.on_called(called)
    _await(device.handle.register_resources())
    owner = network.peer("Validation test controller")
    providers = {name: owner.handle.add_event_provider(name) for name in
                 (b"can_begin_test", b"preinit_test", b"init_test")}
    _await(owner.handle.register_resources())
    return device, owner, providers


def claimed_controller(device, owner, providers):
    instance, _fake, _cancelled, stops = aborted_controller(ExperimentController.RUN_STATE_CAN_START)
    identities = [(device.uuid, b"control")]
    session = ResourceSession(owner.handle, identities, mode=RESOURCE_ACTIVITY)
    instance._ExperimentController__resource_session = session
    instance._ExperimentController__subsystem = owner.handle
    instance._ExperimentController__required_resources = identities
    instance._ExperimentController__require_subsystems = {device.uuid: "Validation device"}
    instance._ExperimentController__settings = RunSettings()
    instance._ExperimentController__can_start_event_provider = providers[b"can_begin_test"]
    instance._ExperimentController__preinit_provider = providers[b"preinit_test"]
    instance._ExperimentController__init_provider = providers[b"init_test"]
    instance._ExperimentController__record_lifecycle_blockers = lambda *args, **kwargs: None
    instance._ExperimentController__declare_expected_event_streams = lambda: None
    instance._ExperimentController__set_run_phase = lambda phase, **kwargs: setattr(instance, "_ExperimentController__current_phase", phase)
    return instance, session, stops


def test_rejected_validation_waits_for_cleanup_then_starts_fresh_run(network):
    release_handles = queue.Queue()
    validation_count = 0
    def validate(_payload, handle):
        nonlocal validation_count
        validation_count += 1
        if validation_count == 1:
            handle.fail(b"Missing calibration binding")
        else:
            handle.ret(b"validated")
    device, owner, providers = protected_provider(
        network, validate, lambda _claim, _reason, handle: release_handles.put(handle))
    instance, old_session, stops = claimed_controller(device, owner, providers)
    initial_reply = instance._ExperimentController__start_run_handle
    validation = old_session.call(providers[b"can_begin_test"], b"check", target=[device.uuid])
    instance._ExperimentController__can_start_event_handle = validation
    _rejected(validation)
    instance._ExperimentController__on_can_start_returned()
    assert b"Validation device: Missing calibration binding" in initial_reply.error
    assert stops == []
    cleanup = release_handles.get(timeout=5)
    assert not instance._ExperimentController__try_start_run()[0]
    assert instance._ExperimentController__resource_session is old_session
    cleanup.ret()
    _await(old_session.release())
    assert instance._ExperimentController__resource_session is None

    def create_run(_tags):
        state = RunState("test", RunSettings())
        instance._ExperimentController__current_run = state
        instance._ExperimentController__run_record = SimpleNamespace(get_state=lambda: state)
        instance._ExperimentController__current_phase = ExperimentController.RUN_STATE_CAN_START
    instance._ExperimentController__create_run = create_run
    reply = Reply()
    instance._ExperimentController__begin_start_run(reply, {})
    fresh = instance._ExperimentController__resource_session
    assert fresh is not old_session
    _await(instance._ExperimentController__can_start_event_handle)
    instance._ExperimentController__on_can_start_returned()
    _await(instance._ExperimentController__preinit_handle)
    instance._ExperimentController__on_preinit_returned()
    _await(instance._ExperimentController__init_handle)
    instance._ExperimentController__on_init_returned()
    assert instance._ExperimentController__current_phase == ExperimentController.RUN_STATE_RUNNING
    assert reply.error is None and b"Run successfully started" in reply.result
    assert validation_count == 2
    instance._ExperimentController__release_run_resources()
    release_handles.get(timeout=5).ret()
    _await(fresh.release())


def test_validation_abort_does_not_release_until_accepted_check_has_drained(network):
    incoming = queue.Queue()
    cleanup_requested = threading.Event()
    def release(_claim, _reason, handle):
        cleanup_requested.set()
        handle.ret()
    device, owner, providers = protected_provider(network, lambda _payload, handle: incoming.put(handle), release)
    instance, session, stops = claimed_controller(device, owner, providers)
    validation = session.call(providers[b"can_begin_test"], b"check", target=[device.uuid])
    instance._ExperimentController__can_start_event_handle = validation
    pending = incoming.get(timeout=5)
    instance._ExperimentController__abort_run("Validation cancelled")
    assert cleanup_requested.wait(5)
    assert pending.get_context().is_cancelled()
    assert stops == []
    assert instance._ExperimentController__resource_session is session
    assert session.get_state() == "releasing"
    assert not instance._ExperimentController__try_start_run()[0]
    # Provider cleanup acknowledgment alone is insufficient: the accepted
    # validation callback must also finish before another activity can start.
    pending.fail(b"Cancelled validation finished")
    _rejected(validation)
    _await(session.release())
    assert instance._ExperimentController__resource_session is None
