"""Compatibility bridge between existing experiment lifecycles and resources."""
from types import SimpleNamespace
import uuid
import segment_bytes
import pytest

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds import magics
from ipi_ecs.dds.resources import RESOURCE_ACTIVITY
from ipi_ecs.subsystems.experiment_client import ExperimentClient
from ipi_ecs.subsystems.experiment_controller import ExperimentController, RunSettings, RunState


class Session:
    def __init__(self):
        self.calls = []
        self.release_count = 0
        self.released = Completion()
        self.reconciled = Completion()
        self.active = True

    def call(self, provider, payload, *, target):
        self.calls.append((provider, payload, target))
        return provider

    def is_active(self):
        return self.active

    def release(self, _reason):
        self.release_count += 1
        return self.released.get_handle()

    def reconcile(self):
        return self.reconciled.get_handle()


class Reply:
    def __init__(self):
        self.result = self.error = None

    def ret(self, value):
        self.result = value

    def fail(self, reason):
        self.error = reason

    def feedback(self, reason):
        self.progress = reason


def controller(session=None):
    instance = object.__new__(ExperimentController)
    instance.name, instance.exp_type = "Test controller", "test"
    values = {
        "resource_session": session, "resource_release": None,
        "resource_stop": None, "resource_stop_deadline": None,
        "resource_stop_request": None,
        "resource_cleanup_error": None, "current_run": None,
        "preinit_handle": None, "init_handle": None, "stop_handle": None,
        "can_start_event_handle": None, "start_run_handle": None,
        "stop_request_handle": None, "run_record": None,
        "required_resources": [], "require_subsystems": {},
        "logger": SimpleNamespace(log=lambda *args, **kwargs: None),
    }
    for name, value in values.items():
        setattr(instance, "_ExperimentController__" + name, value)
    return instance


def test_legacy_lifecycle_remains_broadcast_until_explicit_resource_opt_in():
    instance = controller()
    calls = []
    provider = SimpleNamespace(call=lambda value, **kwargs: calls.append((value, kwargs)))
    instance._ExperimentController__call_run_event(provider, b"payload")
    assert calls == [(b"payload", {"target": []})]


def test_claimed_lifecycle_targets_only_declared_participants():
    session = Session()
    instance = controller(session)
    participants = [uuid.uuid4(), uuid.uuid4()]
    instance._ExperimentController__require_subsystems = dict.fromkeys(participants, "device")
    provider = object()
    instance._ExperimentController__call_run_event(provider, b"payload")
    assert session.calls == [(provider, b"payload", participants)]


def test_missing_participant_resource_rejects_before_creating_a_run():
    instance = controller()
    provider = uuid.uuid4()
    instance.add_required_resource(provider, b"control")
    instance._ExperimentController__require_subsystems = {provider: "one", uuid.uuid4(): "two"}
    ok, reason = instance._ExperimentController__try_start_run()
    assert not ok and b"Each lifecycle participant" in reason
    assert instance._ExperimentController__resource_session is None


def test_run_stays_busy_until_cleanup_acknowledges_and_settles_pending_stop():
    session = Session()
    instance = controller(session)
    reply = Reply()
    instance._ExperimentController__resource_stop_request = (reply, True, b"Run cancelled; activity cleanup confirmed.")
    instance._ExperimentController__release_run_resources()
    assert session.release_count == 1
    assert not instance._ExperimentController__try_start_run()[0]
    assert reply.result is None
    session.released.call(session)
    assert instance._ExperimentController__resource_session is None
    assert reply.result == b"Run cancelled; activity cleanup confirmed."
    instance._ExperimentController__release_run_resources()
    assert session.release_count == 1


def test_failed_cleanup_requires_confirmed_reconciliation_before_new_run():
    session = Session()
    instance = controller(session)
    instance._ExperimentController__release_run_resources()
    session.released.throw(state=magics.TRANSOP_STATE_REJ, reason=b"device did not stop")
    assert instance._ExperimentController__try_start_run() == (False, b"device did not stop")
    failures = []
    instance.reconcile_resource_ownership().catch(lambda **error: failures.append(error))
    session.reconciled.throw(state=magics.TRANSOP_STATE_REJ, reason=b"recovery is pending")
    assert failures[0]["reason"] == b"recovery is pending"
    assert instance._ExperimentController__resource_session is session
    session.reconciled = Completion()
    completed = []
    instance.reconcile_resource_ownership().then(completed.append)
    session.reconciled.call(session)
    assert completed == [instance]
    assert instance._ExperimentController__resource_session is None
    assert instance._ExperimentController__resource_cleanup_error is None


def test_reconciliation_never_clears_an_active_run():
    session = Session()
    instance = controller(session)
    instance._ExperimentController__current_run = object()
    failures = []
    instance.reconcile_resource_ownership().catch(lambda **error: failures.append(error))
    assert failures[0]["reason"] == b"A run is still active."
    assert instance._ExperimentController__resource_session is session


def test_aborted_stop_deadline_revokes_claims_without_assuming_cleanup():
    session = Session()
    instance = controller(session)
    finished = Completion()
    cancelled = []
    stop = SimpleNamespace(is_in_progress=lambda: True, after=finished.get_handle,
                           cancel=cancelled.append)
    instance._ExperimentController__resource_stop = stop
    instance._ExperimentController__resource_stop_deadline = 0
    instance._ExperimentController__release_run_resources()
    assert session.release_count == 0
    instance._ExperimentController__check_resource_cleanup()
    assert cancelled == [b"Aborted run stop timed out."]
    assert session.release_count == 1
    assert instance._ExperimentController__resource_session is session
    finished.throw(state=magics.TRANSOP_STATE_REJ, reason=b"late failure")
    assert session.release_count == 1


def test_stop_during_admission_cancels_start_instead_of_dispatching_normal_stop():
    instance = controller(Session())
    instance._ExperimentController__run_record = object()
    instance._ExperimentController__current_run = object()
    instance._ExperimentController__can_start_event_handle = object()
    reasons = []
    instance._ExperimentController__abort_run = reasons.append
    assert instance.stop_run("operator cancelled")[0]
    assert reasons == ["operator cancelled"]


def test_failed_stop_is_recorded_as_aborted_not_successful():
    instance = controller(Session())
    provider = uuid.uuid4()
    instance._ExperimentController__require_subsystems = {provider: "Acquisition"}
    instance._ExperimentController__stop_handle = SimpleNamespace(get_state=lambda _provider: magics.EVENT_REJ)
    reply = Reply()
    instance._ExperimentController__stop_request_handle = reply
    phases, finalizations = [], []
    instance._ExperimentController__set_run_phase = lambda *args, **kwargs: phases.append((args, kwargs))
    instance._ExperimentController__finalize_run = lambda *args: finalizations.append(args)
    assert not instance._ExperimentController__on_stop_returned()[0]
    assert finalizations == [("ABORTED", "Stop was not confirmed by: Acquisition")]
    assert phases[0][1]["outcome"] == "ABORTED"
    assert reply.result is None and reply.error is None
    instance._ExperimentController__release_run_resources()
    instance._ExperimentController__resource_session.released.call(None)
    assert reply.result is None and b"Acquisition" in reply.error


def test_second_prepare_does_not_replace_the_pending_start_reply():
    instance = controller()
    first, second = Reply(), Reply()
    instance._ExperimentController__start_run_handle = first
    instance._ExperimentController__begin_start_run(second, {})
    assert second.error == b"Another run start request is already in progress."
    assert instance._ExperimentController__start_run_handle is first


def test_second_stop_does_not_replace_the_pending_stop_reply():
    instance = controller(Session())
    first, second = Reply(), Reply()
    instance._ExperimentController__current_run = object()
    instance._ExperimentController__stop_request_handle = first
    instance._ExperimentController__on_stop_run_event(uuid.uuid4(), b"stop", second)
    assert second.error == b"A stop request is already in progress."
    assert instance._ExperimentController__stop_request_handle is first


def test_late_old_stop_completion_cannot_release_or_block_a_new_session():
    old, new = Session(), Session()
    instance = controller(old)
    stop_completion = Completion()
    instance._ExperimentController__resource_stop = SimpleNamespace(
        is_in_progress=lambda: True, after=stop_completion.get_handle, cancel=lambda _reason: None)
    instance._ExperimentController__resource_stop_deadline = 0
    instance._ExperimentController__release_run_resources()
    instance._ExperimentController__check_resource_cleanup()
    old.released.call(old)
    instance._ExperimentController__resource_session = new
    stop_completion.call(None)
    assert old.release_count == 1 and new.release_count == 0
    assert instance._ExperimentController__resource_release is None
    instance._ExperimentController__release_run_resources()
    assert new.release_count == 1


def test_lost_activity_aborts_even_with_otherwise_healthy_telemetry():
    session = Session()
    session.active = False
    instance = controller(session)
    instance._ExperimentController__subsystem = SimpleNamespace(get_all=lambda: [])
    instance._ExperimentController__request_states = lambda: {}
    assert instance._ExperimentController__should_continue() == (False, "Experiment activity ownership was lost.")


def test_old_health_result_cannot_abort_a_new_run():
    instance = controller(Session())
    instance._ExperimentController__current_run = object()
    instance._ExperimentController__current_phase = ExperimentController.RUN_STATE_RUNNING
    aborts = []
    instance._ExperimentController__abort_run = aborts.append

    def finish_old_run_during_poll():
        instance._ExperimentController__current_run = object()
        instance._ExperimentController__resource_session = Session()
        return False, "old device stopped"

    instance._ExperimentController__should_continue = finish_old_run_during_poll
    instance._ExperimentController__check_active_run()
    assert not aborts
    instance._ExperimentController__should_continue = lambda: (False, "current activity lost")
    instance._ExperimentController__check_active_run()
    assert aborts == ["current activity lost"]


def test_successful_stop_reply_waits_for_release_acknowledgement():
    session = Session()
    instance = controller(session)
    instance._ExperimentController__current_run = RunState("test", RunSettings())
    instance._ExperimentController__stop_reason = "operator"
    instance._ExperimentController__stop_handle = SimpleNamespace(get_state=lambda _provider: magics.EVENT_OK)
    instance._ExperimentController__set_run_phase = lambda *args, **kwargs: None
    instance._ExperimentController__finalize_run = lambda *args: instance._ExperimentController__release_run_resources()
    reply = Reply()
    instance._ExperimentController__stop_request_handle = reply
    assert instance._ExperimentController__on_stop_returned()[0]
    assert reply.result is None
    session.released.call(session)
    assert reply.result == b"Run successfully stopped; activity cleanup confirmed."


def test_experiment_client_protects_all_four_lifecycle_handlers_only_when_opted_in():
    class Endpoint:
        def on_called(self, callback): return self
        def on_get(self, callback): return self
        def set_type(self, value): return self
        def set_resources(self, requirements):
            self.requirements = requirements
            return self

    class Subsystem:
        def __init__(self): self.handlers = {}
        def add_event_handler(self, name):
            endpoint = Endpoint()
            self.handlers[name] = endpoint
            return endpoint
        def add_kv_handler(self, name): return Endpoint()

    for protected in (False, True):
        client = ExperimentClient("test", "device", None)
        subsystem = Subsystem()
        client._setup_subsystem(subsystem, resource_name=b"control" if protected else None)
        assert set(subsystem.handlers) == {b"can_begin_test", b"preinit_test", b"init_test", b"stopped_test"}
        for endpoint in subsystem.handlers.values():
            if protected:
                assert endpoint.requirements[0].get_modes() == (RESOURCE_ACTIVITY,)
            else:
                assert not hasattr(endpoint, "requirements")


def lifecycle_payload():
    settings = RunSettings()
    state = RunState("test", settings)
    return segment_bytes.encode([settings.encode().encode(), state.encode().encode()])


def test_immediate_participant_completion_does_not_leave_a_pending_context():
    class Immediate(ExperimentClient):
        def _on_preinit(self, handle):
            self._on_did_preinit()
            return b"ready"
        def _on_start(self, handle):
            self._on_did_start()
            return b"running"
        def _on_stop(self, handle):
            self._on_did_stop()
            return b"stopped"

    instance = Immediate("test", "device", SimpleNamespace(log=lambda *args, **kwargs: None))
    preinit, start, stop = Reply(), Reply(), Reply()
    requester = uuid.uuid4()
    instance._ExperimentClient__on_preinit_event(requester, lifecycle_payload(), preinit)
    instance._ExperimentClient__on_start_event(requester, lifecycle_payload(), start)
    instance._ExperimentClient__on_stop_event(requester, segment_bytes.encode([b"\x00", b"", b""]), stop)
    assert all(reply.result is not None for reply in (preinit, start, stop))
    assert instance._ExperimentClient__preinit_handle is None
    assert instance._ExperimentClient__start_handle is None
    assert instance._ExperimentClient__stop_handle is None


def test_duplicate_participant_transitions_cannot_replace_pending_contexts():
    instance = ExperimentClient("test", "device", SimpleNamespace(log=lambda *args, **kwargs: None))
    first, second, start, stop, duplicate_stop = (Reply() for _index in range(5))
    requester = uuid.uuid4()
    instance._ExperimentClient__on_preinit_event(requester, lifecycle_payload(), first)
    first_context = instance._ExperimentClient__preinit_handle
    instance._ExperimentClient__on_preinit_event(requester, lifecycle_payload(), second)
    instance._ExperimentClient__on_start_event(requester, lifecycle_payload(), start)
    assert second.error and start.error
    assert instance._ExperimentClient__preinit_handle is first_context
    payload = segment_bytes.encode([b"\x00", b"", b""])
    instance._ExperimentClient__on_stop_event(requester, payload, stop)
    stop_context = instance._ExperimentClient__stop_handle
    instance._ExperimentClient__on_stop_event(requester, payload, duplicate_stop)
    assert duplicate_stop.error
    assert instance._ExperimentClient__stop_handle is stop_context


def test_device_failure_releases_base_pending_slot_for_a_fresh_run():
    class Device(ExperimentClient):
        def _on_preinit(self, handle):
            self.pending = handle
            return b"queued"

    instance = Device("test", "device", SimpleNamespace(log=lambda *args, **kwargs: None))
    first, fresh = Reply(), Reply()
    requester = uuid.uuid4()
    instance._ExperimentClient__on_preinit_event(requester, lifecycle_payload(), first)
    old = instance.pending
    old.fail(b"Cancelled by ownership cleanup.")
    assert instance._ExperimentClient__preinit_handle is None
    instance._ExperimentClient__on_preinit_event(requester, lifecycle_payload(), fresh)
    assert fresh.error is None and instance._ExperimentClient__preinit_handle is instance.pending
    # A late callback from the old transition must not clear the new one.
    old.fail(b"late failure")
    assert instance._ExperimentClient__preinit_handle is instance.pending


def aborted_controller(phase):
    session = Session()
    instance = controller(session)
    instance._ExperimentController__current_run = RunState("test", RunSettings())
    instance._ExperimentController__current_phase = phase
    instance._ExperimentController__start_run_handle = Reply()
    instance._ExperimentController__set_run_phase = lambda *args, **kwargs: None
    cancelled, stopped = [], []
    if phase == ExperimentController.RUN_STATE_CAN_START:
        instance._ExperimentController__can_start_event_handle = SimpleNamespace(abort=lambda: cancelled.append(True))
    instance._ExperimentController__stop_aborted_run = stopped.append
    return instance, session, cancelled, stopped


def test_validation_rejection_releases_claims_without_starting_stop_transition():
    instance, session, cancelled, stopped = aborted_controller(ExperimentController.RUN_STATE_CAN_START)
    instance._ExperimentController__abort_run("Calibration missing")
    assert cancelled == [True]
    assert stopped == []
    assert session.release_count == 1
    assert instance._ExperimentController__try_start_run() == (False, b"Previous activity ownership is still being released.")
    session.released.call(session)
    assert instance._ExperimentController__resource_session is None
    # Cleanup acknowledgment permits a fresh attempt, rather than retaining the
    # old session or trying to reuse its claims.
    attempted = []
    instance._ExperimentController__settings = RunSettings()
    instance._ExperimentController__current_run = None
    def create_run(tags):
        attempted.append(tags)
        instance._ExperimentController__current_run = RunState("test", RunSettings())
    instance._ExperimentController__create_run = create_run
    instance._ExperimentController__can_start_event_provider = SimpleNamespace(call=lambda *args, **kwargs: object())
    instance._ExperimentController__record_lifecycle_blockers = lambda *args, **kwargs: None
    assert instance._ExperimentController__try_start_run()[0]
    assert attempted == [None]


def test_failed_cleanup_after_validation_still_blocks_retries():
    instance, session, cancelled, stopped = aborted_controller(ExperimentController.RUN_STATE_CAN_START)
    instance._ExperimentController__abort_run("Calibration missing")
    session.released.throw(state=magics.TRANSOP_STATE_REJ, reason=b"Device cleanup not confirmed")
    assert instance._ExperimentController__try_start_run() == (False, b"Device cleanup not confirmed")
    assert instance._ExperimentController__resource_session is session


def test_validation_cleanup_waits_for_every_real_session_claim():
    from ipi_ecs.dds.resource_session import ResourceSession
    from test_resource_session import Subsystem

    owner = Subsystem()
    identities = [(uuid.UUID(int=1), b"control"), (uuid.UUID(int=2), b"control")]
    session = ResourceSession(owner, identities, mode=RESOURCE_ACTIVITY)
    session.acquire()
    first = owner.discover().claims[0]
    first.admit()
    second = owner.discover().claims[0]
    second.admit()
    assert session.is_active()
    instance, _, cancelled, stopped = aborted_controller(ExperimentController.RUN_STATE_CAN_START)
    instance._ExperimentController__resource_session = session
    instance._ExperimentController__abort_run("Calibration missing")
    assert stopped == []
    assert second.release_count == 1 and first.release_count == 0
    assert not instance._ExperimentController__try_start_run()[0]
    second.cleaned()
    assert first.release_count == 1
    assert not instance._ExperimentController__try_start_run()[0]
    first.cleaned()
    assert session.get_state() == "released"
    assert instance._ExperimentController__resource_session is None


def test_legacy_validation_abort_retains_stop_notification():
    instance, session, cancelled, stopped = aborted_controller(ExperimentController.RUN_STATE_CAN_START)
    instance._ExperimentController__resource_session = None
    instance._ExperimentController__abort_run("Calibration missing")
    assert len(stopped) == 1
    assert session.release_count == 0


@pytest.mark.parametrize("phase", [ExperimentController.RUN_STATE_PREINIT, ExperimentController.RUN_STATE_INIT, ExperimentController.RUN_STATE_RUNNING])
def test_abort_after_validation_still_requests_stop(phase):
    instance, session, cancelled, stopped = aborted_controller(phase)
    instance._ExperimentController__abort_run("Device fault")
    assert len(stopped) == 1
    assert segment_bytes.decode(stopped[0])[2] == b"Device fault"


@pytest.mark.parametrize("slot,callback,label", [
    ("can_start_event_handle", "__on_can_start_returned", "Run start request failed."),
    ("preinit_handle", "__on_preinit_returned", "Run preinitialization failed."),
    ("init_handle", "__on_init_returned", "Run initiation failed."),
])
def test_protected_lifecycle_failure_preserves_each_provider_rejection(slot, callback, label):
    instance = controller(Session())
    acquisition, laser = uuid.uuid4(), uuid.uuid4()
    instance._ExperimentController__require_subsystems = {acquisition: "Acquisition", laser: "Laser"}
    rejected = SimpleNamespace(
        is_in_progress=lambda: False, get_event_state=lambda: magics.EVENT_REJ,
        get_states=lambda: {acquisition: (magics.EVENT_REJ, b"Missing calibration binding"),
                            laser: (magics.EVENT_REJ, b"Interlock open")},
        get_reason=lambda: b"Missing calibration binding; Interlock open",
    )
    setattr(instance, "_ExperimentController__" + slot, rejected)
    reasons = []
    instance._ExperimentController__abort_run = reasons.append
    getattr(instance, "_ExperimentController" + callback)()
    assert reasons == [label + " Acquisition: Missing calibration binding; Laser: Interlock open"]


def test_transport_failure_without_provider_results_keeps_aggregate_reason():
    instance = controller()
    instance._ExperimentController__can_start_event_handle = SimpleNamespace(
        is_in_progress=lambda: False, get_event_state=lambda: magics.EVENT_REJ,
        get_states=lambda: {}, get_reason=lambda: b"DDS disconnected",
    )
    reasons = []
    instance._ExperimentController__abort_run = reasons.append
    instance._ExperimentController__on_can_start_returned()
    assert reasons == ["Run start request failed. DDS disconnected"]
