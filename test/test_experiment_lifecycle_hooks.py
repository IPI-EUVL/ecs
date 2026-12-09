"""Procedure hooks preserve lifecycle and scheduler ownership barriers."""
from types import SimpleNamespace
import uuid

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.magics import EVENT_OK, EVENT_PENDING, EVENT_REJ
from ipi_ecs.subsystems.experiment_controller import AutomationLease
from ipi_ecs.subsystems.experiment_controller import ExperimentController
from test_experiment_resource_ownership import controller, Reply, Session


class Operation:
    def __init__(self, states=None):
        self.state = EVENT_PENDING
        self.reason = b""
        self.states = states or {}
        self.completed = Completion()
        self.cancelled = False

    def finish(self, reason=None):
        self.state = EVENT_OK if reason is None else EVENT_REJ
        self.reason = reason or b""
        self.completed.call(self)

    def after(self): return self.completed.get_handle()
    def cancel(self, _reason=b""): self.cancelled = True; return self.after()
    def is_in_progress(self): return self.state == EVENT_PENDING
    def get_event_state(self): return self.state
    def get_reason(self): return self.reason
    def get_states(self): return self.states
    def get_time_initiated(self): return 1.0
    def get_last_update(self): return 1.0, None


def test_prepare_hook_finishes_before_any_participant_preparation():
    instance = controller()
    before, actual = Operation(), Operation()
    calls = []
    provider = SimpleNamespace(call=lambda *_args, **_kw: calls.append("prepare") or actual)
    instance._ExperimentController__preinit_provider = provider
    instance.set_lifecycle_hooks(before_prepare=lambda _run: before)
    sequence = instance._ExperimentController__call_run_event(provider, b"run")
    assert not calls
    before.finish()
    assert calls == ["prepare"] and sequence.is_in_progress()
    actual.finish()
    assert sequence.get_event_state() == EVENT_OK


def test_cancelled_prepare_hook_cannot_start_participants_after_late_success():
    instance = controller()
    before = Operation()
    calls = []
    provider = SimpleNamespace(call=lambda *_args, **_kw: calls.append("unsafe preparation"))
    instance._ExperimentController__preinit_provider = provider
    instance.set_lifecycle_hooks(before_prepare=lambda _run: before)
    sequence = instance._ExperimentController__call_run_event(provider, b"run")
    sequence.cancel()
    assert before.cancelled and sequence.is_in_progress()
    before.finish()
    assert not calls and sequence.get_event_state() == EVENT_REJ


def test_start_hook_runs_only_after_all_participants_acknowledge_init():
    instance = controller()
    actual, after = Operation(), Operation()
    calls = []
    provider = SimpleNamespace(call=lambda *_args, **_kw: actual)
    instance._ExperimentController__init_provider = provider
    instance.set_lifecycle_hooks(after_start=lambda _run: calls.append("permit") or after)
    sequence = instance._ExperimentController__call_run_event(provider, b"run")
    assert not calls
    actual.finish()
    assert calls == ["permit"] and sequence.is_in_progress()
    after.finish()
    assert sequence.get_event_state() == EVENT_OK


def test_cleanup_failure_retains_participant_claims_until_explicit_retry_succeeds():
    session = Session()
    instance = controller(session)
    first, retry = Operation(), Operation()
    operations = iter([first, retry])
    instance.set_lifecycle_hooks(cleanup=lambda _run: next(operations))
    reply = Reply()
    instance._ExperimentController__resource_stop_request = reply, True, b"Stopped"
    instance._ExperimentController__release_run_resources()
    assert session.release_count == 0
    first.finish(b"Beam blocking was not confirmed")
    assert session.release_count == 0 and b"Beam blocking" in reply.error
    result = []
    instance.reconcile_resource_ownership().then(result.append)
    assert not result and session.release_count == 0
    retry.finish()
    assert not result and session.release_count == 1
    session.released.call(session)
    assert result == [instance]


def automation_controller():
    instance = controller()
    instance._ExperimentController__automation_lease = AutomationLease()
    instance._ExperimentController__automation_lease_kv = SimpleNamespace(value=None)
    instance._ExperimentController__automation_transition = None
    return instance


def test_automation_lease_remains_exclusive_until_scope_release_acknowledges():
    instance = automation_controller()
    acquired, released = Operation(), Operation()
    instance.set_automation_hooks(acquire=lambda _owner: acquired, release=lambda _owner: released)
    owner = uuid.uuid4()
    start, stop = Reply(), Reply()
    instance._ExperimentController__on_acquire_automation_event(owner, b"Batch", start)
    assert start.result is None
    acquired.finish()
    assert start.result is not None
    instance._ExperimentController__on_release_automation_event(owner, b"", stop)
    assert stop.result is None
    lease = instance._ExperimentController__automation_lease
    assert lease.owner_uuid == owner and not lease.can_start(uuid.uuid4())[0]
    released.finish()
    assert stop.result is not None and lease.owner_uuid is None


def test_failed_scope_acquisition_rolls_back_before_releasing_scheduler_lease():
    instance = automation_controller()
    acquired, rollback = Operation(), Operation()
    instance.set_automation_hooks(acquire=lambda _owner: acquired, release=lambda _owner: rollback)
    owner, reply = uuid.uuid4(), Reply()
    instance._ExperimentController__on_acquire_automation_event(owner, b"Batch", reply)
    acquired.finish(b"One resource refused ownership")
    assert reply.error is None and instance._ExperimentController__automation_lease.owner_uuid == owner
    rollback.finish()
    assert b"refused ownership" in reply.error
    assert instance._ExperimentController__automation_lease.owner_uuid is None


def test_failed_scope_release_keeps_scheduler_lease_and_rejects_competing_owner():
    instance = automation_controller()
    owner, reply = uuid.uuid4(), Reply()
    instance._ExperimentController__automation_lease.acquire(owner, "Batch", 1)
    release = Operation()
    instance.set_automation_hooks(release=lambda _owner: release)
    instance._ExperimentController__on_release_automation_event(owner, b"", reply)
    release.finish(b"Source cleanup remains uncertain")
    assert reply.error == b"Source cleanup remains uncertain"
    assert instance._ExperimentController__automation_lease.owner_uuid == owner
    competing = Reply()
    instance._ExperimentController__on_acquire_automation_event(uuid.uuid4(), b"Other", competing)
    assert competing.error is not None


def test_duplicate_cleanup_reconciliation_joins_one_operation_and_cannot_touch_next_run():
    session = Session()
    instance = controller(session)
    first, retry = Operation(), Operation()
    operations = iter([first, retry])
    calls = []
    def cleanup(_run):
        calls.append("cleanup")
        return next(operations)
    instance.set_lifecycle_hooks(cleanup=cleanup)
    instance._ExperimentController__release_run_resources()
    pending_rejection = []
    instance.reconcile_resource_ownership().catch(lambda **error: pending_rejection.append(error))
    assert pending_rejection and calls == ["cleanup"]
    first.finish(b"Not confirmed")
    one = instance.reconcile_resource_ownership()
    two = instance.reconcile_resource_ownership()
    assert one is two and calls == ["cleanup", "cleanup"]
    retry.finish()
    session.released.call(session)
    next_session = Session()
    instance._ExperimentController__resource_session = next_session
    assert next_session.release_count == 0 and calls == ["cleanup", "cleanup"]


def test_procedure_resource_without_participants_still_waits_for_acquisition():
    acquired = Operation()
    calls = []
    session = SimpleNamespace(acquire_event=lambda: calls.append("acquire") or acquired)
    instance = controller(session)
    provider = SimpleNamespace(call=lambda *_args, **_kwargs: calls.append("unexpected broadcast"))
    operation = instance._ExperimentController__call_run_event(provider, b"run")
    assert calls == ["acquire"]
    assert operation.is_in_progress()
    acquired.finish()
    assert operation.get_event_state() == EVENT_OK


def test_procedure_resource_declaration_is_idempotent_and_does_not_add_participant():
    instance = controller()
    instance._ExperimentController__procedure_resources = []
    identity = uuid.uuid4()
    instance.add_procedure_resource(identity, b"control")
    instance.add_procedure_resource(identity, b"control")
    assert instance._ExperimentController__required_resources == [(identity, b"control")]
    assert instance._ExperimentController__procedure_resources == [(identity, b"control")]
    assert instance._ExperimentController__require_subsystems == {}


def test_completed_finite_hook_uses_normal_stop_and_preserves_completion_reason():
    instance = controller(Session())
    run = object()
    instance.set_lifecycle_hooks(completed_run=lambda current: (current is run, "All waveforms saved"))
    instance._ExperimentController__current_run = run
    instance._ExperimentController__current_phase = ExperimentController.RUN_STATE_RUNNING
    instance._ExperimentController__should_continue = lambda: (True, None)
    stopped, aborted = [], []
    instance.stop_run = stopped.append
    instance._ExperimentController__abort_run = aborted.append
    instance._ExperimentController__check_active_run()
    assert stopped == ["All waveforms saved"]
    assert not aborted


def test_failed_health_takes_precedence_over_finite_completion():
    instance = controller(Session())
    completion_calls = []
    instance.set_lifecycle_hooks(completed_run=lambda _run: completion_calls.append(True) or (True, "done"))
    instance._ExperimentController__current_run = object()
    instance._ExperimentController__current_phase = ExperimentController.RUN_STATE_RUNNING
    instance._ExperimentController__should_continue = lambda: (False, "Source stopped")
    aborted = []
    instance._ExperimentController__abort_run = aborted.append
    instance._ExperimentController__check_active_run()
    assert aborted == ["Source stopped"]
    assert not completion_calls


def test_failed_procedure_stop_without_participants_is_recorded_as_aborted():
    instance = controller(Session())
    stopped = Operation()
    stopped.finish(b"Bias output OFF was not confirmed")
    instance._ExperimentController__stop_handle = stopped
    phases, finalizations = [], []
    instance._ExperimentController__set_run_phase = lambda *args, **kwargs: phases.append((args, kwargs))
    instance._ExperimentController__finalize_run = lambda *args: finalizations.append(args)
    ok, reason = instance._ExperimentController__on_stop_returned()
    assert not ok
    assert b"Bias output OFF was not confirmed" in reason
    assert phases[0][1]["outcome"] == "ABORTED"
    assert finalizations[0][0] == "ABORTED"
