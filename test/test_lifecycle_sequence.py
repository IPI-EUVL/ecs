import threading
import time
import uuid

import mt_events
import pytest

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.magics import EVENT_IN_PROGRESS, EVENT_OK, EVENT_PENDING, EVENT_REJ
from ipi_ecs.subsystems.lifecycle_sequence import LifecycleSequence


class Event:
    def __init__(self, target=None, *, complete=False):
        self.target = uuid.uuid4() if target is None else target
        self.state = EVENT_PENDING
        self.reason = None
        self.completion = Completion()
        self.data = mt_events.Event()
        self.cancelled = []
        self.cancel_completion = Completion()
        self.updated = (time.time(), self.target)
        if complete:
            self.finish()

    def after(self): return self.completion.get_handle()
    def on_data(self): return self.data
    def get_event_state(self): return self.state
    def get_states(self): return {self.target: (self.state, self.reason)}
    def is_in_progress(self): return self.state in (EVENT_PENDING, EVENT_IN_PROGRESS)
    def get_reason(self): return self.reason
    def get_last_update(self): return self.updated

    def feedback(self, reason):
        self.state, self.reason = EVENT_IN_PROGRESS, reason
        self.updated = time.time(), self.target
        self.data.call()

    def finish(self, success=True, reason=b"OK", *, reject_completion=False):
        self.state = EVENT_OK if success else EVENT_REJ
        self.reason = reason
        self.updated = time.time(), self.target
        self.data.call()
        if reject_completion:
            self.completion.throw(state=EVENT_REJ, reason=reason)
        else:
            self.completion.call(self)

    def cancel(self, reason=b"Cancelled"):
        self.cancelled.append(reason)
        return self.cancel_completion.get_handle()


def test_stages_dispatch_only_after_previous_finishes_and_aggregate_results():
    before, actual, after = Event(), Event(), Event()
    dispatched = []

    def factory(name, event):
        def create():
            dispatched.append(name)
            return event
        return create

    sequence = LifecycleSequence([factory("before", before), factory("actual", actual), factory("after", after)])
    assert dispatched == ["before"]
    assert sequence.is_in_progress()
    before.finish()
    assert dispatched == ["before", "actual"]
    actual.finish(reason=b"device ready")
    assert dispatched == ["before", "actual", "after"]
    assert sequence.get_result(actual.target) == b"device ready"
    done = []
    sequence.after().then(done.append)
    assert not done
    after.finish()
    assert done == [sequence]
    assert sequence.get_event_state() == EVENT_OK
    assert sequence.get_states() == {
        before.target: (EVENT_OK, b"OK"), actual.target: (EVENT_OK, b"device ready"), after.target: (EVENT_OK, b"OK")}


@pytest.mark.parametrize("reject_completion", [False, True])
def test_before_failure_never_dispatches_actual_event(reject_completion):
    before = Event()
    calls = []
    sequence = LifecycleSequence([lambda: before, lambda: calls.append("actual")])
    before.finish(False, b"Preparation unavailable", reject_completion=reject_completion)
    assert not calls and not sequence.is_in_progress()
    assert sequence.get_event_state() == EVENT_REJ
    assert sequence.get_reason() == b"Preparation unavailable"
    failures = []
    sequence.after().catch(lambda **result: failures.append(result))
    assert failures == [{"state": EVENT_REJ, "reason": b"Preparation unavailable"}]


def test_after_failure_retains_successful_actual_target_results():
    actual, after = Event(complete=True), Event()
    sequence = LifecycleSequence([lambda: actual, lambda: after])
    after.finish(False, b"Postcondition failed", reject_completion=True)
    assert sequence.get_state(actual.target) == EVENT_OK
    assert sequence.get_state(after.target) == EVENT_REJ
    assert sequence.get_reason() == b"Postcondition failed"


def test_failure_without_target_results_is_not_lost():
    event = Event()
    event.get_states = lambda: {}
    sequence = LifecycleSequence([lambda: event])
    event.finish(False, b"No acquisition source selected")
    assert sequence.get_states() == {}
    assert sequence.get_event_state() == EVENT_REJ
    assert sequence.get_reason() == b"No acquisition source selected"


def test_cancellation_acknowledgment_is_not_current_stage_completion():
    current, later = Event(), Event()
    dispatched = []
    sequence = LifecycleSequence([lambda: current, lambda: dispatched.append(True) or later])
    drained, failed = [], []
    cancellation = sequence.cancel(b"Operator stopped")
    cancellation.then(drained.append)
    sequence.after().catch(lambda **result: failed.append(result))
    current.cancel_completion.call(current)
    assert sequence.is_in_progress() and not drained and not failed
    assert current.cancelled == [b"Operator stopped"]
    assert sequence.cancel() is cancellation
    current.finish(False, b"Cancelled", reject_completion=True)
    assert not dispatched
    assert not sequence.is_in_progress()
    assert sequence.get_event_state() == EVENT_REJ
    assert sequence.get_reason() == b"Operator stopped"
    assert drained == [sequence]
    assert failed == [{"state": EVENT_REJ, "reason": b"Operator stopped"}]


def test_cancelled_stage_success_still_prevents_next_dispatch():
    event = Event()
    later = []
    sequence = LifecycleSequence([lambda: event, lambda: later.append(True)])
    sequence.abort()
    event.finish()
    assert not later
    assert sequence.get_event_state() == EVENT_REJ


def test_failure_to_send_cancel_does_not_fake_current_operation_drained():
    event = Event()

    def cannot_send(_reason):
        raise IOError("Connection lost while cancelling")

    event.cancel = cannot_send
    sequence = LifecycleSequence([lambda: event])
    drained = []
    sequence.cancel().then(drained.append)
    assert sequence.is_in_progress() and not drained
    event.finish(False, b"Original operation finally drained")
    assert drained == [sequence]


def test_cancel_during_factory_dispatch_cancels_attached_event_without_starting_followup():
    first, middle = Event(), Event()
    entered, proceed = threading.Event(), threading.Event()
    later = []

    def factory():
        entered.set()
        assert proceed.wait(2)
        return middle

    sequence = LifecycleSequence([lambda: first, factory, lambda: later.append(True)])
    worker = threading.Thread(target=first.finish)
    worker.start()
    assert entered.wait(2)
    drained = []
    sequence.cancel(b"Stopped during dispatch").then(drained.append)
    assert not drained
    proceed.set()
    worker.join(2)
    assert not worker.is_alive()
    assert middle.cancelled == [b"Stopped during dispatch"]
    assert sequence.is_in_progress()
    middle.finish()
    assert drained == [sequence] and not later


def test_many_immediate_completions_do_not_recurse_or_skip_stages():
    calls = []

    def stage():
        calls.append(True)
        return Event(complete=True)

    sequence = LifecycleSequence([stage] * 1500)
    assert len(calls) == 1500
    assert sequence.get_event_state() == EVENT_OK


def test_empty_sequence_succeeds_and_finished_cancel_does_not_change_outcome():
    sequence = LifecycleSequence([])
    assert sequence.get_event_state() == EVENT_OK
    assert not sequence.is_in_progress()
    drained = []
    sequence.cancel().then(drained.append)
    assert drained == [sequence] and sequence.get_event_state() == EVENT_OK


def test_factory_failure_preserves_reason_and_prevents_followup():
    def failed():
        raise ValueError("Invalid stage configuration")

    later = []
    sequence = LifecycleSequence([failed, lambda: later.append(True)])
    assert sequence.get_event_state() == EVENT_REJ
    assert sequence.get_reason() == b"Invalid stage configuration"
    assert not later


def test_factory_must_return_event_compatible_handle():
    sequence = LifecycleSequence([lambda: None])
    assert sequence.get_event_state() == EVENT_REJ
    assert b"event-compatible" in sequence.get_reason()


def test_progress_and_native_event_metadata_remain_available():
    event = Event()
    sequence = LifecycleSequence([lambda: event], name="Lifecycle test")
    consumer = mt_events.EventConsumer()
    sequence.on_data().bind(consumer, "progress")
    event.feedback(b"Still preparing")
    assert consumer.get(timeout=0.1) == "progress"
    assert sequence.get_name() == "Lifecycle test"
    assert isinstance(sequence.get_uuid(), uuid.UUID)
    assert sequence.get_time_initiated() <= sequence.get_last_update()[0]
    assert sequence.get_last_update() == event.updated
    assert sequence.get_states() == {event.target: (EVENT_IN_PROGRESS, b"Still preparing")}


def test_later_stage_updates_shared_target_without_dropping_other_targets():
    target = uuid.uuid4()
    first, last = Event(target), Event(target)
    first.finish(reason=b"first")
    sequence = LifecycleSequence([lambda: first, lambda: last])
    assert sequence.get_state(target) == EVENT_PENDING
    last.finish(reason=b"last")
    assert sequence.get_result(target) == b"last"


def test_invalid_factory_declarations_fail_before_dispatch():
    calls = []
    with pytest.raises(TypeError):
        LifecycleSequence([lambda: calls.append(True), None])
    assert not calls
