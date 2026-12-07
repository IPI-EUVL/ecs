import uuid
import threading
from types import SimpleNamespace

import pytest

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.magics import EVENT_OK
from ipi_ecs.dds.resource_session import ResourceSession
from ipi_ecs.dds.resources import RESOURCE_ACTIVITY, RESOURCE_OPERATOR, RESOURCE_READY, RESOURCE_RECOVERING
import mt_events


class Claim:
    def __init__(self, identity, mode):
        self.identity, self.mode = identity, mode
        self.state = b"acquiring"
        self.acquired, self.released = Completion(), Completion()
        self.release_count = 0
        self.identifier, self.request_id = uuid.uuid4(), uuid.uuid4()

    def get_resource(self): return self.identity
    def get_state(self): return self.state
    def get_uuid(self): return self.identifier
    def get_request_uuid(self): return self.request_id
    def get_request_id(self): return self.request_id
    def is_active(self): return self.state == b"active"
    def after(self): return self.acquired.get_handle()
    def admit(self):
        self.state = b"active"
        self.acquired.call(self)
    def reject(self):
        self.state = b"rejected"
        self.acquired.throw(state=1, reason=b"busy")
    def release(self, reason):
        self.state = b"releasing"
        self.release_count += 1
        class Operation:
            def after(_self): return self.released.get_handle()
        return Operation()
    def cleaned(self):
        self.state = b"released"
        self.released.call(self)
    def cleanup_failed(self):
        self.state = b"cleanup_failed"
        self.released.throw(state=1, reason=b"cleanup unconfirmed")


class Resource:
    def __init__(self, identity):
        self.identity = identity
        self.claims = []
        self.status_requests = []
    def claim(self, *, mode, purpose):
        claim = Claim(self.identity, mode)
        self.claims.append(claim)
        return claim
    def get_status(self):
        completion = Completion()
        self.status_requests.append(completion)
        return completion.get_handle()
    def report(self, *, state=RESOURCE_READY, claims=()):
        self.status_requests[-1].call(SimpleNamespace(
            get_provider_uuid=lambda: self.identity[0], get_name=lambda: self.identity[1],
            get_state=lambda: state, get_claims=lambda: claims,
        ))


class Subsystem:
    def __init__(self): self.lookups = []
    def get_resource(self, provider, name):
        completion = Completion()
        self.lookups.append(((provider, name), completion))
        return completion.get_handle()
    def discover(self):
        identity, completion = self.lookups[-1]
        resource = Resource(identity)
        completion.call(resource)
        return resource


class Event:
    def __init__(self):
        self.completion = Completion()
        self.data = mt_events.Event()
        self.cancelled = Completion()
    def after(self): return self.completion.get_handle()
    def on_data(self): return self.data
    def get_states(self): return {self.target: (EVENT_OK, b"done")}
    def get_last_update(self): return (12.0, self.target)
    def get_uuid(self): return self.identifier
    def is_in_progress(self): return False
    def get_event_state(self): return EVENT_OK
    def cancel(self, reason): return self.cancelled.get_handle()


class Provider:
    def __init__(self): self.calls = []
    def get_name(self): return b"operate"
    def call(self, value, *, target, claims):
        event = Event()
        event.target, event.identifier = target[0], uuid.uuid4()
        self.calls.append((value, target, claims, event))
        return event


def outcome(completion):
    results = []
    completion.then(lambda value: results.append((True, value))).catch(
        lambda state, reason: results.append((False, reason)))
    return results


def test_acquisition_event_waits_for_claim_and_has_normal_event_result():
    subsystem = Subsystem()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity], mode=RESOURCE_ACTIVITY)
    event = session.acquire_event()
    results = outcome(event.after())
    resource = subsystem.discover()
    assert event.is_in_progress() and not results
    resource.claims[0].admit()
    assert results == [(True, event)]
    assert event.get_event_state() == EVENT_OK
    assert event.get_state(identity[0]) == EVENT_OK
    assert not event.is_in_progress()
    assert session.is_active()


def test_cancelled_acquisition_event_cannot_complete_success_after_late_admission():
    subsystem = Subsystem()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity], mode=RESOURCE_ACTIVITY)
    event = session.acquire_event()
    results = outcome(event.after())
    resource = subsystem.discover()
    event.cancel(b"Operator cancelled")
    release = outcome(session.release())
    resource.claims[0].admit()
    resource.claims[0].cleaned()
    assert results == [(False, b"Operator cancelled")]
    assert release == [(True, session)]
    assert not session.is_active()


def test_event_waits_for_ownership_then_uses_the_existing_provider():
    subsystem, provider = Subsystem(), Provider()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity], mode=RESOURCE_ACTIVITY, purpose="test")
    event = session.call(provider, b"payload", target=[identity[0]])
    results = outcome(event.after())
    assert not provider.calls
    resource = subsystem.discover()
    assert resource.claims[0].mode == RESOURCE_ACTIVITY
    assert not provider.calls
    resource.claims[0].admit()
    payload, targets, claims, actual = provider.calls[0]
    assert (payload, targets, claims) == (b"payload", [identity[0]], [resource.claims[0]])
    actual.completion.call(actual)
    assert results == [(True, event)]
    assert event.get_states() == {identity[0]: (EVENT_OK, b"done")}


def test_incomplete_group_rolls_back_and_waits_for_cleanup():
    subsystem = Subsystem()
    identities = [(uuid.UUID(int=1), b"control"), (uuid.UUID(int=2), b"control")]
    session = ResourceSession(subsystem, reversed(identities), mode=RESOURCE_ACTIVITY)
    results = outcome(session.acquire())
    assert subsystem.lookups[0][0] == identities[0]
    first = subsystem.discover().claims[0]
    first.admit()
    second = subsystem.discover().claims[0]
    second.reject()
    assert first.release_count == 1
    assert not results
    first.cleaned()
    assert results == [(False, b"busy")]


def test_release_during_discovery_cannot_admit_a_late_claim():
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")])
    acquired = outcome(session.acquire())
    released = outcome(session.release())
    assert not released
    resource = subsystem.discover()
    assert not resource.claims
    assert acquired == [(False, b"Resource acquisition was cancelled.")]
    assert released == [(True, session)]


def test_releasing_active_session_waits_and_never_reuses_its_claim():
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")], mode=RESOURCE_ACTIVITY)
    session.acquire()
    claim = subsystem.discover().claims[0]
    claim.admit()
    released = outcome(session.release())
    assert not session.is_active() and not released
    assert claim.release_count == 1
    session.release()
    assert claim.release_count == 1
    claim.cleaned()
    assert released == [(True, session)]
    provider = Provider()
    event = session.call(provider, b"late", target=[claim.identity[0]])
    assert outcome(event.after())[0][0] is False
    assert not provider.calls


def test_two_activity_sessions_never_reuse_one_claim_even_for_same_subsystem():
    subsystem = Subsystem()
    identity = uuid.uuid4(), b"control"
    first = ResourceSession(subsystem, [identity], mode=RESOURCE_ACTIVITY)
    second = ResourceSession(subsystem, [identity], mode=RESOURCE_ACTIVITY)
    first.acquire()
    first_claim = subsystem.discover().claims[0]
    first_claim.admit()
    results = outcome(second.acquire())
    second_claim = subsystem.discover().claims[0]
    assert second_claim is not first_claim
    second_claim.reject()
    assert results == [(False, b"busy")]
    assert first_claim.is_active()


def test_cancelled_waiting_command_is_not_dispatched_after_admission():
    subsystem, provider = Subsystem(), Provider()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity], mode=RESOURCE_OPERATOR)
    event = session.call(provider, b"cancel me", target=[identity[0]])
    event.cancel()
    claim = subsystem.discover().claims[0]
    claim.admit()
    assert not provider.calls
    assert outcome(event.after()) == [(False, b"Cancelled")]


def test_multi_provider_kv_write_sends_only_the_destination_claim():
    subsystem = Subsystem()
    identities = [(uuid.UUID(int=1), b"control"), (uuid.UUID(int=2), b"control")]
    session = ResourceSession(subsystem, identities)
    writes = []

    class RemoteKV:
        def get_provider_uuid(self): return identities[1][0]
        def try_set(self, value, *, claims):
            writes.append((value, claims))
            completion = Completion()
            completion.call(b"written")
            return completion.get_handle()

    results = outcome(session.set(RemoteKV(), b"value"))
    first = subsystem.discover().claims[0]
    first.admit()
    second = subsystem.discover().claims[0]
    assert not writes
    second.admit()
    assert writes == [(b"value", [second])]
    assert results == [(True, b"written")]
    with pytest.raises(ValueError, match="not part"):
        session.set(SimpleNamespace(get_provider_uuid=uuid.uuid4), b"wrong target")


def test_operator_retries_failed_admission_only_on_the_next_explicit_command():
    subsystem, provider = Subsystem(), Provider()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity])
    first = session.call(provider, b"first", [identity[0]])
    rejected = subsystem.discover().claims[0]
    rejected.reject()
    assert outcome(first.after()) == [(False, b"busy")]
    assert len(subsystem.lookups) == 1 and not provider.calls
    second = session.call(provider, b"second", [identity[0]])
    admitted = subsystem.discover().claims[0]
    assert admitted is not rejected
    admitted.admit()
    assert provider.calls[0][0] == b"second"
    provider.calls[0][3].completion.call(provider.calls[0][3])
    assert outcome(second.after()) == [(True, second)]


@pytest.mark.parametrize("mode", [RESOURCE_OPERATOR, RESOURCE_ACTIVITY])
def test_explicit_release_is_terminal_even_after_reconciliation(mode):
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")], mode=mode)
    session.acquire()
    claim = subsystem.discover().claims[0]
    claim.admit()
    previous = outcome(session.release())
    claim.cleanup_failed()
    assert previous == [(False, b"cleanup unconfirmed")]
    assert session.get_state() == "failed"
    # A failed cleanup record is not cleared merely because the device says ready.
    failed = outcome(session.reconcile())
    subsystem.discover().report(claims=[claim])
    assert failed[0][0] is False and session.get_state() == "failed"
    recovering = outcome(session.reconcile())
    subsystem.discover().report(state=RESOURCE_RECOVERING)
    assert recovering[0][0] is False and session.get_state() == "failed"
    recovered = outcome(session.reconcile())
    subsystem.discover().report()
    assert recovered == [(True, session)] and session.get_state() == "released"
    assert previous == [(False, b"cleanup unconfirmed")]
    before = len(subsystem.lookups)
    assert outcome(session.acquire())[0][0] is False
    assert len(subsystem.lookups) == before


def test_operator_disconnect_requires_verified_cleanup_then_a_fresh_claim():
    subsystem, provider = Subsystem(), Provider()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity])
    session.acquire()
    old = subsystem.discover().claims[0]
    old.admit()
    old.state = b"invalid"
    assert session.get_state() == "invalid"
    assert len(subsystem.lookups) == 1  # Losing authority does not start anything.
    blocked = session.call(provider, b"blocked", [identity[0]])
    subsystem.discover().report(claims=[old])
    assert outcome(blocked.after())[0][0] is False and not provider.calls
    retry = session.call(provider, b"retry", [identity[0]])
    subsystem.discover().report()
    current = subsystem.discover().claims[0]
    assert current is not old and not provider.calls
    current.admit()
    assert provider.calls[0][0] == b"retry"
    provider.calls[0][3].completion.call(provider.calls[0][3])
    assert outcome(retry.after()) == [(True, retry)]


def test_activity_disconnect_never_reacquires_the_old_activity():
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")], mode=RESOURCE_ACTIVITY)
    session.acquire()
    claim = subsystem.discover().claims[0]
    claim.admit()
    claim.state = b"invalid"
    assert outcome(session.acquire())[0][0] is False
    assert len(subsystem.lookups) == 1
    reconciled = outcome(session.reconcile())
    subsystem.discover().report()
    assert reconciled == [(True, session)]
    assert outcome(session.acquire())[0][0] is False


def test_reconciliation_waits_for_all_resources_and_checks_ungranted_request_ids():
    subsystem = Subsystem()
    identities = [(uuid.UUID(int=1), b"control"), (uuid.UUID(int=2), b"control")]
    session = ResourceSession(subsystem, identities, mode=RESOURCE_ACTIVITY)
    session.acquire()
    first = subsystem.discover().claims[0]
    first.admit()
    second = subsystem.discover().claims[0]
    second.admit()
    session.release()
    second.cleanup_failed()
    first.cleanup_failed()
    second.identifier = None
    unresolved = SimpleNamespace(get_uuid=uuid.uuid4, get_request_id=lambda: second.request_id,
                                 get_state=lambda: b"cleanup_failed")
    result = outcome(session.reconcile())
    subsystem.discover().report()
    assert not result
    subsystem.discover().report(claims=[unresolved])
    assert result[0][0] is False and session.get_state() == "failed"
    result = outcome(session.reconcile())
    subsystem.discover().report()
    assert not result
    subsystem.discover().report()
    assert result == [(True, session)]


def test_release_during_claim_creation_waits_for_the_created_claim_cleanup():
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")])
    session.acquire()
    identity, discovered = subsystem.lookups[-1]
    entered, resume = threading.Event(), threading.Event()

    class SlowResource(Resource):
        def claim(self, **kwargs):
            entered.set()
            assert resume.wait(2)
            return super().claim(**kwargs)

    resource = SlowResource(identity)
    worker = threading.Thread(target=lambda: discovered.call(resource))
    worker.start()
    assert entered.wait(2)
    released = outcome(session.release())
    assert not released
    resume.set()
    worker.join(2)
    assert not worker.is_alive()
    assert resource.claims[0].release_count == 1 and not released
    resource.claims[0].cleaned()
    assert released == [(True, session)]


def test_cancellation_during_command_dispatch_waits_for_real_cancellation():
    subsystem = Subsystem()
    identity = uuid.uuid4(), b"control"
    entered, resume = threading.Event(), threading.Event()

    class SlowProvider(Provider):
        def call(self, *args, **kwargs):
            entered.set()
            assert resume.wait(2)
            return super().call(*args, **kwargs)

    provider = SlowProvider()
    session = ResourceSession(subsystem, [identity])
    event = session.call(provider, b"run", [identity[0]])
    claim = subsystem.discover().claims[0]
    worker = threading.Thread(target=claim.admit)
    worker.start()
    assert entered.wait(2)
    cancelled = outcome(event.cancel())
    assert not cancelled
    resume.set()
    worker.join(2)
    assert not worker.is_alive() and not cancelled
    actual = provider.calls[0][3]
    actual.completion.throw(state=1, reason=b"cancelled")
    actual.cancelled.call(actual)
    assert cancelled == [(True, event)]


def test_acquisition_subscribers_run_outside_the_session_lock():
    subsystem = Subsystem()
    session = ResourceSession(subsystem, [(uuid.uuid4(), b"control")])
    checked = []

    def acquired(_session):
        worker = threading.Thread(target=lambda: checked.append(session.is_active()))
        worker.start()
        worker.join(2)
        assert not worker.is_alive()

    session.acquire().then(acquired)
    subsystem.discover().claims[0].admit()
    assert checked == [True]


def test_concurrent_operator_commands_share_only_their_pending_admission():
    subsystem, provider = Subsystem(), Provider()
    identity = uuid.uuid4(), b"control"
    session = ResourceSession(subsystem, [identity])
    barrier = threading.Barrier(4)
    events = []

    def command():
        barrier.wait()
        events.append(session.call(provider, b"adjust", [identity[0]]))

    workers = [threading.Thread(target=command) for _ in range(4)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(2)
        assert not worker.is_alive()
    assert len(subsystem.lookups) == 1
    resource = subsystem.discover()
    assert len(resource.claims) == 1
    resource.claims[0].admit()
    assert len(provider.calls) == len(events) == 4
    assert all(call[2] == [resource.claims[0]] for call in provider.calls)
