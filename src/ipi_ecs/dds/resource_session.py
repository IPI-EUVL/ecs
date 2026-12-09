"""Claim scopes for existing DDS event and KV clients.

A session represents one activity or one operator connection. Acquisition is
sequential with rollback, not an atomic multi-resource reservation. Commands use
the same providers and handlers as ordinary DDS calls, with explicit claims.
"""
from __future__ import annotations

import threading
import time
import uuid

import mt_events

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.magics import EVENT_OK, EVENT_PENDING, EVENT_REJ, TRANSOP_STATE_REJ
from ipi_ecs.dds.resources import (
    CLAIM_RELEASED, RESOURCE_ACTIVITY, RESOURCE_OPERATOR, RESOURCE_READY,
)


def _reason(value):
    return value if isinstance(value, bytes) else str(value).encode("utf-8")


class _SessionEvent:
    """The usual event handle, including time spent acquiring its claims."""
    def __init__(self, name, targets):
        self.__name = name
        self.__targets = tuple(targets)
        self.__uuid = uuid.uuid4()
        self.__started = time.time()
        self.__event = None
        self.__failure = None
        self.__succeeded = False
        self.__cancelled = False
        self.__dispatching = False
        self.__cancel_completion = None
        self.__cancel_reason = b"Cancelled"
        self.__completion = Completion()
        self.__data = mt_events.Event()
        self.__lock = threading.RLock()

    def attach(self, event):
        with self.__lock:
            self.__event = event
            self.__dispatching = False
            cancelled = self.__cancelled
        event.on_data().chain(self.__data)
        event.after().then(lambda _result: self.__completion.call(self)).catch(self.fail)
        self.__data.call()
        if cancelled:
            self.__cancel_attached(event)

    def dispatch(self, factory):
        with self.__lock:
            if self.__cancelled:
                return
            self.__dispatching = True
        try:
            self.attach(factory())
        except Exception as exc:
            with self.__lock:
                self.__dispatching = False
                cancellation = self.__cancel_completion
            self.fail(reason=_reason(exc))
            if cancellation is not None:
                cancellation.throw(state=TRANSOP_STATE_REJ, reason=_reason(exc))

    def __cancel_attached(self, event):
        event.cancel(self.__cancel_reason).then(
            lambda _event: self.__cancel_completion.call(self)
        ).catch(self.__cancel_completion.throw)

    def fail(self, state=TRANSOP_STATE_REJ, reason=b"Resource command failed"):
        with self.__lock:
            self.__failure = _reason(reason)
        self.__completion.throw(state=state, reason=self.__failure)
        self.__data.call()

    def complete(self):
        """Complete an acquisition-only operation without dispatching an event."""
        with self.__lock:
            if self.__cancelled or self.__failure is not None:
                return
            self.__succeeded = True
        self.__completion.call(self)
        self.__data.call()

    def is_cancelled(self):
        with self.__lock:
            return self.__cancelled

    def cancel(self, reason=b"Cancelled"):
        with self.__lock:
            if self.__cancel_completion is not None:
                return self.__cancel_completion.get_handle()
            self.__cancel_completion = Completion()
            if self.__succeeded:
                self.__cancel_completion.call(self)
                return self.__cancel_completion.get_handle()
            self.__cancel_reason = _reason(reason)
            self.__cancelled = True
            event = self.__event
            dispatching = self.__dispatching
        if event is not None:
            self.__cancel_attached(event)
        elif not dispatching:
            self.fail(reason=reason)
            self.__cancel_completion.call(self)
        return self.__cancel_completion.get_handle()

    def abort(self): return self.cancel()
    def after(self): return self.__completion.get_handle()
    def on_data(self): return self.__data
    def get_name(self): return self.__name
    def get_uuid(self): return self.__uuid if self.__event is None else self.__event.get_uuid()
    def get_time_initiated(self): return self.__started
    def get_last_update(self):
        return (self.__started, None) if self.__event is None else self.__event.get_last_update()
    def get_states(self):
        if self.__event is not None:
            return self.__event.get_states()
        return {target: (EVENT_REJ if self.__failure is not None else EVENT_OK if self.__succeeded else EVENT_PENDING, self.__failure)
                for target in self.__targets}
    def get_state(self, target): return self.get_states().get(target, (None, None))[0]
    def get_result(self, target): return self.get_states().get(target, (None, None))[1]
    def get_reason(self):
        return self.__failure if self.__failure is not None or self.__event is None else self.__event.get_reason()
    def get_event_state(self):
        if self.__failure is not None:
            return EVENT_REJ
        if self.__succeeded:
            return EVENT_OK
        return EVENT_PENDING if self.__event is None else self.__event.get_event_state()
    def is_in_progress(self):
        return not self.__succeeded and self.__failure is None and (self.__event is None or self.__event.is_in_progress())


class ResourceSession:
    def __init__(self, subsystem, resources, *, mode=RESOURCE_OPERATOR, purpose=""):
        entries = tuple(resources)
        if not entries or len(set(entries)) != len(entries):
            raise ValueError("A resource session needs distinct resource identities.")
        if any(not isinstance(provider, uuid.UUID) or not isinstance(name, bytes) for provider, name in entries):
            raise TypeError("Resource identities are (provider UUID, byte name) pairs.")
        if mode not in (RESOURCE_ACTIVITY, RESOURCE_OPERATOR):
            raise ValueError("A resource session uses activity or operator mode.")
        self.__subsystem = subsystem
        self.__resources = tuple(sorted(entries, key=lambda entry: (entry[0].int, entry[1])))
        self.__mode = mode
        self.__purpose = purpose
        self.__lock = threading.RLock()
        self.__state = "new"
        self.__claims = []
        self.__acquired = None
        self.__released = None
        self.__lookup_pending = False
        self.__release_started = False
        self.__release_reason = b"Released"
        self.__acquire_failure = None
        self.__closed = False
        self.__generation = 0
        self.__retry = None
        self.__reconciling = None

    def get_state(self):
        with self.__lock:
            if self.__state == "active" and not all(claim.is_active() for claim in self.__claims):
                return "invalid"
            return self.__state

    def is_active(self): return self.get_state() == "active"

    def get_claims(self):
        with self.__lock:
            if not self.is_active():
                raise ValueError("Resource session is not active.")
            return tuple(self.__claims)

    def acquire(self):
        retry = None
        with self.__lock:
            state = self.get_state()
            if self.__closed:
                return self.__rejected(b"Resource session is already closed.")
            if self.__retry is not None:
                return self.__retry.get_handle()
            if state in ("acquiring", "active"):
                return self.__acquired.get_handle()
            if self.__mode == RESOURCE_OPERATOR and state in ("invalid", "failed"):
                retry = self.__retry = Completion()
            elif self.__mode == RESOURCE_OPERATOR and state == "released":
                self.__reset()
            elif state != "new":
                return self.__rejected(b"Resource session is not reusable; create a new activity session.")
            if retry is None:
                self.__acquired = completion = Completion()
                self.__state = "acquiring"
                generation = self.__generation
        if retry is not None:
            def retried(session):
                with self.__lock:
                    if self.__retry is retry:
                        self.__retry = None
                retry.call(session)

            def failed(state=TRANSOP_STATE_REJ, reason=b"Resource ownership could not be reconciled"):
                with self.__lock:
                    if self.__retry is retry:
                        self.__retry = None
                retry.throw(state=state, reason=reason)

            def reconciled(_session):
                with self.__lock:
                    self.__retry = None
                self.acquire().then(retried).catch(failed)

            self.reconcile().then(reconciled).catch(failed)
            return retry.get_handle()
        self.__next_resource(0, generation)
        return completion.get_handle()

    def acquire_event(self):
        """Acquire this scope through the ordinary cancellable event interface.

        This lets a procedure compose ownership without broadcasting an empty
        lifecycle call. As with ``call``, releasing the session drains any
        acquisition that was cancelled while provider admission was pending.
        """
        event = _SessionEvent(b"resource acquisition", dict.fromkeys(provider for provider, _ in self.__resources))
        self.acquire().then(lambda _session: event.complete()).catch(event.fail)
        return event

    @staticmethod
    def __rejected(reason):
        result = Completion()
        result.throw(state=TRANSOP_STATE_REJ, reason=reason)
        return result.get_handle()

    def __reset(self):
        self.__generation += 1
        self.__state = "new"
        self.__claims = []
        self.__acquired = self.__released = None
        self.__lookup_pending = self.__release_started = False
        self.__acquire_failure = None

    def __next_resource(self, index, generation):
        with self.__lock:
            if generation != self.__generation:
                return
            releasing = self.__state != "acquiring"
            completed = not releasing and index == len(self.__resources)
            if completed:
                self.__state = "active"
                completion = self.__acquired
            elif not releasing:
                provider, name = self.__resources[index]
                self.__lookup_pending = True
        if releasing:
            self.__finish_release()
            return
        if completed:
            completion.call(self)
            return

        def found(resource):
            with self.__lock:
                if generation != self.__generation:
                    return
                acquiring = self.__state == "acquiring"
                if not acquiring:
                    self.__lookup_pending = False
            if not acquiring:
                self.__finish_release()
                return
            try:
                claim = resource.claim(mode=self.__mode, purpose=self.__purpose)
            except Exception as exc:
                failed(reason=_reason(exc))
                return
            with self.__lock:
                self.__claims.append(claim)
                self.__lookup_pending = False
                releasing = self.__state != "acquiring"
            claim.after().then(lambda _claim: self.__next_resource(index + 1, generation)).catch(
                lambda state=TRANSOP_STATE_REJ, reason=b"Resource admission failed":
                    self.__failed(generation, state, reason))
            if releasing:
                self.__finish_release()

        def failed(state=TRANSOP_STATE_REJ, reason=b"Resource discovery failed"):
            with self.__lock:
                if generation != self.__generation:
                    return
                self.__lookup_pending = False
            self.__failed(generation, state, reason)

        try:
            self.__subsystem.get_resource(provider, name).then(found).catch(failed)
        except Exception as exc:
            failed(reason=_reason(exc))

    def __failed(self, generation, state=TRANSOP_STATE_REJ, reason=b"Resource acquisition failed"):
        with self.__lock:
            if generation != self.__generation:
                return
            self.__acquire_failure = (state, _reason(reason))
        self.__release(b"Rolling back incomplete resource acquisition.", explicit=False)

    def release(self, reason=b"Released"):
        return self.__release(reason, explicit=True)

    def __release(self, reason, *, explicit):
        with self.__lock:
            self.__closed = self.__closed or explicit
            if self.__released is not None:
                return self.__released.get_handle()
            self.__released = Completion()
            self.__release_reason = _reason(reason)
            self.__state = "releasing"
        self.__finish_release()
        return self.__released.get_handle()

    def __finish_release(self):
        with self.__lock:
            if self.__state != "releasing" or self.__lookup_pending or self.__release_started:
                return
            self.__release_started = True
            claims = list(reversed(self.__claims))
            generation = self.__generation
            acquired, released = self.__acquired, self.__released

        errors = []

        def next_claim(_result=None):
            if not claims:
                with self.__lock:
                    if generation != self.__generation:
                        return
                    self.__state = "failed" if errors else "released"
                    failure = self.__acquire_failure
                reason = b"; ".join(errors)
                if failure is not None:
                    state, detail = failure
                    acquired.throw(state=state, reason=detail + (b" Cleanup: " + reason if reason else b""))
                elif acquired is not None:
                    acquired.throw(state=TRANSOP_STATE_REJ, reason=b"Resource acquisition was cancelled.")
                if errors:
                    released.throw(state=TRANSOP_STATE_REJ, reason=reason)
                else:
                    released.call(self)
                return
            claim = claims.pop(0)
            if claim.get_state() == b"rejected":
                next_claim()
                return
            try:
                operation = claim.release(self.__release_reason)
                operation.after().then(next_claim).catch(failed)
            except Exception as exc:
                failed(reason=_reason(exc))

        def failed(state=TRANSOP_STATE_REJ, reason=b"Resource cleanup failed"):
            errors.append(_reason(reason))
            next_claim()

        next_claim()

    def reconcile(self):
        """Verify old claims have drained after recovery; never recover hardware.

        A successful fresh status check marks this scope released. Earlier
        release failures retain their original outcome. Explicitly closed
        scopes and activity scopes cannot be reacquired after reconciliation.
        """
        with self.__lock:
            if self.__reconciling is not None:
                return self.__reconciling.get_handle()
            if self.get_state() not in ("invalid", "failed", "released"):
                return self.__rejected(b"Resource session is not awaiting reconciliation.")
            result = self.__reconciling = Completion()
            generation = self.__generation
            grouped = {}
            for claim in self.__claims:
                grouped.setdefault(claim.get_resource(), []).append(claim)
            remaining = iter(grouped.items())

        def failed(state=TRANSOP_STATE_REJ, reason=b"Resource cleanup remains unconfirmed"):
            with self.__lock:
                if self.__reconciling is result:
                    self.__reconciling = None
            result.throw(state=state, reason=_reason(reason))

        def next_resource():
            identity, claims = next(remaining, (None, None))
            if identity is None:
                with self.__lock:
                    current = generation == self.__generation and self.get_state() in ("invalid", "failed", "released")
                    if current:
                        self.__state = "released"
                        self.__reconciling = None
                if current:
                    result.call(self)
                else:
                    failed(reason=b"Resource session changed during reconciliation.")
                return
            provider, name = identity

            def checked(status):
                try:
                    if (status.get_provider_uuid(), status.get_name()) != identity or status.get_state() != RESOURCE_READY:
                        raise ValueError("Provider recovery/readiness has not been confirmed.")
                    for claim in claims:
                        claim_id = claim.get_uuid()
                        request_id = claim.get_request_uuid()
                        for held in status.get_claims():
                            if ((claim_id is not None and held.get_uuid() == claim_id)
                                    or held.get_request_id() == request_id):
                                if held.get_state() != CLAIM_RELEASED:
                                    raise ValueError("An earlier claim still has active or unconfirmed cleanup.")
                    next_resource()
                except Exception as exc:
                    failed(reason=_reason(exc))

            def discovered(resource):
                try:
                    resource.get_status().then(checked).catch(failed)
                except Exception as exc:
                    failed(reason=_reason(exc))

            try:
                self.__subsystem.get_resource(provider, name).then(discovered).catch(failed)
            except Exception as exc:
                failed(reason=_reason(exc))

        next_resource()
        return result.get_handle()

    def close(self):
        return self.release(b"Resource session closed.")

    def call(self, event_provider, value, target):
        targets = tuple(target)
        if not targets or len(set(targets)) != len(targets):
            raise ValueError("Resource commands require explicit, unique targets.")
        known = {provider for provider, _name in self.__resources}
        if not set(targets).issubset(known):
            raise ValueError("Event target is not part of this resource session.")
        event = _SessionEvent(event_provider.get_name(), targets)

        def acquired(_session):
            if event.is_cancelled():
                return
            try:
                claims = [claim for claim in self.get_claims() if claim.get_resource()[0] in targets]
                event.dispatch(lambda: event_provider.call(value, target=list(targets), claims=claims))
            except Exception as exc:
                event.fail(reason=_reason(exc))

        self.acquire().then(acquired).catch(event.fail)
        return event

    def set(self, remote_kv, value):
        provider_uuid = remote_kv.get_provider_uuid()
        if provider_uuid not in {provider for provider, _name in self.__resources}:
            raise ValueError("KV provider is not part of this resource session.")
        result = Completion()

        def acquired(_session):
            try:
                claims = [claim for claim in self.get_claims() if claim.get_resource()[0] == provider_uuid]
                remote_kv.try_set(value, claims=claims).then(result.call).catch(result.throw)
            except Exception as exc:
                result.throw(state=TRANSOP_STATE_REJ, reason=_reason(exc))

        self.acquire().then(acquired).catch(result.throw)
        return result.get_handle()
