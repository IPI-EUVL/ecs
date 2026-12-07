"""Compose ordinary event-compatible operations without changing their API."""
from __future__ import annotations

import threading
import time
import uuid

import mt_events

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds.magics import EVENT_IN_PROGRESS, EVENT_OK, EVENT_PENDING, EVENT_REJ


def _reason(value):
    return value if isinstance(value, bytes) else str(value).encode("utf-8", errors="replace")


class LifecycleSequence:
    """Run factories in order; cancellation drains the current operation.

    Factories run outside this object's lock and return normal event handles.
    A factory is dispatched at most once. A cancelled sequence never dispatches
    a later factory, and does not report completion merely because a cancel
    request was acknowledged: the original event must also finish.
    """
    def __init__(self, factories, name="Lifecycle hook sequence"):
        self.__factories = tuple(factories)
        if any(not callable(factory) for factory in self.__factories):
            raise TypeError("Lifecycle sequence stages must be callable factories.")
        self.__name = name
        self.__uuid = uuid.uuid4()
        self.__started = time.time()
        self.__last_update = (self.__started, None)
        self.__lock = threading.RLock()
        self.__completion = Completion()
        self.__data = mt_events.Event()
        self.__cancel_completion = None
        self.__cancelled = False
        self.__cancel_reason = b"Cancelled"
        self.__cancel_sent = None
        self.__cancel_error = None
        self.__current = None
        self.__dispatching = False
        self.__advancing = False
        self.__index = 0
        self.__state = EVENT_PENDING
        self.__states = {}
        self.__reason = b""
        self.__advance()

    def __finish(self, success, reason=b""):
        with self.__lock:
            if self.__state in (EVENT_OK, EVENT_REJ):
                return
            self.__state = EVENT_OK if success else EVENT_REJ
            self.__reason = b"" if success else _reason(reason)
            self.__last_update = (time.time(), None)
            cancellation = self.__cancel_completion
        self.__data.call()
        if success:
            self.__completion.call(self)
        else:
            self.__completion.throw(state=EVENT_REJ, reason=self.__reason)
        if cancellation is not None:
            cancellation.call(self)

    def __advance(self):
        with self.__lock:
            if self.__advancing:
                return
            self.__advancing = True
        try:
            while True:
                with self.__lock:
                    if self.__state in (EVENT_OK, EVENT_REJ) or self.__current is not None:
                        return
                    cancelled = self.__cancelled
                    exhausted = self.__index == len(self.__factories)
                    if not cancelled and not exhausted:
                        factory = self.__factories[self.__index]
                        self.__index += 1
                        self.__dispatching = True
                if cancelled or exhausted:
                    self.__finish(not cancelled, self.__cancel_reason)
                    return
                try:
                    event = factory()
                    required = ("after", "is_in_progress", "get_event_state", "get_states", "get_reason", "cancel")
                    if any(not callable(getattr(event, method, None)) for method in required):
                        raise TypeError("Lifecycle factory must return an event-compatible handle.")
                except Exception as exc:
                    with self.__lock:
                        self.__dispatching = False
                    self.__finish(False, self.__cancel_reason if self.__cancelled else _reason(exc))
                    return
                with self.__lock:
                    self.__dispatching = False
                    self.__current = event
                    self.__state = EVENT_IN_PROGRESS
                    cancelled = self.__cancelled
                if callable(getattr(event, "on_data", None)):
                    event.on_data().chain(self.__data)
                # Bind both outcomes: some handles reject their completion,
                # others return themselves and expose failure in event state.
                event.after().then(lambda *_args, event=event: self.__stage_finished(event)).catch(
                    lambda *args, event=event, **kwargs: self.__stage_finished(
                        event, kwargs.get("reason", args[-1] if args else b"Lifecycle stage failed.")))
                self.__data.call()
                if cancelled:
                    self.__cancel_current(event)
                with self.__lock:
                    if self.__current is not None:
                        return
                # Retained completions may finish synchronously. Continue in
                # this loop rather than recursing once for every ready stage.
        finally:
            with self.__lock:
                self.__advancing = False
                resume = (self.__current is None and not self.__dispatching
                          and self.__state not in (EVENT_OK, EVENT_REJ))
            if resume:
                self.__advance()

    def __stage_finished(self, event, failure=None):
        with self.__lock:
            if self.__current is not event or self.__state in (EVENT_OK, EVENT_REJ):
                return
        if event.is_in_progress():
            return
        states = event.get_states()
        state = event.get_event_state()
        reason = failure if failure is not None else event.get_reason()
        with self.__lock:
            if self.__current is not event:
                return
            self.__states.update(states)
            self.__current = None
            self.__last_update = (time.time(), None)
            cancelled = self.__cancelled
            cancel_reason = self.__cancel_reason
        if cancelled:
            self.__finish(False, cancel_reason)
        elif failure is not None or state != EVENT_OK:
            self.__finish(False, reason or b"Lifecycle stage failed.")
        else:
            self.__advance()

    def __cancel_current(self, event):
        with self.__lock:
            if self.__current is not event or self.__cancel_sent is event:
                return
            self.__cancel_sent = event
            reason = self.__cancel_reason
        try:
            event.cancel(reason)
        except Exception as exc:
            # Failure to send cancellation does not prove the operation ended.
            # Its original completion remains the drain barrier.
            with self.__lock:
                self.__cancel_error = _reason(exc)

    def cancel(self, reason=b"Cancelled"):
        with self.__lock:
            if self.__cancel_completion is not None:
                return self.__cancel_completion.get_handle()
            self.__cancel_completion = completion = Completion()
            terminal = self.__state in (EVENT_OK, EVENT_REJ)
            if not terminal:
                self.__cancelled = True
                self.__cancel_reason = _reason(reason)
            current = self.__current
            dispatching = self.__dispatching
        if terminal:
            completion.call(self)
        elif current is not None:
            self.__cancel_current(current)
        elif not dispatching:
            self.__finish(False, self.__cancel_reason)
        return completion.get_handle()

    def abort(self): return self.cancel()
    def after(self): return self.__completion.get_handle()
    def on_data(self): return self.__data
    def get_uuid(self): return self.__uuid
    def get_name(self): return self.__name
    def get_time_initiated(self): return self.__started

    def get_last_update(self):
        with self.__lock:
            latest, current = self.__last_update, self.__current
        if current is not None and callable(getattr(current, "get_last_update", None)):
            stage_update = current.get_last_update()
            if stage_update is not None and stage_update[0] > latest[0]:
                return stage_update
        return latest

    def get_states(self):
        with self.__lock:
            result, current = self.__states.copy(), self.__current
        if current is not None:
            result.update(current.get_states())
        return result

    def get_state(self, target): return self.get_states().get(target, (None, None))[0]
    def get_result(self, target): return self.get_states().get(target, (None, None))[1]

    def get_event_state(self):
        with self.__lock:
            return self.__state

    def is_in_progress(self):
        return self.get_event_state() in (EVENT_PENDING, EVENT_IN_PROGRESS)

    def get_reason(self):
        with self.__lock:
            reason, current = self.__reason, self.__current
        return reason if current is None else current.get_reason()
