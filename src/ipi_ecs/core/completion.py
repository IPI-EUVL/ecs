"""Small retained completions for ECS operations.

Unlike an event, a completion has one terminal outcome. Subscribers may register
before or after that outcome; each matching registration is invoked once. This
is a notification primitive, not a promise chain: callback return values do not
change the outcome, and callback exceptions are logged independently.
"""

from __future__ import annotations

import logging
import threading
from typing import Callable


_logger = logging.getLogger(__name__)


class Completion:
    class Handle:
        def __init__(self, completion: "Completion") -> None:
            self._completion = completion

        def then(self, fn: Callable, pargs=None, kwargs=None) -> "Completion.Handle":
            self._completion._subscribe(True, fn, pargs, kwargs)
            return self

        def catch(self, fn: Callable, pargs=None, kwargs=None) -> "Completion.Handle":
            self._completion._subscribe(False, fn, pargs, kwargs)
            return self

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._outcome: tuple[bool, tuple, dict] | None = None
        self._subscribers: list[tuple[bool, Callable, tuple, dict]] = []
        self._handle = self.Handle(self)

    def get_handle(self) -> "Completion.Handle":
        return self._handle

    def then(self, fn: Callable, pargs=None, kwargs=None) -> "Completion.Handle":
        return self._handle.then(fn, pargs, kwargs)

    def catch(self, fn: Callable, pargs=None, kwargs=None) -> "Completion.Handle":
        return self._handle.catch(fn, pargs, kwargs)

    def call(self, *args, **kwargs) -> bool:
        """Settle successfully; return False if an outcome already exists."""
        return self._settle(True, args, kwargs)

    def throw(self, *args, **kwargs) -> bool:
        """Settle unsuccessfully; return False if an outcome already exists."""
        return self._settle(False, args, kwargs)

    def do_fail(self, *args, **kwargs) -> bool:
        return self.throw(*args, **kwargs)

    def _subscribe(self, success: bool, fn: Callable, pargs, kwargs) -> None:
        if not callable(fn):
            raise TypeError("Completion callback must be callable.")
        subscriber = (success, fn, tuple(() if pargs is None else pargs), dict(kwargs or {}))
        with self._lock:
            outcome = self._outcome
            if outcome is None:
                self._subscribers.append(subscriber)
                return
        if outcome[0] is success:
            self._invoke(subscriber, outcome)

    def _settle(self, success: bool, args: tuple, kwargs: dict) -> bool:
        with self._lock:
            if self._outcome is not None:
                return False
            outcome = (success, tuple(args), dict(kwargs))
            self._outcome = outcome
            subscribers = self._subscribers
            self._subscribers = []
        for subscriber in subscribers:
            if subscriber[0] is success:
                self._invoke(subscriber, outcome)
        return True

    @staticmethod
    def _invoke(subscriber: tuple, outcome: tuple) -> None:
        _, fn, extra_args, extra_kwargs = subscriber
        _, args, kwargs = outcome
        try:
            fn(*(args + extra_args), **(extra_kwargs | kwargs))
        except Exception:
            _logger.exception("Completion callback failed.")
