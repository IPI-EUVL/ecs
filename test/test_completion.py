import threading

from ipi_ecs.core.completion import Completion


def test_success_is_retained_for_multiple_early_and_late_subscribers():
    completion = Completion()
    handle = completion.get_handle()
    calls = []
    assert handle.then(lambda value: calls.append(("early", value))) is handle
    handle.catch(lambda *_args: calls.append(("wrong", None)))

    assert completion.call(42) is True
    assert completion.call(99) is False
    assert completion.throw("too late") is False
    handle.then(lambda value: calls.append(("late", value)))
    handle.then(lambda value: calls.append(("another", value)))

    assert calls == [("early", 42), ("late", 42), ("another", 42)]


def test_failure_and_extra_arguments_are_retained_and_copied():
    completion = Completion()
    calls = []
    extra_args = ["extra"]
    extra_kwargs = {"state": "default", "label": "original"}
    completion.catch(
        lambda *args, **kwargs: calls.append((args, kwargs)),
        extra_args,
        extra_kwargs,
    )
    extra_args.append("mutated")
    extra_kwargs["label"] = "mutated"

    assert completion.do_fail("error", state="rejected") is True
    completion.get_handle().catch(lambda *args, **kwargs: calls.append((args, kwargs)))
    completion.then(lambda *_args, **_kwargs: calls.append("wrong"))

    assert calls == [
        (("error", "extra"), {"state": "rejected", "label": "original"}),
        (("error",), {"state": "rejected"}),
    ]


def test_registration_during_callback_delivery_is_not_blocked_or_lost():
    completion = Completion()
    callback_started = threading.Event()
    finish_callback = threading.Event()
    calls = []

    def first(value):
        callback_started.set()
        assert finish_callback.wait(2)
        calls.append(("first", value))

    completion.then(first)
    worker = threading.Thread(target=lambda: completion.call("result"))
    worker.start()
    try:
        assert callback_started.wait(2)
        # Registration and a second settlement proceed while a callback runs.
        completion.then(lambda value: calls.append(("late", value)))
        assert completion.throw("ignored") is False
        assert calls == [("late", "result")]
    finally:
        finish_callback.set()
        worker.join(2)
    assert not worker.is_alive()
    assert calls == [("late", "result"), ("first", "result")]


def test_competing_outcomes_deliver_one_consistent_outcome():
    completion = Completion()
    start = threading.Barrier(3)
    calls = []
    results = []
    completion.then(lambda value: calls.append((True, value)))
    completion.catch(lambda value: calls.append((False, value)))

    def settle(success):
        start.wait(timeout=2)
        fn = completion.call if success else completion.throw
        results.append(fn(success))

    workers = [threading.Thread(target=settle, args=(success,)) for success in (True, False)]
    for worker in workers:
        worker.start()
    start.wait(timeout=2)
    for worker in workers:
        worker.join(2)
        assert not worker.is_alive()

    assert sorted(results) == [False, True]
    assert len(calls) == 1
    assert calls[0][0] == calls[0][1]
    completion.then(lambda value: calls.append((True, value)))
    completion.catch(lambda value: calls.append((False, value)))
    assert calls == [calls[0], calls[0]]


def test_callback_exception_does_not_suppress_other_subscribers(caplog):
    completion = Completion()
    calls = []

    def broken(_value):
        raise RuntimeError("subscriber failed")

    completion.then(broken)
    completion.then(calls.append)
    assert completion.call(3) is True
    completion.then(calls.append)

    assert calls == [3, 3]
    assert "subscriber failed" in caplog.text
