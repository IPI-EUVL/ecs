import queue
import threading
import uuid

import mt_events
import pytest

from ipi_ecs.core.transactions import (
    MAGIC_ACK_TRANS,
    MAGIC_NAK_TRANS,
    MAGIC_NEW_TRANS,
    MAGIC_RET_TRANS,
    TransactionManager,
)


def reply(manager, handle, kind, payload=b""):
    manager.received(bytes([kind]) + handle.get_uuid().bytes + payload)


def test_reply_before_callback_registration_is_retained():
    class ReplyingQueue(queue.Queue):
        def put(self, value, *args, **kwargs):
            super().put(value, *args, **kwargs)
            # Simulate the peer replying before send_transaction returns.
            manager.received(bytes([MAGIC_RET_TRANS]) + value[1:17] + b"claimed")

    manager = TransactionManager(ReplyingQueue())
    operation = manager.send_transaction(b"claim")
    calls = []
    assert operation.then(
        lambda label, handle: calls.append((label, handle.get_state(), handle.get_result())),
        ["first"],
    ) is operation
    operation.then(lambda handle: calls.append(("second", handle.get_state(), handle.get_result())))

    assert calls == [("first", operation.STATE_RET, b"claimed"), ("second", operation.STATE_RET, b"claimed")]


@pytest.mark.parametrize("terminal", [MAGIC_NAK_TRANS, MAGIC_RET_TRANS])
def test_terminal_reply_and_late_duplicates_notify_once(terminal):
    outgoing = queue.Queue()
    manager = TransactionManager(outgoing)
    operation = manager.send_transaction(b"request")
    calls = []
    operation.then(lambda handle: calls.append((handle.get_state(), handle.get_result())))
    reply(manager, operation, terminal, b"result" if terminal == MAGIC_RET_TRANS else b"")
    for kind in (MAGIC_ACK_TRANS, MAGIC_NAK_TRANS, MAGIC_RET_TRANS, terminal):
        reply(manager, operation, kind, b"late")

    state = operation.STATE_RET if terminal == MAGIC_RET_TRANS else operation.STATE_NAK
    result = b"result" if terminal == MAGIC_RET_TRANS else None
    assert calls == [(state, result)]
    operation.then(lambda handle: calls.append((handle.get_state(), handle.get_result())))
    assert calls == [(state, result), (state, result)]
    # Tolerance does not silently retransmit or add cancellation messages.
    assert outgoing.qsize() == 1


def test_abort_is_local_and_late_replies_cannot_complete_it():
    outgoing = queue.Queue()
    manager = TransactionManager(outgoing)
    operation = manager.send_transaction(b"mutate")
    calls = []
    operation.abort()
    operation.abort()
    operation.then(lambda handle: calls.append(handle.get_state()))
    for kind in (MAGIC_ACK_TRANS, MAGIC_NAK_TRANS, MAGIC_RET_TRANS):
        reply(manager, operation, kind, b"late")

    assert operation.get_state() == operation.STATE_ABORTED
    assert calls == [operation.STATE_ABORTED]
    assert outgoing.qsize() == 1
    assert outgoing.get_nowait()[0] == MAGIC_NEW_TRANS


def test_duplicate_ack_is_ignored_and_terminal_state_cannot_be_aborted():
    manager = TransactionManager(queue.Queue())
    operation = manager.send_transaction(b"request")
    calls = []
    operation.then(lambda handle: calls.append(handle.get_state()))
    reply(manager, operation, MAGIC_ACK_TRANS)
    reply(manager, operation, MAGIC_ACK_TRANS)
    reply(manager, operation, MAGIC_RET_TRANS, b"done")
    operation.abort()

    assert calls == [operation.STATE_ACK, operation.STATE_RET]
    assert operation.get_state() == operation.STATE_RET


def test_ack_and_result_race_delivers_stable_notification_states():
    manager = TransactionManager(queue.Queue())
    operation = manager.send_transaction(b"request")
    ack_entered = threading.Event()
    finish_ack = threading.Event()
    calls = []

    def callback(handle):
        if handle.get_state() == operation.STATE_ACK:
            ack_entered.set()
            assert finish_ack.wait(2)
        calls.append((handle.get_state(), handle.get_result()))

    operation.then(callback)
    worker = threading.Thread(target=lambda: reply(manager, operation, MAGIC_ACK_TRANS))
    worker.start()
    try:
        assert ack_entered.wait(2)
        reply(manager, operation, MAGIC_RET_TRANS, b"done")
        assert calls == [(operation.STATE_RET, b"done")]
    finally:
        finish_ack.set()
        worker.join(2)

    assert not worker.is_alive()
    assert calls == [(operation.STATE_RET, b"done"), (operation.STATE_ACK, None)]


def test_registration_during_terminal_delivery_receives_completion_once():
    manager = TransactionManager(queue.Queue())
    operation = manager.send_transaction(b"request")
    callback_entered = threading.Event()
    finish_callback = threading.Event()
    calls = []

    def first(handle):
        callback_entered.set()
        assert finish_callback.wait(2)
        calls.append(("first", handle.get_result()))

    operation.then(first)
    worker = threading.Thread(target=lambda: reply(manager, operation, MAGIC_RET_TRANS, b"done"))
    worker.start()
    try:
        assert callback_entered.wait(2)
        operation.then(lambda handle: calls.append(("late", handle.get_result())))
        assert calls == [("late", b"done")]
    finally:
        finish_callback.set()
        worker.join(2)
    assert not worker.is_alive()
    assert calls == [("late", b"done"), ("first", b"done")]


def test_callback_failure_does_not_suppress_other_subscribers(caplog):
    manager = TransactionManager(queue.Queue())
    operation = manager.send_transaction(b"request")
    calls = []

    def broken(handle):
        raise RuntimeError("broken subscriber")

    operation.then(broken)
    operation.then(lambda handle: calls.append(handle.get_result()))
    reply(manager, operation, MAGIC_RET_TRANS, b"done")
    assert calls == [b"done"]
    assert "broken subscriber" in caplog.text


def test_unknown_replies_are_ignored_and_state_change_event_still_works():
    manager = TransactionManager(queue.Queue())
    for kind in (MAGIC_ACK_TRANS, MAGIC_NAK_TRANS, MAGIC_RET_TRANS):
        manager.received(bytes([kind]) + uuid.uuid4().bytes + b"unknown")

    operation = manager.send_transaction(b"request")
    consumer = mt_events.EventConsumer()
    operation.on_state_change(consumer, "changed")
    reply(manager, operation, MAGIC_RET_TRANS, b"done")
    assert consumer.get(block=False) == "changed"
