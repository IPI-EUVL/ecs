"""Lifecycle snapshots must never hold the DDS receive thread or shutdown."""
import threading
import time
import uuid
from types import SimpleNamespace

import mt_events
import pytest

from ipi_ecs.core.completion import Completion
from ipi_ecs.dds import client, subsystem
from ipi_ecs.dds.types import ByteTypeSpecifier
from ipi_ecs.gui import lifecycle_gui


@pytest.fixture
def interface(monkeypatch):
    calls = []
    ready = Completion()
    handle = SimpleNamespace(add_event_provider=lambda name: object(), get_all=lambda: [])

    class Client:
        def __init__(self, *args, **kwargs): pass
        def when_ready(self): return ready.get_handle()
        def register_subsystem(self, *args, **kwargs):
            calls.append("register")
            return handle
        def on_remote_system_update(self): return mt_events.Event()
        def close(self):
            assert instance._LifecycleInterface__stopping.is_set()
            calls.append("client_close")

    class Daemon:
        def add(self, callback): self.callback = callback
        def start(self): pass
        def stop(self):
            assert instance._LifecycleInterface__stopping.is_set()
            calls.append("worker_stop")

    monkeypatch.setattr(lifecycle_gui.client, "DDSClient", Client)
    monkeypatch.setattr(lifecycle_gui.daemon, "Daemon", Daemon)
    instance = lifecycle_gui.LifecycleInterface(uuid.uuid4())
    yield instance, ready, handle, calls
    instance.close()


def row(identifier=None, kvs=()):
    identifier = identifier or uuid.uuid4()
    info = SimpleNamespace(
        get_uuid=lambda: identifier, get_name=lambda: "test", get_temporary=lambda: False,
        get_kvs=lambda: list(kvs), get_events=lambda: ([], []),
    )
    status = subsystem.SubsystemStatus(subsystem.SubsystemStatus.STATE_ALIVE)
    return SimpleNamespace(get_info=lambda: info), status


def test_ready_callback_queues_snapshot_for_worker(interface, monkeypatch):
    instance, ready, handle, calls = interface
    snapshots = []
    monkeypatch.setattr(instance, "_LifecycleInterface__emit_snapshot", lambda: snapshots.append(threading.get_ident()))
    ready.call()
    assert calls == ["register"]
    assert snapshots == []
    command = instance._LifecycleInterface__cmd_queue.get_nowait()
    assert command == ("refresh",)
    instance._LifecycleInterface__handle_cmd(command)
    assert snapshots == [threading.get_ident()]


def test_shutdown_stops_worker_before_client_and_ignores_late_ready(interface):
    instance, ready, handle, calls = interface
    instance.close()
    ready.call()
    instance.request_refresh()
    instance._LifecycleInterface__handle_cmd(("refresh",))
    instance.close()
    assert calls == ["worker_stop", "client_close"]
    assert instance._LifecycleInterface__cmd_queue.empty()
    assert instance.pop_messages() == []


def test_lost_connection_during_snapshot_is_reported_without_killing_worker(interface):
    instance, ready, handle, calls = interface
    ready.call()
    handle.get_all = lambda: [row()]
    def disconnected(*args): raise IOError("Connection lost")
    handle.get_subsystem = disconnected
    instance._LifecycleInterface__emit_snapshot()
    assert instance.pop_messages() == [("error", "Connection lost")]
    handle.get_all = lambda: []
    instance._LifecycleInterface__emit_snapshot()
    assert instance.pop_messages()[0][0] == "snapshot"


def test_snapshot_budget_is_shared_across_rows(interface, monkeypatch):
    instance, ready, handle, calls = interface
    ready.call()
    handle.get_all = lambda: [row() for _ in range(20)]
    pending = SimpleNamespace(get_state=lambda: client.TRANSOP_STATE_PENDING)
    requests = []
    def get_subsystem(*args):
        requests.append(args)
        return pending
    handle.get_subsystem = get_subsystem
    monkeypatch.setattr(instance, "_SNAPSHOT_TIMEOUT_S", 0.03)
    start = time.monotonic()
    snapshot = instance._LifecycleInterface__build_snapshot()
    assert time.monotonic() - start < 0.5
    assert len(snapshot["rows"]) == 20
    assert len(requests) == 1


def test_close_interrupts_pending_snapshot_and_drops_partial_result(interface):
    instance, ready, handle, calls = interface
    ready.call()
    handle.get_all = lambda: [row()]
    waiting = threading.Event()
    def pending_state():
        waiting.set()
        return client.TRANSOP_STATE_PENDING
    handle.get_subsystem = lambda *args: SimpleNamespace(get_state=pending_state)
    thread = threading.Thread(target=instance._LifecycleInterface__emit_snapshot)
    thread.start()
    try:
        assert waiting.wait(1)
        instance.close()
    finally:
        instance.close()
        thread.join(1)
    assert not thread.is_alive()
    assert instance.pop_messages() == []


def test_awaiter_accepts_already_completed_response_and_stops_pending_wait(interface):
    instance, ready, handle, calls = interface
    completed = Completion()
    completed.call(b"ready")
    result = instance._LifecycleInterface__await_awaiter(completed.get_handle(), timeout_s=0)
    assert result["ok"] and result["value"] == b"ready"
    instance.close()
    result = instance._LifecycleInterface__await_awaiter(Completion().get_handle(), timeout_s=60)
    assert not result["ok"]


def test_runtime_snapshot_uses_bounded_async_read(interface):
    instance, ready, handle, calls = interface
    ready.call()
    descriptor = subsystem.KVDescriptor(ByteTypeSpecifier(), b"lifecycle_manager_runtime_states")
    remote, _ = row(kvs=(descriptor,))
    class KV:
        @property
        def value(self): raise AssertionError("Snapshot must not use unbounded KV.value")
        def try_get(self): return Completion().get_handle()
    handle.add_remote_kv = lambda *args: KV()
    assert instance._LifecycleInterface__read_runtime_states(remote, timeout_s=0) == {}
