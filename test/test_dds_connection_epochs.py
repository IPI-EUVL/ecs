import threading
from types import SimpleNamespace

from ipi_ecs.dds.client import DDSClient


def _client() -> DDSClient:
    instance = object.__new__(DDSClient)
    instance._DDSClient__is_ready = False
    instance._DDSClient__handshake_received = False
    instance._DDSClient__connection_epoch = 0
    instance._DDSClient__last_connection_epoch = None
    instance._DDSClient__connection_listeners = []
    instance._DDSClient__connection_listener_lock = threading.RLock()
    instance._DDSClient__ready_event = SimpleNamespace(call=lambda: None)
    instance._DDSClient__ready_awaiter = SimpleNamespace(call=lambda: None)
    instance._DDSClient__subsystem_handles = {}
    instance._DDSClient__refresh_subscriptions = lambda: None
    instance._DDSClient__socket = SimpleNamespace(is_shutdown=lambda: False)
    instance._DDSClient__log = lambda *_args, **_kwargs: None
    return instance


def test_connection_epochs_record_ready_lost_and_reconnected_transitions() -> None:
    client = _client()
    events = []
    remove_listener = client.add_connection_epoch_listener(events.append)

    client._DDSClient__ready()
    assert client.is_ready() is True
    assert client.get_connection_epoch() == events[-1]
    client._DDSClient__disconnected()
    client._DDSClient__disconnected()
    client._DDSClient__ready()

    assert [(event.transition, event.epoch, event.ready) for event in events] == [
        ("ready", 1, True),
        ("lost", 1, False),
        ("reconnected", 2, True),
    ]
    assert all(event.intentional is False for event in events)
    assert all(event.observed_unix_ns > 0 for event in events)
    assert all(event.observed_monotonic_ns > 0 for event in events)

    remove_listener()
    client._DDSClient__disconnected()
    assert len(events) == 3


def test_connection_epoch_listener_replays_state_and_isolates_failures() -> None:
    client = _client()
    client._DDSClient__ready()
    replayed = []

    client.add_connection_epoch_listener(
        lambda _event: (_ for _ in ()).throw(RuntimeError("listener failed"))
    )
    client.add_connection_epoch_listener(replayed.append)
    assert [event.transition for event in replayed] == ["ready"]

    client._DDSClient__socket = SimpleNamespace(is_shutdown=lambda: True)
    client._DDSClient__disconnected()

    assert [event.transition for event in replayed] == ["ready", "lost"]
    assert replayed[-1].intentional is True
    assert client.is_ready() is False