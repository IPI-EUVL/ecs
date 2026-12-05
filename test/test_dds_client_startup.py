"""A connection may become ready immediately on a local DDS server."""
import uuid

from ipi_ecs.dds import client as dds_client


def test_socket_cannot_emit_initial_connection_events_before_listeners_bind(monkeypatch):
    observed = []

    class Event:
        def __init__(self, name): self.name = name
        def bind(self, consumer):
            observed.append(self.name)
            return self.name

    class Socket:
        def connect(self, address): pass
        def on_receive(self): return Event("receive")
        def on_connect(self): return Event("connect")
        def on_disconnect(self): return Event("disconnect")
        def start(self):
            assert {"receive", "connect", "disconnect"}.issubset(observed)
            observed.append("socket_started")

    class Transactions:
        def __init__(self, queue): pass
        def on_send_data(self): return Event("send")
        def on_receive_transaction(self): return Event("transaction")

    class Daemon:
        def add(self, callback): pass
        def start(self): observed.append("worker_started")

    monkeypatch.setattr(dds_client.tcp, "TCPClientSocket", Socket)
    monkeypatch.setattr(dds_client.transactions, "TransactionManager", Transactions)
    monkeypatch.setattr(dds_client.daemon, "Daemon", Daemon)
    instance = dds_client.DDSClient(uuid.uuid4())
    assert not instance.is_ready()
    assert observed[-2:] == ["socket_started", "worker_started"]
