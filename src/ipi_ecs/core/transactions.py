import queue
import logging
import threading
import uuid
import mt_events

MAGIC_NEW_TRANS = 0x00
MAGIC_ACK_TRANS = 0x01
MAGIC_NAK_TRANS = 0x02
MAGIC_RET_TRANS = 0x03

_logger = logging.getLogger(__name__)

class TransactionManager:
    class __IncomingTransactionData:
        def __init__(self, t_uuid : uuid.UUID, t_data : bytes, transponder : "TransactionManager"):
            self.__uuid = t_uuid
            self.__transponder = transponder
            self.__data = t_data

        def get_uuid(self):
            return self.__uuid
        
        def get_data(self):
            return self.__data
        
        def ack(self):
            self.__transponder._send_ack(self.__uuid)

        def nak(self):
            self.__transponder._send_nak(self.__uuid)

        def ret(self, data : bytes):
            self.__transponder._send_ret(self.__uuid, data)

    class IncomingTransactionHandle:
        def __init__(self, t_data : "TransactionManager.__IncomingTransactionData"):
            self.__t_data = t_data

        def ack(self):
            self.__t_data.ack()

        def nak(self):
            self.__t_data.nak()

        def ret(self, data : bytes):
            self.__t_data.ret(data)

        def get_data(self):
            return self.__t_data.get_data()

    class __OutgoingTransactionData:
        STATE_PENDING = 0
        STATE_ACK = 1
        STATE_NAK = 2
        STATE_RET = 3
        STATE_ABORTED = 4
        def __init__(self, data : bytes, tm: "TransactionManager"):
            self.__data = data
            self.__result = None
            self.__tm = tm

            self.__state = self.STATE_PENDING
            self.__lock = threading.Lock()

            self.__event_state_change = mt_events.Event()

            self.__callbacks = []

            self.__uuid = uuid.uuid4()

        def finished(self, res_data):
            self.__transition(self.STATE_RET, res_data)

        def receive_ack(self):
            self.__transition(self.STATE_ACK)

        def receive_nak(self):
            self.__transition(self.STATE_NAK)

        def get_data(self):
            return self.__data

        def get_uuid(self):
            return self.__uuid
        
        def get_result(self):
            with self.__lock:
                return self.__result
        
        def get_state(self):
            with self.__lock:
                return self.__state
        
        def on_state_change(self):
            return self.__event_state_change

        def then(self, fn, pargs=None, kwargs=None):
            if not callable(fn):
                raise TypeError("Transaction callback must be callable.")
            callback = (fn, tuple(() if pargs is None else pargs), dict(kwargs or {}))
            with self.__lock:
                state, result = self.__state, self.__result
                if state in (self.STATE_PENDING, self.STATE_ACK):
                    self.__callbacks.append(callback)
            if state != self.STATE_PENDING:
                self.__notify(callback, state, result)

        def __transition(self, state, result=None):
            with self.__lock:
                if self.__state not in (self.STATE_PENDING, self.STATE_ACK):
                    return
                if state == self.__state:
                    return
                self.__state = state
                self.__result = result
                callbacks = tuple(self.__callbacks)
                if state != self.STATE_ACK:
                    self.__callbacks.clear()
            self.__event_state_change.call()
            for callback in callbacks:
                self.__notify(callback, state, result)

        def __notify(self, callback, state, result):
            fn, args, kwargs = callback
            # A stable notification view prevents an ACK callback racing a RET
            # from observing the terminal result as a second terminal delivery.
            handle = TransactionManager.OutgoingTransactionHandle(self, state, result)
            try:
                fn(*args, **(kwargs | {"handle": handle}))
            except Exception:
                _logger.exception("Transaction callback failed.")

        def abort(self):
            self.__tm.abort(self.get_uuid())
            self.__transition(self.STATE_ABORTED)

    class OutgoingTransactionHandle:
        STATE_PENDING = 0
        STATE_ACK = 1
        STATE_NAK = 2
        STATE_RET = 3
        STATE_ABORTED = 4
        def __init__(self, handle : "TransactionManager.__OutgoingTransactionData", state=None, result=None):
            self.__handle = handle
            self.__state = state
            self.__result = result

        def get_data(self):
            return self.__handle.get_data()
        
        def get_result(self):
            if self.__state is not None:
                return self.__result
            return self.__handle.get_result()
        
        def get_state(self):
            if self.__state is not None:
                return self.__state
            return self.__handle.get_state()
        
        def get_uuid(self):
            return self.__handle.get_uuid()
        
        def on_state_change(self, event_c : mt_events.EventConsumer, event_id):
            return self.__handle.on_state_change().bind(event_c, event_id)

        def then(self, fn, pargs=None, kwargs=None):
            self.__handle.then(fn, pargs, kwargs)
            return self

        def abort(self):
            self.__handle.abort()

    def __init__(self, out_stream : queue.Queue):
        self.__sent_transactions = dict()
        self.__lock = threading.Lock()
        self.__recv_trans_queue = queue.Queue()

        self.__on_recv_trans = mt_events.Event()
        self.__on_send_data = mt_events.Event()

        self.__out_stream = out_stream

    def __get_bytes(self, t : __OutgoingTransactionData):
        ret = bytes()

        ret += bytes([MAGIC_NEW_TRANS])
        ret += t.get_uuid().bytes
        ret += t.get_data()

        return ret

    def __recv_trans(self, data : bytes):
        t_uuid = uuid.UUID(bytes=data[:16])
        t_data = data[16:]

        t_d = self.__IncomingTransactionData(t_uuid, t_data, self)
        t_h = self.IncomingTransactionHandle(t_d)
        
        self.__recv_trans_queue.put(t_h)
        self.__on_recv_trans.call()

    def __recv_ret(self, t_uuid : uuid.UUID, data: bytes):
        with self.__lock:
            out_d = self.__sent_transactions.pop(t_uuid, None)
        if out_d is not None:
            out_d.finished(data)

    def _send_ack(self, t_uuid : uuid.UUID):
        self.__out_stream.put(bytes([MAGIC_ACK_TRANS]) + t_uuid.bytes)
        self.__on_send_data.call()

    def _send_nak(self, t_uuid : uuid.UUID):
        self.__out_stream.put(bytes([MAGIC_NAK_TRANS]) + t_uuid.bytes)
        self.__on_send_data.call()

    def _send_ret(self, t_uuid : uuid.UUID, data : bytes):
        self.__out_stream.put(bytes([MAGIC_RET_TRANS]) + t_uuid.bytes + data)
        self.__on_send_data.call()

    def send_transaction(self, data : bytes):
        t = self.__OutgoingTransactionData(data, self)
        b = self.__get_bytes(t)

        with self.__lock:
            if t.get_uuid() in self.__sent_transactions:
                raise RuntimeError("Transaction with same UUID already exists.")
            self.__sent_transactions[t.get_uuid()] = t

        self.__out_stream.put(b)
        self.__on_send_data.call()
        return self.OutgoingTransactionHandle(t)
    
    def received(self, data: bytes):
        sw = data[0]

        if sw == MAGIC_NEW_TRANS:
            self.__recv_trans(data[1:])
            return
        
        t_uuid = uuid.UUID(bytes=data[1:17])

        if sw == MAGIC_ACK_TRANS:
            with self.__lock:
                out_d = self.__sent_transactions.get(t_uuid)
            if out_d is not None:
                out_d.receive_ack()
        elif sw == MAGIC_NAK_TRANS:
            with self.__lock:
                out_d = self.__sent_transactions.pop(t_uuid, None)
            if out_d is not None:
                out_d.receive_nak()
        elif sw == MAGIC_RET_TRANS:
            self.__recv_ret(t_uuid, data[17:])

    def abort(self, t_uuid : uuid.UUID):
        # Local bookkeeping only; this does not cancel a remote operation.
        with self.__lock:
            self.__sent_transactions.pop(t_uuid, None)

    def get_incoming(self, block = True, timeout = 1.0) -> "TransactionManager.IncomingTransactionHandle":
        return self.__recv_trans_queue.get(block=block, timeout=timeout)

    def on_receive_transaction(self):
        return self.__on_recv_trans

    def on_send_data(self):
        return self.__on_send_data
