from math import floor
import multiprocessing
import os
import pickle
import struct
import time
import uuid
import sys
import mt_events
import segment_bytes

from enum import Enum

from ipi_ecs.core import daemon
from ipi_ecs.dds.magics import *
import ipi_ecs.dds.subsystem as subsystem
import ipi_ecs.dds.types as types
import ipi_ecs.dds.client as client
import ipi_ecs.dds.magics as magics
import ipi_ecs.core.tcp as tcp
import ipi_ecs.db.db_library as db_library

from ipi_ecs.logging.client import LogClient
from ipi_ecs.subsystems.experiment_controller import ExperimentController, RunSettings, RunState


class _LifecycleHandle:
    """Keep the base pending slot in sync when a device completes directly."""
    def __init__(self, owner, attribute, handle):
        self.__owner = owner
        self.__attribute = attribute
        self.__handle = handle

    def __getattr__(self, name):
        return getattr(self.__handle, name)

    def __clear(self):
        if getattr(self.__owner, self.__attribute) is self:
            setattr(self.__owner, self.__attribute, None)

    def ret(self, value):
        self.__clear()
        return self.__handle.ret(value)

    def fail(self, reason):
        self.__clear()
        return self.__handle.fail(reason)


class ExperimentClient:
    EXP_IN_PROGRESS = b"Experiment is in progress."

    def __init__(self, exp_name: str, client_name: str, logger: LogClient):
        self.__exp_name = exp_name
        self.__client_name = client_name
        self.__logger = logger

        self.__subsystem = None

        self.__preinit_handle = None
        self.__start_handle = None
        self.__stop_handle = None
        self.__current_run = None

        self.__last_state_read = time.time()

        self.__xstate_publisher = None

        self.__settings_type = RunSettings
        
    def _can_preinit(self, settings: RunSettings, state: RunState) -> tuple[bool, bytes]:
        return True, OP_OK
    
    def _on_continue_state(self):
        return True, self.EXP_IN_PROGRESS
    
    def _on_preinit(self, handle) -> bytes:
        return self.__client_name.encode() + b" is starting."
    
    def _on_did_preinit(self, reason: bytes | None = None):
        assert self.__preinit_handle is not None

        ret = self.__client_name.encode() + b" has initialized successfully."

        if reason:
            ret = reason
        
        handle = self.__preinit_handle
        self.__preinit_handle = None
        handle.ret(ret)

    def _can_start(self, settings: RunSettings, state: RunState) -> tuple[bool, bytes]:
        return True, OP_OK
    
    def _on_start(self, handle) -> bytes:
        return self.__client_name.encode() + b" is running."
    
    def _on_did_start(self, reason: bytes | None = None):
        assert self.__start_handle is not None

        ret = self.__client_name.encode() + b" has started successfully."

        if reason:
            ret = reason

        handle = self.__start_handle
        self.__start_handle = None
        handle.ret(ret)
    
    def _on_stop(self, handle) -> bytes:
        return self.__client_name.encode() + b" is stopping."

    @staticmethod
    def __normalize_start_result(ret) -> tuple[bool, bytes]:
        if isinstance(ret, tuple) and len(ret) == 2:
            ok, message = ret
            if isinstance(message, bytes):
                msg_bytes = message
            else:
                msg_bytes = str(message).encode("utf-8", errors="replace")
            return bool(ok), msg_bytes

        if isinstance(ret, bytes):
            return True, ret

        return True, str(ret).encode("utf-8", errors="replace")
    
    def _on_did_stop(self, reason: bytes | None = None):
        ret = self.__client_name.encode() + b" has stopped successfully."

        if reason:
            ret = reason

        self.__current_run = None

        handle = self.__stop_handle
        self.__stop_handle = None
        if handle is not None:
            handle.ret(ret)

    def _on_stop_feedback(self, reason: bytes) -> None:
        """Renew a long-running terminal lifecycle event."""
        handle = getattr(self, "_ExperimentClient__stop_handle", None)
        if handle is not None:
            handle.feedback(reason)
            
    
    def __on_can_start_event(self, s_uuid, param, handle: client._EventHandler._IncomingEventHandle):
        self.__begin_resource_operation(handle)
        #print("Can start exposure event called by:", s_uuid, param)
        #print(param)
        decoded_param = segment_bytes.decode(param)
        settings = self.__settings_type.decode(decoded_param[0].decode("utf-8"))
        state = RunState.decode(decoded_param[1].decode("utf-8"))
        #print("Decoded param:", settings, state)
        ok, reason = self._can_start(settings, state)

        if not ok:
            print("Cannot start:", reason.decode("utf-8"))
            handle.fail(reason)
            return
        
        handle.ret(f"{self.__client_name} can start.".encode("utf-8"))

    def __on_preinit_event(self, s_uuid, param, handle: client._EventHandler._IncomingEventHandle):
        self.__begin_resource_operation(handle)
        if self.__preinit_handle is not None or self.__start_handle is not None or self.__stop_handle is not None:
            handle.fail(b"An experiment lifecycle transition is already in progress.")
            return
        decoded_param = segment_bytes.decode(param)
        settings = self.__settings_type.decode(decoded_param[0].decode("utf-8"))
        state = RunState.decode(decoded_param[1].decode("utf-8"))
        ok, reason = self._can_preinit(settings, state)

        if not ok:
            print("Cannot start :", reason.decode("utf-8"))
            self.__logger.log("Preinit event called but cannot start " + self.__client_name + ": " + reason.decode("utf-8"), level="WARN", l_type="CTRL", subsystem=self.__client_name)
            handle.fail(reason)
            return
        
        self.__logger.log(f"Pre-initializing {self.__client_name}.", level="INFO", l_type="CTRL", subsystem=self.__client_name, event="preinit_exp")
        
        handle = _LifecycleHandle(self, "_ExperimentClient__preinit_handle", handle)
        self.__preinit_handle = handle
        self.__current_run = state
        try:
            ret = self._on_preinit(handle)
        except Exception:
            if self.__preinit_handle is handle:
                self.__preinit_handle = None
                self.__current_run = None
            raise
        ok, msg = self.__normalize_start_result(ret)
        if not ok:
            if self.__preinit_handle is handle:
                self.__preinit_handle = None
                self.__current_run = None
            handle.fail(msg)
            return
        if self.__preinit_handle is handle:
            handle.feedback(OP_IN_PROGRESS + msg)

    def __on_start_event(self, s_uuid, param, handle: client._EventHandler._IncomingEventHandle):
        self.__begin_resource_operation(handle)
        if self.__preinit_handle is not None or self.__start_handle is not None or self.__stop_handle is not None:
            handle.fail(b"An experiment lifecycle transition is already in progress.")
            return
        #print("Start event called by:", s_uuid, param)
        decoded_param = segment_bytes.decode(param)
        settings = self.__settings_type.decode(decoded_param[0].decode("utf-8"))
        state = RunState.decode(decoded_param[1].decode("utf-8"))

        ok, reason = self._can_start(settings, state)

        if not ok:
            print("Cannot start:", reason.decode("utf-8"))
            self.__logger.log("Start event called but cannot start " + self.__client_name + ": " + reason.decode("utf-8"), level="WARN", l_type="CTRL", subsystem=self.__client_name)
            handle.fail(reason)
            return
        
        self.__logger.log(f"Starting {self.__client_name}.", level="INFO", l_type="CTRL", subsystem=self.__client_name, event="start_exp")

        self.__last_state_read = time.time()
        handle = _LifecycleHandle(self, "_ExperimentClient__start_handle", handle)
        self.__start_handle = handle
        try:
            ret = self._on_start(handle)
        except Exception:
            if self.__start_handle is handle:
                self.__start_handle = None
            raise
        ok, msg = self.__normalize_start_result(ret)
        if not ok:
            if self.__start_handle is handle:
                self.__start_handle = None
            handle.fail(msg)
            return
        if self.__start_handle is handle:
            handle.feedback(OP_IN_PROGRESS + msg)

    def __on_stop_event(self, s_uuid, param, handle: client._EventHandler._IncomingEventHandle):
        self.__begin_resource_operation(handle)
        if self.__stop_handle is not None:
            handle.fail(b"An experiment stop is already in progress.")
            return
        #print("Stop event called by:", s_uuid, param)
        decoded_param = segment_bytes.decode(param)
        end_state = int.from_bytes(decoded_param[0], 'big')
        r_uuid = uuid.UUID(bytes=decoded_param[1]) if len(decoded_param[1]) > 0 else None
        end_reason = decoded_param[2] if len(decoded_param[2]) > 0 else None

        handle = _LifecycleHandle(self, "_ExperimentClient__stop_handle", handle)
        self.__stop_handle = handle
        try:
            ret = self._on_stop(handle)
        except Exception:
            if self.__stop_handle is handle:
                self.__stop_handle = None
            raise
        ok, msg = self.__normalize_start_result(ret)
        if not ok:
            if self.__stop_handle is handle:
                self.__stop_handle = None
            handle.fail(msg)
            return

        self.__logger.log(f"Stopping {self.__client_name}, run: {r_uuid}, reason: {end_reason}, with state: {end_state}", level="INFO", l_type="CTRL", subsystem=self.__client_name, event="stop_exp")

        if self.__stop_handle is handle:
            handle.feedback(OP_IN_PROGRESS + msg)

    @staticmethod
    def __begin_resource_operation(handle):
        context = handle.get_context() if hasattr(handle, "get_context") else None
        if context is not None:
            context.begin()

    def _setup_subsystem(self, handle: client._RegisteredSubsystemHandle, resource_name=None):
        self.__subsystem = handle

        handlers = (
            handle.add_event_handler(f"can_begin_{self.__exp_name}".encode("utf-8")).on_called(self.__on_can_start_event),
            handle.add_event_handler(f"preinit_{self.__exp_name}".encode("utf-8")).on_called(self.__on_preinit_event),
            handle.add_event_handler(f"init_{self.__exp_name}".encode("utf-8")).on_called(self.__on_start_event),
            handle.add_event_handler(f"stopped_{self.__exp_name}".encode("utf-8")).on_called(self.__on_stop_event),
        )
        if resource_name is not None:
            from ipi_ecs.dds.resources import ResourceRequirement, RESOURCE_ACTIVITY
            for event in handlers:
                event.set_resources([ResourceRequirement(resource_name, (RESOURCE_ACTIVITY,))])

        self.__xstate_publisher = handle.add_kv_handler(b"exp_state")
        self.__xstate_publisher.on_get(self.__on_xstate_read)
        self.__xstate_publisher.set_type(types.ByteTypeSpecifier())

    def __on_xstate_read(self, requester):
        ok, reason = self._on_continue_state()
        self.__last_state_read = time.time()
        return (TRANSOP_STATE_OK, segment_bytes.encode([ok.to_bytes(1, 'big'), reason]))
    
    def _has_timed_out(self, timeout: float = 1.0) -> bool:
        return time.time() - self.__last_state_read > timeout
    
    def register_experiment_settings_type(self, settings_type: type[RunSettings]):
        self.__settings_type = settings_type
