import tkinter as tk
from tkinter import ttk
from tkinter import messagebox
import json
import time
import math
import threading
import uuid
from collections.abc import Callable
import mt_events
import segment_bytes
from queue import Empty, Queue

from ipi_ecs.core import daemon
from ipi_ecs.core.tcp import TCPClientSocket
from ipi_ecs.dds import client, subsystem, types, magics
from ipi_ecs.logging.client import LogClient
from ipi_ecs.subsystems.experiment_controller import (
    ExperimentController,
    RunSettings,
    RunState,
    encode_prepare_run_tags,
)

class ExperimentInterface:
    def __init__(self, exp_type: str, ctl_uuid: uuid.UUID, exp_settings_type = RunSettings,
                 *, dds_ip: str = "127.0.0.1", dds_port: int = 11750,
                 logger_ip: str | None = None, logger_port: int = 11751):
        self.exp_type = exp_type
        self.ctl_uuid = ctl_uuid
        self.exp_settings_type = exp_settings_type

        c_uuid = uuid.uuid4()
        s_uuid = uuid.uuid4()

        self.__logger_sock = TCPClientSocket()

        self.__logger_sock.connect((dds_ip if logger_ip is None else logger_ip, logger_port))
        self.__logger_sock.start()

        self.__logger = LogClient(self.__logger_sock, origin_uuid=c_uuid)

        self.__did_config = False
        self.__subsystem = None

        self.__current_experiment = None
        self.__current_state = None
        self.__current_reasons = None
        self.__automation_owner_name = None
        self.__run_tags: dict[str, str | int | float] = {}
        self.__start_validator: Callable[[], None] | None = None
        self.__status_lock = threading.Lock()

        self.__status_kv = None
        self.__reasons_kv = None
        self.__settings_kv = None
        self.__automation_lease_kv = None
        self.__start_experiment_event_sender = None
        self.__start_tagged_experiment_event_sender = None
        self.__stop_experiment_event_sender = None

        self.__stopped_run_queue = Queue()

        def _on_ready():
            if self.__did_config:
                return
            
            self.__did_config = True
            sh = self.__client.register_subsystem(f"__cli_{s_uuid}", s_uuid, temporary=True)

            self.__on_got_subsystem(sh)

        #print("Registering subsystem...")
        self.__client = client.DDSClient(c_uuid, logger=self.__logger, ip=dds_ip, port=dds_port)
        self.__client.when_ready().then(_on_ready)

    def __on_got_subsystem(self, handle: client._RegisteredSubsystemHandle):
        print("Got subsystem handle, configuring...")
        self.__subsystem = handle

        self.__status_kv = handle.add_remote_kv(self.ctl_uuid, subsystem.KVDescriptor(types.ByteTypeSpecifier(), b"experiment_state", True, True, False))
        self.__status_kv.on_new_data_received(self.__on_status_update)

        self.__reasons_kv = handle.add_remote_kv(self.ctl_uuid, subsystem.KVDescriptor(types.ByteTypeSpecifier(), b"experiment_reasons", True, True, False))
        self.__reasons_kv.on_new_data_received(self.__on_reasons_update)

        self.__stop_kv = handle.add_remote_kv(self.ctl_uuid, subsystem.KVDescriptor(types.ByteTypeSpecifier(), b"run_finalized", True, True, False))
        self.__stop_kv.on_new_data_received(self.__on_stop_update)

        self.__settings_kv = handle.add_remote_kv(self.ctl_uuid, subsystem.KVDescriptor(types.ByteTypeSpecifier(), b"settings", False, True, True))
        self.__automation_lease_kv = handle.add_remote_kv(
            self.ctl_uuid,
            subsystem.KVDescriptor(types.ByteTypeSpecifier(), b"automation_lease", True, True, False),
        )
        self.__automation_lease_kv.on_new_data_received(self.__on_automation_lease_update)
        initial_lease = self.__automation_lease_kv.try_get()
        if initial_lease is not None:
            initial_lease.then(self.__on_automation_lease_update).catch(lambda *_args, **_kwargs: None)

        self.__start_experiment_event_sender = handle.add_event_provider(f"prepare_{self.exp_type}".encode("utf-8"))
        self.__start_tagged_experiment_event_sender = handle.add_event_provider(
            f"prepare_{self.exp_type}_with_tags".encode("utf-8")
        )
        self.__stop_experiment_event_sender = handle.add_event_provider(f"stop_{self.exp_type}".encode("utf-8"))

    def __on_stop_update(self, n_stop: bytes):
        b_stop = segment_bytes.decode(n_stop)
        if len(b_stop) != 3:
            print("Invalid stop update received: ", b_stop)
            return
        
        r_uuid = uuid.UUID(bytes=b_stop[0])
        code = b_stop[1].decode("utf-8")
        reason = b_stop[2].decode("utf-8")

        print(f"Received stop update for run {r_uuid} with code '{code}' and reason '{reason}'")

        self.__stopped_run_queue.put((r_uuid, code, reason))

    def get_stopped_run(self, timeout=None, block=False):
        try:
            return self.__stopped_run_queue.get(timeout=timeout, block=block)
        except Empty:
            return None

    def __on_status_update(self, n_status: bytes):
        b_status = segment_bytes.decode(n_status)
        if len(b_status) != 2:
            print("Invalid status update received: ", b_status)
            return

        state = int.from_bytes(b_status[0], byteorder="big")
        if state != ExperimentController.RUN_STATE_STOPPED:
            experiment = RunState.decode(b_status[1].decode("utf-8"))
        else:
            experiment = None

        with self.__status_lock:
            self.__current_state = state
            self.__current_experiment = experiment

    def __on_reasons_update(self, n_reasons: bytes):
        with self.__status_lock:
            self.__current_reasons = n_reasons

    def __on_automation_lease_update(self, value) -> None:
        try:
            decoded = json.loads(bytes(value).decode("utf-8"))
            owner = decoded.get("owner_name") if isinstance(decoded, dict) else None
            owner_name = None if owner is None else str(owner).strip() or None
            if owner_name == "None":
                owner_name = None
        except (TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
            owner_name = "Unknown automation owner"
        with self.__status_lock:
            self.__automation_owner_name = owner_name

    def set_name(self, name: str, ret_type = client.KVP_RET_AWAIT):
        if self.__settings_kv is None:
            print("Settings KV not available yet.")
            return
        
        return self.__settings_kv.try_set(segment_bytes.encode([b"name", name.encode("utf-8")]), ret_type)
    
    def set_description(self, description: str, ret_type = client.KVP_RET_AWAIT):
        if self.__settings_kv is None:
            print("Settings KV not available yet.")
            return
        
        return self.__settings_kv.try_set(segment_bytes.encode([b"description", description.encode("utf-8")]), ret_type)
    
    def set_run_tags(self, tags: dict[str, str | int | float]) -> None:
        encode_prepare_run_tags(tags)
        self.__run_tags = dict(tags)

    def set_start_validator(self, validator: Callable[[], None] | None) -> None:
        """Validate the caller's configuration before sending a prepare request.

        A validator raises ValueError with a reason suitable for the operator.
        Controller and provider checks remain authoritative.
        """
        self.__start_validator = validator

    def start_experiment(self):
        if self.__start_validator is not None:
            self.__start_validator()
        sender = (
            self.__start_tagged_experiment_event_sender
            if self.__run_tags
            else self.__start_experiment_event_sender
        )
        if sender is None:
            print("Start event sender not available yet.")
            return

        payload = encode_prepare_run_tags(self.__run_tags) if self.__run_tags else bytes()
        return sender.call(payload, [])
    
    def stop_experiment(self, reason: str = "Stopped by user."):
        if self.__stop_experiment_event_sender is None:
            print("Stop event sender not available yet.")
            return
        
        return self.__stop_experiment_event_sender.call(reason.encode("utf-8"), [])
    
    def get_state(self):
        with self.__status_lock:
            return self.__current_state
    
    def get_experiment(self):
        with self.__status_lock:
            return self.__current_experiment

    def get_experiment_reasons(self):
        with self.__status_lock:
            return self.__current_reasons

    def get_status_snapshot(self):
        with self.__status_lock:
            return self.__current_state, self.__current_experiment, self.__current_reasons

    def get_automation_owner(self) -> str | None:
        with self.__status_lock:
            return self.__automation_owner_name
    
    def close(self):
        self.__client.close()
        self.__logger_sock.close()

    def get_controller_uuid(self):
        return self.ctl_uuid
    
    def get_experiment_uuid(self):
        with self.__status_lock:
            if self.__current_experiment is not None:
                return self.__current_experiment.get_uuid()
            return None
    
    def set_kw(self, key: str, value: str, ret_type = client.KVP_RET_AWAIT):
        if self.__settings_kv is None:
            print("Settings KV not available yet.")
            return
        
        return self.__settings_kv.try_set(segment_bytes.encode([key.encode("utf-8"), value.encode("utf-8")]), ret_type)
    
    def get_exp_settings_type(self):
        return self.exp_settings_type

class ExperimentControllerGUI:
    def __init__(self, root, itf : ExperimentInterface, own_window: bool = True):
        self.root = root
        self.__own_window = own_window
        if self.__own_window and hasattr(root, "title"):
            root.title("Exposure Controller GUI")

        self.__itf = itf

        self.__update_queue = Queue()
        self.__applied_settings = {}
        self.__settings_update_attempted_values = {}
        self.__settings_applied_callback: Callable[[], None] | None = None
        
        #GUI setup 
        self.__initialize_component()
        self.__applied_settings = {}
        self.handle_window()

        self.__op_event_handle = None
        self.__op_transop_handle = None
        self.__settings_write_error = None
        self.__current_op = None
        self.__settings_update_active = False
        self.__settings_update_total = 0
        self.__settings_update_completed = 0
        self.__settings_update_errors = []
        self.__settings_update_active_key = None
        self.__settings_update_dialog = None
        self.__settings_update_status_label = None
        self.__settings_update_progress_bar = None
        self.__settings_update_close_button = None

        self.__status_style = ttk.Style()
        self.__status_style.configure("Status.TLabel", font=("Arial", 30), width=20, anchor=tk.CENTER)

        #threading.Thread(target=self.__update_thread, daemon=True).start()
        self.__updater()

        self.__daemon = daemon.Daemon()
        self.__daemon.add(self.__update_thread)
        self.__daemon.start()

    def __initialize_component(self):
        main_frame = ttk.Frame(self.root, padding=10)
        main_frame.pack(fill=tk.BOTH, expand=True)

        self.__status_frame = ttk.LabelFrame(main_frame, text="Current Exposure Status", padding=10)
        self.__status_frame.pack(fill=tk.BOTH, expand=True)
        self.__status_label = ttk.Label(self.__status_frame, text="No experiment running.", style="Status.TLabel")
        self.__status_label.pack(side=tk.TOP, pady=5)

        self.__uuid_label = ttk.Label(self.__status_frame, text="", font=("Arial", 12))
        self.__uuid_label.pack(side=tk.TOP, pady=5)

        self.__reasons_frame = ttk.LabelFrame(main_frame, text="Current Event Reasons", padding=10)
        self.__reasons_frame.pack(fill=tk.BOTH, expand=True)
        self.__reasons_label = ttk.Label(
            self.__reasons_frame,
            text="No event reasons available.",
            justify=tk.LEFT,
            anchor=tk.W,
            wraplength=760,
        )
        self.__reasons_label.pack(fill=tk.BOTH, expand=True)

        self.__control_frame = ttk.LabelFrame(main_frame, text="Controls", padding=10)
        self.__control_frame.pack(fill=tk.BOTH, expand=True)

        self.__start_button = ttk.Button(self.__control_frame, text="Start Exposure", command=self.__on_start_experiment)
        self.__start_button.pack(side=tk.LEFT, padx=5)
        self.__stop_button = ttk.Button(self.__control_frame, text="Stop Exposure", command=self.__on_stop_experiment)
        self.__stop_button.pack(side=tk.LEFT, padx=5)
        self.__automation_status_label = ttk.Label(self.__control_frame, text="")
        self.__automation_status_label.pack(side=tk.LEFT, padx=(8, 0))

        self.__data_frame = ttk.LabelFrame(main_frame, text="Exposure Settings", padding=10)
        self.__data_frame.pack(fill=tk.BOTH, expand=True)
        self.__data_frame.columnconfigure(1, weight=1)

        """
        keys_types = self.__itf.get_exp_settings_type()().get_types()
        for key, type_ in keys_types.items():
            self.__add_settings_row(key, type_, self.__data_frame)
        """
        #set_button = ttk.Button(self.__data_frame, text="Update Settings", command=self.__on_update_settings)
        #set_button.grid(row=len(self.__settings_entries) + 1, column=0, columnspan=2, pady=5)

    def friendly_type_name(self, key):
        underscore_replaced = key.replace("_", " ")
        return underscore_replaced.capitalize()
    """
    def __add_settings_row(self, key: str, type: type, root: ttk.Frame):
        label = ttk.Label(root, text=f"{self.friendly_type_name(key)}:")
        label.grid(row=len(self.__settings_entries), column=0, sticky=tk.EW, pady=2)
        entry = ttk.Entry(root)
        entry.grid(row=len(self.__settings_entries), column=1, sticky=tk.EW, pady=2)

        self.__settings_entries.append((key, entry, type))
    """
    def __update_thread(self, stop_flag: daemon.StopFlag):
        while stop_flag.run():
            try:
                time.sleep(0.01) # small sleep to prevent busy waiting
                if self.__op_transop_handle is not None or self.__settings_write_error is not None:
                    continue

                key, value_str = self.__update_queue.get(timeout=0.1)
                self.__do_update_setting(key, value_str)
            except Empty:
                pass
        

    def __updater(self):
        try:
            self.__update_values()
        finally:
            self.root.after(50, self.__updater)

    def __update_values(self):
        state, experiment, reasons = self.__itf.get_status_snapshot()

        if (self.__op_event_handle is None and self.__op_transop_handle is None) or self.__current_op in ["Starting", "Stopping"]:
            if experiment is not None:
                state_str = {
                    ExperimentController.RUN_STATE_CAN_START: "Checking readiness",
                    ExperimentController.RUN_STATE_PREINIT: "Preinitialization",
                    ExperimentController.RUN_STATE_INIT: "Initialization",
                    ExperimentController.RUN_STATE_RUNNING: "Running",
                    ExperimentController.RUN_STATE_STOPPING: "Stopping",
                    ExperimentController.RUN_STATE_STOPPED: "Stopped",
                }.get(state, "Unknown")
                self.__status_label.config(text=f"Current state: {state_str}")

                self.__status_style.configure("Status.TLabel", background={"Checking readiness": "khaki", "Preinitialization": "yellow", "Initialization": "orange", "Running": "green", "Stopping": "tomato", "Stopped": "red"}.get(state_str, "gray"))
            else:
                self.__status_label.config(text="No experiment running.")
                self.__status_style.configure("Status.TLabel", background="lightgray")
        else:
            self.__status_label.config(text=f"{self.__current_op}...")

        if experiment is not None:
            """for key, entry, type_ in self.__settings_entries:
                value = exp_dict.get(key)
                self.__set_entry_value(entry, value)
                entry.config(state=tk.DISABLED)"""

            self.__uuid_label.config(text=f"Run UUID: ...{str(experiment.get_uuid())[-8:]}")
            self.__reasons_label.config(text=self.__format_reasons(reasons))
        else:
            """for key, entry, type_ in self.__settings_entries:
                entry.config(state=tk.NORMAL)"""

            self.__uuid_label.config(text="Run UUID: None")
            self.__reasons_label.config(text="No experiment running.")

        self.__update_settings_progress_dialog()

        self.__update_gui_enabled()

        if self.__op_event_handle is not None:
            if not self.__op_event_handle.is_in_progress():
                print(f"Operation '{self.__current_op}' completed, result: {self.__op_event_handle.get_result(self.__itf.get_controller_uuid())}, state: {self.__op_event_handle.get_state(self.__itf.get_controller_uuid())}")
                result = self.__op_event_handle.get_result(self.__itf.get_controller_uuid())
                state = self.__op_event_handle.get_state(self.__itf.get_controller_uuid())

                if state != magics.EVENT_OK:
                    self.__alert(f"Operation '{self.__current_op}' failed: {result.decode('utf-8')}")

                self.__op_event_handle = None

        if self.__op_transop_handle is not None:
            if self.__op_transop_handle.get_state() != client.TRANSOP_STATE_PENDING:
                print(f"Operation '{self.__current_op}' completed, state: {self.__op_transop_handle.get_state()}, reason: {self.__get_transop_error_message(self.__op_transop_handle)}, result: {self.__op_transop_handle.get_value()}")
                error_message = self.__get_transop_error_message(self.__op_transop_handle)

                if self.__settings_update_active:
                    self.__record_settings_update_result(error_message)
                elif error_message is not None:
                    self.__alert(f"Operation '{self.__current_op}' failed: {error_message}")

                self.__op_transop_handle = None

        if self.__settings_write_error is not None:
            # Keep the worker parked on this key until Tk has accounted for
            # the failure; callbacks and GUI state changes belong here.
            self.__record_settings_update_result(self.__settings_write_error)
            self.__settings_write_error = None

        stopped_run = self.__itf.get_stopped_run()
        if stopped_run is not None:
            r_uuid, code, reason = stopped_run
            self.__alert(f"Run {r_uuid} stopped with code '{code}' and reason '{reason}'")

    def __alert(self, message: str):
        alert_window = tk.Toplevel(self.root)
        alert_window.title("Alert")
        alert_label = ttk.Label(alert_window, text=message, padding=10)
        alert_label.pack()
        ok_button = ttk.Button(alert_window, text="OK", command=alert_window.destroy)
        ok_button.pack(pady=5)

    def __set_entry_value(self, entry: ttk.Entry, value):
        state = str(entry.cget("state"))
        if state != tk.NORMAL:
            entry.config(state=tk.NORMAL)

        entry.delete(0, tk.END)
        entry.insert(0, "" if value is None else str(value))

        if state != tk.NORMAL:
            entry.config(state=state)
    """
    def __capture_entry_values(self):
        values = {}
        for key, entry, _type in self.__settings_entries:
            values[key] = entry.get()
        return values"""

    def __format_reasons(self, reasons: bytes | None):
        if reasons is None or len(reasons) == 0:
            return "No event reasons available."

        try:
            items = segment_bytes.decode(reasons)
        except Exception as exc:
            return f"Unable to decode event reasons: {exc}"

        lines = []
        for item in items:
            try:
                parts = segment_bytes.decode(item)
                if len(parts) != 3:
                    continue

                name = parts[0].decode("utf-8", errors="replace")
                status = parts[1].decode("utf-8", errors="replace")
                reason = parts[2].decode("utf-8", errors="replace") if len(parts[2]) > 0 else ""

                if reason:
                    reason = reason.replace(magics.OP_OK.decode(), "OK").replace(magics.OP_IN_PROGRESS.decode(), "Ongoing")

                if reason:
                    lines.append(f"{name}: {status} - {reason}")
                else:
                    lines.append(f"{name}: {status}")
            except Exception as exc:
                lines.append(f"<unreadable reason entry: {exc}>")

        return "\n".join(lines) if len(lines) > 0 else "No event reasons available."
    """
    def __has_unapplied_settings(self):
        current_values = self.__capture_entry_values()
        for key, value in current_values.items():
            if str(self.__applied_settings.get(key, "")) != str(value):
                return True
        return False"""

    def __get_transop_error_message(self, op_handle):
        state = op_handle.get_state()
        if state == client.TRANSOP_STATE_OK:
            return None

        reason = op_handle.get_reason()
        if isinstance(reason, bytes):
            reason = reason.decode("utf-8", errors="replace")
        elif reason is not None:
            reason = str(reason)

        if reason is None or reason.strip() == "":
            if state == client.TRANSOP_STATE_REJ:
                reason = "Request rejected."
            elif state == client.TRANSOP_STATE_PENDING:
                reason = "Request did not complete."
            else:
                reason = f"Request failed with state {state}."

        return reason

    def __create_settings_progress_dialog(self):
        if self.__settings_update_dialog is not None and self.__settings_update_dialog.winfo_exists():
            self.__settings_update_dialog.lift()
            self.__settings_update_dialog.focus_force()
            return

        dialog = tk.Toplevel(self.root)
        dialog.title("Updating Settings")
        dialog.transient(self.root)
        dialog.geometry("700x360")
        dialog.minsize(620, 280)
        dialog.resizable(True, True)
        dialog.protocol("WM_DELETE_WINDOW", self.__on_settings_update_dialog_close)

        frame = ttk.Frame(dialog, padding=12)
        frame.pack(fill=tk.BOTH, expand=True)

        self.__settings_update_status_label = ttk.Label(frame, justify=tk.LEFT, anchor=tk.NW, wraplength=660)
        self.__settings_update_status_label.pack(fill=tk.BOTH, expand=True)

        self.__settings_update_progress_bar = ttk.Progressbar(frame, mode="determinate", maximum=max(self.__settings_update_total, 1))
        self.__settings_update_progress_bar.pack(fill=tk.X, pady=(10, 0))

        self.__settings_update_close_button = ttk.Button(frame, text="Close", command=self.__close_settings_update_dialog, state=tk.DISABLED)
        self.__settings_update_close_button.pack(anchor=tk.E, pady=(10, 0))

        self.__settings_update_dialog = dialog
        self.__update_settings_progress_dialog()

    def __on_settings_update_dialog_close(self):
        if self.__settings_update_active:
            return
        self.__close_settings_update_dialog()

    def __close_settings_update_dialog(self):
        if self.__settings_update_dialog is not None and self.__settings_update_dialog.winfo_exists():
            self.__settings_update_dialog.destroy()

        self.__settings_update_dialog = None
        self.__settings_update_status_label = None
        self.__settings_update_progress_bar = None
        self.__settings_update_close_button = None
        self.__settings_update_total = 0
        self.__settings_update_completed = 0
        self.__settings_update_errors = []
        self.__settings_update_active_key = None

    def __update_settings_progress_dialog(self):
        if self.__settings_update_status_label is None or self.__settings_update_progress_bar is None:
            return

        active_name = self.friendly_type_name(self.__settings_update_active_key) if self.__settings_update_active_key is not None else None
        if self.__settings_update_active:
            status_lines = [f"Updated {self.__settings_update_completed} of {self.__settings_update_total} settings."]
            status_lines.append(f"Current: {active_name}" if active_name is not None else "Waiting for next setting...")
        elif self.__settings_update_total > 0:
            success_count = self.__settings_update_total - len(self.__settings_update_errors)
            status_lines = [f"Updated {success_count} of {self.__settings_update_total} settings."]
            if self.__settings_update_errors:
                status_lines.extend(self.__settings_update_errors)
            else:
                status_lines.append("All settings updated successfully.")
        else:
            status_lines = []

        self.__settings_update_status_label.config(text="\n".join(status_lines))
        self.__settings_update_progress_bar.configure(maximum=max(self.__settings_update_total, 1), value=min(self.__settings_update_completed, self.__settings_update_total))

        if self.__settings_update_dialog is not None and self.__settings_update_dialog.winfo_exists():
            self.__settings_update_dialog.update_idletasks()

        if self.__settings_update_close_button is not None:
            close_state = tk.DISABLED if self.__settings_update_active else tk.NORMAL
            self.__settings_update_close_button.config(state=close_state)

    def __record_settings_update_result(self, error_message: str | None):
        active_key = self.__settings_update_active_key
        if error_message is not None:
            key_name = self.friendly_type_name(active_key) if active_key is not None else "Unknown setting"
            self.__settings_update_errors.append(f"{key_name}: {error_message}")
        elif active_key is not None and active_key in self.__settings_update_attempted_values:
            self.__applied_settings[active_key] = self.__settings_update_attempted_values[active_key]

        self.__settings_update_completed += 1
        self.__settings_update_active_key = None

        if self.__settings_update_completed >= self.__settings_update_total:
            self.__settings_update_active = False
            self.__current_op = None
            self.__settings_update_attempted_values = {}
            callback = self.__settings_applied_callback
            self.__settings_applied_callback = None
            if not self.__settings_update_errors and callback is not None:
                callback()

    def __update_gui_enabled(self):
        should_enable_controls = self.__op_event_handle is None and self.__op_transop_handle is None and not self.__settings_update_active
        automation_owner = self.__itf.get_automation_owner()
        should_enable_start = should_enable_controls and automation_owner is None
        should_enable_data = self.__itf.get_experiment() is None and should_enable_start
        should_enable_stop = not (
            self.__current_op == "Stopping" and self.__op_event_handle is not None
        )

        self.__set_controls_enabled(should_enable_start, should_enable_stop)
        self.__set_data_controls_enabled(should_enable_data)
        self.__automation_status_label.config(
            text="" if automation_owner is None else f"Automation held by {automation_owner}"
        )

    def __set_controls_enabled(self, start_enabled: bool, stop_enabled: bool):
        self.__start_button.config(state=tk.NORMAL if start_enabled else tk.DISABLED)
        self.__stop_button.config(state=tk.NORMAL if stop_enabled else tk.DISABLED)

    def __set_data_controls_enabled(self, enabled: bool):
        state = tk.NORMAL if enabled else tk.DISABLED
        for child in self.__data_frame.winfo_children():
            child.config(state=state)

    def do_update_settings(self, settings: dict[str, str], on_applied: Callable[[], None] | None = None):
        if self.__settings_update_active:
            self.__create_settings_progress_dialog()
            return

        updates = []
        for k, v in settings.items():
            updates.append((k, v))

        if len(updates) == 0:
            if on_applied is not None:
                on_applied()
            return

        self.__settings_update_active = True
        self.__settings_update_total = len(updates)
        self.__settings_update_completed = 0
        self.__settings_update_errors = []
        self.__settings_update_active_key = None
        self.__settings_update_attempted_values = {k: v for k, v in updates}
        self.__settings_applied_callback = on_applied
        self.__current_op = "Updating settings"
        self.__create_settings_progress_dialog()

        for key, value_str in updates:
            self.__update_queue.put((key, value_str))

    def __do_update_setting(self, key: str, value_str: str):
        print(f"Updating setting {key} to {value_str}")
        self.__settings_update_active_key = key
        self.__current_op = "Updating setting " + self.friendly_type_name(key)
        try:
            self.__op_transop_handle = self.__itf.set_kw(key, value_str, client.KVP_RET_HANDLE)
        except IOError as exc:
            self.__settings_write_error = str(exc) or "Settings write could not be sent."
            return

        if self.__op_transop_handle is None:
            self.__settings_write_error = "Settings KV not available yet."

    def handle_window(self):
        if self.__own_window and hasattr(self.root, "protocol"):
            self.root.protocol("WM_DELETE_WINDOW", self.on_close)

    def on_close(self):
        self.__daemon.stop()
        if self.__own_window and hasattr(self.root, "destroy"):
            self.root.destroy()

    def __on_start_experiment(self):
        if self.__settings_update_active:
            self.__create_settings_progress_dialog()
            return
        """
        if self.__itf.get_experiment() is None and self.__has_unapplied_settings():
            start_anyway = messagebox.askyesno(
                "Unapplied Settings",
                "There are unapplied experiment setting changes.\n\nStart the experiment anyway?",
                parent=self.root,
                icon=messagebox.WARNING,
            )
            if not start_anyway:
                return"""

        try:
            event_handle = self.__itf.start_experiment()
        except (ValueError, IOError) as exc:
            self.__alert(f"Cannot start experiment: {exc}")
            return
        if event_handle is None:
            self.__alert("Start request could not be sent because the experiment controller is not connected.")
            return
        self.__op_event_handle = event_handle
        self.__current_op = "Starting"

    def __on_stop_experiment(self):
        event_handle = self.__itf.stop_experiment("Stopped by user.")
        if event_handle is None:
            self.__alert("Stop request could not be sent because the exposure controller is not connected.")
            return
        self.__op_event_handle = event_handle
        self.__current_op = "Stopping"

UUID_EXPOSURE_CONTROLLER = uuid.uuid3(uuid.NAMESPACE_OID, "Exposure Controller")
if __name__ == "__main__":
    itf = ExperimentInterface("exposure", UUID_EXPOSURE_CONTROLLER)
    
    root = tk.Tk()
    app = ExperimentControllerGUI(root, itf)
    root.mainloop()

    itf.close()
