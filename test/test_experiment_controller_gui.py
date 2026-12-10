import json
import threading
import tkinter as tk
import uuid
from queue import Queue
from types import SimpleNamespace

import segment_bytes
import pytest

from ipi_ecs.dds import magics
from ipi_ecs.gui.experiment_controller_gui import ExperimentControllerGUI, ExperimentInterface
from ipi_ecs.subsystems.experiment_controller import ExperimentController, decode_prepare_run_tags


@pytest.mark.parametrize("options, expected_dds, expected_logger", [
    ({}, ("127.0.0.1", 11750), ("127.0.0.1", 11751)),
    ({"dds_ip": "chamber.example"}, ("chamber.example", 11750), ("chamber.example", 11751)),
    ({"dds_ip": "chamber.example", "dds_port": 11850, "logger_ip": "logs.example", "logger_port": 11851},
     ("chamber.example", 11850), ("logs.example", 11851)),
])
def test_experiment_interface_uses_explicit_remote_endpoints(monkeypatch, options, expected_dds, expected_logger):
    from ipi_ecs.gui import experiment_controller_gui as module

    connections = []
    dds_calls = []
    socket = SimpleNamespace(connect=connections.append, start=lambda: None)
    peer = SimpleNamespace(when_ready=lambda: SimpleNamespace(then=lambda callback: None))
    monkeypatch.setattr(module, "TCPClientSocket", lambda: socket)
    monkeypatch.setattr(module, "LogClient", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(module.client, "DDSClient", lambda *args, **kwargs: dds_calls.append(kwargs) or peer)
    ExperimentInterface("exposure", uuid.uuid4(), **options)
    assert connections == [expected_logger]
    assert (dds_calls[0]["ip"], dds_calls[0]["port"]) == expected_dds


class _Widget:
    def __init__(self):
        self.options = {}

    def config(self, **kwargs):
        self.options.update(kwargs)


class _Style:
    def __init__(self):
        self.options = {}

    def configure(self, name, **kwargs):
        self.options[name] = kwargs


class _Root:
    def __init__(self):
        self.after_calls = []

    def after(self, delay, callback):
        self.after_calls.append((delay, callback))


class _Settings:
    def get_dict(self):
        return {}


class _Run:
    def get_settings(self):
        return _Settings()

    def get_uuid(self):
        return "00000000-0000-0000-0000-000000001234"


class _RacingInterface:
    def __init__(self, reasons):
        self._run = _Run()
        self._reasons = reasons
        self.get_experiment_calls = 0

    def get_status_snapshot(self):
        return ExperimentController.RUN_STATE_STOPPING, self._run, self._reasons

    def get_experiment(self):
        self.get_experiment_calls += 1
        if self.get_experiment_calls < 4:
            return self._run
        return None

    def get_state(self):
        return ExperimentController.RUN_STATE_STOPPING

    def get_experiment_reasons(self):
        return self._reasons

    def get_experiment_uuid(self):
        return "00000000-0000-0000-0000-000000001234"

    def get_stopped_run(self):
        return None


class _ControlInterface:
    def get_automation_owner(self):
        return None

    def get_experiment(self):
        return None


class _EventSender:
    def __init__(self) -> None:
        self.calls = []

    def call(self, payload, targets):
        self.calls.append((payload, targets))
        return "handle"


def _gui(interface):
    gui = ExperimentControllerGUI.__new__(ExperimentControllerGUI)
    gui.root = _Root()
    gui._ExperimentControllerGUI__itf = interface
    gui._ExperimentControllerGUI__op_event_handle = None
    gui._ExperimentControllerGUI__op_transop_handle = None
    gui._ExperimentControllerGUI__settings_write_error = None
    gui._ExperimentControllerGUI__current_op = None
    gui._ExperimentControllerGUI__status_label = _Widget()
    gui._ExperimentControllerGUI__uuid_label = _Widget()
    gui._ExperimentControllerGUI__reasons_label = _Widget()
    gui._ExperimentControllerGUI__status_style = _Style()
    gui._ExperimentControllerGUI__update_settings_progress_dialog = lambda: None
    gui._ExperimentControllerGUI__update_gui_enabled = lambda: None
    return gui


def test_update_values_uses_one_status_snapshot_during_stop_transition():
    reasons = segment_bytes.encode(
        [segment_bytes.encode([b"Laser", b"Ongoing", magics.OP_IN_PROGRESS + b": Warming"])]
    )
    interface = _RacingInterface(reasons)
    gui = _gui(interface)

    gui._ExperimentControllerGUI__update_values()

    assert gui._ExperimentControllerGUI__status_label.options["text"] == "Current state: Stopping"
    assert gui._ExperimentControllerGUI__reasons_label.options["text"] == "Laser: Ongoing - Ongoing: Warming"
    assert interface.get_experiment_calls == 0


def test_updater_rearms_tk_callback_when_update_raises():
    gui = ExperimentControllerGUI.__new__(ExperimentControllerGUI)
    gui.root = _Root()
    gui._ExperimentControllerGUI__update_values = lambda: (_ for _ in ()).throw(RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        gui._ExperimentControllerGUI__updater()

    assert len(gui.root.after_calls) == 1
    assert gui.root.after_calls[0][0] == 50


@pytest.mark.parametrize("owner", (None, "", "None"))
def test_automation_lease_without_owner_does_not_lock_the_interface(owner):
    interface = ExperimentInterface.__new__(ExperimentInterface)
    interface._ExperimentInterface__status_lock = threading.Lock()
    interface._ExperimentInterface__automation_owner_name = "Previous owner"

    interface._ExperimentInterface__on_automation_lease_update(
        json.dumps({"owner_name": owner}).encode("utf-8")
    )

    assert interface.get_automation_owner() is None


def test_automation_lease_with_owner_preserves_the_owner_name():
    interface = ExperimentInterface.__new__(ExperimentInterface)
    interface._ExperimentInterface__status_lock = threading.Lock()
    interface._ExperimentInterface__automation_owner_name = None

    interface._ExperimentInterface__on_automation_lease_update(b'{"owner_name":"Batch Controller"}')

    assert interface.get_automation_owner() == "Batch Controller"


def test_stop_remains_enabled_during_a_settings_update() -> None:
    gui = ExperimentControllerGUI.__new__(ExperimentControllerGUI)
    gui._ExperimentControllerGUI__itf = _ControlInterface()
    gui._ExperimentControllerGUI__op_event_handle = None
    gui._ExperimentControllerGUI__op_transop_handle = object()
    gui._ExperimentControllerGUI__settings_update_active = True
    gui._ExperimentControllerGUI__current_op = "Updating setting Calibration"
    gui._ExperimentControllerGUI__start_button = _Widget()
    gui._ExperimentControllerGUI__stop_button = _Widget()
    gui._ExperimentControllerGUI__automation_status_label = _Widget()
    gui._ExperimentControllerGUI__set_data_controls_enabled = lambda _enabled: None

    gui._ExperimentControllerGUI__update_gui_enabled()

    assert gui._ExperimentControllerGUI__start_button.options["state"] == tk.DISABLED
    assert gui._ExperimentControllerGUI__stop_button.options["state"] == tk.NORMAL


def test_interface_uses_tagged_prepare_for_scalar_run_tags() -> None:
    interface = ExperimentInterface.__new__(ExperimentInterface)
    plain = _EventSender()
    tagged = _EventSender()
    interface._ExperimentInterface__start_experiment_event_sender = plain
    interface._ExperimentInterface__start_tagged_experiment_event_sender = tagged
    interface._ExperimentInterface__run_tags = {}
    interface._ExperimentInterface__start_validator = None

    interface.set_run_tags({"source_calibrations": '{"schema_version":1,"bindings":[]}'})
    result = interface.start_experiment()

    assert result == "handle"
    assert plain.calls == []
    assert decode_prepare_run_tags(tagged.calls[0][0]) == {
        "source_calibrations": '{"schema_version":1,"bindings":[]}'
    }


def test_start_validator_rejects_before_sending_prepare():
    interface = ExperimentInterface.__new__(ExperimentInterface)
    plain, tagged = _EventSender(), _EventSender()
    interface._ExperimentInterface__start_experiment_event_sender = plain
    interface._ExperimentInterface__start_tagged_experiment_event_sender = tagged
    interface._ExperimentInterface__run_tags = {}

    def validate():
        raise ValueError("Select a calibration for the configured acquisition source.")

    interface.set_start_validator(validate)
    with pytest.raises(ValueError, match="Select a calibration"):
        interface.start_experiment()
    assert plain.calls == tagged.calls == []

    interface.set_start_validator(None)
    assert interface.start_experiment() == "handle"
    assert plain.calls == [(b"", [])]


@pytest.mark.parametrize("error", [ValueError("Missing calibration for simulated/source-1."), IOError("DDS disconnected."), None])
def test_gui_reports_start_validation_or_connection_failure_without_pending_operation(error):
    class Interface:
        def start_experiment(self):
            if error is not None:
                raise error
            return None

    gui = _gui(Interface())
    gui._ExperimentControllerGUI__settings_update_active = False
    alerts = []
    gui._ExperimentControllerGUI__alert = alerts.append

    gui._ExperimentControllerGUI__on_start_experiment()

    assert len(alerts) == 1
    assert (str(error) if error is not None else "not connected") in alerts[0]
    assert gui._ExperimentControllerGUI__op_event_handle is None
    assert gui._ExperimentControllerGUI__current_op is None


def test_gui_displays_provider_rejection_detail():
    class Event:
        def is_in_progress(self):
            return False

        def get_result(self, _target):
            return b"EUV Acquisition: Exposure has no calibration binding for simulated/source-1."

        def get_state(self, _target):
            return magics.EVENT_REJ

    interface = _RacingInterface(b"")
    interface.get_controller_uuid = lambda: "controller"
    gui = _gui(interface)
    gui._ExperimentControllerGUI__op_event_handle = Event()
    gui._ExperimentControllerGUI__current_op = "Starting"
    alerts = []
    gui._ExperimentControllerGUI__alert = alerts.append

    gui._ExperimentControllerGUI__update_values()

    assert alerts == ["Operation 'Starting' failed: EUV Acquisition: Exposure has no calibration binding for simulated/source-1."]
    assert gui._ExperimentControllerGUI__op_event_handle is None


@pytest.mark.parametrize("error", [None, "Invalid target"])
def test_settings_callback_runs_only_after_all_updates_succeed(error):
    gui = _gui(_ControlInterface())
    gui._ExperimentControllerGUI__settings_update_active = False
    gui._ExperimentControllerGUI__update_queue = Queue()
    gui._ExperimentControllerGUI__applied_settings = {}
    gui._ExperimentControllerGUI__create_settings_progress_dialog = lambda: None
    applied = []

    gui.do_update_settings({"target_time": "0", "target_dose": "5"}, lambda: applied.append("applied"))
    gui._ExperimentControllerGUI__settings_update_active_key = "target_time"
    gui._ExperimentControllerGUI__record_settings_update_result(error)
    assert applied == []
    assert gui._ExperimentControllerGUI__settings_update_active

    gui._ExperimentControllerGUI__settings_update_active_key = "target_dose"
    gui._ExperimentControllerGUI__record_settings_update_result(None)
    assert applied == (["applied"] if error is None else [])
    assert not gui._ExperimentControllerGUI__settings_update_active
    assert gui._ExperimentControllerGUI__settings_applied_callback is None


@pytest.mark.parametrize("unavailable", [IOError("DDS disconnected"), None])
def test_settings_send_failure_waits_for_tk_and_allows_explicit_retry(unavailable):
    class Interface(_RacingInterface):
        def __init__(self):
            super().__init__(b"")
            self.writes = []
        def set_kw(self, key, value, ret_type):
            self.writes.append((key, value))
            if len(self.writes) == 1:
                if unavailable is not None:
                    raise unavailable
                return None
            return SimpleNamespace(get_state=lambda: magics.TRANSOP_STATE_OK,
                                   get_reason=lambda: None, get_value=lambda: b"")

    interface = Interface()
    gui = _gui(interface)
    gui._ExperimentControllerGUI__settings_update_active = False
    gui._ExperimentControllerGUI__update_queue = Queue()
    gui._ExperimentControllerGUI__applied_settings = {}
    gui._ExperimentControllerGUI__create_settings_progress_dialog = lambda: None
    applied, settled_threads = [], []
    record_result = gui._ExperimentControllerGUI__record_settings_update_result
    def record(error):
        settled_threads.append(threading.get_ident())
        record_result(error)
    gui._ExperimentControllerGUI__record_settings_update_result = record

    def worker_turns():
        class StopFlag:
            turns = 0
            def run(self):
                self.turns += 1
                return self.turns <= 2
        errors = []
        def run():
            try:
                gui._ExperimentControllerGUI__update_thread(StopFlag())
            except Exception as exc:
                errors.append(exc)
        worker = threading.Thread(target=run)
        worker.start()
        worker.join(2)
        assert not worker.is_alive()
        assert not errors

    settings = {"target_time": "0", "target_dose": "5"}
    gui.do_update_settings(settings, lambda: applied.append(threading.get_ident()))
    worker_turns()
    assert interface.writes == [("target_time", "0")]
    assert gui._ExperimentControllerGUI__settings_update_active_key == "target_time"
    assert gui._ExperimentControllerGUI__settings_update_completed == 0
    assert settled_threads == []
    gui._ExperimentControllerGUI__update_values()
    assert gui._ExperimentControllerGUI__settings_update_errors == [
        "Target time: " + (str(unavailable) if unavailable is not None else "Settings KV not available yet.")
    ]
    worker_turns()
    gui._ExperimentControllerGUI__update_values()
    assert not gui._ExperimentControllerGUI__settings_update_active
    assert applied == []

    gui.do_update_settings(settings, lambda: applied.append(threading.get_ident()))
    for _ in settings:
        worker_turns()
        gui._ExperimentControllerGUI__update_values()
    assert not gui._ExperimentControllerGUI__settings_update_active
    assert gui._ExperimentControllerGUI__settings_update_errors == []
    assert applied == [threading.get_ident()]
    assert settled_threads == [threading.get_ident()] * 4
    assert gui._ExperimentControllerGUI__applied_settings == settings
