import importlib
import sys
import uuid
from types import SimpleNamespace


def test_export_module_and_explicit_library_do_not_require_environment(monkeypatch):
    monkeypatch.delenv("EUVL_PATH", raising=False)
    from ipi_ecs.util import export_experiment

    module = importlib.reload(export_experiment)
    reader_calls, exports = [], []
    reader = SimpleNamespace()
    monkeypatch.setattr(module, "ExperimentReader", lambda *args: reader_calls.append(args) or reader)
    monkeypatch.setattr(module, "export_experiment_data", lambda *args: exports.append(args))
    identifier = uuid.uuid4()
    monkeypatch.setattr(sys, "argv", ["export", str(identifier), "--data-path", "chosen-library"])
    module.main()
    assert reader_calls == [("chosen-library", "exposure")]
    assert exports[0][0] == identifier
    assert exports[0][2] is reader
