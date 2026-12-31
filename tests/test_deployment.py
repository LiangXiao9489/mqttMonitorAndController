"""Verify the distributable files in a clean Python process without broker access."""
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def startup_probe(folder):
    import runpy
    from core import mqtt_client, point_table, storage

    assert "tkinter" not in sys.modules and "ui" not in sys.modules
    assert point_table.PointCatalog(folder / "point_tables").tables

    import tkinter as tk
    from tkinter import messagebox
    from unittest.mock import patch

    # Import views before the entry point to catch dependencies on the running script.
    from ui.diagnostic_window import DiagnosticWindow
    from ui.firmware_import import FirmwareImport
    from ui.iot_window import IotWindow
    from ui.project_overview import ProjectOverview
    from ui.trace_window import TraceWindow

    assert tk._default_root is None
    with patch("threading.Thread.start"), patch.object(tk.Tk, "mainloop") as loop, \
            patch.object(messagebox, "showerror", side_effect=AssertionError), \
            patch.object(messagebox, "showwarning", side_effect=AssertionError):
        state = runpy.run_path(str(folder / "special_mqttx.pyw"), run_name="__main__")
        root = state["root"]
        root.withdraw()
        try:
            loop.assert_called_once_with()
            assert state["MQTTGroup"] is mqtt_client.MQTTGroup
            assert state["PointCatalog"] is point_table.PointCatalog
            assert state["storage"] is storage
            for view in (DiagnosticWindow, FirmwareImport, IotWindow, ProjectOverview, TraceWindow):
                assert state[view.__name__] is view
            assert Path(state["BASE"]) == folder
            assert Path(state["CFG"]) == folder / "devices.json"
            assert Path(state["OTA_CFG"]) == folder / "ota_profile.json"
            assert Path(state["IOT_CREDENTIAL"]) == folder / "extra" / "iot-broker.dpapi"
            assert not (folder / "devices.json").exists()
            assert not (folder / "ota_profile.json").exists()
        finally:
            root.destroy()


class DeploymentTests(unittest.TestCase):
    def test_isolated_startup(self):
        with tempfile.TemporaryDirectory() as work:
            target = Path(work) / "上位机 测试"
            target.mkdir()
            shutil.copyfile(ROOT / "special_mqttx.pyw", target / "special_mqttx.pyw")
            for folder in ("core", "ui", "point_tables"):
                shutil.copytree(ROOT / folder, target / folder,
                                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            probe = target / "startup_probe.py"
            shutil.copyfile(__file__, probe)
            result = subprocess.run([sys.executable, "-B", "-E", "-S", str(probe), "--probe"],
                                    cwd=work, capture_output=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))


if __name__ == "__main__":
    if sys.argv[1:] == ["--probe"]:
        startup_probe(Path(__file__).resolve().parent)
    else:
        unittest.main()
