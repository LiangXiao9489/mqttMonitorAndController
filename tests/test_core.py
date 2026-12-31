"""不创建 Tk 窗口、不连接 MQTT，直接验证独立的核心模块。"""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core import storage
from core.point_table import PointCatalog


class CoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)

    def table(self, filename, number, *tags):
        data = {
            "table_id": number,
            "name": "测试表",
            "points": [{"tag": tag, "label": tag, "rw": "rw"} for tag in tags],
        }
        (self.folder / filename).write_text(json.dumps(data), encoding="utf-8-sig")

    def test_conflicting_tables_and_invalid_tags(self):
        self.table("ok.json", 5, "ok")
        self.table("one.json", 6, "temp")
        self.table("two.json", 6, "temp2")
        self.table("tags.json", 8, "meter", "meter")
        self.table("reserved.json", 9999, "test")
        (self.folder / "bad.json").write_text("{", encoding="utf-8")
        catalog = PointCatalog(self.folder)
        self.assertEqual(list(catalog.tables), [5])
        self.assertEqual(list(catalog.metadata), [5])
        self.assertEqual(len(catalog.errors), 4)
        # 冲突表的原始数值可见，但两个文件都不能授予写权限。
        d = dict(online=True, point_table_id=6, attached={"1": {"points": {"temp": {"v": 20}}}})
        self.assertEqual(catalog.point_rows(d, 6), [("temp", "r", "temp")])
        with self.assertRaises(PermissionError):
            catalog.validate_write(d, "temp", "21")

    def test_write_rechecks_active_table_and_online_state(self):
        self.table("a.json", 5, "enable")
        self.table("b.json", 6, "temp")
        catalog = PointCatalog(self.folder)
        d = dict(online=True, point_table_id="5")
        self.assertEqual(catalog.validate_write(d, "enable", True), "1")
        for gateway in (dict(d, online=False), dict(d, point_table_id=6), None):
            with self.assertRaises(PermissionError):
                catalog.validate_write(gateway, "enable", True)

    def test_bad_roster_is_not_rewritten(self):
        path = self.folder / "devices.json"
        for invalid in ("{", '[{"name":"A"}]', '{"projects":[""],"devices":[]}'):
            path.write_text(invalid, encoding="utf-8")
            with self.assertRaises(ValueError):
                storage.load_devices(path)
            self.assertEqual(path.read_text(encoding="utf-8"), invalid)

    def test_legacy_firmware_read_only(self):
        path = self.folder / "ota_profile.json"
        path.write_text('{"url":"https://example.invalid/app.bin","size":12,"crc":123}', encoding="utf-8-sig")
        original = path.read_bytes()
        data = storage.load_ota_profile(path)
        self.assertEqual(data["last_selected"], "未命名")
        self.assertEqual(data["profiles"], [
            dict(version="未命名", url="https://example.invalid/app.bin", size="12", crc="123")
        ])
        self.assertEqual(path.read_bytes(), original)

    def test_credentials_use_only_supplied_location_or_environment(self):
        missing = self.folder / "missing.dpapi"
        with patch.dict(os.environ, {"SPECIALMQTTX_IOT_PASSWORD": "fake"}):
            self.assertEqual(storage.iot_password(missing), "fake")
            os.environ.pop("SPECIALMQTTX_IOT_PASSWORD")
            self.assertIsNone(storage.iot_password(missing))
