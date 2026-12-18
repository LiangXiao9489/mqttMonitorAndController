import json
import runpy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class Storage(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)
        self.cfg=self.path/"devices.json"
        self.ota=self.path/"ota_profile.json"
        app=runpy.run_path(str(Path(__file__).resolve().parents[1]/"special_mqttx.pyw"))["App"]
        app.save.__globals__.update(CFG=str(self.cfg),OTA_CFG=str(self.ota),messagebox=Mock())
        self.a=app.__new__(app)

    def test_project_storage(self):
        self.cfg.write_text('[{"name":"old","sn":"A"}]',encoding="utf8")
        devices=self.a.load()
        self.assertEqual(devices[0]["project"],"未分组")
        devices[0].update(project="西安",name="dev22",last_seen=123456)
        self.assertTrue(self.a.save(devices))
        self.assertEqual(self.a.load(),devices)

    def test_replace(self):
        a=self.a
        a.devices=[dict(name="测试",sn="A",online=True,ip="old")]
        a.ota_profile={"profiles":[]}
        self.assertTrue(a.save(a.devices))
        self.assertEqual(json.loads(self.cfg.read_text(encoding="utf8")),[dict(name="测试",sn="A")])
        self.assertTrue(a.save_ota_file(a.ota_profile,None))
        a.selected_gateway_index=lambda:0
        with patch("os.replace",side_effect=PermissionError("locked")):
            a.delete_device()
            self.assertFalse(a.save_ota_file({"profiles":[{}]},None))
        self.assertEqual(a.devices[0]["sn"],"A")
        self.assertEqual(a.load()[0]["sn"],"A")
        self.assertEqual(a.ota_profile,a.load_ota_profile())
        self.assertEqual(set(self.path.iterdir()),{self.cfg,self.ota})

    def test_bad_ota(self):
        self.ota.write_text("{",encoding="utf8")
        self.a.load_ota_profile()
        self.a.open_ota()
        self.assertTrue(self.a.ota_file_error)
        self.assertEqual(self.ota.read_text(),"{")
        self.ota.write_text('{"profiles":[]}',encoding="utf8")
        self.a.load_ota_profile()
        self.assertIsNone(self.a.ota_file_error)
