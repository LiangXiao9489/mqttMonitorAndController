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
        self.a=app.__new__(app)
        self.a.devices_file=str(self.cfg)
        self.a.ota_file=str(self.ota)
        self.a.dialogs=Mock()

    def test_project_storage(self):
        self.cfg.write_text('[{"name":"old","sn":"A"}]',encoding="utf8")
        devices=self.a.load()
        self.assertEqual(devices[0]["project"],"未分组")
        devices[0].update(project="西安",name="dev22",last_seen=123456)
        self.assertTrue(self.a.save(devices))
        self.assertEqual(self.a.load(),devices)

    def test_empty_projects_round_trip(self):
        a=self.a
        data=[dict(project="西安",name="A",sn="1",online=True,fw="v1")]
        self.assertTrue(a.save(data,["空项目","西安"]))
        self.assertEqual(a.load(),[dict(project="西安",name="A",sn="1",online=False)])
        self.assertEqual(a.projects,["空项目","西安"])
        self.assertTrue(a.save([],["空项目"]))
        self.assertEqual(a.load(),[])
        self.assertEqual(a.projects,["空项目"])
        self.assertTrue(a.save([],[]))
        self.assertEqual(a.load(),[])
        self.assertEqual(a.projects,[])

    def test_replace(self):
        a=self.a
        a.devices=[dict(name="测试",sn="A",online=True,ip="old")]
        a.ota_profile={"profiles":[]}
        self.assertTrue(a.save(a.devices))
        self.assertEqual(json.loads(self.cfg.read_text(encoding="utf8")),[dict(name="测试",sn="A")])
        self.assertTrue(a.save_ota_file(a.ota_profile,None))
        a.root=Mock()
        with patch("os.replace",side_effect=PermissionError("locked")):
            a.delete_device(a.devices[0])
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
