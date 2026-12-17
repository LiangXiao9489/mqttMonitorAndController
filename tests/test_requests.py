"""Offline Tk regression. Never open a broker connection or save user files."""
import os
import runpy
import tkinter as tk
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class RequestTests(unittest.TestCase):
    def setUp(self):
        script = Path(__file__).resolve().parents[1] / os.getenv("TEST_SCRIPT", "special_mqttx.pyw")
        m = runpy.run_path(str(script))
        app = m["App"]
        m["MQTT"].start = Mock()
        app.load = lambda _: [dict(sn=str(i), name=str(i), online=False) for i in range(30)]
        app.load_ota_profile = lambda _: dict(profiles=[dict(version="v1", size="100", crc="12345678", url="http://example.invalid")])
        app.save = Mock()
        app.save_ota_file = Mock(return_value=True)
        self.box = Mock()
        app.message.__globals__["messagebox"] = self.box
        root = tk.Tk()
        root.withdraw()
        self.addCleanup(root.destroy)
        self.a = app(root)
        self.a.mqtt = Mock()
        self.a.selected_sn = "0"
        self.a.tree.selection_set("g:0")
        self.a.select()

    def reply(self, mid, ack, sn="0", channel="d2", **values):
        body = {sn if channel=="d2" else "1": dict(values, mid=mid)}
        self.a.message(f"/{channel}/{sn}", dict(t=ack,d=body), "test")

    def test_live_view(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"2"})
        a.tree.selection_set("d:0:1")
        a.select()
        def report(v):
            a.message("/d/0",{"t":"real","d":{"1":{"cool_set_temp":{"v":v},"heat_set_temp":{"v":v}}}},"test")
        report("12")
        a.root.update_idletasks()
        label,_,_,entry,_=a.point_widgets["cool_set_temp"]
        self.assertEqual(entry.get(),"12")
        entry.delete(0,"end")
        entry.insert(0,"888")
        entry.icursor(1)
        a.points_canvas.yview_moveto(.4)
        before=a.points_canvas.yview()
        self.assertGreater(before[0],0)
        for i in range(50):a.post(0,report,str(i))
        a.drain_ui()
        a.root.update_idletasks()
        self.assertEqual(before,a.points_canvas.yview())
        self.assertEqual(entry.index("insert"),1)
        self.assertEqual(entry.get(),"888")
        self.assertEqual(label["text"],"49")
        self.assertEqual(a.point_widgets["heat_set_temp"][3].get(),"49")
        self.reply("123456789","callack",point_table_id={"v":"7"})
        self.assertFalse(entry.winfo_exists())
        self.assertEqual(set(a.point_widgets),{"freq_fb","freq_sp"})
        self.reply("123456789","callack",point_table_id={"v":"9999"})
        self.assertTrue(a.info.winfo_manager())
        self.assertFalse(a.point_widgets)

    def test_log_limit(self):
        a=self.a
        a.clear_log()
        for i in range(1004):
            a.logline("/d/A",f"record-{i}\nend-{i}")
        text=a.log.get("1.0","end-1c")
        self.assertEqual(len(a.log_lines),1000)
        self.assertEqual(text.count("record-"),1000)
        self.assertEqual(text.count("─\n"),999)
        self.assertIn("record-4\nend-4",text.split("─")[0])
        self.assertTrue(text.endswith("end-1003\n"))
        a.clear_log()
        a.logline("broker","test")
        self.assertNotIn("─",a.log.get("1.0","end"))
        self.assertEqual(len(a.log_lines),1)

    def test_offline_device_first(self):
        a=self.a
        self.reply("123456789","callack",ip={"v":"old"},fw={"v":"old"},point_table_id={"v":"6"})
        a.devices[0]["last_seen"]=1
        a.check_online()
        self.assertFalse(a.tree.exists("d:0:1"))
        a.message("/d/0",{"t":"real","d":{"1":{"temp":{"v":"400"}}}},"test")
        for key in ("ip","fw","sys_need_reboot","sys_last_error"):
            self.assertEqual(a.fields[key]["text"],"—")
        self.reply("123456789","callack",point_table_id={"v":"6"},ip={"v":"new"})
        self.assertEqual(a.fields["ip"]["text"],"new")
        self.assertEqual(a.devices[0]["attached"]["1"]["points"]["temp"]["v"],"400")

    def test_gateway_isolation(self):
        a=self.a
        for i in range(30):
            sn=str(i)
            self.reply("123456789","callack",sn=sn,point_table_id={"v":"88"},ip={"v":"ip"+sn})
            a.message("/d/"+sn,{"t":"real","d":{"1":{"test":{"v":sn}}}},"test")
        for i in range(30):
            sn=str(i)
            self.assertEqual(a.tree.get_children("g:"+sn),("d:"+sn+":1",))
            a.tree.selection_set("d:"+sn+":1")
            a.select()
            label,_,_,entry,_=a.point_widgets["test"]
            self.assertEqual(label["text"],sn)
            self.assertIsNone(entry)
            a.write_point(sn,"test","123")
            a.tree.selection_set("g:"+sn)
            a.select()
            self.assertEqual(a.fields["ip"]["text"],"ip"+sn)
        a.mqtt.publish.assert_not_called()

    def test_reads(self):
        a=self.a
        with patch("time.time",return_value=123456):
            a.query_all_gateways()
        self.assertEqual(len(a.pending),30)
        a.call()
        old=list(a.pending)[-1]
        a.call()
        new=list(a.pending)[-1]
        self.assertNotIn(old,a.pending)
        self.reply("123456789","callack",point_table_id={"v":"6"})
        self.reply(new,"callack",sn="2",point_table_id={"v":"7"})
        self.reply(new,"callack",channel="d")
        self.reply(new,"setack",r={"success":"all"})
        self.assertIn(new,a.pending)
        self.assertEqual(a.devices[0]["point_table_id"],"6")
        self.reply(int(new),"callack",point_table_id={"v":"7"})
        self.reply(old,"callack",point_table_id={"v":"3"})
        self.assertEqual(a.devices[0]["point_table_id"],"7")
        self.assertNotIn(new,a.pending)
        a.refresh_devices()
        mid=list(a.pending)[-1]
        self.reply(mid,"callack",channel="d",freq_fb={"v":"123"})
        self.assertEqual(a.devices[0]["attached"]["1"]["points"]["freq_fb"]["v"],"123")

    def test_table_picker(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"6"})
        a.open_gateway_config()
        combo=a.config_entries["point_table_id"]
        self.assertEqual(combo.get(),"（6）温度传感器")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        combo.current(list(combo["values"]).index("（5）德力西电表"))
        a.write_gateway()
        body=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(body,dict(point_table_id="5",mid=body["mid"]))
        self.reply("123456789","callack",point_table_id={"v":"9999"})
        self.assertEqual(a.fields["point_table_id"]["text"],"（9999）未配置")
        self.reply("123456789","callack",point_table_id={"v":"1"})
        a.open_gateway_config()
        self.assertTrue(a.config_entries["point_table_id"].instate(["disabled"]))

    def test_partial_config(self):
        a=self.a
        d=a.devices[0]
        d.update(report_real_enable="true",meter_index="2",upload_interval_min="5",point_table_id="7")
        a.open_gateway_config()
        def change(tag,value):
            entry=a.config_entries[tag]
            entry.delete(0,"end")
            entry.insert(0,value)
        change("report_real_enable","1")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        d["meter_index"]="4"
        change("report_real_enable","false")
        change("upload_interval_min","61")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        change("upload_interval_min","6")
        change("meter_index","3")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        change("meter_index","2")
        a.write_gateway()
        a.mqtt.publish.assert_called_once()
        data=a.mqtt.publish.call_args.args[2]["d"]["0"].copy()
        data.pop("mid")
        self.assertEqual(data,dict(upload_interval_min="6",report_real_enable="0"))
        self.assertEqual(a.config_value("point_table_id","9999"),"9999")
        self.assertEqual(a.config_value("u2_parity","e"),"E")
        for tag,value in [("up_slave_addr","248"),("u1_stopbits","3"),("meter_index",""),("change_check_sec","true")]:
            with self.assertRaises(ValueError):a.config_value(tag,value)

    def test_write(self):
        a=self.a
        a.open_gateway_config()
        a.config_entries["meter_index"].insert(0,"1")
        a.write_gateway()
        mid=list(a.pending)[-1]
        self.reply(mid,"setack",sn="2",r={"success":"all"})
        self.assertIn(mid,a.pending)
        self.reply(mid,"setack",r={"fail":["meter_index"]})
        self.assertNotIn(mid,a.pending)
        self.assertEqual(a.mqtt.publish.call_args.args[2]["d"]["0"]["ts"],["sys_last_error"])
        self.reply(list(a.pending)[-1],"callack",sys_last_error={"v":"bad"})
        self.assertEqual(a.devices[0]["sys_last_error"],"bad")
        a.mqtt.publish.side_effect=OSError("offline")
        a.call()
        self.assertFalse(a.pending)

    def start(self):
        a=self.a
        a.open_ota()
        t=a.ota_profiles_tree
        t.selection_set(t.get_children()[0])
        a.select_ota_profile()
        a.start_ota()
        mid=a.ota_mid
        self.assertIsInstance(mid,int)
        self.assertEqual(a.mqtt.publish.call_args.args,("0","s2",{"t":"ota","d":{"0":{"mid":mid,"url":"http://example.invalid","size":"100","crc":"12345678"}}}))
        return mid

    def test_timers(self):
        a=self.a
        root=a.root
        with patch.object(root,"after",wraps=root.after) as schedule:
            a.call()
            mid=list(a.pending)[-1]
            schedule.assert_any_call(10000,a.request_timeout,mid)
            timer=a.pending[mid]["timer"]
            self.reply(mid,"callack",point_table_id={"v":"6"})
            self.assertNotIn(timer,root.tk.call("after","info"))
            mid=self.start()
            schedule.assert_any_call(20000,a.request_timeout,str(mid))
            timer=a.pending[str(mid)]["timer"]
            self.reply(mid,"otaDownloadAck",r={"fail":["download"]})
            self.assertNotIn(timer,root.tk.call("after","info"))
            a.close_ota()
            mid=self.start()
            a.close_ota()
            a.close_main()
            a.start_ota()
            self.assertEqual(a.ota_mid,mid)
            self.assertIn(str(mid),a.pending)
            self.reply(mid,"otaVerifyAck",r={"fail":["verify"]})
            self.assertFalse(a.pending)
            self.assertIsNone(a.ota_mid)
            a.close_ota()

    def test_profile(self):
        a=self.a
        p=a.ota_profile["profiles"][0]
        for key,value in [("size","0"),("size","-1"),("url","http://"),("url","abc"),
                          ("crc","4294967296"),("crc","ZZ"),("version","")]:
            self.assertFalse(a.validate_ota(dict(p,**{key:value}),a.root))
        for crc in ("0x12345678","6E6BDAA7","4294967295"):
            self.assertTrue(a.validate_ota(dict(p,crc=crc),a.root))
        a.store_profile(p,Mock())
        a.save_ota_file.assert_not_called()
        a.open_ota()
        t=a.ota_profiles_tree
        t.selection_set(t.get_children()[0])
        a.select_ota_profile()
        self.box.askokcancel.return_value=False
        a.start_ota()
        a.mqtt.publish.assert_not_called()

    def test_ota(self):
        a=self.a
        ok={"success":"all"}
        download,verify="otaDownloadAck","otaVerifyAck"
        for first,last in [(download,verify),(verify,download)]:
            mid=self.start()
            self.reply(mid,last,sn="2",r=ok)
            self.reply(mid,first,r=ok)
            self.reply(mid,first,r=ok)
            self.assertEqual(a.ota_mid,mid)
            self.reply(str(mid),last,r=ok)
            self.assertIsNone(a.ota_mid)
            self.assertIn("OTA 成功",a.ota_status["text"])
            a.close_ota()
            old=self.start()
            self.reply(old,first,r={"fail":["no_space"]})
            a.request_timeout(str(old))
            self.assertIn("no_space",a.ota_status["text"])
            a.close_ota()
            mid=self.start()
            self.reply(old,last,r=ok)
            self.reply(mid,first,r=ok)
            self.assertEqual(a.ota_mid,mid)
            a.request_timeout(str(mid))
            self.reply(mid,last,r=ok)
            self.assertIn("超时",a.ota_status["text"])
            a.close_ota()
            self.assertFalse(a.pending)


if __name__=="__main__":
    unittest.main()
