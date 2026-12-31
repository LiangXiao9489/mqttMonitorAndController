"""离线诊断回归。禁止连接实际 MQTT、读取凭据或改写现场名单。"""
import runpy
import tempfile
import tkinter as tk
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class DiagnosticTests(unittest.TestCase):
    def setUp(self):
        module=runpy.run_path(str(Path(__file__).resolve().parents[1]/"special_mqttx.pyw"))
        start = patch("core.mqtt_client.MQTT.start")
        start.start()
        self.addCleanup(start.stop)
        app=module["App"]
        app.load=lambda _: [dict(name="网关"+sn,sn=sn,online=False) for sn in ("A","B")]
        app.load_ota_profile=lambda _: {"profiles":[]}
        app.save=Mock()
        self.box=Mock()
        self.password=Mock(return_value=None)
        app.message.__globals__["messagebox"]=self.box
        credentials=patch("core.storage.iot_password",self.password)
        credentials.start()
        self.addCleanup(credentials.stop)
        self.root=tk.Tk()
        self.root.withdraw()
        self.addCleanup(self.root.destroy)
        self.addCleanup(self.root.update_idletasks)
        self.a=app(self.root)
        self.a.mqtt.publish=Mock()
        for link in self.a.mqtt.links:link.sock=Mock()
        self.a.show_gateway(self.a.devices[0])

    def start(self):
        self.a.diagnostic_button.invoke()
        self.win=self.a.diagnostics["A"]
        self.win.withdraw()
        self.mids={self.a.pending[mid]["channel"]:mid for mid in self.win.pending}

    def answer(self,channel,sn="A",mid=None,ack="callack",**values):
        key=sn if channel=="d2" else "1"
        body=dict(values,mid=int(mid or self.mids[channel]))
        self.a.message(f"/{channel}/{sn}",dict(t=ack,d={key:body}),"test")

    def tick(self):
        win=self.win
        win.after_cancel(win.timer)
        win.started-=20
        if win.iot:win.iot_started-=20
        win.poll()

    def trace(self,seq,status,sn="A"):
        frame=dict(tx="0103",rx="",tick_ms=203,ms=200,status=status,exception=2)
        data=dict(cmd="modbusTrace",port="u1",kind="poll",seq=seq,part=1,parts=1,
                  ts=1800000000,frames=[frame])
        self.a.message("/d4/"+sn,data,"")

    def test_isolation_and_report(self):
        a=self.a
        a.call()
        manual=next(iter(a.pending))
        self.start()
        a.open_diagnostic()
        self.assertIn(manual,a.pending)
        self.assertEqual(len(self.win.pending),2)
        self.assertEqual([c.args[1] for c in a.mqtt.publish.call_args_list],["s2","s2","s"])
        self.assertTrue(all(c.args[2]["t"]=="call" for c in a.mqtt.publish.call_args_list))
        self.answer("d2",sn="B",csq={"v":2})
        self.answer("d2",ack="setack",csq={"v":2})
        self.answer("d",mid=self.mids["d2"],csq={"v":2})
        self.assertFalse(self.win.answers)
        self.answer("d",temp={"v":400,"q":1})
        a.show_gateway(a.devices[1])
        self.answer("d2",csq={"v":"25"},point_table_id={"v":"6"})
        self.tick()
        self.assertEqual(self.win.results["点位质量"][0],"正常")
        self.assertIn("1/1",self.win.results["点位质量"][1])
        self.assertEqual(self.win.results["Modbus 通信"][0],"未验证")
        self.assertEqual(a.selected_sn,"B")
        self.assertEqual(list(a.pending),[manual])
        self.assertFalse(a.devices[0]["online"])
        self.assertNotIn("attached",a.devices[0])
        a.save.assert_not_called()
        self.answer("d2",mid=manual,csq={"v":20})
        self.assertEqual(a.devices[0]["csq"],20)
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"report.txt"
            with patch("tkinter.filedialog.asksaveasfilename",return_value=str(path)):
                self.win.export()
            report=path.read_text(encoding="utf-8-sig")
            self.assertIn("网关A",report)
            self.assertIn("CSQ 25",report)
            self.assertNotIn("网关B",report)

    def test_faults_and_fresh_trace(self):
        self.trace(1,"ok")
        self.start()
        self.trace(2,"crc_error",sn="B")
        self.trace(3,"timeout")
        self.trace(3,"timeout")
        self.trace(4,"exception")
        self.answer("d2",point_table_id={"v":11},csq={"v":5},sys_last_error={"v":"test_error"})
        self.answer("d",unit_state={"q":1,"v":512},outlet_temp={"q":"0","v":10},
                    return_temp={"q":1,"v":-9999},power_on_cmd={"q":0,"v":0})
        self.tick()
        result=self.win.results
        self.assertEqual(result["4G 信号"][0],"注意")
        self.assertIn("test_error",result["参数查询"][1])
        self.assertIn("探头故障",result["点位质量"][1])
        self.assertIn("故障位",result["点位质量"][1])
        self.assertIn("无效 q=0 1 项",result["点位质量"][1])
        self.assertIn("2 帧",result["Modbus 通信"][1])
        self.assertIn("异常码 02",result["Modbus 通信"][2])
        self.assertIn("RS485",result["Modbus 通信"][2])
        self.assertEqual(self.a.traces["A"].total,3)

    def test_session_cleanup_and_timeout(self):
        a=self.a
        self.start()
        old=self.mids.copy()
        a.call()
        for mid in old.values():self.assertIn(mid,a.pending)
        self.win.action.invoke()
        self.assertFalse(self.win.running)
        self.assertEqual(len(a.pending),1)
        self.start_again()
        self.answer("d2",mid=old["d2"],csq={"v":10})
        self.assertFalse(self.win.answers)
        for mid in list(self.win.pending):a.request_timeout(mid)
        self.tick()
        self.assertEqual(self.win.results["网关在线"][0],"未验证")
        self.assertEqual(self.win.results["参数查询"][0],"异常")
        self.box.showwarning.assert_not_called()
        self.start_again()
        self.win.destroy()
        self.assertFalse(a.diagnostics)
        self.assertEqual(len(a.pending),1)
        self.assertIsNone(self.win.timer)

    def start_again(self):
        self.win.action.invoke()
        self.assertTrue(self.win.running)
        self.mids={self.a.pending[mid]["channel"]:mid for mid in self.win.pending}

    def test_iot_readonly_and_forget(self):
        a=self.a
        a.iot_secret="test"
        self.start()
        self.answer("d2",project_id={"v":"plant-1"},point_table_id={"v":"9999"})
        self.answer("d")
        link=self.win.iot
        self.assertEqual(link.topic,"/d/plant-1")
        link.iot_data(link.topic,'{"d":{"B":{"x":1}}}')
        self.tick()
        self.assertEqual(self.win.results["公司 IOT"][0],"未验证")
        self.assertTrue(link.stop)
        self.start_again()
        self.answer("d2",project_id={"v":"plant-2"})
        link=self.win.iot
        link.iot_data(link.topic,'{"d":{"A":{"x":1}}}')
        self.tick()
        self.assertEqual(self.win.results["公司 IOT"][0],"正常")
        self.assertTrue(link.stop)
        a.forget_gateway("A")
        self.assertFalse(a.diagnostics)
        self.assertFalse(a.pending)
        self.assertFalse(a.iot_windows)

    def test_windows_share_gateway_without_sharing_subscriptions(self):
        a=self.a
        a.iot_secret="test"
        a.devices[0].update(online=True,project_id="plant-1")
        a.open_iot()
        a.open_trace()
        self.start()
        self.answer("d2",project_id={"v":"plant-1"},point_table_id={"v":6})
        stream=a.iot_windows["A"]
        trace=a.trace_windows["A"]
        subscriber=stream.link
        probe=self.win.iot
        self.assertIsNot(probe,subscriber)
        self.assertEqual(probe.topic,subscriber.topic)
        self.trace(1,"ok")
        self.assertEqual((self.win.trace.total,trace.history.total),(1,1))
        a.open_ota()
        from ui.firmware_import import FirmwareImport
        dialog=FirmwareImport(a)
        dialog.destroy()
        self.assertTrue(dialog.cancelled.is_set())
        a.firmware_manager.destroy()
        a.back_to_project()
        self.assertEqual(list(a.overview.visible_rows),["A","B"])
        timers={stream.timer,trace.timer,self.win.timer}
        timers.update(req["timer"] for req in a.pending.values())
        self.win.destroy()
        self.assertTrue(probe.stop)
        self.assertFalse(subscriber.stop)
        self.assertEqual([req["kind"] for req in a.pending.values()],["trace_read"])
        a.forget_gateway("A")
        self.assertTrue(subscriber.stop)
        self.assertFalse(a.pending or a.diagnostics or a.iot_windows or a.trace_windows)
        self.assertTrue(timers.isdisjoint(a.root.tk.call("after","info")))

    def test_connection_errors(self):
        self.a.mqtt.business["A"].sock=None
        self.start()
        self.assertFalse(self.win.running)
        self.assertEqual(self.win.results["MQTT 连接"][0],"异常")
        self.a.mqtt.publish.assert_not_called()
        self.a.mqtt.business["A"].sock=Mock()
        self.a.mqtt.publish.side_effect=OSError("test")
        self.win.action.invoke()
        self.assertFalse(self.win.running)
        self.assertFalse(self.a.pending)
        self.assertIn("发送失败",self.win.results["设备查询"][1])

    def test_vfd_and_incomplete_data(self):
        self.start()
        self.answer("d2",point_table_id={"v":1},active_vfd_table_id={"v":0},
                    vfd_table_id={"v":7},csq={"v":99},project_id={"v":"plant"})
        self.answer("d",run_state_fb={"v":1})
        self.tick()
        result=self.win.results
        self.assertEqual(result["4G 信号"][0],"未验证")
        self.assertEqual(result["点表配置"][0],"注意")
        self.assertIn("质量不明",result["点位质量"][1])
        self.assertIn("未返回",result["点位质量"][1])
        self.assertEqual(result["公司 IOT"][0],"未验证")
        self.password.assert_called_once()
