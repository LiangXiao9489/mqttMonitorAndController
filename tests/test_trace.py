import csv
import runpy
import tempfile
import time
import tkinter as tk
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from core import mqtt_client
from ui.trace_window import TRACE_KEYS, TraceHistory

SCRIPT=Path(__file__).resolve().parents[1]/"special_mqttx.pyw"


def packet(seq=1,part=1,parts=1,kind="poll",status="ok"):
    return dict(cmd="modbusTrace",port="u2" if kind=="slave" else "u1",
                seq=seq,part=part,parts=parts,ts=1798000000,kind=kind,round=5,
                frames=[dict(ts=1798000000,tick_ms=part*1000,ms=26,dev=1,fc=3,addr=0,qty=1,
                             tx="0103ABCD",rx="01030400",status=status)])


class TraceTests(unittest.TestCase):
    def setUp(self):
        self.m=runpy.run_path(str(SCRIPT))

    def test_partial_duplicate_invalid(self):
        history=TraceHistory()
        history.receive(packet(1,2,2))
        history.receive(packet(1,2,2))
        self.assertEqual(history.total,0)
        history.receive(packet(1,1,2,status="timeout"))
        history.receive(packet(1,1,2))
        self.assertEqual([r["part"] for r in history.rows],[1,2])
        self.assertEqual((history.total,history.errors,history.timeouts),(2,1,1))
        history.receive(dict(packet(2,1,3,status="crc_error"),dropped=7))
        history.expire(time.monotonic()+4)
        self.assertEqual((history.crc,history.dropped,history.missing),(1,7,2))
        self.assertTrue(history.rows[-1]["incomplete"])
        for bad in (None,dict(packet(),frames=[]),dict(packet(),kind=[]),dict(packet(),parts=13)):
            history.receive(bad)
        self.assertEqual(history.invalid,4)
        for i in range(3,2010):history.receive(packet(i))
        self.assertEqual(len(history.rows),2000)
        self.assertEqual(history.total,2010)

    def test_subscription_limit(self):
        app=Mock()
        with patch.object(mqtt_client.MQTT,"start"):
            pool=mqtt_client.MQTTGroup(app)
            for count,expected in ((29,[87,29]),(33,[96,3,33]),(97,[96,96,96,3,96,1])):
                app.devices=[dict(sn=str(i)) for i in range(count)]
                pool.reconnect_subscribe()
                self.assertEqual([len(c.sns)*(1 if c.trace else 3) for c in pool.links],expected)
                self.assertEqual(set(pool.business),set(pool.capture))
                self.assertEqual(len(pool.business),count)
                for c in pool.links:
                    sock=Mock()
                    size=len(c.sns)*(1 if c.trace else 3)
                    frame=mqtt_client.packet
                    sock.recv.side_effect=[frame(32,bytes(2)),frame(144,bytes([0,1])+bytes([1])*size),b""]
                    with self.assertRaisesRegex(ConnectionError,"连接关闭"):c.session(sock,0)
                    self.assertIs(c.sock,sock)
                    request=sock.sendall.call_args_list[1].args[0]
                    self.assertEqual(b"/d4/" in request,c.trace)
                    self.assertEqual(b"/d2/" in request,not c.trace)
            pool.publish("96","s2",{})
            self.assertEqual(pool.business["96"].sock.sendall.call_count,3)
            self.assertEqual(pool.capture["96"].sock.sendall.call_count,2)

    def test_optional_topic(self):
        app=Mock(devices=[dict(sn="A"),dict(sn="B")])
        mqtt=mqtt_client.MQTT(app,trace=True)
        frame=mqtt_client.packet
        sock=Mock()
        sock.recv.side_effect=[frame(32,b"\0\0"),frame(144,b"\0\1\x80\0"),b""]
        with self.assertRaises(ConnectionError):mqtt.session(sock,0)
        self.assertIs(mqtt.sock,sock)
        self.assertEqual(mqtt.trace_denied,{"A"})
        app.post.reset_mock()
        mqtt.receive(sock,0x31,b"\0\5/d4/A{}")
        app.post.assert_not_called()
        mqtt.receive(sock,0x30,b"\0\5/d4/B{}")
        app.post.assert_called_once_with(0,app.message,"/d4/B",{},"{}")

    def test_controls_routing_export(self):
        App=self.m["App"]
        start = patch("core.mqtt_client.MQTT.start")
        start.start()
        self.addCleanup(start.stop)
        App.load=lambda _:[dict(sn=sn,name="测试"+sn,online=False) for sn in ("A","B")]
        App.save=Mock()
        App.load_ota_profile=lambda _:dict(profiles=[])
        root=tk.Tk();root.withdraw();self.addCleanup(root.destroy)
        a=App(root)
        a.mqtt.publish=Mock()
        for link in a.mqtt.links:link.sock=Mock()
        a.show_gateway(a.devices[0]);a.open_trace()
        win=a.trace_windows["A"];win.withdraw()
        mid=int(next(iter(a.pending)))
        fields={k:{"v":v} for k,v in zip(TRACE_KEYS,("0","u2","15"))}
        a.message("/d2/A",dict(t="callack",d={"A":dict(fields,mid=mid)}),"")
        win.after_cancel(win.timer);win.refresh()
        self.assertEqual(win.minutes.get(),"15")
        a.show_gateway(a.devices[1])
        win.minutes.set("61");win.control(True)
        self.assertFalse(a.pending)
        win.minutes.set("8");win.control(True)
        args=a.mqtt.publish.call_args.args
        self.assertEqual(args[:2],("A","s2"))
        body=args[2]["d"]["A"]
        self.assertEqual(body["modbus_trace_port"],"u2")
        self.assertEqual(body["modbus_trace_minutes"],8)
        a.message("/d2/A",dict(t="setack",d={"A":dict(mid=body["mid"],r={"success":"all"})}),"")
        self.assertEqual(a.devices[0]["modbus_trace_enable"],"1")
        a.message("/d4/B",packet(),"")
        a.message("/d4/A",packet(kind="slave"),"")
        a.message("/d4/X",packet(),"")
        self.assertEqual(set(a.traces),{"A","B"})
        win.render()
        text=win.log.get("1.0","end")
        self.assertLess(text.index("RX"),text.index("TX"))
        self.assertIn("01 03 AB CD",text)
        win.pause()
        a.message("/d4/A",packet(2,status="timeout"),"")
        self.assertEqual(win.history.total,2)
        self.assertEqual(text,win.log.get("1.0","end"))
        win.pause();win.filters["errors"].set(True);win.render()
        self.assertIn("超时",win.log.get("1.0","end"))
        self.assertNotIn("正常",win.log.get("1.0","end"))
        win.filters["errors"].set(False);win.view_port.set("U2");win.render()
        self.assertNotIn("超时",win.log.get("1.0","end"))
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"capture.csv"
            with patch("ui.trace_window.filedialog.asksaveasfilename",return_value=str(path)):
                win.export(True)
                with path.open(encoding="utf-8-sig") as file:
                    rows=list(csv.DictReader(file))
                self.assertEqual([row["port"] for row in rows],["u2","u1"])
                win.export(False)
                self.assertIn("01 03 AB CD",path.read_text(encoding="utf-8-sig"))
        win.control(False)
        mid=int(next(iter(a.pending)))
        self.assertEqual(a.mqtt.publish.call_args.args[2]["d"]["A"]["modbus_trace_enable"],0)
        a.message("/d2/A",dict(t="setack",d={"A":dict(mid=mid,r={"not_found":["modbus_trace_enable"]})}),"")
        self.assertNotIn(str(mid),a.pending)
        self.assertIn("失败",win.note["text"])
        a.message("/d2/A",dict(t="change",d={"A":{"modbus_trace_enable":{"v":"0"}}}),"")
        self.assertEqual(a.devices[0]["modbus_trace_enable"],"0")
        a.forget_gateway("A")
        self.assertNotIn("A",a.trace_windows)
        self.assertNotIn("A",a.traces)
