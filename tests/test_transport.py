import runpy
import socket
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from core.mqtt_client import MQTT, IotSubscription, PacketReader, packet

conn=packet(32,b"\0\0")
sub=packet(144,b"\0\1\1\1\1")

class Transport(unittest.TestCase):
    def setUp(self):
        self.app=Mock(devices=[dict(sn="A")])
        self.client=MQTT(self.app)
        self.sock=Mock()

    def test_iot_subscribe_only(self):
        link=IotSubscription("/d/test","example")
        data=b'{"d":{"ABC":{}}}'
        frames=iter([conn,packet(144,b"\0\1\1"),
                     packet(50,b"\0\7/d/test\0\5"+data),packet(48,b"\0\6/d/bad"+data)])
        def read(size):
            try:return next(frames)
            except StopIteration:
                link.stop=True
                raise socket.timeout()
        self.sock.recv.side_effect=read
        link.session(self.sock,0)
        tx=[call.args[0] for call in self.sock.sendall.call_args_list]
        self.assertIn(b"\x00\x04mqtt\x00\x07example",tx[0])
        self.assertEqual(tx[1],packet(130,b"\0\1\0\7/d/test\1"))
        self.assertEqual(tx[2:], [packet(64,b"\0\5")])
        self.assertEqual(len(link.inbox),1)
        self.assertEqual(link.inbox[0][1:],("/d/test",data.decode()))
        with self.assertRaises(RuntimeError):link.publish()

    def test_heartbeat(self):
        App=runpy.run_path(str(Path(__file__).resolve().parents[1]/"special_mqttx.pyw"))["App"]
        app=App.__new__(App)
        device=dict(sn="A",online=False)
        app.devices=[device]
        app.root=Mock()
        app.seen_timer=None
        app.refresh=Mock()
        app.refresh_live_view=Mock()
        app.gateway_messages={}
        app.gateway_keys=()
        app.save=Mock()
        app.post=lambda delay,fn,*args:fn(*args)
        self.client.app=app
        frame=b'\0\5/d3/A\0\7{"ts":"1700000000"}'
        with patch("time.time",return_value=1700000010):
            self.client.receive(self.sock,0x33,frame)
            self.sock.sendall.assert_called_with(packet(64,b"\0\7"))
            self.assertFalse(device["online"])
            self.assertEqual(device["last_seen"],1700000000)
            app.root.after.call_args.args[1]()
            app.save.assert_called_once_with(app.devices)
            for ts in ("1699999000","bad",1800000000,None):
                app.heartbeat("A",{"ts":ts},True)
            self.assertEqual(device["last_seen"],1700000000)
            self.client.receive(self.sock,0x32,frame)
            self.assertTrue(device["online"])
        with patch("time.time",return_value=1700000181):
            app.check_online()
            self.assertFalse(device["online"])
            self.client.receive(self.sock,0x32,frame)
            self.assertFalse(device["online"])

    def test_fragment(self):
        reader=PacketReader()
        data=b"x"*400
        frame=packet(48,data)
        self.sock.recv.side_effect=[frame[:2],socket.timeout(),frame[2:20],frame[20:]+packet(208)]
        self.assertIsNone(reader.read(self.sock))
        with self.assertRaises(socket.timeout):reader.read(self.sock)
        self.assertIsNone(reader.read(self.sock))
        self.assertEqual(reader.read(self.sock),(48,data))
        self.assertEqual(reader.read(self.sock),(208,b""))

    def test_session(self):
        now=[0]
        payload=packet(50,b'\0\4/d/A\0\5{"t":"real"}')
        def read(size):
            now[0]+=1
            if now[0]==1:return conn
            if now[0]==2:return sub+payload
            if now[0]==33:return packet(208)
            raise socket.timeout()
        self.sock.recv.side_effect=read
        with patch("time.monotonic",side_effect=lambda:now[0]):
            with self.assertRaisesRegex(ConnectionError,"心跳应答超时"):
                self.client.session(self.sock,0)
        frames=[x.args[0] for x in self.sock.sendall.call_args_list]
        self.assertIn(b"/d3/A",frames[1])
        self.assertNotIn(b"/d4/A",frames[1])
        self.assertEqual(frames.count(packet(192)),2)
        self.assertIn(packet(64,b"\0\5"),frames)
        self.app.post.assert_any_call(0,self.app.message,"/d/A",{"t":"real"},'{"t":"real"}')
        self.assertEqual(self.app.post.call_count,2)

    def test_reject(self):
        self.sock.recv.side_effect=[conn,packet(144,b"\0\1\1\x80\1")]
        with self.assertRaisesRegex(ConnectionError,"订阅失败"):
            self.client.session(self.sock,0)
        self.app.post.assert_not_called()
        with self.assertRaises(RuntimeError):self.client.publish("A","s2",{})

    def test_reconnect(self):
        self.sock.recv.side_effect=[conn+sub,b"",conn+sub,b""]
        self.sock.__enter__=Mock(return_value=self.sock)
        self.sock.__exit__=Mock(return_value=False)
        def retry(seconds):
            self.assertIsNone(self.client.sock)
            if self.sock.__enter__.call_count==2:self.client.stop=True
        with patch("socket.create_connection",return_value=self.sock),patch("time.sleep",side_effect=retry):
            self.client.run()
        self.assertEqual([x.args[0][0] for x in self.sock.sendall.call_args_list],[16,130,16,130])
        for call in self.app.post.call_args_list:call.args[1]()
        self.app.query_all_gateways.assert_not_called()
