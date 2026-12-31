"""MQTT 报文收发、连接分组、重连及公司平台只读订阅。"""

import json
import os
import re
import socket
import struct
import threading
import time
from collections import deque

from .utils import LOG_LIMIT

BROKER = "broker.emqx.io"
PORT = 1883


def enc(n):
    b = b""
    while True:
        x = n % 128
        n //= 128
        b += bytes([x + (128 if n else 0)])
        if not n:
            return b


def packet(k, p=b""):
    return bytes([k]) + enc(len(p)) + p


class PacketReader:
    def __init__(self):
        self.buffer = bytearray()

    def read(self, s):
        buf = self.buffer
        received = False
        while True:
            length = 0
            for i in range(1, min(len(buf), 5)):
                length |= (buf[i] & 127) << (7 * (i - 1))
                if not buf[i] & 128:
                    end = i + 1 + length
                    if len(buf) >= end:
                        header, data = buf[0], bytes(buf[i + 1 : end])
                        del buf[:end]
                        return header, data
                    break
                if i == 4:
                    raise ConnectionError("MQTT 长度编码无效")
            if received:
                return None
            chunk = s.recv(16384)
            if not chunk:
                raise ConnectionError("连接关闭")
            buf.extend(chunk)
            # 保留半包，定期交还控制权给心跳和握手计时器。
            received = True


class MQTTGroup:
    """每条连接最多 96 个订阅，抓包和业务各用独立的连接。"""

    def __init__(self, app):
        self.app = app
        self.links = []
        self.business = {}
        self.capture = {}

    def start(self):
        sns = tuple(dict.fromkeys(d["sn"] for d in self.app.devices))
        for trace, size, index in ((False, 32, self.business), (True, 96, self.capture)):
            for offset in range(0, len(sns) or (0 if trace else 1), size):
                group = sns[offset : offset + size]
                link = MQTT(self.app, group, trace)
                self.links.append(link)
                index.update(dict.fromkeys(group, link))
                link.start()

    def reconnect_subscribe(self):
        for link in self.links:
            link.close()
        self.links.clear()
        self.business.clear()
        self.capture.clear()
        self.start()

    def publish(self, sn, prefix, obj):
        link = self.business.get(sn)
        if not link:
            raise RuntimeError("网关不在当前订阅名单中")
        link.publish(sn, prefix, obj)


class MQTT:
    endpoint = (BROKER, PORT)
    iot = False

    def __init__(self, app, sns=None, trace=False):
        self.sns = tuple(d["sn"] for d in app.devices) if sns is None else sns
        self.trace = trace
        self.channel = "抓包订阅" if trace else "broker"
        self.app = app
        self.sock = None
        self.stop = False
        self.lock = threading.Lock()
        self.generation = 0
        self.trace_denied = set()

    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        while not self.stop:
            generation = self.generation
            try:
                with socket.create_connection(self.endpoint, 10) as s:
                    s.settimeout(1)
                    try:
                        self.session(s, generation)
                    finally:
                        with self.lock:
                            self.sock = None
            except Exception as exc:
                if self.stop:
                    return
                self.app.event(self.channel, "连接失败，5 秒后重试: " + str(exc))
                time.sleep(5)

    def session(self, s, generation):
        cid = ("specialMQTTX_" + os.urandom(8).hex()).encode()
        body = struct.pack("!H4sBBH", 4, b"MQTT", 4, 2, 60) + struct.pack("!H", len(cid)) + cid
        if self.iot:
            body = struct.pack("!H4sBBH", 4, b"MQTT", 4, 0xC2, 60)
            for field in (cid, self.username.encode(), self.password.encode()):
                body += struct.pack("!H", len(field)) + field
        s.sendall(packet(0x10, body))
        reader = PacketReader()
        expected = 0x20
        deadline = time.monotonic() + 10
        ping_due = None
        next_ping = None
        while not self.stop:
            if generation != self.generation:
                raise ConnectionError("设备名单已更新")
            now = time.monotonic()
            if expected and now >= deadline:
                raise ConnectionError("连接或订阅确认超时")
            if ping_due is not None and now >= ping_due:
                raise ConnectionError("心跳应答超时")
            if not expected and ping_due is None and now >= next_ping:
                with self.lock:
                    s.sendall(packet(0xC0))
                ping_due = now + 15
            try:
                frame = reader.read(s)
            except socket.timeout:
                continue
            if frame is None:
                continue
            k, d = frame
            if k >> 4 == 3 and expected != 0x20:
                self.receive(s, k, d)
                continue
            if k == 0xD0 and not d:
                if ping_due is not None:
                    ping_due = None
                    next_ping = time.monotonic() + 30
                continue
            if not expected:
                continue
            if k != expected:
                raise ConnectionError("MQTT 握手应答异常")
            if expected == 0x20:
                if len(d) != 2 or d[1] != 0:
                    raise ConnectionError("Broker 拒绝连接")
                prefixes = ("d4",) if self.trace else ("d", "d2", "d3")
                topics = (
                    [self.topic.encode()]
                    if self.iot
                    else [f"/{p}/{sn}".encode() for sn in self.sns for p in prefixes]
                )
                if topics:
                    body = b"\x00\x01" + b"".join(
                        struct.pack("!H", len(t)) + t + b"\x01" for t in topics
                    )
                    s.sendall(packet(0x82, body))
                    expected = 0x90
                    deadline = time.monotonic() + 10
                    continue
            else:
                if (
                    d[:2] != b"\x00\x01"
                    or len(d) != 2 + len(topics)
                    or any(
                        v > 1 and not (topics[i].startswith((b"/d3/", b"/d4/")) and v == 128)
                        for i, v in enumerate(d[2:])
                    )
                ):
                    failed = [t.decode() for t, v in zip(topics, d[2:]) if v > 1]
                    raise ConnectionError(
                        f"订阅失败，应答 {len(d)-2}/{len(topics)}，拒绝 {len(failed)} 个 {failed[:2]}"
                    )
                denied = d[2:].count(128)
                self.app.event(self.channel, f"已订阅 {len(topics)-denied} 个 Topic")
                refused = [t.decode() for t, v in zip(topics, d[2:]) if v == 128]
                self.trace_denied = {t[4:] for t in refused if t.startswith("/d4/")}
                for topic in refused:
                    self.app.event(self.channel, topic + " 订阅被拒绝，请检查 Topic 权限或订阅数量限制")
            with self.lock:
                if generation != self.generation:
                    raise ConnectionError("设备名单已更新")
                self.sock = s
            expected = None
            next_ping = time.monotonic() + 30
            self.app.event(self.channel, f"已连接 {self.endpoint[0]}:{self.endpoint[1]}")
            if topics and not self.trace and not self.iot:
                self.app.post(
                    500, lambda: self.app.query_all_gateways(self.sns) if self.sock is s else None
                )

    def receive(self, s, k, d):
        qos = (k >> 1) & 3
        n = int.from_bytes(d[:2], "big")
        pos = 2 + n
        if not n or qos > 1 or len(d) < pos + 2 * qos:
            raise ConnectionError("MQTT 发布报文异常")
        topic = d[2:pos].decode()
        if qos:
            with self.lock:
                s.sendall(packet(0x40, d[pos : pos + 2]))
            pos += 2
        raw = d[pos:].decode(errors="replace")
        if self.iot:
            if topic == self.topic:
                self.app.iot_data(topic, raw)
            return
        if topic.startswith("/d4/") and k & 1:
            return  # 不回放保留的抓包消息
        if topic.startswith("/d3/") and not raw:
            return  # 清除保留消息
        try:
            obj = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            self.app.event(topic, "JSON 解析失败: " + str(exc))
            return
        if topic.startswith("/d3/"):
            self.app.post(0, self.app.heartbeat, topic[4:], obj, bool(k & 1))
        else:
            self.app.post(0, self.app.message, topic, obj, raw)

    def close(self):
        self.stop = True
        with self.lock:
            self.generation += 1
            if self.sock:
                try:
                    self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.sock = None

    def publish(self, sn, prefix, obj):
        t = f"/{prefix}/{sn}"
        topic = t.encode()
        raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
        with self.lock:
            if not self.sock:
                raise RuntimeError("MQTT 尚未连接")
            try:
                self.sock.sendall(packet(0x30, struct.pack("!H", len(topic)) + topic + raw))
            except OSError:
                try:
                    self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                self.sock = None
                raise
        self.app.event(t, raw.decode())


def iot_topic(device):
    project = device.get("project_id")
    if (
        device.get("online")
        and isinstance(project, str)
        and project != "needSetProjectId"
        and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", project)
    ):
        return "/d/" + project


class IotSubscription(MQTT):
    """单项目只读连接，独立队列避免 B 消息进入 A 的状态和应答处理。"""

    endpoint = ("114.251.165.201", 39116)
    iot = True
    username = "mqtt"

    def __init__(self, topic, password):
        super().__init__(self, ())
        self.topic = topic
        self.password = password
        self.inbox = deque(maxlen=LOG_LIMIT)
        self.status = "正在连接公司服务器…"

    def event(self, channel, text):
        self.status = "已订阅 · " + text if text.startswith("已连接") else text

    def iot_data(self, topic, raw):
        self.inbox.append((time.strftime("%H:%M:%S"), topic, raw))

    def publish(self, *args, **kwargs):
        raise RuntimeError("IOT 消息流只读")
