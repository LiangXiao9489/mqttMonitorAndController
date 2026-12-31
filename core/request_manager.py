import os

from core.point_table import MQTT_DEVICE_ID

MAX_MID = 99_999_999
STARTUP_MID = "123456789"
EXPECTED_REPLIES = {
    "call": ("callack",),
    "set": ("setack",),
    "ota": ("otaDownloadAck", "otaVerifyAck"),
}
REPLY_TYPES = tuple(ack for replies in EXPECTED_REPLIES.values() for ack in replies)


class RequestManager:
    """在同一事件循环内跟踪 MQTT 请求。scheduler 提供 after 和 after_cancel。"""

    def __init__(self, scheduler, on_timeout):
        self.scheduler = scheduler
        self.on_timeout = on_timeout
        self.pending = {}
        self.mid_counter = int.from_bytes(os.urandom(4), "big") % MAX_MID

    def end_request(self, mid):
        request = self.pending.pop(mid, None)
        if request:
            self.scheduler.after_cancel(request["timer"])
        return request

    def expire(self, mid):
        """定时器已触发，只取出仍在等待的请求。"""
        return self.pending.pop(mid, None)

    def _next_mid(self):
        # 保留八位以内的数字，避开固件主动上报编号。
        while True:
            self.mid_counter = self.mid_counter % MAX_MID + 1
            mid = str(self.mid_counter)
            if mid not in self.pending:
                return mid

    def _prepare_read(self, sn, channel, kind):
        # 诊断、抓包及错误回查独立等待。自动查询不抢占用户发起的读取。
        if kind in ("error_read", "trace_read", "diagnostic"):
            return True
        for old, req in list(self.pending.items()):
            if req["sn"] != sn or req["channel"] != channel:
                continue
            if kind == "startup" and req["kind"] == "gateway_read":
                return False
            if kind == "auto_device_read" and req["kind"] in ("device_read", "auto_device_read"):
                return False
            if req["kind"] in ("startup", "gateway_read", "device_read", "auto_device_read"):
                self.end_request(old)
        return True

    def send(self, publish, sn, prefix, command, values, kind, label):
        """发送并返回数字 MID。自动查询遇到同一网关的手动读取时返回 None。"""
        mid = self._next_mid()
        channel = "d2" if prefix == "s2" else "d"
        key = sn if prefix == "s2" else MQTT_DEVICE_ID
        expected = EXPECTED_REPLIES[command]
        if command == "call" and not self._prepare_read(sn, channel, kind):
            return None
        delay = 20000 if command == "ota" else 10000
        timer = self.scheduler.after(delay, self.on_timeout, mid)
        self.pending[mid] = dict(
            sn=sn, channel=channel, expected=expected, kind=kind, label=label, timer=timer
        )
        if kind == "trace_set":
            self.pending[mid]["values"] = dict(values)
        try:
            publish(sn, prefix, {"t": command, "d": {key: dict(values, mid=int(mid))}})
        except Exception:
            self.end_request(mid)
            raise
        return int(mid)

    def match_reply(self, sn, channel, ack, body):
        """返回 (是否允许处理, 匹配的请求)。主动上报没有对应请求。"""
        if ack not in REPLY_TYPES:
            return True, None
        mid = str(body.get("mid"))
        # 固件启动时主动发送全量 callack，不能用它确认手动查询。
        if ack == "callack" and channel == "d2" and mid == STARTUP_MID:
            return True, None
        req = self.pending.get(mid)
        if not req or req["sn"] != sn or req["channel"] != channel or ack not in req["expected"]:
            return False, None
        if ack != "callack":
            result = body.get("r")
            if not isinstance(result, dict) or (
                "fail" not in result and "not_found" not in result and result.get("success") != "all"
            ):
                return False, None
        # OTA 需等下载与校验都成功或任一阶段失败后由升级窗口结束请求。
        if req["kind"] != "ota":
            self.end_request(mid)
        return True, req
