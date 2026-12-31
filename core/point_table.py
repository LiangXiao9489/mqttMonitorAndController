"""点表校验、按运行型号组合点位及读写权限判断。"""

import os
import re
from decimal import Decimal

from .storage import read_json
from .utils import normalize_value

MQTT_DEVICE_ID = "1"  # 单设备模式的逻辑编号，与两侧 Modbus 地址无关
# 点表 2 的北向温度与源点共用缓存，仅在仪表盘和点位计数中隐藏。
PT2_HIDDEN_TAGS = {
    "cool_set_temp_up",
    "heat_set_temp_up",
    "ambient_temp_up",
    "outlet_temp_up",
    "return_temp_up",
}


def display_point_value(value):
    """只整理仪表盘读数，保留原始精度和写入框内容。"""
    text = str(value)
    if not re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,6})?", text):
        return text
    number = Decimal(text)
    if not number:
        return "0"
    if "." not in text and "e" not in text.lower():
        return text
    # 极端指数保留科学计数法，避免展开大量零。
    if not -6 <= number.adjusted() <= 15:
        return text
    plain = format(number, "f")
    return plain.rstrip("0").rstrip(".") if "." in plain else plain


def gmc_reading(tag, text, unit, quality):
    """11 号表上报的是平台状态字和整数℃，写入框仍使用原始数值。"""
    if text in ("—", "", "None"):
        return "—"
    if str(quality) == "0":
        return "数据无效"
    if unit == "℃" and text == "-9999":
        return "探头故障 (-9999)"
    if tag == "unit_state" and re.fullmatch(r"[0-9]{1,5}", text):
        word = int(text)
        flags = [name for mask, name in ((1, "待机"), (4, "运行"), (512, "故障")) if word & mask]
        state = "、".join(flags) or ("无有效状态" if not word else "未知状态")
        return f"{state} ({text})"
    if tag == "run_mode":
        return {"0": "无数据 (0)", "1": "制热 (1)", "2": "制冷 (2)"}.get(text, text)
    if tag == "water_flow_switch":
        return {"0": "断开 (0)", "1": "闭合 (1)"}.get(text, text)
    return f"{text} {unit}" if unit else text


class PointCatalog:
    """每个应用实例拥有独立的点表和加载错误列表。"""

    def __init__(self, directory):
        self.tables = {}
        self.metadata = {}
        self.errors = []
        seen = {}
        try:
            files = sorted(n for n in os.listdir(directory) if n.lower().endswith(".json"))
        except OSError as exc:
            files = []
            self.errors.append(str(exc))
        for filename in files:
            try:
                data = read_json(os.path.join(directory, filename))
                if not isinstance(data, dict):
                    raise ValueError("点表必须是 JSON 对象")
                number = data.get("table_id")
                if type(number) is not int or number <= 0 or number == 9999:
                    raise ValueError("table_id 必须为正整数，9999 为保留编号")
                if number in seen:
                    self.tables.pop(number, None)
                    self.metadata.pop(number, None)
                    raise ValueError(f"与 {seen[number]} 编号重复，已停用点表 {number}")
                seen[number] = filename
                if not isinstance(data.get("name"), str) or not data["name"].strip():
                    raise ValueError("缺少设备名称 name")
                points = data.get("points")
                if not isinstance(points, list) or not points:
                    raise ValueError("points 必须为非空数组")
                rows, tags = [], set()
                for i, point in enumerate(points, 1):
                    if not isinstance(point, dict) or not all(
                        isinstance(point.get(k), str) and point[k].strip() for k in ("tag", "label")
                    ):
                        raise ValueError(f"第 {i} 个点位的 tag 或 label 无效")
                    tag = point["tag"]
                    if tag in tags or tag != tag.strip() or point.get("rw") not in ("r", "w", "rw"):
                        raise ValueError(f"第 {i} 个点位 {tag} 重复、含首尾空格或权限无效")
                    tags.add(tag)
                    rows.append((tag, point["rw"], point["label"]))
                self.tables[number] = rows
                self.metadata[number] = data
            except (OSError, ValueError) as exc:
                self.errors.append(f"{filename}：{exc}")
        if not files:
            self.errors.append("point_tables 目录中没有点表文件")

    @staticmethod
    def device_table(d):
        if not d.get("online"):
            return None
        try:
            number = int(str(d.get("point_table_id", "")))
        except ValueError:
            return None
        return number if number > 0 and number != 9999 else None

    def vfd_numbers(self):
        return sorted(
            n for n, meta in self.metadata.items() if 2 <= n <= 99 and meta.get("kind") == "vfd"
        )

    def epm_numbers(self):
        return sorted(n for n in self.tables if 2 <= n <= 99 and self.metadata[n].get("kind") != "vfd")

    @staticmethod
    def active_vfd(d):
        # 旧固件只报告点表 1，等价于日业。新固件重启前仍按运行型号显示。
        try:
            return int(str(d.get("active_vfd_table_id", d.get("vfd_table_id", 7))))
        except ValueError:
            return -1

    @staticmethod
    def device_points(d):
        return d.get("attached", {}).get(MQTT_DEVICE_ID, {}).get("points", {})

    def point_rows(self, d, number):
        if number is None:
            return []
        if number in self.tables:
            rows = self.tables[number]
            if number == 1:
                active = self.active_vfd(d)
                base = [r for r in rows if r[0] not in ("freq_fb", "freq_sp")]
                if active < 0:
                    return []
                if active not in self.vfd_numbers():
                    return base
                drive = self.tables[active]
                if str(active) != str(d.get("vfd_table_id", active)):
                    drive = [(t, "r", label) for t, _, label in drive]
                return base + drive
            if number in self.vfd_numbers():
                # 老 EPM 若仍上报独立变频器，只供查看，不授予组合表的写权限。
                return [(t, "r", label) for t, _, label in rows]
            if number == 2:
                return [row for row in rows if row[0] not in PT2_HIDDEN_TAGS]
            return rows
        # 未安装的点表仅展示本次上线后收到的原始字段，权限只由本地点表授予。
        points = self.device_points(d)
        return [
            (tag, "r", tag)
            for tag, item in points.items()
            if tag != "mid" and isinstance(item, dict) and "v" in item
        ]

    def device_name(self, d, number):
        if number not in self.tables:
            return f"点表 {number}（只读）"
        name = self.metadata[number]["name"]
        title = name + " " + str(d.get("meter_index") or "—")
        if number == 1:
            title += " · " + self.table_caption(self.active_vfd(d))
        return title

    def table_caption(self, number):
        if number == 0:
            return "（0）仅本机 DI/DO"
        if number == -1:
            return "数据业务未启动"
        name = "未配置" if number == 9999 else self.metadata.get(number, {}).get("name", "未安装")
        return f"（{number}）{name}"

    @staticmethod
    def is_ehv(d):
        return str(d.get("point_table_id")) == "1" or d.get("model") == "SW1004V-10" or "mqtt_do_en" in d

    def validate_write(self, gateway, tag, value):
        """按当前运行点表重新核对权限，返回可以直接下发的值。"""
        number = self.device_table(gateway) if gateway else None
        if not any(key == tag and rw in ("rw", "w") for key, rw, _ in self.point_rows(gateway, number)):
            raise PermissionError("当前网关离线或点表未授权写入该点位。")
        value = normalize_value(value)
        if number == 11:
            if tag == "run_mode" and value not in ("1", "2"):
                raise ValueError("设定模式仅支持 1（制热）或 2（制冷）。")
            if tag in ("cool_set_temp", "heat_set_temp") and (
                not re.fullmatch(r"-?[0-9]{1,4}", value) or abs(int(value)) > 3276
            ):
                raise ValueError("请输入可换算为设备寄存器值的整数温度（℃）。")
            if tag in ("power_on_cmd", "power_off_cmd", "reset_cmd") and value not in ("0", "1"):
                raise ValueError("命令写 1 执行，写 0 无动作。")
        if number == 1:
            if normalize_value(gateway.get("mqtt_do_en", "")) == "0":
                raise PermissionError("当前循环泵已关闭 MQTT 写使能。")
            if tag == "onoff_cmd" and value not in ("0", "1"):
                raise ValueError("启停指令仅允许 0 或 1。")
            if tag == "freq_sp" and (not re.fullmatch("[0-9]{1,5}", value) or int(value) > 65535):
                raise ValueError("请输入 0～65535 的寄存器整数，单位为 0.01 Hz。")
        return value
