import os
import queue
import time
import tkinter as tk
from collections import deque
from tkinter import messagebox, simpledialog, ttk

from core import storage
from core.device_reads import DeviceReadQueue
from core.mqtt_client import IotSubscription, MQTTGroup, iot_topic
from core.point_table import MQTT_DEVICE_ID, PointCatalog
from core.request_manager import RequestManager
from core.utils import LOG_LIMIT, project_name
from ui.device_panel import DevicePanelMixin
from ui.diagnostic_window import DiagnosticWindow
from ui.gateway_config import GatewayConfigMixin
from ui.iot_window import IotWindow
from ui.ota_window import OtaMixin
from ui.project_manager import ProjectManagerMixin
from ui.project_overview import ProjectOverview
from ui.trace_window import TraceHistory, TraceWindow

RAW_PANEL_WIDTH = 384


class MainWindow(ProjectManagerMixin, GatewayConfigMixin, DevicePanelMixin, OtaMixin):
    """管理主窗口、当前选择及消息分发，应用入口提供本地文件路径。"""

    dialogs = messagebox

    def __init__(self, root):
        self.root = root
        root.title("MQTTX Control Room")
        root.geometry("1641x1100")
        root.minsize(980, 650)
        self.current_project = None
        self.projects = []
        self.seen_timer = None
        self.devices = self.load()
        self.ota_profile = self.load_ota_profile()
        self.selected = 0
        self.selected_sn = None
        self.selected_dev = None
        self.vars = {}
        self.catalog = PointCatalog(os.path.join(self.base_dir, "point_tables"))
        if self.catalog.errors:
            self.dialogs.showwarning("点表加载异常", "\n".join(self.catalog.errors), parent=self.root)
        self.style = ttk.Style()
        self.style.theme_use("clam")
        self.style.configure(
            "Treeview",
            rowheight=34,
            background="#102238",
            foreground="#e9f2fb",
            fieldbackground="#102238",
        )
        self.style.configure("TButton", padding=8)
        self.ui_queue = queue.Queue()
        self.traces = {}
        self.trace_windows = {}
        self.iot_windows = {}
        self.iot_secret = None
        self.diagnostics = {}
        self.point_widgets = {}
        self.point_layout = None
        self.ota_window = None
        self.ota_entries = {}
        self.ota_mid = None
        self.ota_download_ok = False
        self.ota_verify_ok = False
        self.root.after(20, self.drain_ui)
        self.requests = RequestManager(root, self.request_timeout)
        self.device_reads = DeviceReadQueue(root, self.start_device_read)
        self.build()
        self.root.protocol("WM_DELETE_WINDOW", self.close_main)
        self.mqtt = MQTTGroup(self)
        self.mqtt.start()
        self.root.after(5000, self.check_online)

    def check_online(self):
        now = time.time()
        for d in self.devices:
            try:
                interval = float(d.get("upload_interval_min") or 5)
            except (TypeError, ValueError):
                interval = 5
            if not 1 <= interval <= 60:
                interval = 5
            timeout = 180 if d.get("live_heartbeat") else max(90, interval * 120 + 30)
            if d.get("online") and d.get("last_seen") and now - d["last_seen"] > timeout:
                d["online"] = False
                for tag in self.gateway_keys:
                    d.pop(tag, None)
                d.pop("attached", None)
                self.gateway_messages.pop(d["sn"], None)
                self.refresh_live_view(d["sn"])
        self.root.after(5000, self.check_online)

    def build(self):
        self.root.configure(bg="#07111f")
        top = tk.Frame(self.root, bg="#07111f")
        top.pack(fill="x", padx=24, pady=20)
        tk.Label(
            top, text="MQTTX CONTROL ROOM", fg="#54d6ff", bg="#07111f", font=("Segoe UI", 11, "bold")
        ).pack(anchor="w")
        tk.Label(
            top, text="实时设备监控", fg="#e7f0fb", bg="#07111f", font=("Segoe UI", 25, "bold")
        ).pack(anchor="w")
        self.status = tk.Label(
            top, text="● 正在连接 MQTT 服务器", fg="#ffc857", bg="#07111f", font=("Segoe UI", 11)
        )
        self.status.pack(anchor="e")
        body = tk.Frame(self.root, bg="#07111f")
        body.pack(fill="both", expand=True, padx=24, pady=(0, 24))
        panel_style = dict(bg="#0d1b2d", highlightbackground="#1d3853", highlightthickness=1)
        self.build_project_list(body, panel_style)
        self.split = tk.PanedWindow(
            body,
            orient="horizontal",
            bg=body["bg"],
            bd=0,
            sashwidth=16,
            sashpad=0,
            sashrelief="flat",
            showhandle=False,
            opaqueresize=True,
        )
        self.split.pack(side="left", fill="both", expand=True)
        right = tk.Frame(self.split, **panel_style, padx=8, pady=10)
        raw_panel = tk.Frame(self.split, **panel_style, width=RAW_PANEL_WIDTH)
        self.split.add(right, stretch="always")
        self.split.add(raw_panel, stretch="never", width=RAW_PANEL_WIDTH)
        self.split.bind("<Configure>", self.resize_raw_panel)
        self.root.after(200, self.resize_raw_panel)
        self._build_navigation(right, panel_style)
        self.build_gateway_panel(right, panel_style)
        self.build_device_panel(right, panel_style)
        self.points_canvas.bind_all("<MouseWheel>", self._scroll_details)
        self._build_raw_panel(raw_panel, panel_style)
        self.overview = ProjectOverview(body, self)
        self.refresh()
        if self.projects:
            self.show_project(self.projects[0])

    def _build_navigation(self, right, panel_style):
        self.nav = tk.Frame(right, bg=panel_style["bg"])
        self.back_button = tk.Button(
            self.nav,
            text="← 返回项目总览",
            command=self.back_to_project,
            bg="#264660",
            fg="#e7f0fb",
            relief="flat",
            padx=10,
            pady=5,
        )
        self.back_button.pack(side="left")
        self.device_button = tk.Button(
            self.nav,
            command=self.toggle_device,
            bg="#155777",
            fg="#e4f7ff",
            relief="flat",
            padx=10,
            pady=5,
        )
        self.device_button.pack(side="right")
        self.diagnostic_button = tk.Button(
            self.nav,
            text="一键故障诊断",
            command=self.open_diagnostic,
            bg="#167765",
            fg="white",
            relief="flat",
            padx=12,
            pady=5,
        )
        self.diagnostic_button.pack()
        self.title = tk.Label(
            right, text="请先添加项目", fg="#e7f0fb", bg=panel_style["bg"], font=("Segoe UI", 18, "bold")
        )
        self.title.pack(anchor="w")
        self.meta = tk.Label(right, text="", fg="#89a0b8", bg=panel_style["bg"])
        self.meta.pack(anchor="w", pady=(4, 16))

    def _scroll_details(self, event):
        canvas = self.info_canvas if self.info.winfo_manager() else self.points_canvas
        if str(event.widget).startswith(str(canvas)) and canvas.yview() != (0.0, 1.0):
            canvas.yview_scroll(int(-event.delta / 120), "units")

    def _build_raw_panel(self, raw_panel, panel_style):
        raw_header = tk.Frame(raw_panel, bg=panel_style["bg"])
        raw_header.pack(fill="x", padx=16, pady=(10, 4))
        self.raw_title = tk.Label(
            raw_header,
            text="原始消息流",
            fg="#e7f0fb",
            bg=panel_style["bg"],
            font=("Segoe UI", 14, "bold"),
        )
        self.raw_title.pack(side="left")
        tk.Button(
            raw_header,
            text="清屏",
            command=self.clear_log,
            bg="#26384b",
            fg="#e7f0fb",
            relief="flat",
            padx=8,
            pady=3,
        ).pack(side="right")
        self.log = tk.Text(
            raw_panel,
            bg="#102238",
            padx=6,
            pady=6,
            fg="#9eb8cf",
            insertbackground="white",
            height=10,
            relief="flat",
            font=("Consolas", 10),
        )
        self.log.pack(fill="both", expand=True, padx=10, pady=(4, 10))
        self.log_lines = deque()
        self.log.configure(state="disabled")

    def resize_raw_panel(self, event=None):
        width = self.split.winfo_width()
        if width > 300:
            self.root.after_idle(self.set_raw_sash)

    def set_raw_sash(self):
        try:
            width = self.split.winfo_width()
            self.split.sash_place(0, max(540, width - RAW_PANEL_WIDTH - int(self.split["sashwidth"])), 0)
        except tk.TclError:
            pass

    def post(self, delay, callback, *args):
        self.ui_queue.put((delay, callback, args))

    def drain_ui(self):
        try:
            for _ in range(64):
                try:
                    delay, callback, args = self.ui_queue.get_nowait()
                except queue.Empty:
                    break
                if delay:
                    self.root.after(delay, callback, *args)
                else:
                    callback(*args)
        finally:
            self.root.after(20 if self.ui_queue.empty() else 1, self.drain_ui)

    def event(self, a, b):
        self.post(0, self.logline, a, b)

    @staticmethod
    def update_label(widget, text, fg=None):
        if str(widget["text"]) != text:
            widget.configure(text=text)
        if fg and widget["fg"] != fg:
            widget.configure(fg=fg)

    def logline(self, a, b):
        record = time.strftime("%H:%M:%S") + "  " + a + "  " + b + "\n"
        self.log.configure(state="normal")
        if self.log_lines:
            self.log.insert("end", "\n" + "─" * max(20, int(self.log.winfo_width() / 8)) + "\n")
        self.log.insert("end", record)
        self.log_lines.append(record.count("\n"))
        if len(self.log_lines) > LOG_LIMIT:
            # 删除整条消息及后面的两行分隔符，保留多行 JSON 的完整性。
            self.log.delete("1.0", f"{self.log_lines.popleft()+3}.0")
        self.log.configure(state="disabled")
        # 总览中隐藏的日志框可能只有 1 像素宽。see 会逐字符计算长报文折行。
        self.log.yview_moveto(1.0)
        if a == "broker":
            if "已连接" in b:
                self.status.configure(text="● 已连接 MQTT 服务器", fg="#4fe0a2")
            elif "连接失败" in b or "正在重新订阅" in b:
                self.status.configure(text="● 正在连接 MQTT 服务器", fg="#ffc857")

    def clear_log(self):
        self.log.configure(state="normal")
        self.log.delete("1.0", "end")
        self.log.configure(state="disabled")
        self.log_lines.clear()

    def back_to_project(self):
        if self.current_project:
            self.show_project(self.current_project)

    def show_project(self, name):
        self.selected_sn = self.selected_dev = None
        for widget in (
            self.nav,
            self.info,
            self.points_title,
            self.points_area,
            self.control_bar,
            self.gateway_toolbar,
        ):
            widget.pack_forget()
        self.gateway_status.configure(text="")
        if name is None:
            self.current_project = None
            self.overview.hide()
            self.overview.last_project = None
            self.overview.rows.clear()
            self.overview.render()
            self.title.configure(text="请先添加项目")
            self.meta.configure(text="通过左侧的「添加项目」创建项目，再添加网关。")
            return
        self.focus_project(name)
        self.overview.show(name)

    def show_gateway(self, device):
        index = next((i for i, d in enumerate(self.devices) if d is device), None)
        if index is None:
            return
        self.focus_project(project_name(device))
        self.overview.hide()
        self.selected = index
        self.selected_sn = device["sn"]
        self.selected_dev = None
        self.nav.pack(before=self.title, fill="x", pady=(0, 8))
        self.render_detail()

    def toggle_device(self):
        if self.selected_sn is None:
            return
        self.selected_dev = None if self.selected_dev else MQTT_DEVICE_ID
        self.render_detail()

    def render_detail(self):
        d = self.devices[self.selected]
        text, color = self.gateway_messages.get(self.selected_sn, ("尚未读取网关参数", "#89a0b8"))
        self.update_label(self.gateway_status, text, color)
        number = self.catalog.device_table(d)
        if number is None:
            self.selected_dev = None
        if self.selected_dev is None:
            self.show_gateway_details(d, number)
            self.render_points({}, None, d["sn"])
        else:
            self.show_device_details(d, number)

    def open_diagnostic(self):
        if self.selected_sn is None:
            return
        d = self.devices[self.selected]
        sn = d["sn"]
        win = self.diagnostics.get(sn)
        if win and win.device is not d:
            win.destroy()
            win = None
        if win:
            win.deiconify()
            win.lift()
            return
        win = DiagnosticWindow(self, (d, sn))
        self.diagnostics[sn] = win
        win.start()

    @staticmethod
    def create_iot_subscription(topic, password):
        return IotSubscription(topic, password)

    def iot_credentials(self):
        return self.iot_secret or storage.iot_password(self.iot_credential)

    def open_iot(self):
        target = self.current_target()
        if not target or not iot_topic(target[0]):
            return
        d, sn = target
        if sn in self.iot_windows:
            win = self.iot_windows[sn]
            win.deiconify()
            win.lift()
            return
        if not self.iot_secret:
            self.iot_secret = self.iot_credentials() or simpledialog.askstring(
                "公司服务器", "请输入公司 MQTT 密码（仅本次运行使用）", show="*", parent=self.root
            )
        if not self.iot_secret or not self.valid_target(target) or not iot_topic(d):
            return
        self.iot_windows[sn] = IotWindow(self, d, self.iot_secret)

    def open_trace(self):
        target = self.current_target()
        if not target:
            return
        d, sn = target
        if sn in self.trace_windows:
            win = self.trace_windows[sn]
            win.deiconify()
            win.lift()
            return
        self.trace_windows[sn] = TraceWindow(self, target, self.traces.setdefault(sn, TraceHistory()))
        self.trace_windows[sn].query()

    def trace_notice(self, sn, text, error=False):
        if sn in self.trace_windows:
            self.trace_windows[sn].notice(text, error)

    def current_target(self):
        if self.selected_dev is None and self.selected_sn is not None:
            d = self.devices[self.selected]
            if d["sn"] == self.selected_sn:
                return d, d["sn"]

    def valid_target(self, target):
        gateway, sn = target
        if gateway.get("sn") == sn and any(d is gateway for d in self.devices):
            return True
        self.dialogs.showwarning("操作已停止", f"网关 {sn} 已删除或更换 SN，请关闭窗口后重新选择。")
        return False

    def confirm_target(self, target, parent, action):
        if not self.valid_target(target):
            return False
        gateway, sn = target
        if self.selected_sn == sn:
            return True
        current = next((d for d in self.devices if d["sn"] == self.selected_sn), None)
        viewing = f"{current['name']}（SN {current['sn']}）" if current else "未选择网关"
        prompt = (
            f"主界面当前显示：{viewing}\n"
            f"此窗口绑定的网关：{gateway['name']}（SN {sn}）\n\n"
            f"确定继续对 {gateway['name']} 执行{action}吗？"
        )
        return self.dialogs.askokcancel(
            "操作目标与当前选择不一致", prompt, parent=parent, default="cancel", icon="warning"
        ) and self.valid_target(target)

    def flush_seen(self):
        self.seen_timer = None
        self.save(self.devices)

    def close_main(self):
        if self.ota_mid is not None:
            self.ota_window.lift()
            return self.dialogs.showwarning(
                "OTA 进行中", "请等待升级应答或超时后再退出。", parent=self.ota_window
            )
        if self.seen_timer is not None:
            self.root.after_cancel(self.seen_timer)
            self.flush_seen()
        self.root.destroy()

    @property
    def pending(self):
        return self.requests.pending

    def send_request(self, sn, prefix, command, values, kind, label):
        mid = self.requests.send(self.mqtt.publish, sn, prefix, command, values, kind, label)
        if kind == "device_read":
            self.device_reads.cancel_queued(sn)
        return mid

    def end_request(self, mid):
        return self.requests.end_request(mid)

    def request_timeout(self, mid):
        req = self.requests.expire(mid)
        if not req:
            return
        sn, kind = req["sn"], req["kind"]
        if kind == "diagnostic":
            if sn in self.diagnostics:
                self.diagnostics[sn].reply(mid, None)
            return
        if kind == "ota":
            if str(self.ota_mid) == mid:
                self.ota_finish(False, "OTA 超时：20 秒内未收到两阶段成功确认")
            return
        if kind == "startup":
            return
        text = f"{req['label']}超时（10 秒无应答）"
        if kind == "auto_device_read":
            self.event("timeout", sn + " " + text)
            return
        if kind in ("trace_set", "trace_read"):
            self.trace_notice(sn, text, True)
            self.event("timeout", sn + " " + text)
            return
        if kind in ("gateway_read", "gateway_write", "action"):
            self.set_gateway_status(sn, text, "#ff6b7a")
        self.event("timeout", sn + " " + text)
        if self.selected_sn == sn and kind != "error_read":
            self.dialogs.showwarning("操作超时", sn + " " + text)

    def heartbeat(self, sn, obj, retained):
        ts = obj.get("ts") if isinstance(obj, dict) else None
        if isinstance(ts, str) and len(ts) == 10 and ts.isascii() and ts.isdecimal():
            ts = int(ts)
        now = time.time()
        if type(ts) is not int or not 1600000000 <= ts <= now + 60:
            return
        d = next((x for x in self.devices if x["sn"] == sn), None)
        if d is None:
            return
        seen = min(ts, now)
        changed = seen > d.get("last_seen", 0)
        if changed:
            d["last_seen"] = seen
            if self.seen_timer is None:
                self.seen_timer = self.root.after(2000, self.flush_seen)
        # 重订阅时的快照只能补时间，不能据此开启在线操作。
        if retained or now - ts > 180:
            if changed:
                self.refresh(sn)
            return
        d["live_heartbeat"] = True
        if not d.get("online"):
            for key in (*self.gateway_keys, "attached"):
                d.pop(key, None)
            d["online"] = True
            self.refresh_live_view(sn)
        elif changed:
            self.refresh(sn)

    def message(self, topic, obj, raw):
        parts = topic.split("/")
        if len(parts) == 3 and parts[:2] == ["", "d4"]:
            sn = parts[2]
            if any(d["sn"] == sn for d in self.devices):
                history = self.traces.setdefault(sn, TraceHistory())
                history.receive(obj)
                win = self.diagnostics.get(sn)
                if win and win.running:
                    win.trace.receive(obj)
            return
        if len(parts) != 3 or parts[0] or parts[1] not in ("d", "d2"):
            return
        sn = parts[2]
        d = next((x for x in self.devices if x["sn"] == sn), None)
        if d is None:
            return
        data = obj.get("d") if isinstance(obj, dict) else None
        key = sn if parts[1] == "d2" else MQTT_DEVICE_ID
        if not isinstance(data, dict) or not isinstance(data.get(key), dict):
            self.event(topic, raw)
            return
        body = data[key]
        ack = obj.get("t")
        accepted, req = self.requests.match_reply(sn, parts[1], ack, body)
        if not accepted:
            self.event(topic, raw)
            return
        # 诊断结果只返回诊断窗口，不回填设备缓存或覆盖编辑状态。
        if req and req["kind"] == "diagnostic":
            if sn in self.diagnostics:
                self.diagnostics[sn].reply(str(body["mid"]), body)
            self.event(topic, raw)
            return
        if not d.get("online"):
            # 新一轮上线必须等本次网关参数确认点表，允许设备数据先到。
            for key in (*self.gateway_keys, "attached"):
                d.pop(key, None)
        now = time.time()
        if self.seen_timer is None and int(d.get("last_seen", 0) // 60) != int(now // 60):
            self.seen_timer = self.root.after(2000, self.flush_seen)
        d["online"] = True
        d["last_seen"] = now
        d["last"] = "刚刚"
        if parts[1] == "d":
            self.handle_device_report(d, ack, body, req)
        else:
            self.handle_gateway_report(d, ack, body, req)
        self.event(topic, raw)
        self.refresh_live_view(sn)

    def refresh_live_view(self, sn):
        if sn in self.iot_windows:
            self.iot_windows[sn].sync()
        self.refresh(sn)
        if self.selected_sn != sn:
            return
        self.render_detail()

    def forget_gateway(self, sn):
        self.device_reads.watch(sn, None)
        if sn in self.diagnostics:
            self.diagnostics[sn].destroy()
        if sn in self.iot_windows:
            self.iot_windows[sn].destroy()
        if sn in self.trace_windows:
            self.trace_windows[sn].destroy()
        self.traces.pop(sn, None)
        self.gateway_messages.pop(sn, None)
        for mid, req in list(self.pending.items()):
            if req["sn"] == sn:
                if req["kind"] == "ota":
                    self.ota_finish(False, "网关已删除或更换 SN，无法继续确认升级结果")
                self.end_request(mid)
