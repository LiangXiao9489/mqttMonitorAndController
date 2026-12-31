import threading
import tkinter as tk
from tkinter import ttk

from core.point_table import MQTT_DEVICE_ID, display_point_value, gmc_reading
from core.utils import gateway_warnings, normalized_sn


class DevicePanelMixin:
    """挂载设备的点位仪表盘、实时数据和读写操作。"""

    def build_device_panel(self, right, panel_style):
        self.points_title = tk.Label(
            right,
            text="设备点位仪表盘",
            fg="#e7f0fb",
            bg=panel_style["bg"],
            font=("Segoe UI", 13, "bold"),
        )
        self.points_title.pack(anchor="w", pady=(16, 6))
        self.points_area = tk.Frame(right, bg=panel_style["bg"])
        self.points_area.pack(fill="x")
        self.points_canvas = tk.Canvas(
            self.points_area, bg=panel_style["bg"], highlightthickness=0, height=500
        )
        points_scroll = ttk.Scrollbar(
            self.points_area, orient="vertical", command=self.points_canvas.yview
        )
        points_scroll.pack(side="right", fill="y")
        self.points_canvas.pack(side="left", fill="both", expand=True)
        self.points_canvas.configure(yscrollcommand=points_scroll.set)
        self.points_frame = tk.Frame(self.points_canvas, bg=panel_style["bg"])
        self.points_window = self.points_canvas.create_window(
            (0, 0), window=self.points_frame, anchor="nw"
        )
        self.points_frame.bind(
            "<Configure>",
            lambda e: self.points_canvas.configure(scrollregion=self.points_canvas.bbox("all")),
        )
        self.points_canvas.bind(
            "<Configure>", lambda e: self.points_canvas.itemconfigure(self.points_window, width=e.width)
        )
        self.points_title.pack_forget()
        self.points_area.pack_forget()
        self.control_bar = tk.Frame(
            right, bg="#0d1b2d", highlightbackground="#1d3853", highlightthickness=1
        )
        self.control_bar.pack(fill="x", pady=16)
        self.query_button = tk.Button(
            self.control_bar,
            text="查询网关参数",
            command=self.call,
            bg="#266fbd",
            fg="white",
            relief="flat",
            padx=12,
            pady=8,
        )
        self.query_button.pack(side="left", padx=14, pady=14)
        self.control_bar.pack_forget()

    def show_device_details(self, d, number):
        dev = d.get("attached", {}).get(self.selected_dev, {})
        self.device_button.configure(text="返回网关详情", state="normal")
        self.update_label(self.title, "挂载设备 · " + self.catalog.device_name(d, number))
        address = d.get("up_slave_addr") or "—"
        self.update_label(
            self.meta,
            f"{d['sn']}  ·  上位机地址 {address}  ·  点位数量 {len(self.catalog.point_rows(d, number))}",
        )
        if not self.points_area.winfo_manager() or self.point_layout is None:
            self.info.pack_forget()
            self.gateway_editor.pack_forget()
            self.gateway_actions.pack_forget()
            self.gateway_toolbar.pack_forget()
            self.query_button.configure(text="读取设备全量", command=self.call_device)
            self.points_title.pack(anchor="w", pady=(16, 6))
            self.control_bar.pack(side="bottom", fill="x", pady=(8, 0))
            self.points_area.pack(fill="both", expand=True)
        self.render_points(dev.get("points", {}), self.selected_dev, d["sn"])

    def render_points(self, points, dev_id, sn):
        table_id = self.catalog.device_table(self.devices[self.selected]) if dev_id else None
        order = self.catalog.point_rows(self.devices[self.selected], table_id)
        layout = (sn, dev_id, table_id, tuple(order))
        if self.point_layout == layout:
            self.update_points(points)
            return
        self.point_layout = layout
        self.point_widgets.clear()
        for w in self.points_frame.winfo_children():
            w.destroy()
        self.points_canvas.yview_moveto(0)
        if dev_id is None:
            return
        fallback = table_id is not None and table_id not in self.catalog.tables
        self.points_title.configure(
            text=(
                f"点表 {table_id} 未安装 · 通用只读模式"
                if fallback
                else (
                    "设备点位仪表盘 · 当前变频器不支持频率给定"
                    if table_id == 1
                    and any(t == "freq_fb" for t, _, _ in order)
                    and not any(t == "freq_sp" for t, _, _ in order)
                    else "设备点位仪表盘"
                )
            ),
            fg="#ffc857" if fallback else "#e7f0fb",
        )
        if fallback and not order:
            tk.Label(
                self.points_frame,
                text="等待设备上报，也可以点击下方“读取设备全量”。",
                fg="#89a0b8",
                bg="#07111f",
            ).pack(anchor="w", pady=8)
        units = {
            p["tag"]: p["unit"]
            for p in self.catalog.metadata.get(table_id, {}).get("points", [])
            if isinstance(p.get("unit"), str) and p["unit"]
        }
        has_writes = any(rw in ("rw", "w") for _, rw, _ in order)
        for tag, rw, label in order:
            unpolled = rw == "w" and tag in self.catalog.metadata[table_id].get("unpolled", [])
            card = tk.Frame(
                self.points_frame, bg="#10243a", highlightbackground="#1d3853", highlightthickness=1
            )
            card.pack(fill="x", pady=4)
            card.columnconfigure(0, weight=1)
            tk.Label(
                card,
                text=tag if fallback else f"{label}（{tag}）",
                fg="#e7f0fb",
                bg="#10243a",
                font=("Segoe UI", 10, "bold"),
                anchor="w",
            ).grid(row=0, column=0, sticky="ew", padx=(10, 4), pady=12)
            tk.Label(card, text="值", fg="#89a0b8", bg="#10243a").grid(row=0, column=1)
            val = tk.Label(
                card, fg="#e7f0fb", bg="#10243a", font=("Segoe UI", 12, "bold"), width=11, anchor="w"
            )
            val.point_unit = units.get(tag, "")
            if val.point_unit or table_id == 11:
                val.configure(width=0)
            card.columnconfigure(2, minsize=118 if units else 0)
            val.grid(row=0, column=2, sticky="w", padx=(0, 5))
            quality = tk.Label(card, fg="#54d6ff", bg="#10243a", width=5, anchor="w")
            quality.grid(row=0, column=3)
            ent = None
            writable = rw in ("rw", "w")
            access = {"w": "只写", "rw": "可写", "r": "只读"}[rw]
            badge = tk.Label(
                card,
                text=access,
                fg="#4fe0a2" if writable else "#89a0b8",
                bg="#10243a",
                font=("Segoe UI", 9, "bold"),
                width=5,
            )
            badge.grid(row=0, column=4)
            if has_writes:
                card.columnconfigure(5, minsize=96)
                card.columnconfigure(6, minsize=64)
            if writable:
                ent = tk.Entry(
                    card, bg="#071625", fg="#e7f0fb", insertbackground="white", relief="flat", width=11
                )
                ent.grid(row=0, column=5, padx=5)
                ent.auto_value = ""
                tk.Button(
                    card,
                    text="写入",
                    command=lambda t=tag, e=ent: self.write_point(sn, t, e.get()),
                    bg="#266fbd",
                    fg="white",
                    relief="flat",
                    padx=8,
                ).grid(row=0, column=6, padx=(0, 8))
            self.point_widgets[tag] = (val, quality, badge, ent, unpolled)
        self.update_points(points)

    def update_points(self, points):
        for tag, (val, quality, _, entry, unpolled) in self.point_widgets.items():
            item = {} if unpolled else points.get(tag, {})
            if not isinstance(item, dict):
                item = {"v": item}
            text = display_point_value(item.get("v", "—"))
            if self.point_layout[2] == 11:
                text = gmc_reading(tag, text, val.point_unit, item.get("q"))
            elif val.point_unit and text not in ("—", "", "None"):
                text += " " + val.point_unit
            self.update_label(val, text)
            self.update_label(quality, "q=" + str(item.get("q", "—")))
            if entry is None or unpolled:
                continue
            value = str(item.get("v", ""))
            if (
                value != entry.auto_value
                and entry.get() == entry.auto_value
                and entry.focus_get() != entry
            ):
                entry.delete(0, "end")
                entry.insert(0, value)
                entry.auto_value = value

    def write_point(self, sn, tag, value):
        gateway = next((d for d in self.devices if d["sn"] == sn), None)
        try:
            value = self.catalog.validate_write(gateway, tag, value)
        except PermissionError as exc:
            return self.dialogs.showwarning("无法写入", str(exc))
        except ValueError as exc:
            return self.dialogs.showwarning("参数错误", str(exc))
        try:
            self.send_request(sn, "s", "set", {tag: value}, "device_write", tag)
        except Exception as e:
            self.dialogs.showerror("写入失败", str(e))

    def call_device(self):
        if not self.devices or self.selected_dev is None:
            return
        self.refresh_devices()

    def refresh_devices(self):
        if not self.devices:
            return
        d = self.devices[self.selected]
        try:
            self.send_request(d["sn"], "s", "call", {"ts": []}, "device_read", "读取设备全量")
        except Exception as e:
            self.dialogs.showerror("读取失败", str(e))

    def _device_read_target(self, device):
        number = self.catalog.device_table(device)
        if number not in self.catalog.tables:
            return None
        duplicate = normalized_sn(device["sn"]) in self.duplicate_sns
        if gateway_warnings(device, duplicate):
            return None
        return number, self.catalog.active_vfd(device) if number == 1 else None

    def track_device_read(self, device):
        sn = device["sn"]
        target = self._device_read_target(device)
        previous = self.device_reads.waiting.get(sn)
        if previous is not None and previous != target:
            # 旧点表或上一次上线的迟到回包不能回填当前设备。
            for mid, req in list(self.pending.items()):
                if req["sn"] == sn and req["kind"] == "auto_device_read":
                    self.end_request(mid)
        if target is not None and self.catalog.device_points(device):
            # 首次主动上报可免去排队中的查询。已发出的全量读取仍要接收剩余点位。
            self.device_reads.cancel_queued(sn)
            return
        self.device_reads.watch(sn, target)

    def start_device_read(self, sn, target):
        device = next((d for d in self.devices if d["sn"] == sn), None)
        if device is None or self._device_read_target(device) != target or self.catalog.device_points(device):
            return False
        try:
            mid = self.requests.send(
                self._publish_device_read, sn, "s", "call", {"ts": []}, "auto_device_read", "自动读取设备全量"
            )
        except Exception as exc:
            self.event("read", sn + " 自动读取设备失败：" + str(exc))
            return False
        return mid is not None

    def _publish_device_read(self, sn, prefix, payload):
        # 仅网络写入在后台执行。请求匹配、定时器及界面操作留在主线程。
        mid = str(payload["d"][MQTT_DEVICE_ID]["mid"])

        def publish():
            try:
                self.mqtt.publish(sn, prefix, payload)
            except Exception as exc:
                self.post(0, self._device_read_failed, sn, mid, str(exc))
            finally:
                self.post(0, self.device_reads.sent)

        threading.Thread(target=publish, daemon=True).start()

    def _device_read_failed(self, sn, mid, reason):
        if self.end_request(mid):
            self.event("read", sn + " 自动读取设备失败：" + reason)

    def handle_device_report(self, d, ack, body, req):
        if ack in ("callack", "real", "change"):
            points = {
                tag: item
                for tag, item in body.items()
                if tag != "mid" and isinstance(item, dict) and "v" in item
            }
            if points:
                target = d.setdefault("attached", {}).setdefault(MQTT_DEVICE_ID, {})
                target.setdefault("points", {}).update(points)
        elif ack == "setack":
            result = body["r"]
            success = "fail" not in result and result.get("success") == "all"
            self.event(
                "write",
                d["sn"] + " " + req["label"] + (" 写入成功" if success else " 写入失败：" + str(result)),
            )
