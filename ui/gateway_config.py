import re
import time
import tkinter as tk
from tkinter import ttk

from core.mqtt_client import iot_topic
from core.utils import normalize_value
from ui.common import center_dialog
from ui.trace_window import TRACE_KEYS, TRACE_PORTS


class GatewayConfigMixin:
    """网关详情、参数编辑与网关操作，目标始终由打开窗口时的网关确定。"""

    def build_gateway_panel(self, right, panel_style):
        self._build_gateway_toolbar(right, panel_style)
        self._build_gateway_cards(right, panel_style)
        self._build_gateway_editor(right)
        self._build_gateway_actions(right, panel_style)

    def _build_gateway_toolbar(self, right, panel_style):
        self.gateway_toolbar = tk.Frame(right, bg=panel_style["bg"])
        actions = (
            ("查询网关参数", "#266fbd", self.call),
            ("远程重启", "#8b5a24", lambda: self.gateway_action("reboot")),
            ("恢复出厂设置", "#803b4b", lambda: self.gateway_action("factoryReset")),
            ("OTA升级", "#8a4fb3", self.open_ota),
            ("配置参数", "#167765", self.open_gateway_config),
        )
        for i, (label, color, command) in enumerate(actions):
            column = 2 * i
            self.gateway_toolbar.columnconfigure(column, weight=1, uniform="actions")
            if i:
                self.gateway_toolbar.columnconfigure(column - 1, minsize=10)
            button = tk.Button(
                self.gateway_toolbar,
                text=label,
                command=command,
                bg=color,
                fg="white",
                font=("Microsoft YaHei UI", 10),
                relief="flat",
                padx=2,
                pady=7,
            )
            button.grid(row=0, column=column, sticky="nsew")
        tk.Button(
            self.gateway_toolbar,
            text="Modbus 远程抓包",
            command=self.open_trace,
            bg="#155777",
            fg="#e4f7ff",
            font=("Microsoft YaHei UI", 10),
            relief="flat",
            pady=4,
        ).grid(row=1, column=0, columnspan=5, sticky="ew", pady=(6, 0))
        self.iot_button = tk.Button(
            self.gateway_toolbar,
            text="IOT 消息流",
            command=self.open_iot,
            bg="#155777",
            fg="#e4f7ff",
            disabledforeground="#8394a7",
            state="disabled",
            font=("Microsoft YaHei UI", 10),
            relief="flat",
            pady=4,
        )
        self.iot_button.grid(row=1, column=6, columnspan=3, sticky="ew", pady=(6, 0))

    def _build_gateway_cards(self, right, panel_style):
        self.info = tk.Frame(right, bg=panel_style["bg"])
        self.info_canvas = tk.Canvas(self.info, bg=panel_style["bg"], highlightthickness=0)
        scroller = ttk.Scrollbar(self.info, orient="vertical", command=self.info_canvas.yview)
        self.info_canvas.configure(yscrollcommand=scroller.set)
        self.info_canvas.pack(side="left", fill="both", expand=True)
        grid = tk.Frame(self.info_canvas, bg=panel_style["bg"])
        window = self.info_canvas.create_window(0, 0, anchor="nw", window=grid)

        def resize_info(event):
            width = self.info_canvas.winfo_width()
            height = self.info_canvas.winfo_height()
            if width < 2:
                return
            columns = 2 if width >= 582 else 1
            if getattr(self, "info_columns", None) != columns:
                self.info_columns = columns
                for row in range(6):
                    grid.rowconfigure(row, uniform="rows" if row < 6 // columns else "")
                grid.columnconfigure(1, weight=columns - 1, uniform="cards" if columns == 2 else "")
                for i, card in enumerate(grid.winfo_children()):
                    card.grid(row=i // columns, column=i % columns)
            self.info_canvas.itemconfigure(window, width=width)
            self.info_canvas.configure(scrollregion=self.info_canvas.bbox("all"))
            if grid.winfo_reqheight() > height:
                if not scroller.winfo_manager():
                    scroller.pack(side="right", fill="y", before=self.info_canvas)
            elif scroller.winfo_manager():
                scroller.pack_forget()

        grid.bind("<Configure>", resize_info)
        self.info_canvas.bind("<Configure>", resize_info)
        self.fields = {}
        groups = [
            (
                "基本信息",
                [
                    ("型号", "model"),
                    ("固件版本", "fw"),
                    ("IP 地址", "ip"),
                    ("IMEI", "imei"),
                    ("ICCID", "iccid"),
                ],
            ),
            (
                "运行状态",
                [
                    ("信号质量 CSQ", "csq"),
                    ("运行时间（秒）", "uptime_s"),
                    ("需要重启", "sys_need_reboot"),
                    ("最近一次错误", "sys_last_error"),
                ],
            ),
            (
                "U1 下行串口",
                [
                    ("波特率", "u1_baudrate"),
                    ("数据位", "u1_databits"),
                    ("校验位", "u1_parity"),
                    ("停止位", "u1_stopbits"),
                ],
            ),
            (
                "U2 上行串口",
                [
                    ("波特率", "u2_baudrate"),
                    ("数据位", "u2_databits"),
                    ("校验位", "u2_parity"),
                    ("停止位", "u2_stopbits"),
                    ("u2回复延时(ms)", "u2_reply_delay_ms"),
                ],
            ),
            (
                "协议转换 / 站点配置",
                [
                    ("当前点表", "point_table_id"),
                    ("网关对上位机地址", "up_slave_addr"),
                    ("同类设备序号", "meter_index"),
                    ("所属项目 ID", "project_id"),
                ],
            ),
            (
                "上报策略",
                [
                    ("上报间隔（分钟）", "upload_interval_min"),
                    ("变化检测（秒）", "change_check_sec"),
                    ("定时上报", "report_real_enable"),
                    ("变化上报", "report_change_enable"),
                    ("写穿透", "write_through_en"),
                ],
            ),
        ]
        self.config_groups = groups[2:]
        self.ehv_groups = self.config_groups[:2] + [
            (
                groups[4][0],
                groups[4][1] + [("变频器点表", "vfd_table_id"), ("本地采样（毫秒）", "local_sample_ms")],
            ),
            (groups[5][0], groups[5][1][:-1] + [("MQTT 写使能", "mqtt_do_en")]),
        ]
        self.ehv_rows = {}
        grid.columnconfigure(0, weight=1, uniform="cards")
        for i, (group, items) in enumerate(groups):
            grid.rowconfigure(i, weight=0, uniform="rows")
            card = tk.Frame(grid, bg="#0d1b2d", highlightbackground="#203c55", highlightthickness=1)
            card.grid(row=i // 2, column=i % 2, sticky="nsew", padx=5, pady=5)
            card.columnconfigure(1, weight=1)
            tk.Label(
                card,
                text=group,
                font=("Microsoft YaHei UI", 11, "bold"),
                anchor="w",
                bg="#11283e",
                fg="#62daff",
                padx=13,
                pady=6,
            ).grid(row=0, column=0, columnspan=2, sticky="ew")
            if i == 4:
                items = self.ehv_groups[2][1]
            if i == 5:
                items = items + [self.ehv_groups[3][1][-1]]
            for row, (label, key) in enumerate(items, 1):
                card.rowconfigure(row, weight=1)
                tk.Label(
                    card, text=label, font=("Microsoft YaHei UI", 9), fg="#99b3ce", bg="#0d1b2d"
                ).grid(row=row, column=0, sticky="w", padx=(13, 6), pady=4)
                value = tk.Label(
                    card,
                    text="—",
                    width=1,
                    anchor="e",
                    justify="right",
                    fg="#e7f0fb",
                    bg="#0d1b2d",
                    font=("Microsoft YaHei UI", 10, "bold"),
                )
                value.grid(row=row, column=1, sticky="ew", padx=(0, 13), pady=4)
                value.bind("<Configure>", lambda e: e.widget.configure(wraplength=max(1, e.width - 4)))
                self.fields[key] = value
                if key in ("local_sample_ms", "mqtt_do_en", "write_through_en", "vfd_table_id"):
                    self.ehv_rows[key] = (card, row, card.grid_slaves(row=row))
        self.gateway_keys = tuple(self.fields) + TRACE_KEYS + ("active_vfd_table_id",)

    def _build_gateway_editor(self, right):
        self.gateway_editor = tk.Frame(
            right, bg="#10243a", highlightbackground="#1d3853", highlightthickness=1
        )
        self.gateway_entries = {}
        editor_groups = [
            (
                "上报策略",
                [
                    ("upload_interval_min", "上报间隔"),
                    ("change_check_sec", "变化检测"),
                    ("report_real_enable", "定时上报"),
                    ("report_change_enable", "变化上报"),
                    ("write_through_en", "写穿透"),
                ],
            ),
            (
                "协议转换 / 站点配置",
                [
                    ("point_table_id", "点表编号"),
                    ("up_slave_addr", "网关对上位机地址"),
                    ("meter_index", "同类设备序号"),
                ],
            ),
            (
                "U1 下行参数",
                [
                    ("u1_baudrate", "波特率"),
                    ("u1_databits", "数据位"),
                    ("u1_stopbits", "停止位"),
                    ("u1_parity", "校验"),
                ],
            ),
            (
                "U2 上行参数",
                [
                    ("u2_baudrate", "波特率"),
                    ("u2_databits", "数据位"),
                    ("u2_stopbits", "停止位"),
                    ("u2_parity", "校验"),
                    ("u2_reply_delay_ms", "u2回复延时(ms)"),
                ],
            ),
        ]
        self.gateway_editor.grid_columnconfigure(0, weight=1)
        self.gateway_editor.grid_columnconfigure(1, weight=1)
        for gi, (group, items) in enumerate(editor_groups):
            section = tk.LabelFrame(
                self.gateway_editor,
                text=group,
                fg="#54d6ff",
                bg="#10243a",
                bd=1,
                highlightbackground="#1d3853",
                highlightthickness=1,
                padx=4,
                pady=2,
            )
            section.grid(row=gi // 2, column=gi % 2, sticky="nsew", padx=6, pady=6)
            for i, (tag, label) in enumerate(items):
                box = tk.Frame(section, bg="#10243a")
                box.grid(row=i // 3, column=i % 3, sticky="ew", padx=6, pady=6)
                section.grid_columnconfigure(i % 3, weight=1)
                tk.Label(box, text=label, fg="#89a0b8", bg="#10243a").pack(anchor="w")
                ent = tk.Entry(
                    box, bg="#071625", fg="#e7f0fb", insertbackground="white", relief="flat", width=12
                )
                ent.pack(anchor="w", pady=4)
                self.gateway_entries[tag] = ent
        tk.Button(
            self.gateway_editor,
            text="写入网关参数",
            command=self.write_gateway,
            bg="#266fbd",
            fg="white",
            relief="flat",
            padx=10,
        ).grid(row=2, column=0, columnspan=2, padx=8, pady=8, sticky="w")

    def _build_gateway_actions(self, right, panel_style):
        self.gateway_actions = tk.Frame(right, bg=panel_style["bg"])
        tk.Button(
            self.gateway_actions,
            text="远程重启",
            command=lambda: self.gateway_action("reboot"),
            bg="#8b5a24",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            self.gateway_actions,
            text="恢复出厂设置",
            command=lambda: self.gateway_action("factoryReset"),
            bg="#803b4b",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left")
        self.gateway_status = tk.Label(
            right, text="尚未读取网关参数", fg="#89a0b8", bg=panel_style["bg"], font=("Segoe UI", 9)
        )
        self.gateway_status.pack(anchor="w", pady=(4, 0))
        self.gateway_messages = {}

    def set_gateway_status(self, sn, text, color):
        self.gateway_messages[sn] = (text, color)
        if self.selected_sn == sn:
            self.gateway_status.configure(text=text, fg=color)

    def show_gateway_details(self, d, number):
        self.device_button.configure(
            text="查看挂载设备 →" if number else "暂无挂载设备", state="normal" if number else "disabled"
        )
        self.title.configure(text="网关 · " + d.get("name", "设备"))
        enabled = bool(iot_topic(d))
        self.iot_button.configure(
            state="normal" if enabled else "disabled", bg="#155777" if enabled else "#26384b"
        )
        detail = d.get("project", "未分组") + " · 网关自身参数"
        if str(d.get("modbus_trace_enable")) == "1":
            detail += "  ·  抓包中 " + TRACE_PORTS.get(str(d.get("modbus_trace_port")), "")
        if number is not None and number not in self.catalog.tables:
            detail += f"  ·  点表 {number} 未安装，使用通用只读模式"
        elif (
            d.get("online") and number is None and str(d.get("point_table_id") or "") not in ("", "9999")
        ):
            detail += f"  ·  未安装或无效的点表 {d['point_table_id']}"
        self.meta.configure(text=d["sn"] + "  ·  " + detail)
        if not self.info.winfo_manager():
            self.info.pack_forget()
            self.gateway_toolbar.pack_forget()
            self.gateway_toolbar.pack(fill="x", pady=(0, 8))
            self.info.pack(fill="both", expand=True)
            self.gateway_editor.pack_forget()
            self.gateway_actions.pack_forget()
            self.control_bar.pack_forget()
            self.points_title.pack_forget()
            self.points_area.pack_forget()
            self.control_bar.pack_forget()
        ehv = self.catalog.is_ehv(d)
        for key, (card, row, widgets) in self.ehv_rows.items():
            visible = ehv if key != "write_through_en" else not ehv
            if bool(widgets[0].winfo_manager()) != visible:
                card.rowconfigure(row, weight=int(visible))
                for w in widgets:
                    if visible:
                        w.grid()
                    else:
                        w.grid_remove()
        for tag, widget in self.fields.items():
            value = str(d.get(tag, "—"))
            color = "#e7f0fb"
            if not d.get("online") or tag not in d:
                value, color = "—", "#89a0b8"
            elif tag == "project_id" and value == "needSetProjectId":
                value, color = "未配置", "#ffc562"
            elif tag == "sys_need_reboot":
                reboot = value.lower() in ("1", "true")
                value, color = ("需要重启", "#ff6b7a") if reboot else ("不需要", "#4fe0a2")
            elif tag == "sys_last_error":
                error = str(d.get(tag, "") or "")
                value, color = (error, "#ff6b7a") if error else ("无错误", "#4fe0a2")
            elif (
                tag in ("point_table_id", "vfd_table_id")
                and value.isascii()
                and value.isdigit()
                and len(value) <= 5
            ):
                if value == "9999":
                    color = "#ff6b7a"
                value = self.catalog.table_caption(int(value))
                if tag == "vfd_table_id" and str(self.catalog.active_vfd(d)) != str(d[tag]):
                    value += "（未生效）"
                    color = "#ffc562"
            self.update_label(widget, value, color)

    def table_picker(self, parent, current, tag):
        vfd = tag == "vfd_table_id"
        fixed = not vfd and current == "1"
        numbers = (
            [0] + self.catalog.vfd_numbers()
            if vfd
            else [1] if fixed else self.catalog.epm_numbers() + [9999]
        )
        choices = {self.catalog.table_caption(n): str(n) for n in numbers}
        bg, fg = "#071625", "#e7f0fb"
        style = "PointTable.TCombobox"
        self.style.configure(
            style,
            fieldbackground=bg,
            background=bg,
            foreground=fg,
            arrowcolor=fg,
            bordercolor="#1d3853",
            lightcolor=bg,
            darkcolor=bg,
        )
        self.style.map(
            style,
            fieldbackground=[("", bg)],
            background=[("", bg)],
            foreground=[("disabled", "#89a0b8"), ("", fg)],
            selectbackground=[("", bg)],
            selectforeground=[("", fg)],
        )
        for option, color in (
            ("background", bg),
            ("foreground", fg),
            ("selectBackground", "#266fbd"),
            ("selectForeground", "white"),
        ):
            self.root.option_add("*tablepicker*Listbox." + option, color)
        picker = ttk.Combobox(
            parent,
            name="tablepicker",
            style=style,
            values=list(choices),
            width=24,
            state="disabled" if fixed else "readonly",
        )
        caption = next((k for k, v in choices.items() if v == current), None)
        if caption is None:
            caption = f"（{current}）未安装" if current else "尚未读取"
            choices[caption] = current
        picker.table_choices = choices
        picker.set(caption)
        picker.pack(fill="x", pady=4)
        return picker

    def config_value(self, tag, raw):
        text = str(raw).strip()
        if tag in ("report_real_enable", "report_change_enable", "write_through_en", "mqtt_do_en"):
            value = normalize_value(text)
            if value not in ("0", "1"):
                raise ValueError("请输入 0、1、true 或 false")
            return value
        if tag == "project_id":
            if not isinstance(raw, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", raw):
                raise ValueError("请输入 1 至 64 位英文字母、数字、短横线或下划线")
            return raw
        if tag.endswith("_parity"):
            if text.upper() not in ("N", "E", "O"):
                raise ValueError("校验位应为 N、E 或 O")
            return text.upper()
        if tag in ("vfd_table_id", "point_table_id"):
            allowed = (
                [0] + self.catalog.vfd_numbers()
                if tag == "vfd_table_id"
                else self.catalog.epm_numbers() + [9999]
            )
            if not re.fullmatch("[0-9]{1,5}", text) or int(text) not in allowed:
                raise ValueError("请选择该板型支持的已安装点表")
            return str(int(text))
        ranges = {
            "upload_interval_min": (1, 60),
            "change_check_sec": (1, 60),
            "local_sample_ms": (100, 10000),
            "up_slave_addr": (1, 247),
            "meter_index": (1, 32),
            "baudrate": (1200, 115200),
            "databits": (5, 8),
            "stopbits": (1, 2),
            "reply_delay_ms": (0, 2000),
        }
        low, high = ranges[re.sub(r"^u[12]_", "", tag)]
        if not re.fullmatch("[0-9]{1,10}", text) or not low <= int(text) <= high:
            raise ValueError(f"请输入 {low} 至 {high} 的整数")
        return str(int(text))

    def config_comparison(self, tag, raw):
        # 允许旧固件存在超出当前范围的值，未编辑的字段无需重新提交。
        try:
            return self.config_value(tag, raw)
        except ValueError:
            return str(raw).strip()

    def write_gateway(self):
        entries = getattr(self, "config_entries", None)
        if not entries or not self.confirm_target(self.config_target, self.config_window, "参数写入"):
            return
        d, sn = self.config_target
        values = {}
        for tag, entry in entries.items():
            if tag == "project_id" and (tag not in d or entry["state"] == "disabled"):
                continue
            original = self.config_original[tag]
            raw = entry.get()
            if tag in ("point_table_id", "vfd_table_id"):
                if entry.instate(["disabled"]):
                    continue
                if entry.table_choices.get(raw, "") != original and (
                    tag == "vfd_table_id"
                ) != self.catalog.is_ehv(d):
                    return self.dialogs.showwarning("板型已变化", "请重新读取网关参数并打开配置窗口。")
                raw = entry.table_choices.get(raw, "")
            if tag == "project_id":
                if raw == original:
                    continue
            elif self.config_comparison(tag, raw) == original:
                continue
            try:
                value = self.config_value(tag, raw)
            except ValueError as exc:
                entry.focus_set()
                return self.dialogs.showwarning(
                    "参数错误", f"{self.config_labels[tag]}（{tag}）{exc}", parent=self.config_window
                )
            latest = self.config_comparison(tag, d.get(tag, ""))
            if value == latest:
                continue
            if latest != original:
                return self.dialogs.showwarning(
                    "参数已更新",
                    f"{self.config_labels[tag]}（{tag}）已变为 {latest}，请重新打开配置窗口核对。此次未发送。",
                    parent=self.config_window,
                )
            values[tag] = value
        if not values:
            return self.dialogs.showinfo("无需写入", "没有需要更新的参数。", parent=self.config_window)
        if "project_id" in values:
            project = values["project_id"]
            effect = "禁用公司服务器 B" if project == "needSetProjectId" else f"切换到公司项目 {project}"
            if not self.dialogs.askyesno(
                "确认项目配置",
                f"网关 {sn} 重启后将{effect}。\n只保存参数，不自动重启。确认写入吗？",
                parent=self.config_window,
            ):
                return
            if not self.valid_target(self.config_target):
                return
        try:
            self.send_request(sn, "s2", "set", values, "gateway_write", "网关参数")
            if getattr(self, "config_window", None) is not None and self.config_window.winfo_exists():
                self.config_entries = None
                self.config_window.destroy()
                self.config_window = None
        except Exception as e:
            self.dialogs.showerror("写入失败", str(e))

    def open_gateway_config(self):
        target = self.current_target()
        if not target:
            return
        if getattr(self, "config_window", None) is not None and self.config_window.winfo_exists():
            if self.config_target[1] != target[1]:
                self.dialogs.showinfo(
                    "配置窗口已打开", f"当前窗口仍对应网关 {self.config_target[1]}，请先关闭该窗口。"
                )
            self.config_window.lift()
            return
        self.config_target = target
        d, sn = target
        win = tk.Toplevel(self.root)
        self.config_window = win
        win.title("网关配置 · " + d.get("name", "设备"))
        center_dialog(self.root, win, 760, 590)
        win.configure(bg="#07111f")
        win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW", lambda: (setattr(self, "config_entries", None), win.destroy()))
        tk.Label(
            win, text="网关配置参数", fg="#e7f0fb", bg="#07111f", font=("Microsoft YaHei UI", 16, "bold")
        ).pack(anchor="w", padx=13, pady=(10, 1))
        tk.Label(win, text=d["sn"] + "  ·  仅写入已修改的参数", fg="#99b3ce", bg="#07111f").pack(
            anchor="w", padx=13, pady=(0, 6)
        )
        area = tk.Frame(win, bg="#07111f")
        area.pack(fill="both", expand=True, padx=9)
        self.config_entries = {}
        self.config_original = {}
        self.config_labels = {}
        ehv = self.catalog.is_ehv(d)
        for i, (group, items) in enumerate(self.ehv_groups if ehv else self.config_groups):
            area.columnconfigure(i % 2, weight=1, uniform="cards")
            area.rowconfigure(i // 2, weight=1, uniform="rows")
            card = tk.Frame(area, bg="#0d1b2d", highlightbackground="#203c55", highlightthickness=1)
            card.grid(row=i // 2, column=i % 2, sticky="nsew", padx=4, pady=4)
            card.columnconfigure(1, weight=1)
            tk.Label(
                card,
                text=group,
                font=("Microsoft YaHei UI", 11, "bold"),
                anchor="w",
                bg="#11283e",
                fg="#62daff",
                padx=10,
                pady=4,
            ).grid(row=0, column=0, columnspan=2, sticky="ew")
            for row, (label, tag) in enumerate(items, 1):
                if tag == "point_table_id":
                    label = "点表编号"
                self.config_original[tag] = self.config_comparison(tag, d.get(tag, ""))
                self.config_labels[tag] = label
                card.rowconfigure(row, weight=1)
                tk.Label(
                    card, text=label, font=("Microsoft YaHei UI", 9), fg="#99b3ce", bg="#0d1b2d"
                ).grid(row=row, column=0, sticky="w", padx=(10, 4), pady=2)
                box = tk.Frame(card, bg="#0d1b2d")
                box.grid(row=row, column=1, sticky="e", padx=(0, 10), pady=2)
                if tag in ("point_table_id", "vfd_table_id"):
                    if tag == "point_table_id" and ehv:
                        self.config_original[tag] = "1"
                    ent = self.table_picker(box, self.config_original[tag], tag)
                    if tag == "vfd_table_id" and tag not in d:
                        ent.set("未读取或旧固件")
                        ent.configure(state="disabled")
                    ent.configure(font=("Microsoft YaHei UI", 9), justify="right", width=23)
                    ent.pack_configure(pady=0)
                else:
                    ent = tk.Entry(
                        box,
                        bg="#071625",
                        fg="#e7f0fb",
                        insertbackground="white",
                        relief="flat",
                        width=24 if tag == "project_id" else 14,
                        justify="right",
                        font=("Microsoft YaHei UI", 10),
                        highlightthickness=1,
                        highlightbackground="#203c55",
                        highlightcolor="#62daff",
                    )
                    ent.pack(fill="x", ipady=1)
                    ent.insert(0, str(d.get(tag, "")))
                    if tag == "project_id" and tag not in d:
                        ent.insert(0, "未读取或固件不支持")
                        ent.configure(
                            state="disabled", disabledforeground="#99b3ce", disabledbackground="#071625"
                        )
                self.config_entries[tag] = ent
        hint = "所属项目 ID 重启后生效。填 needSetProjectId 可停用 B，恢复出厂也会清除项目。"
        if ehv:
            hint = "变频器换表会重设 U1，重启生效。0 仅使用本机 IO，ABB 暂无频率给定。"
        tk.Label(win, text=hint, bg="#07111f", fg="#ffc562").pack(anchor="w", padx=13)
        buttons = tk.Frame(win, bg="#07111f")
        buttons.pack(fill="x", padx=13, pady=9)
        tk.Button(
            buttons,
            text="写入网关参数",
            command=self.write_gateway,
            bg="#266fbd",
            fg="white",
            font=("Microsoft YaHei UI", 9),
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="取消",
            command=lambda: (setattr(self, "config_entries", None), win.destroy()),
            bg="#38536b",
            fg="white",
            font=("Microsoft YaHei UI", 9),
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left")
        win.after_idle(lambda: win.minsize(win.winfo_reqwidth(), win.winfo_reqheight()))

    def gateway_action(self, action):
        target = self.current_target()
        if not target:
            return
        d, sn = target
        title = "远程重启" if action == "reboot" else "恢复出厂设置"
        if not self.dialogs.askyesno(
            "确认操作", f"确定要对网关 {d['name']}（SN {sn}）执行“{title}”吗？"
        ):
            return
        if not self.valid_target(target):
            return
        try:
            self.send_request(sn, "s2", "set", {"sys_action": action}, "action", title)
        except Exception as e:
            self.dialogs.showerror("操作失败", str(e))

    def call(self):
        if not self.devices:
            return
        sn = self.devices[self.selected]["sn"]
        self.set_gateway_status(sn, "正在读取网关参数…", "#ffc857")
        try:
            self.send_request(sn, "s2", "call", {"ts": []}, "gateway_read", "读取网关参数")
        except Exception as exc:
            self.set_gateway_status(sn, "读取发送失败：" + str(exc), "#ff6b7a")

    def query_last_error(self, sn):
        try:
            self.send_request(
                sn, "s2", "call", {"ts": ["sys_last_error"]}, "error_read", "读取最近一次错误"
            )
        except Exception as e:
            self.event("read", "读取 sys_last_error 失败：" + str(e))

    def query_all_gateways(self, sns=None):
        sent = failed = 0
        for sn in dict.fromkeys(d["sn"] for d in self.devices):
            if sns is not None and sn not in sns:
                continue
            try:
                if self.send_request(sn, "s2", "call", {"ts": []}, "startup", "参数查询") is not None:
                    sent += 1
            except Exception as exc:
                failed += 1
                self.event("read", sn + " 参数查询失败：" + str(exc))
        return sent, failed

    def handle_gateway_report(self, d, ack, body, req):
        sn = d["sn"]
        mid = str(body.get("mid"))
        result = body.get("r")
        if ack in ("otaDownloadAck", "otaVerifyAck"):
            if str(self.ota_mid) == mid and self.ota_sn == sn:
                self.ota_reply(ack, result)
        elif ack == "setack":
            success = (
                "fail" not in result and "not_found" not in result and result.get("success") == "all"
            )
            if req["kind"] == "trace_set":
                if success:
                    d.update({k: str(v) for k, v in req["values"].items()})
                    self.trace_notice(sn, req["label"] + "已确认")
                else:
                    self.trace_notice(sn, "抓包设置失败，请检查固件版本和参数 " + str(result), True)
            label = "网关参数写入" if req["kind"] == "gateway_write" else req["label"] + "指令"
            if success:
                self.set_gateway_status(sn, label + "已确认", "#4fe0a2")
            else:
                self.set_gateway_status(sn, label + "失败：" + str(result), "#ff6b7a")
                self.query_last_error(sn)
        elif ack in ("callack", "change", "real"):
            waiting = any(r["sn"] == sn and r["kind"] == "gateway_read" for r in self.pending.values())
            if not waiting and not (ack == "callack" and req and req["kind"] == "error_read"):
                self.set_gateway_status(sn, "网关参数已更新 · " + time.strftime("%H:%M:%S"), "#4fe0a2")
        old_vfd = self.catalog.active_vfd(d)
        old_table = str(d.get("point_table_id", ""))
        for tag, item in body.items():
            if tag in self.gateway_keys and isinstance(item, dict) and "v" in item:
                d[tag] = item["v"]
        if ack == "change" and "modbus_trace_enable" in body:
            self.trace_notice(
                sn, "网关已开启抓包" if str(d.get("modbus_trace_enable")) == "1" else "网关已停止抓包"
            )
        if ack == "callack" and req and req["kind"] == "trace_read":
            supported = all(k in body for k in TRACE_KEYS) and d.get("modbus_trace_port") in (
                "u1",
                "u2",
                "both",
            )
            self.trace_notice(
                sn,
                "已读取网关抓包配置" if supported else "网关未返回有效抓包参数，请检查固件版本",
                not supported,
            )
        new_table = str(d.get("point_table_id", ""))
        if old_table and new_table and (old_table != new_table or old_vfd != self.catalog.active_vfd(d)):
            for attached in d.get("attached", {}).values():
                attached["points"] = {}
