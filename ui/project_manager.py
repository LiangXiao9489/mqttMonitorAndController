import re
import tkinter as tk
from collections import Counter
from tkinter import ttk

from core import storage
from core.utils import gateway_row_key, normalized_sn, project_name
from ui.common import center_dialog


class ProjectManagerMixin:
    """主窗口的项目列表、项目和网关增删改，以及名单持久化。"""

    def build_project_list(self, body, panel_style):
        left = tk.Frame(body, **panel_style)
        left.pack(side="left", fill="y", padx=(0, 16))
        tk.Label(
            left, text="项目列表", fg="#e7f0fb", bg="#0d1b2d", font=("Microsoft YaHei UI", 14, "bold")
        ).pack(anchor="w", padx=16, pady=14)
        manage = tk.Frame(left, bg="#0d1b2d")
        manage.pack(side="bottom", fill="x", padx=10, pady=12)
        for text, cmd, color in (
            ("＋ 添加项目", self.add_project, "#266fbd"),
            ("删除项目", self.delete_project, "#713648"),
        ):
            tk.Button(manage, text=text, command=cmd, bg=color, fg="white", relief="flat", pady=7).pack(
                fill="x", pady=3
            )
        self.style.configure("Project.Treeview", rowheight=42, font=("Microsoft YaHei UI", 11))
        self.style.map(
            "Project.Treeview",
            background=[("selected", "#1b5079")],
            foreground=[("selected", "#ffffff")],
        )
        self.tree = ttk.Treeview(
            left, columns=("name",), show="", selectmode="browse", style="Project.Treeview", height=6
        )
        self.tree.column("name", width=190, anchor="w")
        scroll = ttk.Scrollbar(left, orient="vertical", command=self.tree.yview)
        scroll.pack(side="right", fill="y", padx=(0, 5))
        self.tree.configure(yscrollcommand=scroll.set)
        self.tree.pack(side="left", padx=(8, 0), fill="both", expand=True)
        self.tree.bind("<<TreeviewSelect>>", self.project_selected)
        self.tree.bind("<Button-1>", self.project_click)
        self.tree.bind("<Return>", lambda e: self.back_to_project())
        self.tree.bind("<Button-3>", self.project_menu)

    def load(self):
        try:
            self.projects, devices = storage.load_devices(self.devices_file)
            return devices
        except (OSError, ValueError) as exc:
            self.dialogs.showerror(
                "读取网关名单失败", f"{self.devices_file}\n{exc}\n请修复名单后重新启动，原文件未被覆盖。"
            )
            raise SystemExit(1)

    def save(self, devices, projects=None):
        names = getattr(self, "projects", []) if projects is None else projects
        try:
            storage.save_devices(self.devices_file, devices, names)
        except (OSError, ValueError) as exc:
            self.dialogs.showerror("网关名单保存失败", f"{self.devices_file}\n{exc}\n本次修改未生效。")
            return False
        return True

    def refresh(self, sn=None):
        if sn is None:
            counts = Counter(normalized_sn(d["sn"]) for d in self.devices)
            self.duplicate_sns = {key for key, count in counts.items() if count > 1}
            active = set()
            for d in self.devices:
                if gateway_row_key(d) in active:
                    d["_row_key"] = f"{d['sn']}~{id(d)}"
                active.add(gateway_row_key(d))
            self.projects = list(dict.fromkeys(self.projects + [project_name(d) for d in self.devices]))
            ids = ["p:" + p for p in self.projects]
            for pid in set(self.tree.get_children()) - set(ids):
                self.tree.delete(pid)
            for i, pid in enumerate(ids):
                if not self.tree.exists(pid):
                    self.tree.insert("", i, iid=pid, values=(pid[2:],))
        elif normalized_sn(sn) in self.duplicate_sns:
            # 旧名单的重复 SN 共享一次上报，仍按各自的行标识修改或删除。
            matches = [d for d in self.devices if d["sn"] == sn]
            for d in matches[1:]:
                for key in (
                    *self.gateway_keys,
                    "online",
                    "last_seen",
                    "last",
                    "live_heartbeat",
                    "attached",
                ):
                    if key in matches[0]:
                        d[key] = matches[0][key]
                    else:
                        d.pop(key, None)
        # 设备上报可能来自未打开的项目，补读不依赖总览是否可见。
        for device in self.devices:
            if sn is None or device["sn"] == sn:
                self.track_device_read(device)
                if sn is not None:
                    break
        self.overview.refresh(sn)

    def project_click(self, event):
        pid = self.tree.identify_row(event.y)
        if pid:
            self.tree.focus_set()
            self.show_project(pid[2:])
        return "break"

    def project_selected(self, event):
        selected = self.tree.selection()
        if selected and selected[0][2:] != self.current_project:
            self.show_project(selected[0][2:])

    def focus_project(self, name):
        self.current_project = name
        pid = "p:" + name
        if self.tree.selection() != (pid,):
            self.tree.selection_set(pid)
        self.tree.focus(pid)
        self.tree.see(pid)

    def project_menu(self, event):
        pid = self.tree.identify_row(event.y)
        if not pid.startswith("p:"):
            return
        if not hasattr(self, "project_popup"):
            self.project_popup = tk.Menu(
                self.tree,
                tearoff=False,
                bg="#10243a",
                fg="#e7f0fb",
                activebackground="#266fbd",
                activeforeground="white",
            )
        menu = self.project_popup
        menu.delete(0, "end")
        menu.add_command(label="修改项目名称", command=lambda: self.project_dialog(pid[2:]))
        try:
            menu.tk_popup(event.x_root, event.y_root)
        finally:
            menu.grab_release()
        return "break"

    def add_project(self):
        self.project_dialog()

    def project_dialog(self, old=None):
        title = "添加项目" if old is None else "修改项目名称"
        w = tk.Toplevel(self.root)
        w.title(title)
        w.transient(self.root)
        w.configure(bg="#07111f")
        center_dialog(self.root, w, 420, 230)
        tk.Label(
            w, text=title, bg="#07111f", fg="#e7f0fb", font=("Microsoft YaHei UI", 15, "bold")
        ).pack(anchor="w", padx=20, pady=(14, 10))
        panel = tk.Frame(w, bg="#0d1b2d", highlightbackground="#1d3853", highlightthickness=1)
        panel.pack(fill="x", padx=20)
        tk.Label(panel, text="项目名称", bg="#0d1b2d", fg="#99b3ce").pack(
            anchor="w", padx=12, pady=(8, 4)
        )
        entry = tk.Entry(
            panel,
            bg="#071625",
            fg="#e7f0fb",
            insertbackground="white",
            relief="flat",
            font=("Segoe UI", 10),
        )
        entry.pack(fill="x", padx=12, ipady=4, pady=(0, 12))
        entry.insert(0, old or "")
        entry.selection_range(0, "end")

        def submit(event=None):
            name = entry.get().strip()
            if name == old or self.save_project(old, name, w):
                w.destroy()

        bar = tk.Frame(w, bg="#07111f")
        bar.pack(fill="x", padx=20, pady=12)
        for text, cmd, color in (("保存", submit, "#266fbd"), ("取消", w.destroy, "#38536b")):
            tk.Button(
                bar, text=text, command=cmd, bg=color, fg="white", relief="flat", width=10, pady=6
            ).pack(side="right", padx=(8, 0))
        w.bind("<Return>", submit)
        w.bind("<Escape>", lambda e: w.destroy())
        w.grab_set()
        entry.focus_set()

    def save_project(self, old, name, parent):
        name = name.strip()
        if not name or name in self.projects:
            self.dialogs.showwarning(
                "项目名称", "项目名称已存在" if name else "请输入项目名称", parent=parent
            )
            return False
        if old is not None and old not in self.projects:
            return False
        projects = self.projects.copy()
        if old is None:
            projects.append(name)
        else:
            projects[projects.index(old)] = name
        records = [dict(d, project=name) if project_name(d) == old else d for d in self.devices]
        if not self.save(records, projects):
            return False
        for d in self.devices:
            if project_name(d) == old:
                d["project"] = name
        self.projects = projects
        self.refresh()
        self.show_project(name)
        return True

    def delete_project(self):
        project = self.current_project
        if not project:
            return self.dialogs.showinfo("删除项目", "请先选择一个项目。", parent=self.root)
        members = [d for d in self.devices if project_name(d) == project]
        target = f"项目「{project}」及其全部 {len(members)} 台网关"
        questions = (
            f"确认删除项目「{project}」吗？\n将同时删除该项目下 {len(members)} 台网关的本地记录。",
            f"真的要删除{target}吗？\n此操作只删除本机名单，不会重置现场设备。",
            f"最后确认：永久删除{target}？\n删除后无法在本程序内撤销。",
        )
        for step, question in enumerate(questions, 1):
            if not self.dialogs.askyesno(
                f"删除项目（{step}/3）", question, parent=self.root, icon="warning", default="no"
            ):
                return
        projects = [p for p in self.projects if p != project]
        devices = [d for d in self.devices if project_name(d) != project]
        index = self.projects.index(project)
        if not self.save(devices, projects):
            return
        self.projects = projects
        self.devices = devices
        self.show_project(projects[min(index, len(projects) - 1)] if projects else None)
        self.refresh()
        self.cleanup_removed(members)

    def cleanup_removed(self, removed):
        # 同一 SN 可能仍在其他项目的旧名单中，保留其连接和窗口。
        gone = {d["sn"] for d in removed} - {d["sn"] for d in self.devices}
        for sn in gone:
            self.forget_gateway(sn)
        if gone:
            self.mqtt.reconnect_subscribe()

    def gateway_dialog(self, original=None):
        title = "修改网关" if original else "添加网关"
        w = tk.Toplevel(self.root)
        w.title(title)
        w.transient(self.root)
        w.configure(bg="#07111f")
        center_dialog(self.root, w, 460, 365)
        tk.Label(
            w, text=title, bg="#07111f", fg="#e7f0fb", font=("Microsoft YaHei UI", 15, "bold")
        ).pack(anchor="w", padx=20, pady=(14, 10))
        panel = tk.Frame(
            w, bg="#0d1b2d", highlightbackground="#1d3853", highlightthickness=1, padx=16, pady=10
        )
        panel.pack(fill="x", padx=20)
        panel.columnconfigure(0, weight=1)
        bg, fg = "#071625", "#e7f0fb"
        for row, label in enumerate(("所属项目", "网关名称", "SN（16 位十六进制）")):
            tk.Label(panel, text=label, bg="#0d1b2d", fg="#99b3ce").grid(
                row=2 * row, column=0, sticky="w", pady=(4, 3)
            )
        projects = self.projects
        default = self.current_project
        style = "Project.TCombobox"
        self.style.configure(
            style,
            fieldbackground=bg,
            background=bg,
            foreground=fg,
            arrowcolor=fg,
            bordercolor="#1d3853",
            lightcolor=bg,
            darkcolor=bg,
            padding=5,
        )
        self.style.map(
            style,
            fieldbackground=[("", bg)],
            background=[("", bg)],
            foreground=[("", fg)],
            selectbackground=[("", bg)],
            selectforeground=[("", fg)],
        )
        for option, color in (
            ("background", bg),
            ("foreground", fg),
            ("selectBackground", "#266fbd"),
            ("selectForeground", "white"),
        ):
            self.root.option_add("*projectpicker*Listbox." + option, color)
        picker = ttk.Combobox(
            panel, name="projectpicker", values=projects, state="readonly", style=style
        )
        picker.set((original or {}).get("project", default))
        picker.grid(row=1, column=0, sticky="ew")

        def field(key, row):
            entry = tk.Entry(
                panel, name=key, bg=bg, fg=fg, insertbackground=fg, relief="flat", font=("Segoe UI", 10)
            )
            entry.grid(row=row, column=0, columnspan=2, sticky="ew", ipady=4, pady=(0, 5))
            return entry

        name = field("name", 3)
        sn = field("sn", 5)
        if original:
            name.insert(0, original["name"])
            sn.insert(0, original["sn"])

        def ok():
            group = picker.get()
            label = name.get().strip()
            x = normalized_sn(sn.get())

            def warn(msg):
                self.dialogs.showwarning(title, msg, parent=w)

            if group not in self.projects:
                return warn("请选择项目")
            if not label:
                return warn("请输入网关名称")
            if not re.fullmatch("[0-9A-F]{16}", x):
                return warn("SN 应为 16 位十六进制字符")
            conflict = next(
                (d for d in self.devices if d is not original and normalized_sn(d["sn"]) == x), None
            )
            if conflict:
                return warn(
                    f"该 SN 已存在：{conflict.get('project') or '未分组'} · {conflict['name']}，请勿重复添加。"
                )
            if original and not any(d is original for d in self.devices):
                return warn("原网关已删除")
            old = original["sn"] if original else None
            record = dict(project=group, name=label, sn=x)
            updated = dict(original if old == x else {"online": False}, **record)
            items = [updated if d is original else d for d in self.devices]
            if not original:
                items.append(updated)
            if not self.save(items):
                return
            if original:
                if old != x:
                    if not any(d is not original and d["sn"] == old for d in self.devices):
                        self.forget_gateway(old)
                    original.clear()
                original.update(updated)
            else:
                self.devices.append(updated)
            self.refresh()
            self.show_project(group)
            self.overview.filter("全部")
            key = gateway_row_key(original or updated)
            self.overview.listing.selection_set(key)
            self.overview.listing.see(key)
            w.destroy()
            if old != x:
                self.mqtt.reconnect_subscribe()

        bar = tk.Frame(w, bg="#07111f")
        bar.pack(fill="x", padx=20, pady=14)
        for text, cmd, color in (("保存", ok, "#266fbd"), ("取消", w.destroy, "#38536b")):
            tk.Button(
                bar, text=text, command=cmd, bg=color, fg="white", relief="flat", width=10, pady=6
            ).pack(side="right", padx=(8, 0))
        w.bind("<Escape>", lambda e: w.destroy())
        w.grab_set()

    def delete_device(self, d):
        if not any(item is d for item in self.devices):
            return
        project = project_name(d)
        if not self.dialogs.askyesno(
            "删除网关",
            f"确定从项目「{project}」删除网关「{d['name']}」（SN {d['sn']}）吗？",
            parent=self.root,
            default="no",
        ):
            return
        items = [item for item in self.devices if item is not d]
        if not self.save(items):
            return
        self.devices = items
        self.show_project(project)
        self.refresh()
        self.cleanup_removed([d])
