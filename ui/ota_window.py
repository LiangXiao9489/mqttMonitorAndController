import re
import tkinter as tk
from tkinter import ttk
from urllib.parse import urlsplit

from core import storage
from ui.common import center_dialog
from ui.firmware_import import FirmwareImport


class OtaMixin:
    """固件列表、升级窗口和下载、校验两阶段确认。"""

    def load_ota_profile(self):
        self.ota_file_error = None
        try:
            return storage.load_ota_profile(self.ota_file)
        except (OSError, ValueError) as exc:
            self.ota_file_error = str(exc)
            self.dialogs.showwarning(
                "固件列表读取失败", f"{self.ota_file}\n{exc}\n已保留原文件，请修复后重新打开 OTA。"
            )
            return {"profiles": [], "last_selected": ""}

    def validate_ota(self, values, parent):
        url, size, crc = values["url"], values["size"], values["crc"]
        try:
            parsed = urlsplit(url)
            valid = (
                parsed.scheme in ("http", "https")
                and parsed.hostname
                and parsed.port != 0
                and not re.search(r"[\s\x00-\x1f\\]", url)
            )
        except ValueError:
            valid = False
        if not values["version"]:
            error = "请输入固件版本号。"
        elif not valid:
            error = "请输入完整的 HTTP 或 HTTPS 固件 URL，不能包含空格。"
        elif not re.fullmatch(r"[0-9]+", size) or not size.strip("0"):
            error = "文件大小必须是正整数字节数。"
        elif not (
            re.fullmatch(r"[0-9]{1,10}", crc)
            and int(crc) <= 0xFFFFFFFF
            or re.fullmatch(r"(?:0[xX])?[0-9a-fA-F]{1,8}", crc)
        ):
            error = "CRC32 应为 0～4294967295 的十进制数或最多 8 位十六进制数。"
        else:
            return True
        self.dialogs.showwarning("固件参数错误", error, parent=parent)
        return False

    def store_profile(self, values, win, index=None):
        if not self.validate_ota(values, win):
            return
        profiles = list(self.ota_profile["profiles"])
        version = values["version"]
        if any(
            i != index and str(p.get("version", "")).strip() == version for i, p in enumerate(profiles)
        ):
            return self.dialogs.showwarning(
                "版本号重复", "该版本已存在，请修改已有固件或使用其他版本号。", parent=win
            )
        if index is None:
            profiles.append(values)
        else:
            profiles[index] = values
        if self.save_ota_file(dict(self.ota_profile, profiles=profiles, last_selected=version), win):
            self.refresh_ota_profiles()
            win.destroy()

    def open_ota(self, target=None):
        if getattr(self, "ota_file_error", None):
            self.ota_profile = self.load_ota_profile()
            if self.ota_file_error:
                return
        target = target or self.current_target()
        if not target or not self.valid_target(target):
            return
        for window in (self.ota_window, getattr(self, "firmware_manager", None)):
            if window is not None and window.winfo_exists():
                if self.ota_target[1] != target[1]:
                    self.dialogs.showinfo(
                        "OTA 窗口已打开", f"当前窗口仍对应网关 {self.ota_target[1]}，请先关闭该窗口。"
                    )
                window.lift()
                return
        self.ota_target = target
        d, sn = target
        win = tk.Toplevel(self.root)
        self.firmware_manager = win
        win.title("固件版本管理器 · " + d.get("name", "设备"))
        center_dialog(self.root, win, 960, 590)
        win.configure(bg="#07111f")
        win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW", win.destroy)
        tk.Label(
            win, text="固件版本管理器", fg="#e7f0fb", bg="#07111f", font=("Segoe UI", 16, "bold")
        ).pack(anchor="w", padx=20, pady=(18, 4))
        tk.Label(
            win,
            text=f"网关 SN：{sn}  ·  选择已保存的固件版本，或添加新的固件信息",
            fg="#89a0b8",
            bg="#07111f",
        ).pack(anchor="w", padx=20, pady=(0, 12))
        cols = ("version", "size", "crc", "url")
        tree = ttk.Treeview(win, columns=cols, show="headings", height=11)
        self.ota_profiles_tree = tree
        for col, text, width in (
            ("version", "版本号", 100),
            ("size", "文件大小", 100),
            ("crc", "CRC32", 110),
            ("url", "固件 URL", 390),
        ):
            tree.heading(col, text=text)
            tree.column(col, width=width, anchor="w")
        tree.pack(fill="both", expand=True, padx=20, pady=4)
        self.refresh_ota_profiles()
        buttons = tk.Frame(win, bg="#07111f")
        buttons.pack(fill="x", padx=20, pady=14)
        tk.Button(
            buttons,
            text="添加固件信息",
            command=self.add_ota_profile,
            bg="#266fbd",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="从 URL 导入",
            command=lambda: FirmwareImport(self),
            bg="#167765",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="修改固件信息",
            command=self.edit_ota_profile,
            bg="#527b9c",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="删除固件信息",
            command=self.delete_ota_profile,
            bg="#803b4b",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="选择固件信息",
            command=self.select_ota_profile,
            bg="#8a4fb3",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="取消",
            command=win.destroy,
            bg="#38536b",
            fg="white",
            relief="flat",
            padx=12,
            pady=7,
        ).pack(side="right")

    def refresh_ota_profiles(self):
        if not hasattr(self, "ota_profiles_tree") or not self.ota_profiles_tree.winfo_exists():
            return
        for item in self.ota_profiles_tree.get_children():
            self.ota_profiles_tree.delete(item)
        for p in self.ota_profile.get("profiles", []):
            self.ota_profiles_tree.insert(
                "",
                "end",
                values=(p.get("version", ""), p.get("size", ""), p.get("crc", ""), p.get("url", "")),
            )

    def add_ota_profile(self):
        win = tk.Toplevel(self.firmware_manager)
        win.title("添加固件信息")
        center_dialog(self.root, win, 560, 300)
        win.configure(bg="#07111f")
        entries = {}
        win.grab_set()
        form = tk.Frame(win, bg="#0d1b2d")
        form.pack(fill="x", padx=18, pady=18)
        for i, (key, label) in enumerate(
            (("version", "版本号"), ("url", "固件 URL"), ("size", "文件大小（字节）"), ("crc", "CRC32"))
        ):
            tk.Label(form, text=label, fg="#89a0b8", bg="#0d1b2d").grid(
                row=i, column=0, sticky="w", padx=12, pady=7
            )
            ent = tk.Entry(
                form, bg="#071625", fg="#e7f0fb", insertbackground="white", relief="flat", width=45
            )
            ent.grid(row=i, column=1, padx=12, pady=7)
            entries[key] = ent

        def save():
            vals = {k: e.get().strip() for k, e in entries.items()}
            self.store_profile(vals, win)

        bar = tk.Frame(win, bg="#07111f")
        bar.pack(fill="x", padx=18)
        tk.Button(
            bar, text="保存", command=save, bg="#266fbd", fg="white", relief="flat", padx=14, pady=7
        ).pack(side="left")
        tk.Button(
            bar,
            text="取消",
            command=win.destroy,
            bg="#38536b",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left", padx=8)

    def delete_ota_profile(self):
        s = self.ota_profiles_tree.selection()
        if not s:
            return
        index = self.ota_profiles_tree.index(s[0])
        profiles = list(self.ota_profile["profiles"])
        version = profiles[index]["version"]
        if not self.dialogs.askyesno(
            "确认删除", "确定删除固件版本“%s”吗？" % version, parent=self.firmware_manager
        ):
            return
        profiles.pop(index)
        data = dict(self.ota_profile, profiles=profiles)
        if data.get("last_selected") == version:
            data["last_selected"] = ""
        if self.save_ota_file(data, self.firmware_manager):
            self.refresh_ota_profiles()

    def edit_ota_profile(self):
        s = self.ota_profiles_tree.selection()
        if not s:
            return self.dialogs.showinfo("提示", "请先选择一个固件版本。", parent=self.firmware_manager)
        index = self.ota_profiles_tree.index(s[0])
        profile = self.ota_profile["profiles"][index]
        win = tk.Toplevel(self.firmware_manager)
        win.title("修改固件信息")
        center_dialog(self.root, win, 560, 300)
        win.configure(bg="#07111f")
        entries = {}
        win.grab_set()
        form = tk.Frame(win, bg="#0d1b2d")
        form.pack(fill="x", padx=18, pady=18)
        for i, (key, label) in enumerate(
            (("version", "版本号"), ("url", "固件 URL"), ("size", "文件大小（字节）"), ("crc", "CRC32"))
        ):
            tk.Label(form, text=label, fg="#89a0b8", bg="#0d1b2d").grid(
                row=i, column=0, sticky="w", padx=12, pady=7
            )
            ent = tk.Entry(
                form, bg="#071625", fg="#e7f0fb", insertbackground="white", relief="flat", width=45
            )
            ent.grid(row=i, column=1, padx=12, pady=7)
            ent.insert(0, str(profile.get(key, "")))
            entries[key] = ent

        def save_edit():
            vals = {k: e.get().strip() for k, e in entries.items()}
            self.store_profile(vals, win, index)

        bar = tk.Frame(win, bg="#07111f")
        bar.pack(fill="x", padx=18)
        tk.Button(
            bar,
            text="保存修改",
            command=save_edit,
            bg="#266fbd",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left")
        tk.Button(
            bar,
            text="返回",
            command=win.destroy,
            bg="#38536b",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left", padx=8)

    def save_ota_file(self, data, parent):
        try:
            storage.save_json(self.ota_file, data)
        except (OSError, ValueError) as exc:
            self.dialogs.showerror("固件信息保存失败", str(exc), parent=parent)
            return False
        self.ota_profile = data
        return True

    def select_ota_profile(self):
        if not self.valid_target(self.ota_target):
            return
        s = self.ota_profiles_tree.selection()
        if not s:
            return self.dialogs.showinfo("提示", "请先选择一个固件版本。", parent=self.firmware_manager)
        profile = self.ota_profile["profiles"][self.ota_profiles_tree.index(s[0])]
        data = dict(self.ota_profile, last_selected=profile["version"])
        if not self.save_ota_file(data, self.firmware_manager):
            return
        self.firmware_manager.destroy()
        self.firmware_manager = None
        self.open_ota_form(profile)

    def open_ota_form(self, profile):
        d, sn = self.ota_target
        self.ota_finished = False
        win = tk.Toplevel(self.root)
        self.ota_window = win
        win.title("OTA升级 · " + d.get("name", "设备"))
        center_dialog(self.root, win, 680, 375)
        win.configure(bg="#07111f")
        win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW", self.close_ota)
        tk.Label(
            win, text="OTA参数确认", fg="#e7f0fb", bg="#07111f", font=("Segoe UI", 16, "bold")
        ).pack(anchor="w", padx=20, pady=(18, 4))
        tk.Label(win, text="网关 SN：" + d["sn"], fg="#89a0b8", bg="#07111f").pack(
            anchor="w", padx=20, pady=(0, 12)
        )
        form = tk.Frame(win, bg="#0d1b2d", highlightbackground="#1d3853", highlightthickness=1)
        form.pack(fill="x", padx=18, pady=4)
        self.ota_entries = {}
        for i, (key, label) in enumerate(
            (("version", "版本号"), ("url", "固件 URL"), ("size", "文件大小（字节）"), ("crc", "CRC32"))
        ):
            tk.Label(form, text=label, fg="#89a0b8", bg="#0d1b2d").grid(
                row=i, column=0, sticky="w", padx=12, pady=9
            )
            ent = tk.Entry(
                form,
                bg="#071625",
                fg="#e7f0fb",
                readonlybackground="#071625",
                disabledforeground="#e7f0fb",
                relief="flat",
                width=42,
            )
            ent.grid(row=i, column=1, sticky="ew", padx=12, pady=9)
            ent.insert(0, profile.get(key, ""))
            ent.configure(state="readonly")
            self.ota_entries[key] = ent
        form.grid_columnconfigure(1, weight=1)
        self.ota_status = tk.Label(
            win, text="确认参数无误后点击开始OTA升级网关", fg="#89a0b8", bg="#07111f"
        )
        self.ota_status.pack(anchor="w", padx=20, pady=(12, 8))
        buttons = tk.Frame(win, bg="#07111f")
        buttons.pack(fill="x", padx=20, pady=8)
        self.ota_button_bar = buttons
        tk.Button(
            buttons,
            text="开始 OTA",
            command=self.start_ota,
            bg="#8a4fb3",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="返回选择固件",
            command=self.return_to_firmware_manager,
            bg="#527b9c",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left", padx=(0, 8))
        tk.Button(
            buttons,
            text="取消",
            command=self.close_ota,
            bg="#38536b",
            fg="white",
            relief="flat",
            padx=14,
            pady=7,
        ).pack(side="left")

    def return_to_firmware_manager(self):
        if self.ota_mid is not None:
            return
        self.close_ota()
        self.open_ota(self.ota_target)

    def start_ota(self):
        if not self.ota_window or self.ota_finished or self.ota_mid is not None:
            return
        if not self.confirm_target(self.ota_target, self.ota_window, "OTA 升级"):
            return
        values = {k: e.get().strip() for k, e in self.ota_entries.items()}
        if not self.validate_ota(values, self.ota_window):
            return
        if re.fullmatch("[0-9]{8}", values["crc"]):
            if not self.dialogs.askokcancel(
                "确认 CRC32 进制",
                "网关会把这 8 位纯数字按十进制解析。若是十六进制，请返回修改并添加 0x 前缀。确认按十进制继续？",
                parent=self.ota_window,
                default="cancel",
            ):
                return
        d, self.ota_sn = self.ota_target
        self.ota_download_ok = False
        self.ota_verify_ok = False
        self.ota_finished = False
        self.ota_status.configure(text="正在 OTA %s 网关，请稍等…" % d["sn"], fg="#ffc857")
        for w in self.ota_window.winfo_children():
            if isinstance(w, tk.Frame):
                for child in w.winfo_children():
                    if isinstance(child, tk.Button):
                        child.configure(state="disabled")
        payload = {k: values[k] for k in ("url", "size", "crc")}
        try:
            self.ota_mid = self.send_request(self.ota_sn, "s2", "ota", payload, "ota", "OTA")
        except Exception as e:
            self.ota_finish(False, "发送失败：" + str(e))

    def ota_finish(self, success, text):
        if self.ota_window is None or self.ota_finished or not self.ota_window.winfo_exists():
            return
        self.ota_finished = True
        self.end_request(str(self.ota_mid))
        self.ota_mid = None
        self.ota_status.configure(
            text=("OTA 成功：" + text) if success else ("OTA 升级失败：" + text),
            fg="#4fe0a2" if success else "#ff6b7a",
        )
        for w in self.ota_window.winfo_children():
            if isinstance(w, tk.Frame):
                for child in w.winfo_children():
                    if isinstance(child, tk.Button):
                        child.configure(state="disabled")
        tk.Button(
            self.ota_button_bar,
            text="确认",
            command=self.close_ota,
            bg="#266fbd",
            fg="white",
            relief="flat",
            padx=18,
            pady=7,
        ).pack(side="right", padx=(8, 24))

    def close_ota(self):
        if self.ota_mid is not None:
            return self.dialogs.showwarning(
                "OTA 进行中",
                "指令已发送，关闭窗口无法取消网关升级。请等待应答或超时。",
                parent=self.ota_window,
            )
        if self.ota_window is not None and self.ota_window.winfo_exists():
            self.ota_window.destroy()
        self.end_request(str(self.ota_mid))
        self.ota_window = None
        self.ota_entries = {}
        self.ota_mid = None

    def ota_reply(self, ack, result):
        if "fail" in result:
            failed = result["fail"]
            reason = ", ".join(map(str, failed)) if isinstance(failed, list) else str(failed)
            self.ota_finish(False, reason or "未提供失败原因")
        elif result.get("success") == "all":
            if ack == "otaDownloadAck":
                self.ota_download_ok = True
            else:
                self.ota_verify_ok = True
            if self.ota_download_ok and self.ota_verify_ok:
                self.ota_finish(True, "下载与校验通过，重启后请核对固件版本")
            else:
                stage = (
                    "下载确认已收到，等待校验确认…"
                    if self.ota_download_ok
                    else "校验确认已收到，等待下载确认…"
                )
                self.ota_status.configure(text=stage, fg="#ffc857")
