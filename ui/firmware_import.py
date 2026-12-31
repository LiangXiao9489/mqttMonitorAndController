import re
import threading
import time
import tkinter as tk
import zlib
from tkinter import messagebox, ttk
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request, urlopen

from .common import center_dialog


def download_firmware(url,cancel,progress):
    parts=urlsplit(url)
    if (parts.scheme not in ("http","https") or not parts.hostname or parts.port==0
            or re.search(r"[\s\x00-\x1f\\]",url)):
        raise ValueError("请输入完整的 HTTP 或 HTTPS 固件地址。")
    request=Request(url,headers={"Accept-Encoding":"identity"})
    with urlopen(request,timeout=15) as response:
        if response.status!=200 or urlsplit(response.geturl()).scheme not in ("http","https"):
            raise ValueError("未收到完整的 HTTP 文件响应。")
        headers=response.headers
        mime=headers.get_content_type()
        if mime in ("text/html","application/xml","text/xml","application/json") or headers.get("Content-Encoding","identity").lower()!="identity":
            raise ValueError("返回了网页、错误信息或压缩内容，请检查固件直链。")
        total=int(headers["Content-Length"]) if "Content-Length" in headers else None
        path=unquote(parts.path.split("/")[-1])
        name=headers.get_filename() or path or unquote(urlsplit(response.geturl()).path.split("/")[-1])
        name=re.split(r"[/\\]",name)[-1].strip()
        version=re.sub(r"(?i)\.bin$","",name).strip()
        size=crc=0
        prefix=b""
        progress(0,total)
        last=0
        while not cancel.is_set():
            block=response.read1(65536)
            if not block:break
            if len(prefix)<512:
                prefix+=block[:512-len(prefix)]
            size+=len(block)
            crc=zlib.crc32(block,crc)
            if time.monotonic()-last>=0.1:
                progress(size,total)
                last=time.monotonic()
        if cancel.is_set():return None
        if not size or (total is not None and total!=size):
            raise ValueError("文件为空或下载不完整，请检查链接后重试。")
        if prefix.lstrip(b"\xef\xbb\xbf \r\n\t").lower().startswith((b"<html",b"<!doctype",b"<?xml",b"<error",b'{"')):
            raise ValueError("下载内容疑似错误页面，请检查链接或签名有效期。")
        checksum=f"{crc:08X}"
        if checksum.isdigit():checksum="0x"+checksum
        return dict(version=version,url=url,size=str(size),crc=checksum)


class FirmwareImport(tk.Toplevel):
    def __init__(self,app):
        super().__init__(app.firmware_manager)
        self.withdraw()
        self.app=app
        self.title("从 URL 导入固件")
        self.transient(app.firmware_manager)
        self.configure(bg="#07111f",padx=20,pady=16)
        self.columnconfigure(0,weight=1,minsize=540)
        self.cancelled=threading.Event()
        self.result=None
        self.busy=False
        self.protocol("WM_DELETE_WINDOW",self.destroy)
        self.bind("<Escape>",lambda e:self.destroy())
        tk.Label(self,text="固件 URL",bg="#07111f",fg="#62daff",font=("Microsoft YaHei UI",11,"bold")).grid(row=0,column=0,sticky="w")
        self.url=tk.StringVar()
        self.entry=tk.Entry(self,textvariable=self.url,bg="#10243a",fg="white",insertbackground="white",
                            disabledbackground="#10243a",disabledforeground="#99b3ce",relief="flat")
        self.entry.grid(row=1,column=0,sticky="ew",pady=8,ipady=6)
        self.url.trace_add("write",self.reset)
        self.parse=tk.Button(self,text="解析固件",command=self.start,bg="#266fbd",fg="white",relief="flat",padx=14,pady=6)
        self.parse.grid(row=2,column=0,sticky="w")
        self.bar=ttk.Progressbar(self)
        self.bar.grid(row=3,column=0,sticky="ew",pady=(14,4))
        self.status=tk.Label(self,text="输入固件下载地址后点击解析固件",fg="#99b3ce",bg="#07111f")
        self.status.grid(row=4,column=0,sticky="w")
        self.details=tk.Frame(self,bg="#0d1b2d",padx=10,pady=8)
        self.details.columnconfigure(1,weight=1)
        self.fields={}
        for i,(key,label) in enumerate((("version","固件名称 / 版本号"),("size","文件大小（字节）"),("crc","CRC32"))):
            tk.Label(self.details,text=label,bg="#0d1b2d",fg="#99b3ce").grid(row=i,column=0,sticky="w",padx=6)
            var=self.fields[key]=tk.StringVar()
            tk.Entry(self.details,textvariable=var,state="normal" if i==0 else "readonly",
                     bg="#071625",readonlybackground="#071625",fg="white",insertbackground="white",
                     relief="flat").grid(row=i,column=1,sticky="ew",padx=6,pady=5,ipady=4)
        buttons=tk.Frame(self,bg="#07111f")
        buttons.grid(row=6,column=0,sticky="ew",pady=(14,0))
        self.save=tk.Button(buttons,text="保存固件",state="disabled",command=self.commit,bg="#266fbd",fg="white",relief="flat",padx=14,pady=7)
        self.save.pack(side="left")
        tk.Button(buttons,text="取消",command=self.destroy,bg="#38536b",fg="white",relief="flat",padx=14,pady=7).pack(side="left",padx=8)
        center_dialog(app.root,self)
        self.deiconify()
        self.grab_set()
        self.entry.focus_set()

    def reset(self,*args):
        self.result=None
        self.details.grid_remove()
        self.save.configure(state="disabled")
        self.bar.stop()
        self.bar.configure(mode="determinate",value=0,maximum=100)
        self.status.configure(text="请解析当前链接",fg="#99b3ce")

    def start(self):
        if self.busy:return
        self.reset()
        self.busy=True
        url=quote(self.url.get().strip(),safe=":/?#[]@!$&'()*+,;=%")
        self.entry.configure(state="disabled")
        self.parse.configure(state="disabled")
        self.status.configure(text="正在连接固件服务器…",fg="#ffc857")
        self.bar.configure(mode="indeterminate")
        self.bar.start(12)
        threading.Thread(target=self.worker,args=(url,),daemon=True).start()

    def worker(self,url):
        def progress(size,total):
            self.app.post(0,self.progress,size,total)
        try:
            data=download_firmware(url,self.cancelled,progress)
        except HTTPError as exc:
            exc.close()
            error=f"服务器返回 HTTP {exc.code}，请检查链接及访问权限。"
        except (URLError,TimeoutError,OSError) as exc:
            error=f"下载失败，请检查网络或链接。\n{getattr(exc,'reason',exc)}"
        except Exception as exc:
            error=str(exc)
        else:
            self.app.post(0,self.finish,data,None)
            return
        self.app.post(0,self.finish,None,error)

    def progress(self,size,total):
        if self.cancelled.is_set():return
        if total:
            self.bar.stop()
            self.bar.configure(mode="determinate",maximum=total,value=size)
        suffix=f" / {total:,} 字节（{size/total:.0%}）" if total else " 字节"
        self.status.configure(text=f"正在下载并计算 CRC32 · {size:,}"+suffix)

    def finish(self,data,error):
        if self.cancelled.is_set():return
        self.busy=False
        self.bar.stop()
        self.entry.configure(state="normal")
        self.parse.configure(state="normal")
        if error or not data:
            self.reset()
            self.status.configure(text="解析失败，请检查链接后重试",fg="#ff6b7a")
            return messagebox.showerror("固件解析失败",error or "未获取固件",parent=self)
        self.result=data
        for key,var in self.fields.items():var.set(data[key])
        self.details.grid(row=5,column=0,sticky="ew",pady=(10,0))
        self.bar.configure(mode="determinate",maximum=100,value=100)
        self.status.configure(text="✓ 解析成功，确认固件名称后即可保存",fg="#4fe0a2")
        self.save.configure(state="normal")

    def commit(self):
        if self.busy or not self.result:return
        values=dict(self.result,version=self.fields["version"].get().strip())
        self.app.store_profile(values,self)

    def destroy(self):
        self.cancelled.set()
        self.bar.stop()
        super().destroy()
