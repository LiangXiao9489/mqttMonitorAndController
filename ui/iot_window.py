import json
import re
import tkinter as tk
from collections import deque
from tkinter import ttk

from .common import LOG_LIMIT, center_dialog


def iot_topic(device):
    project=device.get("project_id")
    if (device.get("online") and isinstance(project,str) and project!="needSetProjectId"
            and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",project)):
        return "/d/"+project

class IotWindow(tk.Toplevel):
    def __init__(self,app,device,password):
        super().__init__(app.root)
        self.app,self.device,self.sn,self.password=app,device,device["sn"],password
        self.link=None
        self.records=deque(maxlen=LOG_LIMIT)
        self.visible=deque()
        self.only_sn=tk.BooleanVar(self,False)
        self.follow=tk.BooleanVar(self,True)
        self.title("IOT 消息流 · "+self.sn)
        self.configure(bg="#0d1b2d")
        center_dialog(app.root,self,820,570)
        self.minsize(580,340)
        head=tk.Frame(self,bg="#0d1b2d")
        head.pack(fill="x",padx=16,pady=(12,6))
        tk.Label(head,text="IOT 消息流",bg="#0d1b2d",fg="#e7f0fb",font=("Segoe UI",14,"bold")).pack(side="left")
        tk.Button(head,text="清屏",command=self.clear,bg="#26384b",fg="#e7f0fb",relief="flat",padx=8,pady=3).pack(side="right")
        for text,var,fn in [("自动滚动",self.follow,None),("仅当前网关",self.only_sn,self.render)]:
            tk.Checkbutton(head,text=text,variable=var,command=fn,bg="#0d1b2d",fg="#c7dded",
                           selectcolor="#102238",activebackground="#0d1b2d",activeforeground="white").pack(side="right",padx=7)
        self.caption=tk.Label(self,bg="#0d1b2d",fg="#62daff",anchor="w")
        self.caption.pack(fill="x",padx=16)
        self.notice=tk.Label(self,bg="#0d1b2d",anchor="w")
        self.notice.pack(fill="x",padx=16,pady=(3,8))
        panel=tk.Frame(self,bg="#102238")
        panel.pack(fill="both",expand=True,padx=10,pady=(0,10))
        self.log=tk.Text(panel,bg="#102238",fg="#9eb8cf",padx=6,pady=6,relief="flat",
                         font=("Consolas",10),wrap="char",state="disabled")
        scroll=ttk.Scrollbar(panel,command=self.log.yview)
        scroll.pack(side="right",fill="y")
        self.log.configure(yscrollcommand=scroll.set)
        self.log.pack(side="left",fill="both",expand=True)
        self.protocol("WM_DELETE_WINDOW",self.destroy)
        self.sync()
        self.timer=self.after(100,self.poll)

    def sync(self):
        topic=iot_topic(self.device)
        if self.link and self.link.topic==topic:return
        if self.link:
            self.link.close()
            self.link=None
            self.clear()
        self.caption.configure(text=self.sn+"   ·   "+(topic or "等待网关上线并读取项目 ID"))
        self.log.configure(bg="#102238" if topic else "#18212c")
        if not topic:
            self.notice.configure(text="已暂停订阅",fg="#8193ad")
            return
        self.link=self.app.create_iot_subscription(topic,self.password)
        self.notice.configure(text=self.link.status,fg="#ffc562")
        self.link.start()

    def poll(self):
        link=self.link
        if link:
            self.notice.configure(text=link.status,fg="#4fe0a2" if link.sock else "#ffc562")
            for _ in range(40):
                try:record=link.inbox.popleft()
                except IndexError:break
                self.records.append(record)
                self.append(record)
        self.timer=self.after(100,self.poll)

    def append(self,record):
        ts,topic,raw=record
        if self.only_sn.get():
            try:obj=json.loads(raw)
            except (ValueError,RecursionError):return
            if not isinstance(obj,dict) or not isinstance(obj.get("d"),dict) or self.sn not in obj["d"]:return
        self.log.configure(state="normal")
        if self.visible:self.log.insert("end","─"*48+"\n")
        self.log.insert("end",ts+"  "+topic+"  "+raw+"\n")
        self.visible.append(raw.count("\n")+1)
        if len(self.visible)>LOG_LIMIT:
            self.log.delete("1.0",f"{self.visible.popleft()+2}.0")
        self.log.configure(state="disabled")
        if self.follow.get():self.log.see("end")

    def render(self):
        self.log.configure(state="normal")
        self.log.delete("1.0","end")
        self.log.configure(state="disabled")
        self.visible.clear()
        for record in self.records:self.append(record)

    def clear(self):
        if self.link:self.link.inbox.clear()
        self.records.clear()
        self.render()

    def destroy(self):
        if self.link:self.link.close()
        if getattr(self,"timer",None):self.after_cancel(self.timer)
        self.app.iot_windows.pop(self.sn,None)
        super().destroy()
