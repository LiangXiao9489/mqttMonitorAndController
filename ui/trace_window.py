import csv
import re
import time
import tkinter as tk
from collections import deque
from tkinter import filedialog, ttk


TRACE_KEYS=("modbus_trace_enable","modbus_trace_port","modbus_trace_minutes")
TRACE_PORTS={"both":"U1 + U2","u1":"U1 下行","u2":"U2 上行"}
TRACE_KINDS={"poll":"轮询","write":"写入","slave":"从站"}
TRACE_STATUS={"ok":"正常","timeout":"超时","frame_timeout":"帧未结束","crc_error":"CRC 错误",
              "length_error":"长度错误","addr_error":"地址错误","fc_error":"功能码错误",
              "exception":"异常应答","param_error":"参数错误","exception_error":"异常码错误",
              "decode_error":"解码失败","send_error":"发送失败","ignored":"非本机地址",
              "broadcast":"广播","no_reply":"无应答"}


class TraceHistory:
    """每个 SN 独立缓存。仅统计实际收到的交互，分包中的汇总字段不重复累加。"""
    def __init__(self):
        self.rows=deque(maxlen=2000)
        self.pending={}
        self.recent=deque(maxlen=128)
        self.version=0
        self.clear()

    def clear(self):
        self.rows.clear();self.pending.clear();self.recent.clear()
        self.total=self.errors=self.timeouts=self.crc=self.missing=self.dropped=self.invalid=0
        self.version+=1

    def receive(self,obj):
        now=time.monotonic()
        self.expire(now)
        try:
            if not isinstance(obj,dict) or obj.get("cmd")!="modbusTrace":raise ValueError
            kind=obj["kind"]
            if kind not in TRACE_KINDS or obj["port"]!=("u2" if kind=="slave" else "u1"):raise ValueError
            seq,part,parts,ts=obj["seq"],obj["part"],obj["parts"],obj["ts"]
            dropped=obj.get("dropped",0)
            if any(type(n)!=int or not 0<=n<2**53 for n in (seq,part,parts,ts,dropped)):raise ValueError
            if not 1<=part<=parts<=12:raise ValueError
            frames=obj["frames"]
            if not isinstance(frames,list) or not 1<=len(frames)<=4:raise ValueError
            rows=[]
            for frame in frames:
                if not isinstance(frame,dict) or frame["status"] not in TRACE_STATUS:raise ValueError
                if any(not isinstance(frame[k],str) or not re.fullmatch(r"(?:[a-fA-F0-9]{2}){0,256}",frame[k]) for k in ("tx","rx")):raise ValueError
                row={k:frame[k] for k in ("status","rx","tx")}
                for k in ("ts","tick_ms","ms","dev","fc","addr","qty","err","exception"):
                    if k in frame:
                        if type(frame[k])!=int or not 0<=frame[k]<2**53:raise ValueError
                        row[k]=frame[k]
                if "tick_ms" not in row or "ms" not in row:raise ValueError
                row.setdefault("ts",ts)
                number=obj.get("round","")
                row.update(kind=kind,port=obj["port"],seq=seq,part=part,parts=parts,
                           round=number if type(number)==int else "",truncated=frame.get("truncated") is True)
                rows.append(row)
            key=(ts,seq,kind)
            if key in self.recent:return
            if key not in self.pending and len(self.pending)>=32:self.finish(next(iter(self.pending)))
            batch=self.pending.setdefault(key,(now,parts,dropped,{}))
            if batch[1:3]!=(parts,dropped):raise ValueError
            batch[3].setdefault(part,rows)
            if len(batch[3])==parts:self.finish(key)
        except (ValueError,TypeError,KeyError):
            self.invalid+=1;self.version+=1

    def expire(self,now):
        for key,batch in list(self.pending.items()):
            if now-batch[0]>=3:self.finish(key)

    def finish(self,key):
        _,parts,dropped,chunks=self.pending.pop(key)
        self.recent.append(key)
        self.missing+=parts-len(chunks)
        self.dropped+=dropped
        for part in sorted(chunks):
            for row in chunks[part]:
                status=row["status"]
                row["error"]=status not in ("ok","ignored","broadcast") or row["truncated"]
                row["incomplete"]=parts!=len(chunks)
                self.total+=1
                self.errors+=row["error"]
                self.timeouts+=status in ("timeout","frame_timeout")
                self.crc+=status=="crc_error"
                self.rows.append(row)
        self.version+=1


def trace_lines(row):
    t=row["ts"]
    stamp=time.strftime("%m-%d %H:%M:%S",time.localtime(t)) if 1600000000<=t<4102444800 else "未校时"
    label=TRACE_KINDS[row["kind"]]+(f' #{row["round"]}' if row["round"]!="" else "")
    status=TRACE_STATUS[row["status"]]
    if "exception" in row:status+=f' 0x{row["exception"]:02X}'
    if "err" in row:status+=f'  解析码 0x{row["err"]:02X}'
    if row["truncated"]:status+="  帧已截断"
    if row["incomplete"]:status+="  批次缺包"
    yield ("error" if row["error"] else "meta",
           f'{stamp}  +{row["tick_ms"]}ms   {row["port"].upper()} {label}   从站 {row.get("dev","—")}   '
           f'FC {format(row["fc"],"02X") if "fc" in row else "—"}   地址 {row.get("addr","—")} × {row.get("qty","—")}   '
           f'{row["ms"]}ms   {status}\n')
    for side in (("tx","rx") if row["port"]=="u1" else ("rx","tx")):
        if row[side]:
            yield side,"    "+side.upper()+"  "+bytes.fromhex(row[side]).hex(" ").upper()+"\n"


def export_trace(path,sn,rows,csv_mode):
    with open(path,"w",encoding="utf-8-sig",newline="") as out:
        if csv_mode:
            keys="port kind round seq part parts ts tick_ms ms dev fc addr qty status err exception truncated incomplete tx rx".split()
            writer=csv.writer(out)
            writer.writerow(["SN",*keys])
            for row in rows:writer.writerow([sn,*[row.get(k,"") for k in keys]])
        else:
            out.write("Modbus RTU    SN "+sn+"\n")
            for row in rows:
                for _,line in trace_lines(row):out.write(line)
                out.write("\n")


class TraceWindow(tk.Toplevel):
    def __init__(self,app,target,history):
        super().__init__(app.root)
        self.app,self.target,self.history=app,target,history
        d,self.sn=target
        self.title(f'Modbus 远程抓包  ·  {d["name"]}  ·  {self.sn}')
        self.geometry("1140x730");self.minsize(960,510)
        self.configure(bg="#091522",padx=16,pady=14)
        self.rendered=-1;self.last_config=None;self.timer=None
        self.paused=False
        self.port=tk.StringVar(self,TRACE_PORTS["both"])
        self.view_port=tk.StringVar(self,"全部")
        self.minutes=tk.StringVar(self,"10")
        self.filters={k:tk.BooleanVar(self,k!="errors") for k in ("tx","rx","errors","follow")}

        def bar():
            frame=tk.Frame(self,bg="#091522")
            frame.pack(fill="x",pady=(0,8))
            return frame
        def label(parent,text,color="#abc4db",size=10):
            w=tk.Label(parent,text=text,fg=color,bg=parent["bg"],font=("Microsoft YaHei UI",size))
            w.pack(side="left",padx=(0,8))
            return w
        def button(parent,text,command,color="#24405b"):
            w=tk.Button(parent,text=text,command=command,bg=color,fg="white",relief="flat",
                        activebackground="#345675",activeforeground="white",padx=12,pady=5)
            w.pack(side="left",padx=(0,6))
            return w

        top=bar()
        self.state_label=tk.Label(top,bg=top["bg"],font=("Microsoft YaHei UI",11,"bold"))
        self.state_label.pack(side="right")
        label(top,"Modbus RTU","#54d6ff",14)
        label(top,self.sn,"#e7f0fb",12)
        label(top,d["name"][:24])
        controls=bar()
        label(controls,"采集串口")
        ttk.Combobox(controls,textvariable=self.port,values=list(TRACE_PORTS.values()),state="readonly",width=11).pack(side="left",padx=(0,16))
        label(controls,"时长（分钟）")
        ttk.Spinbox(controls,from_=1,to=60,width=5,textvariable=self.minutes).pack(side="left",padx=(0,18))
        self.start_button=button(controls,"开始抓包",lambda:self.control(True),"#167765")
        self.stop_button=button(controls,"停止抓包",lambda:self.control(False),"#863749")
        self.read_button=button(controls,"读取状态",self.query)
        self.note=label(bar(),"")
        tools=bar()
        picker=ttk.Combobox(tools,textvariable=self.view_port,values=("全部","U1","U2"),state="readonly",width=5)
        picker.pack(side="left",padx=(0,6))
        picker.bind("<<ComboboxSelected>>",lambda _:self.invalidate())
        for key,title,color in (("tx","TX 发送","#6ebdff"),("rx","RX 接收","#58dfac"),
                                ("errors","仅异常","#ff8991"),("follow","自动滚动","#d6e4f0")):
            tk.Checkbutton(tools,text=title,variable=self.filters[key],command=self.invalidate,
                           bg=tools["bg"],fg=color,selectcolor="#112a40",activebackground=tools["bg"],
                           activeforeground=color).pack(side="left",padx=(0,8))
        self.pause_button=button(tools,"暂停显示",self.pause)
        button(tools,"清空",self.clear)
        button(tools,"导出 TXT",lambda:self.export(False))
        button(tools,"导出 CSV",lambda:self.export(True))
        self.summary=tk.Label(self,bg=self["bg"],fg="#e7f0fb",anchor="w",font=("Microsoft YaHei UI",10))
        self.summary.pack(side="bottom",fill="x",pady=(8,0))
        tk.Label(self,text="网关视角  ·  +ms 为开机计时  ·  按批次到达顺序显示最近 300 条  ·  导出最近 2000 条完整记录  ·  关闭窗口后网关仍按时限抓包",
                 anchor="w",fg="#90adc6",bg=self["bg"]).pack(side="bottom",fill="x",pady=(8,0))
        panel=tk.Frame(self,bg="#102238");panel.pack(fill="both",expand=True)
        self.log=tk.Text(panel,bg=panel["bg"],fg="white",font=("Consolas",11),wrap="char",
                         state="disabled",relief="flat",padx=12,pady=8,selectbackground="#285880")
        scroll=ttk.Scrollbar(panel,command=self.log.yview)
        scroll.pack(side="right",fill="y")
        self.log.configure(yscrollcommand=scroll.set)
        self.log.pack(side="left",fill="both",expand=True)
        for tag,color in (("tx","#6ebdff"),("rx","#58dfac"),("meta","#cedceb"),("error","#ff7b89")):
            self.log.tag_configure(tag,foreground=color,spacing1=7 if tag in ("meta","error") else 1)
        self.refresh()

    def destroy(self):
        if self.timer:self.after_cancel(self.timer)
        self.app.trace_windows.pop(self.sn,None)
        super().destroy()

    def notice(self,text,error=False):
        self.note.configure(text=text,fg="#ff8991" if error else "#7cd7be")

    def query(self):
        if self.app.valid_target(self.target):
            self.send("call",{"ts":list(TRACE_KEYS)},"trace_read","读取抓包状态")

    def control(self,start):
        if not self.app.valid_target(self.target):return
        values={"modbus_trace_enable":int(start)}
        if start:
            if not re.fullmatch(r"[1-9]|[1-5][0-9]|60",self.minutes.get()):
                return self.notice("抓包时长应为 1～60 的整数分钟",True)
            values["modbus_trace_minutes"]=int(self.minutes.get())
            values["modbus_trace_port"]=next(k for k,v in TRACE_PORTS.items() if v==self.port.get())
        self.send("set",values,"trace_set","开启抓包" if start else "停止抓包")

    def send(self,cmd,values,kind,label):
        if self.busy():return
        try:self.app.send_request(self.sn,"s2",cmd,values,kind,label)
        except Exception as exc:return self.notice(str(exc),True)
        self.notice(label+"，等待网关确认…")

    def busy(self):
        return any(r["sn"]==self.sn and r["kind"] in ("trace_read","trace_set") for r in self.app.pending.values())

    def invalidate(self):
        self.rendered=-1

    def pause(self):
        self.paused=not self.paused
        self.pause_button.configure(text="继续显示" if self.paused else "暂停显示")
        self.invalidate()

    def clear(self):
        self.history.clear()
        self.render()

    def export(self,csv_mode):
        rows=list(self.history.rows)
        if not rows:return self.notice("暂无可导出的交互记录",True)
        ext=".csv" if csv_mode else ".txt"
        path=filedialog.asksaveasfilename(parent=self,defaultextension=ext,
                initialfile=f'{self.sn}_{time.strftime("%Y%m%d_%H%M%S")}{ext}',
                filetypes=[("CSV" if csv_mode else "文本","*"+ext)])
        if not path:return
        try:export_trace(path,self.sn,rows,csv_mode)
        except OSError as exc:return self.notice(str(exc),True)
        self.notice(f"已导出 {len(rows)} 条交互记录  ·  {path}")

    def render(self):
        h=self.history
        before=self.log.yview()[0]
        self.log.configure(state="normal");self.log.delete("1.0","end")
        flags={k:v.get() for k,v in self.filters.items()}
        port=self.view_port.get().lower()
        rows=[row for row in h.rows if port in ("全部",row["port"]) and (not flags["errors"] or row["error"])]
        chunks=[]
        for row in rows[-300:]:
            for tag,line in trace_lines(row):
                if flags.get(tag,True):chunks.extend((line,tag))
        if chunks:self.log.insert("end",*chunks)
        else:self.log.insert("end","暂无符合条件的记录" if h.total else "等待 Modbus 交互…","meta")
        self.log.configure(state="disabled")
        self.log.yview_moveto(1 if flags["follow"] else before)
        self.rendered=h.version

    def refresh(self):
        d=self.target[0]
        enabled,port,minutes=(str(d.get(k,"")) for k in TRACE_KEYS)
        if (port,minutes)!=self.last_config:
            if port in TRACE_PORTS:self.port.set(TRACE_PORTS[port])
            if minutes.isdecimal() and len(minutes)<=2 and 1<=int(minutes)<=60:self.minutes.set(minutes)
            self.last_config=(port,minutes)
        main=self.app.mqtt.business.get(self.sn)
        capture=self.app.mqtt.capture.get(self.sn)
        denied=capture and self.sn in capture.trace_denied
        if not main or not main.sock:state,color="MQTT 未连接","#ffc857"
        elif not capture or not capture.sock:state,color="抓包通道未连接","#ffc857"
        elif denied:state,color="/d4 订阅被拒绝","#ff8991"
        elif not d.get("online"):state,color="网关离线","#ffc857"
        elif enabled=="1":state,color=f"● 抓包中   {TRACE_PORTS.get(port,'')}   {minutes} 分钟","#58dfac"
        elif enabled=="0" and port in TRACE_PORTS:state,color="已停止","#abc4db"
        else:state,color="状态未知","#ffc857"
        self.state_label.configure(text=state,fg=color)
        busy=self.busy()
        for button in (self.start_button,self.stop_button,self.read_button):
            disabled=busy or (button==self.start_button and (denied or not capture or not capture.sock))
            button.configure(state="disabled" if disabled else "normal")
        self.start_button.configure(text="重新计时" if enabled=="1" else "开始抓包")
        h=self.history
        h.expire(time.monotonic())
        self.summary.configure(text=f"累计 {h.total} 次    异常 {h.errors}    超时 {h.timeouts}    CRC 错误 {h.crc}    "
                              f"网关丢帧 {h.dropped}    缺失分包 {h.missing}    无效消息 {h.invalid}    缓存 {len(h.rows)}")
        if not self.paused and self.rendered!=h.version:self.render()
        self.timer=self.after(300,self.refresh)
