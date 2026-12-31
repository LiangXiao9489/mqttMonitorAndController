import json
import re
import time
import tkinter as tk
from collections import Counter
from tkinter import filedialog, messagebox, ttk

from core.mqtt_client import iot_topic
from core.utils import normalize_value, project_name
from .common import center_dialog
from .trace_window import TRACE_PORTS, TRACE_STATUS, TraceHistory


class DiagnosticWindow(tk.Toplevel):
    """一次诊断只使用自己的查询应答、抓包副本和临时只读订阅。"""
    items=("MQTT 连接","网关在线","参数查询","4G 信号","点表配置","设备查询","点位质量","Modbus 通信","公司 IOT")
    colors={"正常":"#4fe0a2","异常":"#ff8490","注意":"#ffca73","未验证":"#a2b6ce",
            "未启用":"#a2b6ce","检测中":"#62daff"}
    observe_seconds=8

    def __init__(self,app,target):
        super().__init__(app.root)
        self.app=app
        self.device,self.sn=target
        self.timer=self.iot=None
        self.running=False
        self.pending={}
        self.title("一键故障诊断 · "+self.sn)
        self.configure(bg="#07111f",padx=18,pady=16)
        self.transient(app.root)
        center_dialog(app.root,self,820,620)
        self.minsize(580,420)
        self.protocol("WM_DELETE_WINDOW",self.destroy)
        self.caption=tk.Label(self,bg=self["bg"],fg="#e7f0fb",font=("Microsoft YaHei UI",14,"bold"),anchor="w")
        self.caption.pack(fill="x")
        self.status=tk.Label(self,bg=self["bg"],fg="#9eb8cf",anchor="w")
        self.status.pack(fill="x",pady=(5,10))
        bar=tk.Frame(self,bg=self["bg"])
        bar.pack(side="bottom",fill="x",pady=(12,0))
        def button(text,cmd,color):
            widget=tk.Button(bar,text=text,command=cmd,bg=color,fg="white",relief="flat",padx=14,pady=6)
            widget.pack(side="right",padx=(8,0))
            return widget
        button("关闭",self.destroy,"#264660")
        self.action=button("停止诊断",self.toggle,"#266fbd")
        self.save_button=button("导出 TXT",self.export,"#167765")
        tk.Label(bar,text="只读查询  ·  不更改抓包开关",bg=self["bg"],fg="#9eb8cf").pack(side="left")
        panel=tk.Frame(self,bg="#102238")
        panel.pack(fill="both",expand=True)
        self.log=tk.Text(panel,bg=panel["bg"],fg="#d6e4f0",font=("Microsoft YaHei UI",10),
                         wrap="char",padx=14,pady=10,spacing1=5,spacing3=5,relief="flat",state="disabled")
        scroll=ttk.Scrollbar(panel,command=self.log.yview)
        scroll.pack(side="right",fill="y")
        self.log.configure(yscrollcommand=scroll.set)
        self.log.pack(side="left",fill="both",expand=True)
        for state,color in self.colors.items():self.log.tag_configure(state,foreground=color)
        self.log.tag_configure("title",foreground="#e7f0fb",font=("Microsoft YaHei UI",10,"bold"))

    def result(self,key,state,detail,tip=""):
        self.results[key]=(state,detail,tip)

    def start(self):
        if self.running or not self.app.valid_target((self.device,self.sn)):return
        self.running=True
        self.started=time.monotonic()
        self.stamp=time.strftime("%Y-%m-%d %H:%M:%S")
        self.caption.configure(text=f"{project_name(self.device)}  /  {self.device['name']}  ·  {self.sn}")
        self.results={key:("检测中","等待本次检查","") for key in self.items}
        self.answers={}
        self.trace=TraceHistory()
        self.config={}
        self.action.configure(text="停止诊断")
        self.save_button.configure(state="disabled")
        self.log.yview_moveto(0)
        link=self.app.mqtt.business.get(self.sn)
        if not link or not link.sock:
            self.result("MQTT 连接","异常","当前网关的业务连接尚未就绪。","检查本机网络和 MQTT 连接，等待订阅成功后重试。")
            return self.finish()
        self.result("MQTT 连接","正常","当前网关的业务连接已建立。")
        for prefix,key in (("s2","参数查询"),("s","设备查询")):
            sent=time.monotonic()
            try:mid=self.app.send_request(self.sn,prefix,"call",{"ts":[]},"diagnostic",key)
            except Exception as exc:
                self.result(key,"异常","发送失败 · "+str(exc),"检查 MQTT 连接后重试。")
            else:self.pending[str(mid)]=(key,sent)
        self.render()
        self.poll()

    def reply(self,mid,body):
        if mid not in self.pending:return
        key,sent=self.pending.pop(mid)
        if body is None:
            self.result(key,"异常","10 秒内未收到匹配的应答。","核对 SN、网关供电及网络，再检查对应主题的收发记录。")
            return
        fields={tag:item for tag,item in body.items() if isinstance(item,dict) and "v" in item and tag!="mid"}
        self.answers[key]=fields
        ms=round((time.monotonic()-sent)*1000)
        if fields:self.result(key,"正常",f"{ms} ms  ·  返回 {len(fields)} 个字段")
        else:self.result(key,"注意",f"{ms} ms  ·  已应答，未返回有效字段。","核对网关是否已配置点表及采集任务。")
        self.result("网关在线","正常","本次查询收到目标 SN 的匹配应答。")
        if key=="参数查询":
            self.config={k:v["v"] for k,v in fields.items() if str(v.get("q","1"))=="1"}
            self.check_config()
            self.start_iot()
        self.render()

    def check_config(self):
        cfg=self.config
        error=cfg.get("sys_last_error")
        reboot=normalize_value(cfg.get("sys_need_reboot"))=="1"
        if error or reboot:
            info=self.results["参数查询"][1]
            if error:info+="  ·  最近错误 "+str(error)
            if reboot:info+="  ·  参数待重启生效"
            self.result("参数查询","注意",info,"核对最近错误是否仍存在，并检查待生效的参数。")
        csq=str(cfg.get("csq",""))
        if not re.fullmatch("[0-9]{1,2}",csq) or int(csq)>31:
            self.result("4G 信号","未验证","没有有效的 CSQ 读数。")
        elif int(csq)<10:
            self.result("4G 信号","注意",f"CSQ {csq}，低于提示值 10。","检查天线和安装位置，连续观察信号变化。")
        else:self.result("4G 信号","正常","CSQ "+csq)
        number=self.app.catalog.device_table(dict(cfg,online=True))
        if not number:
            if str(cfg.get("point_table_id"))=="9999":
                self.result("点表配置","注意","网关未配置点表。","核对挂载设备型号和点表编号。")
            else:self.result("点表配置","未验证","未读到有效点表编号。")
            return
        caption=self.app.catalog.table_caption(number)
        if number not in self.app.catalog.tables:
            self.result("点表配置","注意",caption,"核对本地是否安装对应点表，当前只能分析返回的原始字段。")
            return
        if number==1:
            active=self.app.catalog.active_vfd(cfg)
            caption+="  ·  "+self.app.catalog.table_caption(active)
            if (active!=0 and active not in self.app.catalog.vfd_numbers()) or str(active)!=str(cfg.get("vfd_table_id",active)):
                self.result("点表配置","注意",caption,"核对运行中的变频器型号、配置值及本地点表。")
                return
        self.result("点表配置","正常",caption)

    def check_points(self):
        points=self.answers.get("设备查询")
        if not points:return
        cfg=dict(self.config,online=True)
        number=self.app.catalog.device_table(cfg)
        if number in self.app.catalog.tables:
            labels={t:label for t,rw,label in self.app.catalog.point_rows(cfg,number) if rw!="w"}
        else:labels={t:t for t in points}
        if not labels:return
        bad=[]; missing=[]; unknown=[]; alarms=[]
        for tag,label in labels.items():
            item=points.get(tag)
            if item is None:
                missing.append(label)
                continue
            q=str(item.get("q",""))
            value=str(item["v"])
            if q=="0":bad.append(label)
            elif q!="1" or item["v"] is None:unknown.append(label)
            elif number==11 and tag=="unit_state" and re.fullmatch("[0-9]{1,5}",value) and int(value)&512:
                alarms.append("热泵机组故障位已置位")
            elif number==11 and tag in ("ambient_temp","outlet_temp","return_temp") and value=="-9999":
                alarms.append(label+"探头故障")
            elif (number,tag) in ((1,"fault_alarm"),(2,"comm_fault")) and value=="1":
                alarms.append(label+"已触发")
        valid=len(labels)-len(bad)-len(unknown)-len(missing)
        info=[f"网关缓存有效 {valid}/{len(labels)}"]+alarms
        for title,group in (("无效 q=0",bad),("质量不明",unknown),("未返回",missing)):
            if group:info.append(f"{title} {len(group)} 项（"+"、".join(group[:4])+("…" if len(group)>4 else "")+"）")
        state="异常" if alarms or bad else "注意" if unknown or missing else "正常"
        tip="检查设备报警、点表和采集状态，结合下行抓包核对实际通信。" if state!="正常" else ""
        self.result("点位质量",state,"  ·  ".join(info),tip)

    def start_iot(self):
        topic=iot_topic(dict(self.config,online=True))
        if not topic:
            if self.config.get("project_id")=="needSetProjectId":
                self.result("公司 IOT","未启用","网关未配置公司项目 ID。")
            else:self.result("公司 IOT","未验证","未读到有效的公司项目 ID。")
            return
        password=self.app.iot_credentials()
        if not password:
            self.result("公司 IOT","未验证","无可用登录凭据。","先通过「IOT 消息流」登录，再重新诊断。")
            return
        self.iot=self.app.create_iot_subscription(topic,password)
        self.iot_started=time.monotonic()
        self.result("公司 IOT","检测中","正在监听 "+topic+"，仅匹配当前 SN。")
        try:self.iot.start()
        except RuntimeError:
            self.iot.close()
            self.iot=None
            self.result("公司 IOT","未验证","无法启动临时订阅。")

    def poll_iot(self,now):
        link=self.iot
        for _ in range(100):
            try:_,topic,raw=link.inbox.popleft()
            except IndexError:break
            try:obj=json.loads(raw)
            except (ValueError,RecursionError):continue
            data=obj.get("d") if isinstance(obj,dict) else None
            if topic==link.topic and isinstance(data,dict) and data.get(self.sn):
                self.result("公司 IOT","正常",f"{topic} 收到匹配 SN 的消息，未核实采集时间。")
                break
        if self.results["公司 IOT"][0]=="检测中":
            if now-self.iot_started<self.observe_seconds:return
            if link.sock:
                self.result("公司 IOT","未验证","订阅成功，观察期内未收到匹配 SN 的消息。","上报间隔可能超过观察期，可在 IOT 消息流中继续观察。")
            else:self.result("公司 IOT","未验证","未能确认订阅 · "+link.status,"检查公司平台连接及订阅权限。")
        link.close()
        self.iot=None
        self.render()

    def check_trace(self):
        trace=self.trace
        trace.expire(time.monotonic())
        link=self.app.mqtt.capture.get(self.sn)
        if not trace.total:
            if trace.invalid or trace.pending:
                self.result("Modbus 通信","未验证","只收到无效或不完整的抓包消息。")
            elif not link or not link.sock or self.sn in link.trace_denied:
                self.result("Modbus 通信","未验证","抓包订阅未就绪。","检查抓包连接与主题权限。")
            else:
                self.result("Modbus 通信","未验证","本次未收到抓包报文。","需要验证串口通信时，请在「Modbus 远程抓包」开启对应端口后重新诊断。")
            return
        notes=[]; tips=[]
        for port in ("u1","u2"):
            rows=[r for r in trace.rows if r["port"]==port]
            if not rows:continue
            counts=Counter(r["status"] for r in rows if r["status"]!="ok")
            desc=f"{TRACE_PORTS[port]} {len(rows)} 帧，正常 {sum(r['status']=='ok' and not r['error'] for r in rows)} 帧"
            for name,count in counts.items():desc+=f"，{TRACE_STATUS[name]} {count} 帧"
            if any(r["truncated"] for r in rows):desc+="，存在截断帧"
            notes.append(desc)
            if counts["timeout"] or counts["frame_timeout"]:tips.append("检查设备供电、从机地址、RS485 接线和串口参数。")
            if counts["crc_error"]:tips.append("检查线路干扰、端接及两端的波特率和校验位。")
            if any(r["status"]=="exception" and r.get("exception")==2 for r in rows):
                tips.append("异常码 02，核对寄存器起始地址、数量及点表。")
        partial=trace.missing or trace.dropped or trace.invalid or trace.pending or trace.total>len(trace.rows)
        if partial:notes.append("样本不完整，仅统计收到的最近报文")
        state="异常" if trace.errors else "注意" if partial else "正常"
        if state=="正常" and not any(r["status"]=="ok" for r in trace.rows):state="未验证"
        if state=="异常" and not tips:tips.append("在远程抓包窗口对照请求和应答，核对功能码、地址及帧长度。")
        self.result("Modbus 通信",state,"  ·  ".join(notes)," ".join(dict.fromkeys(tips)))

    def poll(self):
        self.timer=None
        now=time.monotonic()
        if self.iot:self.poll_iot(now)
        if not self.pending and not self.iot and (now-self.started>=self.observe_seconds or not self.answers):
            self.check_trace()
            self.finish()
            return
        self.status.configure(text=f"检测中  ·  {int(now-self.started)} 秒    等待查询 {len(self.pending)} 项    收到 Modbus 报文 {self.trace.total} 帧")
        self.timer=self.after(200,self.poll)

    def cleanup(self):
        self.running=False
        if self.timer:self.after_cancel(self.timer)
        self.timer=None
        for mid in self.pending:self.app.end_request(mid)
        self.pending.clear()
        if self.iot:self.iot.close()
        self.iot=None

    def conclusion(self):
        state={k:r[0] for k,r in self.results.items()}
        if state["MQTT 连接"]=="异常":return "业务连接未就绪，先检查上位机到 MQTT 服务器的连接。"
        if not self.answers:return "两路查询均无有效应答，尚不能定位到下行设备。"
        if state["参数查询"]=="异常":return "设备查询有回应，网关参数查询失败，优先检查参数通道。"
        if state["设备查询"]=="异常":return "网关有回应，设备查询失败，优先检查设备通道和点表配置。"
        if state["Modbus 通信"]=="异常":return "网关有回应，捕获到串口通信异常，请先核对异常端口和报文。"
        if state["点位质量"]=="异常":return "网关有回应，设备缓存中存在无效读数或报警，请核实现场状态。"
        if "注意" in state.values():return "网关有回应，请先核对标为「注意」的项目。"
        return "已检查项未发现异常，未验证项暂不作判断。"

    def finish(self,stopped=False):
        self.cleanup()
        self.stopped=stopped
        self.check_points()
        if not stopped and not self.answers and self.results["MQTT 连接"][0]=="正常":
            self.result("网关在线","未验证","本次没有匹配应答，不能确认网关在线。")
        for key,(state,_,_) in self.results.items():
            if state=="检测中":self.result(key,"未验证","已停止。" if stopped else "缺少本次检查所需的数据。")
        counts=Counter(r[0] for r in self.results.values())
        status="已停止" if stopped else "诊断完成"
        self.status.configure(text=f"{status}  ·  {time.monotonic()-self.started:.1f} 秒    异常 {counts['异常']}    注意 {counts['注意']}    未验证 {counts['未验证']}")
        self.action.configure(text="重新诊断")
        self.save_button.configure(state="normal")
        self.render()

    def render(self):
        log=self.log
        pos=log.yview()[0]
        log.configure(state="normal")
        log.delete("1.0","end")
        tips=[]
        for key,(state,detail,tip) in self.results.items():
            log.insert("end",f"【{state}】 ",state)
            log.insert("end",key+"    ","title")
            log.insert("end",detail+"\n")
            if tip and tip not in tips:tips.append(tip)
        if not self.running:
            log.insert("end","\n诊断结论    ","title")
            log.insert("end",("检查已停止，以下为部分结果。" if self.stopped else self.conclusion())+"\n")
            log.insert("end","\n排查建议\n","title")
            for i,tip in enumerate(tips,1):log.insert("end",f"{i}. {tip}\n")
            if not tips:log.insert("end","本次没有具体排查建议。未验证的项目仍需核实。")
        log.configure(state="disabled")
        log.yview_moveto(pos)

    def export(self):
        report=f"网关诊断报告  ·  {self.stamp}\n{self.caption['text']}\n{self.status['text']}\n\n"+self.log.get("1.0","end-1c")
        path=filedialog.asksaveasfilename(parent=self,defaultextension=".txt",filetypes=[("TXT","*.txt")],
                                          initialfile="网关诊断_"+time.strftime("%Y%m%d_%H%M%S")+".txt")
        if not path:return
        try:
            with open(path,"w",encoding="utf-8-sig") as out:out.write(report)
        except OSError as exc:messagebox.showerror("导出失败",str(exc),parent=self)

    def toggle(self):
        if self.running:self.finish(stopped=True)
        else:self.start()

    def destroy(self):
        self.cleanup()
        self.app.diagnostics.pop(self.sn,None)
        super().destroy()
