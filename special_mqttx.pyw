import json, os, queue, re, socket, struct, threading, time, tkinter as tk
import tempfile, csv
from collections import Counter, deque
from decimal import Decimal
from urllib.parse import urlsplit, unquote, quote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import zlib
from tkinter import ttk, messagebox, filedialog, simpledialog

BROKER="broker.emqx.io"; PORT=1883
LOG_LIMIT=1000
RAW_PANEL_WIDTH=384

def normalized_sn(sn):
    return sn.strip().upper()

def gateway_row_key(device):
    return device.get("_row_key",device["sn"])

def project_name(device):
    return device.get("project") or "未分组"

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
        flags = [name for mask, name in ((1,"待机"), (4,"运行"), (512,"故障")) if word & mask]
        state = "、".join(flags) or ("无有效状态" if not word else "未知状态")
        return f"{state} ({text})"
    if tag == "run_mode":
        return {"0":"无数据 (0)", "1":"制热 (1)", "2":"制冷 (2)"}.get(text, text)
    if tag == "water_flow_switch":
        return {"0":"断开 (0)", "1":"闭合 (1)"}.get(text, text)
    return f"{text} {unit}" if unit else text

def save_json(path,data):
    temp=None
    try:
        with tempfile.NamedTemporaryFile("w",dir=os.path.dirname(path),encoding="utf-8",delete=False) as f:
            temp=f.name
            json.dump(data,f,ensure_ascii=False,indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp,path)
    except Exception:
        if temp:
            try:os.unlink(temp)
            except OSError:pass
        raise

MQTT_DEVICE_ID = "1"  # 单设备模式的逻辑编号，与两侧 Modbus 地址无关
# 点表 2 的北向温度与源点共用缓存，仅在仪表盘和点位计数中隐藏。
PT2_HIDDEN_TAGS = {
    "cool_set_temp_up", "heat_set_temp_up", "ambient_temp_up", "outlet_temp_up", "return_temp_up",
}
BASE=os.path.dirname(os.path.abspath(__file__)); CFG=os.path.join(BASE,"devices.json"); OTA_CFG=os.path.join(BASE,"ota_profile.json")

def enc(n):
    b=b""
    while True:
        x=n%128; n//=128; b+=bytes([x+(128 if n else 0)])
        if not n:return b
def packet(k,p=b""):return bytes([k])+enc(len(p))+p
class PacketReader:
    def __init__(self):
        self.buffer=bytearray()

    def read(self,s):
        buf=self.buffer
        received=False
        while True:
            length=0
            for i in range(1,min(len(buf),5)):
                length |= (buf[i]&127) << (7*(i-1))
                if not buf[i]&128:
                    end=i+1+length
                    if len(buf)>=end:
                        header,data=buf[0],bytes(buf[i+1:end])
                        del buf[:end]
                        return header,data
                    break
                if i==4:raise ConnectionError("MQTT 长度编码无效")
            if received:return None
            chunk=s.recv(16384)
            if not chunk:raise ConnectionError("连接关闭")
            buf.extend(chunk)
            # 保留半包，定期交还控制权给心跳和握手计时器。
            received=True

class MQTTGroup:
    """每条连接最多 96 个订阅，抓包和业务各用独立的连接。"""
    def __init__(self,app):
        self.app=app
        self.links=[]
        self.business={}
        self.capture={}

    def start(self):
        sns=tuple(dict.fromkeys(d["sn"] for d in self.app.devices))
        for trace,size,index in ((False,32,self.business),(True,96,self.capture)):
            for offset in range(0,len(sns) or (0 if trace else 1),size):
                group=sns[offset:offset+size]
                link=MQTT(self.app,group,trace)
                self.links.append(link)
                index.update(dict.fromkeys(group,link))
                link.start()

    def reconnect_subscribe(self):
        for link in self.links:link.close()
        self.links.clear();self.business.clear();self.capture.clear()
        self.start()

    def publish(self,sn,prefix,obj):
        link=self.business.get(sn)
        if not link:raise RuntimeError("网关不在当前订阅名单中")
        link.publish(sn,prefix,obj)


class MQTT:
    endpoint=(BROKER,PORT)
    iot=False
    def __init__(self, app, sns=None, trace=False):
        self.sns=tuple(d["sn"] for d in app.devices) if sns is None else sns
        self.trace=trace
        self.channel="抓包订阅" if trace else "broker"
        self.app=app
        self.sock=None
        self.stop=False
        self.lock=threading.Lock()
        self.generation=0
        self.trace_denied=set()

    def start(self):
        threading.Thread(target=self.run,daemon=True).start()

    def run(self):
        while not self.stop:
            generation=self.generation
            try:
                with socket.create_connection(self.endpoint,10) as s:
                    s.settimeout(1)
                    try:self.session(s,generation)
                    finally:
                        with self.lock:self.sock=None
            except Exception as exc:
                if self.stop:return
                self.app.event(self.channel,"连接失败，5 秒后重试: "+str(exc))
                time.sleep(5)

    def session(self,s,generation):
        cid=("specialMQTTX_"+os.urandom(8).hex()).encode()
        body=struct.pack("!H4sBBH",4,b"MQTT",4,2,60)+struct.pack("!H",len(cid))+cid
        if self.iot:
            body=struct.pack("!H4sBBH",4,b"MQTT",4,0xc2,60)
            for field in (cid,self.username.encode(),self.password.encode()):
                body+=struct.pack("!H",len(field))+field
        s.sendall(packet(0x10,body))
        reader=PacketReader()
        expected=0x20
        deadline=time.monotonic()+10
        ping_due=None
        next_ping=None
        while not self.stop:
            if generation!=self.generation:raise ConnectionError("设备名单已更新")
            now=time.monotonic()
            if expected and now>=deadline:raise ConnectionError("连接或订阅确认超时")
            if ping_due is not None and now>=ping_due:raise ConnectionError("心跳应答超时")
            if not expected and ping_due is None and now>=next_ping:
                with self.lock:s.sendall(packet(0xC0))
                ping_due=now+15
            try:frame=reader.read(s)
            except socket.timeout:continue
            if frame is None:continue
            k,d=frame
            if k>>4==3 and expected!=0x20:
                self.receive(s,k,d)
                continue
            if k==0xD0 and not d:
                if ping_due is not None:
                    ping_due=None
                    next_ping=time.monotonic()+30
                continue
            if not expected:continue
            if k!=expected:raise ConnectionError("MQTT 握手应答异常")
            if expected==0x20:
                if len(d)!=2 or d[1]!=0:raise ConnectionError("Broker 拒绝连接")
                prefixes=("d4",) if self.trace else ("d","d2","d3")
                topics=[self.topic.encode()] if self.iot else [f"/{p}/{sn}".encode() for sn in self.sns for p in prefixes]
                if topics:
                    body=b"\x00\x01"+b"".join(struct.pack("!H",len(t))+t+b"\x01" for t in topics)
                    s.sendall(packet(0x82,body))
                    expected=0x90
                    deadline=time.monotonic()+10
                    continue
            else:
                if d[:2]!=b"\x00\x01" or len(d)!=2+len(topics) or any(
                    v>1 and not (topics[i].startswith((b"/d3/",b"/d4/")) and v==128) for i,v in enumerate(d[2:])):
                    failed=[t.decode() for t,v in zip(topics,d[2:]) if v>1]
                    raise ConnectionError(f"订阅失败，应答 {len(d)-2}/{len(topics)}，拒绝 {len(failed)} 个 {failed[:2]}")
                denied=d[2:].count(128)
                self.app.event(self.channel,f"已订阅 {len(topics)-denied} 个 Topic")
                refused=[t.decode() for t,v in zip(topics,d[2:]) if v==128]
                self.trace_denied={t[4:] for t in refused if t.startswith("/d4/")}
                for topic in refused:self.app.event(self.channel,topic+" 订阅被拒绝，请检查 Topic 权限或订阅数量限制")
            with self.lock:
                if generation!=self.generation:raise ConnectionError("设备名单已更新")
                self.sock=s
            expected=None
            next_ping=time.monotonic()+30
            self.app.event(self.channel,f"已连接 {self.endpoint[0]}:{self.endpoint[1]}")
            if topics and not self.trace and not self.iot:
                self.app.post(500,lambda:self.app.query_all_gateways(self.sns) if self.sock is s else None)

    def receive(self,s,k,d):
        qos=(k>>1)&3
        n=int.from_bytes(d[:2],"big")
        pos=2+n
        if not n or qos>1 or len(d)<pos+2*qos:raise ConnectionError("MQTT 发布报文异常")
        topic=d[2:pos].decode()
        if qos:
            with self.lock:s.sendall(packet(0x40,d[pos:pos+2]))
            pos+=2
        raw=d[pos:].decode(errors="replace")
        if self.iot:
            if topic==self.topic:self.app.iot_data(topic,raw)
            return
        if topic.startswith("/d4/") and k&1:return  # 不回放保留的抓包消息
        if topic.startswith("/d3/") and not raw:return  # 清除保留消息
        try:obj=json.loads(raw)
        except (ValueError,RecursionError) as exc:
            self.app.event(topic,"JSON 解析失败: "+str(exc))
            return
        if topic.startswith("/d3/"):
            self.app.post(0,self.app.heartbeat,topic[4:],obj,bool(k&1))
        else:
            self.app.post(0,self.app.message,topic,obj,raw)

    def close(self):
        self.stop=True
        with self.lock:
            self.generation+=1
            if self.sock:
                try:self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:pass
                self.sock=None

    def publish(self,sn,prefix,obj):
        t=f"/{prefix}/{sn}"
        topic=t.encode()
        raw=json.dumps(obj,ensure_ascii=False,separators=(",",":")).encode()
        with self.lock:
            if not self.sock:raise RuntimeError("MQTT 尚未连接")
            try:self.sock.sendall(packet(0x30,struct.pack("!H",len(topic))+topic+raw))
            except OSError:
                try:self.sock.shutdown(socket.SHUT_RDWR)
                except OSError:pass
                self.sock=None
                raise
        self.app.event(t,raw.decode())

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


def center_dialog(root, window, width=None, height=None):
    if width is None:
        window.update_idletasks()
        width,height=window.winfo_reqwidth(),window.winfo_reqheight()
        size=""
    else:
        size=f"{width}x{height}"
    x=root.winfo_x()+(root.winfo_width()-width)//2
    y=root.winfo_y()+(root.winfo_height()-height)//2
    window.geometry(f"{size}+{x}+{y}")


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


IOT_CREDENTIAL=os.path.join(BASE,"extra","iot-broker.dpapi")

def iot_password():
    # 本机 Windows 用户保护的凭据不随代码分发。其他电脑也可用环境变量或临时输入。
    password=os.getenv("SPECIALMQTTX_IOT_PASSWORD")
    if password:return password
    if os.name!="nt" or not os.path.isfile(IOT_CREDENTIAL):return None
    import ctypes as c
    class Blob(c.Structure):
        _fields_=[("size",c.c_uint32),("data",c.c_void_p)]
    try:
        with open(IOT_CREDENTIAL,"rb") as f:raw=f.read()
        buf=c.create_string_buffer(raw)
        source=Blob(len(raw),c.addressof(buf))
        out=Blob()
        if c.windll.crypt32.CryptUnprotectData(c.byref(source),None,None,None,None,1,c.byref(out)):
            try:return c.string_at(out.data,out.size).decode("utf8")
            finally:c.windll.kernel32.LocalFree(c.c_void_p(out.data))
    except (OSError,ValueError):pass
    return None

def iot_topic(device):
    project=device.get("project_id")
    if (device.get("online") and isinstance(project,str) and project!="needSetProjectId"
            and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",project)):
        return "/d/"+project

class IotSubscription(MQTT):
    """单项目只读连接，独立队列避免 B 消息进入 A 的状态和应答处理。"""
    endpoint=("114.251.165.201",39116)
    iot=True
    username="mqtt"
    def __init__(self,topic,password):
        super().__init__(self,())
        self.topic=topic
        self.password=password
        self.inbox=deque(maxlen=LOG_LIMIT)
        self.status="正在连接公司服务器…"

    def event(self,channel,text):
        self.status="已订阅 · "+text if text.startswith("已连接") else text

    def iot_data(self,topic,raw):
        self.inbox.append((time.strftime("%H:%M:%S"),topic,raw))

    def publish(self,*args,**kwargs):
        raise RuntimeError("IOT 消息流只读")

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
        self.link=IotSubscription(topic,self.password)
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
        reboot=self.app.normalize_value(cfg.get("sys_need_reboot"))=="1"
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
        number=self.app.device_table(dict(cfg,online=True))
        if not number:
            if str(cfg.get("point_table_id"))=="9999":
                self.result("点表配置","注意","网关未配置点表。","核对挂载设备型号和点表编号。")
            else:self.result("点表配置","未验证","未读到有效点表编号。")
            return
        caption=self.app.table_caption(number)
        if number not in self.app.point_tables:
            self.result("点表配置","注意",caption,"核对本地是否安装对应点表，当前只能分析返回的原始字段。")
            return
        if number==1:
            active=self.app.active_vfd(cfg)
            caption+="  ·  "+self.app.table_caption(active)
            if (active!=0 and active not in self.app.vfd_numbers()) or str(active)!=str(cfg.get("vfd_table_id",active)):
                self.result("点表配置","注意",caption,"核对运行中的变频器型号、配置值及本地点表。")
                return
        self.result("点表配置","正常",caption)

    def check_points(self):
        points=self.answers.get("设备查询")
        if not points:return
        cfg=dict(self.config,online=True)
        number=self.app.device_table(cfg)
        if number in self.app.point_tables:
            labels={t:label for t,rw,label in self.app.point_rows(cfg,number) if rw!="w"}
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
        password=self.app.iot_secret or iot_password()
        if not password:
            self.result("公司 IOT","未验证","无可用登录凭据。","先通过「IOT 消息流」登录，再重新诊断。")
            return
        self.iot=IotSubscription(topic,password)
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


class ProjectOverview(tk.Frame):
    """项目视图只读取本次会话的状态，进入页面不触发 MQTT 查询。"""
    columns=(("name","网关名称",116),("state","状态",62),("note","提示",146),
             ("csq","信号 CSQ",86),("table","点表 / 设备",140),("fw","固件版本",106),
             ("seen","最后在线时间",146),("sn","SN",160))
    colors={"全部":"#62daff","在线":"#4fe0a2","离线":"#a8bcd0","异常":"#ffc857"}

    def __init__(self,parent,app):
        bg="#0d1b2d"
        super().__init__(parent,bg=bg,highlightbackground="#1d3853",highlightthickness=1,padx=12,pady=12)
        self.app=app
        self.project=None
        self.rows={}
        self.visible_rows={}
        self.heading=tk.Label(self,bg=bg,fg="#e7f0fb",font=("Microsoft YaHei UI",15,"bold"),anchor="w")
        self.heading.pack(fill="x")
        tk.Label(self,text="项目运行总览  ·  异常计入在线，点击数字筛选",bg=bg,fg="#9eb8cf",
                 anchor="w").pack(fill="x",pady=(3,12))
        cards=tk.Frame(self,bg=bg)
        cards.pack(fill="x")
        self.cards={}
        for i,(label,color) in enumerate(self.colors.items()):
            cards.columnconfigure(i,weight=1,uniform="stats")
            button=tk.Button(cards,fg=color,activeforeground=color,activebackground="#214566",
                             font=("Microsoft YaHei UI",11,"bold"),relief="flat",bd=0,pady=9,
                             cursor="hand2",command=lambda key=label:self.filter(key))
            button.grid(row=0,column=i,sticky="ew",padx=(6 if i else 0,0))
            self.cards[label]=button
        tools=tk.Frame(self,bg=bg)
        tools.pack(fill="x",pady=12)
        self.filters={}
        for col,label in (("table","全部点表"),("fw","全部版本")):
            box=ttk.Combobox(tools,state="readonly",width=10)
            box.bind("<<ComboboxSelected>>",lambda e:self.render())
            self.filters[col]=(box,label)
        actions=tk.Frame(tools,bg=bg)
        for label,cmd,color in (("＋ 添加网关",app.gateway_dialog,"#167765"),
                                ("刷新项目",self.query,"#266fbd"),("导出列表",self.export,"#264660")):
            tk.Button(actions,text=label,command=cmd,bg=color,fg="white",relief="flat",padx=9,
                      pady=4,cursor="hand2").pack(side="left",padx=(5,0))
        tools.columnconfigure((0,1),weight=1,uniform="filters")
        for i,(box,_) in enumerate(self.filters.values()):
            box.grid(row=0,column=i,sticky="ew",padx=(0,5))
        def arrange(event):
            narrow=event.width<actions.winfo_reqwidth()+270
            actions.grid(row=int(narrow),column=0 if narrow else 2,columnspan=2 if narrow else 1,
                         sticky="e",pady=(6 if narrow else 0,0))
        tools.bind("<Configure>",arrange)
        self.hint=tk.Label(self,anchor="w",justify="left",bg=bg,fg="#9eb8cf",height=2)
        self.hint.pack(side="bottom",fill="x",pady=(8,0))
        self.hint.bind("<Configure>",lambda e:self.hint.configure(wraplength=max(1,e.width-4)))
        panel=tk.Frame(self,bg=bg)
        panel.pack(fill="both",expand=True)
        panel.columnconfigure(0,weight=1)
        panel.rowconfigure(0,weight=1)
        self.listing=ttk.Treeview(panel,columns=[c[0] for c in self.columns],show="headings",
                                  selectmode="browse",height=6)
        for col,label,width in self.columns:
            self.listing.heading(col,text=label,anchor="w")
            self.listing.column(col,width=width,minwidth=width,stretch=col in ("name","note","table"))
        for label,color in self.colors.items():self.listing.tag_configure(label,foreground=color)
        y=ttk.Scrollbar(panel,orient="vertical",command=self.listing.yview)
        x=ttk.Scrollbar(panel,orient="horizontal",command=self.listing.xview)
        self.listing.configure(yscrollcommand=y.set,xscrollcommand=x.set)
        self.listing.grid(row=0,column=0,sticky="nsew")
        y.grid(row=0,column=1,sticky="ns")
        x.grid(row=1,column=0,sticky="ew")
        self.listing.bind("<<TreeviewSelect>>",self.describe)
        self.listing.bind("<Double-1>",self.open_gateway)
        self.listing.bind("<Return>",self.open_gateway)
        self.listing.bind("<Button-3>",self.gateway_menu)
        self.listing.bind("<Button-1>",self.press)
        self.listing.bind("<B1-Motion>",self.drag_gateway)
        self.listing.bind("<ButtonRelease-1>",self.release_gateway)
        self.gateway_press=None
        self.drag_scroll=None
        self.drop_line=tk.Frame(self.listing,bg="#54d6ff",height=2)
        self.menu=tk.Menu(self.listing,tearoff=False,bg="#10243a",fg="#e7f0fb",activebackground="#266fbd")
        self.last_project=None

    def show(self,project):
        if self.project==project:return
        self.project=project
        self.heading.configure(text=project)
        changed=project!=self.last_project
        if changed:
            self.last_project=project
            self.state_filter="全部"
            for box,label in self.filters.values():box.set(label)
        self.app.split.pack_forget()
        self.pack(side="left",fill="both",expand=True)
        self.refresh()
        if changed:
            self.listing.xview_moveto(0)
            self.listing.yview_moveto(0)

    def hide(self):
        if self.project is None:return
        self.gateway_press=None
        self.cancel_drag_scroll()
        self.drop_line.place_forget()
        self.project=None
        self.pack_forget()
        self.app.split.pack(side="left",fill="both",expand=True)

    def members(self):
        return [d for d in self.app.devices if project_name(d)==self.project]

    def row(self,d):
        seen=time.strftime("%Y-%m-%d %H:%M",time.localtime(d["last_seen"])) if d.get("last_seen") else "—"
        row=dict(name=d["name"],sn=d["sn"],seen=seen,state="离线",csq="—",table="—",fw="—",
                 note="最后在线 "+seen if seen!="—" else "暂无在线记录")
        duplicate=normalized_sn(d["sn"]) in self.app.duplicate_sns
        if not d.get("online"):
            if duplicate:row["note"]="SN 重复 · "+row["note"]
            return row
        notes=["SN 重复"] if duplicate else []
        if d.get("sys_last_error"):notes.append("最近错误 "+str(d["sys_last_error"]))
        if self.app.normalize_value(d.get("sys_need_reboot"))=="1":notes.append("需要重启")
        number=self.app.device_table(d)
        waiting="等待网关参数"
        if number is not None:
            row["table"]=self.app.table_caption(number)
            if number not in self.app.point_tables:notes.append("本地未安装点表")
            points=d.get("attached",{}).get(MQTT_DEVICE_ID,{}).get("points",{})
            waiting="—" if points else "等待设备数据"
            # 只写命令不轮询。尚未上报质量位的点也不算采集失败。
            bad=sum(1 for tag,rw,_ in self.app.point_rows(d,number)
                    if rw!="w" and isinstance(points.get(tag),dict) and str(points[tag].get("q"))=="0")
            if bad:notes.append(f"{bad} 个点位数据无效")
        elif d.get("point_table_id") not in ("",None):
            notes.append("未配置点表" if str(d["point_table_id"])=="9999" else "点表编号无效")
        csq=str(d.get("csq",""))
        row.update(state="异常" if notes else "在线",fw=str(d.get("fw") or "—"),
                   csq=csq if re.fullmatch(r"[0-9]{1,2}",csq) and int(csq)<=31 else "—",
                   note=" · ".join(notes) or waiting)
        return row

    def refresh(self,sn=None):
        if self.project is None:return
        if sn is None:
            self.rows={gateway_row_key(d):self.row(d) for d in self.members()}
        else:
            changed=False
            for d in self.app.devices:
                if d["sn"]!=sn or project_name(d)!=self.project:continue
                key=gateway_row_key(d)
                row=self.row(d)
                if self.rows.get(key)!=row:
                    self.rows[key]=row
                    changed=True
            if not changed:return
        for col,(box,label) in self.filters.items():
            choices=sorted({r[col] for r in self.rows.values()}-{"—"})
            current=box.get()
            if current!=label and current not in choices:choices.append(current)
            box.configure(values=[label]+choices)
        self.render()

    def filter(self,key):
        self.state_filter=key
        if key=="全部":
            for box,label in self.filters.values():box.set(label)
        self.render()

    def render(self):
        counts=Counter(r["state"] for r in self.rows.values())
        counts["全部"]=len(self.rows)
        counts["在线"]+=counts["异常"]
        for label,button in self.cards.items():
            button.configure(text=f"{counts[label]}\n{label}",bg="#204869" if self.state_filter==label else "#112b44")
        filters={col:box.get() for col,(box,label) in self.filters.items() if box.get()!=label}
        # 只按名单顺序筛选，网关的相对位置由手动拖动决定。
        keys=[key for key,r in self.rows.items()
              if (self.state_filter in ("全部",r["state"]) or self.state_filter=="在线" and r["state"]=="异常")
              and all(r[col]==value for col,value in filters.items())]
        old=self.listing.get_children()
        for key in set(old)-set(keys):self.listing.delete(key)
        for key in keys:
            row=self.rows[key]
            if self.visible_rows.get(key)==row:continue
            opts=dict(values=[row[c] for c,_,_ in self.columns],tags=(row["state"],))
            if key not in self.visible_rows:self.listing.insert("","end",iid=key,**opts)
            else:self.listing.item(key,**opts)
        if tuple(keys)!=old:self.listing.set_children("",*keys)
        self.visible_rows={key:self.rows[key] for key in keys}
        self.describe()

    def describe(self,event=None):
        selected=self.listing.selection()
        if selected and selected[0] in self.visible_rows:
            row=self.visible_rows[selected[0]]
            text=f"{row['name']}  ·  {row['sn']}  ·  {row['note']}    |    双击查看详情，右键修改或删除"
        elif self.visible_rows:
            text=f"显示 {len(self.visible_rows)} / {len(self.rows)} 台    ·    双击查看详情，右键修改或删除    ·    显示全部网关时可拖动排序"
        elif not self.rows:text="当前项目还没有网关，点击「添加网关」开始配置"
        else:text="没有符合条件的网关，点击「全部」清除筛选"
        self.hint.configure(text=text,fg="#9eb8cf")

    def open_gateway(self,event):
        key=self.listing.focus() if event.keysym=="Return" else self.listing.identify_row(event.y)
        device=self.target(key)
        if device is not None:
            self.app.show_gateway(device)
            self.app.call()
        return "break"

    def target(self,key):
        if key in self.visible_rows:
            return next((d for d in self.members() if gateway_row_key(d)==key),None)

    def gateway_menu(self,event):
        key=self.listing.identify_row(event.y)
        device=self.target(key)
        if device is None:return
        self.listing.selection_set(key)
        self.listing.focus(key)
        self.menu.delete(0,"end")
        self.menu.add_command(label="修改网关",command=lambda:self.app.gateway_dialog(device))
        self.menu.add_command(label="删除网关",command=lambda:self.app.delete_device(device))
        try:self.menu.tk_popup(event.x_root,event.y_root)
        finally:self.menu.grab_release()
        return "break"

    def press(self,event):
        self.gateway_press=None
        if self.listing.identify_region(event.x,event.y)!="cell":return
        key=self.listing.identify_row(event.y)
        if key and list(self.visible_rows)==list(self.rows):
            self.gateway_press=(key,event.y)
            self.gateway_dragging=False

    def gateway_drop(self,key,x,y):
        tree=self.listing
        if not tree.exists(key) or not (0<=x<tree.winfo_width() and 0<=y<tree.winfo_height()):return
        row=tree.identify_row(y)
        if not row:
            row=tree.get_children()[-1]
        box=tree.bbox(row)
        if not box or y<box[1]:return
        _,top,_,height=box
        old,index=tree.index(key),tree.index(row)
        offset=y-top-height//2
        after=index>old if abs(offset)<5 else offset>0
        index+=int(after)
        if index>old:index-=1
        if index!=old:return index,top+height if after else top

    def drag_gateway(self,event):
        if not self.gateway_press:return
        key,start=self.gateway_press
        if not self.gateway_dragging and abs(event.y-start)<5:return "break"
        self.gateway_dragging=True
        self.cancel_drag_scroll()
        self.update_gateway_drop(key,event.x,event.y)
        return "break"

    def cancel_drag_scroll(self):
        if self.drag_scroll is not None:
            self.after_cancel(self.drag_scroll)
            self.drag_scroll=None

    def update_gateway_drop(self,key,x,y):
        tree=self.listing
        drop=self.gateway_drop(key,x,y)
        if drop:self.drop_line.place(x=2,y=drop[1]-1,relwidth=1,width=-4)
        else:self.drop_line.place_forget()
        if not (0<=x<tree.winfo_width() and 0<=y<tree.winfo_height()):return
        first,last=tree.yview()
        if first>0 and tree.identify_region(10,y-14)=="heading":step=-1
        elif last<1 and y>=tree.winfo_height()-14:step=1
        else:return
        def scroll():
            self.drag_scroll=None
            tree.yview_scroll(step,"units")
            self.update_gateway_drop(key,x,y)
        self.drag_scroll=self.after(140,scroll)

    def release_gateway(self,event):
        if not self.gateway_press:return
        key,_=self.gateway_press
        self.gateway_press=None
        if not self.gateway_dragging:return
        self.cancel_drag_scroll()
        self.drop_line.place_forget()
        drop=self.gateway_drop(key,event.x,event.y)
        if drop:self.move_gateway(key,drop[0])
        return "break"

    def move_gateway(self,key,index):
        if list(self.visible_rows)!=list(self.rows):return
        order=self.members()
        target=self.target(key)
        if not target:return
        order.remove(target)
        order.insert(index,target)
        # 只改本项目占用的名单位置，保留其他项目顺序和所有网关的实时数据。
        replacements=iter(order)
        devices=[next(replacements) if project_name(d)==self.project else d for d in self.app.devices]
        if not self.app.save(devices):return
        self.app.devices=devices
        self.refresh()

    def query(self):
        sns=list(dict.fromkeys(d["sn"] for d in self.members()))
        sent,failed=self.app.query_all_gateways(sns)
        text=f"参数查询已发送 {sent} 台，已有查询 {len(sns)-sent-failed} 台，发送失败 {failed} 台"
        self.hint.configure(text=text,fg="#ffc857" if failed else "#9eb8cf")

    def export(self):
        if not self.visible_rows:return messagebox.showinfo("导出列表","当前列表为空。",parent=self)
        # 保存对话框打开期间仍可能收到上报，固定点击导出时的行和顺序。
        rows=list(self.visible_rows.values())
        project=self.project
        path=filedialog.asksaveasfilename(parent=self,defaultextension=".csv",filetypes=[("CSV","*.csv")],
                                          initialfile="项目运行总览.csv")
        if not path:return
        def cell(value):
            value=str(value)
            return "'"+value if value.lstrip().startswith(("=","+","-","@")) else value
        try:
            with open(path,"w",encoding="utf-8-sig",newline="") as out:
                writer=csv.writer(out)
                writer.writerow(["项目"]+[label for _,label,_ in self.columns])
                for row in rows:
                    writer.writerow([cell(project)]+[cell(row[c]) for c,_,_ in self.columns])
        except OSError as exc:return messagebox.showerror("导出失败",str(exc),parent=self)
        self.hint.configure(text=f"已导出 {len(rows)} 台网关  ·  {path}",fg="#9eb8cf")


class App:
    def __init__(self,root):
        self.root=root; root.title("MQTTX Control Room"); root.geometry("1641x1100"); root.minsize(980,650)
        self.current_project=None
        self.projects=[]
        self.seen_timer=None; self.devices=self.load(); self.ota_profile=self.load_ota_profile(); self.selected=0; self.selected_dev=None; self.vars={}; self.point_tables=self.load_point_tables()
        self.style=ttk.Style(); self.style.theme_use("clam"); self.style.configure("Treeview",rowheight=34,background="#102238",foreground="#e9f2fb",fieldbackground="#102238"); self.style.configure("TButton",padding=8)
        self.ui_queue=queue.Queue()
        self.traces={}; self.trace_windows={}; self.iot_windows={}; self.iot_secret=None
        self.diagnostics={}
        self.point_widgets={}
        self.point_layout=None
        self.root.after(20,self.drain_ui)
        self.build(); self.mqtt=MQTTGroup(self); self.mqtt.start()
        self.root.after(5000,self.check_online)
    def load(self):
        self.projects=[]
        try:
            with open(CFG,encoding="utf-8-sig") as f:
                data=json.load(f)
            if isinstance(data,dict):
                names=data.get("projects")
                if not isinstance(names,list) or any(not isinstance(p,str) or not p.strip() for p in names):
                    raise ValueError("项目列表格式错误")
                self.projects=list(dict.fromkeys(names))
                data=data.get("devices")
            # 兼容旧名单，只恢复用户配置，实时数据等待本次 MQTT 上报。
            if not isinstance(data,list) or any(
                not isinstance(d,dict) or not isinstance(d.get("sn"),str) or not d["sn"].strip()
                or not isinstance(project_name(d),str)
                for d in data
            ):
                raise ValueError("网关名单格式错误或缺少 SN")
            devices=[]
            for d in data:
                item=dict(name=d.get("name") or "新网关",sn=d["sn"],online=False,project=d.get("project") or "未分组")
                seen=d.get("last_seen")
                if type(seen) in (float,int) and 0 < seen < 32503680000:
                    item["last_seen"]=seen
                devices.append(item)
            self.projects=list(dict.fromkeys(self.projects+[project_name(d) for d in devices]))
            return devices
        except FileNotFoundError:
            return []
        except (OSError,ValueError) as exc:
            messagebox.showerror("读取网关名单失败",f"{CFG}\n{exc}\n请修复名单后重新启动，原文件未被覆盖。")
            raise SystemExit(1)
    def save(self,devices,projects=None):
        records=[{k:d[k] for k in ("name","sn","project","last_seen") if k in d} for d in devices]
        # 旧名单能完整表示项目顺序时保持原格式。空项目与网关名单一起原子保存。
        inferred=list(dict.fromkeys(project_name(d) for d in devices))
        names=getattr(self,"projects",[]) if projects is None else projects
        names=list(dict.fromkeys(names+inferred))
        if names!=inferred:records=dict(projects=names,devices=records)
        try:save_json(CFG,records)
        except (OSError,ValueError) as exc:
            messagebox.showerror("网关名单保存失败",f"{CFG}\n{exc}\n本次修改未生效。")
            return False
        return True
    def load_ota_profile(self):
        self.ota_file_error=None
        try:
            with open(OTA_CFG,encoding="utf-8-sig") as f:data=json.load(f)
            if isinstance(data,dict) and "profiles" in data:
                profiles=data["profiles"]
                if not isinstance(profiles,list) or any(
                    not isinstance(p,dict) or not all(k in p for k in ("version","url","size","crc"))
                    for p in profiles):
                    raise ValueError("固件列表格式错误或字段缺失")
                return data
            if isinstance(data,dict) and any(data.get(k) for k in ("url","size","crc")):
                return {"profiles":[{"version":"未命名","url":str(data.get("url","")),"size":str(data.get("size","")),"crc":str(data.get("crc",""))}],"last_selected":"未命名"}
            raise ValueError("无法识别固件列表格式")
        except FileNotFoundError:pass
        except (OSError,ValueError) as exc:
            self.ota_file_error=str(exc)
            messagebox.showwarning("固件列表读取失败",f"{OTA_CFG}\n{exc}\n已保留原文件，请修复后重新打开 OTA。")
        return {"profiles":[],"last_selected":""}
    def validate_ota(self,values,parent):
        url,size,crc=values["url"],values["size"],values["crc"]
        try:
            parsed=urlsplit(url)
            valid=(parsed.scheme in ("http","https") and parsed.hostname and
                   parsed.port!=0 and not re.search(r"[\s\x00-\x1f\\]",url))
        except ValueError:
            valid=False
        if not values["version"]:
            error="请输入固件版本号。"
        elif not valid:
            error="请输入完整的 HTTP 或 HTTPS 固件 URL，不能包含空格。"
        elif not re.fullmatch(r"[0-9]+",size) or not size.strip("0"):
            error="文件大小必须是正整数字节数。"
        elif not (re.fullmatch(r"[0-9]{1,10}",crc) and int(crc)<=0xffffffff or
                  re.fullmatch(r"(?:0[xX])?[0-9a-fA-F]{1,8}",crc)):
            error="CRC32 应为 0～4294967295 的十进制数或最多 8 位十六进制数。"
        else:
            return True
        messagebox.showwarning("固件参数错误",error,parent=parent)
        return False

    def store_profile(self,values,win,index=None):
        if not self.validate_ota(values,win):return
        profiles=list(self.ota_profile["profiles"])
        version=values["version"]
        if any(i!=index and str(p.get("version","")).strip()==version for i,p in enumerate(profiles)):
            return messagebox.showwarning("版本号重复","该版本已存在，请修改已有固件或使用其他版本号。",parent=win)
        if index is None:profiles.append(values)
        else:profiles[index]=values
        if self.save_ota_file(dict(self.ota_profile,profiles=profiles,last_selected=version),win):
            self.refresh_ota_profiles()
            win.destroy()
    def load_point_tables(self):
        directory = os.path.join(BASE, "point_tables")
        tables, self.table_metadata, errors = {}, {}, []
        seen = {}
        try:
            files = sorted(n for n in os.listdir(directory) if n.lower().endswith(".json"))
        except OSError as exc:
            files = []
            errors.append(str(exc))
        for filename in files:
            try:
                with open(os.path.join(directory, filename), encoding="utf-8-sig") as f:
                    data = json.load(f)
                if not isinstance(data, dict):
                    raise ValueError("点表必须是 JSON 对象")
                number = data.get("table_id")
                if type(number) is not int or number <= 0 or number == 9999:
                    raise ValueError("table_id 必须为正整数，9999 为保留编号")
                if number in seen:
                    tables.pop(number, None)
                    self.table_metadata.pop(number, None)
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
                tables[number] = rows
                self.table_metadata[number] = data
            except (OSError, ValueError) as exc:
                errors.append(f"{filename}：{exc}")
        if not files:
            errors.append("point_tables 目录中没有点表文件")
        if errors:
            messagebox.showwarning("点表加载异常", "\n".join(errors), parent=self.root)
        return tables
    def check_online(self):
        now=time.time()
        for d in self.devices:
            try:interval=float(d.get("upload_interval_min") or 5)
            except (TypeError,ValueError):interval=5
            if not 1<=interval<=60:interval=5
            timeout=180 if d.get("live_heartbeat") else max(90,interval*120+30)
            if d.get("online") and d.get("last_seen") and now-d["last_seen"]>timeout:
                d["online"]=False
                for tag in self.gateway_keys:
                    d.pop(tag,None)
                d.pop("attached",None)
                self.gateway_messages.pop(d["sn"], None)
                self.refresh_live_view(d["sn"])
        self.root.after(5000,self.check_online)
    def normalize_value(self,value):
        if isinstance(value,bool):return "1" if value else "0"
        text=str(value).strip().lower()
        if text=="true":return "1"
        if text=="false":return "0"
        return str(value).strip()
    def build(self):
        self.root.configure(bg="#07111f"); top=tk.Frame(self.root,bg="#07111f"); top.pack(fill="x",padx=24,pady=20)
        tk.Label(top,text="MQTTX CONTROL ROOM",fg="#54d6ff",bg="#07111f",font=("Segoe UI",11,"bold")).pack(anchor="w")
        tk.Label(top,text="实时设备监控",fg="#e7f0fb",bg="#07111f",font=("Segoe UI",25,"bold")).pack(anchor="w")
        self.status=tk.Label(top,text="● 正在连接 MQTT 服务器",fg="#ffc857",bg="#07111f",font=("Segoe UI",11));self.status.pack(anchor="e")
        body=tk.Frame(self.root,bg="#07111f");body.pack(fill="both",expand=True,padx=24,pady=(0,24))
        panel_style=dict(bg="#0d1b2d",highlightbackground="#1d3853",highlightthickness=1)
        left=tk.Frame(body,**panel_style);left.pack(side="left",fill="y",padx=(0,16))
        tk.Label(left,text="项目列表",fg="#e7f0fb",bg="#0d1b2d",font=("Microsoft YaHei UI",14,"bold")).pack(anchor="w",padx=16,pady=14)
        manage=tk.Frame(left,bg="#0d1b2d")
        manage.pack(side="bottom",fill="x",padx=10,pady=12)
        for text,cmd,color in (("＋ 添加项目",self.add_project,"#266fbd"),("删除项目",self.delete_project,"#713648")):
            tk.Button(manage,text=text,command=cmd,bg=color,fg="white",relief="flat",pady=7).pack(fill="x",pady=3)
        self.style.configure("Project.Treeview",rowheight=42,font=("Microsoft YaHei UI",11))
        self.style.map("Project.Treeview",background=[("selected","#1b5079")],foreground=[("selected","#ffffff")])
        self.tree=ttk.Treeview(left,columns=("name",),show="",selectmode="browse",style="Project.Treeview",height=6)
        self.tree.column("name",width=190,anchor="w")
        scroll=ttk.Scrollbar(left,orient="vertical",command=self.tree.yview)
        scroll.pack(side="right",fill="y",padx=(0,5))
        self.tree.configure(yscrollcommand=scroll.set)
        self.tree.pack(side="left",padx=(8,0),fill="both",expand=True)
        self.tree.bind("<<TreeviewSelect>>",self.project_selected)
        self.tree.bind("<Button-1>",self.project_click)
        self.tree.bind("<Return>",lambda e:self.back_to_project())
        self.tree.bind("<Button-3>",self.project_menu)
        self.split=tk.PanedWindow(body,orient="horizontal",bg=body["bg"],bd=0,sashwidth=16,sashpad=0,sashrelief="flat",showhandle=False,opaqueresize=True);self.split.pack(side="left",fill="both",expand=True)
        right=tk.Frame(self.split,**panel_style,padx=8,pady=10)
        raw_panel=tk.Frame(self.split,**panel_style,width=RAW_PANEL_WIDTH)
        self.split.add(right,stretch="always");self.split.add(raw_panel,stretch="never",width=RAW_PANEL_WIDTH)
        self.split.bind("<Configure>",self.resize_raw_panel)
        self.root.after(200,self.resize_raw_panel)
        self.nav=tk.Frame(right,bg=panel_style["bg"])
        self.back_button=tk.Button(self.nav,text="← 返回项目总览",command=self.back_to_project,
                                   bg="#264660",fg="#e7f0fb",relief="flat",padx=10,pady=5)
        self.back_button.pack(side="left")
        self.device_button=tk.Button(self.nav,command=self.toggle_device,bg="#155777",fg="#e4f7ff",
                                     relief="flat",padx=10,pady=5)
        self.device_button.pack(side="right")
        self.diagnostic_button=tk.Button(self.nav,text="一键故障诊断",command=self.open_diagnostic,
                                         bg="#167765",fg="white",relief="flat",padx=12,pady=5)
        self.diagnostic_button.pack()
        self.title=tk.Label(right,text="请先添加项目",fg="#e7f0fb",bg=panel_style["bg"],font=("Segoe UI",18,"bold"));self.title.pack(anchor="w")
        self.meta=tk.Label(right,text="",fg="#89a0b8",bg=panel_style["bg"]);self.meta.pack(anchor="w",pady=(4,16))
        self.gateway_toolbar=tk.Frame(right,bg=panel_style["bg"])
        actions=(
            ("查询网关参数","#266fbd",self.call),
            ("远程重启","#8b5a24",lambda:self.gateway_action("reboot")),
            ("恢复出厂设置","#803b4b",lambda:self.gateway_action("factoryReset")),
            ("OTA升级","#8a4fb3",self.open_ota),
            ("配置参数","#167765",self.open_gateway_config),
        )
        for i,(label,color,command) in enumerate(actions):
            column=2*i
            self.gateway_toolbar.columnconfigure(column,weight=1,uniform="actions")
            if i:self.gateway_toolbar.columnconfigure(column-1,minsize=10)
            button=tk.Button(self.gateway_toolbar,text=label,command=command,bg=color,
                             fg="white",font=("Microsoft YaHei UI",10),relief="flat",padx=2,pady=7)
            button.grid(row=0,column=column,sticky="nsew")
        tk.Button(self.gateway_toolbar,text="Modbus 远程抓包",command=self.open_trace,
                  bg="#155777",fg="#e4f7ff",font=("Microsoft YaHei UI",10),relief="flat",pady=4
                  ).grid(row=1,column=0,columnspan=5,sticky="ew",pady=(6,0))
        self.iot_button=tk.Button(self.gateway_toolbar,text="IOT 消息流",command=self.open_iot,
            bg="#155777",fg="#e4f7ff",disabledforeground="#8394a7",state="disabled",
            font=("Microsoft YaHei UI",10),relief="flat",pady=4)
        self.iot_button.grid(row=1,column=6,columnspan=3,sticky="ew",pady=(6,0))
        self.info=tk.Frame(right,bg=panel_style["bg"])
        self.info_canvas=tk.Canvas(self.info,bg=panel_style["bg"],highlightthickness=0)
        scroller=ttk.Scrollbar(self.info,orient="vertical",command=self.info_canvas.yview)
        self.info_canvas.configure(yscrollcommand=scroller.set)
        self.info_canvas.pack(side="left",fill="both",expand=True)
        grid=tk.Frame(self.info_canvas,bg=panel_style["bg"])
        window=self.info_canvas.create_window(0,0,anchor="nw",window=grid)
        def resize_info(event):
            width=self.info_canvas.winfo_width()
            height=self.info_canvas.winfo_height()
            if width<2:return
            columns=2 if width>=582 else 1
            if getattr(self,"info_columns",None)!=columns:
                self.info_columns=columns
                for row in range(6):grid.rowconfigure(row,uniform="rows" if row<6//columns else "")
                grid.columnconfigure(1,weight=columns-1,uniform="cards" if columns==2 else "")
                for i,card in enumerate(grid.winfo_children()):
                    card.grid(row=i//columns,column=i%columns)
            self.info_canvas.itemconfigure(window,width=width)
            self.info_canvas.configure(scrollregion=self.info_canvas.bbox("all"))
            if grid.winfo_reqheight()>height:
                if not scroller.winfo_manager():scroller.pack(side="right",fill="y",before=self.info_canvas)
            elif scroller.winfo_manager():scroller.pack_forget()
        grid.bind("<Configure>",resize_info)
        self.info_canvas.bind("<Configure>",resize_info)
        self.fields={}
        groups=[
            ("基本信息",[("型号","model"),("固件版本","fw"),("IP 地址","ip"),("IMEI","imei"),("ICCID","iccid")]),
            ("运行状态",[("信号质量 CSQ","csq"),("运行时间（秒）","uptime_s"),("需要重启","sys_need_reboot"),("最近一次错误","sys_last_error")]),
            ("U1 下行串口",[("波特率","u1_baudrate"),("数据位","u1_databits"),("校验位","u1_parity"),("停止位","u1_stopbits")]),
            ("U2 上行串口",[("波特率","u2_baudrate"),("数据位","u2_databits"),("校验位","u2_parity"),("停止位","u2_stopbits"),
                            ("u2回复延时(ms)","u2_reply_delay_ms")]),
            ("协议转换 / 站点配置",[("当前点表","point_table_id"),("网关对上位机地址","up_slave_addr"),("同类设备序号","meter_index"),("所属项目 ID","project_id")]),
            ("上报策略",[("上报间隔（分钟）","upload_interval_min"),("变化检测（秒）","change_check_sec"),("定时上报","report_real_enable"),("变化上报","report_change_enable"),("写穿透","write_through_en")])]
        self.config_groups=groups[2:]
        self.ehv_groups=self.config_groups[:2]+[
            (groups[4][0],groups[4][1]+[("变频器点表","vfd_table_id"),("本地采样（毫秒）","local_sample_ms")]),
            (groups[5][0],groups[5][1][:-1]+[("MQTT 写使能","mqtt_do_en")])]
        self.ehv_rows={}
        grid.columnconfigure(0,weight=1,uniform="cards")
        for i,(group,items) in enumerate(groups):
            grid.rowconfigure(i,weight=0,uniform="rows")
            card=tk.Frame(grid,bg="#0d1b2d",highlightbackground="#203c55",highlightthickness=1)
            card.grid(row=i//2,column=i%2,sticky="nsew",padx=5,pady=5)
            card.columnconfigure(1,weight=1)
            tk.Label(card,text=group,font=("Microsoft YaHei UI",11,"bold"),anchor="w",
                     bg="#11283e",fg="#62daff",padx=13,pady=6).grid(row=0,column=0,columnspan=2,sticky="ew")
            if i==4:items=self.ehv_groups[2][1]
            if i==5:items=items+[self.ehv_groups[3][1][-1]]
            for row,(label,key) in enumerate(items,1):
                card.rowconfigure(row,weight=1)
                tk.Label(card,text=label,font=("Microsoft YaHei UI",9),fg="#99b3ce",bg="#0d1b2d").grid(
                    row=row,column=0,sticky="w",padx=(13,6),pady=4)
                value=tk.Label(card,text="—",width=1,anchor="e",justify="right",fg="#e7f0fb",
                               bg="#0d1b2d",font=("Microsoft YaHei UI",10,"bold"))
                value.grid(row=row,column=1,sticky="ew",padx=(0,13),pady=4)
                value.bind("<Configure>",lambda e:e.widget.configure(wraplength=max(1,e.width-4)))
                self.fields[key]=value
                if key in ("local_sample_ms","mqtt_do_en","write_through_en","vfd_table_id"):
                    self.ehv_rows[key]=(card,row,card.grid_slaves(row=row))
        self.gateway_keys=tuple(self.fields)+TRACE_KEYS+("active_vfd_table_id",)
        self.gateway_editor=tk.Frame(right,bg="#10243a",highlightbackground="#1d3853",highlightthickness=1)
        self.gateway_entries={}
        editor_groups=[
            ("上报策略",[("upload_interval_min","上报间隔"),("change_check_sec","变化检测"),("report_real_enable","定时上报"),("report_change_enable","变化上报"),("write_through_en","写穿透")]),
            ("协议转换 / 站点配置",[("point_table_id","点表编号"),("up_slave_addr","网关对上位机地址"),("meter_index","同类设备序号")]),
            ("U1 下行参数",[("u1_baudrate","波特率"),("u1_databits","数据位"),("u1_stopbits","停止位"),("u1_parity","校验")]),
            ("U2 上行参数",[("u2_baudrate","波特率"),("u2_databits","数据位"),("u2_stopbits","停止位"),("u2_parity","校验"),
                            ("u2_reply_delay_ms","u2回复延时(ms)")])]
        self.gateway_editor.grid_columnconfigure(0,weight=1);self.gateway_editor.grid_columnconfigure(1,weight=1)
        for gi,(group,items) in enumerate(editor_groups):
            section=tk.LabelFrame(self.gateway_editor,text=group,fg="#54d6ff",bg="#10243a",bd=1,highlightbackground="#1d3853",highlightthickness=1,padx=4,pady=2)
            section.grid(row=gi//2,column=gi%2,sticky="nsew",padx=6,pady=6)
            for i,(tag,label) in enumerate(items):
                box=tk.Frame(section,bg="#10243a");box.grid(row=i//3,column=i%3,sticky="ew",padx=6,pady=6);section.grid_columnconfigure(i%3,weight=1)
                tk.Label(box,text=label,fg="#89a0b8",bg="#10243a").pack(anchor="w")
                ent=tk.Entry(box,bg="#071625",fg="#e7f0fb",insertbackground="white",relief="flat",width=12);ent.pack(anchor="w",pady=4);self.gateway_entries[tag]=ent
        tk.Button(self.gateway_editor,text="写入网关参数",command=self.write_gateway,bg="#266fbd",fg="white",relief="flat",padx=10).grid(row=2,column=0,columnspan=2,padx=8,pady=8,sticky="w")
        self.gateway_actions=tk.Frame(right,bg=panel_style["bg"])
        tk.Button(self.gateway_actions,text="远程重启",command=lambda:self.gateway_action("reboot"),bg="#8b5a24",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(self.gateway_actions,text="恢复出厂设置",command=lambda:self.gateway_action("factoryReset"),bg="#803b4b",fg="white",relief="flat",padx=12,pady=7).pack(side="left")
        self.gateway_status=tk.Label(right,text="尚未读取网关参数",fg="#89a0b8",bg=panel_style["bg"],font=("Segoe UI",9));self.gateway_status.pack(anchor="w",pady=(4,0))
        self.gateway_messages = {}
        self.pending = {}
        self.mid_counter = int.from_bytes(os.urandom(4),"big") % 99999999
        self.selected_sn = None
        self.ota_window=None;self.ota_entries={};self.ota_mid=None;self.ota_download_ok=False;self.ota_verify_ok=False
        self.root.protocol("WM_DELETE_WINDOW",self.close_main)
        self.points_title=tk.Label(right,text="设备点位仪表盘",fg="#e7f0fb",bg=panel_style["bg"],font=("Segoe UI",13,"bold"));self.points_title.pack(anchor="w",pady=(16,6))
        self.points_area=tk.Frame(right,bg=panel_style["bg"]);self.points_area.pack(fill="x")
        self.points_canvas=tk.Canvas(self.points_area,bg=panel_style["bg"],highlightthickness=0,height=500)
        points_scroll=ttk.Scrollbar(self.points_area,orient="vertical",command=self.points_canvas.yview);points_scroll.pack(side="right",fill="y")
        self.points_canvas.pack(side="left",fill="both",expand=True);self.points_canvas.configure(yscrollcommand=points_scroll.set)
        self.points_frame=tk.Frame(self.points_canvas,bg=panel_style["bg"]);self.points_window=self.points_canvas.create_window((0,0),window=self.points_frame,anchor="nw")
        self.points_frame.bind("<Configure>",lambda e:self.points_canvas.configure(scrollregion=self.points_canvas.bbox("all")))
        self.points_canvas.bind("<Configure>",lambda e:self.points_canvas.itemconfigure(self.points_window,width=e.width))
        def scroll_details(event):
            canvas=self.info_canvas if self.info.winfo_manager() else self.points_canvas
            if str(event.widget).startswith(str(canvas)) and canvas.yview()!=(0.0,1.0):
                canvas.yview_scroll(int(-event.delta/120),"units")
        self.points_canvas.bind_all("<MouseWheel>",scroll_details)
        self.points_title.pack_forget();self.points_area.pack_forget()
        self.control_bar=tk.Frame(right,bg="#0d1b2d",highlightbackground="#1d3853",highlightthickness=1);self.control_bar.pack(fill="x",pady=16)
        self.query_button=tk.Button(self.control_bar,text="查询网关参数",command=self.call,bg="#266fbd",fg="white",relief="flat",padx=12,pady=8);self.query_button.pack(side="left",padx=14,pady=14)
        self.control_bar.pack_forget()
        raw_header=tk.Frame(raw_panel,bg=panel_style["bg"]);raw_header.pack(fill="x",padx=16,pady=(10,4))
        self.raw_title=tk.Label(raw_header,text="原始消息流",fg="#e7f0fb",bg=panel_style["bg"],font=("Segoe UI",14,"bold"));self.raw_title.pack(side="left")
        tk.Button(raw_header,text="清屏",command=self.clear_log,bg="#26384b",fg="#e7f0fb",relief="flat",padx=8,pady=3).pack(side="right")
        self.log=tk.Text(raw_panel,bg="#102238",padx=6,pady=6,fg="#9eb8cf",insertbackground="white",height=10,relief="flat",font=("Consolas",10));self.log.pack(fill="both",expand=True,padx=10,pady=(4,10))
        self.log_lines=deque()
        self.log.configure(state="disabled")
        self.overview=ProjectOverview(body,self)
        self.refresh()
        if self.projects:self.show_project(self.projects[0])
    def resize_raw_panel(self,event=None):
        width=self.split.winfo_width()
        if width>300:
            self.root.after_idle(self.set_raw_sash)
    def set_raw_sash(self):
        try:
            width=self.split.winfo_width()
            self.split.sash_place(0,max(540,width-RAW_PANEL_WIDTH-int(self.split["sashwidth"])),0)
        except tk.TclError:
            pass
    def post(self,delay,callback,*args):
        self.ui_queue.put((delay,callback,args))

    def drain_ui(self):
        try:
            for _ in range(64):
                try:delay,callback,args=self.ui_queue.get_nowait()
                except queue.Empty:break
                if delay:self.root.after(delay,callback,*args)
                else:callback(*args)
        finally:
            self.root.after(20 if self.ui_queue.empty() else 1,self.drain_ui)

    def event(self,a,b):self.post(0,self.logline,a,b)

    @staticmethod
    def update_label(widget,text,fg=None):
        if str(widget["text"])!=text:widget.configure(text=text)
        if fg and widget["fg"]!=fg:widget.configure(fg=fg)
    def logline(self,a,b):
        record=time.strftime("%H:%M:%S")+"  "+a+"  "+b+"\n"
        self.log.configure(state="normal")
        if self.log_lines:self.log.insert("end","\n"+"─"*max(20,int(self.log.winfo_width()/8))+"\n")
        self.log.insert("end",record)
        self.log_lines.append(record.count("\n"))
        if len(self.log_lines)>LOG_LIMIT:
            # 删除整条消息及后面的两行分隔符，保留多行 JSON 的完整性。
            self.log.delete("1.0",f"{self.log_lines.popleft()+3}.0")
        self.log.configure(state="disabled")
        self.log.see("end")
        if a=="broker":
            if "已连接" in b:self.status.configure(text="● 已连接 MQTT 服务器",fg="#4fe0a2")
            elif "连接失败" in b or "正在重新订阅" in b:self.status.configure(text="● 正在连接 MQTT 服务器",fg="#ffc857")
    def clear_log(self):
        self.log.configure(state="normal")
        self.log.delete("1.0","end")
        self.log.configure(state="disabled")
        self.log_lines.clear()
    def device_table(self, d):
        if not d.get("online"):
            return None
        try:
            number = int(str(d.get("point_table_id", "")))
        except ValueError:
            return None
        return number if number > 0 and number != 9999 else None

    def vfd_numbers(self):
        return sorted(n for n, meta in self.table_metadata.items()
                      if 2 <= n <= 99 and meta.get("kind") == "vfd")

    def epm_numbers(self):
        return sorted(n for n in self.point_tables if 2 <= n <= 99
                      and self.table_metadata[n].get("kind") != "vfd")

    @staticmethod
    def active_vfd(d):
        # 旧固件只报告点表 1，等价于日业。新固件重启前仍按运行型号显示。
        try:return int(str(d.get("active_vfd_table_id",d.get("vfd_table_id",7))))
        except ValueError:return -1

    def point_rows(self, d, number):
        if number is None:
            return []
        if number in self.point_tables:
            rows = self.point_tables[number]
            if number == 1:
                active = self.active_vfd(d)
                base = [r for r in rows if r[0] not in ("freq_fb","freq_sp")]
                if active < 0:
                    return []
                if active not in self.vfd_numbers():
                    return base
                drive = self.point_tables[active]
                if str(active) != str(d.get("vfd_table_id",active)):
                    drive = [(t,"r",label) for t,_,label in drive]
                return base + drive
            if number in self.vfd_numbers():
                # 老 EPM 若仍上报独立变频器，只供查看，不授予组合表的写权限。
                return [(t,"r",label) for t,_,label in rows]
            if number == 2:
                return [row for row in rows if row[0] not in PT2_HIDDEN_TAGS]
            return rows
        # 未安装的点表仅展示本次上线后收到的原始字段，权限只由本地点表授予。
        points = d.get("attached", {}).get(MQTT_DEVICE_ID, {}).get("points", {})
        return [(tag, "r", tag) for tag, item in points.items()
                if tag != "mid" and isinstance(item, dict) and "v" in item]

    def device_name(self, d, number):
        if number not in self.point_tables:
            return f"点表 {number}（只读）"
        name = self.table_metadata[number]["name"]
        title = name + " " + str(d.get("meter_index") or "—")
        if number == 1:
            title += " · " + self.table_caption(self.active_vfd(d))
        return title

    def refresh(self, sn=None):
        if sn is None:
            counts=Counter(normalized_sn(d["sn"]) for d in self.devices)
            self.duplicate_sns={key for key,count in counts.items() if count>1}
            active=set()
            for d in self.devices:
                if gateway_row_key(d) in active:d["_row_key"]=f"{d['sn']}~{id(d)}"
                active.add(gateway_row_key(d))
            self.projects=list(dict.fromkeys(self.projects+[project_name(d) for d in self.devices]))
            ids=["p:"+p for p in self.projects]
            for pid in set(self.tree.get_children())-set(ids):self.tree.delete(pid)
            for i,pid in enumerate(ids):
                if not self.tree.exists(pid):self.tree.insert("",i,iid=pid,values=(pid[2:],))
        elif normalized_sn(sn) in self.duplicate_sns:
            # 旧名单的重复 SN 共享一次上报，仍按各自的行标识修改或删除。
            matches=[d for d in self.devices if d["sn"]==sn]
            for d in matches[1:]:
                for key in (*self.gateway_keys,"online","last_seen","last","live_heartbeat","attached"):
                    if key in matches[0]:d[key]=matches[0][key]
                    else:d.pop(key,None)
        self.overview.refresh(sn)

    def set_gateway_status(self, sn, text, color):
        self.gateway_messages[sn] = (text, color)
        if self.selected_sn == sn:
            self.gateway_status.configure(text=text, fg=color)

    def project_click(self,event):
        pid=self.tree.identify_row(event.y)
        if pid:
            self.tree.focus_set()
            self.show_project(pid[2:])
        return "break"

    def project_selected(self,event):
        selected=self.tree.selection()
        if selected and selected[0][2:]!=self.current_project:
            self.show_project(selected[0][2:])

    def focus_project(self,name):
        self.current_project=name
        pid="p:"+name
        if self.tree.selection()!=(pid,):self.tree.selection_set(pid)
        self.tree.focus(pid)
        self.tree.see(pid)

    def back_to_project(self):
        if self.current_project:self.show_project(self.current_project)

    def show_project(self,name):
        self.selected_sn=self.selected_dev=None
        for widget in (self.nav,self.info,self.points_title,self.points_area,self.control_bar,self.gateway_toolbar):
            widget.pack_forget()
        self.gateway_status.configure(text="")
        if name is None:
            self.current_project=None
            self.overview.hide()
            self.overview.last_project=None
            self.overview.rows.clear()
            self.overview.render()
            self.title.configure(text="请先添加项目")
            self.meta.configure(text="通过左侧的「添加项目」创建项目，再添加网关。")
            return
        self.focus_project(name)
        self.overview.show(name)

    def show_gateway(self,device):
        index=next((i for i,d in enumerate(self.devices) if d is device),None)
        if index is None:return
        self.focus_project(project_name(device))
        self.overview.hide()
        self.selected=index
        self.selected_sn=device["sn"]
        self.selected_dev=None
        self.nav.pack(before=self.title,fill="x",pady=(0,8))
        self.render_detail()

    def toggle_device(self):
        if self.selected_sn is None:return
        self.selected_dev=None if self.selected_dev else MQTT_DEVICE_ID
        self.render_detail()

    def render_detail(self):
        d=self.devices[self.selected]
        text, color = self.gateway_messages.get(self.selected_sn, ("尚未读取网关参数", "#89a0b8"))
        self.update_label(self.gateway_status,text,color)
        number = self.device_table(d)
        if number is None:
            self.selected_dev = None
        if self.selected_dev is None:
            self.device_button.configure(text="查看挂载设备 →" if number else "暂无挂载设备",
                                         state="normal" if number else "disabled")
            self.title.configure(text="网关 · "+d.get("name","设备"))
            enabled=bool(iot_topic(d))
            self.iot_button.configure(state="normal" if enabled else "disabled",bg="#155777" if enabled else "#26384b")
            detail = d.get("project","未分组")+" · 网关自身参数"
            if str(d.get("modbus_trace_enable"))=="1":
                detail+="  ·  抓包中 "+TRACE_PORTS.get(str(d.get("modbus_trace_port")),"")
            if number is not None and number not in self.point_tables:
                detail += f"  ·  点表 {number} 未安装，使用通用只读模式"
            elif d.get("online") and number is None and str(d.get("point_table_id") or "") not in ("", "9999"):
                detail += f"  ·  未安装或无效的点表 {d['point_table_id']}"
            self.meta.configure(text=d["sn"]+"  ·  "+detail)
            if not self.info.winfo_manager():
                self.info.pack_forget();self.gateway_toolbar.pack_forget()
                self.gateway_toolbar.pack(fill="x",pady=(0,8))
                self.info.pack(fill="both",expand=True)
                self.gateway_editor.pack_forget();self.gateway_actions.pack_forget();self.control_bar.pack_forget()
                self.points_title.pack_forget();self.points_area.pack_forget();self.control_bar.pack_forget()
            ehv=self.is_ehv(d)
            for key,(card,row,widgets) in self.ehv_rows.items():
                visible=ehv if key!="write_through_en" else not ehv
                if bool(widgets[0].winfo_manager())!=visible:
                    card.rowconfigure(row,weight=int(visible))
                    for w in widgets:
                        if visible:w.grid()
                        else:w.grid_remove()
            for tag,widget in self.fields.items():
                value=str(d.get(tag,"—"))
                color="#e7f0fb"
                if not d.get("online") or tag not in d:
                    value,color="—","#89a0b8"
                elif tag=="project_id" and value=="needSetProjectId":
                    value,color="未配置","#ffc562"
                elif tag=="sys_need_reboot":
                    reboot=value.lower() in ("1","true")
                    value,color=("需要重启","#ff6b7a") if reboot else ("不需要","#4fe0a2")
                elif tag=="sys_last_error":
                    error=str(d.get(tag,"") or "")
                    value,color=(error,"#ff6b7a") if error else ("无错误","#4fe0a2")
                elif tag in ("point_table_id","vfd_table_id") and value.isascii() and value.isdigit() and len(value)<=5:
                    if value=="9999":color="#ff6b7a"
                    value=self.table_caption(int(value))
                    if tag=="vfd_table_id" and str(self.active_vfd(d))!=str(d[tag]):
                        value+="（未生效）"
                        color="#ffc562"
                self.update_label(widget,value,color)
        else:
            dev=d.get("attached",{}).get(self.selected_dev,{})
            self.device_button.configure(text="返回网关详情",state="normal")
            self.update_label(self.title,"挂载设备 · " + self.device_name(d, number))
            address=d.get("up_slave_addr") or "—"
            self.update_label(self.meta,f"{d['sn']}  ·  上位机地址 {address}  ·  点位数量 {len(self.point_rows(d, number))}")
            if not self.points_area.winfo_manager() or self.point_layout is None:
                self.info.pack_forget()
                self.gateway_editor.pack_forget()
                self.gateway_actions.pack_forget()
                self.gateway_toolbar.pack_forget()
                self.query_button.configure(text="读取设备全量",command=self.call_device)
                self.points_title.pack(anchor="w",pady=(16,6))
                self.control_bar.pack(side="bottom",fill="x",pady=(8,0))
                self.points_area.pack(fill="both",expand=True)
            self.render_points(dev.get("points",{}),self.selected_dev,d["sn"])
        if self.selected_dev is None:self.render_points({},None,d["sn"])

    def render_points(self,points,dev_id,sn):
        table_id=self.device_table(self.devices[self.selected]) if dev_id else None
        order=self.point_rows(self.devices[self.selected],table_id)
        layout=(sn,dev_id,table_id,tuple(order))
        if self.point_layout==layout:
            self.update_points(points)
            return
        self.point_layout=layout
        self.point_widgets.clear()
        for w in self.points_frame.winfo_children():w.destroy()
        self.points_canvas.yview_moveto(0)
        if dev_id is None:return
        fallback = table_id is not None and table_id not in self.point_tables
        self.points_title.configure(
            text=f"点表 {table_id} 未安装 · 通用只读模式" if fallback else
                 "设备点位仪表盘 · 当前变频器不支持频率给定" if table_id==1 and
                 any(t=="freq_fb" for t,_,_ in order) and not any(t=="freq_sp" for t,_,_ in order)
                 else "设备点位仪表盘",
            fg="#ffc857" if fallback else "#e7f0fb")
        if fallback and not order:
            tk.Label(self.points_frame, text="等待设备上报，也可以点击下方“读取设备全量”。",
                     fg="#89a0b8", bg="#07111f").pack(anchor="w", pady=8)
        units={p["tag"]:p["unit"] for p in self.table_metadata.get(table_id,{}).get("points",[])
               if isinstance(p.get("unit"),str) and p["unit"]}
        has_writes=any(rw in ("rw","w") for _,rw,_ in order)
        for tag,rw,label in order:
            unpolled=rw=="w" and tag in self.table_metadata[table_id].get("unpolled",[])
            card=tk.Frame(self.points_frame,bg="#10243a",highlightbackground="#1d3853",highlightthickness=1);card.pack(fill="x",pady=4)
            card.columnconfigure(0,weight=1)
            tk.Label(card,text=tag if fallback else f"{label}（{tag}）",fg="#e7f0fb",bg="#10243a",font=("Segoe UI",10,"bold"),anchor="w").grid(row=0,column=0,sticky="ew",padx=(10,4),pady=12)
            tk.Label(card,text="值",fg="#89a0b8",bg="#10243a").grid(row=0,column=1)
            val=tk.Label(card,fg="#e7f0fb",bg="#10243a",font=("Segoe UI",12,"bold"),width=11,anchor="w")
            val.point_unit=units.get(tag,"")
            if val.point_unit or table_id==11:val.configure(width=0)
            card.columnconfigure(2,minsize=118 if units else 0)
            val.grid(row=0,column=2,sticky="w",padx=(0,5))
            quality=tk.Label(card,fg="#54d6ff",bg="#10243a",width=5,anchor="w")
            quality.grid(row=0,column=3)
            ent=None
            writable=rw in ("rw","w")
            access={"w":"只写","rw":"可写","r":"只读"}[rw]
            badge=tk.Label(card,text=access,fg="#4fe0a2" if writable else "#89a0b8",bg="#10243a",font=("Segoe UI",9,"bold"),width=5)
            badge.grid(row=0,column=4)
            if has_writes:
                card.columnconfigure(5,minsize=96)
                card.columnconfigure(6,minsize=64)
            if writable:
                ent=tk.Entry(card,bg="#071625",fg="#e7f0fb",insertbackground="white",relief="flat",width=11)
                ent.grid(row=0,column=5,padx=5)
                ent.auto_value=""
                tk.Button(card,text="写入",command=lambda t=tag,e=ent:self.write_point(sn,t,e.get()),bg="#266fbd",fg="white",relief="flat",padx=8).grid(row=0,column=6,padx=(0,8))
            self.point_widgets[tag]=(val,quality,badge,ent,unpolled)
        self.update_points(points)

    def update_points(self,points):
        for tag,(val,quality,_,entry,unpolled) in self.point_widgets.items():
            item={} if unpolled else points.get(tag,{})
            if not isinstance(item,dict):item={"v":item}
            text=display_point_value(item.get("v","—"))
            if self.point_layout[2] == 11:
                text=gmc_reading(tag,text,val.point_unit,item.get("q"))
            elif val.point_unit and text not in ("—","", "None"):
                text+=" "+val.point_unit
            self.update_label(val,text)
            self.update_label(quality,"q="+str(item.get("q","—")))
            if entry is None or unpolled:continue
            value=str(item.get("v",""))
            if value!=entry.auto_value and entry.get()==entry.auto_value and entry.focus_get()!=entry:
                entry.delete(0,"end")
                entry.insert(0,value)
                entry.auto_value=value

    def write_point(self,sn,tag,value):
        gateway = next((d for d in self.devices if d["sn"] == sn), None)
        number = self.device_table(gateway) if gateway else None
        if not any(key == tag and rw in ("rw", "w")
                   for key, rw, _ in self.point_rows(gateway,number)):
            return messagebox.showwarning("无法写入", "当前网关离线或点表未授权写入该点位。")
        value=self.normalize_value(value)
        if number==11:
            if tag=="run_mode" and value not in ("1","2"):
                return messagebox.showwarning("参数错误","设定模式仅支持 1（制热）或 2（制冷）。")
            if tag in ("cool_set_temp","heat_set_temp") and (
                not re.fullmatch(r"-?[0-9]{1,4}",value) or abs(int(value))>3276):
                return messagebox.showwarning("参数错误","请输入可换算为设备寄存器值的整数温度（℃）。")
            if tag in ("power_on_cmd","power_off_cmd","reset_cmd") and value not in ("0","1"):
                return messagebox.showwarning("参数错误","命令写 1 执行，写 0 无动作。")
        if number==1:
            if self.normalize_value(gateway.get("mqtt_do_en",""))=="0":
                return messagebox.showwarning("无法写入","当前循环泵已关闭 MQTT 写使能。")
            if tag=="onoff_cmd" and value not in ("0","1"):
                return messagebox.showwarning("参数错误","启停指令仅允许 0 或 1。")
            if tag=="freq_sp" and (not re.fullmatch("[0-9]{1,5}",value) or int(value)>65535):
                return messagebox.showwarning("参数错误","请输入 0～65535 的寄存器整数，单位为 0.01 Hz。")
        try:self.send_request(sn,"s","set",{tag:value},"device_write",tag)
        except Exception as e:messagebox.showerror("写入失败",str(e))
    def open_diagnostic(self):
        if self.selected_sn is None:return
        d=self.devices[self.selected]
        sn=d["sn"]
        win=self.diagnostics.get(sn)
        if win and win.device is not d:
            win.destroy()
            win=None
        if win:
            win.deiconify()
            win.lift()
            return
        win=DiagnosticWindow(self,(d,sn))
        self.diagnostics[sn]=win
        win.start()

    def open_iot(self):
        target=self.current_target()
        if not target or not iot_topic(target[0]):return
        d,sn=target
        if sn in self.iot_windows:
            win=self.iot_windows[sn]
            win.deiconify();win.lift()
            return
        if not self.iot_secret:
            self.iot_secret=iot_password() or simpledialog.askstring("公司服务器","请输入公司 MQTT 密码（仅本次运行使用）",show="*",parent=self.root)
        if not self.iot_secret or not self.valid_target(target) or not iot_topic(d):return
        self.iot_windows[sn]=IotWindow(self,d,self.iot_secret)

    def open_trace(self):
        target=self.current_target()
        if not target:return
        d,sn=target
        if sn in self.trace_windows:
            win=self.trace_windows[sn]
            win.deiconify();win.lift()
            return
        self.trace_windows[sn]=TraceWindow(self,target,self.traces.setdefault(sn,TraceHistory()))
        self.trace_windows[sn].query()

    def trace_notice(self,sn,text,error=False):
        if sn in self.trace_windows:self.trace_windows[sn].notice(text,error)

    def current_target(self):
        if self.selected_dev is None and self.selected_sn is not None:
            d=self.devices[self.selected]
            if d["sn"]==self.selected_sn:return d,d["sn"]

    def valid_target(self,target):
        gateway,sn=target
        if gateway.get("sn")==sn and any(d is gateway for d in self.devices):
            return True
        messagebox.showwarning("操作已停止",f"网关 {sn} 已删除或更换 SN，请关闭窗口后重新选择。")
        return False

    def confirm_target(self,target,parent,action):
        if not self.valid_target(target):return False
        gateway,sn=target
        if self.selected_sn==sn:return True
        current=next((d for d in self.devices if d["sn"]==self.selected_sn),None)
        viewing=f"{current['name']}（SN {current['sn']}）" if current else "未选择网关"
        prompt=(f"主界面当前显示：{viewing}\n"
                f"此窗口绑定的网关：{gateway['name']}（SN {sn}）\n\n"
                f"确定继续对 {gateway['name']} 执行{action}吗？")
        return messagebox.askokcancel("操作目标与当前选择不一致",prompt,parent=parent,
                                      default="cancel",icon="warning") and self.valid_target(target)

    def table_caption(self,number):
        if number==0:return "（0）仅本机 DI/DO"
        if number==-1:return "数据业务未启动"
        name="未配置" if number==9999 else self.table_metadata.get(number,{}).get("name","未安装")
        return f"（{number}）{name}"

    def table_picker(self,parent,current,tag):
        vfd=tag=="vfd_table_id"
        fixed=not vfd and current=="1"
        numbers=([0]+self.vfd_numbers() if vfd else
                 [1] if fixed else self.epm_numbers()+[9999])
        choices={self.table_caption(n):str(n) for n in numbers}
        bg,fg="#071625","#e7f0fb"
        style="PointTable.TCombobox"
        self.style.configure(style,fieldbackground=bg,background=bg,foreground=fg,
                             arrowcolor=fg,bordercolor="#1d3853",lightcolor=bg,darkcolor=bg)
        self.style.map(style,fieldbackground=[("",bg)],background=[("",bg)],
                       foreground=[("disabled","#89a0b8"),("",fg)],
                       selectbackground=[("",bg)],selectforeground=[("",fg)])
        for option,color in (("background",bg),("foreground",fg),
                             ("selectBackground","#266fbd"),("selectForeground","white")):
            self.root.option_add("*tablepicker*Listbox."+option,color)
        picker=ttk.Combobox(parent,name="tablepicker",style=style,values=list(choices),width=24,
                            state="disabled" if fixed else "readonly")
        caption=next((k for k,v in choices.items() if v==current),None)
        if caption is None:
            caption=f"（{current}）未安装" if current else "尚未读取"
            choices[caption]=current
        picker.table_choices=choices
        picker.set(caption)
        picker.pack(fill="x",pady=4)
        return picker

    @staticmethod
    def is_ehv(d):
        return str(d.get("point_table_id"))=="1" or d.get("model")=="SW1004V-10" or "mqtt_do_en" in d

    def config_value(self,tag,raw):
        text=str(raw).strip()
        if tag in ("report_real_enable","report_change_enable","write_through_en","mqtt_do_en"):
            value=self.normalize_value(text)
            if value not in ("0","1"):raise ValueError("请输入 0、1、true 或 false")
            return value
        if tag=="project_id":
            if not isinstance(raw,str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",raw):
                raise ValueError("请输入 1 至 64 位英文字母、数字、短横线或下划线")
            return raw
        if tag.endswith("_parity"):
            if text.upper() not in ("N","E","O"):raise ValueError("校验位应为 N、E 或 O")
            return text.upper()
        if tag in ("vfd_table_id","point_table_id"):
            allowed=[0]+self.vfd_numbers() if tag=="vfd_table_id" else self.epm_numbers()+[9999]
            if not re.fullmatch("[0-9]{1,5}",text) or int(text) not in allowed:
                raise ValueError("请选择该板型支持的已安装点表")
            return str(int(text))
        ranges={"upload_interval_min":(1,60),"change_check_sec":(1,60),"local_sample_ms":(100,10000),
                "up_slave_addr":(1,247),"meter_index":(1,32),
                "baudrate":(1200,115200),"databits":(5,8),"stopbits":(1,2),"reply_delay_ms":(0,2000)}
        low,high=ranges[re.sub(r"^u[12]_","",tag)]
        if not re.fullmatch("[0-9]{1,10}",text) or not low<=int(text)<=high:
            raise ValueError(f"请输入 {low} 至 {high} 的整数")
        return str(int(text))

    def config_comparison(self,tag,raw):
        # 允许旧固件存在超出当前范围的值，未编辑的字段无需重新提交。
        try:return self.config_value(tag,raw)
        except ValueError:return str(raw).strip()

    def write_gateway(self):
        entries=getattr(self,"config_entries",None)
        if not entries or not self.confirm_target(self.config_target,self.config_window,"参数写入"):return
        d,sn=self.config_target
        values={}
        for tag,entry in entries.items():
            if tag=="project_id" and (tag not in d or entry["state"]=="disabled"):continue
            original=self.config_original[tag]
            raw=entry.get()
            if tag in ("point_table_id","vfd_table_id"):
                if entry.instate(["disabled"]):continue
                if entry.table_choices.get(raw,"")!=original and (tag=="vfd_table_id") != self.is_ehv(d):
                    return messagebox.showwarning("板型已变化","请重新读取网关参数并打开配置窗口。")
                raw=entry.table_choices.get(raw,"")
            if tag=="project_id":
                if raw==original:continue
            elif self.config_comparison(tag,raw)==original:continue
            try:value=self.config_value(tag,raw)
            except ValueError as exc:
                entry.focus_set()
                return messagebox.showwarning("参数错误",f"{self.config_labels[tag]}（{tag}）{exc}",parent=self.config_window)
            latest=self.config_comparison(tag,d.get(tag,""))
            if value==latest:continue
            if latest!=original:
                return messagebox.showwarning("参数已更新",
                    f"{self.config_labels[tag]}（{tag}）已变为 {latest}，请重新打开配置窗口核对。此次未发送。",
                    parent=self.config_window)
            values[tag]=value
        if not values:
            return messagebox.showinfo("无需写入","没有需要更新的参数。",parent=self.config_window)
        if "project_id" in values:
            project=values["project_id"]
            effect="禁用公司服务器 B" if project=="needSetProjectId" else f"切换到公司项目 {project}"
            if not messagebox.askyesno("确认项目配置",f"网关 {sn} 重启后将{effect}。\n只保存参数，不自动重启。确认写入吗？",parent=self.config_window):return
            if not self.valid_target(self.config_target):return
        try:
            self.send_request(sn,"s2","set",values,"gateway_write","网关参数")
            if getattr(self,"config_window",None) is not None and self.config_window.winfo_exists():
                self.config_entries=None
                self.config_window.destroy()
                self.config_window=None
        except Exception as e:messagebox.showerror("写入失败",str(e))
    def open_gateway_config(self):
        target=self.current_target()
        if not target:return
        if getattr(self,"config_window",None) is not None and self.config_window.winfo_exists():
            if self.config_target[1]!=target[1]:
                messagebox.showinfo("配置窗口已打开",f"当前窗口仍对应网关 {self.config_target[1]}，请先关闭该窗口。")
            self.config_window.lift();return
        self.config_target=target
        d,sn=target
        win=tk.Toplevel(self.root);self.config_window=win;win.title("网关配置 · "+d.get("name","设备"));center_dialog(self.root,win,760,590);win.configure(bg="#07111f");win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW",lambda:(setattr(self,"config_entries",None),win.destroy()))
        tk.Label(win,text="网关配置参数",fg="#e7f0fb",bg="#07111f",font=("Microsoft YaHei UI",16,"bold")).pack(anchor="w",padx=13,pady=(10,1))
        tk.Label(win,text=d["sn"]+"  ·  仅写入已修改的参数",fg="#99b3ce",bg="#07111f").pack(anchor="w",padx=13,pady=(0,6))
        area=tk.Frame(win,bg="#07111f");area.pack(fill="both",expand=True,padx=9)
        self.config_entries={}
        self.config_original={}
        self.config_labels={}
        ehv=self.is_ehv(d)
        for i,(group,items) in enumerate(self.ehv_groups if ehv else self.config_groups):
            area.columnconfigure(i%2,weight=1,uniform="cards")
            area.rowconfigure(i//2,weight=1,uniform="rows")
            card=tk.Frame(area,bg="#0d1b2d",highlightbackground="#203c55",highlightthickness=1)
            card.grid(row=i//2,column=i%2,sticky="nsew",padx=4,pady=4)
            card.columnconfigure(1,weight=1)
            tk.Label(card,text=group,font=("Microsoft YaHei UI",11,"bold"),anchor="w",
                     bg="#11283e",fg="#62daff",padx=10,pady=4).grid(row=0,column=0,columnspan=2,sticky="ew")
            for row,(label,tag) in enumerate(items,1):
                if tag=="point_table_id":label="点表编号"
                self.config_original[tag]=self.config_comparison(tag,d.get(tag,""))
                self.config_labels[tag]=label
                card.rowconfigure(row,weight=1)
                tk.Label(card,text=label,font=("Microsoft YaHei UI",9),fg="#99b3ce",bg="#0d1b2d").grid(
                    row=row,column=0,sticky="w",padx=(10,4),pady=2)
                box=tk.Frame(card,bg="#0d1b2d")
                box.grid(row=row,column=1,sticky="e",padx=(0,10),pady=2)
                if tag in ("point_table_id","vfd_table_id"):
                    if tag=="point_table_id" and ehv:self.config_original[tag]="1"
                    ent=self.table_picker(box,self.config_original[tag],tag)
                    if tag=="vfd_table_id" and tag not in d:
                        ent.set("未读取或旧固件")
                        ent.configure(state="disabled")
                    ent.configure(font=("Microsoft YaHei UI",9),justify="right",width=23)
                    ent.pack_configure(pady=0)
                else:
                    ent=tk.Entry(box,bg="#071625",fg="#e7f0fb",insertbackground="white",
                                 relief="flat",width=24 if tag=="project_id" else 14,justify="right",font=("Microsoft YaHei UI",10),
                                 highlightthickness=1,highlightbackground="#203c55",highlightcolor="#62daff")
                    ent.pack(fill="x",ipady=1)
                    ent.insert(0,str(d.get(tag,"")))
                    if tag=="project_id" and tag not in d:
                        ent.insert(0,"未读取或固件不支持")
                        ent.configure(state="disabled",disabledforeground="#99b3ce",disabledbackground="#071625")
                self.config_entries[tag]=ent
        hint="所属项目 ID 重启后生效。填 needSetProjectId 可停用 B，恢复出厂也会清除项目。"
        if ehv:hint="变频器换表会重设 U1，重启生效。0 仅使用本机 IO，ABB 暂无频率给定。"
        tk.Label(win,text=hint,bg="#07111f",fg="#ffc562").pack(anchor="w",padx=13)
        buttons=tk.Frame(win,bg="#07111f");buttons.pack(fill="x",padx=13,pady=9)
        tk.Button(buttons,text="写入网关参数",command=self.write_gateway,bg="#266fbd",fg="white",font=("Microsoft YaHei UI",9),relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="取消",command=lambda:(setattr(self,"config_entries",None),win.destroy()),bg="#38536b",fg="white",font=("Microsoft YaHei UI",9),relief="flat",padx=12,pady=7).pack(side="left")
        win.after_idle(lambda:win.minsize(win.winfo_reqwidth(),win.winfo_reqheight()))
    def gateway_action(self,action):
        target=self.current_target()
        if not target:return
        d,sn=target
        title="远程重启" if action=="reboot" else "恢复出厂设置"
        if not messagebox.askyesno("确认操作",f"确定要对网关 {d['name']}（SN {sn}）执行“{title}”吗？"):return
        if not self.valid_target(target):return
        try:self.send_request(sn,"s2","set",{"sys_action":action},"action",title)
        except Exception as e:messagebox.showerror("操作失败",str(e))
    def open_ota(self,target=None):
        if getattr(self,"ota_file_error",None):
            self.ota_profile=self.load_ota_profile()
            if self.ota_file_error:return
        target=target or self.current_target()
        if not target or not self.valid_target(target):return
        for window in (self.ota_window,getattr(self,"firmware_manager",None)):
            if window is not None and window.winfo_exists():
                if self.ota_target[1]!=target[1]:
                    messagebox.showinfo("OTA 窗口已打开",f"当前窗口仍对应网关 {self.ota_target[1]}，请先关闭该窗口。")
                window.lift();return
        self.ota_target=target
        d,sn=target
        win=tk.Toplevel(self.root);self.firmware_manager=win;win.title("固件版本管理器 · "+d.get("name","设备"));center_dialog(self.root,win,960,590);win.configure(bg="#07111f");win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW",win.destroy)
        tk.Label(win,text="固件版本管理器",fg="#e7f0fb",bg="#07111f",font=("Segoe UI",16,"bold")).pack(anchor="w",padx=20,pady=(18,4))
        tk.Label(win,text=f"网关 SN：{sn}  ·  选择已保存的固件版本，或添加新的固件信息",fg="#89a0b8",bg="#07111f").pack(anchor="w",padx=20,pady=(0,12))
        cols=("version","size","crc","url");tree=ttk.Treeview(win,columns=cols,show="headings",height=11);self.ota_profiles_tree=tree
        for col,text,width in (("version","版本号",100),("size","文件大小",100),("crc","CRC32",110),("url","固件 URL",390)):
            tree.heading(col,text=text);tree.column(col,width=width,anchor="w")
        tree.pack(fill="both",expand=True,padx=20,pady=4);self.refresh_ota_profiles()
        buttons=tk.Frame(win,bg="#07111f");buttons.pack(fill="x",padx=20,pady=14)
        tk.Button(buttons,text="添加固件信息",command=self.add_ota_profile,bg="#266fbd",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="从 URL 导入",command=lambda:FirmwareImport(self),bg="#167765",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="修改固件信息",command=self.edit_ota_profile,bg="#527b9c",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="删除固件信息",command=self.delete_ota_profile,bg="#803b4b",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="选择固件信息",command=self.select_ota_profile,bg="#8a4fb3",fg="white",relief="flat",padx=12,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="取消",command=win.destroy,bg="#38536b",fg="white",relief="flat",padx=12,pady=7).pack(side="right")
    def refresh_ota_profiles(self):
        if not hasattr(self,"ota_profiles_tree") or not self.ota_profiles_tree.winfo_exists():return
        for item in self.ota_profiles_tree.get_children():self.ota_profiles_tree.delete(item)
        for p in self.ota_profile.get("profiles",[]):self.ota_profiles_tree.insert("","end",values=(p.get("version",""),p.get("size",""),p.get("crc",""),p.get("url","")))
    def add_ota_profile(self):
        win=tk.Toplevel(self.firmware_manager);win.title("添加固件信息");center_dialog(self.root,win,560,300);win.configure(bg="#07111f");entries={};win.grab_set()
        form=tk.Frame(win,bg="#0d1b2d");form.pack(fill="x",padx=18,pady=18)
        for i,(key,label) in enumerate((("version","版本号"),("url","固件 URL"),("size","文件大小（字节）"),("crc","CRC32"))):
            tk.Label(form,text=label,fg="#89a0b8",bg="#0d1b2d").grid(row=i,column=0,sticky="w",padx=12,pady=7);ent=tk.Entry(form,bg="#071625",fg="#e7f0fb",insertbackground="white",relief="flat",width=45);ent.grid(row=i,column=1,padx=12,pady=7);entries[key]=ent
        def save():
            vals={k:e.get().strip() for k,e in entries.items()}
            self.store_profile(vals,win)
        bar=tk.Frame(win,bg="#07111f");bar.pack(fill="x",padx=18);tk.Button(bar,text="保存",command=save,bg="#266fbd",fg="white",relief="flat",padx=14,pady=7).pack(side="left");tk.Button(bar,text="取消",command=win.destroy,bg="#38536b",fg="white",relief="flat",padx=14,pady=7).pack(side="left",padx=8)
    def delete_ota_profile(self):
        s=self.ota_profiles_tree.selection()
        if not s:return
        index=self.ota_profiles_tree.index(s[0])
        profiles=list(self.ota_profile["profiles"])
        version=profiles[index]["version"]
        if not messagebox.askyesno("确认删除","确定删除固件版本“%s”吗？"%version,parent=self.firmware_manager):return
        profiles.pop(index)
        data=dict(self.ota_profile,profiles=profiles)
        if data.get("last_selected")==version:data["last_selected"]=""
        if self.save_ota_file(data,self.firmware_manager):self.refresh_ota_profiles()
    def edit_ota_profile(self):
        s=self.ota_profiles_tree.selection()
        if not s:return messagebox.showinfo("提示","请先选择一个固件版本。",parent=self.firmware_manager)
        index=self.ota_profiles_tree.index(s[0])
        profile=self.ota_profile["profiles"][index]
        win=tk.Toplevel(self.firmware_manager);win.title("修改固件信息");center_dialog(self.root,win,560,300);win.configure(bg="#07111f");entries={};win.grab_set()
        form=tk.Frame(win,bg="#0d1b2d");form.pack(fill="x",padx=18,pady=18)
        for i,(key,label) in enumerate((("version","版本号"),("url","固件 URL"),("size","文件大小（字节）"),("crc","CRC32"))):
            tk.Label(form,text=label,fg="#89a0b8",bg="#0d1b2d").grid(row=i,column=0,sticky="w",padx=12,pady=7);ent=tk.Entry(form,bg="#071625",fg="#e7f0fb",insertbackground="white",relief="flat",width=45);ent.grid(row=i,column=1,padx=12,pady=7);ent.insert(0,str(profile.get(key,"")));entries[key]=ent
        def save_edit():
            vals={k:e.get().strip() for k,e in entries.items()}
            self.store_profile(vals,win,index)
        bar=tk.Frame(win,bg="#07111f");bar.pack(fill="x",padx=18);tk.Button(bar,text="保存修改",command=save_edit,bg="#266fbd",fg="white",relief="flat",padx=14,pady=7).pack(side="left");tk.Button(bar,text="返回",command=win.destroy,bg="#38536b",fg="white",relief="flat",padx=14,pady=7).pack(side="left",padx=8)
    def save_ota_file(self,data,parent):
        try:save_json(OTA_CFG,data)
        except (OSError,ValueError) as exc:
            messagebox.showerror("固件信息保存失败",str(exc),parent=parent)
            return False
        self.ota_profile=data
        return True
    def select_ota_profile(self):
        if not self.valid_target(self.ota_target):return
        s=self.ota_profiles_tree.selection()
        if not s:return messagebox.showinfo("提示","请先选择一个固件版本。",parent=self.firmware_manager)
        profile=self.ota_profile["profiles"][self.ota_profiles_tree.index(s[0])]
        data=dict(self.ota_profile,last_selected=profile["version"])
        if not self.save_ota_file(data,self.firmware_manager):return
        self.firmware_manager.destroy()
        self.firmware_manager=None
        self.open_ota_form(profile)
    def open_ota_form(self,profile):
        d,sn=self.ota_target
        self.ota_finished=False
        win=tk.Toplevel(self.root);self.ota_window=win;win.title("OTA升级 · "+d.get("name","设备"));center_dialog(self.root,win,680,375);win.configure(bg="#07111f");win.transient(self.root)
        win.protocol("WM_DELETE_WINDOW",self.close_ota)
        tk.Label(win,text="OTA参数确认",fg="#e7f0fb",bg="#07111f",font=("Segoe UI",16,"bold")).pack(anchor="w",padx=20,pady=(18,4))
        tk.Label(win,text="网关 SN："+d["sn"],fg="#89a0b8",bg="#07111f").pack(anchor="w",padx=20,pady=(0,12))
        form=tk.Frame(win,bg="#0d1b2d",highlightbackground="#1d3853",highlightthickness=1);form.pack(fill="x",padx=18,pady=4)
        self.ota_entries={}
        for i,(key,label) in enumerate((("version","版本号"),("url","固件 URL"),("size","文件大小（字节）"),("crc","CRC32"))):
            tk.Label(form,text=label,fg="#89a0b8",bg="#0d1b2d").grid(row=i,column=0,sticky="w",padx=12,pady=9)
            ent=tk.Entry(form,bg="#071625",fg="#e7f0fb",readonlybackground="#071625",disabledforeground="#e7f0fb",relief="flat",width=42);ent.grid(row=i,column=1,sticky="ew",padx=12,pady=9);ent.insert(0,profile.get(key,""));ent.configure(state="readonly");self.ota_entries[key]=ent
        form.grid_columnconfigure(1,weight=1)
        self.ota_status=tk.Label(win,text="确认参数无误后点击开始OTA升级网关",fg="#89a0b8",bg="#07111f");self.ota_status.pack(anchor="w",padx=20,pady=(12,8))
        buttons=tk.Frame(win,bg="#07111f");buttons.pack(fill="x",padx=20,pady=8);self.ota_button_bar=buttons
        tk.Button(buttons,text="开始 OTA",command=self.start_ota,bg="#8a4fb3",fg="white",relief="flat",padx=14,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="返回选择固件",command=self.return_to_firmware_manager,bg="#527b9c",fg="white",relief="flat",padx=14,pady=7).pack(side="left",padx=(0,8))
        tk.Button(buttons,text="取消",command=self.close_ota,bg="#38536b",fg="white",relief="flat",padx=14,pady=7).pack(side="left")
    def return_to_firmware_manager(self):
        if self.ota_mid is not None:return
        self.close_ota()
        self.open_ota(self.ota_target)
    def start_ota(self):
        if not self.ota_window or self.ota_finished or self.ota_mid is not None:return
        if not self.confirm_target(self.ota_target,self.ota_window,"OTA 升级"):return
        values={k:e.get().strip() for k,e in self.ota_entries.items()}
        if not self.validate_ota(values,self.ota_window):return
        if re.fullmatch("[0-9]{8}",values["crc"]):
            if not messagebox.askokcancel("确认 CRC32 进制",
                "网关会把这 8 位纯数字按十进制解析。若是十六进制，请返回修改并添加 0x 前缀。确认按十进制继续？",
                parent=self.ota_window,default="cancel"):return
        d,self.ota_sn=self.ota_target
        self.ota_download_ok=False;self.ota_verify_ok=False
        self.ota_finished=False
        self.ota_status.configure(text="正在 OTA %s 网关，请稍等…"%d["sn"],fg="#ffc857")
        for w in self.ota_window.winfo_children():
            if isinstance(w,tk.Frame):
                for child in w.winfo_children():
                    if isinstance(child,tk.Button):child.configure(state="disabled")
        payload={k:values[k] for k in ("url","size","crc")}
        try:
            self.ota_mid=self.send_request(self.ota_sn,"s2","ota",payload,"ota","OTA")
        except Exception as e:self.ota_finish(False,"发送失败："+str(e))
    def ota_finish(self,success,text):
        if self.ota_window is None or self.ota_finished or not self.ota_window.winfo_exists():return
        self.ota_finished=True
        self.end_request(str(self.ota_mid))
        self.ota_mid=None
        self.ota_status.configure(text=("OTA 成功："+text) if success else ("OTA 升级失败："+text),fg="#4fe0a2" if success else "#ff6b7a")
        for w in self.ota_window.winfo_children():
            if isinstance(w,tk.Frame):
                for child in w.winfo_children():
                    if isinstance(child,tk.Button):child.configure(state="disabled")
        tk.Button(self.ota_button_bar,text="确认",command=self.close_ota,bg="#266fbd",fg="white",relief="flat",padx=18,pady=7).pack(side="right",padx=(8,24))
    def flush_seen(self):
        self.seen_timer=None
        self.save(self.devices)

    def close_main(self):
        if self.ota_mid is not None:
            self.ota_window.lift()
            return messagebox.showwarning("OTA 进行中","请等待升级应答或超时后再退出。",parent=self.ota_window)
        if self.seen_timer is not None:
            self.root.after_cancel(self.seen_timer)
            self.flush_seen()
        self.root.destroy()

    def close_ota(self):
        if self.ota_mid is not None:
            return messagebox.showwarning("OTA 进行中","指令已发送，关闭窗口无法取消网关升级。请等待应答或超时。",parent=self.ota_window)
        if self.ota_window is not None and self.ota_window.winfo_exists():self.ota_window.destroy()
        self.end_request(str(self.ota_mid))
        self.ota_window=None;self.ota_entries={};self.ota_mid=None

    def end_request(self,mid):
        request=self.pending.pop(mid,None)
        if request:
            self.root.after_cancel(request["timer"])
        return request

    def send_request(self,sn,prefix,command,values,kind,label):
        # 收发和定时器都在 Tk 主线程运行。保留八位以内的数字，避开固件主动上报编号。
        while True:
            self.mid_counter=self.mid_counter%99999999+1
            mid=str(self.mid_counter)
            if mid not in self.pending:break
        channel="d2" if prefix=="s2" else "d"
        key=sn if prefix=="s2" else MQTT_DEVICE_ID
        expected={"call":("callack",),"set":("setack",),
                  "ota":("otaDownloadAck","otaVerifyAck")}[command]
        if command=="call" and kind not in ("error_read","trace_read","diagnostic"):
            for old,req in list(self.pending.items()):
                if req["sn"]==sn and req["channel"]==channel and req["kind"] in ("startup","gateway_read","device_read"):
                    if kind=="startup" and req["kind"]=="gateway_read":return
                    self.end_request(old)
        delay=20000 if command=="ota" else 10000
        timer=self.root.after(delay,self.request_timeout,mid)
        self.pending[mid]=dict(sn=sn,channel=channel,expected=expected,kind=kind,label=label,timer=timer)
        if kind=="trace_set":self.pending[mid]["values"]=dict(values)
        try:
            self.mqtt.publish(sn,prefix,{"t":command,"d":{key:dict(values,mid=int(mid))}})
        except Exception:
            self.end_request(mid)
            raise
        return int(mid)

    def request_timeout(self,mid):
        req=self.pending.pop(mid,None)
        if not req:return
        sn,kind=req["sn"],req["kind"]
        if kind=="diagnostic":
            if sn in self.diagnostics:self.diagnostics[sn].reply(mid,None)
            return
        if kind=="ota":
            if str(self.ota_mid)==mid:
                self.ota_finish(False,"OTA 超时：20 秒内未收到两阶段成功确认")
            return
        if kind=="startup":return
        text=f"{req['label']}超时（10 秒无应答）"
        if kind in ("trace_set","trace_read"):
            self.trace_notice(sn,text,True)
            self.event("timeout",sn+" "+text)
            return
        if kind in ("gateway_read","gateway_write","action"):
            self.set_gateway_status(sn,text,"#ff6b7a")
        self.event("timeout",sn+" "+text)
        if self.selected_sn==sn and kind!="error_read":
            messagebox.showwarning("操作超时",sn+" "+text)

    def ota_reply(self,ack,result):
        if "fail" in result:
            failed=result["fail"]
            reason=", ".join(map(str,failed)) if isinstance(failed,list) else str(failed)
            self.ota_finish(False,reason or "未提供失败原因")
        elif result.get("success")=="all":
            if ack=="otaDownloadAck":self.ota_download_ok=True
            else:self.ota_verify_ok=True
            if self.ota_download_ok and self.ota_verify_ok:
                self.ota_finish(True,"下载与校验通过，重启后请核对固件版本")
            else:
                stage="下载确认已收到，等待校验确认…" if self.ota_download_ok else "校验确认已收到，等待下载确认…"
                self.ota_status.configure(text=stage,fg="#ffc857")

    def heartbeat(self,sn,obj,retained):
        ts=obj.get("ts") if isinstance(obj,dict) else None
        if isinstance(ts,str) and len(ts)==10 and ts.isascii() and ts.isdecimal():
            ts=int(ts)
        now=time.time()
        if type(ts) is not int or not 1600000000<=ts<=now+60:return
        d=next((x for x in self.devices if x["sn"]==sn),None)
        if d is None:return
        seen=min(ts,now)
        changed=seen>d.get("last_seen",0)
        if changed:
            d["last_seen"]=seen
            if self.seen_timer is None:
                self.seen_timer=self.root.after(2000,self.flush_seen)
        # 重订阅时的快照只能补时间，不能据此开启在线操作。
        if retained or now-ts>180:
            if changed:self.refresh(sn)
            return
        d["live_heartbeat"]=True
        if not d.get("online"):
            for key in (*self.gateway_keys,"attached"):d.pop(key,None)
            d["online"]=True
            self.refresh_live_view(sn)
        elif changed:self.refresh(sn)

    def message(self,topic,obj,raw):
        parts = topic.split("/")
        if len(parts)==3 and parts[:2]==["","d4"]:
            sn=parts[2]
            if any(d["sn"]==sn for d in self.devices):
                history=self.traces.setdefault(sn,TraceHistory())
                history.receive(obj)
                win=self.diagnostics.get(sn)
                if win and win.running:win.trace.receive(obj)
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
            self.event(topic,raw)
            return
        body=data[key]
        ack=obj.get("t")
        mid=str(body.get("mid"))
        req=self.pending.get(mid)
        if ack in ("callack","setack","otaDownloadAck","otaVerifyAck"):
            # 网关启动时会主动发送全量 callack，不能用它确认手动查询。
            startup=ack=="callack" and parts[1]=="d2" and mid=="123456789"
            if not startup:
                if not req or req["sn"]!=sn or req["channel"]!=parts[1] or ack not in req["expected"]:
                    self.event(topic,raw)
                    return
                if ack!="callack":
                    result=body.get("r")
                    if not isinstance(result,dict) or ("fail" not in result and "not_found" not in result and result.get("success")!="all"):
                        self.event(topic,raw)
                        return
                if req["kind"]!="ota":
                    self.end_request(mid)
                # 已核对 SN、通道、MID 和应答类型。诊断不回填设备缓存或覆盖编辑状态。
                if req["kind"]=="diagnostic":
                    if sn in self.diagnostics:self.diagnostics[sn].reply(mid,body)
                    self.event(topic,raw)
                    return
        if not d.get("online"):
            # 新一轮上线必须等本次网关参数确认点表，允许设备数据先到。
            for key in (*self.gateway_keys, "attached"):
                d.pop(key, None)
        now=time.time()
        if self.seen_timer is None and int(d.get("last_seen",0)//60)!=int(now//60):
            self.seen_timer=self.root.after(2000,self.flush_seen)
        d["online"]=True;d["last_seen"]=now;d["last"]="刚刚"; data=obj.get("d",{})
        if topic.startswith("/d/"):
            dev_body = data.get(MQTT_DEVICE_ID) if isinstance(data, dict) else None
            if isinstance(dev_body, dict):
                if obj.get("t") in ("callack", "real", "change"):
                    points = {tag: item for tag, item in dev_body.items()
                              if tag != "mid" and isinstance(item, dict) and "v" in item}
                    if points:
                        target = d.setdefault("attached", {}).setdefault(MQTT_DEVICE_ID, {})
                        target.setdefault("points", {}).update(points)
                elif ack=="setack":
                    success="fail" not in result and result.get("success")=="all"
                    self.event("write",sn+" "+req["label"]+(" 写入成功" if success else " 写入失败："+str(result)))
        else:
            if ack in ("otaDownloadAck","otaVerifyAck"):
                if str(self.ota_mid)==mid and self.ota_sn==sn:
                    self.ota_reply(ack,result)
            elif ack=="setack":
                success="fail" not in result and "not_found" not in result and result.get("success")=="all"
                if req["kind"]=="trace_set":
                    if success:
                        d.update({k:str(v) for k,v in req["values"].items()})
                        self.trace_notice(sn,req["label"]+"已确认")
                    else:
                        self.trace_notice(sn,"抓包设置失败，请检查固件版本和参数 "+str(result),True)
                label="网关参数写入" if req["kind"]=="gateway_write" else req["label"]+"指令"
                if success:self.set_gateway_status(sn,label+"已确认","#4fe0a2")
                else:
                    self.set_gateway_status(sn,label+"失败："+str(result),"#ff6b7a")
                    self.query_last_error(sn)
            elif ack in ("callack","change","real"):
                waiting=any(r["sn"]==sn and r["kind"]=="gateway_read" for r in self.pending.values())
                if not waiting and not (ack=="callack" and req and req["kind"]=="error_read"):
                    self.set_gateway_status(sn,"网关参数已更新 · "+time.strftime("%H:%M:%S"),"#4fe0a2")
            old_vfd=self.active_vfd(d)
            old_table=str(d.get("point_table_id", ""))
            for tag,item in body.items():
                if tag in self.gateway_keys and isinstance(item,dict) and "v" in item:
                    d[tag]=item["v"]
            if ack=="change" and "modbus_trace_enable" in body:
                self.trace_notice(sn,"网关已开启抓包" if str(d.get("modbus_trace_enable"))=="1" else "网关已停止抓包")
            if ack=="callack" and req and req["kind"]=="trace_read":
                supported=all(k in body for k in TRACE_KEYS) and d.get("modbus_trace_port") in ("u1","u2","both")
                self.trace_notice(sn,"已读取网关抓包配置" if supported else "网关未返回有效抓包参数，请检查固件版本",not supported)
            new_table=str(d.get("point_table_id", ""))
            if old_table and new_table and (old_table!=new_table or old_vfd!=self.active_vfd(d)):
                for attached in d.get("attached",{}).values():attached["points"]={}
        self.event(topic,raw)
        self.refresh_live_view(sn)

    def refresh_live_view(self, sn):
        if sn in self.iot_windows:self.iot_windows[sn].sync()
        self.refresh(sn)
        if self.selected_sn != sn:
            return
        self.render_detail()

    def forget_gateway(self, sn):
        if sn in self.diagnostics:self.diagnostics[sn].destroy()
        if sn in self.iot_windows:self.iot_windows[sn].destroy()
        if sn in self.trace_windows:self.trace_windows[sn].destroy()
        self.traces.pop(sn,None)
        self.gateway_messages.pop(sn, None)
        for mid,req in list(self.pending.items()):
            if req["sn"]==sn:
                if req["kind"]=="ota":
                    self.ota_finish(False,"网关已删除或更换 SN，无法继续确认升级结果")
                self.end_request(mid)

    def project_menu(self,event):
        pid=self.tree.identify_row(event.y)
        if not pid.startswith("p:"):return
        if not hasattr(self,"project_popup"):
            self.project_popup=tk.Menu(self.tree,tearoff=False,bg="#10243a",fg="#e7f0fb",
                                       activebackground="#266fbd",activeforeground="white")
        menu=self.project_popup
        menu.delete(0,"end")
        menu.add_command(label="修改项目名称",command=lambda:self.project_dialog(pid[2:]))
        try:menu.tk_popup(event.x_root,event.y_root)
        finally:menu.grab_release()
        return "break"

    def add_project(self):
        self.project_dialog()

    def project_dialog(self,old=None):
        title="添加项目" if old is None else "修改项目名称"
        w=tk.Toplevel(self.root)
        w.title(title)
        w.transient(self.root)
        w.configure(bg="#07111f")
        center_dialog(self.root,w,420,230)
        tk.Label(w,text=title,bg="#07111f",fg="#e7f0fb",
                 font=("Microsoft YaHei UI",15,"bold")).pack(anchor="w",padx=20,pady=(14,10))
        panel=tk.Frame(w,bg="#0d1b2d",highlightbackground="#1d3853",highlightthickness=1)
        panel.pack(fill="x",padx=20)
        tk.Label(panel,text="项目名称",bg="#0d1b2d",fg="#99b3ce").pack(anchor="w",padx=12,pady=(8,4))
        entry=tk.Entry(panel,bg="#071625",fg="#e7f0fb",insertbackground="white",relief="flat",font=("Segoe UI",10))
        entry.pack(fill="x",padx=12,ipady=4,pady=(0,12))
        entry.insert(0,old or "")
        entry.selection_range(0,"end")
        def submit(event=None):
            name=entry.get().strip()
            if name==old or self.save_project(old,name,w):w.destroy()
        bar=tk.Frame(w,bg="#07111f")
        bar.pack(fill="x",padx=20,pady=12)
        for text,cmd,color in (("保存",submit,"#266fbd"),("取消",w.destroy,"#38536b")):
            tk.Button(bar,text=text,command=cmd,bg=color,fg="white",relief="flat",width=10,pady=6).pack(side="right",padx=(8,0))
        w.bind("<Return>",submit)
        w.bind("<Escape>",lambda e:w.destroy())
        w.grab_set()
        entry.focus_set()

    def save_project(self,old,name,parent):
        name=name.strip()
        if not name or name in self.projects:
            messagebox.showwarning("项目名称","项目名称已存在" if name else "请输入项目名称",parent=parent)
            return False
        if old is not None and old not in self.projects:return False
        projects=self.projects.copy()
        if old is None:projects.append(name)
        else:projects[projects.index(old)]=name
        records=[dict(d,project=name) if project_name(d)==old else d for d in self.devices]
        if not self.save(records,projects):return False
        for d in self.devices:
            if project_name(d)==old:d["project"]=name
        self.projects=projects
        self.refresh()
        self.show_project(name)
        return True

    def delete_project(self):
        project=self.current_project
        if not project:return messagebox.showinfo("删除项目","请先选择一个项目。",parent=self.root)
        members=[d for d in self.devices if project_name(d)==project]
        target=f"项目「{project}」及其全部 {len(members)} 台网关"
        questions=(
            f"确认删除项目「{project}」吗？\n将同时删除该项目下 {len(members)} 台网关的本地记录。",
            f"真的要删除{target}吗？\n此操作只删除本机名单，不会重置现场设备。",
            f"最后确认：永久删除{target}？\n删除后无法在本程序内撤销。"
        )
        for step,question in enumerate(questions,1):
            if not messagebox.askyesno(f"删除项目（{step}/3）",question,parent=self.root,
                                       icon="warning",default="no"):return
        projects=[p for p in self.projects if p!=project]
        devices=[d for d in self.devices if project_name(d)!=project]
        index=self.projects.index(project)
        if not self.save(devices,projects):return
        self.projects=projects
        self.devices=devices
        self.show_project(projects[min(index,len(projects)-1)] if projects else None)
        self.refresh()
        self.cleanup_removed(members)

    def cleanup_removed(self,removed):
        # 同一 SN 可能仍在其他项目的旧名单中，保留其连接和窗口。
        gone={d["sn"] for d in removed}-{d["sn"] for d in self.devices}
        for sn in gone:self.forget_gateway(sn)
        if gone:self.mqtt.reconnect_subscribe()

    def gateway_dialog(self,original=None):
        title="修改网关" if original else "添加网关"
        w=tk.Toplevel(self.root)
        w.title(title)
        w.transient(self.root)
        w.configure(bg="#07111f")
        center_dialog(self.root,w,460,365)
        tk.Label(w,text=title,bg="#07111f",fg="#e7f0fb",font=("Microsoft YaHei UI",15,"bold")).pack(anchor="w",padx=20,pady=(14,10))
        panel=tk.Frame(w,bg="#0d1b2d",highlightbackground="#1d3853",highlightthickness=1,padx=16,pady=10)
        panel.pack(fill="x",padx=20)
        panel.columnconfigure(0,weight=1)
        bg,fg="#071625","#e7f0fb"
        for row,label in enumerate(("所属项目","网关名称","SN（16 位十六进制）")):
            tk.Label(panel,text=label,bg="#0d1b2d",fg="#99b3ce").grid(row=2*row,column=0,sticky="w",pady=(4,3))
        projects=self.projects
        default=self.current_project
        style="Project.TCombobox"
        self.style.configure(style,fieldbackground=bg,background=bg,foreground=fg,arrowcolor=fg,
                             bordercolor="#1d3853",lightcolor=bg,darkcolor=bg,padding=5)
        self.style.map(style,fieldbackground=[("",bg)],background=[("",bg)],foreground=[("",fg)],
                       selectbackground=[("",bg)],selectforeground=[("",fg)])
        for option,color in (("background",bg),("foreground",fg),("selectBackground","#266fbd"),("selectForeground","white")):
            self.root.option_add("*projectpicker*Listbox."+option,color)
        picker=ttk.Combobox(panel,name="projectpicker",values=projects,state="readonly",style=style)
        picker.set((original or {}).get("project",default))
        picker.grid(row=1,column=0,sticky="ew")
        def field(key,row):
            entry=tk.Entry(panel,name=key,bg=bg,fg=fg,insertbackground=fg,relief="flat",font=("Segoe UI",10))
            entry.grid(row=row,column=0,columnspan=2,sticky="ew",ipady=4,pady=(0,5))
            return entry
        name=field("name",3)
        sn=field("sn",5)
        if original:
            name.insert(0,original["name"])
            sn.insert(0,original["sn"])
        def ok():
            group=picker.get()
            label=name.get().strip()
            x=normalized_sn(sn.get())
            def warn(msg):messagebox.showwarning(title,msg,parent=w)
            if group not in self.projects:return warn("请选择项目")
            if not label:return warn("请输入网关名称")
            if not re.fullmatch("[0-9A-F]{16}",x):return warn("SN 应为 16 位十六进制字符")
            conflict=next((d for d in self.devices if d is not original and normalized_sn(d["sn"])==x),None)
            if conflict:
                return warn(f"该 SN 已存在：{conflict.get('project') or '未分组'} · {conflict['name']}，请勿重复添加。")
            if original and not any(d is original for d in self.devices):return warn("原网关已删除")
            old=original["sn"] if original else None
            record=dict(project=group,name=label,sn=x)
            updated=dict(original if old==x else {"online":False},**record)
            items=[updated if d is original else d for d in self.devices]
            if not original:items.append(updated)
            if not self.save(items):return
            if original:
                if old!=x:
                    if not any(d is not original and d["sn"]==old for d in self.devices):
                        self.forget_gateway(old)
                    original.clear()
                original.update(updated)
            else:self.devices.append(updated)
            self.refresh()
            self.show_project(group)
            self.overview.filter("全部")
            key=gateway_row_key(original or updated)
            self.overview.listing.selection_set(key)
            self.overview.listing.see(key)
            w.destroy()
            if old!=x:self.mqtt.reconnect_subscribe()
        bar=tk.Frame(w,bg="#07111f")
        bar.pack(fill="x",padx=20,pady=14)
        for text,cmd,color in (("保存",ok,"#266fbd"),("取消",w.destroy,"#38536b")):
            tk.Button(bar,text=text,command=cmd,bg=color,fg="white",relief="flat",width=10,pady=6).pack(side="right",padx=(8,0))
        w.bind("<Escape>",lambda e:w.destroy())
        w.grab_set()

    def delete_device(self,d):
        if not any(item is d for item in self.devices):return
        project=project_name(d)
        if not messagebox.askyesno("删除网关",f"确定从项目「{project}」删除网关「{d['name']}」（SN {d['sn']}）吗？",
                                   parent=self.root,default="no"):return
        items=[item for item in self.devices if item is not d]
        if not self.save(items):return
        self.devices=items
        self.show_project(project)
        self.refresh()
        self.cleanup_removed([d])
    def call(self):
        if not self.devices:return
        sn = self.devices[self.selected]["sn"]
        self.set_gateway_status(sn,"正在读取网关参数…","#ffc857")
        try:self.send_request(sn,"s2","call",{"ts":[]},"gateway_read","读取网关参数")
        except Exception as exc:self.set_gateway_status(sn,"读取发送失败："+str(exc),"#ff6b7a")
    def query_last_error(self,sn):
        try:self.send_request(sn,"s2","call",{"ts":["sys_last_error"]},"error_read","读取最近一次错误")
        except Exception as e:self.event("read","读取 sys_last_error 失败："+str(e))
    def query_all_gateways(self,sns=None):
        sent=failed=0
        for sn in dict.fromkeys(d["sn"] for d in self.devices):
            if sns is not None and sn not in sns:continue
            try:
                if self.send_request(sn,"s2","call",{"ts":[]},"startup","参数查询") is not None:
                    sent+=1
            except Exception as exc:
                failed+=1
                self.event("read",sn+" 参数查询失败："+str(exc))
        return sent,failed
    def call_device(self):
        if not self.devices or self.selected_dev is None:return
        self.refresh_devices()
    def refresh_devices(self):
        if not self.devices:return
        d=self.devices[self.selected]
        try:self.send_request(d["sn"],"s","call",{"ts":[]},"device_read","读取设备全量")
        except Exception as e:messagebox.showerror("读取失败",str(e))
if __name__ == "__main__":
    root=tk.Tk();App(root);root.mainloop()

