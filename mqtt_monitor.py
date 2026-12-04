import json, os, queue, socket, struct, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT=os.path.dirname(os.path.abspath(__file__)); CONFIG=os.path.join(ROOT,"devices.json")
BROKER="broker.emqx.io"; PORT=1883; devices=[]; events=queue.Queue(); clients=[]; lock=threading.Lock()

def load():
    global devices
    try:
        with open(CONFIG,encoding="utf-8") as f: devices=json.load(f)
    except: devices=[]
def save():
    with open(CONFIG,"w",encoding="utf-8") as f: json.dump(devices,f,ensure_ascii=False,indent=2)
def enc(n):
    out=b""
    while True:
        x=n%128; n//=128; out+=bytes([x+(128 if n else 0)])
        if not n:return out
def pkt(k,p=b""): return bytes([k])+enc(len(p))+p
def readp(s):
    h=s.recv(1)
    if not h:return None,None
    m=1; n=0
    while True:
        c=s.recv(1)[0]; n+=(c&127)*m
        if not c&128:break
        m*=128
    d=b""
    while len(d)<n:
        x=s.recv(n-len(d))
        if not x:return None,None
        d+=x
    return h[0],d
def publish(sn,prefix,obj):
    with lock: s=clients[-1] if clients else None
    if not s: raise RuntimeError("MQTT 尚未连接")
    topic=f"/{prefix}/{sn}"; raw=json.dumps(obj,ensure_ascii=False,separators=(",",":")).encode()
    s.sendall(pkt(0x30,struct.pack("!H",len(topic))+topic.encode()+raw))
    events.put({"type":"log","topic":topic,"message":raw.decode()})
def on_message(topic,obj,raw):
    parts=topic.strip("/").split("/"); sn=parts[1] if len(parts)>1 else ""
    with lock:
        for d in devices:
            if d["sn"]==sn:
                d["online"]=True; d["last"]="刚刚"; d["lastPayload"]=obj
                data=obj.get("d",{}) if isinstance(obj,dict) else {}
                # 业务数据使用 dev_id（通常为 240），网关 /d2 数据使用 SN 作为 key。
                body=data.get("240") or data.get(sn) or {}
                for tag,item in body.items():
                    if isinstance(item,dict) and "v" in item:
                        value=item["v"]
                        d.setdefault("points",{})[tag]=value
                        if topic.startswith("/d2/"):
                            d[tag]=value
                break
    events.put({"type":"message","topic":topic,"payload":obj,"raw":raw})
def mqtt_worker():
    while True:
        try:
            s=socket.create_connection((BROKER,PORT),10); s.settimeout(1)
            cid=("specialMQTTX_"+str(os.getpid())).encode()
            p=struct.pack("!H4sBBH",4,b"MQTT",4,2,60)+struct.pack("!H",len(cid))+cid
            s.sendall(pkt(0x10,p)); k,d=readp(s)
            if k!=0x20 or d[1]!=0: raise RuntimeError("CONNACK rejected")
            with lock: sns=[x["sn"] for x in devices]
            subs=[f"/{p}/{sn}" for sn in sns for p in ("d","d2","dcr")]
            if subs:
                body=struct.pack("!H",1)+b"".join(struct.pack("!H",len(t))+t.encode()+b"\x01" for t in subs)
                s.sendall(pkt(0x82,body))
            with lock: clients.append(s)
            events.put({"type":"broker","message":"connected to broker.emqx.io:1883"})
            while True:
                try:k,d=readp(s)
                except socket.timeout:continue
                if k is None:raise ConnectionError("closed")
                if k>>4==3:
                    n=struct.unpack("!H",d[:2])[0]; topic=d[2:2+n].decode(errors="replace"); raw=d[2+n:].decode(errors="replace")
                    try:on_message(topic,json.loads(raw),raw)
                    except Exception as e:events.put({"type":"log","topic":topic,"message":"invalid json: "+str(e)})
        except Exception as e:
            events.put({"type":"broker","message":"reconnecting: "+str(e)})
            time.sleep(5)
def reply(h,obj,code=200):
    b=json.dumps(obj,ensure_ascii=False).encode(); h.send_response(code); h.send_header("Content-Type","application/json; charset=utf-8"); h.send_header("Content-Length",str(len(b))); h.end_headers(); h.wfile.write(b)
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def do_GET(self):
        if self.path=="/api/devices":
            with lock:return reply(self,devices)
        if self.path=="/events":
            self.send_response(200); self.send_header("Content-Type","text/event-stream"); self.send_header("Cache-Control","no-cache"); self.end_headers()
            while True:
                try:self.wfile.write(("data: "+json.dumps(events.get(timeout=20),ensure_ascii=False)+"\n\n").encode())
                except queue.Empty:self.wfile.write(b": ping\n\n")
                self.wfile.flush()
        else:
            path="index.html" if self.path=="/" else self.path.lstrip("/"); full=os.path.join(ROOT,path)
            if os.path.isfile(full):self.send_response(200); self.send_header("Content-Type","text/html; charset=utf-8"); self.end_headers(); self.wfile.write(open(full,"rb").read())
            else:self.send_error(404)
    def do_POST(self):
        try:body=json.loads(self.rfile.read(int(self.headers.get("Content-Length",0))))
        except:return reply(self,{"error":"invalid json"},400)
        if self.path=="/api/devices":
            sn=body.get("sn","").upper(); name=body.get("name") or "新设备"
            if len(sn)!=16 or any(c not in "0123456789ABCDEF" for c in sn):return reply(self,{"error":"SN 必须是16位十六进制"},400)
            with lock:
                if any(x["sn"]==sn for x in devices):return reply(self,{"error":"SN 已存在"},400)
                devices.append({"name":name,"sn":sn,"online":False,"last":"尚未收到","points":{}}); save()
            with lock:
                for s in clients:
                    try:s.shutdown(socket.SHUT_RDWR); s.close()
                    except:pass
            events.put({"type":"broker","message":"device saved: "+sn}); return reply(self,devices)
        try:publish(body["sn"],body.get("prefix","s"),body["payload"]); reply(self,{"ok":True})
        except Exception as e:reply(self,{"error":str(e)},500)
if __name__=="__main__":
    load(); threading.Thread(target=mqtt_worker,daemon=True).start(); print("Open http://127.0.0.1:8765"); ThreadingHTTPServer(("127.0.0.1",8765),Handler).serve_forever()

