import csv
import re
import time
import tkinter as tk
from collections import Counter
from tkinter import filedialog, messagebox, ttk

from core.utils import gateway_row_key, normalize_value, normalized_sn, project_name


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
        if normalize_value(d.get("sys_need_reboot"))=="1":notes.append("需要重启")
        number=self.app.catalog.device_table(d)
        waiting="等待网关参数"
        if number is not None:
            row["table"]=self.app.catalog.table_caption(number)
            if number not in self.app.catalog.tables:notes.append("本地未安装点表")
            points=self.app.catalog.device_points(d)
            waiting="—" if points else "等待设备数据"
            # 只写命令不轮询。尚未上报质量位的点也不算采集失败。
            bad=sum(1 for tag,rw,_ in self.app.catalog.point_rows(d,number)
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
