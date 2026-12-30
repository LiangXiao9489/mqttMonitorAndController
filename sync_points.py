"""离线同步网关点表。默认预览，--apply 写入，--only 7 8 限定编号。"""
import argparse
import json
import os
import re
import tempfile
from pathlib import Path

try:
    from luaparser import ast, astnodes as lua
except ImportError:
    raise SystemExit("导出工具需要安装解析器：python -m pip install luaparser==4.2.0")

ROOT = Path(__file__).resolve().parent


def fields(node):
    if not isinstance(node, lua.Table):
        raise ValueError("需要静态 Lua 表")
    result = {}
    for field in node.fields:
        key = field.key
        name = key.id if isinstance(key, lua.Name) else string(key)
        if name in result:
            raise ValueError(f"重复属性 {name}")
        result[name] = field.value
    return result


def string(node):
    if not isinstance(node, lua.String):
        raise ValueError("需要字符串常量")
    value = node.s.decode("utf-8")
    if not value.strip() or value != value.strip():
        raise ValueError(f"字符串为空或有首尾空格 {value!r}")
    return value


def array(node):
    if not isinstance(node, lua.Table) or not node.fields or any(f.key for f in node.fields):
        raise ValueError("需要非空的顺序数组")
    return node.fields


def export(source, number, old):
    text = source.read_text(encoding="utf-8-sig")
    statements = ast.parse(text).body.body
    if len(statements)!=1 or not isinstance(statements[0],lua.Return) or len(statements[0].values)!=1:
        raise ValueError("仅支持直接 return 静态点表")
    table = fields(statements[0].values[0])
    meta = fields(table["meta"])
    if "up_dev_id" in meta and getattr(meta["up_dev_id"],"n",None)!=1:
        raise ValueError("仅支持 MQTT up_dev_id = 1")
    version = string(meta["protocol_version"]) if "protocol_version" in meta else old.get("version","legacy")
    labels = {p["tag"]:p["label"] for p in old.get("points",[])}
    same = old.get("name") if number!=1 or "run_state_fb" in labels else None
    if "protocol_name" in meta:
        name = string(meta["protocol_name"])
    elif "name" in meta:
        name = string(meta["name"])
    elif "protocol_version" in meta and re.fullmatch(r"[一-龥]+",version):
        name,version = version,old.get("version","legacy")
    else:
        name = same or ("EHV 循环泵" if source.stem=="pt1_ehv_pump" else source.stem)
    points = []
    seen = {}
    derived = {}
    lines = text.splitlines()
    for field in array(table["points"]):
        p = fields(field.value)
        tag = string(p["id"])
        if tag in seen or tag=="mid":
            raise ValueError(f"重复或保留的点位 {tag}")
        if "downlink" in p:
            rw = string(fields(p["downlink"])["rw"])
        elif "from" in p:
            derived[tag] = string(p["from"])
            # 仅 MQTT 上报的派生点允许空视图列表，默认只读。
            views = p.get("views")
            items = () if views is None or (isinstance(views, lua.Table) and not views.fields) else array(views)
            directions = {string(fields(v.value)["dir"]) for v in items}
            rw = "rw" if directions=={"rw"} and "strategy" not in p else "r"
        else:
            raise ValueError(f"{tag} 缺少下行定义或派生来源")
        if rw not in ("r","w","rw"):
            raise ValueError(f"{tag} 权限无效")
        seen[tag] = rw
        label = labels.get(tag)
        if "label" in p:
            label = string(p["label"])
        elif not label or label==tag:
            comment = lines[p["id"].first_token.line-1].partition("--")[2]
            label = comment.split("|")[0].strip() or tag
        point=dict(tag=tag,rw=rw,label=label)
        if "mqtt_unit" in p:
            point["unit"]=string(p["mqtt_unit"])
        points.append(point)
    for point in points:
        key = point["tag"]
        chain = set()
        while key in derived:
            if key in chain or derived[key] not in seen:
                raise ValueError(f"{key} 派生来源无效")
            chain.add(key)
            key = derived[key]
            if seen[key]!="rw":
                point["rw"]="r"
    result = dict(table_id=number,name=name,version=version,points=points)
    if "kind" in meta and string(meta["kind"]) == "vfd":
        if seen.get("freq_fb") != "r" or set(seen) - {"freq_fb","freq_sp"}:
            raise ValueError(f"PT{number} 变频器必须提供只读频率反馈，可选频率给定")
        result["kind"] = "vfd"
    write_only = [p["tag"] for p in points if p["rw"]=="w"]
    if write_only:
        result["unpolled"] = write_only
    return result


def sync(source, output, only=None, apply=False):
    sources = {}
    for path in sorted(source.glob("pt*.lua")):
        match = re.fullmatch(r"pt([0-9]+)(?:_.*)?",path.stem)
        if not match:
            continue
        n = int(match[1])
        if n in sources or n<=0 or n==9999:
            raise ValueError(f"重复或保留编号 {n}")
        sources[n] = path
    if not sources or (only and set(only)-sources.keys()):
        raise ValueError(f"未找到所需点表，请检查 {source}")
    existing = {}
    for path in output.glob("*.json"):
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        n = data["table_id"]
        if n in existing:
            raise ValueError(f"本地编号重复 {n}")
        existing[n] = (path,data)
    changes = []
    for n in sorted(set(only or sources)):
        src = sources[n]
        path,old = existing.get(n,(output/(src.stem+".json"),{}))
        if not old and path.exists():
            raise ValueError(f"文件名冲突 {path}")
        new = export(src,n,old)
        if old==new:
            print(f"PT{n} 无变化")
            continue
        before = {p["tag"]:p["rw"] for p in old.get("points",[])}
        after = {p["tag"]:p["rw"] for p in new["points"]}
        print(f"PT{n} {new['name']} {new['version']}  {len(before)} -> {len(after)} 点")
        for tag in sorted(before.keys() | after.keys()):
            if before.get(tag)!=after.get(tag):
                print(f"  {tag}  {before.get(tag,'-')} -> {after.get(tag,'-')}")
        changes.append((path,json.dumps(new,ensure_ascii=False,indent=2)+"\n"))
    if apply:
        output.mkdir(exist_ok=True,parents=True)
        for path,content in changes:
            with tempfile.NamedTemporaryFile("w",encoding="utf8",dir=output,delete=False) as f:
                f.write(content)
            os.replace(f.name,path)
    print(("已更新" if apply else "仅预览，待更新"),len(changes),"张点表")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source",type=Path,default=ROOT.parent.parent/"Air780_EPM_EHV"/"pt")
    parser.add_argument("--output",type=Path,default=ROOT/"point_tables")
    parser.add_argument("--only",type=int,nargs="+")
    parser.add_argument("--apply",action="store_true")
    args=parser.parse_args()
    try:
        sync(args.source,args.output,args.only,args.apply)
    except Exception as exc:
        parser.error(str(exc))
