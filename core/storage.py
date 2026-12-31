"""读写本地名单、固件列表和凭据。路径由调用方指定，错误交给界面呈现。"""

import json
import os
import tempfile

from .utils import project_name


def read_json(path):
    with open(path, encoding="utf-8-sig") as file:
        return json.load(file)


def save_json(path, data):
    temp = None
    try:
        with tempfile.NamedTemporaryFile(
            "w", dir=os.path.dirname(path), encoding="utf-8", delete=False
        ) as f:
            temp = f.name
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    except Exception:
        if temp:
            try:
                os.unlink(temp)
            except OSError:
                pass
        raise


def load_devices(path):
    try:
        data = read_json(path)
    except FileNotFoundError:
        return [], []

    projects = []
    if isinstance(data, dict):
        names = data.get("projects")
        if not isinstance(names, list) or any(not isinstance(p, str) or not p.strip() for p in names):
            raise ValueError("项目列表格式错误")
        projects = names
        data = data.get("devices")
    if not isinstance(data, list) or any(
        not isinstance(d, dict)
        or not isinstance(d.get("sn"), str)
        or not d["sn"].strip()
        or not isinstance(project_name(d), str)
        for d in data
    ):
        raise ValueError("网关名单格式错误或缺少 SN")

    # 只恢复用户配置，实时数据等待本次 MQTT 上报。
    devices = []
    for d in data:
        item = dict(name=d.get("name") or "新网关", sn=d["sn"], online=False, project=project_name(d))
        seen = d.get("last_seen")
        if type(seen) in (float, int) and 0 < seen < 32503680000:
            item["last_seen"] = seen
        devices.append(item)
    projects = list(dict.fromkeys(projects + [project_name(d) for d in devices]))
    return projects, devices


def save_devices(path, devices, projects):
    records = [{k: d[k] for k in ("name", "sn", "project", "last_seen") if k in d} for d in devices]
    # 能从名单推断项目顺序时保持原格式。空项目与网关名单一起原子保存。
    inferred = list(dict.fromkeys(project_name(d) for d in devices))
    names = list(dict.fromkeys(projects + inferred))
    if names != inferred:
        records = dict(projects=names, devices=records)
    save_json(path, records)


def load_ota_profile(path):
    try:
        data = read_json(path)
    except FileNotFoundError:
        return {"profiles": [], "last_selected": ""}
    if isinstance(data, dict) and "profiles" in data:
        profiles = data["profiles"]
        if not isinstance(profiles, list) or any(
            not isinstance(p, dict) or not all(k in p for k in ("version", "url", "size", "crc"))
            for p in profiles
        ):
            raise ValueError("固件列表格式错误或字段缺失")
        return data
    if isinstance(data, dict) and any(data.get(k) for k in ("url", "size", "crc")):
        profile = {key: str(data.get(key, "")) for key in ("url", "size", "crc")}
        return {"profiles": [dict(version="未命名", **profile)], "last_selected": "未命名"}
    raise ValueError("无法识别固件列表格式")


def iot_password(path):
    # 本机 Windows 用户保护的凭据不随代码分发。其他电脑也可用环境变量或临时输入。
    password = os.getenv("SPECIALMQTTX_IOT_PASSWORD")
    if password:
        return password
    if os.name != "nt" or not os.path.isfile(path):
        return None
    import ctypes as c

    class Blob(c.Structure):
        _fields_ = [("size", c.c_uint32), ("data", c.c_void_p)]

    try:
        with open(path, "rb") as f:
            raw = f.read()
        buf = c.create_string_buffer(raw)
        source = Blob(len(raw), c.addressof(buf))
        out = Blob()
        if c.windll.crypt32.CryptUnprotectData(c.byref(source), None, None, None, None, 1, c.byref(out)):
            try:
                return c.string_at(out.data, out.size).decode("utf8")
            finally:
                c.windll.kernel32.LocalFree(c.c_void_p(out.data))
    except (OSError, ValueError):
        pass
    return None
