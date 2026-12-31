"""网关标识、公共限制及配置值规范化。"""

LOG_LIMIT = 1000


def normalized_sn(sn):
    return sn.strip().upper()


def gateway_row_key(device):
    return device.get("_row_key", device["sn"])


def project_name(device):
    return device.get("project") or "未分组"


def normalize_value(value):
    if isinstance(value, bool):
        return "1" if value else "0"
    text = str(value).strip().lower()
    if text == "true":
        return "1"
    if text == "false":
        return "0"
    return str(value).strip()


def gateway_warnings(device, duplicate):
    """项目总览与自动补读共用的网关告警条件。"""
    notes = ["SN 重复"] if duplicate else []
    if device.get("sys_last_error"):
        notes.append("最近错误 " + str(device["sys_last_error"]))
    if normalize_value(device.get("sys_need_reboot")) == "1":
        notes.append("需要重启")
    return notes
