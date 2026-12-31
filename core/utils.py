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
