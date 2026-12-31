"""各窗口共用的显示限制、网关标识和对话框布局。"""

LOG_LIMIT = 1000


def normalized_sn(sn):
    return sn.strip().upper()


def gateway_row_key(device):
    return device.get("_row_key", device["sn"])


def project_name(device):
    return device.get("project") or "未分组"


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
