"""Tkinter 窗口布局。"""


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
