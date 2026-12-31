import os
import tkinter as tk

from ui.main_window import MainWindow


class App(MainWindow):
    base_dir = os.path.dirname(os.path.abspath(__file__))
    devices_file = os.path.join(base_dir, "devices.json")
    ota_file = os.path.join(base_dir, "ota_profile.json")
    iot_credential = os.path.join(base_dir, "extra", "iot-broker.dpapi")


if __name__ == "__main__":
    root = tk.Tk()
    app = App(root)
    root.mainloop()
