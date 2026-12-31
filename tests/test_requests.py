"""Offline Tk regression. Never open a broker connection or save user files."""
import csv
import os
import sys
import tempfile
import runpy
import tkinter as tk
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class RequestTests(unittest.TestCase):
    def test_import_url(self):
        import io, time
        from email.message import Message
        a = self.a
        a.open_ota()
        from ui.firmware_import import FirmwareImport
        win = FirmwareImport(a)
        download = patch("ui.firmware_import.urlopen")
        urlopen = download.start()
        self.addCleanup(download.stop)
        dialogs = patch("ui.firmware_import.messagebox", self.box)
        dialogs.start()
        self.addCleanup(dialogs.stop)
        win.url.set("https://example.invalid/温度_v2.bin?sig=a%2Fb")

        def parse(body, length):
            response = io.BytesIO(body)
            response.status = 200
            response.geturl = Mock(return_value=win.url.get())
            response.headers = Message()
            if length is not None:
                response.headers["Content-Length"] = str(length)
            urlopen.return_value = response
            win.parse.invoke()
            self.assertTrue(win.busy)
            self.assertFalse(win.details.winfo_manager())
            for button in (win.parse, win.save, win.entry):
                self.assertEqual(button["state"], "disabled")
            end = time.monotonic()+3
            while win.busy and time.monotonic()<end:
                if not a.ui_queue.empty():
                    delay, callback, args = a.ui_queue.get_nowait()
                    if delay:
                        a.root.after(delay, callback, *args)
                    else:
                        callback(*args)
                time.sleep(.01)
            self.assertFalse(win.busy)

        parse(b"abc", 9)
        self.box.showerror.assert_called_once()
        self.assertEqual(win.save["state"], "disabled")
        parse(b"123456789", None)
        self.assertEqual(win.fields["version"].get(), "温度_v2")
        self.assertEqual(win.details.winfo_manager(), "grid")
        win.url.set("https://example.invalid/v3.bin?sig=a%2Fb")
        self.assertFalse(win.details.winfo_manager())
        win.save.invoke()
        a.save_ota_file.assert_not_called()
        parse(b"123456789", 9)
        win.save.invoke()
        saved = a.save_ota_file.call_args.args[0]["profiles"][-1]
        self.assertEqual(saved, dict(version="v3",size="9",crc="CBF43926",url="https://example.invalid/v3.bin?sig=a%2Fb"))
        cancelled = FirmwareImport(a)
        cancelled.destroy()
        cancelled.finish(saved, None)
        self.assertIsNone(cancelled.result)

    def setUp(self):
        script = Path(__file__).resolve().parents[1] / os.getenv("TEST_SCRIPT", "special_mqttx.pyw")
        # 直接执行本测试时，run_path 不会像双击入口那样将程序目录加入搜索路径。
        with patch.object(sys, "path", [str(script.parent), *sys.path]):
            m = runpy.run_path(str(script))
        app = m["App"]
        start = patch("core.mqtt_client.MQTT.start")
        start.start()
        self.addCleanup(start.stop)
        app.load = lambda _: [dict(sn=str(i), name=str(i), online=False) for i in range(30)]
        app.load_ota_profile = lambda _: dict(profiles=[dict(version="v1", size="100", crc="12345678", url="http://example.invalid")])
        app.save = Mock()
        app.save_ota_file = Mock(return_value=True)
        self.box = Mock()
        app.dialogs = self.box
        root = tk.Tk()
        root.withdraw()
        self.addCleanup(root.destroy)
        self.addCleanup(root.update_idletasks)
        self.a = app(root)
        self.a.mqtt = Mock()
        self.a.show_gateway(self.a.devices[0])

    def reply(self, mid, ack, sn="0", channel="d2", **values):
        body = {sn if channel=="d2" else "1": dict(values, mid=mid)}
        self.a.message(f"/{channel}/{sn}", dict(t=ack,d=body), "test")

    def test_project_tree(self):
        a=self.a
        a.devices[0]["project"]="西安"
        a.refresh()
        a.show_project("西安")
        self.assertEqual(a.tree.get_children("p:西安"),())
        self.assertIsNone(a.current_target())
        self.reply("123456789","callack",point_table_id={"v":"6"})
        self.assertEqual(a.tree.get_children("p:西安"),())
        self.assertEqual(list(a.overview.visible_rows),["0"])
        a.overview.filter("在线")
        a.show_gateway(a.devices[0])
        self.assertTrue(a.back_button.winfo_manager())
        a.device_button.invoke()
        self.assertEqual(a.selected_dev,"1")
        self.assertTrue(a.nav.winfo_manager())
        a.back_button.invoke()
        self.assertEqual(a.overview.state_filter,"在线")
        self.assertEqual(a.overview.project,"西安")
        self.assertIsNone(a.current_target())
        self.assertFalse(a.nav.winfo_manager())
        a.mqtt.publish.assert_not_called()

    def show_overview(self):
        a=self.a
        for d in a.devices[:3]:d["project"]="西安"
        a.refresh()
        a.show_project("西安")
        a.mqtt.publish.assert_not_called()
        self.assertFalse(a.split.winfo_manager())
        self.assertIsNone(a.current_target())
        return a.overview

    def test_project_overview_live(self):
        a=self.a
        view=self.show_overview()
        self.assertEqual(list(view.visible_rows),["0","1","2"])
        self.reply("123456789","callack",point_table_id={"v":"6"},csq={"v":"17"})
        self.assertEqual(view.rows["0"]["note"],"等待设备数据")
        self.reply("123456789","callack",sn="1",point_table_id={"v":11},sys_need_reboot={"v":True})
        self.reply("123456789","callack",sn="4",sys_last_error={"v":"other"})
        self.assertEqual([b["text"].split()[0] for b in view.cards.values()],["3","2","1","1"])
        self.assertIn("需要重启",view.rows["1"]["note"])
        view.cards["异常"].invoke()
        view.listing.selection_set("1")
        self.reply(1,"real",channel="d",temp={"v":410,"q":0})
        self.assertEqual(view.listing.get_children(),("0","1"))
        self.assertEqual(view.listing.selection(),("1",))
        self.assertIn("数据无效",view.listing.set("0","note"))
        self.reply(2,"change",channel="d",temp={"v":415,"q":"1"})
        self.assertEqual(view.rows["0"]["note"],"正常运行")
        self.assertEqual(view.rows["0"]["fw"],"—")
        self.reply(3,"real",sn="1",channel="d",power_on_cmd={"v":0,"q":"0"})
        self.reply(4,"change",sn="1",sys_need_reboot={"v":"0"})
        self.assertFalse(view.visible_rows)
        self.reply(5,"change",sn="1",sys_last_error={"v":"invalid_value"})
        self.assertIn("invalid_value",view.rows["1"]["note"])
        a.devices[1]["last_seen"]=1
        a.check_online()
        self.assertFalse(view.visible_rows)
        view.cards["离线"].invoke()
        self.assertEqual(view.listing.get_children(),("1","2"))
        self.assertEqual(view.rows["1"]["table"],"—")
        a.mqtt.publish.assert_not_called()

    def run_auto_read(self, sn):
        # 仅跳过四秒等待，保留后台发送、回调队列和真实的请求定时器。
        a = self.a
        a.root.after_cancel(a.device_reads.timers[sn])
        a.device_reads._enqueue(sn)
        while True:
            delay, callback, args = a.ui_queue.get(timeout=2)
            self.assertEqual(delay, 0)
            callback(*args)
            if callback == a.device_reads.sent:
                break

    def test_auto_read_across_projects_with_partial_report(self):
        a = self.a
        self.show_overview()
        self.reply(123456789, "callack", sn="4", point_table_id={"v": 2})
        self.assertNotIn("4", a.overview.rows)
        self.run_auto_read("4")
        mid = next(iter(a.pending))
        a.mqtt.publish.assert_called_once_with(
            "4", "s", {"t": "call", "d": {"1": {"ts": [], "mid": int(mid)}}}
        )
        self.reply(0, "change", sn="4", channel="d", cool_set_temp={"v": 20})
        self.reply(mid, "callack", sn="4", channel="d", heat_set_temp={"v": 30})
        self.assertFalse(a.pending)
        self.assertEqual(a.current_project, "西安")
        self.assertEqual(set(a.catalog.device_points(a.devices[4])), {"cool_set_temp", "heat_set_temp"})
        a.show_project("未分组")
        self.assertEqual(a.overview.rows["4"]["note"], "正常运行")
        self.assertFalse(a.device_reads.timers)

    def test_auto_read_skips_unavailable_and_cancels_stale_targets(self):
        a = self.a
        for sn, table in enumerate((6, 6, 6, 9999, 88, 6, 6)):
            self.reply(123456789, "callack", sn=str(sn), point_table_id={"v": table},
                       sys_need_reboot={"v": sn == 5}, sys_last_error={"v": "fault" if sn == 6 else ""})
        self.assertEqual(set(a.device_reads.timers), {"0", "1", "2"})
        self.reply(1, "real", channel="d", temp={"v": 10})
        a.devices[1]["last_seen"] = 1
        a.check_online()
        a.devices.pop(2)
        a.forget_gateway("2")
        self.assertFalse(a.device_reads.timers)
        a.mqtt.publish.assert_not_called()

    def test_manual_read_preempts_auto_and_late_reply(self):
        a = self.a
        self.reply(123456789, "callack", point_table_id={"v": 6})
        self.run_auto_read("0")
        old = next(iter(a.pending))
        a.refresh_devices()
        self.assertNotIn(old, a.pending)
        self.reply(old, "callack", channel="d", temp={"v": 5})
        self.assertFalse(a.catalog.device_points(a.devices[0]))
        self.reply(next(iter(a.pending)), "callack", channel="d", temp={"v": 20})
        self.assertEqual(a.catalog.device_points(a.devices[0])["temp"]["v"], 20)
        self.reply(123456789, "callack", sn="1", point_table_id={"v": 6})
        a.show_gateway(a.devices[1])
        a.refresh_devices()
        self.assertNotIn("1", a.device_reads.timers)

    def test_auto_read_failure_is_quiet_and_does_not_repeat(self):
        a = self.a
        a.mqtt.publish.side_effect = OSError("offline")
        self.reply(123456789, "callack", point_table_id={"v": 6})
        self.run_auto_read("0")
        self.reply(123456789, "callack", point_table_id={"v": 6})
        self.assertFalse(a.pending)
        self.assertFalse(a.device_reads.timers)
        self.assertFalse(self.box.mock_calls)

    def test_auto_read_timeout_keeps_waiting_and_drops_late_reply(self):
        a = self.a
        self.reply(123456789, "callack", point_table_id={"v": 6})
        self.run_auto_read("0")
        mid = next(iter(a.pending))
        a.request_timeout(mid)
        self.reply(mid, "callack", channel="d", temp={"v": 100})
        self.assertEqual(a.overview.row(a.devices[0])["note"], "等待设备数据")
        self.assertFalse(a.device_reads.timers)
        self.assertFalse(self.box.mock_calls)

    def test_auto_read_drops_old_table_reply(self):
        a = self.a
        self.reply(123456789, "callack", point_table_id={"v": 6})
        self.run_auto_read("0")
        old = next(iter(a.pending))
        self.reply(123456789, "callack", point_table_id={"v": 2})
        self.assertNotIn(old, a.pending)
        self.reply(old, "callack", channel="d", temp={"v": 100})
        self.assertFalse(a.catalog.device_points(a.devices[0]))
        self.assertIn("0", a.device_reads.timers)

    def test_project_overview_filters_and_export(self):
        a=self.a
        view=self.show_overview()
        for sn,csq,fw in (("0","9","v1"),("1","20","v2"),("2","99","v1")):
            self.reply("123456789","callack",sn=sn,csq={"v":csq},fw={"v":fw},point_table_id={"v":6})
        for col,label,_ in view.columns:
            self.assertFalse(view.listing.heading(col,"command"),label)
        view.move_gateway("2",0)
        self.reply(1,"change",sn="2",csq={"v":"13"})
        self.assertEqual(view.listing.get_children(),("2","0","1"))
        view.filters["fw"][0].set("v1")
        view.filters["table"][0].set(view.rows["0"]["table"])
        view.render()
        self.assertEqual(view.listing.get_children(),("2","0"))
        self.reply(2,"change",sn="2",point_table_id={"v":9999})
        self.assertEqual(view.listing.get_children(),("0",))
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"list.csv"
            with patch("tkinter.filedialog.asksaveasfilename",return_value=str(path)):
                view.export()
            with path.open(encoding="utf-8-sig",newline="") as file:
                rows=list(csv.DictReader(file))
            self.assertEqual([(r["项目"],r["SN"]) for r in rows],[("西安","0")])
        view.cards["全部"].invoke()
        self.assertEqual(view.listing.get_children(),("2","0","1"))
        a.show_project("未分组")
        self.assertEqual(len(view.visible_rows),27)
        self.assertNotIn("0",view.rows)

    def test_project_overview_query_and_jump(self):
        a=self.a
        view=self.show_overview()
        view.query()
        self.assertEqual([call.args[:2] for call in a.mqtt.publish.call_args_list],
                         [(sn,"s2") for sn in ("0","1","2")])
        self.assertTrue(all(call.args[2]["t"]=="call" for call in a.mqtt.publish.call_args_list))
        a.mqtt.publish.side_effect=OSError("offline")
        view.query()
        self.assertIn("发送失败 3 台",view.hint["text"])
        a.mqtt.publish.side_effect=None
        view.listing.focus("1")
        view.open_gateway(Mock(keysym="Return"))
        self.assertEqual(a.selected_sn,"1")
        self.assertEqual(a.tree.selection(),("p:西安",))
        self.assertFalse(view.winfo_manager())
        self.assertTrue(a.split.winfo_manager())
        self.assertTrue(a.info.winfo_manager())

    def show_drag_tree(self):
        import _tkinter
        a=self.a
        a.call=Mock()
        a.show_project("未分组")
        a.root.attributes("-alpha",0)
        a.root.deiconify()
        # 只处理布局和窗口事件，不运行 MQTT 等定时回调。
        while a.root.tk.dooneevent(_tkinter.WINDOW_EVENTS | _tkinter.IDLE_EVENTS | _tkinter.DONT_WAIT):
            pass
        return a.overview.listing

    def submit_gateway(self,sn):
        win=self.a.root.grab_current()
        fields={c.winfo_name():c for panel in win.winfo_children() for c in panel.winfo_children()}
        if not fields["name"].get():fields["name"].insert(0,"新网关")
        fields["sn"].delete(0,"end")
        fields["sn"].insert(0,sn)
        next(c for c in fields.values() if isinstance(c,tk.Button) and c["text"]=="保存").invoke()

    def test_duplicate_sn_validation(self):
        a=self.a
        sn="ABCDEF0123456789"
        a.devices[2].update(sn=" "+sn.lower()+" ",project="西安",name="旧网关")
        a.refresh()
        a.gateway_dialog()
        self.submit_gateway(sn)
        a.save.assert_not_called()
        self.assertIn("西安 · 旧网关",self.box.showwarning.call_args.args[1])
        a.root.grab_current().destroy()
        a.gateway_dialog(a.devices[0])
        self.submit_gateway(sn.lower())
        a.save.assert_not_called()
        self.assertEqual(self.box.showwarning.call_count,2)
        a.root.grab_current().destroy()
        a.gateway_dialog()
        self.submit_gateway("abcdef0123456780")
        a.save.assert_called_once()
        self.assertEqual(a.devices[-1]["sn"],"ABCDEF0123456780")

    def test_duplicate_rows_and_correction(self):
        a=self.a
        sn="ABCDEF0123456789"
        first,second,third=a.devices[:3]
        first.update(sn=sn,project="西安")
        second.update(sn=sn,project="西安")
        third.update(sn=sn.lower(),project="大连")
        a.refresh()
        a.show_project("西安")
        view=a.overview
        one,two=view.listing.get_children()
        for key in (one,two):self.assertIn("SN 重复",view.rows[key]["note"])
        self.assertIs(view.target(two),second)
        self.reply("123456789","callack",sn=sn,point_table_id={"v":"6"})
        for key in (one,two):
            self.assertEqual(view.rows[key]["state"],"异常")
            self.assertIn("温度",view.rows[key]["table"])
        view.move_gateway(two,0)
        self.assertIs(a.devices[0],second)
        self.assertIs(a.devices[1],first)
        a.gateway_dialog(view.target(two))
        self.submit_gateway("1111111111111111")
        self.assertEqual(first["sn"],sn)
        self.assertEqual(second["sn"],"1111111111111111")
        self.assertIn("SN 重复",view.rows[one]["note"])
        self.assertEqual(view.rows[second["sn"]]["state"],"离线")
        a.show_project("大连")
        a.delete_device(third)
        a.show_project("西安")
        self.assertEqual(view.rows[one]["state"],"在线")

    def test_delete_first_duplicate(self):
        a=self.a
        sn="ABCDEF0123456789"
        for d in a.devices[:2]:d.update(sn=sn,project="西安")
        a.refresh()
        a.show_project("西安")
        view=a.overview
        one,two=view.listing.get_children()
        a.delete_device(view.target(one))
        self.assertEqual(view.rows[two]["state"],"离线")
        a.gateway_dialog(view.target(two))
        self.submit_gateway(sn)
        self.assertEqual(view.listing.selection(),(two,))
        self.assertEqual(view.target(two)["name"],"1")

    def test_gateway_drag(self):
        a=self.a
        a.devices[1]["project"]="西安"
        a.refresh()
        self.reply("123456789","callack",point_table_id={"v":"6"})
        tree=self.show_drag_tree()
        _,top,_,height=tree.bbox("2")
        end=top+height-5
        tree.event_generate("<Button-1>",x=60,y=tree.bbox("0")[1]+10)
        tree.event_generate("<B1-Motion>",x=60,y=end)
        a.save.assert_not_called()
        self.assertTrue(a.overview.drop_line.place_info())
        tree.event_generate("<ButtonRelease-1>",x=60,y=end)
        a.save.assert_called_once_with(a.devices)
        self.assertEqual([d["sn"] for d in a.devices[:4]],["2","1","0","3"])
        self.assertEqual(tree.get_children()[:3],("2","0","3"))
        self.assertEqual(tree.selection(),("0",))
        self.assertFalse(a.overview.drop_line.place_info())
        a.call.assert_not_called()

    def test_gateway_click_and_cancelled_drag(self):
        a=self.a
        tree=self.show_drag_tree()
        y=tree.bbox("3")[1]+10
        tree.event_generate("<Button-1>",x=60,y=y)
        tree.event_generate("<B1-Motion>",x=60,y=y+2)
        tree.event_generate("<ButtonRelease-1>",x=60,y=y+2)
        self.assertEqual(tree.selection(),("3",))
        before=tree.get_children()
        a.save.return_value=False
        for i,end in enumerate((5,tree.bbox("0")[1]+5),1):
            tree.event_generate("<Button-1>",x=60,y=y,time=i*1000)
            tree.event_generate("<B1-Motion>",x=60,y=end)
            tree.event_generate("<ButtonRelease-1>",x=60,y=end)
        a.save.assert_called_once()
        self.assertEqual(a.save.call_args.args[0][0]["sn"],"3")
        self.assertEqual(tree.get_children(),before)
        self.assertEqual(a.devices[0]["sn"],"0")
        a.call.assert_not_called()

    def test_rename_project(self):
        a=self.a
        for d in a.devices[:2]:d["project"]="西安"
        a.refresh()
        a.show_project("西安")
        for invalid in ("","未分组"):
            self.assertFalse(a.save_project("西安",invalid,a.root))
        a.save.return_value=False
        self.assertFalse(a.save_project("西安","新项目",a.root))
        self.assertEqual(a.devices[0]["project"],"西安")
        a.save.return_value=True
        self.assertTrue(a.save_project("西安","新项目",a.root))
        self.assertEqual(a.overview.project,"新项目")
        self.assertEqual(list(a.overview.rows),["0","1"])
        self.assertEqual(a.tree.selection(),("p:新项目",))
        self.assertFalse(a.tree.exists("p:西安"))
        self.assertEqual(a.devices[1]["project"],"新项目")

    def test_project_delete_confirmations(self):
        a=self.a
        view=self.show_overview()
        a.send_request("0","s2","call",{},"gateway_read","查询")
        a.send_request("4","s2","call",{},"gateway_read","查询")
        confirm=self.box.askyesno
        for step in (1,2,3):
            confirm.reset_mock()
            confirm.side_effect=[True]*(step-1)+[False]
            a.delete_project()
            self.assertEqual(confirm.call_count,step)
            self.assertTrue(all(c.kwargs["default"]=="no" for c in confirm.call_args_list))
            a.save.assert_not_called()
            self.assertEqual(len(a.devices),30)
        confirm.side_effect=[True]*6
        a.save.return_value=False
        a.delete_project()
        self.assertEqual(view.project,"西安")
        self.assertEqual(len(a.devices),30)
        self.assertEqual(len(a.pending),2)
        a.mqtt.reconnect_subscribe.assert_not_called()
        a.save.return_value=True
        a.delete_project()
        self.assertEqual(len(a.devices),27)
        self.assertEqual(a.projects,["未分组"])
        self.assertEqual(a.current_project,"未分组")
        self.assertEqual([r["sn"] for r in a.pending.values()],["4"])
        a.mqtt.reconnect_subscribe.assert_called_once()
        self.assertFalse(a.tree.exists("p:西安"))

    def test_gateway_context_menu_and_project_return(self):
        a=self.a
        a.devices[2]["project"]="西安"
        a.refresh()
        tree=self.show_drag_tree()
        view=a.overview
        tree.selection_set("0")
        # 右键目标与之前选中的行不同，两个操作都必须绑定到鼠标下的网关。
        event=Mock(y=tree.bbox("3")[1]+8,x_root=1,y_root=1)
        with patch.object(view.menu,"tk_popup"),patch.object(a,"gateway_dialog") as edit:
            view.gateway_menu(event)
            self.assertEqual(tree.selection(),("3",))
            tree.selection_set("1")
            view.menu.invoke(0)
            edit.assert_called_once_with(a.devices[3])
            self.box.askyesno.return_value=False
            view.menu.invoke(1)
            self.assertEqual(len(a.devices),30)
            self.box.askyesno.return_value=True
            view.menu.invoke(1)
        self.assertNotIn("3",view.rows)
        self.assertIn("1",view.rows)
        self.assertEqual(a.current_project,"未分组")
        a.show_gateway(a.devices[0])
        a.back_button.invoke()
        self.assertEqual(view.project,"未分组")
        a.tree.event_generate("<Button-1>",x=40,y=a.tree.bbox("p:西安")[1]+10)
        self.assertEqual(view.project,"西安")
        self.assertEqual(tree.get_children(),("2",))

    def test_empty_project_lifecycle(self):
        a=self.a
        self.assertTrue(a.save_project(None,"新项目",a.root))
        self.assertEqual(a.overview.project,"新项目")
        self.assertFalse(a.overview.rows)
        a.gateway_dialog()
        self.submit_gateway("A111111111111111")
        self.assertEqual(a.devices[-1]["project"],"新项目")
        self.assertEqual(len(a.overview.rows),1)
        a.delete_device(a.devices[-1])
        self.assertTrue(a.tree.exists("p:新项目"))
        self.assertFalse(a.overview.rows)
        self.assertTrue(a.save_project("新项目","空项目",a.root))
        a.delete_project()
        a.delete_project()
        self.assertEqual(a.projects,[])
        self.assertEqual(a.devices,[])
        self.assertFalse(a.tree.get_children())
        self.assertIsNone(a.current_project)
        self.assertIsNone(a.overview.project)
        self.assertTrue(a.save_project(None,"恢复",a.root))
        self.assertEqual(a.overview.project,"恢复")

    def test_acrel_meter(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"8"})
        a.device_button.invoke()
        values=dict(energy_forward_raw="58.66",pt_ratio="1",ct_ratio="1",energy_forward_active="58.66",
                    power_active_total="12.619",voltage_a="231.4",current_a="21.56",
                    power_active_a="4.303",power_active_b="4.13",power_active_c="4.185",frequency="50.03")
        a.message("/d/0",{"t":"real","d":{"1":{k:{"v":v} for k,v in values.items()}}},"test")
        self.assertEqual(list(a.point_widgets),list(values))
        units=("kWh","","","kWh","kW","V","A","kW","kW","kW","Hz")
        values={k:(v+" "+unit).strip() for (k,v),unit in zip(values.items(),units)}
        for tag,widgets in a.point_widgets.items():
            self.assertIsNone(widgets[3])
            self.assertEqual(widgets[0]["text"],values[tag])

    def test_huanyu_meter(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"9"})
        a.device_button.invoke()
        values=dict(p="-1234",energy_total_raw="62657525",energy_total_active="626575.25",
                    energy_forward_raw="1234",energy_reverse_raw="50",
                    pt_ratio="10",ct_ratio="20",energy_forward_active="12.34",
                    energy_reverse_active="0.5",p_forward="0",p_reverse="246.8")
        values.update(voltage_a="224.9",current_b="43.48",power_active_a="-5.32",
                      frequency_c="49.95",pf_total="0.997",voltage_ab_raw="39",
                      voltage_ab="390",reactive_reverse_raw="123",reactive_reverse="1.23")
        self.assertEqual(len(a.point_widgets),48)
        self.assertTrue(set(values).issubset(a.point_widgets))
        units={p["tag"]:p.get("unit","") for p in a.catalog.metadata[9]["points"]}
        self.assertEqual(units["current_b"],"A")
        self.assertEqual(units["power_active_a"],"kW")
        for tag in a.point_widgets:
            values.setdefault(tag,"0")
        a.message("/d/0",{"t":"real","d":{"1":{k:{"v":v} for k,v in values.items()}}},"test")
        for tag,widgets in a.point_widgets.items():
            self.assertIsNone(widgets[3])
            self.assertEqual(widgets[0]["text"],(values[tag]+" "+units[tag]).strip())

        raw=dict(energy_forward_active="12.34000",energy_reverse_active="0.50000",
                 p_forward="0.000000e-308",p_reverse="246.8000")
        a.message("/d/0",{"t":"real","d":{"1":{k:{"v":v} for k,v in raw.items()}}},"test")
        for tag in raw:
            self.assertEqual(a.point_widgets[tag][0]["text"],values[tag])

    def test_point_format(self):
        from core.point_table import display_point_value as display
        for raw, expected in [("-0.00","0"),("1.2300e-3","0.00123"),("1e-308","1e-308"),
                              ("-1234","-1234"),("100.01","100.01"),("—","—"),("OFF","OFF")]:
            self.assertEqual(display(raw),expected)

    def test_pt2_hide_duplicate_temperatures(self):
        a = self.a
        self.reply("123456789", "callack", point_table_id={"v":"2"})
        a.device_button.invoke()
        temps = dict(cool_set_temp="12", heat_set_temp="33", ambient_temp="4",
                     outlet_temp="-32700", return_temp="32")
        hidden = {tag + "_up" for tag in temps}
        values = {tag: {"v": v, "q": "1"} for tag, v in temps.items()}
        values.update({tag: {"v": "99", "q": "1"} for tag in hidden})
        a.refresh_devices()
        self.reply(list(a.pending)[-1], "callack", channel="d", **values)
        self.assertTrue(hidden.issubset(a.devices[0]["attached"]["1"]["points"]))
        self.assertEqual(list(a.point_widgets), [tag for tag, _, _ in a.catalog.tables[2] if tag not in hidden])
        self.assertEqual(len(a.point_widgets), 17)
        self.assertEqual(len(a.point_widgets),17)
        self.assertIn("点位数量 17", a.meta["text"])
        for tag, value in temps.items():
            label, _, _, entry, _ = a.point_widgets[tag]
            self.assertEqual(label["text"], value)
            self.assertEqual(entry is not None, tag in ("cool_set_temp", "heat_set_temp"))

    def test_live_view(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"2"})
        a.device_button.invoke()
        def report(v):
            a.message("/d/0",{"t":"real","d":{"1":{"cool_set_temp":{"v":v},"heat_set_temp":{"v":v}}}},"test")
        report("12")
        a.root.update_idletasks()
        label,_,_,entry,_=a.point_widgets["cool_set_temp"]
        self.assertEqual(entry.get(),"12")
        entry.delete(0,"end")
        entry.insert(0,"888")
        entry.icursor(1)
        a.points_canvas.yview_moveto(.4)
        before=a.points_canvas.yview()
        self.assertGreater(before[0],0)
        for i in range(50):a.post(0,report,str(i))
        a.drain_ui()
        a.root.update_idletasks()
        self.assertEqual(before,a.points_canvas.yview())
        self.assertEqual(entry.index("insert"),1)
        self.assertEqual(entry.get(),"888")
        self.assertEqual(label["text"],"49")
        self.assertEqual(a.point_widgets["heat_set_temp"][3].get(),"49")
        self.reply("123456789","callack",point_table_id={"v":"7"})
        self.assertFalse(entry.winfo_exists())
        self.assertEqual(set(a.point_widgets),{"freq_fb","freq_sp"})
        self.reply("123456789","callack",point_table_id={"v":"9999"})
        self.assertTrue(a.info.winfo_manager())
        self.assertFalse(a.point_widgets)

    def test_log_limit(self):
        a=self.a
        a.clear_log()
        for i in range(1004):
            a.logline("/d/A",f"record-{i}\nend-{i}")
        text=a.log.get("1.0","end-1c")
        self.assertEqual(len(a.log_lines),1000)
        self.assertEqual(text.count("record-"),1000)
        self.assertEqual(text.count("─\n"),999)
        self.assertIn("record-4\nend-4",text.split("─")[0])
        self.assertTrue(text.endswith("end-1003\n"))
        a.clear_log()
        a.logline("broker","test")
        self.assertNotIn("─",a.log.get("1.0","end"))
        self.assertEqual(len(a.log_lines),1)

    def test_offline_device_first(self):
        a=self.a
        self.reply("123456789","callack",ip={"v":"old"},fw={"v":"old"},point_table_id={"v":"6"})
        a.devices[0]["last_seen"]=1
        a.check_online()
        self.assertEqual(a.device_button["state"],"disabled")
        a.message("/d/0",{"t":"real","d":{"1":{"temp":{"v":"400"}}}},"test")
        for key in ("ip","fw","sys_need_reboot","sys_last_error"):
            self.assertEqual(a.fields[key]["text"],"—")
        self.reply("123456789","callack",point_table_id={"v":"6"},ip={"v":"new"})
        self.assertEqual(a.fields["ip"]["text"],"new")
        self.assertEqual(a.devices[0]["attached"]["1"]["points"]["temp"]["v"],"400")

    def test_gateway_isolation(self):
        a=self.a
        for i in range(30):
            sn=str(i)
            self.reply("123456789","callack",sn=sn,point_table_id={"v":"88"},ip={"v":"ip"+sn})
            a.message("/d/"+sn,{"t":"real","d":{"1":{"test":{"v":sn}}}},"test")
        for i in range(30):
            sn=str(i)
            a.show_gateway(a.devices[i])
            a.device_button.invoke()
            label,_,_,entry,_=a.point_widgets["test"]
            self.assertEqual(label["text"],sn)
            self.assertIsNone(entry)
            a.write_point(sn,"test","123")
            a.device_button.invoke()
            self.assertEqual(a.fields["ip"]["text"],"ip"+sn)
        a.mqtt.publish.assert_not_called()

    def test_reads(self):
        a=self.a
        with patch("time.time",return_value=123456):
            a.query_all_gateways()
        self.assertEqual(len(a.pending),30)
        a.call()
        old=list(a.pending)[-1]
        a.call()
        new=list(a.pending)[-1]
        self.assertNotIn(old,a.pending)
        self.reply("123456789","callack",point_table_id={"v":"6"})
        self.reply(new,"callack",sn="2",point_table_id={"v":"7"})
        self.reply(new,"callack",channel="d")
        self.reply(new,"setack",r={"success":"all"})
        self.assertIn(new,a.pending)
        self.assertEqual(a.devices[0]["point_table_id"],"6")
        self.reply(int(new),"callack",point_table_id={"v":"7"})
        self.reply(old,"callack",point_table_id={"v":"3"})
        self.assertEqual(a.devices[0]["point_table_id"],"7")
        self.assertNotIn(new,a.pending)
        a.refresh_devices()
        mid=list(a.pending)[-1]
        self.reply(mid,"callack",channel="d",freq_fb={"v":"123"})
        self.assertEqual(a.devices[0]["attached"]["1"]["points"]["freq_fb"]["v"],"123")

    def test_ehv_vfd_selection(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"1"},vfd_table_id={"v":"7"},
                   active_vfd_table_id={"v":"7"},mqtt_do_en={"v":"1"})
        a.open_gateway_config()
        self.assertTrue(a.config_entries["point_table_id"].instate(["disabled"]))
        combo=a.config_entries["vfd_table_id"]
        self.assertEqual(list(combo["values"]),[a.catalog.table_caption(n) for n in (0,7,12)])
        combo.current(2)
        a.write_gateway()
        packet=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(packet,dict(mid=packet["mid"],vfd_table_id="12"))
        self.reply("123456789","change",vfd_table_id={"v":"12"},sys_need_reboot={"v":"1"})
        self.assertIn("未生效",a.fields["vfd_table_id"]["text"])
        a.device_button.invoke()
        self.assertEqual(len(a.point_widgets),6)
        self.assertIsNone(a.point_widgets["freq_sp"][3])
        self.reply("123456789","callack",active_vfd_table_id={"v":"12"},sys_need_reboot={"v":"0"})
        self.assertEqual(len(a.point_widgets),5)
        self.assertIn("freq_fb",a.point_widgets)
        self.assertNotIn("freq_sp",a.point_widgets)
        self.assertIn("ABB",a.title["text"])
        a.mqtt.publish.reset_mock()
        a.write_point("0","freq_sp","4500")
        a.mqtt.publish.assert_not_called()
        self.reply("123456789","callack",vfd_table_id={"v":0},active_vfd_table_id={"v":0})
        self.assertEqual(set(a.point_widgets),{"run_state_fb","fault_alarm","onoff_src_stat","onoff_cmd"})
        a.write_point("0","onoff_cmd","1")
        a.mqtt.publish.assert_called_once()
        a.show_gateway(a.devices[0])
        a.open_gateway_config()
        self.assertEqual(a.config_entries["vfd_table_id"].get(),a.catalog.table_caption(0))
        for bad in (1,2,8,11,13,9999):
            with self.assertRaises(ValueError):a.config_value("vfd_table_id",bad)

    def test_ehv_pump(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"1"},meter_index={"v":"3"},
                   local_sample_ms={"v":"500"},mqtt_do_en={"v":"true"},u1_stopbits={"v":"2"})
        self.assertEqual(a.fields["local_sample_ms"]["text"],"500")
        self.assertFalse(a.fields["write_through_en"].winfo_manager())
        a.open_gateway_config()
        self.assertNotIn("write_through_en",a.config_entries)
        self.assertTrue(a.config_entries["vfd_table_id"].instate(["disabled"]))
        self.assertEqual(a.config_entries["u1_stopbits"].get(),"2")
        for key,value in (("mqtt_do_en","false"),("local_sample_ms","1000")):
            e=a.config_entries[key]
            e.delete(0,"end")
            e.insert(0,value)
        a.write_gateway()
        packet=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(packet,dict(mid=packet["mid"],mqtt_do_en="0",local_sample_ms="1000"))
        for data in (dict(run_state_fb="1",fault_alarm="0",onoff_src_stat="1",onoff_cmd="0"),
                     dict(freq_fb="4980",freq_sp="5000")):
            a.message("/d/0",{"t":"change","d":{"1":{k:{"v":v} for k,v in data.items()}}},"")
        self.assertEqual(a.device_button["state"],"normal")
        a.device_button.invoke()
        self.assertEqual(len(a.point_widgets),6)
        self.assertEqual(a.point_widgets["freq_sp"][0]["text"],"5000")
        self.assertEqual(a.point_widgets["run_state_fb"][0]["text"],"1")
        self.assertEqual({k for k,w in a.point_widgets.items() if w[3]},{"freq_sp","onoff_cmd"})
        for tag,value in (("onoff_cmd","1"),("freq_sp","4100")):
            a.write_point("0",tag,value)
            sn,topic,body=a.mqtt.publish.call_args.args
            self.assertEqual((sn,topic,body["d"]["1"][tag]),("0","s",value))
        a.message("/d2/0",{"t":"change","d":{"0":{"mqtt_do_en":{"v":"false"}}}},"")
        a.mqtt.publish.reset_mock()
        a.write_point("0","freq_sp","4500")
        a.mqtt.publish.assert_not_called()
        a.show_gateway(a.devices[1])
        self.assertFalse(a.fields["local_sample_ms"].winfo_manager())
        self.assertTrue(a.fields["write_through_en"].winfo_manager())

    def test_180gmc_table(self):
        a = self.a
        self.reply("123456789", "callack", point_table_id={"v":"6"})
        a.open_gateway_config()
        picker = a.config_entries["point_table_id"]
        caption = "（11）大连 180GMC 热泵"
        picker.current(list(picker["values"]).index(caption))
        a.write_gateway()
        packet = a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(packet, {"point_table_id":"11", "mid":packet["mid"]})
        self.reply("123456789", "change", point_table_id={"v":"11"}, meter_index={"v":"7"})
        self.assertEqual(a.fields["point_table_id"]["text"], caption)
        self.assertIn("180GMC",a.catalog.device_name(a.devices[0],11))
        a.device_button.invoke()
        widgets = a.point_widgets
        self.assertEqual(len(widgets), 15)
        commands = {"power_on_cmd","power_off_cmd","reset_cmd"}
        self.assertEqual({k for k,w in widgets.items() if w[3]},
                         commands | {"cool_set_temp","heat_set_temp","run_mode"})
        self.assertEqual({k for k,w in widgets.items() if w[4]}, commands)
        # 12.25 HP7 第一轮数据经 11 号固件转换后的 MQTT 读数
        values = dict(unit_state=513, cool_set_temp=12, heat_set_temp=45,
                      ambient_temp=-9999, outlet_temp=33, return_temp=33,
                      run_mode=1, water_flow_switch=1, module_setting=7,
                      defrost_comp_count=0, total_run_time=0, comm_fault=0)
        self.assertEqual(set(widgets), set(values) | commands)
        body = {k:{"v":str(v),"q":"1"} for k,v in values.items()}
        a.message("/d/0", {"t":"real", "d":{"1":body}}, "test")
        for tag, text in dict(unit_state="待机、故障 (513)", ambient_temp="探头故障 (-9999)",
                              outlet_temp="33 ℃", heat_set_temp="45 ℃", run_mode="制热 (1)",
                              water_flow_switch="闭合 (1)", module_setting="7 台").items():
            self.assertEqual(widgets[tag][0]["text"], text)
        self.assertEqual(widgets["run_mode"][3].get(), "1")
        a.message("/d/0", {"t":"change","d":{"1":{"run_mode":{"v":"2"},
                  "unit_state":{"v":"4"}, "water_flow_switch":{"v":"0","q":"0"}}}}, "test")
        self.assertEqual(widgets["unit_state"][0]["text"], "运行 (4)")
        self.assertEqual(widgets["run_mode"][0]["text"], "制冷 (2)")
        self.assertEqual(widgets["water_flow_switch"][0]["text"], "数据无效")
        self.assertEqual(widgets["module_setting"][0]["text"], "7 台")
        a.mqtt.publish.reset_mock()
        for tag, value in (("module_setting","1"), ("run_mode","0"),
                           ("heat_set_temp","42.5"), ("power_off_cmd","2")):
            a.write_point("0",tag,value)
        a.mqtt.publish.assert_not_called()
        a.write_point("0","heat_set_temp","45")
        self.assertEqual(a.mqtt.publish.call_args.args[2]["d"]["1"]["heat_set_temp"],"45")

    def test_table_picker(self):
        a=self.a
        self.reply("123456789","callack",point_table_id={"v":"6"})
        a.open_gateway_config()
        combo=a.config_entries["point_table_id"]
        self.assertEqual(combo.get(),"（6）温度传感器")
        self.assertNotIn("vfd_table_id",a.config_entries)
        for n in (0,1,7,12,88):
            self.assertNotIn(a.catalog.table_caption(n),combo["values"])
            with self.assertRaises(ValueError):a.config_value("point_table_id",n)
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        combo.current(list(combo["values"]).index("（5）德力西电表"))
        a.write_gateway()
        body=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(body,dict(point_table_id="5",mid=body["mid"]))
        self.reply("123456789","callack",point_table_id={"v":"9999"})
        self.assertEqual(a.fields["point_table_id"]["text"],"（9999）未配置")
        self.reply("123456789","callack",point_table_id={"v":"1"})
        a.open_gateway_config()
        self.assertTrue(a.config_entries["point_table_id"].instate(["disabled"]))

    def test_u2_reply_delay(self):
        a=self.a
        tag="u2_reply_delay_ms"
        self.reply("123456789","callack",u2_reply_delay_ms={"v":0})
        self.assertEqual(a.fields[tag]["text"],"0")
        a.open_gateway_config()
        entry=a.config_entries[tag]
        self.assertEqual(entry.get(),"0")
        entry.delete(0,"end")
        entry.insert(0,"200")
        a.write_gateway()
        body=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(body,dict(u2_reply_delay_ms="200",mid=body["mid"]))
        self.assertEqual(a.config_value(tag,"2000"),"2000")
        for raw in ("-1","2001","0.5",""):
            with self.assertRaises(ValueError):a.config_value(tag,raw)

    def test_iot_project_window(self):
        a=self.a
        a.iot_secret="test"
        d=a.devices[0]
        self.assertEqual(a.iot_button["state"],"disabled")
        for project in ("needSetProjectId","bad/+",""):
            self.reply("123456789","callack",project_id={"v":project})
            self.assertEqual(a.iot_button["state"],"disabled")
        self.reply("123456789","callack",project_id={"v":"enering-gateway-hefei"})
        self.assertEqual(a.iot_button["state"],"normal")
        a.iot_button.invoke()
        w=a.iot_windows["0"]
        self.assertEqual(w.link.topic,"/d/enering-gateway-hefei")
        original=a.log.get("1.0","end")
        w.link.iot_data(w.link.topic,'{"d":{"other":{}}}')
        w.link.iot_data(w.link.topic,'{"d":{"0":{"x":1}}}')
        w.after_cancel(w.timer)
        w.poll()
        self.assertIn("other",w.log.get("1.0","end"))
        w.only_sn.set(True)
        w.render()
        self.assertNotIn("other",w.log.get("1.0","end"))
        self.assertIn('"x":1',w.log.get("1.0","end"))
        self.assertEqual(a.log.get("1.0","end"),original)
        w.clear()
        self.assertFalse(w.records)
        old=w.link
        self.reply("123456789","callack",project_id={"v":"new"})
        self.assertTrue(old.stop)
        self.assertEqual(w.link.topic,"/d/new")
        d["online"]=False
        a.refresh_live_view("0")
        self.assertIsNone(w.link)
        self.assertEqual(a.iot_button["state"],"disabled")
        self.reply("123456789","callack",project_id={"v":"back"})
        last=w.link
        self.assertEqual(last.topic,"/d/back")
        w.destroy()
        self.assertTrue(last.stop)
        self.assertFalse(a.iot_windows)

    def test_company_project(self):
        a=self.a
        a.devices[0]["project"]="本地分组"
        self.reply("123456789","callack",project_id={"v":"needSetProjectId"})
        self.assertEqual(a.fields["project_id"]["text"],"未配置")
        a.open_gateway_config()
        entry=a.config_entries["project_id"]
        entry.delete(0,"end")
        entry.insert(0,"enering-gateway-hefei")
        self.box.askyesno.return_value=True
        a.write_gateway()
        body=a.mqtt.publish.call_args.args[2]["d"]["0"]
        self.assertEqual(body,dict(project_id="enering-gateway-hefei",mid=body["mid"]))
        self.assertEqual(a.devices[0]["project"],"本地分组")
        for value in ("","x/y","a b","a+","x#","ABC ","a"*65):
            with self.assertRaises(ValueError):a.config_value("project_id",value)

    def test_old_firmware_project_disabled(self):
        a=self.a
        a.open_gateway_config()
        self.assertEqual(str(a.config_entries["project_id"]["state"]),"disabled")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()

    def test_partial_config(self):
        a=self.a
        d=a.devices[0]
        d.update(report_real_enable="true",meter_index="2",upload_interval_min="5",point_table_id="7")
        a.open_gateway_config()
        def change(tag,value):
            entry=a.config_entries[tag]
            entry.delete(0,"end")
            entry.insert(0,value)
        change("report_real_enable","1")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        d["meter_index"]="4"
        change("report_real_enable","false")
        change("upload_interval_min","61")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        change("upload_interval_min","6")
        change("meter_index","3")
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        change("meter_index","2")
        a.write_gateway()
        a.mqtt.publish.assert_called_once()
        data=a.mqtt.publish.call_args.args[2]["d"]["0"].copy()
        data.pop("mid")
        self.assertEqual(data,dict(upload_interval_min="6",report_real_enable="0"))
        self.assertEqual(a.config_value("point_table_id","9999"),"9999")
        self.assertEqual(a.config_value("u2_parity","e"),"E")
        for tag,value in [("up_slave_addr","248"),("u1_stopbits","3"),("meter_index",""),("change_check_sec","true")]:
            with self.assertRaises(ValueError):a.config_value(tag,value)

    def test_config_stays_bound_when_switching_gateways(self):
        a = self.a
        a.open_gateway_config()
        entry = a.config_entries["meter_index"]
        entry.insert(0, "2")
        a.show_gateway(a.devices[1])
        self.box.askokcancel.return_value = False
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        self.assertEqual(entry.get(), "2")
        self.assertEqual(self.box.askokcancel.call_args.kwargs["default"], "cancel")
        self.box.askokcancel.return_value = True
        a.write_gateway()
        a.mqtt.publish.assert_called_once()
        sn, prefix, payload = a.mqtt.publish.call_args.args
        self.assertEqual((sn, prefix), ("0", "s2"))
        self.assertEqual(payload["d"]["0"]["meter_index"], "2")
        self.reply(payload["d"]["0"]["mid"], "setack", r={"success": "all"})
        self.assertEqual(a.selected_sn, "1")
        self.assertIn("已确认", a.gateway_messages["0"][0])
        self.assertNotIn("已确认", a.gateway_status["text"])

    def test_config_target_replaced_during_confirmation(self):
        a = self.a
        a.open_gateway_config()
        a.config_entries["meter_index"].insert(0, "2")
        a.show_gateway(a.devices[1])

        def replace_gateway(*args, **kwargs):
            a.devices[0] = dict(a.devices[0])
            return True

        self.box.askokcancel.side_effect = replace_gateway
        a.write_gateway()
        a.mqtt.publish.assert_not_called()
        self.box.showwarning.assert_called_once()
        self.assertFalse(a.pending)

    def test_write(self):
        a=self.a
        a.open_gateway_config()
        a.config_entries["meter_index"].insert(0,"1")
        a.write_gateway()
        mid=list(a.pending)[-1]
        self.reply(mid,"setack",sn="2",r={"success":"all"})
        self.assertIn(mid,a.pending)
        self.reply(mid,"setack",r={"fail":["meter_index"]})
        self.assertNotIn(mid,a.pending)
        self.assertEqual(a.mqtt.publish.call_args.args[2]["d"]["0"]["ts"],["sys_last_error"])
        self.reply(list(a.pending)[-1],"callack",sys_last_error={"v":"bad"})
        self.assertEqual(a.devices[0]["sys_last_error"],"bad")
        a.mqtt.publish.side_effect=OSError("offline")
        a.call()
        self.assertFalse(a.pending)

    def start(self):
        a=self.a
        a.open_ota()
        t=a.ota_profiles_tree
        t.selection_set(t.get_children()[0])
        a.select_ota_profile()
        a.start_ota()
        mid=a.ota_mid
        self.assertIsInstance(mid,int)
        self.assertEqual(a.mqtt.publish.call_args.args,("0","s2",{"t":"ota","d":{"0":{"mid":mid,"url":"http://example.invalid","size":"100","crc":"12345678"}}}))
        return mid

    def test_timers(self):
        a=self.a
        root=a.root
        with patch.object(root,"after",wraps=root.after) as schedule:
            a.call()
            mid=list(a.pending)[-1]
            schedule.assert_any_call(10000,a.request_timeout,mid)
            timer=a.pending[mid]["timer"]
            self.reply(mid,"callack",point_table_id={"v":"6"})
            self.assertNotIn(timer,root.tk.call("after","info"))
            mid=self.start()
            schedule.assert_any_call(20000,a.request_timeout,str(mid))
            timer=a.pending[str(mid)]["timer"]
            self.reply(mid,"otaDownloadAck",r={"fail":["download"]})
            self.assertNotIn(timer,root.tk.call("after","info"))
            a.close_ota()
            mid=self.start()
            a.close_ota()
            a.close_main()
            a.start_ota()
            self.assertEqual(a.ota_mid,mid)
            self.assertIn(str(mid),a.pending)
            self.reply(mid,"otaVerifyAck",r={"fail":["verify"]})
            self.assertFalse(a.pending)
            self.assertIsNone(a.ota_mid)
            a.close_ota()

    def test_profile(self):
        a=self.a
        p=a.ota_profile["profiles"][0]
        for key,value in [("size","0"),("size","-1"),("url","http://"),("url","abc"),
                          ("crc","4294967296"),("crc","ZZ"),("version","")]:
            self.assertFalse(a.validate_ota(dict(p,**{key:value}),a.root))
        for crc in ("0x12345678","6E6BDAA7","4294967295"):
            self.assertTrue(a.validate_ota(dict(p,crc=crc),a.root))
        a.store_profile(p,Mock())
        a.save_ota_file.assert_not_called()
        a.open_ota()
        t=a.ota_profiles_tree
        t.selection_set(t.get_children()[0])
        a.select_ota_profile()
        self.box.askokcancel.return_value=False
        a.start_ota()
        a.mqtt.publish.assert_not_called()

    def test_ota(self):
        a=self.a
        ok={"success":"all"}
        download,verify="otaDownloadAck","otaVerifyAck"
        for first,last in [(download,verify),(verify,download)]:
            mid=self.start()
            self.reply(mid,last,sn="2",r=ok)
            self.reply(mid,first,r=ok)
            self.reply(mid,first,r=ok)
            self.assertEqual(a.ota_mid,mid)
            self.reply(str(mid),last,r=ok)
            self.assertIsNone(a.ota_mid)
            self.assertIn("OTA 成功",a.ota_status["text"])
            a.close_ota()
            old=self.start()
            self.reply(old,first,r={"fail":["no_space"]})
            a.request_timeout(str(old))
            self.assertIn("no_space",a.ota_status["text"])
            a.close_ota()
            mid=self.start()
            self.reply(old,last,r=ok)
            self.reply(mid,first,r=ok)
            self.assertEqual(a.ota_mid,mid)
            a.request_timeout(str(mid))
            self.reply(mid,last,r=ok)
            self.assertIn("超时",a.ota_status["text"])
            a.close_ota()
            self.assertFalse(a.pending)


if __name__=="__main__":
    unittest.main()
