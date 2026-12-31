"""MQTT request lifecycle tests without a Tk window, broker or wall-clock delays."""
import unittest
from unittest.mock import Mock

from core.request_manager import RequestManager


class RequestManagerTests(unittest.TestCase):
    def setUp(self):
        self.clock = Mock()
        self.clock.after.side_effect = lambda delay, callback, mid: "timer-" + mid
        self.publish = Mock()
        self.requests = RequestManager(self.clock, Mock())
        self.requests.mid_counter = 0

    def read(self, sn="A", prefix="s2", kind="gateway_read"):
        return self.requests.send(self.publish, sn, prefix, "call", {"ts": []}, kind, "读取")

    def test_mid_wrap_skips_pending_and_uses_numeric_payload(self):
        self.assertEqual(self.read(), 1)
        self.requests.mid_counter = 99_999_998
        self.assertEqual(self.read("B"), 99_999_999)
        self.assertEqual(self.read("A", "s", "device_read"), 2)
        self.assertEqual(set(self.requests.pending), {"1", "2", "99999999"})
        self.assertEqual(self.publish.call_args.args,
                         ("A", "s", {"t": "call", "d": {"1": {"ts": [], "mid": 2}}}))

    def test_manual_query_survives_startup_and_auxiliary_reads(self):
        manual = self.read()
        self.assertIsNone(self.read(kind="startup"))
        self.publish.assert_called_once()
        for kind in ("diagnostic", "trace_read", "error_read"):
            self.read(kind=kind)
        for ack, mid in (("callack", 123456789), ("change", manual), ("real", manual)):
            self.assertEqual(self.requests.match_reply("A", "d2", ack, {"mid": mid}), (True, None))
        self.assertEqual(len(self.requests.pending), 4)
        self.clock.after_cancel.assert_not_called()
        self.read()
        self.clock.after_cancel.assert_called_once_with("timer-1")
        self.assertEqual(len(self.requests.pending), 4)
        self.assertEqual(self.requests.match_reply("A", "d2", "callack", {"mid": manual}), (False, None))

    def test_auto_read_does_not_replace_manual_device_query(self):
        manual = self.read("A", "s", "device_read")
        self.assertIsNone(self.read("A", "s", "auto_device_read"))
        self.assertEqual(list(self.requests.pending), [str(manual)])
        self.publish.assert_called_once()
        self.clock.after_cancel.assert_not_called()

    def test_invalid_reply_does_not_consume_write(self):
        mid = self.requests.send(self.publish, "A", "s2", "set", {"meter_index": "1"}, "gateway_write", "写入")
        body = {"mid": mid, "r": {"success": "all"}}
        for sn, channel, ack, data in (
            ("B", "d2", "setack", body),
            ("A", "d", "setack", body),
            ("A", "d2", "callack", body),
            ("A", "d2", "setack", {"mid": mid}),
            ("A", "d2", "setack", {"mid": mid, "r": {"success": "partial"}}),
        ):
            self.assertEqual(self.requests.match_reply(sn, channel, ack, data), (False, None))
        self.clock.after_cancel.assert_not_called()
        ok, req = self.requests.match_reply("A", "d2", "setack", body)
        self.assertTrue(ok)
        self.assertEqual(req["kind"], "gateway_write")
        self.assertEqual(self.requests.match_reply("A", "d2", "setack", body), (False, None))
        self.clock.after_cancel.assert_called_once_with("timer-1")

    def test_late_reply_after_timeout_leaves_new_request_alone(self):
        old = self.read()
        self.assertEqual(self.requests.expire(str(old))["sn"], "A")
        current = self.read()
        self.assertIsNone(self.requests.expire(str(old)))
        self.assertEqual(self.requests.match_reply("A", "d2", "callack", {"mid": old}), (False, None))
        self.assertEqual(list(self.requests.pending), [str(current)])
        self.clock.after_cancel.assert_not_called()

    def test_failed_publish_cancels_only_its_timer(self):
        first = self.read()
        self.publish.side_effect = OSError("offline")
        with self.assertRaises(OSError):
            self.read("B")
        self.assertEqual(list(self.requests.pending), [str(first)])
        self.clock.after_cancel.assert_called_once_with("timer-2")
