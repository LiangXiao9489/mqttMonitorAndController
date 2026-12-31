import unittest

from core.device_reads import DeviceReadQueue


class Clock:
    def __init__(self):
        self.now = 0
        self.jobs = {}
        self.counter = 0

    def after(self, delay, callback, *args):
        self.counter += 1
        self.jobs[self.counter] = (self.now + delay, callback, args)
        return self.counter

    def after_cancel(self, timer):
        self.jobs.pop(timer)

    def advance(self, ms):
        until = self.now + ms
        while self.jobs:
            timer = min(self.jobs, key=lambda k: self.jobs[k][0])
            due, callback, args = self.jobs[timer]
            if due > until:
                break
            self.jobs.pop(timer)
            self.now = due
            callback(*args)
        self.now = until


class DeviceReadTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.calls = []
        self.queue = DeviceReadQueue(self.clock, self.start)

    def start(self, sn, target):
        self.calls.append((self.clock.now, sn, target))
        return True

    def test_wait_once_and_reset_on_new_session_or_table(self):
        self.queue.watch("A", 6)
        self.clock.advance(3999)
        self.queue.watch("A", 6)
        self.assertFalse(self.calls)
        self.clock.advance(1)
        self.queue.sent()
        self.queue.watch("A", 6)
        self.clock.advance(60000)
        self.assertEqual(self.calls, [(4000, "A", 6)])
        self.queue.watch("A", None)
        self.queue.watch("A", 6)
        self.clock.advance(4000)
        self.queue.sent()
        self.queue.watch("A", 7)
        self.clock.advance(4000)
        self.assertEqual(self.calls[-2:], [(68000, "A", 6), (72000, "A", 7)])

    def test_slow_send_and_cancellation_during_burst(self):
        for sn in "ABCD":
            self.queue.watch(sn, 2)
        self.queue.watch("B", None)
        self.clock.advance(9000)
        self.assertEqual(self.calls, [(4000, "A", 2)])
        self.queue.cancel_queued("C")
        self.queue.sent()
        self.clock.advance(499)
        self.assertEqual(len(self.calls), 1)
        self.clock.advance(1)
        self.assertEqual(self.calls[-1], (9500, "D", 2))
        self.assertFalse(self.queue.ready)
