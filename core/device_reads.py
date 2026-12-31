"""跨项目的设备全量补读队列。所有状态都由主事件循环维护。"""

WAIT_MS = 4000
INTERVAL_MS = 500


class DeviceReadQueue:
    def __init__(self, scheduler, start_read):
        self.scheduler = scheduler
        self.start_read = start_read
        self.waiting = {}
        self.timers = {}
        self.ready = {}
        self.busy = False

    def watch(self, sn, target):
        """只在进入等待状态或运行点表变化时计时。持续等待不重复发送。"""
        if self.waiting.get(sn) == target:
            return
        self.cancel_queued(sn)
        if target is None:
            self.waiting.pop(sn, None)
            return
        self.waiting[sn] = target
        self.timers[sn] = self.scheduler.after(WAIT_MS, self._enqueue, sn)

    def cancel_queued(self, sn):
        timer = self.timers.pop(sn, None)
        if timer is not None:
            self.scheduler.after_cancel(timer)
        self.ready.pop(sn, None)

    def _enqueue(self, sn):
        self.timers.pop(sn)
        self.ready[sn] = self.waiting[sn]
        self._drain()

    def _drain(self):
        while self.ready and not self.busy:
            sn = next(iter(self.ready))
            target = self.ready.pop(sn)
            self.busy = self.start_read(sn, target)

    def sent(self):
        # 从后台发送结束开始计时。慢连接恢复后也不集中补发。
        self.scheduler.after(INTERVAL_MS, self._resume)

    def _resume(self):
        self.busy = False
        self._drain()
