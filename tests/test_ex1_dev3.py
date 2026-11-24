
import asyncio
import unittest
from unittest.mock import patch

from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop, BkSysCoLogicalProcess
from scenarios.async_network_experiment import _CoApplication, run_coroutine


class _ScriptedLP(BkSysCoLogicalProcess):
    def __init__(self, lp_id, script, trace):
        super().__init__(lp_id=lp_id)
        self.script = script
        self.trace = trace
        self.received = []

    def initialize(self):
        pass

    def handle_event(self, event):
        super().handle_event(event)
        self.received.append(event)
        self.trace.append(("received", self.lp_id, event.event_type, event.timestamp))

    async def coroutine_run(self):
        await self.script(self)


def _loop_with_scripts(end_time, *scripts):
    # The framework's circular ladder buckets need a width appropriate to the horizon.
    loop = BkSysCoEventLoop(end_time=end_time, bucket_width=1.0)
    trace, processes = [], []
    for lp_id, script in enumerate(scripts, 1):
        lp = _ScriptedLP(lp_id, script, trace)
        lp.set_event_loop(loop)
        loop.register_lp(lp)
        processes.append(lp)
    return loop, processes, trace


class EX1DEV3Verification(unittest.TestCase):
    def test_EX1_TC01_nonblocking_task_execution(self):
        async def first(lp):
            lp.trace.append("LP1 waiting")
            await lp.wait_for("WAKE")
            lp.trace.append("LP1 resumed")

        async def second(lp):
            await lp.wait_for("WORK")
            lp.trace.append("LP2 processed")

        loop, _, trace = _loop_with_scripts(6, first, second)
        loop.schedule_event(Event(2, 0, 2, "WORK"))
        loop.schedule_event(Event(5, 0, 1, "WAKE"))
        loop.run(max_iterations=100)
        self.assertLess(trace.index("LP1 waiting"), trace.index("LP2 processed"))
        self.assertLess(trace.index("LP2 processed"), trace.index("LP1 resumed"))

    def test_EX1_TC02_asynchronous_message_delivery(self):
        payload = {"request_id": "R101"}

        async def sender(lp):
            lp.send_event(Event(5, 1, 2, "MESSAGE", payload))
            lp.trace.append("sender continued")

        async def receiver(lp):
            await lp.wait_for("MESSAGE")
            lp.trace.append("receiver resumed")

        loop, lps, trace = _loop_with_scripts(6, sender, receiver)
        loop.run(max_iterations=100)
        self.assertEqual(len(lps[1].received), 1)
        message = lps[1].received[0]
        self.assertEqual((message.sender_id, message.receiver_id), (1, 2))
        self.assertEqual((message.timestamp, message.event_type), (5, "MESSAGE"))
        self.assertEqual(message.payload, payload)
        self.assertLess(trace.index("sender continued"), trace.index("receiver resumed"))

    def test_EX1_TC03_future_completion_notification(self):
        shared = {}

        async def consumer(lp):
            fut = lp._event_loop.create_future()
            shared["future"] = fut
            lp.trace.append("future pending")
            value = await fut
            lp.trace.append(("consumer resumed", value))

        async def producer(lp):
            await asyncio.sleep(0)
            lp.trace.append("producer running")
            shared["future"].set_result("completed")

        loop, _, trace = _loop_with_scripts(5, consumer, producer)
        loop.run(max_iterations=100)
        self.assertEqual(shared["future"].result(), "completed")
        self.assertLess(trace.index("future pending"), trace.index("producer running"))
        self.assertLess(trace.index("producer running"),
                        trace.index(("consumer resumed", "completed")))

    def test_EX1_TC04_fcfs_queue_and_idle_server(self):
        observations = []
        original = _CoApplication.handle_event

        def observe(application, event):
            if event.event_type == "DELIVER":
                # DEV's application computes the start time from available_at.
                start = max(event.timestamp, application.available_at)
                observations.append((event.payload["request_id"], event.timestamp,
                                     start, application.available_at))
            return original(application, event)

        cfg = {"run_id": "ex1-fcfs", "num_requests": 3,
               "arrival_interval": 0.01, "processing_delay": 0.05,
               "network_delay": 0.001}
        with patch.object(_CoApplication, "handle_event", observe):
            result = run_coroutine(cfg)
        self.assertEqual(result["acks_received"], 3)
        self.assertEqual(len(observations), 3)
        ids = [item[0] for item in observations]
        self.assertEqual(ids, [f"ex1-fcfs-{i:06d}" for i in (1, 2, 3)])
        self.assertAlmostEqual(observations[0][2], observations[0][1])  # idle
        self.assertGreater(observations[1][2], observations[1][1])  # busy => wait
        self.assertGreater(observations[2][2], observations[2][1])
        self.assertLess(observations[1][2], observations[2][2])  # FCFS
        for i in range(1, 3):
            self.assertGreaterEqual(observations[i][2], observations[i - 1][2] + 0.05 - 1e-12)

    def test_EX1_TC05_queue_and_server_invariants(self):
        snapshots = []
        original = _CoApplication.handle_event

        def observe(application, event):
            original(application, event)
            if event.event_type == "DELIVER":
                # Current implementation tracks completion timestamps in a list.
                now = event.timestamp
                active_or_scheduled = [t for t in application.completions if t > now]
                busy = int(application.available_at > now and bool(active_or_scheduled))
                queue_length = len(active_or_scheduled) - busy
                snapshots.append((now, busy, queue_length))

        cfg = {"run_id": "ex1-invariant", "num_requests": 100,
               "arrival_interval": 0.01, "processing_delay": 0.02,
               "network_delay": 0.001}
        with patch.object(_CoApplication, "handle_event", observe):
            result = run_coroutine(cfg)
        self.assertEqual(result["acks_received"], 100)
        self.assertEqual(len(snapshots), 100)
        self.assertTrue(all(0 <= busy <= 1 and waiting >= 0
                            for _, busy, waiting in snapshots))
        self.assertGreater(max(waiting for _, _, waiting in snapshots), 0)
        self.assertGreaterEqual(result["max_queue_length"], 0)

    def test_EX1_TC06_task_lifecycle_and_termination(self):
        async def wait_forever(lp):
            await lp.wait_for("NEVER")

        loop, _, _ = _loop_with_scripts(10, wait_forever)
        processed = []
        loop._on_event = lambda event: processed.append(event.timestamp)
        for t in (3, 7, 12):
            loop.schedule_event(Event(t, 0, 1, "OTHER"))
        statistics = loop.run(max_iterations=100)
        self.assertEqual(processed, [3, 7])
        self.assertEqual(statistics["events_processed"], 2)
        self.assertFalse(loop._running)
        self.assertTrue(all(task.done() for task in loop._lp_coroutines.values()))


if __name__ == "__main__":
    unittest.main()
