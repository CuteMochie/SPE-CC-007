
import asyncio
import unittest
from collections import defaultdict
from unittest.mock import patch

from bkitevsim.core.event import Event
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop, BkSysCoLogicalProcess
from scenarios.async_network_experiment import (
    ACK,
    APPLICATION,
    ARRIVAL,
    PROCESS_COMPLETE,
    SOCKET,
    SOURCE,
    run_coroutine,
)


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


def _observe_network_run(run_id, end_time):
    steps = defaultdict(list)
    stop_calls = []
    shutdown = {}
    original_wait = BkSysCoEventLoop.wait_for_event
    original_stop = BkSysCoEventLoop.stop
    original_run = BkSysCoEventLoop._run_async

    async def observe_wait(loop, lp_id, event_type, timeout=None):
        steps[lp_id].append(("wait", event_type, loop.current_time, None))
        event = await original_wait(loop, lp_id, event_type, timeout)
        steps[lp_id].append(("resume", event_type, loop.current_time, event))
        return event

    def observe_stop(loop):
        socket_task = loop._lp_coroutines.get(SOCKET)
        stop_calls.append((loop.current_time, asyncio.current_task() is socket_task))
        original_stop(loop)

    async def observe_run(loop, max_iterations=None):
        statistics = await original_run(loop, max_iterations)
        # Inspect shutdown before asyncio.run can cancel any remaining tasks.
        tasks = loop._lp_coroutines
        shutdown["completed"] = {
            lp_id for lp_id, task in tasks.items()
            if task.done() and not task.cancelled() and task.exception() is None
        }
        shutdown["cancelled"] = {lp_id for lp_id, task in tasks.items() if task.cancelled()}
        shutdown["waiters"] = {
            event_type: [lp_id for lp_id, _ in waiters]
            for event_type, waiters in loop._event_waiters.items()
            if waiters
        }
        return statistics

    cfg = {
        "run_id": run_id,
        "num_requests": 3,
        "arrival_interval": 0.25,
        "processing_delay": 0.125,
        "network_delay": 0.03125,
        "end_time": end_time,
    }
    with (
        patch.object(BkSysCoEventLoop, "wait_for_event", observe_wait),
        patch.object(BkSysCoEventLoop, "stop", observe_stop),
        patch.object(BkSysCoEventLoop, "_run_async", observe_run),
    ):
        result = run_coroutine(cfg)
    return result, steps, stop_calls, shutdown


class EX1DEV3Verification(unittest.TestCase):
    def test_EX1_TC01_nonblocking_task_execution(self):
        async def first(lp):
            lp.trace.append(("LP1 waiting", loop.current_time))
            await lp.wait_for("WAKE")
            lp.trace.append(("LP1 resumed", loop.current_time))

        async def second(lp):
            await lp.wait_for("WORK")
            lp.trace.append(("LP2 resumed", loop.current_time))

        loop, _, trace = _loop_with_scripts(6, first, second)
        loop.schedule_event(Event(2, 0, 2, "WORK"))
        loop.schedule_event(Event(5, 0, 1, "WAKE"))
        loop.run(max_iterations=100)
        self.assertEqual(trace, [
            ("LP1 waiting", 0),
            ("received", 2, "WORK", 2),
            ("LP2 resumed", 2),
            ("received", 1, "WAKE", 5),
            ("LP1 resumed", 5),
        ])

    def test_EX1_TC02_asynchronous_message_delivery(self):
        expected = [(2, 5, {"request_id": "R101"}), (3, 7, {"request_id": "R102"})]
        awaited = []

        async def sender(lp):
            for receiver_id, timestamp, payload in expected:
                lp.send_event(Event(timestamp, lp.lp_id, receiver_id, "MESSAGE", payload.copy()))
            lp.trace.append(("sender continued", loop.current_time))

        async def receiver(lp):
            message = await lp.wait_for("MESSAGE")
            awaited.append(message)
            lp.trace.append(("receiver resumed", lp.lp_id, loop.current_time))

        loop, lps, trace = _loop_with_scripts(8, sender, receiver, receiver)
        loop.run(max_iterations=100)
        self.assertEqual(trace, [
            ("sender continued", 0),
            ("received", 2, "MESSAGE", 5),
            ("receiver resumed", 2, 5),
            ("received", 3, "MESSAGE", 7),
            ("receiver resumed", 3, 7),
        ])
        self.assertEqual(len(awaited), len(expected))
        for message, (receiver_id, timestamp, payload) in zip(awaited, expected):
            with self.subTest(receiver_id=receiver_id):
                self.assertEqual(len(lps[receiver_id - 1].received), 1)
                self.assertIsInstance(message, Event)
                self.assertEqual((message.sender_id, message.receiver_id), (1, receiver_id))
                self.assertEqual((message.timestamp, message.event_type), (timestamp, "MESSAGE"))
                self.assertEqual(message.payload, payload)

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
        cfg = {"run_id": "ex1-fcfs", "num_requests": 3,
               "arrival_interval": 0.01, "processing_delay": 0.05,
               "network_delay": 0.001}
        result = run_coroutine(cfg)
        self.assertEqual(result["acks_received"], 3)
        request_ids = [f"ex1-fcfs-{i:06d}" for i in (1, 2, 3)]
        expected_times = {"deliver": [0.001, 0.011, 0.021],
                          "process_complete": [0.051, 0.101, 0.151]}
        for stage, times in expected_times.items():
            with self.subTest(stage=stage):
                observed = [(rid, ts) for ts, kind, rid in result["event_trace"] if kind == stage]
                self.assertEqual([rid for rid, _ in observed], request_ids)
                for (_, ts), expected in zip(observed, times):
                    self.assertAlmostEqual(ts, expected, places=12)

    def test_EX1_TC05_queue_and_server_invariants(self):
        cfg = {"run_id": "ex1-invariant", "num_requests": 100,
               "arrival_interval": 0.01, "processing_delay": 0.02,
               "network_delay": 0.001}
        result = run_coroutine(cfg)
        self.assertEqual(result["acks_received"], 100)
        deliveries = {rid: ts for ts, stage, rid in result["event_trace"] if stage == "deliver"}
        completions = {rid: ts for ts, stage, rid in result["event_trace"] if stage == "process_complete"}
        self.assertEqual(len(deliveries), 100)
        self.assertEqual(deliveries.keys(), completions.keys())

        # A fixed service duration lets the trace reveal each service interval.
        tolerance = 1e-12
        service_times = sorted((end - cfg["processing_delay"], end) for end in completions.values())
        for rid, end in completions.items():
            self.assertGreaterEqual(end - cfg["processing_delay"] + tolerance, deliveries[rid])
        for (_, previous_end), (next_start, _) in zip(service_times, service_times[1:]):
            self.assertGreaterEqual(next_start + tolerance, previous_end)

        peak_waiting = 0
        for index, delivered_at in enumerate(sorted(deliveries.values()), start=1):
            now = delivered_at + tolerance
            busy = sum(start <= now < end for start, end in service_times)
            completed = sum(end <= now for end in completions.values())
            waiting = index - completed - busy
            with self.subTest(timestamp=delivered_at):
                self.assertLessEqual(busy, 1)
                self.assertGreaterEqual(waiting, 0)
            peak_waiting = max(peak_waiting, waiting)
        self.assertEqual(peak_waiting, 50)

    def test_EX1_TC06_task_lifecycle_and_termination(self):
        waiting_task = None

        async def wait_forever(lp):
            nonlocal waiting_task
            waiting_task = asyncio.current_task()
            await lp.wait_for("NEVER")

        async def check_shutdown():
            statistics = await loop._run_async(max_iterations=100)
            # Check while the surrounding asyncio loop is still running.
            self.assertIsNotNone(waiting_task)
            self.assertTrue(waiting_task.cancelled())
            return statistics

        loop, (lp,), _ = _loop_with_scripts(10, wait_forever)
        for t in (12, 7, 3, 10):
            loop.schedule_event(Event(t, 0, 1, "OTHER"))
        statistics = asyncio.run(check_shutdown())
        self.assertEqual([event.timestamp for event in lp.received], [3, 7, 10])
        self.assertEqual(statistics["events_processed"], 3)
        self.assertFalse(loop._running)

    def _assert_network_waits(self, steps, run_id, expected, *, cancelled=False):
        self.assertEqual(set(steps), set(expected))
        for lp_id, (sender_id, event_type, timestamps) in expected.items():
            with self.subTest(lp_id=lp_id, event_type=event_type):
                expected_steps = []
                wait_time = 0.0
                for timestamp in timestamps:
                    expected_steps.append(("wait", event_type, wait_time))
                    expected_steps.append(("resume", event_type, timestamp))
                    wait_time = timestamp
                if cancelled:
                    expected_steps.append(("wait", event_type, wait_time))

                actual = steps[lp_id]
                self.assertEqual([step[:3] for step in actual], expected_steps)
                events = [event for action, _, _, event in actual if action == "resume"]
                for ordinal, (event, timestamp) in enumerate(zip(events, timestamps), start=1):
                    self.assertIsInstance(event, Event)
                    self.assertEqual((event.sender_id, event.receiver_id), (sender_id, lp_id))
                    self.assertEqual((event.event_type, event.timestamp), (event_type, timestamp))
                    self.assertEqual(event.payload["request_id"], f"{run_id}-{ordinal:06d}")

    def test_scenario_processes_resume_on_events_and_socket_stops_after_final_ack(self):
        run_id = "ex1-async"
        result, steps, stop_calls, shutdown = _observe_network_run(run_id, end_time=1.0)

        self._assert_network_waits(steps, run_id, {
            SOURCE: (SOURCE, ARRIVAL, (0.0, 0.25, 0.5)),
            APPLICATION: (APPLICATION, PROCESS_COMPLETE, (0.15625, 0.40625, 0.65625)),
            SOCKET: (APPLICATION, ACK, (0.1875, 0.4375, 0.6875)),
        })
        self.assertEqual(stop_calls, [(0.6875, True)])
        self.assertEqual(shutdown["completed"], {SOURCE, APPLICATION, SOCKET})
        self.assertEqual(shutdown["cancelled"], set())
        self.assertEqual(shutdown["waiters"], {})
        self.assertEqual(result["requests_sent"], 3)
        self.assertEqual(result["requests_processed"], 3)
        self.assertEqual(result["acks_received"], 3)
        self.assertEqual(result["simulation_time"], 0.6875)

    def test_scenario_cutoff_cancels_waiting_processes(self):
        run_id = "ex1-cutoff"
        end_time = 0.375
        result, steps, stop_calls, shutdown = _observe_network_run(run_id, end_time=end_time)

        self._assert_network_waits(steps, run_id, {
            SOURCE: (SOURCE, ARRIVAL, (0.0, 0.25)),
            APPLICATION: (APPLICATION, PROCESS_COMPLETE, (0.15625,)),
            SOCKET: (APPLICATION, ACK, (0.1875,)),
        }, cancelled=True)
        self.assertEqual(stop_calls, [])
        self.assertEqual(shutdown["completed"], set())
        self.assertEqual(shutdown["cancelled"], {SOURCE, APPLICATION, SOCKET})
        self.assertLessEqual(result["simulation_time"], end_time)
        self.assertEqual(result["requests_sent"], 2)
        self.assertEqual(result["requests_processed"], 1)
        self.assertEqual(result["acks_received"], 1)
        self.assertEqual(result["failed"], 2)

    # wait_for_event currently leaves cancelled futures registered at cutoff.
    @unittest.expectedFailure
    def test_scenario_cutoff_clears_event_waiters(self):
        _, _, _, shutdown = _observe_network_run("ex1-cutoff-waiters", end_time=0.375)
        self.assertEqual(shutdown["waiters"], {})


if __name__ == "__main__":
    unittest.main()
