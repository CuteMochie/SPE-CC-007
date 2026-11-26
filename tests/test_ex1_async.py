"""EX1: verify DEV's asynchronous network scenario, not the initial framework in isolation."""

import unittest
from collections import Counter, defaultdict
from unittest.mock import patch

from bkitevsim.core import BkSysCoLogicalProcess
from bkitevsim.core.logical_coProcess import BkSysCoEventLoop
from scenarios import async_network_experiment as dev


class EX1AsyncImplementationTests(unittest.TestCase):
    """Integration/behavior tests for DEV's Source, Socket and Application."""

    def _run_observed(self, cfg):
        waits, resumed, dispatches, stops, tasks_at_stop, loops = [], [], [], [], [], []
        original_wait = BkSysCoLogicalProcess.wait_for
        original_dispatch = BkSysCoEventLoop._process_events_at_current_time
        original_stop = BkSysCoEventLoop.stop

        async def observed_wait(lp, event_type, *args, **kwargs):
            if isinstance(lp, (dev._CoSource, dev._CoSocket, dev._CoApplication)):
                waits.append((lp.lp_id, event_type, lp._event_loop.current_time))
            event = await original_wait(lp, event_type, *args, **kwargs)
            if isinstance(lp, (dev._CoSource, dev._CoSocket, dev._CoApplication)):
                resumed.append((lp.lp_id, event_type, event, lp._event_loop.current_time))
            return event

        def observed_dispatch(loop):
            if loop not in loops:
                loops.append(loop)
            before = loop.stats["events_processed"]
            result = original_dispatch(loop)
            if loop.stats["events_processed"] > before:
                dispatches.append((loop.current_time, result))
            return result

        def observed_stop(loop):
            stops.append(loop.current_time)
            tasks_at_stop.append({key: task.done() for key, task in loop._lp_coroutines.items()})
            return original_stop(loop)

        with patch.object(BkSysCoLogicalProcess, "wait_for", observed_wait), \
             patch.object(BkSysCoEventLoop, "_process_events_at_current_time", observed_dispatch), \
             patch.object(BkSysCoEventLoop, "stop", observed_stop):
            result = dev.run_coroutine(cfg)
        self.assertEqual(len(loops), 1, "Expected one DEV coroutine event loop")
        final_tasks = {lp_id: (task.done(), task.cancelled())
                       for lp_id, task in loops[0]._lp_coroutines.items()}
        return result, waits, resumed, dispatches, stops, tasks_at_stop, final_tasks

    def test_EX1_TC01_end_to_end_async_request_ack(self):
        cfg = dev.AsyncNetworkConfig(num_requests=5, arrival_interval=.01,
                                     processing_delay=.02, network_delay=.001,
                                     run_id="EX1-TC01")
        result = dev.run_coroutine(cfg)
        for field in ("requests_sent", "requests_received", "requests_delivered",
                      "requests_processed", "acks_received"):
            self.assertEqual(result[field], 5, field)
        self.assertEqual((result["failed"], result["dropped"]), (0, 0))
        by_id = defaultdict(list)
        for t, kind, request_id in result["event_trace"]:
            by_id[request_id].append((t, kind))
        self.assertEqual(len(by_id), 5)
        for history in by_id.values():
            self.assertEqual([kind for _, kind in history],
                             ["request_sent", "request", "deliver", "process_complete", "ack"])
            self.assertEqual([t for t, _ in history], sorted(t for t, _ in history))

    def test_EX1_TC02_nonblocking_coroutine_progress(self):
        cfg = dev.AsyncNetworkConfig(num_requests=3, arrival_interval=.25,
                                     processing_delay=.125, network_delay=.03125,
                                     end_time=1, run_id="EX1-TC02")
        result, waits, resumed, _, _, _, _ = self._run_observed(cfg)
        self.assertEqual(result["acks_received"], 3)
        self.assertTrue(any(lp == dev.SOCKET and kind == dev.ACK and t == 0
                            for lp, kind, t in waits))
        first_socket_resume = next((t for lp, kind, _, t in resumed
                                    if lp == dev.SOCKET and kind == dev.ACK), None)
        self.assertIsNotNone(first_socket_resume)
        self.assertTrue(any(t < first_socket_resume and kind == "deliver"
                            for t, kind, _ in result["event_trace"]))
        self.assertTrue(any(lp == dev.APPLICATION and kind == dev.PROCESS_COMPLETE
                            for lp, kind, _, _ in resumed))

    def test_EX1_TC03_event_delivery_resumes_correct_coroutine(self):
        cfg = dev.AsyncNetworkConfig(num_requests=3, arrival_interval=.25,
                                     processing_delay=.125, network_delay=.03125,
                                     end_time=1, run_id="EX1-TC03")
        result, waits, resumed, _, _, _, _ = self._run_observed(cfg)
        self.assertEqual(result["acks_received"], 3)
        expected = {
            (dev.SOURCE, dev.ARRIVAL): [0., .25, .5],
            (dev.APPLICATION, dev.PROCESS_COMPLETE): [.15625, .40625, .65625],
            (dev.SOCKET, dev.ACK): [.1875, .4375, .6875],
        }
        by_type = defaultdict(list)
        for lp_id, awaited_type, event, resumed_at in resumed:
            self.assertEqual((event.receiver_id, event.event_type), (lp_id, awaited_type))
            self.assertAlmostEqual(event.timestamp, resumed_at)
            self.assertIn(event.sender_id, (dev.SOURCE, dev.SOCKET, dev.APPLICATION))
            self.assertTrue(event.payload["request_id"].startswith(cfg.run_id))
            by_type[(lp_id, awaited_type)].append(event.timestamp)
        self.assertEqual(set(by_type), set(expected))
        for key, timestamps in expected.items():
            self.assertEqual(len(by_type[key]), 3, key)
            for actual, target in zip(by_type[key], timestamps):
                self.assertAlmostEqual(actual, target)

    def test_EX1_TC04_concurrent_inflight_fcfs_single_server(self):
        cfg = dev.AsyncNetworkConfig(num_requests=3, arrival_interval=.01,
                                     processing_delay=.05, network_delay=.001,
                                     run_id="EX1-TC04")
        result = dev.run_coroutine(cfg)
        delivered = [(t, rid) for t, typ, rid in result["event_trace"] if typ == "deliver"]
        finished = [(t, rid) for t, typ, rid in result["event_trace"] if typ == "process_complete"]
        self.assertEqual([rid for _, rid in delivered], [rid for _, rid in finished])
        for actual, expected in zip([t for t, _ in delivered], [.001, .011, .021]):
            self.assertAlmostEqual(actual, expected)
        for actual, expected in zip([t for t, _ in finished], [.051, .101, .151]):
            self.assertAlmostEqual(actual, expected)
        self.assertEqual(result["acks_received"], 3)
        starts = [t - cfg.processing_delay for t, _ in finished]
        for i, (start, arrival) in enumerate(zip(starts, [t for t, _ in delivered])):
            self.assertGreaterEqual(start + 1e-10, arrival)
            if i:
                self.assertGreaterEqual(start + 1e-10, finished[i - 1][0])

    def test_EX1_TC05_cutoff_and_pending_requests(self):
        cfg = dev.AsyncNetworkConfig(num_requests=3, arrival_interval=.25,
                                     processing_delay=.125, network_delay=.03125,
                                     end_time=.375, run_id="EX1-TC05")
        result, waits, resumed, dispatches, stops, _, final_tasks = self._run_observed(cfg)
        self.assertEqual(result["requests_sent"], 2)
        self.assertEqual(result["requests_processed"], 1)
        self.assertEqual(result["acks_received"], 1)
        self.assertEqual(result["failed"], 2)
        self.assertTrue(all(t <= cfg.end_time for t, _, _ in result["event_trace"]))
        self.assertTrue(all(t <= cfg.end_time for t, _ in dispatches))
        self.assertEqual(stops, [])
        self.assertLess(len([x for x in resumed if x[0] == dev.SOCKET]), cfg.num_requests)
        self.assertEqual(set(final_tasks), {dev.SOURCE, dev.SOCKET, dev.APPLICATION})
        self.assertTrue(all(done and cancelled for done, cancelled in final_tasks.values()))

    def test_EX1_TC06_final_ack_graceful_termination(self):
        cfg = dev.AsyncNetworkConfig(num_requests=3, arrival_interval=.25,
                                     processing_delay=.125, network_delay=.03125,
                                     end_time=1, run_id="EX1-TC06")
        result, waits, resumed, _, stops, tasks_at_stop, final_tasks = self._run_observed(cfg)
        self.assertEqual(result["acks_received"], 3)
        self.assertEqual(result["failed"], 0)
        self.assertEqual(len(stops), 1)
        self.assertAlmostEqual(stops[0], .6875)
        self.assertLess(stops[0], cfg.end_time)
        self.assertEqual(Counter(kind for _, kind, _, _ in resumed)[dev.ACK], 3)
        self.assertTrue(tasks_at_stop[0][dev.SOURCE])
        self.assertTrue(tasks_at_stop[0][dev.APPLICATION])
        self.assertEqual(set(final_tasks), {dev.SOURCE, dev.SOCKET, dev.APPLICATION})
        self.assertTrue(all(done for done, _ in final_tasks.values()))
        self.assertTrue(all(not cancelled for _, cancelled in final_tasks.values()))


if __name__ == "__main__":
    unittest.main()
