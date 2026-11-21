"""Correctness checks for the synchronous request/ACK scenario."""
import unittest

from scenarios.synchronous_network_experiment import SyncNetworkConfig, run_sync


class SyncNetworkTests(unittest.TestCase):
    def test_small_run_reconciles_all_counters(self):
        result = run_sync({"num_requests": 5, "arrival_interval": .01, "processing_delay": .02,
                           "network_delay": .001, "run_id": "test"})
        self.assertEqual((result["requests_sent"], result["requests_received"],
                          result["requests_processed"], result["acks_received"]), (5, 5, 5, 5))
        self.assertEqual(result["failed"], 0)
        self.assertEqual(result["events_processed"], 25)

    def test_trace_preserves_per_request_causal_order_and_unique_ids(self):
        result = run_sync({"num_requests": 3, "run_id": "trace"})
        events = result["event_trace"]
        ids = [request_id for _, name, request_id in events if name == "request_sent"]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(ids, ["trace-000001", "trace-000002", "trace-000003"])
        for request_id in ids:
            stages = [name for _, name, rid in events if rid == request_id]
            self.assertEqual(stages, ["request_sent", "request", "deliver", "process_complete", "ack"])
        self.assertEqual([t for t, _, _ in events], sorted(t for t, _, _ in events))

    def test_empty_workload(self):
        result = run_sync({"num_requests": 0})
        self.assertEqual(result["requests_sent"], 0)
        self.assertEqual(result["acks_received"], 0)
        self.assertEqual(result["events_processed"], 0)

    def test_invalid_config(self):
        with self.assertRaises(ValueError):
            SyncNetworkConfig(num_requests=-1)
        with self.assertRaises(ValueError):
            SyncNetworkConfig(processing_delay=-.1)


if __name__ == "__main__":
    unittest.main()
