"""Verification tests for the asynchronous coroutine network experiment."""
import unittest

from scenarios.async_network_experiment import (
    AsyncNetworkConfig,
    run_async,
    run_coroutine,
)
from scenarios.synchronous_network_experiment import run_sync


class AsyncNetworkExperimentTests(unittest.TestCase):
    def test_config_rejects_negative_request_count(self):
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(num_requests=-1)

    def test_config_rejects_negative_delay_and_empty_run_id(self):
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(processing_delay=-0.1)
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(arrival_interval=-0.01)
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(network_delay=-0.001)
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(end_time=-1.0)
        with self.assertRaises(ValueError):
            AsyncNetworkConfig(run_id="")

    def test_zero_request_run_completes(self):
        result = run_coroutine({"num_requests": 0})
        self.assertEqual(result["mode"], "coroutine")
        self.assertEqual(result["requests_sent"], 0)
        self.assertEqual(result["requests_received"], 0)
        self.assertEqual(result["requests_delivered"], 0)
        self.assertEqual(result["requests_processed"], 0)
        self.assertEqual(result["acks_received"], 0)
        self.assertEqual(result["failed"], 0)
        self.assertEqual(result["dropped"], 0)
        self.assertEqual(result["events_processed"], 0)
        self.assertEqual(result["simulation_time"], 0.0)

    def test_small_workload_is_fully_acknowledged(self):
        result = run_coroutine(
            {
                "num_requests": 5,
                "arrival_interval": 0.01,
                "processing_delay": 0.02,
                "network_delay": 0.001,
            }
        )
        self.assertEqual(result["requests_sent"], 5)
        self.assertEqual(result["requests_received"], 5)
        self.assertEqual(result["requests_delivered"], 5)
        self.assertEqual(result["requests_processed"], 5)
        self.assertEqual(result["acks_received"], 5)
        self.assertEqual(result["failed"], 0)
        self.assertEqual(result["dropped"], 0)
        self.assertEqual(result["events_processed"], 25)

    def test_completed_response_times_are_non_negative(self):
        result = run_coroutine({"num_requests": 10})
        self.assertGreaterEqual(result["mean_latency"], 0.0)
        self.assertGreaterEqual(result["median_latency"], 0.0)
        self.assertGreaterEqual(result["p95_latency"], 0.0)

    def test_event_trace_causal_ordering_and_unique_request_lifecycle(self):
        # Verify strict non-decreasing timestamps even when simulation horizon exceeds 1.024s.
        result = run_coroutine({"num_requests": 100})
        trace = result["event_trace"]
        self.assertEqual(len(trace), 500)
        timestamps = [ts for ts, _, _ in trace]
        self.assertEqual(timestamps, sorted(timestamps))

        stages_by_request: dict[str, list[str]] = {}
        for _, stage, req_id in trace:
            stages_by_request.setdefault(req_id, []).append(stage)
        self.assertEqual(len(stages_by_request), 100)
        expected_stages = ["request_sent", "request", "deliver", "process_complete", "ack"]
        for req_id, stages in stages_by_request.items():
            self.assertEqual(stages, expected_stages, f"Invalid lifecycle for {req_id}")

    def test_truncated_end_time_records_failed_unacknowledged_requests(self):
        result = run_coroutine(
            {
                "num_requests": 10,
                "arrival_interval": 0.01,
                "processing_delay": 0.02,
                "network_delay": 0.001,
                "end_time": 0.03,
            }
        )
        self.assertLessEqual(result["simulation_time"], 0.03)
        self.assertLess(result["acks_received"], 10)
        self.assertEqual(result["failed"], 10 - result["acks_received"])
        self.assertGreater(result["failed"], 0)

    def test_workload_equivalence_with_synchronous_baseline(self):
        cfg = {
            "num_requests": 15,
            "arrival_interval": 0.01,
            "processing_delay": 0.02,
            "network_delay": 0.001,
            "run_id": "equiv-check",
        }
        sync_res = run_sync(cfg)
        async_res = run_async(cfg)
        comparable_keys = (
            "run_id",
            "num_requests",
            "arrival_interval",
            "processing_delay",
            "network_delay",
            "requests_sent",
            "requests_received",
            "requests_delivered",
            "requests_processed",
            "acks_received",
            "failed",
            "dropped",
            "events_processed",
            "max_queue_length",
            "event_trace",
        )
        for key in comparable_keys:
            self.assertEqual(async_res[key], sync_res[key], f"Mismatch on field '{key}'")
        for float_key in (
            "simulation_time",
            "modeled_latency",
            "mean_latency",
            "median_latency",
            "p95_latency",
            "mean_queue_wait",
            "throughput",
        ):
            self.assertAlmostEqual(async_res[float_key], sync_res[float_key], places=12)

    def test_deterministic_reproducibility(self):
        cfg = {"num_requests": 20, "run_id": "repro-run", "seed": 42}
        first = run_coroutine(cfg)
        second = run_coroutine(cfg)
        self.assertEqual(first["event_trace"], second["event_trace"])
        self.assertEqual(first["acks_received"], second["acks_received"])
        self.assertEqual(first["simulation_time"], second["simulation_time"])
        self.assertEqual(first["modeled_latency"], second["modeled_latency"])


if __name__ == "__main__":
    unittest.main()
