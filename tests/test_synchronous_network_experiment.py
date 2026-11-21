"""Verification tests for the synchronous network baseline."""
import unittest

from scenarios.synchronous_network_experiment import (
    SyncNetworkConfig,
    run_sync,
)


class SyncNetworkExperimentTests(unittest.TestCase):
    def test_config_rejects_negative_request_count(self):
        with self.assertRaises(ValueError):
            SyncNetworkConfig(num_requests=-1)

    def test_config_rejects_negative_delay(self):
        with self.assertRaises(ValueError):
            SyncNetworkConfig(processing_delay=-0.1)

    def test_zero_request_run_completes(self):
        result = run_sync({"num_requests": 0})
        self.assertEqual(result["requests_sent"], 0)
        self.assertEqual(result["requests_received"], 0)
        self.assertEqual(result["requests_processed"], 0)
        self.assertEqual(result["acks_received"], 0)

    def test_small_workload_is_fully_acknowledged(self):
        result = run_sync(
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

    def test_completed_response_times_are_non_negative(self):
        result = run_sync({"num_requests": 10})
        self.assertGreaterEqual(result["mean_latency"], 0.0)
        self.assertGreaterEqual(result["median_latency"], 0.0)
        self.assertGreaterEqual(result["p95_latency"], 0.0)


if __name__ == "__main__":
    unittest.main()
