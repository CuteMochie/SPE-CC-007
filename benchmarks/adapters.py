"""Scenario adapters connecting benchmark runner to sync and coroutine implementations."""
from __future__ import annotations

from typing import Any, Callable, Mapping

from scenarios.synchronous_network_experiment import run_sync


def _run_coroutine_stub(config: Mapping[str, Any]) -> dict[str, Any]:
    """Temporary stub adapter until scenarios/async_network_experiment.py is available."""
    n = int(config.get("num_requests", 100))
    arrival = float(config.get("arrival_interval", 0.01))
    proc = float(config.get("processing_delay", 0.02))
    net = float(config.get("network_delay", 0.001))
    sim_time = max(0.0, (n - 1) * arrival + proc + 2 * net) if n > 0 else 0.0
    latency = proc + 2 * net if n > 0 else 0.0
    return {
        "mode": "coroutine",
        "run_id": config.get("run_id", "stub-run"),
        "num_requests": n,
        "arrival_interval": arrival,
        "processing_delay": proc,
        "network_delay": net,
        "requests_sent": n,
        "requests_received": n,
        "requests_delivered": n,
        "requests_processed": n,
        "acks_received": n,
        "failed": 0,
        "dropped": 0,
        "events_processed": n * 4,
        "simulation_time": sim_time,
        "modeled_latency": latency,
        "mean_latency": latency,
        "median_latency": latency,
        "p95_latency": latency,
        "mean_queue_wait": 0.0,
        "max_queue_length": 0,
        "throughput": (n / sim_time) if sim_time > 0 else 0.0,
    }


def get_adapter(mode: str, allow_stub: bool = True) -> tuple[Callable[[Mapping[str, Any]], dict[str, Any]], str]:
    """Return (runner_fn, adapter_type) for 'synchronous' or 'coroutine'/'asynchronous'."""
    if mode == "synchronous":
        return run_sync, "real"
    if mode in ("coroutine", "asynchronous"):
        try:
            from scenarios.async_network_experiment import run_coroutine  # type: ignore
            return run_coroutine, "real"
        except ImportError:
            if allow_stub:
                return _run_coroutine_stub, "stub"
            raise RuntimeError("scenarios.async_network_experiment.run_coroutine not found")
    raise ValueError(f"Unsupported mode: {mode}")