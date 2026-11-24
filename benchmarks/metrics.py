"""Host resource measurement utilities and benchmark consistency checks."""
from __future__ import annotations

import gc
import tracemalloc
from time import perf_counter, process_time
from typing import Any, Callable, Mapping

from benchmarks.schema import ExperimentConfig


def measure_execution(
    fn: Callable[[Mapping[str, Any]], dict[str, Any]],
    config: ExperimentConfig,
) -> dict[str, Any]:
    """Run a scenario function and capture wall_time, cpu_time, and peak_memory_bytes."""
    gc.collect()
    tracemalloc.start()
    cpu_start = process_time()
    wall_start = perf_counter()
    try:
        result = fn(config.to_scenario_dict())
    finally:
        wall_time = perf_counter() - wall_start
        cpu_time = process_time() - cpu_start
        _, peak_memory_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

    merged = dict(result)
    merged["wall_time"] = wall_time
    merged["cpu_time"] = cpu_time
    merged["peak_memory_bytes"] = peak_memory_bytes
    return merged


def validate_result(result: Mapping[str, Any], config: ExperimentConfig) -> tuple[bool, list[str]]:
    """Flag mismatched counts, missing ACKs, invalid timings, or incomplete runs."""
    errors: list[str] = []
    n = config.num_requests

    for counter in ("requests_sent", "requests_received", "requests_delivered", "requests_processed", "acks_received"):
        val = result.get(counter)
        if val is None or val != n:
            errors.append(f"{counter}={val} != expected {n}")

    if result.get("failed", 0) != 0:
        errors.append(f"failed={result.get('failed')} != 0")
    if result.get("dropped", 0) != 0:
        errors.append(f"dropped={result.get('dropped')} != 0")

    for timing in ("simulation_time", "modeled_latency", "wall_time", "cpu_time", "peak_memory_bytes"):
        val = result.get(timing)
        if val is None or val < 0:
            errors.append(f"invalid {timing}={val}")

    if n > 0 and (result.get("simulation_time") or 0.0) <= 0.0:
        errors.append("simulation_time <= 0 for non-empty workload")

    return (len(errors) == 0), errors