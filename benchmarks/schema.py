"""Common experiment config, result schema, and raw CSV column definitions."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Optional

RAW_CSV_COLUMNS: list[str] = [
    # Metadata & Factors
    "run_id",
    "mode",
    "adapter_type",
    "repetition",
    "seed",
    "num_requests",
    "arrival_interval",
    "processing_delay",
    "network_delay",
    "end_time",
    "bucket_width",
    # Counters
    "requests_sent",
    "requests_received",
    "requests_delivered",
    "requests_processed",
    "acks_received",
    "failed",
    "dropped",
    "events_processed",
    # Simulation-time metrics (clearly separated from host wall_time)
    "simulation_time",
    "modeled_latency",
    "mean_latency",
    "median_latency",
    "p95_latency",
    "mean_queue_wait",
    "max_queue_length",
    "throughput",
    # Host runtime & resource measurements
    "wall_time",
    "cpu_time",
    "peak_memory_bytes",
    # Verification flags
    "is_valid",
    "validation_errors",
]


@dataclass(frozen=True)
class ExperimentConfig:
    num_requests: int = 100
    arrival_interval: float = 0.01
    processing_delay: float = 0.02
    network_delay: float = 0.001
    end_time: Optional[float] = None
    run_id: str = "run-1"
    seed: Optional[int] = None
    bucket_width: float = 0.001

    def to_scenario_dict(self) -> dict[str, Any]:
        return asdict(self)