"""Asynchronous coroutine request/ACK network workload for comparison with the sync mode."""
from __future__ import annotations

from dataclasses import dataclass
from statistics import mean, median
from time import perf_counter, process_time
from typing import Any, Mapping, Optional

from bkitevsim.core import (
    BkSysCoLogicalProcess,
    BkSysLogicalProcessState,
    Event,
    Simulation,
    SimulationOptions,
)

SOURCE, SOCKET, APPLICATION = 1, 2, 3
REQUEST = "REQUEST"
DELIVER = "DELIVER"
PROCESS_COMPLETE = "PROCESS_COMPLETE"
ACK = "ACK"
ARRIVAL = "ARRIVAL"
_LADDER_NUM_BUCKETS = 1024


@dataclass(frozen=True)
class AsyncNetworkConfig:
    num_requests: int = 100
    arrival_interval: float = 0.01
    processing_delay: float = 0.02
    network_delay: float = 0.001
    end_time: Optional[float] = None
    run_id: str = "run-1"
    seed: Optional[int] = None
    bucket_width: float = 0.001

    def __post_init__(self) -> None:
        if self.num_requests < 0:
            raise ValueError("num_requests must be non-negative")
        for key in ("arrival_interval", "processing_delay", "network_delay", "bucket_width"):
            if getattr(self, key) < 0:
                raise ValueError(f"{key} must be non-negative")
        if self.end_time is not None and self.end_time < 0:
            raise ValueError("end_time must be non-negative")
        if not self.run_id:
            raise ValueError("run_id must be non-empty")

    @classmethod
    def from_value(cls, value: Any) -> AsyncNetworkConfig:
        if value is None:
            return cls()
        if isinstance(value, cls):
            return value
        if hasattr(value, "__dataclass_fields__"):
            return cls(**{k: getattr(value, k) for k in cls.__dataclass_fields__ if hasattr(value, k)})
        return cls(**dict(value))


class _State(BkSysLogicalProcessState):
    pass


class _CoSource(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int, cfg: AsyncNetworkConfig, shared: dict[str, Any]) -> None:
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared

    def handle_event(self, event: Event) -> None:
        if event.event_type != ARRIVAL:
            raise RuntimeError(f"source received unexpected event {event.event_type}")
        request_id = event.payload["request_id"]
        self.shared["created"][request_id] = event.timestamp
        self.shared["sent"] += 1
        self.shared["trace"].append((event.timestamp, "request_sent", request_id))
        self.send_event(Event(event.timestamp, self.lp_id, SOCKET, REQUEST, {"request_id": request_id}))

    async def coroutine_run(self) -> None:
        if self.cfg.num_requests == 0:
            return
        for i in range(self.cfg.num_requests):
            request_id = f"{self.cfg.run_id}-{i + 1:06d}"
            arrival = i * self.cfg.arrival_interval
            self.send_event(
                Event(arrival, self.lp_id, self.lp_id, ARRIVAL, {"request_id": request_id, "arrival": arrival})
            )
        # Suspend on ARRIVAL events via BkSysFuture until all expected arrivals are dispatched.
        while self.shared["sent"] < self.cfg.num_requests:
            await self.wait_for(ARRIVAL)


class _CoSocket(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int, cfg: AsyncNetworkConfig, shared: dict[str, Any]) -> None:
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared

    def handle_event(self, event: Event) -> None:
        request_id = event.payload["request_id"]
        self.shared["trace"].append((event.timestamp, event.event_type.lower(), request_id))
        if event.event_type == REQUEST:
            self.shared["received"] += 1
            self.shared["delivered"] += 1
            self.send_event(
                Event(event.timestamp + self.cfg.network_delay, self.lp_id, APPLICATION, DELIVER, event.payload)
            )
        elif event.event_type == ACK:
            self.shared["acks"] += 1
            self.shared["latencies"].append(event.timestamp - self.shared["created"][request_id])
        else:
            raise RuntimeError(f"socket received unexpected event {event.event_type}")

    async def coroutine_run(self) -> None:
        # FIX(D2-04): Terminate as soon as all expected ACKs arrive rather than spinning to end_time.
        while self.shared["acks"] < self.cfg.num_requests:
            await self.wait_for(ACK)
        if self._event_loop:
            self._event_loop.stop()


class _CoApplication(BkSysCoLogicalProcess):
    def __init__(self, lp_id: int, cfg: AsyncNetworkConfig, shared: dict[str, Any]) -> None:
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared
        self.available_at = 0.0
        self.completions: list[float] = []

    def handle_event(self, event: Event) -> None:
        request_id = event.payload["request_id"]
        self.shared["trace"].append((event.timestamp, event.event_type.lower(), request_id))
        if event.event_type == DELIVER:
            self.shared["delivered_to_app"] += 1
            self.completions = [t for t in self.completions if t > event.timestamp]
            waiting = max(0, len(self.completions) - int(self.available_at > event.timestamp))
            self.shared["max_queue_length"] = max(self.shared["max_queue_length"], waiting)
            start = max(event.timestamp, self.available_at)
            self.shared["queue_waits"].append(start - event.timestamp)
            self.available_at = start + self.cfg.processing_delay
            self.send_event(Event(self.available_at, self.lp_id, self.lp_id, PROCESS_COMPLETE, event.payload))
            self.completions.append(self.available_at)
        elif event.event_type == PROCESS_COMPLETE:
            self.shared["processed"] += 1
            self.send_event(Event(event.timestamp + self.cfg.network_delay, self.lp_id, SOCKET, ACK, event.payload))
        else:
            raise RuntimeError(f"application received unexpected event {event.event_type}")

    async def coroutine_run(self) -> None:
        while self.shared["processed"] < self.cfg.num_requests:
            await self.wait_for(PROCESS_COMPLETE)


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    sorted_vals = sorted(values)
    rank = max(1, int((percentile * len(sorted_vals) + 99.999999) // 100))
    return sorted_vals[min(rank - 1, len(sorted_vals) - 1)]


def _effective_bucket_width(requested_width: float, horizon: float) -> float:
    # NOTE(DEV02): LadderQueue indexes buckets by int(timestamp / bucket_width) % 1024.
    # Scaling bucket_width when horizon >= 1024 * requested_width prevents circular modulo
    # wrap-around while bisect.insort inside each bucket preserves strict timestamp order.
    base_width = requested_width if requested_width > 0 else 0.001
    if horizon <= 0:
        return base_width
    min_non_wrapping_width = (horizon * 2.0) / _LADDER_NUM_BUCKETS
    return max(base_width, min_non_wrapping_width)


def run_coroutine(config: Optional[Mapping[str, Any] | AsyncNetworkConfig] = None) -> dict[str, Any]:
    """Run the coroutine-based FIFO request, processing and ACK lifecycle matching run_sync."""
    cfg = AsyncNetworkConfig.from_value(config)
    horizon = cfg.end_time
    if horizon is None:
        horizon = max(
            0.0,
            (cfg.num_requests - 1) * cfg.arrival_interval
            + cfg.num_requests * cfg.processing_delay
            + 2 * cfg.network_delay,
        )
    bucket_width = _effective_bucket_width(cfg.bucket_width, horizon)
    shared: dict[str, Any] = {
        "created": {},
        "trace": [],
        "latencies": [],
        "queue_waits": [],
        "sent": 0,
        "received": 0,
        "delivered": 0,
        "delivered_to_app": 0,
        "processed": 0,
        "acks": 0,
        "max_queue_length": 0,
    }
    sim = Simulation(
        SimulationOptions(end_time=horizon, dispatcher="sequential", bucket_width=bucket_width),
        models={"Source": _CoSource, "Socket": _CoSocket, "Application": _CoApplication},
    )
    for model, lp_id in (("Source", SOURCE), ("Socket", SOCKET), ("Application", APPLICATION)):
        sim.create_lp(lp_id, model, cfg=cfg, shared=shared)
    cpu_start, wall_start = process_time(), perf_counter()
    dispatcher = sim.run()
    wall_time, cpu_time = perf_counter() - wall_start, process_time() - cpu_start
    acks = shared["acks"]
    sim_time = sim.dispatcher.current_time
    return {
        "mode": "coroutine",
        "run_id": cfg.run_id,
        "num_requests": cfg.num_requests,
        "arrival_interval": cfg.arrival_interval,
        "processing_delay": cfg.processing_delay,
        "network_delay": cfg.network_delay,
        "requests_sent": shared["sent"],
        "requests_received": shared["received"],
        "requests_delivered": shared["delivered"],
        "requests_processed": shared["processed"],
        "acks_received": acks,
        "failed": cfg.num_requests - acks,
        "dropped": max(0, shared["received"] - shared["delivered"]),
        "events_processed": dispatcher["events_processed"],
        "simulation_time": sim_time,
        "modeled_latency": mean(shared["latencies"]) if shared["latencies"] else 0.0,
        "wall_time": wall_time,
        "cpu_time": cpu_time,
        "mean_latency": mean(shared["latencies"]) if shared["latencies"] else 0.0,
        "median_latency": median(shared["latencies"]) if shared["latencies"] else 0.0,
        "p95_latency": _percentile(shared["latencies"], 95),
        "mean_queue_wait": mean(shared["queue_waits"]) if shared["queue_waits"] else 0.0,
        "max_queue_length": shared["max_queue_length"],
        "throughput": acks / sim_time if sim_time > 0 else 0.0,
        "event_trace": shared["trace"],
    }


run_async = run_coroutine


if __name__ == "__main__":
    import argparse
    import json

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--num-requests", type=int, default=100)
    parser.add_argument("--arrival-interval", type=float, default=0.01)
    parser.add_argument("--processing-delay", type=float, default=0.02)
    parser.add_argument("--network-delay", type=float, default=0.001)
    parser.add_argument("--end-time", type=float)
    parser.add_argument("--run-id", default="run-1")
    parser.add_argument("--trace", action="store_true", help="include the per-event trace in JSON output")
    args = parser.parse_args()
    result = run_coroutine(
        AsyncNetworkConfig(
            num_requests=args.num_requests,
            arrival_interval=args.arrival_interval,
            processing_delay=args.processing_delay,
            network_delay=args.network_delay,
            end_time=args.end_time,
            run_id=args.run_id,
        )
    )
    if not args.trace:
        result.pop("event_trace")
    print(json.dumps(result, indent=2))
