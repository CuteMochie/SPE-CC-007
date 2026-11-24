"""Synchronous request/ACK network workload for comparison with the async mode."""
from __future__ import annotations

from dataclasses import dataclass
from statistics import mean, median
from time import perf_counter, process_time
from typing import Any, Mapping, Optional

from bkitevsim.core import Event, BkSysLogicalProcess, BkSysLogicalProcessState, Simulation, SimulationOptions

SOURCE, SOCKET, APPLICATION = 1, 2, 3
REQUEST = "REQUEST"
DELIVER = "DELIVER"
PROCESS_COMPLETE = "PROCESS_COMPLETE"
ACK = "ACK"
ARRIVAL = "ARRIVAL"


@dataclass(frozen=True)
class SyncNetworkConfig:
    num_requests: int = 100
    arrival_interval: float = 0.01
    processing_delay: float = 0.02
    network_delay: float = 0.001
    end_time: Optional[float] = None
    run_id: str = "run-1"
    seed: Optional[int] = None
    bucket_width: float = 0.001

    def __post_init__(self):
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
    def from_value(cls, value):
        if value is None:
            return cls()
        if isinstance(value, cls):
            return value
        return cls(**dict(value))


class _State(BkSysLogicalProcessState):
    pass


class _Source(BkSysLogicalProcess):
    def __init__(self, lp_id, cfg, shared):
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared

    def initialize(self):
        for i in range(self.cfg.num_requests):
            request_id = f"{self.cfg.run_id}-{i + 1:06d}"
            arrival = i * self.cfg.arrival_interval
            self.send_event(Event(arrival, self.lp_id, self.lp_id, ARRIVAL, {"request_id": request_id, "arrival": arrival}))

    def handle_event(self, event):
        if event.event_type != ARRIVAL:
            raise RuntimeError(f"source received unexpected event {event.event_type}")
        request_id = event.payload["request_id"]
        self.shared["created"][request_id] = event.timestamp
        self.shared["sent"] += 1
        self.shared["trace"].append((event.timestamp, "request_sent", request_id))
        self.send_event(Event(event.timestamp, self.lp_id, SOCKET, REQUEST, {"request_id": request_id}))


class _Socket(BkSysLogicalProcess):
    def __init__(self, lp_id, cfg, shared):
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared

    def initialize(self):
        pass

    def handle_event(self, event):
        request_id = event.payload["request_id"]
        self.shared["trace"].append((event.timestamp, event.event_type.lower(), request_id))
        if event.event_type == REQUEST:
            self.shared["received"] += 1
            self.shared["delivered"] += 1
            self.send_event(Event(event.timestamp + self.cfg.network_delay, self.lp_id, APPLICATION, DELIVER, event.payload))
        elif event.event_type == ACK:
            self.shared["acks"] += 1
            self.shared["latencies"].append(event.timestamp - self.shared["created"][request_id])
        else:
            raise RuntimeError(f"socket received unexpected event {event.event_type}")


class _Application(BkSysLogicalProcess):
    def __init__(self, lp_id, cfg, shared):
        super().__init__(lp_id, _State())
        self.cfg, self.shared = cfg, shared
        self.available_at = 0.0
        self.completions = []

    def initialize(self):
        pass

    def handle_event(self, event):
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


def _percentile(values, percentile):
    if not values:
        return 0.0
    values = sorted(values)
    rank = max(1, int((percentile * len(values) + 99.999999) // 100))
    return values[min(rank - 1, len(values) - 1)]


def run_sync(config: Optional[Mapping[str, Any] | SyncNetworkConfig] = None) -> dict[str, Any]:
    """Run the same FIFO request, processing and ACK lifecycle as the async scenario."""
    cfg = SyncNetworkConfig.from_value(config)
    horizon = cfg.end_time
    if horizon is None:
        horizon = max(0.0, (cfg.num_requests - 1) * cfg.arrival_interval + cfg.num_requests * cfg.processing_delay + 2 * cfg.network_delay)
    shared = {"created": {}, "trace": [], "latencies": [], "queue_waits": [],
              "sent": 0, "received": 0, "delivered": 0, "delivered_to_app": 0,
              "processed": 0, "acks": 0, "max_queue_length": 0}
    full_horizon = max(
        horizon,
        (cfg.num_requests - 1) * cfg.arrival_interval
        + cfg.num_requests * cfg.processing_delay
        + 2 * cfg.network_delay
    )

    bucket_width = max(
        cfg.bucket_width or 0.001,
        full_horizon * 2.0 / 1024
    )

    sim = Simulation(SimulationOptions(end_time=horizon, dispatcher="sequential", bucket_width=bucket_width),
                    models={"Source": _Source, "Socket": _Socket, "Application": _Application})

    for model, lp_id in (("Source", SOURCE), ("Socket", SOCKET), ("Application", APPLICATION)):
        sim.create_lp(lp_id, model, cfg=cfg, shared=shared)
    cpu_start, wall_start = process_time(), perf_counter()
    dispatcher = sim.run()
    wall_time, cpu_time = perf_counter() - wall_start, process_time() - cpu_start
    acks = shared["acks"]
    return {
        "mode": "synchronous", "run_id": cfg.run_id, "num_requests": cfg.num_requests,
        "arrival_interval": cfg.arrival_interval, "processing_delay": cfg.processing_delay,
        "network_delay": cfg.network_delay, "requests_sent": shared["sent"],
        "requests_received": shared["received"], "requests_delivered": shared["delivered"],
        "requests_processed": shared["processed"], "acks_received": acks,
        "failed": cfg.num_requests - acks, "dropped": max(0, shared["received"] - shared["delivered"]),
        "events_processed": dispatcher["events_processed"], "simulation_time": sim.dispatcher.current_time,
        "modeled_latency": mean(shared["latencies"]) if shared["latencies"] else 0.0,
        "wall_time": wall_time, "cpu_time": cpu_time,
        "mean_latency": mean(shared["latencies"]) if shared["latencies"] else 0.0,
        "median_latency": median(shared["latencies"]) if shared["latencies"] else 0.0,
        "p95_latency": _percentile(shared["latencies"], 95),
        "mean_queue_wait": mean(shared["queue_waits"]) if shared["queue_waits"] else 0.0,
        "max_queue_length": shared["max_queue_length"],
        "throughput": acks / sim.dispatcher.current_time if sim.dispatcher.current_time > 0 else 0.0,
        "event_trace": shared["trace"],
    }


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
    result = run_sync(SyncNetworkConfig(
        num_requests=args.num_requests, arrival_interval=args.arrival_interval,
        processing_delay=args.processing_delay, network_delay=args.network_delay,
        end_time=args.end_time, run_id=args.run_id))
    if not args.trace:
        result.pop("event_trace")
    print(json.dumps(result, indent=2))
