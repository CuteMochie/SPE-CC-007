
import csv
import math
from collections import defaultdict
from itertools import product
from pathlib import Path

from scenarios.synchronous_network_experiment import run_sync
from scenarios.async_network_experiment import run_coroutine

ROOT_DIR = Path(__file__).resolve().parents[2]

RESULT_DIR = ROOT_DIR / "validation/t37"
TOL = 1e-7

MODES = {
    "synchronous": run_sync,
    "coroutine": run_coroutine,
}

LIFECYCLE = [
    "request_sent",
    "request",
    "deliver",
    "process_complete",
    "ack",
]

rows = []

print("=== EX3 MAIN TRACE AUDIT ===")

for n, a, mode in product(
    [50, 100, 250, 500],
    [0.01, 0.02, 0.04],
    MODES,
):
    config = {
        "num_requests": n,
        "arrival_interval": a,
        "processing_delay": 0.02,
        "network_delay": 0.001,
        "seed": 1,
    }

    result = MODES[mode](config)
    trace = result["event_trace"]

    violations = sum(
        current[0] < previous[0] - TOL
        for previous, current in zip(trace, trace[1:])
    )

    requests = defaultdict(list)

    for timestamp, event_type, request_id in trace:
        requests[request_id].append(
            (timestamp, event_type)
        )

    lifecycle_errors = 0

    for events in requests.values():
        event_types = [e[1] for e in events]

        if event_types != LIFECYCLE:
            lifecycle_errors += 1

    expected_time = (
        (n - 1) * max(a, 0.02) + 0.022
    )

    max_timestamp = max(
        (event[0] for event in trace),
        default=0.0,
    )

    clock_error = not math.isclose(
        result["simulation_time"],
        max_timestamp,
        rel_tol=0,
        abs_tol=TOL,
    )

    theory_error = not math.isclose(
        result["simulation_time"],
        expected_time,
        rel_tol=0,
        abs_tol=TOL,
    )

    passed = (
        violations == 0
        and lifecycle_errors == 0
        and len(requests) == n
        and len(trace) == 5 * n
        and result["acks_received"] == n
        and result["failed"] == 0
        and result["dropped"] == 0
        and not clock_error
        and not theory_error
    )

    row = {
        "mode": mode,
        "num_requests": n,
        "arrival_interval": a,
        "total_events": len(trace),
        "unique_requests": len(requests),
        "acks_received": result["acks_received"],
        "timestamp_violations": violations,
        "lifecycle_errors": lifecycle_errors,
        "simulation_time": result["simulation_time"],
        "expected_simulation_time": expected_time,
        "max_event_timestamp": max_timestamp,
        "clock_error": clock_error,
        "theory_error": theory_error,
        "status": "PASS" if passed else "FAIL",
    }

    rows.append(row)

    print(
        f"{mode:12s} | N={n:3d} | "
        f"A={a:.2f} | "
        f"events={len(trace):4d} | "
        f"violations={violations} | "
        f"{row['status']}"
    )

with open(
    RESULT_DIR / "main_trace_audit.csv",
    "w",
    newline="",
    encoding="utf-8",
) as f:
    writer = csv.DictWriter(
        f,
        fieldnames=list(rows[0].keys()),
    )
    writer.writeheader()
    writer.writerows(rows)

print("\n=== TRACE AUDIT SUMMARY ===")

print("Total configurations:", len(rows))

print(
    "Total events checked:",
    sum(r["total_events"] for r in rows)
)

print(
    "Total timestamp violations:",
    sum(r["timestamp_violations"] for r in rows)
)

print(
    "Total lifecycle errors:",
    sum(r["lifecycle_errors"] for r in rows)
)

print(
    "Passed configurations:",
    sum(r["status"] == "PASS" for r in rows)
)

print(
    "Failed configurations:",
    sum(r["status"] == "FAIL" for r in rows)
)