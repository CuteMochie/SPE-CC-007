"""Compare full-drain deterministic network runs and summarize host overhead."""
import argparse
import csv
from collections import defaultdict
from decimal import Decimal
from math import isclose
from pathlib import Path
from statistics import mean, stdev


def reference(n, interval, processing, link):
    """Use exact decimal input to avoid rounding artifacts at simultaneous events."""
    if n <= 0:
        raise ValueError("Reference requires positive request count")
    interval, processing, link = map(Decimal, (interval, processing, link))
    finish = Decimal(0)
    waits, latencies = [], []
    for i in range(n):
        arrival = i * interval
        delivery = arrival + link
        start = max(delivery, finish)
        finish = start + processing
        waits.append(start - delivery)
        latencies.append(finish + link - arrival)
    final_ack = finish + link
    if final_ack <= 0:
        raise ValueError("Positive modeled duration required")
    return {
        "simulation_time": float(final_ack),
        "mean_latency": float(mean(latencies)),
        "mean_queue_wait": float(mean(waits)),
        "throughput": float(n / final_ack),
    }


def write_rows(path, rows):
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def compare(sources, out):
    comparisons = []
    host = defaultdict(list)
    coverage = defaultdict(lambda: [0, 0, 0])
    for source in sources:
        with source.open(newline="", encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream):
                mode = row["mode"]
                counts = coverage[str(source), mode]
                if row["adapter_type"] != "real" or row["end_time"].strip():
                    raise ValueError(f"Expected real adapter and full drain: {source}, {row['run_id']}")
                n = int(row["num_requests"])
                params = {key: row[key] for key in (
                    "num_requests", "arrival_interval", "processing_delay",
                    "network_delay", "bucket_width",
                )}
                expected = reference(n, row["arrival_interval"],
                                     row["processing_delay"], row["network_delay"])
                differences = []
                for metric, value in expected.items():
                    observed = float(row[metric])
                    error = abs(observed - value)
                    matches = isclose(observed, value, rel_tol=1e-9, abs_tol=1e-10)
                    differences.append(dict(
                        source=str(source), run_id=row["run_id"], mode=mode, **params,
                        metric=metric, expected=value, measured=observed,
                        absolute_error=error,
                        relative_error=error / abs(value) if value else "",
                        numerical_match=matches,
                    ))
                complete = all(int(row[key]) == n for key in (
                    "requests_sent", "requests_received", "requests_delivered",
                    "requests_processed", "acks_received",
                )) and int(row["failed"]) == int(row["dropped"]) == 0
                eligible = complete and all(d["numerical_match"] for d in differences)
                counts[0] += 1
                counts[1] += eligible
                counts[2] += not complete
                for d in differences:
                    comparisons.append(dict(**d, completed_all_requests=complete))
                if eligible:
                    for metric in ("wall_time", "cpu_time", "peak_memory_bytes"):
                        host[str(source), mode, tuple(params.items()), metric].append(float(row[metric]))
    summaries = []
    for (source, mode, params, metric), values in host.items():
        summaries.append(dict(source=source, mode=mode, **dict(params), metric=metric,
                              repetitions=len(values), mean=mean(values),
                              sample_sd=stdev(values) if len(values) > 1 else "",
                              minimum=min(values), maximum=max(values)))
    out.mkdir(parents=True, exist_ok=True)
    write_rows(out / "theory-vs-simulation.csv", comparisons)
    write_rows(out / "host-overhead.csv", summaries)
    write_rows(out / "coverage.csv", [
        dict(source=source, mode=mode, runs=total, reference_matches=matches,
             incomplete_runs=incomplete)
        for (source, mode), (total, matches, incomplete) in coverage.items()
    ])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sources", nargs="+", type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    compare(args.sources, args.output_dir)
