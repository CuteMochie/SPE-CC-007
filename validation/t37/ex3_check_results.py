
from pathlib import Path
from itertools import product
import pandas as pd
import numpy as np

ROOT_DIR = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = (
    ROOT_DIR / "benchmarks/results/EX3_raw_data"
)
RESULT_DIR = ROOT_DIR / "validation/t37"
df = pd.read_csv(RAW_DATA_DIR / "raw_main.csv")

TOL = 1e-7

print("=== EX3 MAIN EXPERIMENT DATA AUDIT ===")

keys = ["mode", "num_requests", "arrival_interval"]

expected = set(product(
    ["synchronous", "coroutine"],
    [50, 100, 250, 500],
    [0.01, 0.02, 0.04],
    range(1, 6),
))

actual = set(
    df[keys + ["repetition"]]
    .itertuples(index=False, name=None)
)

matrix_ok = (
    len(df) == 120
    and actual == expected
    and df["run_id"].is_unique
)

print("Total runs:", len(df))
print("Unique run IDs:", df["run_id"].nunique())
print("Configuration groups:", df.groupby(keys).ngroups)
print("Matrix check:", "PASS" if matrix_ok else "FAIL")

n = df["num_requests"]
a = df["arrival_interval"]
s = df["processing_delay"]
d = df["network_delay"]

gap = np.maximum(s - a, 0)

df["expected_simulation_time"] = (
    (n - 1) * np.maximum(a, s) + s + 2 * d
)

df["expected_mean_queue_wait"] = (
    (n - 1) * gap / 2
)

df["expected_mean_latency"] = (
    s + 2 * d + df["expected_mean_queue_wait"]
)

df["expected_p95_latency"] = (
    s + 2 * d + (np.ceil(0.95 * n) - 1) * gap
)

df["expected_throughput"] = (
    n / df["expected_simulation_time"]
)

counters = [
    "requests_sent",
    "requests_received",
    "requests_delivered",
    "requests_processed",
    "acks_received",
]

df["count_error"] = (
    df[counters].ne(n, axis=0).any(axis=1)
)

df["event_count_error"] = (
    df["events_processed"] != 5 * n
)

metric_pairs = {
    "simulation_time": "expected_simulation_time",
    "modeled_latency": "expected_mean_latency",
    "mean_latency": "expected_mean_latency",
    "median_latency": "expected_mean_latency",
    "p95_latency": "expected_p95_latency",
    "mean_queue_wait": "expected_mean_queue_wait",
    "throughput": "expected_throughput",
}

error_columns = [
    "count_error",
    "event_count_error",
]

for measured, expected_col in metric_pairs.items():
    difference = (
        df[measured] - df[expected_col]
    ).abs()

    error_col = measured + "_error"

    df[error_col] = (
        ~np.isfinite(df[measured])
        | (difference > TOL)
    )

    error_columns.append(error_col)

    print(
        f"{measured}: "
        f"{df[error_col].sum()} errors"
    )

df["configuration_error"] = (
    ~np.isclose(s, 0.02)
    | ~np.isclose(d, 0.001)
    | df["end_time"].notna()
    | (df["seed"] != df["repetition"])
)

df["p95_clock_error"] = (
    df["p95_latency"]
    > df["simulation_time"] + TOL
)

df["queue_error"] = (
    (df["max_queue_length"] < 0)
    | (df["max_queue_length"] >= n)
    | (
        (a >= s)
        & (df["max_queue_length"] != 0)
    )
)

host_metrics = [
    "wall_time",
    "cpu_time",
    "peak_memory_bytes",
]

df["host_metric_error"] = (
    (~np.isfinite(df[host_metrics])).any(axis=1)
    | (df[host_metrics] < 0).any(axis=1)
    | (df["wall_time"] <= 0)
)

df["status_error"] = (
    (df["failed"] != 0)
    | (df["dropped"] != 0)
    | (df["adapter_type"] != "real")
    | (
        df["is_valid"].astype(str).str.lower()
        != "true"
    )
)

error_columns += [
    "configuration_error",
    "p95_clock_error",
    "queue_error",
    "host_metric_error",
    "status_error",
]

modeled_metrics = list(metric_pairs) + [
    "max_queue_length"
]

spread = df.groupby(
    ["num_requests", "arrival_interval"]
)[modeled_metrics].agg(
    lambda values: values.max() - values.min()
)

equivalence_ok = bool(
    (spread <= TOL).all().all()
)

print(
    "Behavioral equivalence:",
    "PASS" if equivalence_ok else "FAIL"
)

df["audit_issue"] = df[error_columns].any(axis=1)
issues = df[df["audit_issue"]]

print("\n=== AUDIT SUMMARY ===")

for column in error_columns:
    print(f"{column}: {df[column].sum()}")

print("Total flagged runs:", len(issues))
print("Zero CPU-time runs:", (df["cpu_time"] == 0).sum())
print("Total acknowledged:", df["acks_received"].sum())

passed = matrix_ok and equivalence_ok and issues.empty

print("Overall CSV audit:", "PASS" if passed else "FAIL")

df.to_csv(
    RESULT_DIR / "audited_results.csv",
    index=False,
)

issues.to_csv(
    RESULT_DIR / "flagged_runs.csv",
    index=False,
)

spread.to_csv(
    RESULT_DIR / "behavioral_equivalence.csv"
)

print("\nAudit files saved.")