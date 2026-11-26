
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT_DIR = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = (
    ROOT_DIR / "benchmarks/results/EX3_raw_data"
)
AUDIT_DIR = ROOT_DIR / "validation/t37"
OUTPUT_DIR = (
    ROOT_DIR / "benchmarks/results/EX3_performance_results"
)
CHART_DIR = (
    ROOT_DIR / "benchmarks/results/analysis/EX3_charts"
)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
CHART_DIR.mkdir(parents=True, exist_ok=True)

df = pd.read_csv(RAW_DATA_DIR / "raw_main.csv")
audit = pd.read_csv(AUDIT_DIR / "audited_results.csv")

TOL = 1e-7
T_CRITICAL = 2.776445105  # 95% CI, df=4, R=5

print("=== EX3 EXTENDED PERFORMANCE ANALYSIS ===")


df = pd.read_csv(RAW_DATA_DIR / "raw_main.csv")
audit = pd.read_csv(AUDIT_DIR / "audited_results.csv")

if len(df) != 120:
    raise ValueError("Expected exactly 120 main runs.")

if not df["run_id"].is_unique:
    raise ValueError("Duplicate run IDs detected.")

if not df["is_valid"].astype(str).str.lower().eq("true").all():
    raise ValueError("Invalid benchmark runs detected.")

if not df["adapter_type"].eq("real").all():
    raise ValueError("Non-real adapters detected.")

if not audit["audit_issue"].astype(str).str.lower().eq("false").all():
    raise ValueError("Unresolved audit issues detected.")

pd.testing.assert_frame_equal(
    df.sort_values("run_id").reset_index(drop=True),
    audit[df.columns].sort_values("run_id").reset_index(drop=True),
    check_dtype=False,
    rtol=1e-9,
    atol=1e-12,
)

KEYS = [
    "mode",
    "num_requests",
    "arrival_interval",
]

counts = df.groupby(KEYS).size()

if len(counts) != 24 or not counts.eq(5).all():
    raise ValueError("Unexpected experiment matrix.")

print("Input validation: PASS")
print("Total runs:", len(df))
print("Configuration groups:", len(counts))


df["arrival_rate"] = 1 / df["arrival_interval"]
df["service_rate"] = 1 / df["processing_delay"]

df["offered_load"] = (
    df["arrival_rate"] / df["service_rate"]
)

df["workload_regime"] = df["arrival_interval"].map({
    0.04: "Light",
    0.02: "Saturated",
    0.01: "Overloaded",
})

df["wall_time_ms"] = df["wall_time"] * 1000
df["cpu_time_ms"] = df["cpu_time"] * 1000

df["peak_memory_kib"] = (
    df["peak_memory_bytes"] / 1024
)

df["wall_time_per_event_us"] = (
    df["wall_time"] * 1_000_000
    / df["events_processed"]
)

df["host_event_rate"] = (
    df["events_processed"] / df["wall_time"]
)

df["expected_simulation_time"] = (
    (df["num_requests"] - 1)
    * np.maximum(
        df["arrival_interval"],
        df["processing_delay"],
    )
    + df["processing_delay"]
    + 2 * df["network_delay"]
)

df["expected_mean_queue_wait"] = (
    (df["num_requests"] - 1)
    * np.maximum(
        df["processing_delay"] - df["arrival_interval"],
        0,
    )
    / 2
)

df["expected_mean_latency"] = (
    df["expected_mean_queue_wait"]
    + df["processing_delay"]
    + 2 * df["network_delay"]
)

df["expected_throughput"] = (
    df["num_requests"]
    / df["expected_simulation_time"]
)

df["simulation_time_abs_error"] = (
    df["simulation_time"]
    - df["expected_simulation_time"]
).abs()

df["latency_abs_error"] = (
    df["mean_latency"]
    - df["expected_mean_latency"]
).abs()

df["throughput_abs_error"] = (
    df["throughput"]
    - df["expected_throughput"]
).abs()

df.to_csv(
    OUTPUT_DIR / "extended_raw_metrics.csv",
    index=False,
)


METRICS = [
    "simulation_time",
    "mean_latency",
    "p95_latency",
    "mean_queue_wait",
    "max_queue_length",
    "throughput",
    "wall_time_ms",
    "cpu_time_ms",
    "peak_memory_kib",
    "wall_time_per_event_us",
    "host_event_rate",
]

summary = (
    df.groupby(KEYS)[METRICS]
    .agg(["mean", "std", "count"])
)

summary.columns = [
    f"{metric}_{stat}"
    for metric, stat in summary.columns
]

summary = summary.reset_index()

for metric in METRICS:
    summary[f"{metric}_ci95"] = (
        T_CRITICAL
        * summary[f"{metric}_std"]
        / np.sqrt(summary[f"{metric}_count"])
    )

summary["workload_regime"] = (
    summary["arrival_interval"].map({
        0.04: "Light",
        0.02: "Saturated",
        0.01: "Overloaded",
    })
)

summary.to_csv(
    OUTPUT_DIR / "extended_summary.csv",
    index=False,
)

print("Extended summary rows:", len(summary))


pair_keys = ["num_requests", "arrival_interval"]

sync = summary[
    summary["mode"] == "synchronous"
].set_index(pair_keys)

coro = summary[
    summary["mode"] == "coroutine"
].set_index(pair_keys)

overhead = pd.DataFrame(index=sync.index)

def safe_ratio(numerator, denominator):
    return numerator / denominator.replace(0, np.nan)

overhead["sync_wall_ms"] = sync["wall_time_ms_mean"]
overhead["coro_wall_ms"] = coro["wall_time_ms_mean"]

overhead["wall_time_ratio"] = safe_ratio(
    overhead["coro_wall_ms"],
    overhead["sync_wall_ms"],
)

overhead["wall_time_overhead_ms"] = (
    overhead["coro_wall_ms"]
    - overhead["sync_wall_ms"]
)

overhead["wall_time_overhead_pct"] = (
    overhead["wall_time_ratio"] - 1
) * 100

overhead["sync_cpu_ms"] = sync["cpu_time_ms_mean"]
overhead["coro_cpu_ms"] = coro["cpu_time_ms_mean"]

overhead["cpu_time_ratio"] = safe_ratio(
    overhead["coro_cpu_ms"],
    overhead["sync_cpu_ms"],
)

overhead["sync_memory_kib"] = (
    sync["peak_memory_kib_mean"]
)

overhead["coro_memory_kib"] = (
    coro["peak_memory_kib_mean"]
)

overhead["memory_overhead_kib"] = (
    overhead["coro_memory_kib"]
    - overhead["sync_memory_kib"]
)

overhead["memory_overhead_pct"] = (
    safe_ratio(
        overhead["coro_memory_kib"],
        overhead["sync_memory_kib"],
    ) - 1
) * 100

overhead["latency_difference_s"] = (
    coro["mean_latency_mean"]
    - sync["mean_latency_mean"]
)

overhead["throughput_difference"] = (
    coro["throughput_mean"]
    - sync["throughput_mean"]
)

overhead = overhead.reset_index()

overhead.to_csv(
    OUTPUT_DIR / "coroutine_overhead.csv",
    index=False,
)

print("Overhead comparison rows:", len(overhead))


scalability_rows = []

for (mode, interval), group in summary.groupby([
    "mode",
    "arrival_interval",
]):
    group = group.sort_values("num_requests")

    small = group.iloc[0]
    large = group.iloc[-1]

    workload_growth = (
        large["num_requests"]
        / small["num_requests"]
    )

    wall_growth = (
        large["wall_time_ms_mean"]
        / small["wall_time_ms_mean"]
    )

    memory_growth = (
        large["peak_memory_kib_mean"]
        / small["peak_memory_kib_mean"]
    )

    scalability_rows.append({
        "mode": mode,
        "arrival_interval": interval,
        "workload_growth": workload_growth,
        "wall_time_growth": wall_growth,
        "memory_growth": memory_growth,
        "wall_scaling_exponent": (
            np.log(wall_growth)
            / np.log(workload_growth)
        ),
    })

scalability = pd.DataFrame(scalability_rows)

scalability.to_csv(
    OUTPUT_DIR / "scalability_summary.csv",
    index=False,
)


REGIMES = [
    (0.04, "Light: offered load = 0.5"),
    (0.02, "Saturated: offered load = 1.0"),
    (0.01, "Overloaded: offered load = 2.0"),
]

STYLES = {
    "synchronous": {
        "color": "#2563eb",
        "marker": "o",
        "linestyle": "-",
    },
    "coroutine": {
        "color": "#ea580c",
        "marker": "x",
        "linestyle": "--",
    },
}

plt.rcParams.update({
    "font.size": 10,
    "axes.titlesize": 12,
    "axes.labelsize": 10,
    "figure.dpi": 150,
})

def save_figure(fig, filename):
    fig.savefig(
        CHART_DIR / filename,
        dpi=200,
        bbox_inches="tight",
        facecolor="white",
    )
    plt.close(fig)
    print("Saved:", filename)

MODELED_METRICS = {
    "simulation_time",
    "mean_latency",
    "p95_latency",
    "mean_queue_wait",
    "max_queue_length",
    "throughput",
}


def plot_by_regime(metric, ylabel, title, filename):

    is_modeled = metric in MODELED_METRICS

    fig, axes = plt.subplots(
        1, 3,
        figsize=(16, 5),
        sharey=True,
    )

    for ax, (interval, regime) in zip(axes, REGIMES):

        sync = summary[
            (summary["mode"] == "synchronous")
            & (summary["arrival_interval"] == interval)
        ].sort_values("num_requests")

        coro = summary[
            (summary["mode"] == "coroutine")
            & (summary["arrival_interval"] == interval)
        ].sort_values("num_requests")

        ax.errorbar(
            sync["num_requests"],
            sync[f"{metric}_mean"],
            yerr=sync[f"{metric}_std"],
            label="Synchronous",
            color="#2563eb",
            marker="o",
            markerfacecolor="none",
            markeredgewidth=1.5,
            markersize=9,
            linestyle="-",
            linewidth=3.0 if is_modeled else 1.8,
            capsize=3,
            zorder=3,
        )

        ax.errorbar(
            coro["num_requests"],
            coro[f"{metric}_mean"],
            yerr=coro[f"{metric}_std"],
            label="Coroutine",
            color="#ea580c",
            marker="x",
            markeredgewidth=1.5,
            markersize=6,
            linestyle="--",
            linewidth=1.5,
            capsize=3,
            zorder=4,
        )

        if is_modeled:

            for x, sync_y, coro_y in zip(
                sync["num_requests"],
                sync[f"{metric}_mean"],
                coro[f"{metric}_mean"],
            ):

                def format_value(value):

                    if abs(value) < 1e-7:
                        value = 0.0

                    if metric == "max_queue_length":
                        return f"{value:.0f}"

                    return f"{value:.3f}"

                equivalent = np.isclose(
                    sync_y,
                    coro_y,
                    atol=1e-7,
                    rtol=0,
                )

                if equivalent:
                    ax.annotate(
                        format_value(sync_y),
                        xy=(x, sync_y),
                        xytext=(0, 12),
                        textcoords="offset points",
                        ha="center",
                        fontsize=8,
                        color="#333333",
                        annotation_clip=False,
                    )

                else:
                    ax.annotate(
                        format_value(sync_y),
                        xy=(x, sync_y),
                        xytext=(0, 12),
                        textcoords="offset points",
                        ha="center",
                        fontsize=8,
                        color="#2563eb",
                        annotation_clip=False,
                    )

                    ax.annotate(
                        format_value(coro_y),
                        xy=(x, coro_y),
                        xytext=(0, -14),
                        textcoords="offset points",
                        ha="center",
                        fontsize=8,
                        color="#ea580c",
                        annotation_clip=False,
                    )

        ax.set_title(regime)
        ax.set_xlabel("Number of requests")
        ax.set_xticks([50, 100, 250, 500])
        ax.set_xlim(10, 550)
        ax.grid(alpha=0.25)

        if metric == "throughput":
            ax.axhline(
                50,
                color="gray",
                linestyle=":",
                linewidth=1.2,
                label="Service capacity",
            )

        ax.legend(
            fontsize=8,
            loc="best",
        )

    upper_limit = (
        summary[f"{metric}_mean"]
        + summary[f"{metric}_std"].fillna(0)
    ).max()

    if metric == "throughput":
        upper_limit = max(upper_limit, 50)

    upper_limit = (
        upper_limit if upper_limit > 0 else 1
    )

    if is_modeled:
        axes[0].set_ylim(
            -0.04 * upper_limit,
            1.20 * upper_limit,
        )

    else:

        axes[0].set_ylim(
            0,
            1.12 * upper_limit,
        )

    axes[0].set_ylabel(ylabel)

    fig.suptitle(
        title,
        fontsize=15,
    )

    if is_modeled:

        caption = (
            "Mean +/- sample SD; 5 repetitions per group. "
            "Overlapping lines indicate equivalent "
            "modeled performance."
        )

    else:

        caption = (
            "Mean +/- sample SD; "
            "5 repetitions per group."
        )

    fig.text(
        0.5,
        0.01,
        caption,
        ha="center",
        fontsize=9,
    )

    fig.tight_layout(
        rect=[0, 0.05, 1, 0.92]
    )

    save_figure(fig, filename)

plots = [
    (
        "simulation_time",
        "Simulation time (s)",
        "Simulation Completion Time",
        "01_simulation_time.png",
    ),
    (
        "mean_latency",
        "Mean latency (s)",
        "Modeled Mean Latency",
        "02_mean_latency.png",
    ),
    (
        "p95_latency",
        "P95 latency (s)",
        "Modeled P95 Latency",
        "03_p95_latency.png",
    ),
    (
        "mean_queue_wait",
        "Mean queue wait (s)",
        "Queue Waiting Time",
        "04_queue_wait.png",
    ),
    (
        "max_queue_length",
        "Recorded maximum queue length",
        "Maximum Queue Length",
        "05_queue_length.png",
    ),
    (
        "throughput",
        "Throughput (requests/s)",
        "Modeled Throughput",
        "06_throughput.png",
    ),
    (
        "wall_time_ms",
        "Wall time (ms)",
        "Host Wall Time",
        "07_wall_time.png",
    ),
    (
        "cpu_time_ms",
        "CPU time (ms)",
        "Host CPU Time",
        "08_cpu_time.png",
    ),
    (
        "peak_memory_kib",
        "Peak traced memory (KiB)",
        "Peak Python Traced Memory",
        "09_memory.png",
    ),
    (
        "wall_time_per_event_us",
        "Wall time per event (us)",
        "Average Execution Cost per Event",
        "10_cost_per_event.png",
    ),
]

for metric, ylabel, title, filename in plots:
    plot_by_regime(
        metric, ylabel, title, filename
    )

def plot_overhead(metric, ylabel, title, filename, baseline):
    fig, ax = plt.subplots(figsize=(8, 5))

    for interval, regime in REGIMES:
        subset = overhead[
            overhead["arrival_interval"] == interval
        ].sort_values("num_requests")

        ax.plot(
            subset["num_requests"],
            subset[metric],
            marker="o",
            linewidth=1.8,
            label=regime,
        )

    ax.axhline(
        baseline,
        color="gray",
        linestyle=":",
    )

    ax.set_title(title)
    ax.set_xlabel("Number of requests")
    ax.set_ylabel(ylabel)
    ax.set_xticks([50, 100, 250, 500])
    ax.grid(alpha=0.25)
    ax.legend(fontsize=9)

    fig.tight_layout()
    save_figure(fig, filename)

plot_overhead(
    "wall_time_ratio",
    "Coroutine / synchronous wall time",
    "Coroutine Runtime Ratio",
    "11_runtime_ratio.png",
    1,
)

plot_overhead(
    "memory_overhead_pct",
    "Relative memory overhead (%)",
    "Coroutine Memory Overhead",
    "12_memory_overhead.png",
    0,
)

fig, axes = plt.subplots(1, 2, figsize=(12, 5))

for n in [50, 100, 250, 500]:
    subset = summary[
        (summary["mode"] == "synchronous")
        & (summary["num_requests"] == n)
    ].copy()

    subset["arrival_rate"] = (
        1 / subset["arrival_interval"]
    )

    subset = subset.sort_values("arrival_rate")

    axes[0].plot(
        subset["arrival_rate"],
        subset["mean_latency_mean"],
        marker="o",
        label=f"N={n}",
    )

    axes[1].plot(
        subset["arrival_rate"],
        subset["mean_queue_wait_mean"],
        marker="o",
        label=f"N={n}",
    )

for ax in axes:
    ax.axvline(
        50,
        color="gray",
        linestyle=":",
        label="Service capacity",
    )

    ax.set_xlabel("Arrival rate (requests/s)")
    ax.set_xticks([25, 50, 100])
    ax.grid(alpha=0.25)
    ax.legend(fontsize=8)

axes[0].set_title("Latency Sensitivity")
axes[0].set_ylabel("Mean latency (s)")

axes[1].set_title("Queue Waiting Sensitivity")
axes[1].set_ylabel("Mean queue wait (s)")

fig.suptitle(
    "Sensitivity to Arrival Intensity",
    fontsize=15,
)

fig.text(
    0.5, 0.01,
    "Synchronous baseline shown; modeled metrics "
    "are equivalent across both modes.",
    ha="center",
    fontsize=9,
)

fig.tight_layout(rect=[0, 0.05, 1, 0.92])

save_figure(
    fig,
    "13_arrival_sensitivity.png",
)

print("\n=== EXTENDED ANALYSIS SUMMARY ===")

print("Input runs:", len(df))
print("Summary groups:", len(summary))
print("Overhead comparisons:", len(overhead))
print("Scalability groups:", len(scalability))

print(
    "Maximum simulation time absolute error:",
    df["simulation_time_abs_error"].max(),
)

print(
    "Maximum latency absolute error:",
    df["latency_abs_error"].max(),
)

print(
    "Maximum throughput absolute error:",
    df["throughput_abs_error"].max(),
)

print(
    "Minimum coroutine wall time ratio:",
    overhead["wall_time_ratio"].min(),
)

print(
    "Maximum coroutine wall time ratio:",
    overhead["wall_time_ratio"].max(),
)

print(
    "Minimum memory overhead (%):",
    overhead["memory_overhead_pct"].min(),
)

print(
    "Maximum memory overhead (%):",
    overhead["memory_overhead_pct"].max(),
)

print(
    "Zero CPU-time runs:",
    (df["cpu_time"] == 0).sum(),
)

print("Charts generated: 13")
print("CSV files generated: 4")

print("\nExtended performance analysis completed.")
print("Output directory:", OUTPUT_DIR)