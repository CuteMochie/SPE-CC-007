"""Process raw benchmark CSV into summary tables and comparison plots."""
from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


def analyze(input_csv: Path, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(input_csv)

    valid_df = df[df["is_valid"] == True].copy()  # noqa: E712
    if valid_df.empty:
        raise RuntimeError("No valid rows found in CSV.")

    valid_df["peak_memory_kb"] = valid_df["peak_memory_bytes"] / 1024.0
    valid_df["wall_time_ms"] = valid_df["wall_time"] * 1000.0
    valid_df["cpu_time_ms"] = valid_df["cpu_time"] * 1000.0

    group_cols = ["mode", "num_requests", "arrival_interval", "processing_delay"]
    metrics = [
        "simulation_time",
        "modeled_latency",
        "p95_latency",
        "throughput",
        "wall_time_ms",
        "cpu_time_ms",
        "peak_memory_kb",
    ]
    summary = valid_df.groupby(group_cols)[metrics].agg(["mean", "std"]).reset_index()
    summary.columns = ["_".join(c).rstrip("_") for c in summary.columns]
    summary_path = out_dir / "summary.csv"
    summary.to_csv(summary_path, index=False)
    print(f"Saved summary table to {summary_path}")

    # Plot comparisons at overloaded regime (arrival_interval == 0.01) across num_requests
    sub = summary[summary["arrival_interval"] == 0.01].sort_values("num_requests")

    plots = [
        ("wall_time_ms", "Host Wall Time (ms)", "wall_time_comparison.png", "Host Runtime Overhead: Sync vs Coroutine"),
        ("cpu_time_ms", "Host CPU Time (ms)", "cpu_time_comparison.png", "Host CPU Time: Sync vs Coroutine"),
        ("peak_memory_kb", "Peak Python Memory (KB)", "memory_comparison.png", "Peak Memory Usage: Sync vs Coroutine"),
        ("modeled_latency", "Modeled Mean Latency (sim time)", "latency_comparison.png", "Modeled Latency: Sync vs Coroutine"),
        ("throughput", "Modeled Throughput (ACKs / sim time)", "throughput_comparison.png", "Modeled Throughput: Sync vs Coroutine"),
    ]

    for col, ylabel, filename, title in plots:
        fig, ax = plt.subplots(figsize=(7, 4.5))
        for mode, grp in sub.groupby("mode"):
            ax.errorbar(
                grp["num_requests"],
                grp[f"{col}_mean"],
                yerr=grp[f"{col}_std"].fillna(0.0),
                marker="o",
                capsize=4,
                label=mode,
            )
        ax.set_xlabel("Number of Requests")
        ax.set_ylabel(ylabel)
        ax.set_title(f"{title}\n(arrival_interval=0.01, processing_delay=0.02)")
        ax.grid(True, linestyle="--", alpha=0.5)
        ax.legend()
        fig.tight_layout()
        fig.savefig(out_dir / filename, dpi=150)
        plt.close(fig)

    print(f"Saved {len(plots)} charts to {out_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("benchmarks/results/EX3_raw_data/raw_main.csv"))
    parser.add_argument("--out-dir", type=Path, default=Path("benchmarks/results/analysis/EX3_charts"))
    args = parser.parse_args()
    analyze(args.input, args.out_dir)


if __name__ == "__main__":
    main()