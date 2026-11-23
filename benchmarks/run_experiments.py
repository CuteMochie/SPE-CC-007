"""Benchmark runner: executes paired sync/async experiments and preserves raw CSV."""
from __future__ import annotations

import argparse
import csv
import json
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path

from benchmarks.adapters import get_adapter
from benchmarks.metrics import measure_execution, validate_result
from benchmarks.schema import ExperimentConfig, RAW_CSV_COLUMNS


def build_pilot_matrix() -> list[dict]:
    """Small default factor matrix for pilot/smoke runs."""
    return [
        {"num_requests": 50, "arrival_interval": 0.01, "processing_delay": 0.02, "network_delay": 0.001},
        {"num_requests": 100, "arrival_interval": 0.01, "processing_delay": 0.02, "network_delay": 0.001},
    ]


def build_main_matrix() -> list[dict]:
    """Full factor matrix: 4 request scales x 3 load regimes (light, saturated, overloaded)."""
    matrix: list[dict] = []
    for num_requests in (50, 100, 250, 500):
        for arrival_interval in (0.04, 0.02, 0.01):
            matrix.append({
                "num_requests": num_requests,
                "arrival_interval": arrival_interval,
                "processing_delay": 0.02,
                "network_delay": 0.001,
            })
    return matrix


def run_suite(
    modes: list[str],
    matrix: list[dict],
    repetitions: int,
    output_csv: Path,
    allow_stub: bool = True,
) -> list[dict]:
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    rows: list[dict] = []

    for cfg_idx, params in enumerate(matrix, start=1):
        for rep in range(1, repetitions + 1):
            for mode in modes:
                runner_fn, adapter_type = get_adapter(mode, allow_stub=allow_stub)
                run_id = f"{mode[:4]}-c{cfg_idx:02d}-r{rep:02d}"
                cfg = ExperimentConfig(run_id=run_id, seed=rep, **params)

                raw = measure_execution(runner_fn, cfg)
                is_valid, errors = validate_result(raw, cfg)

                row = {col: raw.get(col, "") for col in RAW_CSV_COLUMNS}
                row.update({
                    "run_id": run_id,
                    "mode": mode,
                    "adapter_type": adapter_type,
                    "repetition": rep,
                    "seed": cfg.seed,
                    "num_requests": cfg.num_requests,
                    "arrival_interval": cfg.arrival_interval,
                    "processing_delay": cfg.processing_delay,
                    "network_delay": cfg.network_delay,
                    "end_time": cfg.end_time if cfg.end_time is not None else "",
                    "bucket_width": cfg.bucket_width,
                    "is_valid": is_valid,
                    "validation_errors": "; ".join(errors),
                })
                rows.append(row)

    with output_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RAW_CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    meta_path = output_csv.with_suffix(".meta.json")
    meta = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python_version": sys.version,
        "platform": platform.platform(),
        "processor": platform.processor(),
        "modes": modes,
        "repetitions": repetitions,
        "total_runs": len(rows),
    }
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["pilot", "main"], default="pilot")
    parser.add_argument("--modes", nargs="+", default=["synchronous", "coroutine"])
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--strict", action="store_true", help="Disable stub fallback for missing async module")
    args = parser.parse_args()

    matrix = build_main_matrix() if args.suite == "main" else build_pilot_matrix()
    output = args.output or Path(f"benchmarks/results/raw_{args.suite}.csv")

    rows = run_suite(
        modes=args.modes,
        matrix=matrix,
        repetitions=args.repetitions,
        output_csv=output,
        allow_stub=not args.strict,
    )
    invalid = sum(1 for r in rows if not r["is_valid"])
    print(f"Completed {len(rows)} runs ({invalid} invalid). Saved to {output}")


if __name__ == "__main__":
    main()