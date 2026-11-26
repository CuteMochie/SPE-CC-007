from pathlib import Path
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = (
    ROOT_DIR / "benchmarks/results/EX3_raw_data"
)
OUTPUT_DIR = ROOT_DIR / "benchmarks"
df = pd.read_csv(RAW_DATA_DIR / "raw_main.csv")

keys = [
    "mode",
    "num_requests",
    "arrival_interval",
    "processing_delay",
    "network_delay",
]

matrix = (
    df.groupby(keys)
    .size()
    .reset_index(name="repetitions")
)

matrix["arrival_rate"] = (
    1 / matrix["arrival_interval"]
)

matrix["service_rate"] = (
    1 / matrix["processing_delay"]
)

matrix["offered_load"] = (
    matrix["arrival_rate"]
    / matrix["service_rate"]
)

matrix["workload_regime"] = (
    matrix["arrival_interval"].map({
        0.04: "Light",
        0.02: "Saturated",
        0.01: "Overloaded",
    })
)

matrix = matrix.sort_values([
    "num_requests",
    "arrival_interval",
    "mode",
])

matrix.insert(
    0,
    "configuration_id",
    [f"C{i:02d}" for i in range(1, len(matrix) + 1)]
)

matrix.to_csv(
    OUTPUT_DIR / "EX3_Experiment_Matrix.csv",
    index=False,
)

print("=== EX3 EXPERIMENT MATRIX ===")
print("Configuration groups:", len(matrix))
print("Total repetitions:", matrix["repetitions"].sum())
print("Experiment matrix exported.")