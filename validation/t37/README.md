# Virtual Environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Install library
python -m pip install --upgrade pip
python -m pip install pandas numpy matplotlib

# Run unit tests
python -m unittest discover -s tests -v

# Pilot experiment
python -m benchmarks.run_experiments --suite pilot --modes synchronous coroutine --repetitions 3 --strict --output benchmarks/results/EX3_raw_data/raw_pilot.csv

# Main experiment
python -m benchmarks.run_experiments --suite main --modes synchronous coroutine --repetitions 5 --strict --output benchmarks/results/EX3_raw_data/raw_main.csv

# Data quality audit
python -m validation.t37.ex3_check_results |
    Tee-Object -FilePath validation/t37/data_audit.log

# Main trace audit
python -m validation.t37.ex3_main_trace_audit |
    Tee-Object -FilePath validation/t37/main_trace_audit.log

# Basic analysis
python -m benchmarks.analyze_results --input benchmarks/results/EX3_raw_data/raw_main.csv --out-dir benchmarks/results/analysis/EX3_charts

# Extended analysis
python -m validation.t37.ex3_extended_analysis |
    Tee-Object -FilePath benchmarks/results/EX3_performance_results/extended_analysis.log

# Experiment matrix
python -m validation.t37.ex3_export_matrix
