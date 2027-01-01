# IVMark Experiment & Reproducibility Guide

This directory contains the experiment runners, offline verification scripts, and minimal anonymized result tables reported in the IVMark VLDB manuscript.

## Reproduction Levels

1. **Offline result verification (no cloud credentials required)**
   ```bash
   python3.10 paper/analysis/reproduce_paper_tables.py
   ```
   Validates the minimal anonymized CSV tables in `paper/results/ivmark_sf100/` (72-view coverage totals, critical-path latency ratios `S_L_CP = full_cp_s / inc_cp_s`) and prints formatted Markdown summary tables.

2. **Local build & unit tests (no cloud credentials required)**
   ```bash
   mvn -f generator/pom.xml -DskipTests test-compile
   PYTHONPATH=src python3.10 -m pytest tests/test_paper_metrics.py tests/test_clock_data_ablation.py -v
   ```

3. **Cloud platform experiments (user-supplied accounts)**
   - Experiment runners: `paper/experiments/run.py` with adapters in `paper/experiments/engines/`.
   - Sanitized configuration templates: `examples/paper_configs/` (`sf100_default`, `sf100_sensitivity`, `sf100_data_clock_ablation`).
   - Decoupled temporal ablation (`data-only`, `clock-only`, `combined`, default `+7` day reporting clock step per batch):
     ```bash
     python3.10 paper/experiments/run_clock_data_ablation.py \
       --base-config <BASE_CONFIG_JSON> --mode all --clock-step-days 7 --output-dir <OUT_DIR>
     ```

## Workload & Baseline Notes

- **IVMark**: Single authoritative topology `workloads/topo.json` (72 evaluated business views: `25 DWD + 27 DWS + 20 ADS`, plus 2 internal clock helper views `pipeline_visible_dates` and `pipeline_window_28d` derived from the single-row `pipeline_clock` control table and excluded from the 72-view paper metrics).
- **TPC-DS / TPC-DI baselines**: Official TPC-DS and TPC-DI toolkits are **not bundled** in this repository. Users reproducing baseline comparisons must download them separately under the TPC End User License Agreement (EULA).
