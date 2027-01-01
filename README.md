# IVMark

A deterministic historical-data and incremental-change generator, a 72-view SQL workload (+ 2 clock helper views), and local verification tools. The Java JAR defines the business data; Python organizes and validates its output. Platform connections, loading, incremental maintenance and performance experiments are separate paper scripts, not part of the installed benchmark package.

The Java namespace is `com.aliyun.odps.ivmark`.

## Build and install

Use Python 3.10 or newer, JDK 8-compatible Java and Maven. Install Python before building the JAR so the independent Python oracle is available to Java tests.

```bash
python3.10 -m venv .venv
. .venv/bin/activate
python3.10 -m pip install -e '.[test]'
mvn -pl generator -am clean package -Dgenerator.python="$(command -v python3.10)"
python3.10 -m ivmark workload
python3.10 -m pytest
```

The Python distribution is `ivmark`; its console entry is `ivmark`. The Java assembly is `generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar`. It is not an official TPC-DS dataset generator.

The only Python commands are **data**, **workload** and **verify**. Removed platform commands and old package paths are rejected, not aliased. Local SQL verification needs DuckDB (`.[verify]`); data export and workload inspection do not require any cloud SDK or credentials.

## Generate data files

```bash
JAR="generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar"
python3.10 -m ivmark data \
  --jar "$JAR" --scale 1 --batches 2 --output "$NEW_DATA_DIR"
python3.10 -m ivmark data \
  --jar "$JAR" --config examples/data.json --batches 2 --output "$NEW_EXAMPLE_DIR"
```

`data` exports all 36 tables at history and each delta batch 1..N. `--batches 0` exports history only. It does not load a database or export N complete snapshots. Output must be a new directory outside source and existing experiments; its parent must exist.

Short-form defaults: seed 42, one shard, one worker, and no bounded example. CDC defaults are the three order groups, C-etl (70:20:10), S3 (1%), intensity 1, day granularity and lookback 7. The percentage denominator is the group's initial business-object count, not all 36 tables' rows. Related physical row changes are reported separately.

`--example N` bounds each root business domain to 1..100 objects. It is not a row limit, and examples require one shard. Small examples with the default 1% budget can legitimately have zero-row delta files. SF follows model cardinality rules, not an exact GB promise. History uses 2003 Q1; default daily batches begin on 2003-04-01.

Use `--config` instead of scale/seed/example for other CDC settings. `benchmark-data-v1` configuration contains scale, seed, example and CDC settings only; JAR location, platform credentials and experiment resources are not data parameters. This public configuration is converted into the existing complete Java request without changing business generation.

Files are `history/<table>.dat` and `batch_0001/<table>.dat`, etc. Multi-shard exports use part names. There are exactly `36 × (N+1) × P` DAT files, including valid empty files. `--shards` and `--workers` are each 1..128; workers limit concurrent Java processes. Per-call timeout defaults to 86400 seconds and is not a whole-run deadline.

The root `generator-files-v2` manifest references bounded per-stage evidence, file SHA-256, actual row counts and bound completion receipts. Only complete exports are usable. Failure retains diagnostics, partials and completed files; no overwrite, automatic retry, resume or seed replacement is provided.

The opt-in `examples/data.retail.json` preset adds customer and item changes, scheduled dimension changes, and shipment-driven daily inventory without changing the defaults. To exercise all schedules on a bounded input, export `examples/data.retail-smoke.json` with `--batches 30`. The smoke preset uses larger order ratios and smaller item/customer budgets so a bounded domain produces meaningful changes.

## Inspect the workload

```bash
python3.10 -m ivmark workload
python3.10 -m ivmark workload --output "$NEW_DESCRIPTION_FILE"
```

The runtime definition is `workloads/topo.json` plus 74 SQL files in `workloads/queries/` (72 paper views + 2 clock helper views excluded from paper coverage totals). Dependencies, read sets and topological waves are checked against the SQL. Inspection does not start Java, connect to an engine, or execute the SQL. An exported description is derived evidence, not a second editable workload definition.

## Verify locally

```bash
python3.10 -m ivmark verify --input "$DATA_DIR"
python3.10 -m ivmark verify \
  --input "$EXAMPLE_DATA_DIR" --deep --jar "$JAR" --output "$NEW_CHECK_DIR"
python3.10 -m ivmark verify \
  --workload --jar "$JAR" --config examples/data.json \
  --controls examples/controls.json --batches 2 --output "$NEW_WORKLOAD_CHECK_DIR"
```

The default file check streams the manifest-bound files and verifies format, types, hashes, counts and coverage. It does not certify full-scale PK/FK relationships or engine loading.

Deep source checks require a bounded, single-shard example. They verify source relationships, operation before/afterimages and delta application against independently generated snapshots. The workload mode uses DuckDB as a bounded FULL reference, not an IVM engine. It does not establish cloud performance or support.

The approved comparison contract keeps ordinary results duplicate-sensitive and exact. A26 pairs channel/month groups and tolerates only its designated floating statistics (`NUMERICAL_WITHIN_TOLERANCE`); A28 checks each estimate against a same-checkpoint exact reference (`APPROXIMATE_WITHIN_TOLERANCE`), not a cross-mode 2% gate. Local exact-reference integration is part of the fix; local same-output checks are not FULL/INC comparisons. These defaults are not cross-platform estimator-accuracy guarantees.

The recent-sales filter remains exact under the completed day-level `pipeline_clock` simulation. Unordered collections, Top10 ties, order previews (`ANY_VALUE`, with engine-specific NULL handling) and channel peak dates (`MAX_BY`) require legal choices and aligned candidates/payloads. Their pass status is `SEMANTICALLY_VALID`, not bitwise `BAG_EQUAL`; multiple-choice coverage, unknown results and unexercised windows stay visible. Simulation does not establish built-in nondeterministic-function handling or performance.

## Quick Start: Run on MaxCompute (ODPS)

Copy and fill in the credential and experiment templates first:

- `examples/odps-connection.example.json` → set `target.endpoint`, `target.project`, and `secrets.access_id_env` / `secrets.access_key_env` (environment variable names holding your credentials)
- `examples/odps-experiment.example.json` → set `target.endpoint`, `target.project`, `namespace`, `data.scale` (default `100`, 13 retail groups with `cadence` starting at B1 so all 65 dynamic business views receive deltas on B1; 7 static reference views remain unchanged)

The unified runtime DAG (`workloads/topo.json`) has **74 SQL nodes**: **72 paper business views** (`25 DWD + 27 DWS + 20 ADS`), plus **2 clock helper views** (`pipeline_visible_dates`, `pipeline_window_28d`) derived from the single-row `pipeline_clock` control table. These two helper views are refreshed automatically in Wave 1 after `pipeline_clock` advances and are excluded from the 72-view `coverage` totals.

### 1. Recommended: In-warehouse JAR generation (B0..B2)

Avoids writing and uploading tens of GB of local `.dat` files; MaxCompute generates data in parallel via `TRANSFORM`. Upload `generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar` as the ODPS resource matching `options.resource` (default `ivmark_generator.jar`) first:

```bash
python3.10 -m paper.experiments.run \
  --config /path/to/odps-experiment.json \
  --jar generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar \
  --connection /path/to/odps-connection.json \
  --output /path/to/runs/odps_sf100_r1 \
  --execute
```

`--output` must be a **new absolute directory path** under an existing parent directory (stores `binding.json`, `report.json`, and per-table receipts; never inside `paper/results`). Drop `--execute` for an offline check.

### 2. Continue subsequent batches (e.g., B3..B4)

Preview the continuation plan offline (no cloud connection):

```bash
python3.10 -m paper.experiments.run \
  --continue-odps /path/to/runs/odps_sf100_r1 \
  --add-batches 2
```

Execute continuation batches (advances `pipeline_clock` by +7 days per batch, skips empty delta stages/Tunnel uploads, refreshes the 2 clock helper MVs before downstream views in 8-wave DAG order, and writes to a new output directory without modifying the previous run):

```bash
python3.10 -m paper.experiments.run \
  --continue-odps /path/to/runs/odps_sf100_r1 \
  --add-batches 2 \
  --jar generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar \
  --upload-jar \
  --connection /path/to/odps-connection.json \
  --output /path/to/runs/odps_sf100_r1_b3_b4 \
  --execute
```

### 3. Alternative: Generate DAT locally, then upload

Use this when you need frozen local `.dat` files across multiple engines. `adaptive-v1` sharding is enabled by default (`shards=1` for all `delta` batches and 29 small `history` tables; `--shards` only applies to the 7 large `history` fact tables — reducing SF100/2-batch exports from 3,456 to 325 files). Pass `--uniform-shards` only for legacy compatibility.

```bash
# 1) Generate local DAT export (history + 2 delta batches)
python3.10 -m ivmark data \
  --jar generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar \
  --config examples/data.retail.json \
  --batches 2 \
  --output /path/to/data/input-retail-sf100 \
  --shards 32 --workers 16

# 2) Fast integrity check (sizes, SHA-256 digests, and receipts)
python3.10 -m ivmark verify \
  --input /path/to/data/input-retail-sf100 \
  --checksum-only

# 3) Upload to ODPS and execute B0..B2 (empty delta tables are skipped automatically)
python3.10 -m paper.experiments.run \
  --config /path/to/odps-experiment.json \
  --jar generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar \
  --input /path/to/data/input-retail-sf100 \
  --connection /path/to/odps-connection.json \
  --output /path/to/runs/odps_sf100_r1 \
  --execute
```

## Paper material and platform experiments

Start with [paper/README.md](paper/README.md). Platform scripts and SDK requirements live separately under `paper/experiments/`; they are not installed in the core wheel. Tests of these scripts are offline fake-client contracts, not real platform certification. Cloud operations require their own explicit authorization and resource boundaries.

Existing paper result tables can be validated locally with `python3.10 paper/analysis/reproduce_paper_tables.py`. It verifies all minimal anonymized CSVs in `paper/results/ivmark_sf100/` without generating data or connecting to a cloud service.

```bash
python3.10 paper/analysis/reproduce_paper_tables.py
```

Offline recomputation and result verification require no cloud account.

## Directory

```text
generator/      Independent Java generator and minimal source schema
src/ivmark/ Local data, workload and verification tools
workloads/      Single authoritative topo.json (72 business views + 2 clock helpers) and SQL queries
examples/       Data and local control inputs, no credentials
tests/          Core local regression tests
docs/           Usage and development
paper/          Separate experiments, analysis, and minimal anonymized paper result tables
```

See [usage](docs/usage.md).

## License

Copyright (c) 2026, Alibaba Cloud and its affiliates. IVMark is licensed under the [Apache License, Version 2.0](LICENSE) except where otherwise noted. The Java generator adapts code from `trinodb/tpcds`; the TPC-DS distribution data is separately licensed under the TPC EULA. See [NOTICE](NOTICE) for third-party attributions and the licenses that apply to bundled materials.

## Paper-Aligned IVMark Evaluation (72-View Graph & Metrics)

The final VLDB paper evaluates the **72 business views** defined in the single authoritative graph `workloads/topo.json` (`25 DWD + 27 DWS + 20 ADS`), excluding the 2 internal clock helper views (`pipeline_visible_dates`, `pipeline_window_28d`) via `paper_views()` in `src/ivmark/metrics.py`. Production workload statistics in Section 3 are proprietary and are not distributed in this repository.

- **Metric helpers**: `src/ivmark/metrics.py` (tested by `tests/test_paper_metrics.py`) implements:
  - `coverage_breakdown`: six mutually exclusive categories (`active_incremental`, `unchanged`, `full_fallback`, `unsupported`, `failed`, `blocked_upstream`) over the 72-view denominator.
  - `critical_path_latency`: parallel DAG critical-path latency $L_{\mathrm{CP}}$ (headline latency metric), strictly separated from `summed_view_time` ($T_{\mathrm{sum}}$).
  - `speedup_ratio`: normalized within-system ratio `FULL / INC` (values $> 1.0$ favor INC).
- **Sanitized SF100 experiment templates** (no credentials or account IDs):
  - `examples/paper_configs/sf100_default.example.json` (SF100, 1% `S3`, `70:20:10`, 7-day lookback)
  - `examples/paper_configs/sf100_sensitivity.example.json` (0.1%–10% volume and pure INS/UPD/DEL sweeps)
  - `examples/paper_configs/sf100_data_clock_ablation.example.json` (decoupled data-only, clock-only, and combined batches)

### Java Package & Third-Party Toolkits

- The Java data generator package has been renamed to **`com.aliyun.odps.ivmark`** (main entry: `com.aliyun.odps.ivmark.engine.DataGenerator`).
- **Official TPC-DS and TPC-DI toolkits are NOT bundled** in this repository to comply with the TPC End User License Agreement (EULA). Users reproducing TPC-DS / TPC-DI baseline comparisons must obtain the official toolkits separately from the TPC website under the TPC EULA.

### Quick Local Verification (Offline)

```bash
# 1. Build the Java generator (com.aliyun.odps.ivmark)
mvn -f generator/pom.xml -DskipTests test-compile

# 2. Validate minimal anonymized paper result tables (no credentials required)
python3.10 paper/analysis/reproduce_paper_tables.py

# 3. Run paper-metric and temporal-ablation unit tests
PYTHONPATH=src python3.10 -m pytest tests/test_paper_metrics.py tests/test_clock_data_ablation.py -v
```
