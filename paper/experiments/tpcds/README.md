# TPC-DS Multi-Platform Experiments

Runs the 103-query TPC-DS materialized-view experiment across MaxCompute (ODPS), SystemX, and SystemY.

## Layout

- `template.py` + `params.json` — instantiates unmodified official TPC-DS 4.0.0 `.tpl` files from `third_party/tpc-ds-4.0.0/query_templates/` with deterministic parameters (no redistributed query SQL).
- `queries.py` — compiles instantiated queries for ODPS and SystemY dialects (table prefixing, output aliases, dialect rewrites).
- `data.py` — invokes official `dsdgen` and provides shared schema/Arrow helpers and ODPS loading.
- `common.py` — shared paths (`workloads/tpcds/templates/`), timeline splitting, template rendering, and Q39 comparison constants.
- `platforms/{odps,systemx,systemy}.py` — per-platform DDL/DML rendering and execution logic.
- `run.py` — unified CLI entrypoint.
- `tests/` — offline unit and dialect-compilation tests.

## Dialect-neutral templates

`workloads/tpcds/templates/` contains platform-neutral base-table DDL (`tables/`), baseline load (`load/`), and CDC mutation (`delta/`) SQL templates. Platform-specific syntax (e.g., ODPS `TBLPROPERTIES` / `INSERT OVERWRITE TABLE` / `AS STRING` / `%`, SystemX `INSERT OVERWRITE INTO`, SystemY append/ANSI hash widening) is applied at render time inside `platforms/`.

## Usage

```bash
# Run offline unit tests
PYTHONPATH=src python3.10 -m pytest paper/experiments/tpcds/tests/test_template.py \
  paper/experiments/tpcds/tests/test_queries.py paper/experiments/tpcds/tests/test_data.py

# Unified CLI (see --help for platform-specific flags and env var references)
python3.10 -m paper.experiments.tpcds.run --help
```

Shared SQL engine clients live under `paper/experiments/engines/`.
