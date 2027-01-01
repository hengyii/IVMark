# TPC-DI Multi-Platform Experiments

Runs the 50-model TPC-DI-derived SQL chain (from upstream OpenIVM, MIT license) across MaxCompute (ODPS), SystemX, and SystemY.

## Layout

- `generate.py` — invokes official DIGen 1.1.0 locally (separate license acceptance required).
- `inputs.py` — streaming parser for official DIGen batches.
- `compiler.py` + `sql_models/` — topological DAG loader and SQL compiler for the 50 models (bronze/silver/gold/work).
- `reporting.py` — CSV summarization (`batch_results.csv`, `node_results.csv`) and compute-cost collection.
- `runner.py` — `ScaleRunner` DAG execution engine and source replay planner.
- `run.py` — CLI entrypoint and configuration validation.
- `config.example.json` — non-executable target configuration template.
- `tests/` — compiler tests (`test_compiler.py`).

Shared SQL engine clients and their tests live under `paper/experiments/engines/`.

## Usage

```bash
# Generate DIGen inputs locally (outside repository)
python3.10 -m paper.experiments.tpcdi.generate --scale 10 \
  --digen-dir "$DIGEN_DIRECTORY" --output "$INPUT_DIRECTORY/sf10" --accept-license

# Preview / execute (requires private external config and credentials)
python3.10 -m paper.experiments.tpcdi.run --config "$TPCDI_CONFIG"
python3.10 -m paper.experiments.tpcdi.run --config "$TPCDI_CONFIG" \
  --input "$INPUT_DIRECTORY" --output "$NEW_PRIVATE_LEDGER" --execute

# Offline compiler tests
PYTHONPATH=src python3.10 -m pytest paper/experiments/tpcdi/tests/test_compiler.py
```

See [paper/README.md](../../README.md) for the scope and limits of the bundled partial ODPS SF10/SF100 results.
