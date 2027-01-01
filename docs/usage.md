# Local benchmark usage

## Scope

The benchmark defines generated source data, one SQL workload, and local verification. Platform connections, source loading, view maintenance, resource collection and online cleanup are separate experiment scripts. The core package never connects to a cloud engine.

Python exposes `data`, `workload` and `verify`. The Java JAR retains its five operations: history, delta, snapshot, metadata and ddl.

## Data configuration

```json
{
  "version": "benchmark-data-v1",
  "scale": 1,
  "seed": 42,
  "example": 12,
  "cdc": {
    "groups": ["catalog_orders", "store_orders", "web_orders"],
    "profile": "C-etl",
    "delta_size": "S3",
    "round_granularity": "day",
    "lookback_days": 7,
    "intensity": "1"
  }
}
```

`example=0` means the complete business domain. Positive examples are 1..100, single-shard, and not a final-output row limit. The configuration contains no JAR path, credentials, engine, database namespace or experiment resources. The JAR is supplied explicitly to the command.

Supported scale factors are 1, 10, 100, 300, 1000, 3000, 10000, 30000 and 100000. Scale factors define cardinality rules, not measured storage sizes or certified platform capacity.

Default change profiles are C-append (100:0:0), C-oltp (80:10:10), C-etl (70:20:10), and C-scd (20:70:10). Default sizes S1..S5 are 0.1%, 0.5%, 1%, 5% and 10%. The budget is `floor(initial_group_objects × delta_size × intensity)`; the initial denominator does not grow after inserts. I/U/D weights use largest-remainder integer allocation. Independent returns use append; inventory uses UPSERT. Infeasible candidate requests fail rather than silently shrink.

`profiles`, `delta_sizes`, `group_options` and `schedule` retain their generation semantics. Per-group and per-batch overrides must stay within the frozen group scope. Day/hour granularity and lookback affect event windows and eligibility; switching to hourly batches does not automatically divide the configured percentage by 24.

Python converts this public format to the existing complete generator-v6 request. It does not choose business candidates. Java's standalone `--config` requires its generator configuration, not this Python `benchmark-data-v1` file. Do not feed an exported public `config.json` directly to Java `--config`.

## Export history and N delta batches

```bash
python3.10 -m ivmark data \
  --jar "$JAR" --scale 1 --batches 2 --output "$NEW_DATA_DIR"
python3.10 -m ivmark data \
  --jar "$JAR" --config examples/data.json --batches 2 --output "$NEW_EXAMPLE_DIR"
```

Required: JAR, exactly one of config or scale, batch count 0..128, and a new output directory. Seed and example cannot be combined with config, even when they equal its defaults. Seed defaults to 42 in short form. Shards and workers default to 1 and are bounded by 128. `--timeout` is per Java call, 1..86400 seconds, not an overall deadline.

Output is `history/<table>.dat`, followed by `batch_0001/<table>.dat`, etc. Multi-shard names are `<table>.part-00001-of-00008.dat`. Every phase contains 36×P files, including valid zero-row files. Small examples with a 1% budget can produce entirely empty delta phases; do not replace their configuration to conceal that fact.

All phases share one JAR/schema/config binding. History precedes delta1..N. The exporter does not generate N full snapshots, load a database, maintain a PK index, or automatically retry/resume. The directory must not exist and its parent must exist. Source/JAR paths, symlink ancestry and existing experiment namespaces are rejected. Completed and partial output is preserved on failure.

## DAT and completion

`generator-dat-v1` is strict UTF-8, pipe-delimited, trailing pipe, fixed LF. NULL is `\N`; an empty cell is an empty string. Backslash, pipe, LF, CR and TAB are encoded as `\\`, `\p`, `\n`, `\r`, `\t`. Ordinary strings are not whole-string HEX. Unknown escapes, controls, malformed UTF-8 and wrong scalar/column counts are rejected.

History/snapshot has source columns only. Delta prepends physical I/U/D with complete images: I/U afterimage, D beforeimage. Physical I and source audit U/D can coexist for SCD; they are different fields.

Pure files use none framing and unique request-bound stderr completion plus successful process exit. Records framing additionally carries kind/shard/count fields and a C completion frame per shard. C rows are not business input. Neither EOF nor a count alone certifies a successful generator call.

The host manifest is `generator-files-v2` and public config is `benchmark-data-v1`. The Java model/request/data format remain generator-v6 / generator-request-v2 / generator-dat-v1. Host version changes do not change the business model. No old-export compatibility or content guessing is provided.

The root references hashed stage controls. Stage controls bind every expected file, request, actual count, SHA-256, bytes, physical I/U/D and successful receipt. A COMPLETE manifest is export-completion evidence, not full business or platform certification.

## Workload inspection

```bash
python3.10 -m ivmark workload
python3.10 -m ivmark workload --output "$NEW_DESCRIPTION_FILE"
```

The workload is a 72-view DAG (+ 2 clock helper views = 74 runtime nodes). DWD/DWS/ADS are business layers, not three scheduling barriers. SQL and `topo.json` are authoritative; read sets, waves and fingerprints are derived. A description output must be new and cannot become a second manual definition. Inspection does not connect, start Java or run SQL.

No arbitrary query-set registration, external query-directory discovery, inline graph override or old workload alias is exposed.

## Verification levels

```bash
python3.10 -m ivmark verify --input "$DATA_DIR"
python3.10 -m ivmark verify \
  --input "$EXAMPLE_DATA_DIR" --deep --jar "$JAR" --output "$NEW_CHECK_DIR"
python3.10 -m ivmark verify \
  --workload --jar "$JAR" --config examples/data.json \
  --controls examples/controls.json --batches 2 --output "$NEW_WORKLOAD_CHECK_DIR"
```

- **File integrity:** stream the declared files; validate protocol, coverage, counts, hashes, types and receipt binding. This is not full-PK/FK verification.
- **Deep source example:** validate all 36 source tables, exact operation images and each applied batch against independent JAR snapshots. Only bounded single-shard examples are supported; full-domain deep checks are rejected instead of sampling silently.
- **Local workload:** use DuckDB on the configured bounded source state and explicit controls. Validate the source before SQL output semantics. DuckDB is a bounded FULL reference, not IVM or a cloud maintenance result.

Input and workload modes are exclusive. Deep input checks require JAR and a new output directory. Workload checks require JAR, data config, controls and a new output directory. Verification never modifies the source export.

Ordinary results, including the recent-sales filter under `pipeline_clock` simulation, retain duplicate-sensitive exact equality with NULL preserved. Under the approved fix contract, A26 (`ads_order_value_distribution`) is paired by `(channel, month_start)`, never by sorting statistic values. Only finite float cells in `mean_known`, `variance_known`, `stddev_known`, `median_known` and `p90_known` allow relative and absolute tolerance `1e-9`; integers, DECIMAL, NULL and other payload remain strict. NaN/infinity are rejected. Passing numerical assessment is `NUMERICAL_WITHIN_TOLERANCE`, not `BAG_EQUAL`.

A28 (`ads_monthly_buyer_reach`) requires a same-checkpoint, same-group `COUNT(DISTINCT buyer_sk)` reference. Each side independently requires `abs(estimate - exact) <= max(1, exact * 0.02)`; when exact is zero, the estimate must be zero. Other columns remain exact. Passing accuracy assessment is `APPROXIMATE_WITHIN_TOLERANCE`; cross-mode deviation is reported but is not another 2% gate. The default is approved benchmark policy, not a cross-platform estimator-accuracy guarantee. The exact reference is integrated into bounded local DuckDB checks; local same-output checks do not constitute FULL/INC comparisons. Missing reference evidence and empty recent windows remain coverage gaps.

`ads_order_item_collections.preview_item_id` is an arbitrary eligible input product for an order-preview card (`ANY_VALUE`); NULL eligibility follows the engine contract, without assuming an unconfirmed portable default. `ads_channel_month.peak_order_date` is any date attaining `peak_day_order_count` (`MAX_BY`), for channel peak-day review. Only these choice fields may differ between aligned results; original statistics and sorted product arrays remain exact. Both results must pass upstream candidate checks. Arbitrary-member, argmax, unordered-collection and admissible tie-Top10 checks report `SEMANTICALLY_VALID`, not bitwise `BAG_EQUAL`; only the corresponding selection fields may vary, with candidates and other payload aligned. `selection_coverage` records groups with multiple eligible choices, not evidence of native IVM or a guarantee that repeated executions choose differently.

`report_as_of` still means through the reporting day; simulated `CURRENT_DATE` is the next day and simulated `CURRENT_TIMESTAMP` is next-day midnight. Hourly batches within that reporting day keep the clock unchanged. This day-level simulation tests window changes and incremental propagation, not built-in nondeterministic-function handling or performance.

## Local result export

```bash
python3.10 paper/analysis/refresh_results.py \
  --directory "$EXISTING_LEDGER" --csv-output "$NEW_OUTPUT_DIRECTORY"
```

This separate paper script reads existing bound receipts and exports two CSV files. `batch_results.csv` contains input quantities, separately observed FULL/INCR elapsed time, CPU core-minutes, memory GB-minutes, disk GiB, FULL/INCR ratios, confirmed incremental support and four result counts. `node_results.csv` contains the same per-query measurements plus one result and explanation. Each observed batch records the runtime query rows (72 business views + 2 clock helpers), including unsupported, blocked and unselected nodes; missing values display `—`. Historical anonymous export remains a separate mode of the script.

Ratios require comparable, successful evidence and a nonzero INCR denominator. A batch elapsed time is an independently measured span, never a sum of node durations; memory is integrated consumption, and disk is result/visible-state occupancy, not I/O. Complete measured job inventories deduplicate original IDs and retain retry/fallback costs; shared jobs are not forcibly allocated to nodes. Do not treat the last SQL duration, plan cardinality or missing counters as complete measurements. The exporter neither collects remote metrics nor runs Java, SQL, loaders or maintenance. See [paper instructions](../paper/README.md).

## Platform experiments

Connection checks, loaders, streaming backpressure, source commits, maintenance, actual-mode collection and costs belong to `paper/experiments`. A user may stream JAR output into a platform loader, but the loader must bind generator success/receipt, actual accepted rows, committed source versions and result publication. That does not turn the core `data` command into an uploader.

Platform experiments require independent authorization. Offline tests and export completion do not certify a new platform run. Historical excerpts retain original model/SQL scope and missing provenance; see `../paper/README.md`.
