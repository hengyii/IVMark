# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Bounded Java sources and DuckDB full-recompute reference checks; never IVM."""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta
from itertools import groupby, islice
import json
import math
from pathlib import Path
import re
import time

from ivmark.data import java, schema
from ivmark.data.config import DataConfig
from ivmark.data.delta import plan_delta
from ivmark.data.model import Operation, SCD_TABLES, digest, java_business_number
from ivmark.data.schema import table_specs
from ivmark.data.verify import apply_reference, preflight, temporal_diagnostics, verify_snapshot
from .definition import execution_contract, load_workload, topological_waves, workload_resource
from .validation import (CLOCK_SEMANTICS, EXACT_BUYERS_SQL, OUTPUT_KEYS, SELECTION_INPUTS,
                         SUCCESSFUL_COMPARISONS, validate_local_invariant, validate_node)

QUERY_DIR = workload_resource() / "queries"
CONTRACT = execution_contract()
# The existing Java adapter's 128 MiB transport bound is not increased here.
MAX_SAMPLE_BYTES = 128 * 1024 * 1024


def connect():
    """Load optional DuckDB only when local reference execution is requested."""
    try:
        import duckdb
    except ImportError as exc:
        raise ValueError("Local workload verification requires the DuckDB verification extra") from exc
    connection = duckdb.connect()
    connection.execute("SET threads=1")
    connection.execute("""
        CREATE MACRO pipeline_dateadd(d, n, part) AS CAST(
            CASE WHEN lower(part) = 'dd' THEN CAST(d AS DATE) + CAST(n AS BIGINT) * INTERVAL 1 DAY
                 WHEN lower(part) = 'mm' THEN CAST(d AS DATE) + CAST(n AS BIGINT) * INTERVAL 1 MONTH
                 ELSE error('unsupported DATEADD unit') END AS DATE)
    """)
    connection.execute("""
        CREATE MACRO pipeline_datediff(e, s, part) AS
            CASE WHEN lower(part) = 'dd' THEN date_diff('day', CAST(s AS DATE), CAST(e AS DATE))
                 WHEN lower(part) = 'mm' THEN date_diff('month', CAST(s AS DATE), CAST(e AS DATE))
                 ELSE error('unsupported DATEDIFF unit') END
    """)
    connection.execute("CREATE MACRO get_json_object(v, p) AS json_extract_string(v, p)")
    connection.execute("CREATE MACRO pipeline_concat(a, b, c := '') AS a || b || c")
    return connection


def adapt_sql(sql):
    protected = r"('(?:''|\\.|[^'\\])*'|\"(?:\"\"|[^\"])*\"|`[^`]*`|--[^\n]*|/\*[\s\S]*?\*/)"
    sql = re.sub(r"(<=>)|" + protected,
                 lambda match: "IS NOT DISTINCT FROM" if match[1] else match[0], sql)
    functions = {"dateadd": "pipeline_dateadd", "datediff": "pipeline_datediff",
                 "concat": "pipeline_concat", "percentile_cont": "quantile_cont",
                 "sort_array": "list_sort", "approx_distinct": "approx_count_distinct"}
    sql = re.sub(r"\b(" + "|".join(functions) + r")\s*\(|" + protected,
                 lambda match: functions[match[1].lower()] + "(" if match[1] else match[0], sql, flags=re.I)
    sql = re.sub(r"\b(current_date|current_timestamp)\s*\(\s*\)|" + protected,
                 lambda match: match[1] if match[1] else match[0], sql, flags=re.I)
    return re.sub(
        r"\bcollect_(list|set)\s*\(\s*(DISTINCT\s+)?([a-z_][\w.]*)\s*\)|" + protected,
        lambda match: (f"COALESCE(LIST({'DISTINCT ' if match[1].lower() == 'set' else match[2] or ''}{match[3]}) "
                       f"FILTER (WHERE {match[3]} IS NOT NULL), [])") if match[1] else match[0], sql, flags=re.I)


def insert_rows(connection, table, rows):
    for names, matching in groupby(rows, lambda row: tuple(row)):
        columns = ", ".join('"' + name.replace('"', '""') + '"' for name in names)
        selections = ", ".join(f"json_extract_string(value, '$[{index}]')" for index in range(len(names)))
        quoted_table = table.replace('"', '""')
        while batch := list(islice(matching, 256)):
            values = [[None if row[name] is None else str(row[name]) for name in names] for row in batch]
            payload = json.dumps(values, ensure_ascii=False, allow_nan=False)
            connection.execute(f'INSERT INTO "{quoted_table}" ({columns}) SELECT {selections} FROM json_each(?)', [payload])


def create_inputs(connection, *, as_of=date(2003, 3, 31), start=date(2003, 1, 1)):
    """Create reference tables; default clock is only a convenience for test fixtures."""
    for table, spec in table_specs().items():
        columns = ", ".join('"%s" %s' % (column["name"], column["type"]) for column in spec["columns"])
        connection.execute(f'CREATE TABLE "{table}" ({columns})')
    for table, control in CONTRACT["controls"].items():
        columns = ", ".join('"%s" %s' % pair for pair in control.items())
        connection.execute(f'CREATE TABLE "{table}" ({columns})')
    connection.execute("INSERT INTO pipeline_clock VALUES (?, ?, ?, 10, 7)", [as_of, start, as_of])


def queries():
    return load_workload()["queries"]


def topology(connection, sql_by_name):
    known = set(sql_by_name) | set(table_specs()) | set(CONTRACT["controls"])
    reads = {}
    for name, sql in sql_by_name.items():
        relations = set(connection.get_table_names(adapt_sql(sql)))
        if relations - known:
            raise ValueError(f"{name}: undeclared inputs {sorted(relations - known)}")
        reads[name] = sorted(relations)
    edges = {name: [] for name in sql_by_name}
    for consumer, sources in reads.items():
        for producer in sources:
            if producer in edges:
                edges[producer].append(consumer)
    for consumers in edges.values():
        consumers.sort()
    return reads, edges, topological_waves(sql_by_name, edges)


def execute(connection, sql_by_name, waves, *, prefixes=("dwd_", "dws_", "ads_", "pipeline_")):
    schemas = {}
    for wave in waves:
        for name in wave:
            if not name.startswith(prefixes):
                continue
            if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
                raise ValueError("Invalid workload relation name")
            sql = adapt_sql(sql_by_name[name]).rstrip().rstrip(";")
            connection.execute(f'CREATE OR REPLACE TABLE "{name}" AS {sql}')
            schemas[name] = [{"name": row[0], "type": row[1]}
                             for row in connection.execute(f'DESCRIBE "{name}"').fetchall()]
            if len({column["name"] for column in schemas[name]}) != len(schemas[name]):
                raise ValueError(name + ": duplicate output columns")
    return schemas


def control_errors(connection):
    failures = []
    rows = connection.execute("SELECT * FROM pipeline_clock").fetchall()
    if len(rows) != 1:
        failures.append("CLOCK_CARDINALITY")
    else:
        as_of, start, end, top_k, age = rows[0]
        if any(value is None for value in rows[0]) or not (start <= as_of <= end and top_k > 0 and age >= 0):
            failures.append("CLOCK_VALUES")
    expected = connection.execute("SELECT warehouse_sk FROM pipeline_expected_warehouses").fetchall()
    if not expected or any(row[0] is None for row in expected) or len(set(expected)) != len(expected):
        failures.append("EXPECTED_WAREHOUSES")
    return failures


def duplicate_keys(connection, table, keys):
    columns = ", ".join('"' + key + '"' for key in keys)
    return connection.execute(f'SELECT COUNT(*) FROM (SELECT {columns} FROM "{table}" '
                              f'GROUP BY {columns} HAVING COUNT(*) > 1)').fetchone()[0]


def source_errors(connection):
    failures = []
    specs = table_specs()
    roles = schema.temporal_reference_roles()
    for table, spec in specs.items():
        if duplicate_keys(connection, table, spec["primary_key"]):
            failures.append(table + "_DUPLICATE_PK")
        nonnull = " OR ".join(column["name"] + " IS NULL" for column in spec["columns"] if not column["nullable"])
        if nonnull and connection.execute(f'SELECT COUNT(*) FROM "{table}" WHERE {nonnull}').fetchone()[0]:
            failures.append(table + "_REQUIRED_NULL")
        if "audit" in spec.get("include", []):
            domain = "source_domain" if spec["kind"] == "snapshot" else "NULL"
            masks = connection.execute(f'SELECT DISTINCT source_null_mask, {domain} FROM "{table}"').fetchall()
            for raw, source_domain in masks:
                try:
                    mask = json.loads(raw)
                    names, bits = mask["null_columns"], int(mask["bits"])
                    if spec["kind"] == "snapshot" and not isinstance(source_domain, str):
                        raise ValueError("Snapshot source domain is missing")
                    expected_domain = source_domain.upper() if spec["kind"] == "snapshot" else spec.get("generator")
                    if (mask["version"] != "named-native-v3"
                            or (expected_domain is not None and mask["table"] != expected_domain)
                            or not isinstance(names, list) or len(names) != len(set(names))
                            or any(not isinstance(n, str) for n in names) or not 0 <= bits < 2**64):
                        raise ValueError("Invalid native null mask")
                    if (type(mask["first_column_number"]) is not int or mask["first_column_number"] < 0
                            or not isinstance(mask["bits"], str) or len(names) > bits.bit_count()):
                        raise ValueError("Invalid null-mask scalar encoding")
                except (ValueError, TypeError, KeyError):
                    failures.append(table + "_INVALID_NULL_MASK")
                    break
        if spec.get("scd"):
            key = spec["business_key"][0]
            rows = connection.execute(f'SELECT "{key}", source_version, effective_from_raw, source_valid_to_raw FROM "{table}"').fetchall()
            for business_id, version, start, end in rows:
                try:
                    number = java_business_number(business_id)
                    if not (1 <= number <= 9223372036853 and number % 6 in (1, 2, 4)
                            and version is not None and 1 <= version < 1000000):
                        raise ValueError("SCD key domain")
                    start_at = datetime.fromisoformat(start)
                    if start_at.tzinfo is not None:
                        raise ValueError("SCD timezone")
                    if end is not None:
                        end_at = datetime.fromisoformat(end)
                        if end_at.tzinfo is not None or (end_at.date() < start_at.date() if len(end) == 10 else end_at <= start_at):
                            raise ValueError("SCD interval")
                except (ValueError, TypeError):
                    failures.append(table + "_SCD_DOMAIN")
                    break
            if connection.execute(f'SELECT COUNT(*) FROM (SELECT "{key}", TRY_CAST(effective_from_raw AS DATE) '
                                  f'FROM "{table}" GROUP BY "{key}", TRY_CAST(effective_from_raw AS DATE) HAVING COUNT(*) > 1)').fetchone()[0]:
                failures.append(table + "_SCD_SAME_DAY")
    for fk in schema.explicit_foreign_keys():
        source, target = fk["source_table"], fk["target_table"]
        source_columns, target_columns = fk["columns"], fk["target_columns"]
        present = " AND ".join("s." + column + " IS NOT NULL" for column in source_columns)
        if "source_version" in target_columns:
            absent = " OR ".join("s." + column + " IS NULL" for column in source_columns)
            any_present = " OR ".join("s." + column + " IS NOT NULL" for column in source_columns)
            if connection.execute(f'SELECT COUNT(*) FROM "{source}" s WHERE ({absent}) AND ({any_present})').fetchone()[0]:
                failures.append(source + "_HALF_NULL_SCD_" + target)
        comparisons = []
        for src, dst in zip(source_columns, target_columns):
            value = "s." + src
            if fk["encoding"] == "integer":
                value = f"CAST({value} AS BIGINT)"
            elif fk["encoding"] == "date":
                value = f"date_diff('day', DATE '1970-01-01', CAST({value} AS DATE)) + 2440588"
            elif fk["encoding"] == "clock":
                value = (f"CAST(SUBSTR({value},1,2) AS BIGINT)*3600 + "
                         f"CAST(SUBSTR({value},4,2) AS BIGINT)*60 + CAST(SUBSTR({value},7,2) AS BIGINT)")
            comparisons.append(f"({value}) = t.{dst}")
        source_active = " AND s.op_type <> 'D'" if "audit" in specs[source].get("include", []) else ""
        identity_only = roles.get(source, {}).get(source_columns[0]) == "IDENTITY_ONLY"
        target_active = " AND t.op_type <> 'D'" if "audit" in specs[target].get("include", []) and not identity_only else ""
        sql = (f'SELECT COUNT(*) FROM "{source}" s WHERE {present}{source_active} AND NOT EXISTS '
               f'(SELECT 1 FROM "{target}" t WHERE ' + " AND ".join(comparisons) + target_active + ")")
        if connection.execute(sql).fetchone()[0]:
            failures.append(source + "_MISSING_FK_" + target + "_" + "_".join(source_columns))
        identity_reference = specs[target].get("scd") and tuple(target_columns) == tuple(specs[target]["business_key"])
        if not identity_reference and duplicate_keys(connection, target, target_columns):
            failures.append(source + "_FK_FANOUT_" + target)
    return sorted(set(failures))


def output_errors(connection):
    failures = []
    for node in CONTRACT["dws"] + CONTRACT["ads"]:
        keys = OUTPUT_KEYS.get(node["name"])
        if keys and duplicate_keys(connection, node["name"], keys):
            failures.append(node["id"] + "_DUPLICATE_GRAIN")
    if connection.execute("""
        SELECT COUNT(*) FROM dws_return_lines r LEFT JOIN dws_sales_lines s
          ON r.channel=s.channel AND r.order_id=s.order_id AND r.line_number=s.line_number
        WHERE s.order_id IS NULL OR r.item_sk IS DISTINCT FROM s.item_sk OR r.item_id IS DISTINCT FROM s.item_id
    """).fetchone()[0]:
        failures.append("RETURN_SALE_IDENTITY")
    for table, column in (("dws_sales_lines", "sold_date"), ("dws_return_lines", "return_date")):
        if connection.execute(f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL").fetchone()[0]:
            failures.append(table.upper() + "_UNDATED_EVENTS")
    for column in ("sold_date", "buyer_sk", "store_sk"):
        if connection.execute(f"""
            SELECT COUNT(*) FROM (SELECT channel, order_id FROM dws_sales_lines GROUP BY channel, order_id
                HAVING COUNT(DISTINCT {column}) + MAX(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) > 1)
        """).fetchone()[0]:
            failures.append("ORDER_HEADER_" + column.upper())
    if connection.execute("""
        SELECT COUNT(*) FROM pipeline_expected_warehouses e LEFT JOIN dwd_warehouse w
        ON e.warehouse_sk=w.bench_key WHERE w.bench_key IS NULL
    """).fetchone()[0]:
        failures.append("EXPECTED_WAREHOUSE_MISSING_DIMENSION")
    if connection.execute("""
        SELECT COUNT(*) FROM pipeline_clock k
        WHERE (SELECT COUNT(DISTINCT CAST(d_date AS DATE)) FROM dwd_date_dim
               WHERE CAST(d_date AS DATE) BETWEEN k.observed_start AND k.report_as_of)
              <> date_diff('day', k.observed_start, k.report_as_of)+1
    """).fetchone()[0]:
        failures.append("CALENDAR_COVERAGE")
    return failures


def validate_controls(value):
    fields = {"clock", "calendar", "expected_warehouses"}
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError("Controls require exactly clock, calendar and expected_warehouses")
    clock, calendar = value["clock"], value["calendar"]
    if not isinstance(clock, dict) or set(clock) != {"report_as_of", "observed_start", "observed_end", "top_k", "stock_max_age_days"}:
        raise ValueError("clock requires all five declared control fields")
    if not isinstance(calendar, dict) or set(calendar) != {"start", "end"}:
        raise ValueError("calendar requires start and end")
    dates = {}
    for key, raw in {**{k: clock[k] for k in ("report_as_of", "observed_start", "observed_end")},
                     "calendar_start": calendar["start"], "calendar_end": calendar["end"]}.items():
        if type(raw) is not str:
            raise ValueError(key + " must be a canonical ISO date")
        parsed = date.fromisoformat(raw)
        if parsed.isoformat() != raw:
            raise ValueError(key + " must be a canonical ISO date")
        dates[key] = parsed
    if not dates["calendar_start"] <= dates["observed_start"] <= dates["report_as_of"] <= dates["observed_end"] <= dates["calendar_end"]:
        raise ValueError("Require calendar_start <= observed_start <= report_as_of <= observed_end <= calendar_end")
    for key, minimum in (("top_k", 1), ("stock_max_age_days", 0)):
        if type(clock[key]) is not int or not minimum <= clock[key] <= (1 << 63) - 1:
            raise ValueError(key + " is outside its BIGINT domain")
    warehouses = value["expected_warehouses"]
    if (not isinstance(warehouses, list) or not warehouses
            or any(type(k) is not int or not 1 <= k <= (1 << 63) - 1 for k in warehouses)
            or len(set(warehouses)) != len(warehouses)):
        raise ValueError("expected_warehouses must contain unique positive integer business keys")
    result = deepcopy(value)
    result["expected_warehouses"] = sorted(warehouses)
    return result


def load_controls(path):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate controls key: " + key)
            result[key] = value
        return result
    return validate_controls(json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique))


def validate_sample_request(config, controls, batches):
    """All syntax/window failures precede JAR inspection or database allocation."""
    if not isinstance(config, DataConfig) or not 1 <= config.example <= 100:
        raise ValueError("Local reference verification requires an explicit bounded example > 0 (1..100)")
    if type(batches) is not int or not 0 <= batches <= 128:
        raise ValueError("batches must be an integer in 0..128")
    controls = validate_controls(controls)
    if batches:
        history_day = config.baseline_window.end.date() - timedelta(days=1)
        if date.fromisoformat(controls["clock"]["report_as_of"]) != history_day:
            raise ValueError("history report_as_of must be " + history_day.isoformat())
        first_day = config.window(1).lookback_start.date()
        last_day = (config.window(batches).end - timedelta(microseconds=1)).date()
        if date.fromisoformat(controls["clock"]["observed_end"]) < last_day:
            raise ValueError("observed_end must cover delta batch " + str(batches) + " through " + last_day.isoformat())
        if not (date.fromisoformat(controls["calendar"]["start"]) <= first_day
                and date.fromisoformat(controls["calendar"]["end"]) >= last_day):
            raise ValueError("calendar must cover every frozen batch window and lookback through " + last_day.isoformat())
    return controls


def sample_report(state):
    errors = verify_snapshot(state, temporal=False)
    if set(state) != set(table_specs()) or not any(state.values()):
        errors.append("Complete history sample requires all 36 tables and cannot be wholly empty")
    temporal = ({"gate": "DWD_EQUIVALENT", "status": "BLOCKED", "error_count": len(errors),
                 "errors": errors, "checked": False, "reason": "SOURCE_ROW_CHECK_FAILED"}
                if errors else temporal_diagnostics(state))
    return {"records": sum(map(len, state.values())), "table_counts": {table: len(rows) for table, rows in state.items()},
            "fk_closure_status": "REJECTED" if errors else "VERIFIED_SAMPLE_ONLY",
            "source_errors": errors, "temporal_report": temporal,
            "oracle": "INDEPENDENT_PYTHON_ROW_AND_TEMPORAL_CHECKS",
            "full_sf_equivalence_verified": False, "business_coverage_verified": False}


def check_control_domain(state, controls):
    start, end = (date.fromisoformat(controls["calendar"][key]) for key in ("start", "end"))
    dates = {row["d_date"] for row in state["date_dim"]}
    if not dates or not min(dates) <= start.isoformat() <= end.isoformat() <= max(dates):
        raise ValueError("Calendar controls exceed the generated history date_dim domain")
    # Bound by actual generated date count before constructing any supplemental range.
    days = (end - start).days + 1
    if days > len(dates) or any((start + timedelta(days=i)).isoformat() not in dates for i in range(days)):
        raise ValueError("Generated history calendar does not cover every declared date")
    warehouses = {java_business_number(row["wrhs_warehouse_id"]) for row in state["s_warehouse"]}
    if not set(controls["expected_warehouses"]) <= warehouses:
        raise ValueError("Declared warehouses are absent from the generated history domain")
    return {"calendar_dates": days, "expected_warehouses": len(controls["expected_warehouses"]), "source_rows_added": 0}


def _bounded_state(state):
    size = 0
    for rows in state.values():
        for row in rows:
            size += len(json.dumps(row, ensure_ascii=False, allow_nan=False).encode("utf-8"))
            if size > MAX_SAMPLE_BYTES:
                raise ValueError("Local reference source exceeds the existing 128 MiB sample bound")
    return state


def prepare_sample_inputs(config, jar, controls):
    controls = validate_sample_request(config, controls, 0)
    started = time.monotonic()
    artifact = java.artifact_fingerprint(config, jar)
    metadata = java.metadata(config, jar)
    state = _bounded_state(java.local_history(config, jar))
    verify_snapshot(state, temporal=True, raise_on_error=True)
    reference_checks = check_control_domain(state, controls)
    if java.artifact_fingerprint(config, jar) != artifact:
        raise ValueError("Artifact changed during input preparation")
    return state, {"controls": controls, "controls_sha256": digest(controls), "source_sha256": digest(state),
                   "config_fingerprint": config.fingerprint(), "artifact": artifact,
                   "metadata_sha256": digest(metadata), "sample_report": sample_report(state),
                   "reference_checks": reference_checks, "preparation_seconds": time.monotonic() - started,
                   "scope": "FUNCTIONAL_SAMPLE", "business_coverage_verified": False,
                   "coverage_note": "Dense dates and declared warehouses do not make sampled facts complete"}


@contextmanager
def _transaction(connection):
    connection.execute("BEGIN TRANSACTION")
    try:
        yield
        connection.execute("COMMIT")
    except BaseException as failure:
        try:
            connection.execute("ROLLBACK")
        except Exception as rollback_failure:
            # DuckDB can already have rolled back a failed COMMIT. Preserve the
            # original error instead of replacing it with 'no transaction active'.
            raise failure from rollback_failure
        raise


def load_inputs(connection, state, controls):
    controls = validate_controls(controls)
    if set(state) != set(table_specs()):
        raise ValueError("Reference inputs require all 36 source tables")
    _bounded_state(state)
    if any(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0] for table in table_specs()):
        raise ValueError("Input loading requires empty source tables")
    with _transaction(connection):
        for table, rows in state.items():
            insert_rows(connection, table, rows)
        connection.execute("DELETE FROM pipeline_clock")
        connection.execute("DELETE FROM pipeline_expected_warehouses")
        insert_rows(connection, "pipeline_clock", [controls["clock"]])
        insert_rows(connection, "pipeline_expected_warehouses", [{"warehouse_sk": k} for k in controls["expected_warehouses"]])


def _ordered_state(state):
    return {table: sorted(rows, key=lambda row: schema.row_key(table, row)) for table, rows in sorted(state.items())}


def source_snapshot(connection):
    state = {}
    for table, spec in table_specs().items():
        names = [column["name"] for column in spec["columns"]]
        columns = ", ".join('"' + name + '"' for name in names)
        state[table] = [schema.validate_row(table, dict(zip(names, row)))
                        for row in connection.execute(f'SELECT {columns} FROM "{table}"').fetchall()]
    return _ordered_state(_bounded_state(state))


def apply_source_operations(connection, operations):
    """Transactional full beforeimages; business legality additionally needs preflight."""
    specs, seen = table_specs(), {}
    counts = {"applied": 0, "already_after": 0}
    with _transaction(connection):
        for op in operations:
            if not isinstance(op, Operation) or op.table not in specs:
                raise ValueError("Unknown source operation/table")
            spec = specs[op.table]
            identity = (op.table, op.key)
            if identity in seen and seen[identity] != op.op_id:
                raise ValueError("Conflicting operations for the same source key")
            seen[identity] = op.op_id
            images = []
            for image in (op.before, op.after):
                typed = None if image is None else schema.validate_row(op.table, dict(image))
                if typed is not None and (schema.row_key(op.table, typed) != op.key or typed != image):
                    raise ValueError("Operation image is noncanonical or has a different primary key")
                images.append(typed)
            before, after = images
            if before is None and after is None:
                raise ValueError("Operation requires a beforeimage or afterimage")
            if spec.get("group") == "static" and before != after:
                raise ValueError("Frozen static source tables cannot be changed")
            if (op.table in SCD_TABLES or spec.get("immutable")) and (after is None or before is not None and before != after):
                raise ValueError("Historical/immutable source rows cannot be overwritten or deleted")
            names = [column["name"] for column in spec["columns"]]
            columns = ", ".join('"' + name + '"' for name in names)
            predicate = " AND ".join('"' + key + '" = ?' for key in spec["primary_key"])
            key_image = before if before is not None else after
            parameters = [key_image[key] for key in spec["primary_key"]]
            select = f'SELECT {columns} FROM "{op.table}" WHERE {predicate}'

            def current_image():
                rows = connection.execute(select, parameters).fetchall()
                if len(rows) > 1:
                    raise ValueError("Duplicate source primary key: " + op.table)
                return schema.validate_row(op.table, dict(zip(names, rows[0]))) if rows else None

            current = current_image()
            if current == after:
                counts["already_after"] += 1
                continue
            if current != before:
                raise ValueError("Source before/after conflict (third state): " + op.table + "/" + op.key)
            if after is None:
                connection.execute(f'DELETE FROM "{op.table}" WHERE {predicate}', parameters)
            elif before is None:
                placeholders = ", ".join("?" for _ in names)
                connection.execute(f'INSERT INTO "{op.table}" ({columns}) VALUES ({placeholders})', [after[name] for name in names])
            else:
                assignments = ", ".join('"' + name + '" = ?' for name in names)
                connection.execute(f'UPDATE "{op.table}" SET {assignments} WHERE {predicate}', [after[name] for name in names] + parameters)
            if current_image() != after:
                raise ValueError("Source DML did not preserve the exact afterimage: " + op.table)
            counts["applied"] += 1
    return counts


def _freeze(value):
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, dict):
        return ("struct", tuple((key, _freeze(item)) for key, item in sorted(value.items())))
    if isinstance(value, float) and math.isnan(value):
        return ("float", "nan")
    return value


def output_snapshot(connection, sql_by_name):
    return {name: Counter(_freeze(row) for row in connection.execute(f'SELECT * FROM "{name}"').fetchall())
            for name in sorted(sql_by_name)}


def output_changes(previous, current):
    """Structural bag multiplicities, not platform CDC or maintenance costs."""
    return {name: {"inserted": sum((bag - previous.get(name, Counter())).values()),
                   "deleted": sum((previous.get(name, Counter()) - bag).values())} for name, bag in current.items()}


def _fetch(connection, name):
    result = connection.execute(f'SELECT * FROM "{name}"')
    names = [column[0] for column in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]


def _exact_buyers(connection):
    result = connection.execute(adapt_sql(EXACT_BUYERS_SQL))
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def local_semantics(connection, previous=None):
    """Local invariants do not certify paired FULL/INCR equivalence."""
    reports = {}
    nodes = load_workload()["nodes"]
    for node in nodes:
        name, semantics = node["name"], node["result_semantics"]
        rows = _fetch(connection, name)
        if semantics == "approximate":
            result = validate_node(node, rows, rows, oracle=_exact_buyers(connection))
            result["assessment_scope"] = "LOCAL_ESTIMATE_VS_EXACT_CARDINALITY"
            if result["comparison_status"] not in SUCCESSFUL_COMPARISONS:
                raise ValueError(name + ": " + result.get("comparison_error", result["comparison_status"]))
        elif semantics in CLOCK_SEMANTICS:
            result = validate_node(node, rows, rows)
        else:
            result = {"comparison_status": "LOCAL_INVARIANTS_ONLY"}
            if previous is not None:
                candidates = None
                if semantics in SELECTION_INPUTS:
                    source = SELECTION_INPUTS[semantics]
                    candidates = {"left": previous[source], "right": _fetch(connection, source)}
                result = validate_node(node, previous[name], rows, candidates=candidates)
        reports[name] = result
    # Check set and tie invariants on each current result without claiming clock alignment.
    for name, candidates in (("dws_recent_customer_items", None),
                             ("ads_recent_customer_top10", _fetch(connection, "dws_recent_customer_items"))):
        node = next(node for node in nodes if node["name"] == name)
        rows = _fetch(connection, name)
        invariant = validate_local_invariant(node, rows, candidates=candidates)
        reports[name]["local_invariant_status"] = invariant["invariant_status"]
        if invariant["invariant_status"] == "FAILED":
            raise ValueError(name + ": " + invariant["invariant_error"])
    for node in nodes:
        semantics = node["result_semantics"]
        if semantics in SELECTION_INPUTS:
            invariant = validate_local_invariant(node, _fetch(connection, node["name"]),
                                                 candidates=_fetch(connection, SELECTION_INPUTS[semantics]))
            reports[node["name"]]["local_invariant_status"] = invariant["invariant_status"]
            if "selection_coverage" in invariant:
                reports[node["name"]]["selection_coverage"] = invariant["selection_coverage"]
            if invariant["invariant_status"] == "FAILED":
                raise ValueError(node["name"] + ": " + invariant["invariant_error"])
    return reports


def _set_clock(connection, day, controls):
    previous = connection.execute("SELECT report_as_of FROM pipeline_clock").fetchall()
    if len(previous) != 1 or not previous[0][0] <= day <= date.fromisoformat(controls["clock"]["observed_end"]):
        raise ValueError("Clock advance exceeds declared observed_end or moves backwards")
    connection.execute("UPDATE pipeline_clock SET report_as_of = ?", [day])
    return "UNCHANGED" if previous[0][0] == day else "CLOCK_ADVANCE"


def verify_sample(config, jar, controls, batches):
    """Generate history and the actual config's delta prefix, checking all 36/72 tables.

    No defaults select a second CDC policy; zero budgets remain legal zero deltas.
    Independent Java snapshot checks source application, not SQL business correctness.
    """
    controls = validate_sample_request(config, controls, batches)
    started = time.monotonic()
    state, preparation = prepare_sample_inputs(config, jar, controls)
    artifact = preparation["artifact"]
    metadata = java.metadata(config, jar)
    counts = {group: metadata["history_business_counts"][group] for group in config.groups}
    report = {"version": "workload-reference-v1", "scope": "FUNCTIONAL_SAMPLE", "example": config.example,
              "config": config.to_dict(), "config_fingerprint": config.fingerprint(), "input_preparation": preparation,
              "artifact_before": artifact, "business_batch_count": batches, "history_business_counts": counts,
              "execution_mode": "LOCAL_DUCKDB_FULL_RECOMPUTE", "actual_ivm_tested": False,
              "time_semantics": "PIPELINE_CLOCK_DAY_BOUNDARY_SIMULATION",
              "business_coverage_verified": False, "full_sf_equivalence_verified": False,
              "benchmark_ready": False, "performance_benchmark": False, "speedup_claimed": False,
              "output_comparison": "Structural row bags; changes are not engine CDC cost",
              "output_oracle": "Local invariants and repeatability, not independent SQL correctness or IVM equivalence",
              "approximate_local_substitutes": [{"id": n["id"], "name": n["name"], "estimator": "local different estimator",
                  "local_numerical_oracle": True, "exact_correctness_claimed": False} for n in CONTRACT["ads"]
                  if n.get("result_semantics") == "approximate"], "steps": []}
    connection = connect()
    try:
        create_inputs(connection)
        load_inputs(connection, state, controls)
        workload = load_workload()
        sql_by_name, waves = workload["queries"], workload["waves"]
        report["workload_sha256"] = workload["workload_sha256"]
        previous_outputs, previous_source = {}, None

        def checkpoint(name, expected, *, delta=None, application=None, time_mode="UNCHANGED"):
            nonlocal previous_outputs, previous_source
            actual = source_snapshot(connection)
            verify_snapshot(actual, temporal=True, raise_on_error=True)
            if actual != _ordered_state(expected):
                raise ValueError(name + ": database source differs from independent reference snapshot")
            failures = source_errors(connection) + control_errors(connection)
            if failures:
                raise ValueError(name + ": " + ", ".join(failures))
            schemas = execute(connection, sql_by_name, waves, prefixes=("dwd_", "dws_", "ads_", "pipeline_"))
            if set(schemas) != set(sql_by_name):
                raise ValueError("Full reference execution skipped queries")
            failures = output_errors(connection)
            if failures:
                raise ValueError(name + ": " + ", ".join(failures))
            if source_snapshot(connection) != actual:
                raise ValueError("SQL recomputation changed source inputs")
            outputs = output_snapshot(connection, sql_by_name)
            semantics = local_semantics(connection)
            changes = output_changes(previous_outputs, outputs)
            source_hash = digest(actual)
            control_input = deepcopy(controls)
            control_input["clock"] = {key: value.isoformat() if isinstance(value, date) else value
                                      for key, value in _fetch(connection, "pipeline_clock")[0].items()}
            control_input["expected_warehouses"] = sorted(row[0] for row in connection.execute(
                "SELECT warehouse_sk FROM pipeline_expected_warehouses").fetchall())
            report_day = date.fromisoformat(control_input["clock"]["report_as_of"])
            simulated_date = report_day + timedelta(days=1)
            report["steps"].append({"name": name, "status": "PASSED", "batch_id": delta.batch_id if delta else 0,
                "plan_id": delta.plan_id if delta else None, "window": deepcopy(delta.window) if delta else None,
                "delta_physical_counts": delta.physical_counts if delta else {},
                "delta_logical_counts": deepcopy(delta.logical_counts) if delta else {},
                "delta_operation_count": len(delta.operations) if delta else 0, "application": application,
                "source_sha256": source_hash, "source_unchanged": source_hash == previous_source if previous_source else None,
                "temporal_verified": True, "preflight_matched": True if delta else None,
                "snapshot_matched": True if delta else None, "source_table_count": len(actual),
                "query_count": len(schemas), "query_row_counts": {query: sum(bag.values()) for query, bag in outputs.items()},
                "query_changes": changes, "total_changed_queries": sum(any(values.values()) for values in changes.values()),
                "node_semantics": semantics, "time_mode": time_mode,
                "report_as_of": report_day.isoformat(), "controls_sha256": digest(control_input),
                "simulated_current_date": simulated_date.isoformat(),
                "simulated_current_timestamp": datetime.combine(simulated_date, datetime.min.time()).isoformat()})
            previous_outputs, previous_source = outputs, source_hash
            return actual

        current = checkpoint("history", state)
        for batch_id in range(1, batches + 1):
            if java.artifact_fingerprint(config, jar) != artifact:
                raise ValueError("Artifact changed before batch planning")
            delta = plan_delta(config, current, counts, batch_id, jar)
            expected = _ordered_state(preflight(current, delta.operations, temporal=True))
            reference = _ordered_state(apply_reference(current, delta.operations))
            snapshot = _ordered_state(_bounded_state(java.local_snapshot(config, jar, batch_id)))
            verify_snapshot(snapshot, temporal=True, raise_on_error=True)
            if expected != reference or reference != snapshot:
                raise ValueError("Preflight/reference/independent Java snapshot mismatch")
            last_day = (config.window(batch_id).end - timedelta(microseconds=1)).date()
            if any(date.fromisoformat(op.after["gmt_modified"][:10]) > last_day
                   for op in delta.operations if op.after is not None and "gmt_modified" in op.after):
                raise ValueError("Source modification exceeds its batch window")
            time_mode = _set_clock(connection, last_day, controls)
            application = apply_source_operations(connection, delta.operations)
            current = checkpoint(f"batch_{batch_id}", snapshot, delta=delta, application=application, time_mode=time_mode)
        report["artifact_after"] = java.artifact_fingerprint(config, jar)
        if report["artifact_after"] != artifact:
            raise ValueError("Artifact changed during reference verification")
        report.update(artifact_unchanged=True, functional_passed=True, status="PASSED",
                      source_business_verified=True, delta_snapshot_verified=bool(batches),
                      snapshot_verified_batches=list(range(1, batches + 1)), workload_functional_verified=True,
                      elapsed_seconds=time.monotonic() - started,
                      query_count=len(sql_by_name),
                      coverage_gaps=["Bounded example is not full-scale business coverage",
                          "DuckDB is a reference, not an IVM platform",
                          "Local estimator accuracy does not certify a platform's approximate estimator",
                          "Day-boundary time simulation does not certify built-in wall-clock maintenance"])
        unexercised = [name for name in ("dwd_recent_store_sales", "dws_recent_customer_items", "ads_recent_customer_top10")
                       if not any(step["query_row_counts"][name] for step in report["steps"])]
        if unexercised:
            report["coverage_gaps"].append("Unexercised recent nodes: " + ", ".join(unexercised))
        unexercised_choices = [node["name"] for node in workload["nodes"]
            if node["result_semantics"] in SELECTION_INPUTS and not any(
                step["node_semantics"][node["name"]]["selection_coverage"]["multiple_candidate_groups"]
                for step in report["steps"])]
        if unexercised_choices:
            report["coverage_gaps"].append("Unexercised nonunique selections: " + ", ".join(unexercised_choices))
        json.dumps(report, allow_nan=False)
        return report
    finally:
        connection.close()
