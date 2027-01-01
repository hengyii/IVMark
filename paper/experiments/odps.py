# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Concrete MaxCompute experiment actions; all source SQL belongs here."""
from __future__ import annotations
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timezone
from hashlib import sha256
from itertools import islice
from math import isfinite
from time import monotonic
from urllib.parse import urlencode, urlsplit
from ivmark.data import codec, schema
from ivmark.data.config import DataConfig, integer
from ivmark.data.model import canonical, digest
from ivmark.workload.rewrite import rewrite
from ivmark.workload.validation import parse_bag_result
from .journal import JournalError, LocalWriterResourceJournal

MAX_SQL_BYTES = 1024 * 1024
MAX_UNION_ROWS = 128
CDC_PROPERTIES = frozenset({"transactional", "write.bucket.num", "acid.data.retain.hours"})
MAX_LINE_BYTES = codec.MAX_LINE_BYTES
_FROZEN_UPLOAD_WORKERS = 8
_FROZEN_UPLOAD_BLOCK_BYTES = 16 * 1024 ** 2
_FROZEN_GATEWAY_BACKOFF_SECONDS = 15 * 60
NULL = codec.NULL
_STRING_PATTERN = r"\A(?:[^\\|\x00-\x1f\x7f-\x9f]|\\[\\pnrt])*\z"
sql = sys.modules[__name__]
_checked_request = codec._checked_request
_layout = codec._layout

def _tag(request_id: str, statement: str) -> str:
    """保留既有请求标记字节；提交与恢复必须使用同一算法，不改 SQL 指纹。"""
    if type(request_id) is not str or not request_id:
        raise ValueError("jobs.submit 需要非空字符串 request_id")
    return "-- ods-request-sha256=" + digest(request_id) + "\n" + statement


def logview_url(target, instance_id: str) -> str:
    """Give readers an access-controlled link without issuing a bearer token."""
    from .common import checked_odps_target

    target = checked_odps_target(target)
    if not isinstance(instance_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', instance_id):
        raise ValueError('Invalid MaxCompute instance ID')
    endpoint = target['endpoint']
    public = urlsplit(endpoint).hostname.endswith(('.aliyun.com', '.alibabacloud.com'))
    host = 'logview.aliyun.com' if public else os.environ.get('MC_INTERNAL_LOGVIEW_HOST', 'logview.aliyun.com')
    return f'https://{host}/logview/?' + urlencode({'h': endpoint, 'p': target['project'], 'i': instance_id})


def identifier(value: str) -> str:
    if type(value) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,127}", value):
        raise ValueError("ODPS 标识符必须为至多128字节的字母开头名称")
    return "`" + value + "`"


def literal(value: str) -> str:
    if type(value) is not str:
        raise ValueError("SQL 字符串必须为 str")
    value.encode("utf-8")
    escapes = {"\\": "\\\\", "'": "\\'", "\n": "\\n", "\r": "\\r", "\t": "\\t", "\b": "\\b", ";": "\\;"}
    if any(ord(c) < 32 and c not in escapes for c in value):
        raise ValueError("SQL_LITERAL_BLOCKED: 尚未验证此控制字符的无损 SQL 编码")
    return "'" + "".join(escapes.get(c, c) for c in value) + "'"


def checked(statement: str) -> str:
    if len(statement.encode("utf-8")) > MAX_SQL_BYTES:
        raise ValueError("SQL_SIZE_BLOCKED: 单条 SQL 超过保守的1MiB限制")
    return statement


def properties(values: Mapping) -> dict:
    if not isinstance(values, Mapping) or any(type(k) is not str or type(v) is not str
                                              for k, v in values.items()):
        raise ValueError("table_properties 必须是字符串映射")
    if set(values) - CDC_PROPERTIES:
        raise ValueError("CDC_PROPERTIES_BLOCKED: 包含尚未验证的表属性")
    if values.get("transactional") != "true":
        raise ValueError("CDC_PROPERTIES_BLOCKED: 必须显式传入 transactional=true")
    if "write.bucket.num" not in values:
        raise ValueError("CDC_PROPERTIES_BLOCKED: 必须显式传入 write.bucket.num")
    for name in ("write.bucket.num", "acid.data.retain.hours"):
        if name in values and not re.fullmatch(r"[1-9][0-9]*", values[name]):
            raise ValueError("CDC_PROPERTIES_BLOCKED: 桶数/保留小时必须为正整数文本")
    return dict(values)


def hints(values: Mapping) -> dict:
    """仅接受普通无凭据标量，禁止改变寻址、资源、执行模式和默认建表属性。"""
    if not isinstance(values, Mapping):
        raise ValueError("hints 必须为映射")
    forbidden = ("secret", "token", "password", "credential", "access", "endpoint",
                 "project", "schema", "resources", "submit.mode", "default.table", "transactional")
    for key, value in values.items():
        if (type(key) is not str or not re.fullmatch(r"odps\.[A-Za-z0-9_.]+", key)
                or any(word in key.lower() for word in forbidden)
                or type(value) is not str or not re.fullmatch(r"[A-Za-z0-9_.+,-]+", value)):
            raise ValueError("HINT_BLOCKED: 非法或可能包含凭据/隐式副作用的 hint")
    result = dict(values)
    for key in ("odps.sql.type.system.odps2", "odps.sql.decimal.odps2"):
        if key in result and result[key] != "true":
            raise ValueError("ODS 必须启用2.0精确类型")
        result[key] = "true"
    return result


def create_table(name, columns, comment, primary_key=(), table_properties=None):
    definitions = [identifier(c["name"]) + " " + c["type"]
                   + (" NOT NULL" if not c["nullable"] else "") for c in columns]
    if primary_key:
        definitions.append("PRIMARY KEY (" + ", ".join(map(identifier, primary_key)) + ")")
    statement = "CREATE TABLE " + identifier(name) + " (\n  " + ",\n  ".join(definitions) + ")\nCOMMENT " + literal(comment)
    if table_properties:
        statement += "\nTBLPROPERTIES (" + ", ".join(
            literal(k) + "=" + literal(v) for k, v in sorted(table_properties.items())) + ")"
    return checked(statement + ";")


def select_rows(name, columns):
    return "SELECT " + ", ".join(identifier(c["name"]) for c in columns) + " FROM " + identifier(name) + ";"


def typed_value(column, value):
    kind = column["type"]
    if value is None:
        expression = "NULL"
    elif kind == "BIGINT":
        # 字符串直转 BIGINT，包含最小负数，不经由浮点/默认 INT 常量。
        expression = literal(str(value))
    else:
        expression = literal(value)
    return "CAST(" + expression + " AS " + kind + ")"


def row_select(columns, row):
    return "SELECT " + ", ".join(typed_value(c, row[c["name"]]) + " AS " + identifier(c["name"])
                                 for c in columns)


def load_chunks(name, columns, rows):
    """按行数及 UTF-8 SQL 字节双限分片；单行超限明确阻止。"""
    prefix = "INSERT INTO TABLE " + identifier(name) + "\n"
    parts, size = [], len(prefix.encode("utf-8")) + 1
    for row in rows:
        part = row_select(columns, row)
        width = len(part.encode("utf-8")) + len("\nUNION ALL\n")
        if len((prefix + part + ";").encode("utf-8")) > MAX_SQL_BYTES:
            raise ValueError("SQL_SIZE_BLOCKED: 单行无法安全装入 SQL")
        if parts and (len(parts) >= MAX_UNION_ROWS or size + width > MAX_SQL_BYTES):
            yield checked(prefix + "\nUNION ALL\n".join(parts) + ";")
            parts, size = [], len(prefix.encode("utf-8")) + 1
        parts.append(part)
        size += width
    if parts:
        yield checked(prefix + "\nUNION ALL\n".join(parts) + ";")

def columns(value):
    """Typed ODPS stage columns; pure DAT has no stage control schema."""
    value = _checked_request(value)
    if value["action"] == "metadata":
        return [{"name": "document", "type": "STRING", "nullable": False}]
    if value["framing"] != "records":
        raise ValueError("ODPS staging requires records framing")
    return [{"name": "record_kind", "type": "STRING", "nullable": True},
            {"name": "shard_id", "type": "BIGINT", "nullable": True},
            {"name": "record_count", "type": "BIGINT", "nullable": True}] + [
                {**c, "nullable": True} for c in schema._spec(value["table"])["columns"]]


def _transform_command(resource, action, stream=False):
    if type(resource) is not str or not resource.endswith(".jar"):
        raise ValueError("Expected a JAR resource")
    sql.identifier(resource[:-4])
    return ("java -cp " + resource + " com.aliyun.odps.ivmark.engine.DataGenerator "
            + action + " --input -" + (" --stream" if stream else ""))


def _cell_sql(cell, kind):
    """One-pass inverse: protect escaped backslashes before expanding other escapes."""
    null = cell + " = " + sql.literal(NULL)
    if kind == "STRING":
        valid = "(" + null + " OR " + cell + " RLIKE " + sql.literal(_STRING_PATTERN) + ")"
        part = "part"
        for code, character in (("p", "|"), ("n", "\n"), ("r", "\r"), ("t", "\t")):
            part = "REPLACE(" + part + ", " + sql.literal("\\" + code) + ", " + sql.literal(character) + ")"
        expression = ("ARRAY_JOIN(TRANSFORM(SPLIT(" + cell + ", " + sql.literal(r"\\\\")
                      + ", false), part -> " + part + "), " + sql.literal("\\") + ")")
    elif kind == "BIGINT":
        pattern = r"\A(?:0|-?[1-9][0-9]{0,18})\z"
        scalar = ("CASE WHEN " + cell + " RLIKE " + sql.literal(pattern)
                  + " THEN CAST(" + cell + " AS DECIMAL(38,0)) BETWEEN -9223372036854775808 AND 9223372036854775807 ELSE false END")
        valid = "(" + null + " OR (" + scalar + "))"
        expression = "CAST(" + cell + " AS BIGINT)"
    else:
        precision, scale = map(int, re.fullmatch(r"DECIMAL\(([0-9]+),([0-9]+)\)", kind).groups())
        whole = "(?:0|[1-9][0-9]{0," + str(precision - scale - 1) + "})" if precision > scale else "0"
        pattern = r"\A-?" + whole + (r"\.[0-9]{" + str(scale) + "}" if scale else "") + r"\z"
        negative_zero = "-0" + ("." + "0" * scale if scale else "")
        valid = ("(" + null + " OR (" + cell + " RLIKE " + sql.literal(pattern)
                 + " AND " + cell + " <> " + sql.literal(negative_zero) + "))")
        expression = "CAST(" + cell + " AS " + kind + ")"
    # Invalid scalars invalidate record_kind so nullable casts cannot hide bad data.
    decoded = "CASE WHEN " + null + " THEN NULL WHEN " + valid + " THEN " + expression + " ELSE NULL END"
    return decoded, valid


def _transform_select(command, value, fields, source=None):
    if source is None:
        source = "FROM (SELECT " + sql.literal(canonical(value)) + " AS payload) invocation"
    # Reserved SOH disables serde backslash unescaping without colliding with DAT or JSON.
    if value["action"] == "metadata":
        return ("SELECT TRANSFORM(payload) USING " + sql.literal(command)
                + " AS (document STRING)\nROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' ESCAPED BY '\\001'\n" + source)
    # Keep raw DAT text intact; platform serde preservation requires cloud acceptance.
    raw = ("SELECT TRANSFORM(payload) USING " + sql.literal(command) + " AS (wire_line STRING)\n"
           + "ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' ESCAPED BY '\\001'\n" + source)
    tokens = "SELECT wire_line, SPLIT(wire_line, '[|]', false) AS cells FROM (" + raw + ") raw_lines"
    count = len(fields)
    expressions, valid = [], ["wire_line IS NOT NULL", "SUBSTR(wire_line,1,1) <> " + sql.literal("\ufeff"),
                             "LENGTH(CAST(wire_line AS BINARY)) + 1 <= " + str(MAX_LINE_BYTES),
                             "SIZE(cells) = " + str(count + 1), "cells[" + str(count) + "] = ''",
                             "SUBSTR(wire_line,-1) = '|'" ]
    for index, field in enumerate(fields):
        decoded, checked = _cell_sql("cells[" + str(index) + "]", field["type"])
        expressions.append(decoded)
        valid.append(checked)
    checked = "SELECT cells, (" + " AND ".join(valid) + ") AS wire_valid FROM (" + tokens + ") tokenized"
    selected = ["CASE WHEN wire_valid THEN " + expressions[0] + " ELSE NULL END AS `record_kind`"]
    selected.extend(expression + " AS " + sql.identifier(field["name"])
                    for expression, field in zip(expressions[1:], fields[1:]))
    return "SELECT " + ", ".join(selected) + "\nFROM (" + checked + ") wire"


def transform_sql(target, resource, value):
    value = _checked_request(value)
    relation = sql.identifier(target)
    command = _transform_command(resource, value["action"])
    selected = _transform_select(command, value, columns(value))
    prefix = "" if value["action"] == "metadata" else "INSERT OVERWRITE TABLE " + relation + "\n"
    return sql.checked(prefix + selected + ";")


def transform_shards_sql(target, resource, value):
    value = _checked_request(value)
    relation = sql.identifier(target)
    if value["action"] == "metadata" or value["shard"] != 0:
        raise ValueError("Sharded transforms require a data request starting at shard zero")
    if value["shards"] == 1:
        return transform_sql(target, resource, value)
    command = _transform_command(resource, value["action"], stream=True)
    inputs = ["SELECT " + sql.literal(canonical(dict(value, shard=shard)))
              + " AS payload, CAST(" + str(shard) + " AS BIGINT) AS shard_id"
              for shard in range(value["shards"])]
    source = "FROM (SELECT payload FROM (" + "\nUNION ALL\n".join(inputs) + ") requests DISTRIBUTE BY shard_id) invocation"
    selected = _transform_select(command, value, columns(value), source)
    return sql.checked("INSERT OVERWRITE TABLE " + relation + "\n" + selected + ";")


def validate_stage_sql(target, table, *, action="delta", shards=1, shard=0, expected_counts=None):
    """Four counts for consecutive staged shards, not the request's total shard domain."""
    _layout(action, "records")
    integer(shards, "shards", 1, 128)
    integer(shard, "shard", 0, 128 - shards)
    expected = ''
    if expected_counts is not None:
        if len(expected_counts) != shards:
            raise ValueError('Manifest shard count differs from the stage request')
        for count in expected_counts:
            integer(count, 'expected shard records', 0, codec.MAX_BIGINT)
        cases = ' '.join(f'WHEN {i} THEN {count}' for i, count in enumerate(expected_counts, shard))
        expected = f' OR actual<>CASE shard_id {cases} ELSE -1 END'
    relation = sql.identifier(target)
    spec = schema._spec(table)
    present = " OR ".join(sql.identifier(c["name"]) + " IS NOT NULL" for c in spec["columns"])
    required = " OR ".join(sql.identifier(c["name"]) + " IS NULL" for c in spec["columns"] if not c["nullable"]) or "false"
    if action == "delta":
        allowed = "('I')" if spec.get("scd") or spec.get("immutable") else "('I','U')" if table == "s_inventory" else "('I','U','D')"
        data = "record_kind IN " + allowed
        if any(c["name"] == "op_type" for c in spec["columns"]):
            if spec.get("scd"):
                required += " OR op_type NOT IN ('I','U','D')"
            else:
                required += " OR (record_kind IN ('I','U') AND op_type<>record_kind)"
    else:
        data = "record_kind='R'"
        if action == "history" and any(c["name"] == "batch_id" for c in spec["columns"]):
            required += " OR batch_id<>0 OR op_type<>'I'"
    invalid = ("record_kind IS NULL OR NOT (" + data + " OR record_kind='C')"
               + " OR shard_id IS NULL OR shard_id<" + str(shard) + " OR shard_id>=" + str(shard + shards)
               + " OR ((" + data + ") AND (record_count IS NOT NULL OR " + required + "))"
               + " OR (record_kind='C' AND (record_count IS NULL OR record_count<0 OR " + present + "))")
    return sql.checked("WITH per_shard AS (SELECT shard_id, COALESCE(SUM(IF(" + data + ",1,0)),0) AS actual, "
                       "COALESCE(SUM(IF(record_kind='C',1,0)),0) AS receipts, "
                       "COALESCE(SUM(IF(record_kind='C',record_count,0)),0) AS declared, "
                       "COALESCE(SUM(IF(COALESCE((" + invalid + "),true),1,0)),0) AS invalid "
                       "FROM " + relation + " GROUP BY shard_id) "
                       "SELECT COALESCE(SUM(actual),0), COALESCE(SUM(receipts),0), COALESCE(SUM(declared),0), "
                       "COALESCE(SUM(invalid),0) + COALESCE(SUM(IF(receipts<>1 OR actual<>declared" + expected + ",1,0)),0) "
                       "+ ABS(COUNT(*) - " + str(shards) + ") FROM per_shard;")


def duplicate_keys_sql(staging, table, *, action="delta"):
    if action not in ("delta", "history", "snapshot"):
        raise ValueError("Unknown direct stream action")
    spec = schema.table_specs()[table]
    keys = ", ".join(sql.identifier(k) for k in spec["primary_key"])
    predicate = " WHERE record_kind IN ('I','U','D')" if action == "delta" else " WHERE record_kind='R'"
    return sql.checked("SELECT COUNT(*) FROM (SELECT " + keys + " FROM " + sql.identifier(staging) + predicate
                       + " GROUP BY " + keys + " HAVING COUNT(*)<>1) duplicates;")


def apply_sql(target, staging, table):
    spec = schema.table_specs()[table]
    names = [c["name"] for c in spec["columns"]]
    keys = spec["primary_key"]
    on = " AND ".join("t." + sql.identifier(k) + "=s." + sql.identifier(k) for k in keys)
    statement = ("MERGE INTO " + sql.identifier(target) + " t USING (SELECT * FROM " + sql.identifier(staging)
                 + " WHERE record_kind IN ('I','U','D')) s ON " + on + "\n")
    if not spec.get("scd") and not spec.get("immutable"):
        assignments = ", ".join("t." + sql.identifier(n) + "=s." + sql.identifier(n) for n in names if n not in keys)
        if table != "s_inventory":
            statement += "WHEN MATCHED AND s.record_kind='D' THEN DELETE\n"
        statement += "WHEN MATCHED AND s.record_kind='U' THEN UPDATE SET " + assignments + "\n"
    statement += "WHEN NOT MATCHED AND s.record_kind='I' THEN INSERT (" + ", ".join(sql.identifier(n) for n in names)
    statement += ") VALUES (" + ", ".join("s." + sql.identifier(n) for n in names) + ");"
    return sql.checked(statement)


def baseline_load_sql(target, staging, table):
    """Load once into a fresh source; the host must verify the target is empty."""
    spec = schema.table_specs()[table]
    selected = ", ".join(sql.identifier(c["name"]) for c in spec["columns"])
    return sql.checked("INSERT INTO TABLE " + sql.identifier(target) + "\nSELECT " + selected
                       + " FROM " + sql.identifier(staging) + " WHERE record_kind='R';")


def target_conflicts_sql(target, staging, table):
    spec = schema.table_specs()[table]
    on = " AND ".join("t." + sql.identifier(k) + "=s." + sql.identifier(k) for k in spec["primary_key"])
    absent = "t." + sql.identifier(spec["primary_key"][0]) + " IS NULL"
    return sql.checked("SELECT COUNT(*) FROM " + sql.identifier(staging) + " s LEFT JOIN " + sql.identifier(target)
                       + " t ON " + on + " WHERE (s.record_kind='I' AND NOT (" + absent + ")) "
                       "OR (s.record_kind IN ('U','D') AND " + absent + ");")

def verify_mv_primary_key(table, keys):
    """Read the declared PK, not column nullability (which may remain nullable)."""
    table.reload_extend_info()
    actual = table.primary_key or []
    actual = [key.strip() for key in actual.split(",")] if isinstance(actual, str) else list(actual)
    if actual != list(keys):
        raise ValueError("MV primary key metadata differs from frozen plan")


def refresh_history_sql(mv_name, submitted_job_id, submitted_at):
    sql.identifier(mv_name)
    if not isinstance(submitted_job_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", submitted_job_id):
        raise ValueError("Refresh history requires the exact submitted instance ID")
    if not isinstance(submitted_at, str) or datetime.strptime(submitted_at, "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d %H:%M:%S") != submitted_at:
        raise ValueError("Refresh submission time must be canonical UTC YYYY-MM-DD HH:MM:SS")
    return ("SELECT instance_id, refresh_mode, refresh_mode_reason_code, refresh_mode_reason, state, "
            "error_message, refresh_start_time, refresh_end_time "
            f"FROM Delta_Live_MV_Refresh_History({sql.literal(mv_name)}) "
            f"WHERE instance_id = {sql.literal(submitted_job_id)} "
            f"AND refresh_start_time >= {sql.literal(submitted_at)} "
            "ORDER BY refresh_start_time DESC LIMIT 1;")


def classify_refresh(requested_mode, record, submitted_job_id):
    if requested_mode not in ("INCREMENTAL", "FULL"):
        raise ValueError("Unknown requested refresh mode")
    if not record or record.get("instance_id") != submitted_job_id:
        return "EVIDENCE_MISSING"
    if record.get("state") == "FAILED" or str(record.get("error_message") or "").strip():
        return "FAILED"
    if record.get("state") != "TERMINATED":
        return "NOT_TERMINAL"
    actual = str(record.get("refresh_mode") or "").upper()
    if actual == "NO_DATA":
        return "NO_DATA"  # A no-op, never proof of incremental maintenance or initialization.
    if actual not in ("INCREMENTAL", "FULL"):
        return "MODE_UNKNOWN"
    if requested_mode == "INCREMENTAL" and actual == "FULL":
        return "INITIAL_FULL" if record.get("refresh_mode_reason_code") == "INITIALIZE_DLMV" else "FALLBACK_FULL"
    return actual if actual == requested_mode else "UNEXPECTED_MODE"



_PRIMITIVES = frozenset({
    "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "BOOLEAN",
    "STRING", "BINARY", "DATE", "DATETIME", "TIMESTAMP", "TIMESTAMP_NTZ", "DECIMAL",
})
NON_FINITE_RESULT = (-1, -1, -1)


def _identifier(value):
    if type(value) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,127}", value):
        raise ValueError("Expected an unqualified ODPS identifier, at most 128 ASCII characters")
    return "`" + value + "`"


def _type(value):
    if type(value) is not str or not value.isascii() or len(value) > 128:
        raise ValueError("Invalid ODPS type")
    kind = value.strip().upper()
    if kind in _PRIMITIVES:
        return kind
    if re.fullmatch(r"ARRAY\s*<\s*STRING\s*>", kind):
        return "ARRAY<STRING>"
    decimal = re.fullmatch(r"DECIMAL\s*\(\s*([1-9][0-9]?)\s*,\s*(0|[1-9][0-9]?)\s*\)", kind)
    if decimal:
        precision, scale = map(int, decimal.groups())
        if 0 <= scale <= precision <= 38:
            return f"DECIMAL({precision},{scale})"
    sized = re.fullmatch(r"(CHAR|VARCHAR)\s*\(\s*([1-9][0-9]{0,4})\s*\)", kind)
    if sized:
        name, size = sized[1], int(sized[2])
        if size <= (255 if name == "CHAR" else 65535):
            return f"{name}({size})"
    raise ValueError("Unsupported or invalid ODPS type; the only supported complex type is ARRAY<STRING>")


def _columns(columns):
    if not isinstance(columns, (list, tuple)) or not columns:
        raise ValueError("A nonempty ordered column schema is required")
    result, seen = [], set()
    for column in columns:
        if not isinstance(column, (list, tuple)) or len(column) != 2:
            raise ValueError("Each column must be a (name, ODPS type) pair")
        name, kind = column
        _identifier(name)
        if name.lower() in seen:
            raise ValueError("Duplicate column name: " + name)
        seen.add(name.lower())
        result.append((name, _type(kind)))
    return tuple(result)


def schema_equal(left_columns, right_columns):
    return _columns(left_columns) == _columns(right_columns)


def server_bag_sql(left, right, columns):
    left, right = _identifier(left), _identifier(right)
    columns = _columns(columns)
    projections = ", ".join(f"{_identifier(name)} AS bag_c{i}" for i, (name, _) in enumerate(columns))
    keys = ", ".join(f"bag_c{i}" for i in range(len(columns)))
    invalid = " OR ".join(
        f"(ISNAN({_identifier(name)}) OR ABS({_identifier(name)}) > 1.7976931348623157E308)"
        for name, kind in columns if kind in {"FLOAT", "DOUBLE"}
    )
    marker = f", CASE WHEN {invalid} THEN 1 ELSE 0 END AS bag_nonfinite" if invalid else ""
    branches = [f"SELECT {projections}, CAST({side} AS BIGINT) AS bag_side{marker}\nFROM {table}"
                for table, side in ((left, 1), (right, -1))]
    aggregates = [
        ("COUNT(*)", "difference_groups"),
        ("COALESCE(SUM(CASE WHEN bag_delta > 0 THEN bag_delta ELSE 0 END), 0)", "left_only"),
        ("COALESCE(SUM(CASE WHEN bag_delta < 0 THEN -bag_delta ELSE 0 END), 0)", "right_only"),
    ]
    if invalid:
        aggregates = [(f"CASE WHEN COALESCE(SUM(bag_nonfinite), 0) > 0 THEN -1 ELSE {expr} END", name)
                      for expr, name in aggregates]
    totals = ",\n       ".join(f"{expr} AS {name}" for expr, name in aggregates)
    extra = ", MAX(bag_nonfinite) AS bag_nonfinite" if invalid else ""
    guard = " OR MAX(bag_nonfinite) > 0" if invalid else ""
    rows = "\nUNION ALL\n".join(branches)
    return (f"SELECT {totals}\nFROM (\n"
            f"  SELECT SUM(bag_side) AS bag_delta{extra}\n"
            f"  FROM (\n{rows}\n  ) bag_rows\n"
            f"  GROUP BY {keys}\n"
            f"  HAVING SUM(bag_side) <> 0{guard}\n"
            ") bag_differences;")


def validate_completion_summary(rows, completions=1):
    if (len(rows) != 1 or len(rows[0]) != 4 or any(type(n) is not int or n < 0 for n in rows[0])
            or rows[0][1] != completions or rows[0][0] != rows[0][2] or rows[0][3]):
        raise ValueError("Missing, conflicting or incomplete framed stream")
    return rows[0][0]


def beforeimage_conflicts_sql(target, stage, table):
    spec = schema.table_specs()[table]
    on = " AND ".join("t." + identifier(k) + "=s." + identifier(k) for k in spec["primary_key"])
    same = " AND ".join("t." + identifier(c["name"]) + " <=> s." + identifier(c["name"])
                        for c in spec["columns"])
    return ("SELECT COUNT(*) FROM " + identifier(stage) + " s JOIN " + identifier(target)
            + " t ON " + on + " WHERE s.record_kind='D' AND NOT (" + same + ");")


def connect(connection):
    """Explicit external env references only; never reads profiles or ambient credentials."""
    import os
    from types import SimpleNamespace
    from odps import ODPS
    from .common import checked_odps_target
    if set(connection) != {"target", "secrets"}:
        raise ValueError("Connection requires public target and env secret references")
    target, secrets = checked_odps_target(connection['target']), connection['secrets']
    if set(secrets) != {"access_id_env", "access_key_env"}:
        raise ValueError("Invalid ODPS external connection")
    for ref in secrets.values():
        if type(ref) is not str or not re.fullmatch(r"[A-Z][A-Z0-9_]+", ref) or not os.environ.get(ref):
            raise ValueError("Missing explicit secret environment reference")
    sdk = ODPS(os.environ[secrets["access_id_env"]], os.environ[secrets["access_key_env"]],
               project=target["project"], schema=target["schema"], endpoint=target["endpoint"])
    return SimpleNamespace(odps=sdk, default_hints=hints({}), get_instance=sdk.get_instance)


def check(client):
    """Only SELECT and SDK metadata reads. Does not create locks, tables or resources."""
    instance = client.odps.run_sql("SELECT 1;", project=client.odps.project,
                                   default_schema=client.odps.schema, hints=hints({}))
    instance.wait_for_success(timeout=60)
    with instance.open_reader(tunnel=True, limit=False) as reader:
        rows = [list(r.values) for r in islice(reader, 2)]
    if rows != [[1]]:
        raise ValueError("Unexpected bounded connection SELECT")
    return {"connection": "PASS", "namespace": {"project": client.odps.project, "schema": client.odps.schema},
            "write": "UNVERIFIED", "incremental": "UNVERIFIED", "serde": "UNVERIFIED",
            "read_may_charge": True}


class SQLFailure(ValueError):
    """A confirmed failed original instance, not an uncertain submission."""


class ODPSExperiment:
    verify_query_results = False
    continue_independent_nodes = True
    _capture_replay_metrics = False
    writer_contract = "single designated host and account; namespace flock, no remote writer lock; reconcile original submission receipts before continuation"

    def __init__(self, client, plan, directory, source_files=None):
        from .common import Stop
        from pathlib import Path
        self.client, self.plan, self.directory = client, plan, Path(directory)
        self.source_files = source_files
        cfg = plan["config"]
        self.stop = Stop(cfg["limits"])
        client._sql_timeout = cfg["limits"]["timeout_seconds"]
        client._paper_stop = self.stop
        self.row_limit = cfg["limits"]["row_limit"]
        self.prefix = cfg["namespace"] + "_"
        self.marker = "paper-source-v1:" + plan["plan_sha256"]
        self.state = LocalWriterResourceJournal(client, cfg["namespace"] + "_journal")
        self.sources = {t: self.prefix + t for t in schema.table_specs()}
        self.created, self.versions = {}, {}
        self.workload = __import__("ivmark.workload.definition", fromlist=["load_workload"]).load_workload()
        self.maps = {side: {**self.sources, **{c: self.prefix + c for c in self.workload["controls"]},
                           **{n["name"]: self.prefix + n["name"] + ("_static" if n["static"] else "_" + side)
                              for n in self.workload["nodes"]}} for side in ("full", "inc")}
        self.events = []
        self._counter = 0
        self.last = None
        self.active = set()
        self.output_versions = {}
        self.quota = cfg['options'].get('quota')
        self.shards = cfg['options'].get('shards', 1)
        self.checks = bool(cfg.get('options', {}).get('source_checks', False))
        self.full_scale = cfg['data']['scale'] >= 1000 and not cfg['data']['example']
        self.buckets = cfg['options'].get('buckets', 128 if self.full_scale else 1)
        self.effective_hints = hints(cfg["options"].get("hints", {}))
        self.effective_hints["odps.sql.session.resources"] = cfg["options"]["resource"]
        self.effective_hints.update({"odps.sql.enable.non.pk.delta.live.mv": "true", "odps.sql.dlmv.rcd.enabled": "true"})

    def writer(self, *, legacy_root=None):
        return self.state.lock(legacy_root=legacy_root)

    def enable_replay_metrics(self):
        """Opt in on the fresh run's experiment object before executing any nodes."""
        self._capture_replay_metrics = True

    def capture_output_storage(self, batch, node):
        """Sample visible output metadata after successful execution; no SQL jobs."""
        if not self._capture_replay_metrics:
            return None
        from copy import copy
        from odps.models import Table
        from .journal import atomic_write

        name = node['name']
        identifier(name)
        integer(batch, 'batch', 0, codec.MAX_BIGINT)
        sides = {'shared_static': self.maps['full'][name]} if node['static'] else {
            side: self.maps[side][name] for side in ('full', 'inc')}
        report = {
            'batch': batch, 'node': name, 'plan_sha256': self.plan['plan_sha256'],
            'sampled_at_utc': datetime.now(timezone.utc).isoformat(),
            'scope': 'visible_output_objects_only',
            'excludes': ['hidden DLMV state', 'sources', 'controls', 'staging', 'temporary data'],
            'fields': {'physical_bytes': 'PyODPS Table.physical_size (extended metadata)',
                       'table_size_bytes': 'PyODPS Table.size (fallback; not a physical or billing total)'},
            'outputs': {},
        }
        for side, target in sides.items():
            item = report['outputs'][side] = dict(table=target, physical_bytes=None,
                                                  table_size_bytes=None, status='UNAVAILABLE')
            try:
                table = self.client.odps.get_table(target, **self.state._address())
                # PyODPS caches Table objects and reloads need not clear omitted fields.
                # Copying a Table retains only its name, parent and client, not metadata.
                if isinstance(table, Table):
                    table = copy(table)
            except Exception:
                continue
            for reload, attr, field in (('reload', 'size', 'table_size_bytes'),
                                        ('reload_extend_info', 'physical_size', 'physical_bytes')):
                try:
                    getattr(table, reload)()
                    value = getattr(table, attr)
                    if type(value) is int and value >= 0:
                        item[field] = value
                        item['status'] = 'OBSERVED'
                except Exception:
                    pass  # Do not retain SDK errors, URLs or unrecognized metadata.
        try:
            atomic_write(self.directory / f'output-storage-b{batch}-{name}.json', report)
        except JournalError:
            report['sidecar_status'] = 'UNAVAILABLE'
        return report

    def _run(self, key, statement, *, generation_shards=1):
        from .journal import atomic_write
        run_hints = dict(self.effective_hints)
        if generation_shards > 1:
            # Each reducer starts a JVM, so cap automatic fan-out.
            run_hints.setdefault('odps.stage.reducer.num', str(min(generation_shards, 32)))
        self.stop.check()
        self.state._require_token()
        self._counter += 1
        key = str(self._counter) + "_" + key
        jobs = self.state.jobs("paper/" + key)
        start = monotonic()
        submitted = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        payload = {"plan_sha256": self.plan["plan_sha256"], "sql_sha256": sha256(statement.encode()).hexdigest(),
                   "hints": run_hints}
        def remember(request, iid):
            self.active.add(iid)
            jobs.record_instance(request, iid)
        def submit(request):
            quota = {'quota_name': self.quota} if self.quota else {}
            return self.stop.admit(lambda: self.client.odps.run_sql(_tag(request, statement),
                project=self.state._project, default_schema=self.state._schema, hints=run_hints,
                priority=1, on_instance_create=lambda iid: remember(request, iid), **quota))
        try:
            iid = jobs.run(key, payload, submit, self.client.get_instance,
                           lambda inst: inst.wait_for_success(timeout=min(self.stop.timeout, max(1, self.stop.deadline - __import__('time').time()))))
        except JournalError:
            try:
                records = jobs.records
                attempt = records[key]["attempts"][-1]
            except BaseException:
                self.stop.stop()
                self.state._fail_closed()
                raise
            if attempt["status"] == "FAILED":
                self.active.discard(attempt["instance_id"])
                raise SQLFailure("Original SQL instance confirmed failed") from None
            self.stop.stop()
            self.state._fail_closed()
            raise
        self.active.discard(iid)
        inst = self.client.get_instance(iid)
        event = {"key": key, "instance_id": iid, "submitted_at": submitted,
                 "sql_sha256": sha256(statement.encode()).hexdigest(), "wall_seconds": monotonic() - start,
                 "cpu_core_minutes": None, "memory_gb_minutes": None, "metric_coverage": "UNOBSERVED"}
        target = self.plan.get('config', {}).get('target')
        if target is not None:
            event['logview_url'] = logview_url(target, iid)
        maintenance = re.fullmatch(r'\d+_(full|mv|initialize_mv|refresh)', key)
        if maintenance:
            try:
                counters = {}
                for task in inst.get_task_names():
                    if self._capture_replay_metrics and (type(task) is not str or not re.fullmatch(r'[A-Za-z0-9_.-]{1,128}', task)):
                        continue  # Never retain a URL or other arbitrary key from task metadata.
                    cost = inst.get_task_cost(task)
                    if cost is not None:
                        counters[task] = {k: x if type(x) in (int, float) and x >= 0 and isfinite(x) else None
                                          for k, x in (('cpu', cost.cpu_cost), ('memory', cost.memory_cost))}
                if counters:
                    event['task_cost_raw'] = counters
            except Exception:
                pass
        if self._capture_replay_metrics and maintenance:
            event['server_lifecycle_seconds'] = None
        try:
            inst.reload()
            event["server_lifecycle_seconds"] = (inst.end_time - inst.start_time).total_seconds() if inst.start_time and inst.end_time else None
            detail = inst.get_task_detail2("AnonymousSQLTask")
            if isinstance(detail, str):
                import json
                detail = json.loads(detail)
            summary = detail.get("mapReduce", {}).get("summary", "")
            cost = re.search(r"resource cost:\s*cpu\s+([\d.]+)\s+Core\s*\*\s*Min,\s*memory\s+([\d.]+)\s+GB\s*\*\s*Min", summary)
            if cost:
                cpu, memory = float(cost[1]), float(cost[2])
                if isfinite(cpu) and isfinite(memory):
                    event.update(cpu_core_minutes=cpu, memory_gb_minutes=memory, metric_coverage="OBSERVED")
        except Exception:
            pass  # Missing counters remain unknown, never zero.
        if self._capture_replay_metrics and maintenance:
            cpu, memory = event['cpu_core_minutes'], event['memory_gb_minutes']
            observed = event['metric_coverage'] == 'OBSERVED'
            event.update(cu_equivalent_minutes=max(cpu, memory / 4) if observed else None,
                         cu_equivalent_source='Logview mapReduce.summary' if observed else None,
                         native_cu_hours=None)  # Neither task-cost endpoint documents a native CU-hours field.
        self.last = event
        self.events.append(event)
        atomic_write(self.directory / "platform-events.json", {"events": self.events})
        return inst

    def read(self, key, statement, limit=None):
        return self.read_instance(self._run(key, statement), self.row_limit if limit is None else limit)

    def read_instance(self, inst, limit):
        from odps.errors import Unauthorized

        for attempt in range(3):
            self.stop.check()
            try:
                options = {'reopen': True} if attempt else {}
                handle = inst.open_reader(tunnel=True, limit=False, **options)
                break
            except Unauthorized as error:
                if attempt == 2 or not re.search(r'GetAccountAndRemoteVerifyFailed, ret -1(?!\d)', str(error)):
                    raise
                self.stop.event.wait(2 ** attempt)
        with handle as reader:
            cols = [(c.name, str(c.type)) for c in reader.schema.columns]
            rows = [list(r.values) for r in islice(reader, limit + 1)]
            if len(rows) > limit or type(reader.count) is not int or reader.count != len(rows):
                raise ValueError("Bounded result incomplete or too large")
        return cols, rows

    def check_owner(self):
        self.stop.check()
        self.state._require_token()
        if self.state.read("paper/binding") != {"plan_sha256": self.plan["plan_sha256"]}:
            raise JournalError("Frozen remote binding changed")

    def begin(self, plan):
        target = plan["config"]["target"]
        if target != {"project": self.client.odps.project, "schema": self.client.odps.schema, "endpoint": self.client.odps.endpoint}:
            raise ValueError("Connected target differs from plan")
        if getattr(self, 'source_files', None) is not None:
            checksum = sha256()
            with self.client.odps.open_resource(plan['config']['options']['resource'], mode='rb', stream=True,
                                                **self.state._address()) as jar:
                for chunk in iter(lambda: jar.read(1024 * 1024), b''):
                    self.stop.check()
                    checksum.update(chunk)
            if checksum.hexdigest() != plan['artifact']['jar_sha256']:
                raise ValueError('ODPS snapshot JAR does not match the frozen DAT generator')
        # Marker namespace is fresh as well; never initialize/adopt historical state.
        if self.client.odps.exist_table(self.state._table, **self.state._address()):
            raise ValueError("Fresh journal marker already exists")
        if any(self.client.odps.list_tables(prefix=self.prefix, **self.state._address())):
            raise ValueError("Fresh source namespace is not empty")
        self.state.initialize()
        self.state.write("paper/binding", {"plan_sha256": plan["plan_sha256"]})

    def version(self, target):
        table = self.client.odps.get_table(target, **self.state._address())
        table.reload()
        if table.creation_time is None or table.last_data_modified_time is None:
            raise ValueError("Source version metadata unavailable")
        return (table.creation_time.isoformat(), table.last_data_modified_time.isoformat())

    def assert_table(self, target, fields, source=False, table=None, *, expected_keys=None, expected_transactional=None):
        model = self.client.odps.get_table(target, **self.state._address())
        model.reload(); model.reload_extend_info()
        actual = [(c.name, re.sub(r"\s+", "", str(c.type)).upper(), c.nullable) for c in model.table_schema.columns]
        if (model.comment != self.marker or model.is_virtual_view or model.is_materialized_view
                or model.table_schema.partitions or actual != [(c["name"], c["type"], c["nullable"]) for c in fields]):
            raise ValueError("Source/stage ownership or schema changed")
        keys = expected_keys if expected_keys is not None else (schema.table_specs()[table]["primary_key"] if source else [])
        expected_tx = expected_transactional if expected_transactional is not None else source
        actual_keys = model.primary_key or []
        actual_keys = [k.strip() for k in actual_keys.split(',')] if isinstance(actual_keys, str) else list(actual_keys)
        if actual_keys != list(keys) or bool(model.is_transactional) != expected_tx:
            raise ValueError("Actual source/stage PK or transactional metadata changed")

    def _stage_input(self, action):
        return getattr(self, 'source_files', None) if action in ('history', 'delta') else None

    def _stage_packet(self, table, action, batch):
        frozen = self._stage_input(action)
        shards = frozen.table_shards(batch, table) if frozen is not None else self.shards if action != 'delta' or self.full_scale else 1
        return codec.request(DataConfig.from_dict(self.plan['config']['data']), action, batch,
                             table=table, shards=shards, framing='records')

    def _upload_frozen_stage(self, target, table, batch, packet, frozen):

        from concurrent.futures import ThreadPoolExecutor, as_completed
        from contextlib import closing
        from contextvars import copy_context
        from decimal import Decimal
        import pandas  # PyODPS checks pandas.DataFrame even when writing Arrow.
        import pyarrow as pa
        from odps.config import option_context
        from odps.errors import BadGatewayError, InternalServerError, ODPSError, Unauthorized
        from odps.tunnel import TableTunnel
        from odps.tunnel.io.types import odps_schema_to_arrow_schema
        from .journal import atomic_write

        fields = columns(packet)
        cols = [c['name'] for c in fields]
        expected_types = [re.sub(r'\s+', '', c['type']).upper() for c in fields]
        decimal = [kind.startswith('DECIMAL(') for kind in expected_types[3:]]
        receipt_path = self.directory / (target + '.upload.json')
        receipt = dict(status='OPENING', target=target, table=table, batch=batch, request=packet,
                       manifest_sha256=frozen.sha256, plan_sha256=self.plan['plan_sha256'], upload_id=None)
        def persist():
            atomic_write(receipt_path, receipt)

        def batches(arrow, shard, count):
            def make(rows):
                self.stop.check()
                return pa.RecordBatch.from_arrays([pa.array(values, type=field.type)
                                                  for field, values in zip(arrow, zip(*rows))], schema=arrow)

            rows = []
            with closing(frozen.iter_shard(batch, table, shard)) as records:
                for kind, row in records:
                    values = [row[c] for c in cols[3:]]
                    rows.append((kind, shard, None, *(Decimal(v) if d and v is not None else v
                                                      for v, d in zip(values, decimal))))
                    if len(rows) == 2048:
                        yield make(rows)
                        rows.clear()
            rows.append(('C', shard, count, *([None] * (len(cols) - 3))))
            yield make(rows)

        def gateway_failure(error):
            return (isinstance(error, BadGatewayError)
                    or (type(error) is ODPSError and error.tag == 'TUNNEL' and error.code == '502')
                    or (isinstance(error, InternalServerError) and 'MetaServer unavailable' in str(error)))

        def upload_shard(session, arrow, shard, count, inspect_upload):
            self.stop.check()
            blocks, records = [], 0
            with closing(batches(arrow, shard, count)) as stream:
                for first in stream:
                    # Prepare one block before opening its streaming PUT so a DAT error
                    # or cancellation during decoding doesn't leave that writer open.
                    data, size = [first], first.nbytes
                    while size < _FROZEN_UPLOAD_BLOCK_BYTES:
                        chunk = next(stream, None)
                        if chunk is None:
                            break
                        data.append(chunk)
                        size += chunk.nbytes
                    # Each shard owns its residue class, independent of worker order.
                    table_shards = frozen.table_shards(batch, table)
                    block = shard + len(blocks) * table_shards
                    for attempt in range(3):
                        self.stop.check()
                        try:
                            with session.open_arrow_writer(block, compress=True) as writer:
                                for chunk in data:
                                    writer.write(chunk)
                            break
                        except ODPSError as error:
                            gateway = gateway_failure(error)
                            auth_rejected = isinstance(error, Unauthorized) and re.search(
                                r'GetAccountAndRemoteVerifyFailed, ret -1(?!\d)', str(error))
                            if attempt == 2 or not (gateway or auth_rejected):
                                raise
                            delay = _FROZEN_GATEWAY_BACKOFF_SECONDS if gateway else 2 ** attempt
                            for probe in range(3 if gateway else 1):
                                self.stop.event.wait(delay)
                                self.stop.check()
                                try:
                                    observed = inspect_upload()
                                    break
                                except ODPSError as probe_error:
                                    if not gateway or not gateway_failure(probe_error) or probe == 2:
                                        raise
                            if observed.id != session.id or observed.status.value != 'NORMAL' or block in observed.blocks:
                                raise JournalError('Cannot confirm rejected Tunnel block is absent; not replaying') from error
                    records += sum(chunk.num_rows for chunk in data)
                    blocks.append(block)
            return records, blocks

        self.check_owner()
        if receipt_path.exists():
            raise JournalError('Original frozen upload receipt already exists')
        persist()
        try:
            with self.state._write_pin(), option_context({'retry_times': 0}):
                remote = self.client.odps.get_table(target, **self.state._address())
                session = self.stop.admit(lambda: TableTunnel(self.client.odps).create_upload_session(
                    remote, overwrite=False, compress_algo='zlib'))
                receipt.update(status='UPLOADING', upload_id=session.id)
                persist()
                actual = session.schema
                if not session.id or actual.partitions or [c.name for c in actual.simple_columns] != cols or [
                        re.sub(r'\s+', '', str(c.type)).upper() for c in actual.simple_columns] != expected_types:
                    raise ValueError('Tunnel schema does not match the owned ODPS stage')
                arrow = odps_schema_to_arrow_schema(actual)
                upload_id = session.id

                def inspect_upload():
                    self.state._require_token()
                    return TableTunnel(self.client.odps).create_upload_session(remote, upload_id=upload_id)

                blocks, records = [], 0
                table_shards = frozen.table_shards(batch, table)
                with ThreadPoolExecutor(max_workers=min(_FROZEN_UPLOAD_WORKERS, table_shards)) as pool:
                    futures = []
                    try:
                        # PyODPS options are context-local, including the retry policy.
                        for shard, _, _, _, count in frozen.entries[batch, table]:
                            futures.append(pool.submit(copy_context().run, upload_shard, session, arrow, shard, count, inspect_upload))
                        for future in as_completed(futures):
                            written, closed = future.result()
                            records += written
                            blocks.extend(closed)
                    except BaseException:
                        self.stop.stop()
                        for future in futures:
                            future.cancel()
                        raise  # Join running workers before releasing the write pin.
                if not blocks or records != frozen.count(batch, table) + table_shards:
                    raise ValueError('Framed Tunnel row count differs from the manifest')
                blocks.sort()
                receipt.update(status='COMMITTING', blocks=blocks, framed_rows=records)
                persist()
                self.check_owner()
                self.stop.admit(lambda: session.commit(blocks))
                session.reload()
                if session.id != receipt['upload_id'] or session.status.value != 'CLOSED':
                    raise JournalError('Original Tunnel session has no confirmed commit')
            receipt['status'] = 'COMMITTED'
            persist()
        except BaseException:
            self.stop.stop()
            self.state._fail_closed()
            receipt['status'] = 'UNCONFIRMED'
            persist()
            raise

    def stage(self, table, action, batch):
        cfg = self.plan["config"]
        packet = self._stage_packet(table, action, batch)
        frozen = self._stage_input(action)
        target = self.prefix + table + "_" + action + "_" + str(batch)
        self.check_owner()
        if batch and frozen is not None and frozen.count(batch, table) == 0:
            from .journal import atomic_write
            atomic_write(self.directory / (target + ".stage.json"),
                         {"request": packet, "count": 0, "version": [], "status": "SKIPPED_EMPTY"})
            return target, 0, ()
        if self.client.odps.exist_table(target, **self.state._address()):
            raise ValueError("Stage already exists; never overwrite evidence")
        self._run("stage_ddl", create_table(target, columns(packet), self.marker))
        self.assert_table(target, columns(packet))
        expected = None
        if frozen is None:
            self._run("generate", transform_shards_sql(target, cfg["options"]["resource"], packet),
                      generation_shards=packet["shards"])
        else:
            expected = tuple(row[4] for row in frozen.entries[batch, table])
            self._upload_frozen_stage(target, table, batch, packet, frozen)
        version = self.version(target)
        _, summary = self.read("frames", validate_stage_sql(target, table, action=action, shards=packet["shards"],
                                                          expected_counts=expected), 1)
        count = validate_completion_summary(summary, packet["shards"])
        _, duplicate = self.read("keys", duplicate_keys_sql(target, table, action=action), 1)
        if duplicate != [[0]] or type(duplicate[0][0]) is not int or self.version(target) != version:
            raise ValueError("Duplicate PK or generated stage drift")
        self.assert_table(target, columns(packet))
        from .journal import atomic_write
        atomic_write(self.directory / (target + ".stage.json"), {"request": packet, "count": count, "version": list(version)})
        return target, count, version

    def prepare_source(self, table, batch):
        from .source_checks import expected_counts
        self.check_owner()
        if getattr(self, "source_batch", None) != batch:
            if hasattr(self, "prepared") and set(self.applied) != set(self.sources):
                raise JournalError("Previous source batch is incomplete")
            self.source_batch, self.prepared, self.applied = batch, {}, set()
            self.admitted = False
            self.prospective = {}
        if table in self.prepared or self.admitted:
            raise JournalError("Source preparation cannot be replayed")
        spec, target = schema.table_specs()[table], self.sources[table]
        if batch == 0:
            if self.client.odps.exist_table(target, **self.state._address()):
                raise ValueError("History target already exists")
            self._run("source_ddl", create_table(target, spec["columns"], self.marker, spec["primary_key"],
                      properties({"transactional": "true", "write.bucket.num": str(self.buckets), "acid.data.retain.hours": "72"})))
            self.versions[table] = self.version(target)
            _, empty = self.read("fresh", "SELECT COUNT(*) FROM " + identifier(target), 1)
            if empty != [[0]] or type(empty[0][0]) is not int:
                raise ValueError("History target is not exactly empty")
        elif self.version(target) != self.versions[table]:
            raise ValueError("Applied source version drift")
        self.assert_table(target, spec["columns"], True, table)
        action = "history" if batch == 0 else "delta"
        stage, count, version = self.stage(table, action, batch)
        if batch == 0 and count != expected_counts(self.plan["metadata"][batch])[table]:
            raise ValueError("History count differs from metadata")
        packet = self._stage_packet(table, action, batch)
        self.prepared[table] = {"stage": stage, "count": count, "version": version, "packet": packet}
        self._assert_source_admission(batch)

    def source_view_version(self, target, query):
        from ivmark.workload.rewrite import sql_tokens
        model = self.client.odps.get_table(target, **self.state._address())
        model.reload()
        if (not model.is_virtual_view or model.is_materialized_view or model.comment != self.marker
                or model.creation_time is None or sql_tokens(model.view_text) != sql_tokens(query)):
            raise JournalError("Prospective view ownership/definition changed")
        return model.creation_time.isoformat(), digest(sql_tokens(model.view_text))

    def _assert_source_admission(self, batch):
        try:
            self._check_prepared_sources(batch)
        except BaseException:
            self.admitted = False
            self.stop.stop()
            raise

    def _check_prepared_sources(self, batch):
        self.check_owner()
        if getattr(self, 'source_batch', None) != batch:
            raise JournalError("Wrong source batch")
        specs = schema.table_specs()
        for table, item in self.prepared.items():
            self.assert_table(self.sources[table], specs[table]['columns'], True, table)
            if batch and item['count'] == 0 and item['version'] == ():
                if self.version(self.sources[table]) != self.versions[table]:
                    self.admitted = False
                    raise JournalError("Prepared source version drift; no new source write")
                continue
            self.assert_table(item['stage'], columns(item['packet']))
            if self.version(item['stage']) != item['version'] or self.version(self.sources[table]) != self.versions[table]:
                self.admitted = False
                raise JournalError("Prepared stage/source version drift; no new source write")
        for item in self.prospective.values():
            if self.source_view_version(item['name'], item['sql']) != item['version']:
                self.admitted = False
                raise JournalError("Prospective view drift")

    def preflight_sources(self, batch):
        from .source_checks import admission_queries, prospective_sql
        from .journal import atomic_write
        self.admitted = False
        if set(self.prepared) != set(self.sources) or self.applied or self.prospective:
            raise JournalError("Preflight requires one complete fresh 36-table preparation")
        self._assert_source_admission(batch)
        if not self.plan['config'].get('options', {}).get('source_checks', False):
            atomic_write(self.directory / ('source-preflight-' + str(batch) + '.json'),
                         __import__('json').loads(canonical({'batch': batch, 'prepared': self.prepared, 'views': {}, 'status': 'ADMITTED_LIGHT'})))
            self.admitted = True
            return
        for table, item in self.prepared.items():
            skipped = bool(batch and item['count'] == 0 and item['version'] == ())
            if batch and not skipped:
                for statement in (target_conflicts_sql(self.sources[table], item['stage'], table),
                                  beforeimage_conflicts_sql(self.sources[table], item['stage'], table)):
                    _, bad = self.read('prewrite_conflicts', statement, 1)
                    if bad != [[0]] or type(bad[0][0]) is not int:
                        raise ValueError("Target conflict or full delete beforeimage mismatch")
            target = self.prefix + table + '_prospective_' + str(batch)
            if skipped:
                cols = ', '.join(identifier(c['name']) for c in schema.table_specs()[table]['columns'])
                query = 'SELECT ' + cols + ' FROM ' + identifier(self.sources[table])
            else:
                query = prospective_sql(self.sources[table], item['stage'], table, batch, framed=True)
            if self.client.odps.exist_table(target, **self.state._address()):
                raise JournalError("Prospective view already exists; retain evidence")
            self._run('prospective', 'CREATE VIEW ' + identifier(target) + ' COMMENT ' + literal(self.marker) + ' AS ' + query)
            self.prospective[table] = {'name': target, 'sql': query, 'version': self.source_view_version(target, query)}
            atomic_write(self.directory / (target + '.view.json'), __import__('json').loads(canonical(self.prospective[table])))
        relations = {t: item['name'] for t, item in self.prospective.items()}
        for check in admission_queries(relations, self.plan['metadata'][batch], batch, dialect='odps'):
            _, bad = self.read('prewrite_' + check['name'], checked(check['sql']), 1)
            if bad != [[0]] or type(bad[0][0]) is not int:
                raise ValueError('Independent source preflight failed: ' + check['name'])
        self._assert_source_admission(batch)
        atomic_write(self.directory / ('source-preflight-' + str(batch) + '.json'),
                     __import__('json').loads(canonical({'batch': batch, 'prepared': self.prepared, 'views': self.prospective, 'status': 'ADMITTED'})))
        self.admitted = True

    def apply_source(self, table, batch):
        if not getattr(self, 'admitted', False) or table in self.applied:
            raise JournalError("Source write requires whole-batch admission; no replay")
        self._assert_source_admission(batch)
        prepared = self.prepared[table]
        stage = prepared['stage']
        self.applied.add(table)  # A failed/unknown submission cannot be replayed.
        try:
            if batch and type(prepared['count']) is int and prepared['count'] == 0:
                from .journal import atomic_write
                atomic_write(self.directory / f'{table}.delta-{batch}.no-op.json', {
                    'batch': batch, 'table': table, 'status': 'NO_DELTA', 'plan_sha256': self.plan['plan_sha256'],
                    'source': self.sources[table], 'source_version': list(self.versions[table]),
                    'stage': stage, 'stage_version': list(prepared['version']), 'count': 0,
                })
                return
            self._run('load' if batch == 0 else 'apply', baseline_load_sql(self.sources[table], stage, table)
                      if batch == 0 else apply_sql(self.sources[table], stage, table))
            self.versions[table] = self.version(self.sources[table])
        except BaseException:
            self.admitted = False
            raise

    def verify_sources(self, batch):
        from .source_checks import admission_queries
        if set(self.applied) != set(self.sources) or not self.admitted:
            raise JournalError("Post-source check requires all admitted source writes")
        self._assert_source_admission(batch)
        if not self.plan['config'].get('options', {}).get('source_checks', False):
            from .journal import atomic_write
            atomic_write(self.directory / ('source-verify-' + str(batch) + '.json'),
                         __import__('json').loads(canonical({
                             'batch': batch,
                             'applied': sorted(self.applied),
                             'versions': {t: list(v) for t, v in self.versions.items()},
                             'status': 'VERIFIED_LIGHT',
                         })))
            return
        for table, target in self.sources.items():
            spec = schema.table_specs()[table]
            self.assert_table(target, spec["columns"], True, table)
            stage, count, version = self.stage(table, "snapshot", batch)
            expected = next(x["count"] for x in self.plan["metadata"][batch]["tables"] if x["table"] == table)
            if count != expected:
                raise ValueError("Snapshot count mismatch")
            # Fresh persistent projection: exclude C frames without a second business write.
            oracle = stage + "_rows"
            fields = ",".join(identifier(c["name"]) for c in spec["columns"])
            query = "SELECT " + fields + " FROM " + identifier(stage) + " WHERE record_kind='R'"
            if self.client.odps.exist_table(oracle, **self.state._address()):
                raise JournalError('Snapshot projection already exists; never overwrite')
            self._run("oracle", "CREATE VIEW " + identifier(oracle) + " COMMENT " + literal(self.marker) + " AS " + query)
            oracle_version = self.source_view_version(oracle, query)
            from .journal import atomic_write
            atomic_write(self.directory / (oracle + '.view.json'), {'query': query, 'version': list(oracle_version),
                         'stage_version': list(version), 'stage': stage})
            _, result = self.read("snapshot_bag", server_bag_sql(target, oracle, [(c["name"], c["type"]) for c in spec["columns"]]), 1)
            if (parse_bag_result(result) != (0, 0, 0) or self.version(target) != self.versions[table]
                    or self.version(stage) != version or self.source_view_version(oracle, query) != oracle_version):
                raise ValueError("Source differs from independent snapshot or version drifted")
        for check in admission_queries(self.sources, self.plan['metadata'][batch], batch, dialect='odps'):
            _, bad = self.read('post_source_' + check['name'], checked(check['sql']), 1)
            if bad != [[0]] or type(bad[0][0]) is not int:
                raise ValueError('Independent post-source check failed: ' + check['name'])
        self._assert_source_admission(batch)

    def controls(self, controls, batch):
        control_keys = {
            "pipeline_clock": ("report_as_of",),
            "pipeline_expected_warehouses": ("warehouse_sk",),
        }
        control_props = properties({"transactional": "true", "write.bucket.num": "1", "acid.data.retain.hours": "72"})
        for relation, fields in self.workload["controls"].items():
            target = self.prefix + relation
            columns_ = [{"name": k, "type": v, "nullable": False} for k, v in fields.items()]
            keys = control_keys.get(relation, ())
            if batch == 0:
                self._run("controls_ddl", create_table(target, columns_, self.marker, keys, control_props))
            else:
                self.assert_table(target, columns_, expected_keys=keys, expected_transactional=True)
                where_clause = identifier(keys[0]) + " IS NOT NULL" if keys else "TRUE"
                self._run("control_clear", "DELETE FROM " + identifier(target) + " WHERE " + where_clause)
            rows = [controls["clock"]] if relation == "pipeline_clock" else [{"warehouse_sk": w} for w in controls["expected_warehouses"]]
            for statement in load_chunks(target, columns_, rows):
                self._run("control_load", statement)
            _, actual = self.read("verify_control", "SELECT " + ",".join(identifier(k) for k in fields) + " FROM " + identifier(target), len(rows))
            normalized = [[v.isoformat() if hasattr(v, "isoformat") else v for v in row] for row in actual]
            expected = [[row[k] for k in fields] for row in rows]
            if sorted(normalized, key=repr) != sorted(expected, key=repr):
                raise ValueError("Loaded control values/counts differ from frozen controls")
        warehouses = rewrite(self.workload["queries"]["dwd_warehouse"], self.maps["full"]).strip().rstrip(";")
        _, unknown = self.read("warehouse_domain", "SELECT COUNT(*) FROM " + identifier(self.prefix + "pipeline_expected_warehouses") + " e LEFT JOIN (" + warehouses + ") w ON e.warehouse_sk=w.w_warehouse_sk WHERE w.w_warehouse_sk IS NULL", 1)
        if unknown != [[0]] or type(unknown[0][0]) is not int:
            raise ValueError("Controls contain warehouses absent from actual source domain")
        self.control_versions = {self.prefix + relation: self.version(self.prefix + relation) for relation in self.workload["controls"]}

    def assert_inputs_unchanged(self):
        self.check_owner()
        for table, target in self.sources.items():
            self.assert_table(target, schema.table_specs()[table]["columns"], True, table)
            if self.version(target) != self.versions[table]:
                raise JournalError("Source changed during identical-input DAG comparison")
        for target, expected in self.control_versions.items():
            if self.version(target) != expected:
                raise JournalError("Controls changed during DAG comparison")

    def node(self, node, batch):
        from .common import bind_node_event, publication_evidence, PublicationUnverified
        result = {"full_seconds": None, "inc_seconds": None, "actual_mode": "UNKNOWN",
                  'measurement_seconds': {}}
        submissions, versions = {}, {}
        if node["static"] and batch:
            target = self.maps["full"][node["name"]]
            expected = self.output_versions[node["name"]][target]
            if self.version(target) != expected:
                raise PublicationUnverified("Shared static output changed")
            result["actual_mode"] = "NO_OP"
            result["publication"] = publication_evidence(self, node, batch, submissions)
            return result
        for side in ("full", "inc"):
            if node["static"] and (side == "inc" or batch):
                continue
            target = self.maps[side][node["name"]]
            query = rewrite(self.workload["queries"][node["name"]], self.maps[side]).strip().rstrip(";")
            if node['name'] == 'dwd_recent_store_sales':
                for alias in ('p', 'l'):
                    query = query.replace(f'CAST({alias}.gmt_modified AS TIMESTAMP)',
                                          f"CAST(REPLACE({alias}.gmt_modified, 'T', ' ') AS TIMESTAMP)")
            if batch:
                if self.version(target)[0] != self.created[target]:
                    raise JournalError("Output object replaced since its original CREATE receipt")
                if side == "inc":
                    from ivmark.workload.rewrite import sql_tokens
                    model = self.client.odps.get_table(target, **self.state._address()); model.reload()
                    if not model.is_materialized_view or sql_tokens(model.view_text) != sql_tokens(query):
                        raise JournalError("Existing MV definition differs from frozen workload")
                    if node.get("target_key"):
                        verify_mv_primary_key(model, node["target_key"])
            self.check_owner()
            if node["static"]:
                source = schema.table_specs()[node["input_reads"][0]]
                static_columns = [{**c, "type": "DATE" if node["name"] == "dwd_date_dim" and c["name"] == "d_date" else c["type"]}
                                  for c in source["columns"] if c["name"] != "op_type"]
                self._run("static_ddl", create_table(target, static_columns, self.marker, source["primary_key"], properties({"transactional": "true", "write.bucket.num": "1"})))
                self._run("static_load", "INSERT INTO TABLE " + identifier(target) + " " + query)
            elif side == "full":
                self._run("full", "CREATE TABLE " + identifier(target) + " AS " + query if batch == 0 else "INSERT OVERWRITE TABLE " + identifier(target) + " " + query)
            elif batch == 0:
                keys = node.get("target_key")
                key_sql = " PRIMARY KEY (" + ",".join(map(identifier, keys)) + ")" if keys else ""
                settings = "".join("set " + k + "=" + v + ";\n" for k, v in self.effective_hints.items() if k != "odps.sql.session.resources")
                self._run("mv", "CREATE MATERIALIZED VIEW " + identifier(target) + key_sql + " TBLPROPERTIES ('refresh_mode'='incremental','enable_auto_refresh'='false','refresh_job_settings'=" + literal(settings) + ") AS " + query)
                bind_node_event(self, node, batch, self.last, side)
                if keys:
                    verify_mv_primary_key(self.client.odps.get_table(target, **self.state._address()), keys)
                self._run("initialize_mv", "ALTER MATERIALIZED VIEW " + identifier(target) + " REBUILD")
            else:
                self._run("refresh", "ALTER MATERIALIZED VIEW " + identifier(target) + " REBUILD")
            event = self.last
            if self._capture_replay_metrics and side == 'full' and not node['static']:
                event['actual_mode'] = 'FULL'
            submissions[side] = bind_node_event(self, node, batch, event, side)
            versions[target] = self.version(target)
            if not node['static']:
                result['measurement_seconds'][side] = event['wall_seconds']
            if batch == 0:
                self.created[target] = versions[target][0]
            result[side + "_seconds"] = event["wall_seconds"]
            result[side + "_cpu_core_minutes"] = event["cpu_core_minutes"]
            result[side + "_memory_gb_minutes"] = event["memory_gb_minutes"]
            if side == "inc":
                _, rows = self.read("history", refresh_history_sql(target, event["instance_id"], event["submitted_at"]), 1)
                record = dict(zip(("instance_id", "refresh_mode", "refresh_mode_reason_code", "refresh_mode_reason", "state", "error_message", "refresh_start_time", "refresh_end_time"), rows[0])) if rows else None
                mode = classify_refresh("INCREMENTAL", record, event["instance_id"])
                if self._capture_replay_metrics:
                    from .journal import atomic_write
                    event['actual_mode'] = mode
                    atomic_write(self.directory / 'platform-events.json', {'events': self.events})
                result["actual_mode"] = mode
                result["original_instance_id"] = event["instance_id"]
                if mode in {"FALLBACK_FULL", "FULL"} or (batch != 0 and mode == "INITIAL_FULL"):
                    raise PublicationUnverified(f"Unexpected full refresh on the incremental side: {mode}, instance {event['instance_id']}")
        self.output_versions[node["name"]] = versions
        result["publication"] = publication_evidence(self, node, batch, submissions)
        return result

    def compare(self, node):
        from .common import PublicationUnverified
        expected = self.output_versions.get(node["name"])
        if not expected or any(self.version(target) != version for target, version in expected.items()):
            raise PublicationUnverified("Output versions differ from original maintenance submissions")
        result = self._compare(node)
        if any(self.version(target) != version for target, version in expected.items()):
            raise PublicationUnverified("Output changed during result comparison")
        return result

    def _compare(self, node):
        from ivmark.workload.validation import EXACT_BUYERS_SQL, SELECTION_INPUTS, validate_node
        from .common import PublicationUnverified
        semantics = node["result_semantics"]
        upstream = SELECTION_INPUTS.get(semantics)
        if semantics == "tie-permitted-top-k":
            upstream = "dws_recent_customer_items"
        binding_source = "dws_sales_lines" if semantics == "approximate" else upstream
        candidate_versions = {}
        if binding_source is not None:
            recorded = self.output_versions.get(binding_source, {})
            for side in ("inc", "full"):
                target = self.maps[side][binding_source]
                if target not in recorded or recorded[target] is None:
                    raise PublicationUnverified("Missing original selection input version")
                candidate_versions[target] = recorded[target]
            if any(self.version(t) != v for t, v in candidate_versions.items()):
                raise PublicationUnverified("Selection input versions differ from original maintenance submissions")
        left, right = self.maps["inc"][node["name"]], self.maps["full"][node["name"]]
        if semantics == "exact":
            model = self.client.odps.get_table(left, **self.state._address()); model.reload()
            cols = [(c.name, str(c.type)) for c in model.table_schema.columns]
            other = self.client.odps.get_table(right, **self.state._address()); other.reload()
            if not schema_equal(cols, [(c.name, str(c.type)) for c in other.table_schema.columns]):
                return {"comparison_status": "SCHEMA_MISMATCH"}
            _, counts = self.read("compare", server_bag_sql(left, right, cols), 1)
            return {"comparison_status": "BAG_EQUAL" if parse_bag_result(counts) == (0, 0, 0) else "BAG_DIFFERENT"}
        cols, a = self.read("compare_left", "SELECT * FROM " + identifier(left))
        right_cols, b = self.read("compare_right", "SELECT * FROM " + identifier(right))
        if not schema_equal(cols, right_cols):
            return {"comparison_status": "SCHEMA_MISMATCH"}
        oracle, candidates = None, None
        if upstream is not None:
            inc_cols, inc_rows = self.read("selection_left", "SELECT * FROM " + identifier(self.maps["inc"][upstream]))
            full_cols, full_rows = self.read("selection_right", "SELECT * FROM " + identifier(self.maps["full"][upstream]))
            if any(self.version(t) != v for t, v in candidate_versions.items()):
                raise PublicationUnverified("Selection input changed during result comparison")
            if not schema_equal(inc_cols, full_cols):
                return {"comparison_status": "SCHEMA_MISMATCH"}
            if any(len(r) != len(c) for c, rows in ((inc_cols, inc_rows), (full_cols, full_rows)) for r in rows):
                raise ValueError("Incomplete selection input row")
            # The SDK already supplies typed DATE/DECIMAL/integer/array cells, as for outputs.
            candidates = {"left": [dict(zip([c[0] for c in inc_cols], r)) for r in inc_rows],
                          "right": [dict(zip([c[0] for c in full_cols], r)) for r in full_rows]}
        if semantics == "approximate":
            inputs = [self.client.odps.get_table(self.maps[side][binding_source], **self.state._address())
                      for side in ("inc", "full")]
            for model in inputs:
                model.reload()
            cols_input, full_input_cols = ([(c.name, str(c.type)) for c in model.table_schema.columns] for model in inputs)
            if not schema_equal(cols_input, full_input_cols):
                return {"comparison_status": "SCHEMA_MISMATCH"}
            _, counts = self.read("oracle_input_compare", server_bag_sql(
                self.maps["inc"][binding_source], self.maps["full"][binding_source], cols_input), 1)
            if parse_bag_result(counts) != (0, 0, 0):
                return {"comparison_status": "NOT_COMPARABLE", "reason": "UNALIGNED_ORACLE_INPUT"}
            oracle_cols, oracle_rows = self.read("exact_oracle", rewrite(EXACT_BUYERS_SQL, self.maps["full"]))
            oracle = [dict(zip([c[0] for c in oracle_cols], r)) for r in oracle_rows]
            if any(self.version(t) != v for t, v in candidate_versions.items()):
                raise PublicationUnverified("Exact reference input changed during comparison")
        return validate_node(node, [dict(zip([c[0] for c in cols], r)) for r in a],
                             [dict(zip([c[0] for c in cols], r)) for r in b], oracle=oracle, candidates=candidates)

    def cancel_originals(self):
        self.state._fail_closed()
        for iid in list(self.active):
            try:
                self.client.get_instance(iid).stop()
            except Exception:
                pass  # Cancellation is a request, not a terminal-state claim; lease remains retained.

    def finish(self):
        self.stop.check()
