# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json

import re

from . import schema

from .config import DataConfig, integer

from .model import MAX_BIGINT, canonical, digest

VERSION = "generator-v6"

REQUEST_VERSION = "generator-request-v2"

DATA_FORMAT = "generator-dat-v1"

FRAMED_PROTOCOL = "generator-framed-v1"

RECEIPT_VERSION = "generator-completion-v1"

MAX_LINE_BYTES = 1024 * 1024

NULL = r"\N"

ESCAPES = {"\\": r"\\", "|": r"\p", "\n": r"\n", "\r": r"\r", "\t": r"\t"}

_UNESCAPES = {v[1]: k for k, v in ESCAPES.items()}

_INTEGER = re.compile(r"(?:0|-?[1-9][0-9]*)\Z")
_UNSUPPORTED_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]")



FORMAT_METADATA = {"data_format": DATA_FORMAT, "framed_protocol": FRAMED_PROTOCOL,
                   "encoding": "UTF-8", "delimiter": "|", "null": NULL,
                   "line_ending": "LF", "trailing_delimiter": True, "escapes": ESCAPES}

MAX_BATCH = 128

DEFAULT_MECHANISMS = {"category_count": 10, "class_count": 40, "brand_count": 400,
                      "manufacturer_count": 1000, "market_count": 6, "division_count": 5, "company_count": 3}

def request(config, action, batch_id, *, table=None, shards=1, shard=0, mechanisms=None, framing="none"):
    if not isinstance(config, DataConfig):
        raise ValueError("Direct generation requires a frozen DataConfig")
    for scheduled in config.schedule:
        integer(int(scheduled), "schedule batch", 1, MAX_BATCH)
    if action not in ("metadata", "history", "delta", "snapshot"):
        raise ValueError("Unknown direct generation action")
    integer(batch_id, "batch_id", 0, MAX_BATCH)
    if batch_id:
        config.window(batch_id)
    integer(shards, "shards", 1, 128)
    integer(shard, "shard", 0, shards - 1)
    if config.example and (shards != 1 or shard != 0):
        raise ValueError("Example generation requires one unsharded request")
    if action == "history" and batch_id != 0 or action == "delta" and batch_id == 0:
        raise ValueError("History requires batch zero; delta requires a positive batch")
    if type(framing) is not str or framing not in ("none", "records"):
        raise ValueError("Unknown direct data framing")
    if action == "metadata":
        if table is not None or shards != 1 or shard != 0 or framing != "none":
            raise ValueError("Metadata does not accept a table, sharding or framing")
    else:
        schema._spec(table)
    domain = dict(DEFAULT_MECHANISMS)
    if mechanisms is not None:
        if type(mechanisms) is not dict or set(mechanisms) - set(domain):
            raise ValueError("Unknown direct mechanism parameters")
        domain.update(mechanisms)
    for name, count in domain.items():
        integer(count, name, 1, (1 << 36) - 1)
    if domain["class_count"] < domain["category_count"] or domain["brand_count"] < domain["class_count"]:
        raise ValueError("Shared class and brand domains must cover their parent domains")
    raw = config.to_java_config()
    raw["generate"]["jar"] = ""
    result = {"version": REQUEST_VERSION, "config": raw, "action": action,
              "batch_id": batch_id, "shards": shards, "shard": shard, "mechanisms": domain}
    if action != "metadata":
        result.update(table=table, framing=framing)
    return result

def _checked_request(value):
    base = {"version", "config", "action", "batch_id", "shards", "shard", "mechanisms"}
    if type(value) is not dict or "action" not in value:
        raise ValueError("Direct request has missing or unexpected fields")
    expected = base if value["action"] == "metadata" else base | {"table", "framing"}
    if set(value) != expected:
        raise ValueError("Direct request has missing or unexpected fields")
    if value["version"] != REQUEST_VERSION:
        raise ValueError("Unsupported direct generation protocol")
    checked = request(DataConfig.from_java_config(value["config"]), value["action"], value["batch_id"],
                      table=value.get("table"), shards=value["shards"], shard=value["shard"],
                      mechanisms=value["mechanisms"], framing=value.get("framing", "none"))
    if canonical(checked) != canonical(value):
        raise ValueError("Direct request is not canonical or contains a host JAR path")
    return checked

def completion(packet, count):
    packet = _checked_request(packet)
    if packet["action"] == "metadata":
        raise ValueError("Metadata has no data completion receipt")
    integer(count, "physical_count", 0, MAX_BIGINT)
    return {"receipt_version": RECEIPT_VERSION, "complete": True, "model": VERSION,
            "data_format": DATA_FORMAT, "framing": packet["framing"], "action": packet["action"],
            "table": packet["table"], "batch_id": packet["batch_id"], "shards": packet["shards"],
            "shard": packet["shard"], "request_sha256": digest(packet), "physical_count": count}

def validate_completion(stderr, packet, count):
    """Accept exactly one whole JSON object with exact keys, types and binding."""
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate completion key: " + key)
            result[key] = value
        return result

    def invalid(value):
        raise ValueError("Nonfinite completion value: " + value)

    if type(stderr) is bytes:
        stderr = stderr.decode("utf-8", errors="strict")
    if type(stderr) is not str:
        raise ValueError("Expected UTF-8 completion JSON")
    receipt = json.loads(stderr, object_pairs_hook=unique, parse_constant=invalid)
    expected = completion(packet, count)
    if type(receipt) is not dict or canonical(receipt) != canonical(expected):
        raise ValueError("Missing or conflicting generator completion receipt")
    return receipt

def _layout(action, framing):
    if action not in ("delta", "history", "snapshot") or framing not in ("none", "records"):
        raise ValueError("Unknown DAT action or framing")
    return 3 if framing == "records" else 1 if action == "delta" else 0

def _supported_string(value):
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeError:
        raise ValueError("Malformed UTF-8 / surrogate in DAT string") from None
    if _UNSUPPORTED_CONTROL.search(value) is not None:
        raise ValueError("Unsupported control character in DAT string")

def _encode_field(value):
    if value is None:
        return NULL
    if type(value) is not str:
        return str(value)
    _supported_string(value)
    return "".join(ESCAPES.get(c, c) for c in value)

def _decode_string(cell):
    _supported_string(cell)
    if any(c in cell for c in "\t\r\n"):
        raise ValueError("Raw control character in DAT cell")
    if "\\" not in cell:
        return cell
    result, index = [], 0
    while index < len(cell):
        character = cell[index]
        if character == "\\":
            index += 1
            if index == len(cell) or cell[index] not in _UNESCAPES:
                raise ValueError("Unknown or incomplete DAT escape")
            character = _UNESCAPES[cell[index]]
        result.append(character)
        index += 1
    return "".join(result)

def _parse_integer(cell, *, nonnegative=False):
    if _INTEGER.fullmatch(cell) is None:
        raise ValueError("Noncanonical integer DAT value")
    # Bound before int() so a malicious MiB integer never triggers huge conversion.
    if len(cell.lstrip("-")) > 19:
        raise ValueError("Integer DAT value overflows BIGINT")
    value = int(cell)
    if not (0 if nonnegative else -(1 << 63)) <= value <= MAX_BIGINT:
        raise ValueError("Integer DAT value overflows BIGINT")
    return value

def _audit(table, spec, row, action, kind):
    if action == "delta":
        if (kind not in ("I", "U", "D") or (spec.get("scd") or spec.get("immutable")) and kind != "I"
                or table == "s_inventory" and kind == "D"):
            raise ValueError("Unexpected physical operation")
    elif kind != "R":
        raise ValueError("Malformed DAT data kind")
    if action == "delta" and "op_type" in row and kind != "D" and not spec.get("scd") and row["op_type"] != kind:
        raise ValueError("Operation type conflicts with the row audit")
    if action == "history" and "op_type" in row and (row["batch_id"] != 0 or row["op_type"] != "I"):
        raise ValueError("History must contain only batch-zero initial rows")

def encode_row(table, row, *, action="history", kind=None, framing="none", shard=0):
    """The sole DAT business codec, also usable to produce explicit record frames."""
    _layout(action, framing)
    spec = schema._spec(table)
    integer(shard, "shard", 0, 127)
    if framing == "none" and shard != 0:
        raise ValueError("Pure DAT has no shard identity field")
    if kind == "C":
        if framing != "records":
            raise ValueError("Completion rows require records framing")
        integer(row, "record_count", 0, MAX_BIGINT)
        values = ["C", str(shard), str(row)] + [NULL] * len(spec["columns"])
    else:
        validated = schema.validate_row(table, row)
        kind = (validated.get("op_type") if action == "delta" else "R") if kind is None else kind
        _audit(table, spec, validated, action, kind)
        values = [kind, str(shard), NULL] if framing == "records" else [kind] if action == "delta" else []
        values += [_encode_field(validated[c["name"]]) for c in spec["columns"]]
    line = "|".join(values) + "|\n"
    if line.startswith("\ufeff"):
        raise ValueError("DAT rows must not start with a UTF-8 BOM")
    if len(line.encode("utf-8")) > MAX_LINE_BYTES:
        raise ValueError("Encoded DAT row exceeds 1 MiB")
    return line

def decode_line(table, line, *, action="delta", framing="none", expected_shard=None):
    control = _layout(action, framing)
    spec = schema._spec(table)
    if expected_shard is not None:
        if type(expected_shard) is not int or not 0 <= expected_shard <= 127:
            raise ValueError("expected_shard must be a strict integer in [0,127]")
        if framing != "records":
            raise ValueError("Pure DAT has no shard identity to validate")
    if type(line) is bytes:
        if len(line) > MAX_LINE_BYTES:
            raise ValueError("Encoded DAT row exceeds 1 MiB")
        try:
            line = line.decode("utf-8", errors="strict")
        except UnicodeError:
            raise ValueError("Malformed UTF-8 DAT row") from None
    if type(line) is not str:
        raise ValueError("Expected one UTF-8 DAT row")
    try:
        size = len(line.encode("utf-8", errors="strict"))
    except UnicodeError:
        raise ValueError("Malformed UTF-8 DAT row") from None
    if (size > MAX_LINE_BYTES or line.startswith("\ufeff") or not line.endswith("|\n")
            or "\r" in line or "\n" in line[:-1] or "\t" in line):
        raise ValueError("Expected one complete LF-terminated DAT row with trailing pipe")
    fields = line[:-2].split("|")  # Explicitly retain empty source fields.
    if len(fields) != control + len(spec["columns"]):
        raise ValueError("DAT row does not match the selected table schema")
    kind = fields[0] if control else "R"
    if framing == "records":
        actual_shard = _parse_integer(fields[1], nonnegative=True)
        if actual_shard > 127 or expected_shard is not None and actual_shard != expected_shard:
            raise ValueError("Unexpected DAT shard identity")
        if kind == "C":
            count = _parse_integer(fields[2], nonnegative=True)
            if any(cell != NULL for cell in fields[3:]):
                raise ValueError("Completion source fields must all be NULL")
            return kind, count
        if fields[2] != NULL:
            raise ValueError("Data record_count must be NULL")
    row = {}
    for column, cell in zip(spec["columns"], fields[control:]):
        if cell == NULL:
            value = None
        elif column["type"] == "STRING":
            value = _decode_string(cell)
        elif column["type"] == "BIGINT":
            value = _parse_integer(cell)
        else:
            value = cell
        row[column["name"]] = value
    validated = schema.validate_row(table, row)
    if validated != row:
        raise ValueError("Noncanonical DAT row values")
    _audit(table, spec, validated, action, kind)
    return kind, validated

def table_stream_count(rows, *, shards=1):
    integer(shards, "shards", 1, 128)
    if (not isinstance(rows, (list, tuple)) or len(rows) != 1
            or not isinstance(rows[0], (list, tuple)) or len(rows[0]) != 4
            or any(type(v) is not int or v < 0 for v in rows[0])):
        raise ValueError("TABLE_STREAM_RECEIPT: malformed completion summary")
    actual, receipts, declared, invalid = rows[0]
    if receipts != shards or declared != actual or invalid:
        raise ValueError("TABLE_STREAM_RECEIPT: missing, conflicting or incomplete stream")
    return actual

def _check_batch_names(checks):
    if not 1 <= len(checks) <= 8:
        raise ValueError("ADMISSION_BATCH: expected 1-8 checks")
    names = [check["name"] for check in checks]
    if (any(type(name) is not str or not name for name in names)
            or len(set(names)) != len(names)):
        raise ValueError("ADMISSION_BATCH: expected unique nonempty check names")
    return names

def check_batch_values(checks, rows):
    """Validate every named result independently and restore admission check order."""
    names = _check_batch_names(checks)
    values = {}
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != 2:
            raise ValueError("ADMISSION_BATCH_RESULT: expected two columns per row")
        name, value = row
        if type(name) is not str or name not in names or name in values:
            raise ValueError("ADMISSION_BATCH_RESULT: unknown or duplicate check name")
        if type(value) is not int or value < 0:
            raise ValueError("ADMISSION_BATCH_RESULT: expected a nonnegative integer count")
        values[name] = value
    if len(values) != len(names):
        raise ValueError("ADMISSION_BATCH_RESULT: missing check names")
    return {name: values[name] for name in names}
