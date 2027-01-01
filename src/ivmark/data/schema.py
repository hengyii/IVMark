# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""读取 Java 共享 ODS registry；不维护第二份表结构。"""
from __future__ import annotations

from copy import deepcopy
from decimal import Decimal, InvalidOperation, localcontext
from functools import lru_cache
import json
import re

from importlib.resources import files

_SCHEMA_PATH = files("ivmark") / "_schema" / "schema.json"
_DECIMAL = re.compile(r"DECIMAL\((\d+),(\d+)\)", re.ASCII)
_DECIMAL_VALUE = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)", re.ASCII)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"schema 中重复的键: {key}")
        result[key] = value
    return result


def _registry():
    registry = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    if (not isinstance(registry, dict) or registry.get("schema_version") != "ods_v2.0"
            or registry.get("generation_version") != "native-row-v4"):
        raise ValueError("The ODS-only schema v2.0 with native-row-v4 is required")
    if set(registry) != {"schema_version", "generation_version", "temporal_reference_roles",
                         "foreign_keys", "column_sets", "tables"}:
        raise ValueError("ODS schema fields are missing or undeclared")
    return registry


@lru_cache(maxsize=1)
def _specs() -> dict[str, dict]:
    registry = _registry()
    specs = registry["tables"]
    for table, spec in specs.items():
        columns = list(spec["columns"])
        for name in spec.get("include", []):
            columns.extend(deepcopy(registry["column_sets"][name]))
        spec["columns"] = columns
        names = [column["name"] for column in columns]
        if len(names) != len(set(names)):
            raise ValueError(f"{table}: 重复列")
        by_name = {c["name"]: c for c in columns}
        for key_kind in ("primary_key", "business_key"):
            keys = spec[key_kind]
            if not keys or len(keys) != len(set(keys)):
                raise ValueError(f"{table}: 无效 {key_kind}")
            for name in keys:
                if name not in by_name or by_name[name]["nullable"]:
                    raise ValueError(f"{table}: {key_kind} 列必须存在且非空: {name}")
        for column in columns:
            if set(column) not in ({"name", "type", "nullable"}, {"name", "type", "nullable", "generation_role"}):
                raise ValueError(f"{table}: 列字段缺失或包含未声明字段")
            if "generation_role" in column and (column["generation_role"] != "date" or column["type"] != "STRING"):
                raise ValueError(f"{table}: generation_role 必须是 STRING 日期列")
            kind = column["type"]
            match = _DECIMAL.fullmatch(kind)
            if kind not in ("STRING", "BIGINT") and not match:
                raise ValueError(f"{table}: 不支持类型 {kind}")
            if match and not (1 <= int(match[1]) <= 38 and 0 <= int(match[2]) <= int(match[1])):
                raise ValueError(f"{table}: 无效 decimal 精度 {kind}")
            if type(column["nullable"]) is not bool:
                raise ValueError(f"{table}: nullable 必须是 bool")
    return specs


def table_specs() -> dict[str, dict]:
    """返回完整、可独立修改的表规格副本，包含展开的公共列。"""
    return deepcopy(_specs())


def temporal_reference_roles() -> dict[str, dict[str, str]]:
    return _registry()["temporal_reference_roles"]


def _validate_foreign_keys(declared, specs, *, complete=False):
    """安全展开 registry 分组或检查 metadata 平铺声明；保留 Java 的遍历顺序。"""
    from .model import FK_NULL_ANY, FK_NULL_SCD, _required_foreign_key_contract
    if not isinstance(declared, list) or not declared:
        raise ValueError("native schema 必须声明非空 foreign_keys")
    fields = {"source_table", "columns", "target_table", "target_columns", "encoding", "null_policy"}
    grouped_fields = {"target_table", "target_columns", "encoding", "references"}
    grouped = isinstance(declared[0], dict) and "references" in declared[0]
    expanded = []
    for entry in declared:
        if not isinstance(entry, dict) or set(entry) != (grouped_fields if grouped else fields):
            raise ValueError("foreign_keys 字段不完整或含未知字段，不能混用分组和平铺声明")
        if not grouped:
            expanded.append(deepcopy(entry))
            continue
        refs, keys = entry["references"], entry["target_columns"]
        if not isinstance(refs, dict) or not refs:
            raise ValueError("foreign_keys references 必须是非空对象")
        if not isinstance(keys, list) or not keys or any(type(k) is not str for k in keys):
            raise ValueError("foreign_keys target_columns 必须是非空列名数组")
        for source, groups in refs.items():
            if not isinstance(groups, list) or not groups:
                raise ValueError("foreign_keys references 必须包含非空列组数组")
            for columns in groups:
                expanded.append({"source_table": source, "columns": deepcopy(columns),
                                 "target_table": entry["target_table"], "target_columns": list(keys),
                                 "encoding": entry["encoding"],
                                 "null_policy": FK_NULL_SCD if "source_version" in keys else FK_NULL_ANY})
    seen = set()
    for fk in expanded:
        if not isinstance(fk, dict) or set(fk) != fields:
            raise ValueError("foreign_keys 字段不完整或含未知字段")
        if (type(fk["source_table"]) is not str or type(fk["target_table"]) is not str
                or fk["source_table"] not in specs or fk["target_table"] not in specs):
            raise ValueError("foreign_keys 引用未知表")
        for table, names in ((fk["source_table"], fk["columns"]), (fk["target_table"], fk["target_columns"])):
            columns = {c["name"]: c for c in specs[table]["columns"]}
            if (not isinstance(names, list) or not names or any(type(n) is not str for n in names)
                    or len(set(names)) != len(names) or not set(names) <= set(columns)):
                raise ValueError("foreign_keys 列声明非法: " + table)
        if len(fk["columns"]) != len(fk["target_columns"]):
            raise ValueError("foreign_keys 复合键维数不匹配")
        if fk["encoding"] not in ("identity", "date", "clock", "integer"):
            raise ValueError("foreign_keys encoding 未支持")
        source_types = {c["name"]: c["type"] for c in specs[fk["source_table"]]["columns"]}
        target_types = {c["name"]: c["type"] for c in specs[fk["target_table"]]["columns"]}
        for source, target in zip(fk["columns"], fk["target_columns"]):
            a, b = source_types[source], target_types[target]
            encoding = fk["encoding"]
            if (encoding == "identity" and a != b or encoding != "identity" and b != "BIGINT"
                    or encoding in ("date", "clock") and a != "STRING"
                    or encoding == "integer" and a not in ("STRING", "BIGINT")):
                raise ValueError("foreign_keys 编码与列类型不匹配")
        scd_key = "source_version" in fk["target_columns"]
        if scd_key and (not specs[fk["target_table"]].get("scd") or fk["encoding"] != "identity"
                        or fk["target_columns"] != specs[fk["target_table"]]["primary_key"]):
            raise ValueError("foreign_keys SCD 必须关联完整业务键与版本")
        if fk["null_policy"] != (FK_NULL_SCD if scd_key else FK_NULL_ANY):
            raise ValueError("foreign_keys null_policy 与关联键不匹配")
        key = (fk["source_table"], fk["target_table"], fk["encoding"],
               tuple(sorted(zip(fk["columns"], fk["target_columns"]))))
        if key in seen:
            raise ValueError("foreign_keys 重复声明")
        seen.add(key)
    if complete:
        # 最低覆盖约束不执行 source 表达式；增加可空分量也不能冒充必要关联。
        for needed in _required_foreign_key_contract(specs):
            key = (needed["source_table"], needed["target_table"], needed["encoding"],
                   tuple(sorted(zip(needed["columns"], needed["target_columns"]))))
            if key not in seen:
                raise ValueError("foreign_keys 缺少必要关联: " + needed["source_table"] + "." + ",".join(needed["columns"]))
    return expanded


@lru_cache(maxsize=1)
def explicit_foreign_keys():
    """Return the required explicit foreign-key contract; no expression fallback."""
    from .model import freeze
    registry = _registry()
    return freeze(_validate_foreign_keys(registry.get("foreign_keys"), _specs(), complete=True))


def _spec(table: str) -> dict:
    if type(table) is not str or table not in _specs():
        raise ValueError(f"未知 ODS 表: {table!r}")
    return _specs()[table]


@lru_cache(maxsize=32)
def _decimal_metadata(kind: str):
    """Cache type invariants, not schema columns or caller decimal contexts."""
    match = _DECIMAL.fullmatch(kind)
    if match is None:
        return None
    precision, scale = int(match[1]), int(match[2])
    # Tuple construction is exact and independent of the caller's context.
    return (precision, scale, Decimal((0, (1,), precision - scale)),
            Decimal((0, (1,), -scale)), f".{scale}f")


def _normalize(table: str, column: dict, value):
    name, kind = column["name"], column["type"]
    label = f"{table}.{name}"
    if value is None:
        if not column["nullable"]:
            raise ValueError(f"{label}: 不允许 null")
        return None
    if kind == "STRING":
        if type(value) is not str:
            raise ValueError(f"{label}: 必须是 string")
        # UTF-8 编码检查排除不合法的单独 surrogate，避免跨语言键漂移。
        try:
            value.encode("utf-8")
        except UnicodeError as exc:
            raise ValueError(f"{label}: 无效 Unicode") from exc
        return value
    if kind == "BIGINT":
        if type(value) is not int or not -(2**63) <= value < 2**63:
            raise ValueError(f"{label}: 必须是有符号64位整数（不接受 bool/float/string）")
        return value
    metadata = _decimal_metadata(kind)
    if metadata is None:
        raise ValueError(f"{label}: 不支持类型 {kind}")
    if not isinstance(value, Decimal) and (type(value) is not str or not _DECIMAL_VALUE.fullmatch(value)):
        raise ValueError(f"{label}: decimal 必须是精确十进制 string 或 Decimal")
    precision, scale, bound, quantum, format_spec = metadata
    try:
        number = Decimal(value)
        if not number.is_finite() or number.copy_abs() >= bound:
            raise ValueError(f"{label}: decimal 非有限值或溢出")
        with localcontext() as context:
            context.prec = max(precision + scale + 2, len(number.as_tuple().digits) + scale + 2)
            # Preserve scaleb's inherited traps/clamping for unusual exponent limits.
            if (-scale < context.Emin or -scale > context.Emax
                    or context.clamp and -scale > context.Etop()):
                quantum = Decimal(1).scaleb(-scale)
            normalized = number.quantize(quantum)
        if normalized != number:
            raise ValueError(f"{label}: decimal 不能舍入")
        if not normalized:
            normalized = normalized.copy_abs()
        return format(normalized, format_spec)
    except (InvalidOperation, OverflowError) as exc:
        raise ValueError(f"{label}: 无效 decimal") from exc


def validate_row(table: str, row: dict) -> dict:
    """严格检查全部列、未知列、nullable与类型，返回规范化的新字典。"""
    spec = _spec(table)
    if type(row) is not dict:
        raise ValueError(f"{table}: row 必须是 dict")
    expected = {column["name"] for column in spec["columns"]}
    missing, unknown = expected - row.keys(), row.keys() - expected
    if missing or unknown:
        raise ValueError(f"{table}: 缺少列={sorted(missing)}, 未知列={sorted(unknown, key=str)}")
    return {column["name"]: _normalize(table, column, row[column["name"]]) for column in spec["columns"]}


def _key(table: str, row: dict, key_kind: str) -> str:
    spec = _spec(table)
    if type(row) is not dict:
        raise ValueError(f"{table}: row 必须是 dict")
    by_name = {column["name"]: column for column in spec["columns"]}
    values = []
    for name in spec[key_kind]:
        if name not in row:
            raise ValueError(f"{table}: 缺少键列 {name}")
        values.append(_normalize(table, by_name[name], row[name]))
    return json.dumps(values, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def row_key(table: str, row: dict) -> str:
    """按声明顺序编码 PK JSON 数组；支持仅含键列的删除记录。"""
    return _key(table, row, "primary_key")


def business_key(table: str, row: dict) -> str:
    """按声明顺序编码业务键 JSON 数组，不包含 SCD 版本。"""
    return _key(table, row, "business_key")
