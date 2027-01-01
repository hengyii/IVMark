# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""ODS 纯值对象及共享的声明式字段契约；不包含规划或状态归并算法。"""
from __future__ import annotations

import importlib
import json
import re
from dataclasses import dataclass, field
from decimal import Decimal
from hashlib import sha256
from typing import Mapping

Snapshot = Mapping[str, list[dict]]
AUDIT = frozenset({"gmt_create", "gmt_modified", "batch_id", "source_sequence", "op_type", "source_null_mask"})
MAX_BIGINT = (1 << 63) - 1
MAX_SCALE = 100000
# TPC-DS 预定义规模；其他整数 SF 的维度基数来自 LOG 插值且非单调，ODS 不接受。
DEFINED_SCALES = (1, 10, 100, 300, 1000, 3000, 10000, 30000, 100000)
MAX_SAMPLE_ROOTS = 100
FK_NULL_ANY = "任意分量空则无关联；非空必须存在"
FK_NULL_SCD = "业务键与版本必须同时空或同时非空；非空必须存在"
CLOSED_SAMPLE_LIMITS = {
    "max_root_entities_per_stream": MAX_SAMPLE_ROOTS,
    "max_item_permutation_entries_per_sales_stream": 250000,
    "max_scd_prefix_rows": 250000,
    "max_scd_dependency_rows_per_request": 250000,
    "max_dependency_generated_rows": 1000000,
    "max_records": 20000,
    "max_serialized_utf8_bytes": 32 * 1024 * 1024,
    "max_closure_rounds": 16,
    "max_lookup_cache_entries": 4096,
}


def zero_delta(table, specs, budgets):
    groups = [specs[table]["group"]]
    if specs[table]["kind"] == "return":
        groups.append(specs[RETURN_GROUPS[groups[0]].head]["group"])
    for group in groups:
        counts = budgets.get(group)
        if (type(counts) is not dict or set(counts) not in ({"I", "U", "D"}, {"UPSERT"})
                or any(type(value) is not int or value != 0 for value in counts.values())):
            return False
    return True


def java_business_number(value):
    """严格解码 Java 业务键；不把非法身份解释成零。"""
    if not isinstance(value, str) or not re.fullmatch(r"[A-P]{16}", value):
        raise ValueError("非法 Java 业务键")
    high, low = (sum((ord(c) - 65) << (4 * i) for i, c in enumerate(part))
                 for part in (value[:8], value[8:]))
    number = (high << 32) | low
    if not 1 <= number <= MAX_BIGINT:
        raise ValueError("Java 业务键超出正 long 范围")
    return number


def scd_version_count(base, physical):
    """源 SF 的真实尾实体可以不足 2/3 版，不推造范围外历史。"""
    counts = {0: 1, 1: 2, 3: 3}
    if type(base) is not int or type(physical) is not int or not 1 <= base <= physical:
        raise ValueError("SCD 业务基行超出源 SF 范围")
    if (base - 1) % 6 not in counts:
        raise ValueError("不是 SCD 业务实体首行")
    return min(counts[(base - 1) % 6], physical - base + 1)


def scd_business_count(physical):
    return physical // 6 * 3 + (0, 1, 2, 2, 3, 3)[physical % 6]


def _json_value(value):
    if isinstance(value, Mapping):
        if any(not isinstance(k, str) for k in value):
            raise ValueError("规范 JSON 的对象键必须是字符串")
        return {k: _json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(v) for v in value]
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("decimal 必须有限")
        return format(value, "f")
    if value is None or type(value) in (str, int, float, bool):
        return value
    raise ValueError("不支持的 JSON 值类型: %s" % type(value).__name__)


def canonical(value) -> str:
    """UTF-8、排序键、无空白、拒绝非有限数；decimal 以精确字符串传输。"""
    return json.dumps(_json_value(value), sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)


def digest(value) -> str:
    return sha256(canonical(value).encode("utf-8")).hexdigest()


def clone(value):
    return json.loads(canonical(value))


class FrozenDict(dict):
    """兼容 JSON/dict 接口的递归只读字典；对外导出须使用 clone。"""
    def _readonly(self, *args, **kwargs):
        raise TypeError("冻结对象不可修改")

    __setitem__ = __delitem__ = clear = pop = popitem = setdefault = update = _readonly
    __ior__ = _readonly

    def __deepcopy__(self, memo):
        return self


class FrozenList(list):
    """保留调用方 list 接口，防止计划清单冻结后被原地追加或重排。"""
    def _readonly(self, *args, **kwargs):
        raise TypeError("冻结清单不可修改")

    __setitem__ = __delitem__ = append = extend = insert = pop = remove = clear = _readonly
    sort = reverse = __iadd__ = __imul__ = _readonly

    def __deepcopy__(self, memo):
        return self


def freeze(value):
    if isinstance(value, Mapping):
        return FrozenDict({k: freeze(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(freeze(v) for v in value)
    return value


def schema_module():
    """延迟导入，配置解析不要求 schema 或远端 SDK 已安装。"""
    return importlib.import_module("ivmark.data.schema")


@dataclass(frozen=True)
class Operation:
    table: str
    key: str
    before: dict | None
    after: dict | None

    def __post_init__(self):
        if not isinstance(self.table, str) or not self.table or not isinstance(self.key, str):
            raise ValueError("operation 缺少 table/key")
        if self.before is None and self.after is None:
            raise ValueError("operation 不能同时缺少 before/after")
        for name in ("before", "after"):
            value = getattr(self, name)
            if value is not None:
                if not isinstance(value, Mapping):
                    raise ValueError("operation image 必须是完整对象")
                object.__setattr__(self, name, freeze(clone(value)))

    @property
    def op_id(self) -> str:
        return digest(self.to_dict())

    @property
    def kind(self) -> str:
        return "D" if self.after is None else ("I" if self.before is None else "U")

    def to_dict(self) -> dict:
        return clone({"table": self.table, "key": self.key,
                      "before": self.before, "after": self.after})

    @classmethod
    def from_dict(cls, raw) -> Operation:
        if not isinstance(raw, Mapping) or set(raw) != {"table", "key", "before", "after"}:
            raise ValueError("operation 字段不完整或含未知字段")
        return cls(**raw)


@dataclass(frozen=True)
class Channel:
    head: str
    line: str
    returns: str
    head_id: str
    line_id: str
    return_id: str
    head_prefix: str
    line_prefix: str
    return_prefix: str
    date_column: str
    time_column: str
    price_column: str


CHANNELS = {
    "store_orders": Channel("s_purchase", "s_purchase_lineitem", "s_store_returns",
                            "purc_purchase_id", "plin_purchase_id", "sret_purchase_id",
                            "purc", "plin", "sret", "purc_purchase_date",
                            "purc_purchase_time", "plin_sale_price"),
    "catalog_orders": Channel("s_catalog_order", "s_catalog_order_lineitem", "s_catalog_returns",
                              "cord_order_id", "clin_order_id", "cret_order_id",
                              "cord", "clin", "cret", "cord_order_date",
                              "cord_order_time", "clin_sales_price"),
    "web_orders": Channel("s_web_order", "s_web_order_lineitem", "s_web_returns",
                          "word_order_id", "wlin_order_id", "wret_order_id",
                          "word", "wlin", "wret", "word_order_date",
                          "word_order_time", "wlin_sales_price"),
}
ENTITY_TABLES = {name: "s_" + name for name in (
    "item", "store", "call_center", "web_site", "web_page", "customer",
    "customer_address", "promotion", "warehouse", "catalog_page")}
RETURN_GROUPS = {name.replace("orders", "returns"): channel for name, channel in CHANNELS.items()}
SCD_TABLES = frozenset({"s_item", "s_store", "s_call_center", "s_web_site", "s_web_page"})
E2_TABLES = frozenset("s_" + n for n in (
    "category", "class", "brand", "manufacturer", "product", "market", "division", "company"))
ENTITY_KEYS = {
    "s_item": "item_item_id", "s_store": "stor_store_id", "s_call_center": "call_center_id",
    "s_web_site": "wsit_web_site_id", "s_web_page": "wpag_web_page_id",
    "s_customer": "cust_customer_id", "s_customer_address": "cadr_address_id",
    "s_promotion": "prom_promotion_id", "s_warehouse": "wrhs_warehouse_id",
}
# 显式业务外键，而不是对任意同值字符串猜测引用。
REF_SUFFIXES = {
    "item_id": ("s_item", "item_item_id"),
    "store_id": ("s_store", "stor_store_id"),
    "call_center_id": ("s_call_center", "call_center_id"),
    "web_site_id": ("s_web_site", "wsit_web_site_id"),
    "web_page_id": ("s_web_page", "wpag_web_page_id"),
    "customer_id": ("s_customer", "cust_customer_id"),
    "address_id": ("s_customer_address", "cadr_address_id"),
    "promotion_id": ("s_promotion", "prom_promotion_id"),
    "warehouse_id": ("s_warehouse", "wrhs_warehouse_id"),
    "ship_mode_id": ("ship_mode", "sm_ship_mode_id"),
    "shipmode_id": ("ship_mode", "sm_ship_mode_id"),
    "reason_id": ("reason", "r_reason_id"),
    "catalog_page_id": ("s_catalog_page", "cpag_id"),
    "demographics_id": ("customer_demographics", "cd_demo_sk"),
    "household_id": ("household_demographics", "hd_demo_sk"),
    "income_band_sk": ("income_band", "ib_income_band_sk"),
}


def reference_version_fields(column: str, target: str) -> tuple[str, ...]:
    """兼容列前缀与共享投影 source_*_version；不保存或推算 DWD 代理键。"""
    return (column.removesuffix("_id") + "_source_version",
            column.removesuffix("_id") + "_version", "source_" + target.removeprefix("s_") + "_version")


def references(table: str, row: Mapping, *, include_null=False):
    """只共享关联声明；时点/数量/删除安全由 oracle 独立判断。"""
    declared = schema_module().explicit_foreign_keys()
    seen = set()
    for fk in declared:
        if fk["source_table"] != table or fk["encoding"] != "identity":
            continue
        # 复合键整体存在性另由 oracle 检查；此处供 SCD 时点/版本检查使用。
        if len(fk["columns"]) != 1 and fk["target_table"] not in SCD_TABLES:
            continue
        column, key = fk["columns"][0], fk["target_columns"][0]
        identity = (column, fk["target_table"], key)
        if identity in seen:
            continue
        seen.add(identity)
        value = row.get(column)
        if value is not None or include_null:
            yield column, fk["target_table"], key, value


def _named_references(table, row, *, include_null=False):
    for column, value in row.items():
        if value is None and not include_null:
            continue
        if column.endswith("_ref"):
            matches = [t for t in E2_TABLES if column == t[2:] + "_ref"
                       or column.endswith("_" + t[2:] + "_ref")]
            if len(matches) != 1:
                raise ValueError("未声明的 E2 引用: %s.%s" % (table, column))
            yield column, matches[0], "snapshot_id", value
        else:
            for suffix, (target, key) in REF_SUFFIXES.items():
                if (column == suffix or column.endswith("_" + suffix)) and target != table:
                    yield column, target, key, value
                    break


def foreign_key_contract(specs):
    """Return the explicit generator foreign-key contract."""
    return clone(schema_module().explicit_foreign_keys())


def _required_foreign_key_contract(specs):
    """仅检查必要关联覆盖，不作为执行 FK；不读取旧 source/projection 表达式。"""
    result = []

    def add(table, columns, target, keys, encoding="identity"):
        result.append({"source_table": table, "columns": columns, "target_table": target,
                       "target_columns": keys, "encoding": encoding,
                       "null_policy": FK_NULL_SCD if "source_version" in keys else FK_NULL_ANY})

    # 原生契约中这三个头字段固定空；真实配送方式/网站关联位于订单行。
    head_placeholders = {("s_catalog_order", "cord_ship_mode_id"),
                         ("s_web_order", "word_ship_mode_id"), ("s_web_order", "word_web_site_id")}
    for table, spec in specs.items():
        names = {c["name"]: None for c in spec["columns"]}
        for column, target, key, _ in _named_references(table, names, include_null=True):
            if (table, column) in head_placeholders:
                continue
            columns, keys = [column], [key]
            if target in SCD_TABLES:
                versions = [f for f in reference_version_fields(column, target) if f in names]
                if table == "s_product" and column == "item_id":
                    versions = ["source_version"]
                if versions:
                    columns.append(versions[0])
                    keys.append("source_version")
            add(table, columns, target, keys)
        for column in spec["columns"]:
            if column.get("generation_role") == "date":
                add(table, [column["name"]], "date_dim", ["d_date_sk"], "date")
        for c in CHANNELS.values():
            if table == c.head:
                add(table, [c.time_column], "time_dim", ["t_time_sk"])
            elif table == c.line:
                add(table, [c.line_id], c.head, [c.head_id])
            elif table == c.returns:
                add(table, [c.return_prefix + "_return_time"], "time_dim", ["t_time_sk"], "clock")
                add(table, [c.return_id, c.return_prefix + "_line_number"], c.line,
                    [c.line_id, c.line_prefix + "_line_number"], "integer")
        if table == "s_catalog_order_lineitem":
            add(table, ["clin_catalog_number", "clin_catalog_page_number"], "s_catalog_page",
                ["cpag_catalog_number", "cpag_catalog_page_number"])
    return result


def snapshot_id(table: str, row: Mapping, specs=None) -> str:
    """共享 registry 的 typed E2 编码，与 Java [table,[[name,type,value],...]] 一致。"""
    spec = (specs if specs is not None else schema_module().table_specs())[table]
    columns = sorted(spec["columns"], key=lambda c: c["name"])
    return digest([table, [[c["name"], c["type"], row[c["name"]]] for c in columns
                           if c["name"] not in AUDIT and c["name"] != "snapshot_id"]])


@dataclass(frozen=True)
class DeltaPlan:
    operations: list[Operation]
    logical_counts: dict
    batch_id: int
    config_fingerprint: str = ""
    parent_fingerprint: str = ""
    baseline_counts: dict = field(default_factory=dict)
    window: dict = field(default_factory=dict)
    generator: str = "generator-v6"

    def __post_init__(self):
        if type(self.batch_id) is not int or not 1 <= self.batch_id <= 128:
            raise ValueError("batch_id 必须是 [1, 128] 内的严格整数")
        if self.generator != "generator-v6":
            raise ValueError("DeltaPlan 必须绑定 generator-v6")
        if not isinstance(self.operations, (list, tuple)) or any(not isinstance(op, Operation) for op in self.operations):
            raise ValueError("operations 必须包含 Operation")
        identities = [(op.table, op.key) for op in self.operations]
        if len(set(identities)) != len(identities):
            raise ValueError("同批同键只能有一条最终操作")
        object.__setattr__(self, "operations", FrozenList(self.operations))
        for name in ("logical_counts", "baseline_counts", "window"):
            object.__setattr__(self, name, freeze(clone(getattr(self, name))))

    @property
    def physical_counts(self) -> dict:
        result = {}
        for op in self.operations:
            counts = result.setdefault(op.table, {"I": 0, "U": 0, "D": 0})
            counts[op.kind] += 1
        return result

    def workload_summary(self, config) -> dict:
        """只读统计已通过 adapter/oracle 的计划；不参与序列化或计划指纹。"""
        if self.config_fingerprint != config.fingerprint():
            raise ValueError("统计配置与冻结计划指纹不匹配")
        return workload_summary(config, self.operations, self.logical_counts,
                                self.baseline_counts, self.batch_id)

    @property
    def plan_id(self) -> str:
        return digest(self.to_dict())

    def to_dict(self) -> dict:
        return clone({"operations": [op.to_dict() for op in self.operations],
                      "logical_counts": self.logical_counts, "batch_id": self.batch_id,
                      "config_fingerprint": self.config_fingerprint,
                      "parent_fingerprint": self.parent_fingerprint,
                      "baseline_counts": self.baseline_counts, "window": self.window,
                      "generator": self.generator, "physical_counts": self.physical_counts})

    @classmethod
    def from_dict(cls, raw) -> DeltaPlan:
        fields = {"operations", "logical_counts", "batch_id", "config_fingerprint",
                  "parent_fingerprint", "baseline_counts", "window", "generator", "physical_counts"}
        if not isinstance(raw, Mapping) or set(raw) != fields:
            raise ValueError("DeltaPlan 字段不完整或含未知字段")
        if not isinstance(raw["operations"], list):
            raise ValueError("operations 必须是数组")
        for name in ("logical_counts", "baseline_counts", "window", "physical_counts"):
            if not isinstance(raw[name], Mapping):
                raise ValueError(name + " 必须是对象")
        for name in ("config_fingerprint", "parent_fingerprint", "generator"):
            if not isinstance(raw[name], str):
                raise ValueError(name + " 必须是字符串")
        for section in ("physical_counts", "logical_counts"):
            for name, counts in raw[section].items():
                allowed = ({"I", "U", "D"},) if section == "physical_counts" else ({"I", "U", "D"}, {"UPSERT"})
                if not isinstance(counts, Mapping) or set(counts) not in allowed:
                    raise ValueError(section + " 计数结构非法: " + str(name))
                if any(type(n) is not int or not 0 <= n <= MAX_BIGINT for n in counts.values()):
                    raise ValueError(section + " 必须使用非负严格整数")
        if any(type(n) is not int or not 0 <= n <= MAX_BIGINT for n in raw["baseline_counts"].values()):
            raise ValueError("baseline_counts 必须使用非负严格整数")
        data = clone(raw)
        physical = data.pop("physical_counts")
        data["operations"] = [Operation.from_dict(op) for op in data["operations"]]
        result = cls(**data)
        if canonical(result.physical_counts) != canonical(physical):
            raise ValueError("物理操作计数与操作清单不一致")
        return result


def shipment_inventory_insert_count(counts: Mapping) -> int:
    """Read the derived count from independently counted inventory operations."""
    if set(counts) != {"I", "U", "D"} or any(type(n) is not int or not 0 <= n <= MAX_BIGINT for n in counts.values()):
        raise ValueError("shipment-v1: invalid physical inventory counts")
    if counts["U"] or counts["D"]:
        raise ValueError("shipment-v1: physical inventory operations must be insert-only")
    return counts["I"]


def workload_summary(config, operations, logical_counts, baseline_counts, batch_id) -> dict:
    """从已验证的操作和冻结配置派生单批统计，不读取/复制快照或信任外部统计。

    逻辑事件按预算根归属：订单附属行不另计事件，SCD 读取逻辑 op_type，
    库存保留 UPSERT 语义。这里只核对计数，不代替 schema/FK/时点 preflight。
    未定义的比值返回 None；baseline 装载不冒充一次 delta。
    """
    if type(batch_id) is not int or not 0 <= batch_id <= MAX_BIGINT:
        raise ValueError("统计 batch_id 必须为非负整数")
    if not isinstance(baseline_counts, Mapping) or set(config.groups) - set(baseline_counts):
        raise ValueError("统计缺少冻结 baseline 业务组基数")
    if any(type(n) is not int or not 0 <= n <= MAX_BIGINT for n in baseline_counts.values()):
        raise ValueError("统计 baseline_count 必须为非负严格整数")
    specs = schema_module().table_specs()
    roots = {}
    for group in config.groups:
        table = (CHANNELS[group].head if group in CHANNELS else
                 RETURN_GROUPS[group].returns if group in RETURN_GROUPS else
                 ENTITY_TABLES[group] if group in ENTITY_TABLES else "s_inventory")
        roots[table] = group
    actual = {g: {"UPSERT": 0} if g == "inventory" else dict.fromkeys("IUD", 0)
              for g in config.groups} if batch_id else {}
    allowed = set(roots)
    for group in config.groups:
        if group in CHANNELS:
            allowed.update((CHANNELS[group].line, CHANNELS[group].returns))
    if set(config.groups) & set(ENTITY_TABLES):
        allowed.update(E2_TABLES)
    physical = {t: {"I": 0, "U": 0, "D": 0} for t in specs}
    touched = {t: set() for t in specs}
    business_events = set()
    for op in operations:
        if not isinstance(op, Operation) or op.table not in specs:
            raise ValueError("统计包含未知 operation/table")
        if op.key in touched[op.table]:
            raise ValueError("同批重复 touched primary key，不能重复计数")
        touched[op.table].add(op.key)
        physical[op.table][op.kind] += 1
        if not batch_id:
            if op.kind != "I":
                raise ValueError("baseline 统计仅允许初始插入")
            continue
        if op.table not in allowed or op.before == op.after:
            raise ValueError("统计操作超出冻结 scope 或为伪变更")
        group = roots.get(op.table)
        if group is None:
            continue
        if group in RETURN_GROUPS and op.kind != "I":
            # 订单 cascade 的退货更新/删除仅计物理操作，不消耗独立退货 append 预算。
            if group.replace("returns", "orders") not in config.groups:
                raise ValueError("独立退货组仅允许 append")
            continue
        if group == "inventory":
            if op.kind == "D":
                raise ValueError("库存仅允许 UPSERT")
            kind = "UPSERT"
        else:
            kind = op.after["op_type"] if op.table in SCD_TABLES and op.after is not None else op.kind
        if kind not in actual[group]:
            raise ValueError("统计逻辑操作不符合组预算语义")
        image = op.after if op.after is not None else op.before
        identity = (group, tuple(image[k] for k in specs[op.table]["business_key"]))
        if identity in business_events:
            raise ValueError("同批业务根重复，不能以物理版本数充当逻辑事件")
        business_events.add(identity)
        actual[group][kind] += 1
    if canonical(logical_counts) != canonical(actual):
        raise ValueError("实际逻辑计数/声明计数与冻结 budget 不一致")
    return summarize_workload_counts(config, physical, actual, baseline_counts, batch_id,
                                     statistics_source="recomputed_from_verified_plan")


def summarize_workload_counts(config, physical_counts, logical_counts, baseline_counts, batch_id, *, statistics_source):
    """Summarize independently verified unique-key counts without downloading row images."""
    specs = schema_module().table_specs()
    if set(physical_counts) - set(specs):
        raise ValueError("统计包含未知表")
    roots = {g: (CHANNELS[g].head if g in CHANNELS else
                 RETURN_GROUPS[g].returns if g in RETURN_GROUPS else
                 ENTITY_TABLES[g] if g in ENTITY_TABLES else "s_inventory") for g in config.groups}
    physical = {}
    for table in specs:
        counts = physical_counts.get(table, dict.fromkeys(("I", "U", "D"), 0))
        if set(counts) != {"I", "U", "D"} or any(type(n) is not int or n < 0 for n in counts.values()):
            raise ValueError("非法物理操作计数")
        physical[table] = dict(counts)
    shipment_count = (shipment_inventory_insert_count(physical["s_inventory"])
                      if batch_id and config.shipment_inventory else 0)
    budgets = {g: config.budget(g, baseline_counts[g], batch_id, shipment_count=shipment_count)
               for g in config.groups} if batch_id else {}
    actual = clone(logical_counts)
    if batch_id and canonical(actual) != canonical({g: b.logical_counts for g, b in budgets.items()}):
        raise ValueError("逻辑计数不符合冻结预算")
    for group, table in roots.items():
        if not batch_id or table in SCD_TABLES:
            continue
        counts = physical[table]
        observed = ({"UPSERT": counts["I"] + counts["U"]} if group == "inventory" else
                    {"I": counts["I"], "U": 0, "D": 0} if group in RETURN_GROUPS else counts)
        if observed != actual[group] or (group == "inventory" and counts["D"]):
            raise ValueError("业务根物理计数与逻辑预算不符: " + group)
    logical_total = sum(sum(c.values()) for c in actual.values()) if batch_id else None
    physical_total = sum(sum(c.values()) for c in physical.values())
    if batch_id and not logical_total and physical_total:
        raise ValueError("零预算不得产生附属物理操作")
    groups = {}
    for group, table in roots.items():
        budget = budgets.get(group)
        total = sum(actual[group].values()) if budget else None
        groups[group] = {
            "baseline_count": baseline_counts[group],
            "business_key": list(specs[table]["business_key"]),
            "requested_delta_ratio": config.delta_sizes[budget.delta_size] if budget and budget.ratio_sized else None,
            "budget": budget.to_dict() if budget else None,
            "logical_counts": dict(actual[group]) if budget else None,
            "logical_total": total,
            "actual_delta_ratio": total / baseline_counts[group] if budget and baseline_counts[group] else None,
        }
    tables = {t: {
        "kind": spec["kind"], "static": spec.get("group") == "static",
        "immutable": bool(spec.get("immutable", False)),
        "physical_counts": physical[t], "physical_total": sum(physical[t].values()),
        "distinct_touched_primary_keys": sum(physical[t].values()),
        "net_row_change": physical[t]["I"] - physical[t]["D"],
    } for t, spec in specs.items()}
    return {
        "version": "ods-workload-summary-v1", "batch_id": batch_id,
        "count_scope": "SINGLE_BATCH", "phase": "DELTA" if batch_id else "BASELINE",
        "statistics_source": statistics_source,
        "denominator": "frozen_baseline_business_group_count",
        "calibration": "synthetic_controlled", "production_calibrated": False,
        "scale": config.scale, "sample_limit": config.example,
        "config_fingerprint": config.fingerprint(), "groups": groups, "tables": tables,
        "logical_total": logical_total, "physical_total": physical_total,
        "physical_amplification": physical_total / logical_total if logical_total else None,
    }
