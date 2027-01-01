# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""独立归并 oracle：不导入 delta，也不调用规划、抽样或重算函数。

verify_snapshot 返回错误字符串列表（空列表即通过）；raise_on_error=True 时抛出
VerificationError。apply_reference 仅做全批类型/冲突检查与幂等归并，允许恢复中间态；
preflight 额外检查最终完整快照。调用方必须先 preflight 再执行任何真实写入。
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date, datetime, time as clock_time, timedelta
from decimal import Decimal, ROUND_DOWN, localcontext
import json
import re
from typing import Iterable

from ivmark.errors import DataGenError
from .model import (CHANNELS, E2_TABLES, ENTITY_KEYS, FK_NULL_SCD, SCD_TABLES, Operation, Snapshot, canonical, clone,
                    references, reference_version_fields, schema_module, snapshot_id)


class VerificationError(DataGenError):
    pass


def timestamp(value) -> datetime:
    if not isinstance(value, str):
        raise ValueError("日期/时间必须为 ISO 原始字符串")
    result = datetime.fromisoformat(value)
    if result.tzinfo is not None:
        raise ValueError("业务逻辑时间不得带时区")
    return result


def _typed(schema, table, row, specs):
    spec = specs[table]
    columns = {col["name"] for col in spec["columns"]}
    if set(row) != columns:
        raise VerificationError("%s image 列不完整，缺少 %s，多出 %s" % (
            table, sorted(columns - set(row)), sorted(set(row) - columns)))
    typed = clone(schema.validate_row(table, clone(row)))
    string_keys = [ENTITY_KEYS[table]] if table in ENTITY_KEYS else []
    if table == "s_catalog_page":
        string_keys.append("cpag_id")
    if table == "s_store_returns":
        string_keys.append("sret_purchase_id")
    for key in string_keys:
        value = typed.get(key)
        if value is not None and (not isinstance(value, str) or not 1 <= len(value) <= 16):
            raise VerificationError("%s.%s 超出源 char(16) 键域" % (table, key))
    for key in spec["primary_key"]:
        value = typed[key]
        if type(value) is int and value <= 0 and spec.get("group") != "static":
            raise VerificationError("业务数字主键必须为正整数")
    if "batch_id" in typed:
        if type(typed["batch_id"]) is not int or typed["batch_id"] < 0:
            raise VerificationError("batch_id 非法")
        if type(typed["source_sequence"]) is not int or typed["source_sequence"] < 0:
            raise VerificationError("source_sequence 非法")
        if typed["op_type"] not in ("I", "U", "D"):
            raise VerificationError("op_type 非法")
        if timestamp(typed["gmt_modified"]) < timestamp(typed["gmt_create"]):
            raise VerificationError("修改时间早于创建时间")
        mask = json.loads(typed["source_null_mask"], object_pairs_hook=schema._unique_object)
        if (not isinstance(mask, dict) or mask.get("version") != "named-native-v3"
                or not isinstance(mask.get("null_columns"), list)
                or any(type(c) is not str for c in mask["null_columns"])
                or len(set(mask["null_columns"])) != len(mask["null_columns"])):
            raise VerificationError("source_null_mask 必须保留 named-native-v3 源列掩码")
        domain = typed.get("source_domain") if spec["kind"] == "snapshot" else spec.get("generator")
        if (set(mask) != {"version", "table", "bits", "first_column_number", "null_columns"}
                or type(domain) is not str or mask["table"] != domain.upper()
                or type(mask["first_column_number"]) is not int or not 0 <= mask["first_column_number"] < 2**31
                or type(mask["bits"]) is not str or not re.fullmatch(r"0|[1-9][0-9]{0,19}", mask["bits"])
                or int(mask["bits"]) >= 2**64 or len(mask["null_columns"]) > 64
                or any(not re.fullmatch(r"[a-z][a-z0-9_]*", c) for c in mask["null_columns"])):
            raise VerificationError("source_null_mask native 域/位图/GeneratorColumn 名称非法")
        if domain == "S_ZIPG" and (table != "s_zip_to_gmt" or mask["bits"] != "0"
                                   or mask["first_column_number"] != 0 or mask["null_columns"]):
            raise VerificationError("source_null_mask S_ZIPG 仅允许独立静态域的固定空掩码")
    return typed


def apply_reference(state: Snapshot, operations: Iterable[Operation], *, baseline=False) -> dict[str, list[dict]]:
    """原子地返回新的内存快照；before/after 二态接受，第三态冲突，全量回放幂等。

    不用于绕过提交链重放旧批；提交链、乱序和锁由 coordinator 检查。
    """
    schema = schema_module()
    specs = schema.table_specs()
    index = {}
    try:
        for table, rows in state.items():
            if table not in specs:
                raise VerificationError("未知表: %s" % table)
            target = index.setdefault(table, {})
            for row in rows:
                row = _typed(schema, table, row, specs)
                if baseline and (row.get("batch_id", 0) != 0 or row.get("op_type", "I") != "I"):
                    raise VerificationError("baseline 恢复不能覆盖已有增量状态")
                key = schema.row_key(table, row)
                if key in target:
                    raise VerificationError("重复 PK: %s/%s" % (table, key))
                target[key] = row
        prepared = {}
        for op in operations:
            if not isinstance(op, Operation) or op.table not in specs:
                raise VerificationError("未知 operation/table")
            identity = (op.table, op.key)
            if identity in prepared:
                if prepared[identity][0].op_id != op.op_id:
                    raise VerificationError("同键存在多条不同操作: %s" % (identity,))
                continue
            images = []
            for image in (op.before, op.after):
                typed = None if image is None else _typed(schema, op.table, image, specs)
                if typed is not None and schema.row_key(op.table, typed) != op.key:
                    raise VerificationError("operation key 与 image PK 不一致")
                images.append(typed)
            before, after = images
            if baseline and (before is not None or after is None or after.get("batch_id", 0) != 0
                             or after.get("op_type", "I") != "I"):
                raise VerificationError("baseline 仅接受 batch0 插入 afterimage")
            if not baseline and specs[op.table].get("group") == "static" and before != after:
                raise VerificationError("静态表不能增量补录/修改/删除: %s" % op.table)
            if op.table in SCD_TABLES and (after is None or (before is not None and before != after)):
                raise VerificationError("SCD 历史只能追加版本/tombstone，不能覆盖或物理删除")
            if specs[op.table].get("immutable") and (after is None or
                    (before is not None and before != after)):
                raise VerificationError("immutable 表禁止覆盖/删除: %s" % op.table)
            current = index.get(op.table, {}).get(op.key)
            if current != before and current != after:
                raise VerificationError("before/after 冲突: %s/%s" % identity)
            prepared[identity] = (op, after)
        for (table, key), (_, after) in prepared.items():
            target = index.setdefault(table, {})
            if after is None:
                target.pop(key, None)
            else:
                target[key] = after
    except (KeyError, TypeError, ValueError) as exc:
        raise VerificationError("operation/schema 校验失败: %s" % exc) from exc
    return {table: [rows[k] for k in sorted(rows)] for table, rows in sorted(index.items())}


def _money(value):
    if value is None or isinstance(value, bool):
        raise ValueError("金额缺失或类型错误")
    value = Decimal(str(value))
    if not value.is_finite():
        raise ValueError("金额必须有限")
    return value


def _cents(value):
    return value.quantize(Decimal("0.01"), rounding=ROUND_DOWN)


def _order_key(value):
    # STORE_RETURNS uses char(16), while the original purchase uses BIGINT.
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return str(int(value))
    return str(value)


def _row_time(table, row, heads):
    if table in SCD_TABLES:
        return timestamp(row["effective_from_raw"])
    for channel in CHANNELS.values():
        if table == channel.head:
            day = row.get(channel.date_column)
            if day is None:
                return None
            seconds = row.get(channel.time_column)
            if seconds is not None and (type(seconds) is not int or not 0 <= seconds < 86400):
                raise ValueError("订单当日秒数越界")
            return timestamp(day) + timedelta(seconds=seconds or 0)
        if table == channel.line:
            head = heads.get((channel.head, _order_key(row[channel.line_id])))
            return _row_time(channel.head, head, heads) if head else None
        if table == channel.returns:
            day = row.get(channel.return_prefix + "_return_date")
            if day is None:
                return None
            clock = row.get(channel.return_prefix + "_return_time")
            if clock is None:
                return timestamp(day)
            text = str(clock)
            if ":" in text:
                parts = text.split(":")
                if len(parts) != 3:
                    raise ValueError("退货当日时间格式错误")
                h, m, s = map(int, parts)
                if not (0 <= h < 24 and 0 <= m < 60 and 0 <= s < 60):
                    raise ValueError("退货当日时间越界")
                seconds = h * 3600 + m * 60 + s
            else:
                seconds = int(text)
                if not 0 <= seconds < 86400:
                    raise ValueError("退货当日秒数越界")
            return timestamp(day) + timedelta(seconds=seconds)
    if table in ("s_inventory", "s_promotion"):
        column = "invn_date" if table == "s_inventory" else "prom_start_date"
        return timestamp(row[column]) if row.get(column) is not None else None
    return None


def _price_checks(channel, row, errors, label):
    p = channel.line_prefix
    quantity = row.get(p + "_quantity")
    price = row.get(channel.price_column)
    coupon = row.get(p + "_coupon_amt")
    if quantity is not None and (type(quantity) is not int or quantity <= 0):
        errors.append(label + " 销售数量必须为正整数")
        return
    if price is not None and _money(price) < 0:
        errors.append(label + " 销售价为负")
    if quantity is None or price is None or coupon is None:
        return
    gross = _cents(_money(price) * quantity)
    paid = gross - _money(coupon)
    if _money(coupon) < 0 or paid < 0:
        errors.append(label + " 优惠券超出销售额")
    expected = {"ext_sales_price": gross, "net_paid": paid}
    for source, extended in (("wholesale_cost", "ext_wholesale_cost"), ("list_price", "ext_list_price")):
        value = row.get(source, row.get(p + "_" + source))
        if value is not None:
            expected[extended] = _cents(_money(value) * quantity)
    if "ext_list_price" in expected:
        expected["ext_discount_amt"] = expected["ext_list_price"] - gross
    rate = row.get("tax_percentage", row.get(p + "_tax_rate", row.get(p + "_tax_percentage")))
    tax = _cents(paid * _money(rate)) if rate is not None else None
    if tax is not None:
        expected["ext_tax"] = tax
        expected["net_paid_inc_tax"] = paid + tax
    unit_shipping = row.get(p + "_ship_cost")
    ship = (_cents(_money(unit_shipping) * quantity) if unit_shipping is not None else
            _money(row[p + "_ext_ship_cost"]) if row.get(p + "_ext_ship_cost") is not None else None)
    if ship is not None:
        if unit_shipping is not None:
            expected["ext_ship_cost"] = ship
        expected["net_paid_inc_ship"] = paid + ship
        if tax is not None:
            expected["net_paid_inc_ship_tax"] = paid + ship + tax
    if "ext_wholesale_cost" in expected:
        expected["net_profit"] = paid - expected["ext_wholesale_cost"]
    for suffix, value in expected.items():
        column = p + "_" + suffix
        if column in row and row[column] is not None and _money(row[column]) != _cents(value):
            errors.append(label + " 金额关系错误: " + column)


def _inherited_references(table, row, heads, lines, roles):
    """按渠道、订单和行定位原单；只使用 FK 声明，不调用生成器的选择逻辑。"""
    channel = next((c for c in CHANNELS.values() if c.returns == table), None)
    if channel is None:
        return
    order = _order_key(row[channel.return_id])
    for column, target, target_key, _ in references(table, row, include_null=True):
        role = roles.get(table, {}).get(column)
        if role not in ("SALE_LINE", "SALE_HEAD"):
            continue
        source_table = channel.line if role == "SALE_LINE" else channel.head
        original = (lines.get((channel.line, order, row[channel.return_prefix + "_line_number"]))
                    if role == "SALE_LINE" else heads.get((channel.head, order)))
        source_column = None
        if original is not None:
            source_column = next((name for name, dest, key, _ in
                                  references(source_table, original, include_null=True)
                                  if (dest, key) == (target, target_key)), None)
        yield column, target, original, source_column


def _inherited_errors(row, inherited):
    for column, target, original, source_column in inherited:
        if original is None or source_column is None:
            yield "退货继承引用缺少原单: " + column
            continue
        if row.get(column) != original[source_column]:
            yield "退货继承引用与原单业务身份不一致: " + column
        # 旧投影可能没有版本元数据；只比较实际声明的列，不能把缺列当成 null。
        actual = [row[f] for f in reference_version_fields(column, target) if f in row]
        expected = [original[f] for f in reference_version_fields(source_column, target) if f in original]
        if actual and expected and any(a != b for a in actual for b in expected):
            yield "退货继承引用与原单 source_version 不一致: " + column


def _raw_end(value):
    # 源 DATE 结束日包含全天，原始 timestamp 上界则为开区间。
    return timestamp(value) + (timedelta(days=1) if len(value) == 10 else timedelta())


def _temporal_issues(state: Snapshot):
    """独立角色/时间 oracle；历史继承引用不按退货日重新选择版本。"""
    schema = schema_module()
    roles = schema.temporal_reference_roles()
    heads = {(c.head, _order_key(r[c.head_id])): r for c in CHANNELS.values() for r in state.get(c.head, [])}
    lines = {(c.line, _order_key(r[c.line_id]), r[c.line_prefix + "_line_number"]): r
             for c in CHANNELS.values() for r in state.get(c.line, [])}
    histories = defaultdict(list)
    for table in SCD_TABLES:
        for row in state.get(table, []):
            histories[(table, row[ENTITY_KEYS[table]])].append(row)
    issues = []
    facts = {"s_inventory", "s_promotion"} | {t for c in CHANNELS.values() for t in (c.head, c.line, c.returns)}
    for table, rows in state.items():
        for row in rows:
            try:
                key = schema.row_key(table, row)
            except (ValueError, TypeError, KeyError) as exc:
                # invn_date 属于 PK；独立诊断也应返回 BLOCKED，而不是因未知日期崩溃。
                issues.append((table, None, table + "/<invalid-key> PK/时间字段非法: " + str(exc)))
                continue
            label = "%s/%s" % (table, key)
            def issue(message):
                issues.append((table, key, label + " " + message))
            try:
                at = _row_time(table, row, heads)
                if table in SCD_TABLES:
                    end = row.get("source_valid_to_raw")
                    if end is not None and _raw_end(end) <= at:
                        issue("source_valid_to_raw 早于版本开始或有效区间为空")
                    versions = histories[(table, row[ENTITY_KEYS[table]])]
                    if sum(timestamp(v["effective_from_raw"]).date() == at.date() for v in versions) > 1:
                        issue("同一日存在多个 SCD 版本，日期粒度引用有歧义")
                if at is None and table in facts:
                    issue("事实业务时点缺失，不能以审计时间替代")
                elif at is None and table not in E2_TABLES and row.get("batch_id", 0):
                    at = timestamp(row["gmt_modified"])
                inherited = list(_inherited_references(table, row, heads, lines, roles))
                for message in _inherited_errors(row, inherited):
                    issue(message)
                channel = next((c for c in CHANNELS.values() if table == c.returns), None)
                sold_at = None
                if channel is not None:
                    head = heads.get((channel.head, _order_key(row[channel.return_id])))
                    sold_at = _row_time(channel.head, head, heads) if head else None
                    if at is not None and sold_at is not None and at < sold_at:
                        issue("退货早于销售")
                for column, target, _, value in references(table, row):
                    role = roles.get(table, {}).get(column)
                    if target not in SCD_TABLES or role == "IDENTITY_ONLY" or table in E2_TABLES:
                        continue
                    if role not in ("EVENT", "SALE_LINE", "SALE_HEAD"):
                        raise ValueError("SCD 引用缺少合法时点角色: " + column)
                    anchor = sold_at if role in ("SALE_LINE", "SALE_HEAD") else at
                    if anchor is None:
                        if role in ("SALE_LINE", "SALE_HEAD"):
                            issue("原单销售业务时点缺失: " + column)
                        continue
                    candidates = histories.get((target, value), [])
                    if not candidates:
                        continue  # 缺失实体由结构门禁报告。
                    def start(version):
                        return timestamp(version["effective_from_raw"])
                    valid = [v for v in candidates if start(v) <= anchor]
                    current = max(valid, key=start) if valid else None
                    if current is not None and sum(start(v) == start(current) for v in valid) > 1:
                        issue("同一日存在多个 SCD 版本，引用有歧义: " + column)
                        continue
                    # 后继版本隐式关闭前驱；短 raw end 不延长，tombstone 后不回退/复活。
                    if current is None or any(v.get("op_type") == "D" for v in valid):
                        issue("引用失效 SCD: " + column)
                    elif current.get("source_valid_to_raw") is not None and anchor >= _raw_end(current["source_valid_to_raw"]):
                        issue("引用超出 SCD 原始有效区间: " + column)
                    for field in reference_version_fields(column, target):
                        if row.get(field) is not None and current is not None and row[field] != current["source_version"]:
                            issue("实体版本与事实时点不一致: " + column)
            except (ValueError, TypeError, KeyError, OverflowError) as exc:
                issue("时间字段非法: " + str(exc))
    return issues


def temporal_diagnostics(state: Snapshot, *, metadata=None) -> dict:
    """只评估时点风险；无错误也不证明完整 DWD 列级等价。"""
    errors = [message for _, _, message in _temporal_issues(state)]
    return {"gate": "DWD_EQUIVALENT", "status": "BLOCKED" if errors else "NOT_PROVEN",
            "error_count": len(errors), "errors": errors}


def _foreign_key_errors(state, declarations):
    """逐项校验显式单列/复合 FK，不推导业务生成规则或修补引用。"""
    errors, indices = [], {}
    for fk in declarations:
        target = (fk["target_table"], tuple(fk["target_columns"]))
        if target not in indices:
            indices[target] = {canonical([row[c] for c in target[1]]) for row in state.get(target[0], [])}
        for row in state.get(fk["source_table"], []):
            values = [row[c] for c in fk["columns"]]
            label = fk["source_table"] + "." + ",".join(fk["columns"])
            if any(v is None for v in values):
                if fk["null_policy"] == FK_NULL_SCD and any(v is not None for v in values):
                    errors.append(label + " ODS_SCD_PARTIAL_REFERENCE: 业务键与版本必须同时空或同时非空")
                continue
            try:
                if fk["encoding"] == "date":
                    values = [date.fromisoformat(v).toordinal() + 1721425 for v in values]
                elif fk["encoding"] == "clock":
                    clocks = [clock_time.fromisoformat(v) for v in values]
                    if any(v.tzinfo is not None or v.microsecond for v in clocks):
                        raise ValueError("时钟必须是不含时区的整秒时间")
                    values = [v.hour * 3600 + v.minute * 60 + v.second for v in clocks]
                elif fk["encoding"] == "integer":
                    if any(type(v) not in (int, str) or (isinstance(v, str) and
                           (not v.isascii() or not v.isdecimal())) for v in values):
                        raise ValueError("关联键必须为整数或十进制整数字符串")
                    values = [int(v) for v in values]
                if canonical(values) not in indices[target]:
                    kind = "孤儿日期/时钟引用" if target[0] in ("date_dim", "time_dim") else "孤儿引用"
                    errors.append(label + " " + kind + ": " + canonical(values))
            except (TypeError, ValueError, OverflowError) as exc:
                errors.append(label + " 显式 FK 非法: " + str(exc))
    return errors


def dimension_errors(state, specs=None):
    """只检查 v2 显式日期/时钟外键，不推断旧投影表达式。"""
    declared = schema_module().explicit_foreign_keys()
    return _foreign_key_errors(state, [fk for fk in declared if fk["target_table"] in ("date_dim", "time_dim")])


def verify_snapshot(state: Snapshot, *, raise_on_error=False, temporal=True) -> list[str]:
    """默认兼容严格校验；temporal=False 仅关闭独立时点门禁，不忽略结构/金额错误。"""
    with localcontext() as context:
        context.prec = 80
        return _verify_snapshot(state, raise_on_error=raise_on_error, temporal=temporal)


def _verify_snapshot(state: Snapshot, *, raise_on_error, temporal) -> list[str]:
    schema = schema_module()
    specs = schema.table_specs()
    roles = schema.temporal_reference_roles()
    errors = []
    rows_by_table = {}
    if not isinstance(state, Mapping):
        if raise_on_error:
            raise VerificationError("state 必须是表名到行数组的映射")
        return ["state 必须是表名到行数组的映射"]
    for table, rows in state.items():
        if table not in specs:
            errors.append("未知表: " + table)
            continue
        seen = set()
        normalized = []
        if not isinstance(rows, (list, tuple)):
            errors.append(str(table) + " 必须是行数组")
            continue
        for ordinal, row in enumerate(rows):
            try:
                typed = _typed(schema, table, row, specs)
                key = schema.row_key(table, typed)
                if key in seen:
                    errors.append("重复 PK: %s/%s" % (table, key))
                seen.add(key)
                normalized.append(typed)
            except (DataGenError, ValueError, TypeError, KeyError) as exc:
                errors.append("%s[%s]: %s" % (table, ordinal, exc))
        rows_by_table[table] = normalized
    heads = {(c.head, _order_key(r[c.head_id])): r for c in CHANNELS.values()
             for r in rows_by_table.get(c.head, [])}
    lines = {(c.line, _order_key(r[c.line_id]), r[c.line_prefix + "_line_number"]): r
             for c in CHANNELS.values() for r in rows_by_table.get(c.line, [])}
    for c in CHANNELS.values():
        returned_lines = set()
        for row in rows_by_table.get(c.returns, []):
            identity = (_order_key(row[c.return_id]), row[c.return_prefix + "_line_number"])
            if identity in returned_lines:
                errors.append(c.returns + " 同一原销售行存在重复退货: " + str(identity))
            returned_lines.add(identity)
    histories = defaultdict(list)
    for table in SCD_TABLES:
        for row in rows_by_table.get(table, []):
            histories[(table, schema.business_key(table, row))].append(row)
    for (table, key), versions in histories.items():
        try:
            versions.sort(key=lambda r: r["source_version"])
            if [r["source_version"] for r in versions] != list(range(1, len(versions) + 1)):
                raise ValueError("SCD 完整历史必须从版本 1 连续保留")
            previous_time = None
            previous_sequence = None
            tombstone = False
            for row in versions:
                number = row["source_version"]
                now = timestamp(row["effective_from_raw"])
                if type(number) is not int or number < 1:
                    raise ValueError("source_version 必须是正整数")
                if previous_time is not None and now <= previous_time:
                    raise ValueError("版本生效时间必须按版本号严格递增")
                if previous_sequence is not None and row["source_sequence"] <= previous_sequence:
                    raise ValueError("source_sequence 必须按版本严格递增")
                if tombstone:
                    raise ValueError("tombstone 后不得追加活动版本")
                if row.get("source_valid_to_raw") is not None:
                    timestamp(row["source_valid_to_raw"])
                previous_time, previous_sequence = now, row["source_sequence"]
                tombstone = row.get("op_type") == "D"
        except (KeyError, TypeError, ValueError) as exc:
            errors.append("%s/%s SCD: %s" % (table, key, exc))
    heads_with_lines = {(key[0], key[1]) for key in lines}
    catalog_pages = {(r["cpag_catalog_number"], r["cpag_catalog_page_number"])
                     for r in rows_by_table.get("s_catalog_page", [])}
    lookup = {}

    def matching(target, key, value):
        index_key = (target, key)
        if index_key not in lookup:
            bucket = defaultdict(list)
            for r in rows_by_table.get(target, []):
                if key in r:
                    bucket[canonical(r[key])].append(r)
            lookup[index_key] = bucket
        return lookup[index_key].get(canonical(value), [])

    for table, rows in rows_by_table.items():
        for row in rows:
            label = "%s/%s" % (table, schema.row_key(table, row))
            try:
                at = _row_time(table, row, heads)
                if table in E2_TABLES:
                    if row["snapshot_id"] != snapshot_id(table, row, specs):
                        errors.append(label + " E2 属性哈希不匹配")
                for column, target, key, value in references(table, row, include_null=True):
                    if target in SCD_TABLES:
                        for field in reference_version_fields(column, target):
                            if field in row and (row[field] is None) != (value is None):
                                errors.append(label + " 实体引用与版本 null 不一致: " + column)
                    if value is None:
                        continue
                    candidates = matching(target, key, value)
                    if not candidates:
                        errors.append(label + " 孤儿引用: " + column)
                        continue
                    if target in SCD_TABLES:
                        for field in reference_version_fields(column, target):
                            if row.get(field) is not None and not any(v["source_version"] == row[field] for v in candidates):
                                errors.append(label + " 引用的 SCD 历史版本不存在: " + column)
                if table == "s_item":
                    products = matching("s_product", "snapshot_id", row.get("product_ref"))
                    if products and (products[0].get("item_id") != row["item_item_id"] or
                                     products[0].get("source_version") != row["source_version"]):
                        errors.append(label + " item/product 业务身份或版本不一致")
                if table == "s_product":
                    classes = matching("s_class", "snapshot_id", row.get("class_ref"))
                    brands = matching("s_brand", "snapshot_id", row.get("brand_ref"))
                    if classes and classes[0].get("category_ref") != row.get("category_ref"):
                        errors.append(label + " product/class 的 category 引用不一致")
                    if brands and brands[0].get("class_ref") != row.get("class_ref"):
                        errors.append(label + " product/brand 的 class 引用不一致")
                    item_fields = [k for k in row if k == "item_id" or k.endswith("_item_id")]
                    version_fields = [k for k in row if k in ("source_version", "item_source_version", "item_version")]
                    if item_fields and version_fields:
                        if not any(r["source_version"] == row[version_fields[0]]
                                   for r in matching("s_item", "item_item_id", row[item_fields[0]])):
                            errors.append(label + " product 无对应 item 历史版本")
                if table == "s_inventory":
                    qty = row["invn_qty_on_hand"]
                    if qty is not None and (type(qty) is not int or qty < 0):
                        errors.append(label + " 库存绝对量非法")
                for c in CHANNELS.values():
                    if table == c.head:
                        if (c.line, _order_key(row[c.head_id])) not in heads_with_lines:
                            errors.append(label + " 订单缺少完整行集合")
                    if table == c.line:
                        if (c.head, _order_key(row[c.line_id])) not in heads:
                            errors.append(label + " 孤儿订单行")
                        _price_checks(c, row, errors, label)
                        if c.line_prefix + "_catalog_number" in row:
                            a, b = row.get("clin_catalog_number"), row.get("clin_catalog_page_number")
                            if a is not None and b is not None and (a, b) not in catalog_pages:
                                errors.append(label + " 孤儿目录页引用")
                    if table != c.returns:
                        continue
                    p = c.return_prefix
                    for suffix in ("return_amt", "return_tax", "return_fee", "return_ship_cost",
                                   "refunded_cash", "reversed_charge", "store_credit", "merchant_credit", "account_credit"):
                        value = row.get(p + "_" + suffix)
                        if value is not None and _money(value) < 0:
                            errors.append(label + " 退货金额分量不能为负: " + suffix)
                    sale = lines.get((c.line, _order_key(row[c.return_id]), row[p + "_line_number"]))
                    if sale is None:
                        errors.append(label + " 孤儿退货")
                        continue
                    if row[p + "_item_id"] != sale[c.line_prefix + "_item_id"]:
                        errors.append(label + " 退货商品与订单行不一致")
                    inherited = _inherited_references(table, row, heads, lines, roles)
                    errors.extend(label + " " + message for message in _inherited_errors(row, inherited))
                    qty, sold = row.get(p + "_return_qty"), sale.get(c.line_prefix + "_quantity")
                    if qty is not None and (type(qty) is not int or qty <= 0 or sold is None or qty > sold):
                        errors.append(label + " 退货数量超限")
                    if qty is not None and sold:
                        price = sale.get(c.price_column)
                        if price is not None:
                            expected = _cents(_money(price) * qty)
                            if row.get(p + "_return_amt") is not None and _money(row[p + "_return_amt"]) != expected:
                                errors.append(label + " 退货金额与销售价格不一致")
                            rate = sale.get("tax_percentage", sale.get(c.line_prefix + "_tax_percentage"))
                            if rate is not None and row.get(p + "_return_tax") is not None:
                                tax = _cents(_money(price) * qty * _money(rate))
                                if _money(row[p + "_return_tax"]) != tax:
                                    errors.append(label + " 退货税额与销售税率不一致")
                        tender_fields = [p + "_" + s for s in (
                            "refunded_cash", "reversed_charge", "store_credit", "merchant_credit", "account_credit")
                            if p + "_" + s in row]
                        if tender_fields and all(row[k] is not None for k in tender_fields):
                            if row.get(p + "_return_amt") is not None and sum(_money(row[k]) for k in tender_fields) != _money(row[p + "_return_amt"]):
                                errors.append(label + " 退款支付分量之和错误")
                        amount, tax = row.get(p + "_return_amt"), row.get(p + "_return_tax")
                        if amount is not None and tax is not None and row.get(p + "_return_amt_inc_tax") is not None:
                            if _money(row[p + "_return_amt_inc_tax"]) != _money(amount) + _money(tax):
                                errors.append(label + " 退货含税金额错误")
                        components = [p + "_" + s for s in ("return_tax", "return_ship_cost", "return_fee")]
                        if row.get(p + "_net_loss") is not None and all(row.get(k) is not None for k in components):
                            if _money(row[p + "_net_loss"]) != sum(_money(row[k]) for k in components):
                                errors.append(label + " 退货净损失错误")
            except (ValueError, TypeError, KeyError, ArithmeticError) as exc:
                errors.append(label + ": " + str(exc))
    declared = schema.explicit_foreign_keys()
    errors.extend(_foreign_key_errors(rows_by_table, [fk for fk in declared
                  if fk["target_table"] not in ("date_dim", "time_dim")]))
    errors.extend(dimension_errors(rows_by_table, specs))
    if temporal:
        errors.extend(message for _, _, message in _temporal_issues(rows_by_table))
    if errors and raise_on_error:
        raise VerificationError("快照校验失败: " + "; ".join(errors[:20]))
    return errors


def preflight(state: Snapshot, operations: Iterable[Operation], *, temporal=True) -> dict[str, list[dict]]:
    """ODS-only 仍校验本批及受新 SCD/订单时点影响的引用，不豁免未改写事实。"""
    operations = list(operations)
    result = apply_reference(state, operations)
    verify_snapshot(result, raise_on_error=True, temporal=temporal)
    if not temporal:
        changed = {(op.table, op.key) for op in operations if op.after is not None}
        schema = schema_module()
        changed_histories = {(op.table, op.after[ENTITY_KEYS[op.table]]) for op in operations
                             if op.table in SCD_TABLES and op.after is not None}
        if changed_histories:
            for table, rows in result.items():
                for row in rows:
                    if ((table in SCD_TABLES and (table, row[ENTITY_KEYS[table]]) in changed_histories)
                            or any((target, value) in changed_histories for _, target, _, value in references(table, row))):
                        changed.add((table, schema.row_key(table, row)))
        for c in CHANNELS.values():
            orders = {_order_key(row[c.head_id]) for row in result.get(c.head, [])
                      if (c.head, schema.row_key(c.head, row)) in changed}
            for table, column in ((c.line, c.line_id), (c.returns, c.return_id)):
                changed.update((table, schema.row_key(table, row)) for row in result.get(table, [])
                               if _order_key(row[column]) in orders)
        errors = [message for table, key, message in _temporal_issues(result) if (table, key) in changed]
        if errors:
            raise VerificationError("本批时点校验失败: " + "; ".join(errors[:20]))
    return result
