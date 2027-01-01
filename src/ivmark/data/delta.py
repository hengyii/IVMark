# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Direct-only delta adapter; Java receives configuration, never host business state."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta

from ivmark.errors import ConfigError, DataGenError
from . import java, codec, schema
from .config import DataConfig, integer
from .model import (CHANNELS, ENTITY_TABLES, E2_TABLES, RETURN_GROUPS, SCD_TABLES,
                    DeltaPlan, Operation, Snapshot, canonical, clone, digest)
from .verify import _row_time, apply_reference, preflight, timestamp, verify_snapshot


class PlanningError(DataGenError):
    """Java 生成失败或输出违反冻结协议；不允许降级到 Python 生成。"""


def _request(config, state, baseline_counts, batch_id):
    if not isinstance(config, DataConfig):
        raise PlanningError("config 必须是冻结的 DataConfig")
    integer(batch_id, "batch_id", 1, codec.MAX_BATCH)
    if config.example == 0:
        raise PlanningError("LOCAL_EXAMPLE_REQUIRED: 独立批前/批后核验仅允许有界 example")
    specs = schema.table_specs()
    if not isinstance(state, Mapping) or set(state) != set(specs) or len(state) != 36:
        raise PlanningError("state 必须包含已生成的全36表 snapshot")
    if any(not isinstance(rows, (list, tuple)) for rows in state.values()) or not any(state.values()):
        raise PlanningError("state 必须是非空快照，各表值必须是行数组")
    if not isinstance(baseline_counts, dict) or set(config.groups) != set(baseline_counts):
        raise PlanningError("baseline_counts 必须精确对应冻结 scope 业务组")
    for group, count in baseline_counts.items():
        if not isinstance(group, str):
            raise PlanningError("baseline_counts 的组名必须是字符串")
        integer(count, "baseline_counts." + group)
    for table, rows in state.items():
        for row in rows:
            if canonical(schema.validate_row(table, clone(row))) != canonical(row):
                raise PlanningError("state 必须为规范行，adapter 不修补输入: " + table)
    if any(r.get("batch_id", 0) >= batch_id for rows in state.values() for r in rows):
        raise PlanningError("state 包含当前或未来批次；恢复必须重用冻结计划而非重新规划")
    codec.request(config, "metadata", batch_id)
    return apply_reference(state, [])


def _operation_contract(plan, config, state):
    """校验操作对应的 scope、审计窗口及实际逻辑计数，不选择业务行。"""
    specs = schema.table_specs()
    index = {t: {schema.row_key(t, r): r for r in rows} for t, rows in state.items()}
    window = config.window(plan.batch_id)
    counts = {g: {"UPSERT": 0} if g == "inventory" else dict.fromkeys("IUD", 0) for g in config.groups}
    roots = {ENTITY_TABLES[g]: g for g in config.groups if g in ENTITY_TABLES}
    roots.update({CHANNELS[g].head: g for g in config.groups if g in CHANNELS})
    roots.update({RETURN_GROUPS[g].returns: g for g in config.groups if g in RETURN_GROUPS})
    if "inventory" in config.groups:
        roots["s_inventory"] = "inventory"
    allowed = set(roots)
    for group in config.groups:
        if group in CHANNELS:
            c = CHANNELS[group]
            allowed.update((c.line, c.returns))
    if set(config.groups) & set(ENTITY_TABLES):
        allowed.update(E2_TABLES)
    sequences, scd_entities = set(), set()
    head_operations = {(op.table, op.key): op for op in plan.operations if op.table in {c.head for c in CHANNELS.values()}}
    for op in plan.operations:
        if op.table not in allowed:
            raise ValueError("operation 超出冻结 scope 或修改静态表: " + op.table)
        raw = op.to_dict()
        for name in ("before", "after"):
            image = raw[name]
            if image is not None:
                typed = schema.validate_row(op.table, image)
                if canonical(typed) != canonical(image) or schema.row_key(op.table, typed) != op.key:
                    raise ValueError("operation image 类型/规范化/PK 不匹配，不修补 afterimage")
        before, after = raw["before"], raw["after"]
        if canonical(index[op.table].get(op.key)) != canonical(before):
            raise ValueError("operation before 必须精确等于批前已提交状态")
        if before == after:
            raise ValueError("operation 不能是相同 before/after 的伪变更")
        if after is not None:
            if after["batch_id"] != plan.batch_id:
                raise ValueError("afterimage batch_id 与计划不一致")
            kind = after["op_type"]
            if kind not in ("I", "U", "D") or (op.table not in SCD_TABLES and kind != op.kind):
                raise ValueError("afterimage op_type 与物理操作不一致")
            sequence = after["source_sequence"]
            if sequence in sequences:
                raise ValueError("afterimage source_sequence 必须同批唯一")
            sequences.add(sequence)
            modified = timestamp(after["gmt_modified"])
            if not window.start <= modified < window.end:
                raise ValueError("afterimage gmt_modified 超出冻结窗口")
            if before is not None and after["gmt_create"] != before["gmt_create"]:
                raise ValueError("更新不得改变 gmt_create")
            if before is None and not window.start <= timestamp(after["gmt_create"]) < window.end:
                raise ValueError("新增 afterimage gmt_create 超出冻结窗口")
            if op.table in SCD_TABLES:
                if not window.start <= timestamp(after["effective_from_raw"]) < window.end:
                    raise ValueError("SCD 生效时间超出冻结窗口")
                identity = (op.table, schema.business_key(op.table, after))
                existed = any(schema.business_key(op.table, r) == identity[1] for r in state[op.table])
                if identity in scd_entities or (kind == "I") == existed:
                    raise ValueError("SCD 逻辑操作必须匹配业务实体存在性且同批实体只变更一次")
                scd_entities.add(identity)
        group = roots.get(op.table)
        if group is not None:
            if group == "inventory":
                if config.shipment_inventory and op.kind != "I":
                    raise ValueError("shipment-v1: physical inventory operations must be insert-only")
                if op.kind == "D":
                    raise ValueError("库存仅允许绝对量 UPSERT")
                if after["invn_date"] != timestamp(after["gmt_modified"]).date().isoformat():
                    raise ValueError("库存观测日期不在冻结窗口")
                counts[group]["UPSERT"] += 1
            elif group in RETURN_GROUPS:
                # 随订单修改/删除的退货不计入独立 append 预算。
                if op.kind == "I":
                    counts[group]["I"] += 1
                elif group.replace("returns", "orders") not in config.groups:
                    raise ValueError("独立退货组仅允许 append")
            else:
                logical = after["op_type"] if op.table in SCD_TABLES else op.kind
                counts[group][logical] += 1
        for c in CHANNELS.values():
            if op.table == c.line or (op.table == c.returns and
                    (op.kind != "I" or c.returns.removeprefix("s_") not in config.groups)):
                row = after if after is not None else before
                field = c.line_id if op.table == c.line else c.return_id
                parent_key = schema.row_key(c.head, {c.head_id: int(row[field])})
                if (c.head, parent_key) not in head_operations:
                    raise ValueError("附属行/退货操作缺少同批预算内父订单操作")
            if op.table == c.head:
                row = after if op.kind == "I" else before
                at = timestamp(row[c.date_column]) + timedelta(seconds=row[c.time_column] or 0)
                lo, hi = (window.start, window.end) if op.kind == "I" else (window.lookback_start, window.start)
                if not lo <= at < hi:
                    raise ValueError("订单业务时点超出冻结窗口/lookback")
                if op.kind == "U" and any(after[k] != before[k] for k in (c.date_column, c.time_column)):
                    raise ValueError("订单更新不得迁移原业务时点")
            if op.table == c.returns and op.kind == "I":
                # 精确秒数与退货先后顺序由独立 temporal oracle 校验。
                at = _row_time(c.returns, after, {})
                if at is None or not window.start <= at < window.end:
                    raise ValueError("新增退货业务时点超出冻结窗口")
    shipment_count = counts["inventory"]["UPSERT"] if config.shipment_inventory else 0
    expected = {g: config.budget(g, plan.baseline_counts[g], plan.batch_id,
                                 shipment_count=shipment_count).logical_counts for g in config.groups}
    if counts != expected or canonical(counts) != canonical(plan.logical_counts):
        raise ValueError("实际操作的逻辑计数与冻结 budget 不一致")
    if not any(sum(c.values()) for c in counts.values()) and plan.operations:
        raise ValueError("零预算不得产生附属操作")


def _decode_table(table, output, stderr, state, batch_id, *, packet):
    index = {schema.row_key(table, row): row for row in state[table]}
    checked = codec._checked_request(packet)
    if (checked["action"] != "delta" or checked["table"] != table or checked["batch_id"] != batch_id
            or checked["framing"] != "none" or checked["shards"] != 1 or checked["shard"] != 0):
        raise ValueError("delta 完成绑定必须匹配本地单表请求")
    operations, keys = [], set()
    lines = output.split("\n")
    if lines[-1] != "":
        raise ValueError("DAT 最后一行缺少 LF")
    for text in lines[:-1]:
        kind, row = codec.decode_line(table, text + "\n", action="delta", framing="none")
        key = schema.row_key(table, row)
        if key in keys:
            raise ValueError("同批同表重复 PK: " + table)
        keys.add(key)
        before = index.get(key)
        if kind == "I" and before is not None:
            raise ValueError("I 必须是新的物理 PK，包括 SCD 新版本")
        if kind in ("U", "D") and before is None:
            raise ValueError("U/D 缺少宿主已核验 before")
        if kind == "D" and canonical(before) != canonical(row):
            raise ValueError("D 必须携带精确完整旧行")
        operations.append(Operation(table, key, before, None if kind == "D" else row))
    codec.validate_completion(stderr, packet, len(operations))
    return operations


def plan_delta(config: DataConfig, state: Snapshot, counts: dict, batch_id: int, jar) -> DeltaPlan:
    """Java selects rows; the host independently binds beforeimages and both snapshots."""
    baseline_counts = counts
    if isinstance(state, Mapping):
        verify_snapshot(state, raise_on_error=True, temporal=False)
    try:
        parent = _request(config, state, baseline_counts, batch_id)
        path, meta, fingerprint = java._checked_artifact(config, jar, batch_id)
        counts = {group: meta["history_business_counts"][group] for group in config.groups}
        if canonical(counts) != canonical(baseline_counts):
            raise PlanningError("HISTORY_COUNTS_MISMATCH: 冻结业务分母与同配置 metadata 不一致")
        previous = java.local_snapshot(config, jar, batch_id - 1)
        if canonical(parent) != canonical(apply_reference(previous, [])):
            raise PlanningError("PARENT_SNAPSHOT_MISMATCH: 实际 state 不等于同配置批前完整快照")
        operations, total_bytes = [], 0
        for table in schema.table_specs():
            output, stderr = java._run_direct(path, config, "delta", batch_id, table=table)
            total_bytes += len(output.encode("utf-8"))
            if total_bytes > java.MAX_OUTPUT_BYTES:
                raise PlanningError("LOCAL_OUTPUT_LIMIT: 完整增量超过本地字节上限")
            packet = codec.request(config, "delta", batch_id, table=table, framing="none")
            operations.extend(_decode_table(table, output, stderr, parent, batch_id, packet=packet))
        plan = DeltaPlan(operations=operations, logical_counts=meta["logical_counts"], batch_id=batch_id,
                         config_fingerprint=config.fingerprint(), parent_fingerprint=digest(parent),
                         baseline_counts=counts, window=config.window(batch_id).to_dict(), generator=java.GENERATOR)
        _operation_contract(plan, config, parent)
        preflight(parent, plan.operations, temporal=False)
        result = apply_reference(parent, plan.operations)
        expected = java.local_snapshot(config, jar, batch_id)
        if canonical(result) != canonical(apply_reference(expected, [])):
            raise PlanningError("SNAPSHOT_MISMATCH: 应用完整 delta 后不等于独立目标快照")
        if java._inspect(config, jar)[2] != fingerprint:
            raise PlanningError("ARTIFACT_CHANGED: delta/snapshot 核验期间 JAR/schema 变化")
        return plan
    except PlanningError:
        raise
    except java.HistoryError as exc:
        error = PlanningError(str(exc) + ("; " + exc.diagnostics["stderr"] if exc.diagnostics.get("stderr") else ""))
        error.diagnostics = clone(exc.diagnostics)
        raise error from exc
    except (ConfigError, DataGenError, ValueError, TypeError, KeyError, AttributeError, ArithmeticError) as exc:
        raise PlanningError("JAVA_DELTA_INVALID: " + str(exc)) from exc
