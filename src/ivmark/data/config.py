# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Mapping

DEFAULT_PROFILE = "C-etl"
DEFAULT_DELTA_SIZE = "S3"


def default_profiles():
    return {"C-append": (100, 0, 0), "C-oltp": (80, 10, 10),
            "C-etl": (70, 20, 10), "C-scd": (20, 70, 10)}


def default_delta_sizes():
    return {"S1": "0.001", "S2": "0.005", "S3": "0.01", "S4": "0.05", "S5": "0.1"}

from ivmark.errors import ConfigError
from .model import (CHANNELS, DEFINED_SCALES, ENTITY_TABLES, RETURN_GROUPS, MAX_BIGINT, MAX_SCALE,
                    MAX_SAMPLE_ROOTS, clone, digest, freeze)

GROUPS = frozenset(CHANNELS) | frozenset(ENTITY_TABLES) | frozenset(RETURN_GROUPS) | {"inventory"}
BASELINE_START = datetime(2003, 1, 1)
BASELINE_END = datetime(2003, 4, 1)
# 全局强度 κ 的上限：与最小 delta_size S1=0.001 相乘仍不越过有效比例 1。
MAX_INTENSITY = 1000


def integer(value, name, minimum=0, maximum=MAX_BIGINT):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ConfigError("%s 必须是 [%s, %s] 内的严格整数" % (name, minimum, maximum))
    return value


def _object(value, name, allowed=None):
    if not isinstance(value, Mapping) or any(not isinstance(k, str) for k in value):
        raise ConfigError("%s 必须是字符串键映射" % name)
    if allowed is not None and set(value) - set(allowed):
        raise ConfigError("%s 含未知字段: %s" % (name, sorted(set(value) - set(allowed))))
    return value


def _name(value, where):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise ConfigError("%s 必须是非空名称" % where)
    return value


def _size(value):
    return _ratio(value, "delta_size 比例", 1)


def _ratio(value, label, maximum, *, allow_zero=False):
    if type(value) not in (int, float, str, Decimal):
        raise ConfigError("%s必须是有限数" % label)
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ConfigError("%s格式非法" % label) from exc
    if not number.is_finite() or number > maximum or number < 0 or (not allow_zero and number == 0):
        raise ConfigError("%s必须有限且在 %s0, %s] 内" % (label, "[" if allow_zero else "(", maximum))
    if number == 0:
        return "0"
    # normalize 会按当前 Decimal 上下文舍入，可能使向下取整预算多出一条。
    text = format(number, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


@dataclass(frozen=True)
class TimeWindow:
    start: datetime
    end: datetime
    lookback_start: datetime

    def to_dict(self):
        return {name: getattr(self, name).isoformat(timespec="seconds")
                for name in ("start", "end", "lookback_start")}


@dataclass(frozen=True)
class Budget:
    group: str
    baseline_count: int
    total: int
    insert: int
    update: int
    delete: int
    profile: str
    delta_size: str
    intensity: str
    ratio_sized: bool = True

    @property
    def logical_counts(self):
        if self.profile == "upsert":
            return {"UPSERT": self.total}
        return {"I": self.insert, "U": self.update, "D": self.delete}

    def to_dict(self):
        return {"group": self.group, "baseline_count": self.baseline_count,
                "total": self.total, "profile": self.profile,
                "delta_size": self.delta_size, "intensity": self.intensity,
                "logical_counts": self.logical_counts}


@dataclass(frozen=True, init=False)
class DataConfig:
    scale: int
    seed: int
    example: int
    groups: tuple[str, ...]
    profile: str
    delta_size: str
    profiles: Mapping
    delta_sizes: Mapping
    group_options: Mapping
    schedule: Mapping
    round_granularity: str
    lookback_days: int
    intensity: str
    inventory_policy: str | None

    @classmethod
    def from_dict(cls, raw) -> DataConfig:
        data = _object(raw, "config", {"version", "scale", "seed", "example", "cdc"})
        if data.get("version") != "benchmark-data-v1":
            raise ConfigError("需要 version=benchmark-data-v1")
        scale = integer(data.get("scale"), "scale", 1, MAX_SCALE)
        if scale not in DEFINED_SCALES:
            raise ConfigError("scale 必须是 TPC-DS 预定义规模之一 %s；其他 SF 的维度基数非单调" % list(DEFINED_SCALES))
        seed = integer(data.get("seed", 42), "seed", -(1 << 63))
        example = integer(data.get("example", 0), "example", 0, MAX_SAMPLE_ROOTS)
        cdc = _object(data.get("cdc", {}), "cdc", {
            "profile", "delta_size", "profiles", "delta_sizes", "groups", "group_options",
            "schedule", "round_granularity", "lookback_days", "intensity", "inventory_policy"})
        inventory_policy = cdc.get("inventory_policy")
        if "inventory_policy" in cdc and (type(inventory_policy) is not str or inventory_policy != "shipment-v1"):
            raise ConfigError("inventory_policy 仅支持 shipment-v1")
        profiles = default_profiles()
        for name, weights in _object(cdc.get("profiles", {}), "profiles").items():
            _name(name, "profile")
            if name in ("append", "upsert"):
                raise ConfigError("append/upsert 是专用模式保留名")
            if not isinstance(weights, (tuple, list)) or len(weights) != 3:
                raise ConfigError("profile 需要三个整数权重 [I,U,D]")
            weights = tuple(integer(w, "profile 权重") for w in weights)
            if sum(weights) == 0:
                raise ConfigError("profile 权重总和必须大于零")
            profiles[name] = weights
        sizes = {k: _size(v) for k, v in default_delta_sizes().items()}
        for name, value in _object(cdc.get("delta_sizes", {}), "delta_sizes").items():
            sizes[_name(name, "delta_size")] = _size(value)
        profile = _name(cdc.get("profile", DEFAULT_PROFILE), "profile")
        size = _name(cdc.get("delta_size", DEFAULT_DELTA_SIZE), "delta_size")
        if profile not in profiles or size not in sizes:
            raise ConfigError("未知 profile/delta_size")
        groups = cdc.get("groups", list(CHANNELS))
        if not isinstance(groups, (tuple, list)) or not groups:
            raise ConfigError("groups 必须是非空数组")
        if any(not isinstance(g, str) or g not in GROUPS for g in groups):
            raise ConfigError("未知或不支持的 CDC 组；静态表/E2 不可独立修改")
        if len(set(groups)) != len(groups):
            raise ConfigError("groups 不允许重复")
        groups = tuple(sorted(groups))
        intensity = _ratio(cdc.get("intensity", 1), "intensity 全局强度", MAX_INTENSITY, allow_zero=True)

        def option(value, group=None):
            allowed = {"profile", "delta_size"}
            if group is not None:
                allowed.add("cadence")
            if group in ENTITY_TABLES:
                allowed.add("fixed_counts")
            value = _object(value, "组/批次配置", allowed)
            result = dict(value)
            for name, length, minimum, maximum in (("cadence", 2, 1, 128), ("fixed_counts", 3, 0, MAX_BIGINT)):
                if name in value:
                    counts = value[name]
                    if not isinstance(counts, (tuple, list)) or len(counts) != length:
                        raise ConfigError("%s 需要 %d 个整数" % (name, length))
                    result[name] = tuple(integer(n, name, minimum, maximum) for n in counts)
                    if name == "fixed_counts":
                        integer(sum(result[name]), "fixed_counts total")
            if "delta_size" in value and _name(value["delta_size"], "delta_size") not in sizes:
                raise ConfigError("未知 delta_size")
            if "profile" in value:
                p = _name(value["profile"], "profile")
                expected = "append" if group in RETURN_GROUPS else "upsert" if group == "inventory" else None
                if (expected and p != expected) or (not expected and p not in profiles):
                    raise ConfigError("组 %s 不支持 profile %s" % (group, p))
            return result

        def group_overrides(value):
            value = _object(value, "group_options/groups")
            if set(value) - set(groups):
                raise ConfigError("组覆盖必须属于冻结的 groups scope")
            return {g: option(v, g) for g, v in value.items()}

        group_options = group_overrides(cdc.get("group_options", {}))
        schedule = {}
        for batch, value in _object(cdc.get("schedule", {}), "schedule").items():
            if not re.fullmatch(r"[1-9][0-9]*", batch):
                raise ConfigError("schedule 键必须是正 batch_id 的规范十进制字符串")
            integer(int(batch), "schedule batch_id", 1)
            value = _object(value, "schedule entry", {"profile", "delta_size", "groups", "intensity"})
            entry = option({k: v for k, v in value.items() if k not in ("groups", "intensity")})
            if "intensity" in value:
                entry["intensity"] = _ratio(value["intensity"], "schedule intensity", MAX_INTENSITY, allow_zero=True)
            entry["groups"] = group_overrides(value.get("groups", {}))
            schedule[batch] = entry
        granularity = cdc.get("round_granularity", "day")
        if granularity not in ("day", "hour"):
            raise ConfigError("round_granularity 仅支持 day/hour")
        if inventory_policy == "shipment-v1":
            if not {"inventory", "catalog_orders", "web_orders"} <= set(groups) or granularity != "day":
                raise ConfigError("shipment-v1 需要 inventory/catalog_orders/web_orders 和 day 粒度")
            if "inventory" in group_options or any("inventory" in entry["groups"] for entry in schedule.values()):
                raise ConfigError("shipment-v1 不允许 inventory 组覆盖")
        lookback = integer(cdc.get("lookback_days", 7), "lookback_days", 0, 365000)
        result = object.__new__(cls)
        values = dict(scale=scale, seed=seed, example=example, groups=groups,
                      profile=profile, delta_size=size, profiles=freeze(profiles),
                      delta_sizes=freeze(sizes), group_options=freeze(group_options),
                      schedule=freeze(schedule), round_granularity=granularity, lookback_days=lookback,
                      intensity=intensity, inventory_policy=inventory_policy)
        for name, value in values.items():
            object.__setattr__(result, name, value)
        result.window(1)
        for batch in schedule:
            result.window(int(batch))
        # 有效比例 ρ_g×κ_r 必须仍是合法比例；在冻结时对所有可达组合检查。
        for batch in ["1"] + list(schedule):
            for group in groups:
                result.ratio(group, int(batch))
        return result

    @property
    def shipment_inventory(self) -> bool:
        return self.inventory_policy == "shipment-v1"

    @property
    def sampling_mode(self):
        return "DIRECT_BOUNDED_MODEL_UNIT_ONLY" if self.example else "DIRECT_FULL_DOMAIN_UNVERIFIED"

    @property
    def baseline_window(self):
        return TimeWindow(BASELINE_START, BASELINE_END, BASELINE_START)

    def window(self, batch_id: int) -> TimeWindow:
        integer(batch_id, "batch_id", 1)
        seconds = 86400 if self.round_granularity == "day" else 3600
        try:
            start = BASELINE_END + timedelta(seconds=(batch_id - 1) * seconds)
            return TimeWindow(start, start + timedelta(seconds=seconds),
                              start - timedelta(days=self.lookback_days))
        except (OverflowError, ValueError) as exc:
            raise ConfigError("batch/lookback 超出日期范围") from exc

    def resolve(self, group: str, batch_id: int) -> tuple[str, str]:
        values = self._resolve_options(group, batch_id)
        return values["profile"], values["delta_size"]

    def _resolve_options(self, group: str, batch_id: int) -> dict:
        self.window(batch_id)
        if group not in self.groups:
            raise ConfigError("group 不在冻结的 scope 中: %s" % group)
        special = "append" if group in RETURN_GROUPS else "upsert" if group == "inventory" else None
        values = {"profile": special or self.profile, "delta_size": self.delta_size}
        values.update(self.group_options.get(group, {}))
        entry = self.schedule.get(str(batch_id), {})
        values.update({k: v for k, v in entry.items() if k in ("profile", "delta_size")
                       and not (special and k == "profile")})
        values.update(entry.get("groups", {}).get(group, {}))
        return values

    def intensity_for(self, batch_id: int) -> str:
        """第 batch_id 轮的全局强度 κ_r：schedule 覆盖优先，否则全局 intensity。"""
        self.window(batch_id)
        return self.schedule.get(str(batch_id), {}).get("intensity", self.intensity)

    def ratio(self, group: str, batch_id: int) -> Fraction:
        """有效变化比例 δ_{g,r} = ρ_g × κ_r，精确分数。"""
        _, size = self.resolve(group, batch_id)
        effective = Fraction(self.delta_sizes[size]) * Fraction(self.intensity_for(batch_id))
        if effective > 1:
            raise ConfigError("组 %s 第 %d 轮有效比例 %s 超过 1；请降低 intensity 或 delta_size"
                              % (group, batch_id, effective))
        return effective

    def budget(self, group: str, baseline_count: int, batch_id: int, *, shipment_count: int = 0) -> Budget:
        integer(baseline_count, "baseline_count")
        options = self._resolve_options(group, batch_id)
        profile, size = options["profile"], options["delta_size"]
        fraction = self.ratio(group, batch_id)  # Validate the configured ratio even for non-ratio budgets.
        first, every = options.get("cadence", (1, 1))
        if batch_id < first or (batch_id - first) % every:
            total, counts = 0, (0, 0, 0)
        elif group == "inventory" and self.shipment_inventory:
            total = integer(shipment_count, "shipment_count")
            counts = (total, 0, 0)
        elif "fixed_counts" in options:
            counts = options["fixed_counts"]
            total = sum(counts)
        else:
            total = baseline_count * fraction.numerator // fraction.denominator
            weights = (1, 0, 0) if profile in ("append", "upsert") else self.profiles[profile]
            denominator = sum(weights)
            counts = [total * w // denominator for w in weights]
            order = sorted(range(3), key=lambda i: (-(total * weights[i] % denominator), i))
            for i in order[:total - sum(counts)]:
                counts[i] += 1
        return Budget(group, baseline_count, total, *counts, profile, size, self.intensity_for(batch_id),
                      ratio_sized="fixed_counts" not in options and not (group == "inventory" and self.shipment_inventory))

    def to_dict(self) -> dict:
        return clone({"version": "benchmark-data-v1", "scale": self.scale, "seed": self.seed,
                      "example": self.example, "cdc": {
            "profile": self.profile, "delta_size": self.delta_size, "profiles": self.profiles,
            "delta_sizes": self.delta_sizes, "groups": self.groups, "group_options": self.group_options,
            "schedule": self.schedule, "round_granularity": self.round_granularity,
            "lookback_days": self.lookback_days, "intensity": self.intensity,
            **({"inventory_policy": self.inventory_policy} if self.shipment_inventory else {})}})

    def to_java_config(self) -> dict:
        return {"type": "generate", "generate": {"data_model": "ods_v1", "scale": self.scale,
                "seed": self.seed, "jar": "", "sample_limit": self.example}, "cdc": self.to_dict()["cdc"]}

    @classmethod
    def from_java_config(cls, raw):
        raw = _object(raw, "Java config", {"type", "generate", "cdc"})
        if set(raw) != {"type", "generate", "cdc"} or raw["type"] != "generate":
            raise ConfigError("非法 Java machine config")
        generate = _object(raw["generate"], "Java generate",
                           {"data_model", "scale", "seed", "jar", "sample_limit"})
        if (set(generate) != {"data_model", "scale", "seed", "jar", "sample_limit"}
                or generate["data_model"] != "ods_v1" or generate["jar"] != ""):
            raise ConfigError("非法 Java machine generate config")
        return cls.from_dict({"version": "benchmark-data-v1", "scale": generate["scale"],
                              "seed": generate["seed"], "example": generate["sample_limit"], "cdc": raw["cdc"]})

    def fingerprint(self) -> str:
        return digest({"contract": "benchmark-data-v1", "config": self.to_dict(),
                       "sampling_mode": self.sampling_mode,
                       "baseline_window": self.baseline_window.to_dict()})
