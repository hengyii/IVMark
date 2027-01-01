# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Bounded local history/snapshot downloads with independent artifact and row checks."""
from __future__ import annotations

from hashlib import sha256
import json
import os
from pathlib import Path
import selectors
import re
import subprocess
import time
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZipFile

from ivmark.errors import ConfigError, DataGenError
from . import codec, schema
from .config import GROUPS, DataConfig, integer
from .model import MAX_BIGINT, RETURN_GROUPS, Snapshot, canonical, clone
from .verify import apply_reference, verify_snapshot

SCHEMA_RESOURCE = "ods/schema.json"
JAVA_PREFIX = "com/aliyun/odps/ivmark/"
GENERATOR = codec.VERSION
RETURN_ALGORITHM = "return-tree-certified-v1"
PROTOCOL = codec.DATA_FORMAT
MAX_INPUT_BYTES = 128 * 1024 * 1024
MAX_OUTPUT_BYTES = 128 * 1024 * 1024
JAVA_TIMEOUT = 120


class HistoryError(DataGenError):
    """Reject partial or unbound output; retain serializable failure evidence."""
    def __init__(self, code, message, **evidence):
        self.code = code
        self.diagnostics = {"code": code, "status": "REJECTED", "message": message, **evidence}
        super().__init__(code + ": " + message)


def _json(text):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("JSON 重复键: " + key)
            result[key] = value
        return result
    def invalid(value):
        raise ValueError("JSON 非有限数: " + value)
    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid)


def _jar_path(config, jar):
    if not isinstance(config, DataConfig):
        raise HistoryError("CONFIG_INVALID", "需要冻结的 DataConfig")
    if not isinstance(jar, (str, os.PathLike)):
        raise HistoryError("LOCAL_JAR_REQUIRED", "必须显式指定本地 JAR")
    location = os.fspath(jar)
    if not isinstance(location, str) or not location or any(ord(c) < 32 for c in location):
        raise HistoryError("LOCAL_JAR_REQUIRED", "必须显式指定本地 JAR")
    try:
        parsed = urlsplit(location)
    except ValueError as exc:
        raise HistoryError("LOCAL_JAR_REQUIRED", "非法本地 JAR 路径") from exc
    if parsed.scheme or parsed.netloc or parsed.query or parsed.fragment:
        raise HistoryError("LOCAL_JAR_REQUIRED", "仅接受本地 JAR，不下载 URL 或解析远端资源")
    path = Path(location).expanduser().resolve()
    if not path.is_file() or path.suffix.lower() != ".jar":
        raise HistoryError("LOCAL_JAR_REQUIRED", "本地 JAR 不存在或后缀不是 .jar")
    return path


def _sha(path):
    result = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def _inspect(config, jar):
    path = _jar_path(config, jar)
    try:
        jar_sha = _sha(path)
        with ZipFile(path) as archive:
            def resource(name):
                entries = [entry for entry in archive.infolist() if entry.filename == name]
                if len(entries) != 1 or entries[0].file_size > 4 * 1024 * 1024:
                    raise HistoryError("JAR_RESOURCE_INVALID", "资源缺失、重复或过大", resource=name)
                return archive.read(entries[0])
            raw = resource(SCHEMA_RESOURCE)
            registry = _json(raw.decode("utf-8"))
            resource(JAVA_PREFIX + "util/JsonCodec.class")
            classes = {name: resource(JAVA_PREFIX + "engine/" + filename + ".class") for name, filename in (
                ("generator", "DataGenerator"), ("direct_generator", "direct/DirectDataGenerator"),
                ("plan", "direct/DirectGenerationPlan"), ("row", "direct/DirectRowGenerator"),
                ("return_selection", "direct/ReturnSelection"))}
            manifest = resource("META-INF/MANIFEST.MF").decode("utf-8")
            manifest = re.sub(r"\r?\n ", "", manifest)
            mains = re.findall(r"(?mi)^Main-Class: ([^\r\n]+)", manifest)
            if re.search(r"(?mi)^Class-Path:", manifest) or mains != ["com.aliyun.odps.ivmark.engine.DataGenerator"]:
                raise HistoryError("JAR_OPTIONS_MISMATCH", "不允许外部 Class-Path 或非唯一预期 Java 入口")
            for name in ("generator", "direct_generator"):
                if GENERATOR.encode() not in classes[name]:
                    raise HistoryError("JAR_OPTIONS_MISMATCH", "JAR 缺少新生成器版本", resource=name)
            if codec.REQUEST_VERSION.encode() not in classes["direct_generator"]:
                raise HistoryError("JAR_OPTIONS_MISMATCH", "JAR 缺少新请求版本")
            if RETURN_ALGORITHM.encode() not in classes["return_selection"]:
                raise HistoryError("JAR_OPTIONS_MISMATCH", "JAR 缺少认证退货选择器版本")
        schema_sha = sha256(raw).hexdigest()
        python_schema_sha = sha256(schema._SCHEMA_PATH.read_bytes()).hexdigest()
        if python_schema_sha != schema_sha:
            raise HistoryError("SCHEMA_MISMATCH", "Python schema 与实际 JAR 资源 SHA-256 不一致",
                                schema_sha256=schema_sha, python_schema_sha256=python_schema_sha, jar_sha256=jar_sha)
        if registry["schema_version"] != "ods_v2.0" or registry["generation_version"] != "native-row-v4":
            raise HistoryError("JAR_OPTIONS_MISMATCH", "ODS-only schema v2.0 and native-row-v4 are required")
        expanded = clone(registry["tables"])
        for spec in expanded.values():
            for name in spec.get("include", []):
                spec["columns"].extend(clone(registry["column_sets"][name]))
        if len(expanded) != 36 or expanded != schema.table_specs():
            raise HistoryError("SCHEMA_MISMATCH", "已加载 schema 与 JAR 资源不一致")
        declared = schema._validate_foreign_keys(registry.get("foreign_keys"), expanded, complete=True)
        if clone(schema.explicit_foreign_keys()) != declared:
            raise HistoryError("SCHEMA_MISMATCH", "已缓存显式 FK 与实际 JAR 资源不一致")
        if _sha(path) != jar_sha:
            raise HistoryError("ARTIFACT_CHANGED", "读取期间 JAR 发生变化")
        fingerprint = {"jar_sha256": jar_sha, "schema_sha256": schema_sha,
                       "schema_version": registry["schema_version"], "generator_version": GENERATOR,
                       "generation_version": registry["generation_version"],
                       **{name + "_class_sha256": sha256(value).hexdigest() for name, value in classes.items()}}
        return path, registry, fingerprint
    except HistoryError:
        # DataGenError is a ValueError in the public core. Preserve intentional
        # admission failures rather than relabeling every gate as ZIP corruption.
        raise
    except (OSError, BadZipFile, ValueError, KeyError, TypeError, AttributeError, UnicodeError) as exc:
        raise HistoryError("JAR_RESOURCE_INVALID", "读取/验证 JAR 资源失败", error=str(exc)) from exc


def _execute_java(argv, *, input_bytes=None, metadata=False, timeout=None):
    """有界 stdin/stdout/stderr 与共同超时；同时收发，避免大快照管道死锁。"""
    if input_bytes is not None and (type(input_bytes) is not bytes or len(input_bytes) > MAX_INPUT_BYTES):
        raise HistoryError("LOCAL_INPUT_LIMIT", "Java 请求超过本地字节安全上限", limit_bytes=MAX_INPUT_BYTES)
    env = dict(os.environ)
    for name in ("odps_stage_reducer_id", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "CLASSPATH"):
        env.pop(name, None)
    outputs = {"stdout": bytearray(), "stderr": bytearray()}
    process = None
    try:
        process = subprocess.Popen(argv, stdin=subprocess.PIPE if input_bytes is not None else subprocess.DEVNULL,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=False, env=env)
        sent = 0
        limit = JAVA_TIMEOUT if timeout is None else integer(timeout, "java timeout", 1, 24 * 3600)
        deadline = time.monotonic() + limit
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ, "stdout")
            selector.register(process.stderr, selectors.EVENT_READ, "stderr")
            if input_bytes:
                os.set_blocking(process.stdin.fileno(), False)
                selector.register(process.stdin, selectors.EVENT_WRITE, "stdin")
            elif process.stdin is not None:
                process.stdin.close()
            while selector.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise HistoryError("JAVA_TIMEOUT", "Java 本地生成超时", timeout_seconds=limit)
                for key, _ in selector.select(min(remaining, 1)):
                    if key.data == "stdin":
                        try:
                            sent += os.write(key.fileobj.fileno(), input_bytes[sent:sent + 65536])
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            selector.unregister(key.fileobj)
                            key.fileobj.close()
                            continue
                        if sent == len(input_bytes):
                            selector.unregister(key.fileobj)
                            key.fileobj.close()
                        continue
                    block = os.read(key.fileobj.fileno(), 65536)
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    target = outputs[key.data]
                    target.extend(block)
                    bound = 1024 * 1024 if key.data == "stderr" or metadata else MAX_OUTPUT_BYTES
                    if len(target) > bound:
                        raise HistoryError("LOCAL_OUTPUT_LIMIT", "Java 输出超过本地内存安全上限，未返回部分数据",
                                            stream=key.data, limit_bytes=bound)
            process.wait(timeout=max(0.01, deadline - time.monotonic()))
        stderr = outputs["stderr"].decode("utf-8", errors="strict")
        if process.returncode:
            raise HistoryError("JAVA_FAILED", "Java 拒绝生成，未接收部分输出",
                                returncode=process.returncode, stderr=stderr[:8000])
        if input_bytes is not None and sent != len(input_bytes):
            raise HistoryError("JAVA_FAILED", "Java 未读取完整请求即退出", stderr=stderr[:8000])
        return outputs["stdout"].decode("utf-8"), stderr
    except subprocess.TimeoutExpired as exc:
        raise HistoryError("JAVA_TIMEOUT", "Java 未正常退出") from exc
    except (OSError, UnicodeError) as exc:
        raise HistoryError("JAVA_FAILED", "无法执行 Java 或输出不是 UTF-8", error=str(exc)) from exc
    finally:
        if process is not None:
            if process.poll() is None:
                process.kill()
            process.wait()
            process.stdout.close()
            process.stderr.close()
            if process.stdin is not None and not process.stdin.closed:
                process.stdin.close()


def _run_direct(path, config, action, batch_id, *, table=None):
    packet = codec.request(config, action, batch_id, table=table)
    argv = ["java", "-cp", str(path), "com.aliyun.odps.ivmark.engine.DataGenerator", action, "--input", "-"]
    return _execute_java(argv, input_bytes=canonical(packet).encode("utf-8"), metadata=action == "metadata")


def _validate_metadata(raw, config, batch_id, fingerprint):
    if type(raw) is not dict:
        raise ValueError("metadata 必须是 JSON 对象")
    expected = {"model": GENERATOR, "protocol": PROTOCOL, **codec.FORMAT_METADATA, "batch_id": batch_id,
                "scale": config.scale, "seed": config.seed, "sample_limit": config.example,
                "schema_version": fingerprint["schema_version"], "schema_sha256": fingerprint["schema_sha256"],
                "generation_version": fingerprint["generation_version"], "metadata_generates_rows": False,
                "sampling_mode": "DIRECT_BOUNDED_MODEL_UNIT_ONLY" if config.example else "DIRECT_FULL_DOMAIN_UNVERIFIED",
                "window": None if batch_id == 0 else config.window(batch_id).to_dict(),
                "return_sampling": {"algorithm": RETURN_ALGORITHM, "probability": "1/10",
                                    "persistent_index": False, "finite_budget_failures": True}}
    required = set(expected) | {"tables", "history_business_counts", "logical_counts", "history_returns",
                                "history_time_domain", "history_event_cohort", "history_binding",
                                "mechanisms", "dictionary_counts"}
    if config.shipment_inventory:
        required.add("shipment_inventory_counts")
    optional = {"request_version", "generator_version", "max_batch", "max_horizon", "horizon",
                "dictionary_model", "external_SCD_key_rule", "external_SCD_key_capacity",
                "prefix_binding", "model_limits", "reference_domain", "SCD_time_policy", "sequence_identity",
                "selected_groups", "null_model", "plan_cost", "numeric_cells", "sequence_reservation",
                "native_baseline_byte_equivalent", "full_sf_admission"}
    if not required <= set(raw) or set(raw) - required - optional:
        raise ValueError("metadata 字段缺失或包含未声明字段")
    for name, value in expected.items():
        if type(raw[name]) is not type(value) or canonical(raw[name]) != canonical(value):
            raise ValueError("metadata 版本/配置/规则不匹配: " + name)
    for name, value in (("request_version", codec.REQUEST_VERSION), ("generator_version", GENERATOR),
                        ("native_baseline_byte_equivalent", False), ("full_sf_admission", False)):
        if name in raw and (type(raw[name]) is not type(value) or raw[name] != value):
            raise ValueError("metadata 不允许旧版本或未经验证认证: " + name)
    for name, value in (("horizon", batch_id), ("max_horizon", codec.MAX_BATCH), ("max_batch", codec.MAX_BATCH)):
        if name in raw and (type(raw[name]) is not int or raw[name] != value):
            raise ValueError("metadata 派生批次/容量不一致: " + name)
    requested = dict(codec.DEFAULT_MECHANISMS)
    effective = {k: min(v, config.example) if config.example else v for k, v in requested.items()}
    if canonical(raw["mechanisms"]) != canonical({"requested": requested, "effective": effective}):
        raise ValueError("metadata 共享域机制与规范请求不一致")
    dictionaries = {"s_" + k.removesuffix("_count"): v for k, v in effective.items()}
    if canonical(raw["dictionary_counts"]) != canonical(dictionaries):
        raise ValueError("metadata 共享字典基数与有效机制不一致")
    if "selected_groups" in raw and canonical(raw["selected_groups"]) != canonical(list(config.groups)):
        raise ValueError("metadata scope 不匹配冻结配置")
    counts = raw["history_business_counts"]
    if type(counts) is not dict or set(counts) != set(GROUPS):
        raise ValueError("history_business_counts 必须包含完整业务组")
    for group, count in counts.items():
        integer(count, "history_business_counts." + group, 1)
    for group in RETURN_GROUPS:
        if counts[group] != counts[group.replace("returns", "orders")]:
            raise ValueError("退货预算分母必须是父订单业务基数")
    shipment_counts = []
    if config.shipment_inventory:
        shipment_counts = raw["shipment_inventory_counts"]
        if type(shipment_counts) is not list or len(shipment_counts) != batch_id + 1:
            raise ValueError("shipment_inventory_counts 必须覆盖批次 0 到当前批次")
        for count in shipment_counts:
            integer(count, "shipment_inventory_counts")
        if shipment_counts[0] != 0:
            raise ValueError("shipment_inventory_counts 批次零必须为零")
    shipment_count = shipment_counts[-1] if shipment_counts else 0
    logical = {} if batch_id == 0 else {
        g: config.budget(g, counts[g], batch_id, shipment_count=shipment_count).logical_counts
        for g in config.groups}
    if canonical(raw["logical_counts"]) != canonical(logical):
        raise ValueError("metadata logical_counts 不匹配冻结预算")
    tables = raw["tables"]
    specs = schema.table_specs()
    if type(tables) is not list or len(tables) != len(specs):
        raise ValueError("metadata tables 必须是完整36表数组")
    seen = set()
    for item in tables:
        fields = {"table", "group", "model", "protocol", "data_format", "history_count", "count"}
        extras = {"history_binding", "history_time_domain", "history_event_cohort"}
        if type(item) is not dict or not fields <= set(item) or set(item) - fields - extras:
            raise ValueError("metadata 表字段不完整或未知")
        table = item["table"]
        if type(table) is not str or table not in specs or table in seen:
            raise ValueError("metadata 表缺失/重复/未知")
        seen.add(table)
        for name, value in (("group", specs[table]["group"]), ("model", GENERATOR),
                            ("protocol", PROTOCOL), ("data_format", codec.DATA_FORMAT)):
            if item[name] != value:
                raise ValueError("metadata 表契约不一致: " + table)
        for name in ("history_count", "count"):
            integer(item[name], table + "." + name, 0, MAX_BIGINT)
        if shipment_counts and table == "s_inventory" and item["count"] != item["history_count"] + sum(shipment_counts):
            raise ValueError("s_inventory.count 不匹配 history_count + shipment_inventory_counts")
        if batch_id == 0 and item["history_count"] != item["count"]:
            raise ValueError("批次零快照必须等于 history_count")
    for name in ("history_returns", "history_binding", "history_event_cohort"):
        if type(raw[name]) is not str or not raw[name]:
            raise ValueError("metadata 历史规则必须是非空描述: " + name)
    domain = raw["history_time_domain"]
    wanted = {"start": "2003-01-01T00:00:00", "end": "2003-04-01T00:00:00",
              "end_exclusive": True, "unit": "hour", "buckets": 2160}
    if canonical(domain) != canonical(wanted):
        raise ValueError("metadata 历史时间域不一致")
    return raw


def _checked_artifact(config, jar, batch_id=0):
    codec.request(config, "metadata", batch_id)
    path, _, fingerprint = _inspect(config, jar)
    try:
        output, _ = _run_direct(path, config, "metadata", batch_id)
        raw = _validate_metadata(_json(output), config, batch_id, fingerprint)
        if _inspect(config, jar)[2] != fingerprint:
            raise HistoryError("ARTIFACT_CHANGED", "metadata 查询期间 JAR/schema 变化")
        return path, raw, fingerprint
    except (ValueError, KeyError, TypeError, AttributeError, ConfigError, DataGenError) as exc:
        if isinstance(exc, HistoryError):
            raise
        raise HistoryError("METADATA_INVALID", "metadata 不是有效新协议对象", error=str(exc)) from exc


def metadata(config: DataConfig, jar, batch_id=0) -> dict:
    return _checked_artifact(config, jar, batch_id)[1]


def artifact_fingerprint(config: DataConfig, jar) -> dict:
    return _checked_artifact(config, jar)[2]


def _local_download(config, jar, action, batch_id):
    if not isinstance(config, DataConfig) or config.example == 0:
        raise HistoryError("LOCAL_EXAMPLE_REQUIRED", "本机只允许有界 example，不下载全量源表")
    path, meta, fingerprint = _checked_artifact(config, jar, batch_id)
    table_meta = {item["table"]: item for item in meta["tables"]}
    state = {table: [] for table in schema.table_specs()}
    total_bytes = 0
    for table in state:
        output, stderr = _run_direct(path, config, action, batch_id, table=table)
        total_bytes += len(output.encode("utf-8"))
        if total_bytes > MAX_OUTPUT_BYTES:
            raise HistoryError("LOCAL_OUTPUT_LIMIT", "完整快照超过本地字节上限，未返回部分数据")
        try:
            keys = set()
            # Split only physical LF, not Unicode line separators in valid STRINGs.
            lines = output.split("\n")
            if lines[-1] != "":
                raise ValueError("DAT 最后一行缺少 LF")
            for text in lines[:-1]:
                kind, row = codec.decode_line(table, text + "\n", action=action, framing="none")
                if kind != "R":
                    raise ValueError("纯 history/snapshot 不能包含控制帧")
                key = schema.row_key(table, row)
                if key in keys:
                    raise ValueError("快照含重复 PK")
                if "batch_id" in row and row["batch_id"] > batch_id:
                    raise ValueError("快照包含未来批次")
                keys.add(key)
                state[table].append(row)
            count = table_meta[table]["history_count" if action == "history" else "count"]
            packet = codec.request(config, action, batch_id, table=table, framing="none")
            complete = codec.validate_completion(stderr, packet, len(state[table]))
            if complete["physical_count"] != count:
                raise ValueError("完成回执、实际行数及metadata不一致")
            if config.shipment_inventory and table == "s_inventory":
                inserted = [0] * (batch_id + 1)
                for row in state[table]:
                    if row["op_type"] != "I":
                        raise ValueError("shipment-v1: inventory snapshot must be insert-only")
                    inserted[integer(row["batch_id"], "s_inventory.batch_id", 0, batch_id)] += 1
                inserted[0] = 0  # The shipment list excludes initial inventory.
                if inserted != meta["shipment_inventory_counts"]:
                    raise ValueError("s_inventory snapshot does not match shipment_inventory_counts")
        except (ValueError, TypeError, KeyError, DataGenError) as exc:
            raise HistoryError("JAVA_ROW_INVALID", "Java/Python 行协议不兼容", table=table, error=str(exc)) from exc
    if _inspect(config, jar)[2] != fingerprint:
        raise HistoryError("ARTIFACT_CHANGED", "生成期间 JAR/schema 变化")
    errors = verify_snapshot(state, temporal=True)
    if not any(state.values()):
        errors.append("完整 history/snapshot 不能全空")
    if errors:
        raise HistoryError("SNAPSHOT_INVALID", "Java 输出未通过独立完整快照验证", errors=errors[:20],
                            error_count=len(errors), fingerprint=fingerprint)
    return apply_reference(state, [])


def local_history(config: DataConfig, jar) -> Snapshot:
    return _local_download(config, jar, "history", 0)


def local_snapshot(config: DataConfig, jar, batch_id: int) -> Snapshot:
    integer(batch_id, "batch_id", 0, codec.MAX_BATCH)
    return _local_download(config, jar, "snapshot", batch_id)
