# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from collections import Counter
import hashlib
import json
from pathlib import Path
import re
from statistics import median


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def support_reason(explain):
    reasons = []
    if "Operators Join" in explain:
        reasons.append("join_structure")
    if "Operators Expand" in explain:
        reasons.append("grouping_expansion")
    if "INPUT_NOT_IN_DELTA" in explain:
        reasons.append("input_format_restriction")
    return reasons or ["unclassified"]


def summarize_refresh_pairs(rows):
    dynamic = [row for row in rows if not row["static"]]
    states = {side: dict(Counter((row.get(side) or {}).get("state") or "NOT_OBSERVED" for row in dynamic))
              for side in ("incr", "full")}
    paired = [row for row in dynamic if row["correctness"] == "PASS"
              and all((row.get(side) or {}).get("state") == "COMPLETED" for side in ("incr", "full"))]
    native = [row for row in paired if row["incr"].get("actual_mode") == "INCREMENTAL"
              and row["full"].get("actual_mode") == "FULL"]
    ratios = []
    for row in native:
        inc = row["incr"].get("statement_interval_sec")
        full = row["full"].get("statement_interval_sec")
        if isinstance(inc, (int, float)) and isinstance(full, (int, float)) and inc > 0 and full > 0:
            ratios.append(full / inc)
    return {"dynamic_refresh_states": states, "exact_dynamic_pairs": len(paired),
            "native_incremental_exact_pairs": len(native), "timed_native_incremental_exact_pairs": len(ratios),
            "median_per_node_statement_ratio": median(ratios) if ratios else None}


def anonymous_report(directory: Path, manifest: dict, label: str):
    if not re.fullmatch(r"System [A-Z]", label):
        raise ValueError("An anonymous system label is required")
    binding = read_json(directory / "binding.json")
    nodes = {n["name"]: n for n in manifest["nodes"]}
    static = {n for n, row in nodes.items() if row["static"]}
    dynamic = set(nodes) - static
    expected_tables = {t["table"]: t["count"] for t in binding["metadata"][0]["tables"]}
    event_path = directory / "events.jsonl"
    events = [json.loads(line) for line in event_path.read_text().splitlines()] if event_path.exists() else []
    loaded = {event["table"]: event["count"] for event in events if event["event"] == "baseline_loaded"}
    baseline_checked = []
    for table, expected in expected_tables.items():
        path = directory / ("verify_baseline_" + table + "-sql.json")
        if path.exists() and read_json(path)["state"] == "SUCCEEDED" and loaded.get(table) == expected:
            baseline_checked.append(table)
    result = {
        "system": label,
        "experiment": "E1",
        "evidence_scope": "workload_acceptance_pilot",
        "input": {"scale_factor": binding["config"]["generate"]["scale"],
                  "seed": binding["config"]["generate"]["seed"],
                  "sample_limit": binding["config"]["generate"]["sample_limit"],
                  "required_source_tables": len(expected_tables),
                  "validated_source_tables": len(baseline_checked),
                  "validated_baseline_rows": sum(expected_tables[t] for t in baseline_checked)},
        "workload": {"required_nodes": len(nodes), "static_nodes": len(static),
                     "dynamic_nodes": len(dynamic)},
        "refresh_policy": "incremental_preferred_with_explicit_full_only_nodes",
        "support": None,
        "rounds": [],
        "end_to_end_latency_sec": None,
        "resource_consumption": None,
        "auxiliary_state_bytes": None,
        "independent_repetitions": 1,
        "limitations": ["chronological_batches_are_not_independent_repetitions",
                        "node_intervals_are_not_end_to_end_latency",
                        "no_cross_system_native_cost_conversion"],
        "completed": False,
        "evidence_fingerprints": {"binding": digest(directory / "binding.json")},
    }
    preflight_path = directory / "preflight.json"
    if preflight_path.exists():
        preflight = read_json(preflight_path)
        if set(preflight) != set(nodes):
            raise ValueError("Preflight coverage differs from query manifest")
        support = []
        for name in nodes:
            row = preflight[name]
            if row["status"] not in ("STATIC", "ELIGIBLE", "FULL_ONLY"):
                raise ValueError("Unknown preflight outcome")
            support.append({"node": nodes[name]["id"], "outcome": row["status"],
                            "reason": support_reason(row.get("explain", "")) if row["status"] == "FULL_ONLY" else []})
        result["support"] = {"method": "query_plan_eligibility_check",
                             "counts": dict(Counter(row["outcome"] for row in support)),
                             "nodes": support}
        result["evidence_fingerprints"]["preflight"] = digest(preflight_path)
    horizon = binding["horizon"]
    for batch in range(horizon + 1):
        path = directory / ("dag-batch-" + str(batch) + ".json")
        if not path.exists():
            continue
        report = read_json(path)
        if set(report) != set(nodes):
            raise ValueError("Round coverage differs from query manifest")
        rows = []
        for name, source in report.items():
            row = {"node": nodes[name]["id"], "static": name in static,
                   "requested_mode": source.get("mode"),
                   "correctness": source.get("correctness", "UNAVAILABLE"),
                   "difference_rows": source.get("diff_rows"), "row_counts": source.get("counts")}
            for side in ("incr", "full"):
                raw = source.get(side)
                row[side] = None if raw is None else {
                    "state": raw.get("state"), "actual_mode": raw.get("actual_mode"),
                    "statement_interval_sec": raw.get("duration_sec"),
                    "flow_interval_sec": raw.get("flow_sec"),
                }
            rows.append(row)
        refreshed = {side: sum(row[side] is not None and row[side]["state"] == "COMPLETED"
                               and row[side]["actual_mode"] in ("INCREMENTAL", "FULL", "NO_OP")
                               for row in rows if not row["static"]) for side in ("incr", "full")}
        modes = {side: dict(Counter(row[side]["actual_mode"] for row in rows
                                  if not row["static"] and row[side] is not None and row[side]["actual_mode"] is not None))
                 for side in ("incr", "full")}
        exact_pass = sum(row["correctness"] == "PASS" for row in rows)
        differences = [row["node"] for row in rows if row["correctness"] == "DIFF"]
        approximate = [row["node"] for row in rows if row["correctness"] in
                       ("APPROXIMATE_NOT_EXACT", "APPROXIMATE_ACCURACY_NOT_CERTIFIED")]
        all_outputs_observed = exact_pass + len(approximate) == len(nodes)
        execution_complete = all_outputs_observed and (batch == 0 or all(n == len(dynamic) for n in refreshed.values()))
        complete = execution_complete and exact_pass == len(nodes) and not differences
        result["rounds"].append({"batch": batch, "complete": complete, "execution_complete": execution_complete,
            "validation_complete": complete, "refreshed_nodes": refreshed,
            "observed_modes": modes, "exact_pass_nodes": exact_pass, "difference_nodes": differences,
            "approximate_nodes_without_exact_validation": approximate,
            "refresh_pairs": summarize_refresh_pairs(rows) if batch else None, "nodes": rows})
        result["evidence_fingerprints"]["batch_" + str(batch)] = digest(path)
    audit_path = directory / "audit.json"
    if audit_path.exists():
        audit = read_json(audit_path)
        result["completed"] = (audit.get("state") == "COMPLETE" and audit.get("committed") == horizon
            and len(result["rounds"]) == horizon + 1 and all(row["complete"] for row in result["rounds"]))
    validate_anonymity(result)
    return result


def validate_anonymity(report):
    text = json.dumps(report, ensure_ascii=False).lower()
    banned = ("systemy", "systemx", "maxcompute", "statement_id", "update_id",
              "query_id", "http_path", "hostname", "logview", "authorization", "access_token",
              "https://", "http://", "file://", "/users/", "/volumes/", "dbc-", "dbxg_", "dapi")
    if any(token in text for token in banned):
        raise ValueError("Anonymous report contains an internal identifier")


_RESULT_METRICS = ("elapsed_s", "cpu_core_min", "memory_gb_min", "disk_gib")
_RESULT_FIELDS = [field for metric in _RESULT_METRICS for field in
                  ("full_" + metric, "incr_" + metric, metric.split("_")[0] + "_ratio")]
_NODE_FIELDS = ["batch", "query", *_RESULT_FIELDS, "result", "description"]
_BATCH_FIELDS = ["batch", "input_rows", "input_mib", *_RESULT_FIELDS, "incremental_supported_count",
                 "passed_count", "different_count", "failed_count", "unverified_count", "description"]


def _result_digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                    ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def _result_number(value, integer=False):
    import math

    if value is not None and (type(value) not in ((int,) if integer else (int, float))
                              or value < 0 or (type(value) is float and not math.isfinite(value))):
        raise ValueError("Invalid nonnegative measurement")
    return value


def _result_signature(info):
    return tuple(getattr(info, key) for key in ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns", "st_mode"))


def _result_json(descriptor, name, witnesses):
    import os
    import stat

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result

    def invalid(value):
        raise ValueError("Non-finite JSON value")

    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > 64 * 1024 * 1024:
            raise ValueError("Expected ordinary JSON of at most 64 MiB")
        data = stream.read(64 * 1024 * 1024 + 1)
        if _result_signature(os.fstat(stream.fileno())) != _result_signature(info):
            raise ValueError("Input JSON changed during reading")
    witnesses.append((name, _result_signature(info)))
    if len(data) > 64 * 1024 * 1024:
        raise ValueError("JSON exceeds 64 MiB")
    value = json.loads(data.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid)
    _result_digest(value)  # Also rejects overflowing finite JSON literals such as 1e999.
    return value


def _result_side(record, side, nodes, confirmed, job_owners, batch, events, submissions):
    if type(record) is not dict:
        raise ValueError("Measurement side must be an object")
    for flag in ("elapsed_complete", "jobs_complete", "objects_complete"):
        if flag in record and type(record[flag]) is not bool:
            raise ValueError("Measurement completeness must be boolean")
    result = {n: dict.fromkeys(_RESULT_METRICS) for n in nodes}
    total = dict.fromkeys(_RESULT_METRICS)
    elapsed = _result_number(record.get("elapsed_seconds"))
    scope = {n for n in nodes if side == "full" or not nodes[n]["static"]}
    if record.get("elapsed_complete") is True and scope <= confirmed:
        total["elapsed_s"] = elapsed
    timings = record.get("node_elapsed_seconds", {})
    if type(timings) is not dict or not timings.keys() <= scope:
        raise ValueError("Unknown node timing scope")
    for n, value in timings.items():
        value = _result_number(value)
        if n in confirmed:
            result[n]["elapsed_s"] = value
    for inventory, identity, complete, metrics in (
            ("jobs", "job_id", "jobs_complete", {"cpu_core_minutes": "cpu_core_min", "memory_gb_minutes": "memory_gb_min"}),
            ("objects", "object_id", "objects_complete", {"bytes": "disk_gib"})):
        records = record.get(inventory, [])
        if type(records) is not list or (record.get(complete) is True and inventory not in record):
            raise ValueError("Complete measurement requires an explicit inventory")
        dedup = {}
        for item in records:
            if (type(item) is not dict or type(item.get(identity)) is not str or not item[identity].strip()
                    or type(item.get("queries")) is not list or any(type(n) is not str for n in item["queries"])
                    or len(set(item["queries"])) != len(item["queries"]) or not set(item["queries"]) <= nodes.keys()):
                raise ValueError("Invalid physical identity or query ownership")
            kind = item.get("purpose" if inventory == "jobs" else "kind")
            if kind not in ({"maintenance", "source", "verification", "shared_static"} if inventory == "jobs"
                            else {"result", "auxiliary", "combined"}):
                raise ValueError("Invalid inventory kind")
            for metric in metrics:
                if inventory == "objects" and item.get(metric) is None:
                    raise ValueError("Physical object bytes must be measured")
                _result_number(item.get(metric), integer=inventory == "objects")
            key = item[identity]
            if key in dedup and dedup[key] != item:
                raise ValueError("Conflicting duplicate inventory identity")
            dedup[key] = item
        included = [v for v in dedup.values() if inventory != "jobs" or v["purpose"] == "maintenance"]
        unbound_jobs = set()
        for item in included:
            if inventory == "jobs":
                key = item[identity]
                if key in job_owners and job_owners[key] != (batch, side):
                    raise ValueError("Maintenance job reused across strategy or batch")
                event = events.get(key)
                if (event is None or event.get("publication_batch", batch) != batch
                        or event.get("publication_node") is not None and item["queries"]
                        and event["publication_node"] not in item["queries"]):
                    unbound_jobs.add(key)
                job_owners[key] = (batch, side)
        expected_jobs = {n: submissions[n][side] for n in confirmed if not nodes[n]["static"]}
        recorded_jobs = {item[identity] for item in included}
        missing_event_owners = {event["publication_node"] for key, event in events.items()
            if inventory == "jobs" and event.get("publication_batch") == batch
            and event.get("publication_node") in confirmed and not nodes[event["publication_node"]]["static"]
            and event.get("purpose", "maintenance") == "maintenance"
            and event.get("side") == side and key not in recorded_jobs}
        result_owners = {n for item in included if item.get("kind") in {"result", "combined"} for n in item["queries"]}
        disk_required = {n for n in confirmed if not nodes[n]["static"]}
        unassigned_result = any(item.get("kind") in {"result", "combined"} and not item["queries"] for item in included)
        inventory_complete = (not unbound_jobs and not missing_event_owners and set(expected_jobs.values()) <= recorded_jobs
                              if inventory == "jobs" else disk_required <= result_owners or unassigned_result)
        if record.get(complete) is not True:
            continue
        for source, metric in metrics.items():
            def measured(items):
                values = [item.get(source) for item in items]
                if inventory == "jobs":
                    if any(item[identity] in unbound_jobs for item in items):
                        return None
                    for item in items:
                        observed = events[item[identity]].get(source)
                        _result_number(observed)
                        if observed is not None and observed != item.get(source):
                            return None
                value = None if any(v is None for v in values) else sum(values)
                return _result_number(value / 2**30 if value is not None and metric == "disk_gib" else value)
            total[metric] = measured(included) if inventory_complete else None
            for n in scope:
                owned = [v for v in included if n in v["queries"]]
                shared = any(not v["queries"] or n in v["queries"] and len(v["queries"]) != 1 for v in included)
                original_present = (n not in missing_event_owners and (n not in expected_jobs or expected_jobs[n] in recorded_jobs)
                                    if inventory == "jobs" else n not in disk_required or n in result_owners)
                if not shared and original_present and (owned or not included and n in confirmed):
                    result[n][metric] = measured(owned)
    return total, result


def _result_metrics(full, inc, passed):
    row = {}
    for metric in _RESULT_METRICS:
        a, b = full[metric], inc[metric]
        ratio = a / b if passed and a is not None and b is not None and b > 0 else None
        if ratio is not None:
            import math
            if not math.isfinite(ratio):
                ratio = None
        row.update({"full_" + metric: a, "incr_" + metric: b,
                    metric.split("_")[0] + "_ratio": ratio})
    return row


def build_result_tables(report, binding, events=None):
    from ivmark.workload.definition import load_workload
    from ivmark.workload.validation import SUCCESSFUL_COMPARISONS

    if type(report) is not dict or type(binding) is not dict:
        raise ValueError("Report and binding must be objects")
    _result_digest(report)
    unsigned = dict(binding)
    signature = unsigned.pop("plan_sha256", None)
    workload = load_workload()
    nodes = {n["name"]: n for n in workload["nodes"]}
    required, selected = binding.get("required"), binding.get("selected")
    if (binding.get("version") != "paper-fresh-plan-v1" or report.get("version") != "paper-measurement-v1"
            or _result_digest(unsigned) != signature or report.get("plan_sha256") != signature
            or len(nodes) != 74 or required != [n["name"] for n in workload["nodes"]]
            or binding.get("workload_sha256") != workload["workload_sha256"]
            or report.get("required") != required or report.get("selected") != selected):
        raise ValueError("Formal plan/report/workload binding mismatch")
    if (type(selected) is not list or not selected or any(type(n) is not str for n in selected)
            or len(set(selected)) != len(selected) or not set(selected) <= nodes.keys()
            or any(not set(nodes[n]["depends_on"]) <= set(selected) for n in selected)):
        raise ValueError("Selection must be an ancestor-closed workload subset")
    config = binding.get("config")
    limit = config.get("batches") if type(config) is dict else None
    batches = report.get("batches")
    if type(limit) is not int or not 0 <= limit <= 128 or type(batches) is not list:
        raise ValueError("Invalid batch horizon")
    ids = [b.get("batch_id") if type(b) is dict else None for b in batches]
    if (any(type(b) is not int or not 0 <= b <= limit for b in ids)
            or sorted(ids) != list(range(len(ids)))):
        raise ValueError("Batches must be a unique started prefix within the bound horizon")
    if events is None:
        events = []
    elif type(events) is dict and set(events) == {"events"}:
        events = events["events"]
    if type(events) is not list:
        raise ValueError("Expected platform events list")
    _result_digest(events)
    indexed = {}
    for event in events:
        if type(event) is not dict:
            raise ValueError("Invalid platform event")
        key = event.get("instance_id", event.get("statement_id"))
        if (("publication_node" in event and event["publication_node"] not in nodes)
                or ("publication_batch" in event and (type(event["publication_batch"]) is not int or event["publication_batch"] not in ids))):
            raise ValueError("Unknown event publication node or batch")
        if key is None and not any(k.startswith("publication_") for k in event):
            continue
        if type(key) is not str or not key.strip() or (key in indexed and indexed[key] != event):
            raise ValueError("Invalid or conflicting original submission")
        indexed[key] = event
    statuses = {"READABLE", "SHARED_STATIC", "UNVERIFIED", "FAILED", "UNSUPPORTED", "BLOCKED_UPSTREAM", "NOT_SELECTED"}
    modes = {"INCREMENTAL", "FALLBACK_FULL", "INITIAL_FULL", "FULL", "NO_DATA", "NO_OP", "UNKNOWN",
             "FAILED", "CANCELLED", "ERROR", "STOPPED"}
    reasons = {"MISSING_RESULT": "结果缺失", "MISSING_EXACT_ORACLE": "独立校验缺失",
               "MISSING_SELECTION_INPUT": "校验输入缺失", "MISSING_TOPK_INPUT": "校验输入缺失",
               "UNALIGNED_SELECTION_INPUT": "校验输入未对齐", "UNALIGNED_WALL_CLOCK_OR_SNAPSHOT": "时钟或快照未对齐",
               "INPUT_BINDING_MISMATCH": "输入绑定不一致", "UNALIGNED_ORACLE_INPUT": "精确参考输入未对齐",
               "GROUPS_DIFFER": "比较分组不一致"}
    errors = {"ValueError", "TypeError", "KeyError", "RuntimeError", "TimeoutError", "ConnectionError",
              "PermissionError", "InterruptedError", "SQLFailure", "JournalError", "InvalidOperation", "ValidationError", "ExecutionError",
              "ReferenceReadFailure"}
    batch_rows, node_rows, supported, jobs = [], [], set(), {}
    for batch in sorted(batches, key=lambda b: b["batch_id"]):
        b = batch["batch_id"]
        queries = batch.get("queries", {})
        if type(queries) is not dict or not queries.keys() <= nodes.keys():
            raise ValueError("Unknown reported query")
        proofs, bindings = {}, set()
        for n, outcome in queries.items():
            if type(outcome) is not dict or outcome.get("status") not in statuses | {None} or outcome.get("actual_mode", "UNKNOWN") not in modes:
                raise ValueError("Invalid query outcome")
            proof = outcome.get("publication")
            if type(proof) is not dict:
                continue
            if (("node" in proof and proof["node"] not in nodes)
                    or ("batch" in proof and (type(proof["batch"]) is not int or proof["batch"] not in ids))):
                raise ValueError("Unknown publication node or batch")
            submissions = proof.get("submissions")
            sides = {"full"} if nodes[n]["static"] else {"full", "inc"}
            if type(submissions) is not dict or set(submissions) != sides:
                continue
            identities = list(submissions.values())
            if any(type(k) is not str or not k.strip() for k in identities):
                continue
            if len(set(identities)) != len(identities):
                raise ValueError("Duplicate strategy publication submission")
            input_binding = proof.get("input_binding")
            if (proof.get("node") != n or proof.get("batch") != b or proof.get("plan_sha256") != signature
                    or type(input_binding) is not str or not re.fullmatch(r"[0-9a-f]{64}", input_binding)
                    or batch.get("input_binding", input_binding) != input_binding):
                continue
            if all((indexed.get(k, {}).get("publication_node"), indexed.get(k, {}).get("publication_batch"),
                    indexed.get(k, {}).get("publication_plan"), indexed.get(k, {}).get("publication_binding"))
                   == (n, b, signature, input_binding) for k in identities):
                if (n in selected and outcome.get("status") in {"READABLE", "SHARED_STATIC", "UNVERIFIED"}
                        and (nodes[n]["static"] or outcome.get("actual_mode", "UNKNOWN") in
                             {"INCREMENTAL", "FALLBACK_FULL", "INITIAL_FULL", "FULL", "NO_DATA", "NO_OP"})):
                    proofs[n] = sides
                    bindings.add(input_binding)
        if len(bindings) > 1:
            proofs = {}  # Different node snapshots do not constitute one workload round.
        rows = []
        for n in required:
            q = queries.get(n, {})
            status, comparison, reason = q.get("status"), q.get("comparison_status"), q.get("reason")
            result, description = "unverified", "未验证：缺少完整比较或同批发表证据"
            if n not in selected or status == "NOT_SELECTED":
                description = "未验证：未选择执行"
            elif status in {None, "BLOCKED_UPSTREAM", "UNSUPPORTED"}:
                description = {None: "未验证：节点记录缺失", "BLOCKED_UPSTREAM": "未验证：上游阻断",
                               "UNSUPPORTED": "未验证：不支持增量"}[status]
            elif status == "FAILED" or q.get("actual_mode") in {"FAILED", "CANCELLED", "ERROR", "STOPPED"} or comparison == "COMPARE_FAILED" and q.get("error_type") in errors:
                result, description = "failed", "失败：执行或校验异常"
            elif reason and not (reason == "GROUPS_DIFFER" and comparison == "BAG_DIFFERENT"):
                description = "未验证：" + (reasons.get(reason, "比较原因未确认") if type(reason) is str else "比较原因未确认")
            elif n in proofs and comparison in {"BAG_DIFFERENT", "SCHEMA_MISMATCH"}:
                result, description = "different", "不一致：有效比较发现差异"
            elif n in proofs and status in {"READABLE", "SHARED_STATIC"} and comparison in SUCCESSFUL_COMPARISONS and (nodes[n]["static"] or status == "READABLE" and comparison != "SHARED_STATIC"):
                result, description = "passed", "通过：比较成功且同批发表绑定已核验"
                if b > 0 and not nodes[n]["static"] and q.get("actual_mode") == "INCREMENTAL":
                    supported.add(n)
                if q.get("actual_mode") == "FALLBACK_FULL":
                    description += "；回退全量，非原生增量"
            if result == "failed" and q.get("error_type") in errors:
                description += "（" + q["error_type"] + "）"
            rows.append({"batch": b, "query": n, "result": result, "description": description})
        measurements = batch.get("measurements", {})
        if type(measurements) is not dict or ("input_committed" in measurements and type(measurements["input_committed"]) is not bool):
            raise ValueError("Invalid batch measurements")
        input_rows = _result_number(measurements.get("input_rows"), integer=True)
        input_bytes = _result_number(measurements.get("input_bytes"), integer=True)
        if measurements.get("input_committed") is not True:
            input_rows = input_bytes = None
        totals, per_node = {}, {}
        for side in ("full", "inc"):
            confirmed = {n for n in proofs if side in proofs[n]}
            totals[side], per_node[side] = _result_side(measurements.get(side, {}), side, nodes, confirmed, jobs, b,
                                                     indexed, {n: queries[n]["publication"]["submissions"] for n in proofs})
        counts = Counter(row["result"] for row in rows)
        for row in rows:
            row.update(_result_metrics(per_node["full"][row["query"]], per_node["inc"][row["query"]], row["result"] == "passed"))
            if any(row[field] is None for field in _RESULT_FIELDS if not field.endswith("_ratio")):
                row["description"] += "；完整测量未记录，末次SQL计数不代替流程"
            row["result"] = {"passed": "通过", "different": "不一致", "failed": "失败", "unverified": "未验证"}[row["result"]]
        node_rows.extend(rows)
        description = "增量支持数为本轮已确认下限；无证据为—；静态节点不计"
        if counts["passed"] != 74:
            description += "；本批未全部通过，完整账本仅表示已发生消耗"
        if any(totals[s][m] is None for s in totals for m in _RESULT_METRICS):
            description += "；完整测量未记录，不推算预计输入或末次SQL消耗"
        batch_rows.append({"batch": b, "input_rows": input_rows, "input_mib": None if input_bytes is None else input_bytes / 2**20,
                           **_result_metrics(totals["full"], totals["inc"], counts["passed"] == 74),
                           "incremental_supported_count": len(supported) if supported else None,
                           **{key + "_count": counts[key] for key in ("passed", "different", "failed", "unverified")},
                           "description": description})
    return batch_rows, node_rows


def export_result_tables(directory, output):
    import csv
    import os
    from ivmark.verify import _parent

    directory, output = Path(directory), Path(output)
    if ".." in directory.parts or ".." in output.parts:
        raise ValueError("Ambiguous directory path")
    directory, output = Path(os.path.abspath(directory)), Path(os.path.abspath(output))
    if output == directory or directory in output.parents:
        raise ValueError("CSV output must be outside the input ledger")
    descriptor = os.open(directory.anchor, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in directory.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
        source_identity = os.fstat(descriptor)
        witnesses = []
        binding, report = _result_json(descriptor, "binding.json", witnesses), _result_json(descriptor, "report.json", witnesses)
        try:
            events = _result_json(descriptor, "platform-events.json", witnesses)
            if type(events) is not dict or set(events) != {"events"}:
                raise ValueError("Platform events file must contain an events object")
        except FileNotFoundError:
            events = None
            witnesses.append(("platform-events.json", None))
        batches, nodes = build_result_tables(report, binding, events)
        for filename, signature in witnesses:
            try:
                current = _result_signature(os.stat(filename, dir_fd=descriptor, follow_symlinks=False))
            except FileNotFoundError:
                current = None
            if current != signature:
                raise ValueError("Input ledger changed during export")
        current_directory = os.stat(directory, follow_symlinks=False)
        if (current_directory.st_dev, current_directory.st_ino) != (source_identity.st_dev, source_identity.st_ino):
            raise ValueError("Input ledger directory changed during export")
    finally:
        os.close(descriptor)
    with _parent(output) as (parent, directory_name):
        os.mkdir(directory_name, mode=0o700, dir_fd=parent)
        descriptor = os.open(directory_name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        directory_identity = os.fstat(descriptor)
        os.fsync(parent)
        try:
            for name, fields, rows in (("batch_results.csv", _BATCH_FIELDS, batches), ("node_results.csv", _NODE_FIELDS, nodes)):
                partial = name + ".partial"
                fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=descriptor)
                with os.fdopen(fd, "w", encoding="utf-8", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=fields)
                    writer.writeheader()
                    for row in rows:
                        safe = {k: "—" if v is None else ("'" + v if type(v) is str and v.lstrip().startswith(("=", "+", "-", "@")) else v)
                                for k, v in row.items()}
                        writer.writerow(safe)
                    stream.flush()
                    os.fsync(stream.fileno())
                    written = os.fstat(stream.fileno())
                current = os.stat(partial, dir_fd=descriptor, follow_symlinks=False)
                fields_to_check = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_ctime_ns")
                if current.st_nlink != 1 or any(getattr(current, key) != getattr(written, key) for key in fields_to_check):
                    raise OSError("CSV partial ownership changed before publication")
                os.link(partial, name, src_dir_fd=descriptor, dst_dir_fd=descriptor, follow_symlinks=False)
                published = os.stat(name, dir_fd=descriptor, follow_symlinks=False)
                if (published.st_dev, published.st_ino) != (written.st_dev, written.st_ino):
                    raise OSError("CSV publication differs from the completed writer")
                os.unlink(partial, dir_fd=descriptor)
                os.fsync(descriptor)
            current_directory = os.stat(directory_name, dir_fd=parent, follow_symlinks=False)
            if (current_directory.st_dev, current_directory.st_ino) != (directory_identity.st_dev, directory_identity.st_ino):
                raise OSError("CSV output directory ownership changed")
        finally:
            os.close(descriptor)
    return {"batch_rows": len(batches), "node_rows": len(nodes),
            "files": [str(output / name) for name in ("batch_results.csv", "node_results.csv")]}


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Export bound CSV results or anonymous historical summaries without platform access")
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--query-manifest", type=Path,
                        help="Original historical node manifest, not a manifest inferred from the current workload")
    parser.add_argument("--system-label")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--csv-output", type=Path, help="New directory for the two local measurement CSVs")
    args = parser.parse_args()
    if args.csv_output is not None:
        if any(value is not None for value in (args.query_manifest, args.system_label, args.output)):
            parser.error("--csv-output cannot be mixed with historical report arguments")
        if args.directory is None:
            parser.error("CSV mode requires --directory")
        summary = export_result_tables(args.directory, args.csv_output)
        print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
        return
    if any(value is None for value in (args.directory, args.query_manifest, args.system_label, args.output)):
        parser.error("Historical mode requires --directory, --query-manifest, --system-label and --output")
    report = anonymous_report(args.directory, read_json(args.query_manifest), args.system_label)
    report["evidence_fingerprints"]["query_manifest"] = digest(args.query_manifest)
    validate_anonymity(report)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, ensure_ascii=False, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
