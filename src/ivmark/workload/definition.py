# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""The sole workload definition: checked topology plus immutable SQL resources."""
from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
from importlib.resources import files
import json
import re

from sqlglot import exp, parse
from sqlglot.optimizer.scope import traverse_scope

from ivmark.errors import ConfigError


def topological_waves(names, edges):
    """Deterministic Kahn levels; edges point from producer to consumers.

    Endpoints outside the requested set are ignored. Callers selecting a subgraph
    remain responsible for declaring omitted upstream inputs.
    """
    nodes = set(names)
    consumers = {name: [] for name in nodes}
    indegree = dict.fromkeys(nodes, 0)
    for producer, children in edges.items():
        if producer in nodes:
            for child in children:
                if child in nodes:
                    consumers[producer].append(child)
                    indegree[child] += 1
    waves = []
    ready = sorted(name for name in nodes if not indegree[name])
    remaining = len(nodes)
    while ready:
        waves.append(ready)
        remaining -= len(ready)
        following = []
        for producer in ready:
            for child in consumers[producer]:
                indegree[child] -= 1
                if not indegree[child]:
                    following.append(child)
        ready = sorted(following)
    if remaining:
        stuck = sorted(name for name in nodes if indegree[name])
        raise ConfigError("查询依赖图存在环: " + ", ".join(stuck))
    return waves

CONTROLS = {
    "pipeline_clock": {"report_as_of": "DATE", "observed_start": "DATE", "observed_end": "DATE",
                       "top_k": "BIGINT", "stock_max_age_days": "BIGINT"},
    "pipeline_expected_warehouses": {"warehouse_sk": "BIGINT"},
}
SEMANTICS = {"exact", "floating-statistics", "approximate", "wall-clock-dependent",
             "unordered-array-membership", "tie-permitted-top-k", "arbitrary-member",
             "tie-permitted-argmax"}


def workload_resource():
    return files("ivmark") / "_workloads"


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate topology key: " + key)
        result[key] = value
    return result


def relation_names(sql):
    """Resolve physical relations without mistaking CTE aliases for inputs."""
    statements = parse(sql, read="hive")
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise ValueError("A workload node must contain precisely one SELECT")
    relations = set()
    for scope in traverse_scope(statements[0]):
        for _, source in scope.selected_sources.values():
            if isinstance(source, exp.Table):
                if source.db or source.catalog:
                    raise ValueError("Workload SQL must use unqualified logical relations")
                relations.add(source.name)
    return sorted(relations)


def load_workload(root=None):
    """Return derived metadata; never create a manifest or alter source files."""
    root = workload_resource() if root is None else root
    raw = json.loads((root / "topo.json").read_text(encoding="utf-8"), object_pairs_hook=_unique)
    if set(raw) != {"nodes"} or not isinstance(raw["nodes"], dict) or not raw["nodes"]:
        raise ValueError("Topology requires a nonempty nodes object")
    declared = raw["nodes"]
    query_dir = root / "queries"
    sqls = {path.name[:-5]: path.read_text(encoding="utf-8") for path in query_dir.iterdir()
            if path.name.endswith(".osql") and path.is_file()}
    if set(sqls) != set(declared) or any(not path.name.endswith(".osql") for path in query_dir.iterdir()):
        raise ValueError("Topology and SQL inventory differ")
    if root == workload_resource() and len(sqls) != 74:
        raise ValueError("The formal workload must declare 74 nodes (72 views + 2 clock helpers)")
    registry = json.loads((files("ivmark") / "_schema" / "schema.json").read_text(encoding="utf-8"))
    sources = set(registry["tables"])
    edges = {name: [] for name in declared}
    ids, nodes = set(), []
    allowed = {"id", "depends_on", "static", "helper", "target_key", "result_semantics"}
    for name, spec in declared.items():
        if (not re.fullmatch(r"[a-z][a-z0-9_]*", name) or not isinstance(spec, dict)
                or set(spec) - allowed or not {"id", "depends_on"} <= spec.keys()):
            raise ValueError("Unknown or missing topology attributes: " + name)
        if not isinstance(spec["id"], str) or not spec["id"] or spec["id"] in ids:
            raise ValueError("Invalid or duplicate node ID: " + name)
        ids.add(spec["id"])
        keys = spec.get("target_key")
        if keys is not None and (not isinstance(keys, list) or not keys
                or any(not isinstance(key, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", key) for key in keys)
                or len(set(keys)) != len(keys)):
            raise ValueError("Invalid target key: " + name)
        dependencies = spec["depends_on"]
        if (not isinstance(dependencies, list) or any(not isinstance(parent, str) for parent in dependencies)
                or len(set(dependencies)) != len(dependencies)
                or not set(dependencies) <= declared.keys()):
            raise ValueError("Invalid dependency endpoints: " + name)
        reads = relation_names(sqls[name])
        if set(reads) - sources - CONTROLS.keys() - declared.keys():
            raise ValueError("Undeclared SQL input: " + name)
        if set(reads) & declared.keys() != set(dependencies):
            raise ValueError("Declared dependencies differ from SQL: " + name)
        semantics = spec.get("result_semantics", "exact")
        if semantics not in SEMANTICS or type(spec.get("static", False)) is not bool or type(spec.get("helper", False)) is not bool:
            raise ValueError("Invalid execution semantics: " + name)
        for parent in dependencies:
            edges[parent].append(name)
        nodes.append({**spec, "name": name, "layer": name.split("_", 1)[0].upper(),
                      "static": spec.get("static", False), "helper": spec.get("helper", False), "result_semantics": semantics,
                      "reads": reads, "input_reads": sorted(set(reads) & sources),
                      "control_reads": sorted(set(reads) & CONTROLS.keys()),
                      "sql_resource": "queries/" + name + ".osql",
                      "sha256": sha256(sqls[name].encode()).hexdigest()})
    for consumers in edges.values():
        consumers.sort()
    waves = topological_waves(declared, edges)
    for index, wave in enumerate(waves):
        for node in nodes:
            if node["name"] in wave:
                node["wave"] = index
    identity = {"topology": raw, "sql_sha256": {n["name"]: n["sha256"] for n in nodes},
                "validation_version": "node-semantics-v4", "controls": CONTROLS}
    fingerprint = sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"version": "unified-dag-v1", "nodes": nodes, "queries": sqls, "edges": edges,
            "waves": waves, "query_count": len(nodes), "input_tables": sorted(sources),
            "controls": deepcopy(CONTROLS), "workload_sha256": fingerprint,
            "topology_sha256": sha256((root / "topo.json").read_bytes()).hexdigest()}


def execution_contract():
    """Small derived view for the existing data-integrity validators."""
    workload = load_workload()
    nodes = workload["nodes"]
    return {"version": workload["version"], "controls": workload["controls"],
            "dwd": [n["name"].removeprefix("dwd_") for n in nodes if n["layer"] == "DWD"],
            "dws": [n for n in nodes if n["layer"] == "DWS"],
            "ads": [{**n, "local_numerical_oracle": True} if n["result_semantics"] == "approximate"
                    else n for n in nodes if n["layer"] == "ADS"]}
