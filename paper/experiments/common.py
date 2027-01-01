# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Small shared paper flow; not a benchmark runner or a platform plugin system."""
from __future__ import annotations

from datetime import date, datetime, timezone
from hashlib import sha256
from ipaddress import IPv4Address, IPv4Network
import json
from pathlib import Path
import re
import threading
import time
from urllib.parse import urlsplit

from ivmark.data.config import DataConfig
from ivmark.data import java, schema
from ivmark.workload.definition import load_workload
from ivmark.workload.validation import SUCCESSFUL_COMPARISONS, validate_node
from .journal import JournalError, atomic_write, read_json

VERSION = "paper-experiment-v1"


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                             ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def name(value):
    if type(value) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", value):
        raise ValueError("Expected a short, unqualified experiment identifier")
    return value


def address(value):
    if type(value) is not str or any(c.isspace() for c in value):
        raise ValueError("Invalid public endpoint")
    url = urlsplit(value)
    if (url.scheme != "https" or not url.hostname or url.username is not None or url.password is not None
            or url.query or url.fragment):
        raise ValueError("Endpoint must be HTTPS without credentials/query/fragment")
    return value.rstrip("/")


def checked_odps_target(target):
    if type(target) is not dict or set(target) != {'endpoint', 'project', 'schema'}:
        raise ValueError('ODPS requires explicit project, schema (or null), and endpoint')
    name(target['project'])
    if target['schema'] is not None:
        name(target['schema'])
    endpoint = target['endpoint']
    if type(endpoint) is str and endpoint.startswith('http://'):
        url = urlsplit(endpoint)
        if (any(c.isspace() or ord(c) < 32 for c in endpoint) or url.username is not None
                or url.password is not None or url.query or url.fragment or '\\' in endpoint):
            raise ValueError('Internal ODPS HTTP endpoint cannot contain credentials, query or fragment')
        try:
            host = IPv4Address(url.hostname)
            if url.port == 0 or url.netloc.endswith(':'):
                raise ValueError('invalid port')
        except (ValueError, TypeError):
            raise ValueError('Internal ODPS HTTP endpoint requires a literal IPv4 address') from None
        if not any(host in IPv4Network(net) for net in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '100.64.0.0/10')):
            raise ValueError('ODPS HTTP is limited to private or shared internal address space')
    else:
        address(endpoint)
    return target


def checked_controls(value):
    if type(value) is not dict or set(value) != {"clock", "expected_warehouses"}:
        raise ValueError("Controls require clock and expected_warehouses")
    fields = {"report_as_of", "observed_start", "observed_end", "top_k", "stock_max_age_days"}
    clock = value["clock"]
    if type(clock) is not dict or set(clock) != fields:
        raise ValueError("Incomplete clock controls")
    for key in ("report_as_of", "observed_start", "observed_end"):
        if type(clock[key]) is not str or date.fromisoformat(clock[key]).isoformat() != clock[key]:
            raise ValueError("Noncanonical control date")
    if not clock["observed_start"] <= clock["report_as_of"] <= clock["observed_end"]:
        raise ValueError("Require observed_start <= report_as_of <= observed_end")
    for key, minimum in (("top_k", 1), ("stock_max_age_days", 0)):
        if type(clock[key]) is not int or not minimum <= clock[key] < 2**63:
            raise ValueError("Invalid control integer")
    warehouses = value["expected_warehouses"]
    if (type(warehouses) is not list or not warehouses or len(warehouses) > 10000
            or any(type(k) is not int or not 0 < k < 2**63 for k in warehouses)
            or len(set(warehouses)) != len(warehouses)):
        raise ValueError("Expected warehouses must be unique positive identities")
    return json.loads(json.dumps(value))


def _workload_selection(config, nodes):
    selected = config.get("selected", list(nodes))
    if (type(selected) is not list or not selected or any(type(n) is not str or n not in nodes for n in selected)
            or len(set(selected)) != len(selected)):
        raise ValueError("Invalid explicit workload selection")
    closure = set(selected)
    while added := {p for n in closure for p in nodes[n]["depends_on"]} - closure:
        closure.update(added)
    return selected, closure


def systemx_hybrid_modes(config, workload):
    options = config["options"]
    if "hybrid_plan" not in options:
        return None
    plan = options["hybrid_plan"]
    fields = {"FULL": "refresh_mode_full_nodes", "INCREMENTAL": "refresh_mode_incremental_nodes"}
    if type(plan) is not dict or set(plan) != set(fields.values()):
        raise ValueError("SystemX hybrid_plan requires explicit FULL and INCREMENTAL node lists")
    nodes = {n["name"]: n for n in workload["nodes"]}
    _, closure = _workload_selection(config, nodes)
    assigned = {}
    for mode, key in fields.items():
        names = plan[key]
        if type(names) is not list:
            raise ValueError("SystemX hybrid refresh modes must be lists of selected node names")
        for n in names:
            if type(n) is not str or n not in closure or n in assigned:
                raise ValueError("SystemX hybrid node is unselected, unknown, or assigned more than once")
            if nodes[n]["static"] and mode != "INCREMENTAL":
                raise ValueError("SystemX static nodes are shared; they cannot be assigned FULL")
            assigned[n] = mode
    # The saved DWD plans list static DWD nodes on the incremental side. They
    # remain shared B0 tables, not candidate refreshes or timing samples.
    dynamic = {n for n in closure if not nodes[n]["static"]}
    modes = {n: mode for n, mode in assigned.items() if n in dynamic}
    if modes.keys() != dynamic:
        raise ValueError("SystemX hybrid_plan is missing dynamic nodes: " + ", ".join(sorted(dynamic - modes.keys())))
    return modes


def checked_config(raw):
    required = {"version", "platform", "data", "target", "namespace", "batches", "controls", "limits"}
    if type(raw) is not dict or not required <= raw.keys() or set(raw) - required - {"selected", "options"}:
        raise ValueError("Unknown/missing experiment fields; secrets belong to external connection configuration")
    if raw["version"] != VERSION:
        raise ValueError("Unsupported experiment version; old ledgers cannot attach")
    platform = raw["platform"]
    if platform not in {"odps", "systemy", "systemx", "flink"}:
        raise ValueError("Unknown experiment platform")
    data = DataConfig.from_dict(raw["data"])
    name(raw["namespace"])
    batches = raw["batches"]
    if type(batches) is not int or not 0 <= batches <= 128:
        raise ValueError("Batches must be 0..128")
    if type(raw["controls"]) is not list or len(raw["controls"]) != batches + 1:
        raise ValueError("One explicit control input is required for each source state")
    controls = [checked_controls(c) for c in raw["controls"]]
    target = raw["target"]
    fields = {
        "odps": {"endpoint", "project", "schema"},
        "systemy": {"host", "http_path", "catalog", "schema"},
        "systemx": {"account", "user", "role", "warehouse", "database", "schema"},
        "flink": {"region", "workspace", "namespace", "sql_file_id", "catalog", "database"},
    }[platform]
    if type(target) is not dict or set(target) != fields:
        raise ValueError("Target must contain public platform coordinates only")
    if platform == 'odps':
        checked_odps_target(target)
    else:
        for key in fields & {"endpoint", "host"}:
            address(target[key])
        for key in fields - {"endpoint", "host", "http_path", "account", "region", "workspace", "namespace", "sql_file_id"}:
            name(target[key])
    if platform == "systemy" and not re.fullmatch(r"/sql/1\.0/warehouses/[A-Za-z0-9_-]+", target["http_path"]):
        raise ValueError("Expected an explicit SQL warehouse http_path")
    if platform == "systemx" and (type(target["account"]) is not str or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", target["account"])):
        raise ValueError("Expected a SystemX account identifier, not a URL")
    if platform == "flink" and any(type(target[k]) is not str or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", target[k])
                                    for k in ("region", "workspace", "namespace", "sql_file_id")):
        raise ValueError("Expected explicit Flink workspace, namespace and SQL session coordinates")
    limits = raw["limits"]
    if type(limits) is not dict or set(limits) != {"timeout_seconds", "deadline_utc", "row_limit"}:
        raise ValueError("Explicit per-operation timeout, whole-run deadline and result bound required")
    for key in ("timeout_seconds", "row_limit"):
        if type(limits[key]) is not int or not 1 <= limits[key] <= (86400 if key == "timeout_seconds" else 100000):
            raise ValueError("Invalid operation/result bound")
    deadline = datetime.fromisoformat(limits["deadline_utc"].replace("Z", "+00:00"))
    if deadline.tzinfo is None or deadline.utcoffset().total_seconds() != 0:
        raise ValueError("Whole-run deadline must be timezone-aware UTC")
    options = raw.get("options", {})
    allowed = {"odps": {"resource", "shards", "hints", "quota", "buckets", "source_checks"},
               "systemy": {"volume", "generation_job_id", "generator_jar", "shards", "source_checks", "adopt_wire",
                              "ivm_skip_failed", "inc_refresh_policy"},
               "systemx": {"stage", "source_checks", "hybrid_plan"},
               "flink": {"bucket", "oss_endpoint", "prefix", "checkpoint_interval_ms",
                         "generator_function", "generator_jar", "shards"}}[platform]
    if type(options) is not dict or set(options) - allowed:
        raise ValueError("Unknown platform options")
    if platform == "odps":
        resource = options.get("resource", "")
        if not resource.endswith(".jar"):
            raise ValueError("ODPS requires an explicitly named existing JAR resource")
        name(resource[:-4])
        shards = options.get("shards", 1)
        if type(shards) is not int or not 1 <= shards <= 128 or data.example and shards != 1:
            raise ValueError("Invalid generation sharding")
        from .odps import hints
        hints(options.get("hints", {}))
        if "quota" in options and (type(options["quota"]) is not str or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,127}", options["quota"])):
            raise ValueError("Invalid ODPS Quota name")
        buckets = options.get('buckets', 128 if data.scale >= 1000 else 1)
        if type(buckets) is not int or not 1 <= buckets <= 1024:
            raise ValueError('Invalid ODPS source bucket count')
        if data.scale == 1000 and not data.example and ('quota' not in options or shards == 1):
            raise ValueError('A full ODPS SF1000 run requires an explicit Quota and sharding')
    elif platform == "systemy":
        expected = "/Volumes/" + target["catalog"] + "/" + target["schema"] + "/"
        volume = options.get("volume", "")
        if (type(volume) is not str or not volume.startswith(expected) or len(volume.split("/")) != 5
                or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", volume.split("/")[-1])):
            raise ValueError("An existing explicit volume in the target namespace is required")
        if type(options.get("source_checks", True)) is not bool:
            raise ValueError("SystemY source_checks must be a boolean")
        if (type(options.get('ivm_skip_failed', False)) is not bool
                or options.get('ivm_skip_failed') and (not options.get('source_checks', True) or data.example)):
            raise ValueError('ivm_skip_failed requires checked, unsampled SystemY inputs')
        if options.get('inc_refresh_policy', 'INCREMENTAL STRICT') not in {'INCREMENTAL STRICT', 'INCREMENTAL', 'AUTO'}:
            raise ValueError('SystemY inc_refresh_policy must be INCREMENTAL STRICT, INCREMENTAL, or AUTO')
        if {'generation_job_id', 'generator_jar', 'shards'} & options.keys():
            job = options.get('generation_job_id')
            jar_path = options.get('generator_jar')
            if type(job) is not int or not 0 < job < 2**63:
                raise ValueError('SystemY native generation requires a Jobs ID')
            if (type(jar_path) is not str or not jar_path.startswith(volume + '/')
                    or not re.fullmatch(r'(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_][A-Za-z0-9_.-]*\.jar',
                                        jar_path[len(volume) + 1:])):
                raise ValueError('SystemY generator JAR must be in the configured Volume')
        if 'adopt_wire' in options and (type(options['adopt_wire']) is not str or not options['adopt_wire']
                                        or 'generation_job_id' not in options):
            raise ValueError('adopt_wire requires native generation and the directory of an earlier ledger')
    elif platform == "systemx":
        name(options.get("stage"))
        if type(options.get("source_checks", True)) is not bool:
            raise ValueError("SystemX source_checks must be a boolean")
        if "hybrid_plan" in options:
            systemx_hybrid_modes(raw, load_workload())
    else:
        if type(options.get("bucket")) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", options["bucket"]):
            raise ValueError("Invalid Flink OSS bucket")
        address(options.get("oss_endpoint"))
        if type(options.get("prefix")) is not str or not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", options["prefix"]):
            raise ValueError("Flink requires an isolated relative OSS prefix")
        interval = options.get("checkpoint_interval_ms", 60000)
        if type(interval) is not int or not 1000 <= interval <= 600000:
            raise ValueError("Invalid Flink checkpoint interval")
        if {'generator_function', 'generator_jar', 'shards'} & options.keys():
            name(options.get('generator_function'))
            if 'generator_jar' in options:
                from .flink import _options
                _options(options, target['region'])
    native = ((platform == 'systemy' and 'generation_job_id' in options)
              or (platform == 'flink' and 'generator_function' in options))
    if native:
        shards = options.get('shards', 1 if data.example else 128)
        if type(shards) is not int or not 1 <= shards <= 128 or data.example and shards != 1:
            raise ValueError('Invalid native generation sharding')
        options = dict(options, shards=shards)
    result = json.loads(json.dumps(raw, allow_nan=False))
    result["data"] = data.to_dict()
    result["controls"] = controls
    result["options"] = json.loads(json.dumps(options))
    return result, data


def prepare_run(raw, jar, input_directory=None):
    """Build this run's binding and input inventory without connecting."""
    config, data = checked_config(raw)
    platform = config['platform']
    options = config['options']
    native = (platform == 'odps'
              or platform == 'systemy' and 'generation_job_id' in options
              or platform == 'flink' and 'generator_function' in options)
    if (input_directory is None and not native
            and (platform in ('systemx', 'flink') or platform == 'systemy' and data.scale == 1000)):
        raise ValueError('Provide --input or configure a native generation route for this platform')
    workload = load_workload()
    nodes = {n["name"]: n for n in workload["nodes"]}
    required = list(nodes)
    selected, closure = _workload_selection(config, nodes)
    artifact = java.artifact_fingerprint(data, jar)
    metadata = [java.metadata(data, jar, batch_id=b) for b in range(config["batches"] + 1)]
    if java.artifact_fingerprint(data, jar) != artifact:
        raise ValueError("JAR changed during plan preparation")
    host_files = ('common.py', 'journal.py', 'source_checks.py', 'inputs.py', platform + '.py', 'run.py', 'check.py')
    if native and input_directory is None:
        if platform == 'flink':
            host_files += ('build_flink_generator.py', 'FlinkGeneratorV6.java')
        elif platform == 'systemy':
            host_files += ('systemy_worker.py',)
    host = {p: sha256(Path(__file__).with_name(p).read_bytes()).hexdigest() for p in host_files}
    plan = {"version": "paper-fresh-plan-v1", "config": config, "artifact": artifact,
            "metadata": metadata, "workload_sha256": workload["workload_sha256"],
            "required": required, "selected": [n for wave in workload["waves"] for n in wave if n in closure],
            "requested": selected, "host_sha256": host, "resume": "FORBIDDEN",
            "input_mode": 'DAT_EXPORT' if input_directory is not None else 'CLUSTER_JAR' if native else 'HOST_JAR'}
    source_files = None
    if input_directory is not None:
        from .inputs import FrozenInput
        source_files = FrozenInput(input_directory, plan)
        plan['input_sha256'] = source_files.sha256
    plan["plan_sha256"] = digest(plan)
    return plan, source_files


# The three resume implementation files immediately before adding the legacy B0 path.
# All other host, workload, artifact and export bindings must still match byte-for-byte.
_PRE_B0_RESUME_HOST = {
    'common.py': '3cdba684037f1187f002e1a40d090a1fd84513bcf829c35e4cf15ef8c7fe9e2e',
    'systemy.py': '5b443a1e5e12943593a9dfc175efbe72f6e90a0b5c70dce84b31417f93f500b4',
    'run.py': 'a3a9c9187b9a745193b3849fb1950e9d5843d7dd9f2ac59d9b448feb9163f49b',
}


# Exact r4 binding, not a general exception to the fresh-plan contract.
_R4_PLAN = 'ad129e9f7d8e589f8b4537e32dc824987133d370072e781dad4ddf290b072a47'
_R4_HOST = {
    'common.py': '9968e7eb78aa3124235ca6d5a09998aa5ed87b480b4bcc63fb50011399ea30d4',
    'systemy.py': '1d5c49dc8a039b07985b05fca6803d5bfd2b097a82284eca2abe3fa51bf88c7c',
    'run.py': '85f90c5da5a51308719feba948fd5824c0dbe8f7488879aad5cfa0918f1b58ba',
}
B0_APPLY_EVIDENCE = 'systemy-b0-apply-resume.json'


class B0ResumeBlocked(JournalError):
    """Controlled, non-secret reason for refusing SystemY B0 adoption."""


def prepare_systemy_b0_resume(raw, jar, input_directory, original, *, partial_apply=False):
    config, _ = checked_config(raw)
    if config != original.get('config') or original.get('input_mode') != 'DAT_EXPORT':
        raise B0ResumeBlocked('B0 resume requires the exact original configuration and frozen DAT export')
    if (config['platform'] != 'systemy' or input_directory is None
            or set(config['options']) - {'volume', 'source_checks'}
            or not config['options'].get('source_checks', True)):
        raise B0ResumeBlocked('B0 resume is only for checked SystemY frozen DAT runs')
    stop = Stop(config['limits'])
    if time.time() >= stop.deadline:
        raise B0ResumeBlocked('B0 resume blocked: the original deadline has expired')
    current, source_files = prepare_run(raw, jar, input_directory)
    current.pop('plan_sha256')
    prior = {key: value for key, value in original.items() if key != 'plan_sha256'}
    if partial_apply:
        if original.get('plan_sha256') != _R4_PLAN or 'systemy_b0_stage_reuse' not in prior:
            raise B0ResumeBlocked('Partial apply recovery is only for the pinned r4 binding')
        matches = prior == dict(current, host_sha256={**current['host_sha256'], **_R4_HOST},
                                systemy_b0_stage_reuse=prior['systemy_b0_stage_reuse'])
    else:
        legacy = dict(current, host_sha256={**current['host_sha256'], **_PRE_B0_RESUME_HOST})
        matches = prior in (current, legacy)
    if digest(prior) != original.get('plan_sha256') or not matches:
        raise B0ResumeBlocked('B0 resume blocked: original runner, workload, artifact or input binding does not match')
    stop.check()
    return source_files


class Stop:
    """Local submission admission and deadline protection, not a distributed lease."""
    def __init__(self, limits):
        self.event = threading.Event()
        self.lock = threading.RLock()
        self.deadline = datetime.fromisoformat(limits["deadline_utc"].replace("Z", "+00:00")).timestamp()
        self.timeout = limits["timeout_seconds"]
        self.reason = None

    def check(self):
        if not self.event.is_set() and time.time() >= self.deadline:
            self.reason = 'DEADLINE'
            self.event.set()
        if self.event.is_set():
            raise JournalError("STOPPED: no further submission; retain original instance receipts")

    def request(self):
        self.reason = 'STOP_REQUESTED'
        self.stop()

    def admit(self, operation):
        with self.lock:
            self.check()
            return operation()

    def stop(self):
        self.event.set()


class PublicationUnverified(ValueError):
    pass


def bind_node_event(platform, node, batch, event, side=None):
    identity = event.get("instance_id", event.get("statement_id"))
    matching = [item for item in platform.events
                if item.get("instance_id", item.get("statement_id")) == identity]
    if not isinstance(identity, str) or not identity or len(matching) != 1:
        raise PublicationUnverified("Node publication has no unique original submission")
    binding = digest({"sources": platform.versions, "controls": platform.control_versions})
    matching[0].update(publication_node=node["name"], publication_batch=batch,
                       publication_binding=binding, publication_plan=platform.plan["plan_sha256"])
    if side is not None:
        matching[0].update(side=side, purpose='shared_static' if node['static'] else 'maintenance')
    atomic_write(platform.directory / "platform-events.json", {"events": platform.events})
    return identity


def publication_evidence(platform, node, batch, submissions):
    return {"node": node["name"], "batch": batch, "plan_sha256": platform.plan["plan_sha256"],
            "input_binding": digest({"sources": platform.versions, "controls": platform.control_versions}),
            "submissions": submissions}


def require_publication(platform, plan, node, batch, outcome):
    mode = outcome.get("actual_mode", "UNKNOWN")
    if mode in {"FAILED", "CANCELLED", "ERROR"} or (not node["static"] and mode not in {"INCREMENTAL", "FULL", "FALLBACK_FULL", "INITIAL_FULL", "NO_DATA", "NO_OP"}):
        raise PublicationUnverified("Unverified maintenance terminal mode: " + str(mode))
    proof = outcome.get("publication")
    binding = digest({"sources": platform.versions, "controls": platform.control_versions})
    if (type(proof) is not dict or proof.get("node") != node["name"] or type(proof.get("batch")) is not int or proof.get("batch") != batch
            or proof.get("plan_sha256") != plan["plan_sha256"] or proof.get("input_binding") != binding):
        raise PublicationUnverified("Node publication does not bind this batch and its inputs")
    submissions = proof.get("submissions")
    sides = {"full"} if node["static"] else {"full", "inc"}
    if node['static'] and batch and not getattr(platform, 'verify_query_results', True):
        sides = set()
    if (type(submissions) is not dict or set(submissions) != sides
            or any(not isinstance(identity, str) or not identity for identity in submissions.values())
            or len(set(submissions.values())) != len(sides)):
        raise PublicationUnverified("Missing or duplicate strategy submission evidence")
    for identity in submissions.values():
        matching = [event for event in platform.events
                    if event.get("instance_id", event.get("statement_id")) == identity]
        if (not isinstance(identity, str) or not identity or len(matching) != 1
                or matching[0].get("publication_node") != node["name"]
                or matching[0].get("publication_batch") != batch
                or matching[0].get("publication_binding") != binding
                or matching[0].get("publication_plan") != plan["plan_sha256"]):
            raise PublicationUnverified("Original submission does not belong to this node/batch")


def _by_dag(items, after, work, blocked, halt):
    """Run `work` on each item once every item of `after(item)` succeeded; independent items run at once."""
    from concurrent.futures import ThreadPoolExecutor
    state, condition = {}, threading.Condition()

    def run(item):
        try:
            with condition:
                while not all(i in state for i in after(item)):
                    condition.wait()
                unusable = any(not state[i] for i in after(item))
            if unusable:
                blocked(item)
                ok = False
            else:
                ok = work(item) is not False
        except BaseException:
            halt()
            ok = False
            with condition:
                state[item] = False
                condition.notify_all()
            raise
        with condition:
            state[item] = ok
            condition.notify_all()

    with ThreadPoolExecutor(max_workers=max(1, len(items))) as pool:
        futures = [pool.submit(run, item) for item in items]
        failure = None
        for future in futures:
            try:
                future.result()
            except BaseException as error:
                failure = failure or error
    if failure is not None:
        raise failure


def _unpublished(error, outcome):
    if isinstance(error, (PublicationUnverified, NotImplementedError)):
        failure = getattr(error, "maintenance_failure", None)
        details = {"maintenance_failure": failure} if failure is not None else {}
        if isinstance(error, PublicationUnverified):
            return {"status": "UNVERIFIED", "error": str(error), "actual_mode": outcome.get("actual_mode", "UNKNOWN"),
                    **details}
        return {"status": "UNSUPPORTED", "actual_mode": "UNKNOWN", **details}
    outcome = {"status": "FAILED", "error_type": type(error).__name__, "actual_mode": "UNKNOWN", "error": str(error)[:300]}
    if isinstance(code := getattr(error, 'code', None), str):
        outcome['error_code'] = code
    if isinstance(statement := getattr(error, 'statement_id', None), str):
        outcome['statement_id'] = statement
    return outcome


def maintain_at_once(platform, plan, nodes, batch, outcomes):
    """Full and incremental outputs are separate groups: an output is submitted as soon as the upstream
    outputs of its group are published, and results are compared after every output of the batch exists."""
    selected = [nodes[n] for n in plan["selected"]]
    outputs = {(node["name"], side): node for node in selected for side in platform.sides(node)}
    lock, parts, published = threading.Lock(), {}, set()

    def upstream(item):
        _, side = item
        return [(d, "full" if nodes[d]["static"] else side) for d in outputs[item]["depends_on"]]

    def create(item):
        name, side = item
        try:
            part = platform.submit_side(outputs[item], side, batch)
        except JournalError:
            raise
        except Exception as error:
            outcomes[name] = _unpublished(error, {})
            return False
        with lock:
            parts.setdefault(name, {})[side] = part
            if len(parts[name]) < len(platform.sides(outputs[item])):
                return True
        outcome = {}
        try:
            outcome = platform.settle(outputs[item], batch, parts[name])
            require_publication(platform, plan, outputs[item], batch, outcome)
        except JournalError:
            raise
        except Exception as error:
            outcomes[name] = _unpublished(error, outcome)
            return False
        outcomes[name] = outcome
        published.add(name)
        return True

    def blocked(item):
        if outcomes[item[0]]["status"] == "NOT_SELECTED":
            outcomes[item[0]] = {"status": "BLOCKED_UPSTREAM"}

    _by_dag(list(outputs), upstream, create, blocked, platform.stop.stop)

    def compare(name):
        node = nodes[name]
        if name not in published:
            return
        try:
            if node.get("helper"):
                outcomes[name] = {"status": "CLOCK_HELPER", "comparison_status": "CLOCK_HELPER", "helper": True}
            elif node["static"]:
                outcomes[name].update(status="SHARED_STATIC", comparison_status="SHARED_STATIC")
            else:
                outcomes[name].update(platform.compare(node))
                outcomes[name]["status"] = ("READABLE" if outcomes[name].get("comparison_status") in SUCCESSFUL_COMPARISONS
                                           else "UNVERIFIED")
        except JournalError:
            raise
        except Exception as error:
            outcomes[name] = _unpublished(error, outcomes[name])

    _by_dag([node["name"] for node in selected], lambda name: [], compare, lambda name: None, platform.stop.stop)


def maintain_strict_ivm(platform, plan, nodes, batch, outcomes, quarantined):
    """Release neither side of a descendant until the upstream pair compares successfully."""
    selected = plan['selected']

    def blocked(name):
        outcomes[name] = {'status': 'BLOCKED_UPSTREAM'}

    def maintain(name):
        if name in quarantined:
            outcomes[name] = {'status': 'NOT_RUN_PRIOR_FAILURE'}
            return False
        node = nodes[name]
        outcome = {}
        try:
            # Attempt strict first: a proved SQL rejection need not refresh the full counterpart.
            parts = {side: platform.submit_side(node, side, batch) for side in reversed(platform.sides(node))}
            outcome = platform.settle(node, batch, parts)
            require_publication(platform, plan, node, batch, outcome)
            if node.get('helper'):
                outcome = {'status': 'CLOCK_HELPER', 'comparison_status': 'CLOCK_HELPER', 'helper': True}
            elif node['static']:
                outcome.update(status='SHARED_STATIC', comparison_status='SHARED_STATIC')
            else:
                outcome.update(platform.compare(node))
                verdict = outcome.get('comparison_status')
                outcome['status'] = 'READABLE' if verdict in SUCCESSFUL_COMPARISONS else 'UNVERIFIED'
                if verdict not in SUCCESSFUL_COMPARISONS:
                    outcomes[name] = outcome
                    if verdict not in {'BAG_DIFFERENT', 'SCHEMA_MISMATCH'}:
                        raise PublicationUnverified('No definitive comparison verdict for ' + name)
                    return False
        except JournalError:
            raise
        except Exception as error:
            if platform.isolated_ivm_rejection(error):
                outcomes[name] = {**outcome, **_unpublished(error, outcome), 'status': 'UNSUPPORTED'}
                return False
            if outcomes[name]['status'] == 'NOT_SELECTED':
                outcomes[name] = {**outcome, **_unpublished(error, outcome)}
            raise
        outcomes[name] = outcome
        return True

    _by_dag(selected, lambda name: nodes[name]['depends_on'], maintain, blocked, platform.stop.stop)
    quarantined.update(n for n in selected if outcomes[n]['status'] in {'FAILED', 'UNVERIFIED', 'UNSUPPORTED'})


def exercise(platform, plan, report_path, source_files=None, *, resumed_b0=False, resumed_b0_apply=False,
             b1_checkpoint=None, b1_maintenance=None):
    """One explicit source/control schedule and one authoritative batch DAG."""
    cfg = plan["config"]
    workload = load_workload()
    nodes = {n["name"]: n for n in workload["nodes"]}
    report = {"version": "paper-measurement-v1", "plan_sha256": plan["plan_sha256"],
              "required": plan["required"], "selected": plan["selected"], "batches": [],
              "status": "RUNNING", "cloud_validation": "NOT_CERTIFIED_BY_UNIT_TESTS",
              "cost": None, "cost_coverage": "UNOBSERVED", "storage_bytes": None,
              "storage_coverage": "UNOBSERVED", "stop_guarantee": "HOST_COORDINATOR_AND_ORIGINAL_ID_CANCELLATION_NOT_CLOUD_INDEPENDENT",
              "remote_writer_contract": platform.writer_contract,
              "source_checks": getattr(platform, "checks", True)}
    verify_query_results = getattr(platform, 'verify_query_results', True)
    if not verify_query_results:
        report['result_verification'] = 'NOT_RUN'
    resumed = resumed_b0 or resumed_b0_apply
    source_copy = plan.get('systemy_b0_source_copy')
    systemx_clone = plan.get('systemx_b0_clone')
    if source_copy:
        report['b0_source_copy_from'] = source_copy['original_plan_sha256']
    if systemx_clone:
        report['b0_source_clone_from'] = systemx_clone['original_plan_sha256']
    strict_ivm = (b1_checkpoint is not None and verify_query_results) or cfg.get('options', {}).get('ivm_skip_failed', False)
    quarantined = set()
    first_batch = 0
    if b1_checkpoint is not None:
        original, excluded, evidence_path = b1_checkpoint
        report = {**original, 'batches': list(original['batches']), 'status': 'RUNNING',
                  'continued_from': evidence_path}
        report.pop('error_type', None)  # The stopped report (including this error) is kept in the checkpoint proof.
        quarantined.update(excluded)
        first_batch = 1
    elif resumed:
        report['resumed_from'] = B0_APPLY_EVIDENCE if resumed_b0_apply else 'systemy-b0-resume.json'
    else:
        atomic_write(report_path, report)
    if b1_maintenance is not None:
        first_batch = b1_maintenance['batch_id']
        if (b1_checkpoint is None or verify_query_results or hasattr(platform, 'submit_side')
                or first_batch not in range(1, cfg['batches'] + 1)
                or [b['batch_id'] for b in report['batches']] != list(range(first_batch))):
            raise ValueError('Maintenance continuation requires an execution-only incremental checkpoint')
        report.pop('stop_reason', None)
    report_open = not (resumed or b1_checkpoint is not None)
    try:
        platform.begin(plan)
        if b1_checkpoint is not None:
            quarantined.update(excluded)
        postload_evidence = getattr(platform, 'b0_postload_evidence', None) if resumed_b0_apply else None
        if postload_evidence:
            report['resumed_from'] = postload_evidence
        report_open = True
        for batch in range(first_batch, cfg["batches"] + 1):
            resume_maintenance = b1_maintenance is not None and batch == first_batch
            if resume_maintenance:
                current = {**b1_maintenance, 'queries': dict(b1_maintenance['queries'])}
                outcomes = current['queries']
            else:
                outcomes = {n: {"status": "NOT_SELECTED"} for n in plan["required"]}
                current = {"batch_id": batch, "source_and_controls_seconds": None, 'input_phase_seconds': {},
                           "queries": outcomes, "published": False, "whole_workload_published": False}
            report["batches"].append(current)
            atomic_write(report_path, report)
            platform.check_owner()
            phase = time.monotonic()
            started = phase
            recovered = resumed_b0_apply and batch == 0
            reused_prepared = getattr(platform, 'fresh_b1_reused_count', 0) if b1_checkpoint and batch == 1 else 0
            if reused_prepared:
                current['reused_prepared_count'] = reused_prepared
            already_applied = frozenset(platform.applied) if recovered else frozenset()
            if recovered:
                current['input_phase_seconds'].update(platform.b0_apply_original_phases)
                current['recovered_source_count'] = len(already_applied)
                if postload_evidence:
                    if already_applied != set(workload['input_tables']):
                        raise B0ResumeBlocked('Postload continuation requires all B0 source writes to be attested')
                    current['remaining_apply_seconds'] = platform.b0_postload_original_apply_seconds

            def tablewise(operation, skip=frozenset()):
                for table in workload['input_tables']:
                    if table not in skip:
                        operation(table, batch)
            copy_baseline = batch == 0 and source_copy is not None
            clone_baseline = batch == 0 and systemx_clone is not None
            if copy_baseline:
                phases = [('copy', platform.copy_b0_sources)]
            elif clone_baseline:
                phases = [('clone', platform.clone_b0_sources)]
            else:
                phases = [('prepare', lambda: tablewise(platform.prepare_source)),
                          ('preflight', lambda: platform.preflight_sources(batch)),
                          ('apply', lambda: tablewise(platform.apply_source, already_applied)),
                          ('verify', lambda: platform.verify_sources(batch))]
            phases.append(('controls', lambda: platform.controls(cfg['controls'][batch], batch)))
            for stage, operation in ([] if resume_maintenance else phases):
                if recovered and (stage in {'prepare', 'preflight'} or postload_evidence and stage == 'apply'):
                    continue
                operation()
                ended = time.monotonic()
                if recovered and stage == 'apply':
                    current['input_phase_seconds'][stage] = None  # No comparable whole-phase measurement.
                    current['remaining_apply_seconds'] = ended - started
                elif stage == 'prepare' and (resumed_b0 and batch == 0 or reused_prepared):
                    current['input_phase_seconds'][stage] = None  # Original prepare elapsed was never committed.
                    current['resumed_prepare_seconds'] = ended - started
                else:
                    current['input_phase_seconds'][stage] = ended - started
                atomic_write(report_path, report)
                started = time.monotonic()
            platform.assert_inputs_unchanged()
            if not (resume_maintenance or resumed and batch == 0 or reused_prepared):
                current["source_and_controls_seconds"] = time.monotonic() - phase
            if copy_baseline:
                current['measurements'] = {'input_rows': sum(p['count'] for p in source_copy['sources'].values()),
                                           'input_mode': 'SYSTEMY_B0_SOURCE_COPY', 'dat_upload_bytes': 0,
                                           'input_committed': True}
            elif clone_baseline:
                current['measurements'] = {'input_rows': sum(p['count'] for p in systemx_clone['sources'].values()),
                                           'input_mode': 'SYSTEMX_B0_SOURCE_CLONE', 'dat_upload_bytes': 0,
                                           'input_committed': True}
            elif source_files is not None:
                current['measurements'] = {**source_files.batch_totals(batch), 'input_committed': True}
            elif cfg.get('platform') in ('odps', 'systemy') and getattr(platform, 'prepared', None):
                current['measurements'] = {'input_rows': sum(r['count'] for r in platform.prepared.values()),
                                           'input_committed': True}
            atomic_write(report_path, report)
            grouped = hasattr(platform, "submit_side")
            if grouped:
                if strict_ivm:
                    maintain_strict_ivm(platform, plan, nodes, batch, outcomes, quarantined)
                else:
                    maintain_at_once(platform, plan, nodes, batch, outcomes)
            for n in [] if grouped else plan["selected"]:
                if resume_maintenance and outcomes[n]['status'] in {'EXECUTED', 'SHARED_STATIC'}:
                    continue
                node = nodes[n]
                dependencies = [outcomes[p]["status"] for p in node["depends_on"]]
                if any(s not in {"READABLE", "EXECUTED", "SHARED_STATIC", "CLOCK_HELPER"} for s in dependencies):
                    outcomes[n] = {"status": "BLOCKED_UPSTREAM"}
                elif n in quarantined:
                    outcomes[n] = {"status": "NOT_RUN_PRIOR_FAILURE"}
                else:
                    outcome = {}
                    try:
                        platform.assert_inputs_unchanged()
                        outcome = platform.node(node, batch)
                        require_publication(platform, plan, node, batch, outcome)
                        if node.get("helper"):
                            outcome.update(status="CLOCK_HELPER", comparison_status="CLOCK_HELPER", helper=True)
                        elif node["static"]:
                            outcome.update(status="SHARED_STATIC", comparison_status="SHARED_STATIC")
                        elif not verify_query_results:
                            outcome.update(status="EXECUTED", comparison_status="NOT_RUN")
                        else:
                            comparison = platform.compare(node)
                            status = "READABLE" if comparison.get("comparison_status") in SUCCESSFUL_COMPARISONS else "UNVERIFIED"
                            outcome.update(comparison, status=status)
                        platform.assert_inputs_unchanged()
                        outcomes[n] = outcome
                    except (PublicationUnverified, NotImplementedError) as error:
                        outcomes[n] = _unpublished(error, outcome)
                    except JournalError:
                        # UNKNOWN/stop/receipt failures cannot be turned into unsupported coverage.
                        raise
                    except Exception as error:
                        outcomes[n] = {"status": "FAILED", "error_type": type(error).__name__, "actual_mode": "UNKNOWN",
                                      "error": str(error)[:300]}
                atomic_write(report_path, report)
            platform.assert_inputs_unchanged()
            current["published"] = verify_query_results and all(
                outcomes[n]["status"] in {"READABLE", "SHARED_STATIC", "CLOCK_HELPER"}
                and (outcomes[n]["status"] == "CLOCK_HELPER" or outcomes[n].get("comparison_status") in SUCCESSFUL_COMPARISONS)
                for n in plan["requested"])
            business_outcomes = {k: v for k, v in outcomes.items() if not nodes[k].get("helper")}
            current["coverage"] = {s: sum(v["status"] == s for v in business_outcomes.values())
                                   for s in {v["status"] for v in business_outcomes.values()}}
            current["whole_workload_published"] = all(outcomes[n]["status"] in {"READABLE", "SHARED_STATIC"}
                                                       for n in plan["required"])
            if not verify_query_results:
                current['execution_complete'] = all(outcomes[n]['status'] in {'EXECUTED', 'SHARED_STATIC'}
                                                    for n in plan['required'])
            measurements = current.setdefault('measurements', {})
            for side in ('full', 'inc'):
                elapsed = {n: row['measurement_seconds'][side] for n, row in outcomes.items()
                           if row['status'] in {'READABLE', 'EXECUTED'} and side in row.get('measurement_seconds', {})}
                jobs = [{'job_id': event.get('instance_id', event.get('statement_id')),
                         'queries': [event['publication_node']], 'purpose': 'maintenance',
                         'cpu_core_minutes': event.get('cpu_core_minutes'),
                         'memory_gb_minutes': event.get('memory_gb_minutes'),
                         **({'logview_url': event['logview_url']} if 'logview_url' in event else {})}
                        for event in platform.events if event.get('publication_batch') == batch
                        and event.get('side') == side and event.get('purpose') == 'maintenance']
                measured = {n for item in jobs for n in item['queries']}
                complete = (current['whole_workload_published'] or current.get('execution_complete')) and measured == {
                    n for n in plan['required'] if not nodes[n]['static']}
                measurements[side] = {'node_elapsed_seconds': elapsed, 'elapsed_complete': False,
                                      'jobs': jobs, 'jobs_complete': complete, 'objects_complete': False}
            atomic_write(report_path, report)
            invalid = {name for name, v in outcomes.items()
                       if (v['status'] in {'FAILED', 'UNVERIFIED'}
                           and not (cfg.get('platform') == 'systemy' and v.get('error_type') == 'IncrementalRejected'))
                       or v.get('comparison_status') in {'BAG_DIFFERENT', 'COMPARE_FAILED', 'SCHEMA_MISMATCH'}}
            # The strict paired DAG already rejects unknowns and quarantines only proved failures.
            if invalid and not strict_ivm:
                if not getattr(platform, 'continue_independent_nodes', False):
                    raise ValueError("Maintenance or comparison unverified: stop before the next source batch")
                quarantined.update(invalid)
        complete = all((b['published'] and b['whole_workload_published']) if verify_query_results
                       else b.get('execution_complete') for b in report['batches'])
        report['status'] = 'COMPLETE' if complete else 'PARTIAL_COVERAGE'
        platform.finish()
    except BaseException as error:
        report.update(status="STOPPED_OR_FAILED", error_type=type(error).__name__)
        if getattr(platform.stop, 'reason', None) is not None:
            report['stop_reason'] = platform.stop.reason
        platform.stop.stop()
        platform.cancel_originals()
        raise
    finally:
        if report_open:
            atomic_write(report_path, report)
    return report
