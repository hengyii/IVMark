# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Shared P3 replacements for old plan/session/pool/pipeline products.

Original safety cases remain in test_ods_journal/test_ods_resource_state. These
exercise the replacement flow, not imaginary distributed locks.
"""
import ast
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import socket
import subprocess
import sys

import pytest

from paper.experiments import common, check, run
from paper.experiments.journal import JournalError, read_json

ROOT = Path(__file__).resolve().parents[3]


def config(platform="odps", seed=17, scale=1, example=12, batches=1):
    controls = {"clock": {"report_as_of": "2003-03-31", "observed_start": "2003-01-01",
                 "observed_end": "2003-04-03", "top_k": 7, "stock_max_age_days": 5}, "expected_warehouses": [1]}
    target = {"project": "project", "schema": "schema", "endpoint": "https://odps.example.test/api"} if platform == "odps" else {
        "host": "https://dbx.example.test", "http_path": "/sql/1.0/warehouses/fake", "catalog": "catalog", "schema": "schema"}
    return {"version": "paper-experiment-v1", "platform": platform,
            "data": {"version": "benchmark-data-v1", "scale": scale, "seed": seed, "example": example,
                     "cdc": {"lookback_days": 11}}, "target": target, "namespace": "fresh",
            "batches": batches, "controls": [deepcopy(controls) for _ in range(batches + 1)],
            "limits": {"timeout_seconds": 60, "deadline_utc": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(), "row_limit": 500},
            "options": {"resource": "frozen.jar"} if platform == "odps" else {"volume": "/Volumes/catalog/schema/staging"}}


@pytest.fixture
def metadata(monkeypatch):
    calls = []
    def describe(data, jar, batch_id=0):
        calls.append((data.to_dict(), batch_id))
        return {"tables": [{"table": t, "count": 0} for t in common.schema.table_specs()]}
    monkeypatch.setattr(common.java, "metadata", describe)
    monkeypatch.setattr(common.java, "artifact_fingerprint", lambda data, jar: {"jar_sha256": "1" * 64, "schema_sha256": "2" * 64})
    return calls


@pytest.mark.parametrize("platform", ["odps", "systemy"])
@pytest.mark.parametrize("seed,scale,example", [(2, 10, 0), (71, 100, 9), (999, 1000, 0)])
def test_both_platforms_consume_exact_same_data_config(metadata, monkeypatch, platform, seed, scale, example):
    raw = config(platform, seed, scale, example)
    input_directory = None
    if scale == 1000 and platform == 'odps':
        raw['options'].update(quota='isolated', shards=128)
    if scale == 1000 and platform == 'systemy':
        from types import SimpleNamespace
        from paper.experiments import inputs
        monkeypatch.setattr(inputs, 'FrozenInput', lambda *a: SimpleNamespace(sha256='a' * 64))
        input_directory = 'frozen-input'
    plan, _ = common.prepare_run(raw, "unused.jar", input_directory)
    assert len(metadata) == 2
    assert all(c[0]["seed"] == seed and c[0]["scale"] == scale and c[0]["example"] == example for c in metadata)
    assert len(plan["required"]) == len(plan["selected"]) == 74
    assert "connection" not in plan and "seed43" not in json.dumps(plan)
    assert plan["resume"] == "FORBIDDEN"


def test_legacy_odps_target_is_explicit_and_internal():
    params = config()
    params['target'].update(endpoint='http://100.64.0.12:8002/odps', schema=None)
    checked, _ = common.checked_config(params)
    assert checked['target'] == params['target']


@pytest.mark.parametrize('endpoint', ['http://8.8.8.8/odps', 'http://example.test/odps',
                                     'http://user@100.64.0.12/odps', 'http://100.64.0.12/odps?x=1',
                                     'http://100.64.0.12:65536/odps'])
def test_odps_rejects_public_or_unsafe_http(endpoint):
    with pytest.raises(ValueError):
        common.checked_odps_target(dict(project='project', schema=None, endpoint=endpoint))


@pytest.mark.parametrize("field", ["credentials", "token", "endpoint", "engine", "runner", "adapter", "secret_ref"])
def test_secrets_and_platform_fields_cannot_enter_data_or_plan(metadata, field):
    raw = config()
    raw[field] = "private-secret"
    with pytest.raises(ValueError):
        common.prepare_run(raw, "unused.jar")
    assert metadata == []


@pytest.mark.parametrize('change', ['seed', 'scale', 'controls', 'target', 'selected'])
def test_current_config_is_bound_to_each_run(metadata, change):
    raw = config()
    previous, _ = common.prepare_run(raw, 'unused.jar')
    if change == 'seed':
        raw['data'][change] += 1
    elif change == 'scale':
        raw['data'][change] = 10
    elif change == 'controls':
        raw['controls'][0]['clock']['top_k'] += 1
    elif change == 'target':
        raw['target']['schema'] = 'elsewhere'
    else:
        raw['selected'] = ['ads_recent_customer_top10']
    actual, _ = common.prepare_run(raw, 'unused.jar')
    unsigned = {key: value for key, value in actual.items() if key != 'plan_sha256'}
    assert actual['plan_sha256'] == common.digest(unsigned) != previous['plan_sha256']


def test_subgraph_preserves_original_required_and_all_ancestors(metadata):
    raw = config()
    raw["selected"] = ["ads_recent_customer_top10"]
    plan, _ = common.prepare_run(raw, "unused.jar")
    assert len(plan["required"]) == 74
    assert plan["requested"] == raw["selected"]
    assert plan["selected"] == ["dwd_recent_store_sales", "dws_recent_customer_items", "ads_recent_customer_top10"]


@pytest.mark.parametrize("damage", ["empty", "duplicate", "unknown"])
def test_selected_scope_is_fail_closed(metadata, damage):
    raw = config()
    raw["selected"] = [] if damage == "empty" else ["dwd_item", "dwd_item"] if damage == "duplicate" else ["not_formal"]
    with pytest.raises(ValueError):
        common.prepare_run(raw, "unused.jar")


@pytest.mark.parametrize("damage", ["missing", "extra", "reversed", "duplicate_warehouse", "boolean", "null", "no_timezone"])
def test_controls_and_deadline_are_explicit_before_metadata(metadata, damage):
    raw = config()
    if damage == "missing":
        raw["controls"].pop()
    elif damage == "extra":
        raw["controls"][0]["clock"]["inferred_date"] = "2003-01-01"
    elif damage == "reversed":
        raw["controls"][0]["clock"]["observed_end"] = "2002-01-01"
    elif damage == "duplicate_warehouse":
        raw["controls"][0]["expected_warehouses"] = [1, 1]
    elif damage == "boolean":
        raw["controls"][0]["clock"]["top_k"] = True
    elif damage == "null":
        raw["controls"][0]["clock"]["report_as_of"] = None
    else:
        raw["limits"]["deadline_utc"] = "2030-01-01T00:00:00"
    with pytest.raises((ValueError, TypeError)):
        common.prepare_run(raw, "unused.jar")
    assert metadata == []


@pytest.mark.parametrize('options', [
    {'generator_jar': '/Volumes/catalog/schema/staging/gen.jar'},
    {'generation_job_id': True, 'generator_jar': '/Volumes/catalog/schema/staging/gen.jar'},
    {'generation_job_id': 123, 'generator_jar': '/Volumes/catalog/elsewhere/staging/gen.jar'},
    {'generation_job_id': 123, 'generator_jar': '/Volumes/catalog/schema/staging/../gen.jar'},
    {'generation_job_id': 123, 'generator_jar': '/Volumes/catalog/schema/staging/gen.jar', 'shards': 129},
])
def test_systemy_native_options_reject_invalid_routes_before_metadata(metadata, options):
    raw = config('systemy', scale=1000, example=0)
    raw['options'].update(options)
    with pytest.raises(ValueError):
        common.prepare_run(raw, 'unused.jar')
    assert metadata == []


def test_systemy_sf1000_has_no_implicit_host_generation(metadata):
    with pytest.raises(ValueError, match='Provide --input or configure a native generation route'):
        common.prepare_run(config('systemy', scale=1000, example=0), 'unused.jar')
    assert metadata == []


@pytest.mark.parametrize('engine', ['odps', 'systemy', 'systemx', 'flink'])
def test_every_platform_requires_explicit_credentials_for_preflight(engine):
    with pytest.raises(SystemExit) as error:
        check.main(['--engine', engine])
    assert error.value.code == 2


def test_cli_default_plan_does_not_construct_platform_or_read_connection(metadata, tmp_path, monkeypatch, capsys):
    from paper.experiments import odps
    monkeypatch.setattr(odps, "connect", lambda *a: pytest.fail("no connection in plan mode"))
    raw = config()
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw))
    assert run.main(["--config", str(path), "--jar", "unused.jar"]) == 0
    assert json.loads(capsys.readouterr().out)["version"] == "paper-fresh-plan-v1"
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize('engine,missing', [(engine, missing) for engine in ('odps', 'systemy')
                                            for missing in ('connection', 'output')])
def test_execute_requires_all_explicit_gates_before_client(metadata, tmp_path, monkeypatch, engine, missing):
    from paper.experiments import odps, systemy
    for adapter in (odps, systemy):
        monkeypatch.setattr(adapter, 'connect', lambda *a: pytest.fail('gates must precede client'))
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config(engine)))
    argv = ['--execute', '--config', str(path), '--jar', 'unused.jar']
    for key in {'connection', 'output'} - {missing}:
        argv += ['--' + key, str(tmp_path / key)]
    with pytest.raises(SystemExit) as error:
        run.main(argv)
    assert error.value.code == 2 and metadata == []


@pytest.mark.parametrize('engine, use_files', [('odps', False), ('systemy', True), ('systemy', False),
                                               ('systemx', True), ('flink', True), ('flink', False)])
def test_executes_without_a_saved_plan_and_records_current_binding(metadata, tmp_path, monkeypatch, engine, use_files):
    from contextlib import nullcontext
    from importlib import import_module
    from types import SimpleNamespace
    from paper.experiments import inputs

    raw = config('odps' if engine == 'odps' else 'systemy', seed=123, scale=1000, example=0, batches=2)
    raw['platform'] = engine
    if engine == 'odps':
        raw['options'].update(quota='isolated', shards=128)
    elif engine == 'systemx':
        raw['target'] = dict(account='test-account', user='test_user', role='test_role', warehouse='test_wh',
                             database='test_db', schema='test_schema')
        raw['options'] = {'stage': 'test_stage'}
    elif engine == 'flink':
        raw['target'] = dict(region='cn-shanghai', workspace='test-workspace', namespace='test-namespace',
                             sql_file_id='test-file', catalog='test_catalog', database='test_db')
        raw['options'] = dict(bucket='test-bucket', oss_endpoint='https://oss-cn-shanghai.aliyuncs.com', prefix='test')
    if not use_files and engine == 'systemy':
        raw['options'].update(generation_job_id=123, generator_jar=raw['options']['volume'] + '/generator.jar')
    if not use_files and engine == 'flink':
        raw['options'].update(generator_function='test_generator',
                              generator_jar='oss://test-bucket/build/flink-generator-v6.jar')

    cfg, conn, out, source = (tmp_path.resolve() / path for path in ('config.json', 'connection.json', 'run', 'source'))
    cfg.write_text(json.dumps(raw))
    connection = {'target': raw['target'], 'secrets': {'credential_env': 'OFFLINE_TEST'}}
    conn.write_text(json.dumps(connection))
    calls = []
    fake_input = SimpleNamespace(sha256='a' * 64, directory=source)

    def frozen_input(path, binding):
        calls.append(path)
        assert binding['config']['data']['seed'] == 123
        return fake_input

    def check_binding(client, binding, report_path, source_files=None):
        assert client == connection and report_path == out / 'report.json'
        assert read_json(out / 'binding.json') == binding
        assert binding['config']['data']['seed'] == 123 and 'secrets' not in binding
        assert source_files is (fake_input if use_files else None)
        assert binding.get('input_sha256') == (fake_input.sha256 if use_files else None)
        assert binding['input_mode'] == ('DAT_EXPORT' if use_files else 'CLUSTER_JAR')
        if not use_files and engine in ('systemy', 'flink'):
            assert binding['config']['options']['shards'] == 128
        return {'status': 'COMPLETE'}

    def platform(client, binding, directory, jar=None, source_files=None):
        return SimpleNamespace(stop=common.Stop(raw['limits']), writer=nullcontext, client=client,
                               run=lambda path: check_binding(client, binding, path, source_files))

    adapter = import_module('paper.experiments.' + engine)
    cls = {'odps': 'ODPSExperiment', 'systemy': 'SystemYExperiment',
           'systemx': 'SystemXExperiment', 'flink': 'FlinkExperiment'}[engine]
    monkeypatch.setattr(adapter, 'connect', lambda value: value)
    monkeypatch.setattr(adapter, cls, platform)
    monkeypatch.setattr(inputs, 'FrozenInput', frozen_input)
    monkeypatch.setattr(run, 'exercise', lambda exp, *args, **kw: check_binding(exp.client, *args, **kw))
    argv = ['--config', str(cfg), '--jar', 'unused.jar', '--execute',
            '--connection', str(conn), '--output', str(out)]
    if use_files:
        argv += ['--input', str(source)]
    assert run.main(argv) == 0
    assert len(metadata) == 3 and calls == ([source] if use_files else [])


class FlowPlatform:
    writer_contract = "TEST_FLOW_ONLY_NOT_A_LOCK_IMPLEMENTATION"
    def __init__(self, cfg, fault=None):
        self.stop = common.Stop(cfg["limits"])
        self.calls, self.fault = [], fault
        self.events, self.versions, self.control_versions = [], {"source": 0}, {"clock": 0}
    def begin(self, plan):
        self.plan = plan
        self.calls.append(("begin",))
    def check_owner(self):
        self.stop.check()
    def prepare_source(self, table, batch):
        self.calls.append(("prepare", table, batch))
    def preflight_sources(self, batch):
        self.calls.append(("preflight", batch))
    def apply_source(self, table, batch):
        self.calls.append(("apply", table, batch))
    def verify_sources(self, batch):
        self.calls.append(("snapshot", batch))
    def controls(self, controls, batch):
        self.calls.append(("controls", batch))
    def assert_inputs_unchanged(self):
        self.calls.append(("input_versions",))
    def node(self, node, batch):
        self.calls.append(("node", node["name"], batch))
        if node["name"] == "dwd_recent_store_sales" and self.fault == "unsupported":
            raise NotImplementedError
        if self.fault == "unknown":
            raise JournalError("original instance unresolved")
        sides = ("full",) if node["static"] else ("full", "inc")
        submissions = {side: side + "_" + node["name"] + "_" + str(batch) for side in sides}
        binding = common.digest({"sources": self.versions, "controls": self.control_versions})
        for identity in submissions.values():
            self.events.append({"statement_id": identity, "publication_node": node["name"],
                                "publication_batch": batch, "publication_binding": binding,
                                "publication_plan": self.plan["plan_sha256"]})
        return {"actual_mode": "INCREMENTAL", "inc_seconds": None, "full_seconds": 0.1,
                "publication": common.publication_evidence(self, node, batch, submissions)}
    def compare(self, node):
        return {"comparison_status": "BAG_DIFFERENT" if self.fault == "difference" else "BAG_EQUAL"}
    def finish(self):
        self.calls.append(("finish",))
    def cancel_originals(self):
        self.calls.append(("cancel_originals",))


def test_flow_consumes_all_36_per_batch_and_freezes_controls_before_dag(metadata, tmp_path):
    raw = config()
    plan, _ = common.prepare_run(raw, "unused.jar")
    platform = FlowPlatform(raw)
    report = common.exercise(platform, plan, tmp_path / "report.json")
    assert report["status"] == "COMPLETE"
    assert len([c for c in platform.calls if c[0] == "prepare"]) == 72
    assert len([c for c in platform.calls if c[0] == "apply"]) == 72
    for batch in (0, 1):
        prepared = [i for i, c in enumerate(platform.calls) if c[0] == "prepare" and c[2] == batch]
        applied = [i for i, c in enumerate(platform.calls) if c[0] == "apply" and c[2] == batch]
        assert max(prepared) < platform.calls.index(("preflight", batch)) < min(applied)
    assert all(len(b["queries"]) == 74 and b["published"] for b in report["batches"])
    assert all(v.get("actual_mode") == "INCREMENTAL" for b in report["batches"] for v in b["queries"].values())
    assert report["cost"] is None and report["cost_coverage"] == "UNOBSERVED"
    for batch in (0, 1):
        assert platform.calls.index(("snapshot", batch)) < platform.calls.index(("controls", batch))
        assert platform.calls.index(("controls", batch)) < next(i for i, c in enumerate(platform.calls) if c[0] == "node" and c[2] == batch)


def test_fresh_b0_copy_only_replaces_baseline_input_phases(metadata, tmp_path, monkeypatch):
    from types import SimpleNamespace

    raw = config('systemy', example=0, scale=10, batches=2)
    raw['options']['ivm_skip_failed'] = True
    plan, _ = common.prepare_run(raw, 'unused.jar')
    plan['systemy_b0_source_copy'] = {'original_plan_sha256': 'donor', 'sources': {'source': {'count': 5}}}
    platform = FlowPlatform(raw)
    platform.copy_b0_sources = lambda: platform.calls.append(('copy', 0))
    platform.submit_side = lambda: pytest.fail('test uses a strict DAG spy')
    strict_batches = []

    def strict(platform, plan, nodes, batch, outcomes, quarantined):
        strict_batches.append(batch)
        assert platform.calls[-1] == ('input_versions',)
        assert ('controls', batch) in platform.calls

    monkeypatch.setattr(common, 'maintain_strict_ivm', strict)
    files = SimpleNamespace(batch_totals=lambda batch: {'input_rows': {1: 7, 2: 8}[batch]})
    report = common.exercise(platform, plan, tmp_path / 'report.json', source_files=files)
    assert strict_batches == [0, 1, 2]
    assert report['b0_source_copy_from'] == 'donor'
    b0, b1, b2 = report['batches']
    assert set(b0['input_phase_seconds']) == {'copy', 'controls'}
    assert b0['measurements']['input_rows'] == 5 and b0['measurements']['dat_upload_bytes'] == 0
    assert platform.calls.index(('copy', 0)) < platform.calls.index(('controls', 0))
    for batch, data in enumerate((b1, b2), 1):
        assert set(data['input_phase_seconds']) == {'prepare', 'preflight', 'apply', 'verify', 'controls'}
        assert data['measurements']['input_committed'] and data['measurements']['input_rows'] == 6 + batch
        assert len([c for c in platform.calls if c[0] == 'apply' and c[2] == batch]) == 36
    assert all(c[-1] != 0 for c in platform.calls if c[0] in {'prepare', 'preflight', 'apply', 'snapshot'})


class FakeComparisonClient(FlowPlatform):
    """No SDK or JAR: published fake submissions feed real common.exercise gates."""
    def compare(self, node):
        return {"comparison_status": {
            "floating-statistics": "NUMERICAL_WITHIN_TOLERANCE",
            "approximate": "APPROXIMATE_WITHIN_TOLERANCE",
            "unordered-array-membership": "SEMANTICALLY_VALID",
            "tie-permitted-top-k": "SEMANTICALLY_VALID",
            "arbitrary-member": "SEMANTICALLY_VALID",
            "tie-permitted-argmax": "SEMANTICALLY_VALID",
        }.get(node["result_semantics"], "BAG_EQUAL")}


@pytest.mark.parametrize("platform_name", ["odps", "systemy"])
def test_flow_counts_all_successful_semantics_readable_without_blocking_consumers(metadata, tmp_path, platform_name):
    from collections import Counter
    from ivmark.workload.validation import SUCCESSFUL_COMPARISONS
    assert SUCCESSFUL_COMPARISONS == {
        "BAG_EQUAL", "SHARED_STATIC", "NUMERICAL_WITHIN_TOLERANCE",
        "APPROXIMATE_WITHIN_TOLERANCE", "SEMANTICALLY_VALID",
    }
    raw = config(platform_name)
    plan, _ = common.prepare_run(raw, "unused.jar")
    client = FakeComparisonClient(raw)
    report = common.exercise(client, plan, tmp_path / "report.json")
    assert report["status"] == "COMPLETE"
    for batch in report["batches"]:
        queries = batch["queries"]
        assert len(queries) == 74 and batch["published"] and batch["whole_workload_published"]
        status_counts = Counter(value["comparison_status"] for value in queries.values())
        assert set(status_counts) == SUCCESSFUL_COMPARISONS
        assert status_counts["NUMERICAL_WITHIN_TOLERANCE"] == 1
        assert status_counts["APPROXIMATE_WITHIN_TOLERANCE"] == 1
        assert status_counts["SEMANTICALLY_VALID"] == 4
        assert batch["coverage"] == {
            "READABLE": 74 - status_counts["SHARED_STATIC"], "SHARED_STATIC": status_counts["SHARED_STATIC"],
        }
        assert queries["ads_recent_customer_top10"]["status"] == "READABLE"
        assert queries["ads_monthly_buyer_reach"]["status"] == "READABLE"
        assert not any(v["status"] in {"BLOCKED_UPSTREAM", "UNVERIFIED"} for v in queries.values())
    assert ("cancel_originals",) not in client.calls


@pytest.mark.parametrize("fault", ["unsupported", "unknown", "difference"])
def test_failure_unknown_and_required_coverage_never_disappear(metadata, tmp_path, fault):
    raw = config(); plan, _ = common.prepare_run(raw, "unused.jar")
    platform = FlowPlatform(raw, fault)
    path = tmp_path / "report.json"
    if fault == "unsupported":
        report = common.exercise(platform, plan, path)
        assert report["status"] == "PARTIAL_COVERAGE"
        assert all(b["queries"]["ads_recent_customer_top10"]["status"] == "BLOCKED_UPSTREAM" for b in report["batches"])
    else:
        with pytest.raises((ValueError, JournalError)):
            common.exercise(platform, plan, path)
        report = read_json(path)
        assert ("prepare", "s_item", 1) not in platform.calls
        assert ("cancel_originals",) in platform.calls
    assert all(len(b["queries"]) == 74 for b in report["batches"])


def test_submission_stop_and_expired_deadline_close_admission():
    raw = config()
    stop = common.Stop(raw["limits"])
    called = []
    stop.stop()
    with pytest.raises(JournalError):
        stop.admit(lambda: called.append(1))
    assert called == []
    raw["limits"]["deadline_utc"] = "2000-01-01T00:00:00+00:00"
    with pytest.raises(JournalError):
        common.Stop(raw["limits"]).admit(lambda: called.append(1))


def test_b0_resume_does_not_extend_the_original_deadline(metadata):
    raw = config('systemy')
    raw['limits']['deadline_utc'] = '2000-01-01T00:00:00+00:00'
    normalized, _ = common.checked_config(raw)
    original = {'config': normalized, 'input_mode': 'DAT_EXPORT'}
    with pytest.raises(JournalError, match='original deadline has expired'):
        common.prepare_systemy_b0_resume(raw, 'unused.jar', 'unused-input', original)
    raw['limits']['deadline_utc'] = '2099-01-01T00:00:00+00:00'
    with pytest.raises(JournalError, match='exact original configuration'):
        common.prepare_systemy_b0_resume(raw, 'unused.jar', 'unused-input', original)
    assert metadata == []


def test_libraries_have_no_old_packages_cli_imports_or_private_path_bootstrap():
    for filename in ("common.py", "journal.py", "odps.py", "systemy.py"):
        content = (ROOT / "paper/experiments" / filename).read_text()
        tree = ast.parse(content)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                module = node.module or ""
                assert not module.startswith(("ivmark.datagen", "ivmark.execution", "ivmark.engines"))
                assert module not in ("run", "check", "paper.experiments.run", "paper.experiments.check")
        assert "sys.path" not in content and "workitems/" not in content


@pytest.mark.parametrize("script", ["run.py", "check.py"])
def test_public_script_help_is_side_effect_free(script):
    result = subprocess.run([sys.executable, "-B", str(ROOT / "paper/experiments" / script), "--help"],
                            capture_output=True, text=True, timeout=15)
    assert result.returncode == 0 and "usage:" in result.stdout
