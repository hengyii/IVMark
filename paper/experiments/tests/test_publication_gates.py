# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from types import SimpleNamespace
import json

import pytest

from paper.experiments import common, systemy, odps
from paper.experiments.journal import read_json


def controls():
    return {"clock": {"report_as_of": "2003-03-31", "observed_start": "2003-01-01",
                      "observed_end": "2003-04-03", "top_k": 10, "stock_max_age_days": 0},
            "expected_warehouses": [1]}


def test_zero_stock_age_is_legal():
    assert common.checked_controls(controls())["clock"]["stock_max_age_days"] == 0


@pytest.mark.parametrize("report_date", ["2002-12-31", "2003-04-04"])
def test_reporting_date_must_be_inside_observed_window(report_date):
    value = controls()
    value["clock"]["report_as_of"] = report_date
    with pytest.raises(ValueError, match="observed_start"):
        common.checked_controls(value)


def test_systemy_cleanup_methods_are_actual_class_members():
    platform = systemy.SystemYExperiment.__new__(systemy.SystemYExperiment)
    cancelled, owner_checks = [], []
    platform.active = {"original-one", "original-two"}
    platform.client = SimpleNamespace(cancel=cancelled.append)
    platform.check_owner = lambda: owner_checks.append(True)
    platform.cancel_originals()
    platform.finish()
    assert set(cancelled) == platform.active
    assert owner_checks == [True]


def fixture_workload():
    return {"input_tables": ["source"], "nodes": [
        {"name": "static", "static": True, "depends_on": [], "result_semantics": "exact"},
        {"name": "parent", "static": False, "depends_on": ["static"], "result_semantics": "exact"},
        {"name": "child", "static": False, "depends_on": ["parent"], "result_semantics": "exact"},
    ]}


class PublicationPlatform:
    writer_contract = "TEST_ONLY"

    def __init__(self, plan, fault=None):
        self.plan, self.fault = plan, fault
        self.events, self.calls = [], []
        self.versions, self.control_versions = {"source": 0}, {"clock": 0}
        self.stop = SimpleNamespace(stop=lambda: self.calls.append(("stop",)))

    def begin(self, plan):
        self.calls.append(("begin",))

    def check_owner(self):
        self.calls.append(("owner",))

    def prepare_source(self, table, batch):
        self.calls.append(("prepare", table, batch))

    def preflight_sources(self, batch):
        self.calls.append(("preflight", batch))

    def apply_source(self, table, batch):
        self.versions[table] = batch
        self.calls.append(("apply", table, batch))

    def verify_sources(self, batch):
        self.calls.append(("source_check", batch))

    def controls(self, value, batch):
        self.control_versions["clock"] = batch

    def assert_inputs_unchanged(self):
        self.calls.append(("input_check",))

    def node(self, node, batch):
        self.calls.append(("node", node["name"], batch))
        sides = ("full",) if node["static"] else ("full", "inc")
        submissions = {side: side + "_" + node["name"] + "_" + str(batch) for side in sides}
        binding = common.digest({"sources": self.versions, "controls": self.control_versions})
        for identity in submissions.values():
            self.events.append({"instance_id": identity, "publication_node": node["name"],
                                "publication_batch": batch, "publication_binding": binding,
                                "publication_plan": self.plan["plan_sha256"]})
        result = {"actual_mode": "INCREMENTAL", "publication": common.publication_evidence(self, node, batch, submissions)}
        if node["name"] == "parent":
            if self.fault == "failed_mode":
                result["actual_mode"] = "FAILED"
            elif self.fault == "unknown_mode":
                result["actual_mode"] = "UNKNOWN"
            elif self.fault == "old_instance":
                self.events[-1]["publication_batch"] = batch - 1
            elif self.fault == "missing_proof":
                result.pop("publication")
            elif self.fault == "changed_input":
                result["publication"]["input_binding"] = "wrong"
        return result

    def compare(self, node):
        self.calls.append(("compare", node["name"]))
        return {"comparison_status": "BAG_EQUAL"}

    def finish(self):
        self.calls.append(("finish",))

    def cancel_originals(self):
        self.calls.append(("cancel",))


def run_fixture(monkeypatch, tmp_path, fault=None):
    workload = fixture_workload()
    monkeypatch.setattr(common, "load_workload", lambda: workload)
    names = [node["name"] for node in workload["nodes"]]
    plan = {"plan_sha256": "frozen", "config": {"batches": 1, "controls": [controls(), controls()]},
            "required": names, "selected": names, "requested": names}
    return PublicationPlatform(plan, fault), plan, tmp_path / "report.json"


def test_positive_publication_requires_current_original_evidence(monkeypatch, tmp_path):
    platform, plan, path = run_fixture(monkeypatch, tmp_path)
    result = common.exercise(platform, plan, path)
    assert result["status"] == "COMPLETE"
    assert all(batch["published"] and batch["whole_workload_published"] for batch in result["batches"])
    assert ("finish",) in platform.calls


def test_execute_only_finishes_all_batches_without_marking_results_verified(monkeypatch, tmp_path):
    platform, plan, path = run_fixture(monkeypatch, tmp_path)
    platform.verify_query_results = False
    plan['config']['batches'] = 2
    plan['config']['controls'].append(controls())
    original_node = platform.node

    def node(item, batch):
        if item['static'] and batch:
            return {'actual_mode': 'NO_OP', 'publication': common.publication_evidence(platform, item, batch, {})}
        outcome = original_node(item, batch)
        outcome['measurement_seconds'] = {'full': 2.0, 'inc': 1.0}
        return outcome

    platform.node = node
    platform.compare = lambda _: pytest.fail('Execute-only batch compared outputs')
    result = common.exercise(platform, plan, path)
    assert result['status'] == 'COMPLETE'
    assert result['result_verification'] == 'NOT_RUN'
    assert [b['batch_id'] for b in result['batches']] == [0, 1, 2]
    for batch in result['batches']:
        assert batch['execution_complete'] and not batch['published'] and not batch['whole_workload_published']
        assert batch['queries']['child']['comparison_status'] == 'NOT_RUN'
        assert batch['measurements']['inc']['node_elapsed_seconds']['child'] == 1.0


@pytest.mark.parametrize('resume_batch', [1, 2])
def test_execution_only_resumes_unfinished_nodes_and_continues(monkeypatch, tmp_path, resume_batch):
    platform, plan, path = run_fixture(monkeypatch, tmp_path)
    plan['config']['batches'] = 2
    plan['config']['controls'].append(controls())
    platform.verify_query_results = False
    original_node = platform.node
    platform.node = lambda n, b: ({'actual_mode': 'NO_OP', 'publication': common.publication_evidence(platform, n, b, {})}
                                  if n['static'] and b else original_node(n, b))
    platform.compare = lambda _: pytest.fail('Result comparison attempted')
    original = common.exercise(platform, plan, path)
    current = original['batches'][resume_batch]
    carried = {**original, 'batches': original['batches'][:resume_batch],
               'status': 'STOPPED_OR_FAILED', 'stop_reason': 'STOP_REQUESTED'}
    partial = {**current, 'queries': {**current['queries'], 'child': {'status': 'NOT_SELECTED'}}}
    platform.versions['source'] = platform.control_versions['clock'] = resume_batch
    platform.events = [e for e in platform.events if e['publication_batch'] <= resume_batch
                       and (e['publication_batch'], e['publication_node']) != (resume_batch, 'child')]
    platform.calls.clear()
    result = common.exercise(platform, plan, path, b1_checkpoint=(carried, set(), 'handoff.json'), b1_maintenance=partial)
    assert result['status'] == 'COMPLETE' and result['result_verification'] == 'NOT_RUN'
    assert [b['batch_id'] for b in result['batches']] == [0, 1, 2]
    assert result['batches'][resume_batch]['queries']['parent'] == current['queries']['parent']
    assert result['batches'][resume_batch]['input_phase_seconds'] == current['input_phase_seconds']
    assert ('node', 'parent', resume_batch) not in platform.calls and ('node', 'child', resume_batch) in platform.calls
    assert [call[2] for call in platform.calls if call[0] == 'apply'] == list(range(resume_batch + 1, 3))
    assert 'stop_reason' not in result


@pytest.mark.parametrize("fault", ["failed_mode", "unknown_mode", "old_instance", "missing_proof", "changed_input"])
def test_failed_or_unbound_refresh_cannot_publish_old_equal_outputs(monkeypatch, tmp_path, fault):
    platform, plan, path = run_fixture(monkeypatch, tmp_path, fault)
    with pytest.raises(ValueError):
        common.exercise(platform, plan, path)
    result = read_json(path)
    assert result["status"] == "STOPPED_OR_FAILED"
    batch = result["batches"][0]
    assert not batch["published"]
    assert batch["queries"]["parent"]["status"] == "UNVERIFIED"
    assert batch["queries"]["child"]["status"] == "BLOCKED_UPSTREAM"
    assert ("compare", "parent") not in platform.calls
    assert ("apply", "source", 1) not in platform.calls
    assert ("cancel",) in platform.calls
    assert batch["queries"]["static"]["status"] == "SHARED_STATIC"
    assert ("node", "static", 0) in platform.calls


@pytest.mark.parametrize("boundary", ["prepare_source", "preflight_sources", "apply_source", "verify_sources", "controls"])
def test_source_failure_retains_batch_and_required_coverage(monkeypatch, tmp_path, boundary):
    platform, plan, path = run_fixture(monkeypatch, tmp_path)

    def fail(*args):
        raise ValueError("source boundary failed")

    setattr(platform, boundary, fail)
    with pytest.raises(ValueError, match="source boundary failed"):
        common.exercise(platform, plan, path)
    result = read_json(path)
    assert result["status"] == "STOPPED_OR_FAILED"
    assert len(result["batches"]) == 1
    batch = result["batches"][0]
    assert batch["batch_id"] == 0
    assert set(batch["queries"]) == set(plan["required"])
    assert not batch["published"] and not batch["whole_workload_published"]
    assert batch["source_and_controls_seconds"] is None
    assert not any(call[0] == "node" for call in platform.calls)
    assert ("cancel",) in platform.calls


@pytest.mark.parametrize("platform_class", [odps.ODPSExperiment, systemy.SystemYExperiment])
def test_unfrozen_node_is_rejected_before_any_result_read(platform_class):
    platform = platform_class.__new__(platform_class)
    platform.output_versions = {}
    platform.version = lambda _: pytest.fail("Unfrozen output version read")
    platform._compare = lambda _: pytest.fail("Unfrozen node result read")
    with pytest.raises(common.PublicationUnverified):
        platform.compare({"name": "not_published"})


@pytest.mark.parametrize("platform_class", [odps.ODPSExperiment, systemy.SystemYExperiment])
def test_output_version_drift_prevents_comparison(platform_class):
    platform = platform_class.__new__(platform_class)
    platform.output_versions = {"query": {"full": "original-version", "inc": "original-version"}}
    platform.version = lambda _: "changed-version"
    platform._compare = lambda _: pytest.fail("Stale output comparison executed")
    with pytest.raises(common.PublicationUnverified):
        platform.compare({"name": "query"})


@pytest.mark.parametrize("platform_class", [odps.ODPSExperiment, systemy.SystemYExperiment])
def test_output_version_drift_during_comparison_prevents_equal_result(platform_class):
    platform = platform_class.__new__(platform_class)
    platform.output_versions = {"query": {"full": "version", "inc": "version"}}
    current = {"version": "version"}
    platform.version = lambda _: current["version"]

    def compare(node):
        current["version"] = "changed"
        return {"comparison_status": "BAG_EQUAL"}

    platform._compare = compare
    with pytest.raises(common.PublicationUnverified):
        platform.compare({"name": "query"})
