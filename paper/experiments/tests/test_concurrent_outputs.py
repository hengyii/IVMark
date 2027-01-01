# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Full and incremental outputs are separate groups: each starts once its own group's upstream is published."""
from datetime import datetime, timedelta, timezone
import json
import threading
import time

import pytest

from ivmark.workload import load_workload
from paper.experiments import common
from paper.experiments.journal import JournalError

NODES = {node["name"]: node for node in load_workload()["nodes"]}
FAULTY = "dws_recent_customer_items"
CHILD = next(node["name"] for node in NODES.values() if FAULTY in node["depends_on"])


def sides(node):
    return ("full",) if node["static"] else ("full", "inc")


class ConcurrentPlatform:
    writer_contract = "TEST_ONLY"
    sides = staticmethod(sides)

    def __init__(self, plan, fault=None):
        self.plan, self.fault = plan, fault
        self.events, self.calls = [], []
        self.versions, self.control_versions = {"source": 0}, {"clock": 0}
        self.stop = common.Stop({"deadline_utc": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
                                 "timeout_seconds": 60})
        self.lock = threading.Lock()
        self.inflight, self.peak = 0, {"submit": 0, "compare": 0}
        self.started, self.ended, self.compared = {}, {}, {}

    def _enter(self, kind, item):
        with self.lock:
            self.inflight += 1
            self.peak[kind] = max(self.peak[kind], self.inflight)
            self.started.setdefault(kind, {})[item] = time.monotonic()

    def _leave(self, kind, item):
        with self.lock:
            self.inflight -= 1
            self.ended.setdefault(kind, {})[item] = time.monotonic()

    def begin(self, plan):
        self.calls.append(("begin",))

    def check_owner(self):
        self.stop.check()

    def prepare_source(self, table, batch):
        pass

    def preflight_sources(self, batch):
        pass

    def apply_source(self, table, batch):
        self.versions[table] = batch

    def verify_sources(self, batch):
        pass

    def controls(self, value, batch):
        self.control_versions["clock"] = batch

    def assert_inputs_unchanged(self):
        pass

    def submit_side(self, node, side, batch):
        item = (batch, node["name"], side)
        self._enter("submit", item)
        try:
            time.sleep(0.1)
            if self.fault and (node["name"], side) == (FAULTY, "inc") and batch == 0:
                raise self.fault("incremental output rejected")
        finally:
            self._leave("submit", item)
        identity = "%s_%s_%d" % (node["name"], side, batch)
        self.events.append({"instance_id": identity, "publication_node": node["name"], "publication_batch": batch,
                            "publication_binding": common.digest({"sources": self.versions, "controls": self.control_versions}),
                            "publication_plan": self.plan["plan_sha256"]})
        return {"submission": identity, "seconds": None if node["static"] else 0.1}

    def settle(self, node, batch, parts):
        return {"actual_mode": "INCREMENTAL", "publication": common.publication_evidence(
            self, node, batch, {side: part["submission"] for side, part in parts.items()}),
            **{side + "_seconds": part["seconds"] for side, part in parts.items()}}

    def compare(self, node):
        item = (node["name"],)
        self._enter("compare", item)
        try:
            time.sleep(0.05)
        finally:
            self._leave("compare", item)
        return {"comparison_status": "BAG_EQUAL"}

    def finish(self):
        self.calls.append(("finish",))

    def cancel_originals(self):
        self.calls.append(("cancel",))


def run(tmp_path, fault=None, selected=None):
    names = list(NODES)
    plan = {"plan_sha256": "frozen", "config": {"batches": 1, "controls": [None, None]},
            "required": names, "selected": selected or names, "requested": names}
    platform = ConcurrentPlatform(plan, fault)
    path = tmp_path / "report.json"
    if fault is not None:
        # An unverified output is reported and only stops the batch once every output has been judged.
        with pytest.raises(ValueError if fault is common.PublicationUnverified else fault):
            common.exercise(platform, plan, path)
        return platform, json.loads(path.read_text())
    return platform, common.exercise(platform, plan, path)


def test_every_output_of_a_group_starts_at_once_after_its_upstream(tmp_path):
    platform, report = run(tmp_path)
    assert report["status"] == "COMPLETE"
    for batch in (0, 1):
        submitted = platform.started["submit"]
        assert len([item for item in submitted if item[0] == batch]) == 152 + 7
        for item, started in submitted.items():
            if item[0] == batch:
                for upstream in NODES[item[1]]["depends_on"]:
                    group = "full" if NODES[upstream]["static"] else item[2]
                    assert platform.ended["submit"][(batch, upstream, group)] <= started, (
                        batch, item[1], item[2], upstream, NODES[upstream]["static"],
                        platform.ended["submit"][(batch, upstream, group)] - started)
    capacity = max(sum(len(sides(NODES[n])) for n in wave) for wave in load_workload()["waves"])
    assert platform.peak["submit"] == capacity
    assert platform.peak["compare"] > 1
    assert all(b["queries"][n]["status"] == "READABLE" and b["queries"][n]["comparison_status"] == "BAG_EQUAL"
               and b["queries"][n]["inc_seconds"] == 0.1 and b["queries"][n]["full_seconds"] == 0.1
               for b in report["batches"] for n in NODES if not NODES[n]["static"])
    assert all(b["queries"][n]["status"] == "SHARED_STATIC" for b in report["batches"] for n in NODES if NODES[n]["static"])


def test_results_are_compared_only_after_the_whole_batch_is_published(tmp_path):
    platform, _ = run(tmp_path)
    for batch in (0, 1):
        last_output = max(end for (b, _, _), end in platform.ended["submit"].items() if b == batch)
        assert all(started >= last_output for started in platform.started["compare"].values())


def test_one_rejected_output_fails_only_its_node_and_blocks_its_consumers(tmp_path):
    platform, report = run(tmp_path, ValueError)
    assert report["status"] == "STOPPED_OR_FAILED" and len(report["batches"]) == 1
    queries = report["batches"][0]["queries"]
    assert queries[FAULTY]["status"] == "FAILED" and queries[FAULTY]["error_type"] == "ValueError"
    assert queries[CHILD]["status"] == "BLOCKED_UPSTREAM"
    assert "incremental output rejected" in queries[FAULTY]["error"]
    assert ((0, FAULTY, "full")) in platform.started["submit"] and ((0, CHILD, "full")) in platform.started["submit"]
    assert (0, CHILD, "inc") not in platform.started["submit"]
    assert (FAULTY,) not in platform.started["compare"] and (CHILD,) not in platform.started["compare"]
    assert queries["dwd_item"]["status"] == "READABLE"
    assert ("cancel",) in platform.calls


def test_an_unbound_output_is_unverified_and_blocks_its_consumers(tmp_path):
    platform, report = run(tmp_path, common.PublicationUnverified)
    queries = report["batches"][0]["queries"]
    assert queries[FAULTY]["status"] == "UNVERIFIED"
    assert queries[CHILD]["status"] == "BLOCKED_UPSTREAM"


def test_a_stop_class_failure_halts_every_in_flight_output(tmp_path):
    platform, report = run(tmp_path, JournalError)
    assert report["status"] == "STOPPED_OR_FAILED"
    assert platform.stop.event.is_set() and ("cancel",) in platform.calls
