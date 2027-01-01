# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Real configured Java deltas/snapshots plus atomic local source-DML contracts."""
from collections import Counter
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ivmark.data import java, schema
from ivmark.data.config import DataConfig
from ivmark.data.model import CHANNELS, Operation, digest
from ivmark.workload import verify as batches
from ivmark.workload.verify import connect, create_inputs, insert_rows

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar"


@pytest.fixture
def plan():
    return batches.load_controls(ROOT / "examples/controls.json")


def fixture_config(**cdc):
    # The former fixed I/U/D product exists solely as this explicit test fixture.
    return DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1, "seed": 42, "example": 12,
        "cdc": {"delta_size": "test", "delta_sizes": {"test": "0.1"}, "profile": "C-append",
                "profiles": {"updates": [0, 100, 0], "deletes": [0, 0, 100]},
                "schedule": {"2": {"profile": "updates"}, "3": {"profile": "deletes"}}, **cdc}})


@pytest.mark.parametrize("changes", [
    {"clock": {"observed_end": "2003-04-02"}}, {"calendar": {"end": "2003-04-02"}},
    {"clock": {"observed_end": "2003-03-31"}, "calendar": {"end": "2003-03-31"}},
    {"clock": {"observed_start": "2003-03-31"}, "calendar": {"start": "2003-03-31"}},
    {"clock": {"report_as_of": "2003-04-01"}}, {"example": 0},
])
def test_insufficient_or_incompatible_plan_fails_before_generation(plan, changes, monkeypatch):
    config = fixture_config()
    if "example" in changes:
        value = config.to_dict()
        value["example"] = changes["example"]
        config = DataConfig.from_dict(value)
    else:
        for section, values in changes.items(): plan[section].update(values)
    original = deepcopy(plan)
    generate = Mock(side_effect=AssertionError("Must reject before generation"))
    monkeypatch.setattr(batches, "prepare_sample_inputs", generate)
    with pytest.raises(ValueError): batches.verify_sample(config, JAR, plan, 3)
    generate.assert_not_called()
    assert plan == original


@pytest.mark.parametrize("count", [-1, 129, True, 1.0])
def test_invalid_batch_count_rejected_before_artifact(plan, count, monkeypatch):
    artifact = Mock(side_effect=AssertionError("No artifact inspection"))
    monkeypatch.setattr(java, "artifact_fingerprint", artifact)
    with pytest.raises(ValueError): batches.verify_sample(fixture_config(), JAR, plan, count)
    artifact.assert_not_called()


def test_batch_config_preserves_frozen_generation_and_three_profiles(plan):
    config = fixture_config()
    assert batches.validate_sample_request(config, plan, 3) == plan
    for batch_id, kind in ((1, "I"), (2, "U"), (3, "D")):
        for group in config.groups:
            assert config.budget(group, 12, batch_id).logical_counts == {candidate: int(candidate == kind) for candidate in "IUD"}


@pytest.fixture(scope="module")
def native_run():
    assert JAR.is_file(), "Explicit existing JAR required; do not build/download"
    controls = batches.load_controls(ROOT / "examples/controls.json")
    config = fixture_config()
    evidence = {"plans": [], "plan": deepcopy(controls), "config": config}
    prepare, planner = batches.prepare_sample_inputs, batches.plan_delta
    def capture_inputs(*args, **kwargs):
        result = prepare(*args, **kwargs)
        evidence["source"] = result[0]
        return result
    def capture_plan(actual_config, before, counts, batch_id, jar):
        assert actual_config is config and jar == JAR
        result = planner(actual_config, before, counts, batch_id, jar)
        evidence["plans"].append(result)
        assert result.baseline_counts == counts
        assert all(schema.validate_row(table, row) == row for table, rows in before.items() for row in rows)
        return result
    with patch.object(batches, "prepare_sample_inputs", side_effect=capture_inputs), patch.object(batches, "plan_delta", side_effect=capture_plan), patch.object(batches, "execute", wraps=batches.execute) as recompute:
        evidence["report"] = batches.verify_sample(config, JAR, controls, 3)
        assert recompute.call_count == 4
        assert all(call.kwargs["prefixes"] == ("dwd_", "dws_", "ads_") for call in recompute.call_args_list)
    assert controls == evidence["plan"]
    return evidence


def test_native_report_boundaries_and_artifact_identity(native_run):
    report = native_run["report"]
    assert json.loads(json.dumps(report, allow_nan=False)) == report
    assert report["functional_passed"] and report["status"] == "PASSED"
    assert report["scope"] == "FUNCTIONAL_SAMPLE"
    for flag in ("business_coverage_verified", "actual_ivm_tested", "benchmark_ready", "full_sf_equivalence_verified", "performance_benchmark", "speedup_claimed"):
        assert report[flag] is False
    assert report["execution_mode"] == "LOCAL_DUCKDB_FULL_RECOMPUTE"
    assert report["time_semantics"] == "PIPELINE_CLOCK_DAY_BOUNDARY_SIMULATION"
    assert "not engine CDC" in report["output_comparison"]
    approximate, = report["approximate_local_substitutes"]
    assert approximate["id"] == "A28" and approximate["local_numerical_oracle"] is True
    assert report["artifact_before"] == report["artifact_after"] == java.artifact_fingerprint(native_run["config"], JAR)
    assert report["artifact_unchanged"] and report["business_batch_count"] == 3
    assert report["history_business_counts"] == {group: 12 for group in CHANNELS}
    assert report["coverage_gaps"]


def test_native_noop_clock_batches_and_replay(native_run):
    steps = native_run["report"]["steps"]
    assert [step["name"] for step in steps] == ["history", "batch_1", "batch_2", "batch_3"]
    assert [step["report_as_of"] for step in steps] == ["2003-03-31", "2003-04-01", "2003-04-02", "2003-04-03"]
    assert [step["simulated_current_date"] for step in steps] == ["2003-04-01", "2003-04-02", "2003-04-03", "2003-04-04"]
    assert all(step["simulated_current_timestamp"] == step["simulated_current_date"] + "T00:00:00" for step in steps)
    assert len({step["controls_sha256"] for step in steps}) == 4
    assert steps[0]["source_sha256"] == digest(batches._ordered_state(native_run["source"]))
    for step in steps:
        assert step["status"] == "PASSED" and step["temporal_verified"]
        assert step["source_table_count"] == 36
        assert step["query_count"] == len(step["query_row_counts"]) == len(step["query_changes"]) == 74
        assert step["node_semantics"]["ads_monthly_buyer_reach"]["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
        assert step["node_semantics"]["ads_monthly_buyer_reach"]["assessment_scope"] == "LOCAL_ESTIMATE_VS_EXACT_CARDINALITY"
        for name in ("dwd_recent_store_sales", "dws_recent_customer_items", "ads_recent_customer_top10"):
            assert step["node_semantics"][name]["comparison_status"] == "LOCAL_INVARIANTS_ONLY"
            assert step["query_row_counts"][name] > 0
        assert step["node_semantics"]["dws_recent_customer_items"]["local_invariant_status"] == "PASSED"
        assert step["node_semantics"]["ads_recent_customer_top10"]["local_invariant_status"] == "PASSED"
    for step, delta, kind in zip(steps[1:], native_run["plans"], "IUD"):
        assert step["plan_id"] == delta.plan_id and step["batch_id"] == delta.batch_id
        assert step["delta_physical_counts"] == delta.physical_counts
        assert step["application"] == {"applied": len(delta.operations), "already_after": 0}
        assert step["delta_logical_counts"] == {group: {candidate: int(candidate == kind) for candidate in "IUD"} for group in CHANNELS}
        assert step["snapshot_matched"] and step["preflight_matched"]
    for previous, step in zip(steps, steps[1:]):
        for name, changes in step["query_changes"].items():
            assert step["query_row_counts"][name] - previous["query_row_counts"][name] == changes["inserted"] - changes["deleted"]


def test_actual_default_policy_keeps_legal_zero_delta(plan):
    config = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1, "seed": 43, "example": 1})
    report = batches.verify_sample(config, JAR, {**plan, "expected_warehouses": [1]}, 2)
    assert report["config"] == config.to_dict() and report["business_batch_count"] == 2
    assert all(step["delta_operation_count"] == 0 for step in report["steps"][1:])
    assert all(step["snapshot_matched"] for step in report["steps"][1:])


@pytest.mark.parametrize("example", [1, 12, 13, 100])
def test_public_example_range_is_not_a_second_twelve_root_policy(plan, example):
    config = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 10, "seed": -7, "example": example,
                                  "cdc": {"round_granularity": "hour"}})
    assert batches.validate_sample_request(config, plan, 2) == plan


def test_independent_snapshot_mismatch_rejects_before_source_application(native_run, monkeypatch):
    source = deepcopy(native_run["source"])
    source.pop("income_band")
    monkeypatch.setattr(java, "local_snapshot", Mock(return_value=source))
    apply = Mock(side_effect=AssertionError("Must not apply a mismatching snapshot"))
    monkeypatch.setattr(batches, "apply_source_operations", apply)
    with pytest.raises(ValueError):
        batches.verify_sample(native_run["config"], JAR, native_run["plan"], 1)
    apply.assert_not_called()


def test_native_frozen_replay_is_source_idempotent_without_ivm_claim(native_run):
    from ivmark.data.verify import preflight
    state = native_run["source"]
    with connect() as connection:
        create_inputs(connection)
        batches.load_inputs(connection, state, native_run["plan"])
        for delta in native_run["plans"]:
            before = batches.source_snapshot(connection)
            expected = batches._ordered_state(preflight(before, delta.operations, temporal=True))
            assert batches.apply_source_operations(connection, delta.operations)["applied"] == len(delta.operations)
            assert batches.source_snapshot(connection) == expected
            assert batches._ordered_state(preflight(expected, delta.operations, temporal=True)) == expected
            assert batches.apply_source_operations(connection, delta.operations) == {"applied": 0, "already_after": len(delta.operations)}
            assert batches.source_snapshot(connection) == expected


@pytest.fixture
def source_db(native_run):
    connection = connect()
    create_inputs(connection)
    channel = CHANNELS["store_orders"]
    rows = native_run["source"][channel.line]
    keys = schema.table_specs()[channel.line]["primary_key"]
    first = rows[0]
    sibling = next(row for row in rows if row[keys[0]] == first[keys[0]] and row != first)
    insert_rows(connection, channel.line, [first, sibling])
    head = native_run["source"][channel.head][0]
    insert_rows(connection, channel.head, [head])
    yield connection, channel.line, first, sibling, channel.head, head
    connection.close()


def operation(table, before, after):
    return Operation(table, schema.row_key(table, before if before is not None else after), before, after)


def test_dml_full_composite_key_decimal_roundtrip_and_idempotence(source_db):
    connection, table, first, sibling, _, _ = source_db
    original = batches.source_snapshot(connection)
    columns = [c["name"] for c in schema.table_specs()[table]["columns"] if c["type"].startswith("DECIMAL")]
    assert any(first[name] is not None for name in columns)
    assert all(row[name] is None or type(row[name]) is str for row in original[table] for name in columns)
    after = {**first, "source_sequence": first["source_sequence"] + 100000, "op_type": "U"}
    update = operation(table, first, after)
    assert batches.apply_source_operations(connection, [update]) == {"applied": 1, "already_after": 0}
    assert batches.apply_source_operations(connection, [update]) == {"applied": 0, "already_after": 1}
    assert batches.source_snapshot(connection)[table] == batches._ordered_state({table: [after, sibling]})[table]
    delete = operation(table, after, None)
    assert batches.apply_source_operations(connection, [delete])["applied"] == 1
    assert batches.apply_source_operations(connection, [delete])["already_after"] == 1
    assert batches.source_snapshot(connection)[table] == [sibling]
    insert = operation(table, None, first)
    assert batches.apply_source_operations(connection, [insert])["applied"] == 1
    assert batches.apply_source_operations(connection, [insert])["already_after"] == 1
    assert batches.source_snapshot(connection) == original


@pytest.mark.parametrize("kind", ["I", "U", "D"])
def test_third_state_rolls_back_prior_cross_table_write(source_db, kind):
    connection, table, first, _, head_table, head = source_db
    original = batches.source_snapshot(connection)
    valid = operation(head_table, head, {**head, "source_sequence": head["source_sequence"] + 100000})
    before, after = ({**first, "source_sequence": first["source_sequence"] + value} for value in (200000, 300000))
    conflict = operation(table, None if kind == "I" else before, None if kind == "D" else after)
    with pytest.raises(ValueError, match="third state"): batches.apply_source_operations(connection, [valid, conflict])
    assert batches.source_snapshot(connection) == original
    assert batches.apply_source_operations(connection, [valid])["applied"] == 1


def test_bound_values_are_not_sql_and_duplicate_primary_keys_fail(source_db):
    connection, table, first, _, _, _ = source_db
    after = {**first, "source_null_mask": "x'); DROP TABLE pipeline_clock; --"}
    update = operation(table, first, after)
    assert batches.apply_source_operations(connection, [update])["applied"] == 1
    assert connection.execute("SELECT COUNT(*) FROM pipeline_clock").fetchone()[0] == 1
    insert_rows(connection, table, [after])
    with pytest.raises(ValueError, match="Duplicate source primary key"): batches.apply_source_operations(connection, [update])


@pytest.mark.parametrize("table", ["dwd_store_sales", 's_purchase"; DROP TABLE pipeline_clock; --'])
def test_only_declared_ods_identifiers_are_allowed(source_db, table):
    original = batches.source_snapshot(source_db[0])
    with pytest.raises(ValueError, match="Unknown source"): batches.apply_source_operations(source_db[0], [Operation(table, "[]", None, source_db[2])])
    assert batches.source_snapshot(source_db[0]) == original


def test_changed_key_and_conflicting_operations_roll_back(source_db):
    connection, table, first, _, _, _ = source_db
    original = batches.source_snapshot(connection)
    key = schema.table_specs()[table]["primary_key"][-1]
    with pytest.raises(ValueError, match="primary key"): batches.apply_source_operations(connection, [operation(table, first, {**first, key: first[key] + 1})])
    after = {**first, "source_sequence": first["source_sequence"] + 100000}
    with pytest.raises(ValueError, match="Conflicting operations"): batches.apply_source_operations(connection, [operation(table, first, after), operation(table, after, None)])
    assert batches.source_snapshot(connection) == original


def test_no_post_freeze_date_padding_or_scd_overwrite(source_db, native_run):
    connection = source_db[0]
    original = batches.source_snapshot(connection)
    with pytest.raises(ValueError, match="static"): batches.apply_source_operations(connection, [operation("date_dim", None, native_run["source"]["date_dim"][0])])
    with pytest.raises(ValueError, match="Historical/immutable"): batches.apply_source_operations(connection, [operation("s_item", native_run["source"]["s_item"][0], None)])
    assert batches.source_snapshot(connection) == original


def test_structural_arrays_and_output_multiplicities_not_string_hashes():
    a = batches._freeze((1, ["A", "A", None, [Decimal("1.00")]], {"x": [1, 2]}))
    b = batches._freeze((1, ["A", None, "A", [Decimal("1.00")]], {"x": [1, 2]}))
    assert a != b
    assert a == batches._freeze((1, ["A", "A", None, [Decimal("1.0")]], {"x": [1, 2]}))
    previous, current = {"query": Counter({a: 3, b: 1})}, {"query": Counter({a: 1, b: 2})}
    assert batches.output_changes(previous, current) == {"query": {"inserted": 1, "deleted": 2}}
    assert batches.output_changes(current, current) == {"query": {"inserted": 0, "deleted": 0}}
