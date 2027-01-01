# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Strict independent controls and bounded native source reference evidence."""
from copy import deepcopy
from datetime import date, timedelta
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from ivmark.data import java, schema
from ivmark.data.config import DataConfig
from ivmark.data.model import digest, java_business_number
from ivmark.data.verify import verify_snapshot
from ivmark.workload import verify as local
from ivmark.workload.verify import load_controls, sample_report, prepare_sample_inputs, validate_controls

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples/controls.json"
JAR = ROOT / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar"
DATE_FIELDS = (("clock", "report_as_of"), ("clock", "observed_start"), ("clock", "observed_end"), ("calendar", "start"), ("calendar", "end"))
INTEGER_FIELDS = (("clock", "top_k"), ("clock", "stock_max_age_days"))
PLAN_FIELDS = {None: ("clock", "calendar", "expected_warehouses"),
               "clock": ("report_as_of", "observed_start", "observed_end", "top_k", "stock_max_age_days"), "calendar": ("start", "end")}


@pytest.fixture
def plan():
    return load_controls(EXAMPLE)


def test_example_normalizes_warehouses_and_deep_copies_every_container(plan):
    plan["expected_warehouses"] = [5, 2, 4, 1, 3]
    original = deepcopy(plan)
    normalized = validate_controls(plan)
    assert normalized == {**original, "expected_warehouses": [1, 2, 3, 4, 5]}
    assert validate_controls(normalized) == normalized
    for field in ("clock", "calendar", "expected_warehouses"):
        assert normalized[field] is not plan[field]
        normalized[field].clear()
    assert plan == original


@pytest.mark.parametrize("section", PLAN_FIELDS)
def test_plan_rejects_unknown_fields_without_mutation(plan, section):
    (plan if section is None else plan[section])["unexpected"] = 1
    original = deepcopy(plan)
    with pytest.raises(ValueError): validate_controls(plan)
    assert plan == original


@pytest.mark.parametrize("section,field", [(section, field) for section, fields in PLAN_FIELDS.items() for field in fields])
def test_plan_requires_every_declared_field(plan, section, field):
    del (plan if section is None else plan[section])[field]
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("section", [None, "clock", "calendar"])
@pytest.mark.parametrize("invalid", [None, [], True, "not-an-object"])
def test_plan_requires_objects(plan, section, invalid):
    if section is None: plan = invalid
    else: plan[section] = invalid
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("section,field", DATE_FIELDS)
@pytest.mark.parametrize("invalid", ["2003-02-29", "2003-13-01", "2003-3-01", "20030301", "2003-W09-6", "2003-03-01T00:00:00", " 2003-03-01", "", None, 20030301, True])
def test_plan_rejects_malformed_or_noncanonical_dates(plan, section, field, invalid):
    plan[section][field] = invalid
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("section,field,value", [("calendar", "start", "2003-01-02"), ("calendar", "end", "2003-04-02"), ("calendar", "start", "2004-01-01"), ("clock", "report_as_of", "2002-12-31"), ("clock", "report_as_of", "2003-04-04"), ("clock", "observed_start", "2003-04-04"), ("clock", "observed_end", "2003-03-30")])
def test_calendar_must_encompass_ordered_observation_interval(plan, section, field, value):
    plan[section][field] = value
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("section,field", INTEGER_FIELDS)
@pytest.mark.parametrize("invalid", [True, False, 1.0, "1", None, 1 << 63])
def test_plan_integer_controls_are_strict_and_bounded(plan, section, field, invalid):
    plan[section][field] = invalid
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("section,field,value", [("clock", "top_k", 0), ("clock", "top_k", -1), ("clock", "stock_max_age_days", -1)])
def test_plan_rejects_out_of_domain_integer_controls(plan, section, field, value):
    plan[section][field] = value
    with pytest.raises(ValueError): validate_controls(plan)


@pytest.mark.parametrize("warehouses", [[], None, "1", (1, 2), [1, 1], [5, 1, 5], [0], [-1], [True], [False], [1.0], ["1"], [None], [[]], [1 << 63]])
def test_expected_warehouses_are_unique_positive_integer_list(plan, warehouses):
    plan["expected_warehouses"] = warehouses
    with pytest.raises(ValueError): validate_controls(plan)


def test_plan_accepts_inclusive_dates_and_integer_boundaries(plan):
    for section, field in DATE_FIELDS: plan[section][field] = "2000-02-29"
    plan["clock"].update(top_k=1, stock_max_age_days=0)
    assert validate_controls(plan) == plan
    plan["clock"].update(top_k=(1 << 63) - 1, stock_max_age_days=(1 << 63) - 1)
    assert validate_controls(plan) == plan


def test_load_plan_normalizes_without_changing_file(plan, tmp_path):
    plan["expected_warehouses"].reverse()
    path = tmp_path / "inputs.json"
    text = json.dumps(plan)
    path.write_text(text)
    assert load_controls(path) == validate_controls(plan) and path.read_text() == text


@pytest.mark.parametrize("field", ["top_k", "start", "expected_warehouses"])
def test_load_plan_rejects_duplicate_json_keys_at_every_level(plan, tmp_path, field):
    section = next(section for section, fields in PLAN_FIELDS.items() if field in fields)
    value = (plan if section is None else plan[section])[field]
    member = json.dumps(field) + ": " + json.dumps(value)
    path = tmp_path / "duplicate.json"
    path.write_text(json.dumps(plan).replace(member, member + ", " + member, 1))
    with pytest.raises(ValueError, match=field): load_controls(path)


@pytest.fixture(scope="module")
def native_plan():
    controls = load_controls(EXAMPLE)
    controls["calendar"] = {"start": "2003-01-01", "end": "2003-04-03"}
    controls["expected_warehouses"] = [1, 2, 3]
    return controls


def native_config():
    return DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1, "seed": 42, "example": 3})


@pytest.fixture(scope="module")
def native_artifact():
    assert JAR.is_file(), "Explicit existing JAR required; do not build/download"
    config = native_config()
    artifact = java.artifact_fingerprint(config, JAR)
    metadata = java.metadata(config, JAR)
    yield artifact, metadata
    assert java.artifact_fingerprint(config, JAR) == artifact


@pytest.fixture(scope="module")
def native_inputs(native_plan, native_artifact):
    config = native_config()
    source = java.local_history(config, JAR)
    original = deepcopy(native_plan)
    first, second = prepare_sample_inputs(config, JAR, native_plan), prepare_sample_inputs(config, JAR, native_plan)
    assert native_plan == original
    return source, first, second


@pytest.mark.parametrize("unavailable", ["warehouse", "calendar-before", "calendar-after"])
def test_native_domain_rejected_before_baseline_generation(native_plan, native_artifact, native_inputs, monkeypatch, unavailable):
    plan = deepcopy(native_plan)
    source = native_inputs[0]
    first = date.fromisoformat(min(row["d_date"] for row in source["date_dim"]))
    last = date.fromisoformat(max(row["d_date"] for row in source["date_dim"]))
    if unavailable == "warehouse":
        plan["expected_warehouses"] = [len(source["s_warehouse"]) + 100]
        message = "warehouse"
    elif unavailable == "calendar-before":
        plan["calendar"]["start"] = (first - timedelta(days=1)).isoformat()
        message = "date_dim"
    else:
        plan["calendar"]["end"] = (last + timedelta(days=1)).isoformat()
        message = "date_dim"
    assert validate_controls(plan) == plan
    original = deepcopy(plan)
    generate = Mock(return_value=deepcopy(source))
    monkeypatch.setattr(java, "local_history", generate)
    with pytest.raises(ValueError, match=message): prepare_sample_inputs(native_config(), JAR, plan)
    generate.assert_called_once()
    assert source == native_inputs[0] and plan == original


@pytest.mark.parametrize("damage", ["empty", "missing-table", "duplicate", "unknown-column", "bad-type"])
def test_independent_report_rejects_partial_or_corrupt_history(native_inputs, damage):
    state = deepcopy(native_inputs[0])
    if damage == "empty": state = {table: [] for table in state}
    elif damage == "missing-table": del state["income_band"]
    elif damage == "duplicate": state["s_warehouse"].append(deepcopy(state["s_warehouse"][0]))
    elif damage == "unknown-column": state["s_warehouse"][0]["unexpected"] = 1
    else: state["s_warehouse"][0]["wrhs_warehouse_sq_ft"] = True
    before = deepcopy(state)
    report = sample_report(state)
    assert report["source_errors"] and report["fk_closure_status"] == "REJECTED"
    assert report["temporal_report"]["status"] == "BLOCKED" and not report["business_coverage_verified"]
    assert state == before


def test_native_preparation_is_deterministic_and_report_hashes_are_real(native_inputs, native_plan, native_artifact):
    _, (first, report), (second, again) = native_inputs
    assert first == second
    assert {k: v for k, v in report.items() if k != "preparation_seconds"} == {k: v for k, v in again.items() if k != "preparation_seconds"}
    assert report["controls"] == validate_controls(native_plan) and report["controls"] is not native_plan
    assert report["controls_sha256"] == digest(report["controls"])
    assert report["source_sha256"] == digest(first)
    assert report["artifact"] == native_artifact[0]
    assert report["artifact"]["jar_sha256"] == java._sha(JAR)
    assert report["artifact"]["schema_sha256"] == java._sha(schema._SCHEMA_PATH)
    assert not any("lineage" in key for key in report["artifact"])
    assert report["preparation_seconds"] >= 0


def test_native_base_and_prepared_states_pass_all_pk_fk_and_temporal_gates(native_inputs):
    for state in (native_inputs[0], native_inputs[1][0], native_inputs[2][0]):
        assert len(state) == 36 and set(state) == set(schema.table_specs())
        assert verify_snapshot(state, temporal=True, raise_on_error=True) == []
        assert all(len({schema.row_key(table, row) for row in rows}) == len(rows) for table, rows in state.items())


def test_native_calendar_and_declared_warehouse_keys_are_complete(native_inputs, native_plan):
    state, report = native_inputs[1]
    start, end = (date.fromisoformat(native_plan["calendar"][key]) for key in ("start", "end"))
    dates = {(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)}
    selected = [row for row in state["date_dim"] if row["d_date"] in dates]
    assert {row["d_date"] for row in selected} == dates and len(selected) == len(dates)
    assert all(row["d_date_sk"] == (date.fromisoformat(row["d_date"]) - date(1970, 1, 1)).days + 2440588 for row in selected)
    assert set(native_plan["expected_warehouses"]) <= {java_business_number(row["wrhs_warehouse_id"]) for row in state["s_warehouse"]}
    assert report["reference_checks"] == {"calendar_dates": len(dates), "expected_warehouses": 3, "source_rows_added": 0}


def test_native_preparation_preserves_every_sample_row_and_extra_date(native_inputs, native_plan):
    source, (prepared, report), _ = native_inputs
    assert prepared == source
    extra = [row for row in source["date_dim"] if not native_plan["calendar"]["start"] <= row["d_date"] <= native_plan["calendar"]["end"]]
    assert extra and all(row in prepared["date_dim"] for row in extra)
    assert report["reference_checks"]["source_rows_added"] == 0
    assert report["sample_report"]["records"] == sum(map(len, source.values()))


def test_native_reference_completion_does_not_certify_business_fact_coverage(native_inputs):
    for _, report in native_inputs[1:]:
        assert report["scope"] == "FUNCTIONAL_SAMPLE" and not report["business_coverage_verified"]
        assert report["sample_report"]["fk_closure_status"] == "VERIFIED_SAMPLE_ONLY"
        assert not report["sample_report"]["full_sf_equivalence_verified"] and report["coverage_note"]


def test_prepared_inputs_load_sources_and_controls_without_dwd_injection(native_inputs):
    state, report = native_inputs[1]
    with local.connect() as connection:
        local.create_inputs(connection)
        local.load_inputs(connection, state, report["controls"])
        assert not local.control_errors(connection) and not local.source_errors(connection)
        workload = local.load_workload()
        local.execute(connection, workload["queries"], workload["waves"])
        assert not local.output_errors(connection)
        assert connection.execute("SELECT COUNT(*) FROM pipeline_clock").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM pipeline_expected_warehouses").fetchone()[0] == 3
        with pytest.raises(ValueError, match="empty source"): local.load_inputs(connection, state, report["controls"])


def test_input_loading_rolls_back_partial_sources_and_clock(native_inputs):
    state, report = native_inputs[1]
    bad = deepcopy(state)
    bad["time_dim"][0]["t_time_sk"] = "not-an-integer"
    with local.connect() as connection:
        local.create_inputs(connection)
        before = connection.execute("SELECT * FROM pipeline_clock").fetchall()
        with pytest.raises(Exception): local.load_inputs(connection, bad, report["controls"])
        assert all(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0] == 0 for table in schema.table_specs())
        assert connection.execute("SELECT * FROM pipeline_clock").fetchall() == before


@pytest.fixture
def native_database(native_inputs):
    state, report = native_inputs[1]
    connection = local.connect()
    local.create_inputs(connection)
    local.load_inputs(connection, state, report["controls"])
    yield connection, state
    connection.close()


def test_source_gate_accepts_native_snapshot_masks_and_checks_domains(native_database):
    connection, state = native_database
    mask = json.loads(state["s_category"][0]["source_null_mask"])
    assert "s_category_INVALID_NULL_MASK" not in local.source_errors(connection)
    mask["table"] = "STORE"
    connection.execute("UPDATE s_category SET source_null_mask=?", [json.dumps(mask)])
    assert "s_category_INVALID_NULL_MASK" in local.source_errors(connection)


def test_source_gate_checks_effective_days_not_timestamp_strings(native_database):
    connection, state = native_database
    connection.execute("UPDATE s_web_page SET effective_from_raw=SUBSTR(effective_from_raw,1,10) || 'T00:00:00'")
    assert "s_web_page_SCD_DOMAIN" not in local.source_errors(connection)
    business_id = state["s_web_page"][0]["wpag_web_page_id"]
    for version, hour in ((99, "01"), (100, "02")):
        connection.execute(f"INSERT INTO s_web_page SELECT * REPLACE ({version} AS source_version, '2003-03-20T{hour}:00:00' AS effective_from_raw, NULL AS source_valid_to_raw) FROM s_web_page WHERE wpag_web_page_id=? LIMIT 1", [business_id])
    assert "s_web_page_SCD_SAME_DAY" in local.source_errors(connection)


def test_source_gate_keeps_tombstone_attribute_snapshot_identity(native_database):
    connection, state = native_database
    key = state["s_item"][0]
    connection.execute("UPDATE s_item SET op_type='D' WHERE item_item_id=? AND source_version=?", [key["item_item_id"], key["source_version"]])
    assert not any(error.startswith("s_product_MISSING_FK_s_item") for error in local.source_errors(connection))
