# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Local reference and consumers use the same engine-neutral semantic rules."""
from copy import deepcopy
from datetime import date

import pytest

from ivmark.workload.validation import validate_node, validate_local_invariant
from ivmark.workload import verify


@pytest.mark.parametrize("estimate,status", [(6, "APPROXIMATE_WITHIN_TOLERANCE"), (7, "BAG_DIFFERENT")])
def test_cdc_approximate_oracle_is_separate_from_bag_equality(estimate, status):
    node = {"result_semantics": "approximate"}
    exact = [{"channel": "store", "month_start": "2026-12-01", "named_line_count": 10,
              "anonymous_line_count": 0, "exact_buyers": 5}]
    left = [{k: v for k, v in exact[0].items() if k != "exact_buyers"} | {"approximate_buyers": estimate}]
    report = validate_node(node, left, left, oracle=exact)
    assert report["comparison_status"] == status  # Self-equality cannot bypass accuracy.
    assert report["errors"][0]["left_absolute_error"] == estimate - 5
    missing = validate_node(node, left, left)
    assert missing["comparison_status"] == "NOT_COMPARABLE" and missing["reason"] == "MISSING_EXACT_ORACLE"


def test_cdc_clock_node_does_not_receive_raw_bag_verdict():
    report = validate_node({"result_semantics": "wall-clock-dependent"}, [{"value": 1}], [{"value": 1}])
    assert report["comparison_status"] == "NOT_COMPARABLE"
    assert report["reason"] == "UNALIGNED_WALL_CLOCK_OR_SNAPSHOT"


def test_local_reference_dispatch_checks_empty_exact_oracle_and_simulated_invariants(monkeypatch):
    monkeypatch.setattr(verify, "_fetch", lambda connection, name: [])
    monkeypatch.setattr(verify, "_exact_buyers", lambda connection: [])
    report = verify.local_semantics(None)
    assert len(report) == 74
    approximate = report["ads_monthly_buyer_reach"]
    assert approximate["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert approximate["assessment_scope"] == "LOCAL_ESTIMATE_VS_EXACT_CARDINALITY"
    for name in ("dwd_recent_store_sales", "dws_recent_customer_items", "ads_recent_customer_top10"):
        assert report[name]["comparison_status"] == "LOCAL_INVARIANTS_ONLY"
    assert report["ads_recent_customer_top10"]["local_invariant_status"] == "PASSED"
    assert report["dws_recent_customer_items"]["local_invariant_status"] == "PASSED"


@pytest.mark.parametrize("name,source,rows,candidates", [
    ("ads_order_item_collections", "dws_sales_lines",
     [{"channel": "store", "order_id": 1, "preview_item_id": "foreign"}],
     [{"channel": "store", "order_id": 1, "item_id": "A"}]),
    ("ads_channel_month", "dws_channel_day",
     [{"channel": "store", "month_start": "2003-03-01", "peak_day_order_count": 2,
       "peak_order_date": "2003-03-02"}],
     [{"channel": "store", "sold_date": "2003-03-01", "order_count": 2},
      {"channel": "store", "sold_date": "2003-03-02", "order_count": 1}]),
])
def test_local_reference_rejects_illegal_selection_before_success(monkeypatch, name, source, rows, candidates):
    inputs = {name: rows, source: candidates}
    monkeypatch.setattr(verify, "_fetch", lambda connection, table: inputs.get(table, []))
    monkeypatch.setattr(verify, "_exact_buyers", lambda connection: [])
    with pytest.raises(ValueError, match=name):
        verify.local_semantics(None)


def test_local_invariant_never_requires_fabricated_clock_binding():
    node = {"result_semantics": "unordered-array-membership"}
    rows = [{"customer_id": "c", "item_ids": ["a"], "order_count": 1, "line_count": 1, "unknown_item_count": 0}]
    assert validate_local_invariant(node, rows) == {"invariant_status": "PASSED"}
    assert validate_node(node, rows, rows)["comparison_status"] == "SEMANTICALLY_VALID"
    assert validate_local_invariant(node, [{**rows[0], "item_ids": ["a", "a"]}])["invariant_status"] == "FAILED"


@pytest.fixture
def toy_buyers():
    # No Java, source generator or IVM: a tiny independently known full-recompute input.
    connection = verify.connect()
    try:
        connection.execute("CREATE TEMP TABLE dws_sales_lines (channel VARCHAR, sold_date DATE, buyer_sk BIGINT)")
        connection.executemany("INSERT INTO dws_sales_lines VALUES (?, ?, ?)", [
            ("store", "2026-01-01", 1), ("store", "2026-01-02", 1),
            ("store", "2026-01-03", 2), ("store", "2026-01-03", None),
            ("web", "2026-01-01", 1), ("web", "2026-01-01", 1),
            ("store", "2026-02-01", 1), ("catalog", "2026-02-01", None),
            ("store", None, 3), ("store", None, 3), ("store", None, None),
            (None, "2026-01-01", 1), (None, "2026-01-02", 1),
        ])
        yield connection
    finally:
        connection.close()


def test_exact_buyers_uses_known_deduped_channel_month_and_null_groups(toy_buyers):
    rows = verify._exact_buyers(toy_buyers)
    assert all(set(row) == {"channel", "month_start", "named_line_count", "anonymous_line_count", "exact_buyers"}
               for row in rows)
    assert {(r["channel"], r["month_start"]):
            (r["named_line_count"], r["anonymous_line_count"], r["exact_buyers"]) for r in rows} == {
        ("store", date(2026, 1, 1)): (3, 1, 2),
        ("web", date(2026, 1, 1)): (2, 0, 1),
        ("store", date(2026, 2, 1)): (1, 0, 1),
        ("catalog", date(2026, 2, 1)): (0, 1, 0),
        ("store", None): (2, 1, 1),
        (None, date(2026, 1, 1)): (2, 0, 1),
    }
    toy_buyers.execute("DELETE FROM dws_sales_lines")
    assert verify._exact_buyers(toy_buyers) == []


@pytest.mark.parametrize("damage", [None, "over_threshold", "zero_truth", "negative", "count", "missing_group", "legacy_reference"])
def test_local_estimator_checks_real_exact_cardinality_without_claiming_ivm(monkeypatch, toy_buyers, damage):
    exact = verify._exact_buyers(toy_buyers)
    estimates = [{k: v for k, v in row.items() if k != "exact_buyers"} |
                 {"approximate_buyers": row["exact_buyers"]} for row in exact]
    target = next(row for row in estimates if row["channel"] == "store" and row["month_start"] == date(2026, 1, 1))
    target["approximate_buyers"] = 3  # Absolute floor permits one buyer of error at small truth.
    if damage == "over_threshold":
        target["approximate_buyers"] = 4
    elif damage == "zero_truth":
        next(row for row in estimates if row["channel"] == "catalog")["approximate_buyers"] = 1
    elif damage == "negative":
        target["approximate_buyers"] = -1
    elif damage == "count":
        target["named_line_count"] += 1
    elif damage == "missing_group":
        estimates.remove(target)
    elif damage == "legacy_reference":
        monkeypatch.setattr(verify, "_exact_buyers", lambda connection: deepcopy(estimates))
    monkeypatch.setattr(verify, "_fetch", lambda connection, table:
                        deepcopy(estimates) if table == "ads_monthly_buyer_reach" else [])
    if damage is not None:
        with pytest.raises(ValueError, match="ads_monthly_buyer_reach"):
            verify.local_semantics(toy_buyers)
        return
    original = verify.validate_node
    observed = []
    def validate(node, left, right, **kwargs):
        if node["result_semantics"] == "approximate":
            observed.append((left, right, kwargs["oracle"]))
        return original(node, left, right, **kwargs)
    monkeypatch.setattr(verify, "validate_node", validate)
    result = verify.local_semantics(toy_buyers)["ads_monthly_buyer_reach"]
    assert observed == [(estimates, estimates, exact)]
    assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert result["assessment_scope"] == "LOCAL_ESTIMATE_VS_EXACT_CARDINALITY"
    assert result["validator"] == "APPROXIMATE_SEPARATE_ORACLE"
