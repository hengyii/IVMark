# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from datetime import date
from decimal import Decimal

import pytest

from ivmark.workload.validation import validate_local_invariant, validate_node


CLOCK = {"timezone": "UTC", "evaluation_time": "2026-12-01T12:00:00Z", "source_snapshot": "frozen-source"}
CLOCKS = {"left": CLOCK, "right": CLOCK}
CUSTOMER = {"customer_id": 1, "order_count": 1, "line_count": 2,
            "unknown_item_count": 0, "item_ids": [1, 2]}
EXACT = {"channel": "store", "month_start": "2026-12-01", "named_line_count": 10,
         "anonymous_line_count": 0, "exact_buyers": 5}
APPROX = {key: value for key, value in EXACT.items() if key != "exact_buyers"}
APPROX["approximate_buyers"] = EXACT["exact_buyers"]


def test_exact_comparison_preserves_duplicates_and_nulls():
    assert validate_node({}, [{"x": 1}] * 2, [{"x": 1}])["comparison_status"] == "BAG_DIFFERENT"
    assert validate_node({}, [{"x": None}], [{"x": None}])["comparison_status"] == "BAG_EQUAL"


def test_unordered_membership_not_array_order():
    result = validate_node({"result_semantics": "unordered-array-membership"}, [CUSTOMER],
                           [{**CUSTOMER, "item_ids": [2, 1]}], clocks=CLOCKS)
    assert result["comparison_status"] == "SEMANTICALLY_VALID"


@pytest.mark.parametrize("change", [{"item_ids": [1, 1]}, {"item_ids": [1, None]},
                                    {"customer_id": None}, {"order_count": True},
                                    {"unknown_item_count": 3}])
def test_invalid_collections_are_rejected(change):
    result = validate_node({"result_semantics": "unordered-array-membership"},
                           [CUSTOMER], [{**CUSTOMER, **change}], clocks=CLOCKS)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("semantics", ["wall-clock-dependent", "unordered-array-membership", "tie-permitted-top-k"])
def test_unaligned_clocks_remain_unverified(semantics):
    if semantics == "wall-clock-dependent":
        assert validate_node({"result_semantics": semantics})["comparison_status"] == "NOT_COMPARABLE"
    else:
        assert validate_node({"result_semantics": semantics}, [], [],
                             candidates={"left": [], "right": []})["comparison_status"] == "SEMANTICALLY_VALID"
    clocks = {"left": dict(CLOCK), "right": dict(CLOCK)}
    clocks["right"]["source_snapshot"] = "other-source"
    assert validate_node({"result_semantics": semantics}, clocks=clocks)["comparison_status"] == "NOT_COMPARABLE"


@pytest.mark.parametrize("semantics", ["exact", "unordered-array-membership", "tie-permitted-top-k"])
@pytest.mark.parametrize("field", ["source_snapshot", "evaluation_time", "control_snapshot"])
def test_explicit_simulation_bindings_cannot_hide_input_mismatches(semantics, field):
    stamp = {**CLOCK, "control_snapshot": "frozen-controls"}
    clocks = {"left": stamp, "right": {**stamp, field: "different"}}
    result = validate_node({"result_semantics": semantics}, [], [], clocks=clocks,
                           candidates={"left": [], "right": []})
    assert result["comparison_status"] == "NOT_COMPARABLE"


def test_missing_control_binding_on_one_side_is_not_comparable():
    clocks = {"left": {**CLOCK, "control_snapshot": "frozen-controls"}, "right": CLOCK}
    assert validate_node({}, [], [], clocks=clocks)["comparison_status"] == "NOT_COMPARABLE"


def test_permitted_ties_may_choose_different_customers():
    candidates = [{**CUSTOMER, "customer_id": n} for n in range(12)]
    a = [{**row, "customer_rank": n + 1} for n, row in enumerate(candidates[:10])]
    b = [{**row, "customer_rank": n + 1} for n, row in enumerate(candidates[2:])]
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, a, b, clocks=CLOCKS,
                           candidates={"left": candidates, "right": candidates})
    assert result["comparison_status"] == "SEMANTICALLY_VALID"
    b[0]["customer_rank"] = True
    assert validate_node({"result_semantics": "tie-permitted-top-k"}, a, b, clocks=CLOCKS,
                         candidates={"left": candidates, "right": candidates})["comparison_status"] == "COMPARE_FAILED"


def test_topk_cannot_omit_a_higher_count_customer():
    candidates = [{**CUSTOMER, "customer_id": n} for n in range(11)]
    candidates[-1] = {**CUSTOMER, "customer_id": 10, "order_count": 2}
    selected = [{**row, "customer_rank": n + 1} for n, row in enumerate(candidates[:10])]
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, selected, selected, clocks=CLOCKS,
                           candidates={"left": candidates, "right": candidates})
    assert result["comparison_status"] == "COMPARE_FAILED"


def test_approximation_needs_oracle_and_uses_approved_default_tolerance():
    node = {"result_semantics": "approximate"}
    missing = validate_node(node, [APPROX], [APPROX], bag_difference=0)
    assert missing["comparison_status"] == "NOT_COMPARABLE"
    assert missing["reason"] == "MISSING_EXACT_ORACLE"
    result = validate_node(node, [APPROX], [APPROX], oracle=[EXACT])
    assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert Decimal(str(result["errors"][0]["left_relative_error"])) == 0
    assert validate_node(node, [APPROX], [APPROX], oracle=[EXACT],
                         tolerance=0)["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"


@pytest.mark.parametrize("estimate", ["NaN", "Infinity", -1])
def test_nonfinite_or_negative_cardinality_is_not_certified(estimate):
    result = validate_node({"result_semantics": "approximate"}, [{**APPROX, "approximate_buyers": estimate}],
                           [APPROX], oracle=[EXACT])
    assert result["comparison_status"] == "COMPARE_FAILED"


ARBITRARY_NODE = {"name": "ads_order_item_collections", "result_semantics": "arbitrary-member"}
ARGMAX_NODE = {"name": "ads_channel_month", "result_semantics": "tie-permitted-argmax"}


def order_collection(items, *, channel="store", order=1, preview="A"):
    known = [item for item in items if item is not None]
    return {"channel": channel, "order_id": order, "line_count": len(items),
            "known_item_count": len(known), "unknown_item_count": len(items) - len(known),
            "item_ids": sorted(known), "distinct_item_ids": sorted(set(known)),
            "preview_item_id": preview}


def channel_month(*, channel="store", month=date(2003, 3, 1), orders=5,
                  peak=2, selected=date(2003, 3, 1)):
    gross = Decimal(orders * 10)
    return {"channel": channel, "month_start": month, "order_count": orders,
            "gross_known": gross, "gross_unknown": 0, "gross_total": gross,
            "refund_known": Decimal(0), "refund_unknown": 0, "refund_total": Decimal(0),
            "net_known": gross, "net_total": gross,
            "peak_day_order_count": peak, "peak_order_date": selected}


@pytest.fixture(params=["arbitrary-member", "tie-permitted-argmax"])
def selection_case(request, argmax_case):
    if request.param == "arbitrary-member":
        groups = [("store", 1, ["A", "A", "B", None], "A"),
                  ("store", 2, ["C"], "C"), ("web", 1, ["W"], "W"),
                  ("store", 3, [None, None], None)]
        candidates = [{"channel": channel, "order_id": order, "item_id": item}
                      for channel, order, items, _ in groups for item in items]
        rows = [order_collection(items, channel=channel, order=order, preview=preview)
                for channel, order, items, preview in groups]
        return ARBITRARY_NODE, candidates, rows
    return argmax_case


@pytest.fixture
def argmax_case():
    candidates = [
        {"channel": "store", "sold_date": date(2003, 3, day), "order_count": count}
        for day, count in ((1, 2), (2, 2), (3, 1))
    ] + [{"channel": "store", "sold_date": date(2003, 2, 10), "order_count": 3},
         {"channel": "web", "sold_date": date(2003, 3, 4), "order_count": 4},
         {"channel": "web", "sold_date": date(2003, 2, 20), "order_count": 1}]
    rows = [channel_month(),
            channel_month(month=date(2003, 2, 1), orders=3, peak=3, selected=date(2003, 2, 10)),
            channel_month(channel="web", orders=4, peak=4, selected=date(2003, 3, 4)),
            channel_month(channel="web", month=date(2003, 2, 1), orders=1,
                          peak=1, selected=date(2003, 2, 20))]
    return ARGMAX_NODE, candidates, rows


def selection_compare(node, candidates, left, right, **kwargs):
    return validate_node(node, left, right,
                         candidates={"left": candidates, "right": candidates}, **kwargs)


@pytest.mark.parametrize("binding", [None, {}, "left-only", "right-only", "left-null", "right-null"])
def test_selection_requires_both_upstream_inputs_even_for_identical_results(selection_case, binding):
    node, candidates, rows = selection_case
    inputs = {"left-only": {"left": candidates}, "right-only": {"right": candidates},
              "left-null": {"left": None, "right": candidates},
              "right-null": {"left": candidates, "right": None}}
    result = validate_node(node, rows, rows, candidates=inputs[binding] if isinstance(binding, str) else binding,
                           clocks=CLOCKS, bag_difference=0)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "MISSING_SELECTION_INPUT"


@pytest.mark.parametrize("mutation", ["delete", "duplicate", "wrong-channel", "wrong-group", "wrong-value"])
def test_selection_upstream_alignment_is_a_bag_not_a_set_or_clock_claim(selection_case, mutation):
    node, candidates, rows = selection_case
    right = [dict(row) for row in candidates]
    if mutation == "delete":
        right.pop(0)
    elif mutation == "duplicate":
        right.append(dict(right[0]))
    else:
        field = {"wrong-channel": "channel", "wrong-group": "order_id", "wrong-value": "item_id"}[mutation]
        value = {"wrong-channel": "catalog", "wrong-group": 99, "wrong-value": "foreign"}[mutation]
        if node == ARGMAX_NODE:
            field = {"wrong-channel": "channel", "wrong-group": "sold_date", "wrong-value": "order_count"}[mutation]
            value = {"wrong-channel": "catalog", "wrong-group": date(2003, 4, 1), "wrong-value": 99}[mutation]
        right[0][field] = value
    result = validate_node(node, rows, rows, clocks=CLOCKS, bag_difference=0,
                           candidates={"left": candidates, "right": right})
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "UNALIGNED_SELECTION_INPUT"


def test_selection_candidate_iterators_are_reused_without_losing_groups(selection_case):
    node, candidates, rows = selection_case
    inputs = {"left": iter(candidates), "right": iter(candidates)}
    result = validate_node(node, rows, rows, candidates=inputs)
    assert result["comparison_status"] == "SEMANTICALLY_VALID"
    assert result["selection_coverage"] == {"group_count": 4, "multiple_candidate_groups": 1}
    result = validate_node(node, [], [], candidates={"left": iter(candidates), "right": iter(candidates)})
    assert result["comparison_status"] == "COMPARE_FAILED"


def test_selection_candidate_and_output_row_order_are_irrelevant(selection_case):
    node, candidates, rows = selection_case
    result = validate_node(node, rows, list(reversed(rows)),
                           candidates={"left": candidates, "right": list(reversed(candidates))})
    assert result["comparison_status"] == "SEMANTICALLY_VALID"


def test_selection_legitimate_disagreement_keeps_existing_payload_exact(selection_case):
    node, candidates, rows = selection_case
    right = [dict(row) for row in rows]
    field, alternate = (("preview_item_id", "B") if node == ARBITRARY_NODE
                        else ("peak_order_date", date(2003, 3, 2)))
    right[0][field] = alternate
    assert right[0][field] != rows[0][field]
    result = selection_compare(node, candidates, rows, right, bag_difference=1)
    assert result["comparison_status"] == "SEMANTICALLY_VALID"
    for selected in (rows, right):
        invariant = validate_local_invariant(node, selected, candidates=candidates)
        assert invariant["invariant_status"] == "PASSED"
        assert invariant["selection_coverage"] == {"group_count": 4, "multiple_candidate_groups": 1}


@pytest.mark.parametrize("side", ["left", "right", "both"])
@pytest.mark.parametrize("mutation", ["missing", "duplicate", "extra"])
def test_selection_missing_duplicate_and_foreign_groups_are_invalid(selection_case, side, mutation):
    node, candidates, rows = selection_case
    bad = [dict(row) for row in rows]
    if mutation == "missing":
        bad.pop()
    elif mutation == "duplicate":
        bad.append(dict(bad[0]))
    else:
        bad.append({**bad[0], "channel": "catalog"})
    left, right = (bad if side in ("left", "both") else rows,
                   bad if side in ("right", "both") else rows)
    assert selection_compare(node, candidates, left, right)["comparison_status"] == "COMPARE_FAILED"
    assert validate_local_invariant(node, bad, candidates=candidates)["invariant_status"] == "FAILED"


def test_selection_upstream_from_other_groups_cannot_be_bound_to_the_result(selection_case):
    node, candidates, rows = selection_case
    # The two input bags agree with each other, but neither supports these outputs.
    foreign = [{**row, "channel": "catalog"} for row in candidates]
    assert selection_compare(node, foreign, rows, rows)["comparison_status"] == "COMPARE_FAILED"
    assert validate_local_invariant(node, rows, candidates=foreign)["invariant_status"] == "FAILED"


def test_selection_output_rows_cannot_substitute_for_the_declared_upstream(selection_case):
    node, _, rows = selection_case
    assert selection_compare(node, rows, rows, rows)["comparison_status"] == "COMPARE_FAILED"
    assert validate_local_invariant(node, rows, candidates=rows)["invariant_status"] == "FAILED"


def test_local_selection_without_upstream_cannot_claim_coverage(selection_case):
    node, _, rows = selection_case
    result = validate_local_invariant(node, rows)
    assert result["invariant_status"] == "FAILED"
    assert "selection_coverage" not in result


@pytest.mark.parametrize("field", ["source_snapshot", "evaluation_time", "control_snapshot", "timezone"])
def test_selection_candidate_alignment_does_not_override_explicit_clock_bindings(selection_case, field):
    node, candidates, rows = selection_case
    stamp = {**CLOCK, "control_snapshot": "frozen-controls"}
    result = selection_compare(node, candidates, rows, rows,
                               clocks={"left": stamp, "right": {**stamp, field: "different"}})
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "UNALIGNED_WALL_CLOCK_OR_SNAPSHOT"


@pytest.mark.parametrize("selection", [None, "C", "W", "not-in-input"])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_arbitrary_member_ignores_null_and_cannot_cross_order_or_channel(selection, side):
    candidates = [{"channel": channel, "order_id": order, "item_id": item}
                  for channel, order, item in [("store", 1, None), ("store", 1, "A"),
                                                ("store", 1, "B"), ("store", 2, "C"),
                                                ("web", 1, "W")]]
    rows = [order_collection([None, "A", "B"]), order_collection(["C"], order=2, preview="C"),
            order_collection(["W"], channel="web", preview="W")]
    bad = [{**rows[0], "preview_item_id": selection}, *rows[1:]]
    assert selection_compare(ARBITRARY_NODE, candidates,
                             bad if side in ("left", "both") else rows,
                             bad if side in ("right", "both") else rows,
                             bag_difference=0)["comparison_status"] == "COMPARE_FAILED"
    assert validate_local_invariant(ARBITRARY_NODE, bad, candidates=candidates)["invariant_status"] == "FAILED"


def test_arbitrary_member_delete_selected_item_invalidates_stale_choice():
    candidates = [{"channel": "store", "order_id": 1, "item_id": item} for item in ("A", "B", None)]
    before = [order_collection(["A", "B", None])]
    assert selection_compare(ARBITRARY_NODE, candidates, before, before)["comparison_status"] == "SEMANTICALLY_VALID"
    remaining = candidates[1:]
    stale = [order_collection(["B", None], preview="A")]
    valid = [order_collection(["B", None], preview="B")]
    assert selection_compare(ARBITRARY_NODE, remaining, stale, valid)["comparison_status"] == "COMPARE_FAILED"
    assert selection_compare(ARBITRARY_NODE, remaining, valid, valid)["comparison_status"] == "SEMANTICALLY_VALID"


def test_arbitrary_member_duplicate_deletion_keeps_one_supporting_copy():
    candidates = [{"channel": "store", "order_id": 1, "item_id": item} for item in ("A", "A", "B")]
    remaining = candidates[1:]
    rows = [order_collection(["A", "B"], preview="A")]
    assert selection_compare(ARBITRARY_NODE, remaining, rows, rows)["comparison_status"] == "SEMANTICALLY_VALID"
    assert validate_local_invariant(ARBITRARY_NODE, rows, candidates=remaining)["selection_coverage"] == {
        "group_count": 1, "multiple_candidate_groups": 1}


@pytest.mark.parametrize("items,preview,multiple", [
    ([None, "A", None], "A", 0), ([None, None], None, 0),
    (["A", "A", None], "A", 0), ([None, "A", "A", "B"], "B", 1),
    ([""], "", 0),
])
def test_arbitrary_member_coverage_counts_distinct_nonnull_items(items, preview, multiple):
    candidates = [{"channel": "store", "order_id": 1, "item_id": item} for item in items]
    rows = [order_collection(items, preview=preview)]
    assert selection_compare(ARBITRARY_NODE, candidates, rows, rows)["comparison_status"] == "SEMANTICALLY_VALID"
    result = validate_local_invariant(ARBITRARY_NODE, rows, candidates=candidates)
    assert result["invariant_status"] == "PASSED"
    assert result["selection_coverage"] == {"group_count": 1, "multiple_candidate_groups": multiple}


def test_arbitrary_member_all_null_group_cannot_borrow_nonnull_item():
    candidates = [{"channel": "store", "order_id": order, "item_id": item}
                  for order, item in ((1, None), (1, None), (2, "A"))]
    rows = [order_collection([None, None], preview=None), order_collection(["A"], order=2)]
    bad = [{**rows[0], "preview_item_id": "A"}, rows[1]]
    assert selection_compare(ARBITRARY_NODE, candidates, rows, rows)["comparison_status"] == "SEMANTICALLY_VALID"
    assert selection_compare(ARBITRARY_NODE, candidates, rows, bad)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("selected,peak", [
    (date(2003, 3, 3), 2), (date(2003, 3, 3), 1),
    (date(2003, 2, 10), 2), (date(2003, 3, 4), 2), (date(2003, 4, 1), 2),
    (None, 2), (date(2003, 3, 1), 1), (date(2003, 3, 1), 3),
])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_argmax_rejects_lower_foreign_or_missing_dates_and_forged_peak(argmax_case, selected, peak, side):
    node, candidates, rows = argmax_case
    bad = [{**rows[0], "peak_order_date": selected, "peak_day_order_count": peak}, *rows[1:]]
    assert selection_compare(node, candidates, bad if side in ("left", "both") else rows,
                             bad if side in ("right", "both") else rows,
                             bag_difference=0)["comparison_status"] == "COMPARE_FAILED"
    assert validate_local_invariant(node, bad, candidates=candidates)["invariant_status"] == "FAILED"


@pytest.mark.parametrize("days,multiple", [
    ([(1, 2), (2, 1)], 0), ([(1, 2), (1, 2), (2, 1)], 0),
    ([(1, 2), (2, 2), (3, 1)], 1),
])
def test_argmax_coverage_counts_only_distinct_dates_tied_at_the_maximum(days, multiple):
    candidates = [{"channel": "store", "sold_date": date(2003, 3, day), "order_count": count}
                  for day, count in days]
    rows = [channel_month(orders=sum(count for _, count in days))]
    assert selection_compare(ARGMAX_NODE, candidates, rows, rows)["comparison_status"] == "SEMANTICALLY_VALID"
    result = validate_local_invariant(ARGMAX_NODE, rows, candidates=candidates)
    assert result["invariant_status"] == "PASSED"
    assert result["selection_coverage"] == {"group_count": 1, "multiple_candidate_groups": multiple}


@pytest.mark.parametrize("node", [ARBITRARY_NODE, ARGMAX_NODE])
def test_empty_selection_inputs_pass_without_claiming_multiple_candidates(node):
    assert selection_compare(node, [], [], [])["comparison_status"] == "SEMANTICALLY_VALID"
    result = validate_local_invariant(node, [], candidates=[])
    assert result["invariant_status"] == "PASSED"
    assert result["selection_coverage"] == {"group_count": 0, "multiple_candidate_groups": 0}
    assert selection_compare(node, [], [], [{}])["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field,value", [
    ("line_count", 5), ("known_item_count", 4), ("unknown_item_count", 2),
    ("item_ids", ["A", "B"]), ("distinct_item_ids", ["A"]),
])
def test_arbitrary_choice_does_not_relax_existing_arrays_or_statistics(field, value):
    candidates = [{"channel": "store", "order_id": 1, "item_id": item} for item in ("A", "A", "B", None)]
    left = [order_collection(["A", "A", "B", None])]
    right = [{**left[0], "preview_item_id": "B", field: value}]
    assert selection_compare(ARBITRARY_NODE, candidates, left, right,
                             bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field,value", [
    ("order_count", 6), ("gross_known", Decimal(51)), ("gross_unknown", 1), ("gross_total", None),
    ("refund_known", Decimal(1)), ("refund_unknown", 1), ("refund_total", None),
    ("net_known", Decimal(49)), ("net_total", None),
])
def test_argmax_tie_does_not_relax_any_existing_monthly_statistic(field, value):
    candidates = [{"channel": "store", "sold_date": date(2003, 3, day), "order_count": count}
                  for day, count in ((1, 2), (2, 2), (3, 1))]
    left = [channel_month()]
    right = [{**left[0], "peak_order_date": date(2003, 3, 2), field: value}]
    assert selection_compare(ARGMAX_NODE, candidates, left, right,
                             bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("tolerance", [True, False, -1, float("inf"), float("nan")])
def test_invalid_tolerance_is_not_a_validation_bypass(tolerance):
    result = validate_node({"result_semantics": "approximate"}, [APPROX], [APPROX],
                           oracle=[EXACT], tolerance=tolerance)
    assert result["comparison_status"] == "COMPARE_FAILED"


FLOAT_NODE = {"name": "ads_order_value_distribution", "result_semantics": "floating-statistics"}
APPROX_NODE = {"name": "ads_monthly_buyer_reach", "result_semantics": "approximate"}
FLOAT_FIELDS = ("mean_known", "variance_known", "stddev_known", "median_known", "p90_known")
FLOAT_COUNT_FIELDS = ("order_count", "known_order_count", "unknown_order_count")


def value_distribution(*, channel="store", month=date(2026, 12, 1), **changes):
    row = {"channel": channel, "month_start": month, "order_count": 10,
           "known_order_count": 10, "unknown_order_count": 0,
           "mean_known": 100.0, "variance_known": 4.0, "stddev_known": 2.0,
           "median_known": 90.0, "p90_known": 120.0, "distribution_status": "COMPLETE"}
    return {**row, **changes}


def buyer_reach(exact=1000, estimate=None, *, channel="store", month=date(2026, 12, 1),
                named=2000, anonymous=0):
    common = {"channel": channel, "month_start": month,
              "named_line_count": named, "anonymous_line_count": anonymous}
    return ({**common, "approximate_buyers": exact if estimate is None else estimate},
            {**common, "exact_buyers": exact})


def report_entries(value):
    """Inspect evidence without prescribing the report's nesting or value encoding."""
    if isinstance(value, dict):
        for key, child in value.items():
            yield key, child
            yield from report_entries(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from report_entries(child)


def assert_float_evidence(result, field, left, right):
    errors = result.get("errors")
    assert errors
    entries = list(report_entries(errors))
    assert any(key == field or value == field for key, value in entries)
    for side, actual in (("left", left), ("right", right)):
        assert any(key in (side, f"{side}_value", f"actual_{side}")
                   and Decimal(str(value)) == Decimal(str(actual))
                   for key, value in entries if not isinstance(value, (dict, list, tuple)))
    assert any(key in ("absdiff", "abs_diff", "absolute_difference", "absolute_error")
               for key, _ in entries)
    assert any(key in ("allowed", "allowed_error", "allowed_difference", "allowed_abs_error", "allowed_absolute_error")
               for key, _ in entries)
    assert any(key in ("group", "group_key", "channel") for key, _ in entries)


@pytest.mark.parametrize("semantics", ["exact", "wall-clock-dependent", "floating-statistics", "approximate",
                                       "unordered-array-membership", "tie-permitted-top-k",
                                       "arbitrary-member", "tie-permitted-argmax"])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_missing_output_is_not_an_observed_empty_result(semantics, side):
    left = None if side in ("left", "both") else []
    right = None if side in ("right", "both") else []
    result = validate_node({"result_semantics": semantics}, left, right, clocks=CLOCKS,
                           candidates={"left": [], "right": []}, oracle=[],
                           bag_difference=None if semantics in ("exact", "wall-clock-dependent") else 0)
    assert result["comparison_status"] == "NOT_COMPARABLE"


@pytest.mark.parametrize("semantics,status", [
    ("exact", "BAG_EQUAL"), ("wall-clock-dependent", "BAG_EQUAL"),
    ("floating-statistics", "NUMERICAL_WITHIN_TOLERANCE"),
    ("approximate", "APPROXIMATE_WITHIN_TOLERANCE"),
    ("unordered-array-membership", "SEMANTICALLY_VALID"),
    ("tie-permitted-top-k", "SEMANTICALLY_VALID"),
    ("arbitrary-member", "SEMANTICALLY_VALID"), ("tie-permitted-argmax", "SEMANTICALLY_VALID"),
])
def test_observed_empty_results_are_valid(semantics, status):
    result = validate_node({"result_semantics": semantics}, [], [], clocks=CLOCKS,
                           candidates={"left": [], "right": []}, oracle=[])
    assert result["comparison_status"] == status


@pytest.mark.parametrize("difference,status", [(0, "BAG_EQUAL"), (1, "BAG_DIFFERENT")])
def test_exact_aggregated_bag_evidence_still_needs_no_materialized_rows(difference, status):
    assert validate_node({}, bag_difference=difference)["comparison_status"] == status


@pytest.mark.parametrize("change", [{"item_ids": [1]}, {"item_ids": [1, 3]},
                                    {"order_count": 2}, {"line_count": 3},
                                    {"customer_id": 2}])
def test_unordered_collection_normalization_cannot_hide_different_payload(change):
    result = validate_node({"result_semantics": "unordered-array-membership"},
                           [CUSTOMER], [{**CUSTOMER, **change}], bag_difference=0)
    assert result["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("binding", [None, {}, "left-only", "right-only", "left-null", "right-null"])
def test_topk_requires_two_observed_candidate_inputs(binding):
    inputs = {"left-only": {"left": []}, "right-only": {"right": []},
              "left-null": {"left": None, "right": []},
              "right-null": {"left": [], "right": None}}
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, [], [],
                           candidates=inputs[binding] if isinstance(binding, str) else binding,
                           bag_difference=0)
    assert result["comparison_status"] == "NOT_COMPARABLE"


@pytest.mark.parametrize("mutation", ["delete", "add", "wrong-id", "wrong-count", "wrong-member"])
def test_topk_legitimate_choices_do_not_certify_unaligned_candidates(mutation):
    left_candidates = [{**CUSTOMER, "customer_id": n} for n in range(12)]
    right_candidates = [dict(row) for row in left_candidates]
    if mutation == "delete":
        right_candidates.pop()
    elif mutation == "add":
        right_candidates.append({**CUSTOMER, "customer_id": 99})
    else:
        field, value = {"wrong-id": ("customer_id", 99), "wrong-count": ("line_count", 3),
                        "wrong-member": ("item_ids", [1, 3])}[mutation]
        right_candidates[-1][field] = value
    left = [{**row, "customer_rank": n + 1} for n, row in enumerate(left_candidates[:10])]
    right = [{**row, "customer_rank": n + 1} for n, row in enumerate(right_candidates[:10])]
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, left, right,
                           candidates={"left": left_candidates, "right": right_candidates},
                           clocks=CLOCKS, bag_difference=0)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "UNALIGNED_SELECTION_INPUT"


@pytest.mark.parametrize("iterators", [False, True])
def test_topk_normalizes_candidate_arrays_and_row_order_before_bag_alignment(iterators):
    candidates = [{**CUSTOMER, "customer_id": n} for n in range(12)]
    other = [{**row, "item_ids": [2, 1]} for row in reversed(candidates)]
    left = [{**row, "customer_rank": n + 1} for n, row in enumerate(candidates[:10])]
    right = [{**row, "customer_rank": n + 1} for n, row in enumerate(other[:10])]
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, left, list(reversed(right)),
                           candidates={"left": iter(candidates) if iterators else candidates,
                                       "right": iter(other) if iterators else other}, bag_difference=1)
    assert result["comparison_status"] == "SEMANTICALLY_VALID"


@pytest.mark.parametrize("mutation", ["duplicate-rank", "rank-gap", "duplicate-customer", "wrong-payload",
                                       "foreign-customer", "missing-result", "nonmonotone"])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_topk_rejects_invalid_ranks_cardinality_and_payload(mutation, side):
    candidates = [{**CUSTOMER, "customer_id": n, "order_count": 2, "line_count": 2} for n in range(3)]
    candidates[-1] = {**candidates[-1], "order_count": 1}
    rows = [{**row, "customer_rank": n + 1} for n, row in enumerate(candidates)]
    bad = [dict(row) for row in rows]
    if mutation == "duplicate-rank":
        bad[1]["customer_rank"] = 1
    elif mutation == "rank-gap":
        bad[-1]["customer_rank"] = 4
    elif mutation == "duplicate-customer":
        bad[-1] = {**bad[0], "customer_rank": 3}
    elif mutation == "wrong-payload":
        bad[0]["item_ids"] = [1, 3]
    elif mutation == "foreign-customer":
        bad[0]["customer_id"] = 99
    elif mutation == "missing-result":
        bad.pop()
    else:
        bad[0]["customer_rank"], bad[-1]["customer_rank"] = 3, 1
    result = validate_node({"result_semantics": "tie-permitted-top-k"},
                           bad if side in ("left", "both") else rows,
                           bad if side in ("right", "both") else rows,
                           candidates={"left": candidates, "right": candidates}, bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("change", [{"item_ids": [1, 1]}, {"item_ids": [1, None]},
                                    {"order_count": True}, {"unknown_item_count": 3}])
def test_topk_invalid_candidate_collections_cannot_be_normalized_away(change):
    candidates = [{**CUSTOMER, **change}]
    rows = [{**CUSTOMER, "customer_rank": 1}]
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, rows, rows,
                           candidates={"left": candidates, "right": candidates}, bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("bag_difference", [None, 0, 1])
def test_real_five_float_distribution_uses_numeric_success_not_bag_success(bag_difference):
    row = value_distribution()
    assert all(type(row[field]) is float for field in FLOAT_FIELDS)
    result = validate_node(FLOAT_NODE, [row], [row], bag_difference=bag_difference)
    assert result["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
@pytest.mark.parametrize("left_value,right_value,status", [
    (100.0, 100.00000001, "NUMERICAL_WITHIN_TOLERANCE"),
    (100.0, 100.01, "BAG_DIFFERENT"),
    (0.0, 5e-10, "NUMERICAL_WITHIN_TOLERANCE"),
    (0.0, 1e-9, "NUMERICAL_WITHIN_TOLERANCE"),
    (0.0, 1.0001e-9, "BAG_DIFFERENT"),
    (1e-12, -1e-12, "NUMERICAL_WITHIN_TOLERANCE"),
    (1e300, 1e300 * (1 + 5e-10), "NUMERICAL_WITHIN_TOLERANCE"),
    (1e300, 1e300 * (1 + 2e-9), "BAG_DIFFERENT"),
    (-1e300, -1e300 * (1 + 5e-10), "NUMERICAL_WITHIN_TOLERANCE"),
    (float.fromhex("0x1.fffffffffffffp+1023"),
     float.fromhex("0x1.fffffffffffffp+1023") * (1 - 5e-10), "NUMERICAL_WITHIN_TOLERANCE"),
    (float.fromhex("0x1.fffffffffffffp+1023"),
     float.fromhex("0x1.fffffffffffffp+1023") * (1 - 2e-9), "BAG_DIFFERENT"),
    (1e308, -1e308, "BAG_DIFFERENT"),
])
def test_float_field_boundaries_use_absolute_floor_and_larger_magnitude(field, left_value, right_value, status):
    left, right = value_distribution(**{field: left_value}), value_distribution(**{field: right_value})
    forward = validate_node(FLOAT_NODE, [left], [right], bag_difference=0)
    reverse = validate_node(FLOAT_NODE, [right], [left], bag_difference=0)
    assert forward["comparison_status"] == reverse["comparison_status"] == status
    assert_float_evidence(forward, field, left_value, right_value)


@pytest.mark.parametrize("field", FLOAT_FIELDS)
def test_float_error_report_contains_actual_values_field_group_and_allowed_error(field):
    left, right = value_distribution(**{field: 0.0}), value_distribution(**{field: 5e-10})
    result = validate_node(FLOAT_NODE, [left], [right])
    assert result["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    assert_float_evidence(result, field, 0.0, 5e-10)
    entries = list(report_entries(result["errors"]))
    assert any(key in ("absdiff", "abs_diff", "absolute_difference", "absolute_error")
               and Decimal(str(value)) == Decimal("5e-10") for key, value in entries)
    assert any(key in ("allowed", "allowed_error", "allowed_difference", "allowed_abs_error", "allowed_absolute_error")
               and Decimal(str(value)) == Decimal("1e-9") for key, value in entries)


@pytest.mark.parametrize("rows_as_iterators", [False, True])
def test_float_groups_align_by_channel_and_month_not_row_or_payload_sort_order(rows_as_iterators):
    left = [value_distribution(channel=channel, month=month, mean_known=amount)
            for channel, month, amount in (("store", date(2026, 12, 1), 100.0),
                                           ("store", date(2026, 11, 1), 5.0),
                                           ("web", date(2026, 12, 1), 20.0),
                                           ("web", date(2026, 11, 1), 40.0))]
    right = [{**row, "mean_known": row["mean_known"] + 5e-10} for row in reversed(left)]
    # Dict column order, result order and float payloads must not define pairing.
    right = [dict(reversed(list(row.items()))) for row in right]
    result = validate_node(FLOAT_NODE, iter(left) if rows_as_iterators else left,
                           iter(right) if rows_as_iterators else right)
    assert result["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    swapped = [dict(row) for row in left]
    swapped[0]["mean_known"], swapped[2]["mean_known"] = swapped[2]["mean_known"], swapped[0]["mean_known"]
    assert validate_node(FLOAT_NODE, left, swapped, bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_float_duplicate_groups_fail_even_when_both_bags_are_identical(side):
    rows = [value_distribution()]
    duplicates = rows + [dict(rows[0])]
    result = validate_node(FLOAT_NODE, duplicates if side in ("left", "both") else rows,
                           duplicates if side in ("right", "both") else rows, bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("mutation", ["missing", "extra", "wrong-channel", "wrong-month"])
def test_float_missing_or_foreign_groups_are_different_not_tolerated(mutation):
    left = [value_distribution(), value_distribution(channel="web")]
    right = [dict(row) for row in left]
    if mutation == "missing":
        right.pop()
    elif mutation == "extra":
        right.append(value_distribution(channel="catalog"))
    elif mutation == "wrong-channel":
        right[-1]["channel"] = "catalog"
    else:
        right[-1]["month_start"] = date(2026, 11, 1)
    assert validate_node(FLOAT_NODE, left, right, bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"),
                                   Decimal("NaN"), Decimal("Infinity")])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_nonfinite_statistics_are_invalid_even_with_equal_bag_evidence(field, value, side):
    valid, bad = value_distribution(), value_distribution(**{field: value})
    result = validate_node(FLOAT_NODE, [bad if side in ("left", "both") else valid],
                           [bad if side in ("right", "both") else valid], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
def test_decimal_statistics_remain_exact_without_float_conversion(field):
    left = value_distribution(**{field: Decimal("100.0000000000000000000000000000")})
    right = value_distribution(**{field: Decimal("100.0000000000000000000000000001")})
    assert validate_node(FLOAT_NODE, [left], [left])["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    assert validate_node(FLOAT_NODE, [left], [right], bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
def test_nullable_statistics_require_null_on_both_sides(field):
    null = value_distribution(**{field: None})
    number = value_distribution(**{field: 0.0})
    assert validate_node(FLOAT_NODE, [null], [null])["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    assert validate_node(FLOAT_NODE, [null], [number], bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"
    assert validate_node(FLOAT_NODE, [number], [null], bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
@pytest.mark.parametrize("value", [True, False, "100", [100.0], {"value": 100.0}])
def test_statistic_cell_types_are_not_coerced_even_when_both_outputs_match(field, value):
    row = value_distribution(**{field: value})
    assert validate_node(FLOAT_NODE, [row], [row], bag_difference=0)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field", FLOAT_FIELDS)
@pytest.mark.parametrize("left_value,right_value", [(100.0, 100), (100.0, Decimal("100")),
                                                    (100, Decimal("100"))])
def test_numerically_equal_statistic_values_do_not_hide_a_type_mismatch(field, left_value, right_value):
    result = validate_node(FLOAT_NODE, [value_distribution(**{field: left_value})],
                           [value_distribution(**{field: right_value})], bag_difference=0)
    assert result["comparison_status"] in ("BAG_DIFFERENT", "COMPARE_FAILED")


@pytest.mark.parametrize("field", FLOAT_FIELDS)
def test_integer_statistics_are_exact_not_tolerant(field):
    left, right = value_distribution(**{field: 10**12}), value_distribution(**{field: 10**12 + 1})
    assert validate_node(FLOAT_NODE, [left], [left])["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    assert validate_node(FLOAT_NODE, [left], [right], bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field", FLOAT_COUNT_FIELDS)
@pytest.mark.parametrize("value", [-1, True, False, 10.0, Decimal(10), "10", None])
def test_distribution_counts_require_nonnegative_integers_without_coercion(field, value):
    row = value_distribution(**{field: value})
    assert validate_node(FLOAT_NODE, [row], [row], bag_difference=0)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field,value", [("order_count", 11), ("known_order_count", 9),
                                         ("unknown_order_count", 1),
                                         ("distribution_status", "INCOMPLETE")])
def test_nonfloat_distribution_fields_remain_exact_with_default_tolerance(field, value):
    changes = ({"order_count": 11, "known_order_count": 11} if field == "order_count"
               else {"known_order_count": 9, "unknown_order_count": 1, "distribution_status": "INCOMPLETE"})
    assert changes[field] == value
    result = validate_node(FLOAT_NODE, [value_distribution()], [value_distribution(**changes)],
                           bag_difference=0)
    assert result["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("field", tuple(value_distribution()))
def test_distribution_requires_every_real_output_column(field):
    bad = value_distribution()
    bad.pop(field)
    assert validate_node(FLOAT_NODE, [bad], [bad], bag_difference=0)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("mutation", ["extra-column", "duplicate-column", "invalid-status", "null-status"])
def test_distribution_rejects_malformed_schema_keys_and_status(mutation):
    row = value_distribution()
    if mutation == "extra-column":
        row["unrelated_float"] = 1.0
    elif mutation == "duplicate-column":
        row = list(row.items()) + [("mean_known", 100.0)]
    else:
        field, value = {"invalid-status": ("distribution_status", 1),
                        "null-status": ("distribution_status", None)}[mutation]
        row[field] = value
    assert validate_node(FLOAT_NODE, [row], [row], bag_difference=0)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field", ["channel", "month_start"])
def test_distribution_null_groups_are_preserved_not_silently_rejected(field):
    row = value_distribution(**{field: None})
    assert validate_node(FLOAT_NODE, [row], [dict(row)])["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"
    assert validate_node(FLOAT_NODE, [row], [value_distribution()])["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("tolerance", [None, 1e-9, Decimal("1e-9"), 5e-10, 0])
def test_distribution_explicit_tolerance_can_only_tighten_default(tolerance):
    left, right = value_distribution(mean_known=0.0), value_distribution(mean_known=5e-10)
    result = validate_node(FLOAT_NODE, [left], [right], tolerance=tolerance)
    expected = "BAG_DIFFERENT" if tolerance == 0 else "NUMERICAL_WITHIN_TOLERANCE"
    assert result["comparison_status"] == expected
    assert validate_node(FLOAT_NODE, [left], [left], tolerance=tolerance)["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"


@pytest.mark.parametrize("tolerance", [1.0001e-9, 1e-6, 0.02, True, False, -1, float("nan"), float("inf")])
def test_distribution_rejects_widened_or_invalid_tolerance_even_for_identical_results(tolerance):
    rows = [value_distribution()]
    result = validate_node(FLOAT_NODE, rows, rows, tolerance=tolerance, bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("exact,left_estimate,right_estimate,status", [
    (1000, 980, 1020, "APPROXIMATE_WITHIN_TOLERANCE"),
    (1000, 990, 1010, "APPROXIMATE_WITHIN_TOLERANCE"),
    (1000, 800, 800, "BAG_DIFFERENT"),
    (1000, 979, 1000, "BAG_DIFFERENT"),
    (1000, 1000, 1021, "BAG_DIFFERENT"),
    (1000, 1021, 1000, "BAG_DIFFERENT"),
    (1000, 1000, 979, "BAG_DIFFERENT"),
    (10, 9, 11, "APPROXIMATE_WITHIN_TOLERANCE"),
    (10, 8, 10, "BAG_DIFFERENT"),
    (10, 10, 12, "BAG_DIFFERENT"),
    (1, 0, 2, "APPROXIMATE_WITHIN_TOLERANCE"),
    (1, 1, 3, "BAG_DIFFERENT"),
    (50, 49, 51, "APPROXIMATE_WITHIN_TOLERANCE"),
    (50, 48, 50, "BAG_DIFFERENT"),
    (51, 50, 52, "APPROXIMATE_WITHIN_TOLERANCE"),
    (51, 49, 51, "BAG_DIFFERENT"),
    (0, 0, 0, "APPROXIMATE_WITHIN_TOLERANCE"),
    (0, 0, 1, "BAG_DIFFERENT"),
    (0, 1, 0, "BAG_DIFFERENT"),
    (0, 1, 1, "BAG_DIFFERENT"),
])
def test_approximate_counts_are_gated_per_side_against_exact_not_against_each_other(
        exact, left_estimate, right_estimate, status):
    named = 2 * exact
    left, oracle = buyer_reach(exact, left_estimate, named=named)
    right, _ = buyer_reach(exact, right_estimate, named=named)
    result = validate_node(APPROX_NODE, [left], [right], oracle=[oracle], bag_difference=0)
    assert result["comparison_status"] == status
    assert result.get("errors")
    error = result["errors"][0]
    denominator = max(exact, 1)
    assert float(error["left_relative_error"]) == pytest.approx(abs(left_estimate - exact) / denominator)
    assert float(error["right_relative_error"]) == pytest.approx(abs(right_estimate - exact) / denominator)
    assert float(error["cross_mode_relative_deviation"]) == pytest.approx(abs(left_estimate - right_estimate) / denominator)


@pytest.mark.parametrize("left_estimate,right_estimate", [(980, 1020), (1020, 980)])
def test_approximate_four_percent_cross_mode_deviation_is_reported_but_not_a_gate(left_estimate, right_estimate):
    left, oracle = buyer_reach(1000, left_estimate)
    right, _ = buyer_reach(1000, right_estimate)
    result = validate_node(APPROX_NODE, [left], [right], oracle=[oracle])
    assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert Decimal(str(result["errors"][0]["cross_mode_relative_deviation"])) == Decimal("0.04")


@pytest.mark.parametrize("bag_difference", [None, 0, 1])
def test_identical_but_inaccurate_estimates_cannot_use_a_bag_shortcut(bag_difference):
    row, oracle = buyer_reach(1000, 800)
    assert validate_node(APPROX_NODE, [row], [row], oracle=[oracle],
                         bag_difference=bag_difference)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("side", ["left", "right", "both"])
@pytest.mark.parametrize("field", ["approximate_buyers", "named_line_count", "anonymous_line_count"])
@pytest.mark.parametrize("value", [-1, True, False, 1.0, Decimal(1), "1", None,
                                   float("nan"), float("inf"), -float("inf")])
def test_approximate_output_cardinality_and_counts_reject_noninteger_types_and_negatives(side, field, value):
    valid, oracle = buyer_reach()
    bad = {**valid, field: value}
    result = validate_node(APPROX_NODE, [bad if side in ("left", "both") else valid],
                           [bad if side in ("right", "both") else valid], oracle=[oracle], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field", ["exact_buyers", "named_line_count", "anonymous_line_count"])
@pytest.mark.parametrize("value", [-1, True, False, 1000.0, Decimal(1000), "1000", None,
                                   float("nan"), float("inf")])
def test_exact_oracle_cardinality_and_counts_require_nonnegative_integers(field, value):
    row, oracle = buyer_reach()
    invalid_oracle = {**oracle, field: value}
    assert validate_node(APPROX_NODE, [row], [row], oracle=[invalid_oracle],
                         bag_difference=0)["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("side", ["left", "right", "both", "oracle"])
@pytest.mark.parametrize("field", ["named_line_count", "anonymous_line_count"])
def test_approximate_ordinary_counts_must_match_oracle_even_when_two_outputs_agree(side, field):
    row, oracle = buyer_reach(1000, 1000)
    changed = {**row, field: row[field] + 1}
    if side == "oracle":
        oracle = {**oracle, field: oracle[field] + 1}
    result = validate_node(APPROX_NODE, [changed if side in ("left", "both") else row],
                           [changed if side in ("right", "both") else row], oracle=[oracle], bag_difference=0)
    assert result["comparison_status"] in ("BAG_DIFFERENT", "COMPARE_FAILED")


@pytest.mark.parametrize("rows_as_iterators", [False, True])
def test_approximate_group_and_column_order_do_not_control_oracle_alignment(rows_as_iterators):
    pairs = [buyer_reach(exact, exact, channel=channel, month=month, named=2 * exact)
             for channel, month, exact in (("store", date(2026, 12, 1), 1000),
                                           ("store", date(2026, 11, 1), 10),
                                           ("web", date(2026, 12, 1), 500),
                                           ("web", date(2026, 11, 1), 50))]
    left = [row for row, _ in pairs]
    right = [dict(reversed(list(row.items()))) for row in reversed(left)]
    oracle = [reference for _, reference in reversed(pairs)]
    result = validate_node(APPROX_NODE, iter(left) if rows_as_iterators else left,
                           iter(right) if rows_as_iterators else right,
                           oracle=iter(oracle) if rows_as_iterators else oracle)
    assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"
    assert len(result["errors"]) == 4
    swapped = [dict(row) for row in left]
    swapped[0]["approximate_buyers"], swapped[2]["approximate_buyers"] = (
        swapped[2]["approximate_buyers"], swapped[0]["approximate_buyers"])
    assert validate_node(APPROX_NODE, left, swapped, oracle=oracle,
                         bag_difference=0)["comparison_status"] == "BAG_DIFFERENT"


@pytest.mark.parametrize("side", ["left", "right", "oracle"])
@pytest.mark.parametrize("mutation", ["missing-group", "extra-group", "wrong-channel", "wrong-month"])
def test_approximate_group_coverage_cannot_be_hidden_by_equal_output_bags(side, mutation):
    row, oracle_row = buyer_reach()
    bags = {"left": [row], "right": [dict(row)], "oracle": [oracle_row]}
    if mutation == "missing-group":
        bags[side] = []
    elif mutation == "extra-group":
        bags[side].append({**bags[side][0], "channel": "web"})
    elif mutation == "wrong-channel":
        bags[side][0] = {**bags[side][0], "channel": "web"}
    else:
        bags[side][0] = {**bags[side][0], "month_start": date(2026, 11, 1)}
    result = validate_node(APPROX_NODE, bags["left"], bags["right"], oracle=bags["oracle"], bag_difference=0)
    assert result["comparison_status"] in ("BAG_DIFFERENT", "COMPARE_FAILED")


@pytest.mark.parametrize("side", ["left", "right", "oracle", "all"])
def test_approximate_duplicate_groups_are_invalid_not_a_silent_index_overwrite(side):
    row, reference = buyer_reach()
    bags = {"left": [row], "right": [dict(row)], "oracle": [reference]}
    for name in bags:
        if side in (name, "all"):
            bags[name].append(dict(bags[name][0]))
    result = validate_node(APPROX_NODE, bags["left"], bags["right"], oracle=bags["oracle"], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("side", ["left", "right", "oracle", "all"])
@pytest.mark.parametrize("field", ["channel", "month_start"])
def test_approximate_null_groups_must_match_the_exact_reference(side, field):
    row, reference = buyer_reach()
    bags = {"left": [row], "right": [dict(row)], "oracle": [reference]}
    for name in bags:
        if side in (name, "all"):
            bags[name][0] = {**bags[name][0], field: None}
    result = validate_node(APPROX_NODE, bags["left"], bags["right"], oracle=bags["oracle"], bag_difference=0)
    assert result["comparison_status"] == ("APPROXIMATE_WITHIN_TOLERANCE" if side == "all" else "COMPARE_FAILED")


@pytest.mark.parametrize("field", tuple(APPROX))
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_approximate_output_requires_all_five_columns(field, side):
    bad = {key: value for key, value in APPROX.items() if key != field}
    result = validate_node(APPROX_NODE, [bad if side in ("left", "both") else APPROX],
                           [bad if side in ("right", "both") else APPROX], oracle=[EXACT], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("field", tuple(EXACT))
def test_exact_oracle_requires_all_five_reference_columns(field):
    bad = {key: value for key, value in EXACT.items() if key != field}
    result = validate_node(APPROX_NODE, [APPROX], [APPROX], oracle=[bad], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("side", ["left", "right", "oracle"])
@pytest.mark.parametrize("mutation", ["extra-column", "duplicate-column", "wrong-cardinality-name"])
def test_approximate_schema_cannot_silently_drop_or_coerce_columns(side, mutation):
    row, reference = buyer_reach()
    bags = {"left": [row], "right": [dict(row)], "oracle": [reference]}
    target = dict(bags[side][0])
    field = "exact_buyers" if side == "oracle" else "approximate_buyers"
    if mutation == "extra-column":
        target["ignored_count"] = 1
    elif mutation == "duplicate-column":
        target = list(target.items()) + [(field, 1000)]
    else:
        wrong = "approximate_buyers" if side == "oracle" else "exact_buyers"
        target[wrong] = target.pop(field)
    bags[side] = [target]
    result = validate_node(APPROX_NODE, bags["left"], bags["right"], oracle=bags["oracle"], bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"


@pytest.mark.parametrize("rows", [[], [APPROX]])
def test_absent_exact_oracle_is_not_an_empty_exact_reference(rows):
    result = validate_node(APPROX_NODE, rows, rows, oracle=None, bag_difference=0)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "MISSING_EXACT_ORACLE"


@pytest.mark.parametrize("exact,estimate,named", [(1, 2, 1), (1000, 1020, 1000)])
def test_approximation_may_legitimately_exceed_named_line_count(exact, estimate, named):
    row, oracle = buyer_reach(exact, estimate, named=named)
    assert validate_node(APPROX_NODE, [row], [row], oracle=[oracle])["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"


@pytest.mark.parametrize("tolerance,status", [(None, "APPROXIMATE_WITHIN_TOLERANCE"),
                                              (0.02, "APPROXIMATE_WITHIN_TOLERANCE"),
                                              (Decimal("0.02"), "APPROXIMATE_WITHIN_TOLERANCE"),
                                              (0.01, "BAG_DIFFERENT"), (0, "BAG_DIFFERENT")])
def test_approximate_explicit_tolerance_only_tightens_the_per_oracle_default(tolerance, status):
    left, oracle = buyer_reach(1000, 980)
    right, _ = buyer_reach(1000, 1020)
    result = validate_node(APPROX_NODE, [left], [right], oracle=[oracle], tolerance=tolerance)
    assert result["comparison_status"] == status


@pytest.mark.parametrize("exact,estimate,status", [(10, 10, "APPROXIMATE_WITHIN_TOLERANCE"),
                                                  (10, 9, "BAG_DIFFERENT"),
                                                  (1, 2, "BAG_DIFFERENT"),
                                                  (0, 0, "APPROXIMATE_WITHIN_TOLERANCE"),
                                                  (0, 1, "BAG_DIFFERENT")])
def test_zero_approximate_tolerance_is_strict_including_the_one_person_floor(exact, estimate, status):
    row, oracle = buyer_reach(exact, estimate, named=2 * exact)
    result = validate_node(APPROX_NODE, [row], [row], oracle=[oracle], tolerance=0, bag_difference=0)
    assert result["comparison_status"] == status


@pytest.mark.parametrize("tolerance", [0.020001, 0.04, 1])
def test_approximation_cannot_widen_approved_accuracy_even_for_equal_results(tolerance):
    row, oracle = buyer_reach()
    result = validate_node(APPROX_NODE, [row], [row], oracle=[oracle], tolerance=tolerance, bag_difference=0)
    assert result["comparison_status"] == "COMPARE_FAILED"
