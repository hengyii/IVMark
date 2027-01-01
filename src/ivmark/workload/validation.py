# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""One result-validation dispatcher, with explicit per-node semantics."""
from __future__ import annotations

from collections import Counter
from decimal import Decimal, InvalidOperation, localcontext
from itertools import islice
import math


def parse_bag_result(rows):
    if rows is None:
        raise ValueError("Missing bag result")
    records = list(islice(rows, 2))
    if len(records) != 1 or not isinstance(records[0], (list, tuple)) or len(records[0]) != 3:
        raise ValueError("Expected exactly one row of three bag counts")
    counts = tuple(records[0])
    if any(type(value) is not int for value in counts):
        raise ValueError("Bag counts must be integers without coercion")
    if counts == (-1, -1, -1):
        raise NotImplementedError("NON_FINITE_FLOAT: exact bag comparison requires finite values")
    groups, left, right = counts
    if min(counts) < 0 or (groups == 0) != (left + right == 0) or groups > left + right:
        raise ValueError("Inconsistent bag counts")
    return counts

CLOCK_SEMANTICS = {"wall-clock-dependent"}
SELECTION_INPUTS = {"arbitrary-member": "dws_sales_lines", "tie-permitted-argmax": "dws_channel_day"}
SUCCESSFUL_COMPARISONS = frozenset({"BAG_EQUAL", "SHARED_STATIC", "NUMERICAL_WITHIN_TOLERANCE",
                                   "APPROXIMATE_WITHIN_TOLERANCE", "SEMANTICALLY_VALID"})
FLOAT_TOLERANCE = Decimal("0.000000001")
APPROXIMATE_TOLERANCE = Decimal("0.02")
FLOAT_COLUMNS = ("mean_known", "variance_known", "stddev_known", "median_known", "p90_known")
EXACT_BUYERS_SQL = """SELECT channel,
    CAST(CONCAT(SUBSTR(CAST(sold_date AS STRING), 1, 7), '-01') AS DATE) AS month_start,
    COUNT(buyer_sk) AS named_line_count,
    SUM(CASE WHEN buyer_sk IS NULL THEN 1 ELSE 0 END) AS anonymous_line_count,
    COUNT(DISTINCT buyer_sk) AS exact_buyers
FROM dws_sales_lines
GROUP BY channel, CAST(CONCAT(SUBSTR(CAST(sold_date AS STRING), 1, 7), '-01') AS DATE)"""
OUTPUT_KEYS = {
    "dws_sales_lines": ("channel", "order_id", "line_number"),
    "dws_return_lines": ("channel", "order_id", "line_number"),
    "dws_sales_orders": ("channel", "order_id"),
    "dws_return_orders": ("channel", "order_id"),
    "dws_order_reconciliation": ("channel", "order_id"),
    "dws_return_attribution": ("channel", "order_id", "line_number"),
    "dws_item_day_sales": ("channel", "item_sk", "item_id", "sold_date"),
    "dws_historical_category_day": ("channel", "category_id", "sold_date"),
    "dws_channel_day": ("channel", "sold_date"),
    "dws_store_day": ("store_sk", "sold_date"),
    "dws_promotion_day": ("channel", "promo_sk", "sold_date"),
    "dws_shipping_day": ("channel", "warehouse_sk", "ship_mode_sk", "ship_date"),
    "dws_return_reason_day": ("channel", "return_date", "reason_sk"),
    "dws_customer_day": ("buyer_sk", "channel", "sold_date"),
    "dws_customer_month": ("buyer_sk", "month_start"),
    "dws_customer_profile": ("buyer_sk",),
    "dws_item_customer_month": ("item_id", "buyer_sk", "month_start"),
    "dws_basket_pairs": ("month_start", "item_a", "item_b"),
    "dws_inventory_observations": ("item_id", "warehouse_sk", "inventory_date"),
    "dws_inventory_latest": ("item_id", "warehouse_sk"),
    "dws_inventory_network": ("item_id",),
    "dws_warehouse_demand_day": ("channel", "warehouse_sk", "item_id", "sold_date"),
    "dws_item_demand_28d": ("item_id",),
    "dws_current_item": ("item_id",),
    "dws_current_category_day": ("channel", "category_id", "sold_date"),
    "dws_item_month": ("channel", "item_sk", "item_id", "month_start"),
    "dws_channel_calendar": ("channel", "calendar_date"),
    "ads_sales_reporting_sets": ("month_start", "channel", "category_id", "month_grouped", "channel_grouped", "category_grouped"),
    "ads_customer_channel_cube": ("month_start", "channel", "state", "channel_grouped", "state_grouped"),
    "ads_customer_channel_sets": ("month_start", "buyer_sk", "cohort"),
    "ads_cross_channel_purchase_balance": ("month_start", "buyer_sk", "volume_kind"),
    "ads_effective_category_sales": ("channel", "month_start", "category_id", "classification_status"),
    "ads_above_average_orders": ("channel", "order_id"),
    "ads_channel_month": ("channel", "month_start"),
    "ads_order_value_distribution": ("channel", "month_start"),
    "ads_order_item_collections": ("channel", "order_id"),
    "ads_monthly_buyer_reach": ("channel", "month_start"),
    "ads_buyers_without_returns": ("buyer_sk",),
    "dws_recent_customer_items": ("customer_id",),
    "ads_recent_customer_top10": ("customer_id",),
}


def comparison_method(node):
    if node.get("static"):
        return "SHARED_STATIC"
    return {"exact": "STRUCTURAL_BAG", "floating-statistics": "FLOAT_TOLERANCE",
            "approximate": "APPROXIMATE_SEPARATE_ORACLE", "wall-clock-dependent": "WALLCLOCK_BAG",
            "unordered-array-membership": "UNORDERED_COLLECTION",
            "tie-permitted-top-k": "TIE_PERMITTED_TOPK",
            "arbitrary-member": "ARBITRARY_MEMBER",
            "tie-permitted-argmax": "TIE_PERMITTED_ARGMAX"}[node.get("result_semantics", "exact")]


def _freeze(value):
    if isinstance(value, dict):
        return tuple((k, _freeze(v)) for k, v in sorted(value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(map(_freeze, value))
    return value


def _bag(rows):
    return Counter(_freeze(row) for row in rows)


def _indexed(rows, fields):
    indexed = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != fields:
            raise ValueError("Result columns differ from the declared comparison schema")
        key = (row["channel"], row["month_start"])
        if key in indexed:
            raise ValueError("Duplicate comparison group")
        indexed[key] = row
    return indexed


def _collections(rows):
    normalized = []
    seen = set()
    for row in rows:
        key = row["customer_id"]
        items = row["item_ids"]
        if (key is None or key in seen or not isinstance(items, (list, tuple)) or None in items
                or len(set(items)) != len(items)):
            raise ValueError("Collection keys/members must be unique and non-NULL")
        seen.add(key)
        counts = [row[k] for k in ("order_count", "line_count", "unknown_item_count")]
        if any(type(v) is not int or v < 0 for v in counts) or not counts[0] <= counts[1] or counts[2] > counts[1]:
            raise ValueError("Invalid collection scalar counts")
        if len(items) > counts[1] - counts[2]:
            raise ValueError("Collection cardinality exceeds known lines")
        normalized.append({**row, "item_ids": tuple(sorted(items))})
    return normalized


def _topk(rows, candidates, k):
    normalized = _collections(candidates)
    by_id = {row["customer_id"]: row for row in normalized}
    if len(rows) != min(k, len(candidates)):
        raise ValueError("Top-K cardinality differs")
    selected = _collections(rows)
    ranked = sorted(selected, key=lambda row: row["customer_rank"])
    if (any(type(row["customer_rank"]) is not int for row in ranked)
            or [row["customer_rank"] for row in ranked] != list(range(1, len(rows) + 1))):
        raise ValueError("Top-K ranks must be unique and contiguous")
    counts = [row["order_count"] for row in ranked]
    if counts != sorted(counts, reverse=True):
        raise ValueError("Top-K order is not monotone")
    for row in selected:
        payload = {key: value for key, value in row.items() if key != "customer_rank"}
        if payload != by_id.get(row["customer_id"]):
            raise ValueError("Top-K payload differs from its input")
    chosen = {row["customer_id"] for row in selected}
    if counts and any(row["order_count"] > min(counts) for row in normalized if row["customer_id"] not in chosen):
        raise ValueError("Top-K omitted a higher-scoring candidate")


def _selection(rows, candidates, semantics):
    groups, peaks = {}, {}
    for source in candidates:
        if semantics == "arbitrary-member":
            key = (source["channel"], source["order_id"])
            values = groups.setdefault(key, set())
            if source["item_id"] is not None:
                values.add(source["item_id"])
        else:
            day, score = source["sold_date"], source["order_count"]
            key = (source["channel"], str(day)[:7] + "-01" if day is not None else None)
            if type(score) is not int or score < 0:
                raise ValueError("Invalid daily order count")
            if key not in peaks or score > peaks[key]:
                peaks[key], groups[key] = score, {day}
            elif score == peaks[key]:
                groups[key].add(day)
    projected, seen = [], set()
    field = "preview_item_id" if semantics == "arbitrary-member" else "peak_order_date"
    for row in rows:
        if semantics == "arbitrary-member":
            key = (row["channel"], row["order_id"])
        else:
            month = row["month_start"]
            key = (row["channel"], str(month) if month is not None else None)
        if key in seen or key not in groups:
            raise ValueError("Duplicate or foreign selection group")
        seen.add(key)
        values = groups[key]
        if row[field] not in values and not (not values and row[field] is None):
            raise ValueError("Selected value is not an eligible group member")
        if semantics == "tie-permitted-argmax" and (
                type(row["peak_day_order_count"]) is not int or row["peak_day_order_count"] != peaks[key]):
            raise ValueError("Peak daily order count differs from input maximum")
        projected.append({name: value for name, value in row.items() if name != field})
    if seen != groups.keys():
        raise ValueError("Selection omitted an input group")
    coverage = {"group_count": len(groups),
                "multiple_candidate_groups": sum(len(values) > 1 for values in groups.values())}
    return projected, coverage


def validate_local_invariant(node, rows, *, candidates=None, top_k=10):
    """Check one result's set/tie contract without claiming a paired comparison."""
    semantics = node.get("result_semantics", "exact")
    try:
        if semantics in SELECTION_INPUTS:
            if candidates is None:
                raise ValueError("Selection requires input candidates")
            _, coverage = _selection(rows, candidates, semantics)
            return {"invariant_status": "PASSED", "selection_coverage": coverage}
        if semantics == "unordered-array-membership":
            _collections(rows)
        elif semantics == "tie-permitted-top-k":
            if type(top_k) is not int or top_k < 1 or candidates is None:
                raise ValueError("Top-K requires positive k and input candidates")
            _topk(rows, candidates, top_k)
        else:
            return {"invariant_status": "NOT_APPLICABLE"}
        return {"invariant_status": "PASSED"}
    except (ValueError, KeyError, TypeError) as exc:
        return {"invariant_status": "FAILED", "invariant_error": str(exc)}


def validate_node(node, left=None, right=None, *, bag_difference=None, oracle=None,
                  clocks=None, candidates=None, tolerance=None, top_k=10):
    """Explicit evaluation bindings must agree; only wall-clock nodes require them."""
    semantics = node.get("result_semantics", "exact")
    result = {"validator": comparison_method(node), "comparison_status": "COMPARE_FAILED"}
    if (left is None or right is None) and not (semantics in ("exact", "wall-clock-dependent")
                                              and bag_difference is not None):
        return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "MISSING_RESULT"}
    if semantics in CLOCK_SEMANTICS or clocks is not None:
        fields = {"timezone", "evaluation_time", "source_snapshot"}
        if isinstance(clocks, dict) and any(isinstance(side, dict) and "control_snapshot" in side
                                            for side in clocks.values()):
            fields.add("control_snapshot")
        if (not isinstance(clocks, dict) or set(clocks) != {"left", "right"}
                or any(not isinstance(clocks[side], dict) or not fields <= clocks[side].keys()
                       or any(clocks[side][field] is None for field in fields) for side in clocks)
                or any(clocks["left"][field] != clocks["right"][field] for field in fields)):
            return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "UNALIGNED_WALL_CLOCK_OR_SNAPSHOT"}
        result["clocks"] = clocks
    try:
        if tolerance is not None:
            if isinstance(tolerance, bool) or not Decimal(str(tolerance)).is_finite() or Decimal(str(tolerance)) < 0:
                raise ValueError("Tolerance must be a finite nonnegative number")
            limit = FLOAT_TOLERANCE if semantics == "floating-statistics" else APPROXIMATE_TOLERANCE
            if Decimal(str(tolerance)) > limit:
                raise ValueError("Tolerance cannot loosen the approved benchmark limit")
        passed_status = "BAG_EQUAL"
        if semantics == "tie-permitted-top-k" and (type(top_k) is not int or top_k < 1):
            raise ValueError("Top-K must be a positive integer")
        if semantics in ("exact", "wall-clock-dependent"):
            equal = bag_difference == 0 if bag_difference is not None else _bag(left) == _bag(right)
        elif semantics in SELECTION_INPUTS:
            if (not isinstance(candidates, dict) or set(candidates) != {"left", "right"}
                    or any(candidates[side] is None for side in ("left", "right"))):
                return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "MISSING_SELECTION_INPUT"}
            left_candidates, right_candidates = list(candidates["left"]), list(candidates["right"])
            if _bag(left_candidates) != _bag(right_candidates):
                return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "UNALIGNED_SELECTION_INPUT"}
            a, _ = _selection(left, left_candidates, semantics)
            b, coverage = _selection(right, right_candidates, semantics)
            result["selection_coverage"] = coverage
            equal = _bag(a) == _bag(b)
            passed_status = "SEMANTICALLY_VALID"
        elif semantics == "unordered-array-membership":
            equal = _bag(_collections(left)) == _bag(_collections(right))
            passed_status = "SEMANTICALLY_VALID"
        elif semantics == "tie-permitted-top-k":
            if (not isinstance(candidates, dict) or set(candidates) != {"left", "right"}
                    or any(candidates[side] is None for side in ("left", "right"))):
                return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "MISSING_TOPK_INPUT"}
            a, b = (_collections(list(candidates[side])) for side in ("left", "right"))
            if _bag(a) != _bag(b):
                return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "UNALIGNED_SELECTION_INPUT"}
            _topk(left, a, top_k)
            _topk(right, b, top_k)
            equal = True
            passed_status = "SEMANTICALLY_VALID"
        elif semantics == "approximate":
            if oracle is None:
                return {**result, "comparison_status": "NOT_COMPARABLE", "reason": "MISSING_EXACT_ORACLE"}
            fields = {"channel", "month_start", "named_line_count", "anonymous_line_count", "approximate_buyers"}
            a, b = _indexed(left, fields), _indexed(right, fields)
            expected = _indexed(oracle, fields - {"approximate_buyers"} | {"exact_buyers"})
            if expected.keys() != a.keys() or expected.keys() != b.keys():
                raise ValueError("Approximate grouping differs from exact oracle")
            ratio = APPROXIMATE_TOLERANCE if tolerance is None else Decimal(str(tolerance))
            result.update(errors=[], relative_tolerance=str(ratio), absolute_tolerance="1" if ratio else "0")
            equal = True
            with localcontext() as context:
                context.prec = 80
                for key, exact in expected.items():
                    for row, cardinality in ((exact, "exact_buyers"), (a[key], "approximate_buyers"), (b[key], "approximate_buyers")):
                        if any(type(row[field]) is not int or row[field] < 0
                               for field in ("named_line_count", "anonymous_line_count", cardinality)):
                            raise ValueError("Cardinality and line counts must be nonnegative integers")
                    if exact["exact_buyers"] > exact["named_line_count"]:
                        raise ValueError("Exact buyers exceed named sales lines")
                    if any(row[field] != exact[field] for row in (a[key], b[key])
                           for field in ("named_line_count", "anonymous_line_count")):
                        raise ValueError("Non-approximate count differs")
                    count = exact["exact_buyers"]
                    x, y = a[key]["approximate_buyers"], b[key]["approximate_buyers"]
                    allowed = max(Decimal(1), Decimal(count) * ratio) if count and ratio else Decimal(0)
                    left_error, right_error = abs(x - count), abs(y - count)
                    denominator = Decimal(max(count, 1))
                    result["errors"].append({"group": [str(value) if value is not None else None for value in key],
                        "exact_buyers": count, "left_estimate": x, "right_estimate": y,
                        "left_absolute_error": left_error, "right_absolute_error": right_error,
                        "allowed_absolute_error": str(allowed),
                        "left_relative_error": str(Decimal(left_error) / denominator),
                        "right_relative_error": str(Decimal(right_error) / denominator),
                        "cross_mode_relative_deviation": str(Decimal(abs(x - y)) / denominator)})
                    equal = equal and left_error <= allowed and right_error <= allowed
            passed_status = "APPROXIMATE_WITHIN_TOLERANCE"
        elif semantics == "floating-statistics":
            fields = {"channel", "month_start", "order_count", "known_order_count", "unknown_order_count",
                      "distribution_status", *FLOAT_COLUMNS}
            a, b = _indexed(left, fields), _indexed(right, fields)
            if a.keys() != b.keys():
                return {**result, "comparison_status": "BAG_DIFFERENT", "reason": "GROUPS_DIFFER"}
            limit = FLOAT_TOLERANCE if tolerance is None else Decimal(str(tolerance))
            result.update(errors=[], relative_tolerance=str(limit), absolute_tolerance=str(limit))
            equal = True
            with localcontext() as context:
                context.prec = 80
                for key, row in a.items():
                    other = b[key]
                    for values in (row, other):
                        if any(type(values[field]) is not int or values[field] < 0
                               for field in ("order_count", "known_order_count", "unknown_order_count")):
                            raise ValueError("Distribution counts must be nonnegative integers")
                        if values["known_order_count"] + values["unknown_order_count"] != values["order_count"]:
                            raise ValueError("Distribution counts do not sum to order count")
                        expected_status = "COMPLETE" if values["unknown_order_count"] == 0 else "INCOMPLETE"
                        if values["distribution_status"] != expected_status:
                            raise ValueError("Distribution status disagrees with unknown order count")
                    equal = equal and all(type(row[field]) is type(other[field]) and row[field] == other[field]
                                          for field in fields - set(FLOAT_COLUMNS))
                    for field in FLOAT_COLUMNS:
                        x, y = row[field], other[field]
                        for value in (x, y):
                            if value is not None and (type(value) not in (float, int, Decimal)
                                    or type(value) is float and not math.isfinite(value)
                                    or isinstance(value, Decimal) and not value.is_finite()):
                                raise ValueError("Statistics must contain finite numbers or NULL")
                        if x is None or y is None:
                            equal = equal and x is y
                            continue
                        difference = abs(Decimal(str(x)) - Decimal(str(y)))
                        allowed = max(limit, max(abs(Decimal(str(x))), abs(Decimal(str(y)))) * limit)
                        close = difference <= allowed if type(x) is float and type(y) is float else type(x) is type(y) and x == y
                        equal = equal and close
                        result["errors"].append({"group": [str(value) if value is not None else None for value in key],
                            "column": field, "left": str(x), "right": str(y),
                            "absolute_error": str(difference),
                            "allowed_absolute_error": str(allowed) if type(x) is float and type(y) is float else "0"})
            passed_status = "NUMERICAL_WITHIN_TOLERANCE"
        else:
            raise ValueError("Unknown result semantics")
        result["comparison_status"] = passed_status if equal else "BAG_DIFFERENT"
        if equal and node.get("static"):
            result["comparison_status"] = "SHARED_STATIC"
    except (ValueError, KeyError, TypeError, InvalidOperation) as exc:
        result["comparison_error"] = str(exc)
    return result
