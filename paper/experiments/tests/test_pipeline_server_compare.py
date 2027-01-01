# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

import builtins
from decimal import Decimal
import math
import socket

import duckdb
import pytest


@pytest.fixture(autouse=True)
def offline_only(monkeypatch):
    original_import = builtins.__import__

    def checked_import(name, *args, **kwargs):
        if name.split(".")[0] == "odps":
            raise AssertionError("SDK imports are forbidden")
        return original_import(name, *args, **kwargs)

    def blocked(*args, **kwargs):
        raise AssertionError("Network access is forbidden")

    monkeypatch.setattr(builtins, "__import__", checked_import)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)


@pytest.fixture
def api():
    from paper.experiments import odps as pipeline_server_compare
    return pipeline_server_compare


@pytest.fixture
def connection():
    with duckdb.connect(config={"threads": 2, "enable_external_access": False}) as connection:
        yield connection


@pytest.fixture
def bag(api, connection):
    def compare(columns, left, right):
        statement = api.server_bag_sql("left_data", "right_data", columns)
        types = {"ARRAY<STRING>": "VARCHAR[]", "DATETIME": "TIMESTAMP", "TIMESTAMP_NTZ": "TIMESTAMP_NS"}
        ddl = ", ".join(f'"{name}" {types.get(kind, kind)}' for name, kind in columns)
        placeholders = ", ".join("?" for _ in columns)
        for table, rows in (("left_data", left), ("right_data", right)):
            connection.execute(f"CREATE TABLE {table} ({ddl})")
            if rows:
                connection.executemany(f"INSERT INTO {table} VALUES ({placeholders})", rows)
        result = connection.execute(statement.replace("`", '"'))
        assert [column[0] for column in result.description] == ["difference_groups", "left_only", "right_only"]
        return api.parse_bag_result(result.fetchall())
    return compare


@pytest.mark.parametrize("kind", [
    "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE", "BOOLEAN", "STRING", "BINARY",
    "DATE", "DATETIME", "TIMESTAMP", "TIMESTAMP_NTZ", "DECIMAL", "DECIMAL(38,18)",
    "CHAR(255)", "VARCHAR(65535)", "ARRAY<STRING>",
])
def test_empty_tables_return_three_integer_zeros(bag, kind):
    assert bag([("value", kind)], [], []) == (0, 0, 0)


@pytest.mark.parametrize("left,right,expected", [
    ([], [(None,), (None,), (None,)], (1, 0, 3)),
    ([(None,), (None,)], [], (1, 2, 0)),
    ([(None,), ("",), ("NULL",)], [("NULL",), (None,), ("",)], (0, 0, 0)),
    ([(None,)], [("",)], (2, 1, 1)),
    ([("a",)] * 4, [("a",)], (1, 3, 0)),
    ([("a",)] * 2 + [("b",)], [("b",), ("a",), ("a",)], (0, 0, 0)),
    ([(None,), (None,), ("x",), ("x",), ("left",)],
     [(None,), ("x",), ("right",), ("right",)], (4, 3, 2)),
])
def test_bag_multiplicity_null_and_row_order(bag, left, right, expected):
    assert bag([("value", "STRING")], left, right) == expected


def test_grouping_uses_complete_original_rows(bag):
    assert bag([("a", "BIGINT"), ("b", "BIGINT")],
               [(1, 2), (3, 4), (None, 1)], [(1, 4), (3, 2), (1, None)]) == (6, 3, 3)


@pytest.mark.parametrize("kind,left,right", [
    ("DECIMAL(38,9)", "99999999999999999999999999999.123456789", "99999999999999999999999999999.123456788"),
    ("DECIMAL(38,9)", "-99999999999999999999999999999.123456789", "-99999999999999999999999999999.123456788"),
    ("DECIMAL(38,18)", "9007199254740993.000000000000000001", "9007199254740993.000000000000000002"),
    ("DECIMAL(38,18)", "-0.000000000000000001", "0.000000000000000001"),
])
def test_decimal_never_rounds_through_float(bag, kind, left, right):
    left, right = Decimal(left), Decimal(right)
    assert bag([("value", kind)], [(left,), (left,), (right,), (None,)],
               [(right,), (right,), (None,)]) == (2, 2, 1)


@pytest.mark.parametrize("left,right", [
    (9223372036854775807, 9223372036854775806),
    (-9223372036854775808, -9223372036854775807),
    (9007199254740992, 9007199254740993),
])
def test_large_integers_remain_distinct(bag, left, right):
    assert bag([("value", "BIGINT")], [(left,)], [(right,)]) == (2, 1, 1)


@pytest.mark.parametrize("kind,left,right", [
    ("DOUBLE", 0.1 + 0.2, 0.3),
    ("DOUBLE", math.nextafter(1.0, 2.0), 1.0),
    ("DOUBLE", 5e-324, 0.0),
    ("FLOAT", 1.0000001192092896, 1.0),
])
def test_float_comparison_has_no_tolerance(bag, kind, left, right):
    assert bag([("value", kind)], [(left,)], [(right,)]) == (2, 1, 1)


def test_finite_float_extremes_and_null_are_not_blocked(bag):
    rows = [(1.7976931348623157e308,), (-1.7976931348623157e308,), (5e-324,), (None,), (0.0,)]
    assert bag([("value", "DOUBLE")], rows, list(reversed(rows[:-1])) + [(-0.0,)]) == (0, 0, 0)


@pytest.mark.parametrize("kind", ["FLOAT", "DOUBLE"])
@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
@pytest.mark.parametrize("side", ["left", "right", "both"])
def test_nonfinite_values_never_pass_even_when_bags_match(bag, kind, value, side):
    left = [(None, 0), (1.0, 1)] + ([(value, 2)] * 2 if side != "right" else [])
    right = [(1.0, 1), (None, 0)] + ([(value, 2)] * 2 if side != "left" else [])
    with pytest.raises(NotImplementedError, match="NON_FINITE_FLOAT"):
        bag([("value", kind), ("key", "BIGINT")], left, right)


def test_all_float_columns_are_checked(bag):
    with pytest.raises(NotImplementedError, match="NON_FINITE_FLOAT"):
        bag([("a", "FLOAT"), ("b", "DOUBLE")], [(1.0, float("nan"))], [(1.0, float("nan"))])


def test_native_array_grouping_is_not_json_or_hash(api, bag):
    columns = [("item_ids", "ARRAY<STRING>")]
    statement = api.server_bag_sql("left_data", "right_data", columns)
    assert "`item_ids` AS bag_c0" in statement
    assert "GROUP BY bag_c0" in statement
    assert not any(token in statement.upper() for token in ("JSON", "HASH", "CONCAT", "DISTINCT", "SORT_ARRAY"))
    values = [None, [], [None], ["null"], [""], ["a,b"], ["a", "b"], ["a\"b"], ["a\\b"],
              ["\n"], ["\\n"], ["a", "a"], ["a"], ["b", "a"], ["a", None], [None, "a"],
              ["中文"], ['["a"]'], ["\x00"]]
    assert bag(columns, [(value,) for value in values], []) == (len(values), len(values), 0)


@pytest.mark.parametrize("left,right", [
    (None, []), ([], [None]), ([None], ["null"]), ([""], []),
    (["a,b"], ["a", "b"]), (["a", "b"], ["b", "a"]),
    (["a", "a"], ["a"]), (["\n"], ["\\n"]),
    (["a\"", "b"], ['a","b']), (["a\\", "b"], ["a", "\\b"]),
])
def test_array_null_boundaries_order_and_escaping_are_distinct(bag, left, right):
    assert bag([("item_ids", "ARRAY<STRING>")], [(left,), (left,)], [(right,)]) == (2, 2, 1)


def test_array_duplicates_cancel_without_losing_multiplicity(bag):
    assert bag([("item_ids", "ARRAY<STRING>")], [([],), ([None],), (["a", "a"],), (["a", "a"],)],
               [(["a", "a"],), ([None],), ([],)]) == (1, 1, 0)


def test_reserved_names_and_internal_alias_collisions(api, bag):
    columns = [("select", "BIGINT"), ("bag_side", "BIGINT"), ("bag_delta", "BIGINT"),
               ("bag_c0", "STRING"), ("bag_nonfinite", "DOUBLE")]
    assert bag(columns, [(1, 2, 3, "x", 0.5)], [(1, 2, 4, "x", 0.5)]) == (2, 1, 1)
    statement = api.server_bag_sql("select", "from", columns)
    assert "FROM `select`" in statement and "FROM `from`" in statement


def test_sql_is_one_readonly_exact_grouped_union(api):
    statement = api.server_bag_sql("left_data", "right_data", [("b", "BIGINT"), ("a", "DECIMAL(38,18)")])
    assert statement.startswith("SELECT ") and statement.count(";") == 1
    assert statement.count("UNION ALL") == 1
    assert statement.count("`b` AS bag_c0, `a` AS bag_c1") == 2
    assert "CAST(1 AS BIGINT) AS bag_side" in statement
    assert "CAST(-1 AS BIGINT) AS bag_side" in statement
    assert "GROUP BY bag_c0, bag_c1" in statement
    assert "HAVING SUM(bag_side) <> 0" in statement
    assert statement.count("COALESCE") == 2
    assert "COALESCE" not in statement.split("FROM (", 1)[1]
    assert not any(token in statement for token in ("HASH", "LIMIT", "DISTINCT", "DOUBLE", "FLOAT", "SELECT *"))


@pytest.mark.parametrize("left,right", [
    ("bigint", " BIGINT \n"), ("DECIMAL(38,18)", " decimal ( 38 , 18 ) "),
    ("array<string>", " ARRAY < STRING > "), ("VARCHAR(12)", "varchar ( 12 )"),
    ("TIMESTAMP_NTZ", " timestamp_ntz "),
])
def test_schema_normalizes_only_type_case_and_whitespace(api, left, right):
    assert api.schema_equal([("value", left)], (("value", right),))


def test_schema_order_names_width_and_types_must_match(api):
    columns = [("a", "BIGINT"), ("b", "STRING")]
    assert not api.schema_equal(columns, list(reversed(columns)))
    assert not api.schema_equal(columns, columns[:1])
    assert not api.schema_equal(columns, [("A", "BIGINT"), ("b", "STRING")])
    assert not api.schema_equal(columns, [("a", "DOUBLE"), ("b", "STRING")])
    assert not api.schema_equal([("x", "DECIMAL(10,2)")], [("x", "DECIMAL(10,3)")])
    assert not api.schema_equal([("x", "CHAR(10)")], [("x", "VARCHAR(10)")])


@pytest.mark.parametrize("name", [
    "", " x", "x ", "_x", "1x", "a.b", "a-b", "x\n", "`x`", 'x"', "x;DROP TABLE t", "x--", "x/*",
    "x\x00", "名称", "a" * 129, None, 1,
])
def test_reject_noncanonical_identifiers(api, name):
    with pytest.raises(ValueError):
        api.server_bag_sql(name, "right_data", [("x", "BIGINT")])
    with pytest.raises(ValueError):
        api.server_bag_sql("left_data", name, [("x", "BIGINT")])
    with pytest.raises(ValueError):
        api.server_bag_sql("left_data", "right_data", [(name, "BIGINT")])
    with pytest.raises(ValueError):
        api.schema_equal([(name, "BIGINT")], [(name, "BIGINT")])


@pytest.mark.parametrize("kind", [
    "", "UNKNOWN", "INTEGER", "B I G I N T", "DOUBLE PRECISION", "STRING; DROP TABLE t", "BIGINT--",
    "BIGINT /*comment*/", "BIGINT\x00", "BİGINT", "ＤＯＵＢＬＥ", "DECIMAL(0,0)", "DECIMAL(39,0)",
    "DECIMAL(10,11)", "DECIMAL(10,-1)", "DECIMAL(10,2);", "DECIMAL(1+1,0)", "DECIMAL(01,0)",
    "CHAR(0)", "CHAR(256)", "VARCHAR(65536)", "VARCHAR(1) COLLATE x", "STRING[]", "JSON",
    "ARRAY<INT>", "ARRAY<ARRAY<STRING>>", "ARRAY<STRING>;", "MAP<STRING,STRING>", "STRUCT<x:STRING>",
    "BIGINT" + " " * 129, None, 1,
])
def test_reject_unknown_complex_or_dangerous_types(api, kind):
    with pytest.raises(ValueError, match="type"):
        api.server_bag_sql("left_data", "right_data", [("x", kind)])
    with pytest.raises(ValueError, match="type"):
        api.schema_equal([("x", kind)], [("x", kind)])


@pytest.mark.parametrize("columns", [
    None, [], (), "x", {"x": "BIGINT"}, ["xx"], [("x",)], [("x", "BIGINT", "extra")],
    [("x", "BIGINT"), ("x", "STRING")], [("x", "BIGINT"), ("X", "BIGINT")],
])
def test_reject_missing_malformed_or_duplicate_columns(api, columns):
    with pytest.raises(ValueError):
        api.server_bag_sql("left_data", "right_data", columns)
    with pytest.raises(ValueError):
        api.schema_equal(columns, [("x", "BIGINT")])
    with pytest.raises(ValueError):
        api.schema_equal([("x", "BIGINT")], columns)


@pytest.mark.parametrize("rows", [
    None, [], [None], [(0, 0)], [(0, 0, 0, 0)], [(0, 0, 0), (0, 0, 0)],
    [(None, 0, 0)], [(0, None, 0)], [(0, 0, None)], [(False, 0, 0)], [(0.0, 0, 0)],
    [(Decimal(0), 0, 0)], [("0", 0, 0)], [(float("nan"), 0, 0)], [(float("inf"), 0, 0)],
    [(-1, 0, 0)], [(1, -1, 1)], [(0, 1, 0)], [(1, 0, 0)], [(3, 1, 1)],
])
def test_missing_or_invalid_result_is_never_coerced_to_equal(api, rows):
    with pytest.raises(ValueError):
        api.parse_bag_result(rows)


def test_capability_marker_and_valid_result_contract(api):
    with pytest.raises(NotImplementedError, match="NON_FINITE_FLOAT"):
        api.parse_bag_result([api.NON_FINITE_RESULT])
    assert api.parse_bag_result(iter([(0, 0, 0)])) == (0, 0, 0)
    assert api.parse_bag_result([[2, 2**60, 2**60 + 1]]) == (2, 2**60, 2**60 + 1)


def test_result_reader_stops_after_two_rows(api):
    def rows():
        yield (0, 0, 0)
        yield (0, 0, 0)
        raise AssertionError("Result reader is not bounded")

    with pytest.raises(ValueError, match="exactly one"):
        api.parse_bag_result(rows())


def test_shared_exact_dispatch_preserves_duplicate_bags_and_nearfloat_negatives():
    from ivmark.workload.validation import validate_node

    node = {"result_semantics": "exact"}
    left, right = [{"value": 1.0}] * 2, [{"value": 1.0}]
    assert validate_node(node, left, right)["comparison_status"] == "BAG_DIFFERENT"
    assert validate_node(node, left, list(reversed(left)))["comparison_status"] == "BAG_EQUAL"
    assert validate_node(node, [{"value": math.nextafter(1.0, 2.0)}], right)["comparison_status"] == "BAG_DIFFERENT"


def test_shared_dispatch_never_certifies_approximate_without_exact_oracle():
    from ivmark.workload.validation import validate_node

    values = [{"channel": "store", "month_start": "2003-03-01", "approximate_buyers": 10,
               "named_line_count": 12, "anonymous_line_count": 0}]
    result = validate_node({"result_semantics": "approximate"}, values, values)
    assert result["comparison_status"] == "NOT_COMPARABLE" and result["reason"] == "MISSING_EXACT_ORACLE"
    result = validate_node({"result_semantics": "approximate"}, values, values, oracle=values)
    assert result["comparison_status"] == "COMPARE_FAILED"  # Legacy estimate is not an exact reference.
    exact = [{k: v for k, v in values[0].items() if k != "approximate_buyers"} | {"exact_buyers": 10}]
    result = validate_node({"result_semantics": "approximate"}, values, values, oracle=exact)
    assert result["comparison_status"] == "APPROXIMATE_WITHIN_TOLERANCE"


def distribution(channel="store", month="2026-01-01"):
    return {"channel": channel, "month_start": month, "order_count": 10,
            "known_order_count": 10, "unknown_order_count": 0, "distribution_status": "COMPLETE",
            "mean_known": 1.0, "variance_known": 0.25, "stddev_known": 0.5,
            "median_known": 1.0, "p90_known": 2.0}


@pytest.mark.parametrize("field", ["mean_known", "variance_known", "stddev_known", "median_known", "p90_known"])
@pytest.mark.parametrize("delta,status", [(5e-10, "NUMERICAL_WITHIN_TOLERANCE"), (1e-7, "BAG_DIFFERENT")])
@pytest.mark.parametrize("magnitude", [1.0, 1e6])
def test_shared_floating_dispatch_pairs_complete_a26_groups_and_all_five_statistics(field, delta, status, magnitude):
    from ivmark.workload.validation import validate_node
    left = [distribution(), distribution("web"), distribution(month="2026-02-01")]
    left[0][field] = magnitude
    right = [dict(row) for row in reversed(left)]
    right[-1][field] += delta * magnitude  # Exercise both absolute floor and relative tolerance.
    result = validate_node({"name": "ads_order_value_distribution", "result_semantics": "floating-statistics"}, left, right)
    assert result["comparison_status"] == status
    assert Decimal(result["relative_tolerance"]) == Decimal("1e-9")
    assert Decimal(result["absolute_tolerance"]) == Decimal("1e-9")
    assert len(result["errors"]) == 15


@pytest.mark.parametrize("value", [None, 2**60 + 1, Decimal("123456789012345678.123456789012345678")])
def test_shared_floating_dispatch_accepts_matching_exact_decimal_integer_and_null(value):
    from ivmark.workload.validation import validate_node
    row = {**distribution(), "mean_known": value}
    assert validate_node({"result_semantics": "floating-statistics"}, [row], [dict(row)])["comparison_status"] == "NUMERICAL_WITHIN_TOLERANCE"


@pytest.mark.parametrize("damage", ["missing_column", "extra_column", "duplicate_group", "missing_group",
                                   "decimal", "integer", "null", "status", "counts", "nonfinite"])
def test_shared_floating_dispatch_keeps_exact_projection_and_never_uses_bag_bypass(damage):
    from ivmark.workload.validation import validate_node
    left, right = [distribution()], [distribution()]
    if damage == "missing_column":
        right[0].pop("p90_known")
    elif damage == "extra_column":
        right[0]["extra"] = 1
    elif damage == "duplicate_group":
        right.append(dict(right[0]))
    elif damage == "missing_group":
        right = []
    elif damage == "decimal":
        left[0]["mean_known"] = Decimal("1.000000000000000001")
        right[0]["mean_known"] = Decimal("1.000000000000000002")
    elif damage == "integer":
        left[0]["mean_known"], right[0]["mean_known"] = 2**60, 2**60 + 1
    elif damage == "null":
        right[0]["mean_known"] = None
    elif damage == "status":
        right[0]["distribution_status"] = "INCOMPLETE"
    elif damage == "counts":
        right[0]["known_order_count"] += 1
    else:
        left[0]["mean_known"] = right[0]["mean_known"] = float("nan")
    node = {"result_semantics": "floating-statistics"}
    assert validate_node(node, left, right, bag_difference=0)["comparison_status"] in {"BAG_DIFFERENT", "COMPARE_FAILED"}
    assert validate_node(node, bag_difference=0)["comparison_status"] == "NOT_COMPARABLE"


@pytest.mark.parametrize("truth,left,right,status", [
    (100, 98, 102, "APPROXIMATE_WITHIN_TOLERANCE"),
    (100, 97, 97, "BAG_DIFFERENT"), (100, 100, 103, "BAG_DIFFERENT"),
    (5, 4, 6, "APPROXIMATE_WITHIN_TOLERANCE"), (0, 0, 0, "APPROXIMATE_WITHIN_TOLERANCE"),
    (0, 0, 1, "BAG_DIFFERENT"),
])
def test_shared_approximate_accuracy_is_independent_for_each_mode_and_zero_truth(truth, left, right, status):
    from ivmark.workload.validation import validate_node
    group = {"channel": "store", "month_start": "2026-01-01", "named_line_count": 200, "anonymous_line_count": 2}
    result = validate_node({"result_semantics": "approximate"}, [{**group, "approximate_buyers": left}],
                           [{**group, "approximate_buyers": right}], oracle=[{**group, "exact_buyers": truth}], bag_difference=0)
    assert result["comparison_status"] == status
    assert Decimal(result["errors"][0]["cross_mode_relative_deviation"]) == Decimal(abs(left - right)) / max(truth, 1)
    if truth == 100 and left == 98:
        assert Decimal(result["errors"][0]["cross_mode_relative_deviation"]) > Decimal(".02")
        assert status == "APPROXIMATE_WITHIN_TOLERANCE"  # Diagnostic, not a second gate.


@pytest.mark.parametrize("semantics", ["wall-clock-dependent", "unordered-array-membership", "tie-permitted-top-k"])
@pytest.mark.parametrize("field", ["timezone", "evaluation_time", "source_snapshot"])
def test_shared_dispatch_requires_all_three_aligned_clock_fields(semantics, field):
    from ivmark.workload.validation import validate_node

    stamp = {"timezone": "UTC", "evaluation_time": "2003-04-01T00:00:00", "source_snapshot": "v1"}
    clocks = {"left": stamp, "right": {**stamp, field: "different"}}
    result = validate_node({"result_semantics": semantics}, [], [], clocks=clocks)
    assert result["comparison_status"] == "NOT_COMPARABLE"
    assert result["reason"] == "UNALIGNED_WALL_CLOCK_OR_SNAPSHOT"


@pytest.mark.parametrize("damage", [None, "omitted_higher", "duplicate_rank", "payload"])
def test_shared_dispatch_accepts_legal_ties_but_rejects_illegal_topk(damage):
    from ivmark.workload.validation import validate_node

    def candidate(name, count):
        return {"customer_id": name, "item_ids": ["item"], "order_count": count,
                "line_count": count, "unknown_item_count": 0}

    candidates = [candidate("best", 3), candidate("tie-a", 2), candidate("tie-b", 2), candidate("last", 1)]
    left = [{**candidates[0], "customer_rank": 1}, {**candidates[1], "customer_rank": 2}]
    right = [{**candidates[0], "customer_rank": 1}, {**candidates[2], "customer_rank": 2}]
    if damage == "omitted_higher":
        right = [{**candidates[1], "customer_rank": 1}, {**candidates[2], "customer_rank": 2}]
    elif damage == "duplicate_rank":
        right[1]["customer_rank"] = 1
    elif damage == "payload":
        right[1]["item_ids"] = ["foreign-item"]
    stamp = {"timezone": "UTC", "evaluation_time": "2003-04-01T00:00:00", "source_snapshot": "v1"}
    result = validate_node({"result_semantics": "tie-permitted-top-k"}, left, right,
                           candidates={"left": candidates, "right": candidates},
                           clocks={"left": stamp, "right": stamp}, top_k=2)
    assert result["comparison_status"] == ("SEMANTICALLY_VALID" if damage is None else "COMPARE_FAILED")
