# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
import json
import math
import re
import struct

import pytest
from sqlglot import exp, parse_one

pytest.importorskip("duckdb")

from ivmark.data.schema import table_specs
from ivmark.workload.definition import load_workload
from ivmark.workload.rewrite import build_name_map, rewrite
from ivmark.workload.validation import validate_local_invariant, validate_node
from ivmark.workload.verify import (
    CONTRACT, QUERY_DIR, adapt_sql, connect, control_errors, create_inputs,
    duplicate_keys, execute, insert_rows, output_errors, queries, topology,
)


def test_bulk_scalar_input_loading_keeps_exact_bags_and_numeric_boundaries():
    with connect() as connection:
        for name in ("single_input", "bulk_input"):
            connection.execute(f'CREATE TABLE {name} (k BIGINT, text STRING, day DATE, amount DECIMAL(38,18), value DOUBLE)')
        values = [float("nan"), float("inf"), float("-inf"), -0.0, None, 0.1, 1.0000000000000002]
        rows = [{"k": index, "text": "引号'\t换行\n" if index % 2 else None,
                 "day": date(2003, 1, 1), "amount": Decimal("12345678901234567890.123456789012345678"),
                 "value": values[index % len(values)]} for index in range(513)]
        rows.append({"k": 9223372036854775807, "text": "", "day": None, "amount": None, "value": None})
        for row in rows:
            connection.execute('INSERT INTO single_input VALUES (?, ?, ?, ?, ?)', list(row.values()))
        insert_rows(connection, "bulk_input", iter(rows))
        assert connection.execute('SELECT * FROM single_input EXCEPT ALL SELECT * FROM bulk_input').fetchall() == []
        assert connection.execute('SELECT * FROM bulk_input EXCEPT ALL SELECT * FROM single_input').fetchall() == []
        assert math.isnan(connection.execute('SELECT value FROM bulk_input WHERE k=0').fetchone()[0])
        assert struct.pack('>d', connection.execute('SELECT value FROM bulk_input WHERE k=3').fetchone()[0]) == struct.pack('>d', -0.0)
        connection.execute('CREATE TABLE shape_input (k BIGINT, text STRING)')
        insert_rows(connection, "shape_input", [{"k": 1}, {"text": None, "k": 2}, {"k": 3, "text": ""}])
        insert_rows(connection, "shape_input", [])
        assert connection.execute('SELECT * FROM shape_input ORDER BY k').fetchall() == [(1, None), (2, None), (3, "")]


# Original templates used simple identifier <=> joins at exactly these sites.
# Keep the oracle local to tests; both FULL and INCREMENTAL use the same new SQL.
NULLSAFE_JOIN_KEYS = {
    "dws_current_item": [("i.item_id", "a.item_id", "STRING")],
    "dws_order_reconciliation": [("s.order_id", "r.order_id", "BIGINT")],
    "dws_inventory_network": [("i.item_id", "n.item_id", "STRING")],
    "ads_event_day_cashflow": [
        ("s.channel", "r.channel", "STRING"),
        ("s.event_date", "r.event_date", "DATE"),
    ],
    "ads_store_month_growth": [],
}
STRING_JOIN_VALUES = [None, "", "N", "V", "VN", "商品'O\\Reilly"]
GROWTH_SELF_JOIN_SQL = """
WITH months AS (
    SELECT store_id,
           CAST(CONCAT(SUBSTR(CAST(sold_date AS STRING), 1, 7), '-01') AS DATE) AS month_start,
           SUM(order_count) AS order_count, SUM(gross_known) AS gross_known,
           SUM(gross_unknown) AS gross_unknown, SUM(refund_known) AS refund_known,
           SUM(refund_unknown) AS refund_unknown, SUM(net_known) AS net_known
    FROM dws_store_day
    GROUP BY store_id, CAST(CONCAT(SUBSTR(CAST(sold_date AS STRING), 1, 7), '-01') AS DATE)
)
SELECT c.store_id, c.month_start, c.order_count, c.gross_known, c.gross_unknown,
       CASE WHEN c.gross_unknown = 0 THEN c.gross_known END AS gross_total,
       c.refund_known, c.refund_unknown,
       CASE WHEN c.refund_unknown = 0 THEN c.refund_known END AS refund_total,
       c.net_known,
       CASE WHEN c.gross_unknown = 0 AND c.refund_unknown = 0 THEN c.net_known END AS net_total,
       p.month_start AS previous_month_start, p.order_count AS previous_order_count,
       p.gross_known AS previous_gross_known, p.gross_unknown AS previous_gross_unknown,
       CASE WHEN p.gross_unknown = 0 THEN p.gross_known END AS previous_gross_total,
       p.refund_known AS previous_refund_known, p.refund_unknown AS previous_refund_unknown,
       CASE WHEN p.refund_unknown = 0 THEN p.refund_known END AS previous_refund_total,
       p.net_known AS previous_net_known,
       CASE WHEN p.gross_unknown = 0 AND p.refund_unknown = 0 THEN p.net_known END AS previous_net_total,
       CASE WHEN c.gross_unknown = 0 AND p.gross_unknown = 0 AND p.gross_known <> 0
            THEN 1.0 * (c.gross_known - p.gross_known) / p.gross_known END AS gross_growth_rate,
       CASE WHEN c.gross_unknown = 0 AND c.refund_unknown = 0
                  AND p.gross_unknown = 0 AND p.refund_unknown = 0 AND p.net_known <> 0
            THEN 1.0 * (c.net_known - p.net_known) / p.net_known END AS net_growth_rate
FROM months c LEFT JOIN months p
ON c.store_id IS NOT DISTINCT FROM p.store_id
AND p.month_start = CAST(DATEADD(c.month_start, -1, 'mm') AS DATE);
"""


def encoded_join_key(column, kind):
    assert kind in ("STRING", "BIGINT", "DATE")
    value = column if kind == "STRING" else f"CAST({column} AS STRING)"
    return f"CASE WHEN {column} IS NULL THEN 'N' ELSE CONCAT('V', {value}) END"


def original_nullsafe_sql(name, sql):
    if name == "ads_store_month_growth":
        source = re.search(r"\bFROM\s+(\w*dws_store_day\w*)\b", sql)[1]
        return GROWTH_SELF_JOIN_SQL.replace("dws_store_day", source)
    for left, right, kind in NULLSAFE_JOIN_KEYS[name]:
        nullsafe = f"{left} <=> {right}"
        if nullsafe in sql:
            sql = sql.replace(nullsafe, f"{left} IS NOT DISTINCT FROM {right}")
        else:
            encoded = f"{encoded_join_key(left, kind)} = {encoded_join_key(right, kind)}"
            assert sql.count(encoded) == 1, (name, encoded)
            sql = sql.replace(encoded, f"{left} IS NOT DISTINCT FROM {right}")
    return sql


def assert_original_nullsafe_bag(connection, program, name):
    result = connection.execute("SELECT * FROM " + name)
    columns, actual = result.description, Counter(result.fetchall())
    result = connection.execute(adapt_sql(original_nullsafe_sql(name, program[0][name])))
    assert result.description == columns, name
    assert Counter(result.fetchall()) == actual, name


@pytest.fixture(scope="module")
def program():
    connection = connect()
    sql = queries()
    reads, edges, waves = topology(connection, sql)
    connection.close()
    return sql, reads, edges, waves


@pytest.fixture
def database(program):
    connection = connect()
    create_inputs(connection)
    sql, _, _, waves = program
    execute(connection, sql, waves, prefixes=("pipeline_", "dwd_"))
    first = date(2002, 12, 1)
    insert_rows(connection, "dwd_date_dim", [
        {"d_date_sk": (first + timedelta(days=i) - date(1970, 1, 1)).days + 2440588,
         "d_date": str(first + timedelta(days=i))}
        for i in range(151)
    ])
    insert_rows(connection, "dwd_warehouse", [{"bench_key": 1, "bench_id": "warehouse-1"}])
    connection.execute("INSERT INTO pipeline_expected_warehouses VALUES (1)")
    yield connection
    connection.close()


def run_downstream(connection, program):
    execute(connection, program[0], program[3], prefixes=("pipeline_", "dws_", "ads_"))
    # Every existing business fixture also checks the old join's schema and bag,
    # including after updates/deletes and report-clock changes.
    for name in NULLSAFE_JOIN_KEYS:
        assert_original_nullsafe_bag(connection, program, name)


def sale(connection, *, channel="store", order=1, line=1, item="item-1", item_sk=1,
         buyer=1, sold="2003-03-01", gross="10.00", quantity=1, warehouse=1, store=1,
         promo=None, ship="2003-03-03"):
    prefix = {"store": "ss", "catalog": "cs", "web": "ws"}[channel]
    row = {"bench_order_id": order, "bench_line_number": line, "bench_item_sk": item_sk,
           "bench_item_id": item, "bench_buyer_sk": buyer, "bench_sold_date": sold,
           "bench_store_sk": store if channel == "store" else None,
           "bench_warehouse_sk": warehouse if channel != "store" else None,
           "bench_ship_mode_sk": 1 if channel != "store" else None,
           "bench_promo_sk": promo, "bench_ship_date": ship if channel != "store" else None,
           prefix + "_quantity": quantity, prefix + "_net_paid": gross,
           prefix + "_coupon_amt": "1.00"}
    if channel != "store":
        row[prefix + "_ext_ship_cost"] = "2.00"
    insert_rows(connection, "dwd_" + channel + "_sales", [row])


def refund(connection, *, channel="store", order=1, line=1, item="item-1", item_sk=1,
           returned="2003-03-20", amount="10.00", quantity=1, reason=1):
    prefix = {"store": "sr", "catalog": "cr", "web": "wr"}[channel]
    amount_column = "cr_return_amount" if channel == "catalog" else prefix + "_return_amt"
    row = {"bench_order_id": order, "bench_line_number": line,
           "bench_item_sk": item_sk, "bench_item_id": item,
           "bench_return_date": returned, "bench_reason_sk": reason,
           prefix + "_return_quantity": quantity, amount_column: amount}
    insert_rows(connection, "dwd_" + channel + "_returns", [row])


def fetch(connection, table):
    result = connection.execute("SELECT * FROM " + table)
    columns = [column[0] for column in result.description]
    return [dict(zip(columns, row)) for row in result.fetchall()]


def selection_rows(connection, name, source, *, groups, multiple):
    node = next(node for node in CONTRACT["ads"] if node["name"] == name)
    rows, candidates = fetch(connection, name), fetch(connection, source)
    invariant = validate_local_invariant(node, rows, candidates=candidates)
    assert invariant["invariant_status"] == "PASSED", invariant
    assert invariant["selection_coverage"] == {"group_count": groups, "multiple_candidate_groups": multiple}
    assert validate_node(node, rows, rows, candidates={"left": candidates, "right": candidates})[
        "comparison_status"] == "SEMANTICALLY_VALID"
    return rows


def test_all_83_bind_and_declared_target_keys_are_unique(database, program):
    import sqlglot
    run_downstream(database, program)
    assert len(program[0]) == 74
    keyed = 0
    for node in CONTRACT["dws"] + CONTRACT["ads"]:
        columns = [row[0] for row in database.execute("DESCRIBE " + node["name"]).fetchall()]
        expected = sqlglot.parse_one(program[0][node["name"]], read="hive").named_selects
        if "*" not in expected:
            assert columns == expected
        if "target_key" in node:
            keyed += 1
            assert set(node["target_key"]) <= set(columns)
            assert duplicate_keys(database, node["name"], node["target_key"]) == 0
    assert keyed >= 2
    assert not control_errors(database)
    assert not output_errors(database)


def test_framework_loader_uses_the_unified_actual_edges(program):
    loaded = load_workload()
    assert loaded["query_count"] == 74
    assert {k: v for k, v in loaded["edges"].items() if v} == {k: v for k, v in program[2].items() if v}
    assert loaded["waves"] == program[3]


def test_manifest_matches_sql_hashes_and_real_read_edges(program):
    import hashlib

    from ivmark.workload.definition import load_workload
    manifest = load_workload()
    assert manifest["query_count"] == 74
    selections = {node["name"]: (node["id"], node["result_semantics"], node["reads"])
                  for node in manifest["nodes"]
                  if node["result_semantics"] in ("arbitrary-member", "tie-permitted-argmax")}
    assert selections == {
        "ads_order_item_collections": ("A27", "arbitrary-member", ["dws_sales_lines"]),
        "ads_channel_month": ("A01", "tie-permitted-argmax", ["dws_channel_day"]),
    }
    assert sum(node["static"] for node in manifest["nodes"]) == 7
    approximate = [node for node in manifest["nodes"] if node.get("result_semantics") == "approximate"]
    assert [node["id"] for node in approximate] == ["A28"]
    assert next(n for n in CONTRACT["ads"] if n["id"] == "A28")["local_numerical_oracle"] is True
    assert manifest["waves"] == program[3]
    for node in manifest["nodes"]:
        content = (QUERY_DIR / (node["name"] + ".osql")).read_bytes()
        assert hashlib.sha256(content).hexdigest() == node["sha256"]
        assert node["reads"] == program[1][node["name"]]
    with connect() as connection:
        create_inputs(connection)
        schemas = execute(connection, program[0], program[3])
        for node in manifest["nodes"]:
            assert schemas[node["name"]], node["name"]
            assert len({c["name"] for c in schemas[node["name"]]}) == len(schemas[node["name"]])


def test_dwd_column_inventory_preserves_361_targets(database, program):
    import sqlglot

    static = {"date_dim", "time_dim", "income_band", "reason", "ship_mode", "customer_demographics", "household_demographics"}
    count = 0
    for name in CONTRACT["dwd"]:
        if name in static or name == "recent_store_sales":
            continue
        sql = program[0]["dwd_" + name]
        expected = sqlglot.parse_one(sql, read="hive").named_selects
        actual = [row[0] for row in database.execute("DESCRIBE dwd_" + name).fetchall()]
        assert actual == expected
        count += sum(not column.startswith("bench_") for column in expected)
    assert count == 361


def test_prefix_rewrite_matches_parser_relations(program):
    connection = connect()
    for mode in ("_incr", "_full"):
        mapping = build_name_map("pipeline_test_", list(table_specs()) + list(CONTRACT["controls"]),
                                 list(program[0]), mode)
        for name, sql in program[0].items():
            actual = connection.get_table_names(adapt_sql(rewrite(sql, mapping)))
            assert actual == {mapping[relation] for relation in program[1][name]}, name
            if name in NULLSAFE_JOIN_KEYS:
                original_nullsafe_sql(name, rewrite(sql, mapping))
    connection.close()


def test_order_refunds_do_not_fan_out_and_full_refund_keeps_purchase(database, program):
    sale(database, line=1, gross="10.00")
    sale(database, line=2, item="item-2", item_sk=2, gross="20.00")
    refund(database, line=1, amount="10.00")
    refund(database, line=2, item="item-2", item_sk=2, amount="20.00")
    run_downstream(database, program)
    order = fetch(database, "dws_order_reconciliation")[0]
    assert order["gross_known"] == Decimal("30")
    assert order["refund_known"] == Decimal("30")
    assert order["net_known"] == Decimal("0")
    assert order["order_count"] == 1
    assert fetch(database, "dws_customer_month")[0]["order_count"] == 1


def test_absent_and_unknown_refunds_are_not_conflated(database, program):
    sale(database, order=1)
    sale(database, order=2)
    refund(database, order=2, amount=None)
    run_downstream(database, program)
    orders = {row["order_id"]: row for row in fetch(database, "dws_order_reconciliation")}
    assert orders[1]["refund_known"] == 0 and orders[1]["refund_unknown"] == 0
    assert orders[2]["refund_known"] == 0 and orders[2]["refund_unknown"] == 1
    assert fetch(database, "dws_channel_day")[0]["refund_unknown"] == 1


def test_reconciliation_encoded_order_keys_preserve_fanout_and_plain_channel_join(database, program):
    run_downstream(database, program)
    # Direct parent fixtures deliberately include duplicate groups to test bag semantics.
    orders = [None, 0, -1, 2**63 - 1]
    for order in orders + [1]:
        insert_rows(database, "dws_sales_orders", [
            {"channel": "store", "order_id": order, "line_count": 1,
             "gross_known": "10.00", "gross_unknown": 0}
        ] * 2)
    for order in orders:
        insert_rows(database, "dws_return_orders", [
            {"channel": "store", "order_id": order, "return_line_count": 1,
             "refund_known": "2.00", "refund_unknown": 0}
        ] * 3)
    insert_rows(database, "dws_sales_orders", [{"channel": None, "order_id": None}])
    insert_rows(database, "dws_return_orders", [
        {"channel": None, "order_id": None, "return_line_count": 1, "refund_known": "99.00"}
    ])
    name = "dws_order_reconciliation"
    execute(database, program[0], [[name]])
    assert_original_nullsafe_bag(database, program, name)
    rows = fetch(database, name)
    assert len(rows) == 27
    for order in orders:
        matched = [row for row in rows if row["channel"] == "store" and row["order_id"] == order]
        assert len(matched) == 6
        assert all(row["refund_known"] == 2 and row["net_known"] == 8 for row in matched)
    assert all(row["return_line_count"] == row["refund_known"] == 0
               for row in rows if row["channel"] is None or row["order_id"] == 1)


def test_basket_deduplicates_items_per_order_not_across_channels(database, program):
    for channel in ("store", "web"):
        sale(database, channel=channel, line=1, item="A", item_sk=1)
        sale(database, channel=channel, line=2, item="A", item_sk=2)
        sale(database, channel=channel, line=3, item="B", item_sk=3)
    run_downstream(database, program)
    pair = fetch(database, "dws_basket_pairs")
    assert len(pair) == 1
    assert (pair[0]["item_a"], pair[0]["item_b"], pair[0]["order_count"]) == ("A", "B", 2)
    memberships = fetch(database, "dws_item_customer_month")
    assert len(memberships) == 2
    assert next(row for row in memberships if row["item_id"] == "A")["supporting_line_count"] == 4


def test_customer_month_counts_calendar_days_across_channels(database, program):
    sale(database, channel="store", sold="2003-03-01")
    sale(database, channel="web", sold="2003-03-01")
    sale(database, order=2, sold="2003-03-02")
    sale(database, order=3, buyer=None, sold="2003-03-02")
    run_downstream(database, program)
    customer = fetch(database, "dws_customer_month")[0]
    assert customer["order_count"] == 3
    assert customer["active_days"] == 2
    assert customer["channel_count"] == 2
    assert sum(row["order_count"] for row in fetch(database, "dws_channel_day")) == 4


def test_missing_current_item_keeps_historical_money(database, program):
    sale(database, item="missing-product", gross="42.00")
    run_downstream(database, program)
    row = fetch(database, "dws_current_category_day")[0]
    assert row["category_id"] == "UNCLASSIFIED"
    assert row["gross_known"] == 42


def test_current_item_null_identity_ranking_and_inactive_retention(database, program):
    rows = []
    for item in STRING_JOIN_VALUES:
        for key, start, version, end in [
            (1, "2003-01-01", 99, None),
            (2, "2003-03-31", 1, None),
            (3, "2003-03-31", 2, None),
            (4, "2003-03-31", 2, "2003-03-31"),
            (5, "2003-04-01", 3, None),
            (6, "2003-03-30", 9, "2003-03-30"),
        ]:
            rows.append({"bench_id": item, "bench_key": key, "bench_valid_from": start,
                         "bench_source_version": version, "bench_valid_to": end,
                         "i_category_id": key, "i_category": f"Category {key}",
                         "i_product_name": f"Product {key}"})
    rows.extend([
        {"bench_id": "EXPIRED", "bench_key": 7, "bench_valid_from": "2003-01-01",
         "bench_valid_to": "2003-03-30"},
        {"bench_id": "FUTURE", "bench_key": 8, "bench_valid_from": "2003-04-01"},
        {"bench_id": "UNDATED", "bench_key": 9, "bench_valid_from": None},
        {"bench_id": "NULL_SK", "bench_key": None, "bench_valid_from": "2003-01-01"},
    ])
    insert_rows(database, "dwd_item", rows)
    run_downstream(database, program)
    actual = fetch(database, "dws_current_item")
    assert len(actual) == len(STRING_JOIN_VALUES) + 4
    by_item = {row["item_id"]: row for row in actual}
    for item in STRING_JOIN_VALUES:
        assert by_item[item] == {"item_id": item, "item_sk": 4, "category_id": "4",
                                 "category_name": "Category 4", "item_name": "Product 4",
                                 "item_status": "ACTIVE"}
    for item in ("EXPIRED", "FUTURE", "UNDATED"):
        assert by_item[item]["item_status"] == "INACTIVE"
        assert by_item[item]["category_id"] == "UNCLASSIFIED"
        assert by_item[item]["item_sk"] is None
    assert by_item["NULL_SK"]["item_status"] == "ACTIVE"
    assert by_item["NULL_SK"]["item_sk"] is None

    # Remove currently valid versions, retaining expired/future NULL history.
    database.execute("DELETE FROM dwd_item WHERE bench_id IS NULL AND bench_key IN (1, 2, 3, 4)")
    run_downstream(database, program)
    after = fetch(database, "dws_current_item")
    assert len(after) == len(actual)
    assert next(row for row in after if row["item_id"] is None) == {
        "item_id": None, "item_sk": None, "category_id": "UNCLASSIFIED",
        "category_name": None, "item_name": None, "item_status": "INACTIVE",
    }


def test_latest_null_inventory_does_not_reuse_old_quantity(database, program):
    insert_rows(database, "dwd_inventory", [
        {"bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-20", "inv_quantity_on_hand": 100},
        {"bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": None},
    ])
    run_downstream(database, program)
    latest = fetch(database, "dws_inventory_latest")[0]
    assert latest["inventory_date"] == date(2003, 3, 31)
    assert latest["quantity"] is None
    assert latest["observation_status"] == "UNKNOWN_QTY"
    network = fetch(database, "dws_inventory_network")[0]
    assert network["observed_warehouse_count"] == 1
    assert network["unknown_quantity_count"] == 1


@pytest.mark.parametrize("warehouse_count", [0, 1, 5])
def test_network_counts_declared_warehouses_without_expanding_item_rows(database, program, warehouse_count):
    database.execute("DELETE FROM pipeline_expected_warehouses")
    insert_rows(database, "pipeline_expected_warehouses", [{"warehouse_sk": i + 1} for i in range(warehouse_count)])
    insert_rows(database, "dwd_inventory", [
        {"bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 10},
        {"bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 9,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 999},
        {"bench_item_id": "B", "bench_item_sk": 2, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": None},
        {"bench_item_id": "FUTURE", "bench_item_sk": 3, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-04-01", "inv_quantity_on_hand": 100},
        {"bench_item_id": None, "bench_item_sk": 4, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 7},
        {"bench_item_id": None, "bench_item_sk": 4, "bench_warehouse_sk": 9,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 777},
        {"bench_item_id": "N", "bench_item_sk": 5, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 3},
        {"bench_item_id": "OUTSIDE", "bench_item_sk": 6, "bench_warehouse_sk": 9,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 999},
        {"bench_item_id": "NULL_WH", "bench_item_sk": 7, "bench_warehouse_sk": None,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 999},
    ])
    run_downstream(database, program)
    rows = fetch(database, "dws_inventory_network")
    assert len(rows) == 7
    by_item = {r["item_id"]: r for r in rows}
    assert all(r["expected_warehouse_count"] == warehouse_count for r in rows)
    assert by_item["A"]["stock_known"] == (10 if warehouse_count else 0)
    assert by_item["B"]["unknown_quantity_count"] == (1 if warehouse_count else 0)
    assert by_item[None]["stock_known"] == (7 if warehouse_count else 0)
    assert by_item["N"]["stock_known"] == (3 if warehouse_count else 0)
    for item in ("FUTURE", "OUTSIDE", "NULL_WH"):
        assert by_item[item]["observed_warehouse_count"] == 0
        assert by_item[item]["stock_known"] == 0
        assert by_item[item]["oldest_observation"] is None
        assert by_item[item]["newest_observation"] is None


def test_demand_is_online_only_and_requires_full_calendar_coverage(database, program):
    sale(database, channel="store", quantity=999)
    sale(database, channel="web", quantity=28, sold="2003-03-31")
    run_downstream(database, program)
    row = fetch(database, "dws_item_demand_28d")[0]
    assert row["quantity_known"] == 28 and row["covered_days"] == 28
    assert row["daily_demand"] == 1
    database.execute("UPDATE pipeline_clock SET observed_start=DATE '2003-03-20'")
    run_downstream(database, program)
    row = fetch(database, "dws_item_demand_28d")[0]
    assert row["covered_days"] == 12
    assert row["daily_demand"] is None


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_warehouse_cover_encoded_compound_keys_keep_missing_and_duplicate_stock(database, program):
    run_downstream(database, program)
    for item in STRING_JOIN_VALUES:
        for warehouse in (None, 0, -1, 2**63 - 1):
            insert_rows(database, "dws_warehouse_demand_day", [
                {"item_id": item, "warehouse_sk": warehouse, "sold_date": "2003-03-31",
                 "quantity_known": 14, "quantity_unknown": 0}
            ] * 2)
            insert_rows(database, "dws_inventory_latest", [
                {"item_id": item, "warehouse_sk": warehouse, "inventory_date": "2003-03-31",
                 "age_days": 0, "quantity": 7}
            ] * 3)
    insert_rows(database, "dws_warehouse_demand_day", [
        {"item_id": "MISSING", "warehouse_sk": None, "sold_date": "2003-03-31",
         "quantity_known": 28, "quantity_unknown": 0}
    ])
    name = "ads_warehouse_stock_cover"
    execute(database, program[0], [[name]])
    assert_original_nullsafe_bag(database, program, name)
    rows = fetch(database, name)
    matched = [row for row in rows if row["item_id"] != "MISSING"]
    assert len(matched) == len(STRING_JOIN_VALUES) * 4 * 3
    assert set(Counter((row["item_id"], row["warehouse_sk"]) for row in matched).values()) == {3}
    assert all(row["daily_demand"] == 1 and row["observed_stock_cover_days"] == 7
               and row["stock_status"] == "OBSERVED_POSITIVE" for row in matched)
    missing = [row for row in rows if row["item_id"] == "MISSING"]
    assert len(missing) == 1
    assert missing[0]["stock_status"] == "MISSING"
    assert missing[0]["stock_total"] is missing[0]["observed_stock_cover_days"] is None


def test_store_month_encoded_ids_keep_null_identity_and_calendar_gaps(database, program):
    run_downstream(database, program)
    for item in STRING_JOIN_VALUES:
        for sold, gross in (("2003-01-10", 10), ("2003-02-10", 20),
                            ("2003-04-10", 40), (None, 50)):
            insert_rows(database, "dws_store_day", [
                {"store_id": item, "sold_date": sold, "order_count": 1,
                 "gross_known": gross, "gross_unknown": 0, "refund_known": 0,
                 "refund_unknown": 0, "net_known": gross}
            ] * 2)
    name = "ads_store_month_growth"
    execute(database, program[0], [[name]])
    assert_original_nullsafe_bag(database, program, name)
    rows = fetch(database, name)
    assert len(rows) == len(STRING_JOIN_VALUES) * 4
    for row in rows:
        if row["month_start"] == date(2003, 2, 1):
            assert row["previous_month_start"] == date(2003, 1, 1)
            assert row["previous_gross_total"] == 20 and row["gross_total"] == 40
            assert row["gross_growth_rate"] == row["net_growth_rate"] == 1
        else:
            assert row["previous_month_start"] is row["gross_growth_rate"] is None


def test_time_only_tick_expires_demand_without_source_changes(database, program):
    sale(database, channel="web", sold="2003-03-04", quantity=28)
    run_downstream(database, program)
    before = fetch(database, "dws_item_demand_28d")[0]
    assert before["quantity_known"] == 28
    database.execute("UPDATE pipeline_clock SET report_as_of=DATE '2003-04-01', observed_end=DATE '2003-04-01'")
    run_downstream(database, program)
    after = fetch(database, "dws_item_demand_28d")[0]
    assert after["quantity_known"] == 0
    from collections import Counter

    snapshot = Counter(tuple(row.items()) for row in fetch(database, "ads_channel_trend"))
    run_downstream(database, program)
    assert Counter(tuple(row.items()) for row in fetch(database, "ads_channel_trend")) == snapshot


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_refund_event_date_and_sale_cohort_stay_distinct(database, program):
    sale(database, sold="2003-02-10", gross="30.00")
    refund(database, returned="2003-03-20", amount="5.00")
    sale(database, order=2, sold="2003-02-10", gross="20.00", item="zero-refund")
    run_downstream(database, program)
    attribution = fetch(database, "dws_return_attribution")[0]
    assert attribution["sold_date"] == date(2003, 2, 10)
    assert attribution["return_date"] == date(2003, 3, 20)
    assert len(fetch(database, "ads_sale_cohort_returns")) == 2
    events = fetch(database, "ads_event_day_cashflow")
    assert len(events) == 2


def test_return_identity_mismatch_is_rejected_by_admission(database, program):
    sale(database, item_sk=1)
    refund(database, item_sk=2)
    run_downstream(database, program)
    assert "RETURN_SALE_IDENTITY" in output_errors(database)


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_future_refund_waits_for_as_of_and_does_not_reduce_rfm(database, program):
    database.execute("UPDATE pipeline_clock SET observed_end=DATE '2003-04-30'")
    sale(database, sold="2003-03-25", gross="100.00")
    refund(database, returned="2003-04-05", amount="40.00")
    sale(database, order=2, sold="2003-04-10", gross="1000.00")
    run_downstream(database, program)
    row = fetch(database, "ads_customer_rfm")[0]
    assert row["refund_total"] == 0 and row["monetary_90d"] == 100
    assert len(fetch(database, "dws_sales_lines")) == 1
    assert fetch(database, "dws_return_lines") == []
    assert all(row["days_since_last_cohort_sale"] >= 0 for row in fetch(database, "ads_sale_cohort_returns"))
    database.execute("UPDATE pipeline_clock SET report_as_of=DATE '2003-04-05'")
    run_downstream(database, program)
    row = fetch(database, "ads_customer_rfm")[0]
    assert row["refund_total"] == 40 and row["monetary_90d"] == 60


def test_unknown_competitor_invalidates_entire_topk_partition(database, program):
    sale(database, order=1, item="A", gross="100.00")
    sale(database, order=2, item="B", gross="200.00")
    sale(database, order=3, item="B", gross=None)
    run_downstream(database, program)
    rows = fetch(database, "ads_current_category_top_items")
    assert {row["item_id"] for row in rows} == {"A", "B"}
    assert all(row["item_rank"] is None for row in rows)
    assert all(row["ranking_status"] == "INCOMPLETE_PARTITION" for row in rows)
    database.execute("UPDATE dwd_store_sales SET ss_net_paid=10 WHERE bench_order_id=3")
    run_downstream(database, program)
    rows = fetch(database, "ads_current_category_top_items")
    assert [row["item_id"] for row in rows] == ["B", "A"] and [row["item_rank"] for row in rows] == [1, 2]


def test_topk_ties_use_stable_business_key(database, program):
    sale(database, order=1, item="B", gross="100.00")
    sale(database, order=2, item="A", gross="100.00")
    run_downstream(database, program)
    rows = fetch(database, "ads_current_category_top_items")
    assert [row["item_id"] for row in rows] == ["A", "B"] and [row["item_rank"] for row in rows] == [1, 2]


def test_delete_last_support_removes_membership_and_basket(database, program):
    sale(database, line=1, item="A")
    sale(database, line=2, item="A")
    sale(database, line=3, item="B", item_sk=2)
    run_downstream(database, program)
    database.execute("DELETE FROM dwd_store_sales WHERE bench_line_number=1")
    run_downstream(database, program)
    membership = {row["item_id"]: row for row in fetch(database, "dws_item_customer_month")}
    assert membership["A"]["supporting_line_count"] == 1
    assert len(fetch(database, "dws_basket_pairs")) == 1
    database.execute("DELETE FROM dwd_store_sales WHERE bench_line_number=2")
    run_downstream(database, program)
    assert [row["item_id"] for row in fetch(database, "dws_item_customer_month")] == ["B"]
    assert fetch(database, "dws_basket_pairs") == []


def test_reclassification_changes_current_not_historical_category(database, program):
    insert_rows(database, "dwd_item", [{
        "bench_key": 1, "bench_id": "A", "bench_source_version": 1,
        "bench_valid_from": "2003-01-01", "bench_valid_to": None,
        "i_category_id": 10, "i_category": "Old", "i_item_desc": "Product A"
    }])
    sale(database, item="A", item_sk=1)
    run_downstream(database, program)
    assert fetch(database, "dws_current_category_day")[0]["category_id"] == "10"
    database.execute("UPDATE dwd_item SET bench_valid_to=DATE '2003-03-19'")
    insert_rows(database, "dwd_item", [{
        "bench_key": -1000002, "bench_id": "A", "bench_source_version": 2,
        "bench_valid_from": "2003-03-20", "bench_valid_to": None,
        "i_category_id": 20, "i_category": "New", "i_item_desc": "Product A"
    }])
    run_downstream(database, program)
    assert fetch(database, "dws_historical_category_day")[0]["category_id"] == "10"
    assert fetch(database, "dws_current_category_day")[0]["category_id"] == "20"
    assert fetch(database, "dws_current_category_day")[0]["gross_known"] == 10


def test_duplicate_inventory_business_grain_is_rejected(database, program):
    insert_rows(database, "dwd_inventory", [
        {"bench_item_id": "A", "bench_item_sk": sk, "bench_warehouse_sk": 1,
         "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 1}
        for sk in (1, 2)
    ])
    run_downstream(database, program)
    assert "S19_DUPLICATE_GRAIN" in output_errors(database)


@pytest.mark.parametrize("suffix", ["", "T12:34:56"])
def test_dwd_named_discount_and_independent_null_mask(program, suffix):
    connection = connect()
    create_inputs(connection)
    insert_rows(connection, "s_purchase", [{"purc_purchase_id": 1, "purc_purchase_date": "2003-03-01" + suffix,
                                           "op_type": "I"}])
    insert_rows(connection, "s_purchase_lineitem", [{
        "plin_purchase_id": 1, "plin_line_number": 1, "plin_item_id": "AAAAAAAAEAAAAAAA",
        "source_item_version": 1, "plin_quantity": 2, "plin_sale_price": "12.34",
        "plin_coupon_amt": "1.00", "list_price": "15.00", "wholesale_cost": "7.01",
        "tax_percentage": "0.08", "op_type": "I",
        "source_null_mask": json.dumps({"null_columns": ["ss_pricing_ext_sales_price"]})
    }])
    connection.execute("CREATE TABLE result AS " + adapt_sql(program[0]["dwd_store_sales"]))
    row = fetch(connection, "result")[0]
    assert row["ss_ext_discount_amt"] == Decimal("5.32")
    assert row["ss_coupon_amt"] == Decimal("1.00")
    assert row["ss_ext_sales_price"] is None
    assert row["ss_net_paid"] == Decimal("23.68")
    assert row["ss_ext_tax"] == Decimal("1.89")
    assert row["bench_item_sk"] == 4
    assert row["bench_sold_date"] == date(2003, 3, 1)
    assert row["ss_sold_date_sk"] == (date(2003, 3, 1) - date(1970, 1, 1)).days + 2440588
    connection.close()


@pytest.mark.parametrize("value,expected", [
    ("1900-01-01T00:00:00", date(1900, 1, 1)),
    ("2000-02-29T23:59:59.123456", date(2000, 2, 29)),
    ("2003-03-01 12:34:56", date(2003, 3, 1)),
    ("2003-03-01", date(2003, 3, 1)),
    (date(2003, 3, 1), date(2003, 3, 1)),
    (None, None),
])
def test_dwd_date_conversion_uses_string_calendar_prefix(value, expected, program):
    query = program[0]["dwd_date_dim"]
    assert "CAST(SUBSTR(CAST(a.d_date AS STRING), 1, 10) AS DATE)" in query
    with connect() as connection:
        create_inputs(connection)
        insert_rows(connection, "date_dim", [{"d_date_sk": 1, "d_date": value}])
        sql = adapt_sql(query).strip().rstrip(";")
        assert connection.execute("SELECT d_date FROM (" + sql + ") converted").fetchone() == (expected,)


@pytest.mark.parametrize("operation,expected", [
    ("date", date(1900, 1, 1)),
    ("julian", (date(1900, 1, 1) - date(1970, 1, 1)).days + 2440588),
    ("year", 1900), ("month", 1), ("day", 1),
])
def test_dwd_date_operations_in_formal_sql_accept_iso_time(operation, expected, program):
    if operation == "date":
        tree = parse_one(adapt_sql(program[0]["dwd_date_dim"]), read="duckdb")
        expression = next(node.this for node in tree.expressions if node.alias_or_name == "d_date")
    elif operation == "julian":
        tree = parse_one(adapt_sql(program[0]["dwd_store_sales"]), read="duckdb")
        expression = next(node for node in tree.find_all(exp.Add)
                          if "PIPELINE_DATEDIFF" in node.sql().upper() and "2440588" in node.sql())
    else:
        tree = parse_one(adapt_sql(program[0]["dwd_customer"]), read="duckdb")
        expression = tree.find({"year": exp.Year, "month": exp.Month, "day": exp.Day}[operation])
    assert expression is not None
    assert "SUBSTRING" in expression.sql().upper()
    expression = expression.copy().transform(lambda node: exp.column("input_date") if isinstance(node, exp.Column) else node)
    with connect() as connection:
        assert connection.execute("SELECT " + expression.sql(dialect="duckdb") + " FROM (SELECT ? AS input_date)",
                                  ["1900-01-01T00:00:00"]).fetchone() == (expected,)


@pytest.mark.parametrize("suffix", ["", "T00:00:00"])
def test_scd_iso_history_dates_keep_raw_targets_and_tombstone_boundaries(program, suffix):
    with connect() as connection:
        create_inputs(connection)
        history = [
            (1, "1900-01-01", None, "I"),
            (2, "2003-03-01", "2003-03-02", "I"),
            (3, "2003-03-10", "2003-03-31", "I"),
            (4, "2003-03-20", None, "D"),
            (5, "2003-03-25", "2003-03-30", "I"),
        ]
        insert_rows(connection, "s_web_page", [
            {"wpag_web_page_id": "AAAAAAAAEAAAAAAA", "source_version": version,
             "effective_from_raw": start + suffix,
             "source_valid_to_raw": end + suffix if end else None,
             "op_type": op, "source_null_mask": json.dumps({"null_columns":
                 ["wp_rec_start_date_id", "wp_rec_end_date_id"] if version == 2 else []})}
            for version, start, end, op in history
        ])
        sql = program[0]["dwd_web_page"]
        root_history = sql.split("root_history AS (", 1)[1].split("source_rows AS (", 1)[0]
        assert "LEAD(CAST(SUBSTR(CAST(r.effective_from_raw AS STRING), 1, 10) AS DATE))" in root_history
        assert "WHERE" not in root_history and "JOIN" not in root_history
        connection.execute("CREATE TABLE result AS " + adapt_sql(sql))
        rows = {row["bench_source_version"]: row for row in fetch(connection, "result")}
        expected_ends = {1: date(2003, 2, 28), 2: date(2003, 3, 2),
                         3: date(2003, 3, 19), 5: date(2003, 3, 30)}
        assert set(rows) == set(expected_ends)
        for version, start, end, op in history:
            if op == "D":
                continue
            row = rows[version]
            assert row["bench_valid_from"] == date.fromisoformat(start)
            assert row["bench_valid_to"] == expected_ends[version]
            assert row["wp_rec_start_date"] == (None if version == 2 else date.fromisoformat(start))
            assert row["wp_rec_end_date"] == (None if version == 2 or end is None else date.fromisoformat(end))


def test_scd_extra_versions_stable_and_tombstone_closes_prior_row(program):
    connection = connect()
    create_inputs(connection)
    rows = []
    for version in range(1, 7):
        rows.append({"wpag_web_page_id": "AAAAAAAAEAAAAAAA", "source_version": version,
                     "effective_from_raw": f"2003-03-{version:02d}",
                     "source_valid_to_raw": None, "op_type": "D" if version == 6 else "I",
                     "source_null_mask": '{"null_columns":[]}'})
    insert_rows(connection, "s_web_page", rows[:5])
    sql = adapt_sql(program[0]["dwd_web_page"])
    connection.execute("CREATE TABLE before_delete AS " + sql)
    before = {row["bench_source_version"]: row for row in fetch(connection, "before_delete")}
    assert [before[v]["bench_key"] for v in range(1, 6)] == [4, 5, 6, -4000004, -4000005]
    insert_rows(connection, "s_web_page", rows[5:])
    connection.execute("CREATE TABLE after_delete AS " + sql)
    after = {row["bench_source_version"]: row for row in fetch(connection, "after_delete")}
    assert set(after) == {1, 2, 3, 4, 5}
    assert [after[v]["bench_key"] for v in after] == [before[v]["bench_key"] for v in after]
    assert after[5]["bench_valid_to"] == date(2003, 3, 5)
    connection.close()


def test_reporting_sets_keep_null_bucket_and_empty_grand_total(database, program):
    sale(database, order=1, sold=None, gross="10.00")
    sale(database, order=2, gross=None)
    run_downstream(database, program)
    rows = fetch(database, "ads_sales_reporting_sets")
    grand = next(r for r in rows if (r["month_grouped"], r["channel_grouped"], r["category_grouped"]) == (1, 1, 1))
    null_month = next(r for r in rows if r["month_start"] is None and
                      (r["month_grouped"], r["channel_grouped"], r["category_grouped"]) == (0, 1, 1))
    assert grand["line_count"] == 2 and grand["gross_known"] == 10
    assert grand["gross_unknown"] == 1 and grand["gross_total"] is None
    assert null_month["gross_total"] == 10
    database.execute("DELETE FROM dwd_store_sales")
    run_downstream(database, program)
    rows = fetch(database, "ads_sales_reporting_sets")
    assert len(rows) == 1
    assert rows[0]["month_grouped"] == rows[0]["channel_grouped"] == rows[0]["category_grouped"] == 1
    assert rows[0]["line_count"] == rows[0]["gross_total"] == 0


def test_cube_recomputes_distinct_buyers_and_preserves_null_state(database, program):
    sale(database, channel="store", buyer=1)
    sale(database, channel="web", buyer=1)
    sale(database, channel="store", order=2, buyer=None, gross="5.00")
    run_downstream(database, program)
    rows = fetch(database, "ads_customer_channel_cube")
    total = next(r for r in rows if r["channel_grouped"] == r["state_grouped"] == 1)
    null_state = next(r for r in rows if r["channel_grouped"] == 1 and r["state_grouped"] == 0)
    assert total["customer_count"] == null_state["customer_count"] == 1
    assert total["order_count"] == 3 and total["gross_total"] == 25
    assert null_state["state"] is None
    database.execute("UPDATE dwd_store_sales SET bench_buyer_sk=2 WHERE bench_order_id=2")
    run_downstream(database, program)
    total = next(r for r in fetch(database, "ads_customer_channel_cube")
                 if r["channel_grouped"] == r["state_grouped"] == 1)
    assert total["customer_count"] == 2 and total["gross_total"] == 25


def test_channel_sets_deduplicate_and_retract_last_channel_membership(database, program):
    sale(database, order=1, sold="2003-03-01")
    sale(database, order=2, sold="2003-03-02")
    sale(database, channel="web", order=1)
    run_downstream(database, program)
    rows = fetch(database, "ads_customer_channel_sets")
    assert {r["cohort"] for r in rows} == {"ANY_CHANNEL", "STORE_AND_WEB"}
    assert len(rows) == 2
    database.execute("DELETE FROM dwd_web_sales")
    run_downstream(database, program)
    assert {r["cohort"] for r in fetch(database, "ads_customer_channel_sets")} == {"ANY_CHANNEL", "STORE_ONLY"}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=1")
    run_downstream(database, program)
    assert len(fetch(database, "ads_customer_channel_sets")) == 2
    database.execute("DELETE FROM dwd_store_sales")
    run_downstream(database, program)
    assert fetch(database, "ads_customer_channel_sets") == []


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_bag_channel_volumes_preserve_order_multiplicity(database, program):
    for order in range(1, 4):
        sale(database, order=order)
    sale(database, channel="web", order=1)
    sale(database, channel="catalog", order=1)
    run_downstream(database, program)
    def volumes():
        return {r["volume_kind"]: r["order_count"] for r in fetch(database, "ads_cross_channel_purchase_balance")}
    assert volumes() == {"COMMON_VOLUME": 2, "STORE_EXCESS": 1}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=3")
    run_downstream(database, program)
    assert volumes() == {"COMMON_VOLUME": 2}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=2")
    run_downstream(database, program)
    assert volumes() == {"COMMON_VOLUME": 1, "ONLINE_EXCESS": 1}
    database.execute("DELETE FROM dwd_store_sales")
    run_downstream(database, program)
    assert volumes() == {"ONLINE_EXCESS": 2}


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_effective_category_boundary_correction_does_not_remap_source_version(database, program):
    insert_rows(database, "dwd_item", [
        {"bench_id": "A", "bench_key": 1, "bench_valid_from": "2003-01-01",
         "bench_valid_to": "2003-03-19", "i_category_id": 10},
        {"bench_id": "A", "bench_key": 2, "bench_valid_from": "2003-03-20",
         "bench_valid_to": None, "i_category_id": 20},
    ])
    sale(database, order=1, item="A", item_sk=1, sold="2003-03-19", gross="10.00")
    sale(database, order=2, item="A", item_sk=1, sold="2003-03-20", gross="20.00")
    sale(database, order=3, item="missing", gross="5.00")
    run_downstream(database, program)
    rows = fetch(database, "ads_effective_category_sales")
    assert {r["category_id"]: r["gross_total"] for r in rows} == {10: 10, 20: 20, None: 5}
    assert next(r for r in rows if r["category_id"] is None)["classification_status"] == "MISSING_VERSION"
    historical = fetch(database, "dws_historical_category_day")
    database.execute("UPDATE dwd_item SET bench_valid_to=DATE '2003-03-20' WHERE bench_key=1")
    database.execute("UPDATE dwd_item SET bench_valid_from=DATE '2003-03-21' WHERE bench_key=2")
    run_downstream(database, program)
    assert {r["category_id"]: r["gross_total"] for r in fetch(database, "ads_effective_category_sales")} == {10: 30, None: 5}
    assert sorted(fetch(database, "dws_historical_category_day"), key=str) == sorted(historical, key=str)


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_correlated_order_mean_moves_threshold_and_discloses_unknown_peers(database, program):
    sale(database, order=1, gross="100.00")
    sale(database, order=2, gross="10.00")
    sale(database, order=3, gross=None)
    run_downstream(database, program)
    row = fetch(database, "ads_above_average_orders")[0]
    assert row["order_id"] == 1 and row["peer_average"] == 55
    assert row["peer_complete_orders"] == 2 and row["peer_unknown_orders"] == 1
    sale(database, channel="web", order=4, gross="500.00")
    run_downstream(database, program)
    rows = fetch(database, "ads_above_average_orders")
    assert len(rows) == 1 and rows[0]["channel"] == "web" and rows[0]["order_id"] == 4
    assert rows[0]["peer_average"] == pytest.approx(610 / 3)


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_order_distribution_recomputes_after_extreme_deletion(database, program):
    for order, gross in enumerate(["10.00", "20.00", "30.00", "100.00", None], 1):
        sale(database, order=order, gross=gross)
    run_downstream(database, program)
    row = fetch(database, "ads_order_value_distribution")[0]
    assert (row["order_count"], row["known_order_count"], row["unknown_order_count"]) == (5, 4, 1)
    assert row["mean_known"] == 40 and row["median_known"] == 25
    assert row["variance_known"] == pytest.approx(5000 / 3)
    assert row["stddev_known"] ** 2 == pytest.approx(row["variance_known"])
    assert row["p90_known"] == pytest.approx(79)
    assert row["distribution_status"] == "INCOMPLETE"
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=4")
    run_downstream(database, program)
    row = fetch(database, "ads_order_value_distribution")[0]
    assert row["mean_known"] == row["median_known"] == 20
    assert row["variance_known"] == 100 and row["p90_known"] == pytest.approx(28)
    database.execute("UPDATE dwd_store_sales SET ss_net_paid=40 WHERE bench_order_id=5")
    run_downstream(database, program)
    row = fetch(database, "ads_order_value_distribution")[0]
    assert row["distribution_status"] == "COMPLETE" and row["median_known"] == 25


@pytest.mark.parametrize("gross", [None, "0.00", "10.00"])
@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_order_distribution_singleton_and_all_unknown(database, program, gross):
    sale(database, gross=gross)
    run_downstream(database, program)
    row = fetch(database, "ads_order_value_distribution")[0]
    assert row["variance_known"] is None and row["stddev_known"] is None
    expected = None if gross is None else float(gross)
    assert row["median_known"] == row["p90_known"] == row["mean_known"] == expected
    assert row["known_order_count"] == (0 if gross is None else 1)


def test_order_arrays_preserve_duplicates_and_track_nulls_through_deletion(database, program):
    for line, item in enumerate(["B", "A", "A", None], 1):
        sale(database, line=line, item=item)
    run_downstream(database, program)
    row = selection_rows(database, "ads_order_item_collections", "dws_sales_lines", groups=1, multiple=1)[0]
    assert row["item_ids"] == ["A", "A", "B"] and row["distinct_item_ids"] == ["A", "B"]
    assert (row["known_item_count"], row["unknown_item_count"]) == (3, 1)
    assert row["preview_item_id"] in {"A", "B"}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_line_number=2")
    run_downstream(database, program)
    row = selection_rows(database, "ads_order_item_collections", "dws_sales_lines", groups=1, multiple=1)[0]
    assert row["item_ids"] == ["A", "B"]
    assert row["preview_item_id"] in {"A", "B"}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_line_number<4")
    run_downstream(database, program)
    row = selection_rows(database, "ads_order_item_collections", "dws_sales_lines", groups=1, multiple=0)[0]
    assert row["item_ids"] == row["distinct_item_ids"] == []
    assert row["line_count"] == row["unknown_item_count"] == 1
    assert row["preview_item_id"] is None


# These mutations exercise local DWD -> DWS -> ADS recomputation, not native IVM.
def test_order_preview_retracts_selected_item_only_after_last_support(database, program):
    for line, item in enumerate(["A", "A", "B", "B", None], 1):
        sale(database, order=1, line=line, item=item, item_sk={"A": 1, "B": 2, None: None}[item])
    sale(database, order=2, item="other-order")
    sale(database, channel="web", order=1, item="other-channel")
    for line in (1, 2):
        sale(database, order=3, line=line, item=None, item_sk=None)
    run_downstream(database, program)
    node = next(node for node in CONTRACT["ads"] if node["name"] == "ads_order_item_collections")

    def collections(*, groups=4, multiple=1):
        rows = selection_rows(database, node["name"], "dws_sales_lines", groups=groups, multiple=multiple)
        assert duplicate_keys(database, "dws_sales_lines", ["channel", "order_id", "line_number"]) == 0
        assert not output_errors(database)
        return {(row["channel"], row["order_id"]): row for row in rows}

    rows = collections()
    row = rows["store", 1]
    assert row["item_ids"] == ["A", "A", "B", "B"]
    assert row["distinct_item_ids"] == ["A", "B"]
    assert (row["line_count"], row["known_item_count"], row["unknown_item_count"]) == (5, 4, 1)
    selected = row["preview_item_id"]
    assert selected in {"A", "B"}
    assert rows["store", 2]["preview_item_id"] == "other-order"
    assert rows["web", 1]["preview_item_id"] == "other-channel"
    assert rows["store", 3]["preview_item_id"] is None

    line = database.execute("SELECT bench_line_number FROM dwd_store_sales "
                            "WHERE bench_order_id=1 AND bench_item_id=? ORDER BY bench_line_number", [selected]).fetchone()[0]
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=1 AND bench_line_number=?", [line])
    run_downstream(database, program)
    rows = collections()
    row = rows["store", 1]
    assert row["item_ids"].count(selected) == 1
    assert (row["line_count"], row["known_item_count"], row["unknown_item_count"]) == (4, 3, 1)
    candidates = fetch(database, "dws_sales_lines")
    retained_choice = [{**r, "preview_item_id": selected} if (r["channel"], r["order_id"]) == ("store", 1) else r
                       for r in rows.values()]
    assert validate_local_invariant(node, retained_choice, candidates=candidates)["invariant_status"] == "PASSED"
    assert validate_node(node, list(rows.values()), retained_choice,
                         candidates={"left": candidates, "right": candidates})["comparison_status"] == "SEMANTICALLY_VALID"

    # Delete the value actually selected now; the engine need not have kept its prior choice.
    selected = row["preview_item_id"]
    assert selected in {"A", "B"}
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=1 AND bench_item_id=?", [selected])
    run_downstream(database, program)
    rows = collections(multiple=0)
    row = rows["store", 1]
    survivor = ({"A", "B"} - {selected}).pop()
    assert row["preview_item_id"] == survivor
    assert row["distinct_item_ids"] == [survivor]
    assert selected not in row["item_ids"]
    assert row["line_count"] == len(row["item_ids"]) + 1
    assert row["known_item_count"] == len(row["item_ids"]) and row["unknown_item_count"] == 1
    stale = [{**r, "preview_item_id": selected} if (r["channel"], r["order_id"]) == ("store", 1) else r
             for r in rows.values()]
    assert validate_local_invariant(node, stale, candidates=fetch(database, "dws_sales_lines"))[
        "invariant_status"] == "FAILED"

    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=1 AND bench_item_id IS NOT NULL")
    run_downstream(database, program)
    row = collections(multiple=0)["store", 1]
    assert row["preview_item_id"] is None
    assert row["item_ids"] == row["distinct_item_ids"] == []
    assert (row["line_count"], row["known_item_count"], row["unknown_item_count"]) == (1, 0, 1)
    database.execute("DELETE FROM dwd_store_sales WHERE bench_order_id=1")
    run_downstream(database, program)
    assert ("store", 1) not in collections(groups=3, multiple=0)


def test_channel_month_argmax_ties_insert_delete_and_whole_order_month_update(database, program):
    march, february = date(2003, 3, 1), date(2003, 2, 1)
    first, second, third = date(2003, 3, 1), date(2003, 3, 2), date(2003, 3, 3)
    for order, sold in ((1, first), (2, first), (3, second), (4, second), (5, third)):
        sale(database, order=order, sold=str(sold))
    # A two-line order is still one business order, not a duplicate business key.
    sale(database, order=1, line=2, item="second-item", item_sk=2, sold=str(first), gross="20.00")
    sale(database, order=6, sold="2003-02-10")
    sale(database, channel="web", order=1, sold="2003-03-04")
    run_downstream(database, program)
    node = next(node for node in CONTRACT["ads"] if node["name"] == "ads_channel_month")

    def months(*, multiple=0, groups=3):
        rows = selection_rows(database, node["name"], "dws_channel_day", groups=groups, multiple=multiple)
        assert duplicate_keys(database, "dws_sales_lines", ["channel", "order_id", "line_number"]) == 0
        assert duplicate_keys(database, "dws_channel_day", ["channel", "sold_date"]) == 0
        assert not output_errors(database)
        return {(row["channel"], row["month_start"]): row for row in rows}

    def assert_month(row, *, orders, gross, peak, eligible):
        assert row["order_count"] == orders
        assert row["gross_known"] == row["gross_total"] == Decimal(gross)
        assert row["refund_known"] == row["refund_total"] == Decimal(0)
        assert row["gross_unknown"] == row["refund_unknown"] == 0
        assert row["net_known"] == row["net_total"] == Decimal(gross)
        assert row["peak_day_order_count"] == peak
        assert row["peak_order_date"] in eligible

    rows = months(multiple=1)
    assert_month(rows["store", march], orders=5, gross=70, peak=2, eligible={first, second})
    assert_month(rows["store", february], orders=1, gross=10, peak=1, eligible={date(2003, 2, 10)})
    assert_month(rows["web", march], orders=1, gross=10, peak=1, eligible={date(2003, 3, 4)})
    daily = {(row["channel"], row["sold_date"]): row["order_count"] for row in fetch(database, "dws_channel_day")}
    assert daily["store", first] == daily["store", second] == 2
    assert daily["store", third] == 1
    alternate = ({first, second} - {rows["store", march]["peak_order_date"]}).pop()
    alternatives = [{**row, "peak_order_date": alternate} if (row["channel"], row["month_start"]) == ("store", march) else row
                    for row in rows.values()]
    candidates = fetch(database, "dws_channel_day")
    assert validate_node(node, list(rows.values()), alternatives,
                         candidates={"left": candidates, "right": candidates})["comparison_status"] == "SEMANTICALLY_VALID"

    sale(database, order=7, sold=str(second))
    run_downstream(database, program)
    assert_month(months()["store", march], orders=6, gross=80, peak=3, eligible={second})

    database.execute("DELETE FROM dwd_store_sales WHERE bench_sold_date=DATE '2003-03-02'")
    run_downstream(database, program)
    rows = months()
    assert_month(rows["store", march], orders=3, gross=50, peak=2, eligible={first})
    assert ("store", second) not in {(r["channel"], r["sold_date"]) for r in fetch(database, "dws_channel_day")}

    # Migrate every line of order 1 together. Both old and new months must recompute.
    database.execute("UPDATE dwd_store_sales SET bench_sold_date=DATE '2003-02-11' WHERE bench_order_id=1")
    run_downstream(database, program)
    rows = months(multiple=2)
    assert database.execute("SELECT COUNT(*), COUNT(DISTINCT bench_sold_date) FROM dwd_store_sales "
                            "WHERE bench_order_id=1").fetchone() == (2, 1)
    assert_month(rows["store", march], orders=2, gross=20, peak=1, eligible={first, third})
    assert_month(rows["store", february], orders=2, gross=40, peak=1,
                 eligible={date(2003, 2, 10), date(2003, 2, 11)})

    database.execute("UPDATE dwd_store_sales SET bench_sold_date=DATE '2003-02-11' WHERE bench_order_id=2")
    run_downstream(database, program)
    rows = months()
    assert_month(rows["store", march], orders=1, gross=10, peak=1, eligible={third})
    assert_month(rows["store", february], orders=3, gross=50, peak=2, eligible={date(2003, 2, 11)})
    assert ("store", first) not in {(r["channel"], r["sold_date"]) for r in fetch(database, "dws_channel_day")}

    database.execute("UPDATE dwd_store_sales SET bench_sold_date=DATE '2003-02-11' WHERE bench_order_id=5")
    run_downstream(database, program)
    rows = months(groups=2)
    assert ("store", march) not in rows
    assert_month(rows["store", february], orders=4, gross=60, peak=3, eligible={date(2003, 2, 11)})
    assert_month(rows["web", march], orders=1, gross=10, peak=1, eligible={date(2003, 3, 4)})


def test_local_approximate_reach_null_and_duplicate_sanity(database, program):
    sale(database, buyer=None)
    run_downstream(database, program)
    assert fetch(database, "ads_monthly_buyer_reach")[0]["approximate_buyers"] == 0
    sale(database, order=2, buyer=1)
    run_downstream(database, program)
    before = fetch(database, "ads_monthly_buyer_reach")[0]
    sale(database, order=3, buyer=1)
    run_downstream(database, program)
    after = fetch(database, "ads_monthly_buyer_reach")[0]
    assert after["approximate_buyers"] == before["approximate_buyers"]
    assert after["named_line_count"] == 2 and after["anonymous_line_count"] == 1
    assert next(node for node in CONTRACT["ads"] if node["id"] == "A28")["local_numerical_oracle"] is True


@pytest.mark.skip(reason="view excluded from 72-view IVMark paper workload")
def test_not_in_anonymous_returns_do_not_poison_named_buyers(database, program):
    sale(database, order=1, buyer=1)
    sale(database, order=2, buyer=None)
    refund(database, order=2)
    run_downstream(database, program)
    assert fetch(database, "ads_buyers_without_returns") == [{"buyer_sk": 1, "order_count": 1}]
    refund(database, order=1, amount=None)
    run_downstream(database, program)
    assert fetch(database, "ads_buyers_without_returns") == []
    database.execute("DELETE FROM dwd_store_returns WHERE bench_order_id=1")
    run_downstream(database, program)
    assert fetch(database, "ads_buyers_without_returns") == [{"buyer_sk": 1, "order_count": 1}]


@pytest.mark.parametrize("value", ["1.2399", "-1.2399", "0.0099", "-0.0099", "0", "9007199254740993.2399", None])
def test_decimal_remainder_truncation_is_exact_and_toward_zero(value, program):
    from decimal import ROUND_DOWN

    tree = parse_one(adapt_sql(program[0]["dwd_store_sales"]), read="duckdb")
    expression = next(node for node in tree.find_all(exp.Sub) if node.find(exp.Mod) is not None and "0.01" in node.sql())
    expression = expression.copy().transform(lambda node: exp.column("product") if isinstance(node, exp.Column) else node)
    sql = expression.sql(dialect="duckdb")
    with connect() as connection:
        row = connection.execute("SELECT " + sql + " FROM (SELECT CAST(? AS DECIMAL(24,4)) * CAST(1 AS DECIMAL(1,0)) AS product)",
                                 [value]).fetchone()
    expected = None if value is None else Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    assert row[0] == expected
    assert value is None or isinstance(row[0], Decimal)
    assert "TRUNC(" not in sql


def test_nullsafe_join_adapter_keeps_literals_comments_and_duplicate_nulls():
    sql = "SELECT /*+ MAPJOIN(b) */ '<=>' AS token, a.k, b.k FROM (VALUES (NULL), (NULL), (1)) a(k) FULL OUTER JOIN (VALUES (NULL), (NULL), (2)) b(k) ON a.k <=> b.k -- <=> unchanged"
    adapted = adapt_sql(sql)
    assert "'<=>'" in adapted and "-- <=> unchanged" in adapted
    connection = connect()
    rows = connection.execute(adapted).fetchall()
    assert rows.count(("<=>", None, None)) == 4
    assert len(rows) == 6
    connection.close()


@pytest.mark.parametrize("kind,values,left_only,right_only", [
    ("STRING", STRING_JOIN_VALUES, "left-only", "right-only"),
    ("BIGINT", [None, 0, -1, 2**63 - 1], -2**63, 1),
    ("DATE", [None, date(1970, 1, 1), date(2000, 2, 29), date(2003, 3, 31)],
     date(2003, 4, 1), date(2003, 4, 2)),
])
@pytest.mark.parametrize("join", ["INNER JOIN", "LEFT JOIN", "FULL OUTER JOIN"])
def test_encoded_identifier_join_preserves_nulls_and_bags(kind, values, left_only, right_only, join):
    connection = connect()
    try:
        for table, copies, unmatched in (("lhs", 2, left_only), ("rhs", 3, right_only)):
            connection.execute(f"CREATE TABLE {table} (k {kind}, present BIGINT)")
            insert_rows(connection, table, [{"k": value, "present": 1}
                                           for value in values * copies + [unmatched]])
            encoded = encoded_join_key("k", kind)
            result = connection.execute(adapt_sql(f"SELECT k, {encoded} FROM {table}"))
            assert all(actual == ("N" if key is None else "V" + str(key))
                       for key, actual in result.fetchall())
        template = f"SELECT l.k, r.k, l.present, r.present FROM lhs l {join} rhs r ON "
        original = template + "l.k IS NOT DISTINCT FROM r.k"
        encoded = template + encoded_join_key("l.k", kind) + " = " + encoded_join_key("r.k", kind)
        expected = Counter((value, value, 1, 1) for value in values for _ in range(6))
        if join != "INNER JOIN":
            expected[(left_only, None, 1, None)] = 1
        if join == "FULL OUTER JOIN":
            expected[(None, right_only, None, 1)] = 1
        assert Counter(connection.execute(original).fetchall()) == expected
        assert Counter(connection.execute(adapt_sql(encoded)).fetchall()) == expected
        assert expected[(None, None, 1, 1)] == 6
    finally:
        connection.close()


def test_local_concat_preserves_target_null_semantics():
    connection = connect()
    result = connection.execute(adapt_sql("SELECT CONCAT(NULL, '-01'), CONCAT('A', ' ', NULL), CONCAT('A', 'B'), CONCAT('A', ' ', 'B')")).fetchone()
    assert result == (None, None, "AB", "A B")
    connection.close()


def test_simple_aggregates_do_not_reintroduce_cte_wrappers(program):
    import re
    names = ("dws_historical_category_day", "dws_current_category_day", "dws_customer_month",
             "dws_item_customer_month", "dws_item_month", "ads_channel_month",
             "ads_customer_channel_cube", "ads_monthly_buyer_reach")
    for name in names:
        sql = re.sub(r"--[^\n]*", "", program[0][name])
        assert not re.search(r"\bWITH\b|\bFROM\s*\(", sql, re.I), name


# Local DuckDB recomputation fixtures, not ODPS IVM or measured W0 runs.
def test_buyer_key_update_retracts_old_customer_group_and_adds_new(database, program):
    sale(database, order=1, buyer=1, gross="10.00")
    sale(database, order=2, buyer=1, gross="20.00")
    run_downstream(database, program)
    expected = {
        "buyer_sk": 1, "month_start": date(2003, 3, 1), "order_count": 2,
        "active_days": 1, "channel_count": 1, "gross_known": Decimal("30.00"),
        "gross_unknown": 0, "refund_known": Decimal("0.00"), "refund_unknown": 0,
        "net_known": Decimal("30.00"),
    }
    assert fetch(database, "dws_customer_month") == [expected]

    database.execute("UPDATE dwd_store_sales SET bench_buyer_sk=2 WHERE bench_order_id=2")
    run_downstream(database, program)
    assert sorted(fetch(database, "dws_customer_month"), key=lambda row: row["buyer_sk"]) == [
        {**expected, "buyer_sk": buyer, "order_count": 1,
         "gross_known": amount, "net_known": amount}
        for buyer, amount in ((1, Decimal("10.00")), (2, Decimal("20.00")))
    ]

    database.execute("UPDATE dwd_store_sales SET bench_buyer_sk=2 WHERE bench_order_id=1")
    run_downstream(database, program)
    assert fetch(database, "dws_customer_month") == [{**expected, "buyer_sk": 2}]


def test_inventory_future_insert_clock_replacement_and_same_date_updates(database, program):
    insert_rows(database, "dwd_inventory", [{
        "bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 1,
        "bench_inventory_date": "2003-03-31", "inv_quantity_on_hand": 100,
    }])
    run_downstream(database, program)
    expected = {
        "item_id": "A", "warehouse_sk": 1, "inventory_date": date(2003, 3, 31),
        "quantity": 100, "age_days": 0, "observation_status": "OBSERVED_POSITIVE",
    }
    assert fetch(database, "dws_inventory_latest") == [expected]
    clock = fetch(database, "pipeline_clock")

    insert_rows(database, "dwd_inventory", [{
        "bench_item_id": "A", "bench_item_sk": 1, "bench_warehouse_sk": 1,
        "bench_inventory_date": "2003-04-01", "inv_quantity_on_hand": 20,
    }])
    run_downstream(database, program)
    assert fetch(database, "pipeline_clock") == clock
    assert fetch(database, "dws_inventory_latest") == [expected]

    database.execute("UPDATE pipeline_clock SET report_as_of=DATE '2003-04-01', observed_end=DATE '2003-04-01'")
    run_downstream(database, program)
    expected.update(inventory_date=date(2003, 4, 1), quantity=20)
    assert fetch(database, "dws_inventory_latest") == [expected]
    clock = fetch(database, "pipeline_clock")

    for quantity, status in ((25, "OBSERVED_POSITIVE"), (None, "UNKNOWN_QTY")):
        database.execute("UPDATE dwd_inventory SET inv_quantity_on_hand=? "
                         "WHERE bench_inventory_date=DATE '2003-04-01'", [quantity])
        run_downstream(database, program)
        expected.update(quantity=quantity, observation_status=status)
        assert fetch(database, "pipeline_clock") == clock
        assert fetch(database, "dws_inventory_latest") == [expected]

    for as_of, age, status in ((date(2003, 4, 8), 7, "UNKNOWN_QTY"),
                               (date(2003, 4, 9), 8, "STALE")):
        database.execute("UPDATE pipeline_clock SET report_as_of=?, observed_end=?", [as_of, as_of])
        run_downstream(database, program)
        expected.update(age_days=age, observation_status=status)
        assert fetch(database, "dws_inventory_latest") == [expected]


def test_demand_lower_bound_tick_keeps_item_and_same_clock_insert_adds_quantity(database, program):
    sale(database, channel="web", order=1, sold="2003-03-04", quantity=28)
    source = fetch(database, "dwd_web_sales")
    run_downstream(database, program)
    expected = {
        "item_id": "item-1", "window_start": date(2003, 3, 4),
        "window_end": date(2003, 3, 31), "covered_days": 28,
        "quantity_known": 28, "quantity_unknown": 0, "daily_demand": 1,
    }
    assert fetch(database, "dws_item_demand_28d") == [expected]

    database.execute("UPDATE pipeline_clock SET report_as_of=DATE '2003-04-01', observed_end=DATE '2003-04-01'")
    run_downstream(database, program)
    expected.update(window_start=date(2003, 3, 5), window_end=date(2003, 4, 1),
                    quantity_known=0, daily_demand=0)
    assert fetch(database, "dwd_web_sales") == source
    assert fetch(database, "dws_item_demand_28d") == [expected]
    clock = fetch(database, "pipeline_clock")

    sale(database, channel="web", order=2, sold="2003-03-20", quantity=56)
    run_downstream(database, program)
    expected.update(quantity_known=56, daily_demand=2)
    assert fetch(database, "pipeline_clock") == clock
    assert fetch(database, "dws_item_demand_28d") == [expected]
