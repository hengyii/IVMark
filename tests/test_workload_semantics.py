# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from collections import Counter
from datetime import date, datetime, timedelta

import pytest

pytest.importorskip("duckdb")

from types import SimpleNamespace
from ivmark.workload.definition import load_workload, topological_waves
from ivmark.workload.rewrite import build_name_map, rewrite
from ivmark.workload.verify import adapt_sql, connect, create_inputs, insert_rows

RECENT_NODES = ["dwd_recent_store_sales", "dws_recent_customer_items", "ads_recent_customer_top10"]
CLOCK = datetime(2003, 4, 1)
REPORT_AS_OF = CLOCK.date() - timedelta(days=1)


@pytest.fixture
def database():
    connection = connect()
    create_inputs(connection, as_of=REPORT_AS_OF)
    yield connection
    connection.close()


@pytest.fixture
def program():
    # Explicit fixture subgraph; production verification always executes all 74 runtime nodes (72 views + 2 clock helpers).
    workload = load_workload()
    sql = {name: SimpleNamespace(sql=workload["queries"][name]) for name in RECENT_NODES}
    return SimpleNamespace(names=RECENT_NODES, queries=sql,
                           waves=topological_waves(RECENT_NODES, workload["edges"]))


def add_order(connection, order, customer, day, items, *, modified=None, deleted=False):
    modified = modified or (CLOCK - timedelta(days=40)).isoformat(sep=" ")
    insert_rows(connection, "s_purchase", [{
        "purc_purchase_id": order, "purc_customer_id": customer,
        "purc_purchase_date": None if day is None else day.isoformat(),
        "gmt_modified": modified, "op_type": "D" if deleted else "I",
    }])
    insert_rows(connection, "s_purchase_lineitem", [{
        "plin_purchase_id": order, "plin_line_number": index,
        "plin_item_id": item, "gmt_modified": modified, "op_type": "I",
    } for index, item in enumerate(items, 1)])


def run(connection, program, report_as_of=REPORT_AS_OF):
    if report_as_of is not None:
        connection.execute("UPDATE pipeline_clock SET report_as_of=?", [report_as_of])
    as_of = connection.execute("SELECT report_as_of FROM pipeline_clock").fetchone()[0]
    connection.execute("CREATE OR REPLACE TABLE pipeline_visible_dates (dt DATE)")
    connection.execute("CREATE OR REPLACE TABLE pipeline_window_28d (dt DATE)")
    vis_rows = [(date(2003, 1, 1) + timedelta(days=i),)
                for i in range((as_of - date(2003, 1, 1)).days + 1)]
    if vis_rows:
        connection.executemany("INSERT INTO pipeline_visible_dates VALUES (?)", vis_rows)
    win_rows = [(as_of - timedelta(days=i),) for i in range(28)]
    connection.executemany("INSERT INTO pipeline_window_28d VALUES (?)", win_rows)
    for name in program.names:
        sql = program.queries[name].sql
        connection.execute(f'CREATE OR REPLACE TABLE "{name}" AS {adapt_sql(sql).rstrip().rstrip(";")}')


def fetch(connection, table):
    result = connection.execute(f'SELECT * FROM "{table}"')
    names = [column[0] for column in result.description]
    return [dict(zip(names, row)) for row in result.fetchall()]


def purchase_sources(connection):
    # Full beforeimages, including audit fields, not merely counts or output columns.
    return {
        "s_purchase": sorted(fetch(connection, "s_purchase"), key=lambda row: row["purc_purchase_id"]),
        "s_purchase_lineitem": sorted(fetch(connection, "s_purchase_lineitem"),
                                     key=lambda row: (row["plin_purchase_id"], row["plin_line_number"])),
    }


def recent_lines_oracle(purchases, lines, report_as_of):
    """Independent fixture oracle: date age and datetime comparisons in Python."""
    cutoff = datetime.combine(report_as_of + timedelta(days=1), datetime.min.time())
    expected = []
    for purchase in purchases:
        raw_day = purchase["purc_purchase_date"]
        if (raw_day is None or purchase["purc_purchase_id"] is None
                or purchase["purc_customer_id"] is None or purchase["op_type"] == "D"):
            continue
        sold_day = date.fromisoformat(raw_day)
        if not 0 <= (report_as_of - sold_day).days <= 27:
            continue
        modified = purchase["gmt_modified"]
        if modified is None or datetime.fromisoformat(modified).date() > report_as_of:
            continue
        for line in lines:
            if line["plin_purchase_id"] != purchase["purc_purchase_id"] or line["op_type"] == "D":
                continue
            modified = line["gmt_modified"]
            if modified is None or datetime.fromisoformat(modified).date() > report_as_of:
                continue
            expected.append({
                "order_id": purchase["purc_purchase_id"], "line_number": line["plin_line_number"],
                "customer_id": purchase["purc_customer_id"], "item_id": line["plin_item_id"],
                "sold_date": sold_day,
            })
    return expected


def line_bag(rows):
    columns = ("order_id", "line_number", "customer_id", "item_id", "sold_date")
    assert all(set(row) == set(columns) for row in rows)
    return Counter(tuple(row[column] for column in columns) for row in rows)


def assert_customer_collection(rows, lines):
    by_customer = {}
    for line in lines:
        by_customer.setdefault(line["customer_id"], []).append(line)
    assert len(rows) == len(by_customer)
    assert {row["customer_id"] for row in rows} == set(by_customer)
    for row in rows:
        source = by_customer[row["customer_id"]]
        assert row["order_count"] == len({line["order_id"] for line in source})
        assert row["line_count"] == len(source)
        assert row["unknown_item_count"] == sum(line["item_id"] is None for line in source)
        assert len(row["item_ids"]) == len(set(row["item_ids"]))
        assert set(row["item_ids"]) == {line["item_id"] for line in source if line["item_id"] is not None}


def assert_topk(rows, customers):
    by_id = {row["customer_id"]: row for row in customers}
    assert len(rows) == min(10, len(customers))
    selected = {row["customer_id"] for row in rows}
    assert len(selected) == len(rows)
    ranked = sorted(rows, key=lambda row: row["customer_rank"])
    assert [row["customer_rank"] for row in ranked] == list(range(1, len(rows) + 1))
    counts = [row["order_count"] for row in ranked]
    assert counts == sorted(counts, reverse=True)
    for row in rows:
        source = by_id[row["customer_id"]]
        for column in ("order_count", "line_count", "unknown_item_count"):
            assert row[column] == source[column]
        assert len(row["item_ids"]) == len(set(row["item_ids"]))
        assert set(row["item_ids"]) == set(source["item_ids"])
    if rows:
        assert all(row["order_count"] <= min(counts)
                   for row in customers if row["customer_id"] not in selected)


def test_recent_nodes_are_a_semantic_subset_of_the_single_dag(database, program):
    assert load_workload()["query_count"] == 74
    assert set(program.queries) <= load_workload()["queries"].keys()
    assert program.waves == [
        ["dwd_recent_store_sales"], ["dws_recent_customer_items"],
        ["ads_recent_customer_top10"],
    ]
    assert len(program.queries) == 3
    assert program.names == RECENT_NODES
    nodes = {node["name"]: node for node in load_workload()["nodes"]}
    for index, name in enumerate(program.names):
        sources = database.get_table_names(adapt_sql(program.queries[name].sql))
        expected = ({"s_purchase", "s_purchase_lineitem", "pipeline_visible_dates", "pipeline_window_28d"} if index == 0
                    else {program.names[index - 1]})
        assert sources == expected
        assert set(nodes[name]["reads"]) == expected
        assert nodes[name]["depends_on"] == (["pipeline_visible_dates", "pipeline_window_28d"] if index == 0 else [program.names[index - 1]])
    assert nodes[program.names[0]]["control_reads"] == []
    assert set(nodes[program.names[0]]["input_reads"]) == {"s_purchase", "s_purchase_lineitem"}
    assert nodes[program.names[0]]["result_semantics"] == "exact"
    assert "CURRENT_DATE" not in program.queries[program.names[0]].sql.upper()
    assert "CURRENT_TIMESTAMP" not in program.queries[program.names[0]].sql.upper()
    assert "COLLECT_SET(item_id)" in program.queries[program.names[1]].sql
    assert "SORT_ARRAY" not in program.queries[program.names[1]].sql
    assert "ROW_NUMBER() OVER (ORDER BY order_count DESC)" in program.queries[program.names[2]].sql


@pytest.mark.parametrize("mode", ["_full", "_incr"])
def test_extension_rewrites_only_its_own_chain_and_shared_sources(database, program, mode):
    sources = ["s_purchase", "s_purchase_lineitem", "pipeline_visible_dates", "pipeline_window_28d"]
    mapping = build_name_map("recent_test_", sources, program.names, mode)
    for name in program.names:
        original = database.get_table_names(adapt_sql(program.queries[name].sql))
        actual = database.get_table_names(adapt_sql(rewrite(program.queries[name].sql, mapping)))
        assert actual == {mapping[source] for source in original}
    assert mapping["s_purchase"] == "recent_test_s_purchase"
    assert mapping["s_purchase_lineitem"] == "recent_test_s_purchase_lineitem"
    assert mapping["pipeline_visible_dates"] == "recent_test_pipeline_visible_dates"
    assert mapping["pipeline_window_28d"] == "recent_test_pipeline_window_28d"
    assert mapping[program.names[0]].endswith(mode)


def test_history_outside_current_window_is_empty(database, program):
    for order, day in enumerate((date(2003, 1, 31), date(2003, 2, 28), date(2003, 3, 3)), 1):
        add_order(database, order, "c1", day, ["item1"])
    run(database, program)
    assert all(fetch(database, name) == [] for name in program.names)


def test_b0_recent_history_is_nonempty(database, program):
    add_order(database, 1, "c1", date(2003, 3, 4), ["a", "b", None])
    add_order(database, 2, "c1", REPORT_AS_OF, ["b"])
    add_order(database, 3, "c2", REPORT_AS_OF - timedelta(days=1), ["c"])
    run(database, program)
    recent = fetch(database, program.names[0])
    assert {(row["order_id"], row["line_number"]) for row in recent} == {
        (1, 1), (1, 2), (1, 3), (2, 1), (3, 1),
    }
    customers = fetch(database, program.names[1])
    assert_customer_collection(customers, recent)
    top = fetch(database, program.names[2])
    assert_topk(top, customers)
    assert next(row for row in top if row["customer_rank"] == 1)["customer_id"] == "c1"


def test_date_boundaries_anonymous_and_deleted_sources(database, program):
    for order, delta in [(1, -28), (2, -27), (3, -1), (4, 0), (5, 1)]:
        add_order(database, order, "c1", REPORT_AS_OF + timedelta(days=delta), ["item1"])
    add_order(database, 6, None, REPORT_AS_OF, ["item1"])
    add_order(database, 7, "c1", REPORT_AS_OF, ["item1"], deleted=True)
    add_order(database, 8, "c1", REPORT_AS_OF, ["item1"])
    database.execute("UPDATE s_purchase_lineitem SET op_type='D' WHERE plin_purchase_id=8")
    add_order(database, 9, "c1", None, ["item1"])
    add_order(database, 10, "c1", REPORT_AS_OF, [None])
    database.execute("UPDATE s_purchase SET op_type=NULL WHERE purc_purchase_id=10")
    database.execute("UPDATE s_purchase_lineitem SET op_type=NULL WHERE plin_purchase_id=10")
    add_order(database, 11, "c1", REPORT_AS_OF, ["item1"])
    database.execute("UPDATE s_purchase SET gmt_modified=NULL WHERE purc_purchase_id=11")
    add_order(database, 12, "c1", REPORT_AS_OF, ["item1"])
    database.execute("UPDATE s_purchase_lineitem SET gmt_modified=NULL WHERE plin_purchase_id=12")
    add_order(database, 13, "c1", REPORT_AS_OF, [])
    insert_rows(database, "s_purchase_lineitem", [{
        "plin_purchase_id": 14, "plin_line_number": 1, "plin_item_id": "orphan",
        "gmt_modified": "2003-03-31 00:00:00", "op_type": "I",
    }])
    run(database, program)
    recent = fetch(database, program.names[0])
    assert {row["order_id"] for row in recent} == {2, 3, 4, 10}
    assert next(row for row in recent if row["order_id"] == 10)["item_id"] is None
    assert_customer_collection(fetch(database, program.names[1]), recent)
    assert_topk(fetch(database, program.names[2]), fetch(database, program.names[1]))


def test_date_advance_changes_outputs_without_source_writes(database, program):
    for order, item in [(1, "old_a"), (2, "old_b")]:
        add_order(database, order, "old", REPORT_AS_OF - timedelta(days=27), [item])
    add_order(database, 3, "stable", REPORT_AS_OF, ["b", "a", "a", None])
    for order, items in [(4, ["new_b", "new_b"]), (5, ["new_a"]), (6, [None])]:
        add_order(database, order, "new", CLOCK.date(), items)
    before = purchase_sources(database)
    clock_before = fetch(database, "pipeline_clock")[0]
    run(database, program)
    assert purchase_sources(database) == before
    recent_before = fetch(database, program.names[0])
    assert {row["order_id"] for row in recent_before} == {1, 2, 3}
    customers_before = fetch(database, program.names[1])
    assert_customer_collection(customers_before, recent_before)
    top_before = fetch(database, program.names[2])
    assert_topk(top_before, customers_before)
    assert {row["customer_id"]: row["customer_rank"] for row in top_before} == {"old": 1, "stable": 2}

    run(database, program, REPORT_AS_OF + timedelta(days=1))
    assert purchase_sources(database) == before
    assert fetch(database, "pipeline_clock") == [dict(clock_before, report_as_of=CLOCK.date())]
    recent_after = fetch(database, program.names[0])
    assert {row["order_id"] for row in recent_after} == {3, 4, 5, 6}
    columns = ("order_id", "line_number")
    keys_before = {tuple(row[column] for column in columns) for row in recent_before}
    keys_after = {tuple(row[column] for column in columns) for row in recent_after}
    assert keys_before - keys_after == {(1, 1), (2, 1)}
    assert keys_after - keys_before == {(4, 1), (4, 2), (5, 1), (6, 1)}
    customers_after = fetch(database, program.names[1])
    assert_customer_collection(customers_after, recent_after)
    stable_before = next(row for row in customers_before if row["customer_id"] == "stable")
    stable_after = next(row for row in customers_after if row["customer_id"] == "stable")
    assert {key: value for key, value in stable_before.items() if key != "item_ids"} == {
        key: value for key, value in stable_after.items() if key != "item_ids"
    }
    assert set(stable_before["item_ids"]) == set(stable_after["item_ids"]) == {"a", "b"}
    assert set(next(row for row in customers_before if row["customer_id"] == "old")["item_ids"]) == {"old_a", "old_b"}
    assert set(next(row for row in customers_after if row["customer_id"] == "new")["item_ids"]) == {"new_a", "new_b"}
    top_after = fetch(database, program.names[2])
    assert_topk(top_after, customers_after)
    assert {row["customer_id"]: row["customer_rank"] for row in top_after} == {"new": 1, "stable": 2}


@pytest.mark.parametrize("table,key", [
    ("s_purchase", "purc_purchase_id"), ("s_purchase_lineitem", "plin_purchase_id"),
])
@pytest.mark.parametrize("microseconds", [-1_000_000, -1, 0, 1, 1_000_000],
                         ids=["before-second", "before-microsecond", "equal", "after-microsecond", "after-second"])
def test_timestamp_cutoff_is_inclusive_for_each_source(database, program, table, key, microseconds):
    add_order(database, 1, "c1", REPORT_AS_OF, ["item1"])
    add_order(database, 2, "c2", REPORT_AS_OF, ["control"])
    modified = (CLOCK + timedelta(microseconds=microseconds)).isoformat(sep=" ")
    database.execute(f"UPDATE {table} SET gmt_modified=? WHERE {key}=1", [modified])
    run(database, program)
    assert {row["order_id"] for row in fetch(database, program.names[0])} == (
        {1, 2} if microseconds < 0 else {2}
    )
    assert_customer_collection(fetch(database, program.names[1]), fetch(database, program.names[0]))
    assert_topk(fetch(database, program.names[2]), fetch(database, program.names[1]))


@pytest.mark.parametrize("table,key", [
    ("s_purchase", "purc_purchase_id"), ("s_purchase_lineitem", "plin_purchase_id"),
])
@pytest.mark.parametrize("microseconds", [1, 1_000_000], ids=["microsecond", "second"])
def test_future_modification_becomes_visible_only_after_report_day_advance(
        database, program, table, key, microseconds):
    add_order(database, 1, "c1", REPORT_AS_OF, ["item1"])
    modified = (CLOCK + timedelta(microseconds=microseconds)).isoformat(sep=" ")
    database.execute(f"UPDATE {table} SET gmt_modified=? WHERE {key}=1", [modified])
    before = purchase_sources(database)
    for _ in range(2):
        run(database, program)
        assert all(fetch(database, name) == [] for name in program.names)
        assert purchase_sources(database) == before
    run(database, program, REPORT_AS_OF + timedelta(days=1))
    assert purchase_sources(database) == before
    assert {(row["order_id"], row["line_number"]) for row in fetch(database, program.names[0])} == {(1, 1)}
    customer = fetch(database, program.names[1])[0]
    assert (customer["customer_id"], customer["order_count"], customer["line_count"]) == ("c1", 1, 1)
    assert set(customer["item_ids"]) == {"item1"}
    assert_topk(fetch(database, program.names[2]), [customer])


@pytest.mark.parametrize("report_as_of", [
    date(2003, 3, 3), date(2003, 3, 4), date(2003, 3, 30), REPORT_AS_OF,
    date(2003, 4, 1), date(2003, 4, 2), date(2003, 4, 28), date(2003, 4, 29),
])
def test_recent_order_lines_match_independent_python_filter(database, program, report_as_of):
    # Hand-built semantic examples, not a replacement for generator history data.
    for order, day in enumerate((date(2003, 3, 3), date(2003, 3, 4), date(2003, 3, 30),
                                 REPORT_AS_OF, date(2003, 4, 1), date(2003, 4, 2),
                                 date(2003, 4, 28)), 1):
        add_order(database, order, f"c{order % 3}", day, ["b", "a", "a", None])
    add_order(database, 8, "c0", REPORT_AS_OF, ["equal"], modified=CLOCK.isoformat(sep=" "))
    future = (CLOCK + timedelta(microseconds=1)).isoformat(sep=" ")
    add_order(database, 9, "c1", REPORT_AS_OF, ["future_header"], modified=future)
    add_order(database, 10, "c2", REPORT_AS_OF, ["future_line"])
    database.execute("UPDATE s_purchase_lineitem SET gmt_modified=? WHERE plin_purchase_id=10", [future])
    add_order(database, 11, None, REPORT_AS_OF, ["anonymous"])
    add_order(database, 12, "c0", REPORT_AS_OF, ["deleted_header"], deleted=True)
    add_order(database, 13, "c1", REPORT_AS_OF, ["deleted_line"])
    database.execute("UPDATE s_purchase_lineitem SET op_type='D' WHERE plin_purchase_id=13")
    add_order(database, 14, "c2", None, ["undated"])
    add_order(database, 15, "c0", REPORT_AS_OF, ["null_header_modified"])
    database.execute("UPDATE s_purchase SET gmt_modified=NULL WHERE purc_purchase_id=15")
    add_order(database, 16, "c1", REPORT_AS_OF, ["null_line_modified"])
    database.execute("UPDATE s_purchase_lineitem SET gmt_modified=NULL WHERE plin_purchase_id=16")
    add_order(database, 17, "c2", REPORT_AS_OF, [None])
    database.execute("UPDATE s_purchase SET op_type=NULL WHERE purc_purchase_id=17")
    database.execute("UPDATE s_purchase_lineitem SET op_type=NULL WHERE plin_purchase_id=17")
    add_order(database, 18, "c0", REPORT_AS_OF, [])
    insert_rows(database, "s_purchase_lineitem", [{
        "plin_purchase_id": 19, "plin_line_number": 1, "plin_item_id": "orphan",
        "gmt_modified": "2003-03-31 00:00:00", "op_type": "I",
    }])
    before = purchase_sources(database)
    expected = recent_lines_oracle(before["s_purchase"], before["s_purchase_lineitem"], report_as_of)
    assert expected  # Each report date exercises a nonempty output, not a vacuous match.
    run(database, program, report_as_of)
    assert purchase_sources(database) == before
    assert line_bag(fetch(database, program.names[0])) == line_bag(expected)
    customers = fetch(database, program.names[1])
    assert_customer_collection(customers, expected)
    assert_topk(fetch(database, program.names[2]), customers)


def test_collection_counts_orders_preserves_membership_and_discloses_nulls(database, program):
    add_order(database, 1, "c1", CLOCK.date() - timedelta(days=1), ["b", "a", "a", None])
    add_order(database, 2, "c1", CLOCK.date() - timedelta(days=2), ["b"])
    add_order(database, 3, "c2", CLOCK.date() - timedelta(days=1), [None])
    run(database, program)
    rows = {row["customer_id"]: row for row in fetch(database, program.names[1])}
    assert (rows["c1"]["order_count"], rows["c1"]["line_count"], rows["c1"]["unknown_item_count"]) == (2, 5, 1)
    assert set(rows["c1"]["item_ids"]) == {"a", "b"}
    assert len(rows["c1"]["item_ids"]) == 2
    assert rows["c2"]["item_ids"] == []
    assert rows["c2"]["unknown_item_count"] == 1


def test_source_correction_and_removal_propagate_to_customer_collection(database, program):
    day = REPORT_AS_OF
    add_order(database, 1, "c1", day, ["a"])
    add_order(database, 2, "c1", day, ["b"])
    run(database, program)
    assert set(fetch(database, program.names[1])[0]["item_ids"]) == {"a", "b"}
    modified_same_day = "2003-03-31 23:59:59"
    add_order(database, 3, "c2", day, ["inserted"], modified=modified_same_day)
    database.execute("UPDATE s_purchase_lineitem SET plin_item_id='c', op_type='U', gmt_modified=? "
                     "WHERE plin_purchase_id=1", [modified_same_day])
    database.execute("DELETE FROM s_purchase_lineitem WHERE plin_purchase_id=2")
    database.execute("DELETE FROM s_purchase WHERE purc_purchase_id=2")
    run(database, program)
    recent = fetch(database, program.names[0])
    assert {(row["order_id"], row["item_id"]) for row in recent} == {(1, "c"), (3, "inserted")}
    customers = fetch(database, program.names[1])
    rows = {row["customer_id"]: row for row in customers}
    assert rows["c1"]["order_count"] == 1
    assert rows["c1"]["item_ids"] == ["c"]
    assert set(rows["c2"]["item_ids"]) == {"inserted"}
    assert_customer_collection(customers, recent)
    assert_topk(fetch(database, program.names[2]), customers)


def test_ties_at_top_ten_allow_different_customer_selections(database, program):
    day = CLOCK.date() - timedelta(days=1)
    for order in range(1, 4):
        add_order(database, order, "frequent", day, ["a"])
    for index in range(12):
        add_order(database, 10 + index, f"tie{index:02d}", day, ["b"])
    run(database, program)
    customers = fetch(database, program.names[1])
    actual = fetch(database, program.names[2])
    assert_topk(actual, customers)
    assert next(row for row in actual if row["customer_rank"] == 1)["customer_id"] == "frequent"
    choices = []
    for direction in ("ASC", "DESC"):
        sql = program.queries[program.names[2]].sql.replace(
            "ORDER BY order_count DESC", f"ORDER BY order_count DESC, customer_id {direction}")
        result = database.execute(adapt_sql(sql))
        names = [column[0] for column in result.description]
        rows = [dict(zip(names, row)) for row in result.fetchall()]
        assert_topk(rows, customers)
        choices.append({row["customer_id"] for row in rows})
    assert choices[0] != choices[1]
    invalid = [dict(row) for row in actual]
    replacement = next(row for row in customers if row["customer_id"] not in {x["customer_id"] for x in actual})
    invalid[0] = dict(replacement, customer_rank=1)
    with pytest.raises(AssertionError):
        assert_topk(invalid, customers)


@pytest.mark.parametrize("sql", [
    "SELECT 'CURRENT_DATE() COLLECT_SET(item_id)' AS note -- CURRENT_TIMESTAMP() COLLECT_SET(item_id)\n",
    "SELECT 'customer''s CURRENT_TIMESTAMP()' AS note /* CURRENT_DATE() COLLECT_SET(item_id) */",
    "SELECT 'pipeline_clock DATEADD(report_as_of, 1, ''dd'') COLLECT_SET(item_id)' AS note "
    "-- pipeline_clock DATEADD(report_as_of, 1, 'dd')\n",
    "SELECT 'report_as_of' AS note /* FROM pipeline_clock; DATEADD(report_as_of, 1, 'dd') */",
])
def test_clock_and_collection_adaptation_preserves_literals_and_comments(sql):
    assert adapt_sql(sql) == sql
    assert rewrite(sql, {"pipeline_clock": "recent_test_pipeline_clock"}) == sql


def test_clock_and_collection_adaptation_changes_only_executable_tokens():
    literal = "'pipeline_clock CURRENT_DATE() DATEADD(report_as_of, 1, ''dd'') COLLECT_SET(item_id)'"
    comment = "/* pipeline_clock CURRENT_TIMESTAMP() DATEADD(report_as_of, 1, 'dd') COLLECT_SET(item_id) */"
    sql = (f"SELECT DATEADD(k.report_as_of, 1, 'dd'), COLLECT_SET(item_id), {literal} AS note "
           f"FROM pipeline_clock k {comment}")
    adapted = adapt_sql(sql)
    assert "pipeline_dateadd(k.report_as_of, 1, 'dd')" in adapted
    assert "LIST(DISTINCT item_id)" in adapted
    assert literal in adapted and comment in adapted
    mapped = rewrite(adapted, {"pipeline_clock": "recent_test_pipeline_clock"})
    assert "FROM recent_test_pipeline_clock k" in mapped
    assert literal in mapped and comment in mapped


def test_prebound_clock_sql_runs_without_replacing_sql_or_using_wall_clock(database, program):
    report_day = date(2003, 3, 1)
    add_order(database, 1, "c1", report_day, ["a"], modified="2003-01-01 00:00:00")
    add_order(database, 2, "c2", REPORT_AS_OF, ["b"])
    database.execute("UPDATE pipeline_clock SET report_as_of=?", [report_day])
    clock_before = fetch(database, "pipeline_clock")
    sources_before = purchase_sources(database)
    sql_before = {name: program.queries[name].sql for name in program.names}
    run(database, program, report_as_of=None)
    assert fetch(database, "pipeline_clock") == clock_before
    assert purchase_sources(database) == sources_before
    assert {name: program.queries[name].sql for name in program.names} == sql_before
    assert {row["order_id"] for row in fetch(database, program.names[0])} == {1}
    assert fetch(database, program.names[2])[0]["customer_id"] == "c1"
