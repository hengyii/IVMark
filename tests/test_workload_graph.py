# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Single workload topology and token/CTE-safe relation mapping."""
import json
from pathlib import Path

import pytest

from ivmark.errors import ConfigError
import ivmark.workload.rewrite as rewriter
from ivmark.workload.definition import load_workload, topological_waves

INCR, FULL = "_incr", "_full"


def test_mv_gets_chain_suffix_base_table_does_not():
    m = rewriter.build_name_map("s1_", ["date_dim"], ["dwd_q1"], INCR)
    assert m == {"date_dim": "s1_date_dim", "dwd_q1": "s1_dwd_q1_incr"}


def test_full_chain_uses_full_suffix():
    assert rewriter.build_name_map("s1_", [], ["dwd_q1"], FULL)["dwd_q1"] == "s1_dwd_q1_full"


def test_mv_wins_over_base_table_on_name_clash():
    assert rewriter.build_name_map("s1_", ["q1"], ["q1"], INCR)["q1"] == "s1_q1_incr"


def test_whole_word_only():
    m = rewriter.build_name_map("s1_", [], ["dwd_q1", "dwd_q10"], INCR)
    assert rewriter.rewrite("SELECT * FROM dwd_q1 JOIN dwd_q10 ON 1=1", m) == "SELECT * FROM s1_dwd_q1_incr JOIN s1_dwd_q10_incr ON 1=1"


def test_prefix_containing_table_name_not_rewritten_twice():
    assert rewriter.rewrite("SELECT * FROM orders", {"orders": "orders_orders"}) == "SELECT * FROM orders_orders"


def test_substring_of_longer_table_untouched():
    m = rewriter.build_name_map("s1_", ["store_sales", "store_sales_returns"], [], INCR)
    assert rewriter.rewrite("SELECT * FROM store_sales_returns", m) == "SELECT * FROM s1_store_sales_returns"


def test_comment_lines_are_not_rewritten():
    sql = "-- 上游: orders 表\nSELECT * FROM orders"
    assert rewriter.rewrite(sql, {"orders": "s1_orders"}) == "-- 上游: orders 表\nSELECT * FROM s1_orders"


def test_empty_map_is_identity():
    assert rewriter.rewrite("SELECT 1", {}) == "SELECT 1"


def test_strip_comments():
    assert rewriter.strip_comments("-- a\nSELECT 1\n-- b") == "SELECT 1"


def test_referenced_names_ignores_comments():
    assert rewriter.referenced_names("-- q9\nSELECT * FROM q1 JOIN q2 ON 1=1", ["q1", "q2", "q9"]) == {"q1", "q2"}


def test_linear_chain_becomes_one_per_wave():
    assert topological_waves(["a", "b", "c"], {"a": ["b"], "b": ["c"]}) == [["a"], ["b"], ["c"]]


def test_independent_nodes_share_a_wave():
    assert topological_waves(["a", "b", "c"], {}) == [["a", "b", "c"]]


def test_diamond():
    assert topological_waves(["a", "b", "c", "d"], {"a": ["b", "c"], "b": ["d"], "c": ["d"]}) == [["a"], ["b", "c"], ["d"]]


def test_intra_layer_dependency_is_split():
    assert topological_waves(["dwd_q1", "dwd_q2", "dwd_q3"], {"dwd_q1": ["dwd_q3"], "dwd_q2": ["dwd_q3"]}) == [["dwd_q1", "dwd_q2"], ["dwd_q3"]]


def test_cycle_is_rejected_with_members():
    with pytest.raises(ConfigError, match="环.*a.*b"):
        topological_waves(["a", "b"], {"a": ["b"], "b": ["a"]})


def test_edges_to_unknown_nodes_ignored():
    assert topological_waves(["a"], {"a": ["gone"], "missing": ["a"]}) == [["a"]]


def test_empty_input():
    assert topological_waves([], {"a": ["b"]}) == []


def test_formal_workload_is_one_complete_dag():
    workload = load_workload()
    assert workload["query_count"] == len(workload["nodes"]) == 74
    assert len(workload["waves"]) > 3
    assert sum(n["result_semantics"] == "exact" for n in workload["nodes"]) == 69
    choices = {n["name"]: n for n in workload["nodes"] if n["result_semantics"] in
               ("arbitrary-member", "tie-permitted-argmax")}
    assert {name: node["result_semantics"] for name, node in choices.items()} == {
        "ads_order_item_collections": "arbitrary-member",
        "ads_channel_month": "tie-permitted-argmax",
    }
    assert all(not workload["edges"][name] for name in choices)
    assert not any(n["result_semantics"] == "wall-clock-dependent" for n in workload["nodes"])
    recent = next(n for n in workload["nodes"] if n["name"] == "dwd_recent_store_sales")
    assert recent["control_reads"] == []
    assert "required_hints" not in __import__("ivmark.workload.definition", fromlist=["execution_contract"]).execution_contract()


def test_every_edge_goes_forward_across_waves():
    workload = load_workload()
    pos = {n: i for i, wave in enumerate(workload["waves"]) for n in wave}
    assert all(pos[producer] < pos[child] for producer, children in workload["edges"].items() for child in children)


@pytest.fixture
def formal_fixture(tmp_path):
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries/a.osql").write_text("SELECT 1 AS k")
    (tmp_path / "queries/b.osql").write_text("WITH local_input AS (SELECT * FROM a) SELECT * FROM local_input")
    topology = {"nodes": {"a": {"id": "D01", "depends_on": []}, "b": {"id": "S01", "depends_on": ["a"]}}}
    (tmp_path / "topo.json").write_text(json.dumps(topology))
    return tmp_path, topology


def test_formal_loader_derives_cte_dependencies_and_hash_without_writing(formal_fixture):
    root, _ = formal_fixture
    before = {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}
    workload = load_workload(root)
    assert workload["waves"] == [["a"], ["b"]]
    assert workload["nodes"][1]["reads"] == ["a"]
    assert workload["query_count"] == 2 and len(workload["workload_sha256"]) == 64
    assert before == {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}
    (root / "queries/a.osql").write_text("SELECT 2 AS k")
    assert load_workload(root)["workload_sha256"] != workload["workload_sha256"]


@pytest.mark.parametrize("damage", ["missing_topology", "missing_sql", "extra_sql", "extra_json", "duplicate_id", "unknown_parent", "missing_dependency", "unknown_semantics", "extra_attribute", "cycle", "unknown_source"])
def test_formal_workload_invalid_definition_fails_closed(formal_fixture, damage):
    root, topology = formal_fixture
    if damage == "missing_topology":
        (root / "topo.json").unlink()
    elif damage == "missing_sql":
        (root / "queries/a.osql").unlink()
    elif damage in ("extra_sql", "extra_json"):
        (root / "queries" / ("extra.osql" if damage == "extra_sql" else "manifest.json")).write_text("SELECT 1" if damage == "extra_sql" else "{}")
    elif damage == "unknown_source":
        (root / "queries/a.osql").write_text("SELECT * FROM unknown_source")
    else:
        b = topology["nodes"]["b"]
        if damage == "duplicate_id": b["id"] = "D01"
        elif damage == "unknown_parent": b["depends_on"] = ["unknown"]
        elif damage == "missing_dependency": b["depends_on"] = []
        elif damage == "unknown_semantics": b["result_semantics"] = "skip_validation"
        elif damage == "extra_attribute": b["query_count"] = 1
        elif damage == "cycle":
            topology["nodes"]["a"]["depends_on"] = ["b"]
            (root / "queries/a.osql").write_text("SELECT * FROM b")
        (root / "topo.json").write_text(json.dumps(topology))
    with pytest.raises((ValueError, ConfigError, FileNotFoundError)):
        load_workload(root)


def test_rewrite_preserves_cte_strings_comments_columns_and_qualified_inputs():
    sql = "WITH orders AS (SELECT * FROM source_rows) SELECT orders.k, 'source_rows orders' AS note FROM orders JOIN source_rows s ON orders.k=s.k /* source_rows */ JOIN db.source_rows q ON 1=1 -- orders"
    result = rewriter.rewrite(sql, {"orders": "wrong", "source_rows": "new_source"})
    assert result == sql.replace("FROM source_rows", "FROM new_source").replace("JOIN source_rows s", "JOIN new_source s")
    assert rewriter.referenced_names(sql, ["orders", "source_rows"]) == {"source_rows"}


def test_rewrite_quoted_tokens_and_unaliased_column_qualifier():
    assert rewriter.rewrite('SELECT orders.k FROM "orders"', {"orders": "new_orders"}) == 'SELECT new_orders.k FROM "new_orders"'
    assert rewriter.rewrite('SELECT `orders`.k FROM `orders`', {"orders": "new_orders"}) == 'SELECT `new_orders`.k FROM `new_orders`'
    assert rewriter.rewrite('SELECT "orders" AS note FROM orders', {"orders": "new_orders"}) == 'SELECT "orders" AS note FROM new_orders'


@pytest.mark.parametrize("target", ["x; DROP TABLE orders", "x -- comment", "x()", "", None])
def test_rewrite_rejects_sql_fragments(target):
    with pytest.raises(ValueError):
        rewriter.rewrite("SELECT * FROM orders", {"orders": target})
