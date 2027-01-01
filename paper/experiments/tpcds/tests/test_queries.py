from hashlib import sha256

import pytest
from sqlglot import exp, parse_one
from sqlglot.optimizer.scope import traverse_scope

from paper.experiments.tpcds import queries as workload, template


@pytest.fixture(scope="module")
def compiled():
    return workload.queries(prefix="bench.tpcds.run_")


def physical_tables(tree):
    return [source for scope in traverse_scope(tree)
            for _, source in scope.selected_sources.values() if isinstance(source, exp.Table)]


def test_exact_template_corpus():
    params = template.load_params()
    assert tuple(sorted(params)) == workload.QUERY_IDS
    expected_tpl = {f"query{i}.tpl" for i in range(1, 100)}
    assert {path.name for path in template.DEFAULT_TEMPLATES_DIR.iterdir()} == expected_tpl


@pytest.mark.parametrize("query_id", workload.QUERY_IDS)
def test_compile_only_changes_physical_tables_and_outer_output_names(compiled, query_id):
    assert tuple(compiled) == workload.QUERY_IDS
    original = parse_one(template.instantiate_query(query_id), read="hive")
    result = parse_one(compiled[query_id], read="hive")
    expected_tables, actual_tables = physical_tables(original), physical_tables(result)
    assert len(expected_tables) == len(actual_tables)
    for old, new in zip(expected_tables, actual_tables):
        assert old.name in workload.BASE_TABLES
        assert (new.catalog, new.db, new.name) == ("bench", "tpcds", "run_" + old.name)
        assert new.alias == old.alias_or_name
        new.replace(old.copy())

    names = [col.output_name.lower() for col in result.selects]
    assert all(names) and len(set(names)) == len(names)
    for old, new in zip(original.selects, result.selects):
        if isinstance(new, exp.Alias) and not isinstance(old, exp.Alias):
            new.replace(new.this)
    # Includes nested query references, column qualifiers, predicates, and window frames.
    assert result == original


def test_schema_keys_and_implicit_qualifiers():
    schema = {"item": {}, "date_dim": {}, "store_sales": {}}
    sql = workload.compile_query("03", schema, "sf1_")
    assert "sf1_date_dim dt" in sql
    assert "sf1_item AS item" in sql and "item.i_brand_id" in sql
    assert "sf1_store_sales AS store_sales" in sql and "store_sales.ss_item_sk" in sql
    assert "dt.d_date_sk" in sql


def test_cte_shadowing_literals_and_correlated_reference():
    sql = """WITH item AS (SELECT p.i_item_sk FROM item p)
SELECT i.i_item_sk, 'store_sales' AS label
FROM ITEM i, `store_sales`
WHERE EXISTS (SELECT 1 FROM web_sales WHERE ws_item_sk = store_sales.ss_item_sk)
ORDER BY i.i_item_sk LIMIT 3"""
    mapped = workload._rewrite(sql, {name: "db.run_" + name for name in workload.BASE_TABLES}, ())
    assert "FROM db.run_item p" in mapped
    assert "FROM ITEM i, `db`.`run_store_sales` AS `store_sales`" in mapped
    assert "FROM db.run_web_sales AS web_sales" in mapped
    assert "store_sales.ss_item_sk" in mapped and "'store_sales' AS label" in mapped
    assert mapped.endswith("ORDER BY i.i_item_sk LIMIT 3")


def test_reject_prefix_that_would_bind_to_cte():
    sql = "WITH run_item AS (SELECT 1 AS x) SELECT * FROM item"
    with pytest.raises(ValueError, match="would resolve to a CTE"):
        workload._rewrite(sql, {"item": "run_item"}, ())


def test_order_and_limit_match_historical_mv_bodies():
    clauses = {query_id: workload.query_clauses(query_id) for query_id in workload.QUERY_IDS}
    assert not any(info.has_order_by or info.has_limit for info in clauses.values())
    assert {qid for qid, info in clauses.items() if info.has_window_order_by} == {
        "36", "44", "47", "49", "51", "57", "67", "70", "86"
    }


def test_odps_date_interval_and_legacy_output_aliases():
    sql = workload.compile_query("16", prefix="sf1_")
    assert "interval '60' day" in sql.lower()
    assert "TRY_CAST" not in sql
    for query_id in ("30", "39", "39b", "64"):
        result = parse_one(workload.compile_query(query_id), read="hive")
        names = [c.output_name.lower() for c in result.selects]
        assert len(names) == len(set(names))
    # DSGen 4.0.0 tools/tpcds.sql declares c_last_review_date CHAR(10), not *_sk.
    assert "c_last_review_date" in workload.compile_query("30")
    assert "c_last_review_date_sk" not in workload.compile_query("30")


def test_q35_keeps_both_identical_min_values_with_distinct_names():
    result = parse_one(workload.compile_query("35"), read="hive")
    projections = {expr.output_name: expr for expr in result.selects}
    for column in ("cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count"):
        first, second = projections[f"min_{column}"], projections[f"min_{column}_2"]
        assert first.this == second.this == exp.Min(this=exp.column(column))


def test_systemy_ports_the_entire_frozen_corpus():
    from sqlglot.optimizer.qualify import qualify
    from paper.experiments.tpcds.platforms.systemy import columns

    scope = 'bench.tpcds_run'
    schema = {'bench': {'tpcds_run': {'base_' + table: {c.name: c.odps_type for c in fields}
                                    for table, fields in columns().items()}}}
    for qid in workload.QUERY_IDS:
        original = parse_one(workload.compile_query(qid), read='hive')
        sql = workload.systemy_query(qid, scope + '.base_')
        tree = parse_one(sql, read='systemy')
        assert tree.named_selects == original.named_selects, qid
        assert len(list(tree.find_all(exp.Window))) == len(list(original.find_all(exp.Window))), qid
        assert not tree.args.get('limit') and not tree.args.get('order') and not tree.find(exp.TryCast), qid
        tables = physical_tables(tree)
        assert len(tables) == len(physical_tables(original)), qid
        assert all(t.catalog == 'bench' and t.db == 'tpcds_run' and
                   t.name == 'base_' + o.name and t.alias == o.alias_or_name
                   for t, o in zip(tables, physical_tables(original))), qid
        qualify(tree, dialect='systemy', schema=schema, identify=False)
    assert "CAST('2001-04-01' AS DATE) + INTERVAL '60' DAY" in workload.systemy_query('16', scope + '.base_')
    q41 = parse_one(workload.systemy_query('41', scope + '.base_'), read='systemy')
    assert next(q41.find_all(exp.Subquery)).this.args['where'].this.this.sql() == 'i_manufact = i1.i_manufact'


def test_invalid_requests_fail_closed():
    with pytest.raises(ValueError, match="query ID"):
        workload.compile_query("../query_all")
    with pytest.raises(ValueError, match="table prefix"):
        workload.compile_query("03", prefix="bad; ")
    with pytest.raises(ValueError, match="Unsupported TPC-DS dialect"):
        workload.compile_query("03", dialect="systemx")
    with pytest.raises(ValueError, match="Undeclared TPC-DS base table"):
        workload.compile_query("03", ["item"], "sf1_")
