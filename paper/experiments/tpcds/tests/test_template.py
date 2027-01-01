"""Verify official TPC-DS 4.0.0 .tpl instantiation matches historical SQL."""
from __future__ import annotations

from pathlib import Path
import pytest
from sqlglot import exp, parse_one

from paper.experiments.tpcds import template

OSQL_DIR = Path(__file__).resolve().parents[4] / "workloads" / "tpcds" / "queries"


def _norm_ast(sql: str) -> str:
    tree = parse_one(sql, read="hive")
    for sub in tree.find_all(exp.Subquery):
        if sub.alias in ("xx", "yy"):
            sub.set("alias", None)
    for col_alias in list(tree.find_all(exp.Alias)):
        if isinstance(col_alias.this, exp.Column) and col_alias.this.table:
            flat = f"{col_alias.this.table}_{col_alias.this.name}".lower()
            if col_alias.alias.lower() == flat:
                col_alias.replace(col_alias.this)
    return tree.sql(dialect="hive", comments=False).lower()


def test_all_103_templates_have_complete_params():
    params = template.load_params()
    assert tuple(sorted(params)) == template.QUERY_IDS
    for qid in template.QUERY_IDS:
        sql = template.instantiate_query(qid, params=params)
        assert sql
        assert "[_LIMIT" not in sql


@pytest.mark.skipif(not OSQL_DIR.is_dir(), reason="historical .osql fixtures removed in Step 4")
@pytest.mark.parametrize("query_id", template.QUERY_IDS)
def test_instantiated_template_matches_historical_ast(query_id):
    raw = (OSQL_DIR / f"query{query_id}.osql").read_text(encoding="utf-8")
    osql = "\n".join(ln for ln in raw.splitlines() if not ln.lstrip().startswith("--")).strip().rstrip(";")
    generated = template.instantiate_query(query_id)
    assert _norm_ast(generated) == _norm_ast(osql)
