"""Instantiate official TPC-DS 4.0.0 .tpl templates into platform-neutral MV SQL.

Reads unmodified official templates from ``third_party/tpc-ds-4.0.0/query_templates``
(or any user-supplied directory) and substitutes deterministic parameters from
``params.json`` (no redistributed query SQL). Platform-specific table binding and
dialect rewrites belong in ``queries.py``.
"""
from __future__ import annotations

import json
from pathlib import Path
import re

DEFAULT_TEMPLATES_DIR = (
    Path(__file__).resolve().parents[3] / "third_party" / "tpc-ds-4.0.0" / "query_templates"
)
DEFAULT_PARAMS_PATH = Path(__file__).resolve().parent / "params.json"
QUERY_IDS = tuple(sorted([f"{i:02d}" for i in range(1, 100)] + ["14b", "23b", "24b", "39b"]))

_PLACEHOLDER_RE = re.compile(r"\[([A-Za-z0-9_.\-]+)\]")
_QUOTED_ALIAS_MAP = {
    '"order count"': "order_count",
    '"total shipping cost"': "total_shipping_cost",
    '"total net profit"': "total_net_profit",
    '"excess discount amount"': "excess_discount_amount",
    '"Excess Discount Amount"': "excess_discount_amount",
    '"30 days"': "days_0_30",
    '"31-60 days"': "days_31_60",
    '"61-90 days"': "days_61_90",
    '"91-120 days"': "days_91_120",
    '">120 days"': "days_over_120",
}
_INTERVAL_DAYS_RE = re.compile(r"([+\-])\s*(\d+)\s+days\b", re.IGNORECASE)
_TOP_LEVEL_ORDER_BY_RE = re.compile(r"\border\s+by\b", re.IGNORECASE)


def load_params(params_path: Path = DEFAULT_PARAMS_PATH) -> dict[str, dict[str, str]]:
    return json.loads(Path(params_path).read_text(encoding="utf-8"))


def parse_template(path: Path) -> list[str]:
    """Strip comments, ``define`` directives, and ``[_LIMIT*]`` tokens; split statements."""
    raw = Path(path).read_text(encoding="utf-8", errors="ignore")
    lines = [ln for ln in raw.splitlines() if not ln.lstrip().startswith("--")]
    text = "\n".join(lines)
    statements = []
    for chunk in text.split(";"):
        stmt = chunk.strip()
        if not stmt or re.match(r"^define\s+", stmt, re.IGNORECASE):
            continue
        stmt = re.sub(r"\[_LIMIT[ABC]\]", "", stmt).strip()
        if stmt:
            statements.append(stmt)
    return statements


def strip_top_level_order_by(sql: str) -> str:
    """Drop only the trailing top-level ``ORDER BY`` clause (preserves window/subquery ordering)."""
    matches = list(_TOP_LEVEL_ORDER_BY_RE.finditer(sql))
    for match in reversed(matches):
        prefix = sql[: match.start()]
        if prefix.count("(") - prefix.count(")") == 0:
            return prefix.rstrip()
    return sql


def _normalize_common(sql: str, query_id: str) -> str:
    sql = strip_top_level_order_by(sql)
    # Replace quoted aliases BEFORE interval rewrite so "31-60 days" isn't treated as `- 60 days`
    for quoted, clean in _QUOTED_ALIAS_MAP.items():
        sql = sql.replace(quoted, clean)
    # Normalize non-standard `+ N days` / `- N days` to standard `INTERVAL 'N' DAY`
    sql = _INTERVAL_DAYS_RE.sub(lambda m: f"{m.group(1)} interval '{m.group(2)}' day", sql)
    # Q87 wraps EXCEPT arms in outer parens not accepted by Hive/ODPS MV parsers
    if query_id == "87":
        sql = re.sub(
            r"from\s*\(\s*\(\s*(select[\s\S]+?)\)\s*except\s*\(\s*(select[\s\S]+?)\)\s*except\s*\(\s*(select[\s\S]+?)\)\s*\)\s*cool_cust",
            r"from (\n\1\nexcept\n\2\nexcept\n\3\n) cool_cust",
            sql,
            flags=re.IGNORECASE,
        )
    # Q35 template emits duplicate agg aliases (aggone1/aggtwo1/aggthree1) omitted in MV form
    if query_id == "35":
        sql = re.sub(r"\bagg(?:one|two|three)[123]\b", "", sql, flags=re.IGNORECASE)
    # Q30 schema compatibility: historical ODPS schema names column c_last_review_date
    if query_id == "30":
        sql = re.sub(r"\bc_last_review_date_sk\b", "c_last_review_date", sql, flags=re.IGNORECASE)
    return sql


def _template_file_and_index(query_id: str) -> tuple[str, int]:
    if query_id not in QUERY_IDS:
        raise ValueError(f"Unknown TPC-DS query ID: {query_id!r}")
    if query_id.endswith("b"):
        return f"query{int(query_id[:-1])}.tpl", 1
    return f"query{int(query_id)}.tpl", 0


def _ensure_mv_aliases(sql: str, query_id: str) -> str:
    """Add derived-table aliases and disambiguate duplicate outer MV column names."""
    if query_id not in ("02", "14", "23", "23b", "39", "39b", "49", "64"):
        return sql
    from sqlglot import exp, parse_one

    tree = parse_one(sql, read="hive")
    changed = False
    fallback_names = ("xx", "yy", "zz")
    idx = 0
    for sub in tree.find_all(exp.Subquery):
        if not sub.alias and isinstance(sub.parent, (exp.From, exp.Join)):
            sub.set("alias", exp.TableAlias(this=exp.to_identifier(fallback_names[idx])))
            idx += 1
            changed = True
    if query_id in ("39", "39b", "64"):
        raw_names = [c.output_name.lower() for c in tree.selects]
        dups = {n for n in raw_names if raw_names.count(n) > 1}
        new_selects = []
        for col in tree.selects:
            if (
                isinstance(col, exp.Column)
                and col.table
                and col.output_name.lower() in dups
            ):
                new_selects.append(exp.alias_(col, f"{col.table}_{col.name}"))
                changed = True
            else:
                new_selects.append(col)
        tree.set("expressions", new_selects)
    return tree.sql(dialect="hive", comments=False) if changed else sql


def instantiate_query(
    query_id: str,
    *,
    templates_dir: Path = DEFAULT_TEMPLATES_DIR,
    params: dict[str, dict[str, str]] | None = None,
) -> str:
    """Instantiate one official TPC-DS template into a normalized MV SELECT statement."""
    if params is None:
        params = load_params()
    filename, index = _template_file_and_index(query_id)
    statements = parse_template(Path(templates_dir) / filename)
    if index >= len(statements):
        raise ValueError(f"Template {filename} has {len(statements)} statement(s); cannot select index {index}")
    sql = _normalize_common(statements[index], query_id)
    values = params.get(query_id, {})

    def replace_var(match: re.Match[str]) -> str:
        var = match.group(1)
        if var not in values:
            raise KeyError(f"Missing parameter [{var}] for TPC-DS query {query_id}")
        return values[var]

    sql = _PLACEHOLDER_RE.sub(replace_var, sql)
    leftover = _PLACEHOLDER_RE.findall(sql)
    if leftover:
        raise ValueError(f"Unreplaced template placeholders in Q{query_id}: {leftover}")
    return _ensure_mv_aliases(sql.strip(), query_id)
