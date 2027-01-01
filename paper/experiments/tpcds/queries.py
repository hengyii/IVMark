"""Compile TPC-DS query bodies across ODPS and SystemY dialects.

At e032cac the MV builder passed through the numbered bodies: presentation
ORDER BY and LIMIT were already absent, unlike in query_all.osql. Window
ORDER BY is part of the computation and is retained. Hive is used only to
parse ODPS SQL; serializing its AST can change CAST and other semantics.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
import re

from sqlglot import Dialect, exp, parse
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.tokens import TokenType

from . import template

QUERY_IDS = template.QUERY_IDS
BASE_TABLES = frozenset("""
    call_center catalog_page catalog_returns catalog_sales customer customer_address
    customer_demographics date_dim household_demographics income_band inventory item
    promotion reason ship_mode store store_returns store_sales time_dim warehouse
    web_page web_returns web_sales web_site
""".split())

_WEEK_RATIOS = tuple(f"{day}_sales_ratio" for day in "sun mon tue wed thu fri sat".split())
# Name only the unnamed outer expressions, in projection order, for MV schemas.
# Q35 repeats MIN, not MAX; keep both values and give each its own name.
_OUTPUT_ALIASES = {
    "02": _WEEK_RATIOS,
    "08": ("total_net_profit",),
    "13": ("avg_quantity", "avg_ext_sales_price", "avg_ext_wholesale_cost", "total_ext_wholesale_cost"),
    "14": ("total_sales", "total_number_sales"),
    "15": ("total_sales_price",),
    "23": ("total_sales",),
    "35": tuple(f"{stat}_{column}{suffix}"
                for column in ("cd_dep_count", "cd_dep_employed_count", "cd_dep_college_count")
                for stat, suffix in (("min", ""), ("avg", ""), ("min", "_2"))),
    "38": ("customer_count",),
    "41": ("i_product_name",),
    "42": ("total_ext_sales_price",),
    "45": ("total_sales_price",),
    "48": ("total_quantity",),
    "59": _WEEK_RATIOS,
    "61": ("promotion_percentage",),
    "62": ("warehouse_name",),
    "79": ("store_city",),
    "85": ("reason_desc", "avg_quantity", "avg_refunded_cash", "avg_fee"),
    "87": ("customer_count",),
    "96": ("sales_count",),
    "99": ("warehouse_name",),
}
_IDENTIFIER = r"[A-Za-z_][A-Za-z_0-9]*"
_PREFIX = re.compile(rf"(?:{_IDENTIFIER}\.){{0,2}}(?:{_IDENTIFIER})?")


@dataclass(frozen=True)
class QueryClauses:
    has_order_by: bool  # top-level, not a window's ordering
    has_limit: bool     # top-level
    has_window_order_by: bool


def query_clauses(query_id: str) -> QueryClauses:
    """Inspect the historical body, without adding or stripping clauses."""
    tree = _parse(_read(query_id))
    return QueryClauses(
        tree.args.get("order") is not None,
        tree.args.get("limit") is not None,
        any(window.args.get("order") is not None for window in tree.find_all(exp.Window)),
    )


def compile_query(query_id: str, table_names: Iterable[str] = BASE_TABLES,
                  prefix: str = "", dialect: str = "odps") -> str:
    """Compile one query by its two-digit ID (e.g. ``'03'`` or ``'39b'``)."""
    return _compile(query_id, _table_map(table_names, prefix, dialect))


def queries(table_names: Iterable[str] = BASE_TABLES, prefix: str = "",
            dialect: str = "odps") -> dict[str, str]:
    """Compile all 103 bodies. Pass table names or a schema mapping keyed by them.

    Names are logical, and all physical inputs used by the query must be
    declared. The prefix may include a namespace, e.g. ``project.schema.sf1_``.
    No session settings or DDL are emitted. For SystemY use ``systemy_query``.
    """
    name_map = _table_map(table_names, prefix, dialect)
    return {query_id: _compile(query_id, name_map) for query_id in QUERY_IDS}


def systemy_query(query_id: str, prefix: str) -> str:
    """Port one frozen MV body to Spark SQL without dropping relational operators."""
    from sqlglot import ErrorLevel, parse_one

    # Bind physical relations with CTE scope and name the MV outputs before
    # rendering. Parse as SystemY (Hive parsing would lower CAST to TRY_CAST).
    tree = parse_one(compile_query(query_id, prefix=prefix), read="systemy")
    for cast in tree.find_all(exp.Cast):
        literal = cast.this
        if (cast.to.this == exp.DataType.Type.DATE and isinstance(literal, exp.Literal)
                and literal.is_string and (parts := re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", literal.this))):
            literal.set("this", date(*map(int, parts.groups())).isoformat())
    if query_id == "41":
        # Spark decorrelates a scalar aggregate using the top-level equality.
        # Factor that equality out of the OR without changing either predicate.
        where = next(tree.find_all(exp.Subquery)).this.args["where"]
        either = where.this.unnest()
        correlation = parse_one("i_manufact = i1.i_manufact", read="systemy")
        if not isinstance(either, exp.Or):
            raise ValueError("Expected Q41's correlated disjunction")
        left, right = either.this.unnest(), either.expression.unnest()
        if not all(isinstance(arm, exp.And) and arm.this == correlation for arm in (left, right)):
            raise ValueError("Unexpected Q41 correlation")
        where.set("this", exp.and_(correlation, exp.or_(left.expression, right.expression)))
    return tree.sql(dialect="systemy", unsupported_level=ErrorLevel.RAISE, comments=False)


def _read(query_id: str) -> str:
    return template.instantiate_query(query_id)


def _parse(sql: str) -> exp.Select:
    statements = parse(sql, read="hive")
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise ValueError("Expected a single TPC-DS SELECT")
    return normalize_identifiers(statements[0], dialect="hive")


def _table_map(table_names: Iterable[str], prefix: str, dialect: str) -> dict[str, str]:
    if dialect != "odps":
        raise ValueError(f"Unsupported TPC-DS dialect: {dialect!r}")
    if not isinstance(prefix, str) or not _PREFIX.fullmatch(prefix):
        raise ValueError(f"Invalid TPC-DS table prefix: {prefix!r}")
    if isinstance(table_names, str):
        raise ValueError("Pass an iterable of table names or a schema mapping, not a string")
    name_map = {}
    for name in table_names:
        if not isinstance(name, str) or not re.fullmatch(_IDENTIFIER, name):
            raise ValueError(f"Invalid logical table name: {name!r}")
        name_map[name.lower()] = prefix + name.lower()
    return name_map


def _compile(query_id: str, name_map: dict[str, str]) -> str:
    sql = _read(query_id)
    return _rewrite(sql, name_map, _OUTPUT_ALIASES.get(query_id, ()))


def _rewrite(sql: str, name_map: dict[str, str], aliases: tuple[str, ...]) -> str:
    tree = _parse(sql)
    edits = []
    for scope in traverse_scope(tree):
        for _, source in scope.selected_sources.values():
            # A CTE or derived table resolves to a Scope, not a Table.
            if not isinstance(source, exp.Table) or source.db or source.catalog:
                continue
            name = source.name
            if name not in name_map:
                raise ValueError(f"Undeclared TPC-DS base table: {name}")
            target = name_map[name]
            if target == name:
                continue
            if "." not in target and target.lower() in scope.cte_sources:
                raise ValueError(f"Physical table {target!r} would resolve to a CTE; qualify the prefix")
            start, end = source.this.meta["start"], source.this.meta["end"] + 1
            if source.this.args.get("quoted"):
                target = ".".join(f"`{part}`" for part in target.split("."))
            if not source.alias:
                # Make the old implicit alias explicit. This also preserves
                # correlated references and qualified stars without editing columns.
                target += " AS " + sql[start:end]
            edits.append((start, end, target))

    unnamed = [i for i, col in enumerate(tree.selects) if not isinstance(col, (exp.Alias, exp.Column, exp.Star))]
    if len(unnamed) != len(aliases):
        raise ValueError("Unexpected unnamed TPC-DS output projections")
    if unnamed:
        ends = _projection_ends(sql)
        if len(ends) != len(tree.selects):
            raise ValueError("Could not locate outer TPC-DS projections")
        edits.extend((ends[i], ends[i], " AS " + alias) for i, alias in zip(unnamed, aliases))
    for start, end, text in sorted(edits, reverse=True):
        sql = sql[:start] + text + sql[end:]
    return sql


def _projection_ends(sql: str) -> list[int]:
    """Offsets after each outer projection, before any trailing comment."""
    depth = 0
    in_select = False
    ends = []
    previous_end = 0
    for token in Dialect.get_or_raise("hive").tokenize(sql):
        kind = token.token_type
        if depth == 0:
            if kind == TokenType.SELECT:
                in_select = True
            elif in_select and kind in (TokenType.COMMA, TokenType.FROM):
                ends.append(previous_end)
                if kind == TokenType.FROM:
                    break
        if kind == TokenType.L_PAREN:
            depth += 1
        elif kind == TokenType.R_PAREN:
            depth -= 1
        previous_end = token.end + 1
    return ends
