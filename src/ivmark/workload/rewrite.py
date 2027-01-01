# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Token-preserving logical relation mapping, with CTE scope resolution."""
from __future__ import annotations

import re

from sqlglot import exp, parse
from sqlglot.optimizer.scope import traverse_scope


def sql_tokens(sql):
    tokens = re.findall(r"'(?:''|\\.|[^'\\])*'|\"(?:\"\"|[^\"])*\"|`[^`]*`|--[^\n]*|/\*[\s\S]*?\*/|[A-Za-z_0-9]+|[^\s]", sql.strip().rstrip(";"))
    return [token for token in tokens if not token.startswith(("--", "/*"))]


def build_name_map(prefix, base_tables, derived_names, suffix=""):
    """Construct names only; the caller explicitly chooses any physical suffix."""
    if not isinstance(prefix, str) or not isinstance(suffix, str):
        raise ValueError("Name prefix and suffix must be strings")
    mapping = {name: prefix + name for name in base_tables if name}
    mapping.update({name: prefix + name + suffix for name in derived_names if name})
    return mapping


def _physical_scopes(sql):
    statements = parse(sql, read="hive")
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise ValueError("Relation rewriting requires precisely one SELECT")
    for scope in traverse_scope(statements[0]):
        yield scope, {alias: source for alias, (_, source) in scope.selected_sources.items()
                      if isinstance(source, exp.Table)}


def referenced_names(sql, candidates):
    candidates = set(candidates)
    return {table.name for _, sources in _physical_scopes(sql) for table in sources.values()
            if not table.db and not table.catalog and table.name in candidates}


def rewrite(sql, name_map):
    """Replace physical relation tokens, never strings, comments, aliases or CTEs.

    Already-qualified tables are not logical inputs. Replacement targets are
    identifiers (optionally dot-qualified), not arbitrary SQL fragments.
    """
    if not name_map:
        return sql
    for source, target in name_map.items():
        if (not isinstance(source, str) or not isinstance(target, str)
                or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", source)
                or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*){0,2}", target)):
            raise ValueError("Relation mapping must contain safe identifiers")
    replacements = {}

    def replace_identifier(identifier, target):
        start, end = identifier.meta.get("start"), identifier.meta.get("end")
        if start is None or end is None:
            raise ValueError("SQL parser did not preserve identifier positions")
        if identifier.args.get("quoted"):
            quote = sql[start]
            target = ".".join(quote + part + quote for part in target.split("."))
        replacements[start] = (end + 1, target)

    for scope, sources in _physical_scopes(sql):
        for alias, table in sources.items():
            if table.db or table.catalog or table.name not in name_map:
                continue
            target = name_map[table.name]
            replace_identifier(table.this, target)
            if not table.alias:
                for column in scope.columns:
                    if column.table == alias:
                        replace_identifier(column.args["table"], target)
    for start, (end, target) in sorted(replacements.items(), reverse=True):
        sql = sql[:start] + target + sql[end:]
    return sql


def strip_comments(sql):
    """Remove whole-line documentation comments without touching string bodies."""
    protected = re.compile(r"'(?:''|\\.|[^'\\])*'|\"(?:\"\"|[^\"])*\"|`[^`]*`|/\*[\s\S]*?\*/|--[^\n]*")
    return protected.sub(lambda match: "" if match[0].startswith("--")
                         and not sql[sql.rfind("\n", 0, match.start()) + 1:match.start()].strip()
                         else match[0], sql).strip()
