# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Pure, server-side source admission SQL; never generates business rows."""
from __future__ import annotations
import re
from ivmark.data import schema
from ivmark.data.model import CHANNELS


def ident(name):
    if type(name) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,127}", name):
        raise ValueError("Invalid source admission identifier")
    return "`" + name + "`"


def expected_counts(metadata):
    items = metadata["tables"]
    specs = schema.table_specs()
    result = {}
    for item in items:
        table, count = item["table"], item["count"]
        if table in result or table not in specs or type(count) is not int or count < 0:
            raise ValueError("Malformed source metadata count")
        result[table] = count
    if set(result) != set(schema.table_specs()):
        raise ValueError("Metadata must cover all 36 source tables")
    return result


def prospective_sql(target, stage, table, batch, *, framed):
    spec = schema.table_specs()[table]
    names = ",".join(ident(c["name"]) for c in spec["columns"])
    if batch == 0:
        return "SELECT " + names + " FROM " + ident(stage) + (" WHERE record_kind='R'" if framed else "")
    on = " AND ".join("t." + ident(k) + "=s." + ident(k) for k in spec["primary_key"])
    before = ",".join("t." + ident(c["name"]) for c in spec["columns"])
    return ("SELECT " + before + " FROM " + ident(target) + " t WHERE NOT EXISTS (SELECT 1 FROM "
            + ident(stage) + " s WHERE " + on + " AND s.record_kind IN ('U','D')) UNION ALL SELECT "
            + names + " FROM " + ident(stage) + " WHERE record_kind IN ('I','U')")


def _encoded(alias, column, encoding, dialect):
    value = alias + "." + ident(column)
    if encoding == "integer":
        return "CAST(" + value + " AS BIGINT)"
    if encoding == "date":
        diff = ("DATEDIFF(CAST(" + value + " AS DATE), DATE '1970-01-01', 'dd')" if dialect == "odps"
                else "DATEDIFF(CAST(" + value + " AS DATE), DATE '1970-01-01')")
        return diff + " + 2440588"
    if encoding == "clock":
        return ("CAST(SUBSTR(" + value + ",1,2) AS BIGINT)*3600 + CAST(SUBSTR(" + value
                + ",4,2) AS BIGINT)*60 + CAST(SUBSTR(" + value + ",7,2) AS BIGINT)")
    return value


def _timestamp(value, dialect):
    stamp = f"CAST({value} AS TIMESTAMP)"
    if dialect == "odps":
        # ODPS rejects both date-only strings and ISO timestamps with a T separator.
        return (f"(CASE WHEN LENGTH({value})=10 THEN CAST(CAST({value} AS DATE) AS TIMESTAMP) "
                f"WHEN SUBSTR({value},11,1)='T' THEN CAST(CONCAT(SUBSTR({value},1,10),' ',SUBSTR({value},12)) AS TIMESTAMP) "
                f"ELSE {stamp} END)")
    return stamp


def _seconds_at(value, seconds, dialect):
    stamp = _timestamp(value, dialect)
    if dialect == "odps":
        return "DATEADD(" + stamp + ", " + seconds + ", 'ss')"
    return "TIMESTAMPADD(SECOND, " + seconds + ", " + stamp + ")"


def _raw_end(value, dialect):
    return ("CASE WHEN LENGTH(" + value + ")=10 THEN " + _seconds_at(value, "86400", dialect)
            + " ELSE " + _timestamp(value, dialect) + " END")


def _head_time(alias, channel, dialect):
    return _seconds_at(alias + "." + channel.date_column,
                       "COALESCE(" + alias + "." + channel.time_column + ",0)", dialect)


def _return_time(alias, channel, dialect):
    clock = _encoded(alias, channel.return_prefix + "_return_time", "clock", dialect)
    return _seconds_at(alias + "." + channel.return_prefix + "_return_date", "COALESCE(" + clock + ",0)", dialect)


def admission_queries(relations, metadata, batch, *, dialect):
    """Frozen fullscale rules, adapted to prospective relations and public metadata.

    DATE DATEDIFF is explicit per platform; scalar CAST remains strict (no TRY_CAST).
    History audit applies only to B0; subsequent snapshots retain old and new rows.
    """
    if dialect not in ("odps", "systemy") or type(batch) is not int or not 0 <= batch <= 128:
        raise ValueError("Invalid source admission dialect/batch")
    specs, fks = schema.table_specs(), schema.explicit_foreign_keys()
    if set(relations) != set(specs):
        raise ValueError("Admission must cover all 36 tables")
    counts = expected_counts(metadata)
    checks = []
    def relation(table):
        return ident(relations[table])
    def add(name, statement):
        checks.append({"name": name, "sql": statement + ";", "expected": 0})
    for table, spec in specs.items():
        r = relation(table)
        keys = ",".join(ident(k) for k in spec["primary_key"])
        required = " OR ".join(ident(c["name"]) + " IS NULL" for c in spec["columns"] if not c["nullable"]) or "FALSE"
        add(table + "/required", f"SELECT COUNT(*) FROM {r} WHERE {required}")
        add(table + "/pk", f"SELECT COUNT(*) FROM (SELECT {keys} FROM {r} GROUP BY {keys} HAVING COUNT(*)>1) bad")
        add(table + "/receipt_count", f"SELECT ABS(COUNT(*) - {counts[table]}) FROM {r}")
        # New metadata count is the JAR's exact expected afterstate count, not a delta row count.
        if "audit" in spec.get("include", []):
            audit = "batch_id<>0 OR op_type<>'I'" if batch == 0 else f"batch_id<0 OR batch_id>{batch} OR op_type NOT IN ('I','U','D')"
            add(table + "/audit", f"SELECT COUNT(*) FROM {r} WHERE {audit} OR source_sequence<=0 "
                f"OR {_timestamp('gmt_modified', dialect)}<{_timestamp('gmt_create', dialect)}")
        dates = [c["name"] for c in spec["columns"] if c.get("generation_role") == "date"]
        dates += [n for n in ("effective_from_raw", "source_valid_to_raw", "gmt_create", "gmt_modified")
                  if n in {c["name"] for c in spec["columns"]} and n not in dates]
        if dates:
            invalid = " OR ".join(f"({ident(n)} IS NOT NULL AND {_timestamp(ident(n), dialect)} IS NULL)" for n in dates)
            add(table + "/date_conversion", f"SELECT COUNT(*) FROM {r} WHERE {invalid}")
        if spec.get("scd"):
            # The business key is declared by core schema, not a surrogate numeric identity.
            key = ",".join(ident(k) for k in spec["business_key"])
            add(table + "/history", f"SELECT COUNT(*) FROM (SELECT source_version,effective_from_raw,source_valid_to_raw,source_sequence, "
                f"ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY source_version) AS expected_version, "
                f"LAG(effective_from_raw) OVER (PARTITION BY {key} ORDER BY source_version) AS prior_start, "
                f"LAG(source_sequence) OVER (PARTITION BY {key} ORDER BY source_version) AS prior_sequence, "
                f"LAG(op_type) OVER (PARTITION BY {key} ORDER BY source_version) AS prior_op FROM {r}) v "
                f"WHERE source_version<>expected_version OR {_timestamp('effective_from_raw', dialect)}<={_timestamp('prior_start', dialect)} "
                "OR CAST(effective_from_raw AS DATE)<=CAST(prior_start AS DATE) OR source_sequence<=prior_sequence OR prior_op='D' "
                f"OR ({_raw_end('source_valid_to_raw', dialect)})<={_timestamp('effective_from_raw', dialect)}")
    for i, fk in enumerate(fks):
        source, target = fk["source_table"], fk["target_table"]
        comparisons = [f"({_encoded('s', a, fk['encoding'], dialect)})=t.{ident(b)}" for a, b in zip(fk["columns"], fk["target_columns"])]
        present = " AND ".join("s." + ident(c) + " IS NOT NULL" for c in fk["columns"])
        add(f"fk/{i}/{source}/{target}", f"SELECT COUNT(*) FROM {relation(source)} s LEFT JOIN {relation(target)} t ON "
            + " AND ".join(comparisons) + f" WHERE {present} AND t.{ident(fk['target_columns'][0])} IS NULL")
        if "source_version" in fk["target_columns"]:
            a, b = map(ident, fk["columns"])
            add(f"fk_pair/{i}", f"SELECT COUNT(*) FROM {relation(source)} WHERE ({a} IS NULL AND {b} IS NOT NULL) OR ({a} IS NOT NULL AND {b} IS NULL)")
    for table, fields in schema.temporal_reference_roles().items():
        for column, role in fields.items():
            if role == "IDENTITY_ONLY":
                continue
            fk = next(f for f in fks if f["source_table"] == table and f["columns"][0] == column)
            target, target_key = fk["target_table"], fk["target_columns"][0]
            version = "s." + fk["columns"][1] if len(fk["columns"]) == 2 else None
            source = relation(table) + " s"
            channel = next((c for c in CHANNELS.values() if table in (c.head, c.line, c.returns)), None)
            if channel:
                if table == channel.head:
                    at = _head_time("s", channel, dialect)
                elif table == channel.line:
                    source += f" JOIN {relation(channel.head)} h ON s.{channel.line_id}=h.{channel.head_id}"
                    at = _head_time("h", channel, dialect)
                else:
                    source += f" JOIN {relation(channel.head)} h ON CAST(s.{channel.return_id} AS BIGINT)=h.{channel.head_id}"
                    source += f" JOIN {relation(channel.line)} l ON CAST(s.{channel.return_id} AS BIGINT)=l.{channel.line_id} AND s.{channel.return_prefix}_line_number=l.{channel.line_prefix}_line_number"
                    at = _return_time("s", channel, dialect) if role == "EVENT" else _head_time("h", channel, dialect)
                    if role in ("SALE_LINE", "SALE_HEAD"):
                        original_table, alias = (channel.line, "l") if role == "SALE_LINE" else (channel.head, "h")
                        original_fk = next(f for f in fks if f["source_table"] == original_table and f["target_table"] == target)
                        equal = [f"s.{column} <=> {alias}.{original_fk['columns'][0]}"]
                        if version:
                            equal.append(f"{version} <=> {alias}.{original_fk['columns'][1]}")
                        else:
                            version = alias + "." + original_fk["columns"][1]
                        add(table + "/inherit/" + column, "SELECT COUNT(*) FROM " + source + " WHERE NOT (" + ") OR NOT (".join(equal) + ")")
            else:
                raw_at = "s." + ("invn_date" if table == "s_inventory" else "prom_start_date")
                at = _timestamp(raw_at, dialect) if dialect == "odps" else raw_at
            dimension = (f"SELECT {target_key},source_version,op_type,effective_from_raw,source_valid_to_raw, "
                         f"LEAD(effective_from_raw) OVER (PARTITION BY {target_key} ORDER BY effective_from_raw,source_version) AS next_start FROM {relation(target)}")
            source += f" LEFT JOIN ({dimension}) d ON s.{column}=d.{target_key} AND {version}=d.source_version"
            add(table + "/temporal/" + column, f"SELECT COUNT(*) FROM {source} WHERE s.{column} IS NOT NULL AND (d.source_version IS NULL OR d.op_type='D' OR {at} IS NULL "
                f"OR CAST({at} AS TIMESTAMP)<{_timestamp('d.effective_from_raw', dialect)} "
                f"OR CAST({at} AS TIMESTAMP)>=({_raw_end('d.source_valid_to_raw', dialect)}) "
                f"OR CAST({at} AS TIMESTAMP)>={_timestamp('d.next_start', dialect)})")
    for c in CHANNELS.values():
        heads, lines, returns = (relation(t) for t in (c.head, c.line, c.returns))
        add(c.head_prefix + "/empty_order", f"SELECT COUNT(*) FROM {heads} h LEFT JOIN (SELECT {c.line_id} FROM {lines} GROUP BY {c.line_id}) l ON h.{c.head_id}=l.{c.line_id} WHERE l.{c.line_id} IS NULL")
        add(c.head_prefix + "/return_quantity", f"SELECT COUNT(*) FROM {returns} r JOIN {lines} l ON CAST(r.{c.return_id} AS BIGINT)=l.{c.line_id} AND r.{c.return_prefix}_line_number=l.{c.line_prefix}_line_number "
            f"WHERE r.{c.return_prefix}_return_qty IS NOT NULL AND (r.{c.return_prefix}_return_qty<=0 OR l.{c.line_prefix}_quantity IS NULL OR r.{c.return_prefix}_return_qty>l.{c.line_prefix}_quantity)")
        add(c.head_prefix + "/return_before_sale", f"SELECT COUNT(*) FROM {returns} r JOIN {heads} h ON CAST(r.{c.return_id} AS BIGINT)=h.{c.head_id} WHERE "
            + _return_time("r", c, dialect) + "<" + _head_time("h", c, dialect))
        add(c.head_prefix + "/duplicate_return", f"SELECT COUNT(*) FROM (SELECT CAST({c.return_id} AS BIGINT),{c.return_prefix}_line_number FROM {returns} GROUP BY CAST({c.return_id} AS BIGINT),{c.return_prefix}_line_number HAVING COUNT(*)>1) bad")
    return checks
