# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

import pytest
import duckdb
from paper.experiments import odps as direct
from ivmark.data import schema
cli = direct


def fixture_row(kind="U", batch=2):
    # Original independently hand-built fixture, not a generation oracle.
    row = {c["name"]: None if c["nullable"] else 1 if c["type"] == "BIGINT" else "fixture"
           for c in schema.table_specs()["s_warehouse"]["columns"]}
    row.update(batch_id=batch, op_type=kind, source_sequence=33,
               wrhs_warehouse_desc="仓库\tline\n", city="", gmt_offset="1.20")
    return schema.validate_row("s_warehouse", row)


def insert_rows(con, table, rows):
    if rows:
        fields = list(rows[0])
        con.executemany('INSERT INTO "' + table + '" (' + ','.join('"' + k + '"' for k in fields)
                        + ') VALUES (' + ','.join('?' for _ in fields) + ')',
                        [[row[k] for k in fields] for row in rows])

@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
@pytest.mark.parametrize("damage", ["missing", "duplicate", "unexpected", "balanced_mismatch", "data_count", "control_image", "kind"])
def test_per_shard_sql_rejects_bad_records_even_when_global_counts_can_match(action, damage):
    import duckdb

    table = "s_warehouse"
    fields = schema.table_specs()[table]["columns"]
    definitions = ",".join('"' + c["name"] + '" ' + c["type"] for c in fields)
    kind = "U" if action == "delta" else "R"
    business = fixture_row("U" if action == "delta" else "I", 0 if action == "history" else 2)
    empty = dict.fromkeys(c["name"] for c in fields)
    records = [{"record_kind": kind, "shard_id": shard, "record_count": None, **business}
               for shard in (0, 1)]
    records += [{"record_kind": "C", "shard_id": shard, "record_count": 1, **empty} for shard in (0, 1)]
    if damage == "missing":
        records.pop()
    elif damage == "duplicate":
        records[-1]["shard_id"] = 0
    elif damage == "unexpected":
        records[-1]["shard_id"] = 2
    elif damage == "balanced_mismatch":
        records[-2]["record_count"], records[-1]["record_count"] = 0, 2
    elif damage == "data_count":
        records[0]["record_count"] = 0
    elif damage == "control_image":
        records[-1][fields[0]["name"]] = business[fields[0]["name"]]
    else:
        records[0]["record_kind"] = "R" if action == "delta" else "D"
    con = duckdb.connect(":memory:", config={"temp_directory": ""})
    con.execute("SET enable_external_access=false")
    try:
        con.execute("CREATE TABLE framed (record_kind STRING,shard_id BIGINT,record_count BIGINT," + definitions + ")")
        insert_rows(con, "framed", records)
        statement = direct.validate_stage_sql("framed", table, action=action, shards=2, shard=0).replace("`", '"')
        summary = list(con.execute(statement).fetchone())
        assert summary[3] > 0
        with pytest.raises(ValueError):
            cli.validate_completion_summary([summary], 2)
    finally:
        con.close()


@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
def test_empty_multi_shard_stage_still_requires_each_zero_completion(action):
    import duckdb
    table = "s_warehouse"
    fields = schema.table_specs()[table]["columns"]
    definitions = ",".join('"' + c["name"] + '" ' + c["type"] for c in fields)
    con = duckdb.connect(":memory:", config={"temp_directory": ""})
    con.execute("SET enable_external_access=false")
    try:
        con.execute("CREATE TABLE framed (record_kind STRING,shard_id BIGINT,record_count BIGINT," + definitions + ")")
        nulls = ",NULL" * len(fields)
        for shard in (0, 1):
            con.execute("INSERT INTO framed SELECT 'C'," + str(shard) + ",0" + nulls)
        statement = direct.validate_stage_sql("framed", table, action=action, shards=2, shard=0).replace("`", '"')
        summary = list(con.execute(statement).fetchone())
        assert summary == [0, 2, 0, 0] and cli.validate_completion_summary([summary], 2) == 0
        con.execute("DELETE FROM framed WHERE shard_id=1")
        with pytest.raises(ValueError):
            cli.validate_completion_summary([list(con.execute(statement).fetchone())], 2)
    finally:
        con.close()


import json
from decimal import Decimal

import sqlglot
from sqlglot import exp

from ivmark.data import codec
from ivmark.data.config import DataConfig
from ivmark.data.model import canonical


def transport_request(action="delta", *, shards=1, shard=0, table="s_inventory"):
    config = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1,
                                   "seed": 43, "cdc": {"groups": ["inventory"]}})
    return codec.request(config, action, 0 if action in ("history", "metadata") else 2,
                         table=None if action == "metadata" else table,
                         shards=shards, shard=shard,
                         framing="none" if action == "metadata" else "records")


@pytest.fixture
def transport_db():
    con = duckdb.connect(":memory:", config={"temp_directory": ""})
    con.execute("SET enable_external_access=false")
    try:
        yield con
    finally:
        con.close()


def transport_duck_sql(statement):
    """Only translate documented dialect differences, never emulate decoding."""
    ast = statement.copy() if isinstance(statement, exp.Expression) else sqlglot.parse_one(statement, read="hive")
    for split in ast.find_all(exp.RegexpSplit):
        # ODPS false retains trailing empty fields; DuckDB does so by default.
        assert split.args.get("limit") == exp.false()
        split.set("limit", None)
    for length in list(ast.find_all(exp.Length)):
        if isinstance(length.this, exp.Cast) and length.this.args["to"].is_type(exp.DataType.Type.BINARY):
            # ODPS STRING-to-BINARY is UTF-8 bytes, not DuckDB's blob-escape cast.
            encoded = exp.Anonymous(this="encode", expressions=[length.this.this])
            length.replace(exp.Anonymous(this="octet_length", expressions=[encoded]))
    for update in ast.find_all(exp.Update):
        # DuckDB rejects qualified assignment LHS; preserve RHS and predicates.
        for assignment in update.expressions:
            assert isinstance(assignment, exp.EQ) and isinstance(assignment.this, exp.Column)
            assert assignment.this.table == "t"
            assignment.this.set("table", None)
    return ast.sql(dialect="duckdb, version=" + duckdb.__version__)


@pytest.mark.parametrize("cell,expected", [(r"plain\ptext", "plain|text"),
                                           (r"plain\\text", "plain\\text")])
def test_transport_parsed_ast_preserves_array_join_and_input(transport_db, cell, expected):
    decoded, valid = direct._cell_sql("cell", "STRING")
    ast = sqlglot.parse_one("SELECT " + decoded + ", " + valid + " FROM cells", read="hive")
    original = ast.copy()
    transport_db.execute("CREATE TABLE cells(cell VARCHAR)")
    transport_db.execute("INSERT INTO cells VALUES (?)", [cell])
    assert transport_db.execute(transport_duck_sql(ast)).fetchone() == (expected, True)
    assert ast == original


def transport_create(con, name, table, *, stage=False, reverse=False):
    fields = schema.table_specs()[table]["columns"]
    if reverse:
        fields = list(reversed(fields))
    definitions = [f'"{c["name"]}" {c["type"]}' for c in fields]
    if stage:
        definitions = ["record_kind STRING", "shard_id BIGINT", "record_count BIGINT"] + definitions
    con.execute('CREATE TABLE "' + name + '" (' + ",".join(definitions) + ")")


def transport_row(table="s_inventory", *, kind="I", batch=0):
    if table == "s_warehouse":
        return fixture_row(kind, batch)
    fields = schema.table_specs()[table]["columns"]
    row = {c["name"]: None if c["nullable"] else 1 if c["type"] == "BIGINT"
           else "0.00" if c["type"].startswith("DECIMAL") else "fixture" for c in fields}
    row.update(gmt_create="2003-04-01T00:00:00", gmt_modified="2003-04-01T01:00:00",
               batch_id=batch, source_sequence=33, op_type=kind,
               source_null_mask='{"version":"named-native-v3","table":"INVENTORY","bits":"0","first_column_number":198,"null_columns":[]}')
    if table == "s_inventory":
        row.update(invn_warehouse_id="warehouse", invn_item_id="item", source_item_version=1,
                   invn_date="2003-04-01", invn_qty_on_hand=159)
    return schema.validate_row(table, row)


def transport_frame(row, kind, *, shard=0, count=None):
    return {"record_kind": kind, "shard_id": shard, "record_count": count, **row}


def transport_control(table, *, shard=0, count=0):
    return transport_frame(dict.fromkeys(c["name"] for c in schema.table_specs()[table]["columns"]),
                           "C", shard=shard, count=count)


def transport_assert_bag(con, left, right):
    # EXCEPT ALL in both directions checks every typed column AND multiplicity.
    result = con.execute('SELECT COUNT(*) FROM ((SELECT * FROM "' + left
                         + '" EXCEPT ALL SELECT * FROM "' + right
                         + '") UNION ALL (SELECT * FROM "' + right
                         + '" EXCEPT ALL SELECT * FROM "' + left + '"))').fetchone()
    assert result == (0,)


@pytest.mark.parametrize("action", ["history", "snapshot", "delta", "metadata"])
@pytest.mark.parametrize("stream", [False, True])
def test_transform_command_is_exact(action, stream):
    expected = ("java -cp input_code.jar com.aliyun.odps.ivmark.engine.DataGenerator "
                + action + " --input -" + (" --stream" if stream else ""))
    assert direct._transform_command("input_code.jar", action, stream=stream) == expected


@pytest.mark.parametrize("action", ["history", "snapshot", "delta", "metadata"])
def test_transform_exact_packet_command_and_single_string_soh_serde_parse(action):
    packet = transport_request(action)
    frozen = canonical(packet)
    text = direct.transform_sql("new_stage", "input_code.jar", packet)
    ast = sqlglot.parse_one(text, read="hive")
    transforms = list(ast.find_all(exp.QueryTransform))
    assert len(transforms) == 1
    transform = transforms[0]
    assert transform.args["command_script"].this == direct._transform_command("input_code.jar", action)
    serde = transform.args["row_format_after"]
    assert serde.args["fields"].this == "\t" and serde.args["escaped"].this == "\x01"
    declarations = transform.args["schema"].expressions
    assert len(declarations) == 1
    assert declarations[0].name == ("document" if action == "metadata" else "wire_line")
    assert declarations[0].args["kind"].is_type(exp.DataType.Type.TEXT)
    payloads = [alias.this.this for alias in ast.find_all(exp.Alias)
                if alias.alias == "payload" and isinstance(alias.this, exp.Literal)]
    assert payloads == [frozen] and json.loads(payloads[0]) == packet
    assert "ESCAPED BY '\\001'" in text and "FIELDS TERMINATED BY '\\t'" in text
    assert not any(token in text for token in ("--ods", "horizon", "GET_JSON_OBJECT", "UNHEX", "MAX(",
                                              "eligible_orders", "operation_logs", "FROM `"))
    assert " AS payload) invocation" in text
    assert canonical(packet) == frozen
    if action == "metadata":
        assert not isinstance(ast, exp.Insert)
        assert direct.columns(packet) == [{"name": "document", "type": "STRING", "nullable": False}]
    else:
        assert isinstance(ast, exp.Insert)
        assert text.startswith("INSERT OVERWRITE TABLE `new_stage`\n")
        assert direct.transform_shards_sql("new_stage", "input_code.jar", packet) == text
        expected = [{"name": "record_kind", "type": "STRING", "nullable": True},
                    {"name": "shard_id", "type": "BIGINT", "nullable": True},
                    {"name": "record_count", "type": "BIGINT", "nullable": True}]
        expected += [{**column, "nullable": True} for column in schema.table_specs()[packet["table"]]["columns"]]
        assert direct.columns(packet) == expected
        assert "SPLIT(wire_line, '[|]', false)" in text
        assert "ARRAY_JOIN(TRANSFORM(SPLIT(" in text and "= '\\\\N' THEN NULL" in text
        for index, column in enumerate(expected):
            assert "cells[" + str(index) + "]" in text
            assert "AS `" + column["name"] + "`" in text


@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
@pytest.mark.parametrize("shards", [1, 2, 3, 128])
def test_sharded_transform_has_exact_frozen_request_set(action, shards):
    packet = transport_request(action, shards=shards)
    frozen = canonical(packet)
    text = direct.transform_shards_sql("new_stage", "input_code.jar", packet)
    ast = sqlglot.parse_one(text, read="hive")
    assert text.startswith("INSERT OVERWRITE TABLE `new_stage`\n") and text.endswith(";")
    assert text.count("INSERT OVERWRITE TABLE") == text.count("SELECT TRANSFORM(payload)") == text.count(";") == 1
    assert text.count("\nUNION ALL\n") == shards - 1
    payload_selects = [select for select in ast.find_all(exp.Select)
                       if any(isinstance(item, exp.Alias) and item.alias == "payload"
                              and isinstance(item.this, exp.Literal) for item in select.expressions)]
    payloads = []
    for select in payload_selects:
        aliases = {item.alias: item.this for item in select.expressions if isinstance(item, exp.Alias)}
        payload = aliases["payload"].this
        decoded = json.loads(payload)
        assert payload == canonical(decoded)
        if shards > 1:
            key = aliases["shard_id"]
            assert isinstance(key, exp.Cast) and key.args["to"].is_type(exp.DataType.Type.BIGINT)
            assert int(key.this.this) == decoded["shard"]
        payloads.append(decoded)
    assert sorted(payloads, key=lambda value: value["shard"]) == [dict(packet, shard=shard) for shard in range(shards)]
    command = list(ast.find_all(exp.QueryTransform))[0].args["command_script"].this
    assert command == direct._transform_command("input_code.jar", action, stream=shards > 1)
    assert text.count("DISTRIBUTE BY shard_id") == (1 if shards > 1 else 0)
    assert text.count("ESCAPED BY '\\001'") == 1
    assert "SPLIT(wire_line, '[|]', false)" in text
    for index, field in enumerate(direct.columns(packet)):
        assert "cells[" + str(index) + "]" in text and "AS `" + field["name"] + "`" in text
    assert not any(token in text for token in ("GET_JSON_OBJECT", "UNHEX", "FROM `", "MAX("))
    assert canonical(packet) == frozen
    if shards == 1:
        assert text == direct.transform_sql("new_stage", "input_code.jar", packet)


@pytest.mark.parametrize("action,shards,shard", [("metadata", 1, 0), ("history", 3, 1),
                                                 ("delta", 3, 2), ("snapshot", 3, 1)])
def test_single_transform_accepts_nonzero_identity_but_shard_set_requires_zero(action, shards, shard):
    packet = transport_request(action, shards=shards, shard=shard)
    text = direct.transform_sql("new_stage", "generator.jar", packet)
    ast = sqlglot.parse_one(text, read="hive")
    payloads = [json.loads(alias.this.this) for alias in ast.find_all(exp.Alias)
                if alias.alias == "payload" and isinstance(alias.this, exp.Literal)]
    assert payloads == [packet]
    assert "--stream" not in text
    with pytest.raises(ValueError, match="starting at shard zero"):
        direct.transform_shards_sql("new_stage", "generator.jar", packet)


@pytest.mark.parametrize("generate", [direct.transform_sql, direct.transform_shards_sql])
@pytest.mark.parametrize("shards,shard", [(0, 0), (129, 0), (True, 0), (2, -1), (2, 2), (2, False)])
def test_transform_entrypoints_reject_invalid_shard_packet(generate, shards, shard):
    packet = transport_request()
    packet.update(shards=shards, shard=shard)
    with pytest.raises(ValueError):
        generate("new_stage", "generator.jar", packet)


@pytest.mark.parametrize("generate", [direct.transform_sql, direct.transform_shards_sql])
@pytest.mark.parametrize("damage", ["state", "version", "host_jar", "horizon", "framing", "missing_mechanism"])
def test_transform_entrypoints_reject_foreign_or_host_bound_packet(generate, damage):
    packet = transport_request()
    if damage == "state":
        packet["state"] = {}
    elif damage == "version":
        packet["version"] = "other"
    elif damage == "host_jar":
        packet["config"]["generate"]["jar"] = "host.jar"
    elif damage == "horizon":
        packet["horizon"] = 3
    elif damage == "framing":
        packet["framing"] = "auto"
    else:
        packet["mechanisms"].pop("brand_count")
    with pytest.raises(ValueError):
        generate("new_stage", "generator.jar", packet)


@pytest.mark.parametrize("generate", [direct.transform_sql, direct.transform_shards_sql])
@pytest.mark.parametrize("resource,target", [("generator.jar;drop", "new_stage"), ("x.jar", "stage;drop"),
                                             ("../generator.jar", "new_stage"), ("x;drop.jar", "new_stage"),
                                             ("generator.zip", "new_stage"), (None, "new_stage"),
                                             ("generator.jar", "../stage"), ("generator.jar", "s" * 129)])
def test_transform_entrypoints_validate_resource_and_target(generate, resource, target):
    with pytest.raises(ValueError):
        generate(target, resource, transport_request())


@pytest.mark.parametrize("generate", [direct.transform_sql, direct.transform_shards_sql])
def test_transform_byte_bound_accepts_exact_size_and_rejects_one_less(generate, monkeypatch):
    packet = transport_request(shards=2)
    text = generate("new_stage", "generator.jar", packet)
    size = len(text.encode("utf-8"))
    assert size > len(text)  # The generated BOM guard itself contains Unicode.
    monkeypatch.setattr(direct, "MAX_SQL_BYTES", size)
    assert generate("new_stage", "generator.jar", packet) == text
    monkeypatch.setattr(direct, "MAX_SQL_BYTES", size - 1)
    with pytest.raises(ValueError, match="SQL_SIZE_BLOCKED"):
        generate("new_stage", "generator.jar", packet)


def test_sharded_transform_enforces_combined_sql_byte_bound(monkeypatch):
    packet = transport_request(shards=2)
    single = direct.transform_sql("new_stage", "generator.jar", packet)
    monkeypatch.setattr(direct, "MAX_SQL_BYTES", len(single.encode("utf-8")))
    assert direct.transform_sql("new_stage", "generator.jar", packet) == single
    with pytest.raises(ValueError, match="SQL_SIZE_BLOCKED"):
        direct.transform_shards_sql("new_stage", "generator.jar", packet)


@pytest.mark.parametrize("text,encoded", [
    (None, r"\N"), ("", ""), ("null", "null"), ("-", "-"), ("NULL", "NULL"),
    (r"\N", r"\\N"), (r"\n", r"\\n"), (r"\\n", r"\\\\n"), (r"\p", r"\\p"),
    ("|\\\n\r\t", r"\p\\\n\r\t"), ("尾\\\\", "尾\\\\\\\\"), ("中\U00020000", "中\U00020000"),
    ("a\u2028b", "a\u2028b"), ("a\u2028b\u2029c", "a\u2028b\u2029c"),
    (" 'quote\" , ", " 'quote\" , "), ("A|B\\n\n", r"A\pB\\n\n"),
    ("|", r"\p"), ("\t\r\n", r"\t\r\n"), ("\\", r"\\"),
])
def test_cell_sql_one_pass_string_inverse_matches_independent_golden(transport_db, text, encoded):
    assert codec._encode_field(text) == encoded
    decoded, valid = direct._cell_sql("cell", "STRING")
    transport_db.execute("CREATE TABLE cells(cell VARCHAR)")
    transport_db.execute("INSERT INTO cells VALUES (?)", [encoded])
    assert transport_db.execute(transport_duck_sql("SELECT " + decoded + ", " + valid + " FROM cells")).fetchone() == (text, True)


@pytest.mark.parametrize("kind,cell,accepted", [
    ("STRING", r"\q", False), ("STRING", "\\", False), ("STRING", "raw\t", False),
    ("BIGINT", "0", True), ("BIGINT", "-9223372036854775808", True),
    ("BIGINT", "9223372036854775807", True), ("BIGINT", "9223372036854775808", False),
    ("BIGINT", "-9223372036854775809", False), ("BIGINT", "01", False), ("BIGINT", "-0", False),
    ("BIGINT", "１２", False), ("BIGINT", "", False), ("BIGINT", r"\N", True),
    ("DECIMAL(7,2)", "1.20", True), ("DECIMAL(7,2)", "1.2", False),
    ("DECIMAL(7,2)", "99999.99", True), ("DECIMAL(7,2)", "100000.00", False),
    ("DECIMAL(7,2)", "-0.00", False), ("DECIMAL(7,2)", "-0.01", True),
    ("DECIMAL(7,2)", "", False), ("DECIMAL(7,2)", "NaN", False),
    ("BIGINT", "+1", False), ("BIGINT", "1.0", False), ("BIGINT", "1e0", False),
    ("BIGINT", " 1", False), ("BIGINT", "1\n", False), ("BIGINT", "9" * 100, False),
    ("BIGINT", "-1", True), ("DECIMAL(7,2)", "-99999.99", True),
    ("DECIMAL(7,2)", "-100000.00", False), ("DECIMAL(7,2)", "01.20", False),
    ("DECIMAL(7,2)", "+1.20", False), ("DECIMAL(7,2)", "1.200", False),
    ("DECIMAL(7,2)", "1e1", False), ("DECIMAL(7,2)", "Inf", False),
    ("DECIMAL(7,2)", "１.20", False), ("DECIMAL(7,2)", r"\N", True),
    ("DECIMAL(2,2)", "0.99", True), ("DECIMAL(2,2)", "1.00", False),
    ("DECIMAL(3,0)", "999", True), ("DECIMAL(3,0)", "-0", False),
    ("DECIMAL(3,0)", "1000", False), ("DECIMAL(3,0)", "1.0", False),
])
def test_cell_sql_nullable_scalars_validate_before_cast(transport_db, kind, cell, accepted):
    decoded, valid = direct._cell_sql("cell", kind)
    transport_db.execute("CREATE TABLE cells(cell VARCHAR)")
    transport_db.execute("INSERT INTO cells VALUES (?)", [cell])
    result = transport_db.execute(transport_duck_sql("SELECT " + decoded + ", " + valid + " FROM cells")).fetchone()
    assert result[1] is accepted
    expected = None if not accepted or cell == r"\N" else int(cell) if kind == "BIGINT" else Decimal(cell)
    assert result[0] == expected


@pytest.mark.parametrize("cell", [r"\a", r"x\N", r"\u1234", r"\x00", r"\|", "raw\n", "raw\r",
                                    "\x00", "\x01", "\x08", "\x0b", "\x0c", "\x1f", "\x7f", "\x85", "\x9f"])
def test_cell_sql_rejects_each_independent_escape_and_control_negative(transport_db, cell):
    decoded, valid = direct._cell_sql("cell", "STRING")
    transport_db.execute("CREATE TABLE cells(cell VARCHAR)")
    transport_db.execute("INSERT INTO cells VALUES (?)", [cell])
    assert transport_db.execute(transport_duck_sql("SELECT " + decoded + ", " + valid + " FROM cells")).fetchone() == (None, False)


def transport_decoding_select(packet):
    selected = direct._transform_select(direct._transform_command("generator.jar", packet["action"]),
                                        packet, direct.columns(packet))
    # Replace only the external Java relation, leaving generated decoding intact.
    start = selected.index("SELECT TRANSFORM(payload)")
    end = selected.index(") raw_lines", start)
    return selected[:start] + "SELECT wire_line FROM input_lines" + selected[end:]


@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
@pytest.mark.parametrize("damage", [None, "integer", "integer_upper", "integer_lower", "decimal", "escape",
                                     "tail", "extra", "bom", "empty_integer", "raw_tab", "raw_lf", "raw_cr", "null_wire"])
def test_full_transform_decode_retains_bad_row_evidence_and_complete_valid_images(transport_db, action, damage):
    table = "s_warehouse"
    packet = transport_request(action, table=table)
    business = transport_row(table, kind="U" if action == "delta" else "I", batch=packet["batch_id"])
    business.update(wrhs_warehouse_desc=r"literal\n|" + "中\n\t", wrhs_warehouse_sq_ft=123,
                    gmt_offset="-1.20", city="")
    kind = "U" if action == "delta" else "R"
    line = codec.encode_row(table, business, action=action, kind=kind, framing="records")[:-1]
    if damage in ("integer", "integer_upper", "integer_lower", "empty_integer"):
        replacement = {"integer": "garbage", "integer_upper": "9223372036854775808",
                       "integer_lower": "-9223372036854775809", "empty_integer": ""}[damage]
        line = line.replace("|123|", "|" + replacement + "|", 1)
    elif damage == "decimal":
        line = line.replace("|-1.20|", "|-1.2|", 1)
    elif damage == "escape":
        line = line.replace("literal", r"\q", 1)
    elif damage == "tail":
        line = line[:-1]
    elif damage == "extra":
        line += "|"
    elif damage == "bom":
        line = "\ufeff" + line
    elif damage in ("raw_tab", "raw_lf", "raw_cr"):
        line = line.replace("literal", {"raw_tab": "\t", "raw_lf": "\n", "raw_cr": "\r"}[damage], 1)
    elif damage == "null_wire":
        line = None
    control = codec.encode_row(table, 1, action=action, kind="C", framing="records")[:-1]
    transport_db.execute("CREATE TABLE input_lines(wire_line VARCHAR)")
    transport_db.executemany("INSERT INTO input_lines VALUES (?)", [[line], [control]])
    results = transport_db.execute(transport_duck_sql(transport_decoding_select(packet))).fetchall()
    assert len(results) == 2  # An invalid row must not silently disappear.
    fields = direct.columns(packet)
    data = next(result for result in results if result[0] != "C")
    completion = next(result for result in results if result[0] == "C")
    assert completion == ("C", 0, 1, *([None] * (len(fields) - 3)))
    transport_create(transport_db, "decoded_stage", table, stage=True)
    insert_rows(transport_db, "decoded_stage", [dict(zip([c["name"] for c in fields], result)) for result in results])
    summary = list(transport_db.execute(transport_duck_sql(direct.validate_stage_sql("decoded_stage", table, action=action))).fetchone())
    if damage is not None:
        assert data[0] is None and summary[3] > 0
        with pytest.raises(ValueError):
            direct.validate_completion_summary([summary], 1)
    else:
        assert data[:3] == (kind, 0, None)
        decoded = dict(zip([c["name"] for c in fields[3:]], data[3:]))
        decoded["gmt_offset"] = str(decoded["gmt_offset"])
        assert decoded == business
        assert summary == [1, 1, 1, 0]
        assert direct.validate_completion_summary([summary], 1) == 1


def test_full_transform_line_bound_measures_utf8_bytes_including_lf(transport_db, monkeypatch):
    table = "s_warehouse"
    packet = transport_request("history", table=table)
    row = transport_row(table)
    row["wrhs_warehouse_desc"] = "中\U00020000"
    line = codec.encode_row(table, row, framing="records")[:-1]
    transport_db.execute("CREATE TABLE input_lines(wire_line VARCHAR)")
    transport_db.execute("INSERT INTO input_lines VALUES (?)", [line])
    size = len(line.encode("utf-8")) + 1
    assert size > len(line) + 1
    monkeypatch.setattr(direct, "MAX_LINE_BYTES", size)
    result = transport_db.execute(transport_duck_sql(transport_decoding_select(packet))).fetchone()
    assert result[0] == "R"
    monkeypatch.setattr(direct, "MAX_LINE_BYTES", size - 1)
    result = transport_db.execute(transport_duck_sql(transport_decoding_select(packet))).fetchone()
    assert result[0] is None


@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
@pytest.mark.parametrize("shards,shard,actual", [(1, 1, 0), (1, 1, 1), (2, 1, 1), (1, 127, 1)])
def test_stage_nonzero_single_and_consecutive_shard_identities(transport_db, action, shards, shard, actual):
    table = "s_warehouse"
    transport_create(transport_db, "framed", table, stage=True)
    row = transport_row(table, kind="I", batch=0 if action == "history" else 2)
    records = [transport_frame(row, "I" if action == "delta" else "R", shard=shard)] if actual else []
    records += [transport_control(table, shard=identity, count=actual if identity == shard else 0)
                for identity in range(shard, shard + shards)]
    insert_rows(transport_db, "framed", records)
    statement = transport_duck_sql(direct.validate_stage_sql("framed", table, action=action, shards=shards, shard=shard))
    summary = list(transport_db.execute(statement).fetchone())
    assert summary == [actual, shards, actual, 0]
    assert direct.validate_completion_summary([summary], shards) == actual
    expected = (actual,) + (0,) * (shards - 1)
    bound = direct.validate_stage_sql('framed', table, action=action, shards=shards, shard=shard,
                                      expected_counts=expected)
    assert list(transport_db.execute(transport_duck_sql(bound)).fetchone()) == summary
    corrupt = direct.validate_stage_sql('framed', table, action=action, shards=shards, shard=shard,
                                        expected_counts=(actual + 1,) + expected[1:])
    with pytest.raises(ValueError):
        direct.validate_completion_summary([list(transport_db.execute(transport_duck_sql(corrupt)).fetchone())], shards)
    wrong = direct.validate_stage_sql("framed", table, action=action, shards=shards, shard=0)
    with pytest.raises(ValueError):
        direct.validate_completion_summary([list(transport_db.execute(transport_duck_sql(wrong)).fetchone())], shards)


@pytest.mark.parametrize('failure, error, message', [
    (None, None, None),
    ('lost_open', TimeoutError, 'lost upload acknowledgement'),
    ('bad_shard', ValueError, 'bad final checksum'),
    ('lost_block', TimeoutError, 'lost block acknowledgement'),
    ('auth_recovers', None, None),
    ('auth_block_present', direct.JournalError, 'rejected Tunnel block is absent'),
    ('gateway_recovers', None, None),
    ('gateway_plain_502', None, None),
    ('gateway_block_present', direct.JournalError, 'rejected Tunnel block is absent'),
    ('stopped', direct.JournalError, 'STOPPED'),
    ('lost_owner', direct.JournalError, 'lost lease'),
    ('lost_commit', TimeoutError, 'lost commit acknowledgement'),
    ('wrong_id', direct.JournalError, 'no confirmed commit'),
    ('not_closed', direct.JournalError, 'no confirmed commit'),
])
def test_frozen_arrow_stage_preserves_receipts_and_never_retries(tmp_path, monkeypatch, failure, error, message):
    from contextlib import contextmanager
    from threading import Barrier, Event, Lock, get_ident
    from types import SimpleNamespace
    from odps import options, tunnel
    from odps.errors import BadGatewayError, InternalServerError, ODPSError, Unauthorized, parse_response
    from odps.models import TableSchema
    from requests import Response
    from paper.experiments.common import Stop

    recovers = failure in ('auth_recovers', 'gateway_recovers', 'gateway_plain_502')

    def plain_gateway():
        response = Response()
        response.status_code = 502
        response._content = b'50x Error'
        error = parse_response(response, tag='TUNNEL')
        assert type(error) is ODPSError
        return error
    failed = failure is not None and not recovers
    inspected, rejected, waits = [], set(), []
    pytest.importorskip('pandas')
    pytest.importorskip('pyarrow')
    table = 's_warehouse'
    shards = 2 if failure else 10
    # Force three blocks for shard zero on success, including a control-only block.
    row_count = 1 if failure else 4096
    if not failure:
        monkeypatch.setattr(direct, '_FROZEN_UPLOAD_BLOCK_BYTES', 1)
    packet = transport_request('delta', table=table, shards=shards)
    fields = direct.columns(packet)
    record = transport_row(table, kind='I', batch=2)
    record['wrhs_warehouse_desc'] = ''
    record['gmt_offset'] = '-2.50'
    path = tmp_path / 'stage.upload.json'
    calls, opened, closed, active = [], set(), {}, set()
    lock = Lock()
    wave = Barrier(8)
    first_empty_closed = Event()
    stop_requested = Event()
    coordinator = get_ident()
    peak = 0

    @contextmanager
    def writer(block, compress):
        nonlocal peak
        assert compress and options.retry_times == 0
        assert json.loads(path.read_text())['upload_id'] == 'original-upload'
        shard = block % shards
        with lock:
            assert (block not in opened or recovers and block in rejected) and shard not in active
            opened.add(block)
            active.add(shard)
            peak = max(peak, len(active))
        rows = []
        try:
            if not failure and block < 8:
                wave.wait(timeout=10)
                if block == 0:
                    assert first_empty_closed.wait(timeout=10)
            yield SimpleNamespace(write=lambda arrow: rows.extend(arrow.to_pylist()))
            if block == 0:
                if failure == 'stopped':
                    experiment.stop.request()
                    stop_requested.set()
                if failure == 'lost_block':
                    raise TimeoutError('lost block acknowledgement')
                if (recovers or failure in ('auth_block_present', 'gateway_block_present')) and block not in rejected:
                    rejected.add(block)
                    if failure == 'gateway_plain_502':
                        raise plain_gateway()
                    if failure.startswith('gateway'):
                        raise BadGatewayError('502')
                    raise Unauthorized('GetAccountAndRemoteVerifyFailed, ret -1')
            with lock:
                closed[block] = rows
        finally:
            with lock:
                active.remove(shard)
            if block == 1:
                first_empty_closed.set()

    def commit(blocks):
        assert get_ident() == coordinator and options.retry_times == 0
        assert not active and blocks == sorted(closed) == sorted(opened)
        receipt = json.loads(path.read_text())
        assert (receipt['status'], receipt['blocks'], receipt['framed_rows']) == (
            'COMMITTING', blocks, row_count + shards)
        calls.append('commit')
        if failure == 'lost_commit':
            raise TimeoutError('lost commit acknowledgement')

    def reload():
        calls.append('reload')
        if failure == 'wrong_id':
            session.id = 'not-original'
        if failure == 'not_closed':
            session.status.value = 'NORMAL'

    def records(batch, name, shard):
        assert (batch, name) == (2, table)
        if shard == 0:
            for _ in range(row_count):
                yield 'I', record
        elif failure == 'bad_shard':
            raise ValueError('bad final checksum')
        elif failure == 'stopped':
            assert stop_requested.wait(timeout=10)

    session = SimpleNamespace(id='original-upload', schema=TableSchema.from_lists(
        [f['name'] for f in fields], [f['type'] for f in fields]),
        open_arrow_writer=writer, commit=commit, reload=reload, status=SimpleNamespace(value='CLOSED'))

    def create(remote, *, overwrite=None, compress_algo=None, upload_id=None):
        assert options.retry_times == 0
        if upload_id is not None:
            assert get_ident() != coordinator and remote == 'stage' and upload_id == 'original-upload'
            inspected.append(upload_id)
            if failure == 'gateway_recovers' and len(inspected) == 1:
                raise InternalServerError('MetaServer unavailable')
            if failure == 'gateway_plain_502' and len(inspected) == 1:
                raise plain_gateway()
            return SimpleNamespace(id=upload_id, status=SimpleNamespace(value='NORMAL'),
                                   blocks=[0] if failure in ('auth_block_present', 'gateway_block_present') else [])
        assert get_ident() == coordinator
        assert (remote, overwrite, compress_algo) == ('stage', False, 'zlib')
        assert json.loads(path.read_text())['status'] == 'OPENING'
        calls.append('create')
        if failure == 'lost_open':
            raise TimeoutError('lost upload acknowledgement')
        return session

    @contextmanager
    def write_pin():
        try:
            yield
        finally:
            assert not active  # Failed uploads also wait for their in-flight writers.

    def check_owner():
        assert get_ident() == coordinator and not active
        calls.append('owner')
        if calls == ['owner', 'create', 'owner']:
            pending = json.loads(path.read_text())
            assert pending['status'] == 'COMMITTING' and pending['blocks'] == sorted(closed)
            assert len(closed) >= shards
            if failure == 'lost_owner':
                raise direct.JournalError('lost lease')
        experiment.stop.check()

    monkeypatch.setattr(tunnel, 'TableTunnel', lambda _: SimpleNamespace(create_upload_session=create))
    experiment = direct.ODPSExperiment.__new__(direct.ODPSExperiment)
    experiment.directory, experiment.plan = tmp_path, {'plan_sha256': 'plan'}
    experiment.stop = Stop({'deadline_utc': '9999-01-01T00:00:00Z', 'timeout_seconds': 60})
    if failure and failure.startswith('gateway'):
        monkeypatch.setattr(experiment.stop.event, 'wait', waits.append)
    experiment.check_owner = check_owner
    experiment.state = SimpleNamespace(_address=lambda: {}, _write_pin=write_pin, _require_token=lambda: None,
                                       _fail_closed=lambda: calls.append('fail_closed'))
    experiment.client = SimpleNamespace(odps=SimpleNamespace(get_table=lambda target: target))
    frozen = SimpleNamespace(shards=shards, sha256='manifest', count=lambda *_: row_count, iter_shard=records,
                             entries={(2, table): [(s, None, 0, '', row_count if s == 0 else 0)
                                                   for s in range(shards)]})

    def upload():
        experiment._upload_frozen_stage('stage', table, 2, packet, frozen)

    if failed:
        with pytest.raises(error, match=message):
            upload()
        assert experiment.stop.event.is_set()
    else:
        upload()
    gateway_probes = {'gateway_recovers': 2, 'gateway_plain_502': 2, 'gateway_block_present': 1}
    probe_count = {'auth_recovers': 1, 'auth_block_present': 1, **gateway_probes}
    assert inspected == ['original-upload'] * probe_count.get(failure, 0)
    assert waits == [900] * gateway_probes.get(failure, 0)

    receipt = json.loads(path.read_text())
    expected = dict(status='UNCONFIRMED' if failed else 'COMMITTED', target='stage', table=table,
                    batch=2, request=packet, manifest_sha256='manifest', plan_sha256='plan',
                    upload_id=None if failure == 'lost_open' else 'original-upload')
    expected_calls = ['owner', 'create']
    if failure not in ('lost_open', 'bad_shard', 'lost_block', 'stopped', 'auth_block_present', 'gateway_block_present'):
        expected_calls.append('owner')
        expected.update(blocks=[0, 1] if failure else [*range(shards), shards, 2 * shards],
                        framed_rows=row_count + shards)
        if failure != 'lost_owner':
            expected_calls.append('commit')
            if failure != 'lost_commit':
                expected_calls.append('reload')
    if failed:
        expected_calls.append('fail_closed')
    assert receipt == expected
    assert calls == expected_calls

    if not failure:
        assert peak == 8 and list(closed).index(1) < list(closed).index(0)
        for block in expected['blocks']:
            shard = block % shards
            rows = closed[block]
            assert all(row['shard_id'] == shard for row in rows)
            if block in (0, shards):
                assert len(rows) == 2048
                for row in rows:
                    assert row['record_kind'] == 'I' and row['record_count'] is None
                    assert row['wrhs_warehouse_desc'] == '' and row['gmt_offset'] == Decimal('-2.50')
            else:
                expected_count = row_count if shard == 0 else 0
                assert rows == [dict.fromkeys(f['name'] for f in fields) | {
                    'record_kind': 'C', 'shard_id': shard, 'record_count': expected_count}]

    # Even a fresh local stop guard may not replay or replace an original receipt.
    experiment.stop = Stop({'deadline_utc': '9999-01-01T00:00:00Z', 'timeout_seconds': 60})
    with pytest.raises(direct.JournalError, match='Original frozen upload receipt already exists'):
        upload()
    assert calls == expected_calls + ['owner']
    assert json.loads(path.read_text()) == receipt


def test_actual_pyodps_tunnel_commit_cannot_exclude_an_uploaded_block():
    from unittest.mock import Mock
    from requests import Response
    from odps.tunnel.errors import TunnelError
    from odps.tunnel.tabletunnel import TableUploadSession

    def response(status, blocks):
        result = Response()
        result.status_code = 200
        result._content = json.dumps({'UploadID': 'original-upload', 'Status': status,
                                      'UploadedBlockList': [{'BlockID': block} for block in blocks]}).encode()
        return result

    rest, table = Mock(), Mock()
    table.table_resource.return_value = '/offline/stage'
    rest.is_ok.return_value = True
    # Blocks 0–1 are retained, 2 is suspect, and 3 is a hypothetical replacement.
    rest.get.return_value = response('NORMAL', [0, 1, 2, 3])
    rest.post.return_value = response('CLOSED', [0, 1, 2, 3])
    session = TableUploadSession(rest, table, None, upload_id='original-upload')
    assert session.id == 'original-upload' and session.status.value == 'NORMAL'
    assert session.blocks == [0, 1, 2, 3]
    assert rest.get.call_args.kwargs['params']['uploadid'] == 'original-upload'

    with pytest.raises(TunnelError, match='Blocks not match'):
        session.commit([0, 1, 3])
    rest.post.assert_not_called()

    session.commit([0, 1, 2, 3])
    rest.post.assert_called_once()
    assert rest.post.call_args.args == ('/offline/stage', '')
    assert rest.post.call_args.kwargs['params'] == {'uploadid': 'original-upload'}
    assert session.status.value == 'CLOSED'


@pytest.mark.parametrize("shards,shard", [(0, 0), (129, 0), (True, 0), (1, -1), (2, 127), (1, False)])
def test_stage_consecutive_shard_range_is_strict(shards, shard):
    with pytest.raises(ValueError):
        direct.validate_stage_sql("stage", "s_inventory", shards=shards, shard=shard)


@pytest.mark.parametrize("table", ["s_inventory", "s_warehouse", "s_item"])
def test_fresh_load_projects_exact_business_columns_and_filters_controls(table):
    selected = ", ".join(direct.identifier(c["name"]) for c in schema.table_specs()[table]["columns"])
    text = direct.baseline_load_sql("fresh_source", "baseline_stage", table)
    assert text == "INSERT INTO TABLE `fresh_source`\nSELECT " + selected + " FROM `baseline_stage` WHERE record_kind='R';"
    assert not any(token in text for token in ("MERGE", "MATCHED", "record_count", "shard_id", "SELECT *"))


@pytest.mark.parametrize("target,staging", [("old;source", "baseline_stage"), ("fresh_source", "../stage")])
def test_fresh_load_validates_both_identifiers(target, staging):
    with pytest.raises(ValueError):
        direct.baseline_load_sql(target, staging, "s_inventory")


def test_fresh_load_obeys_exact_sql_byte_bound(monkeypatch):
    text = direct.baseline_load_sql("fresh_source", "baseline_stage", "s_inventory")
    monkeypatch.setattr(direct, "MAX_SQL_BYTES", len(text.encode("utf-8")))
    assert direct.baseline_load_sql("fresh_source", "baseline_stage", "s_inventory") == text
    for bound in (len(text.encode("utf-8")) - 1, 1):
        monkeypatch.setattr(direct, "MAX_SQL_BYTES", bound)
        with pytest.raises(ValueError, match="SQL_SIZE_BLOCKED"):
            direct.baseline_load_sql("fresh_source", "baseline_stage", "s_inventory")


@pytest.mark.parametrize("table", ["s_inventory", "s_warehouse"])
@pytest.mark.parametrize("duplicate", [False, True])
def test_fresh_load_reversed_stage_columns_match_independent_complete_bag(transport_db, table, duplicate):
    spec = schema.table_specs()[table]
    base = transport_row(table)
    key = spec["primary_key"][0]
    key_type = next(c["type"] for c in spec["columns"] if c["name"] == key)
    rows = [dict(base, **{key: index if key_type == "BIGINT" else "key-" + str(index)}) for index in range(1, 4)]
    if table == "s_warehouse":
        for row, description, offset in zip(rows, (None, "", "仓库\tline\n\\N"), (None, "1.20", "-2.50")):
            row.update(wrhs_warehouse_desc=description, gmt_offset=offset)
    else:
        for row, qty, mask in zip(rows, (None, 0, 53), ("", "null", "仓库\tline\n\\N")):
            row.update(invn_qty_on_hand=qty, source_null_mask=mask)
    if duplicate:
        rows.append(dict(rows[0]))
    transport_create(transport_db, "loaded", table)
    transport_create(transport_db, "expected", table)
    transport_create(transport_db, "baseline_stage", table, stage=True, reverse=True)
    # Duplicate receipts intentionally isolate load's C filter from host admission.
    insert_rows(transport_db, "baseline_stage", [transport_frame(row, "R") for row in rows]
                + [transport_control(table, count=len(rows)), transport_control(table)])
    transport_db.execute(transport_duck_sql(direct.baseline_load_sql("loaded", "baseline_stage", table)))
    insert_rows(transport_db, "expected", rows)
    assert transport_db.execute("SELECT COUNT(*) FROM loaded").fetchone() == (len(rows),)
    transport_assert_bag(transport_db, "loaded", "expected")


def transport_inventory_siblings():
    base = transport_row()
    keys = schema.table_specs()["s_inventory"]["primary_key"]
    return [base] + [dict(base, **{key: base[key] + "-sibling"}) for key in keys]


def test_inventory_merge_full_key_direct_assignments_and_exact_i_u_bags(transport_db):
    table = "s_inventory"
    base_rows = transport_inventory_siblings()
    for name in ("source", "expected"):
        transport_create(transport_db, name, table)
    transport_create(transport_db, "baseline_stage", table, stage=True, reverse=True)
    transport_create(transport_db, "delta_stage", table, stage=True, reverse=True)
    insert_rows(transport_db, "baseline_stage", [transport_frame(row, "R") for row in base_rows]
                + [transport_control(table, count=len(base_rows))])
    transport_db.execute(transport_duck_sql(direct.baseline_load_sql("source", "baseline_stage", table)))
    inserted = dict(transport_row(kind="I", batch=2), invn_item_id="new-item", invn_qty_on_hand=17)
    statement = direct.apply_sql("source", "delta_stage", table)
    for key in schema.table_specs()[table]["primary_key"]:
        assert "t.`" + key + "`=s.`" + key + "`" in statement
    assert "t.`invn_qty_on_hand`=s.`invn_qty_on_hand`" in statement
    assert "NOT MATCHED AND s.record_kind='I'" in statement
    assert "WHERE record_kind IN ('I','U','D')" in statement
    assert not any(token in statement for token in ("THEN DELETE", "RAND(", "GET_JSON_OBJECT", "+s.`invn_qty_on_hand`"))
    insert_rows(transport_db, "delta_stage", [transport_frame(inserted, "I"), transport_control(table, count=1)])
    assert transport_db.execute(transport_duck_sql(direct.duplicate_keys_sql("delta_stage", table))).fetchall() == [(0,)]
    assert transport_db.execute(transport_duck_sql(direct.target_conflicts_sql("source", "delta_stage", table))).fetchall() == [(0,)]
    transport_db.execute(transport_duck_sql(statement))
    insert_rows(transport_db, "expected", base_rows + [inserted])
    transport_assert_bag(transport_db, "source", "expected")
    transport_db.execute("DELETE FROM delta_stage")
    transport_db.execute("DELETE FROM expected")
    updated = dict(inserted, op_type="U", invn_qty_on_hand=53, source_sequence=91, source_null_mask="中文\\n\n")
    updated_base = dict(base_rows[0], op_type="U", batch_id=2, invn_qty_on_hand=None, source_sequence=92)
    insert_rows(transport_db, "delta_stage", [transport_frame(row, "U") for row in (updated, updated_base)]
                + [transport_control(table, count=2)])
    assert transport_db.execute(transport_duck_sql(direct.duplicate_keys_sql("delta_stage", table))).fetchall() == [(0,)]
    assert transport_db.execute(transport_duck_sql(direct.target_conflicts_sql("source", "delta_stage", table))).fetchall() == [(0,)]
    transport_db.execute(transport_duck_sql(statement))
    insert_rows(transport_db, "expected", [updated_base] + base_rows[1:] + [updated])
    assert transport_db.execute("SELECT COUNT(*) FROM source").fetchone() == (5,)
    transport_assert_bag(transport_db, "source", "expected")


@pytest.mark.parametrize("action", ["history", "snapshot", "delta"])
@pytest.mark.parametrize("damage", ["clean", "duplicate_full_key", "control_overlap", "excluded_kind_overlap"])
def test_inventory_duplicate_gate_is_scalar_full_key_and_filters_nondata(transport_db, action, damage):
    table = "s_inventory"
    transport_create(transport_db, "stage", table, stage=True)
    rows = transport_inventory_siblings()
    kind = "I" if action == "delta" else "R"
    records = [transport_frame(row, kind) for row in rows]
    if damage == "duplicate_full_key":
        records += [transport_frame(rows[0], "U" if action == "delta" else "R")]
    elif damage == "control_overlap":
        records += [transport_frame(rows[0], "C", count=0)]
    elif damage == "excluded_kind_overlap":
        records += [transport_frame(rows[0], "R" if action == "delta" else "I")]
    insert_rows(transport_db, "stage", records)
    text = direct.duplicate_keys_sql("stage", table, action=action)
    assert "GROUP BY " + ", ".join(direct.identifier(k) for k in schema.table_specs()[table]["primary_key"]) in text
    assert transport_db.execute(transport_duck_sql(text)).fetchall() == [(1 if damage == "duplicate_full_key" else 0,)]


@pytest.mark.parametrize("operation", ["I", "U", "D"])
@pytest.mark.parametrize("key", ["invn_warehouse_id", "invn_item_id", "invn_date"])
def test_inventory_target_conflicts_require_every_composite_key_component(transport_db, operation, key):
    table = "s_inventory"
    transport_create(transport_db, "source", table)
    transport_create(transport_db, "stage", table, stage=True)
    existing = transport_row()
    insert_rows(transport_db, "source", [existing])
    absent = dict(existing, **{key: existing[key] + "-absent"}, op_type=operation, batch_id=2)
    insert_rows(transport_db, "stage", [transport_frame(absent, operation), transport_control(table)])
    text = direct.target_conflicts_sql("source", "stage", table)
    for component in schema.table_specs()[table]["primary_key"]:
        assert "t.`" + component + "`=s.`" + component + "`" in text
    assert "s.record_kind='I'" in text and "s.record_kind IN ('U','D')" in text
    assert transport_db.execute(transport_duck_sql(text)).fetchall() == [(0 if operation == "I" else 1,)]


@pytest.mark.parametrize("operation", ["I", "U", "D", "C", "R"])
def test_inventory_target_conflicts_existing_key_branches_and_nondata_filter(transport_db, operation):
    table = "s_inventory"
    transport_create(transport_db, "source", table)
    transport_create(transport_db, "stage", table, stage=True)
    existing = transport_row()
    insert_rows(transport_db, "source", [existing])
    insert_rows(transport_db, "stage", [transport_frame(existing, operation)])
    assert transport_db.execute(transport_duck_sql(direct.target_conflicts_sql("source", "stage", table))).fetchall() == [(1 if operation == "I" else 0,)]


@pytest.mark.parametrize("kind", ["C", "R", "D"])
def test_inventory_merge_does_not_consume_controls_snapshot_or_delete(transport_db, kind):
    table = "s_inventory"
    for name in ("source", "expected"):
        transport_create(transport_db, name, table)
    transport_create(transport_db, "stage", table, stage=True)
    existing = transport_row()
    insert_rows(transport_db, "source", [existing])
    insert_rows(transport_db, "expected", [existing])
    insert_rows(transport_db, "stage", [transport_frame(dict(existing, invn_qty_on_hand=999), kind)])
    transport_db.execute(transport_duck_sql(direct.apply_sql("source", "stage", table)))
    transport_assert_bag(transport_db, "source", "expected")
    # Ignoring D in the MERGE is not admission: inventory deletes must be rejected.
    if kind == "D":
        summary = list(transport_db.execute(transport_duck_sql(direct.validate_stage_sql("stage", table))).fetchone())
        with pytest.raises(ValueError):
            direct.validate_completion_summary([summary], 1)
