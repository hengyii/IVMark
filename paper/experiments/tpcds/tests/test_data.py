import sys
from datetime import date
from decimal import Decimal
from itertools import count
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

import pyarrow as pa
import pytest
from odps.config import options
from odps.models import TableSchema

from paper.experiments.tpcds import data as tpcds


TABLES = """customer_address customer_demographics date_dim warehouse ship_mode time_dim
reason income_band item store call_center customer web_site store_returns
household_demographics web_page promotion catalog_page inventory catalog_returns
web_returns web_sales catalog_sales store_sales""".split()
COLUMNS = """id INTEGER NOT NULL, label CHAR(20), description VARCHAR (40),
             amount DECIMAL (7, 2), day DATE, PRIMARY KEY (id, day)"""
ROW = b'42|  "literal"  |NULL|-12.30|2000-02-29\n'
NULL_ROW = b'4294967296||  ||\r\n'


@pytest.fixture
def inputs(tmp_path):
    tools = tmp_path / "official tools"
    data = tmp_path / "base data"
    tools.mkdir()
    data.mkdir()
    (tools / "tpcds.sql").write_text("""-- Copyright and DDL notice;
        CREATE TABLE dbgen_version (dv_create_time TIME);
        /* Only dbgen_version should be excluded. */
        """ + "\n".join(f"CREATE TABLE {name} ({COLUMNS});" for name in TABLES))
    for name in TABLES:
        (data / f"{name}.dat").write_bytes(ROW)
    (data / "dbgen_version.dat").write_bytes(b"ignored\n")
    return tools, data


def test_official_command_and_runner(inputs, monkeypatch):
    tools, data = inputs
    argv = tpcds.dsdgen_command(tools, data, 100, parallel=8, child=3)
    assert Path(argv[0]).parent == tools
    assert Path(argv[0]).stem == "dsdgen"
    assert argv[1:] == ["-SCALE", "100", "-DIR", str(data), "-TERMINATE", "N",
                        "-PARALLEL", "8", "-CHILD", "3"]
    calls = []
    monkeypatch.setattr(tpcds.subprocess, "run", lambda cmd, **kw: calls.append((cmd, kw)))
    tpcds.generate(tools, data, 10, terminate=True)
    assert calls == [([argv[0], "-SCALE", "10", "-DIR", str(data), "-TERMINATE", "Y"],
                      {"cwd": tools, "check": True})]
    with pytest.raises(NotADirectoryError):
        tpcds.generate(tools, data / "missing", 10)
    assert len(calls) == 1


@pytest.mark.parametrize("kwargs", [{"child": 1}, {"parallel": 8}, {"parallel": 8, "child": 9},
                                    {"parallel": True, "child": 1}, {"terminate": "N"}])
def test_invalid_generation_options(inputs, kwargs):
    with pytest.raises(ValueError):
        tpcds.dsdgen_command(*inputs, 10, **kwargs)


def test_parse_base_tables_in_file_order(inputs):
    tables = tpcds.parse_tpcds_schema(inputs[0])
    assert list(tables) == TABLES
    assert len(tables) == 24
    assert [(c.name, c.odps_type, c.required) for c in tables["customer_address"]] == [
        ("id", "BIGINT", True), ("label", "STRING", False), ("description", "STRING", False),
        ("amount", "DECIMAL(7,2)", False), ("day", "DATE", False),
    ]


def test_ddl_fails_closed_on_missing_table_or_unsupported_column(inputs):
    ddl = inputs[0] / "tpcds.sql"
    original = ddl.read_text()
    ddl.write_text(original.replace("CREATE TABLE store_sales", "CREATE TABLE unwanted"))
    with pytest.raises(ValueError, match="missing.*store_sales.*unexpected.*unwanted"):
        tpcds.parse_tpcds_schema(inputs[0])
    ddl.write_text(original.replace("id INTEGER", "id FLOAT"))
    with pytest.raises(ValueError, match="Unsupported definition in customer_address"):
        tpcds.parse_tpcds_schema(inputs[0])


class FakeTable:
    def __init__(self, name, schema, comment=""):
        self.name = name
        self.table_schema = schema
        self.comment = comment
        self.committed = False

    def reload(self):
        pass

    def set_comment(self, comment):
        assert self.committed
        self.comment = comment


class FakeWriter:
    def __init__(self, session, block):
        self.session = session
        self.block = block

    def __enter__(self):
        if self.session.barrier:
            self.session.barrier.wait(timeout=5)
        return self

    def write(self, batch):
        assert isinstance(batch, pa.RecordBatch)
        assert batch.schema == tpcds.odps_schema_to_arrow_schema(self.session.schema)
        self.session.batches.append(batch)

    def __exit__(self, exc_type, exc, traceback):
        if exc is None:
            self.session.blocks.append(self.block)


class FakeSession:
    def __init__(self, table, *, barrier=None, fail=None):
        self.table = table
        self.id = "upload_" + table.name
        self.schema = table.table_schema
        self.status = SimpleNamespace(value="NORMAL")
        self.barrier = barrier
        self.fail = fail
        self.blocks, self.batches = [], []
        self.commits = 0

    def open_arrow_writer(self, block, *, compress):
        assert compress
        return FakeWriter(self, block)

    def commit(self, blocks):
        assert options.retry_times == 0
        self.commits += 1
        assert self.commits == 1
        assert blocks == sorted(set(self.blocks)) and len(blocks) == len(self.blocks)
        if self.fail == "commit":
            raise TimeoutError("ambiguous commit")
        self.table.committed = True

    def reload(self):
        assert self.table.committed
        if self.fail != "confirm":
            self.status.value = "CLOSED"


class FakeODPS:
    def __init__(self):
        self.tables, self.sessions = {}, {}
        self.created = []
        self.parallel_target = None
        self.failure = None

    def exist_table(self, name):
        return name in self.tables

    def get_table(self, name):
        return self.tables[name]

    def create_table(self, name, schema, **kwargs):
        assert name not in self.tables
        assert kwargs == dict(if_not_exists=False, transactional=False,
                              table_properties={"transactional": "false"},
                              hints={"odps.sql.type.system.odps2": "true",
                                     "odps.sql.decimal.odps2": "true"})
        table = self.tables[name] = FakeTable(name, schema)
        self.created.append(name)
        return table

    def create_upload_session(self, table, *, overwrite, compress_algo):
        assert options.retry_times == 0
        assert self.tables[table.name] is table
        assert not overwrite and compress_algo == "zlib"
        barrier = Barrier(2) if table.name == self.parallel_target else None
        fail = self.failure[1] if self.failure and table.name == self.failure[0] else None
        session = self.sessions[table.name] = FakeSession(table, barrier=barrier, fail=fail)
        return session


@pytest.fixture
def odps(monkeypatch):
    monkeypatch.setattr(tpcds, "_table_tunnel", lambda client: client)
    monkeypatch.setattr(tpcds, "_require_arrow_writer", lambda: None)
    return FakeODPS()


def test_missing_pandas_fails_before_any_cloud_call(inputs, monkeypatch):
    monkeypatch.setitem(sys.modules, "pandas", None)
    with pytest.raises(RuntimeError, match="Arrow uploads require pandas"):
        tpcds.load_odps(object(), "bench_", *inputs)


def test_serialization_with_sdk_streaming_writer(inputs, monkeypatch):
    pytest.importorskip("pandas")
    from odps.tunnel.io.stream import CompressOption
    from odps.tunnel.io.writer import ArrowWriter

    tools, data = inputs
    monkeypatch.setattr(tpcds, "_READ_BYTES", 64)
    monkeypatch.setattr(tpcds, "_BLOCK_BYTES", 1)
    path = data / "item.dat"
    path.write_bytes(ROW * 5)
    columns = tpcds.parse_tpcds_schema(tools)["item"]
    schema = TableSchema.from_lists([c.name for c in columns], [c.odps_type for c in columns])
    payloads = {}

    def open_writer(block, *, compress):
        def capture(chunks):
            payloads[block] = b"".join(chunks)
        assert compress
        return ArrowWriter(schema, capture, compress_option=CompressOption("zlib"))

    rows, blocks = tpcds._upload_file(SimpleNamespace(open_arrow_writer=open_writer),
                                     tpcds.inspect_file(path, len(columns)),
                                     tpcds.odps_schema_to_arrow_schema(schema),
                                     columns, count().__next__)
    assert rows == 5 and len(blocks) > 1
    assert list(payloads) == blocks and all(payloads.values())


def test_load_serial_and_concurrent_shards_with_real_arrow(inputs, odps, monkeypatch):
    tools, data = inputs
    monkeypatch.setattr(tpcds, "_READ_BYTES", 64)
    monkeypatch.setattr(tpcds, "_BLOCK_BYTES", 1)
    (data / "store_sales.dat").unlink()
    terminated = ROW.rstrip(b"\n") + b"|\n"
    (data / "store_sales_1_2.dat").write_bytes(terminated * 5)
    (data / "store_sales_2_2.dat").write_bytes(terminated * 5)
    (data / "item.dat").write_bytes(ROW + NULL_ROW)
    odps.parallel_target = "bench_store_sales"

    result = tpcds.load_odps(odps, "Bench_", tools, data, workers=2)

    assert list(result["tables"]) == TABLES
    assert odps.created == ["bench_" + name for name in TABLES]
    assert result["rows"] == result["rows_loaded"] == 34
    assert result["input_bytes"] == 24 * len(ROW) - len(ROW) + len(NULL_ROW) + 10 * len(terminated)
    assert result["elapsed_seconds"] >= 0
    sales = result["tables"]["store_sales"]
    assert sales["files"] == 2 and sales["blocks"] > 2 and sales["rows"] == 10
    assert sales["status"] == "loaded" and sales["upload_id"] == "upload_bench_store_sales"
    item = odps.sessions["bench_item"]
    assert pa.Table.from_batches(item.batches).to_pylist() == [
        dict(id=42, label='  "literal"  ', description="NULL", amount=Decimal("-12.30"),
             day=date(2000, 2, 29)),
        dict(id=4294967296, label=None, description="  ", amount=None, day=None),
    ]
    assert all(table.committed and table.comment.startswith(tpcds._MARKER)
               for table in odps.tables.values())


def test_reject_existing_by_default_and_resume_a_verified_table(inputs, odps):
    first = tpcds.load_odps(odps, "bench_", *inputs)
    with pytest.raises(ValueError, match="already exists"):
        tpcds.load_odps(odps, "bench_", *inputs)
    assert len(odps.created) == 24

    # Simulate a previous run that only got through the first table.
    odps.tables = {name: table for name, table in odps.tables.items() if name == "bench_customer_address"}
    odps.created.clear()
    resumed = tpcds.load_odps(odps, "bench_", *inputs, resume=True)
    assert resumed["rows"] == first["rows"] == 24
    assert resumed["rows_loaded"] == len(odps.created) == 23
    assert resumed["tables"]["customer_address"]["status"] == "skipped"
    assert resumed["tables"]["customer_address"]["elapsed_seconds"] == 0
    assert "bench_customer_address" not in odps.created
    assert tpcds.load_odps(odps, "bench_", *inputs, resume=True)["rows_loaded"] == 0


@pytest.mark.parametrize("change", ["comment", "source", "schema"])
def test_resume_rejects_unowned_or_changed_existing_table(inputs, odps, change):
    tpcds.load_odps(odps, "bench_", *inputs)
    table = odps.tables["bench_customer_address"]
    if change == "comment":
        table.comment = "unrelated user table"
    elif change == "source":
        (inputs[1] / "customer_address.dat").write_bytes(ROW * 2)
    else:
        table.table_schema = TableSchema.from_lists(["id"], ["string"])
    with pytest.raises(ValueError, match="without a matching completed load"):
        tpcds.load_odps(odps, "bench_", *inputs, resume=True)
    assert len(odps.created) == 24


@pytest.mark.parametrize("failure", ["commit", "confirm"])
def test_ambiguous_commit_has_no_marker_and_is_not_replayed(inputs, odps, failure):
    odps.failure = ("bench_customer_demographics", failure)
    with pytest.raises(RuntimeError, match=r"bench_customer_demographics load failed \(upload_id="):
        tpcds.load_odps(odps, "bench_", *inputs, workers=1)
    assert odps.tables["bench_customer_address"].comment.startswith(tpcds._MARKER)
    assert not odps.tables["bench_customer_demographics"].comment
    assert odps.sessions["bench_customer_demographics"].commits == 1
    with pytest.raises(ValueError, match="without a matching completed load"):
        tpcds.load_odps(odps, "bench_", *inputs, resume=True)
    assert odps.created == ["bench_customer_address", "bench_customer_demographics"]
    assert odps.sessions["bench_customer_demographics"].commits == 1


@pytest.mark.parametrize("bad_row", [b"1|too few\n", b"1|abc|extra||2001-01-01|oops\n",
                                     b"1|abc||money|2001-01-01\n", b"\n", b"|missing-id|||\n"])
def test_invalid_arrow_rows_never_commit(inputs, odps, bad_row):
    data = inputs[1]
    first = ROW.rstrip(b"\n") + b"|\n" if b"oops" in bad_row else ROW
    (data / "customer_address.dat").write_bytes(first + bad_row)
    with pytest.raises(RuntimeError, match=r"Failed to upload .*customer_address\.dat"):
        tpcds.load_odps(odps, "bench_", *inputs)
    assert odps.sessions["bench_customer_address"].commits == 0
    assert not odps.tables["bench_customer_address"].comment


@pytest.mark.parametrize("defect, error", [
    ("missing", "Missing dsdgen data"), ("mixed", "both a serial file and shards"),
    ("gap", "incomplete shard set"), ("unfinished", "missing final newline"),
    ("singleton", "incomplete shard set"), ("unexpected", "Unexpected dsdgen filename"),
])
def test_preflights_entire_dataset_before_cloud_calls(inputs, odps, defect, error):
    data = inputs[1]
    name = "store_sales"
    source = data / f"{name}.dat"
    if defect in {"missing", "gap", "singleton"}:
        source.unlink()
    if defect in {"mixed", "gap", "singleton"}:
        (data / f"{name}_1_3.dat").write_bytes(ROW)
    if defect == "gap":
        (data / f"{name}_3_3.dat").write_bytes(ROW)
    if defect == "unfinished":
        source.write_bytes(ROW + ROW.rstrip(b"\n"))
    if defect == "unexpected":
        (data / "store_sales_01_3.dat").write_bytes(ROW)
    with pytest.raises(ValueError, match=error):
        tpcds.load_odps(odps, "bench_", *inputs, scale=10)
    assert not odps.created


def test_official_small_shard_set_and_scale_dependent_web_sales(inputs, odps):
    data = inputs[1]
    for name in ["call_center", "web_sales", "web_returns"]:
        (data / f"{name}.dat").rename(data / f"{name}_1_8.dat")
    with pytest.raises(ValueError, match="web_returns:.*incomplete shard set"):
        tpcds.load_odps(odps, "bench_", *inputs, scale=100)
    assert not odps.created
    result = tpcds.load_odps(odps, "bench_", *inputs, scale=10)
    assert result["rows"] == 24
    assert result["tables"]["call_center"]["files"] == 1


@pytest.mark.parametrize("prefix", ["", "project.table", "prefix; DROP TABLE x", "x" * 129])
def test_reject_invalid_prefix_without_creating_tables(inputs, odps, prefix):
    with pytest.raises(ValueError, match="(?i)prefix"):
        tpcds.load_odps(odps, prefix, *inputs)
    assert not odps.created
