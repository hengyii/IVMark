"""Generate official TPC-DS base data, shared schema/Arrow helpers, ODPS loading, and OSS staging."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass
from itertools import count
from pathlib import Path
from threading import Lock

def _table_tunnel(odps):
    from odps.tunnel import TableTunnel as tunnel
    return tunnel(odps)


def odps_schema_to_arrow_schema(schema):
    from odps.tunnel.io.types import odps_schema_to_arrow_schema as convert
    return convert(schema)


BASE_TABLES = frozenset("""
    call_center catalog_page catalog_returns catalog_sales customer customer_address
    customer_demographics date_dim household_demographics income_band inventory item
    promotion reason ship_mode store store_returns store_sales time_dim warehouse
    web_page web_returns web_sales web_site
""".split())
# dsdgen 4.0's split_work uses generator row counts (sales orders, not line items).
# Returns follow their parent sales table. Small tables only produce child 1.
_ALWAYS_SPLIT = {"customer_demographics", "inventory"}
_SF10_SPLIT = _ALWAYS_SPLIT | {"catalog_sales", "catalog_returns", "store_sales", "store_returns"}
_SPLIT_TABLES = {1: _ALWAYS_SPLIT, 10: _SF10_SPLIT, 100: _SF10_SPLIT | {
    "customer", "customer_address", "web_sales", "web_returns",
}}
_IDENTIFIER = r"[a-z][a-z0-9_]*"
_MARKER = "tpcds-dsdgen-v1 "
_TERMINATOR = "_dsdgen_terminator"
_READ_BYTES = 4 * 1024**2
_BLOCK_BYTES = 16 * 1024**2


def _positive_int(value, name):
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")


def dsdgen_command(tools_dir, data_dir, scale, *, terminate=False, parallel=None, child=None):
    """Return argv for one official generator process. Run with cwd=tools_dir.

    For a parallel build, run once per child (1 through parallel) into the
    same output directory and wait for all children before loading it.
    """
    _positive_int(scale, "scale")
    if type(terminate) is not bool:
        raise ValueError("terminate must be True or False")
    if parallel is None:
        if child is not None:
            raise ValueError("child requires parallel")
    else:
        _positive_int(parallel, "parallel")
        _positive_int(child, "child")
        if child > parallel:
            raise ValueError("child cannot exceed parallel")
    tools = Path(tools_dir).resolve()
    executable = tools / ("dsdgen.exe" if os.name == "nt" else "dsdgen")
    argv = [str(executable), "-SCALE", str(scale), "-DIR", str(Path(data_dir).resolve()),
            "-TERMINATE", "Y" if terminate else "N"]
    if parallel is not None:
        argv.extend(["-PARALLEL", str(parallel), "-CHILD", str(child)])
    return argv


def generate(tools_dir, data_dir, scale, *, terminate=False, parallel=None, child=None):
    """Run one official dsdgen process into an existing directory, without -FORCE."""
    argv = dsdgen_command(tools_dir, data_dir, scale, terminate=terminate,
                         parallel=parallel, child=child)
    if not Path(data_dir).is_dir():
        raise NotADirectoryError(data_dir)
    return subprocess.run(argv, cwd=Path(argv[0]).parent, check=True)


@dataclass(frozen=True)
class Column:
    name: str
    odps_type: str
    required: bool


def parse_tpcds_schema(tools_dir) -> dict[str, tuple[Column, ...]]:
    """Read tools/tpcds.sql in file order, dropping dbgen_version and SQL keys."""
    sql = (Path(tools_dir) / "tpcds.sql").read_text(encoding="utf-8-sig")
    sql = re.sub(r"/\*.*?\*/|--[^\n]*", "", sql, flags=re.DOTALL).lower()
    tables = {}
    for statement in filter(str.strip, sql.split(";")):
        table = re.fullmatch(rf"\s*create\s+table\s+({_IDENTIFIER})\s*\((.*)\)\s*",
                             statement, flags=re.DOTALL)
        if not table:
            raise ValueError(f"Unexpected statement in tpcds.sql: {statement.strip()[:80]}")
        name, body = table.groups()
        if name == "dbgen_version":
            continue
        if name in tables:
            raise ValueError(f"Duplicate TPC-DS table: {name}")
        cols = {}
        for definition in re.split(r",(?![^()]*\))", body):
            definition = definition.strip()
            if re.fullmatch(r"primary\s+key\s*\([a-z0-9_,\s]+\)", definition):
                continue
            match = re.fullmatch(
                rf"({_IDENTIFIER})\s+(integer|date|(?:var)?char\s*\(\s*\d+\s*\)|"
                r"decimal\s*\(\s*\d+\s*,\s*\d+\s*\))(\s+not\s+null)?", definition)
            if not match:
                raise ValueError(f"Unsupported definition in {name}: {definition}")
            column, kind, required = match.groups()
            if column in cols:
                raise ValueError(f"Duplicate column in {name}: {column}")
            kind = re.sub(r"\s+", "", kind)
            # Widen generated keys and keep padding as emitted instead of ODPS CHAR padding.
            odps_type = ("BIGINT" if kind == "integer" else "STRING" if "char" in kind
                         else kind.upper())
            cols[column] = Column(column, odps_type, bool(required))
        if not cols or not any(col.required for col in cols.values()):
            raise ValueError(f"Missing required columns in {name}")
        tables[name] = tuple(cols.values())
    if tables.keys() != BASE_TABLES:
        raise ValueError(f"Expected 24 TPC-DS base tables; missing {sorted(BASE_TABLES - tables.keys())}, "
                         f"unexpected {sorted(tables.keys() - BASE_TABLES)}")
    return tables


def stamp_utc(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


@dataclass(frozen=True)
class _DataFile:
    path: Path
    stamp: tuple[int, ...]
    terminated: bool

    @property
    def size(self):
        return self.stamp[2]


def inspect_file(path, width):
    with path.open("rb") as source:
        info = os.fstat(source.fileno())
        first = source.readline(_READ_BYTES)
        delimiters = first.count(b"|")
        if (not first.endswith(b"\n") or delimiters not in (width - 1, width)
                or (delimiters == width and not first.rstrip(b"\r\n").endswith(b"|"))):
            raise ValueError(f"{path}: invalid first dsdgen row (expected {width} columns)")
        source.seek(-1, os.SEEK_END)
        if source.read(1) != b"\n":
            raise ValueError(f"{path}: missing final newline; generation may be incomplete")
    return _DataFile(path, stamp_utc(info), delimiters == width)


def _discover_files(data_dir, tables, scale):
    if scale is not None and (type(scale) is not int or scale not in _SPLIT_TABLES):
        raise ValueError("Shard validation with scale is supported for SF1, SF10 and SF100")
    expected_split = _SPLIT_TABLES.get(scale)
    serial, shards, parallel_counts = {}, {}, set()
    for path in Path(data_dir).resolve().iterdir():
        if path.suffix != ".dat":
            continue
        match = re.fullmatch(rf"({_IDENTIFIER}?)(?:_([1-9]\d*)_([1-9]\d*))?\.dat", path.name)
        if not match:
            raise ValueError(f"Unexpected dsdgen filename: {path}")
        name, child, parallel = match.groups()
        if name == "dbgen_version":
            continue
        if name not in tables:
            raise ValueError(f"Unexpected dsdgen filename: {path}")
        if not stat.S_ISREG(path.stat().st_mode):
            raise ValueError(f"Not a regular data file: {path}")
        if child is None:
            serial[name] = path
        else:
            n, part = int(parallel), int(child)
            if part > n:
                raise ValueError(f"Invalid dsdgen child number: {path}")
            parallel_counts.add(n)
            shards.setdefault(name, {})[part] = path
    if len(parallel_counts) > 1:
        raise ValueError("Input combines different dsdgen -PARALLEL counts")

    result = {}
    for name, columns in tables.items():
        if name in serial:
            if name in shards:
                raise ValueError(f"{name}: both a serial file and shards are present")
            paths = [serial[name]]
        else:
            parts = shards.get(name)
            if not parts:
                raise ValueError(f"Missing dsdgen data for {name}")
            n = next(iter(parallel_counts))
            if expected_split is not None:
                complete = len(parts) == n if name in expected_split else parts.keys() == {1}
            else:
                complete = len(parts) == n or (parts.keys() == {1} and name not in _ALWAYS_SPLIT)
            if not complete:
                raise ValueError(f"{name}: unexpected or incomplete shard set for -PARALLEL {n}")
            paths = [parts[part] for part in sorted(parts)]
        result[name] = tuple(inspect_file(path, len(columns)) for path in paths)
    return result


def record_batches(file, arrow_schema, columns):
    import pyarrow as pa
    from pyarrow import csv

    col_types = dict(zip(arrow_schema.names, arrow_schema.types))
    if file.terminated:
        col_types[_TERMINATOR] = pa.null()  # Reject nonempty extra fields; don't silently drop them.
    required = [i for i, col in enumerate(columns) if col.required]
    with file.path.open("rb") as source:
        if stamp_utc(os.fstat(source.fileno())) != file.stamp:
            raise ValueError(f"Input changed before upload: {file.path}")
        with csv.open_csv(
            source, read_options=csv.ReadOptions(column_names=list(col_types), block_size=_READ_BYTES),
            parse_options=csv.ParseOptions(delimiter="|", quote_char=False, ignore_empty_lines=False),
            convert_options=csv.ConvertOptions(column_types=col_types, null_values=[""],
                                               strings_can_be_null=True),
        ) as reader:
            for batch in reader:
                for i in required:
                    if batch.column(i).null_count:
                        raise ValueError(f"{file.path}: null in required column {columns[i].name}")
                yield batch.select(arrow_schema.names) if file.terminated else batch


def _fingerprint(target, columns, files):
    # Metadata identity, not a content checksum: resume requires unchanged local files.
    identity = [target, [(c.name, c.odps_type, c.required) for c in columns],
                [(str(f.path), f.stamp, f.terminated) for f in files]]
    return hashlib.sha256(json.dumps(identity).encode("utf-8")).hexdigest()


def _same_schema(actual, desired):
    return (not actual.partitions and
            [(c.name, c.type) for c in actual.simple_columns] ==
            [(c.name, c.type) for c in desired.simple_columns])


def _completed(table, schema, fingerprint):
    table.reload()
    comment = table.comment or ""
    if comment.startswith(_MARKER) and _same_schema(table.table_schema, schema):
        try:
            receipt = json.loads(comment[len(_MARKER):])
            if (receipt["source"] == fingerprint and isinstance(receipt["upload_id"], str)
                    and receipt["upload_id"] and type(receipt["rows"]) is int and receipt["rows"] > 0
                    and type(receipt["blocks"]) is int and receipt["blocks"] > 0):
                return receipt
        except (ValueError, KeyError, TypeError):
            pass
    raise ValueError(f"{table.name} exists without a matching completed load; "
                     "verify it manually or choose a fresh prefix")


def _upload_file(session, file, arrow_schema, columns, allocate_block):
    rows, blocks = 0, []
    try:
        pending = record_batches(file, arrow_schema, columns)
        # dailyrunnew rejects PyODPS's buffered Arrow framing with a CRC error.
        with closing(pending):
            for first in pending:
                block, size = allocate_block(), 0
                with session.open_arrow_writer(block, compress=True) as writer:
                    batch = first
                    while batch is not None:
                        writer.write(batch)
                        rows += batch.num_rows
                        size += batch.nbytes
                        if size >= _BLOCK_BYTES:
                            break
                        batch = next(pending, None)
                blocks.append(block)
        return rows, blocks
    except Exception as exc:
        raise RuntimeError(f"Failed to upload {file.path}: {exc}") from exc


def _load_table(odps, tunnel, pool, target, schema, columns, files, fingerprint):
    from odps.config import option_context

    upload_id = None
    try:
        # Never use IF NOT EXISTS: concurrent use of the same prefix must not append.
        table = odps.create_table(target, schema, if_not_exists=False, transactional=False,
                                  table_properties={"transactional": "false"},
                                  hints={"odps.sql.type.system.odps2": "true",
                                         "odps.sql.decimal.odps2": "true"})
        with option_context({"retry_times": 0}):
            session = tunnel.create_upload_session(table, overwrite=False, compress_algo="zlib")
        upload_id = session.id
        if not upload_id or not _same_schema(session.schema, schema):
            raise RuntimeError("Missing upload ID or unexpected Tunnel schema")
        arrow_schema = odps_schema_to_arrow_schema(schema)
        ids, lock = count(), Lock()

        def allocate_block():
            with lock:
                return next(ids)

        futures = [pool.submit(_upload_file, session, file, arrow_schema, columns, allocate_block)
                   for file in files]
        rows, blocks = 0, []
        try:
            for future in as_completed(futures):
                count_rows, written = future.result()
                rows += count_rows
                blocks.extend(written)
        except BaseException:
            for future in futures:
                future.cancel()
            raise
        if not rows or not blocks or len(set(blocks)) != len(blocks):
            raise RuntimeError("Missing rows/blocks or duplicate Tunnel block IDs")
        if any(stamp_utc(file.path.stat()) != file.stamp for file in files):
            raise ValueError("Input changed during upload")
        # Never reissue an ambiguous commit. A missing completion marker fails closed.
        with option_context({"retry_times": 0}):
            session.commit(sorted(blocks))
        session.reload()
        if session.id != upload_id or session.status.value != "CLOSED":
            raise RuntimeError("Tunnel did not confirm the original commit")
        receipt = dict(source=fingerprint, upload_id=upload_id, rows=rows, blocks=len(blocks))
        table.set_comment(_MARKER + json.dumps(receipt, separators=(",", ":")))
        return receipt
    except Exception as exc:
        raise RuntimeError(f"{target} load failed (upload_id={upload_id!r}); "
                           f"no table was removed or overwritten: {exc}") from exc


def _require_arrow_writer():
    # PyODPS 0.12's Arrow writer accesses pandas.DataFrame even for RecordBatch input.
    try:
        import pandas  # noqa: F401
    except ImportError as exc:
        raise RuntimeError("PyODPS Arrow uploads require pandas; install paper/requirements.txt") from exc


def load_odps(odps, prefix, tools_dir, data_dir, workers=4, *, resume=False, scale=None):
    """Load 24 base tables as <prefix><table>, using the client's default project/schema.

    Load one table at a time with up to workers concurrent shard uploads. Input
    must be immutable and all generator processes must have exited successfully.
    Supply scale=1, 10 or 100 for exact shard-set validation at that scale;
    otherwise child 1 alone can be indistinguishable from a partial generation.

    The caller needs permission to create tables, upload through Tunnel, and
    set table comments. Existing tables are rejected by default. With
    resume=True, skip only tables with a post-commit comment from this loader
    and matching input files (same paths and metadata) and schema.
    The prefix is reserved for the loader: don't mutate those tables or comments.
    If interrupted before marking a commit, verify the affected table manually or
    choose a fresh prefix. Nothing is dropped, truncated, or overwritten.

    Returns a dict with per-table row/byte/block counts, upload IDs, timings and
    statuses, plus total rows, new rows loaded and elapsed seconds.
    """
    from odps.models import TableSchema

    _positive_int(workers, "workers")
    if not isinstance(prefix, str) or not re.fullmatch(_IDENTIFIER, prefix, re.I | re.ASCII):
        raise ValueError("prefix must be a nonempty ODPS identifier prefix")
    if len(prefix) + max(map(len, BASE_TABLES)) > 128:
        raise ValueError("Prefixed ODPS table name exceeds 128 characters")
    started = time.monotonic()
    tables = parse_tpcds_schema(tools_dir)
    data = _discover_files(data_dir, tables, scale)
    _require_arrow_writer()
    plans, receipts = {}, {}
    for name, columns in tables.items():
        target = prefix.lower() + name
        schema = TableSchema.from_lists([c.name for c in columns], [c.odps_type for c in columns])
        files = data[name]
        digest = _fingerprint(target, columns, files)
        plans[name] = (target, schema, columns, files, digest)
        if odps.exist_table(target):
            if not resume:
                raise ValueError(f"{target} already exists; choose a fresh prefix or use resume=True")
            receipts[name] = _completed(odps.get_table(target), schema, digest)

    metrics = {}
    tunnel = _table_tunnel(odps) if len(receipts) < len(plans) else None
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for name, plan in plans.items():
            target, _, _, files, _ = plan
            begin = time.monotonic()
            skipped = name in receipts
            receipt = receipts[name] if skipped else _load_table(odps, tunnel, pool, *plan)
            metrics[name] = dict(table=target, status="skipped" if skipped else "loaded",
                                 rows=receipt["rows"], input_bytes=sum(f.size for f in files),
                                 files=len(files), blocks=receipt["blocks"], upload_id=receipt["upload_id"],
                                 elapsed_seconds=0.0 if skipped else time.monotonic() - begin)
    return dict(tables=metrics, rows=sum(m["rows"] for m in metrics.values()),
                rows_loaded=sum(m["rows"] for m in metrics.values() if m["status"] == "loaded"),
                input_bytes=sum(m["input_bytes"] for m in metrics.values()),
                elapsed_seconds=time.monotonic() - started)
