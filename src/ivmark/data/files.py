# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Local DAT export to a new root; Java generates rows or B0 is copied."""
from __future__ import annotations

from concurrent.futures import (FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor,
                                TimeoutError as FutureTimeoutError, wait)
from datetime import datetime, timezone
from hashlib import sha256
import multiprocessing
import os
from pathlib import Path
import selectors
import stat
import subprocess
import threading
import time
from urllib.parse import urlsplit
from uuid import uuid4
from types import SimpleNamespace

from . import java, codec, schema
from .config import DataConfig, integer
from .model import canonical, shipment_inventory_insert_count

MAX_LINE_BYTES = 1024 * 1024
MAX_STDERR_BYTES = 1024 * 1024
MAX_TIMEOUT = 86400
_READ_BYTES = 65536
_VALIDATION_BYTES = 65536
_VALIDATION_ROWS = 1024
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_CREATE = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
# A broken or empty journal still occupies its namespace; never parse to claim it.
_RUN_MARKERS = ("manifest.json", "session.json", ".namespace.lock",
                ".control", "READY", "ready.json", "source-ready.json")


def _now():
    return datetime.now(timezone.utc).isoformat()


def _identity(info):
    return info.st_dev, info.st_ino


def _signature(info):
    return (*_identity(info), info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _exists(fd, name):
    try:
        os.stat(name, dir_fd=fd, follow_symlinks=False)
        return True
    except FileNotFoundError:
        return False


def _local_path(value):
    text = str(value)
    if not text or any(ord(c) < 32 for c in text) or ".." in Path(text).parts:
        raise ValueError("Expected a literal local path without control characters or '..'")
    parsed = urlsplit(text)
    if parsed.scheme or parsed.netloc or parsed.query or parsed.fragment:
        raise ValueError("Only literal local paths are supported, not URIs")
    return Path(os.path.abspath(Path(text).expanduser()))


class _Directory:
    """Descriptor-relative writes plus ancestry/inode checks, without symlink traversal."""
    def __init__(self, fd, path, parent=None, name=None):
        self.fd, self.path, self.parent, self.name = fd, path, parent, name
        self.identity = _identity(os.fstat(fd))
        self.files = {}
        self.frozen_files = {}

    def check(self):
        if _identity(os.fstat(self.fd)) != self.identity:
            raise ValueError("Output directory ownership changed")
        for name, signature in self.frozen_files.items():
            info = os.stat(name, dir_fd=self.fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode) or _signature(info) != signature or info.st_nlink != 1:
                raise ValueError("Frozen config/schema ownership changed: " + name)
        if self.parent is not None:
            self.parent.check()
            info = os.stat(self.name, dir_fd=self.parent.fd, follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode) or _identity(info) != self.identity:
                raise ValueError("Output directory ownership/symlink conflict: " + str(self.path))

    def mkdir(self, name):
        self.check()
        os.mkdir(name, mode=0o700, dir_fd=self.fd)
        fd = os.open(name, _DIRECTORY, dir_fd=self.fd)
        try:
            child = _Directory(fd, self.path / name, self, name)
            child.check()
            os.fsync(self.fd)
            return child
        except BaseException:
            os.close(fd)
            raise

    def create(self, name):
        self.check()
        fd = os.open(name, _CREATE, 0o600, dir_fd=self.fd)
        try:
            self.check_file(name, fd)
            return os.fdopen(fd, "wb", buffering=0)
        except BaseException:
            os.close(fd)
            raise

    def check_file(self, name, fd, *, links=1):
        self.check()
        actual = os.fstat(fd)
        named = os.stat(name, dir_fd=self.fd, follow_symlinks=False)
        if (not stat.S_ISREG(named.st_mode) or _identity(named) != _identity(actual)
                or actual.st_nlink != links):
            raise ValueError("Output file ownership/symlink conflict: " + str(self.path / name))
        return actual

    def publish(self, partial, final, stream, size):
        info = self.check_file(partial, stream.fileno())
        if info.st_size != size:
            raise ValueError("Output size changed before publication")
        # Hard-link creation is atomic and fails if final exists: never os.replace DAT.
        os.link(partial, final, src_dir_fd=self.fd, dst_dir_fd=self.fd, follow_symlinks=False)
        self.check_file(final, stream.fileno(), links=2)
        self.check_file(partial, stream.fileno(), links=2)
        os.fsync(self.fd)
        os.unlink(partial, dir_fd=self.fd)
        self.check_file(final, stream.fileno())
        os.fsync(self.fd)

    def write(self, name, payload):
        """Replace only a control file whose full stat signature we still own."""
        self.check()
        previous = self.files.get(name)
        if previous is None:
            with self.create(name) as stream:
                _write_all(stream, payload)
                os.fsync(stream.fileno())
                info = self.check_file(name, stream.fileno())
            self.files[name] = _signature(info)
        else:
            def check_previous():
                self.check()
                info = os.stat(name, dir_fd=self.fd, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or _signature(info) != previous or info.st_nlink != 1:
                    raise ValueError("Refusing to replace unknown/changed control file: " + name)
            check_previous()
            temporary = name + "." + uuid4().hex + ".partial"
            with self.create(temporary) as stream:
                _write_all(stream, payload)
                os.fsync(stream.fileno())
                self.check_file(temporary, stream.fileno())
                check_previous()
                os.replace(temporary, name, src_dir_fd=self.fd, dst_dir_fd=self.fd)
                info = self.check_file(name, stream.fileno())
            self.files[name] = _signature(info)
        os.fsync(self.fd)
        return sha256(payload).hexdigest()

    def json(self, name, value):
        return self.write(name, (canonical(value) + "\n").encode("utf-8"))

    def close(self):
        os.close(self.fd)


def _write_all(stream, payload):
    view = memoryview(payload)
    while view:
        written = stream.write(view)
        if not written:
            raise OSError("Short/zero output write")
        view = view[written:]


def _output_parent(output, jar):
    # The checkout, installed package and the JAR directory are never output roots.
    source = Path(__file__).resolve().parents[3]
    if output.is_relative_to(source) or output.is_relative_to(jar.parent):
        raise ValueError("Output must be outside source/JAR directories in a new independent directory")
    chain = []
    try:
        current = _Directory(os.open("/", _DIRECTORY), Path("/"))
        chain.append(current)
        for name in output.parent.parts[1:]:
            if any(_exists(current.fd, marker) for marker in _RUN_MARKERS):
                raise ValueError("Output cannot be nested in an existing run/owned namespace")
            if _exists(current.fd, ".git"):
                raise ValueError("Output cannot be inside a source checkout")
            fd = os.open(name, _DIRECTORY, dir_fd=current.fd)
            current = _Directory(fd, current.path / name, current, name)
            chain.append(current)
        current.check()
        if any(_exists(current.fd, marker) for marker in (*_RUN_MARKERS, ".git")):
            raise ValueError("Output cannot be nested in an existing run/source namespace")
        if _exists(current.fd, output.name):
            raise ValueError("Output must be new; overwrite and resume are not supported")
        if not os.access(current.path, os.W_OK | os.X_OK):
            raise ValueError("Output parent must be writable")
        return chain
    except BaseException:
        for directory in reversed(chain):
            directory.close()
        raise


def _config(args, jar):
    config_file = getattr(args, "config", None)
    if config_file is not None:
        if any(getattr(args, name, None) is not None for name in ("scale", "seed", "example")):
            raise ValueError("--config cannot be combined with --scale/--seed/--example")
        path = _local_path(config_file)
        with path.open("rb") as stream:
            raw = stream.read(MAX_LINE_BYTES + 1)
        if len(raw) > MAX_LINE_BYTES:
            raise ValueError("Config exceeds the 1 MiB request boundary")
        config = DataConfig.from_dict(java._json(raw.decode("utf-8")))
    else:
        scale = getattr(args, "scale", None)
        if scale is None:
            raise ValueError("An explicit --scale or --config is required")
        seed = getattr(args, "seed", None)
        example = getattr(args, "example", None)
        if example is not None:
            integer(example, "example", 1, 100)
        config = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": scale,
                                      "seed": 42 if seed is None else seed,
                                      "example": 0 if example is None else example})
    if config.example and args.shards != 1:
        raise ValueError("Example generation requires --shards 1")
    for batch in config.schedule:
        integer(int(batch), "schedule batch", 1, codec.MAX_BATCH)
    return config


def _unchanged(config, path, fingerprint):
    actual_path, _, actual = java._inspect(config, path)
    if actual_path != path or actual != fingerprint:
        raise ValueError("JAR/schema changed during export")


def _checked_metadata(config, batch, path, fingerprint, timeout):
    """Reuse the adapter's row-free validator/transport with an explicit deadline.

    The bounded download adapter's ordinary _checked_artifact timeout is shorter
    and fixed; do not mutate its global setting or extend its whole-row limits.
    """
    packet = codec.request(config, "metadata", batch)
    output, _ = java._execute_java(
        ["java", "-cp", str(path), "com.aliyun.odps.ivmark.engine.DataGenerator", "metadata", "--input", "-"],
        input_bytes=canonical(packet).encode("utf-8"), metadata=True, timeout=timeout)
    meta = java._validate_metadata(java._json(output), config, batch, fingerprint)
    _unchanged(config, path, fingerprint)
    return path, meta, fingerprint


def _preflight(args):
    integer(args.batches, "batches", 0, codec.MAX_BATCH)
    integer(args.shards, "shards", 1, 128)
    integer(args.workers, "workers", 1, 128)
    integer(args.timeout, "timeout", 1, MAX_TIMEOUT)
    jar = _local_path(args.jar).resolve()
    output = _local_path(args.output)
    config = _config(args, jar)
    chain = _output_parent(output, jar)
    try:
        if codec.VERSION != "generator-v6" or codec.REQUEST_VERSION != "generator-request-v2":
            raise ValueError("generate-files requires generator-v6 / generator-request-v2, not the old wire protocol")
        path, registry, fingerprint = java._inspect(config, jar)
        raw_schema = schema._SCHEMA_PATH.read_bytes()
        if sha256(raw_schema).hexdigest() != fingerprint["schema_sha256"]:
            raise ValueError("Authoritative schema changed during preflight")
        tables = tuple(registry["tables"])
        if len(tables) != 36 or set(tables) != set(schema.table_specs()):
            raise ValueError("Export requires the complete authoritative 36-table schema")
        compact = []
        for batch in range(args.batches + 1):
            checked_path, meta, checked_fp = _checked_metadata(config, batch, path, fingerprint, args.timeout)
            if checked_path != path or checked_fp != fingerprint:
                raise ValueError("JAR/schema changed during metadata preflight")
            if config.shipment_inventory and batch:
                _equal(meta["shipment_inventory_counts"][:-1],
                       compact[-1]["metadata"]["shipment_inventory_counts"], "shipment inventory metadata prefix")
            by_table = {item["table"]: item for item in meta["tables"]}
            if set(by_table) != set(tables) or len(meta["tables"]) != 36:
                raise ValueError("Metadata must describe all 36 distinct tables")
            expected = {}
            for table in tables:
                item = by_table[table]
                expected[table] = {"history_count": integer(item["history_count"], "history_count"),
                                   "snapshot_count": integer(item["count"], "count")}
            compact.append({"tables": expected, "logical_counts": meta["logical_counts"], "metadata": meta,
                            "metadata_sha256": sha256(canonical(meta).encode("utf-8")).hexdigest()})
        _unchanged(config, path, fingerprint)
        chain[-1].check()
        if _exists(chain[-1].fd, output.name):
            raise ValueError("Output was claimed during preflight")
        return config, path, fingerprint, raw_schema, tables, compact, output, chain
    except BaseException:
        for directory in reversed(chain):
            directory.close()
        raise


def _validate_lines(lines, table, action, batch):
    """CPU-only, pickleable validation; return evidence for the valid prefix."""
    operations = {"I": 0, "U": 0, "D": 0} if action == "delta" else {}
    count = 0
    for line in lines:
        try:
            if len(line) > MAX_LINE_BYTES:
                raise ValueError("DAT record exceeds the 1 MiB byte limit")
            kind, row = codec.decode_line(table, line.decode("utf-8", errors="strict"),
                                          action=action, framing="none")
            if kind not in (("I", "U", "D") if action == "delta" else ("R",)):
                raise ValueError("Control/non-business record in pure DAT output")
            if "batch_id" in row and row["batch_id"] > batch:
                raise ValueError("DAT row contains a future batch")
            if action == "delta" and kind in ("I", "U") and "batch_id" in row and row["batch_id"] != batch:
                raise ValueError("Delta afterimage does not belong to the requested batch")
        except ValueError as error:
            # UnicodeDecodeError is a ValueError too: preserve its type and args.
            return count, operations, error
        count += 1
        if operations:
            operations[kind] += 1
    return count, operations, None


class _Processes:
    """Only this invocation's children; a failed worker stops dispatch immediately."""
    def __init__(self, validators=None):
        self.validators = validators
        self.stopped = threading.Event()
        self.lock = threading.Lock()
        self.children = set()

    def start(self, argv, env):
        with self.lock:
            if self.stopped.is_set():
                raise ValueError("Export stopped after a task failure/interruption")
            process = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, shell=False, env=env)
            self.children.add(process)
            return process

    def stop(self):
        with self.lock:
            self.stopped.set()
            for process in self.children:
                if process.poll() is None:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass

    def reap(self, process):
        if process.poll() is None:
            process.kill()
        process.wait()
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None and not stream.closed:
                stream.close()
        with self.lock:
            self.children.discard(process)


def _stream(process, packet, table, action, batch, timeout, data, log, processes):
    request_bytes = canonical(packet).encode("utf-8")
    if len(request_bytes) > MAX_LINE_BYTES:
        raise ValueError("Java request exceeds 1 MiB")
    deadline = time.monotonic() + timeout
    sent = count = size = 0
    digest = sha256()
    operations = {"I": 0, "U": 0, "D": 0} if action == "delta" else {}
    pending, stderr = bytearray(), bytearray()
    lines, line_bytes, batch_started = [], 0, None

    def preserve_records():
        if lines:
            try:
                flush_records(inline=True)
            except ValueError:
                pass

    def check_running():
        if processes.stopped.is_set():
            preserve_records()
            raise ValueError("Export stopped after a task failure/interruption")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            preserve_records()
            raise ValueError("Java data call timed out")
        return remaining

    def flush_records(*, inline=False):
        nonlocal count, size, line_bytes, batch_started
        if not lines:
            return
        raw = tuple(lines)
        if inline or processes.validators is None:
            valid, counted, error = _validate_lines(raw, table, action, batch)
        else:
            check_running()
            try:
                future = processes.validators.submit(_validate_lines, raw, table, action, batch)
            except BaseException:
                preserve_records()
                raise
            try:
                while True:
                    remaining = check_running()
                    try:
                        valid, counted, error = future.result(timeout=min(remaining, 0.2))
                        break
                    except FutureTimeoutError:
                        continue
                    except BaseException:
                        preserve_records()
                        raise
                check_running()
            finally:
                future.cancel()
        payload = b"".join(raw[:valid])
        _write_all(data, payload)
        count += valid
        size += len(payload)
        digest.update(payload)
        for kind, value in counted.items():
            operations[kind] += value
        lines.clear()
        line_bytes = 0
        batch_started = None
        if error is not None:
            raise error

    def record(line):
        nonlocal line_bytes, batch_started
        if lines and line_bytes + len(line) > _VALIDATION_BYTES:
            flush_records()
        if not lines:
            batch_started = time.monotonic()
        lines.append(line)
        line_bytes += len(line)
        # A single long row gets its own batch; tiny rows also have a count cap.
        if line_bytes >= _VALIDATION_BYTES or len(lines) >= _VALIDATION_ROWS:
            flush_records()

    with selectors.DefaultSelector() as selector:
        for channel in ("stdout", "stderr"):
            stream = getattr(process, channel)
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ, channel)
        os.set_blocking(process.stdin.fileno(), False)
        selector.register(process.stdin, selectors.EVENT_WRITE, "stdin")
        while selector.get_map():
            if lines and time.monotonic() - batch_started >= 0.2:
                flush_records()
            remaining = check_running()
            try:
                events = selector.select(min(remaining, 0.2))
            except BaseException:
                preserve_records()
                raise
            for key, _ in events:
                if key.data == "stdin":
                    try:
                        sent += os.write(key.fileobj.fileno(), request_bytes[sent:sent + _READ_BYTES])
                    except BlockingIOError:
                        continue
                    except BrokenPipeError:
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                        continue
                    if sent == len(request_bytes):
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                    continue
                try:
                    block = os.read(key.fileobj.fileno(), _READ_BYTES)
                except BlockingIOError:
                    continue
                except BaseException:
                    preserve_records()
                    raise
                if not block:
                    selector.unregister(key.fileobj)
                    if key.data == "stdout":
                        flush_records()
                    continue
                if key.data == "stderr":
                    accepted = block[:MAX_STDERR_BYTES - len(stderr)]
                    try:
                        _write_all(log, accepted)
                    except BaseException:
                        preserve_records()
                        raise
                    stderr.extend(accepted)
                    if len(accepted) != len(block):
                        flush_records()
                        raise ValueError("Java stderr exceeds the 1 MiB evidence limit")
                    continue
                parts = block.split(b"\n")
                tail = parts.pop()
                for part in parts:
                    if len(pending) + len(part) + 1 > MAX_LINE_BYTES:
                        flush_records()
                        raise ValueError("DAT record exceeds the 1 MiB byte limit")
                    line = b"".join((pending, part, b"\n")) if pending else part + b"\n"
                    record(line)
                    pending.clear()
                pending.extend(tail)
                if len(pending) > MAX_LINE_BYTES:
                    flush_records()
                    raise ValueError("DAT record exceeds the 1 MiB byte limit")
        flush_records()
        process.wait(timeout=max(0.001, deadline - time.monotonic()))
    if time.monotonic() > deadline:
        raise ValueError("Java data call timed out")
    if process.returncode != 0 or sent != len(request_bytes):
        raise ValueError("Java failed or did not consume the request (exit %s)" % process.returncode)
    if pending:
        # Retain the truncated bytes as failure evidence, but never publish them.
        _write_all(data, pending)
        raise ValueError("Truncated DAT record: missing final LF")
    receipt = codec.validate_completion(stderr.decode("utf-8", errors="strict"), packet, count)
    return {"physical_count": count, "data_bytes": size, "file_sha256": digest.hexdigest(),
            "physical_operations": operations, "receipt": receipt,
            "request_sha256": sha256(request_bytes).hexdigest()}


_LARGE_HISTORY_TABLES = frozenset({
    "s_inventory", "s_purchase", "s_purchase_lineitem",
    "s_catalog_order", "s_catalog_order_lineitem",
    "s_web_order", "s_web_order_lineitem",
})


def _table_shards(action, table, max_shards, adaptive=False):
    if not adaptive or (action == "history" and table in _LARGE_HISTORY_TABLES):
        return max_shards
    return 1


def _filename(table, shards, shard):
    suffix = "" if shards == 1 else ".part-%05d-of-%05d" % (shard + 1, shards)
    return table + suffix + ".dat"


def _task(entry, config, path, fingerprint, stage, logs, args, processes):
    process = None
    data = log = None
    try:
        table_shards = entry.get("shards", args.shards)
        packet = codec.request(config, entry["action"], entry["batch_id"], table=entry["table"],
                                shards=table_shards, shard=entry["shard"], framing="none")
        data = stage.create(entry["filename"] + ".partial")
        log = logs.create(entry["log_name"])
        env = dict(os.environ)
        for name in ("odps_stage_reducer_id", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "CLASSPATH"):
            env.pop(name, None)
        process = processes.start(["java", "-XX:ActiveProcessorCount=1", "-cp", str(path),
                                   "com.aliyun.odps.ivmark.engine.DataGenerator", entry["action"], "--input", "-"], env)
        result = _stream(process, packet, entry["table"], entry["action"], entry["batch_id"],
                         args.timeout, data, log, processes)
        if table_shards == 1 and entry["action"] == "history" and result["physical_count"] != entry["expected_history_count"]:
            raise ValueError("History count does not match metadata: " + entry["table"])
        _unchanged(config, path, fingerprint)
        _sync(data)
        _sync(log)
        logs.check_file(entry["log_name"], log.fileno())
        os.fsync(logs.fd)
        partial = entry["filename"] + ".partial"
        # Close the writer successfully before publication, retaining a read-only
        # inode witness so a replaced/symlinked partial cannot be promoted.
        fd = os.open(partial, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=stage.fd)
        with os.fdopen(fd, "rb", buffering=0) as witness:
            if _identity(os.fstat(fd)) != _identity(os.fstat(data.fileno())):
                raise ValueError("Partial inode changed before writer close")
            data.close()
            data = None
            log.close()
            log = None
            if processes.stopped.is_set():
                raise ValueError("Export stopped before file publication")
            stage.publish(partial, entry["filename"], witness, result["data_bytes"])
        return result
    except BaseException:
        processes.stop()
        raise
    finally:
        if process is not None:
            processes.reap(process)
        cleanup_error = None
        for stream in (data, log):
            if stream is not None and not stream.closed:
                try:
                    try:
                        _sync(stream)
                    finally:
                        stream.close()
                except BaseException as error:
                    processes.stop()
                    if cleanup_error is None:
                        cleanup_error = error
        if processes.stopped.is_set():
            for directory in (stage, logs):
                try:
                    os.fsync(directory.fd)
                except BaseException as error:
                    if cleanup_error is None:
                        cleanup_error = error
        if cleanup_error is not None:
            raise cleanup_error


def _sync(stream):
    stream.flush()
    os.fsync(stream.fileno())


def _execute_stage(phase, config, path, fingerprint, stage, logs, args, processes, control, *, reuse=None):
    entries = phase["files"]
    pending = {}
    cursor = 0
    executor = ThreadPoolExecutor(max_workers=min(args.workers, len(entries)))

    def collect(future, index):
        entry = entries[index]
        try:
            entry.update(future.result())
            entry["status"] = "COMPLETE"
        except BaseException as exc:
            entry.update(status="FAILED", error_type=type(exc).__name__, error=str(exc)[:2000])
            processes.stop()
            return exc
        return None

    try:
        while cursor < len(entries) or pending:
            while cursor < len(entries) and len(pending) < args.workers:
                with processes.lock:
                    if processes.stopped.is_set():
                        break
                    if reuse is None:
                        future = executor.submit(_task, entries[cursor], config, path, fingerprint,
                                                 stage, logs, args, processes)
                    else:
                        future = executor.submit(reuse.copy, entries[cursor], stage, logs, processes)
                    pending[future] = cursor
                    cursor += 1
            if not pending:
                raise ValueError("Export stopped before all tasks were submitted")
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            error = None
            for future in completed:
                failure = collect(future, pending.pop(future))
                error = error or failure
            control.json(phase["name"] + ".json", phase)
            if error is not None:
                raise ValueError("Generation task failed: " + str(error)) from error
            if processes.stopped.is_set():
                raise ValueError("Export stopped after a worker failure")
    except BaseException:
        processes.stop()
        executor.shutdown(wait=True, cancel_futures=True)
        for future, index in pending.items():
            collect(future, index)
        raise
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
    sums = {table: {"physical_count": 0, "data_bytes": 0, "physical_operations": {"I": 0, "U": 0, "D": 0}}
            for table in phase["expected"]["tables"]}
    for entry in entries:
        total = sums[entry["table"]]
        total["physical_count"] += entry["physical_count"]
        total["data_bytes"] += entry["data_bytes"]
        for kind, value in entry["physical_operations"].items():
            total["physical_operations"][kind] += value
    if phase["action"] == "history":
        for table, total in sums.items():
            if total["physical_count"] != phase["expected"]["tables"][table]["history_count"]:
                raise ValueError("History shard sum does not match metadata: " + table)
    elif config.shipment_inventory:
        inserts = shipment_inventory_insert_count(sums["s_inventory"]["physical_operations"])
        _equal(inserts, phase["expected"]["metadata"]["shipment_inventory_counts"][-1],
               "shipment inventory delta count")
    phase["totals"] = sums


def run(args):
    """Accept parsed options; return success or reject with retained failure evidence."""
    defaults = {"shards": 1, "adaptive_shards": True, "workers": 1, "timeout": MAX_TIMEOUT}
    options = {name: getattr(args, name, None) for name in
               ("jar", "config", "scale", "seed", "example", "batches", "output", "reuse_history", *defaults)}
    for name, value in defaults.items():
        if options[name] is None:
            options[name] = value
    args = SimpleNamespace(**options)
    if args.jar is None or args.output is None:
        raise ValueError("Explicit --jar and --output are required")
    chain = []
    directories = []
    root = control = phase = stage = manifest = reuse = None
    processes = _Processes()
    try:
        config, path, fingerprint, raw_schema, tables, metadata, output, chain = _preflight(args)
        if args.reuse_history is not None:
            reuse = _HistorySource(args.reuse_history, config, fingerprint, args.shards, metadata[0])
        if args.workers > 1 and (reuse is None or args.batches):
            processes.validators = ProcessPoolExecutor(
                max_workers=args.workers, mp_context=multiprocessing.get_context("spawn"))
        adaptive = bool(args.adaptive_shards)
        phase_table_shards = {
            ("history" if b == 0 else "batch_%04d" % b): {
                t: _table_shards("history" if b == 0 else "delta", t, args.shards, adaptive) for t in tables
            }
            for b in range(args.batches + 1)
        }
        planned = sum(s for mapping in phase_table_shards.values() for s in mapping.values())
        print("Local DAT export: %s; scale=%d; %d files; shards=%d%s; workers=%d; %s + %d delta batches" %
              ("example=" + str(config.example) if config.example else "full domain (unverified)",
               config.scale, planned, args.shards, " (adaptive-v1)" if adaptive else "", args.workers,
               "reused history" if reuse is not None else "history", args.batches), flush=True)
        root = chain[-1].mkdir(output.name)
        directories.append(root)
        control = root.mkdir(".control")
        directories.append(control)
        logs = root.mkdir(".logs")
        directories.append(logs)
        public_config = config.to_dict()
        config_hash = sha256(canonical(public_config).encode("utf-8")).hexdigest()
        manifest = {"manifest_version": "generator-files-v2", "status": "RUNNING", "run_id": uuid4().hex,
                    "artifact_sha256": fingerprint["jar_sha256"], "artifact_fingerprint": fingerprint,
                    "schema_sha256": fingerprint["schema_sha256"],
                    "generator_version": codec.VERSION, "request_version": codec.REQUEST_VERSION,
                    "data_format": codec.DATA_FORMAT, "config_sha256": config_hash,
                    "scale": config.scale, "seed": config.seed, "example": config.example,
                    "batches": args.batches, "shards": args.shards, "workers": args.workers,
                    "timeout_seconds": args.timeout, "planned_dat_files": planned, "phases": [],
                    "started_at": _now(), "finished_at": None,
                    "business_coverage_verified": False, "cloud_executed": False}
        if adaptive:
            manifest["sharding_mode"] = "adaptive-v1"
            manifest["phase_table_shards"] = phase_table_shards
        root.json("manifest.json", manifest)
        root.json("config.json", public_config)
        root.write("schema.json", raw_schema)
        root.frozen_files = {name: root.files[name] for name in ("config.json", "schema.json")}
        for batch in range(args.batches + 1):
            name = "history" if batch == 0 else "batch_%04d" % batch
            action = "history" if batch == 0 else "delta"
            stage = root.mkdir(name)
            entries = []
            for table in tables:
                tshards = phase_table_shards[name][table]
                for shard in range(tshards):
                    filename = _filename(table, tshards, shard)
                    log_name = name + "." + filename + ".stderr"
                    packet = codec.request(config, action, batch, table=table, shards=tshards,
                                            shard=shard, framing="none")
                    request_hash = sha256(canonical(packet).encode("utf-8")).hexdigest()
                    entry = {"table": table, "shard": shard, "action": action, "batch_id": batch,
                             "filename": filename, "path": name + "/" + filename,
                             "log_name": log_name, "diagnostics": ".logs/" + log_name, "status": "PLANNED",
                             "expected_history_count": metadata[batch]["tables"][table]["history_count"],
                             "request_sha256": request_hash}
                    if adaptive:
                        entry["shards"] = tshards
                    entries.append(entry)
            phase = {"name": name, "status": "RUNNING", "run_id": manifest["run_id"], "action": action,
                     "batch_id": batch, "config_sha256": config_hash, "artifact_sha256": fingerprint["jar_sha256"],
                     "planned_dat_files": len(entries), "expected": metadata[batch], "files": entries}
            manifest["phases"].append({"name": name, "control": ".control/" + name + ".json",
                                       "status": "RUNNING", "sha256": None})
            root.json("manifest.json", manifest)
            control.json(name + ".json", phase)
            _execute_stage(phase, config, path, fingerprint, stage, logs, args, processes, control,
                           reuse=reuse if batch == 0 else None)
            if batch == 0 and reuse is not None:
                reuse.check()
                reuse.close()
                reuse = None
            _unchanged(config, path, fingerprint)
            phase.update(status="COMPLETE", finished_at=_now())
            phase_hash = control.json(name + ".json", phase)
            manifest["phases"][-1].update(status="COMPLETE", sha256=phase_hash)
            root.json("manifest.json", manifest)
            stage.close()
            stage = None
            phase = None
        _unchanged(config, path, fingerprint)
        manifest.update(status="COMPLETE", finished_at=_now())
        root.json("manifest.json", manifest)
        return 0
    except BaseException as exc:
        processes.stop()
        interrupted = isinstance(exc, (KeyboardInterrupt, SystemExit))
        if manifest is not None:
            manifest.update(status="INTERRUPTED" if interrupted else "FAILED", finished_at=_now(),
                            error_type=type(exc).__name__, error=str(exc)[:2000])
            try:
                if phase is not None:
                    phase.update(status=manifest["status"], error_type=type(exc).__name__, error=str(exc)[:2000])
                    phase_hash = control.json(phase["name"] + ".json", phase)
                    manifest["phases"][-1].update(status=manifest["status"], sha256=phase_hash)
                root.json("manifest.json", manifest)
            except Exception as journal_error:
                # Do not repair or overwrite an unowned journal. Its previous state
                # is non-COMPLETE; stdout never advertises successful publication.
                print("Unable to publish failure journal: " + str(journal_error), flush=True)
        if interrupted:
            raise
        raise ValueError("Local DAT export rejected: " + str(exc)) from exc
    finally:
        try:
            if processes.validators is not None:
                if processes.stopped.is_set():
                    # Python 3.10 has no public ProcessPoolExecutor termination API.
                    for worker in list(processes.validators._processes.values()):
                        if worker.is_alive():
                            worker.kill()
                processes.validators.shutdown(wait=True, cancel_futures=True)
        finally:
            if stage is not None:
                stage.close()
            if reuse is not None:
                reuse.close()
            for directory in reversed(directories + chain):
                directory.close()


def _read_chain(path):
    chain = []
    try:
        current = _Directory(os.open("/", _DIRECTORY), Path("/"))
        chain.append(current)
        for name in path.parts[1:]:
            fd = os.open(name, _DIRECTORY, dir_fd=current.fd)
            current = _Directory(fd, current.path / name, current, name)
            chain.append(current)
        current.check()
        return chain
    except BaseException:
        for directory in reversed(chain):
            directory.close()
        raise


def _input_file(directory, name):
    directory.check()
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory.fd)
    try:
        info = directory.check_file(name, fd)
        if info.st_nlink != 1:
            raise ValueError("Input must be a regular unlinked file: " + name)
        return os.fdopen(fd, "rb"), _signature(info)
    except BaseException:
        os.close(fd)
        raise


def _input_unchanged(directory, name, stream, signature):
    if _signature(directory.check_file(name, stream.fileno())) != signature:
        raise ValueError("Input changed while reading: " + name)


def _read_json(directory, name, *, limit=MAX_LINE_BYTES):
    stream, signature = _input_file(directory, name)
    with stream:
        if signature[2] > limit:
            raise ValueError("Input JSON exceeds bounded descriptor limit: " + name)
        payload = stream.read(signature[2] + 1)
        if len(payload) > limit:
            raise ValueError("Input JSON exceeds bounded descriptor limit: " + name)
        value = java._json(payload.decode("utf-8", errors="strict"))
        _input_unchanged(directory, name, stream, signature)
    if directory.name != ".logs":
        directory.frozen_files[name] = signature
    return value, sha256(payload).hexdigest()


def _fields(value, fields, label):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError("Missing or undeclared " + label + " fields")


def _sha_value(value):
    if type(value) is not str or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("Invalid SHA-256 binding")
    return value


def _equal(actual, expected, label):
    if canonical(actual) != canonical(expected):
        raise ValueError("Conflicting " + label)


def _records(stream, table, action):
    while True:
        line = stream.readline(MAX_LINE_BYTES + 1)
        if not line:
            return
        if len(line) > MAX_LINE_BYTES:
            raise ValueError("DAT record exceeds the 1 MiB byte limit")
        kind, row = codec.decode_line(table, line, action=action, framing="none")
        yield line, kind, row


def iter_file_records(path, table, action):
    schema._spec(table)
    codec._layout(action, "none")
    path = _local_path(path)
    chain = _read_chain(path.parent)
    try:
        stream, signature = _input_file(chain[-1], path.name)
        with stream:
            for _, kind, row in _records(stream, table, action):
                yield kind, row
            _input_unchanged(chain[-1], path.name, stream, signature)
    finally:
        for directory in reversed(chain):
            directory.close()


_HISTORY_COPY_BYTES = 1024 * 1024
# At B0 these fields describe CDC scope/plan, not the history bytes. Both
# metadata packets are still validated against their own full configs.
_CDC_HISTORY_METADATA = {"selected_groups", "plan_cost", "shipment_inventory_counts"}


def _history_blocks(stream, size, processes):
    while True:
        if processes.stopped.is_set():
            raise ValueError("Export stopped during history reuse")
        block = stream.read(min(_HISTORY_COPY_BYTES, size + 1))
        if not block:
            break
        size -= len(block)
        if size < 0:
            raise ValueError("History file grew beyond its frozen size")
        yield block
    if size:
        raise ValueError("History file is shorter than its frozen size")


def _check_history_bytes(stream, entry, processes):
    digest, count, last = sha256(), 0, b""
    for block in _history_blocks(stream, entry["data_bytes"], processes):
        digest.update(block)
        count += block.count(b"\n")
        last = block[-1:]
    _equal(digest.hexdigest(), entry["file_sha256"], "frozen history SHA-256: " + entry["filename"])
    _equal(count, entry["physical_count"], "frozen history row count: " + entry["filename"])
    if last not in (b"", b"\n"):
        raise ValueError("Frozen history record is missing its final LF: " + entry["filename"])


class _HistorySource:
    """Own the inspected source descriptors until the independent B0 is copied."""
    def __init__(self, directory, config, fingerprint, shards, expected):
        self.config, self.fingerprint, self.shards = config, fingerprint, shards
        self.expected = expected
        self.files = {}
        self.directories = []
        _inspect_export(directory, reuse=self)

    def check(self):
        self.control.check()
        self.stage.check()
        _equal(sorted(os.listdir(self.stage.fd)), sorted(self.files), "frozen history file set")
        for name, (_, signature) in self.files.items():
            info = os.stat(name, dir_fd=self.stage.fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or _signature(info) != signature:
                raise ValueError("Frozen history file identity changed: " + name)

    def close(self):
        for directory in reversed(self.directories):
            directory.close()
        self.directories.clear()

    def copy(self, entry, stage, logs, processes):
        filename = entry["filename"]
        source, frozen_signature = self.files[filename]
        partial = filename + ".partial"
        try:
            stream, signature = _input_file(self.stage, filename)
            with stream:
                _equal(signature, frozen_signature, "frozen history file identity: " + filename)
                _check_history_bytes(stream, source, processes)
                _input_unchanged(self.stage, filename, stream, signature)
                stream.seek(0)
                with stage.create(partial) as data:
                    for block in _history_blocks(stream, source["data_bytes"], processes):
                        _write_all(data, block)
                    _sync(data)
                    written = _signature(stage.check_file(partial, data.fileno()))
                    witness, copied_signature = _input_file(stage, partial)
                    with witness:
                        _equal(copied_signature, written, "copied history file identity: " + filename)
                        data.close()
                        _check_history_bytes(witness, source, processes)
                        _input_unchanged(stage, partial, witness, copied_signature)
                        _input_unchanged(self.stage, filename, stream, signature)
                        self.control.check()
                        packet = codec.request(self.config, "history", 0, table=entry["table"],
                                               shards=self.shards, shard=entry["shard"], framing="none")
                        receipt = codec.completion(packet, source["physical_count"])
                        _equal(receipt["request_sha256"], entry["request_sha256"], "reused history request hash")
                        logs.json(entry["log_name"], receipt)
                        if processes.stopped.is_set():
                            raise ValueError("Export stopped before history file publication")
                        _input_unchanged(stage, partial, witness, copied_signature)
                        # Publication only links/unlinks the *new* partial within
                        # its own directory, never sharing an inode with source.
                        stage.publish(partial, filename, witness, source["data_bytes"])
            return {"physical_count": source["physical_count"], "data_bytes": source["data_bytes"],
                    "file_sha256": source["file_sha256"], "physical_operations": {}, "receipt": receipt,
                    "request_sha256": receipt["request_sha256"]}
        except BaseException:
            processes.stop()
            raise


def verify_export(directory, *, checksum_only=True):
    return _inspect_export(directory, checksum_only=checksum_only)


def _inspect_export(directory, *, reuse=None, checksum_only=False):
    chain = _read_chain(_local_path(directory))
    root = chain[-1]
    opened = []
    try:
        manifest, _ = _read_json(root, "manifest.json")
        manifest_keys = {"manifest_version", "status", "run_id", "artifact_sha256", "artifact_fingerprint",
                         "schema_sha256", "generator_version", "request_version", "data_format", "config_sha256",
                         "scale", "seed", "example", "batches", "shards", "workers", "timeout_seconds",
                         "planned_dat_files", "phases", "started_at", "finished_at",
                         "business_coverage_verified", "cloud_executed"}
        if "sharding_mode" in manifest or "phase_table_shards" in manifest:
            manifest_keys |= {"sharding_mode", "phase_table_shards"}
        _fields(manifest, manifest_keys, "manifest")
        if manifest["manifest_version"] != "generator-files-v2" or manifest["status"] != "COMPLETE":
            raise ValueError("Expected COMPLETE generator-files-v2; old exports are not accepted")
        for field in ("run_id", "started_at", "finished_at"):
            if type(manifest[field]) is not str or not manifest[field]:
                raise ValueError("Missing completed export identity/time")
        _equal(manifest["business_coverage_verified"], False, "business verification claim")
        _equal(manifest["cloud_executed"], False, "cloud execution claim")
        batches = integer(manifest["batches"], "batches", 0, codec.MAX_BATCH)
        shards = integer(manifest["shards"], "shards", 1, 128)
        integer(manifest["workers"], "workers", 1, 128)
        integer(manifest["timeout_seconds"], "timeout", 1, MAX_TIMEOUT)
        adaptive = manifest.get("sharding_mode") == "adaptive-v1"
        if "sharding_mode" in manifest and not adaptive:
            raise ValueError("Unknown sharding_mode: " + str(manifest["sharding_mode"]))
        tables = tuple(schema.table_specs())
        phase_names = ["history"] + ["batch_%04d" % b for b in range(1, batches + 1)]
        if adaptive:
            phase_table_shards = manifest.get("phase_table_shards")
            if type(phase_table_shards) is not dict or set(phase_table_shards) != set(phase_names):
                raise ValueError("Invalid adaptive phase_table_shards")
            for pname in phase_names:
                paction = "history" if pname == "history" else "delta"
                if type(phase_table_shards[pname]) is not dict or set(phase_table_shards[pname]) != set(tables):
                    raise ValueError("Invalid adaptive table shards for phase: " + pname)
                for t in tables:
                    _equal(phase_table_shards[pname][t], _table_shards(paction, t, shards, True),
                           f"adaptive shards {pname}/{t}")
        else:
            phase_table_shards = {pname: {t: shards for t in tables} for pname in phase_names}
        planned = sum(s for mapping in phase_table_shards.values() for s in mapping.values())
        _equal(manifest["planned_dat_files"], planned, "file coverage")
        raw_config, _ = _read_json(root, "config.json")
        config = DataConfig.from_dict(raw_config)
        _equal(raw_config, config.to_dict(), "canonical public config")
        config_hash = sha256(canonical(raw_config).encode("utf-8")).hexdigest()
        _equal(manifest["config_sha256"], config_hash, "config hash")
        for name in ("scale", "seed", "example"):
            _equal(manifest[name], getattr(config, name), "config " + name)
        if config.example and shards != 1:
            raise ValueError("Example cannot be sharded")
        stream, signature = _input_file(root, "schema.json")
        with stream:
            raw_schema = stream.read(4 * MAX_LINE_BYTES + 1)
            _input_unchanged(root, "schema.json", stream, signature)
        if raw_schema != schema._SCHEMA_PATH.read_bytes():
            raise ValueError("Export schema differs from the authoritative schema")
        root.frozen_files["schema.json"] = signature
        schema_hash = sha256(raw_schema).hexdigest()
        _equal(manifest["schema_sha256"], schema_hash, "schema hash")
        fingerprint = manifest["artifact_fingerprint"]
        hash_fields = {"jar_sha256", "schema_sha256", "generator_class_sha256", "direct_generator_class_sha256",
                       "plan_class_sha256", "row_class_sha256", "return_selection_class_sha256"}
        _fields(fingerprint, hash_fields | {"schema_version", "generator_version", "generation_version"}, "artifact")
        for name in hash_fields:
            _sha_value(fingerprint[name])
        _equal(fingerprint["jar_sha256"], manifest["artifact_sha256"], "JAR hash")
        _equal(fingerprint["schema_sha256"], schema_hash, "artifact schema")
        for name, value in {"schema_version": "ods_v2.0", "generation_version": "native-row-v4",
                            "generator_version": codec.VERSION}.items():
            _equal(fingerprint[name], value, "artifact version")
        for name, value in {"generator_version": codec.VERSION, "request_version": codec.REQUEST_VERSION,
                            "data_format": codec.DATA_FORMAT}.items():
            _equal(manifest[name], value, "generator contract")
        if reuse is not None:
            _equal(fingerprint, reuse.fingerprint, "history reuse artifact fingerprint")
            _equal(shards, reuse.shards, "history reuse shard count")
            for field in ("scale", "seed", "example"):
                _equal(getattr(config, field), getattr(reuse.config, field), "history reuse " + field)
        tables = tuple(schema.table_specs())
        phase_names = ["history"] + ["batch_%04d" % b for b in range(1, batches + 1)]
        _equal(sorted(os.listdir(root.fd)), sorted(["manifest.json", "config.json", "schema.json",
                                                   ".control", ".logs", *phase_names]), "root file set")
        for name in (".control", ".logs"):
            fd = os.open(name, _DIRECTORY, dir_fd=root.fd)
            opened.append(_Directory(fd, root.path / name, root, name))
        control, logs = opened
        _equal(sorted(os.listdir(control.fd)), sorted(n + ".json" for n in phase_names), "phase control coverage")
        phases = manifest["phases"]
        if type(phases) is not list or len(phases) != batches + 1:
            raise ValueError("Missing or duplicate phase declarations")
        verified_files = total_bytes = total_records = 0
        reports = []
        history_counts = business_counts = previous_counts = None
        shipment_counts = [0]
        for batch, (name, ref) in enumerate(zip(phase_names, phases)):
            action = "history" if batch == 0 else "delta"
            _fields(ref, {"name", "control", "status", "sha256"}, "phase reference")
            _equal({k: ref[k] for k in ("name", "control", "status")},
                   {"name": name, "control": ".control/" + name + ".json", "status": "COMPLETE"}, "phase reference")
            phase, phase_hash = _read_json(control, name + ".json", limit=32 * MAX_LINE_BYTES)
            _equal(phase_hash, _sha_value(ref["sha256"]), "phase hash")
            _fields(phase, {"name", "status", "run_id", "action", "batch_id", "config_sha256", "artifact_sha256",
                            "planned_dat_files", "expected", "files", "totals", "finished_at"}, "phase")
            phase_planned = sum(phase_table_shards[name].values())
            for key, value in {"name": name, "status": "COMPLETE", "run_id": manifest["run_id"], "action": action,
                               "batch_id": batch, "config_sha256": config_hash,
                               "artifact_sha256": fingerprint["jar_sha256"], "planned_dat_files": phase_planned}.items():
                _equal(phase[key], value, "phase " + key)
            if type(phase["finished_at"]) is not str or not phase["finished_at"]:
                raise ValueError("Missing phase completion time")
            expected = phase["expected"]
            _fields(expected, {"tables", "logical_counts", "metadata", "metadata_sha256"}, "metadata evidence")
            meta = java._validate_metadata(expected["metadata"], config, batch, fingerprint)
            _equal(expected["metadata_sha256"], sha256(canonical(meta).encode("utf-8")).hexdigest(), "metadata hash")
            _equal(expected["logical_counts"], meta["logical_counts"], "logical budget")
            by_table = {item["table"]: item for item in meta["tables"]}
            frozen_history = {t: by_table[t]["history_count"] for t in tables}
            if batch == 0:
                history_counts = frozen_history
                business_counts = meta["history_business_counts"]
            else:
                _equal(frozen_history, history_counts, "frozen history counts")
                _equal(meta["history_business_counts"], business_counts, "frozen business denominators")
            expected_counts = {t: {"history_count": by_table[t]["history_count"],
                                   "snapshot_count": by_table[t]["count"]} for t in tables}
            _equal(expected["tables"], expected_counts, "metadata counts")
            if reuse is not None and batch == 0:
                def history_metadata(value):
                    return {k: v for k, v in value.items() if k not in _CDC_HISTORY_METADATA}
                _equal(history_metadata(meta), history_metadata(reuse.expected["metadata"]),
                       "history reuse metadata")
            entries = phase["files"]
            if type(entries) is not list or len(entries) != phase_planned:
                raise ValueError("Missing or duplicate file declarations")
            fd = os.open(name, _DIRECTORY, dir_fd=root.fd)
            stage = _Directory(fd, root.path / name, root, name)
            opened.append(stage)
            wanted = {_filename(t, phase_table_shards[name][t], s) for t in tables for s in range(phase_table_shards[name][t])}
            _equal(sorted(os.listdir(stage.fd)), sorted(wanted), "DAT file coverage/partial evidence")
            seen = set()
            sums = {t: {"physical_count": 0, "data_bytes": 0, "physical_operations": {"I": 0, "U": 0, "D": 0}}
                    for t in tables}
            for entry in entries:
                entry_keys = {"table", "shard", "action", "batch_id", "filename", "path", "log_name", "diagnostics",
                              "status", "expected_history_count", "request_sha256", "physical_count", "data_bytes",
                              "file_sha256", "physical_operations", "receipt"}
                if adaptive:
                    entry_keys.add("shards")
                _fields(entry, entry_keys, "file evidence")
                table = entry["table"]
                if type(table) is not str or table not in sums:
                    raise ValueError("Unknown table declaration")
                tshards = phase_table_shards[name][table]
                if adaptive:
                    _equal(entry["shards"], tshards, "file shards")
                shard = integer(entry["shard"], "shard", 0, tshards - 1)
                if (table, shard) in seen:
                    raise ValueError("Duplicate table/shard declaration")
                seen.add((table, shard))
                filename = _filename(table, tshards, shard)
                log_name = name + "." + filename + ".stderr"
                for key, value in {"filename": filename, "path": name + "/" + filename, "action": action,
                                   "batch_id": batch, "log_name": log_name, "diagnostics": ".logs/" + log_name,
                                   "status": "COMPLETE", "expected_history_count": by_table[table]["history_count"]}.items():
                    _equal(entry[key], value, "file " + key)
                packet = codec.request(config, action, batch, table=table, shards=tshards, shard=shard)
                _equal(entry["request_sha256"], sha256(canonical(packet).encode("utf-8")).hexdigest(), "request hash")
                if reuse is None and checksum_only:
                    count = integer(entry["physical_count"], "physical_count")
                    operations = entry["physical_operations"]
                    _fields(operations, "IUD" if batch else (), "physical operations")
                    if batch:
                        _equal(sum(integer(value, "operation count") for value in operations.values()),
                               count, "physical operation count")
                    stream, signature = _input_file(stage, filename)
                    size = 0
                    digest = sha256()
                    with stream:
                        while True:
                            chunk = stream.read(1024 * 1024)
                            if not chunk:
                                break
                            size += len(chunk)
                            digest.update(chunk)
                        _input_unchanged(stage, filename, stream, signature)
                    _equal(size, entry["data_bytes"], "file data_bytes")
                    _equal(digest.hexdigest(), entry["file_sha256"], "file file_sha256")
                elif reuse is None:
                    stream, signature = _input_file(stage, filename)
                    count = size = 0
                    digest = sha256()
                    operations = {"I": 0, "U": 0, "D": 0} if action == "delta" else {}
                    with stream:
                        for line, kind, row in _records(stream, table, action):
                            if "batch_id" in row and row["batch_id"] > batch:
                                raise ValueError("Future batch in DAT")
                            if action == "delta" and kind in ("I", "U") and "batch_id" in row and row["batch_id"] != batch:
                                raise ValueError("Delta afterimage batch mismatch")
                            count += 1
                            size += len(line)
                            digest.update(line)
                            if operations:
                                operations[kind] += 1
                        _input_unchanged(stage, filename, stream, signature)
                    for key, value in {"physical_count": count, "data_bytes": size, "file_sha256": digest.hexdigest(),
                                       "physical_operations": operations}.items():
                        _equal(entry[key], value, "file " + key)
                else:
                    # Admit the complete source journal, but don't rescan old
                    # delta bytes. Each reused history shard is hashed at copy.
                    count = integer(entry["physical_count"], "physical_count")
                    size = integer(entry["data_bytes"], "data_bytes")
                    _sha_value(entry["file_sha256"])
                    operations = entry["physical_operations"]
                    _fields(operations, "IUD" if batch else (), "physical operations")
                    if batch:
                        _equal(sum(integer(value, "operation count") for value in operations.values()),
                               count, "physical operation count")
                    stream, signature = _input_file(stage, filename)
                    with stream:
                        _equal(signature[2], size, "frozen DAT size: " + filename)
                    if batch == 0:
                        reuse.files[filename] = (entry, signature)
                receipt, _ = _read_json(logs, log_name)
                checked = codec.validate_completion(canonical(receipt), packet, count)
                _equal(entry["receipt"], checked, "stderr receipt")
                sums[table]["physical_count"] += count
                sums[table]["data_bytes"] += size
                for kind, value in operations.items():
                    sums[table]["physical_operations"][kind] += value
                verified_files += 1
                total_bytes += size
                total_records += count
            _equal(phase["totals"], sums, "phase totals")
            if config.shipment_inventory and batch:
                shipment_counts.append(shipment_inventory_insert_count(sums["s_inventory"]["physical_operations"]))
                _equal(meta["shipment_inventory_counts"], shipment_counts, "shipment inventory delta counts")
            for table in tables:
                if batch == 0:
                    _equal(sums[table]["physical_count"], by_table[table]["history_count"], "history metadata count")
                else:
                    operations = sums[table]["physical_operations"]
                    _equal(by_table[table]["count"], previous_counts[table] + operations["I"] - operations["D"],
                           "snapshot count arithmetic")
            previous_counts = {t: by_table[t]["count"] for t in tables}
            reports.append({"name": name, "files": len(entries), "records": sum(v["physical_count"] for v in sums.values())})
            if reuse is not None and batch == 0:
                reuse.stage = stage
            else:
                stage.close()
                opened.pop()
        with os.scandir(logs.fd) as entries:
            _equal(sum(1 for _ in entries), planned, "stderr coverage")
        _equal(verified_files, planned, "complete file coverage")
        root.check()
        control.check()
        logs.check()
        if reuse is not None:
            reuse.control = control
            reuse.check()
            # Keep the source's directory ancestry open through the copy.
            reuse.directories = chain + opened
            opened = chain = []
            return
        return {"manifest_version": "generator-files-v2", "integrity_verified": True, "business_verified": False,
                "full_pk_verified": False, "full_fk_verified": False, "jar_reexecuted": False,
                "artifact_sha256": fingerprint["jar_sha256"], "config_sha256": config_hash,
                "files": verified_files, "records": total_records, "bytes": total_bytes, "phases": reports}
    finally:
        for item in reversed(opened + chain):
            item.close()
