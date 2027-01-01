# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Local export integrity and bounded source/workload verification."""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
from uuid import uuid4


def _json(path):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("Duplicate JSON key: " + key)
            value[key] = item
        return value

    def invalid(value):
        raise ValueError("Non-finite JSON value: " + value)

    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1024 * 1024:
        raise ValueError("Expected a bounded, ordinary JSON file: " + str(path))
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique, parse_constant=invalid)


@contextmanager
def _parent(path):
    path = Path(path)
    if ".." in path.parts or not path.name:
        raise ValueError("Output must have an unambiguous new name")
    path = Path(os.path.abspath(path))
    descriptor = os.open(path.anchor, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in path.parent.parts[1:]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=descriptor)
            os.close(descriptor)
            descriptor = child
            for marker in (".git", "manifest.json", ".namespace.lock", ".control", "READY"):
                try:
                    os.stat(marker, dir_fd=descriptor, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                raise ValueError("Output must be outside source and existing experiment namespaces")
        yield descriptor, path.name
    finally:
        os.close(descriptor)


def write_description(path, document):
    with _parent(path) as (parent, name):
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=parent)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(document)
            stream.flush()
            os.fsync(stream.fileno())
        os.fsync(parent)


@contextmanager
def _report_directory(path):
    with _parent(path) as (parent, name):
        os.mkdir(name, mode=0o700, dir_fd=parent)
        descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        os.fsync(parent)
    try:
        yield descriptor
    finally:
        os.close(descriptor)


def _save(descriptor, report, previous=None):
    if previous is not None:
        current = os.stat("report.json", dir_fd=descriptor, follow_symlinks=False)
        signature = (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns, current.st_ctime_ns)
        if not stat.S_ISREG(current.st_mode) or current.st_nlink != 1 or signature != previous:
            raise ValueError("Verification report ownership changed")
    name = ".report." + uuid4().hex + ".tmp"
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=descriptor)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    if previous is None:
        os.link(name, "report.json", src_dir_fd=descriptor, dst_dir_fd=descriptor, follow_symlinks=False)
        os.unlink(name, dir_fd=descriptor)
    else:
        os.replace(name, "report.json", src_dir_fd=descriptor, dst_dir_fd=descriptor)
    os.fsync(descriptor)
    current = os.stat("report.json", dir_fd=descriptor, follow_symlinks=False)
    return (current.st_dev, current.st_ino, current.st_size, current.st_mtime_ns, current.st_ctime_ns)


def _rows(root, phase, action):
    from ivmark.data import codec, java, schema

    consumed = 0
    result = {}
    for table in schema.table_specs():
        path = root / phase / (table + ".dat")
        if path.is_symlink():
            raise ValueError("Deep verification rejects linked data files")
        result[table] = []
        with path.open("rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError("Expected an ordinary DAT file")
            while line := stream.readline(codec.MAX_LINE_BYTES + 1):
                consumed += len(line)
                if len(line) > codec.MAX_LINE_BYTES or consumed > java.MAX_OUTPUT_BYTES:
                    raise ValueError("LOCAL_EXAMPLE_REQUIRED: deep verification exceeded its bounded input")
                kind, row = codec.decode_line(table, line.decode("utf-8"), action=action, framing="none")
                result[table].append((kind, row))
    return result


def _deep(root, jar):
    from ivmark.data import delta, java
    from ivmark.data.config import DataConfig
    from ivmark.data.model import canonical
    from ivmark.data.verify import preflight, verify_snapshot

    manifest = _json(root / "manifest.json")
    config = DataConfig.from_dict(_json(root / "config.json"))
    if config.example <= 0 or manifest["shards"] != 1:
        raise ValueError("LOCAL_EXAMPLE_REQUIRED: deep checks require a single-shard bounded example")
    fingerprint = java.artifact_fingerprint(config, jar)
    if (fingerprint["jar_sha256"] != manifest["artifact_sha256"]
            or fingerprint["schema_sha256"] != manifest["schema_sha256"]):
        raise ValueError("Verification JAR/schema differ from the exported artifact")
    state = {table: [row for _, row in records] for table, records in _rows(root, "history", "history").items()}
    verify_snapshot(state, temporal=True, raise_on_error=True)
    independent = java.local_history(config, jar)
    for table in state:
        if Counter(canonical(row) for row in state[table]) != Counter(canonical(row) for row in independent[table]):
            raise ValueError("History differs from the bound JAR: " + table)
    metadata = java.metadata(config, jar)
    counts = {group: metadata["history_business_counts"][group] for group in config.groups}
    batches = [{"batch": 0, "status": "SOURCE_VERIFIED", "source_rows": sum(map(len, state.values()))}]
    for batch in range(1, manifest["batches"] + 1):
        actual = _rows(root, "batch_%04d" % batch, "delta")
        plan = delta.plan_delta(config, state, counts, batch, jar)
        expected = {table: [] for table in state}
        for operation in plan.operations:
            image = operation.after if operation.after is not None else operation.before
            expected[operation.table].append((operation.kind, image))
        for table in actual:
            if Counter(canonical([kind, row]) for kind, row in actual[table]) != Counter(
                    canonical([kind, row]) for kind, row in expected[table]):
                raise ValueError("Exported delta differs from the bound plan: " + table)
        state = preflight(state, plan.operations, temporal=True)
        independent = java.local_snapshot(config, jar, batch)
        for table in state:
            if Counter(canonical(row) for row in state[table]) != Counter(canonical(row) for row in independent[table]):
                raise ValueError("Applied delta differs from snapshot: " + table)
        verify_snapshot(state, temporal=True, raise_on_error=True)
        batches.append({"batch": batch, "status": "SOURCE_SNAPSHOT_VERIFIED",
                        "source_rows": sum(map(len, state.values())), "physical_changes": len(plan.operations)})
    return {"source_business_verified": True, "delta_snapshot_verified": True,
            "scope": "BOUNDED_EXAMPLE", "batches": batches, "platform_executed": False}


def _verify(args):
    if args.workload:
        from ivmark.data.config import DataConfig
        from ivmark.workload.verify import verify_sample

        config = DataConfig.from_dict(_json(args.config))
        if config.example <= 0:
            raise ValueError("LOCAL_EXAMPLE_REQUIRED: workload verification requires a bounded example")
        return verify_sample(config, args.jar, _json(args.controls), args.batches)
    from ivmark.data.files import verify_export

    result = verify_export(args.input, checksum_only=getattr(args, "checksum_only", False))
    if args.deep:
        result = {**result, **_deep(Path(args.input), args.jar)}
    return result


def run(args):
    started = datetime.now(timezone.utc).isoformat()
    if args.output is None:
        result = _verify(args)
        print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
        return 0
    with _report_directory(args.output) as descriptor:
        report = {"version": "benchmark-verification-v1", "status": "RUNNING",
                  "started_at": started, "platform_executed": False}
        signature = _save(descriptor, report)
        try:
            result = _verify(args)
            report.update(status="COMPLETE", result=result, finished_at=datetime.now(timezone.utc).isoformat())
            signature = _save(descriptor, report, signature)
            print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
            return 0
        except BaseException as error:
            report.update(status="FAILED", error_type=type(error).__name__, error=str(error)[:2000],
                          finished_at=datetime.now(timezone.utc).isoformat())
            _save(descriptor, report, signature)
            raise
