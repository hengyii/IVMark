# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Local measurements for the direct generator, independent of warehouse clients."""
from __future__ import annotations

import argparse
import concurrent.futures
import csv
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
SOURCE = Path(__file__).with_name("GeneratorBenchmark.java")
JAR = ROOT / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar"
MASK = (1 << 256) - 1


def physical_cpus() -> list[int]:
    allowed = os.sched_getaffinity(0)
    lines = subprocess.check_output(["lscpu", "-p=CPU,CORE,SOCKET"], text=True)
    cores = {}
    for line in lines.splitlines():
        if not line.startswith("#"):
            cpu, core, socket = map(int, line.split(","))
            if cpu in allowed:
                cores.setdefault((socket, core), cpu)
    return list(cores.values())


def aggregate(workers: list[dict]) -> dict:
    tables = {}
    for worker in workers:
        for table in worker["tables"]:
            merged = tables.setdefault(table["table"], {
                "table": table["table"], "rows": 0, "bytes": 0,
                "sha256_xor": 0, "sha256_sum": 0,
            })
            merged["rows"] += table["rows"]
            merged["bytes"] += table["bytes"]
            for name in ("sha256_xor", "sha256_sum"):
                value = int(table.get(name, "0"), 16)
                if name.endswith("xor"):
                    merged[name] ^= value
                else:
                    merged[name] = (merged[name] + value) & MASK
    for table in tables.values():
        for name in ("sha256_xor", "sha256_sum"):
            table[name] = f"{table[name]:064x}"
    return {"rows": sum(t["rows"] for t in tables.values()),
            "bytes": sum(t["bytes"] for t in tables.values()),
            "tables": sorted(tables.values(), key=lambda t: t["table"])}


def same_output(left: dict, right: dict) -> bool:
    return left["tables"] == right["tables"]


def write_json(path: Path, value: object) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


def build(output: Path, generator_jar: Path) -> tuple[Path, Path]:
    classes = output / "classes"
    classes.mkdir()
    subprocess.run(["javac", "-cp", str(generator_jar), "-d", str(classes), str(SOURCE)], check=True)
    manifest = output / "agent-manifest.txt"
    manifest.write_text("Premain-Class: com.aliyun.odps.ivmark.engine.direct.GeneratorBenchmark\n\n")
    agent = output / "benchmark-agent.jar"
    subprocess.run(["jar", "cfm", str(agent), str(manifest), "-C", str(classes), "."], check=True)
    return classes, agent


def run_worker(spec: dict, prefix: Path, args, classes: Path, agent: Path, cpu: int) -> dict:
    write_json(prefix.with_suffix(".request.json"), spec)
    command = ["taskset", "-c", str(cpu), "/usr/bin/time", "-f", "%M",
               "-o", str(prefix.with_suffix(".rss.txt")), args.java,
               "-Xms64m", f"-Xmx{args.heap_mb}m", "-XX:+UseSerialGC",
               "-XX:ActiveProcessorCount=1", f"-javaagent:{agent}",
               "-cp", f"{classes}{os.pathsep}{args.jar}",
               "com.aliyun.odps.ivmark.engine.direct.GeneratorBenchmark"]
    started = time.perf_counter()
    with prefix.with_suffix(".stdout.json").open("w") as stdout, \
            prefix.with_suffix(".stderr.log").open("w") as stderr:
        process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=stdout,
                                   stderr=stderr, text=True, start_new_session=True)
        try:
            process.communicate(json.dumps(spec), timeout=args.case_timeout_seconds or None)
            status = "ok" if process.returncode == 0 else "failed"
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate()
            status = "timeout"
    result = {"status": status, "wall_seconds": time.perf_counter() - started,
              "returncode": process.returncode, "cpu": cpu,
              "raw_prefix": str(prefix.relative_to(args.output)), "command": command}
    rss_path = prefix.with_suffix(".rss.txt")
    if rss_path.exists():
        values = [int(line) for line in rss_path.read_text().splitlines() if line.isdigit()]
        if values:
            result["peak_rss_kb"] = values[-1]
    if status == "ok":
        result.update(json.loads(prefix.with_suffix(".stdout.json").read_text()))
    return result


def run_case(spec: dict, label: str, parallel: int, args, classes, agent, cpus) -> dict:
    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=parallel) as executor:
        futures = [executor.submit(run_worker, {**spec, "parallel": parallel, "shard": shard},
                                   args.output / "raw" / f"{label}-shard-{shard}",
                                   args, classes, agent, cpus[shard])
                   for shard in range(parallel)]
        workers = [future.result() for future in futures]
    wall = time.perf_counter() - started
    result = {"label": label, "spec": spec, "parallel": parallel,
              "wall_seconds": wall, "status": "ok" if all(w["status"] == "ok" for w in workers)
              else "incomplete", "workers": workers}
    rss = [w["peak_rss_kb"] for w in workers if "peak_rss_kb" in w]
    if rss:
        result["max_worker_rss_mb"] = max(rss) / 1024
        result["min_worker_rss_mb"] = min(rss) / 1024
    if result["status"] == "ok" and spec["mode"] == "generate":
        result.update(aggregate(workers))
        result["rows_per_second"] = result["rows"] / wall
        result["mb_per_second"] = result["bytes"] / (1e6 * wall)
    write_json(args.output / f"{label}.json", result)
    print(json.dumps({key: result[key] for key in
                      ("label", "status", "wall_seconds", "rows", "mb_per_second", "max_worker_rss_mb")
                      if key in result}), flush=True)
    return result


def export(results: list[dict], args, environment: dict) -> None:
    write_json(args.output / "results.json", {"environment": environment, "cases": results})
    rows = []
    for case in results:
        if case["spec"]["mode"] in ("plan", "returns") and case["status"] == "ok":
            for record in case["workers"][0]["measurements"]:
                rows.append({"suite": case["spec"]["mode"], "label": case["label"], **record})
        else:
            rows.append({"suite": case["spec"]["mode"], **{
                key: value for key, value in case.items()
                if not isinstance(value, (list, dict))}})
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with (args.output / "measurements.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--suites", nargs="+", choices=["plan", "returns", "determinism", "generation", "scaling"],
                        default=["plan", "returns", "determinism", "generation", "scaling"])
    parser.add_argument("--scales", nargs="+", type=int, default=[1, 10, 100, 1000])
    parser.add_argument("--phases", nargs="+", choices=["history", "delta"], default=["history", "delta"])
    parser.add_argument("--parallel", type=int, default=16)
    parser.add_argument("--cpu-offset", type=int, default=0, help="Rotate the physical-core affinity list.")
    parser.add_argument("--scaling-parallel", nargs="+", type=int, default=[1, 2, 4, 8, 16])
    parser.add_argument("--scaling-scale", type=int, default=1000)
    parser.add_argument("--scaling-phase", choices=["history", "delta"], default="delta")
    parser.add_argument("--scaling-tables", nargs="+", default=[])
    parser.add_argument("--determinism-scale", type=int, default=1)
    parser.add_argument("--determinism-parallel", type=int, nargs=2, default=(1, 8), metavar=("BASE", "COMPARE"))
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--heap-mb", type=int, default=256)
    parser.add_argument("--case-timeout-seconds", type=float, default=0)
    parser.add_argument("--tree-operations", type=int, default=100000)
    parser.add_argument("--java", default="java")
    parser.add_argument("--jar", type=Path, default=JAR)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--disk-case", action="store_true",
                        help="Also stream an SF1 history case to disk; DAT outputs are retained.")
    args = parser.parse_args()
    if args.repeats < 1 or args.tree_operations < 1 or args.heap_mb < 64:
        parser.error("repeats/tree-operations must be positive; heap-mb must be at least 64")
    cpus = physical_cpus()
    offset = args.cpu_offset % len(cpus)
    cpus = cpus[offset:] + cpus[:offset]
    if any(p < 1 or p > len(cpus) for p in [args.parallel, *args.scaling_parallel, *args.determinism_parallel]):
        parser.error(f"parallelism must be between 1 and {len(cpus)} physical cores")
    if any(sf < 1 for sf in [*args.scales, args.scaling_scale, args.determinism_scale]):
        parser.error("scale factors must be positive")
    if "determinism" in args.suites and len(set(args.determinism_parallel)) != 2:
        parser.error("determinism needs two distinct shard counts")
    args.jar = args.jar.resolve(strict=True)
    if args.output is None:
        args.output = ROOT / "paper/results" / ("generator_" + dt.datetime.now().strftime("%Y%m%d_%H%M%S"))
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "raw").mkdir()
    classes, agent = build(args.output, args.jar)
    from ivmark.data.config import DataConfig
    raw_config = json.loads(args.config.read_text()) if args.config else {"version": "benchmark-data-v1", "scale": 1, "seed": 42}
    parsed_config = (DataConfig.from_java_config(raw_config) if raw_config.get("type") == "generate"
                     else DataConfig.from_dict(raw_config))
    if parsed_config.example != 0:
        parser.error("full-domain experiments require example/sample_limit=0")
    config = parsed_config.to_java_config()
    environment = {"timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                   "host": platform.node(), "platform": platform.platform(),
                   "physical_cpus": cpus, "heap_mb_per_worker": args.heap_mb,
                   "jvm_options": ["-Xms64m", f"-Xmx{args.heap_mb}m", "-XX:+UseSerialGC", "-XX:ActiveProcessorCount=1"],
                   "java_version": subprocess.run([args.java, "-version"], capture_output=True, text=True).stderr,
                   "jar_sha256": hashlib.sha256(args.jar.read_bytes()).hexdigest(),
                   "source_sha256": hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
                   "git_revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                   "git_status": subprocess.check_output(["git", "status", "--short"], cwd=ROOT, text=True),
                   "load_average_start": os.getloadavg(),
                   "arguments": {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()},
                   "sink": "counting/discarding UTF-8 DAT output in-process; excludes OS stdout and storage I/O"}
    write_json(args.output / "environment.json", environment)
    base = {"seed": 42}
    if config is not None:
        base["config"] = config
    results = []

    def run(spec, label, parallel=1):
        result = run_case({**base, **spec}, label, parallel, args, classes, agent, cpus)
        results.append(result)
        export(results, args, environment)
        return result

    if "plan" in args.suites:
        run({"mode": "plan", "warmup": 5, "iterations": 20}, "plan")
    if "returns" in args.suites:
        run({"mode": "returns", "operations": args.tree_operations, "repeats": args.repeats}, "returns")
    if "determinism" in args.suites:
        checks = []
        for phase in args.phases:
            scale = args.determinism_scale
            spec = {"mode": "generate", "scale": scale, "phase": phase, "hash": True}
            left, right = (run(spec, f"determinism-sf{scale}-{phase}-p{p}", p) for p in args.determinism_parallel)
            complete = left["status"] == right["status"] == "ok"
            checks.append({"scale": scale, "phase": phase, "shards": args.determinism_parallel,
                           "status": "pass" if complete and same_output(left, right) else "fail",
                           "rows": left.get("rows"), "tables": len(left.get("tables", [])),
                           "method": "per-table row count, serialized byte count, SHA-256 XOR and modular sum; probabilistic multiset check, not a proof"})
        write_json(args.output / "determinism.json", checks)
        print(json.dumps({"determinism": checks}), flush=True)
    if "generation" in args.suites:
        for scale in args.scales:
            for phase in args.phases:
                for repeat in range(args.repeats):
                    run({"mode": "generate", "scale": scale, "phase": phase},
                        f"generation-sf{scale}-{phase}-p{args.parallel}-r{repeat}", args.parallel)
        if args.disk_case:
            disk = args.output / "disk"
            disk.mkdir()
            run({"mode": "generate", "scale": 1, "phase": "history", "disk": str(disk)},
                f"disk-sf1-history-p{args.parallel}", args.parallel)
    if "scaling" in args.suites:
        baseline = []
        for parallel in args.scaling_parallel:
            cases = []
            for repeat in range(args.repeats):
                cases.append(run({"mode": "generate", "scale": args.scaling_scale,
                                  "phase": args.scaling_phase, "tables": args.scaling_tables},
                                 f"scaling-sf{args.scaling_scale}-{args.scaling_phase}-p{parallel}-r{repeat}", parallel))
            successful = sorted(c["wall_seconds"] for c in cases if c["status"] == "ok")
            if len(successful) == args.repeats:
                import statistics
                baseline.append({"parallel": parallel, "median_wall_seconds": statistics.median(successful)})
        one = next((row["median_wall_seconds"] for row in baseline if row["parallel"] == 1), None)
        for row in baseline:
            if one is not None:
                row["speedup"] = one / row["median_wall_seconds"]
                row["efficiency"] = row["speedup"] / row["parallel"]
        write_json(args.output / "scaling.json", baseline)
    environment["load_average_end"] = os.getloadavg()
    export(results, args, environment)
    print(f"Results: {args.output}", flush=True)
    failures = any(case["status"] != "ok" for case in results)
    if "determinism" in args.suites:
        failures |= any(check["status"] != "pass" for check in checks)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
