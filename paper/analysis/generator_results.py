# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Produce paper-sized tables and plots from completed generator measurements."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import statistics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    cases = []
    checks = []
    for directory in args.inputs:
        payload = json.loads((directory / "results.json").read_text())
        for case in payload["cases"]:
            cases.append({**case, "source": str(directory)})
        if (directory / "determinism.json").exists():
            checks.extend(json.loads((directory / "determinism.json").read_text()))
    completed = [case for case in cases if case["status"] == "ok"]
    plans = [row for case in completed if case["spec"]["mode"] == "plan"
             for row in case["workers"][0]["measurements"]]
    trees = [row for case in completed if case["spec"]["mode"] == "returns"
             for row in case["workers"][0]["measurements"]]
    table = []
    for scale in (1, 10, 100, 1000):
        row = {"scale": scale}
        plan = next((plan for plan in plans if plan["scale"] == scale and plan["sweep"] == "scale"), None)
        if plan:
            row.update({"plan_median_ms": plan["plan_median_ms"], "numeric_cells": plan["numeric_cells"],
                        "plan_reachable_mb": plan["plan_reachable_bytes_excluding_schema"] / 1e6})
        rss = []
        for phase in ("history", "delta"):
            matches = [case for case in completed if case["label"].startswith("generation-")
                       and case["spec"].get("scale") == scale and case["spec"].get("phase") == phase]
            parallelisms = sorted({case["parallel"] for case in matches})
            for parallel in parallelisms:
                samples = [case for case in matches if case["parallel"] == parallel]
                suffix = f"{phase}_p{parallel}"
                row[suffix + "_median_seconds"] = statistics.median(case["wall_seconds"] for case in samples)
                row[suffix + "_rows"] = samples[0]["rows"]
                row[suffix + "_bytes"] = samples[0]["bytes"]
                row[suffix + "_repeats"] = len(samples)
                row[suffix + "_mb_per_second"] = statistics.median(case["mb_per_second"] for case in samples)
                rss.extend(case["max_worker_rss_mb"] for case in samples)
        if rss:
            row["peak_worker_rss_mb"] = max(rss)
        table.append(row)
    fields = list(dict.fromkeys(field for row in table for field in row))
    with (args.output / "scale.csv").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(table)
    scaling = []
    keys = {(case["spec"]["scale"], case["spec"]["phase"], tuple(case["spec"].get("tables", [])))
            for case in completed if case["label"].startswith("scaling-")}
    for scale, phase, tables in sorted(keys):
        matches = [case for case in completed if case["label"].startswith("scaling-")
                   and case["spec"]["scale"] == scale and case["spec"]["phase"] == phase
                   and tuple(case["spec"].get("tables", [])) == tables]
        baseline = [case["wall_seconds"] for case in matches if case["parallel"] == 1]
        if not baseline:
            continue
        base = statistics.median(baseline)
        for parallel in sorted({case["parallel"] for case in matches}):
            samples = [case["wall_seconds"] for case in matches if case["parallel"] == parallel]
            seconds = statistics.median(samples)
            scaling.append({"scale": scale, "phase": phase, "tables": tables, "parallel": parallel,
                            "median_wall_seconds": seconds, "speedup": base / seconds,
                            "efficiency": base / (seconds * parallel), "repeats": len(samples)})
    summary = {"scale": table, "planning": plans, "return_tree": trees, "scaling": scaling,
               "determinism": checks, "incomplete_cases": [case["label"] for case in cases if case["status"] != "ok"],
               "methodology": {"generation": "36 tables, full domains, UTF-8 DAT serialization into a counting discard sink; JVM startup and planning included in wall time",
                               "rss": "maximum single-worker GNU time RSS, not aggregate RSS or Java live heap",
                               "planning_memory": "instrumented reachable graph excluding the shared Schema singleton; not numeric_cells times eight",
                               "tree_memory": "instrumented reachable graph after queries; production historical trees have a 64-node cache per cohort, not one global 64-node cache",
                               "hash": "per-table SHA-256 XOR and sum plus row/byte counts; probabilistic unordered multiset comparison",
                               "disk": "buffered file output without fsync; does not measure durable NVMe or warehouse ingestion",
                               "host": "shared Linux server; affinity to distinct physical cores; measurements are not isolated from other users"}}
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    parallels = sorted({case["parallel"] for case in completed if case["label"].startswith("generation-")})
    parallel = parallels[-1] if parallels else 16
    tex = [r"\begin{tabular}{rrrrr}", r"\toprule", r"SF & Plan (ms) & $D_0$ (s) & $\Delta D_1$ (s) & RSS (MiB) \\", r"\midrule"]
    def cell(row, key):
        return f"{row[key]:.2f}" if key in row else "--"
    for row in table:
        tex.append(" & ".join([str(row["scale"]), cell(row, "plan_median_ms"),
                              cell(row, f"history_p{parallel}_median_seconds"),
                              cell(row, f"delta_p{parallel}_median_seconds"), cell(row, "peak_worker_rss_mb")]) + r" \\")
    tex.extend([r"\bottomrule", r"\end{tabular}"])
    (args.output / "scale.tex").write_text("\n".join(tex) + "\n")
    if scaling or trees:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        plt.rcParams.update({"font.size": 6, "pdf.fonttype": 42, "ps.fonttype": 42})
        fig, axes = plt.subplots(1, 2, figsize=(3.4, 1.8), constrained_layout=True)
        for scale, phase, tables in sorted(keys):
            points = [row for row in scaling if (row["scale"], row["phase"], row["tables"]) == (scale, phase, tables)]
            scope = "1 table" if len(tables) == 1 else f"{len(tables) or 36} tables"
            axes[0].plot([row["parallel"] for row in points], [row["speedup"] for row in points], "o-", label=f"SF{scale} {phase} ({scope})")
        maximum = max((row["parallel"] for row in scaling), default=16)
        axes[0].plot([1, maximum], [1, maximum], "--", color="0.6", label="Ideal")
        axes[0].set(xlabel="Workers", ylabel="Speedup", title="(a) Strong scaling")
        if not scaling:
            axes[0].text(0.5, 0.5, "Measurements pending", transform=axes[0].transAxes,
                         ha="center", fontsize=6)
        axes[0].legend(fontsize=4)
        for operation in ("selectAvailable", "rankAvailable"):
            for pattern, linestyle in (("sequential", "-"), ("random", "--")):
                points = sorted([row for row in trees if row["operation"] == operation and row["pattern"] == pattern], key=lambda row: row["size"])
                if points:
                    axes[1].plot([row["size"] for row in points], [row["median_us_per_op"] for row in points],
                                 marker="o", linestyle=linestyle, label=f"{operation.removesuffix('Available')} {pattern}")
        axes[1].set(xscale="log", yscale="log", xlabel="Domain size N", ylabel="Latency (µs/op)", title="(b) Return tree")
        axes[1].legend(fontsize=5)
        for axis in axes:
            axis.grid(alpha=0.2)
        fig.savefig(args.output / "generator.pdf")
        fig.savefig(args.output / "generator.png", dpi=200)
        plt.close(fig)
    print(json.dumps({"output": str(args.output), "completed": len(completed),
                      "incomplete": len(summary["incomplete_cases"]), "determinism": checks}, indent=2))


if __name__ == "__main__":
    main()
