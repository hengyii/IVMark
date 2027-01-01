# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Recompute historical paired-node statistics without platform access."""
from __future__ import annotations

import argparse
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import re
from statistics import median


def number(value, field, *, positive=False):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"Invalid numeric measurement: {field}")
    if value < 0 or positive and value == 0:
        raise ValueError(f"Invalid measurement range: {field}")
    return value


def load_dataset(directory):
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    relative = Path(manifest["measurement_file"])
    if relative.name != str(relative) or relative.is_absolute():
        raise ValueError("The measurement file must be directly inside its dataset directory")
    raw = (directory / relative).read_bytes()
    if hashlib.sha256(raw).hexdigest() != manifest["measurement_sha256"]:
        raise ValueError("Measurement checksum differs from its manifest")
    data = json.loads(raw)
    if set(data) != {"pairs", "cpu"}:
        raise ValueError("Unknown historical measurement format")
    if len(data["pairs"]) != manifest["node_batch_pairs"] or len(data["cpu"]) != manifest["batch_aggregate_rows"]:
        raise ValueError("Measurement counts differ from the manifest")
    seen = set()
    for row in data["pairs"]:
        if not re.fullmatch(r"[DSA]\d+", row["id"]) or row["layer"] not in ("DWD", "DWS", "ADS"):
            raise ValueError("Invalid benchmark node identity")
        if type(row["batch"]) is not int or row["batch"] < 1:
            raise ValueError("Initialization is not a measured refresh batch")
        number(row["full_s"], "full_s", positive=True)
        number(row["inc_s"], "inc_s", positive=True)
        identity = row["run"], row["batch"], row["id"]
        if identity in seen:
            raise ValueError("Duplicate node-batch measurement")
        seen.add(identity)
    aggregates = set()
    for row in data["cpu"]:
        identity = row["run"], row["batch"]
        if identity in aggregates:
            raise ValueError("Duplicate batch aggregate")
        aggregates.add(identity)
        for key in ("full_cpu", "inc_cpu", "full_mem", "inc_mem", "valid"):
            number(row[key], key)
    if {(r["run"], r["batch"]) for r in data["pairs"]} != aggregates:
        raise ValueError("Node pairs and batch aggregates have different coverage")
    return manifest, data


def summarize(manifest, data):
    grouped = defaultdict(list)
    for row in data["pairs"]:
        grouped[row["run"], row["batch"]].append(row)
    totals = {(row["run"], row["batch"]): row for row in data["cpu"]}
    batches = []
    for (run, batch), rows in sorted(grouped.items()):
        aggregate = totals[run, batch]
        if aggregate["valid"] != len(rows):
            raise ValueError("Exported valid-pair count differs from the individual measurements")
        full = sum(row["full_s"] for row in rows)
        inc = sum(row["inc_s"] for row in rows)
        batches.append({
            "run": run, "batch": batch, "profile": aggregate["label"],
            "selected_exact_native_pairs": len(rows),
            "summed_full_node_lifecycle_sec": full,
            "summed_inc_node_lifecycle_sec": inc,
            "ratio_of_node_lifecycle_sums": full / inc,
            "median_per_node_lifecycle_ratio": median(row["full_s"] / row["inc_s"] for row in rows),
            "exported_full_cpu_core_min": aggregate["full_cpu"],
            "exported_inc_cpu_core_min": aggregate["inc_cpu"],
            "exported_full_memory_gb_min": aggregate["full_mem"],
            "exported_inc_memory_gb_min": aggregate["inc_mem"],
            "end_to_end_latency_sec": None,
            "whole_workload_coverage": None,
        })
    return {
        "dataset": manifest["dataset"],
        "measurement_sha256": manifest["measurement_sha256"],
        "evidence_scope": manifest["evidence_scope"],
        "publication_status": manifest["publication_status"],
        "historical_workload_nodes": manifest["historical_workload_nodes"],
        "current_workload_rerun": False,
        "ratio_convention": "FULL / INC; values above one favor INC",
        "limitations": manifest["limitations"],
        "batches": batches,
    }


def plot(data, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with plt.rc_context({"font.family": "DejaVu Sans", "font.size": 8}):
        fig, axes = plt.subplots(1, 2, figsize=(10, 4))
        for layer in ("DWD", "DWS", "ADS"):
            rows = [row for row in data["pairs"] if row["layer"] == layer]
            axes[0].scatter([r["full_s"] for r in rows], [r["inc_s"] for r in rows], s=8, alpha=.45, label=layer)
        limits = [v for row in data["pairs"] for v in (row["full_s"], row["inc_s"])]
        axes[0].plot([min(limits), max(limits)], [min(limits), max(limits)], "k--", linewidth=.7)
        axes[0].set(xscale="log", yscale="log", xlabel="FULL node lifecycle (s)", ylabel="INC node lifecycle (s)")
        axes[0].legend()
        rows = sorted(data["cpu"], key=lambda row: (row["run"], row["batch"]))
        x = list(range(len(rows)))
        axes[1].bar([n - .2 for n in x], [r["full_cpu"] for r in rows], width=.4, label="FULL")
        axes[1].bar([n + .2 for n in x], [r["inc_cpu"] for r in rows], width=.4, label="INC")
        axes[1].set_xticks(x)
        axes[1].set_xticklabels([f"{r['label']} b{r['batch']}" for r in rows], rotation=65, ha="right")
        axes[1].set_ylabel("Exported CPU core-minutes (selected pairs)")
        axes[1].legend()
        fig.suptitle("Historical selected pairs; not whole-pipeline performance")
        fig.tight_layout()
        for extension in ("png", "pdf"):
            fig.savefig(output / f"historical_pairs.{extension}", dpi=180)
        plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--plot", action="store_true")
    args = parser.parse_args()
    manifest, data = load_dataset(args.dataset)
    report = summarize(manifest, data)
    if args.output_dir.exists() or args.output_dir.is_symlink():
        parser.error("Output directory must be new; existing evidence is never overwritten")
    args.output_dir.mkdir(parents=True, exist_ok=False)
    destination = args.output_dir / "summary.json"
    if destination.resolve() in {(args.dataset / "manifest.json").resolve(), (args.dataset / manifest["measurement_file"]).resolve()}:
        parser.error("Output must not overwrite the source evidence")
    destination.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.plot:
        plot(data, args.output_dir)
    print(json.dumps({"batches": len(report["batches"]), "pairs": len(data["pairs"]), "summary": str(destination)}))


if __name__ == "__main__":
    main()
