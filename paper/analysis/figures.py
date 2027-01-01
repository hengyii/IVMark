# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Render authoritative source relationships and the 74-node runtime workload DAG (72 views + 2 clock helpers)."""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

from ivmark.data import schema
from ivmark.data.model import SCD_TABLES
from ivmark.workload.definition import load_workload

KIND_COLOR = {"static": "#bdbdbd", "e2": "#c7b7e8", "entity": "#9ecae1", "entity_scd": "#4292c6",
              "head": "#fdae6b", "line": "#fdd0a2", "return": "#e6550d", "inventory": "#74c476", "zip": "#dadaeb"}


def save(fig, name, output):
    for ext in ("png", "pdf"):
        fig.savefig(output / f"{name}.{ext}", dpi=300, bbox_inches="tight")
    plt.close(fig)
    print("saved", output / f"{name}.png")


def table_kind(table, spec):
    if table == "s_inventory": return "inventory"
    if table == "s_zip_to_gmt": return "zip"
    if spec["group"] == "static": return "static"
    if spec["kind"] == "snapshot": return "e2"
    if spec["kind"] in ("head", "line", "return"): return spec["kind"]
    return "entity_scd" if table in SCD_TABLES else "entity"


def figure_schema(output):
    specs = schema.table_specs()
    kinds = {table: table_kind(table, spec) for table, spec in specs.items()}
    edges = Counter((fk["source_table"], fk["target_table"]) for fk in schema.explicit_foreign_keys())
    columns = [
        ("Static dimensions", [t for t, k in kinds.items() if k == "static"]),
        ("Attribute snapshots (E2)", [t for t, k in kinds.items() if k == "e2"]),
        ("Business entities († = SCD)", sorted([t for t, k in kinds.items() if k in ("entity", "entity_scd", "zip")], key=lambda t: (kinds[t] != "entity_scd", t))),
        ("Orders (head/line/returns), inventory", ["s_purchase", "s_purchase_lineitem", "s_store_returns", "s_catalog_order", "s_catalog_order_lineitem", "s_catalog_returns", "s_web_order", "s_web_order_lineitem", "s_web_returns", "s_inventory"]),
    ]
    pos = {}
    fig, ax = plt.subplots(figsize=(12.5, 7.2))
    for ci, (title, tables) in enumerate(columns):
        x = ci * 3.4
        for ri, table in enumerate(tables):
            y = ((len(tables) - 1) / 2 - ri) * .62
            pos[table] = x, y
            ax.add_patch(FancyBboxPatch((x - 1.1, y - .22), 2.2, .44, boxstyle="round,pad=0.02", fc=KIND_COLOR[kinds[table]], ec="#444444", lw=.6))
            ax.text(x, y, table + (" †" if kinds[table] == "entity_scd" else ""), ha="center", va="center", fontsize=7)
        ax.text(x, max(len(tb) for _, tb in columns) / 2 * .62 + .5, title, ha="center", va="bottom", fontsize=8.5, fontweight="bold")
    drawn = set()
    for (src, dst), count in sorted(edges.items()):
        if src == dst: continue
        drawn.add((src, dst))
        (x1, y1), (x2, y2) = pos[src], pos[dst]
        rad = .35 if x1 == x2 else (.08 if y1 > y2 else -.08)
        start = (x1 - 1.1, y1) if x2 < x1 else (x1 + 1.1, y1)
        end = (x2 - 1.1, y2) if x2 > x1 else (x2 + 1.1, y2)
        ax.add_patch(FancyArrowPatch(start, end, connectionstyle=f"arc3,rad={rad}", arrowstyle="-|>", mutation_scale=6, lw=.45 + .1 * min(count, 4), color="#555555", alpha=.55))
    ymax = max(len(tb) for _, tb in columns) / 2 * .62 + 1.1
    ax.set_xlim(-1.5, 3 * 3.4 + 1.5)
    ax.set_ylim(-ymax, ymax)
    ax.axis("off")
    ax.text(-1.4, -ymax + .15, "Arrow: explicit FK from referencing table to referenced table (edge width ∝ number of FK columns; † = versioned SCD entity). %d tables, %d table-level FK edges from schema.json." % (len(specs), len(drawn)), fontsize=7, color="#333333")
    save(fig, "source_relationships", output)


def figure_dag(topology, output):
    workload = load_workload(topology.parent)
    nodes = {node["name"]: node for node in workload["nodes"]}
    if len(nodes) != 74: raise ValueError("The published workload must contain all 74 runtime nodes (72 views + 2 clock helpers)")
    succ = workload["edges"]
    by_depth = {index: wave for index, wave in enumerate(workload["waves"])}
    indeg = Counter(child for children in succ.values() for child in children)
    hub = max(sorted(nodes), key=lambda name: len(succ[name]))
    direct = set(succ[hub])
    fig, ax = plt.subplots(figsize=(11, 5.2))
    color = {"DWD": "#fdae6b", "DWS": "#9ecae1", "ADS": "#c7e9c0"}
    pos = {}
    for depth, group in by_depth.items():
        group = sorted(group, key=lambda name: (["DWD", "DWS", "ADS"].index(nodes[name]["layer"]), int("".join(c for c in name if c.isdigit()) or 0), name))
        for index, name in enumerate(group): pos[name] = depth * 2.6, (len(group) - 1) / 2 - index
    for name, children in succ.items():
        for child in children:
            (x1, y1), (x2, y2) = pos[name], pos[child]
            hot = name == hub
            ax.add_patch(FancyArrowPatch((x1 + .55, y1), (x2 - .55, y2), arrowstyle="-|>", mutation_scale=5, lw=.9 if hot else .4, color="#d62728" if hot else "#999999", alpha=.9 if hot else .5, connectionstyle="arc3,rad=0.05"))
    for name, (x, y) in pos.items():
        ec = "#d62728" if name == hub or name in direct else "#444444"
        ax.add_patch(FancyBboxPatch((x - .55, y - .2), 1.1, .4, boxstyle="round,pad=0.02", fc=color[nodes[name]["layer"]], ec=ec, lw=1.4 if ec == "#d62728" else .5))
        ax.text(x, y, nodes[name]["id"], ha="center", va="center", fontsize=7, fontweight="bold" if name == hub else "normal")
    maximum = max(map(len, by_depth.values()))
    for depth, group in by_depth.items(): ax.text(depth * 2.6, maximum / 2 + .6, f"wave {depth}\n({len(group)} nodes)", ha="center", va="bottom", fontsize=7.5)
    ax.set_xlim(-1, max(by_depth) * 2.6 + 1)
    ax.set_ylim(-maximum / 2 - 1.3, maximum / 2 + 1.6)
    ax.axis("off")
    for label, c in color.items(): ax.scatter([], [], c=c, s=40, label=label, marker="s")
    ax.scatter([], [], facecolors="none", edgecolors="#d62728", s=40, marker="s", label=f"{hub} and its {len(direct)} direct consumers")
    ax.legend(loc="lower left", fontsize=7, frameon=False, ncol=4)
    ax.text(-.9, -maximum / 2 - 1.2, "Waves are Kahn levels on true producer→consumer edges (layer labels DWD/DWS/ADS are business tags). " + f"{len(nodes)} registered nodes, {sum(map(len, succ.values()))} edges; fan-out of {hub} = {len(direct)}.", fontsize=7, color="#333333")
    save(fig, "workload_dag", output)
    return {"nodes": len(nodes), "edges": sum(map(len, succ.values())), "node_labels": {nodes[name]["id"]: name for name in sorted(nodes)},
            "waves": {depth: len(group) for depth, group in by_depth.items()}, "fanout_hist": dict(sorted(Counter(map(len, succ.values())).items())),
            "hub_fanout": len(direct), "shared_upstreams": dict(sorted(Counter(indeg[name] for name in nodes if indeg[name] > 0).items()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.output_dir.exists() or args.output_dir.is_symlink(): parser.error("Output directory must be new; existing evidence is never overwritten")
    args.output_dir.mkdir(parents=True, exist_ok=False)
    with plt.rc_context({"font.size": 8, "font.family": "DejaVu Sans", "axes.spines.top": False, "axes.spines.right": False}):
        figure_schema(args.output_dir)
        stats = {"dag": figure_dag(args.topology, args.output_dir)}
    (args.output_dir / "figure_stats.json").write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(stats, ensure_ascii=False))


if __name__ == "__main__": main()
