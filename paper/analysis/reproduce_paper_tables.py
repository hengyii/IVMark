# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Validate and print minimal anonymized IVMark paper result tables (no cloud access)."""

from __future__ import annotations

import csv
from pathlib import Path

RESULTS_DIR = Path(__file__).resolve().parents[1] / "results" / "ivmark_sf100"


def _read_csv(name: str) -> list[dict[str, str]]:
    with (RESULTS_DIR / name).open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _print_table(title: str, rows: list[dict[str, str]]) -> None:
    if not rows:
        return
    cols = list(rows[0].keys())
    print(f"\n### {title}")
    print("| " + " | ".join(cols) + " |")
    print("| " + " | ".join("---" for _ in cols) + " |")
    for r in rows:
        print("| " + " | ".join(r[c] for c in cols) + " |")


def main() -> int:
    # 1. Verify Fig. 9 coverage totals == 72
    cross = _read_csv("exp_cross_system_summary.csv")
    for r in cross:
        total = (
            int(r["active_incremental"])
            + int(r["unchanged"])
            + int(r["full_fallback"])
            + int(r["unsupported"])
        )
        assert total == 72 == int(r["total_views"]), f"Coverage mismatch for {r['system']}: {total}"
    _print_table("Fig. 9: Cross-System SF100 Summary (72 views)", cross)

    # 2. Verify Fig. 11(c) critical-path ratios
    cp = _read_csv("exp_critical_path.csv")
    for r in cp:
        ratio = float(r["full_cp_s"]) / float(r["inc_cp_s"])
        reported = float(r["s_l_cp"])
        assert abs(ratio - reported) <= 0.01, f"L_CP mismatch for {r['system']}: {ratio:.4f} vs {reported}"
    _print_table("Fig. 11(c): Four-View Critical-Path Latency (L_CP)", cp)

    # 3. Print remaining minimal tables
    for fname, title in [
        ("exp_benchmark_contrast_summary.csv", "Fig. 7: Benchmark Contrast (S_cost)"),
        ("exp_anatomy_io_system_x.csv", "Fig. 10(a): System X Storage I/O (INC/FULL)"),
        ("exp_anatomy_stage_io.csv", "Fig. 10(b): MaxCompute Stage Scan / Output Delta / Delete %"),
        ("exp_anatomy_operator_speedup.csv", "Fig. 10(c): Operator Compute Speedup (FULL/INC)"),
        ("exp_hybrid_boundary_system_x.csv", "Fig. 11(b): System X Hybrid Boundary"),
        ("ch3_time_r1.csv", "Fig. 5(a)/(c): R1 Lookback Age & Overlap"),
    ]:
        _print_table(title, _read_csv(fname))

    print("\nAll consistency checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
