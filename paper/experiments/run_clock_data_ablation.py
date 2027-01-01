# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Prepare or run decoupled data-only, clock-only, and combined batch experiments.

Implements the three-mode temporal ablation described in IVMark (Finding 4,
Section 4.1, and supplementary/methodology.md):
- data-only:  source deltas enabled, reporting clock held fixed
- clock-only: zero source deltas, reporting clock advanced each batch
- combined:   source deltas enabled and reporting clock advanced each batch
"""

from __future__ import annotations

import argparse
import copy
import datetime as dt
import json
import subprocess
import sys
from pathlib import Path
from typing import Dict, List


MODES = ("data-only", "clock-only", "combined")


def _advance_iso_date(date_str: str, days: int) -> str:
    return (dt.date.fromisoformat(date_str) + dt.timedelta(days=days)).isoformat()


def build_mode_config(base_config: dict, mode: str, clock_step_days: int = 7) -> dict:
    """Return a deep-copied experiment config configured for one ablation mode."""
    if mode not in MODES:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of {MODES}")
    cfg = copy.deepcopy(base_config)
    batches = int(cfg.get("batches", 1))
    controls = cfg.get("controls")
    if not isinstance(controls, list) or len(controls) < batches + 1:
        raise ValueError("base config must include at least batches + 1 control entries")

    b0_clock = copy.deepcopy(controls[0]["clock"])
    base_as_of = b0_clock["report_as_of"]
    advance_clock = mode in ("clock-only", "combined")
    enable_data = mode in ("data-only", "combined")

    for i in range(1, len(controls)):
        if advance_clock:
            controls[i]["clock"] = copy.deepcopy(b0_clock)
            controls[i]["clock"]["report_as_of"] = _advance_iso_date(base_as_of, i * clock_step_days)
        else:
            controls[i]["clock"] = copy.deepcopy(b0_clock)

    cdc = cfg.setdefault("data", {}).setdefault("cdc", {})
    cdc["intensity"] = str(cdc.get("intensity", "1")) if enable_data else "0"
    if not enable_data:
        cdc["profile"] = "C-append"
    cfg["ablation_mode"] = mode
    return cfg


def write_ablation_configs(
    base_config: dict, output_dir: Path, modes: List[str], clock_step_days: int = 7
) -> Dict[str, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    written: Dict[str, Path] = {}
    for mode in modes:
        cfg = build_mode_config(base_config, mode, clock_step_days=clock_step_days)
        path = output_dir / f"config_{mode.replace('-', '_')}.json"
        path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written[mode] = path
    return written


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate or run decoupled data-only, clock-only, and combined batch experiments."
    )
    parser.add_argument("--base-config", type=Path, required=True, help="Base experiment config JSON")
    parser.add_argument("--mode", choices=[*MODES, "all"], default="all", help="Which ablation mode(s) to prepare")
    parser.add_argument("--clock-step-days", type=int, default=7, help="Days to advance report_as_of per batch (default: 7)")
    parser.add_argument("--output-dir", type=Path, required=True, help="Directory for generated configs and outputs")
    parser.add_argument("--execute", action="store_true", help="Invoke paper/experiments/run.py for each mode")
    parser.add_argument("--jar", type=Path, help="Generator JAR (required when --execute is set)")
    parser.add_argument("--connection", type=Path, help="Platform connection JSON (required when --execute is set)")
    args, extra = parser.parse_known_args(argv)

    base_config = json.loads(args.base_config.read_text(encoding="utf-8"))
    modes = list(MODES) if args.mode == "all" else [args.mode]
    configs = write_ablation_configs(base_config, args.output_dir, modes, clock_step_days=args.clock_step_days)
    for mode, path in configs.items():
        print(f"[{mode}] wrote {path}")

    if args.execute:
        if not args.jar or not args.connection:
            parser.error("--jar and --connection are required when --execute is set")
        run_py = Path(__file__).with_name("run.py")
        for mode, cfg_path in configs.items():
            out = args.output_dir / mode.replace("-", "_")
            cmd = [
                sys.executable, str(run_py),
                "--config", str(cfg_path),
                "--jar", str(args.jar),
                "--connection", str(args.connection),
                "--output", str(out),
                "--execute",
                *extra,
            ]
            print(f"[{mode}] running: {' '.join(cmd)}")
            subprocess.check_call(cmd)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
