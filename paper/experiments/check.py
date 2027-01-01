# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Explicit read-only paper connection preflight; no write or capability probes."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    __package__ = "paper.experiments"

from .journal import read_json


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", required=True, choices=("odps", "systemy", "systemx", "flink"))
    parser.add_argument("--connection", type=Path, help="External target and explicit secret env references")
    args = parser.parse_args(argv)
    if not args.connection:
        parser.error("An explicit external --connection file is required")
    connection = read_json(args.connection)
    from importlib import import_module
    platform = import_module("." + args.engine, __package__)
    result = platform.check(platform.connect(connection))
    print(json.dumps({"platform": args.engine, **result}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt) as error:
        print(json.dumps({"connection": "FAIL", "error_type": type(error).__name__}), file=sys.stderr)
        raise SystemExit(1)
