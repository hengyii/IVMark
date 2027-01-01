# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import importlib.util
from pathlib import Path

PATH = Path(__file__).resolve().parents[1] / "generator_benchmark.py"
SPEC = importlib.util.spec_from_file_location("generator_benchmark", PATH)
benchmark = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark)


def table(rows=1, digest="f" * 64):
    return {"table": "s_purchase_lineitem", "rows": rows, "bytes": 10 * rows,
            "sha256_xor": digest, "sha256_sum": digest}


def test_aggregate_is_order_independent_and_preserves_duplicates():
    workers = [{"tables": [table()]}, {"tables": [table()]}]
    result = benchmark.aggregate(workers)
    assert result == benchmark.aggregate(list(reversed(workers)))
    assert result["rows"] == 2
    assert result["bytes"] == 20
    assert result["tables"][0]["sha256_xor"] == "0" * 64
    assert result["tables"][0]["sha256_sum"] == "f" * 63 + "e"
    assert not benchmark.same_output(result, benchmark.aggregate([{"tables": [table(2, "0")]}]))


def test_hash_check_is_per_table():
    other = {**table(), "table": "s_web_order_lineitem"}
    left = benchmark.aggregate([{"tables": [table(), other]}])
    right = benchmark.aggregate([{"tables": [{**table(rows=2)}]}])
    assert left["rows"] == right["rows"]
    assert not benchmark.same_output(left, right)


def test_export_preserves_incomplete_status(tmp_path):
    class Args:
        output = tmp_path

    benchmark.export([{"label": "partial", "spec": {"mode": "generate"},
                       "status": "incomplete", "parallel": 2, "wall_seconds": 1.0,
                       "workers": []}], Args(), {})
    assert '"status": "incomplete"' in (tmp_path / "results.json").read_text()
    assert "incomplete" in (tmp_path / "measurements.csv").read_text()
