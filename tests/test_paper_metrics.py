import json
from pathlib import Path

import pytest

from ivmark.metrics import (
    CLOCK_HELPERS,
    COVERAGE_CATEGORIES,
    coverage_breakdown,
    critical_path_latency,
    paper_views,
    speedup_ratio,
    summed_view_time,
)


def test_topo_has_72_paper_views_and_2_clock_helpers():
    topo_path = Path(__file__).resolve().parents[1] / "workloads" / "topo.json"
    topo = json.loads(topo_path.read_text(encoding="utf-8"))
    assert len(topo["nodes"]) == 74
    assert CLOCK_HELPERS.issubset(topo["nodes"].keys())
    assert len(paper_views(topo)) == 72
    # All zero durations still validate acyclicity.
    assert critical_path_latency(topo, {}) == 0.0
    # Verify depends_on edges from topo.json are actually traversed (not ignored!).
    chain = {"dwd_store_sales": 10.0, "dws_sales_lines": 20.0, "dws_basket_pairs": 30.0}
    assert critical_path_latency(topo, chain) == pytest.approx(60.0)


def test_critical_path_vs_summed_time():
    topo = {
        "nodes": {
            "dwd_a": {"deps": []},
            "dwd_b": {"deps": []},
            "dws_c": {"deps": ["dwd_a", "dwd_b"]},
            "ads_d": {"deps": ["dws_c"]},
        }
    }
    durations = {"dwd_a": 100.0, "dwd_b": 40.0, "dws_c": 200.0, "ads_d": 50.0}
    assert critical_path_latency(topo, durations) == pytest.approx(350.0)
    assert summed_view_time(durations) == pytest.approx(390.0)


def test_speedup_and_coverage():
    assert speedup_ratio(1583.7, 199.0) == pytest.approx(7.958291457, rel=1e-6)
    assert speedup_ratio(100.0, 0.0) is None
    statuses = {f"v{i}": "active_incremental" for i in range(58)}
    for i in range(58, 72):
        statuses[f"v{i}"] = "unchanged"
    cov = coverage_breakdown(statuses)
    assert set(COVERAGE_CATEGORIES).issubset(cov.keys())
    assert cov["active_incremental"] == 58
    assert cov["unchanged"] == 14
    assert cov["total"] == 72
