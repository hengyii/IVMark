"""Paper-aligned evaluation metrics for IVMark (Section 4.3 & Section 5).

Key conventions:
- Coverage is reported over the 72 business views in workloads/topo.json
  (excluding the 2 internal clock helper views in CLOCK_HELPERS)
  using six mutually exclusive categories: active_incremental, unchanged,
  full_fallback, unsupported, failed, and blocked_upstream.
- Headline latency speedup uses parallel DAG critical-path latency (L_CP),
  computed strictly separately from summed per-view refresh time (T_sum).
- Normalized speedup ratios are FULL / INC, so values > 1.0 favor INC.
"""

from __future__ import annotations

from collections import deque
from typing import Dict, Iterable, Mapping, Optional, Tuple


CLOCK_HELPERS = frozenset({"pipeline_visible_dates", "pipeline_window_28d"})


def paper_views(topo: Mapping[str, object]) -> list[str]:
    """Return the 72 evaluated business views (excluding internal clock helpers)."""
    nodes = topo.get("nodes", topo)
    if not isinstance(nodes, Mapping):
        raise ValueError("topology must contain a mapping under 'nodes'")
    return [str(name) for name in nodes if str(name) not in CLOCK_HELPERS]


COVERAGE_CATEGORIES = (
    "active_incremental",
    "unchanged",
    "full_fallback",
    "unsupported",
    "failed",
    "blocked_upstream",
)


def _node_deps(topo: Mapping[str, object]) -> Dict[str, Tuple[str, ...]]:
    nodes = topo.get("nodes", topo)
    if not isinstance(nodes, Mapping):
        raise ValueError("topology must contain a mapping under 'nodes'")
    deps: Dict[str, Tuple[str, ...]] = {}
    for name, info in nodes.items():
        if isinstance(info, Mapping):
            raw_deps = info.get("depends_on") or info.get("deps") or info.get("dependencies") or ()
        else:
            raw_deps = ()
        deps[str(name)] = tuple(str(d) for d in raw_deps if str(d) in nodes)
    return deps


def critical_path_latency(
    topo: Mapping[str, object],
    view_seconds: Mapping[str, float],
    active_views: Optional[Iterable[str]] = None,
) -> float:
    """Compute parallel DAG critical-path latency L_CP in seconds.

    Independent views execute concurrently; each view starts once all of its
    in-graph predecessors finish. Views absent from ``view_seconds`` contribute 0.
    """
    deps = _node_deps(topo)
    allowed = set(deps) if active_views is None else {v for v in active_views if v in deps}
    indeg: Dict[str, int] = {v: 0 for v in allowed}
    children: Dict[str, list[str]] = {v: [] for v in allowed}
    for v in allowed:
        for u in deps[v]:
            if u in allowed:
                indeg[v] += 1
                children[u].append(v)

    queue = deque(v for v, d in indeg.items() if d == 0)
    finish: Dict[str, float] = {}
    visited = 0
    while queue:
        v = queue.popleft()
        visited += 1
        start = max((finish[u] for u in deps[v] if u in allowed), default=0.0)
        finish[v] = start + max(0.0, float(view_seconds.get(v, 0.0)))
        for nxt in children[v]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                queue.append(nxt)

    if visited != len(allowed):
        raise ValueError("topology contains a cycle")
    return max(finish.values(), default=0.0)


def summed_view_time(
    view_seconds: Mapping[str, float],
    views: Optional[Iterable[str]] = None,
) -> float:
    """Compute summed per-view refresh time T_sum (distinct from L_CP)."""
    keys = view_seconds.keys() if views is None else views
    return sum(max(0.0, float(view_seconds.get(v, 0.0))) for v in keys)


def speedup_ratio(full_value: float, inc_value: float) -> Optional[float]:
    """Return normalized FULL / INC speedup (>1.0 favors INC)."""
    if inc_value <= 0:
        return None
    return float(full_value) / float(inc_value)


def coverage_breakdown(
    statuses: Mapping[str, str],
    expected_views: Optional[Iterable[str]] = None,
) -> Dict[str, int]:
    """Count views in each canonical coverage category."""
    counts = {cat: 0 for cat in COVERAGE_CATEGORIES}
    targets = statuses.keys() if expected_views is None else list(expected_views)
    for v in targets:
        st = statuses.get(v, "failed")
        if st not in counts:
            raise ValueError(f"unknown coverage category: {st!r}")
        counts[st] += 1
    counts["total"] = sum(counts[c] for c in COVERAGE_CATEGORIES)
    return counts
