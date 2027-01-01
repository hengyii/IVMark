"""Shared TPC-DS experiment helpers (paths, timeline, SQL templates, Q39 constants)."""
from __future__ import annotations

from pathlib import Path
from string import Template

ASSETS = Path(__file__).resolve().parents[3] / 'workloads' / 'tpcds' / 'templates'
Q39_FLOAT_TOLERANCE = 1e-12
_Q39_KEYS = tuple(f'inv{side}_{column}' for side in (1, 2)
                  for column in ('w_warehouse_sk', 'i_item_sk', 'd_moy'))
_Q39_VALUES = ('inv1_mean', 'inv1_cov', 'inv2_mean', 'inv2_cov')


def timeline(lo, hi, rounds):
    span = hi - lo
    cutoff = lo + span * 80 // 100
    step = max(1, span // 100)
    if span <= 0 or cutoff + rounds * step > hi:
        raise ValueError('Source store_sales timeline does not cover requested Reuse rounds')
    windows = []
    for index in range(1, rounds + 1):
        fraction = step / (cutoff - lo)
        windows.append(dict(round=index, prev_cutoff=cutoff, new_cutoff=cutoff + step,
                            update_rate=f'{fraction * 2 / 7:.10f}',
                            delete_rate=f'{fraction / 7:.10f}',
                            scd_update_rate=f'{fraction / 9:.10f}'))
        cutoff += step
    return lo + span * 80 // 100, windows


def template_sql(path, **values):
    script = '\n'.join(line for line in path.read_text().splitlines() if not line.lstrip().startswith('--'))
    return Template(script.strip().rstrip(';')).substitute(values)


def delta_templates():
    return [(table.name, op, table / f'{op}.sql')
            for table in sorted((ASSETS / 'delta').iterdir())
            for op in ('insert', 'update', 'delete') if (table / f'{op}.sql').is_file()]
