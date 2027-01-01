# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""CSV summarization and native compute-cost collection for TPC-DI experiments."""
from __future__ import annotations

import csv
from pathlib import Path

from ..engines.base import SQLFailed, UnknownSubmission


def rows_csv(path, rows, fields):
    temporary = path.with_name('.' + path.name)
    with temporary.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fields, extrasaction='ignore')
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
    temporary.replace(path)


COST_METRICS = ('cpu_core_minutes', 'memory_gb_minutes', 'native_compute')
STORAGE_METRICS = ('storage_bytes', 'physical_storage_bytes', 'state_physical_bytes_observed')
DBX_UPDATE_IDS = ('workspace_id', 'pipeline_id', 'update_id')
DBX_STORAGE_FIELDS = ('active_bytes', 'total_bytes', 'coverage', 'update_id')


def systemy_node_metrics(node):
    evidence = node.get('native_refresh') or {}
    billing = node.get('native_billing') or {}
    metrics = {field: evidence.get(field) for field in DBX_UPDATE_IDS}
    for phase in ('before', 'after'):
        storage = evidence.get('storage_' + phase) or {}
        metrics.update({f'storage_{phase}_{field}': storage.get(field) for field in DBX_STORAGE_FIELDS})
    return {**metrics, 'original_statement_id': node.get('original_statement_id') or node.get('instance_id'),
            'native_dbu': billing.get('dbu'), 'billing_matched_records': billing.get('matched_records')}


def summaries(directory, report):
    node_rows, batch_rows = [], []
    systemy = report['platform'] == 'systemy'
    for batch in report.get('batches', []):
        for node in batch.get('nodes', []):
            node_rows.append({'platform': report['platform'], 'scale': report['scale'], 'batch': batch['batch'],
                              **node, **(systemy_node_metrics(node) if systemy else {})})
        for side in ('full', 'inc'):
            nodes = [n for n in batch.get('nodes', []) if n['side'] == side]
            successful = [n for n in nodes if n['status'] == 'SUCCESS']
            row = {'platform': report['platform'], 'scale': report['scale'], 'batch': batch['batch'],
                   'side': side, 'model_denominator': 50, 'succeeded': len(successful),
                   'failed': sum(n['status']=='FAILED' for n in nodes),
                   'unsupported': sum(n['status']=='UNSUPPORTED' for n in nodes),
                   'blocked_upstream': sum(n['status']=='BLOCKED_UPSTREAM' for n in nodes),
                   'prior_failure': sum(n['status']=='NOT_RUN_PRIOR_FAILURE' for n in nodes),
                   'unverified': sum(n['status']=='UNVERIFIED' for n in nodes),
                   'not_run': 50 - len(nodes),
                   'analytics_exports': sum(n.get('data_export_status')=='EXPORTED' for n in nodes),
                   'native_compute_unit': report.get('native_compute_unit'),
                   'incremental': sum(n.get('actual_mode')=='INCREMENTAL' for n in nodes),
                   'fallback_full': sum(n.get('actual_mode')=='FALLBACK_FULL' for n in nodes),
                   'no_data': sum(n.get('actual_mode')=='NO_DATA' for n in nodes),
                   'initial_full': sum(n.get('actual_mode')=='INITIAL_FULL' for n in nodes),
                   'cost_jobs_observed': sum(n.get('cpu_core_minutes') is not None and
                                             n.get('memory_gb_minutes') is not None for n in successful),
                   'dag_wall_seconds': batch.get('dag_wall_seconds'),
                   'side_wall_seconds': batch.get('side_wall_seconds', {}).get(side),
                   'source_wall_seconds': batch.get('source_wall_seconds'),
                   'result_comparison': 'NOT_RUN_BY_USER_REQUEST'}
            for metric in (*COST_METRICS, *STORAGE_METRICS):
                values = [n.get(metric) for n in successful]
                if metric in STORAGE_METRICS:
                    values = [int(v) if isinstance(v, str) and v.isdigit() else v for v in values]
                values = [v for v in values if type(v) in (int, float)]
                row[metric] = sum(values) if values else None
                row[metric+'_coverage'] = f'{len(values)}/{len(successful)}'
            batch_rows.append(row)
    rows_csv(directory/'node_results.csv', node_rows,
             ['platform','scale','batch','model','layer','side','status','configured_mode','resolved_mode',
              'actual_mode','native_refresh_action','is_incremental','instance_id','refresh_query_id',
              'latency_seconds','latency_scope',*COST_METRICS,'native_compute_unit','cost_status',
              *STORAGE_METRICS,'state_objects_observed','storage_observed_utc','storage_error',
              'record_num','export_file','data_export_status','data_error','blocked_by','error_code','error','result_comparison',
              *(['error_category','statement_state','original_statement_id','statement_latency_seconds',*DBX_UPDATE_IDS,
                 'native_dbu','billing_matched_records',
                 *(f'storage_{phase}_{field}' for phase in ('before', 'after') for field in DBX_STORAGE_FIELDS)]
                if systemy else [])])
    rows_csv(directory/'batch_results.csv', batch_rows,
             ['platform','scale','batch','side','model_denominator','succeeded','failed','unsupported','blocked_upstream',
              'prior_failure','unverified','not_run','incremental','fallback_full','no_data','initial_full','dag_wall_seconds',
              'side_wall_seconds','source_wall_seconds','analytics_exports','cost_jobs_observed','native_compute_unit',
              *(field for metric in (*COST_METRICS, *STORAGE_METRICS) for field in (metric, metric+'_coverage')),
              'result_comparison'])


NATIVE_COMPUTE_UNITS = {'systemx': 'SYSTEMX_CREDIT', 'systemy': 'SYSTEMY_DBU'}


def collect_cost(backend, report):
    unit = NATIVE_COMPUTE_UNITS.get(report['platform'])
    if not unit:
        return
    nodes = [row for batch in report['batches'] for row in batch['nodes']
             if row['status'] == 'SUCCESS' and row.get('instance_id')
             and row.get('cost_status') not in {'OBSERVED', 'UNATTRIBUTABLE_SHARED_WAREHOUSE'}]
    report['native_compute_unit'] = unit
    if report['platform'] == 'systemx':
        from ..systemx import retain_observed_refresh_metrics
        path = backend.directory / 'systemx-refresh-metrics.json'
        try:
            metrics = backend.collect_refresh_metrics(report)
            if path.exists():
                retain_observed_refresh_metrics(metrics, json.loads(path.read_text()))
            atomic_json(path, metrics)
        except Exception as error:
            report['cost_collection_error'] = backend._redact(str(error))
            return
        report.pop('cost_collection_error', None)
        by_id = {row['original_statement_id']: row for row in metrics['refreshes']}
        for batch in report['batches']:
            for row in batch['nodes']:
                found = by_id.get(row.get('instance_id'))
                if found:
                    amount = found['compute_credits']
                    row.update(native_compute=float(amount) if amount is not None else None,
                               native_compute_unit=unit, cost_status=found['compute_coverage'])
        return
    try:
        costs = backend.collect_cost(nodes) if nodes else {}
    except Exception as error:
        report['cost_collection_error'] = backend._redact(str(error))
        for row in nodes:
            if row.get('native_compute') is None:
                status = 'UNATTRIBUTABLE_SHARED_WAREHOUSE' if row.get('side') == 'full' else 'COLLECTION_UNAVAILABLE'
                row.update(native_compute_unit=unit, cost_status=status)
    else:
        report.pop('cost_collection_error', None)
        for row in nodes:
            cost = costs.get(row['instance_id'], {'native_compute_unit': unit, 'cost_status': 'PENDING'})
            if row.get('native_compute') is not None and cost['cost_status'] in {'PENDING', 'UNOBSERVED'}:
                continue  # A late/missing read is not evidence against an earlier observation.
            row.update(cost)

