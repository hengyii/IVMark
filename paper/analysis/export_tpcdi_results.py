# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Export allowlisted, partial TPC-DI measurements without private receipts."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import re
import shutil


NODE_FIELDS = [
    'platform', 'scale', 'batch', 'model', 'layer', 'side', 'status', 'actual_mode',
    'latency_seconds', 'cpu_core_minutes', 'memory_gb_minutes',
    'storage_bytes', 'physical_storage_bytes', 'state_physical_bytes_observed',
    'state_objects_observed', 'record_num', 'data_file', 'error_code', 'explanation',
    'result_comparison',
]
METRICS = ['cpu_core_minutes', 'memory_gb_minutes',
           'physical_storage_bytes', 'state_physical_bytes_observed']
BATCH_FIELDS = [
    'platform', 'scale', 'batch', 'side', 'phase', 'status', 'model_denominator',
    'succeeded', 'cancelled', 'failed', 'blocked', 'not_run', 'incremental',
    'no_data', 'fallback_full', 'initial_full', 'source_rows_committed',
    'source_wall_seconds', 'dag_wall_seconds',
] + [field for metric in METRICS for field in (metric, metric + '_coverage')]
BATCH_FIELDS += ['result_comparison']


def write_csv(path, rows, fields):
    with path.open('x', newline='') as handle:
        writer = csv.DictWriter(handle, fields, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)


def checked_metric(value):
    return value if isinstance(value, (int, float)) and value >= 0 else None


def export(source, output, terminal_evidence=None, run_suffix=''):
    from paper.experiments.tpcdi.models import load_models, SOURCE_REVISION

    models = {model['name']: model for model in load_models()}
    if output.exists() or not output.is_absolute() or not output.parent.is_dir():
        raise ValueError('Use a new absolute output directory with an existing parent')
    if not isinstance(run_suffix, str) or not re.fullmatch(r'[A-Za-z0-9_]*', run_suffix):
        raise ValueError('Run suffix must be a simple directory-name suffix')
    reports = {}
    for scale in (10, 100):
        directory = source / f'odps_sf{scale}{run_suffix}'
        report = json.loads((directory / 'report.json').read_text())
        if report['scale'] != scale or report['platform'] != 'odps':
            raise ValueError('Unexpected source scale/platform')
        reports[scale] = (directory, report)
    terminal = json.loads(terminal_evidence.read_text()) if terminal_evidence else []
    output.mkdir()
    data_dir = output / 'data'
    data_dir.mkdir()
    catalog = []
    data_files = {}
    for scale, (directory, report) in reports.items():
        for path in sorted((directory / 'data').glob('*_export.json')):
            receipt = json.loads(path.read_text())
            if receipt['status'] != 'EXPORTED':
                continue
            model, side, batch = receipt['model'], receipt['side'], receipt['batch']
            if model not in models or models[model]['layer'] != 'analytics' or side not in ('full', 'inc') or batch not in (1, 2, 3):
                raise ValueError('Unexpected data export identity')
            name = f'sf{scale}_b{batch}_{side}_{model}.csv'
            original = Path(receipt['data']['file'])
            if original.is_absolute() or '..' in original.parts or original.parts[0] != 'data':
                raise ValueError('Export file is outside its data directory')
            destination = data_dir / name
            shutil.copyfile(directory / original, destination)
            relative = 'data/' + name
            data_files[scale, batch, side, model] = relative
            catalog.append({'scale': scale, 'batch': batch, 'side': side, 'model': model,
                            'file': relative, 'rows_exported': receipt['data']['rows_exported'],
                            'bytes': destination.stat().st_size,
                            'scope': 'captured current output; not a reconstructed historical snapshot',
                            'null_marker': '\\N', 'comparison': 'NOT_RUN_BY_USER_REQUEST'})
    nodes, batches = [], []
    for scale, (directory, report) in reports.items():
        completed = {batch['batch']: batch for batch in report['batches']}
        by_identity = {(batch['batch'], node['side'], node['model']): node
                       for batch in report['batches'] for node in batch['nodes']}
        confirmed = {item['instance_id']: item for item in terminal if item['scale'] == scale}
        for batch in (1, 2, 3):
            current = completed.get(batch, {})
            for side in ('full', 'inc'):
                for model, definition in models.items():
                    key = batch, side, model
                    original = by_identity.get(key)
                    row = {'platform': 'odps', 'scale': scale, 'batch': batch, 'side': side,
                           'model': model, 'layer': definition['layer'],
                           'result_comparison': 'NOT_RUN_BY_USER_REQUEST'}
                    if original:
                        for field in ('status', 'actual_mode'):
                            row[field] = original.get(field)
                        for field in NODE_FIELDS:
                            if field.endswith('_bytes') or field.endswith('_minutes') or field in ('latency_seconds','record_num','state_objects_observed'):
                                row[field] = checked_metric(original.get(field))
                        if original.get('error'):
                            code = re.search(r'ODPS-\d+', original['error'])
                            row['error_code'] = code[0] if code else ''
                            row['explanation'] = 'Execution failed; private error details excluded'
                    else:
                        job = directory / 'jobs' / f'b{batch}_{side}_{model}.json'
                        event = json.loads(job.read_text()) if job.exists() else None
                        record = confirmed.get(event.get('instance_id')) if event else None
                        if record and record.get('cancelled'):
                            row.update(status='CANCELLED_TIMEOUT', actual_mode='UNKNOWN',
                                       latency_seconds=record.get('server_lifecycle_seconds'),
                                       error_code='ODPS-0424171',
                                       explanation='Controller wait deadline triggered cancellation; not a SQL support rejection')
                        elif event:
                            row.update(status='UNCONFIRMED', actual_mode='UNKNOWN',
                                       explanation='Operation receipt was not completed; no success inferred')
                        elif batch in completed:
                            row.update(status='BLOCKED_UPSTREAM', actual_mode='NOT_RUN',
                                       explanation='Parent dim_customer refresh did not finish; operation not submitted')
                        else:
                            row.update(status='NOT_RUN', actual_mode='NOT_RUN',
                                       explanation='Source batch was not applied and refresh was not submitted')
                    row['data_file'] = data_files.get((scale, batch, side, model), '')
                    nodes.append(row)
                group = [n for n in nodes if n['scale'] == scale and n['batch'] == batch and n['side'] == side]
                success = [n for n in group if n['status'] == 'SUCCESS']
                statuses = Counter(n['status'] for n in group)
                modes = Counter(n.get('actual_mode') for n in group)
                aggregate = {'platform': 'odps', 'scale': scale, 'batch': batch, 'side': side,
                             'phase': 'INITIALIZATION' if batch == 1 else 'INCREMENTAL_BATCH',
                             'status': 'COMPLETE' if len(success) == 50 else 'PARTIAL' if current else 'NOT_RUN',
                             'model_denominator': 50, 'succeeded': len(success),
                             'cancelled': statuses['CANCELLED_TIMEOUT'], 'failed': statuses['FAILED'],
                             'blocked': statuses['BLOCKED_UPSTREAM'], 'not_run': statuses['NOT_RUN'],
                             'incremental': modes['INCREMENTAL'], 'no_data': modes['NO_DATA'],
                             'fallback_full': modes['FALLBACK_FULL'], 'initial_full': modes['INITIAL_FULL'],
                             'source_rows_committed': current.get('source_rows_committed'),
                             'source_wall_seconds': current.get('source_wall_seconds') if batch != 1 else None,
                             'dag_wall_seconds': current.get('dag_wall_seconds') if batch != 1 else None,
                             'result_comparison': 'NOT_RUN_BY_USER_REQUEST'}
                for metric in METRICS:
                    values = [n[metric] for n in success if n.get(metric) is not None]
                    aggregate[metric] = sum(values) if values else None
                    aggregate[metric + '_coverage'] = f'{len(values)}/50'
                batches.append(aggregate)
    write_csv(output / 'node_results.csv', nodes, NODE_FIELDS)
    write_csv(output / 'batch_results.csv', batches, BATCH_FIELDS)
    manifest = {
        'dataset': 'tpcdi_odps_sf10_sf100_20261217', 'status': 'PARTIAL_STOPPED',
        'platform': 'odps', 'scales': [10, 100], 'batches': [1, 2, 3],
        'workload': {'source': 'openivm/ivm-bench', 'revision': SOURCE_REVISION,
                     'models': 50, 'analytics_models': 5,
                     'adaptations': ['ODPS MAPJOIN for single-row aggregate CROSS JOIN',
                                     'USING to equivalent ON', 'numeric cash flag CASE',
                                     'sample STDDEV and equivalent timestamp/window dialect translations']},
        'inputs': {'generator': 'official DIGen 1.1.0', 'selection': 'complete model-referenced sources; no row sampling',
                   'raw_files_included': False, 'generator_binaries_included': False,
                   'source_semantics': 'standard openivm append staging; physical ingest key excluded from business SQL'},
        'coverage': {'initialization': 'both scales FULL 50/50 and MV initialization 50/50',
                     'first_increment': 'both scales FULL 50/50; INC 19 INCREMENTAL, 20 NO_DATA, one cancelled, ten blocked',
                     'second_increment': 'NOT_RUN', 'full_experiment_completed': False,
                     'cancelled_node': 'dim_customer', 'root_cause_confirmed': False},
        'measurement': {'latency_seconds': 'original server instance lifecycle; cancelled lifecycle is not successful refresh latency',
                        'cpu_core_minutes': 'Cost.CPU / 100 / 60 in the tested endpoint, text summary fallback',
                        'memory_gb_minutes': 'Cost.Memory / 1024 / 60 in the tested endpoint, text summary fallback',
                        'physical_storage_bytes': 'visible table metadata; may include retained historical data',
                        'state_physical_bytes_observed': 'only discoverable execution-output state tables; not exhaustive',
                        'aggregate_scope': 'observed successful node metrics only; cancellations not silently included',
                        'initialization_wall_time': 'not published: recovery intervals cannot establish continuous whole-DAG latency',
                        'result_comparison': 'NOT_RUN_BY_USER_REQUEST', 'missing_values': 'empty CSV cells, not zero'},
        'data_exports': catalog, 'export_coverage': '20 captured outputs; earlier overwritten snapshots not reconstructed',
        'privacy': {'excluded': ['credentials', 'internal endpoints', 'account/project identifiers',
                                 'absolute local paths', 'original instance/upload IDs', 'raw logs and SQL receipts']},
        'release': {'publicly_pushed': False, 'official_tpcdi_result': False,
                    'pending': ['third-party license review', 'disclosure approval', 'completion of remaining experiment stages']},
    }
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--terminal-evidence', type=Path)
    parser.add_argument('--run-suffix', default='', help='Optional suffix of scale ledger directory names')
    args = parser.parse_args()
    result = export(args.source, args.output, args.terminal_evidence, args.run_suffix)
    print(json.dumps({'status': result['status'], 'data_files': len(result['data_exports'])}))


if __name__ == '__main__':
    main()
