# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import fcntl
import hashlib
import json
import math
import os
import re
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from pathlib import Path

from ..common import PublicationUnverified
from . import inputs
from .odps_backend import (
    ODPSBackend, SQLFailed, UnknownSubmission, atomic_json, environment_credentials, identifier,
)

ROOT = Path(__file__).resolve().parent
REPOSITORY_ROOT = ROOT.parents[2]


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


def model_dict():
    from .models import load_models
    values = load_models()
    return values if isinstance(values, dict) else {model['name']: model for model in values}


def source_columns(name):
    return inputs.SPEC[name]['columns']


def source_rows(name, directory, batch):
    return iter(inputs.rows(name, directory, batch))


def source_replay_plan(config, scale, sources, input_report):
    """Audit an r4-format replay report and original INSERT receipts, not its upstream report links."""
    options = config.get('options', {})
    if 'source_replay_ledgers' not in options:
        if 'source_replay_snapshot' in options:
            raise ValueError('source_replay_snapshot requires source_replay_ledgers')
        return None
    ledgers = options['source_replay_ledgers']
    strategy = options.get('source_replay_snapshot', 'ledger')
    if config['platform'] != 'systemx':
        raise ValueError('source_replay_ledgers is only supported for SystemX')
    if strategy not in ('ledger', 'capture'):
        raise ValueError('source_replay_snapshot must be ledger or capture')
    if (type(ledgers) is not dict or not ledgers.keys() <= {'10', '100'}
            or any(type(path) is not str or not Path(path).is_absolute() for path in ledgers.values())
            or str(scale) not in ledgers):
        raise ValueError('source_replay_ledgers must supply an absolute prior report path for each selected scale')

    from ..systemx import _target, _id
    from .systemx_backend import SystemXBackend

    report_path = Path(ledgers[str(scale)]).resolve(strict=True)
    if report_path.name != 'report.json' or report_path.is_relative_to(REPOSITORY_ROOT):
        raise ValueError('Expected an external SystemX scale report.json for source reuse')
    raw = report_path.read_bytes()
    prior = json.loads(raw)
    original = prior['config']
    if (prior.get('platform') != 'systemx' or original.get('platform') != 'systemx'
            or type(prior.get('scale')) is not int or prior['scale'] != scale
            or prior.get('workload') != 'openivm_standard_50'
            or prior.get('status') not in ('COMPLETE', 'COMPLETE_WITH_UNSUPPORTED_OR_FAILURES')
            or original.get('batches') != [1, 2, 3]):
        raise ValueError('Prior SystemX report is not a terminal official run for this scale')
    target, old_target = (_target(c['connection']['target']) for c in (config, original))
    scope = target['database'] + '.' + target['schema']
    if any(target[key].lower() != old_target[key].lower() for key in ('account', 'database', 'schema')):
        raise ValueError('Prior SystemX source scope differs from the new account/database/schema')
    if (original.get('input_directory') != config['input_directory']
            or original['input_dirs'].get(str(scale)) != config['input_dirs'][str(scale)]
            or not input_report.get('input_files')
            or any(prior.get(key) != input_report.get(key) for key in ('generation_report', 'generation', 'input_files'))):
        raise ValueError('Prior SystemX report does not match the official DIGen input and inventory')

    identifier = SystemXBackend.identifier
    prefix = original['prefix']
    identifier(prefix)
    prior_tables = {source: f'{prefix}_s{scale}_src_{source}' for source in sources}
    destinations = {identifier(table) for table in sources.values()}
    if (prior.get('sources') != prior_tables
            or destinations & {identifier(table) for table in prior_tables.values()}):
        raise ValueError('Source map differs from the frozen source set or the SystemX destination is not fresh')
    batches = prior['batches']
    if ([record.get('batch') for record in batches] != [1, 2, 3]
            or any(type(record['batch']) is not int or record.get('status') != 'COMPLETE' for record in batches)):
        raise ValueError('Prior SystemX source batches must be complete and in order')

    plan = {source: {'table': table, 'strategy': strategy, 'batches': {}}
            for source, table in prior_tables.items()}
    names_by_table = {table: source for source, table in prior_tables.items()}
    seen_ids = set()
    jobs = report_path.parent / 'jobs'
    for record in batches:
        batch = record['batch']
        seen_tables, total = set(), 0
        for upload in record['uploads']:
            table = upload.get('table')
            if (table not in names_by_table or table in seen_tables or upload.get('batch') != batch
                    or upload.get('mode') != 'SYSTEMX_REPLAY_OFFICIAL_BATCH'):
                raise ValueError('Invalid prior SystemX replay entry for batch ' + str(batch))
            count, parts = upload.get('rows_committed'), upload.get('parts')
            if type(count) is not int or not 0 <= count < (1 << 48) or type(parts) is not list or len(parts) != 1:
                raise ValueError('Invalid prior SystemX replay row count or parts: ' + table)
            part = parts[0]
            iid = _id(part.get('instance_id'))
            if iid in seen_ids or type(part.get('rows')) is not int or part['rows'] != count:
                raise ValueError('Invalid or duplicate prior SystemX replay part: ' + table)
            upstream = identifier(upload.get('reused_from'))
            if upstream in destinations or upstream == identifier(table):
                raise ValueError('New SystemX destinations must not overlap prior replay sources')
            source = names_by_table[table]
            columns = ', '.join(['_INGEST_ID', *(identifier(column) for column, _ in source_columns(source))])
            sql = (f'INSERT INTO {scope}.{identifier(table)} ({columns}) SELECT {columns} FROM {scope}.{upstream} '
                   f'WHERE _INGEST_ID >= {batch << 48} AND _INGEST_ID < {(batch + 1) << 48}')
            key = f'replay_b{batch}_{table}'
            receipt = json.loads((jobs / (key + '.json')).read_text())
            rows = receipt.get('rows')
            if (receipt.get('key') != key or receipt.get('status') != 'SUCCESS'
                    or receipt.get('purpose') != 'source_append' or receipt.get('instance_id') != iid
                    or receipt.get('sql') != sql or receipt.get('columns') != ['number of rows inserted']
                    or rows != [[count]] or type(rows[0][0]) is not int
                    or json.loads((jobs / f'uploaded_b{batch}_{table}.json').read_text()) != upload):
                raise ValueError('Prior SystemX replay statement receipt does not match: ' + key)
            if plan[source].setdefault('upstream', scope + '.' + upstream) != scope + '.' + upstream:
                raise ValueError('Prior SystemX replay changed upstream relations: ' + table)
            plan[source]['batches'][str(batch)] = {'rows': count, 'instance_id': iid}
            seen_ids.add(iid)
            seen_tables.add(table)
            total += count
        if seen_tables != names_by_table.keys() or record.get('source_rows_committed') != total:
            raise ValueError('Prior SystemX replay sources or batch row total are incomplete')
    return {'prior_report': str(report_path), 'report_sha256': hashlib.sha256(raw).hexdigest(), 'sources': plan}


class ScaleRun:
    def __init__(self, config, scale, backend, *, resume_systemy=False):
        self.config, self.scale, self.backend = config, scale, backend
        self.resume_systemy = resume_systemy
        self.source_replay = None
        self.directory = backend.directory
        input_root = Path(config['input_directory'])
        if not input_root.is_absolute():
            raise ValueError('input_directory must be explicitly injected as an absolute path')
        self.input_dir = (input_root / config['input_dirs'][str(scale)]).resolve()
        if not self.input_dir.is_relative_to(input_root.resolve()):
            raise ValueError('Scale input must be inside input_directory')
        self.models = model_dict()
        self.prefix = config['prefix'] + f'_s{scale}'
        sources = {source for model in self.models.values() for source in model['sources']}
        self.sources = {name: self.prefix + '_src_' + name for name in sorted(sources)}
        render = backend.render_identifier
        self.source_relations = {name: '(SELECT ' + ', '.join(render(c) for c, _ in source_columns(name))
                                 + ' FROM ' + render(table) + ') ' + render(name)
                                 for name, table in self.sources.items()}
        self.maps = {side: {name: self.prefix + '_' + side + '_' + name + config.get('table_suffixes', {}).get(name, '') for name in self.models}
                     for side in ('full','inc')}
        self.report_path = self.directory/'report.json'
        if self.report_path.exists():
            self.report = json.loads(self.report_path.read_text())
            if self.report['config'] != config:
                raise UnknownSubmission('Config differs from original run')
            if config['platform'] == 'systemx' and any(
                    row['side'] == 'inc' and row['status'] == 'SUCCESS'
                    and (row.get('resolved_mode') != 'INCREMENTAL'
                         or row.get('configured_mode') not in (None, 'INCREMENTAL')
                         or row.get('actual_mode') == 'FALLBACK_FULL')
                    for batch in self.report['batches'] for row in batch.get('nodes', [])):
                raise UnknownSubmission('Previous SystemX run is not strictly incremental; use a fresh namespace')
        elif resume_systemy:
            raise UnknownSubmission('SystemY resume requires the original scale report')
        else:
            self.report = {'platform': config['platform'], 'scale': scale, 'config': config,
                           'status':'PREPARING', 'workload':'openivm_standard_50',
                           'result_comparison':'NOT_RUN_BY_USER_REQUEST', 'batches':[],
                           'sources': self.sources, 'tables': self.maps,
                           'cu_method': {
                               'odps': 'separately measured CPU core-min and memory GB-min; no CU estimate',
                               'systemx': 'attributed query credits for FULL SQL or native refresh; excludes idle credits',
                               'systemy': 'billed DBUs attributed to native update IDs; shared FULL SQL is unallocated',
                           }[config['platform']],
                           'source_mode':'official DIGen three batches, staging append as openivm standard',
                           'storage_scope':'visible objects; hidden MV state not guaranteed observable'}
        if resume_systemy:
            self.verify_systemy_resume()
        else:
            atomic_json(self.report_path, self.report)

    def persist(self):
        atomic_json(self.report_path, self.report)
        summaries(self.directory, self.report)

    def input_inventory(self):
        report = self.input_dir / 'digen_report.txt'
        if not report.exists() or not all((self.input_dir/f'Batch{b}').is_dir() for b in (1,2,3)):
            raise ValueError('Official generation is incomplete for SF' + str(self.scale))
        inventory = {'generation_report': report.read_text()}
        generation = self.input_dir / 'generation_events.jsonl'
        if generation.exists():
            last = json.loads(generation.read_text().splitlines()[-1])
            if last.get('event') != 'finished' or not last.get('success'):
                raise ValueError('Generator has not reported successful completion')
            inventory['generation'] = last
        inventory['input_files'] = [{'path': str(p.relative_to(self.input_dir)), 'bytes': p.stat().st_size}
                                    for p in sorted(self.input_dir.glob('Batch*/*')) if p.is_file()]
        return inventory

    def verify_systemy_sources(self, record, statement_ids):
        batch = record['batch']
        tables, part_keys, total = set(), set(), 0
        backend = self.backend
        for upload in record['uploads']:
            table = upload['table']
            if (table not in self.sources.values() or table in tables or upload.get('batch') != batch
                    or upload.get('mode') != 'PARQUET_COPY_APPEND'
                    or upload != backend.resume_receipt(f'uploaded_b{batch}_{table}')):
                raise UnknownSubmission('SystemY upload summary does not match: ' + table)
            tables.add(table)
            count = 0
            for part_number, part in enumerate(upload['parts']):
                key = f'upload_b{batch}_{table}_{part_number}'
                part_keys.add(key)
                remote = backend.remote_path(table, batch, f'part_{part_number:06d}.parquet')
                transfer = backend.resume_receipt('transfer_' + key)
                copy = backend.resume_statement('copy_' + key, backend.copy_sql(table, remote), 'source_append')
                iid, rows = copy['instance_id'], part.get('rows')
                if (transfer.get('status') != 'UPLOADED' or transfer.get('remote') != remote
                        or transfer.get('bytes') != part.get('bytes') or part.get('remote') != remote
                        or copy['status'] != 'SUCCESS' or iid != part.get('instance_id') or iid in statement_ids
                        or type(rows) is not int or rows <= 0 or backend.copy_rows(copy, copy['rows']) != rows):
                    raise UnknownSubmission('SystemY source append receipt does not match: ' + key)
                statement_ids.add(iid)
                count += rows
            if type(upload.get('rows_committed')) is not int or upload['rows_committed'] != count:
                raise UnknownSubmission('SystemY source row total does not match: ' + table)
            total += count
        if (tables != set(self.sources.values()) or record.get('source_rows_committed') != total
                or any({path.stem.removeprefix(prefix) for path in backend.job_dir.glob(f'{prefix}upload_b{batch}_*.json')}
                       != part_keys for prefix in ('copy_', 'transfer_'))):
            raise UnknownSubmission(f'SystemY batch {batch} sources are not fully accounted for')

    def verify_systemy_resume(self):
        report, backend = self.report, self.backend
        batches = report['batches']
        if (report.get('platform') != 'systemy' or report.get('scale') != self.scale
                or report.get('workload') != 'openivm_standard_50'
                or report.get('status') not in {'BATCH_2', 'STOPPED_OR_FAILED'}
                or report.get('sources') != self.sources or report.get('tables') != self.maps
                or [(b['batch'], b['status']) for b in batches] != [(1, 'COMPLETE'), (2, 'REFRESHING')]
                or any(backend.job_dir.glob('*b3_*'))):
            raise UnknownSubmission('SystemY resume requires completed B1, refreshing B2 and untouched B3')
        inventory = self.input_inventory()
        if not inventory['input_files'] or any(report.get(k) != inventory.get(k) for k in (
                'generation_report', 'generation', 'input_files')):
            raise UnknownSubmission('SystemY input inventory differs from the original run')
        self.compile_definitions(write=False)
        expected = {(side, name) for side in self.maps for name in self.models}
        terminal_statuses = {'SUCCESS', 'FAILED', 'UNSUPPORTED', 'UNVERIFIED',
                             'BLOCKED_UPSTREAM', 'NOT_RUN_PRIOR_FAILURE'}
        statement_ids, previous = set(), {}
        for record in batches:
            batch = record['batch']
            self.verify_systemy_sources(record, statement_ids)
            nodes = {(row['side'], row['model']): row for row in record['nodes']}
            missing = expected - nodes.keys()
            if (len(nodes) != len(record['nodes']) or nodes.keys() - expected
                    or (batch == 1 and missing) or (batch == 2 and not missing)):
                raise UnknownSubmission('SystemY resume requires a complete B1 and a partial B2 DAG')
            for side, name in sorted(expected):
                row = nodes.get((side, name))
                key = f'b{batch}_{side}_{name}'
                model = self.models[name]
                dependencies = [nodes.get((side, ref)) for ref in model['refs']]
                if row is not None:
                    if (row.get('status') not in terminal_statuses or row.get('layer') != model['layer']
                            or any(dep is None for dep in dependencies)):
                        raise UnknownSubmission('Unsafe saved SystemY DAG node: ' + key)
                    if row['status'] != 'SUCCESS':
                        continue
                if (row is None and side != 'inc' or any(dep is None or dep['status'] != 'SUCCESS' for dep in dependencies)
                        or (batch == 2 and previous[side, name]['status'] != 'SUCCESS')):
                    raise UnknownSubmission('Unexpected SystemY refresh or missing DAG node: ' + key)
                target, query = self.maps[side][name], self.queries[side, name]
                if side == 'full':
                    sql, purpose = backend.full_sql(target, query, batch == 1), 'full_initialize' if batch == 1 else 'full_refresh'
                elif batch == 1:
                    sql, purpose = backend.create_mv_sql(target, query), 'mv_initialize'
                else:
                    sql, purpose = backend.refresh_sql(target), 'refresh'
                event = backend.resume_statement(key, sql, purpose)
                iid = event['instance_id']
                if iid in statement_ids or (row is not None and (event['status'] != 'SUCCESS' or row.get('instance_id') != iid)):
                    raise UnknownSubmission('SystemY DAG and statement receipt differ: ' + key)
                statement_ids.add(iid)
                if side == 'inc':
                    backend.restore_refresh(key, target, event, row, initial=batch == 1)
            previous = nodes

    def prepare(self):
        self.report.update(self.input_inventory())
        replay = source_replay_plan(self.config, self.scale, self.sources, self.report)
        self.compile_definitions()
        if replay is not None:
            self.report.update(status='VERIFYING_SOURCE_REPLAY', source_replay=replay,
                               source_mode='Verified SystemX replay of official DIGen batches')
            self.persist()
            verified = {source: self.backend.replay_source(table, source_columns(source), replay['sources'][source])
                        for source, table in self.sources.items()}
            self.source_replay = verified
            replay['sources'] = verified
        self.report['status'] = 'CREATING_SOURCES'
        self.persist()
        with ThreadPoolExecutor(max_workers=self.config['sql_workers']) as pool:
            futures = [pool.submit(self.backend.create_source, table, source_columns(source))
                       for source, table in self.sources.items()]
            for future in as_completed(futures):
                future.result()

    def compile_definitions(self, *, write=True):
        from .models import compile_query

        self.queries = {}
        for side, tables in self.maps.items():
            for name, model in self.models.items():
                query = compile_query(model, self.config['platform'], tables, self.source_relations).strip().rstrip(';')
                self.queries[side, name] = query
                if not write:
                    continue
                target = tables[name]
                if side == 'inc':
                    statement = self.backend.create_mv_sql(target, query)
                else:
                    statement = self.backend.full_sql(target, query, True)
                (self.backend.sql_dir / f'definition_{side}_{name}.sql').write_text(statement + ';\n')

    def apply(self, batch):
        self.backend.check()
        if self.source_replay is None and 'source_replay_ledgers' in self.config.get('options', {}):
            raise PublicationUnverified('Requested SystemX source replay has not been verified')
        with ThreadPoolExecutor(max_workers=self.config['upload_workers']) as pool:
            if self.source_replay is not None:
                futures = {pool.submit(self.backend.replay_source, table, source_columns(name),
                                       self.source_replay[name], batch=batch): name for name, table in self.sources.items()}
            else:
                futures = {pool.submit(self.backend.upload, table, batch, source_rows(name, self.input_dir, batch),
                                       source_columns(name)): name for name, table in self.sources.items()}
            uploads = []
            for future in as_completed(futures):
                uploaded = future.result()
                uploads.append(uploaded)
                print(json.dumps({'scale': self.scale, 'batch': batch, 'source': futures[future],
                                  'rows_committed': uploaded.get('rows_committed'),
                                  'reused': bool(uploaded.get('reused_from'))}), flush=True)
        return uploads

    def node(self, model, side, batch):
        target = self.maps[side][model['name']]
        key = f'b{batch}_{side}_{model["name"]}'
        row = {'model':model['name'], 'layer':model['layer'], 'side':side,
               'status':'RUNNING', 'result_comparison':'NOT_RUN_BY_USER_REQUEST'}
        try:
            query = self.queries[side, model['name']]
            if side=='full':
                statement = self.backend.full_sql(target, query, batch == 1)
                event, _ = self.backend.execute(key, statement, 'full_initialize' if batch==1 else 'full_refresh')
                row['actual_mode'] = 'FULL'
            else:
                event = self.backend.create_mv(key,target,query) if batch==1 else self.backend.refresh(key,target)
                row['actual_mode'] = event['actual_mode']
            row.update({name:event[name] for name in
                        ('instance_id','original_statement_id','statement_ids','refresh_query_id','native_refresh',
                         'configured_mode','resolved_mode','native_refresh_action','is_incremental','latency_seconds',
                         'statement_latency_seconds','latency_scope','cpu_core_minutes','memory_gb_minutes') if name in event})
            if side == 'inc':
                mode = row['actual_mode']
                if mode == 'FAILED':
                    raise SQLFailed(str(event.get('refresh_history')))
                if mode in {'FALLBACK_FULL', 'FULL'} or (batch != 1 and mode == 'INITIAL_FULL'):
                    raise SQLFailed(f'Unexpected full refresh on the incremental side: {mode}')
                if mode not in {'INITIAL_FULL', 'INCREMENTAL', 'NO_DATA'}:
                    raise UnknownSubmission('Refresh mode or terminal evidence is missing: ' + event['instance_id'])
            row['status'] = 'SUCCESS'
            if self.config['platform'] == 'odps':
                row.update(self.observe_node_storage(batch, row))
            return row
        except UnknownSubmission:
            raise
        except Exception as error:
            row.update(status='UNVERIFIED' if isinstance(error, PublicationUnverified) else 'FAILED',
                       error=self.backend._redact(str(error)))
            path = self.backend.event_path(key)
            if path.exists():
                event=json.loads(path.read_text())
                row.update({name: event[name] for name in ('instance_id', 'latency_seconds',
                           'cpu_core_minutes', 'memory_gb_minutes') if name in event})
            else:
                event={}
            code = getattr(error, 'code', None) or event.get('error_code')
            row['error_code'] = code
            if self.config['platform'] == 'systemy':
                from .systemy_backend import SystemYBackend
                category = getattr(error, 'error_category', None) or event.get('error_category')
                if not category:
                    category = (SystemYBackend.sql_error_category(code) if isinstance(error, SQLFailed)
                                else 'REFRESH_EVIDENCE_UNAVAILABLE' if isinstance(error, PublicationUnverified)
                                else 'IMPLEMENTATION_ERROR')
                row['error_category'] = category
                if event.get('instance_id'):
                    row['original_statement_id'] = event['instance_id']
                if state := getattr(error, 'statement_state', None) or event.get('statement_state'):
                    row['statement_state'] = state
                if side == 'inc' and category == 'INCREMENTAL_REJECTED':
                    row['status'] = 'UNSUPPORTED'
            elif (side == 'inc' and (getattr(error, 'incremental_rejected', False)
                                     or event.get('incremental_rejected')
                                     or (self.config['platform'] == 'odps' and str(code).startswith('UNSUPPORTED_FEATURE')))):
                row['status'] = 'UNSUPPORTED'
            return row

    def observe_node_storage(self, batch, row):
        side, name = row['side'], row['model']
        target = self.maps[side][name]
        observed_at = datetime.now(timezone.utc).isoformat()
        try:
            if self.config['platform'] == 'systemy' and side == 'inc':
                snapshot = (row.get('native_refresh') or {}).get('storage_after') or {}
                # Never replace an update-bound metric with a later observation of the current view.
                storage = {'table': target, 'size': snapshot.get('active_bytes'),
                           'physical_size': snapshot.get('total_bytes'), 'record_num': None,
                           'coverage': snapshot.get('coverage', 'UNOBSERVED'), 'error': snapshot.get('error')}
            else:
                storage = self.backend.storage(target)
            result = dict(storage_bytes=storage.get('size'),physical_storage_bytes=storage.get('physical_size'),
                          record_num=storage.get('record_num'),storage=storage,storage_observed_utc=observed_at)
            if storage.get('error'):
                result['storage_error'] = storage['error']
            if side == 'inc':
                if self.config['platform'] == 'systemx' and row.get('native_refresh'):
                    from ..systemx import refresh_storage_snapshot
                    evidence = row['native_refresh']
                    result['native_refresh'] = {**evidence, 'storage_after': refresh_storage_snapshot(
                        {'bytes': storage.get('size'), 'rows': storage.get('record_num')})}
                event = json.loads(self.backend.event_path(f'b{batch}_{side}_{name}').read_text())
                state = self.backend.state_storage(target, event)
                sizes = [o['physical_size'] for o in state['objects'] if o.get('physical_size') is not None]
                result.update(state_storage=state,state_objects_observed=len(sizes),
                              state_physical_bytes_observed=sum(sizes) if sizes else None)
            return result
        except Exception as error:
            return {'storage_error': self.backend._redact(str(error))}

    def observe_export(self, batch, row):
        side, name = row['side'], row['model']
        try:
            data = self.backend.export(self.maps[side][name], f'b{batch}_{side}_{name}.csv')
            return dict(export_file=data['file'],data_export=data,data_export_status='EXPORTED')
        except Exception as error:
            return dict(data_error=self.backend._redact(str(error)), data_export_status='FAILED')

    def observe_source_storage(self, table):
        try:
            return self.backend.storage(table)
        except Exception as error:
            return {'table': table, 'storage_error': self.backend._redact(str(error))}

    def observe(self, record):
        batch = record['batch']
        successful = [row for row in record['nodes'] if row['status'] == 'SUCCESS']
        with ThreadPoolExecutor(max_workers=self.config['sql_workers']) as pool:
            jobs = {pool.submit(self.observe_export,batch,row): row for row in successful
                    if row['layer'] == 'analytics'}
            jobs.update({pool.submit(self.observe_node_storage,batch,row): row for row in successful
                         if 'storage_observed_utc' not in row or row.get('storage_error')})
            sources = [pool.submit(self.observe_source_storage,table) for table in self.sources.values()]
            for future in as_completed(jobs):
                jobs[future].update(future.result())
            record['source_storage'] = [future.result() for future in sources]

    def dag(self, batch_record):
        batch = batch_record['batch']
        previous_failures = {(n['side'],n['model']) for b in self.report['batches'] if b['batch']<batch
                             for n in b.get('nodes',[]) if n['status']!='SUCCESS'}
        pending={(side,name) for side in ('full','inc') for name in self.models}
        finished={(row['side'],row['model']):row for row in batch_record['nodes']}
        resumed = bool(finished)
        pending.difference_update(finished)
        running={}
        remaining={side:sum(key[0] == side for key in pending) for side in ('full','inc')}
        side_wall=batch_record.setdefault('resume_side_wall_seconds' if resumed else 'side_wall_seconds', {})
        started=time.monotonic()

        def finish(side, name, row):
            finished[side,name] = row
            batch_record['nodes'].append(row)
            remaining[side] -= 1
            if remaining[side] == 0:
                side_wall[side] = time.monotonic()-started

        with ThreadPoolExecutor(max_workers=self.config['sql_workers']) as pool:
            while pending or running:
                self.backend.check()
                progressed = False
                for side,name in sorted(pending, key=lambda pair: (pair[1], pair[0])):
                    if len(running) >= self.config['sql_workers']:
                        break
                    dependencies={(side,ref) for ref in self.models[name]['refs']}
                    if not dependencies <= finished.keys():
                        continue
                    pending.remove((side,name))
                    progressed = True
                    blocked_by = sorted(ref for _, ref in dependencies if finished[side,ref]['status']!='SUCCESS')
                    if blocked_by or (side,name) in previous_failures:
                        row={'model':name,'layer':self.models[name]['layer'],'side':side,
                             'status':'BLOCKED_UPSTREAM' if blocked_by else 'NOT_RUN_PRIOR_FAILURE',
                             'blocked_by':','.join(blocked_by),
                             'result_comparison':'NOT_RUN_BY_USER_REQUEST'}
                        finish(side,name,row)
                    else:
                        running[pool.submit(self.node,self.models[name],side,batch)]=(side,name)
                if progressed:
                    self.persist()
                if not running:
                    if pending and progressed:
                        continue
                    if pending:
                        raise ValueError('DAG cannot make progress')
                    break
                done,_=wait(running, timeout=2, return_when=FIRST_COMPLETED)
                failures = []
                for future in done:
                    side,name=running.pop(future)
                    try:
                        row=future.result()
                    except UnknownSubmission as error:
                        failures.append(error)
                        continue
                    finish(side,name,row)
                    print(json.dumps({'scale':self.scale,'batch':batch,**{k:row.get(k) for k in
                                    ('model','side','status','actual_mode','instance_id','error')}}, ensure_ascii=False),flush=True)
                if done:
                    self.persist()
                if failures:
                    self.backend.stop.set()
                    raise failures[0]
        batch_record['resume_dag_wall_seconds' if resumed else 'dag_wall_seconds'] = time.monotonic()-started

    def run(self):
        try:
            if not self.resume_systemy:
                self.prepare()
            else:
                self.backend.check()
                self.report.pop('error', None)
            for batch in self.config['batches']:
                record=next((b for b in self.report['batches'] if b['batch']==batch), None)
                if record and record.get('status')=='COMPLETE':
                    continue
                resume_refreshing = self.resume_systemy and batch == 2
                if record is None:
                    record={'batch':batch,'status':'IMPORTING','nodes':[]}
                    self.report['batches'].append(record)
                self.report['status']=f'BATCH_{batch}'
                self.persist()
                if not resume_refreshing:
                    started=time.monotonic()
                    record['uploads']=self.apply(batch)
                    record['source_wall_seconds']=time.monotonic()-started
                    record['source_rows_committed']=sum(e.get('rows_committed',0) for e in record['uploads'])
                    record['status']='REFRESHING'
                    record['nodes']=[]
                    self.persist()
                self.dag(record)
                record['status']='COLLECTING'
                self.persist()
                self.observe(record)
                record['status']='COMPLETE'
                self.persist()
            collect_cost(self.backend, self.report)
            self.report['status']='COMPLETE' if all(n['status']=='SUCCESS' for b in self.report['batches']
                                                    for n in b['nodes']) else 'COMPLETE_WITH_UNSUPPORTED_OR_FAILURES'
            self.persist()
            return self.report['status']
        except BaseException as error:
            self.report.update(status='STOPPED_OR_FAILED',error=self.backend._redact(str(error)))
            self.backend.cancel_active()
            self.persist()
            raise


def execution_inputs(config, scales, input_root):
    """Preflight official three-batch directories before creating any ledger."""
    if input_root is None or not input_root.is_absolute():
        raise ValueError('--execute requires --input as an absolute official-data parent directory')
    input_root = input_root.resolve()
    if not input_root.is_dir():
        raise ValueError('Input parent must already exist')
    input_dirs = config.get('input_dirs', {'10': 'sf10', '100': 'sf100'})
    if not isinstance(input_dirs, dict):
        raise ValueError('input_dirs must map scales to relative directories')
    for scale in scales:
        relative = input_dirs.get(str(scale))
        if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
            raise ValueError('Each scale needs a relative input_dirs entry')
        directory = (input_root / relative).resolve()
        if not directory.is_relative_to(input_root) or directory == input_root:
            raise ValueError('Scale inputs must be subdirectories of --input')
        report = directory / 'digen_report.txt'
        if not report.is_file() or report.stat().st_size == 0 or not all(
                (directory / f'Batch{batch}').is_dir() for batch in (1, 2, 3)):
            raise ValueError('Official generation is incomplete for SF' + str(scale))
        generation = directory / 'generation_events.jsonl'
        if generation.exists():
            lines = generation.read_text().splitlines()
            last = json.loads(lines[-1]) if lines else {}
            if last.get('event') != 'finished' or not last.get('success'):
                raise ValueError('Generator has not reported successful completion for SF' + str(scale))
    config['input_directory'] = str(input_root)  # Runtime only; never default to an old workitem.
    config['input_dirs'] = input_dirs


def execution_output(output, resume):
    if output is None or not output.is_absolute():
        raise ValueError('--execute requires --output as an absolute private ledger directory')
    if output.is_symlink():
        raise ValueError('Output cannot be a symlink')
    output = output.resolve()
    if output.is_relative_to(REPOSITORY_ROOT):
        raise ValueError('Runtime ledgers must be outside the repository')
    if not output.parent.is_dir():
        raise ValueError('Output parent must already exist')
    if resume:
        if not output.is_dir() or not (output / 'run.json').is_file():
            raise ValueError('--resume requires the explicitly selected runner output and run.json')
        if output.stat().st_mode & 0o077:
            raise ValueError('Resume output must remain private (mode 0700)')
    elif output.exists():
        raise ValueError('Output already exists; use a new directory or explicitly --resume')
    if (output / 'STOP').exists():
        raise ValueError('Output STOP is present; no submissions allowed')
    return output


def validate_execution_config(config):
    if config.get('upload_mode') != 'staged_arrow':
        raise ValueError('Only upload_mode=staged_arrow is supported')
    identifier(config['prefix'])
    if config.get('batches') != [1, 2, 3]:
        raise ValueError('Official batches must be [1, 2, 3]')
    for key in ('sql_workers', 'upload_workers', 'timeout_seconds', 'deadline_hours'):
        value = config.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError(key + ' must be positive')
        if key.endswith('_workers') and not isinstance(value, int):
            raise ValueError(key + ' must be an integer')
    if config.get('row_limit') is not None or config.get('compare_results', False):
        raise ValueError('This runner imports complete inputs and does not compare query results')
    chunk_rows = config.get('chunk_rows', 50000)
    if type(chunk_rows) is not int or not 1 <= chunk_rows <= 100000:
        raise ValueError('chunk_rows must be between 1 and 100000')
    if config['platform'] == 'odps':
        if config.get('hints', {}).get('odps.sql.timezone') != 'UTC':
            raise ValueError('The official input contract uses odps.sql.timezone=UTC')
        environment_credentials(config)
    else:
        validate_cloud_connection(config)


def validate_cloud_connection(config):
    connection = config.get('connection')
    if type(connection) is not dict or set(connection) != {'target', 'secrets'}:
        raise ValueError('Cloud execution requires an explicit external connection file')
    if config['platform'] == 'systemy':
        from .systemy_backend import validate_connection
        validate_connection(connection, config.get('options', {}))
    else:
        from ..systemx import _target
        _target(connection['target'])
        secrets = connection['secrets']
        if type(secrets) is not dict or set(secrets) not in (
                {'private_key_file_env'}, {'private_key_file_env', 'private_key_passphrase_env'}):
            raise ValueError('SystemX requires explicit private-key environment references')
        identifier(config.get('options', {}).get('stage', ''))
    for ref in connection['secrets'].values():
        if type(ref) is not str or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', ref) or not os.environ.get(ref):
            raise ValueError('Missing credential environment reference; do not place values in the configuration')
    if config['platform'] == 'systemx':
        key_path = Path(os.environ[connection['secrets']['private_key_file_env']])
        if not key_path.is_absolute() or not key_path.is_file():
            raise ValueError('SystemX key environment reference must name an existing absolute file')
        import systemx.connector


def backend_class(platform):
    if platform == 'odps':
        return ODPSBackend
    if platform == 'systemx':
        from .systemx_backend import SystemXBackend
        return SystemXBackend
    from .systemy_backend import SystemYBackend
    return SystemYBackend


def refresh_costs(output):
    output = execution_output(output, resume=True)
    with (output / '.runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        manifest = json.loads((output / 'run.json').read_text())
        config = manifest['config']
        platform = config['platform']
        if platform not in NATIVE_COMPUTE_UNITS:
            raise ValueError('--collect-cost supports SystemX and SystemY ledgers')
        validate_cloud_connection(config)
        config = {**config, 'timeout_seconds': 300,
                  'deadline_utc': (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()}
        for scale in manifest['scales']:
            directory = output / f'{platform}_sf{scale}'
            path = directory / 'report.json'
            if not path.exists():
                continue
            report = json.loads(path.read_text())
            if report['status'] not in {'COMPLETE', 'COMPLETE_WITH_UNSUPPORTED_OR_FAILURES', 'STOPPED_OR_FAILED'}:
                raise ValueError(f'Cannot collect billing for active SF{scale} ledger')
            if platform == 'systemy' and (report.get('platform') != platform or report.get('scale') != scale
                    or report['config']['connection']['target'] != config['connection']['target']):
                raise ValueError(f'SystemY SF{scale} report does not match the selected run manifest')
            backend = backend_class(platform)(config, directory, threading.BoundedSemaphore(1),
                                              threading.BoundedSemaphore(1), output_root=output)
            collect_cost(backend, report)
            atomic_json(path, report)
            summaries(directory, report)
            print(json.dumps({'scale': scale, 'cost_error': report.get('cost_collection_error')}), flush=True)


def systemy_resume_directory(output, scale):
    # Older strict-suite ledgers used the workload name, not the platform, as the scale prefix.
    candidates = [output / f'{prefix}_sf{scale}' for prefix in ('tpcdi', 'systemy')]
    found = [path for path in candidates if path.exists() or path.is_symlink()]
    if len(found) != 1 or found[0].is_symlink() or not found[0].is_dir():
        raise ValueError('Expected exactly one existing SystemY TPC-DI scale directory')
    directory = found[0]
    if (directory / 'STOP').exists():
        raise ValueError('SystemY scale STOP is present; no submissions allowed')
    for name in ('report.json', 'jobs', 'sql', 'data'):
        path = directory / name
        if path.is_symlink() or not (path.is_file() if name == 'report.json' else path.is_dir()):
            raise ValueError('Missing or unsafe SystemY scale ledger path: ' + name)
    return directory


def main():
    parser = argparse.ArgumentParser(description='Offline preview by default; explicit ODPS, SystemX or SystemY execution.')
    parser.add_argument('--config', type=Path)
    parser.add_argument('--platform', choices=('odps', 'systemx', 'systemy'))
    parser.add_argument('--connection', type=Path, help='External cloud target and credential environment references')
    parser.add_argument('--scales', type=int, nargs='+', choices=(10, 100))
    parser.add_argument('--execute', action='store_true', help='Submit remote work only after explicit input/output validation')
    parser.add_argument('--input', type=Path, help='Absolute official-data parent containing sf10 and sf100')
    parser.add_argument('--output', type=Path, help='New absolute private ledger directory outside the repository')
    parser.add_argument('--resume', action='store_true', help='Resume only JSON jobs in the explicitly selected --output')
    parser.add_argument('--collect-cost', action='store_true', help='Re-read delayed native billing for an inactive --output ledger')
    args = parser.parse_args()
    try:
        if args.collect_cost:
            if args.execute or args.resume or args.input or args.platform or args.connection or args.scales:
                raise ValueError('--collect-cost uses only the target and scales from --output')
            refresh_costs(args.output)
            return
        resume_dbx = args.resume and args.platform == 'systemy'
        selected_scale_dir = None
        if resume_dbx:
            if not args.execute or any((args.config, args.input, args.connection, args.scales)):
                raise ValueError('SystemY --resume requires --execute and uses only the original --output manifest')
            requested = args.output
            if (requested is not None and requested.is_absolute() and not requested.is_symlink()
                    and re.fullmatch(r'(?:tpcdi|systemy)_sf(?:10|100)', requested.name)
                    and not (requested / 'run.json').exists()):
                selected_scale_dir = requested.resolve()
                requested = requested.parent
            output = execution_output(requested, resume=True)
            if (output / 'run.json').is_symlink() or (output / '.runner.lock').is_symlink():
                raise ValueError('Unsafe SystemY resume manifest or lock path')
            original = json.loads((output / 'run.json').read_text())
            config, scales = original['config'].copy(), original['scales']
            if config.get('platform') != 'systemy' or len(scales) != 1:
                raise ValueError('SystemY --resume requires a single-scale SystemY run manifest')
        else:
            config = json.loads((args.config or ROOT / 'config.example.json').read_text())
            scales = args.scales or config['scales']
        if args.platform:
            config['platform'] = args.platform
        if not scales or any(type(s) is not int or s not in (10, 100) for s in scales) or len(set(scales)) != len(scales):
            raise ValueError('Only distinct SF10 and SF100 allowed')
        if config['platform'] not in {'odps', 'systemx', 'systemy'}:
            raise ValueError('Unsupported TPC-DI platform')
        if args.resume and not args.execute:
            raise ValueError('--resume requires --execute')
        if args.resume and config['platform'] != 'odps' and not resume_dbx:
            raise ValueError('Cloud TPC-DI requires a fresh namespace except verified --platform systemy resume')
        if not args.execute:
            print(json.dumps({'scales': scales, 'models': list(model_dict()), 'config': config,
                              'execution': 'NOT_RUN', 'result_comparison': 'NOT_RUN_BY_USER_REQUEST',
                              'platform_execution': 'NOT_STARTED_OR_VALIDATED_BY_OFFLINE_PREVIEW',
                              'engine_version_note': 'Set odps.task.major.version in hints only if appropriate for your deployment'},
                             ensure_ascii=False, indent=2))
            return
        if resume_dbx:
            execution_inputs(config, scales, Path(config['input_directory']))
        else:
            output = execution_output(args.output, args.resume)
            execution_inputs(config, scales, args.input)
        if config['platform'] != 'odps' and not resume_dbx:
            if args.connection is None:
                raise ValueError('Cloud execution requires --connection')
            config['connection'] = json.loads(args.connection.read_text())
        validate_execution_config(config)
        model_dict()  # Fail offline on an invalid frozen model set before creating ledgers.
        manifest_path = output / 'run.json'
        previous = json.loads(manifest_path.read_text()) if args.resume else None
        if previous:
            if not config.get('deadline_utc'):
                config['deadline_utc'] = previous['config']['deadline_utc']
        else:
            deadline = datetime.now(timezone.utc) + timedelta(hours=config['deadline_hours'])
            if config.get('deadline_utc'):
                supplied = datetime.fromisoformat(config['deadline_utc'])
                if supplied.tzinfo is None:
                    raise ValueError('deadline_utc must include a timezone')
                deadline = min(deadline, supplied)
            config['deadline_utc'] = deadline.isoformat()
        if datetime.fromisoformat(config['deadline_utc']).timestamp() <= time.time():
            raise ValueError('Original execution deadline has elapsed; resume cannot extend it')
        manifest = {'config': config, 'scales': scales}
        if args.resume and previous != manifest:
            raise ValueError('Config or selected scales differ from the original output')
    except (ValueError, KeyError, TypeError, OSError, ImportError) as error:
        parser.error(str(error))

    if not args.resume:
        output.mkdir(mode=0o700)  # Exclusive creation: never silently attach an old ledger.
    with (output / '.runner.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not args.resume:
            atomic_json(manifest_path, manifest)
        sql_slots = threading.BoundedSemaphore(config['sql_workers'])
        upload_slots = threading.BoundedSemaphore(config['upload_workers'])
        backends = []
        resumed_run = None
        for scale in scales:
            if resume_dbx:
                try:
                    if json.loads(manifest_path.read_text()) != manifest or (output / 'STOP').exists():
                        raise ValueError('SystemY manifest changed or STOP appeared before resume')
                    directory = systemy_resume_directory(output, scale)
                    if selected_scale_dir is not None and selected_scale_dir != directory:
                        raise ValueError('Selected SystemY scale directory does not match the run manifest')
                    backend = backend_class('systemy')(config, directory, sql_slots, upload_slots, output_root=output)
                    resumed_run = ScaleRun(config, scale, backend, resume_systemy=True)
                except (UnknownSubmission, ValueError, KeyError, TypeError, OSError) as error:
                    parser.error(str(error))
            else:
                directory = output / f'{config["platform"]}_sf{scale}'
                directory.mkdir(mode=0o700, exist_ok=args.resume)
                backend = backend_class(config['platform'])(config, directory, sql_slots,
                                                            upload_slots, output_root=output)
            backends.append((scale, backend))

        def stopped(*_):
            for _, backend in backends:
                backend.stop.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, stopped)
        try:
            with ThreadPoolExecutor(max_workers=len(scales)) as pool:
                futures = {pool.submit((resumed_run or ScaleRun(config, scale, backend)).run): scale
                           for scale, backend in backends}
                for future in as_completed(futures):
                    print(json.dumps({'scale': futures[future], 'status': future.result()}), flush=True)
        except BaseException:
            for _, backend in backends:
                backend.cancel_active()
            raise


if __name__=='__main__':
    main()
