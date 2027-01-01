"""ODPS (MaxCompute) TPC-DS experiment runner."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
from pathlib import Path
import time

from ...engines.base import SQLFailed, atomic_json, identifier, literal
from ...odps import schema_equal, server_bag_sql
from ..common import (
    ASSETS, Q39_FLOAT_TOLERANCE, _Q39_KEYS, _Q39_VALUES,
    delta_templates, template_sql, timeline,
)
from ..queries import queries

HINTS = {
    'odps.sql.hive.compatible': 'true',
    'odps.sql.type.system.odps2': 'true',
    'odps.sql.decimal.odps2': 'true',
    'odps.sql.allow.cartesian': 'true',
    'odps.sql.enable.non.pk.delta.live.mv': 'true',
    'odps.sql.timezone': 'UTC',
}
PROPERTIES = ', '.join(f'"{key}"="{value}"' for key, value in {
    'table.format.version': '2',
    'acid.data.retain.hours': '72',
    'acid.cdc.mode.enable': 'true',
    'acid.cdc.build.async': 'false',
    'acid.cdc.build.interval': '60',
    'cdc.insert.into.passthrough.enable': 'true',
    'transactional': 'true',
}.items())


BUCKET_COUNTS = {
    'call_center': 4, 'catalog_page': 4, 'catalog_returns': 64, 'catalog_sales': 64,
    'customer': 16, 'customer_address': 16, 'customer_demographics': 16, 'date_dim': 16,
    'household_demographics': 4, 'income_band': 4, 'inventory': 64, 'item': 16,
    'promotion': 16, 'reason': 4, 'ship_mode': 4, 'store': 4,
    'store_returns': 64, 'store_sales': 64, 'time_dim': 16, 'warehouse': 4,
    'web_page': 4, 'web_returns': 64, 'web_sales': 64, 'web_site': 4,
}


def render_template(path, **env):
    """Render a dialect-neutral TPC-DS template for ODPS (MaxCompute)."""
    import re

    sql = template_sql(path, **env)
    if path.parent.name == 'tables':
        buckets = BUCKET_COUNTS[path.stem]
        return f'{sql}\nTBLPROPERTIES ("write.bucket.num"="{buckets}", {env["properties"]})'
    if path.parent.name == 'load':
        return re.sub(r'^INSERT\s+INTO\b', 'INSERT OVERWRITE TABLE', sql, count=1)
    sql = re.sub(r'\bAS\s+VARCHAR\b', 'AS STRING', sql)
    sql = re.sub(r'\bMOD\((ABS\(HASH\(CONCAT\([^)]*(?:\([^)]*\)[^)]*)*\)\)\)),\s*(\d+)\)', r'\1 % \2', sql)
    return sql


def mv_sql(name, query, mode):
    hints = dict(HINTS)
    if mode == 'full':
        hints['odps.sql.dlmv.force.full.refresh'] = 'true'
    settings = ''.join(f'set {key}={value};\n' for key, value in hints.items())
    return (f'CREATE MATERIALIZED VIEW {identifier(name)} LIFECYCLE 7 '
            f"TBLPROPERTIES ('refresh_mode'={literal(mode)}, 'enable_auto_refresh'='false', "
            f"'refresh_job_settings'={literal(settings)}) AS\n{query.rstrip().rstrip(';')}")


def actual_refresh(backend, key, name, event):
    fields = ('instance_id', 'refresh_mode', 'refresh_mode_reason_code', 'state', 'error_message',
              'refresh_start_time', 'refresh_end_time', 'numInsertedRows', 'numDeletedRows')
    sql = (f"SELECT {', '.join(fields)} FROM Delta_Live_MV_Refresh_History({literal(name)}) "
           f"WHERE instance_id={literal(event['instance_id'])} ORDER BY refresh_start_time DESC LIMIT 1")
    record = None
    for attempt in range(6):
        if attempt:
            backend.check()
            time.sleep(min(2 ** attempt, 16))
        _, rows = backend.execute(f'history_{key}_{attempt}', sql, 'refresh_history', rows=True)
        record = dict(zip(fields, rows[0])) if rows else None
        if record and record['state'] not in ('WAITING', 'PENDING', 'RUNNING'):
            break
    return record


def confirmed_mode(result, mode):
    history = result.get('history') or {}
    return (history.get('state') == 'TERMINATED' and not history.get('error_message')
            and history.get('refresh_mode') == mode)


def q39_float_comparison(backend, key, left, right, *, systemx=False):
    render = backend._relation if systemx else identifier

    def isnan(value):
        return f"{value} = 'NaN'::FLOAT" if systemx else f'ISNAN({value})'

    keys = ', '.join(_Q39_KEYS)
    projection = ', '.join(f'MAX({m}) AS {m}' for m in _Q39_VALUES)
    join = ' AND '.join(f'x.{k} = y.{k}' for k in _Q39_KEYS)
    invalid = ' OR '.join(
        f'((x.{m} IS NULL) <> (y.{m} IS NULL)) OR {isnan(f"x.{m}")} OR {isnan(f"y.{m}")} '
        f'OR ABS(x.{m}) > 1.7976931348623157E308 OR ABS(y.{m}) > 1.7976931348623157E308'
        for m in _Q39_VALUES)
    errors = ', '.join(
        f'COALESCE(ABS(x.{m} - y.{m}) / GREATEST(1.0, ABS(x.{m}), ABS(y.{m})), 0.0)'
        for m in _Q39_VALUES)
    sql = (f'WITH x AS (SELECT {keys}, COUNT(*) AS n, {projection} FROM {render(left)} GROUP BY {keys}), '
           f'y AS (SELECT {keys}, COUNT(*) AS n, {projection} FROM {render(right)} GROUP BY {keys}) '
           'SELECT COUNT(CASE WHEN x.n IS NULL OR y.n IS NULL THEN 1 END) AS unmatched_keys, '
           'COUNT(CASE WHEN x.n > 1 OR y.n > 1 THEN 1 END) AS duplicate_keys, '
           f'COUNT(CASE WHEN {invalid} THEN 1 END) AS invalid_values, '
           f'MAX(GREATEST({errors})) AS max_scaled_error FROM x FULL OUTER JOIN y ON {join}')
    event, rows = backend.execute(key, sql, 'compare_float', rows=True)
    if len(rows) != 1 or len(rows[0]) != 4:
        raise ValueError('Missing Q39 floating-point comparison evidence')
    unmatched, duplicates, invalid_values, error = rows[0]
    return {'instance_id': event['instance_id'], 'unmatched_keys': unmatched, 'duplicate_keys': duplicates,
            'invalid_values': invalid_values, 'max_scaled_error': error, 'tolerance': Q39_FLOAT_TOLERANCE,
            'match': ((unmatched, duplicates, invalid_values) == (0, 0, 0) and error is not None
                      and 0 <= error <= Q39_FLOAT_TOLERANCE)}


def compare_pair(backend, key, left, right, query_id=None):
    def schema(name):
        table = backend.client().get_table(name)
        # ODPS exposes this hidden column only in incremental MV metadata.
        return [(column.name, str(column.type)) for column in table.table_schema.columns
                if column.name.lower() != '__row_tracking_id']

    columns = schema(left)
    if not schema_equal(columns, schema(right)):
        return {'status': 'SCHEMA_MISMATCH'}
    event, rows = backend.execute(key, server_bag_sql(left, right, columns), 'compare', rows=True)
    evidence = rows[0] if len(rows) == 1 else None
    result = {'status': 'MATCH' if evidence == [0, 0, 0] else 'MISMATCH',
              'difference_counts': evidence, 'instance_id': event['instance_id']}
    if (query_id in ('query39', 'query39b') and evidence and evidence[0] > 0
            and {name for name, _ in columns} == set(_Q39_KEYS + _Q39_VALUES)):
        try:
            result['float_comparison'] = q39_float_comparison(backend, f'{key}_float', left, right)
            if result['float_comparison']['match']:
                result['status'] = 'MATCH_WITH_TOLERANCE'
        except SQLFailed as error:
            result['float_comparison'] = {'error': str(error)}
    return result


def run_benchmark(backend, source, prefix, queries, rounds, cdc_wait, workers):
    _, rows = backend.execute('timeline',
                              f'SELECT MIN(ss_sold_date_sk), MAX(ss_sold_date_sk) FROM {identifier(source + "store_sales")}',
                              'timeline', rows=True)
    if len(rows) != 1 or any(value is None for value in rows[0]):
        raise ValueError('Missing store_sales timeline')
    lo, hi = map(int, rows[0])
    cutoff, windows = timeline(lo, hi, rounds)
    env = dict(prefix=prefix, source_prefix=source, properties=PROPERTIES, baseline_cutoff=cutoff)
    summary = {'timeline': {'lo': lo, 'hi': hi, 'baseline_cutoff': cutoff, 'rounds': windows},
               'workload': list(queries), 'initialize': {}, 'rounds': []}
    summary_path = backend.directory / 'summary.json'
    if summary_path.exists():
        previous = json.loads(summary_path.read_text())
        if any(previous[k] != summary[k] for k in ('timeline', 'workload')):
            raise ValueError('Existing summary has a different timeline or workload')
        summary = previous

    def templates(phase):
        for path in sorted((ASSETS / phase).glob('*.sql')):
            yield f'{phase}_{path.stem}', render_template(path, **env), phase

    def objects(query_id):
        return {mode: f'{prefix}{query_id}_{mode}' for mode in ('incremental', 'full')}

    def create_pair(query_id):
        results = {}
        for mode, name in objects(query_id).items():
            key = f'create_{query_id}_{mode}'
            try:
                event, _ = backend.execute(key, mv_sql(name, queries[query_id], mode), 'initialize')
                results[mode] = {'status': 'SUCCESS', 'instance_id': event['instance_id']}
            except SQLFailed as error:
                results[mode] = {'status': 'FAILED', 'error': str(error)}
        return query_id, results

    def refresh_pair(query_id, number):
        results = {}
        names = objects(query_id)
        for mode, name in names.items():
            key = f'r{number}_{query_id}_{mode}'
            try:
                event, _ = backend.execute(key, f'ALTER MATERIALIZED VIEW {identifier(name)} REBUILD', 'refresh')
                results[mode] = {k: event.get(k) for k in ('status', 'instance_id', 'latency_seconds',
                                                            'wait_seconds', 'cpu_core_minutes', 'memory_gb_minutes')}
            except SQLFailed as error:
                results[mode] = {'status': 'FAILED', 'error': str(error)}
                continue
            try:
                results[mode]['history'] = actual_refresh(backend, key, name, event)
            except SQLFailed as error:
                results[mode]['history_error'] = str(error)
        if all(results[mode]['status'] == 'SUCCESS' for mode in names):
            try:
                results['comparison'] = compare_pair(backend, f'compare_r{number}_{query_id}',
                                                     names['incremental'], names['full'], query_id)
            except (SQLFailed, ValueError) as error:
                results['comparison'] = {'status': 'FAILED', 'error': str(error)}
        return query_id, results

    with ThreadPoolExecutor(max_workers=workers) as pool:
        if not summary['initialize']:
            for phase in ('tables', 'load'):
                list(pool.map(lambda job: backend.execute(*job), templates(phase)))
            summary['initialize'] = dict(pool.map(create_pair, queries))
            atomic_json(summary_path, summary)
        active = [qid for qid in queries if all(r['status'] == 'SUCCESS' for r in summary['initialize'][qid].values())]
        print(f'Initialized {len(active)}/{len(queries)} DLMV pairs', flush=True)
        for window in windows if active else ():
            number = window['round']
            if number <= len(summary['rounds']):
                completed = summary['rounds'][number - 1]
                if completed['number'] != number:
                    raise ValueError('Completed Reuse rounds must be consecutive')
                active = [qid for qid in active if all(
                    completed['results'][qid][mode]['status'] == 'SUCCESS' for mode in objects(qid))]
                if not active:
                    break
                continue
            for table, op, path in delta_templates():
                backend.execute(f'r{number}_{table}_{op}', template_sql(path, **env, **window), 'delta')
            until = time.monotonic() + cdc_wait
            while (remaining := until - time.monotonic()) > 0:
                backend.check()
                time.sleep(min(remaining, 2))
            results = dict(pool.map(lambda qid: refresh_pair(qid, number), active))
            summary['rounds'].append({'number': number, 'results': results})
            atomic_json(summary_path, summary)
            active = [qid for qid in active if all(results[qid][mode]['status'] == 'SUCCESS' for mode in objects(qid))]
            statuses = [pair.get('comparison', {}).get('status') for pair in results.values()]
            print(f"Round {number}: {statuses.count('MATCH')}/{len(queries)} exact matches, "
                  f"{statuses.count('MATCH_WITH_TOLERANCE')} within floating-point tolerance", flush=True)
            if not active:
                break
    return summary


def run(args, data_module, backend, manifest, source, base):
    receipt = backend.directory / 'source.json'
    if args.phase in ('all', 'load') and not receipt.exists():
        report = data_module.load_odps(backend.client(), source, args.tools, args.data, args.workers,
                                       resume=True, scale=args.scale)
        atomic_json(receipt, {'run': manifest, 'report': report})
        print(f"Source loaded: {len(report['tables'])} tables, {report['rows']} rows", flush=True)
    if args.phase == 'load':
        return 0
    if not receipt.exists() or json.loads(receipt.read_text())['run'] != manifest:
        raise ValueError('Missing verified source load; run --phase load first')
        selected = {f'query{number}': sql for number, sql in queries(prefix=base).items()}
    if args.only:
        only = {f'query{value.removeprefix("query")}' for value in args.only}
        if invalid := only - selected.keys():
            raise ValueError(f'Unknown query IDs: {sorted(invalid)}')
        selected = {qid: sql for qid, sql in selected.items() if qid in only}
    definition = {'queries': list(selected), 'rounds': args.rounds, 'cdc_wait': args.cdc_wait}
    path = backend.directory / 'run_benchmark.json'
    if path.exists() and json.loads(path.read_text()) != definition:
        raise ValueError('Existing run_benchmark has different workload, rounds or CDC wait')
    atomic_json(path, definition)
    summary = run_benchmark(backend, source, base, selected, args.rounds, args.cdc_wait, args.workers)
    expected = {'incremental': 'INCREMENTAL', 'full': 'FULL'}
    return int(len(summary['rounds']) != args.rounds or any(
        len(batch['results']) != len(selected) or any(
            pair.get('comparison', {}).get('status') not in ('MATCH', 'MATCH_WITH_TOLERANCE') or any(
                not confirmed_mode(pair[mode], mode_name)
                for mode, mode_name in expected.items()) for pair in batch['results'].values())
        for batch in summary['rounds']))
