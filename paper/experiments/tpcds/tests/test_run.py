from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from threading import BoundedSemaphore
from types import SimpleNamespace
from uuid import UUID

import pytest

from paper.experiments.tpcds import data as tpcds_data, run as tpcds_run
from paper.experiments.tpcds.platforms import systemy as dbx_platform, odps as odps_platform, systemx as sf_platform
from paper.experiments.common import PublicationUnverified
from paper.experiments.tpcds.common import ASSETS, delta_templates, template_sql, timeline
from paper.experiments.tpcds.platforms.odps import mv_sql, q39_float_comparison, render_template as odps_render_template, run_benchmark as odps_run_benchmark
from paper.experiments.tpcds.platforms.systemx import (
    SystemXTPCDSEngine, _checked_dat, compare_pair as systemx_compare,
    render_template as systemx_render_template, run_benchmark as systemx_run_benchmark,
    systemx_backfill, systemx_select,
)
from paper.experiments.tpcds.run import main
from paper.experiments.engines.base import SQLFailed, UnknownSubmission


def test_two_rounds_follow_original_reuse_profile():
    cutoff, windows = timeline(2450816, 2452642, 2)
    assert cutoff == 2452276
    assert [(w['prev_cutoff'], w['new_cutoff']) for w in windows] == [(2452276, 2452294), (2452294, 2452312)]
    rate = 18 / (2452276 - 2450816)
    assert abs(float(windows[0]['update_rate']) - rate * 2 / 7) < 1e-10
    assert abs(float(windows[0]['delete_rate']) - rate / 7) < 1e-10
    assert abs(float(windows[0]['scd_update_rate']) - rate / 9) < 1e-10


def test_historical_templates_are_complete_and_non_destructive():
    tables = list((ASSETS / 'tables').glob('*.sql'))
    loads = list((ASSETS / 'load').glob('*.sql'))
    delta = delta_templates()
    assert len(tables) == len(loads) == 24
    assert {p.name for p in tables} == {p.name for p in loads}
    assert len(delta) == 28
    order = [(table, op) for table, op, _ in delta]
    for channel in ('catalog', 'store', 'web'):
        assert order.index((f'{channel}_returns', 'delete')) < order.index((f'{channel}_sales', 'delete'))
    env = dict(prefix='run_base_', source_prefix='run_src_', properties='"transactional"="true"', baseline_cutoff=2452276)
    for path in tables:
        sql = template_sql(path, **env)
        assert sql.startswith(f'CREATE TABLE run_base_{path.stem}')
        assert 'DROP' not in sql and 'PRIMARY KEY' in sql
    for path in loads:
        assert template_sql(path, **env).startswith(f'INSERT INTO run_base_{path.stem}')
        assert odps_render_template(path, **env).startswith(f'INSERT OVERWRITE TABLE run_base_{path.stem}')
    for _, _, path in delta:
        assert '${' not in template_sql(path, **env, **timeline(2450816, 2452642, 2)[1][0])


def test_same_query_sql_on_both_modes_with_auto_refresh_off():
    select = 'SELECT a FROM t ORDER BY a LIMIT 100;'
    for mode in ('incremental', 'full'):
        sql = mv_sql(f'run_query01_{mode}', select, mode)
        assert f"'refresh_mode'='{mode}'" in sql and "'enable_auto_refresh'='false'" in sql
        assert sql.endswith(select[:-1])
        assert ('force.full.refresh' in sql) == (mode == 'full')


@pytest.mark.parametrize('evidence,match', [
    ([0, 0, 0, 4.44e-16], True),
    ([1, 0, 0, 0.0], False),
    ([0, 1, 0, 0.0], False),
    ([0, 0, 1, 0.0], False),
    ([0, 0, 0, 1e-3], False),
])
def test_q39_float_tolerance_only_accepts_unique_matching_keys(evidence, match):
    def execute(key, sql, purpose, rows):
        assert rows and purpose == 'compare_float'
        assert '`left_mv`' in sql and '`right_mv`' in sql and 'FULL OUTER JOIN' in sql
        assert 'ISNAN(x.inv1_cov)' in sql and 'x.inv2_d_moy = y.inv2_d_moy' in sql
        return {'instance_id': 'test'}, [evidence]

    result = q39_float_comparison(SimpleNamespace(execute=execute), 'q39', 'left_mv', 'right_mv')
    assert result['match'] == match
    assert result['max_scaled_error'] == evidence[-1]


def test_failed_pair_is_not_refreshed_and_history_is_recorded(tmp_path: Path):
    calls = []

    class FakeBackend:
        directory = tmp_path

        def execute(self, key, sql, purpose, rows=False):
            calls.append(key)
            if key == 'timeline':
                return {}, [[2450816, 2452642]]
            if key == 'create_query02_incremental':
                raise SQLFailed('query failed')
            if purpose == 'refresh_history':
                assert 'WHERE instance_id=' in sql
                return {}, [[key, key.rsplit('_', 2)[-2].upper(), None, 'TERMINATED', '', None, None, 3, 1]]
            return {'instance_id': key, 'status': 'SUCCESS'}, [[0, 0, 0]] if rows else []

        def client(self):
            col = SimpleNamespace(name='metric', type='bigint')
            hidden = SimpleNamespace(name='__row_tracking_id', type='bigint')
            def get_table(name):
                columns = [hidden, col] if name.endswith('_incremental') else [col]
                return SimpleNamespace(table_schema=SimpleNamespace(columns=columns))
            return SimpleNamespace(get_table=get_table)

    report = odps_run_benchmark(FakeBackend(), 'run_src_', 'run_base_', {'query01': 'SELECT 1', 'query02': 'SELECT 2'}, 2, 0, 2)
    assert report['initialize']['query02']['incremental']['status'] == 'FAILED'
    assert len(report['rounds']) == 2
    for number, batch in enumerate(report['rounds'], start=1):
        assert 'query02' not in batch['results']
        pair = batch['results']['query01']
        assert pair['comparison']['status'] == 'MATCH'
        assert pair['incremental']['history']['refresh_mode'] == 'INCREMENTAL'
        assert calls.index(f'r{number}_web_site_update') < calls.index(f'r{number}_query01_incremental')

    summary_path = tmp_path / 'summary.json'
    report['rounds'].pop()
    summary_path.write_text(json.dumps(report))
    calls.clear()
    resumed = odps_run_benchmark(FakeBackend(), 'run_src_', 'run_base_', {'query01': 'SELECT 1', 'query02': 'SELECT 2'}, 2, 0, 2)
    assert resumed['rounds'][0] == report['rounds'][0]
    assert calls[0] == 'timeline'
    assert all('r2_' in key for key in calls[1:])


def test_systemx_compiles_all_frozen_queries_and_templates():
    from sqlglot import exp, parse_one
    from sqlglot.optimizer.scope import traverse_scope

    from paper.experiments.tpcds.queries import BASE_TABLES, queries

    mapping = {table: 'DB.SC.RUN_BASE_' + table.upper() for table in BASE_TABLES}
    for qid, sql in queries().items():
        original = parse_one(sql, read='hive')
        tree = parse_one(systemx_select('query' + qid, sql, mapping), read='systemx')
        assert tree.named_selects == original.named_selects, qid
        assert len(list(tree.find_all(exp.Window))) == len(list(original.find_all(exp.Window))), qid
        physical = {source.sql().split(' AS ')[0] for scope in traverse_scope(tree)
                    for _, source in scope.selected_sources.values() if isinstance(source, exp.Table)}
        assert physical and physical <= set(mapping.values()), qid
        if qid in ('10', '35'):
            assert len(list(tree.find_all(exp.Exists))) == 1  # store_sales remains an EXISTS
            joins = [join for join in tree.args['joins'] if join.side == 'LEFT']
            assert len(joins) == 2 and all(isinstance(join.this.this.args['distinct'], exp.Distinct) for join in joins)
            assert len(list(tree.find_all(exp.Is))) == 2
        if qid == '41':
            assert next(tree.find_all(exp.Subquery)).this.args['where'].this.this.sql() == 'i_manufact = i1.i_manufact'
    with pytest.raises(NotImplementedError, match='Unbound physical relation'):
        systemx_select('query01', 'SELECT * FROM unowned', mapping)

    env = dict(prefix='r_base_', source_prefix='r_src_', properties='unused', baseline_cutoff=2452276)
    env.update(timeline(2450816, 2452642, 2)[1][0])
    relations = {f'r_{layer}_{table}': f'DB.SC.R_{layer.upper()}_{table.upper()}'
                 for layer in ('src', 'base') for table in BASE_TABLES}
    for path in [*ASSETS.glob('tables/*.sql'), *ASSETS.glob('load/*.sql'), *(p for _, _, p in delta_templates())]:
        sql = systemx_render_template(path, relations, **env)
        tree = parse_one(sql, read='systemx')
        assert all(t.catalog == 'DB' and t.db == 'SC' for t in tree.find_all(exp.Table))
        if path.parent.name == 'tables':
            assert sql.endswith('CHANGE_TRACKING=TRUE') and 'TBLPROPERTIES' not in sql
        elif path.parent.name == 'load':
            assert sql.startswith('INSERT OVERWRITE INTO DB.SC.R_BASE_')


def _systemx_config():
    return {'prefix': 'run_', 'options': {'stage': 'stage'}, 'timeout_seconds': 1,
            'deadline_utc': (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            'connection': {'secrets': {}, 'target': dict(account='fake', user='user', role='role',
                                                         warehouse='wh', database='db', schema='sc')}}


@pytest.mark.parametrize('terminated', (True, False))
def test_systemx_dat_copy_is_literal_and_typed(tmp_path, monkeypatch, terminated):
    backend = SystemXTPCDSEngine(_systemx_config(), tmp_path, BoundedSemaphore(1), BoundedSemaphore(1))
    path = tmp_path / 'store_sales_1_8.dat'
    path.write_bytes(b'1|x|\n2||\n' if terminated else b'1|x\n2|\n')
    data = tpcds_data.inspect_file(path, 2)
    assert data.terminated == terminated
    _checked_dat(data, 2, backend.check, validate_rows=True)

    def transfer(key, localpath, remote):
        assert localpath == path and remote == '@DB.SC.STAGE/RUN_/RUN_SRC_STORE_SALES/b0/' + path.name
        return {'instance_id': 'put'}

    def execute(key, sql, purpose, rows, limit):
        assert rows and limit == 1 and purpose == 'source_copy'
        assert sql.startswith(f"COPY INTO DB.SC.RUN_SRC_STORE_SALES FROM @DB.SC.STAGE/RUN_/RUN_SRC_STORE_SALES/b0/ FILES=('{path.name}')")
        assert "FIELD_DELIMITER='|'" in sql and "NULL_IF=('') EMPTY_FIELD_AS_NULL=TRUE" in sql
        assert 'ESCAPE_UNENCLOSED_FIELD=NONE' in sql and 'ON_ERROR=ABORT_STATEMENT' in sql
        assert f'ERROR_ON_COLUMN_COUNT_MISMATCH={str(not terminated).upper()}' in sql
        return {'instance_id': 'copy', 'columns': ['file', 'status', 'rows_parsed', 'rows_loaded', 'errors_seen']}, [
            [path.name, 'LOADED', '2', '2', '0']]

    monkeypatch.setattr(backend, 'transfer_file', transfer)
    monkeypatch.setattr(backend, 'execute', execute)
    part = backend.copy_dat('run_src_store_sales', 0, data, 2)
    assert (part['rows'], part['put_statement_id'], part['copy_statement_id']) == (2, 'put', 'copy')
    path.write_bytes(b'2|x|\n3|x|oops\n')
    with pytest.raises(ValueError, match='changed'):
        backend.copy_dat('run_src_store_sales', 0, data, 2)
    with pytest.raises(ValueError, match='trailing delimiter on row 2'):
        _checked_dat(tpcds_data.inspect_file(path, 2), 2, backend.check, validate_rows=True)


class FakeSystemXReuse(SystemXTPCDSEngine):
    def __init__(self, tmp_path):
        super().__init__(_systemx_config(), tmp_path, BoundedSemaphore(1), BoundedSemaphore(1))
        self.submissions, self.by_id, self.histories = [], {}, {}
        self.metadata_reads = 0
        self.force_full = False
        self.force_no_data = False
        self.cost_available = True

    def _submit(self, sql, remember):
        self.submissions.append(sql)
        iid = str(UUID(int=len(self.submissions)))
        self.by_id[iid] = sql
        remember(iid)

    def _wait(self, iid, deadline):
        sql = self.by_id[iid]
        if sql.startswith('EXPLAIN') and '123456' in sql:
            raise SQLFailed('ordinary SQL validation failed')
        if sql.startswith('CREATE DYNAMIC TABLE DB.SC.RUN_BASE_QUERY03_INCREMENTAL'):
            error = SQLFailed('native incremental admission failed')
            error.incremental_rejected = True
            raise error

    def _results(self, iid, limit):
        sql = self.by_id[iid]
        if sql.startswith('ALTER DYNAMIC TABLE'):
            target = sql.split()[3]
            history = self.histories.setdefault(target, [])
            action = 'FULL' if not history or self.force_full or target.endswith('_FULL') else 'INCREMENTAL'
            started = datetime(2026, 12, 19, tzinfo=timezone.utc) + timedelta(minutes=len(history))
            stats = {'numInsertedRows': 2, 'numCopiedRows': 0, 'numDeletedRows': 0}
            native_id = str(UUID(int=10000 + int(UUID(iid))))
            receipt = {'insertedRows': 2, 'copiedRows': 0, 'deletedRows': 0}
            if self.force_no_data:
                action, native_id, stats, receipt = 'NO_DATA', None, None, 'No new data'
            history.append({'qualified_name': target, 'state': 'SUCCEEDED', 'refresh_trigger': 'MANUAL',
                            'query_id': native_id, 'data_timestamp': started,
                            'refresh_action': action, 'refresh_start_time': started,
                            'refresh_end_time': started + timedelta(seconds=2), 'statistics': stats})
            return ['dt_name', 'refreshed_dt_count', 'data_timestamp', 'statistics'], [
                [target, int(not self.force_no_data), started, receipt]]
        if sql.startswith('SELECT MIN'):
            return ['min', 'max'], [[2450816, 2452642]]
        assert sql.startswith('SELECT COUNT(*) FROM (SELECT') and 'SUM(_BENCH_TALLY)<>0' in sql
        return ['difference'], [[0]]

    def _history(self, target):
        return self.histories.get(target, [])

    def read_records(self, sql, *, prefix, limit):
        if sql.startswith('SHOW DYNAMIC TABLES'):
            self.metadata_reads += 1
            table = sql.split("'")[1]
            mode = 'FULL' if table.endswith('_FULL') else 'INCREMENTAL'
            return [{'database_name': self.database, 'schema_name': self.schema, 'name': table, 'refresh_mode': mode,
                     'configured_refresh_mode': mode, 'bytes': self.metadata_reads * 100, 'rows': self.metadata_reads}]
        if sql.startswith('DESCRIBE DYNAMIC TABLE'):
            return [{'name': 'N', 'type': 'NUMBER(38,0)', 'kind': 'COLUMN'}]
        assert sql.startswith('SELECT ') and 'SYSTEMX.ACCOUNT_USAGE.' in sql
        if self.cost_available and 'QUERY_ATTRIBUTION_HISTORY' in sql:
            return [{'query_id': row['query_id'], 'credits_attributed_compute': '0.25'}
                    for history in self.histories.values() for row in history if row['query_id'] in sql]
        return []


def test_systemx_refresh_uses_original_ids_and_never_accepts_fallback(tmp_path):
    backend = FakeSystemXReuse(tmp_path)
    name, ddl = 'run_base_query01_incremental', str(UUID(int=999))
    call = ('r0_query01_incremental', name, 'query01', 'incremental', 0, ddl)
    result = backend.paired_refresh(*call)
    assert result['actual_mode'] == 'INITIAL_FULL'
    assert result['latency_seconds'] == 2 and result['instance_id'] != result['refresh_query_id']
    native = result['native_refresh']
    assert native['storage_before']['table_bytes'] == 100 and native['storage_after']['row_count'] == 2
    assert backend.paired_refresh(*call) == result
    assert len(backend.submissions) == 1 and backend.metadata_reads == 2
    with pytest.raises(UnknownSubmission, match='differs'):
        backend.paired_refresh(*call[:-1], str(UUID(int=998)))
    backend.force_full = True
    call = ('r1_query01_incremental', name, 'query01', 'incremental', 1, ddl)
    with pytest.raises(PublicationUnverified, match='strict incremental'):
        backend.paired_refresh(*call)
    with pytest.raises(PublicationUnverified, match='strict incremental'):
        backend.paired_refresh(*call)
    assert len(backend.submissions) == 2
    assert not backend.event_path('native__' + call[0]).exists()


@pytest.mark.parametrize('side', ('incremental', 'full'))
def test_no_data_is_verified_but_not_counted_as_the_requested_mode(tmp_path, side):
    backend = FakeSystemXReuse(tmp_path)
    backend.force_no_data = True
    result = backend.paired_refresh(f'r1_query01_{side}', f'run_base_query01_{side}', 'query01', side, 1,
                                    str(UUID(int=999)))
    assert result['actual_mode'] == 'NO_DATA'
    assert result['refresh_query_id'] is None and result['is_incremental'] is None
    [metric] = systemx_backfill(backend)['refreshes']
    assert metric['compute_credits_source'] == 'NO_DATA_NO_WAREHOUSE_COMPUTE'


def test_cli_backfill_does_not_require_local_datasets(tmp_path, monkeypatch):

    args = (['--engine', 'systemx', '--phase', 'backfill', '--output', str(tmp_path)]
            + ['--account', 'fake', '--user', 'user', '--role', 'role', '--warehouse', 'wh',
               '--database', 'db', '--schema', 'sc', '--stage', 'stage'])
    config = _systemx_config()
    from paper.experiments.systemx import _target
    target = _target(config['connection']['target'])
    (tmp_path / 'run.json').write_text(json.dumps(dict(engine='systemx', target=target, stage='STAGE', prefix='run_')))
    backend = SimpleNamespace(directory=tmp_path)
    monkeypatch.setattr(sf_platform, 'SystemXTPCDSEngine', lambda *args: backend)
    observed = []
    monkeypatch.setattr(sf_platform, 'systemx_backfill', observed.append)
    assert main(args) == 0 and observed == [backend]


def test_systemx_benchmark_keeps_dialect_and_native_admission_failures_separate(tmp_path):
    backend = FakeSystemXReuse(tmp_path)
    workload = {'query01': 'SELECT 1 AS n FROM store_sales', 'query02': 'SELECT 123456 AS n FROM item',
                'query03': 'SELECT 1 AS n FROM item', 'query04': 'SELECT 1 AS n FROM unknown_relation'}
    result = systemx_run_benchmark(backend, 'run_src_', 'run_base_', workload, 2, 1)
    assert result['initialize']['query02']['incremental']['status'] == 'SQL_VALIDATION_FAILED'
    assert result['initialize']['query03']['incremental']['status'] == 'NATIVE_INCREMENTAL_UNSUPPORTED'
    assert result['initialize']['query04']['incremental']['status'] == 'DIALECT_ERROR'
    for batch in result['rounds']:
        pair = batch['results']['query01']
        assert pair['incremental']['actual_mode'] == 'INCREMENTAL' and pair['full']['actual_mode'] == 'FULL'
        assert pair['comparison']['status'] == 'MATCH'
        assert batch['results']['query03']['comparison']['status'] == 'NOT_PAIRED'
        assert 'query02' not in batch['results'] and 'query04' not in batch['results']
    assert sum('REFRESH_MODE=INCREMENTAL' in sql for sql in backend.submissions) == 2
    assert not any('QUERY02_' in sql or 'QUERY04_' in sql for sql in backend.submissions)
    submitted = list(backend.submissions)
    assert systemx_run_benchmark(backend, 'run_src_', 'run_base_', workload, 2, 1) == result
    metrics = systemx_backfill(backend)
    assert len(metrics['refreshes']) == 9 and all(row['compute_credits'] == '0.25' for row in metrics['refreshes'])
    backend.cost_available = False
    second = systemx_backfill(backend)
    assert all(row['compute_credits'] == '0.25' for row in second['refreshes'])
    assert backend.submissions == submitted  # Backfill used only the metadata reader.


def systemy_pins(scale):
    return {table: {'relation': f'benchmark.loaded_sf{scale}.{table}', 'id': f'id-{table}', 'version': 7,
                    'rows': {10: 500_000, 100: 2_000_000}[scale] if table == 'customer' else 1}
            for table in tpcds_data.BASE_TABLES}


def test_systemy_binds_every_reuse_dml_to_pinned_read_and_owned_write():
    from sqlglot import exp, parse_one

    scope = 'benchmark.run_sf10'
    sources = systemy_pins(10)
    _, windows = timeline(2450816, 2452642, 2)
    for path in [*ASSETS.glob('load/*.sql'), *(p for _, _, p in delta_templates())]:
        sql = dbx_platform.render_template(path, scope, sources, baseline_cutoff=2452276, **windows[0])
        tree = parse_one(sql, read='systemy')
        assert tree.this.db == 'run_sf10' and tree.this.name.startswith('base_')
        assert not tree.args.get('overwrite')
        for table in tree.find_all(exp.Table):
            assert table.catalog == 'benchmark'
            assert table.db in ('run_sf10', 'loaded_sf10')
            if table.db == 'loaded_sf10':
                assert f'{table.db}.{table.name} VERSION AS OF 7' in sql
        if 'HASH(' in sql:
            assert 'ABS(CAST(HASH(' in sql


def test_systemy_manifest_rejects_wrong_scale_and_incomplete_sources(tmp_path):
    path = tmp_path / 'pin.json'
    pins = systemy_pins(10)
    path.write_text(json.dumps(dict(scale=10, tables=pins)))
    assert dbx_platform.load_pins(path, 10) == pins
    with pytest.raises(ValueError, match='exactly 24'):
        dbx_platform.load_pins(path, 100)
    pins['customer']['rows'] = 2_000_000
    path.write_text(json.dumps(dict(scale=10, tables=pins)))
    with pytest.raises(ValueError, match='customer cardinality'):
        dbx_platform.load_pins(path, 10)
    del pins['customer']
    path.write_text(json.dumps(dict(scale=10, tables=pins)))
    with pytest.raises(ValueError, match='exactly 24'):
        dbx_platform.load_pins(path, 10)


def test_systemy_strict_benchmark_records_original_updates_and_billing(tmp_path, monkeypatch):
    from contextlib import nullcontext

    scope = 'benchmark.run_sf10'
    config = dict(scope=scope, options={}, connection={'target': {'host': 'https://example.test'}, 'secrets': {}},
                  timeout_seconds=60, deadline_utc='2035-01-01T00:00:00+00:00')
    backend = dbx_platform.SystemYTPCDSEngine(config, tmp_path, tmp_path)
    calls, events = [], {}
    clock = datetime(2026, 12, 20, tzinfo=timezone.utc)
    monkeypatch.setattr(dbx_platform.dbx, '_PipelineSlot', lambda *args: nullcontext())
    monkeypatch.setattr(backend, 'validate_pins', lambda pins, columns, identity_only: None)

    def execute(key, statement, purpose, rows=False, limit=256):
        calls.append((key, statement))
        event = {'status': 'SUCCESS', 'instance_id': 'stmt-' + key, 'latency_seconds': 1}
        if key == 'explain_query02':
            return event, [['Error occurred during query planning: [UNRESOLVED_COLUMN] bad_identifier']]
        if key == 'r0_query03':
            event['status'] = 'FAILED'
            backend.event_path(key).write_text(json.dumps(event))
            raise SQLFailed('[MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE] unsupported')
        if key == 'r0_query04':
            event['status'] = 'FAILED'
            backend.event_path(key).write_text(json.dumps(event))
            raise SQLFailed('[MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE] [DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]')
        if purpose in ('mv_initialize', 'refresh'):
            batch, query_id = int(key.split('_')[0][1:]), key.split('_')[-1]
            clock_at_create = clock + timedelta(seconds=1)
            technique = 'FULL_RECOMPUTE' if batch == 0 or query_id == 'query05' else 'ROW_BASED'
            uid = key.replace('_', '-')
            pipeline = 'pipe-' + query_id
            for second, kind, details in [
                (0, 'create_update', {}),
                (1, 'planning_information', {'planning_information': {'technique_information': [
                    {'is_chosen': True, 'maintenance_type': 'MAINTENANCE_TYPE_' + technique}]}}),
                (2, 'flow_progress', {'flow_progress': {'status': 'COMPLETED'}}),
                (3, 'update_progress', {'update_progress': {'state': 'COMPLETED'}}),
            ]:
                events.setdefault(query_id, []).append([(clock_at_create + timedelta(seconds=second)).isoformat(),
                                                        kind, uid, 'INFO', '', details, pipeline, '123'])
        if purpose == 'query_validation':
            return event, [['== Physical Plan ==\nFake plan']]
        return event, []

    def read(key, sql, limit=None):
        nonlocal clock
        if key == 'timeline':
            assert 'benchmark.loaded_sf10.store_sales VERSION AS OF 7' in sql
            return [], [['2450816', '2452642']]
        if key == 'refresh_clock':
            clock += timedelta(seconds=10)
            return [], [[clock.isoformat()]]
        if key == 'event_log':
            query_id = sql.split('TABLE(')[1].split(')')[0].split('.')[-1]
            assert 'TABLE(benchmark.run_sf10.' in sql
            return [], events.get(query_id, [])
        if key == 'mv_storage':
            assert sql.replace('`', '').startswith('ANALYZE TABLE ' + scope + '.query') and limit == 16
            return [], [['active_bytes', '19', ''], ['total_bytes', '20', '']]
        assert key == 'refresh_billing' and 'system.billing.usage' in sql and limit == 4
        return [], [['123', f'pipe-{query}', f'r{batch}-{query}', '1', '1', '0.25']
                    for batch, query in [(0, 'query01'), (0, 'query05'), (1, 'query01'), (2, 'query01')]]

    monkeypatch.setattr(backend, 'execute', execute)
    monkeypatch.setattr(backend, 'read', read)
    backend.native.read = read
    report = dbx_platform.run_benchmark(backend, systemy_pins(10), dbx_platform.columns(),
                                 [f'query{n:02d}' for n in range(1, 6)], 2, 10)
    assert report['status'] == 'QUERY_FAILURES'
    expected = ['SUCCESS', 'SQL_VALIDATION_FAILED', 'NATIVE_INCREMENTAL_UNSUPPORTED',
                'SQL_DIALECT_OR_BINDING_ERROR', 'SUCCESS']
    assert [event['status'] for event in report['initialize'].values()] == expected
    assert report['initialize']['query01']['actual_mode'] == 'INITIAL_FULL'
    first, second = (r['results'] for r in report['rounds'])
    assert first['query05']['status'] == 'STRICT_POLICY_VIOLATION' and 'query05' not in second
    assert first['query01']['actual_mode'] == second['query01']['actual_mode'] == 'INCREMENTAL'
    assert second['query01']['native_refresh']['update_id'] == second['query01']['storage']['update_id'] == 'r2-query01'
    assert second['query01']['storage']['active_bytes'] == 19 and second['query01']['billing']['dbu'] == '0.25'
    calls = dict(calls)
    assert 'r0_query02' not in calls and 'r1_query03' not in calls
    assert sum('REFRESH POLICY INCREMENTAL STRICT AS' in sql for sql in calls.values()) == 4
    assert {sql for sql in calls.values() if sql.startswith('REFRESH MATERIALIZED VIEW')} == {
        f'REFRESH MATERIALIZED VIEW {scope}.{qid}' for qid in ('query01', 'query05')}


def test_systemy_frozen_dat_preserves_types_and_requires_exact_copy_receipt(tmp_path, monkeypatch):
    from decimal import Decimal
    import sys

    staged = []

    class OfflineWriter:
        # Exercise actual DSGen/Arrow decoding without requiring this host's Parquet TLS libraries.
        def __init__(self, output, schema, compression):
            staged.clear()
            assert compression == 'snappy'

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def write_batch(self, batch):
            staged.extend(batch.to_pylist())

    import pyarrow.parquet as pq
    monkeypatch.setattr(pq, 'ParquetWriter', OfflineWriter)
    config = {'scope': 'bench.run_sf10', 'options': {'volume': '/Volumes/bench/existing/stage'},
              'connection': {'target': {'host': 'https://example.test', 'http_path': '/sql/1.0/warehouses/abc',
                                        'catalog': 'bench', 'schema': 'existing'}, 'secrets': {'token_env': 'TOKEN'}},
              'timeout_seconds': 60, 'deadline_utc': '2035-01-01T00:00:00+00:00'}
    backend = dbx_platform.SystemYTPCDSEngine(config, tmp_path, tmp_path)
    columns = tuple(tpcds_data.Column(*args) for args in [('id', 'BIGINT', True), ('price', 'DECIMAL(7,2)', False),
                                                          ('name', 'STRING', False)])
    path = tmp_path / 'customer.dat'
    path.write_bytes(b'1|12.30|a  |\n2|||\n')
    frozen = tpcds_data.inspect_file(path, len(columns))
    monkeypatch.setitem(dbx_platform._DBX_CUSTOMERS, 10, 2)
    monkeypatch.setattr(backend, 'delta_id', lambda _: 'table-id')
    monkeypatch.setattr(backend, 'read', lambda *args: ([], [['7']]))
    copied = 2

    def transfer(key, path, remote):
        assert remote.endswith('/run_sf10/customer/source_customer_0_0.parquet')
        assert staged == [{'id': 1, 'price': Decimal('12.30'), 'name': 'a  '},
                          {'id': 2, 'price': None, 'name': None}]

    def execute(key, sql, purpose, rows=False, limit=256):
        if purpose == 'source_copy':
            assert 'COPY INTO bench.run_sf10.src_customer ' in sql and "FILES = ('source_customer_0_0.parquet')" in sql
            return {'columns': ['num_affected_rows']}, [[str(copied)]]
        assert 'USING DELTA' in sql and 'delta.enableRowTracking' in sql
        return {}, []

    monkeypatch.setattr(backend, 'transfer_file', transfer)
    monkeypatch.setattr(backend, 'execute', execute)
    assert backend.load_frozen({'customer': columns}, {'customer': (frozen,)}, 10) == {
        'customer': {'relation': 'bench.run_sf10.src_customer', 'id': 'table-id', 'version': 7, 'rows': 2}}
    copied = 1
    assert backend.load_frozen({'customer': columns}, {'customer': (frozen,)}, 10)['customer']['rows'] == 2
    (tmp_path / 'source-progress.json').unlink()
    with pytest.raises(PublicationUnverified, match='COPY did not confirm'):
        backend.load_frozen({'customer': columns}, {'customer': (frozen,)}, 10)


def test_systemy_cli_runs_sf10_then_sf100_in_fresh_schemas(tmp_path, monkeypatch):
    monkeypatch.setenv('SYSTEMY_TOKEN', 'local-test-not-used')
    calls = []
    args = ['--engine', 'systemy', '--phase', 'benchmark', '--prefix', 'run_', '--output', str(tmp_path / 'run'),
            '--host', 'https://example.test', '--http-path', '/sql/1.0/warehouses/abcd', '--catalog', 'benchmark',
            '--schema', 'existing', '--only', '14b']
    for scale in (10, 100):
        manifest = tmp_path / f'sf{scale}.json'
        manifest.write_text(json.dumps(dict(scale=scale, tables=systemy_pins(scale))))
        args.extend([f'--sf{scale}-source', str(manifest)])

    class Backend:
        def __init__(self, config, directory, output_root):
            self.scope, self.directory = config['scope'], directory
            assert config['connection']['target']['schema'] == 'existing'

        def validate_pins(self, pins, columns):
            assert len(columns) == len(pins) == 24
            calls.append(('validated', self.scope))

        def execute(self, key, sql, purpose):
            assert key == 'claim_schema' and sql == f'CREATE SCHEMA {self.scope}'
            calls.append(('claimed', self.scope))

    def benchmark(backend, pins, columns, selected, rounds, scale):
        calls.append(('benchmarked', backend.scope))
        assert selected == ['query14b'] and pins == systemy_pins(scale)
        return {'status': 'QUERY_FAILURES' if scale == 10 else 'COMPLETE'}

    monkeypatch.setattr(dbx_platform, 'SystemYTPCDSEngine', Backend)
    monkeypatch.setattr(dbx_platform, 'run_benchmark', benchmark)
    assert tpcds_run.main(args) == 1
    assert calls == [(phase, f'benchmark.run_sf{scale}') for scale in (10, 100)
                     for phase in ('validated', 'claimed', 'benchmarked')]
    with pytest.raises(FileExistsError):
        tpcds_run.main(args)


def test_tpcds_accepts_shared_connection_json(tmp_path, monkeypatch):
    from paper.experiments.engines.base import load_connection

    conn_file = tmp_path / 'conn.json'
    conn_file.write_text(json.dumps({
        'target': {
            'host': 'https://example.test',
            'http_path': '/sql/1.0/warehouses/abcd',
            'catalog': 'benchmark',
            'schema': 'existing',
        },
        'secrets': {'token_env': 'TEST_DBX_TOKEN'},
    }))
    assert load_connection(conn_file)['target']['catalog'] == 'benchmark'

    bad = tmp_path / 'bad.json'
    bad.write_text(json.dumps({'project': 'flat'}))
    with pytest.raises(ValueError, match='target'):
        load_connection(bad)

    monkeypatch.setenv('TEST_DBX_TOKEN', 'offline-only')
    manifest = tmp_path / 'sf10.json'
    manifest.write_text(json.dumps({'scale': 10, 'tables': systemy_pins(10)}))
    observed = {}

    class Backend:
        def __init__(self, config, directory, output_root):
            observed['target'] = config['connection']['target']
            observed['secrets'] = config['connection']['secrets']

        def validate_pins(self, pins, columns):
            pass

        def execute(self, key, sql, purpose):
            pass

    monkeypatch.setattr(dbx_platform, 'SystemYTPCDSEngine', Backend)
    monkeypatch.setattr(dbx_platform, 'run_benchmark', lambda *args: {'status': 'COMPLETE'})
    args = ['--engine', 'systemy', '--phase', 'benchmark', '--scale', '10',
            '--prefix', 'run_', '--output', str(tmp_path / 'out'),
            '--connection', str(conn_file), '--sf10-source', str(manifest)]
    assert tpcds_run.main(args) == 0
    assert observed['target']['catalog'] == 'benchmark'
    assert observed['secrets'] == {'token_env': 'TEST_DBX_TOKEN'}
