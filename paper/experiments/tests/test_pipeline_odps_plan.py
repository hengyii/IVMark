# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

import re
import pytest
from paper.experiments import odps
from copy import deepcopy
SESSION = "offline_acceptance"
JOB_ID = "fictional_instance_123-abc"
SUBMITTED_AT = "2026-10-01 12:34:56"

@pytest.fixture
def planner():
    return odps

def test_refresh_history_sql_matches_exact_instance_and_submission_time(planner):
    mv = SESSION + "_dwd_store_sales_incr"
    sql = planner.refresh_history_sql(mv, JOB_ID, SUBMITTED_AT)
    assert sql == (
        "SELECT instance_id, refresh_mode, refresh_mode_reason_code, refresh_mode_reason, state, "
        "error_message, refresh_start_time, refresh_end_time "
        f"FROM Delta_Live_MV_Refresh_History('{mv}') "
        f"WHERE instance_id = '{JOB_ID}' AND refresh_start_time >= '{SUBMITTED_AT}' "
        "ORDER BY refresh_start_time DESC LIMIT 1;"
    )
    assert "refresh_mode" not in sql.split("WHERE", 1)[1]


@pytest.mark.parametrize("field,value", [
    ("mv", "bad.name"), ("mv", "a'; DROP TABLE b;--"), ("mv", None),
    ("job", ""), ("job", None), ("job", 123), ("job", "id' OR 1=1--"), ("job", "id\n"),
    ("time", None), ("time", "2026-02-30 12:34:56"), ("time", "2026-1-01 12:34:56"),
    ("time", "2026-10-01T12:34:56Z"), ("time", SUBMITTED_AT + "' OR 1=1--"),
])
def test_refresh_history_rejects_unsafe_or_noncanonical_evidence(planner, field, value):
    args = {"mv": "safe_mv", "job": JOB_ID, "time": SUBMITTED_AT}
    args[field] = value
    with pytest.raises(ValueError):
        planner.refresh_history_sql(args["mv"], args["job"], args["time"])


@pytest.mark.parametrize("requested,changes,expected", [
    ("INCREMENTAL", {}, "INCREMENTAL"),
    ("INCREMENTAL", {"refresh_mode": "incremental"}, "INCREMENTAL"),
    ("INCREMENTAL", {"refresh_mode": "FULL", "refresh_mode_reason_code": "INITIALIZE_DLMV"}, "INITIAL_FULL"),
    ("INCREMENTAL", {"refresh_mode": "FULL"}, "FALLBACK_FULL"),
    ("INCREMENTAL", {"refresh_mode": "FULL", "refresh_mode_reason_code": "UNSUPPORTED_OPERATOR"}, "FALLBACK_FULL"),
    ("FULL", {"refresh_mode": "FULL", "refresh_mode_reason_code": "INITIALIZE_DLMV"}, "FULL"),
    ("FULL", {}, "UNEXPECTED_MODE"),
    ("INCREMENTAL", {"state": "FAILED"}, "FAILED"),
    ("INCREMENTAL", {"error_message": "refresh failed"}, "FAILED"),
    ("INCREMENTAL", {"state": "RUNNING"}, "NOT_TERMINAL"),
    ("INCREMENTAL", {"state": "WAITING"}, "NOT_TERMINAL"),
    ("INCREMENTAL", {"state": None}, "NOT_TERMINAL"),
    ("INCREMENTAL", {"refresh_mode": None}, "MODE_UNKNOWN"),
    ("INCREMENTAL", {"refresh_mode": ""}, "MODE_UNKNOWN"),
    ("INCREMENTAL", {"refresh_mode": "UNKNOWN"}, "MODE_UNKNOWN"),
    ("INCREMENTAL", {"refresh_mode": "NO_DATA", "error_message": "  "}, "NO_DATA"),
    ("FULL", {"refresh_mode": "NO_DATA"}, "NO_DATA"),
    ("INCREMENTAL", {"refresh_mode": "NO_DATA", "state": "RUNNING"}, "NOT_TERMINAL"),
    ("INCREMENTAL", {"refresh_mode": "NO_DATA", "state": "FAILED"}, "FAILED"),
    ("INCREMENTAL", {"refresh_mode": "NO_DATA", "instance_id": "wrong_instance"}, "EVIDENCE_MISSING"),
    ("INCREMENTAL", {"instance_id": "wrong_instance", "state": "FAILED"}, "EVIDENCE_MISSING"),
    ("INCREMENTAL", {"instance_id": None}, "EVIDENCE_MISSING"),
])
def test_refresh_classification_requires_matching_terminal_evidence(planner, requested, changes, expected):
    record = {"instance_id": JOB_ID, "state": "TERMINATED", "refresh_mode": "INCREMENTAL", **changes}
    original = deepcopy(record)
    assert planner.classify_refresh(requested, record, JOB_ID) == expected
    assert record == original


@pytest.mark.parametrize("record", [None, {}, {"state": "TERMINATED", "refresh_mode": "FULL"}])
def test_missing_refresh_evidence_is_not_success(planner, record):
    assert planner.classify_refresh("INCREMENTAL", record, JOB_ID) == "EVIDENCE_MISSING"


@pytest.mark.parametrize("mode", [None, "", "incremental", "AUTO"])
def test_unknown_requested_refresh_mode_is_rejected(planner, mode):
    with pytest.raises(ValueError):
        planner.classify_refresh(mode, None, JOB_ID)


def concrete_odps_node(tmp_path, monkeypatch, *, pk_rows=None, metadata_pk='declared', key_rows=None,
                       refresh_mode='INCREMENTAL'):
    """Replace only SDK/readback, preserving authoritative nodes and journal execution."""
    from datetime import datetime, timedelta
    from types import SimpleNamespace
    from paper.experiments.tests.test_platform_runtime import odps_runtime, BusinessInstance, OfflineReader
    bench, server, _ = odps_runtime(tmp_path)
    with bench.writer():
        bench.state.write('paper/binding', {'plan_sha256': bench.plan['plan_sha256']})
    bench.control_versions = {}
    sdk = bench.client.odps
    original_table = sdk.get_table
    models, calls, instances, rebuilds = {}, [], {}, {}
    bench.client.get_instance = instances.__getitem__
    def model_for(target, query='', keys=None, mv=False):
        model = SimpleNamespace(primary_key=keys or [], is_materialized_view=mv,
                                view_text=query, creation_time=datetime(2026, 1, 1),
                                last_data_modified_time=datetime(2026, 1, 1),
                                reloads=0, extended_reloads=0,
                                table_schema=SimpleNamespace(columns=[SimpleNamespace(nullable=True)]))
        def reload():
            model.reloads += 1
        def reload_extend_info():
            model.extended_reloads += 1
        model.reload, model.reload_extend_info = reload, reload_extend_info
        models[target] = model
        return model
    def get_table(target, **kwargs):
        return models[target] if target in models else original_table(target, **kwargs)
    monkeypatch.setattr(sdk, 'get_table', get_table)
    def submit(tagged, *, on_instance_create, **kwargs):
        statement = tagged.split('\n', 1)[1]
        calls.append(statement)
        iid = 'offline-node-sdk-' + str(len(calls))
        rows = []
        if statement.startswith('CREATE TABLE') or statement.startswith('CREATE MATERIALIZED VIEW'):
            target = re.search(r'`([^`]+)`', statement)[1]
            query = statement.split(' AS ', 1)[1] if ' AS ' in statement else ''
            is_mv = statement.startswith('CREATE MATERIALIZED VIEW')
            found = re.search(r'PRIMARY KEY \(([^)]+)\)', statement)
            keys = [k.strip().strip('`') for k in found[1].split(',')] if found else []
            if is_mv and metadata_pk != 'declared':
                keys = deepcopy(metadata_pk)
            model_for(target, query, keys, is_mv)
        elif statement.startswith('ALTER MATERIALIZED VIEW'):
            target = re.search(r'`([^`]+)`', statement)[1]
            models[target].last_data_modified_time += timedelta(seconds=1)
            rebuilds[target] = iid
        elif statement.startswith('INSERT'):
            target = re.search(r'`([^`]+)`', statement)[1]
            models[target].last_data_modified_time += timedelta(seconds=1)
        elif 'Delta_Live_MV_Refresh_History' in statement:
            target = re.search(r"Refresh_History\('([^']+)'\)", statement)[1]
            # Match the exact offline original REBUILD, not the SELECT's own ID.
            rows = [[rebuilds[target], refresh_mode, None, None, 'TERMINATED', None, None, None]]
        elif statement.startswith('SELECT COUNT(*) FROM (SELECT'):
            if key_rows is None:
                rows = [[0]] if pk_rows is None else deepcopy(pk_rows)
            else:
                import duckdb
                node = next(n for n in bench.workload['nodes'] if n['name'] == 'dws_sales_lines')
                target = bench.maps['full'][node['name']]
                fields = ','.join('"' + k + '" VARCHAR' for k in node['target_key'])
                with duckdb.connect(config={'enable_external_access': False}) as con:
                    con.execute('CREATE TABLE "' + target + '" (' + fields + ')')
                    if key_rows:
                        con.executemany('INSERT INTO "' + target + '" VALUES (?,?,?)', key_rows)
                    rows = [list(r) for r in con.execute(statement.replace('`', '"')).fetchall()]
        elif statement.startswith('SELECT COUNT(*)'):
            rows = [[1]]
        else:
            pytest.fail('Unhandled offline SDK statement: ' + statement)
        inst = BusinessInstance(iid, 'success')
        reader = OfflineReader(rows, len(rows))
        inst.open_reader = lambda **reader_kwargs: reader
        instances[iid] = inst
        on_instance_create(iid)
        return inst
    monkeypatch.setattr(sdk, 'run_sql', submit)
    return bench, models, calls, server


def authoritative_node(bench, name='dws_sales_lines'):
    return next(n for n in bench.workload['nodes'] if n['name'] == name)


@pytest.mark.parametrize('name', ['dws_sales_lines', 'dwd_warehouse'])
def test_actual_odps_node_builds_full_first_and_preserves_frozen_select(tmp_path, monkeypatch, name):
    from ivmark.workload.rewrite import rewrite, sql_tokens
    from paper.experiments.common import require_publication
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench, name)
    original = deepcopy(node)
    with bench.writer():
        outcome = bench.node(node, 0)
    full, inc = (bench.maps[s][name] for s in ('full', 'inc'))
    assert calls[0] == 'CREATE TABLE ' + odps.identifier(full) + ' AS ' + rewrite(bench.workload['queries'][name], bench.maps['full']).strip().rstrip(';')
    ddl = next(s for s in calls if s.startswith('CREATE MATERIALIZED VIEW'))
    select = ddl.split(' AS ', 1)[1]
    assert sql_tokens(select) == sql_tokens(rewrite(bench.workload['queries'][name], bench.maps['inc']))
    assert bench.workload['queries'][name] and node == original
    keys = node.get('target_key')
    if keys:
        assert calls[1].startswith('SELECT COUNT(*) FROM (SELECT')
        assert ('GROUP BY ' + ','.join(map(odps.identifier, keys))) in calls[1]
        assert ' OR '.join(odps.identifier(k) + ' IS NULL' for k in keys) in calls[1]
        assert ('PRIMARY KEY (' + ','.join(map(odps.identifier, keys)) + ')') in ddl
        assert models[inc].extended_reloads == 1
    else:
        assert not any('HAVING COUNT(*)>1' in s for s in calls) and 'PRIMARY KEY' not in ddl
    assert "'refresh_mode'='incremental'" in ddl and "'enable_auto_refresh'='false'" in ddl
    assert calls.index(ddl) < calls.index('ALTER MATERIALIZED VIEW ' + odps.identifier(inc) + ' REBUILD')
    assert outcome['actual_mode'] == 'INCREMENTAL'
    require_publication(bench, bench.plan, node, 0, outcome)
    assert set(bench.output_versions[name]) == {full, inc}


@pytest.mark.parametrize('bad', [[[1]], [[False]], [[0.0]], [['0']], [], [[0, 0]], [[0], [0]], [[None]]])
def test_actual_odps_node_requires_exact_integer_zero_before_mv_create(tmp_path, monkeypatch, bad):
    bench, _, calls, _ = concrete_odps_node(tmp_path, monkeypatch, pk_rows=bad)
    node = authoritative_node(bench)
    assert node['target_key'] == ['channel', 'order_id', 'line_number']
    with bench.writer(), pytest.raises(ValueError):
        bench.node(node, 0)
    assert calls[0].startswith('CREATE TABLE')
    assert not any(s.startswith(('CREATE MATERIALIZED VIEW', 'ALTER MATERIALIZED VIEW')) for s in calls)
    assert node['name'] not in bench.output_versions


@pytest.mark.parametrize('damage', ['duplicate', 'null_channel', 'null_order_id', 'null_line_number', 'unique'])
def test_actual_odps_node_pk_query_checks_composite_duplicates_and_nulls(tmp_path, monkeypatch, damage):
    rows = [('store', '1', '1'), ('store', '1', '2')]
    if damage == 'duplicate':
        rows.append(rows[0])
    elif damage.startswith('null_'):
        null_row = ['web', '2', '1']
        null_row[['channel', 'order_id', 'line_number'].index(damage.removeprefix('null_'))] = None
        rows.append(tuple(null_row))
    bench, _, calls, _ = concrete_odps_node(tmp_path, monkeypatch, key_rows=rows)
    node = authoritative_node(bench)
    with bench.writer():
        if damage == 'unique':
            bench.node(node, 0)
        else:
            with pytest.raises(ValueError, match='real non-null PK'):
                bench.node(node, 0)
    assert any(s.startswith('CREATE MATERIALIZED VIEW') for s in calls) == (damage == 'unique')
    assert any(s.startswith('ALTER MATERIALIZED VIEW') for s in calls) == (damage == 'unique')


@pytest.mark.parametrize('actual', [None, [], ['channel'], ['line_number', 'order_id', 'channel'], 'channel,order_id,foreign_key'])
def test_actual_odps_node_rejects_created_mv_pk_metadata_before_initialize(tmp_path, monkeypatch, actual):
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch, metadata_pk=actual)
    node = authoritative_node(bench)
    with bench.writer(), pytest.raises(ValueError, match='primary key metadata'):
        bench.node(node, 0)
    assert any(s.startswith('CREATE MATERIALIZED VIEW') for s in calls)
    assert not any(s.startswith('ALTER MATERIALIZED VIEW') for s in calls)
    assert models[bench.maps['inc'][node['name']]].extended_reloads == 1


def test_actual_odps_node_accepts_declared_pk_with_nullable_columns(tmp_path, monkeypatch):
    bench, models, _, _ = concrete_odps_node(tmp_path, monkeypatch, metadata_pk=' channel, order_id , line_number ')
    node = authoritative_node(bench)
    with bench.writer():
        outcome = bench.node(node, 0)
    assert models[bench.maps['inc'][node['name']]].table_schema.columns[0].nullable
    assert outcome['actual_mode'] == 'INCREMENTAL'


@pytest.mark.parametrize('bad', [[[1]], [[False]], [[0.0]], [['0']], [], [[0, 0]], [[0], [0]], [[None]]])
def test_actual_odps_b1_requires_exact_zero_pk_evidence_before_refresh(tmp_path, monkeypatch, bad):
    evidence = [[0]]
    bench, _, calls, _ = concrete_odps_node(tmp_path, monkeypatch, pk_rows=evidence)
    node = authoritative_node(bench)
    with bench.writer():
        bench.node(node, 0)
        baseline = len(calls)
        evidence[:] = deepcopy(bad)
        with pytest.raises(ValueError):
            bench.node(node, 1)
    assert not any(s.startswith('ALTER MATERIALIZED VIEW') for s in calls[baseline:])


@pytest.mark.parametrize('damage', ['removed', 'reordered', 'changed'])
def test_actual_odps_b1_pk_drift_must_block_incremental_refresh(tmp_path, monkeypatch, damage):
    from paper.experiments.journal import JournalError
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench)
    inc = bench.maps['inc'][node['name']]
    with bench.writer():
        bench.node(node, 0)
        baseline = len(calls)
        keys = node['target_key']
        models[inc].primary_key = [] if damage == 'removed' else list(reversed(keys)) if damage == 'reordered' else ['channel', 'order_id', 'foreign_key']
        # Change only PK; original object identity, view tokens and version remain valid.
        rejected = False
        try:
            bench.node(node, 1)
        except (ValueError, JournalError):
            rejected = True
        refreshes = [s for s in calls[baseline:] if s.startswith('ALTER MATERIALIZED VIEW')]
        import json
        (tmp_path / 'pk-drift-evidence.json').write_text(json.dumps({
            'scope': 'OFFLINE_SDK_RECEIPTS_NOT_CLOUD', 'node': node['name'],
            'authoritative_target_key': keys, 'actual_pk_after_drift': models[inc].primary_key,
            'rejected': rejected, 'incremental_submissions_after_drift': refreshes,
            'extended_metadata_reloads': models[inc].extended_reloads,
            'events': [e for e in bench.events if e['key'].endswith('_refresh')],
        }, indent=2))
        assert not refreshes, 'PK drift submitted actual REBUILD before validation: ' + repr(refreshes)
        assert rejected, 'PK drift was not rejected even without a refresh'


@pytest.mark.parametrize('damage', ['object', 'not_mv', 'select'])
def test_actual_odps_b1_rejects_replaced_object_or_view_text_before_rebuild(tmp_path, monkeypatch, damage):
    from datetime import timedelta
    from paper.experiments.journal import JournalError
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench)
    inc = bench.maps['inc'][node['name']]
    with bench.writer():
        bench.node(node, 0)
        baseline = len(calls)
        if damage == 'object':
            models[inc].creation_time += timedelta(seconds=1)
        elif damage == 'not_mv':
            models[inc].is_materialized_view = False
        else:
            models[inc].view_text += ' UNION ALL SELECT 1'
        with pytest.raises(JournalError):
            bench.node(node, 1)
    assert not any(s.startswith('ALTER MATERIALIZED VIEW') for s in calls[baseline:])


def test_actual_odps_b1_overwrites_full_and_refreshes_original_incremental_object(tmp_path, monkeypatch):
    from paper.experiments.common import require_publication
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench)
    full, inc = (bench.maps[s][node['name']] for s in ('full', 'inc'))
    with bench.writer():
        bench.node(node, 0)
        original = dict(bench.created)
        baseline = len(calls)
        # Token-preserving formatting/comment drift is not a changed SELECT.
        models[inc].view_text = '\n/* harmless formatting */\n' + models[inc].view_text
        outcome = bench.node(node, 1)
    writes = [s for s in calls[baseline:] if not s.startswith('SELECT')]
    assert writes[0].startswith('INSERT OVERWRITE TABLE ' + odps.identifier(full) + ' ')
    assert writes[1:] == ['ALTER MATERIALIZED VIEW ' + odps.identifier(inc) + ' REBUILD']
    assert bench.created == original
    require_publication(bench, bench.plan, node, 1, outcome)


@pytest.mark.parametrize('drift', [False, True])
def test_actual_odps_static_is_built_once_then_read_and_version_checked(tmp_path, monkeypatch, drift):
    from datetime import timedelta
    from paper.experiments.common import PublicationUnverified, require_publication
    bench, models, calls, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench, 'dwd_date_dim')
    target = bench.maps['full'][node['name']]
    assert target == bench.maps['inc'][node['name']]
    with bench.writer():
        first = bench.node(node, 0)
        require_publication(bench, bench.plan, node, 0, first)
        baseline = len(calls)
        if drift:
            models[target].last_data_modified_time += timedelta(seconds=1)
            with pytest.raises(PublicationUnverified):
                bench.node(node, 1)
        else:
            second = bench.node(node, 1)
            require_publication(bench, bench.plan, node, 1, second)
    assert calls[baseline:] == ['SELECT COUNT(*) FROM ' + odps.identifier(target)]
    assert sum(s.startswith('CREATE TABLE') for s in calls) == 1
    assert '`d_date` DATE' in calls[0]  # Output projection is DATE, unlike ODS storage.
    assert sum(s.startswith('INSERT INTO TABLE') for s in calls) == 1
    assert not any('MATERIALIZED VIEW' in s for s in calls)


@pytest.mark.parametrize('generation_shards,override,expected', [
    (None, None, None), (1, None, None), (8, None, '8'),
    (128, None, '32'), (128, '7', '7'), (1, '7', '7'),
])
def test_generation_reducer_hints_are_scoped_and_journal_matches_submission(
        tmp_path, generation_shards, override, expected):
    from types import SimpleNamespace
    from datetime import datetime
    from time import time
    # Narrow transport doubles avoid the baseline journal lease mocks, while
    # exercising the real _run payload and SDK submission path.
    payloads, submitted = [], []
    instance = SimpleNamespace(id='isolated-generation-test', start_time=datetime(2026, 1, 1),
                               end_time=datetime(2026, 1, 1, 0, 0, 1), reload=lambda: None,
                               wait_for_success=lambda **kw: None,
                               get_task_detail2=lambda task: {})
    def submit(statement, **kwargs):
        submitted.append(kwargs['hints'])
        kwargs['on_instance_create'](instance.id)
        return instance
    class Jobs:
        def record_instance(self, request, iid):
            assert iid == instance.id
        def run(self, key, payload, submitter, getter, waiter):
            payloads.append(payload)
            waiter(submitter('isolated-request'))
            return instance.id
    bench = odps.ODPSExperiment.__new__(odps.ODPSExperiment)
    bench.effective_hints = {'odps.sql.type.system.odps2': 'true',
                             'odps.sql.session.resources': 'existing.jar'}
    if override is not None:
        bench.effective_hints['odps.stage.reducer.num'] = override
    original = deepcopy(bench.effective_hints)
    bench.state = SimpleNamespace(_require_token=lambda: None, _project='offline_project',
                                  _schema=None, jobs=lambda key: Jobs())
    bench.client = SimpleNamespace(odps=SimpleNamespace(run_sql=submit), get_instance=lambda iid: instance)
    bench.stop = SimpleNamespace(check=lambda: None, admit=lambda fn: fn(), timeout=10, deadline=time() + 100)
    bench._counter, bench.active, bench.events = 0, set(), []
    bench.plan, bench.directory, bench.quota = {'plan_sha256': '1' * 64}, tmp_path, None
    kwargs = {} if generation_shards is None else {'generation_shards': generation_shards}
    bench._run('generate' if generation_shards is not None else 'frames', 'SELECT 1;', **kwargs)
    assert submitted[0].get('odps.stage.reducer.num') == expected
    assert payloads[0]['hints'] == submitted[0]
    assert payloads[0]['hints'] is submitted[0]
    assert submitted[0] is not bench.effective_hints
    assert bench.effective_hints == original
    assert 'cu_equivalent_minutes' not in bench.last
    # A subsequent non-generation job neither inherits nor mutates the scoped DOP.
    bench._run('frames', 'SELECT 2;')
    assert submitted[1] == original
    assert submitted[1] is not submitted[0]
    assert payloads[1]['hints'] is submitted[1]
    assert bench.effective_hints == original


@pytest.mark.parametrize('action,full_scale,example,configured_shards,effective', [
    ('history', False, 0, 128, 128), ('snapshot', False, 0, 8, 8),
    ('delta', False, 0, 128, 1), ('delta', True, 0, 128, 128),
    ('history', False, 1, 1, 1), ('delta', False, 1, 1, 1),
])
def test_stage_generation_passes_actual_effective_shards_only(
        tmp_path, action, full_scale, example, configured_shards, effective):
    from types import SimpleNamespace
    bench = odps.ODPSExperiment.__new__(odps.ODPSExperiment)
    bench.plan = {'config': {'data': {'version': 'benchmark-data-v1', 'scale': 10,
                                    'seed': 42, 'example': example},
                             'options': {'resource': 'existing.jar'}}}
    bench.prefix, bench.marker = 'isolated_', 'offline-marker'
    bench.shards, bench.full_scale, bench.directory = configured_shards, full_scale, tmp_path
    bench.state = SimpleNamespace(_address=lambda: {})
    bench.client = SimpleNamespace(odps=SimpleNamespace(exist_table=lambda *args, **kw: False))
    bench.check_owner = lambda: None
    bench.assert_table = lambda *args: None
    bench.version = lambda target: ('created', 'modified')
    calls = []
    bench._run = lambda key, statement, **kw: calls.append((key, statement, kw))
    bench.read = lambda key, statement, limit: ([], [[0, effective, 0, 0]] if key == 'frames' else [[0]])
    target, count, version = bench.stage('s_warehouse', action, 0 if action == 'history' else 2)
    assert count == 0 and version == ('created', 'modified')
    assert [(key, kw) for key, _, kw in calls] == [
        ('stage_ddl', {}), ('generate', {'generation_shards': effective})]
    packet = __import__('json').loads((tmp_path / (target + '.stage.json')).read_text())['request']
    assert packet['shards'] == effective
    assert calls[1][1] == odps.transform_shards_sql(target, 'existing.jar', packet)


@pytest.mark.parametrize('action, uses_dat', [('history', True), ('delta', True), ('snapshot', False)])
def test_odps_only_reads_frozen_dat_for_history_and_delta(tmp_path, action, uses_dat):
    from types import SimpleNamespace

    bench = odps.ODPSExperiment.__new__(odps.ODPSExperiment)
    bench.plan = {'config': {'data': {'version': 'benchmark-data-v1', 'scale': 10, 'seed': 42, 'example': 0},
                             'options': {'resource': 'existing.jar'}}}
    batch = 0 if action == 'history' else 2
    table = 's_warehouse'
    bench.source_files = SimpleNamespace(shards=2, entries={(batch, table): [(0, None, 0, '', 0), (1, None, 0, '', 0)]})
    bench.prefix, bench.marker, bench.directory = 'isolated_', 'offline-marker', tmp_path
    bench.shards, bench.full_scale = 1, False
    bench.state = SimpleNamespace(_address=lambda: {})
    bench.client = SimpleNamespace(odps=SimpleNamespace(exist_table=lambda *args, **kw: False))
    bench.check_owner = lambda: None
    bench.assert_table = lambda *args: None
    bench.version = lambda target: ('created', 'modified')
    calls = []
    bench._upload_frozen_stage = lambda *args: calls.append('dat_upload')
    bench._run = lambda key, *args, **kw: calls.append(key)
    def read(key, statement, limit):
        if key == 'frames':
            assert ('actual<>CASE shard_id' in statement) == uses_dat
            return [], [[0, 2 if uses_dat else 1, 0, 0]]
        assert key == 'keys'
        return [], [[0]]
    bench.read = read
    _, count, _ = bench.stage(table, action, batch)
    assert count == 0
    assert calls == ['stage_ddl', 'dat_upload' if uses_dat else 'generate']


@pytest.mark.parametrize('endpoint, host', [
    ('http://100.64.0.1:8002/odps', 'logview.aliyun.com'),
    ('https://service.cn-hangzhou.maxcompute.aliyun.com/api', 'logview.aliyun.com'),
])
def test_odps_logview_link_has_no_bearer_token(endpoint, host):
    from urllib.parse import parse_qs, urlsplit

    target = {'project': 'bench', 'schema': None, 'endpoint': endpoint}
    u = urlsplit(odps.logview_url(target, '20261224120000000example'))
    assert (u.scheme, u.netloc, u.path) == ('https', host, '/logview/')
    assert parse_qs(u.query) == {'h': [endpoint], 'p': ['bench'], 'i': ['20261224120000000example']}
    with pytest.raises(ValueError):
        odps.logview_url({**target, 'endpoint': endpoint + '?token=secret'}, 'original-job')


@pytest.mark.parametrize('refresh_summary, expected_cu', [
    ('resource cost: cpu 1.125 Core * Min, memory 13.375 GB * Min', 3.34375),
    ('resource cost: cpu 0 Core * Min, memory 0 GB * Min', 0),
    ('CU: 123 (undocumented)', None),
])
def test_odps_replay_events_keep_latency_and_cu_even_for_no_data(tmp_path, monkeypatch, refresh_summary, expected_cu):
    import json
    from types import SimpleNamespace
    from paper.experiments.common import require_publication
    from paper.experiments.tests.test_platform_runtime import BusinessInstance

    secret = 'https://logview.invalid/?token=private-token'
    task = 'AnonymousSQLTask'
    bench, _, calls, _ = concrete_odps_node(tmp_path, monkeypatch, refresh_mode='NO_DATA')
    def detail(instance, name):
        assert name == task
        statement = calls[int(instance.id.rsplit('-', 1)[1]) - 1]
        summary = refresh_summary if statement.startswith('ALTER MATERIALIZED VIEW') else (
            'resource cost: cpu 2.03125 Core * Min, memory 3.25 GB * Min')
        return json.dumps({'mapReduce': {'summary': summary}, 'CUHours': 123, 'logview': secret})
    monkeypatch.setattr(BusinessInstance, 'get_task_detail2', detail)
    monkeypatch.setattr(BusinessInstance, 'get_task_names', lambda self: [task, secret], raising=False)
    monkeypatch.setattr(BusinessInstance, 'get_task_cost', lambda self, name: SimpleNamespace(
        cpu_cost=99, memory_cost=999), raising=False)

    node = authoritative_node(bench, 'dwd_warehouse')
    bench.enable_replay_metrics()
    with bench.writer():
        baseline = bench.node(node, 0)
        result = bench.node(node, 1)
        require_publication(bench, bench.plan, node, 1, result)
    assert result['actual_mode'] == 'NO_DATA'
    text = (tmp_path / 'platform-events.json').read_text()
    assert 'private-token' not in text
    events = json.loads(text)['events']
    initial = next(e for e in events if e['instance_id'] == baseline['publication']['submissions']['inc'])
    assert initial['key'].endswith('_initialize_mv') and initial['cu_equivalent_minutes'] == expected_cu
    for side, expected, mode in (('full', 2.03125, 'FULL'), ('inc', expected_cu, 'NO_DATA')):
        event = next(e for e in events if e['instance_id'] == result['publication']['submissions'][side])
        assert event['side'] == side and event['actual_mode'] == mode
        assert event['wall_seconds'] == result['measurement_seconds'][side] >= 0
        assert event['server_lifecycle_seconds'] == 1
        assert event['task_cost_raw'] == {task: {'cpu': 99, 'memory': 999}}
        assert event['cu_equivalent_minutes'] == expected and event['native_cu_hours'] is None
        assert event['metric_coverage'] == ('UNOBSERVED' if expected is None else 'OBSERVED')
    assert 'cu_equivalent_minutes' not in events[-1]  # Refresh-history lookup is not maintenance.


def test_odps_output_storage_uses_fresh_sdk_fields_and_keeps_scopes_separate(tmp_path, monkeypatch):
    import json
    from odps.models import Table

    bench, _, _, _ = concrete_odps_node(tmp_path, monkeypatch)
    node = authoritative_node(bench, 'dwd_warehouse')
    static = authoritative_node(bench, 'dwd_date_dim')
    targets = {bench.maps[side][node['name']]: side for side in ('full', 'inc')}
    static_target = bench.maps['full'][static['name']]
    tables = {target: Table(name=target, size=9999, physical_size=9999) for target in targets}
    requests = []
    def get_table(target, **address):
        assert address == bench.state._address()
        requests.append(target)
        if target == static_target:
            raise ValueError('https://metadata.invalid/?token=private-token')
        return tables[target]
    def reload(table):
        table._loaded = True
        if targets[table.name] == 'full':
            table.size = 1234
    def reload_extend_info(table):
        if targets[table.name] == 'full':
            raise TimeoutError('private-token')
        table._is_extend_info_loaded = True
        table.physical_size = 0
    monkeypatch.setattr(bench.client.odps, 'get_table', get_table)
    monkeypatch.setattr(Table, 'reload', reload)
    monkeypatch.setattr(Table, 'reload_extend_info', reload_extend_info)

    assert bench.capture_output_storage(0, node) is None and requests == []
    bench.enable_replay_metrics()
    report = bench.capture_output_storage(0, node)
    shared = bench.capture_output_storage(1, static)
    assert requests == [*targets, static_target]
    full, inc = list(targets)
    assert report['outputs'] == {
        'full': {'table': full, 'physical_bytes': None, 'table_size_bytes': 1234, 'status': 'OBSERVED'},
        'inc': {'table': inc, 'physical_bytes': 0, 'table_size_bytes': None, 'status': 'OBSERVED'},
    }
    assert shared['outputs'] == {'shared_static': {'table': static_target, 'physical_bytes': None,
                                                   'table_size_bytes': None, 'status': 'UNAVAILABLE'}}
    for data in (report, shared):
        path = tmp_path / f"output-storage-b{data['batch']}-{data['node']}.json"
        text = path.read_text()
        assert json.loads(text) == data and 'private-token' not in text
        assert 'hidden DLMV state' in data['excludes']
    assert not (tmp_path / 'platform-events.json').exists()
