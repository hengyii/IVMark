# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Offline concrete source methods against a bounded SQL fake, not zero-return gates.

DuckDB is only the fake SQL executor. These tests do not certify either cloud dialect,
SDK metadata, warehouse sessions, or real generator/platform interoperability.
"""
from copy import deepcopy
from datetime import datetime, date
from hashlib import sha256
from types import SimpleNamespace
import re
import json

import duckdb
import pytest
from ivmark.data import codec, schema
from ivmark.data.config import DataConfig
from ivmark.data.model import CHANNELS, digest
from paper.experiments import common, odps, systemy as dbx, source_checks
from paper.experiments.journal import JournalError, atomic_write
from paper.experiments.tests.test_experiment_flow import config
from paper.experiments.tests.test_direct_transport import insert_rows


def test_odps_source_timestamp_normalizes_date_and_iso_without_losing_time():
    values = [('2003-03-31', datetime(2003, 3, 31)),
              ('2003-03-31T23:59:59', datetime(2003, 3, 31, 23, 59, 59)),
              ('2003-03-31 12:30:01', datetime(2003, 3, 31, 12, 30, 1)), (None, None)]
    with duckdb.connect() as db:
        db.execute('CREATE TABLE timestamps(raw VARCHAR)')
        db.executemany('INSERT INTO timestamps VALUES (?)', [(value,) for value, _ in values])
        parsed = source_checks._timestamp('raw', 'odps')
        assert db.execute(f'SELECT {parsed} FROM timestamps').fetchall() == [(expected,) for _, expected in values]
    assert source_checks._timestamp('raw', 'systemy') == 'CAST(raw AS TIMESTAMP)'


def closed_rows():
    """Hand-built minimal closed graph; no JAR or production rows are used."""
    specs = schema.table_specs()
    state = {}
    for t, spec in specs.items():
        row = {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT'
               else '1.00' if c['type'].startswith('DECIMAL') else 'fixture' for c in spec['columns']}
        for c in spec['columns']:
            if c.get('generation_role') == 'date':
                row[c['name']] = '2003-01-01'
        for n in ('gmt_create', 'gmt_modified', 'effective_from_raw'):
            if n in row:
                row[n] = '2003-01-01T00:00:00'
        if 'source_valid_to_raw' in row:
            row['source_valid_to_raw'] = '2099-12-31'
        if 'batch_id' in row:
            row.update(batch_id=0, op_type='I', source_sequence=1)
        state[t] = [row]
    for fk in schema.explicit_foreign_keys():
        if fk['encoding'] == 'date':
            state[fk['target_table']][0][fk['target_columns'][0]] = date(2003, 1, 1).toordinal() + 1721425
        elif fk['encoding'] == 'clock':
            state[fk['target_table']][0][fk['target_columns'][0]] = 0
    for fk in schema.explicit_foreign_keys():
        row, target = state[fk['source_table']][0], state[fk['target_table']][0]
        for a, b in zip(fk['columns'], fk['target_columns']):
            value = target[b]
            kind = next(c['type'] for c in specs[fk['source_table']]['columns'] if c['name'] == a)
            row[a] = '2003-01-01' if fk['encoding'] == 'date' else '00:00:00' if fk['encoding'] == 'clock' else str(value) if fk['encoding'] == 'integer' and kind == 'STRING' else value
    for c in CHANNELS.values():
        state[c.line][0][c.line_prefix + '_quantity'] = 1
        state[c.returns][0][c.return_prefix + '_return_qty'] = 1
        state[c.head][0][c.date_column] = '2003-01-01'
        state[c.returns][0][c.return_prefix + '_return_date'] = '2003-01-01'
    return state


class SQLFake:
    def __init__(self, platform, tmp_path, monkeypatch, history=None, deltas=None, damage=None, *, fresh_ivm=False):
        self.kind, self.con = platform, duckdb.connect(config={'enable_external_access': False, 'threads': 1})
        self.con.execute("CREATE MACRO DATEADD(ts, amount, unit) AS CAST(ts AS TIMESTAMP) + CAST(amount AS BIGINT) * INTERVAL '1' SECOND")
        self.con.execute("CREATE MACRO TIMESTAMPADD(unit, amount, ts) AS CAST(ts AS TIMESTAMP) + CAST(amount AS BIGINT) * INTERVAL '1' SECOND")
        # The fake never mutates schema specifications; cache the authoritative copy
        # to avoid thousands of deepcopy calls while executing the actual SQL gates.
        specs = schema.table_specs()
        monkeypatch.setattr(schema, 'table_specs', lambda: specs)
        self.history = closed_rows() if history is None else deepcopy(history)
        self.deltas = {t: [] for t in schema.table_specs()} if deltas is None else deepcopy(deltas)
        self.damage, self.objects, self.writes, self.calls = damage, {}, [], []
        self.commits = {}
        raw = config(platform, example=0) if fresh_ivm else config(platform)
        if fresh_ivm:
            raw['options']['ivm_skip_failed'] = True
        after = deepcopy(self.history)
        for t, rows in self.deltas.items():
            for row in rows:
                keys = schema.table_specs()[t]['primary_key']
                if row['record_kind'] in ('U', 'D'):
                    after[t] = [r for r in after[t] if any(r[k] != row[k] for k in keys)]
                if row['record_kind'] in ('I', 'U'):
                    after[t].append({k: v for k, v in row.items() if k != 'record_kind'})
        self.after = after
        metadata = [{'tables': [{'table': t, 'count': len(s[t])} for t in schema.table_specs()]} for s in (self.history, after)]
        plan = {'config': raw, 'plan_sha256': '1' * 64, 'metadata': metadata,
                'artifact': {'jar_sha256': '1' * 64, 'schema_sha256': '2' * 64}}
        if platform == 'odps':
            sdk = SimpleNamespace(project='project', schema='schema', endpoint=raw['target']['endpoint'],
                                  get_table=self.model, exist_table=lambda name, **kw: name in self.objects)
            bench = odps.ODPSExperiment(SimpleNamespace(odps=sdk, default_hints={}), plan, tmp_path)
            bench.state = SimpleNamespace(_address=lambda: {})
        else:
            bench = dbx.SystemYExperiment(SimpleNamespace(upload=lambda uri, stream: None), plan, tmp_path, 'unused.jar')
            monkeypatch.setattr(dbx, 'generate', self.generate)
        bench.check_owner = lambda: bench.stop.check()
        bench._run, bench.read, bench.version = self.run, self.read, self.version
        self.bench = bench

    def model(self, name, **kw):
        obj = self.objects[name]
        fields = obj['fields']
        return SimpleNamespace(reload=lambda: None, reload_extend_info=lambda: None,
            comment=self.bench.marker, is_virtual_view=obj['view'], is_materialized_view=False,
            creation_time=datetime(2026, 1, 1), last_data_modified_time=datetime(2026, 1, 1),
            view_text=obj['query'], primary_key=obj['keys'], is_transactional=obj['source'],
            table_schema=SimpleNamespace(partitions=[], columns=[SimpleNamespace(name=c['name'], type=c['type'], nullable=c['nullable']) for c in fields]))

    def version(self, target):
        obj = self.objects[target]
        return target, obj['version']

    def stream_rows(self, table, action, batch):
        rows = deepcopy(self.history[table] if action == 'history' or action == 'snapshot' and batch == 0 else self.after[table] if action == 'snapshot' else self.deltas[table])
        if self.damage and table == self.damage[0] and action == self.damage[1]:
            self.damage[2](rows)
        return rows

    def generate(self, data, jar, table, action, batch, directory, stop):
        path = directory / (action + '_' + str(batch) + '_' + table + '.dat')
        rows = self.stream_rows(table, action, batch)
        packet = codec.request(data, action, batch, table=table, framing='none')
        content = b''.join(codec.encode_row(table, {k: v for k, v in r.items() if k != 'record_kind'},
                          action=action, kind=r.get('record_kind'), framing='none').encode('utf-8') for r in rows)
        path.write_bytes(content)
        atomic_write(path.with_suffix('.receipt.json'), {'completion': codec.completion(packet, len(rows)),
                     'artifact': self.bench.plan['artifact'], 'request_sha256': digest(packet),
                     'sha256': sha256(content).hexdigest(), 'count': len(rows)})
        self.pending = (table, action, rows)
        return path, len(rows)

    @staticmethod
    def sql(statement):
        statement = statement.replace('`', '"').replace('<=>', 'IS NOT DISTINCT FROM')
        statement = re.sub(r' VERSION AS OF \d+', '', statement)
        statement = statement.replace('TIMESTAMPADD(SECOND,', "TIMESTAMPADD('SECOND',")
        if 'UPDATE SET' in statement:
            head, assignments = statement.split('UPDATE SET', 1)
            statement = head + 'UPDATE SET' + re.sub(r't\.("[^"]+"|\w+)=', r'\1=', assignments)
        statement = re.sub(r"DATEDIFF\((CAST\([^)]* AS DATE\)), DATE '1970-01-01'(?:, 'dd')?\)",
                           r"DATE_DIFF('day', DATE '1970-01-01', \1)", statement)
        return statement

    def create(self, target, fields, rows=(), source=False, keys=()):
        self.con.execute('CREATE TABLE "' + target + '" (' + ','.join('"' + c['name'] + '" ' + c['type'] for c in fields) + ')')
        insert_rows(self.con, target, rows)
        self.objects[target] = {'fields': fields, 'source': source, 'keys': keys, 'version': 0, 'view': False, 'query': ''}

    def run(self, key, statement, *, generation_shards=1):
        assert generation_shards == 1
        self.calls.append((key, statement))
        if key == 'generate':
            target = re.search(r'INSERT OVERWRITE TABLE `([^`]+)`', statement)[1]
            packet = json.loads(re.search(r"SELECT '([^']+)' AS payload", statement)[1])
            table, action, batch = packet['table'], packet['action'], packet['batch_id']
            rows = self.stream_rows(table, action, batch)
            records = [{**r, 'record_kind': r.get('record_kind', 'R'), 'shard_id': 0, 'record_count': None} for r in rows]
            records.append({**dict.fromkeys(c['name'] for c in schema.table_specs()[table]['columns']),
                            'record_kind': 'C', 'shard_id': 0, 'record_count': len(rows)})
            insert_rows(self.con, target, records)
            self.objects[target]['version'] += 1
        elif key == 'stage' and self.kind == 'systemy':
            target = re.search(r'CREATE TABLE (\w+)', statement)[1]
            table, action, rows = self.pending
            fields = ([{'name': 'record_kind', 'type': 'STRING', 'nullable': False}] if action == 'delta' else []) + schema.table_specs()[table]['columns']
            self.create(target, fields, rows)
        elif key in ('source_ddl', 'stage_ddl'):
            target = re.search(r'CREATE TABLE [`]?([A-Za-z0-9_]+)', statement)[1]
            table = next(t for t, name in sorted(self.bench.sources.items(), key=lambda pair: -len(pair[1])) if target == name or target.startswith(name + '_'))
            fields = schema.table_specs()[table]['columns']
            if key == 'stage_ddl':
                action = 'history' if '_history_' in target else 'snapshot' if '_snapshot_' in target else 'delta'
                fields = odps.columns(codec.request(DataConfig.from_dict(self.bench.plan['config']['data']), action, 0 if action == 'history' else 1, table=table, framing='records'))
            self.create(target, fields, source=key == 'source_ddl', keys=schema.table_specs()[table]['primary_key'] if key == 'source_ddl' else [])
        elif key in ('prospective', 'oracle'):
            target = re.search(r'CREATE VIEW [`]?(\w+)', statement)[1]
            query = statement.split(' AS ', 1)[1]
            self.con.execute('CREATE VIEW "' + target + '" AS ' + self.sql(query))
            self.objects[target] = {'fields': [], 'source': False, 'keys': [], 'version': 0, 'view': True, 'query': query}
        else:
            if key in ('load', 'apply'):
                self.writes.append(statement)
                target = re.search(r'(?:INSERT INTO(?: TABLE)?|MERGE INTO) [`]?(\w+)', statement)[1]
                obj = self.objects[target]
                before = obj['version']
                obj['version'] += 1
                if self.kind == 'systemy' and self.bench._fresh_ivm_validation:
                    stage = self.bench.prepared[next(t for t, name in self.bench.sources.items() if name == target)]['stage']
                    if key == 'load':
                        count, = self.con.execute(f'SELECT COUNT(*) FROM {stage}').fetchone()
                        op, parameters, metrics = 'WRITE', {'mode': 'Append'}, {'numOutputRows': count}
                    else:
                        kinds = dict(self.con.execute(f'SELECT record_kind,COUNT(*) FROM {stage} GROUP BY record_kind').fetchall())
                        op, parameters, metrics = 'MERGE', {}, {'numSourceRows': sum(kinds.values()), **{
                            'numTargetRows' + name: kinds.get(kind, 0)
                            for kind, name in zip('IUD', ('Inserted', 'Updated', 'Deleted'))}}
                    self.commits[target] = dict(version=obj['version'], readVersion=before, operation=op,
                                                operationParameters=parameters, operationMetrics=metrics)
            statement = statement.replace('INSERT INTO TABLE', 'INSERT INTO')
            try:
                self.con.execute(self.sql(statement))
            except duckdb.ParserException as error:
                if (key != 'apply' or self.kind != 'systemy' or not self.bench._fresh_ivm_validation
                        or 'at or near "MERGE"' not in str(error)):
                    raise
                # Older DuckDB versions lack MERGE; emulate the emitted clauses in this
                # offline fake so the real preimage and postimage SELECTs still run.
                spec = schema.table_specs()[next(t for t, name in self.bench.sources.items() if name == target)]
                fields = ','.join(c['name'] for c in spec['columns'])
                join = ' AND '.join(f't.{k}=s.{k}' for k in spec['primary_key'])
                assert statement.startswith(f'MERGE INTO {target} t USING {stage} VERSION AS OF 0 s ON {join} ')
                updates = ','.join(f"{c['name']}=s.{c['name']}" for c in spec['columns'] if c['name'] not in spec['primary_key'])
                if "WHEN MATCHED AND s.record_kind='D' THEN DELETE" in statement:
                    self.con.execute(f"DELETE FROM {target} t USING {stage} s WHERE {join} AND s.record_kind='D'")
                if "WHEN MATCHED AND s.record_kind='U' THEN UPDATE" in statement:
                    self.con.execute(f"UPDATE {target} t SET {updates} FROM {stage} s WHERE {join} AND s.record_kind='U'")
                assert "WHEN NOT MATCHED AND s.record_kind='I' THEN INSERT" in statement
                self.con.execute(f"INSERT INTO {target} SELECT {fields} FROM {stage} s WHERE s.record_kind='I' "
                                 f"AND NOT EXISTS (SELECT 1 FROM {target} t WHERE {join})")
        return None

    def read(self, key, statement, limit=None):
        self.calls.append((key, statement))
        if statement.startswith('SHOW TABLES LIKE'):
            target = statement.split("'")[1]
            return [], [[target]] if target in self.objects else []
        if statement.startswith('DESCRIBE TABLE EXTENDED'):
            target = statement.rsplit(' ', 1)[1]
            obj = self.objects[target]
            return [], [['Comment', 'paper-source-v1:' + self.bench.plan['plan_sha256']], ['Provider', 'delta'],
                        ['Type', 'VIEW' if obj['view'] else 'MANAGED'], ['Created Time', '2026-01-01'], ['View Text', obj['query']]]
        if key == 'source_schema':
            target = statement.split()[3].strip('`')
            return [(c['name'], c['type']) for c in self.objects[target]['fields']], []
        if key == 'source_commit':
            row = self.commits[statement.split()[2]]
            return [(name, '') for name in row], [list(row.values())]
        if key == 'stage_maintenance':
            target = statement.split()[2].strip('`')
            obj = self.objects[target]
            return [('version', 'BIGINT'), ('operation', 'STRING')], [
                [v, obj.get('operations', {}).get(v, 'WRITE')]
                for v in range(obj['version'], obj['version'] - limit, -1)]
        cur = self.con.execute(self.sql(statement))
        return [(d[0], 'STRING' if str(d[1]) == 'VARCHAR' else str(d[1])) for d in cur.description], [list(r) for r in cur.fetchall()]

    def prepare(self, batch):
        for table in schema.table_specs():
            self.bench.prepare_source(table, batch)

    def apply(self, batch):
        for table in schema.table_specs():
            self.bench.apply_source(table, batch)


@pytest.mark.parametrize('count', [0, 1])
def test_odps_merge_only_for_nonempty_admitted_delta(tmp_path, count):
    bench = odps.ODPSExperiment.__new__(odps.ODPSExperiment)
    bench.directory, bench.plan = tmp_path.resolve(), {'plan_sha256': 'test-plan'}
    bench.admitted, bench.applied = True, set()
    bench.sources, bench.versions = {'reason': 'src'}, {'reason': ('source-version', 'data-version')}
    bench.prepared = {'reason': {'stage': 'stg', 'count': count, 'version': ('stage-version', 'data-version')}}
    checks, writes = [], []
    bench._assert_source_admission = checks.append
    bench._run = lambda key, statement: writes.append((key, statement))
    bench.version = lambda _: ('source-version', 'updated-version')
    bench.apply_source('reason', 1)
    assert checks == [1] and bench.applied == {'reason'}
    receipt = bench.directory / 'reason.delta-1.no-op.json'
    if count:
        assert len(writes) == 1 and writes[0][1].startswith('MERGE INTO') and not receipt.exists()
        assert bench.versions['reason'][1] == 'updated-version'
    else:
        assert writes == [] and json.loads(receipt.read_text())['count'] == 0
        assert bench.versions['reason'][1] == 'data-version'


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_legal_history_delta_and_zero_static_stages(platform, tmp_path, monkeypatch):
    history = closed_rows()
    deltas = {t: [] for t in history}
    row = {**history['s_warehouse'][0], 'batch_id': 1, 'op_type': 'U', 'source_sequence': 2, 'record_kind': 'U'}
    extra = {**history['s_warehouse'][0], 'wrhs_warehouse_id': 'unused'}
    history['s_warehouse'].append(extra)
    deltas['s_warehouse'] = [row, {**extra, 'record_kind': 'D'},
                             {**row, 'record_kind': 'I', 'op_type': 'I', 'wrhs_warehouse_id': 'new'}]
    deltas['s_item'] = [{**history['s_item'][0], 'batch_id': 1, 'op_type': 'U', 'record_kind': 'I',
                         'source_sequence': 2, 'source_version': 2, 'effective_from_raw': '2004-01-01T00:00:00'}]
    fake = SQLFake(platform, tmp_path, monkeypatch, history, deltas)
    for batch in (0, 1):
        fake.prepare(batch)
        assert len(fake.writes) == 36 * batch
        fake.bench.preflight_sources(batch)
        assert len(fake.writes) == 36 * batch
        fake.apply(batch)
        fake.bench.verify_sources(batch)
    assert len(fake.writes) == 38
    skipped = list(tmp_path.glob('*.delta-1.no-op.json'))
    assert len(skipped) == 34 and all(json.loads(p.read_text())['count'] == 0 for p in skipped)
    assert (tmp_path / 'source-preflight-1.json').exists()
    assert any(k.startswith('post_source_fk/') for k, _ in fake.calls)
    with pytest.raises(JournalError):
        fake.bench.apply_source('s_warehouse', 1)


@pytest.mark.parametrize('fault', [None, 'beforeimage', 'insert_conflict', 'update_missing', 'business_rule', 'metadata',
                                   'append_count', 'merge_count', 'commit_version', 'update_postimage',
                                   'delete_still_present', 'duplicate_insert'])
def test_fresh_systemy_ivm_admits_dat_and_verifies_only_commits_and_cdc_keys(tmp_path, monkeypatch, fault):
    history = closed_rows()
    table = 's_warehouse'
    key = 'wrhs_warehouse_id'
    original = history[table][0]
    extra = {**original, key: 'to_delete'}
    history[table].append(extra)
    update = {**original, 'batch_id': 1, 'op_type': 'U', 'source_sequence': 2, 'record_kind': 'U'}
    delete = {**extra, 'record_kind': 'D'}
    insert = {**update, key: 'inserted', 'op_type': 'I', 'record_kind': 'I'}
    if fault == 'beforeimage':
        delete['source_sequence'] = 9
    if fault == 'insert_conflict':
        insert[key] = original[key]
        history[table].append({**original, key: 'to_update'})
        update[key] = 'to_update'
    if fault == 'update_missing':
        update[key] = 'absent'
    deltas = {t: [] for t in history}
    deltas[table] = [insert, update, delete]
    if fault == 'business_rule':
        deltas['s_web_returns'] = [{**history['s_web_returns'][0], 'wret_return_qty': 2,
                                    'batch_id': 1, 'op_type': 'U', 'record_kind': 'U'}]
    fake = SQLFake('systemy', tmp_path, monkeypatch, history, deltas, fresh_ivm=True)
    bench = fake.bench
    target = bench.sources[table]
    fake.prepare(0); bench.preflight_sources(0); fake.apply(0)
    if fault == 'append_count':
        fake.commits[target]['operationMetrics']['numOutputRows'] += 1
        with pytest.raises(ValueError, match='row metrics differ'):
            bench.verify_sources(0)
        assert not (tmp_path / 'source-verification-0.json').exists()
        return
    bench.verify_sources(0)
    baseline = json.loads((tmp_path / 'source-verification-0.json').read_text())
    assert baseline['scope'] == 'PINNED_DAT_APPEND_COMMITS' and not baseline['full_bag_compared']
    fake.prepare(1)
    if fault == 'metadata':
        next(r for r in bench.plan['metadata'][1]['tables'] if r['table'] == table)['count'] += 1
    before_faults = {'beforeimage': 'beforeimage', 'insert_conflict': 'Target conflict', 'update_missing': 'Target conflict',
                     'business_rule': 'Independent source preflight failed', 'metadata': 'count differs from metadata'}
    if fault in before_faults:
        with pytest.raises(ValueError, match=before_faults[fault]):
            bench.preflight_sources(1)
        assert len(fake.writes) == 36 and not (tmp_path / 'source-preflight-1.json').exists()
        return
    bench.preflight_sources(1); fake.apply(1)
    untouched = 'customer_demographics'
    untouched_target = bench.sources[untouched]
    assert fake.objects[untouched_target]['version'] == 1
    assert bench.versions[untouched] == (untouched_target, 1)
    receipt = json.loads((tmp_path / f'{untouched}.delta-1.no-op.json').read_text())
    assert receipt['status'] == 'NO_DELTA' and receipt['source_version'] == [untouched_target, 1]
    if fault == 'merge_count':
        fake.commits[target]['operationMetrics']['numTargetRowsDeleted'] = '0'
    if fault == 'commit_version':
        fake.commits[target]['readVersion'] = 0
    if fault == 'update_postimage':
        fake.con.execute(f"UPDATE {target} SET source_sequence=9 WHERE {key}=?", [original[key]])
    if fault == 'delete_still_present':
        insert_rows(fake.con, target, [extra])
    if fault == 'duplicate_insert':
        fake.con.execute(f"INSERT INTO {target} SELECT * FROM {target} WHERE {key}='inserted'")
    if fault:
        with pytest.raises(ValueError, match='row metrics differ|CDC keys/postimages differ'):
            bench.verify_sources(1)
        assert not (tmp_path / 'source-verification-1.json').exists()
        return
    bench.verify_sources(1)
    proof = json.loads((tmp_path / 'source-verification-1.json').read_text())
    assert proof['scope'] == 'PINNED_DELTA_COMMITS_AND_CDC_KEYS' and not proof['snapshot_generated']
    preflight = json.loads((tmp_path / 'source-preflight-1.json').read_text())
    assert preflight['cdc_counts_iud'][table] == [1, 1, 1] and set(preflight['views']) == {table}
    assert len(fake.writes) == 37
    assert len(list(tmp_path.glob('*.delta-1.no-op.json'))) == 35
    keys = [k for k, _ in fake.calls]
    assert keys.count('post_cdc_keys') == keys.count('prewrite_beforeimages') == 1
    assert keys.count('validate_stage') == keys.count('keys') == 72
    assert not any(k == 'snapshot_compare' or k.startswith('post_source_')
                   or k.rsplit('/', 1)[-1] in {'pk', 'required', 'receipt_count'} for k in keys)
    assert any(k.startswith('prewrite_fk/') for k in keys)
    assert all(sql.count('VERSION AS OF') == 2 for k, sql in fake.calls if k in {'post_cdc_keys', 'prewrite_beforeimages'})


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
@pytest.mark.parametrize('damage', ['pk', 'fk', 'time', 'return_qty', 'return_before', 'inherit', 'paired', 'empty_order', 'scd'])
def test_bad_later_stage_cannot_write_any_earlier_source(platform, damage, tmp_path, monkeypatch):
    history = closed_rows()
    if damage == 'pk':
        table, mutate = 's_warehouse', lambda rows: rows.append(deepcopy(rows[0]))
    elif damage == 'fk':
        table, mutate = 's_inventory', lambda rows: rows[0].update(invn_warehouse_id='missing')
    elif damage == 'time':
        table, mutate = 's_inventory', lambda rows: rows[0].update(invn_date=None)
    elif damage == 'return_qty':
        table, mutate = 's_web_returns', lambda rows: rows[0].update(wret_return_qty=2)
    elif damage == 'return_before':
        table, mutate = 's_web_returns', lambda rows: rows[0].update(wret_return_date='2002-12-31')
    elif damage == 'inherit':
        table, mutate = 's_web_returns', lambda rows: rows[0].update(wret_item_id=None, source_item_version=None)
    elif damage == 'paired':
        table, mutate = 's_inventory', lambda rows: rows[0].update(source_item_version=None)
    elif damage == 'empty_order':
        table, mutate = 's_web_order_lineitem', lambda rows: rows.clear()
    else:
        table, mutate = 's_web_page', lambda rows: rows[0].update(source_version=2)
    fake = SQLFake(platform, tmp_path, monkeypatch, history, damage=(table, 'history', mutate))
    with pytest.raises((ValueError, RuntimeError, JournalError)):
        fake.prepare(0)
        fake.bench.preflight_sources(0)
    assert fake.writes == []
    with pytest.raises(JournalError):
        fake.bench.apply_source('s_item', 0)


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_malformed_delete_beforeimage_blocks_entire_delta(platform, tmp_path, monkeypatch):
    history = closed_rows()
    deltas = {t: [] for t in history}
    deltas['s_warehouse'] = [{**history['s_warehouse'][0], 'record_kind': 'D', 'wrhs_warehouse_desc': 'wrong-before'}]
    fake = SQLFake(platform, tmp_path, monkeypatch, history, deltas)
    fake.prepare(0); fake.bench.preflight_sources(0); fake.apply(0)
    fake.writes.clear()
    fake.prepare(1)
    with pytest.raises(ValueError, match='beforeimage'):
        fake.bench.preflight_sources(1)
    assert fake.writes == []


def test_systemy_prepare_rechecks_only_the_new_pair(tmp_path, monkeypatch):
    fake = SQLFake('systemy', tmp_path, monkeypatch)
    bench = fake.bench
    bench.prepare_source('s_warehouse', 0)
    checks = []
    original = bench._assert_source_table

    def track(target, *args, **kwargs):
        checks.append(target)
        return original(target, *args, **kwargs)

    monkeypatch.setattr(bench, '_assert_source_table', track)
    bench.prepare_source('s_store', 0)
    assert bench.sources['s_warehouse'] not in checks
    assert bench.prepared['s_warehouse']['stage'] not in checks
    assert bench.sources['s_store'] in checks
    assert bench.prepared['s_store']['stage'] in checks


def test_systemy_apply_uses_admitted_snapshot_after_stage_optimize(tmp_path, monkeypatch):
    fake = SQLFake('systemy', tmp_path, monkeypatch)
    bench = fake.bench
    table = 's_warehouse'
    bench.prepare_source(table, 0)
    stage = bench.prepared[table]['stage']
    fake.objects[stage].update(version=2, operations={1: 'OPTIMIZE', 2: 'OPTIMIZE'})
    bench.admitted = True
    bench.apply_source(table, 0)
    assert f'FROM {stage} VERSION AS OF 0' in fake.writes[0]
    assert bench.versions[table][1] == 1


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
@pytest.mark.parametrize('boundary', ['after_prepare', 'during_preflight', 'before_apply', 'between_apply'])
@pytest.mark.parametrize('relation', ['stage', 'source'])
def test_stage_and_source_version_drift_stop_new_writes(platform, boundary, relation, tmp_path, monkeypatch):
    fake = SQLFake(platform, tmp_path, monkeypatch)
    fake.prepare(0)
    target = fake.bench.prepared['s_warehouse']['stage'] if relation == 'stage' else fake.bench.sources['s_warehouse']
    if boundary == 'during_preflight':
        original = fake.bench.read
        def read(key, statement, limit=None):
            result = original(key, statement, limit)
            if key.startswith('prewrite_'):
                fake.objects[target]['version'] += 1
            return result
        fake.bench.read = read
    elif boundary != 'after_prepare':
        fake.bench.preflight_sources(0)
        if boundary == 'between_apply':
            fake.bench.apply_source('s_item', 0)
        fake.objects[target]['version'] += 1
    else:
        fake.objects[target]['version'] += 1
    previous = len(fake.writes)
    with pytest.raises(JournalError, match='drift'):
        if boundary in ('after_prepare', 'during_preflight'):
            fake.bench.preflight_sources(0)
        else:
            fake.bench.apply_source('s_store', 0)
    assert len(fake.writes) == previous


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_all_empty_sources_and_zero_batches_are_legal(platform, tmp_path, monkeypatch):
    fake = SQLFake(platform, tmp_path, monkeypatch, history={t: [] for t in schema.table_specs()})
    fake.prepare(0); fake.bench.preflight_sources(0); fake.apply(0); fake.bench.verify_sources(0)
    assert len(fake.writes) == 36


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
@pytest.mark.parametrize('damage', ['pk', 'fk', 'time', 'return_qty', 'inherit', 'illegal_op'])
def test_delta_afterstate_gates_precede_every_source_merge(platform, damage, tmp_path, monkeypatch):
    history = closed_rows()
    table = 's_inventory' if damage in ('fk', 'time') else 's_web_returns'
    row = {**history[table][0], 'record_kind': 'U', 'op_type': 'U', 'batch_id': 1, 'source_sequence': 2}
    if damage == 'fk':
        row['invn_warehouse_id'] = 'missing'
    elif damage == 'time':
        row['invn_date'] = None
    elif damage == 'return_qty':
        row['wret_return_qty'] = 2
    elif damage == 'inherit':
        row.update(wret_item_id=None, source_item_version=None)
    elif damage == 'illegal_op':
        row['record_kind'] = 'D'
        table = 's_inventory'  # Inventory physical DELETE is forbidden.
        row = {**history[table][0], 'record_kind': 'D'}
    deltas = {t: [] for t in history}
    deltas[table] = [row, deepcopy(row)] if damage == 'pk' else [row]
    fake = SQLFake(platform, tmp_path, monkeypatch, history, deltas)
    fake.prepare(0); fake.bench.preflight_sources(0); fake.apply(0)
    fake.writes.clear()
    with pytest.raises((ValueError, RuntimeError, JournalError)):
        fake.prepare(1)
        fake.bench.preflight_sources(1)
    assert fake.writes == []


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_post_source_relation_check_is_not_replaced_by_snapshot_equality(platform, tmp_path, monkeypatch):
    fake = SQLFake(platform, tmp_path, monkeypatch)
    fake.prepare(0); fake.bench.preflight_sources(0); fake.apply(0)
    # Deliberately make the snapshot oracle share the same bug. Exact bags now agree,
    # but the independently implemented quantity relation still has to reject it.
    target = fake.bench.sources['s_web_returns']
    fake.con.execute('UPDATE "' + target + '" SET wret_return_qty=2')
    fake.history['s_web_returns'][0]['wret_return_qty'] = 2
    with pytest.raises(ValueError, match='post-source.*return_quantity'):
        fake.bench.verify_sources(0)


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_prospective_definition_drift_blocks_first_source_write(platform, tmp_path, monkeypatch):
    fake = SQLFake(platform, tmp_path, monkeypatch, history={t: [] for t in schema.table_specs()})
    fake.prepare(0); fake.bench.preflight_sources(0)
    target = fake.bench.prospective['s_warehouse']['name']
    fake.objects[target]['query'] = 'SELECT 1'
    with pytest.raises(JournalError, match='view.*changed'):
        fake.bench.apply_source('s_item', 0)
    assert fake.writes == []


@pytest.mark.parametrize('platform', ['odps', 'systemy'])
def test_missing_late_completion_blocks_all_business_writes(platform, tmp_path, monkeypatch):
    fake = SQLFake(platform, tmp_path, monkeypatch, history={t: [] for t in schema.table_specs()})
    late = list(schema.table_specs())[-1]
    if platform == 'odps':
        original = fake.bench._run
        def run(key, statement):
            result = original(key, statement)
            if key == 'generate' and late + '_history_0' in statement:
                target = fake.bench.prefix + late + '_history_0'
                fake.con.execute('DELETE FROM "' + target + '" WHERE record_kind=\'C\'')
            return result
        fake.bench._run = run
    else:
        original = dbx.generate
        def generate(*args):
            path, count = original(*args)
            if args[2] == late:
                receipt = json.loads(path.with_suffix('.receipt.json').read_text())
                receipt['completion']['count'] = 1  # Unknown field/binding is not accepted.
                atomic_write(path.with_suffix('.receipt.json'), receipt)
            return path, count
        monkeypatch.setattr(dbx, 'generate', generate)
    with pytest.raises((ValueError, JournalError)):
        fake.prepare(0)
    assert fake.writes == []


def test_metadata_uses_public_list_and_strict_counts():
    metadata = {'tables': [{'table': t, 'count': 0} for t in schema.table_specs()]}
    assert len(source_checks.expected_counts(metadata)) == 36
    metadata['tables'][-1]['count'] = True
    with pytest.raises(ValueError):
        source_checks.expected_counts(metadata)


from pathlib import Path
from unittest.mock import Mock
from ivmark.data import java
from ivmark.data.model import clone

_GAP_JAR = Path(__file__).resolve().parents[3] / 'generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar'
_GAP_SCD = tuple(t for t, s in schema.table_specs().items() if s.get('scd'))
_GAP_PAIRS = tuple((i, f) for i, f in enumerate(schema.explicit_foreign_keys())
                   if 'source_version' in f['target_columns'])
_GAP_INHERIT = tuple((t, col, role) for t, fields in schema.temporal_reference_roles().items()
                     for col, role in fields.items() if role in ('SALE_LINE', 'SALE_HEAD'))


def _gap_assert_no_source_write(fake, batch):
    assert fake.writes == []
    assert not any(k in ('load', 'apply') for k, _ in fake.calls)
    with pytest.raises(JournalError):
        fake.bench.apply_source('s_item', batch)
    assert fake.writes == []


@pytest.mark.parametrize('boundary', ['prepare', 'preflight', 'apply'])
@pytest.mark.parametrize('damage', ['owner', 'column_type', 'column_nullable', 'column_order',
                                    'pk', 'partition', 'transactional', 'view', 'materialized_view'])
def test_gap_business_metadata_damage_reloads_and_blocks_source_writes(boundary, damage, tmp_path, monkeypatch):
    fake = SQLFake('odps', tmp_path, monkeypatch)
    table = 's_warehouse'
    target = fake.bench.sources[table]
    assert fake.bench.assert_table.__func__ is odps.ODPSExperiment.assert_table
    if boundary != 'prepare':
        fake.prepare(0)
    if boundary == 'apply':
        fake.bench.preflight_sources(0)
    fake.calls.clear()
    models = []
    original = fake.bench.client.odps.get_table

    def damaged_model(name, **address):
        model = original(name, **address)
        if name == target:
            model.reload, model.reload_extend_info = Mock(), Mock()
            if damage == 'owner':
                model.comment = 'foreign-owner'
            elif damage == 'column_type':
                model.table_schema.columns[0].type = 'BIGINT'
            elif damage == 'column_nullable':
                model.table_schema.columns[0].nullable = not model.table_schema.columns[0].nullable
            elif damage == 'column_order':
                model.table_schema.columns.reverse()
            elif damage == 'pk':
                model.primary_key = []
            elif damage == 'partition':
                model.table_schema.partitions = ['p']
            elif damage == 'transactional':
                model.is_transactional = False
            elif damage == 'view':
                model.is_virtual_view = True
            else:
                model.is_materialized_view = True
            models.append(model)
        return model

    monkeypatch.setattr(fake.bench.client.odps, 'get_table', damaged_model)
    with pytest.raises(ValueError, match='ownership|schema|PK|transactional'):
        if boundary == 'prepare':
            fake.prepare(0)
        elif boundary == 'preflight':
            fake.bench.preflight_sources(0)
        else:
            fake.bench.apply_source('s_item', 0)
    assert models
    for model in models:
        model.reload.assert_called_once_with()
        model.reload_extend_info.assert_called_once_with()
    _gap_assert_no_source_write(fake, 0)
    assert all(fake.con.execute('SELECT COUNT(*) FROM "' + name + '"').fetchone() == (0,)
               for name in fake.bench.sources.values() if name in fake.objects)
    fake.con.close()


def test_gap_business_metadata_accepts_normalized_pk_without_skipping_reload(tmp_path, monkeypatch):
    fake = SQLFake('odps', tmp_path, monkeypatch)
    fake.prepare(0)
    table = 's_item'
    model = fake.model(fake.bench.sources[table])
    model.primary_key = ' , '.join(schema.table_specs()[table]['primary_key'])
    model.reload, model.reload_extend_info = Mock(), Mock()
    model.table_schema.columns[0].type = ' string '
    monkeypatch.setattr(fake.bench.client.odps, 'get_table', lambda *a, **kw: model)
    fake.bench.assert_table(fake.bench.sources[table], schema.table_specs()[table]['columns'], True, table)
    model.reload.assert_called_once_with()
    model.reload_extend_info.assert_called_once_with()
    assert fake.writes == []
    fake.con.close()


def _gap_bulk_insert(con, table, rows):
    """Batch complete typed rows to bound native clock fixture overhead."""
    if not rows:
        return
    names = list(rows[0])
    for start in range(0, len(rows), 4096):
        pack = rows[start:start + 4096]
        con.execute('INSERT INTO "' + table + '" (' + ','.join('"' + n + '"' for n in names)
                    + ') SELECT ' + ','.join('UNNEST(?)' for _ in names),
                    [[row[n] for row in pack] for n in names])


@pytest.fixture(scope='module')
def gap_native_history(tmp_path_factory):
    cfg = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1, 'seed': 2, 'example': 2})
    assert _GAP_JAR.is_file()
    jar_sha256 = sha256(_GAP_JAR.read_bytes()).hexdigest()
    specs_before = digest(schema.table_specs())
    # This is the real local Java implementation, not SQLFake.closed_rows or a
    # canned reader. Example bounds business roots, not the mandatory clock domain.
    state = clone(java.local_history(cfg, _GAP_JAR))
    metadata = java.metadata(cfg, _GAP_JAR)
    artifact = java.artifact_fingerprint(cfg, _GAP_JAR)
    assert type(metadata['tables']) is list
    assert len(state) == 36 and set(state) == set(schema.table_specs())
    assert source_checks.expected_counts(metadata) == {t: len(rows) for t, rows in state.items()}
    assert all(state[c.returns] for c in CHANNELS.values()), 'Chosen native seed must exercise every return channel'
    assert artifact['jar_sha256'] == jar_sha256
    evidence = tmp_path_factory.mktemp('native-history')
    atomic_write(evidence / 'artifact-and-metadata.json', {'config': cfg.to_dict(), 'artifact': artifact,
                 'metadata': metadata, 'counts': {t: len(rows) for t, rows in state.items()},
                 'scope': 'BOUNDED_LOCAL_JAR_AND_DUCKDB_ONLY', 'cloud_verified': False,
                 'full_sf_verified': False, 'performance_verified': False})
    yield cfg, state, metadata, artifact
    assert sha256(_GAP_JAR.read_bytes()).hexdigest() == jar_sha256
    assert digest(schema.table_specs()) == specs_before


@pytest.fixture(scope='module')
def gap_prepared_native(gap_native_history, tmp_path_factory):
    cfg, state, metadata, artifact = gap_native_history
    directory = tmp_path_factory.mktemp('native-prepared')
    # The existing SQLFake caches the same authoritative schema. Its temporary
    # monkeypatch is undone immediately; new tests never edit/replace schema data.
    with pytest.MonkeyPatch.context() as patches:
        patches.setattr(__import__(__name__, fromlist=['insert_rows']), 'insert_rows', _gap_bulk_insert)
        fake = SQLFake('odps', directory, patches, history=state)
        fake.bench.plan['config']['data'] = cfg.to_dict()
        fake.bench.plan['metadata'] = [deepcopy(metadata), deepcopy(metadata)]
        fake.bench.plan['artifact'] = deepcopy(artifact)
        fake.prepare(0)
    assert fake.writes == [] and len(fake.bench.prepared) == 36
    for table, item in fake.bench.prepared.items():
        assert item['count'] == len(state[table])
        fields = ','.join('`' + c['name'] + '`' for c in schema.table_specs()[table]['columns'])
        fake.con.execute(SQLFake.sql('CREATE VIEW `gap_native_' + table + '` AS SELECT ' + fields
                                    + ' FROM `' + item['stage'] + "` WHERE record_kind='R'"))
    yield fake
    fake.con.close()


@pytest.fixture
def gap_native(gap_prepared_native, tmp_path, monkeypatch):
    fake = gap_prepared_native
    bench = fake.bench
    saved = {n: deepcopy(getattr(bench, n)) for n in
             ('prepared', 'prospective', 'applied', 'admitted', 'versions', 'source_batch')}
    objects = deepcopy(fake.objects)
    metadata = deepcopy(bench.plan['metadata'])
    history = {t: list(rows) for t, rows in fake.history.items()}
    deltas = deepcopy(fake.deltas)
    fake.calls, fake.writes = [], []
    bench.directory = tmp_path
    bench.stop = common.Stop(bench.plan['config']['limits'])
    bench.read = fake.read
    monkeypatch.setattr(__import__(__name__, fromlist=['insert_rows']), 'insert_rows', _gap_bulk_insert)
    fake.con.execute('BEGIN TRANSACTION')
    try:
        yield fake
    finally:
        fake.con.execute('ROLLBACK')
        fake.objects, fake.history, fake.deltas = objects, history, deltas
        bench.plan['metadata'] = metadata
        bench.read = fake.read
        for n, value in saved.items():
            setattr(bench, n, value)


def _gap_queries(fake, dialect='odps', batch=0):
    return source_checks.admission_queries({t: 'gap_native_' + t for t in schema.table_specs()},
                                           fake.bench.plan['metadata'][0], batch, dialect=dialect)


def _gap_values(fake, selector, *, dialect='odps', batch=0):
    selected = [q for q in _gap_queries(fake, dialect, batch) if selector in q['name']]
    assert selected, selector
    result = {}
    for q in selected:
        _, rows = fake.read('gap_scalar/' + q['name'], q['sql'], 1)
        assert len(rows) == 1 and len(rows[0]) == 1 and type(rows[0][0]) is int
        result[q['name']] = rows[0][0]
    return result


def _gap_stage_update(fake, table, assignments, params=(), where="record_kind='R'"):
    target = fake.bench.prepared[table]['stage']
    fake.con.execute('UPDATE "' + target + '" SET ' + assignments + ' WHERE ' + where, params)


def _gap_add_version(fake, table, *, row_index=0, start='2004-01-01T00:00:00'):
    row = {**fake.history[table][row_index], 'source_version': 2,
           'source_sequence': fake.history[table][row_index]['source_sequence'] + 1,
           'effective_from_raw': start, 'source_valid_to_raw': None}
    _gap_bulk_insert(fake.con, fake.bench.prepared[table]['stage'],
                     [{**row, 'record_kind': 'R', 'shard_id': 0, 'record_count': None}])
    # Derived corruption tests keep an honest LIST count oracle for the extra row,
    # so a receipt mismatch cannot masquerade as an FK/history-rule rejection.
    for meta in fake.bench.plan['metadata']:
        next(item for item in meta['tables'] if item['table'] == table)['count'] += 1
    target = fake.bench.prepared[table]['stage']
    fake.con.execute('UPDATE "' + target + '" SET record_count=record_count+1 WHERE record_kind=\'C\'')
    return row


def test_gap_actual_36_table_jar_history_passes_prospective_and_post_source_admission(gap_native, gap_native_history):
    fake = gap_native
    fake.bench.preflight_sources(0)
    assert fake.writes == [] and fake.bench.admitted
    assert len(fake.bench.prospective) == 36
    checks = _gap_queries(fake)
    assert len(checks) > 300 and len({q['name'] for q in checks}) == len(checks)
    assert all(q['expected'] == 0 for q in checks)
    assert _gap_values(fake, '') == {q['name']: 0 for q in checks}
    fake.apply(0)
    fake.bench.verify_sources(0)
    assert len(fake.writes) == 36
    for dialect in ('odps', 'systemy'):
        queries = source_checks.admission_queries(fake.bench.sources, fake.bench.plan['metadata'][0], 0, dialect=dialect)
        for q in queries:
            _, rows = fake.read('gap_actual_source/' + q['name'], q['sql'], 1)
            assert rows == [[0]] and type(rows[0][0]) is int, (dialect, q['name'], rows)
    assert len([k for k, _ in fake.calls if k == 'snapshot_bag']) == 36
    atomic_write(fake.bench.directory / 'native-admission-result.json',
                 {'artifact': gap_native_history[3], 'tables': 36, 'admission_checks': len(checks),
                  'metadata_tables_type': 'list', 'business_writes': len(fake.writes),
                  'scope': 'BOUNDED_LOCAL_JAR_DUCKDB_ONLY', 'cloud_verified': False, 'full_sf_verified': False})


_GAP_ORIGINAL_MUTATIONS = (
    ('s_purchase', 'source_store_version=999', '/temporal/'),
    ('s_promotion', "prom_start_date='1899-01-01'", 's_promotion/temporal/'),
    ('s_store_returns', 'source_item_version=999', '/inherit/'),
    ('s_store_returns', 'sret_return_qty=100000', '/return_quantity'),
    ('s_purchase', None, 's_purchase/pk'),
    ('s_inventory', 'source_item_version=NULL', 'fk_pair/'),
    ('s_web_returns', "wret_return_date='1901-01-01'", '/return_before_sale'),
)


@pytest.mark.parametrize('table,assignments,expected', _GAP_ORIGINAL_MUTATIONS)
def test_gap_original_fullscale_bad_data_is_scalar_and_blocks_real_preflight(gap_native, table, assignments, expected):
    fake = gap_native
    assert not any(_gap_values(fake, expected).values())
    if assignments is None:
        target = fake.bench.prepared[table]['stage']
        fake.con.execute('INSERT INTO "' + target + '" SELECT * FROM "' + target + '" WHERE record_kind=\'R\' LIMIT 1')
    else:
        _gap_stage_update(fake, table, assignments)
    assert any(v > 0 for v in _gap_values(fake, expected).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('table,assignments,expected', [
    ('s_warehouse', 'wrhs_warehouse_id=NULL', 's_warehouse/required'),
    ('s_purchase', None, 's_purchase/pk'),
    ('s_purchase', None, 's_purchase/receipt_count'),
    ('s_zip_to_gmt', 'DELETE', 's_zip_to_gmt/receipt_count'),
    ('s_purchase_lineitem', 'DELETE', 'purc/empty_order'),
    ('s_warehouse', 'source_sequence=0', 's_warehouse/audit'),
    ('s_warehouse', 'batch_id=1', 's_warehouse/audit'),
    ('s_warehouse', "op_type='U'", 's_warehouse/audit'),
    ('s_warehouse', "gmt_modified='2002-12-31T00:00:00'", 's_warehouse/audit'),
])
def test_gap_required_pk_count_empty_order_and_audit_are_independent(gap_native, table, assignments, expected):
    fake = gap_native
    assert set(_gap_values(fake, expected).values()) == {0}
    target = fake.bench.prepared[table]['stage']
    if assignments is None:
        fake.con.execute('INSERT INTO "' + target + '" SELECT * FROM "' + target + '" WHERE record_kind=\'R\' LIMIT 1')
    elif assignments == 'DELETE':
        fake.con.execute('DELETE FROM "' + target + '" WHERE record_kind=\'R\'')
    else:
        _gap_stage_update(fake, table, assignments)
    values = _gap_values(fake, expected)
    assert all(v > 0 for v in values.values())
    if expected == 's_purchase/pk':
        assert values[expected] == 1
    if expected == 's_purchase/receipt_count':
        assert values[expected] == 1
    if expected == 'purc/empty_order':
        assert values[expected] == len(fake.history['s_purchase'])
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('index,fk', _GAP_PAIRS, ids=[str(i) for i, _ in _GAP_PAIRS])
@pytest.mark.parametrize('damage', ['null_identity', 'null_version', 'cross_product'])
def test_gap_every_real_scd_fk_pair_rejects_partial_null_and_cross_product(gap_native, index, fk, damage):
    fake = gap_native
    table, target = fk['source_table'], fk['target_table']
    identity, version = fk['columns']
    key = fk['target_columns'][0]
    original = fake.history[target][0]
    # A valid pair is established even when a native nullable sample chose NULL.
    _gap_stage_update(fake, table, '"' + identity + '"=?, "' + version + '"=?', [original[key], 1])
    selected = 'fk/' + str(index) + '/'
    assert set(_gap_values(fake, selected).values()) == {0}
    assert set(_gap_values(fake, 'fk_pair/' + str(index)).values()) == {0}
    if damage == 'cross_product':
        other = fake.history[target][1]
        assert other[key] != original[key]
        _gap_add_version(fake, target, row_index=1)
        _gap_stage_update(fake, table, '"' + version + '"=2')
        expected = selected
    else:
        _gap_stage_update(fake, table, '"' + (identity if damage == 'null_identity' else version) + '"=NULL')
        expected = 'fk_pair/' + str(index)
    assert any(v > 0 for v in _gap_values(fake, expected).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('encoding,table,column', [
    ('date', 's_purchase', 'purc_purchase_date'),
    ('clock', 's_store_returns', 'sret_return_time'),
    ('integer', 's_store_returns', 'sret_purchase_id'),
])
def test_gap_actual_encoded_fk_uses_date_clock_integer_not_raw_strings(gap_native, encoding, table, column):
    fake = gap_native
    index, fk = next((i, f) for i, f in enumerate(schema.explicit_foreign_keys())
                     if f['source_table'] == table and f['columns'][0] == column and f['encoding'] == encoding)
    value = next(r[column] for r in fake.history[table] if r[column] is not None)
    if encoding == 'date':
        normalized = (date.fromisoformat(value) - date(1970, 1, 1)).days + 2440588
    elif encoding == 'clock':
        h, m, s = map(int, value.split(':'))
        normalized = h * 3600 + m * 60 + s
    else:
        normalized = int(value)
    assert any(r[fk['target_columns'][0]] == normalized for r in fake.history[fk['target_table']])
    selected = 'fk/' + str(index) + '/'
    assert set(_gap_values(fake, selected).values()) == {0}
    target = fake.bench.prepared[fk['target_table']]['stage']
    fake.con.execute('DELETE FROM "' + target + '" WHERE record_kind=\'R\' AND "'
                     + fk['target_columns'][0] + '"=?', [normalized])
    assert any(v > 0 for v in _gap_values(fake, selected).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('table,column', [('s_inventory', 'invn_date'), ('s_promotion', 'prom_start_date'),
                                        ('s_purchase', 'purc_purchase_date'), ('s_store_returns', 'sret_return_date')])
@pytest.mark.parametrize('value', [None, 'unknown'])
def test_gap_missing_and_invalid_event_dates_have_no_audit_fallback(gap_native, table, column, value):
    fake = gap_native
    selector = table + '/temporal/'
    assert not any(_gap_values(fake, selector).values())
    _gap_stage_update(fake, table, '"' + column + '"=?', [value])
    if value is None:
        assert any(v > 0 for v in _gap_values(fake, selector).values())
    else:
        with pytest.raises(duckdb.ConversionException):
            _gap_values(fake, table + '/date_conversion')
        # DuckDB aborts a transaction on CAST errors. Re-inject the same damage
        # into a fresh transaction so concrete preflight rejects the date itself,
        # not the fake executor's already-aborted transaction.
        fake.con.execute('ROLLBACK')
        fake.con.execute('BEGIN TRANSACTION')
        _gap_stage_update(fake, table, '"' + column + '"=?', [value])
    with pytest.raises((ValueError, duckdb.ConversionException)):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('table', _GAP_SCD)
@pytest.mark.parametrize('damage', ['version_gap', 'same_day', 'reverse_start', 'sequence_equal',
                                    'sequence_decreases', 'empty_interval', 'after_tombstone'])
def test_gap_native_scd_history_checks_versions_days_sequences_and_terminal_delete(gap_native, table, damage):
    fake = gap_native
    added = _gap_add_version(fake, table)
    selector = table + '/history'
    assert set(_gap_values(fake, selector).values()) == {0}
    business_key = schema.table_specs()[table]['business_key'][0]
    old = fake.history[table][0]
    where = "record_kind='R' AND source_version=2 AND \"" + business_key + '\"=?'
    if damage == 'version_gap':
        assignments, params = 'source_version=3', [added[business_key]]
    elif damage in ('same_day', 'reverse_start'):
        start = old['effective_from_raw'][:10] + 'T12:00:00' if damage == 'same_day' else '1899-12-31T00:00:00'
        assignments, params = 'effective_from_raw=?', [start, added[business_key]]
    elif damage in ('sequence_equal', 'sequence_decreases'):
        seq = old['source_sequence'] - (damage == 'sequence_decreases')
        assignments, params = 'source_sequence=?', [seq, added[business_key]]
    elif damage == 'empty_interval':
        assignments, params = "source_valid_to_raw='2003-12-31'", [added[business_key]]
    else:
        assignments, params = "op_type='D'", [added[business_key]]
        where = "record_kind='R' AND source_version=1 AND \"" + business_key + '\"=?'
    _gap_stage_update(fake, table, assignments, params, where)
    assert any(v > 0 for v in _gap_values(fake, selector, batch=1).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('table,column,role', _GAP_INHERIT)
@pytest.mark.parametrize('damage', ['identity', 'version'])
def test_gap_native_returns_inherit_exact_sale_head_or_line_not_any_valid_dimension(gap_native, table, column, role, damage):
    fake = gap_native
    fk = next(f for f in schema.explicit_foreign_keys() if f['source_table'] == table and f['columns'][0] == column)
    selector = table + '/inherit/' + column
    assert set(_gap_values(fake, selector).values()) == {0}
    if damage == 'version' and len(fk['columns']) == 2:
        # A real, existing later version must still not replace the sale version.
        key = fk['target_columns'][0]
        current = fake.history[table][0][column]
        index = next(i for i, r in enumerate(fake.history[fk['target_table']]) if r[key] == current)
        _gap_add_version(fake, fk['target_table'], row_index=index)
        _gap_stage_update(fake, table, '"' + fk['columns'][1] + '"=2')
    else:
        key = fk['target_columns'][0]
        current = fake.history[table][0][column]
        other = next(r[key] for r in fake.history[fk['target_table']] if r[key] != current)
        _gap_stage_update(fake, table, '"' + column + '"=?', [other])
    assert any(v > 0 for v in _gap_values(fake, selector).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('group', tuple(CHANNELS))
@pytest.mark.parametrize('damage', ['zero_qty', 'negative_qty', 'oversized_qty', 'before_sale', 'duplicate_alias'])
def test_gap_all_native_return_channels_reject_quantity_time_and_duplicate_sales_line(gap_native, group, damage):
    fake, c = gap_native, CHANNELS[group]
    selector = c.head_prefix + ('/return_quantity' if damage.endswith('qty') else
                                '/return_before_sale' if damage == 'before_sale' else '/duplicate_return')
    assert set(_gap_values(fake, selector).values()) == {0}
    if damage.endswith('qty'):
        value = {'zero_qty': 0, 'negative_qty': -1, 'oversized_qty': 100000}[damage]
        _gap_stage_update(fake, c.returns, c.return_prefix + '_return_qty=?', [value])
    elif damage == 'before_sale':
        _gap_stage_update(fake, c.returns, c.return_prefix + "_return_date='1901-01-01'")
    else:
        row = deepcopy(fake.history[c.returns][0])
        if isinstance(row[c.return_id], str):
            row[c.return_id] = '000' + row[c.return_id]
        _gap_bulk_insert(fake.con, fake.bench.prepared[c.returns]['stage'],
                         [{**row, 'record_kind': 'R', 'shard_id': 0, 'record_count': None}])
    assert any(v > 0 for v in _gap_values(fake, selector).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


_GAP_BEFORE_COLUMNS = tuple(c for c in schema.table_specs()['s_warehouse']['columns']
                            if c['name'] not in schema.table_specs()['s_warehouse']['primary_key'])


@pytest.mark.parametrize('column', _GAP_BEFORE_COLUMNS, ids=[c['name'] for c in _GAP_BEFORE_COLUMNS])
def test_gap_prospective_delete_beforeimage_compares_every_business_and_audit_column(column, tmp_path, monkeypatch):
    history = closed_rows()
    extra = {**history['s_warehouse'][0], 'wrhs_warehouse_id': 'unused'}
    history['s_warehouse'].append(extra)
    deltas = {t: [] for t in history}
    deltas['s_warehouse'] = [{**extra, 'record_kind': 'D'}]
    fake = SQLFake('odps', tmp_path, monkeypatch, history, deltas)
    fake.prepare(0); fake.bench.preflight_sources(0); fake.apply(0)
    fake.writes.clear(); fake.calls.clear()
    fake.prepare(1)
    source, stage = fake.bench.sources['s_warehouse'], fake.bench.prepared['s_warehouse']['stage']
    statement = odps.beforeimage_conflicts_sql(source, stage, 's_warehouse')
    assert fake.read('gap_beforeimage', statement, 1)[1] == [[0]]
    name, kind = column['name'], column['type']
    old = extra[name]
    changed = ((1 if old is None else old + 1) if kind == 'BIGINT' else '2.00' if kind.startswith('DECIMAL') else
               'U' if name == 'op_type' else '2003-01-02T00:00:00' if name.startswith('gmt_') else
               '' if old is None else None if column['nullable'] else 'wrong-before')
    assert changed != old
    fake.con.execute('UPDATE "' + stage + '" SET "' + name + '"=? WHERE record_kind=\'D\'', [changed])
    assert fake.read('gap_beforeimage', statement, 1)[1] == [[1]]
    with pytest.raises(ValueError, match='beforeimage'):
        fake.bench.preflight_sources(1)
    _gap_assert_no_source_write(fake, 1)
    fake.con.close()


@pytest.mark.parametrize('damage', ['missing', 'duplicate', 'unknown', 'bool', 'float', 'string', 'negative', 'null'])
def test_gap_real_list_metadata_is_complete_unique_and_strictly_integer(gap_native_history, damage):
    metadata = deepcopy(gap_native_history[2])
    assert type(metadata['tables']) is list and len(metadata['tables']) == 36
    if damage == 'missing':
        metadata['tables'].pop()
    elif damage == 'duplicate':
        metadata['tables'][-1] = deepcopy(metadata['tables'][0])
    elif damage == 'unknown':
        metadata['tables'][0]['table'] = 'unknown_source'
    else:
        metadata['tables'][0]['count'] = {'bool': True, 'float': 1.0, 'string': '1', 'negative': -1, 'null': None}[damage]
    with pytest.raises(ValueError, match='metadata|Metadata'):
        source_checks.expected_counts(metadata)


@pytest.mark.parametrize('table,assignments,expected', [
    ('s_inventory', "invn_warehouse_id='missing'", 'fk/'),
    ('s_web_returns', 'source_item_version=999', '/inherit/'),
    ('s_store_returns', 'sret_return_qty=100000', '/return_quantity'),
    ('s_web_returns', "wret_return_date='1901-01-01'", '/return_before_sale'),
    ('s_warehouse', 'source_sequence=0', 's_warehouse/audit'),
    ('s_web_page', 'source_version=2', 's_web_page/history'),
])
def test_gap_native_postcheck_rejects_corruption_even_when_all_36_snapshot_bags_agree(gap_native, table, assignments, expected):
    fake = gap_native
    fake.bench.preflight_sources(0); fake.apply(0)
    # The prospective view and shared buggy snapshot now agree with the corrupted
    # source. Only independent post-source rules can prevent false acceptance.
    source = fake.bench.sources[table]
    fake.con.execute('UPDATE "' + source + '" SET ' + assignments)
    fields, values = fake.read('gap_corrupt_rows', 'SELECT * FROM "' + source + '"')
    names = [n for n, _ in fields]
    fake.history[table] = [{n: format(v, 'f') if hasattr(v, 'as_tuple') else v
                            for n, v in zip(names, row)} for row in values]
    original = fake.bench.read
    bags = []
    def read(key, statement, limit=None):
        result = original(key, statement, limit)
        if key == 'snapshot_bag':
            bags.append(result[1])
        return result
    fake.bench.read = read
    selected = [q for q in source_checks.admission_queries(fake.bench.sources, fake.bench.plan['metadata'][0],
                                                          0, dialect='odps') if expected in q['name']]
    assert selected and any(fake.read('gap_post_scalar/' + q['name'], q['sql'], 1)[1][0][0] > 0 for q in selected)
    before = len(fake.writes)
    # More than one independent invariant can reject the same corruption (e.g.
    # bad return date also lacks a date FK). Do not demand an arbitrary first rule.
    with pytest.raises(ValueError, match='Independent post-source check failed'):
        fake.bench.verify_sources(0)
    assert len(bags) == 36 and all(rows == [[0, 0, 0]] for rows in bags)
    assert len(fake.writes) == before == 36


@pytest.mark.parametrize('damage', ['cross_product', 'empty_target'])
def test_gap_native_catalog_page_composite_fk_does_not_join_individual_key_domains(gap_native, damage):
    fake = gap_native
    index, fk = next((i, f) for i, f in enumerate(schema.explicit_foreign_keys())
                     if f['source_table'] == 's_catalog_order_lineitem' and f['target_table'] == 's_catalog_page'
                     and len(f['columns']) == 2)
    selector = 'fk/' + str(index) + '/'
    assert set(_gap_values(fake, selector).values()) == {0}
    # Independent component domains exist, but the mixed tuple does not.
    target = fake.bench.prepared['s_catalog_page']['stage']
    a, b = fk['target_columns']
    source = fake.bench.prepared['s_catalog_order_lineitem']['stage']
    if damage == 'cross_product':
        fake.con.execute('DELETE FROM "' + target + '" WHERE record_kind=\'R\'')
        rows = [{**native, a: n, b: n, 'record_kind': 'R', 'shard_id': 0, 'record_count': None}
                for n, native in enumerate(fake.history['s_catalog_page'], 1)]
        assert len(rows) == 2
        _gap_bulk_insert(fake.con, target, rows)
        fake.con.execute('UPDATE "' + source + '" SET "' + fk['columns'][0] + '"=1, "'
                         + fk['columns'][1] + '"=2 WHERE record_kind=\'R\'')
        for col, value in ((a, 1), (b, 2)):
            assert fake.con.execute('SELECT COUNT(*) FROM "' + target + '" WHERE "' + col + '"=?', [value]).fetchone()[0] > 0
    else:
        fake.con.execute('DELETE FROM "' + target + '" WHERE record_kind=\'R\'')
    assert any(v > 0 for v in _gap_values(fake, selector).values())
    with pytest.raises(ValueError, match='preflight'):
        fake.bench.preflight_sources(0)
    _gap_assert_no_source_write(fake, 0)


@pytest.mark.parametrize('table', _GAP_SCD)
def test_gap_native_new_scd_delta_rechecks_unchanged_fact_dates_before_any_merge(gap_native, table):
    fake = gap_native
    fake.bench.preflight_sources(0); fake.apply(0)
    key = schema.table_specs()[table]['business_key'][0]
    references = [(t, col) for t, roles in schema.temporal_reference_roles().items()
                  for col, role in roles.items() if role != 'IDENTITY_ONLY'
                  and any(f['source_table'] == t and f['columns'][0] == col and f['target_table'] == table
                          for f in schema.explicit_foreign_keys())]
    value = next(r[col] for t, col in references for r in fake.history[t] if r[col] is not None)
    old = next(r for r in fake.history[table] if r[key] == value)
    fake.deltas[table] = [{**old, 'record_kind': 'I', 'op_type': 'U', 'batch_id': 1,
                           'source_version': 2, 'source_sequence': old['source_sequence'] + 1,
                           'effective_from_raw': '2003-01-01T00:00:00', 'source_valid_to_raw': None}]
    next(item for item in fake.bench.plan['metadata'][1]['tables'] if item['table'] == table)['count'] += 1
    fake.writes.clear(); fake.calls.clear()
    fake.prepare(1)
    assert all(item['count'] == 0 for t, item in fake.bench.prepared.items() if t != table)
    with pytest.raises(ValueError, match='preflight.*temporal'):
        fake.bench.preflight_sources(1)
    _gap_assert_no_source_write(fake, 1)


def test_gap_scd_timestamp_empty_raw_interval_must_not_receive_whole_batch_admission(gap_native):
    from ivmark.data.verify import verify_snapshot
    fake = gap_native
    row = _gap_add_version(fake, 's_store')
    row['source_valid_to_raw'] = row['effective_from_raw']
    _gap_stage_update(fake, 's_store', 'source_valid_to_raw=?', [row['source_valid_to_raw']],
                      "record_kind='R' AND source_version=2")
    independent = {t: list(rows) for t, rows in fake.history.items()}
    independent['s_store'] = independent['s_store'] + [row]
    assert any('有效区间为空' in error for error in verify_snapshot(independent, temporal=True))
    # DATE ends include their day; timestamp ends are exclusive.
    caught = None
    try:
        fake.bench.preflight_sources(0)
    except ValueError as error:
        caught = error
    assert fake.writes == []
    assert caught is not None and not fake.bench.admitted, (
        'PRODUCT BUG: empty exclusive TIMESTAMP SCD interval was ADMITTED',
        _gap_values(fake, 's_store/history'))


def test_gap_scd_tombstone_event_reference_is_rejected_independently(gap_native):
    from ivmark.data.verify import verify_snapshot
    fake = gap_native
    row = _gap_add_version(fake, 's_item', start='2003-01-01T00:00:00')
    _gap_stage_update(fake, 's_item', "op_type='D', batch_id=1", (), "record_kind='R' AND source_version=2")
    _gap_stage_update(fake, 's_inventory', 'source_item_version=2', (),
                      "record_kind='R' AND invn_item_id='" + row['item_item_id'] + "'")
    row.update(op_type='D', batch_id=1)
    independent = {t: list(rows) for t, rows in fake.history.items()}
    independent['s_item'] += [row]
    independent['s_inventory'] = [{**r, 'source_item_version': 2} if r['invn_item_id'] == row['item_item_id'] else r
                                 for r in independent['s_inventory']]
    assert any('引用失效 SCD: invn_item_id' in e for e in verify_snapshot(independent, temporal=True))
    values = _gap_values(fake, 's_inventory/temporal/invn_item_id', batch=1)
    assert fake.writes == []
    assert any(v > 0 for v in values.values()), ('PRODUCT BUG: temporal SQL accepts a tombstone event reference', values)


def test_gap_scd_event_before_effective_hour_is_not_proven_by_same_calendar_date(gap_native):
    from ivmark.data.verify import verify_snapshot
    fake = gap_native
    purchase = fake.history['s_purchase'][0]
    index = next(i for i, r in enumerate(fake.history['s_store']) if r['stor_store_id'] == purchase['purc_store_id'])
    row = _gap_add_version(fake, 's_store', row_index=index, start=purchase['purc_purchase_date'] + 'T02:00:00')
    _gap_stage_update(fake, 's_purchase', 'source_store_version=2, purc_purchase_time=3600', (),
                      "record_kind='R' AND purc_purchase_id=" + str(purchase['purc_purchase_id']))
    independent = {t: list(rows) for t, rows in fake.history.items()}
    independent['s_store'] += [row]
    independent['s_purchase'] = [{**r, 'source_store_version': 2, 'purc_purchase_time': 3600}
                                if r['purc_purchase_id'] == purchase['purc_purchase_id'] else r
                                for r in independent['s_purchase']]
    assert any('事实时点不一致: purc_store_id' in e for e in verify_snapshot(independent, temporal=True))
    values = _gap_values(fake, 's_purchase/temporal/purc_store_id')
    assert fake.writes == []
    assert any(v > 0 for v in values.values()), ('PRODUCT BUG: 01:00 event accepts version effective at 02:00', values)


@pytest.mark.parametrize('group', tuple(CHANNELS))
def test_gap_same_day_return_before_sale_hour_must_not_be_admitted(gap_native, group):
    from ivmark.data.verify import verify_snapshot
    fake, c = gap_native, CHANNELS[group]
    returned = fake.history[c.returns][0]
    order_id = int(returned[c.return_id])
    head = next(r for r in fake.history[c.head] if r[c.head_id] == order_id)
    assert head[c.time_column] > 0
    _gap_stage_update(fake, c.returns, c.return_prefix + '_return_date=?, '
                      + c.return_prefix + "_return_time='00:00:00'", [head[c.date_column]],
                      "record_kind='R' AND CAST(" + c.return_id + ' AS BIGINT)=' + str(order_id))
    independent = {t: list(rows) for t, rows in fake.history.items()}
    independent[c.returns] = [{**r, c.return_prefix + '_return_date': head[c.date_column],
                               c.return_prefix + '_return_time': '00:00:00'}
                              if int(r[c.return_id]) == order_id else r for r in independent[c.returns]]
    assert any('退货早于销售' in e for e in verify_snapshot(independent, temporal=True))
    caught = None
    try:
        fake.bench.preflight_sources(0)
    except ValueError as error:
        caught = error
    assert fake.writes == []
    assert caught is not None and not fake.bench.admitted, (
        'PRODUCT BUG: return at 00:00 precedes same-day sale but received whole-batch ADMITTED',
        group, _gap_values(fake, c.head_prefix + '/return_before_sale'))
