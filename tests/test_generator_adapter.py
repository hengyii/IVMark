# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
"""New-contract adapter tests; synthetic fixtures only certify adapter boundaries."""
import copy
import json
import os
from pathlib import Path
import sys
from zipfile import ZIP_STORED, ZipFile
import pytest
from ivmark.errors import ConfigError
from ivmark.data import java, delta, codec as direct, schema
from ivmark.data.config import GROUPS, DataConfig
from ivmark.data.model import DeltaPlan, canonical, digest, snapshot_id
from ivmark.data.verify import apply_reference, verify_snapshot

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]

def config(jar='fixture.jar', *, sample=1, groups=('warehouse',), seed=42, intensity=1):
    return _data_config({'version': 'benchmark-data-v1', 'scale': 1, 'seed': seed, 'example': sample, 'cdc': {'groups': list(groups), 'profile': 'insert_only', 'profiles': {'insert_only': [1, 0, 0]}, 'delta_size': 'unit', 'delta_sizes': {'unit': '1'}, 'intensity': intensity}}, jar=str(jar))

def warehouse(*, new=False):
    table = 's_warehouse'
    value = {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT' else 'value' for c in schema.table_specs()[table]['columns']}
    value.update(wrhs_warehouse_id='AAAAAAAACAAAAAAA' if new else 'AAAAAAAABAAAAAAA', wrhs_warehouse_desc="仓库\tline\nquote'\\", gmt_create='2003-04-01T00:00:00' if new else '2003-03-31T00:00:00', gmt_modified='2003-04-01T00:00:00' if new else '2003-03-31T00:00:00', batch_id=1 if new else 0, source_sequence=2 if new else 900, op_type='I', source_null_mask=canonical({'version': 'named-native-v3', 'table': 'WAREHOUSE', 'bits': '0', 'first_column_number': 0, 'null_columns': []}))
    return schema.validate_row(table, value)

def state(*, new=False):
    result = {table: [] for table in schema.table_specs()}
    result['s_warehouse'] = [warehouse()] + ([warehouse(new=True)] if new else [])
    assert verify_snapshot(result, temporal=False) == []
    return result

def temporal_state(failure):
    from datetime import date
    result = {table: [] for table in schema.table_specs()}

    def make(table, domain):
        value = {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT' else '0.00' if c['type'].startswith('DECIMAL') else 'value' for c in schema.table_specs()[table]['columns']}
        if 'batch_id' in value:
            value.update(batch_id=0, op_type='I', source_sequence=1, gmt_create='2003-03-31T00:00:00', gmt_modified='2003-03-31T00:00:00', source_null_mask=canonical({'version': 'named-native-v3', 'table': domain, 'bits': '0', 'first_column_number': 0, 'null_columns': []}))
        return value

    def dictionary(table, domain, **values):
        value = make(table, domain)
        value.update(source_domain=domain, **values)
        value['snapshot_id'] = snapshot_id(table, value)
        result[table] = [value]
        return value['snapshot_id']
    market = dictionary('s_market', 'STORE')
    division = dictionary('s_division', 'STORE')
    company = dictionary('s_company', 'STORE')
    store = make('s_store', 'STORE')
    store.update(stor_store_id='AAAAAAAABAAAAAAA', source_version=1, effective_from_raw='1900-01-01', source_valid_to_raw='2003-01-01' if failure == 'expired_store' else None, market_ref=market, division_ref=division, company_ref=company)
    result['s_store'] = [store]
    purchase = make('s_purchase', 'STORE_SALES')
    purchase.update(purc_purchase_id=1, purc_store_id=store['stor_store_id'], source_store_version=1, purc_purchase_date='2003-03-31', purc_purchase_time=1)
    result['s_purchase'] = [purchase]
    line = make('s_purchase_lineitem', 'STORE_SALES')
    line.update(plin_purchase_id=1, plin_line_number=1)
    result['s_purchase_lineitem'] = [line]
    calendar = make('date_dim', 'DATE_DIM')
    calendar.update(d_date_sk=date(2003, 3, 31).toordinal() + 1721425, d_date='2003-03-31')
    result['date_dim'] = [calendar]
    clock = make('time_dim', 'TIME_DIM')
    clock['t_time_sk'] = 1
    result['time_dim'] = [clock]
    if failure == 'return_before_sale':
        category = dictionary('s_category', 'ITEM')
        class_ref = dictionary('s_class', 'ITEM', category_ref=category)
        brand = dictionary('s_brand', 'ITEM', class_ref=class_ref)
        manufacturer = dictionary('s_manufacturer', 'ITEM')
        key = 'AAAAAAAABAAAAAAA'
        product = dictionary('s_product', 'ITEM', item_id=key, source_version=1, category_ref=category, class_ref=class_ref, brand_ref=brand, manufacturer_ref=manufacturer)
        item = make('s_item', 'ITEM')
        item.update(item_item_id=key, source_version=1, effective_from_raw='1900-01-01', source_valid_to_raw=None, product_ref=product)
        result['s_item'] = [item]
        line.update(plin_item_id=key, source_item_version=1, plin_quantity=1, plin_sale_price='1.00', plin_coupon_amt='0.00')
        returned = make('s_store_returns', 'STORE_RETURNS')
        returned.update(sret_purchase_id='1', sret_line_number=1, sret_item_id=key, source_item_version=1, sret_return_date='2003-03-30', sret_return_time='00:00:01', sret_return_qty=1, sret_return_amt='1.00', sret_return_tax='0.00', sret_refunded_cash='1.00', sret_reversed_charge='0.00', sret_store_credit='0.00')
        result['s_store_returns'] = [returned]
        previous_day = make('date_dim', 'DATE_DIM')
        previous_day.update(d_date_sk=date(2003, 3, 30).toordinal() + 1721425, d_date='2003-03-30')
        result['date_dim'].append(previous_day)
    assert verify_snapshot(result, temporal=False) == []
    assert verify_snapshot(result, temporal=True)
    return result

def wire(table, row, *, kind='R', action='history'):
    controls = [kind] if action == 'delta' else []
    return '|'.join(controls + [direct._encode_field(row[c['name']]) for c in schema._spec(table)['columns']]) + '|\n'

def completion(table, count):
    return direct.encode_row(table, count, kind='C', framing='records')

def receipt(table, batch, count, *, cfg=None, action='delta'):
    packet = direct.request(cfg or config(), action, batch, table=table)
    return canonical(direct.completion(packet, count))

def metadata(cfg, batch, fingerprint):
    (history, current) = (state(), state(new=bool(batch and cfg.intensity != '0')))
    counts = dict.fromkeys(GROUPS, 1)
    return {'model': 'generator-v6', 'protocol': 'generator-dat-v1', **direct.FORMAT_METADATA, 'request_version': direct.REQUEST_VERSION, 'schema_version': fingerprint['schema_version'], 'generation_version': fingerprint['generation_version'], 'schema_sha256': fingerprint['schema_sha256'], 'history_business_counts': counts, 'batch_id': batch, 'scale': cfg.scale, 'seed': cfg.seed, 'sample_limit': cfg.example, 'window': cfg.window(batch).to_dict() if batch else None, 'tables': [{'table': t, 'group': spec['group'], 'model': 'generator-v6', 'protocol': 'generator-dat-v1', 'data_format': direct.DATA_FORMAT, 'history_count': len(history[t]), 'count': len(current[t])} for (t, spec) in schema.table_specs().items()], 'logical_counts': {g: cfg.budget(g, counts[g], batch).logical_counts for g in cfg.groups} if batch else {}, 'sampling_mode': 'DIRECT_BOUNDED_MODEL_UNIT_ONLY' if cfg.example else 'DIRECT_FULL_DOMAIN_UNVERIFIED', 'metadata_generates_rows': False, 'native_baseline_byte_equivalent': False, 'full_sf_admission': False, 'mechanisms': {'requested': dict(direct.DEFAULT_MECHANISMS), 'effective': {k: min(v, cfg.example) if cfg.example else v for (k, v) in direct.DEFAULT_MECHANISMS.items()}}, 'dictionary_counts': {'s_' + k.removesuffix('_count'): min(v, cfg.example) if cfg.example else v for (k, v) in direct.DEFAULT_MECHANISMS.items()}, 'selected_groups': list(cfg.groups), 'history_returns': 'Bernoulli(1/10); inserted orders have no history returns', 'history_binding': 'model + seed + scale + sample_limit + mechanisms', 'history_event_cohort': 'fixed Q1 history buckets', 'history_time_domain': {'start': '2003-01-01T00:00:00', 'end': '2003-04-01T00:00:00', 'end_exclusive': True, 'unit': 'hour', 'buckets': 2160}, 'return_sampling': {'algorithm': 'return-tree-certified-v1', 'probability': '1/10', 'persistent_index': False, 'finite_budget_failures': True}}

def fake_jar(path, *, overrides=None, missing=None, duplicate=None):
    resources = {java.SCHEMA_RESOURCE: schema._SCHEMA_PATH.read_bytes(), 'META-INF/MANIFEST.MF': b'Manifest-Version: 1.0\nMain-Class: com.aliyun.odps.ivmark.engine.DataGenerator\n', java.JAVA_PREFIX + 'util/JsonCodec.class': b'\xca\xfe\xba\xbeJsonCodec'}
    for name in ('DataGenerator', 'direct/DirectDataGenerator', 'direct/DirectGenerationPlan', 'direct/DirectRowGenerator'):
        resources[java.JAVA_PREFIX + 'engine/' + name + '.class'] = b'\xca\xfe\xba\xbe' + name.encode() + b'generator-v6 generator-request-v2'
    resources[java.JAVA_PREFIX + 'engine/direct/ReturnSelection.class'] = b'\xca\xfe\xba\xbereturn-tree-certified-v1'
    resources.update(overrides or {})
    if missing:
        resources.pop(missing)
    with ZipFile(path, 'w', compression=ZIP_STORED) as archive:
        for (name, content) in resources.items():
            archive.writestr(name, content)
        if duplicate:
            with pytest.warns(UserWarning):
                archive.writestr(duplicate, resources[duplicate])
    return path

@pytest.fixture
def artifact(tmp_path):
    path = fake_jar(tmp_path / 'new-contract.jar')
    cfg = config(path)
    return (cfg, java._inspect(cfg, _jar(cfg))[2])

@pytest.fixture
def adapter(artifact, monkeypatch):
    (cfg, fingerprint) = artifact
    calls = []

    def execute(argv, *, input_bytes, metadata=False):
        packet = java._json(input_bytes.decode('utf-8'))
        direct._checked_request(packet)
        assert argv == ['java', '-cp', _jar(cfg), 'com.aliyun.odps.ivmark.engine.DataGenerator', packet['action'], '--input', '-']
        assert not {'horizon', 'state', 'baseline_counts', 'eligible_orders', 'operation_logs'} & set(packet)
        assert packet['config']['generate']['jar'] == ''
        calls.append(packet)
        (batch, action) = (packet['batch_id'], packet['action'])
        if metadata:
            assert action == 'metadata' and 'table' not in packet
            return (canonical(globals()['metadata'](cfg, batch, fingerprint)) + '\n', '')
        table = packet['table']
        if action == 'delta':
            rows = [warehouse(new=True)] if table == 's_warehouse' and cfg.intensity != '0' else []
            return (''.join((wire(table, r, kind='I', action='delta') for r in rows)), canonical(direct.completion(packet, len(rows))))
        rows = state(new=bool(batch and cfg.intensity != '0'))[table]
        return (''.join((wire(table, r, action=action) for r in rows)), canonical(direct.completion(packet, len(rows))))
    monkeypatch.setattr(java, '_execute_java', execute)
    return (cfg, fingerprint, calls)

@pytest.mark.parametrize('action,batch', [('history', 0), ('delta', 1), ('delta', 128), ('snapshot', 0), ('snapshot', 128), ('metadata', 0), ('metadata', 128)])
def test_request_new_exact_shape(action, batch):
    cfg = config()
    request = direct.request(cfg, action, batch, table=None if action == 'metadata' else 's_warehouse')
    expected = {'version', 'config', 'mechanisms', 'action', 'batch_id', 'shards', 'shard'}
    if action != 'metadata':
        expected.update(('table', 'framing'))
    assert set(request) == expected and request['version'] == 'generator-request-v2'
    assert request['config'] == cfg.to_java_config()
    assert set(request['config']) == {'type', 'generate', 'cdc'}
    assert request['config']['generate']['jar'] == ''
    assert request['config']['cdc'] == cfg.to_dict()['cdc']
    assert request['mechanisms'] == direct.DEFAULT_MECHANISMS
    assert direct._checked_request(request) == request

@pytest.mark.parametrize('action,batch,kwargs', [('baseline', 0, {'table': 's_warehouse'}), ('ddl', 0, {}), ('history', 1, {'table': 's_warehouse'}), ('delta', 0, {'table': 's_warehouse'}), ('snapshot', -1, {'table': 's_warehouse'}), ('snapshot', 129, {'table': 's_warehouse'}), ('metadata', True, {}), ('metadata', 0, {'table': 's_warehouse'}), ('metadata', 0, {'shards': 2}), ('snapshot', 0, {}), ('snapshot', 0, {'table': 'unknown'}), ('history', 0, {'table': 's_warehouse', 'shards': 2}), ('history', 0, {'table': 's_warehouse', 'mechanisms': {'probability': 0.1}}), ('history', 0, {'table': 's_warehouse', 'mechanisms': {'brand_count': 1}})])
def test_invalid_request_rejected(action, batch, kwargs):
    with pytest.raises((ValueError, ConfigError, java.DataGenError)):
        direct.request(config(), action, batch, **kwargs)

def test_horizon_signature_removed():
    with pytest.raises(TypeError):
        direct.request(config(), 1, 'history', 0, table='s_warehouse')

@pytest.mark.parametrize('change', [lambda p: p.update(horizon=1), lambda p: p.update(state={}), lambda p: p.update(version='ods-direct-v4'), lambda p: p['config']['generate'].update(jar='host.jar'), lambda p: p['mechanisms'].pop('brand_count')])
def test_no_old_or_noncanonical_packet(change):
    packet = direct.request(config(), 'history', 0, table='s_warehouse')
    change(packet)
    with pytest.raises((ValueError, ConfigError, java.DataGenError)):
        direct._checked_request(packet)

@pytest.mark.parametrize('action', ['history', 'snapshot', 'delta'])
def test_wire_utf8_dat_null_and_control_layout(action):
    row = warehouse(new=action == 'delta')
    kind = 'I' if action == 'delta' else 'R'
    encoded = wire('s_warehouse', row, kind=kind, action=action)
    assert encoded.startswith('I|' if action == 'delta' else row['wrhs_warehouse_id'] + '|')
    assert "仓库\\tline\\nquote'\\\\" in encoded
    assert direct.decode_line('s_warehouse', encoded, action=action) == (kind, row)
    assert direct.decode_line('s_warehouse', completion('s_warehouse', 0), action=action, framing='records', expected_shard=0) == ('C', 0)

@pytest.mark.parametrize('mutate', [lambda s: s.rstrip('\n'), lambda s: s.replace('\n', '\r\n'), lambda s: s.replace('仓库', '\\q', 1), lambda s: s + '\n', lambda s: s.replace('|900|', '|0900|')])
def test_noncanonical_wire_rejected(mutate):
    with pytest.raises(ValueError):
        direct.decode_line('s_warehouse', mutate(wire('s_warehouse', warehouse())), action='history')

def test_history_rejects_cdc_and_baseline_alias():
    with pytest.raises(ValueError):
        direct.decode_line('s_warehouse', wire('s_warehouse', warehouse(new=True)), action='history')
    with pytest.raises(ValueError):
        direct.decode_line('s_warehouse', wire('s_warehouse', warehouse()), action='baseline')

def test_artifact_hashes_bind_new_classes_not_native(artifact):
    (cfg, fingerprint) = artifact
    assert fingerprint['generator_version'] == 'generator-v6'
    assert {'generator_class_sha256', 'direct_generator_class_sha256', 'plan_class_sha256', 'row_class_sha256', 'return_selection_class_sha256'} <= set(fingerprint)
    assert not {'delta_generator_version', 'delta_generator_class_sha256', 'closure_class_sha256'} & set(fingerprint)
    assert java._inspect(cfg, _jar(cfg))[2] == fingerprint

@pytest.mark.parametrize('resource', [java.SCHEMA_RESOURCE, 'META-INF/MANIFEST.MF', java.JAVA_PREFIX + 'engine/DataGenerator.class', java.JAVA_PREFIX + 'engine/direct/DirectDataGenerator.class', java.JAVA_PREFIX + 'engine/direct/DirectGenerationPlan.class', java.JAVA_PREFIX + 'engine/direct/DirectRowGenerator.class', java.JAVA_PREFIX + 'engine/direct/ReturnSelection.class'])
def test_missing_and_duplicate_jar_resources_rejected(tmp_path, resource):
    for choice in ('missing', 'duplicate'):
        path = fake_jar(tmp_path / (choice + '.jar'), **{choice: resource})
        with pytest.raises(java.HistoryError, match='JAR_RESOURCE_INVALID'):
            java._inspect(config(path), _jar(config(path)))

@pytest.mark.parametrize('content', [b'Main-Class: other.Main\n', b'Main-Class: com.aliyun.odps.ivmark.engine.DataGenerator\nClass-Path: external.jar\n', b'Main-Class: com.aliyun.odps.ivmark.engine.DataGenerator\nclass-path: external.jar\n', b'Main-Class: com.aliyun.odps.ivmark.engine.DataGenerator\nMain-Class: com.aliyun.odps.ivmark.engine.DataGenerator\n'])
def test_manifest_rejects_wrong_or_duplicate_main_external_classpath(tmp_path, content):
    path = fake_jar(tmp_path / 'bad.jar', overrides={'META-INF/MANIFEST.MF': content})
    with pytest.raises(java.HistoryError, match='JAR_OPTIONS_MISMATCH'):
        java._inspect(config(path), _jar(config(path)))

@pytest.mark.parametrize('resource,content', [(java.JAVA_PREFIX + 'engine/DataGenerator.class', b'quarter-java-ods-native-v4 --ods-direct'), (java.JAVA_PREFIX + 'engine/direct/DirectDataGenerator.class', b'ods-direct-v4 generator-request-v2'), (java.JAVA_PREFIX + 'engine/direct/ReturnSelection.class', b'return-tree-approximate-v1'), (java.SCHEMA_RESOURCE, b'{}')])
def test_wrong_versions_or_schema_fail_before_java(tmp_path, resource, content):
    path = fake_jar(tmp_path / 'bad.jar', overrides={resource: content})
    with pytest.raises(java.HistoryError):
        java._inspect(config(path), _jar(config(path)))

def test_bad_crc_rejected(tmp_path):
    path = fake_jar(tmp_path / 'crc.jar')
    data = path.read_bytes()
    path.write_bytes(data.replace(b'generator-v6 generator-request-v2', b'generator-v7 generator-request-v2', 1))
    with pytest.raises(java.HistoryError, match='JAR_RESOURCE_INVALID'):
        java._inspect(config(path), _jar(config(path)))

def test_remote_or_missing_jar_rejected(tmp_path):
    for jar in ('https://example.invalid/gen.jar', tmp_path / 'missing.jar'):
        with pytest.raises(java.HistoryError, match='LOCAL_JAR_REQUIRED'):
            java._inspect(config(jar), _jar(config(jar)))

def test_metadata_calls_no_business_data(adapter):
    (cfg, fingerprint, calls) = adapter
    raw = java.metadata(cfg, _jar(cfg), 1)
    assert raw == metadata(cfg, 1, fingerprint)
    assert [c['action'] for c in calls] == ['metadata']
    assert java.artifact_fingerprint(cfg, _jar(cfg)) == fingerprint

@pytest.mark.parametrize('change', [lambda m: m.pop('schema_version'), lambda m: m.pop('schema_sha256'), lambda m: m.update(model='ods-direct-v4'), lambda m: m.update(request_version='ods-direct-v4'), lambda m: m.update(schema_sha256='0' * 64), lambda m: m.update(batch_id=True), lambda m: m.update(metadata_generates_rows=True), lambda m: m.update(full_sf_admission=True), lambda m: m['return_sampling'].update(persistent_index=True), lambda m: m['return_sampling'].update(finite_budget_failures=False), lambda m: m['return_sampling'].update(probability='0.1'), lambda m: m['return_sampling'].update(algorithm='old'), lambda m: m['tables'][0].update(history_count=True), lambda m: m['tables'].__setitem__(1, copy.deepcopy(m['tables'][0])), lambda m: m['history_business_counts'].update(store_returns=0), lambda m: m.update(logical_counts={}), lambda m: m.update(unknown=True), lambda m: m.update(baseline_binding=m.pop('history_binding')), lambda m: m.pop('data_format'), lambda m: m.update(data_format='ods-direct-tsv-v1'), lambda m: m.update(framed_protocol='old'), lambda m: m.update(encoding='ASCII'), lambda m: m.update(delimiter='\t'), lambda m: m.update(null=''), lambda m: m.update(line_ending='CRLF'), lambda m: m.update(trailing_delimiter=False), lambda m: m.update(escapes={}), lambda m: m['tables'][0].update(data_format='old')])
def test_new_metadata_strict_negative(artifact, change):
    (cfg, fingerprint) = artifact
    raw = metadata(cfg, 1, fingerprint)
    change(raw)
    with pytest.raises((ValueError, ConfigError, java.DataGenError)):
        java._validate_metadata(raw, cfg, 1, fingerprint)

def test_metadata_preserves_zero_random_returns_and_order_denominator(artifact):
    (cfg, fingerprint) = artifact
    raw = metadata(cfg, 0, fingerprint)
    for table in raw['tables']:
        if table['table'] == 's_store_returns':
            table['history_count'] = table['count'] = 0
    assert java._validate_metadata(raw, cfg, 0, fingerprint) is raw
    assert raw['history_business_counts']['store_returns'] == raw['history_business_counts']['store_orders'] == 1

def shipment_metadata(cfg, counts, fingerprint):
    raw = metadata(cfg, len(counts) - 1, fingerprint)
    raw['shipment_inventory_counts'] = counts
    inventory = next(item for item in raw['tables'] if item['table'] == 's_inventory')
    inventory['history_count'] = 4
    inventory['count'] = 4 + sum(counts)
    if len(counts) > 1:
        raw['logical_counts']['inventory'] = {'UPSERT': counts[-1]}
    return raw


@pytest.mark.parametrize('counts', [[0], [0, 2, 0, 7], [0, 2, 0]])
def test_shipment_metadata_binds_projection_to_snapshot_and_budget(artifact, counts):
    _, fingerprint = artifact
    data = config(groups=('inventory', 'catalog_orders', 'web_orders')).to_dict()
    data['cdc']['inventory_policy'] = 'shipment-v1'
    cfg = DataConfig.from_dict(data)
    raw = shipment_metadata(cfg, counts, fingerprint)
    assert java._validate_metadata(raw, cfg, len(counts) - 1, fingerprint) is raw
    assert raw['metadata_generates_rows'] is False


@pytest.mark.parametrize('change', [lambda m: m.pop('shipment_inventory_counts'),
                                   lambda m: m.update(shipment_inventory_counts=(0, 2, 5)),
                                   lambda m: m.update(shipment_inventory_counts=[0, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[0, 2, 0, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[False, 2, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[1, 1, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[0, -1, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[0, 2.0, 5]),
                                   lambda m: m.update(shipment_inventory_counts=[0, 1, 6]),
                                   lambda m: m.update(shipment_inventory_counts=[0, 3, 5])])
def test_shipment_metadata_rejects_forged_counts(artifact, change):
    _, fingerprint = artifact
    data = config(groups=('inventory', 'catalog_orders', 'web_orders')).to_dict()
    data['cdc']['inventory_policy'] = 'shipment-v1'
    cfg = DataConfig.from_dict(data)
    raw = shipment_metadata(cfg, [0, 2, 5], fingerprint)
    change(raw)
    with pytest.raises(ValueError):
        java._validate_metadata(raw, cfg, 2, fingerprint)


def test_legacy_metadata_does_not_accept_shipment_field(artifact):
    cfg, fingerprint = artifact
    raw = metadata(cfg, 0, fingerprint)
    raw['shipment_inventory_counts'] = [0]
    with pytest.raises(ValueError, match='字段'):
        java._validate_metadata(raw, cfg, 0, fingerprint)


def test_history_snapshot_download_all_36_tables_and_independent_verify(adapter):
    (cfg, _, calls) = adapter
    history = java.local_history(cfg, _jar(cfg))
    snapshot = java.local_snapshot(cfg, _jar(cfg), 0)
    assert history == snapshot == apply_reference(state(), [])
    for action in ('history', 'snapshot'):
        assert {c['table'] for c in calls if c['action'] == action} == set(schema.table_specs())
    assert not hasattr(java, 'local_baseline')

def test_unbounded_local_download_rejected_before_jar(monkeypatch):
    monkeypatch.setattr(java, '_inspect', lambda c: pytest.fail('unbounded download inspected JAR'))
    for call in (lambda : java.local_history(config(sample=0), _jar(config(sample=0))), lambda : java.local_snapshot(config(sample=0), _jar(config(sample=0)), 0)):
        with pytest.raises(java.HistoryError, match='LOCAL_EXAMPLE_REQUIRED'):
            call()

@pytest.mark.parametrize('mode', ['missing', 'wrong_count', 'duplicate_completion', 'after_completion', 'duplicate_pk', 'cdc', 'unterminated'])
def test_history_incomplete_or_corrupt_stream_never_returns_partial(adapter, monkeypatch, mode):
    (cfg, _, _) = adapter
    execute = java._execute_java

    def corrupt(argv, **kwargs):
        (output, stderr) = execute(argv, **kwargs)
        packet = json.loads(kwargs['input_bytes'])
        if packet.get('table') == 's_warehouse' and packet['action'] == 'history':
            record = wire('s_warehouse', warehouse())
            end = completion('s_warehouse', 1)
            if mode == 'missing':
                stderr = ''
            elif mode == 'wrong_count':
                stderr = canonical(direct.completion(packet, 2))
            elif mode == 'duplicate_completion':
                stderr += stderr
            elif mode == 'after_completion':
                output = record + end
            elif mode == 'duplicate_pk':
                output = record + record
            elif mode == 'cdc':
                output = wire('s_warehouse', warehouse(new=True))
            else:
                output = record.rstrip('\n')
        return (output, stderr)
    monkeypatch.setattr(java, '_execute_java', corrupt)
    with pytest.raises(java.HistoryError, match='JAVA_ROW_INVALID'):
        java.local_history(cfg, _jar(cfg))

def install_temporal_snapshot(monkeypatch, failure):
    invalid = temporal_state(failure)
    cfg = config()
    fingerprint = {'fixture': 'temporal'}
    metadata = {'tables': [{'table': table, 'history_count': len(rows), 'count': len(rows)} for (table, rows) in invalid.items()]}
    monkeypatch.setattr(java, '_checked_artifact', lambda *args: (Path('fixture.jar'), metadata, fingerprint))
    monkeypatch.setattr(java, '_inspect', lambda *args: (Path('fixture.jar'), None, fingerprint))

    def execute(path, config, action, batch, *, table=None):
        rows = invalid[table]
        return (''.join((wire(table, row, action=action) for row in rows)), receipt(table, batch, len(rows), cfg=config, action=action))
    monkeypatch.setattr(java, '_run_direct', execute)
    return cfg

@pytest.mark.parametrize('failure', ['expired_store', 'return_before_sale'])
@pytest.mark.parametrize('action', ['history', 'snapshot'])
def test_temporal_invalid_snapshot_cannot_leave_adapter(monkeypatch, failure, action):
    cfg = install_temporal_snapshot(monkeypatch, failure)
    with pytest.raises(java.HistoryError, match='独立完整快照验证'):
        if action == 'history':
            java.local_history(cfg, _jar(cfg))
        else:
            java.local_snapshot(cfg, _jar(cfg), 0)

@pytest.mark.parametrize('failure', ['expired_store', 'return_before_sale'])
def test_removed_local_json_cli_cannot_write_invalid_history(monkeypatch, tmp_path, failure):
    from ivmark.cli import main
    cfg = install_temporal_snapshot(monkeypatch, failure)
    configuration = tmp_path / 'configuration.json'
    configuration.write_text(canonical(cfg.to_dict()), encoding='utf-8')
    output = tmp_path / 'history.json'
    with pytest.raises(SystemExit) as caught:
        main(['generate-local', '--config', str(configuration), '--output', str(output)])
    assert caught.value.code != 0
    assert not output.exists()

def test_independent_snapshot_verifier_is_not_bypassed(adapter, monkeypatch):
    (cfg, _, _) = adapter
    monkeypatch.setattr(java, 'verify_snapshot', lambda *a, **k: ['independent FK rejection'])
    with pytest.raises(java.HistoryError, match='SNAPSHOT_INVALID'):
        java.local_history(cfg, _jar(cfg))

def test_artifact_change_after_download_rejected(adapter, monkeypatch):
    (cfg, _, _) = adapter
    execute = java._execute_java

    def changed(argv, **kwargs):
        (output, stderr) = execute(argv, **kwargs)
        if json.loads(kwargs['input_bytes']).get('table') == 's_warehouse':
            with Path(_jar(cfg)).open('ab') as stream:
                stream.write(b'changed')
        return (output, stderr)
    monkeypatch.setattr(java, '_execute_java', changed)
    with pytest.raises(java.HistoryError, match='ARTIFACT_CHANGED'):
        java.local_history(cfg, _jar(cfg))

def test_delta_verified_before_and_after_without_sending_state(adapter):
    (cfg, _, calls) = adapter
    parent = state()
    frozen = copy.deepcopy(parent)
    plan = delta.plan_delta(cfg, parent, {'warehouse': 1}, 1, _jar(cfg))
    assert parent == frozen
    assert plan.generator == 'generator-v6' and DeltaPlan([], {}, 1).generator == 'generator-v6'
    assert plan.logical_counts == {'warehouse': {'I': 1, 'U': 0, 'D': 0}}
    assert plan.physical_counts == {'s_warehouse': {'I': 1, 'U': 0, 'D': 0}}
    assert plan.parent_fingerprint == digest(apply_reference(parent, []))
    assert apply_reference(parent, plan.operations) == apply_reference(state(new=True), [])
    assert len([c for c in calls if c['action'] == 'delta']) == 36
    assert len([c for c in calls if c['action'] == 'snapshot' and c['batch_id'] == 0]) == 36
    assert len([c for c in calls if c['action'] == 'snapshot' and c['batch_id'] == 1]) == 36
    assert plan.operations[0].after['source_sequence'] < parent['s_warehouse'][0]['source_sequence']

@pytest.mark.parametrize('kwargs', [{'generator': 'java-ods-delta-v3'}, {'batch_id': 129}, {'batch_id': True}])
def test_delta_plan_rejects_old_model_and_out_of_contract_batch(kwargs):
    with pytest.raises(ValueError):
        DeltaPlan([], {}, **{'batch_id': 1, **kwargs})

def test_external_state_change_rejected_before_delta(adapter):
    (cfg, _, calls) = adapter
    parent = state()
    parent['s_warehouse'][0]['wrhs_warehouse_desc'] = 'external edit'
    with pytest.raises(delta.PlanningError, match='PARENT_SNAPSHOT_MISMATCH'):
        delta.plan_delta(cfg, parent, {'warehouse': 1}, 1, _jar(cfg))
    assert not any((c['action'] == 'delta' for c in calls))

def test_wrong_history_counts_rejected_before_delta(adapter):
    (cfg, _, calls) = adapter
    with pytest.raises(delta.PlanningError, match='HISTORY_COUNTS_MISMATCH'):
        delta.plan_delta(cfg, state(), {'warehouse': 2}, 1, _jar(cfg))
    assert not any((c['action'] == 'delta' for c in calls))

@pytest.mark.parametrize('kind,row,match', [('I', warehouse(), '新的物理 PK'), ('U', warehouse(new=True), '缺少宿主'), ('D', warehouse(new=True), '缺少宿主'), ('D', {**warehouse(), 'wrhs_warehouse_desc': 'wrong old row'}, '精确完整旧行')])
def test_delta_i_u_d_before_contract(kind, row, match):
    if kind == 'U':
        row = {**row, 'op_type': 'U'}
    with pytest.raises(ValueError, match=match):
        delta._decode_table('s_warehouse', wire('s_warehouse', row, kind=kind, action='delta'), receipt('s_warehouse', 1, 1), state(), 1, packet=direct.request(config(), 'delta', 1, table='s_warehouse'))

def test_delta_complete_delete_beforeimage_and_update_are_unchanged():
    old = warehouse()
    deleted = delta._decode_table('s_warehouse', wire('s_warehouse', old, kind='D', action='delta'), receipt('s_warehouse', 1, 1), state(), 1, packet=direct.request(config(), 'delta', 1, table='s_warehouse'))[0]
    assert deleted.before == old and deleted.after is None
    changed = {**old, 'wrhs_warehouse_desc': 'updated', 'op_type': 'U', 'batch_id': 1, 'gmt_modified': '2003-04-01T00:00:00', 'source_sequence': 901}
    updated = delta._decode_table('s_warehouse', wire('s_warehouse', changed, kind='U', action='delta'), receipt('s_warehouse', 1, 1), state(), 1, packet=direct.request(config(), 'delta', 1, table='s_warehouse'))[0]
    assert updated.before == old and updated.after == changed

@pytest.mark.parametrize('stderr', ['', '{}', receipt('s_warehouse', 1, 2), receipt('s_warehouse', 2, 1), canonical({**json.loads(receipt('s_warehouse', 1, 1)), 'table': 'other_table'}), receipt('s_warehouse', 1, 1) + '\n{}'])
def test_delta_completion_is_mandatory(stderr):
    with pytest.raises(ValueError):
        delta._decode_table('s_warehouse', wire('s_warehouse', warehouse(new=True), kind='I', action='delta'), stderr, state(), 1, packet=direct.request(config(), 'delta', 1, table='s_warehouse'))

def test_delta_duplicate_pk_rejected():
    record = wire('s_warehouse', warehouse(new=True), kind='I', action='delta')
    with pytest.raises(ValueError, match='重复 PK'):
        delta._decode_table('s_warehouse', record + record, receipt('s_warehouse', 1, 2), state(), 1, packet=direct.request(config(), 'delta', 1, table='s_warehouse'))

def test_target_snapshot_mismatch_rejects_plan(adapter, monkeypatch):
    (cfg, _, _) = adapter
    original = java.local_snapshot
    monkeypatch.setattr(java, 'local_snapshot', lambda c, j, b: state() if b else original(c, j, b))
    with pytest.raises(delta.PlanningError, match='SNAPSHOT_MISMATCH'):
        delta.plan_delta(cfg, state(), {'warehouse': 1}, 1, _jar(cfg))

def test_java_finite_budget_failure_not_retried(adapter, monkeypatch):
    (cfg, _, calls) = adapter
    execute = java._execute_java

    def fail(argv, **kwargs):
        if json.loads(kwargs['input_bytes'])['action'] == 'delta':
            raise java.HistoryError('JAVA_FAILED', 'finite budget exhausted', stderr='RETURN_SELECTION_BUDGET')
        return execute(argv, **kwargs)
    monkeypatch.setattr(java, '_execute_java', fail)
    with pytest.raises(delta.PlanningError, match='RETURN_SELECTION_BUDGET'):
        delta.plan_delta(cfg, state(), {'warehouse': 1}, 1, _jar(cfg))
    assert not any((c['action'] == 'delta' for c in calls))

def test_subprocess_input_output_limits_and_clean_environment(monkeypatch):
    monkeypatch.setenv('JAVA_TOOL_OPTIONS', 'danger')
    monkeypatch.setenv('JDK_JAVA_OPTIONS', 'danger')
    monkeypatch.setenv('_JAVA_OPTIONS', 'danger')
    monkeypatch.setenv('CLASSPATH', 'external')
    monkeypatch.setenv('odps_stage_reducer_id', '5')
    code = "import os,sys; assert not any(k in os.environ for k in ('JAVA_TOOL_OPTIONS','JDK_JAVA_OPTIONS','_JAVA_OPTIONS','CLASSPATH','odps_stage_reducer_id')); sys.stdout.buffer.write(sys.stdin.buffer.read())"
    assert java._execute_java([sys.executable, '-c', code], input_bytes=b'packet') == ('packet', '')
    monkeypatch.setattr(java, 'MAX_INPUT_BYTES', 1)
    with pytest.raises(java.HistoryError, match='LOCAL_INPUT_LIMIT'):
        java._execute_java([sys.executable, '-c', 'pass'], input_bytes=b'too large')
    monkeypatch.setattr(java, 'MAX_OUTPUT_BYTES', 1)
    with pytest.raises(java.HistoryError, match='LOCAL_OUTPUT_LIMIT'):
        java._execute_java([sys.executable, '-c', "print('large')"])

def test_subprocess_failure_and_timeout_discard_partial_output():
    with pytest.raises(java.HistoryError, match='JAVA_FAILED'):
        java._execute_java([sys.executable, '-c', "import sys; print('partial'); sys.exit(7)"])
    with pytest.raises(java.HistoryError, match='JAVA_TIMEOUT'):
        java._execute_java([sys.executable, '-c', 'import threading; threading.Event().wait(5)'], timeout=1)

@pytest.mark.parametrize('seed', [42, 73])
def test_real_full_domain_table_shards_and_future_schedule_prefix(seed):
    from collections import Counter
    raw = {'version': 'benchmark-data-v1', 'scale': 1, 'seed': seed,
           'cdc': {'groups': ['warehouse'], 'profile': 'C-append', 'delta_size': 'all', 'delta_sizes': {'all': '1'}}}
    cfg = DataConfig.from_dict(raw)
    future_raw = copy.deepcopy(raw)
    future_raw['cdc']['schedule'] = {'128': {'intensity': '0'}}
    future = DataConfig.from_dict(future_raw)
    path, meta, fingerprint = java._checked_artifact(cfg, JAR)
    assert meta['sample_limit'] == 0 and meta['history_business_counts']['warehouse'] == 5
    def records(config, action, batch, shards=1):
        result = Counter()
        for shard in range(shards):
            packet = direct.request(config, action, batch, table='s_warehouse', shards=shards, shard=shard)
            output, stderr = java._execute_java(['java', '-cp', str(path), 'com.aliyun.odps.ivmark.engine.DataGenerator', action, '--input', '-'],
                                               input_bytes=canonical(packet).encode())
            decoded = [direct.decode_line('s_warehouse', line + '\n', action=action) for line in output.split('\n')[:-1]]
            direct.validate_completion(stderr, packet, len(decoded))
            result.update((kind, canonical(row)) for kind, row in decoded)
        return result
    for action, batch in [('history', 0), ('delta', 1), ('delta', 2), ('snapshot', 2)]:
        single = records(cfg, action, batch)
        assert sum(single.values()) == (15 if action == 'snapshot' else 5)
        assert records(cfg, action, batch, shards=8) == single
        assert records(future, action, batch) == single
    assert java._inspect(cfg, JAR)[2] == fingerprint


@pytest.mark.parametrize('seed,intensity', [(42, 0), (42, 1), (73, 1)])
def test_real_new_jar_contract_no_skip(seed, intensity):
    jar = Path(os.environ.get('GENERATOR_ADAPTER_JAR', str(JAR))).resolve()
    cfg = config(jar, sample=4, seed=seed, intensity=intensity)
    assert jar.is_file(), 'New-contract JAR is not ready; build/publish before this acceptance test'
    raw = java.metadata(cfg, _jar(cfg))
    assert raw['model'] == 'generator-v6'
    history = java.local_history(cfg, _jar(cfg))
    assert history == java.local_snapshot(cfg, _jar(cfg), 0)
    counts = {g: raw['history_business_counts'][g] for g in cfg.groups}
    plan = delta.plan_delta(cfg, history, counts, 1, _jar(cfg))
    expected = cfg.budget('warehouse', counts['warehouse'], 1).logical_counts
    assert plan.logical_counts == {'warehouse': expected}
    assert len(plan.operations) == expected['I']
    assert apply_reference(history, plan.operations) == java.local_snapshot(cfg, _jar(cfg), 1)
