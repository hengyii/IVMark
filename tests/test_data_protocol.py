# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
import os
from pathlib import Path
"""Text protocol tests only; synthetic rows are not a business-state oracle."""
import json
import re
import pytest
from ivmark.errors import ConfigError
from ivmark.data import codec as direct, schema
from ivmark.data.config import DataConfig

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]

def config(jar='input-code.jar'):
    return _data_config({'version': 'benchmark-data-v1', 'scale': 1, 'seed': 43, 'cdc': {'groups': ['inventory']}}, jar=jar)

def row(table='s_inventory', kind='U'):
    fields = schema.table_specs()[table]['columns']
    value = {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT' else 'value' for c in fields}
    value.update(gmt_create='2003-04-01T00:00:00', gmt_modified='2003-04-01T01:00:00', batch_id=2, source_sequence=33, op_type=kind, source_null_mask='{"version":"named-native-v3","table":"INVENTORY","bits":"0","first_column_number":198,"null_columns":[]}')
    if table == 's_inventory':
        value.update(invn_warehouse_id='AAAAAAAABAAAAAAA', invn_item_id='AAAAAAAANAAAAAAA', source_item_version=1, invn_date='2003-04-01', invn_qty_on_hand=159)
    return value

def wire(table, kind, value, *, action='delta'):
    controls = [kind] if action == 'delta' else []
    return '|'.join(controls + [direct._encode_field(value[c['name']]) for c in schema._spec(table)['columns']]) + '|\n'

@pytest.mark.parametrize('args', [('history', 1), ('baseline', 0), ('delta', 0), ('delta', 129), ('delta', True), ('unknown', 1)])
def test_request_rejects_invalid_mode_and_range(args):
    with pytest.raises((ValueError, ConfigError)):
        direct.request(config(), *args, table='s_inventory')

@pytest.mark.parametrize('action,batch', [('history', 0), ('delta', 1), ('snapshot', 1), ('metadata', 1)])
def test_request_rejects_removed_horizon_and_old_protocol(action, batch):
    kwargs = {} if action == 'metadata' else {'table': 's_inventory'}
    with pytest.raises(TypeError):
        direct.request(config(), action, batch, horizon=3, **kwargs)
    packet = direct.request(config(), action, batch, **kwargs)
    packet['version'] = 'ods-direct-v4'
    with pytest.raises(ValueError, match='protocol'):
        direct._checked_request(packet)
    packet['version'] = direct.REQUEST_VERSION
    packet['horizon'] = 3
    with pytest.raises(ValueError, match='fields'):
        direct._checked_request(packet)

def test_shared_domain_controls_are_frozen_inputs_not_host_source_data():
    small = direct.request(config(), 'metadata', 0, mechanisms={'category_count': 2})
    normal = direct.request(config(), 'metadata', 0)
    assert small['mechanisms']['category_count'] == 2 and normal['mechanisms']['category_count'] == 10
    assert small['config'] == normal['config'] and direct._checked_request(small) == small
    small['mechanisms']['brand_count'] = 100
    assert direct.DEFAULT_MECHANISMS['brand_count'] == 400
    normal.pop('mechanisms')
    with pytest.raises(ValueError):
        direct._checked_request(normal)

@pytest.mark.parametrize('mechanisms', [{'category_count': 0}, {'category_count': True}, {'class_count': 2}, {'brand_count': 3}, {'manufacturer_count': 1 << 36}, {'unknown': 1}])
def test_shared_domains_reject_invalid_or_incomplete_hierarchies(mechanisms):
    with pytest.raises((ValueError, ConfigError)):
        direct.request(config(), 'metadata', 0, mechanisms=mechanisms)

def test_metadata_can_describe_the_current_batch_without_horizon():
    value = direct.request(config(), 'metadata', 128)
    assert direct._checked_request(value) == value and value['batch_id'] == 128
    assert 'horizon' not in value and value['version'] == direct.REQUEST_VERSION
    with pytest.raises(ConfigError):
        direct.request(config(), 'metadata', 129)

def test_future_schedule_can_extend_past_requested_batch():
    raw = config().to_dict()
    raw['cdc']['schedule'] = {'128': {'intensity': '0'}}
    frozen = DataConfig.from_dict(raw)
    value = direct.request(frozen, 'delta', 1, table='s_inventory')
    assert value['version'] == 'generator-request-v2'
    assert value['config']['cdc']['schedule'] == frozen.to_dict()['cdc']['schedule']
    assert direct._checked_request(value) == value
    raw['cdc']['schedule'] = {'129': {'intensity': '0'}}
    with pytest.raises(ConfigError):
        direct.request(DataConfig.from_dict(raw), 'metadata', 0)

@pytest.mark.parametrize('kind', ['I', 'U'])
def test_delta_row_is_one_full_image_with_native_text_encoding(kind):
    value = row(kind=kind)
    text = wire('s_inventory', kind, value)
    assert text.startswith(kind + '|') and (not text.startswith('{'))
    assert direct.decode_line('s_inventory', text) == (kind, value)
    assert 'before' not in text and 'after' not in text

def test_decoder_reads_schema_without_copying_registry_or_caching_rows(monkeypatch):
    value = row()
    text = wire('s_inventory', 'U', value)

    def forbidden():
        pytest.fail('Decoding a row must not copy the entire schema registry')
    monkeypatch.setattr(schema, 'table_specs', forbidden)
    (kind, decoded) = direct.decode_line('s_inventory', text)
    assert kind == 'U' and decoded == value
    decoded['invn_qty_on_hand'] = -1
    assert direct.decode_line('s_inventory', text) == ('U', value)

def test_strings_roundtrip_empty_tab_newline_and_unicode():
    value = row('s_warehouse')
    value['wrhs_warehouse_desc'] = '仓库\tline\n\\quote"'
    value['city'] = ''
    value['gmt_offset'] = '1.20'
    assert direct.decode_line('s_warehouse', wire('s_warehouse', 'U', value)) == ('U', value)

@pytest.mark.parametrize('damage', [lambda s: s.rstrip('\n'), lambda s: s.replace('\n', '\r\n'), lambda s: s + '\n', lambda s: s.replace('|', '\t'), lambda s: 'C' + s[1:], lambda s: s.replace('|159|', '|0159|'), lambda s: s.replace('AAAA', '\\q', 1), lambda s: s.replace('AAAA', '\ud800', 1)])
def test_decoder_refuses_corrupt_frames(damage):
    text = damage(wire('s_inventory', 'U', row()))
    with pytest.raises(ValueError):
        direct.decode_line('s_inventory', text)

def test_noncanonical_decimal_is_rejected():
    value = row('s_warehouse')
    value['gmt_offset'] = '1.2'
    with pytest.raises(ValueError):
        direct.decode_line('s_warehouse', wire('s_warehouse', 'U', value))

def test_scd_physical_insert_can_carry_logical_update_or_tombstone():
    for logical in ('U', 'D'):
        value = row('s_item', logical)
        assert direct.decode_line('s_item', wire('s_item', 'I', value)) == ('I', value)
        with pytest.raises(ValueError):
            direct.decode_line('s_item', wire('s_item', 'U', value))

def test_history_only_accepts_initial_audit_but_snapshot_keeps_current_audit():
    value = row(kind='I')
    value['batch_id'] = 0
    assert direct.decode_line('s_inventory', wire('s_inventory', 'D', value, action='history'), action='history') == ('R', value)
    value['batch_id'] = 2
    with pytest.raises(ValueError):
        direct.decode_line('s_inventory', wire('s_inventory', 'D', value, action='history'), action='history')
    assert direct.decode_line('s_inventory', wire('s_inventory', 'D', value, action='snapshot'), action='snapshot') == ('R', value)

def test_request_has_no_host_state_or_jar_dependency():
    first = direct.request(config('first.jar'), 'delta', 2, table='s_inventory', shards=3, shard=1, framing='records')
    second = direct.request(config('different.jar'), 'delta', 2, table='s_inventory', shards=3, shard=1, framing='records')
    assert first == second and first['config']['generate']['jar'] == ''
    assert not set(first) & {'state', 'eligible_orders', 'operation_logs', 'global_sequence', 'baseline_counts', 'horizon'}


def test_metadata_is_not_a_data_stream():
    value = direct.request(config(), 'metadata', 0)
    assert 'table' not in value and 'framing' not in value
    with pytest.raises(ValueError):
        direct.request(config(), 'metadata', 0, table='s_inventory')


def test_inventory_never_accepts_a_delete():
    with pytest.raises(ValueError):
        direct.decode_line('s_inventory', wire('s_inventory', 'D', row(kind='I')))


def test_completion_has_no_business_fields():
    line = direct.encode_row('s_inventory', 0, kind='C', framing='records')
    assert direct.decode_line('s_inventory', line, action='history', framing='records', expected_shard=0) == ('C', 0)
    for damaged in (line.replace('C|0|0|', 'C|0|00|'), line.replace('\\N', '1', 1)):
        with pytest.raises(ValueError):
            direct.decode_line('s_inventory', damaged, action='history', framing='records')
    with pytest.raises(ValueError):
        direct.decode_line('s_inventory', line, action='history')

def test_real_v6_jar_history_metadata_and_wire_cover_all_36_tables():
    from ivmark.data import java
    raw = config('').to_dict()
    raw['example'] = 24
    cfg = DataConfig.from_dict(raw)
    (path, metadata, fingerprint) = java._checked_artifact(cfg, _jar(cfg))
    specs = schema.table_specs()
    tables = {item['table']: item for item in metadata['tables']}
    assert len(tables) == 36 and set(tables) == set(specs)
    assert metadata['model'] == fingerprint['generator_version'] == 'generator-v6'
    assert metadata['return_sampling'] == {'algorithm': 'return-tree-certified-v1', 'probability': '1/10', 'persistent_index': False, 'finite_budget_failures': True}
    for group in ('store_returns', 'catalog_returns', 'web_returns'):
        assert metadata['history_business_counts'][group] == metadata['history_business_counts'][group.replace('returns', 'orders')]
    for table in specs:
        (output, stderr) = java._run_direct(path, cfg, 'history', 0, table=table)
        (snapshot, snapshot_stderr) = java._run_direct(path, cfg, 'snapshot', 0, table=table)
        assert snapshot == output
        rows = [direct.decode_line(table, line + '\n', action='history') for line in output.split('\n')[:-1]]
        assert len(rows) == tables[table]['history_count'] == tables[table]['count']
        for (action, receipt_text) in (('history', stderr), ('snapshot', snapshot_stderr)):
            packet = direct.request(cfg, action, 0, table=table)
            direct.validate_completion(receipt_text, packet, len(rows))
        keys = set()
        for (kind, row_value) in rows:
            assert kind == 'R' and set(row_value) == {c['name'] for c in specs[table]['columns']}
            assert schema.validate_row(table, row_value) == row_value
            key = schema.row_key(table, row_value)
            assert key not in keys
            keys.add(key)
    assert java._inspect(cfg, _jar(cfg))[2] == fingerprint
