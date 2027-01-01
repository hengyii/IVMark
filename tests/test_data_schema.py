# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
"""ODS共享契约测试：标准库即可执行，也兼容pytest收集；不接触远端。"""
from copy import deepcopy
from datetime import date, time
from decimal import Clamped, Decimal, Inexact, ROUND_UP, Rounded, Subnormal, localcontext
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import unittest
from unittest.mock import patch
import pytest
from ivmark.data import schema
from ivmark.data.config import DataConfig
from ivmark.data.model import FK_NULL_ANY, FK_NULL_SCD, clone, foreign_key_contract
from ivmark.data.verify import _foreign_key_errors, verify_snapshot
from ivmark.data.schema import business_key, row_key, table_specs, validate_row

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]
ROOT = Path(__file__).resolve().parents[1]
RESOURCE = schema._SCHEMA_PATH

@lru_cache(maxsize=None)
def generator_columns(domain):
    """仅供协议 fixture：从真实 Java 枚举读取位序，不冒充生成数据。"""
    name = ''.join((part.title() for part in domain.split('_'))) + 'GeneratorColumn.java'
    source = ROOT / 'generator/src/main/java/com/aliyun/odps/ivmark/generator' / name
    columns = tuple(((name.lower(), int(number)) for (name, number) in re.findall('^\\s*([A-Z][A-Z0-9_]*)\\((\\d+),', source.read_text(), re.M)))
    assert columns, domain
    return columns

def native_mask(domain, null_columns=()):
    if domain == 'S_ZIPG':
        assert not null_columns, '独立 ZIP 码表没有随机列'
        return json.dumps({'version': 'named-native-v3', 'table': domain, 'bits': '0', 'first_column_number': 0, 'null_columns': []})
    columns = generator_columns(domain)
    first = columns[0][1]
    assert len(set(null_columns)) == len(null_columns)
    assert set(null_columns) <= {name for (name, number) in columns if 0 <= number - first < 64}
    bits = sum((1 << number - first for (name, number) in columns if name in null_columns))
    return json.dumps({'version': 'named-native-v3', 'table': domain, 'bits': str(bits), 'first_column_number': first, 'null_columns': [name for (name, _) in columns if name in null_columns]})

def sample(table):
    return {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT' else 'x' for c in table_specs()[table]['columns']}

class OdsSchemaTest(unittest.TestCase):

    def test_registry_structure(self):
        specs = table_specs()
        self.assertEqual(len(specs), 36)
        self.assertEqual(sum((s['scd'] for s in specs.values())), 5)
        self.assertEqual(sum((s['kind'] == 'snapshot' for s in specs.values())), 8)
        self.assertEqual(sum((s['kind'] == 'static' for s in specs.values())), 8)
        self.assertEqual({s['group'] for s in specs.values()}, {'store_orders', 'catalog_orders', 'web_orders', 'item', 'store', 'call_center', 'web_site', 'web_page', 'customer', 'customer_address', 'warehouse', 'promotion', 'catalog_page', 'store_returns', 'catalog_returns', 'web_returns', 'inventory', 'static'})
        for (table, spec) in specs.items():
            with self.subTest(table=table):
                names = [c['name'] for c in spec['columns']]
                self.assertEqual(len(names), len(set(names)))
                if table.startswith('s_'):
                    self.assertTrue({'gmt_create', 'gmt_modified', 'batch_id', 'source_sequence', 'op_type', 'source_null_mask'} <= set(names))
                if spec['scd']:
                    self.assertTrue({'source_version', 'effective_from_raw', 'source_valid_to_raw'} <= set(names))
                if spec['kind'] == 'snapshot':
                    self.assertEqual(spec['primary_key'], ['snapshot_id'])
                    self.assertTrue(spec['immutable'])
                self.assertFalse(any(('source' in c for c in spec['columns'])))
                self.assertTrue(schema.explicit_foreign_keys())
        self.assertEqual(specs['s_inventory']['primary_key'], ['invn_warehouse_id', 'invn_item_id', 'invn_date'])
        zip_spec = specs['s_zip_to_gmt']
        self.assertEqual({k: zip_spec[k] for k in ('group', 'kind', 'generator', 'scd', 'immutable', 'include')}, {'group': 'static', 'kind': 'static', 'generator': 'S_ZIPG', 'scd': False, 'immutable': True, 'include': ['audit']})
        self.assertEqual(zip_spec['primary_key'], ['zipg_zip'])
        self.assertEqual(zip_spec['business_key'], ['zipg_zip'])
        self.assertEqual([(c['name'], c['type'], c['nullable']) for c in zip_spec['columns'][:2]], [('zipg_zip', 'STRING', False), ('zipg_gmt_offset', 'BIGINT', False)])
        self.assertFalse(any((fk['target_table'] == 's_zip_to_gmt' for fk in schema.explicit_foreign_keys())))
        specs['s_item']['columns'].clear()
        self.assertTrue(table_specs()['s_item']['columns'])

    def test_minimal_generation_contract_has_no_projection_metadata(self):
        registry = json.loads(RESOURCE.read_text())
        self.assertEqual(registry['schema_version'], 'ods_v2.0')
        self.assertEqual(registry['generation_version'], 'native-row-v4')
        self.assertFalse({'lineage', 'projection_version', 'provenance', 'contract', 'diagnostics'} & registry.keys())
        for spec in table_specs().values():
            for column in spec['columns']:
                self.assertFalse({'source', 'note', 'official_type'} & column.keys())
                if 'generation_role' in column:
                    self.assertEqual(column['generation_role'], 'date')
                    self.assertEqual(column['type'], 'STRING')
        self.assertTrue(schema.explicit_foreign_keys())
        self.assertTrue(schema.temporal_reference_roles())

    def test_date_generation_roles_preserve_the_exact_previous_field_set(self):
        actual = {column['name'] for spec in table_specs().values() for column in spec['columns'] if column.get('generation_role') == 'date'}
        self.assertEqual(actual, {'purc_purchase_date', 'cord_order_date', 'clin_ship_date', 'word_order_date', 'wlin_ship_date', 'stor_closed_date', 'call_open_date', 'call_closed_date', 'wsit_open_date', 'wsit_closed_date', 'wpag_create_date', 'wpag_access_date', 'cpag_start_date', 'cpag_end_date', 'cust_first_shipto_date', 'cust_first_purchase_date', 'cust_last_review_date', 'prom_start_date', 'prom_end_date', 'sret_return_date', 'cret_return_date', 'wret_return_date', 'invn_date'})

    def test_minimal_source_version_supplements_are_preserved(self):
        supplements = []
        for (table, spec) in table_specs().items():
            for column in spec['columns']:
                if column['name'] != 'source_version' and column['name'].startswith('source_') and column['name'].endswith('_version'):
                    supplements.append((table, column['name']))
                    self.assertEqual(column['type'], 'BIGINT')
        self.assertEqual(len(supplements), 15)

    def test_normalization_and_explicit_nulls(self):
        row = sample('s_item')
        row['item_list_price'] = Decimal('12.3')
        row['item_wholesale_cost'] = '-0.00'
        actual = validate_row('s_item', row)
        self.assertEqual(actual['item_list_price'], '12.30')
        self.assertEqual(actual['item_wholesale_cost'], '0.00')
        self.assertIsNone(actual['item_color'])
        self.assertIsInstance(row['item_list_price'], Decimal)
        actual['item_color'] = ''
        self.assertEqual(validate_row('s_item', actual)['item_color'], '')

    def test_integer_strictness(self):
        for value in [True, 1.0, '1', 2 ** 63, -2 ** 63 - 1, None]:
            with self.subTest(value=value):
                row = sample('s_item')
                row['source_version'] = value
                with self.assertRaises(ValueError):
                    validate_row('s_item', row)

    def test_decimal_strictness(self):
        for value in [1.2, 1, True, 'NaN', 'Infinity', Decimal('NaN'), '1e2', '1.001', '100000.00', '１２.３', '١٢.٣']:
            with self.subTest(value=value):
                row = sample('s_item')
                row['item_list_price'] = value
                with self.assertRaises(ValueError):
                    validate_row('s_item', row)

    def test_decimal_bound_does_not_use_callers_precision(self):
        row = sample('s_item')
        row['item_list_price'] = '99999.99'
        with localcontext() as context:
            context.prec = 2
            self.assertEqual(validate_row('s_item', row)['item_list_price'], '99999.99')
        row['item_list_price'] = '100000.00'
        with self.assertRaises(ValueError):
            validate_row('s_item', row)

    def test_decimal_exact_high_precision_and_trailing_zeros(self):
        cases = [
            ('DECIMAL(38,2)', '9' * 36 + '.99' + '0' * 100, '9' * 36 + '.99'),
            ('DECIMAL(38,0)', '9' * 38 + '.' + '0' * 100, '9' * 38),
            ('DECIMAL(38,38)', '.' + '9' * 38 + '0' * 100, '0.' + '9' * 38),
            ('DECIMAL(38,2)', '-0.' + '0' * 100, '0.00'),
            ('DECIMAL(38,0)', '-0.' + '0' * 100, '0'),
        ]
        for kind, text, expected in cases:
            column = {'name': 'amount', 'type': kind, 'nullable': False}
            for value in (text, Decimal(text)):
                with self.subTest(kind=kind, value=value):
                    actual = schema._normalize('test', column, value)
                    self.assertIs(type(actual), str)
                    self.assertEqual(actual, expected)

    def test_decimal_high_precision_bounds_and_scale(self):
        cases = [
            ('DECIMAL(38,2)', '1' + '0' * 36, 'decimal 非有限值或溢出'),
            ('DECIMAL(38,2)', '-1' + '0' * 36, 'decimal 非有限值或溢出'),
            ('DECIMAL(38,0)', '1' + '0' * 38, 'decimal 非有限值或溢出'),
            ('DECIMAL(38,2)', '9' * 36 + '.991', 'decimal 不能舍入'),
            ('DECIMAL(38,38)', '0.' + '0' * 38 + '1', 'decimal 不能舍入'),
            ('DECIMAL(38,2)', Decimal('sNaN'), 'decimal 非有限值或溢出'),
            ('DECIMAL(38,2)', Decimal('-Infinity'), 'decimal 非有限值或溢出'),
        ]
        for kind, value, message in cases:
            column = {'name': 'amount', 'type': kind, 'nullable': False}
            with self.subTest(kind=kind, value=value):
                with self.assertRaisesRegex(ValueError, '^test.amount: ' + message + '$'):
                    schema._normalize('test', column, value)

    def test_decimal_metadata_is_independent_of_callers_context(self):
        column = {'name': 'amount', 'type': 'DECIMAL(38,2)', 'nullable': False}
        schema._decimal_metadata.cache_clear()
        try:
            with localcontext() as context:
                context.prec = 2
                context.rounding = ROUND_UP
                context.Emin, context.Emax, context.clamp = -50, 50, 1
                context.traps[Inexact] = context.traps[Rounded] = False
                context.clear_flags()
                before = str(context)
                for _ in range(2):  # Both cold and warm metadata caches.
                    self.assertEqual(schema._normalize('test', column, '9' * 36 + '.9900'),
                                     '9' * 36 + '.99')
                    self.assertEqual(schema._normalize('test', column, '-0.0000'), '0.00')
                    self.assertEqual(str(context), before)
            with localcontext() as context:
                context.prec = 3
                context.traps[Inexact] = context.traps[Rounded] = True
                context.clear_flags()
                before = str(context)
                self.assertEqual(schema._normalize('test', column, '9' * 36 + '.99'),
                                 '9' * 36 + '.99')
                for signal, value in ((Rounded, '1.2300'), (Inexact, '1.231')):
                    with self.assertRaises(signal):
                        schema._normalize('test', column, value)
                    self.assertEqual(str(context), before)
        finally:
            schema._decimal_metadata.cache_clear()

    def test_decimal_metadata_preserves_exponent_traps(self):
        column = {'name': 'amount', 'type': 'DECIMAL(7,2)', 'nullable': False}
        try:
            for signal, limits in ((Subnormal, {'Emin': 0}),
                                   (Clamped, {'Emax': 0, 'clamp': 1})):
                schema._decimal_metadata.cache_clear()
                with self.subTest(signal=signal), localcontext() as context:
                    for name, value in limits.items():
                        setattr(context, name, value)
                    context.traps[signal] = True
                    context.clear_flags()
                    before = str(context)
                    for _ in range(2):
                        with self.assertRaises(signal):
                            schema._normalize('test', column, '0.00')
                        self.assertEqual(str(context), before)
        finally:
            schema._decimal_metadata.cache_clear()

    def test_decimal_metadata_cache_tracks_type_not_schema_column(self):
        column = {'name': 'amount', 'type': 'DECIMAL(7,2)', 'nullable': False}
        specs = {'test': {'columns': [column]}}
        schema._decimal_metadata.cache_clear()
        try:
            with patch.object(schema, '_specs', return_value=specs), \
                    patch.object(schema, '_DECIMAL', wraps=schema._DECIMAL) as pattern:
                for _ in range(2):
                    self.assertEqual(validate_row('test', {'amount': '1.20'}), {'amount': '1.20'})
                self.assertEqual(pattern.fullmatch.call_count, 1)
                column['type'] = 'DECIMAL(3,1)'
                self.assertEqual(validate_row('test', {'amount': '1.20'}), {'amount': '1.2'})
                with self.assertRaisesRegex(ValueError, 'decimal 非有限值或溢出'):
                    validate_row('test', {'amount': '100'})
                self.assertEqual(pattern.fullmatch.call_count, 2)
                column['type'] = 'FLOAT'
                with self.assertRaisesRegex(ValueError, '^test.amount: 不支持类型 FLOAT$'):
                    validate_row('test', {'amount': '1.20'})
            for scale in range(33):
                schema._decimal_metadata(f'DECIMAL(38,{scale})')
            info = schema._decimal_metadata.cache_info()
            self.assertEqual(info.maxsize, 32)
            self.assertEqual(info.currsize, 32)
        finally:
            schema._decimal_metadata.cache_clear()

    def test_missing_unknown_and_bad_strings(self):
        row = sample('s_item')
        del row['item_color']
        with self.assertRaisesRegex(ValueError, '缺少列'):
            validate_row('s_item', row)
        row = sample('s_item')
        row['extra'] = ''
        with self.assertRaisesRegex(ValueError, '未知列'):
            validate_row('s_item', row)
        for bad in (1, b'hello', '\ud800'):
            row = sample('s_item')
            row['item_color'] = bad
            with self.assertRaises(ValueError):
                validate_row('s_item', row)
        with self.assertRaises(ValueError):
            validate_row('missing', {})
        with self.assertRaises(ValueError):
            validate_row('s_item', [])

    def test_keys_are_canonical_and_preserve_versions(self):
        row = {'item_item_id': '中|文"\\\n', 'source_version': 2}
        self.assertEqual(json.loads(row_key('s_item', row)), [row['item_item_id'], 2])
        self.assertEqual(json.loads(business_key('s_item', row)), [row['item_item_id']])
        self.assertEqual(row_key('s_item', dict(reversed(list(row.items())))), row_key('s_item', row))
        with self.assertRaises(ValueError):
            row_key('s_item', {'item_item_id': 'x'})
        for bad in ('2', True, 2.0):
            with self.assertRaises(ValueError):
                row_key('s_item', {'item_item_id': 'x', 'source_version': bad})

    def test_java_history_dat_contract(self):
        from ivmark.data import java, codec as direct
        from ivmark.data.config import DataConfig
        from ivmark.data.model import canonical
        jar = os.environ.get('ODS_TEST_JAR', str(JAR))
        self.assertTrue(Path(jar).is_file(), '需要构建后的本地 ODS JAR，不跳过或下载')
        for scale in (1, 10, 100):
            with self.subTest(scale=scale):
                cfg = _data_config({'version': 'benchmark-data-v1', 'scale': scale, 'seed': 42, 'example': 1}, jar=jar)
                packet = direct.request(cfg, 'metadata', 0)
                metadata = json.loads(subprocess.run(['java', '-jar', jar, 'metadata', '--input', '-'], input=canonical(packet), check=True, capture_output=True, text=True, timeout=120).stdout)
                self.assertEqual(metadata['model'], 'generator-v6')
                self.assertFalse(metadata['metadata_generates_rows'])
                self.assertEqual(metadata['schema_sha256'], hashlib.sha256(RESOURCE.read_bytes()).hexdigest())
                self.assertEqual(metadata['generation_version'], 'native-row-v4')
                self.assertEqual(metadata['schema_version'], 'ods_v2.0')
                data = {}
                for item in metadata['tables']:
                    table = item['table']
                    packet = direct.request(cfg, 'history', 0, table=table)
                    result = subprocess.run(['java', '-jar', jar, 'history', '--input', '-'], input=canonical(packet), check=True, capture_output=True, text=True, timeout=120)
                    (rows, keys) = ([], set())
                    for text in result.stdout.split('\n')[:-1]:
                        (kind, value) = direct.decode_line(table, text + '\n', action='history')
                        self.assertEqual(kind, 'R')
                        self.assertEqual(value, validate_row(table, value))
                        key = row_key(table, value)
                        self.assertNotIn(key, keys)
                        keys.add(key)
                        rows.append(value)
                    complete = direct.validate_completion(result.stderr, packet, len(rows))
                    self.assertEqual(complete['physical_count'], item['history_count'])
                    self.assertEqual(complete['physical_count'], item['count'])
                    data[table] = rows
                self.assertEqual(set(data), set(table_specs()))
                self.assertEqual(len(data['time_dim']), 86400)
                self.assertEqual(verify_snapshot(data, temporal=True), [])
                for channel in ('store', 'catalog', 'web'):
                    counts = metadata['history_business_counts']
                    self.assertEqual(counts[channel + '_returns'], counts[channel + '_orders'])

    def test_java_rejects_retired_native_flags(self):
        jar = os.environ.get('ODS_TEST_JAR', str(JAR))
        self.assertTrue(Path(jar).is_file(), '需要构建后的本地 ODS JAR，不跳过或下载')
        for args in (['--ods'], ['--ods-closed-sample'], ['--ods-metadata'], ['--delta', '--ods-state', '-'], ['baseline', '--input', '-']):
            result = subprocess.run(['java', '-jar', jar, *args], input='{}', capture_output=True, text=True, timeout=120)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, '')
            self.assertTrue(result.stderr)

def fk(source='s_catalog_order_lineitem', columns=None, target='s_catalog_page', keys=None, encoding='identity'):
    return {'source_table': source, 'columns': columns or ['clin_catalog_number', 'clin_catalog_page_number'], 'target_table': target, 'target_columns': keys or ['cpag_catalog_number', 'cpag_catalog_page_number'], 'encoding': encoding, 'null_policy': '任意分量空则无关联；非空必须存在'}

@pytest.mark.parametrize('change', [lambda f: f.update(columns=[]), lambda f: f.update(target_table='unknown'), lambda f: f.update(columns=['missing']), lambda f: f.update(target_columns=['cpag_catalog_number']), lambda f: f.update(encoding='guess'), lambda f: f.update(encoding='date'), lambda f: f.update(null_policy='ignore'), lambda f: f.update(extra=True)])
def test_explicit_fk_structure_fails_closed(change):
    declaration = fk()
    change(declaration)
    with pytest.raises(ValueError):
        schema._validate_foreign_keys([declaration], table_specs())

def test_explicit_fk_required_coverage_and_no_duplicates():
    declarations = json.loads(RESOURCE.read_bytes())['foreign_keys']
    expanded = schema._validate_foreign_keys(declarations, table_specs(), complete=True)
    assert schema._validate_foreign_keys(expanded, table_specs(), complete=True) == expanded
    for index in range(len(expanded)):
        with pytest.raises(ValueError, match='缺少必要关联'):
            schema._validate_foreign_keys(expanded[:index] + expanded[index + 1:], table_specs(), complete=True)
    for bad in ([], declarations + [declarations[0]], expanded + [expanded[0]]):
        with pytest.raises(ValueError):
            schema._validate_foreign_keys(bad, table_specs(), complete=True)

def test_grouped_fk_expansion_matches_java_order_without_projection(monkeypatch):
    from ivmark.data import model
    declarations = json.loads(RESOURCE.read_bytes())['foreign_keys']
    original = deepcopy(declarations)
    specs = table_specs()
    for spec in specs.values():
        for column in spec['columns']:
            column.pop('source', None)
    assert not hasattr(model, '_legacy_foreign_key_contract')
    expected = [{'source_table': source, 'columns': columns, 'target_table': group['target_table'], 'target_columns': group['target_columns'], 'encoding': group['encoding'], 'null_policy': FK_NULL_SCD if 'source_version' in group['target_columns'] else FK_NULL_ANY} for group in declarations for (source, groups) in group['references'].items() for columns in groups]
    actual = schema._validate_foreign_keys(declarations, specs, complete=True)
    assert actual == expected == clone(schema.explicit_foreign_keys()) == foreign_key_contract(specs)
    assert len(actual) == 127 and sum((f['null_policy'] == FK_NULL_SCD for f in actual)) == 16
    assert declarations == original
    actual[0]['columns'].append('changed')
    actual[0]['target_columns'].append('changed')
    assert declarations == original and foreign_key_contract(specs) == expected
    with pytest.raises(TypeError):
        schema.explicit_foreign_keys()[0]['encoding'] = 'changed'

@pytest.mark.parametrize('change', [lambda g: g.update(references=None), lambda g: g.update(references=[]), lambda g: g.update(references={}), lambda g: g.update(references={'s_purchase': []}), lambda g: g.update(references={'s_purchase': 'purc_customer_id'}), lambda g: g.update(references={'s_purchase': ['purc_customer_id']}), lambda g: g.update(references={'s_purchase': [[]]}), lambda g: g.update(references={'missing': [['purc_customer_id']]}), lambda g: g.update(references={'s_purchase': [['missing']]}), lambda g: g.update(references={'s_purchase': [['purc_customer_id', 'purc_customer_id']]}), lambda g: g.update(references={'s_purchase': [['purc_customer_id'], ['purc_customer_id']]}), lambda g: g.update(target_table=[]), lambda g: g.update(target_columns=[]), lambda g: g.update(target_columns='cust_customer_id'), lambda g: g.update(target_columns=[{}]), lambda g: g.update(target_columns=['cust_customer_id', 'cust_customer_id']), lambda g: g.update(encoding=[]), lambda g: g.update(encoding='integer'), lambda g: g.update(null_policy=FK_NULL_ANY), lambda g: g.update(source_table='s_purchase')])
def test_grouped_fk_malformed_declaration_fails_closed(change):
    declaration = deepcopy(json.loads(RESOURCE.read_bytes())['foreign_keys'][0])
    change(declaration)
    with pytest.raises(ValueError):
        schema._validate_foreign_keys([declaration], table_specs())

def test_grouped_fk_rejects_mixed_shapes_duplicate_json_keys_and_weakened_scd():
    groups = json.loads(RESOURCE.read_bytes())['foreign_keys']
    declarations = schema._validate_foreign_keys(groups, table_specs(), complete=True)
    for mixed in ([groups[0], declarations[0]], [declarations[0], groups[0]]):
        with pytest.raises(ValueError):
            schema._validate_foreign_keys(mixed, table_specs())
    with pytest.raises(ValueError, match='重复的键'):
        json.loads('{"references":{"s_purchase":[],"s_purchase":[]}}', object_pairs_hook=schema._unique_object)
    index = next((i for (i, f) in enumerate(declarations) if f['null_policy'] == FK_NULL_SCD))
    for mode in ('null_policy', 'single', 'split', 'extra_nullable'):
        bad = deepcopy(declarations)
        if mode == 'null_policy':
            bad[index]['null_policy'] = FK_NULL_ANY
        elif mode in ('single', 'split'):
            version = {**bad[index], 'columns': bad[index]['columns'][1:], 'target_columns': ['source_version']}
            bad[index]['columns'] = bad[index]['columns'][:1]
            bad[index]['target_columns'] = bad[index]['target_columns'][:1]
            bad[index]['null_policy'] = FK_NULL_ANY
            if mode == 'split':
                bad.append(version)
        else:
            bad[0]['columns'].append('purc_comment')
            bad[0]['target_columns'].append('cust_last_name')
        with pytest.raises(ValueError, match='foreign_keys'):
            schema._validate_foreign_keys(bad, table_specs(), complete=True)

@pytest.mark.parametrize('missing', [None, []])
def test_native_registry_cannot_omit_fk(tmp_path, monkeypatch, missing):
    registry = json.loads(RESOURCE.read_bytes())
    assert registry['schema_version'] == 'ods_v2.0'
    registry.pop('foreign_keys', None)
    if missing is not None:
        registry['foreign_keys'] = missing
    path = tmp_path / 'schema.json'
    path.write_text(json.dumps(registry), encoding='utf-8')
    monkeypatch.setattr(schema, '_SCHEMA_PATH', path)
    schema.explicit_foreign_keys.cache_clear()
    try:
        with pytest.raises(ValueError, match='foreign_keys|fields'):
            schema.explicit_foreign_keys()
    finally:
        schema.explicit_foreign_keys.cache_clear()

def test_explicit_composite_fk_does_not_accept_cross_product_or_empty_target():
    declaration = fk()
    state = {'s_catalog_order_lineitem': [{'clin_catalog_number': 1, 'clin_catalog_page_number': 2}], 's_catalog_page': [{'cpag_catalog_number': 1, 'cpag_catalog_page_number': 1}, {'cpag_catalog_number': 2, 'cpag_catalog_page_number': 2}]}
    original = clone(state)
    assert _foreign_key_errors(state, [declaration])
    assert state == original
    state['s_catalog_page'].append({'cpag_catalog_number': 1, 'cpag_catalog_page_number': 2})
    assert _foreign_key_errors(state, [declaration]) == []
    state['s_catalog_page'] = []
    assert _foreign_key_errors(state, [declaration])

@pytest.mark.parametrize('encoding,column,target,key,value,normalized', [('date', 'purc_purchase_date', 'date_dim', 'd_date_sk', '2003-04-01', date(2003, 4, 1).toordinal() + 1721425), ('clock', 'sret_return_time', 'time_dim', 't_time_sk', '01:00:00', 3600), ('integer', 'sret_purchase_id', 's_purchase', 'purc_purchase_id', '1', 1)])
def test_explicit_encoded_fk_is_independent(encoding, column, target, key, value, normalized):
    source = 's_purchase' if encoding == 'date' else 's_store_returns'
    declaration = fk(source, [column], target, [key], encoding)
    state = {source: [{column: value}], target: [{key: normalized}]}
    assert _foreign_key_errors(state, [declaration]) == []
    state[target] = []
    assert _foreign_key_errors(state, [declaration])
    state[source][0][column] = None
    assert _foreign_key_errors(state, [declaration]) == []

def test_temporal_roles_cover_every_declared_scd_reference():
    roles = schema.temporal_reference_roles()
    specs = table_specs()
    expected = {(fk['source_table'], fk['columns'][0]) for fk in schema.explicit_foreign_keys() if specs[fk['target_table']].get('scd')}
    actual = {(table, column) for (table, fields) in roles.items() for column in fields}
    assert actual == expected
    assert {role for fields in roles.values() for role in fields.values()} == {'EVENT', 'SALE_LINE', 'SALE_HEAD', 'IDENTITY_ONLY'}
    assert roles['s_store_returns']['sret_item_id'] == 'SALE_LINE'
    assert roles['s_store_returns']['sret_store_id'] == 'EVENT'
if __name__ == '__main__':
    unittest.main()
