# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Pure stream receipts and independent source contracts; no platform SQL."""
from __future__ import annotations

import os
from copy import deepcopy
from pathlib import Path

import pytest

from ivmark.data import codec, java, schema
from ivmark.data.config import DataConfig
from ivmark.data.verify import verify_snapshot

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))

@pytest.mark.parametrize('rows', [[], [[0, 0, None, 0]], [[1, 1, 2, 0]], [[1, 2, 1, 0]], [[1, 1, 1, 1]], [[True, 1, 1, 0]], [[1, 1, 1.0, 0]]])
def test_typed_stream_rejects_incomplete_or_invalid_receipts(rows):
    with pytest.raises(ValueError, match='TABLE_STREAM_RECEIPT'):
        codec.table_stream_count(rows)

def test_typed_stream_counts_remain_exact():
    assert codec.table_stream_count([[0, 1, 0, 0]]) == 0
    assert codec.table_stream_count([[123, 1, 123, 0]]) == 123
    assert codec.table_stream_count([[123, 8, 123, 0]], shards=8) == 123
    with pytest.raises(ValueError):
        codec.table_stream_count([[123, 1, 123, 0]], shards=8)


@pytest.mark.parametrize('bad', ['empty', 'too_many', 'duplicate', 'empty_name', 'nonstring_name'])
def test_batch_contract_rejects_invalid_check_sets(batch, bad):
    if bad == 'empty': batch = []
    elif bad == 'too_many': batch = [{**batch[0], 'name': str(i)} for i in range(9)]
    elif bad == 'duplicate': batch[1]['name'] = batch[0]['name']
    else: batch[0]['name'] = '' if bad == 'empty_name' else []
    with pytest.raises(ValueError, match='ADMISSION_BATCH'):
        codec.check_batch_values(batch, [])


@pytest.fixture(scope='module')
def sources():
    return java.local_history(DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1, 'example': 12}), JAR)

@pytest.fixture
def batch():
    return [{'name': name} for name in ('required', 'pk', 'count')]

def test_batch_values_restore_order_and_preserve_nonzero_counts(batch):
    rows = [(check['name'], value) for (check, value) in zip(batch, (0, 7, 2))][::-1]
    before = deepcopy((batch, rows))
    values = codec.check_batch_values(batch, rows)
    assert list(values.items()) == [(check['name'], value) for (check, value) in zip(batch, (0, 7, 2))]
    assert (batch, rows) == before

@pytest.mark.parametrize('bad', ['duplicate', 'extra_duplicate', 'unknown', 'missing', 'empty', 'negative', 'bool', 'float', 'string', 'null', 'one_column', 'three_columns', 'scalar_row', 'string_row', 'mapping_row', 'nested_rows', 'invalid_name'])
def test_batch_values_reject_malformed_results(batch, bad):
    rows = [[check['name'], 0] for check in batch]
    if bad == 'duplicate':
        rows[1] = rows[0][:]
    elif bad == 'extra_duplicate':
        rows.append(rows[0][:])
    elif bad == 'unknown':
        rows[0][0] = 'unknown/check'
    elif bad == 'missing':
        rows.pop()
    elif bad == 'empty':
        rows.clear()
    elif bad in ('negative', 'bool', 'float', 'string', 'null'):
        rows[0][1] = {'negative': -1, 'bool': True, 'float': 0.0, 'string': '0', 'null': None}[bad]
    elif bad == 'one_column':
        rows[0].pop()
    elif bad == 'three_columns':
        rows[0].append(0)
    elif bad == 'scalar_row':
        rows[0] = None
    elif bad == 'string_row':
        rows[0] = 'ab'
    elif bad == 'mapping_row':
        rows[0] = {'name': batch[0]['name'], 'value': 0}
    elif bad == 'nested_rows':
        rows = [rows[:2], rows[2]]
    else:
        rows[0][0] = []
    with pytest.raises(ValueError, match='ADMISSION_BATCH_RESULT'):
        codec.check_batch_values(batch, rows)

def test_independent_python_amount_check_rejects_actual_history_corruption(sources):
    table = next((table for (table, rows) in sources.items() if schema.table_specs()[table]['kind'] == 'return' and rows))
    row = sources[table][0]
    amount = next((name for name in row if name.endswith('_return_amt')))
    quantity = next((name for name in row if name.endswith('_return_qty')))
    original = deepcopy(row)
    broken = {table: list(rows) for (table, rows) in sources.items()}
    broken[table][0] = {**row, amount: '0.01', quantity: 99999}
    errors = verify_snapshot(broken, temporal=False)
    assert any(('退货数量超限' in error for error in errors))
    assert any(('退货金额' in error for error in errors))
    assert row == original

def test_typed_decode_preserves_null_empty_and_literal_null(sources):
    row = deepcopy(sources['s_warehouse'][0])
    row.update(wrhs_warehouse_desc='null', wrhs_warehouse_sq_ft=None, street_name='', city="A'B\\C")
    encoded = codec.encode_row('s_warehouse', row)
    (kind, actual) = codec.decode_line('s_warehouse', encoded, action='history')
    assert kind == 'R' and actual == row
