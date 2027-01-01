# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""DAT golden bytes and pure framing contracts; no platform SQL or aliases."""
from __future__ import annotations

import pytest
from ivmark.data import codec, schema
from ivmark.data.config import DataConfig
from ivmark.data.model import canonical, digest

def config():
    return DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})

def row(table='s_warehouse', *, batch=0, op='I'):
    value = {c['name']: None if c['nullable'] else 1 if c['type'] == 'BIGINT' else '0.00' if c['type'].startswith('DECIMAL') else 'value' for c in schema._spec(table)['columns']}
    if 'batch_id' in value:
        value.update(batch_id=batch, op_type=op, gmt_create='2003-03-31T00:00:00', gmt_modified='2003-03-31T00:00:00', source_sequence=1, source_null_mask='{"version":"named-native-v3","table":"WAREHOUSE","bits":"0","first_column_number":0,"null_columns":[]}')
    return value

@pytest.mark.parametrize('text,encoded', [(None, '\\N'), ('', ''), ('-', '-'), ('null', 'null'), ('NULL', 'NULL'), ('\\N', '\\\\N'), ('\\n', '\\\\n'), ('\\p', '\\\\p'), ('|', '\\p'), ('\t\r\n', '\\t\\r\\n'), ('\\\\', '\\\\\\\\'), ('中文𠀀', '中文𠀀'), (' \'quote" , ', ' \'quote" , '), ('A|B\\n\n', 'A\\pB\\\\n\\n'), ('a\u2028b\u2029c', 'a\u2028b\u2029c')])
def test_exact_golden_string_bytes(text, encoded):
    value = row()
    value['wrhs_warehouse_desc'] = text
    line = codec.encode_row('s_warehouse', value)
    assert line.split('|')[1] == encoded
    assert line.endswith('|\n') and '\t' not in line and ('\r' not in line)
    assert codec.decode_line('s_warehouse', line.encode('utf-8'), action='history') == ('R', value)

@pytest.mark.parametrize('table', list(schema.table_specs()))
@pytest.mark.parametrize('action,framing', [('history', 'none'), ('snapshot', 'none'), ('history', 'records'), ('delta', 'records'), ('delta', 'none')])
def test_all_schema_columns_roundtrip_without_business_generation(table, action, framing):
    value = row(table, batch=1 if action == 'delta' else 0)
    line = codec.encode_row(table, value, action=action, kind='I' if action == 'delta' else 'R', framing=framing, shard=7 if framing == 'records' else 0)
    kind = 'I' if action == 'delta' else 'R'
    assert codec.decode_line(table, line, action=action, framing=framing, expected_shard=7 if framing == 'records' else None) == (kind, value)
    assert len(line[:-2].split('|')) == len(value) + (3 if framing == 'records' else 1 if action == 'delta' else 0)

@pytest.mark.parametrize('bad', ['\x00', '\x01', '\x08', '\x0b', '\x0c', '\x1f', '\x7f', '\x85', '\x9f', '\ud800', '\udfff'])
def test_unrepresentable_controls_and_surrogates_fail(bad):
    value = row()
    value['wrhs_warehouse_desc'] = bad
    with pytest.raises(ValueError):
        codec.encode_row('s_warehouse', value)
    valid = codec.encode_row('s_warehouse', row())
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', valid.replace('|\\N|', '|' + bad + '|', 1), action='history')

@pytest.mark.parametrize('bad', ['\\q', '\\a', '\\', 'x\\N', '\\u1234', '\\x00', '\\|', '\t'])
def test_unknown_or_raw_escapes_fail(bad):
    line = codec.encode_row('s_warehouse', row()).replace('|\\N|', '|' + bad + '|', 1)
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', line, action='history')

def _legacy_decode_string(cell):
    try:
        cell.encode('utf-8', errors='strict')
    except UnicodeError:
        raise ValueError('Malformed UTF-8 / surrogate in DAT string') from None
    if any((ord(c) < 32 and c not in '\t\r\n') or 127 <= ord(c) <= 159 for c in cell):
        raise ValueError('Unsupported control character in DAT string')
    if any(c in cell for c in '\t\r\n'):
        raise ValueError('Raw control character in DAT cell')
    unescapes = {'\\': '\\', 'p': '|', 'n': '\n', 'r': '\r', 't': '\t'}
    result, index = [], 0
    while index < len(cell):
        character = cell[index]
        if character == '\\':
            index += 1
            if index == len(cell) or cell[index] not in unescapes:
                raise ValueError('Unknown or incomplete DAT escape')
            character = unescapes[cell[index]]
        result.append(character)
        index += 1
    return ''.join(result)


@pytest.mark.parametrize('codepoint', [*range(160), 0xa0, 0xa1, 0x7ff, 0x800,
                                      0x1680, 0x180e, 0x2000, 0x200a, 0x200b,
                                      0x2028, 0x2029, 0x202f, 0x205f, 0x3000,
                                      0xd7ff, 0xd800, 0xdbff, 0xdc00, 0xdfff,
                                      0xe000, 0xfffd, 0xfffe, 0xffff, 0x10000, 0x10ffff])
@pytest.mark.parametrize('prefix', ['left', r'left\p\n'])
def test_decode_string_matches_legacy_control_and_unicode_semantics(codepoint, prefix):
    cell = prefix + chr(codepoint) + 'right'
    try:
        expected = _legacy_decode_string(cell)
    except ValueError as error:
        with pytest.raises(ValueError, match=f'^{error}$'):
            codec._decode_string(cell)
    else:
        assert codec._decode_string(cell) == expected


@pytest.mark.parametrize('raw', ['\t', '\r', '\n'])
@pytest.mark.parametrize('prefix', ['left', r'left\p\n'])
def test_decode_string_rejects_raw_tab_cr_lf_before_fastpath(raw, prefix):
    with pytest.raises(ValueError, match='^Raw control character in DAT cell$'):
        codec._decode_string(prefix + raw + 'right')


@pytest.mark.parametrize('cell,expected', [
    (r'start\p\t\r\n\\end', 'start|\t\r\n\\end'),
    (r'\\n\p\\N\t', '\\n|\\N\t'),
    (r'\p\\\n', '|\\\n'),
    (r'ends\\', 'ends\\'),
    (r'\p\n\q\t', None),
    (r'\q\p\n', None),
    (r'\\\q', None),
    (r'\n\N', None),
    ('prefix\\p\\n\\', None),
])
def test_decode_string_mixed_known_unknown_and_trailing_escapes(cell, expected):
    if expected is None:
        with pytest.raises(ValueError, match='^Unknown or incomplete DAT escape$'):
            codec._decode_string(cell)
    else:
        assert codec._decode_string(cell) == expected


@pytest.mark.parametrize('text', ['plain ASCII', 'null', 'NULL', '-', '中文𠀀',
                                  '\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000',
                                  '\ud7ff\ue000\uffff\U0010ffff'])
def test_decode_string_no_escape_fastpath_preserves_identity_and_row_values(text):
    cell = ''.join(('left ', text, ' right'))
    assert codec._decode_string(cell) is cell
    value = row()
    value['wrhs_warehouse_desc'] = cell
    line = codec.encode_row('s_warehouse', value)
    assert line.split('|')[1] == cell
    assert codec.decode_line('s_warehouse', line.encode('utf-8'), action='history') == ('R', value)


@pytest.mark.parametrize('damage', [lambda s: s[:-1], lambda s: s[:-2] + '\n', lambda s: s + '\n', lambda s: s.replace('\n', '\r\n'), lambda s: '\ufeff' + s, lambda s: s.replace('|', '||', 1), lambda s: s.encode() + b'\xff'])
def test_strict_physical_line_structure(damage):
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', damage(codec.encode_row('s_warehouse', row())), action='history')

@pytest.mark.parametrize('number', [-(1 << 63), -1, 0, (1 << 63) - 1])
def test_exact_integer_and_decimal_row_values(number):
    value = row()
    value.update(wrhs_warehouse_sq_ft=number, gmt_offset='-1.20')
    line = codec.encode_row('s_warehouse', value)
    assert codec.decode_line('s_warehouse', line, action='history') == ('R', value)
    for bad in ('01', '+1', '-0', '9223372036854775808', '-9223372036854775809', '１'):
        cells = line[:-2].split('|')
        cells[2] = bad
        with pytest.raises(ValueError):
            codec.decode_line('s_warehouse', '|'.join(cells) + '|\n', action='history')

def test_empty_and_null_at_end_are_distinct(monkeypatch):
    spec = {'columns': [{'name': 'text', 'type': 'STRING', 'nullable': True}]}
    monkeypatch.setattr(schema, '_spec', lambda _: spec)
    for (value, line) in [('', '|\n'), (None, '\\N|\n'), ('\\N', '\\\\N|\n')]:
        assert codec.encode_row('single', {'text': value}) == line
        assert codec.decode_line('single', line, action='history') == ('R', {'text': value})

def test_byte_limit_is_utf8_encoded_size_not_characters():
    value = row()
    base = codec.encode_row('s_warehouse', {**value, 'wrhs_warehouse_desc': ''})
    remaining = codec.MAX_LINE_BYTES - len(base.encode())
    value['wrhs_warehouse_desc'] = '中' * (remaining // 3) + 'a' * (remaining % 3)
    line = codec.encode_row('s_warehouse', value)
    assert len(line.encode()) == codec.MAX_LINE_BYTES
    assert codec.decode_line('s_warehouse', line, action='history') == ('R', value)
    with pytest.raises(ValueError, match='1 MiB'):
        codec.encode_row('s_warehouse', {**value, 'wrhs_warehouse_desc': value['wrhs_warehouse_desc'] + 'a'})
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', 'a' + line, action='history')

@pytest.mark.parametrize('action', ['history', 'snapshot', 'delta'])
def test_records_completion_is_the_same_for_every_action(action):
    line = codec.encode_row('s_warehouse', 0, action=action, framing='records', kind='C', shard=7)
    assert line.startswith('C|7|0|') and set(line[:-2].split('|')[3:]) == {'\\N'}
    assert codec.decode_line('s_warehouse', line, action=action, framing='records', expected_shard=7) == ('C', 0)
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', line, action=action, framing='none')
    for broken in (line.replace('C|7|0|', 'C|7|00|'), line.replace('C|7|0|', 'C|7|-1|'), line.replace('\\N', '', 1), line.replace('C|7|', 'C|128|')):
        with pytest.raises(ValueError):
            codec.decode_line('s_warehouse', broken, action=action, framing='records')
    with pytest.raises(ValueError, match='shard'):
        codec.decode_line('s_warehouse', line, action=action, framing='records', expected_shard=8)

def test_data_count_null_and_expected_shard_strictness():
    line = codec.encode_row('s_warehouse', row(), framing='records', shard=4)
    for broken in (line.replace('R|4|\\N|', 'R|4|0|'), line.replace('R|4|', 'R|04|'), line.replace('R|4|', 'D|4|')):
        with pytest.raises(ValueError):
            codec.decode_line('s_warehouse', broken, action='history', framing='records')
    for shard in (True, '4', 128):
        with pytest.raises(ValueError):
            codec.decode_line('s_warehouse', line, action='history', framing='records', expected_shard=shard)
    with pytest.raises(ValueError):
        codec.decode_line('s_warehouse', codec.encode_row('s_warehouse', row()), action='history', expected_shard=0)

@pytest.mark.parametrize('action,framing', [('history', 'records'), ('snapshot', 'records'),
                                            ('delta', 'records'), ('delta', 'none')])
@pytest.mark.parametrize('symbol', ['X', '', 'i', 'RANDOM', '0'])
def test_unknown_output_symbols_are_explicitly_rejected(action, framing, symbol):
    value = row(batch=1 if action == 'delta' else 0)
    line = codec.encode_row('s_warehouse', value, action=action, framing=framing,
                            kind='I' if action == 'delta' else 'R')
    line = symbol + line[line.index('|'):]
    with pytest.raises(ValueError, match='operation|kind'):
        codec.decode_line('s_warehouse', line, action=action, framing=framing)


def test_request_framing_and_metadata_boundaries():
    cfg = config()
    packet = codec.request(cfg, 'history', 0, table='s_warehouse')
    assert packet['framing'] == 'none' and packet['version'] == 'generator-request-v2'
    for mutation in ({'version': 'generator-request-v1'}, {'framing': 'auto'}):
        with pytest.raises(ValueError):
            codec._checked_request({**packet, **mutation})
    packet.pop('framing')
    with pytest.raises(ValueError):
        codec._checked_request(packet)
    metadata = codec.request(cfg, 'metadata', 0)
    assert 'framing' not in metadata
    with pytest.raises(ValueError):
        codec._checked_request({**metadata, 'framing': 'none'})
    with pytest.raises(ValueError):
        codec.request(cfg, 'metadata', 0, framing='records')


@pytest.mark.parametrize('action,batch', [('history', 0), ('snapshot', 2), ('delta', 2)])
@pytest.mark.parametrize('framing', ['none', 'records'])
def test_completion_exact_binding_and_json_types(action, batch, framing):
    packet = codec.request(config(), action, batch, table='s_warehouse', shards=8, shard=7, framing=framing)
    receipt = codec.completion(packet, 123)
    assert receipt['request_sha256'] == digest(packet)
    assert set(receipt) == {'receipt_version', 'complete', 'model', 'data_format', 'framing', 'action', 'table', 'batch_id', 'shards', 'shard', 'request_sha256', 'physical_count'}
    assert codec.validate_completion(canonical(receipt) + '\n', packet, 123) == receipt
    for key in receipt:
        bad = {**receipt, key: not receipt[key] if type(receipt[key]) is bool else receipt[key] + 1 if type(receipt[key]) is int else 'wrong'}
        with pytest.raises(ValueError):
            codec.validate_completion(canonical(bad), packet, 123)
    for stderr in ('', '{}', 'null', canonical(receipt) + '{}', canonical({**receipt, 'extra': 1}), canonical({**receipt, 'complete': 1}), canonical({**receipt, 'physical_count': 123.0}), canonical(receipt)[:-1] + ',"physical_count":123}', canonical(receipt)[:-1] + ',"physical_count":NaN}'):
        with pytest.raises(ValueError):
            codec.validate_completion(stderr, packet, 123)
