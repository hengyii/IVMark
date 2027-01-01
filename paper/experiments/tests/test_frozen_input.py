# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from hashlib import sha256
import json
from threading import Event
from types import SimpleNamespace

import pytest

from ivmark.data import codec, schema
from ivmark.data.config import DataConfig
from ivmark.data.files import _filename
from ivmark.data.model import canonical
from paper.experiments.inputs import FrozenInput


TABLE = 's_inventory'


def _row(batch, kind='I', item=r'item|\N'):
    return dict(invn_warehouse_id='warehouse', invn_item_id=item, invn_date='2003-04-01',
                invn_qty_on_hand=159, source_item_version=1,
                gmt_create='2003-04-01T00:00:00', gmt_modified='2003-04-01T00:00:00',
                batch_id=batch, op_type=kind, source_sequence=33,
                source_null_mask='{"version":"named-native-v3","table":"INVENTORY","bits":"0","first_column_number":198,"null_columns":[]}')


def _payload(batch, kind='I', *, row_batch=None, **kwargs):
    row = _row(batch if row_batch is None else row_batch, kind, **kwargs)
    return codec.encode_row(TABLE, row, action='delta' if batch else 'history').encode()


@pytest.fixture
def frozen(tmp_path, request):
    return make_export(tmp_path.resolve(), **getattr(request, 'param', {}))


def make_export(root, *, batches=2, raw_config=None, shards=1, delta_kind='I', shipment=False, run_id='fixture'):
    raw_config = raw_config or {'version': 'benchmark-data-v1', 'scale': 1000, 'example': 0}
    if shipment:
        raw_config['cdc'] = {'groups': ['inventory', 'catalog_orders', 'web_orders'],
                             'inventory_policy': 'shipment-v1'}
    data = DataConfig.from_dict(raw_config)
    config = data.to_dict()
    cfg_hash = sha256(canonical(config).encode()).hexdigest()
    schema_bytes = schema._SCHEMA_PATH.read_bytes()
    artifact = {'jar_sha256': 'e' * 64, 'schema_sha256': sha256(schema_bytes).hexdigest(), 'version': 'test'}
    (root / 'schema.json').write_bytes(schema_bytes)
    (root / 'config.json').write_text(canonical(config))
    (root / '.control').mkdir()
    metas, phases = [], []
    for b in range(batches + 1):
        action = 'delta' if b else 'history'
        label = 'history' if b == 0 else f'batch_{b:04d}'
        (root / label).mkdir()
        files, meta, totals = [], {'tables': []}, {}
        if shipment:
            meta['shipment_inventory_counts'] = [0] + [int(delta_kind == 'I')] * b
        for t in schema.table_specs():
            count = int(t == TABLE)
            meta['tables'].append({'table': t, 'history_count': count,
                                   'count': count * (1 + b * (delta_kind == 'I'))})
            payload = _payload(b, delta_kind if b else 'I') if count else b''
            ops = {kind: count if b and kind == delta_kind else 0 for kind in 'IUD'}
            totals[t] = {'physical_count': count, 'data_bytes': len(payload), 'physical_operations': ops}
            for shard in range(shards):
                body, n = (payload, count) if shard == shards - 1 else (b'', 0)
                packet = codec.request(data, action, b, table=t, shards=shards, shard=shard)
                receipt = codec.completion(packet, n)
                filename = _filename(t, shards, shard)
                rel = f'{label}/{filename}'
                (root / rel).write_bytes(body)
                files.append({'filename': filename, 'path': rel, 'status': 'COMPLETE', 'batch_id': b,
                              'action': action, 'expected_history_count': count, 'table': t, 'shard': shard,
                              'file_sha256': sha256(body).hexdigest(), 'data_bytes': len(body),
                              'physical_count': n, 'physical_operations': {k: min(v, n) for k, v in ops.items()} if b else {},
                              'request_sha256': receipt['request_sha256'], 'receipt': receipt})
        phase = {'name': label, 'batch_id': b, 'action': action, 'run_id': run_id, 'status': 'COMPLETE',
                 'config_sha256': cfg_hash, 'artifact_sha256': artifact['jar_sha256'],
                 'expected': {'metadata': meta}, 'files': files, 'totals': totals}
        phase_data = canonical(phase).encode()
        ctl = f'.control/{label}.json'
        (root / ctl).write_bytes(phase_data)
        phases.append({'name': label, 'control': ctl, 'status': 'COMPLETE', 'sha256': sha256(phase_data).hexdigest()})
        metas.append(meta)
    manifest = {'manifest_version': 'generator-files-v2', 'status': 'COMPLETE', 'run_id': run_id,
                'batches': batches, 'artifact_sha256': artifact['jar_sha256'], 'schema_sha256': artifact['schema_sha256'],
                'artifact_fingerprint': artifact, 'config_sha256': cfg_hash, 'request_version': codec.REQUEST_VERSION,
                'generator_version': codec.VERSION, 'data_format': codec.DATA_FORMAT,
                'shards': shards, 'phases': phases, 'planned_dat_files': len(schema.table_specs()) * shards * len(phases),
                **{k: config[k] for k in ('scale', 'seed', 'example')}}
    (root / 'manifest.json').write_text(canonical(manifest))
    return root, {'config': {'data': config, 'batches': batches}, 'artifact': artifact, 'metadata': metas}, TABLE


def _bind_payload(root, batch, payload):
    """Change only the purported bytes, not the receipt's count or operation totals."""
    manifest_path = root / 'manifest.json'
    manifest = json.loads(manifest_path.read_text())
    ref = manifest['phases'][batch]
    control = root / ref['control']
    phase = json.loads(control.read_text())
    entry = next(e for e in phase['files'] if e['table'] == TABLE)
    (root / entry['path']).write_bytes(payload)
    entry.update(data_bytes=len(payload), file_sha256=sha256(payload).hexdigest())
    phase['totals'][TABLE]['data_bytes'] = len(payload)
    raw = canonical(phase).encode()
    control.write_bytes(raw)
    ref['sha256'] = sha256(raw).hexdigest()
    manifest_path.write_text(canonical(manifest))


def test_frozen_export_binds_all_tables_and_each_transfer(frozen):
    root, plan, table = frozen
    files = FrozenInput(root, plan)
    assert len(files.entries) == 108
    assert files.batch_totals(2)['physical_operations'] == dict(I=1, U=0, D=0)
    assert files.count(0, table) == 1
    shard, = files.paths(1, table)
    shard.write_bytes(_payload(1, item=r'Item|\N'))
    with pytest.raises(ValueError, match='checksum'):
        files.paths(1, table)


def test_frozen_export_rejects_repointed_manifest_and_reference(frozen):
    root, plan, _ = frozen
    path = root / 'manifest.json'
    manifest = json.loads(path.read_text())
    manifest['phases'][0]['control'] = '../history.json'
    path.write_text(canonical(manifest))
    with pytest.raises(ValueError, match='phase reference'):
        FrozenInput(root, plan)


@pytest.mark.parametrize('frozen,kind', [({'shards': 2, 'shipment': True}, 'I'),
                                        ({'shards': 2, 'delta_kind': 'U'}, 'U')], indirect=['frozen'])
def test_iter_shard_decodes_history_and_delta(frozen, kind):
    root, plan, table = frozen
    files = FrozenInput(root, plan)
    assert files.shards == 2
    assert list(files.iter_shard(0, table, 1)) == [('R', _row(0))]
    assert list(files.iter_shard(2, table, 0)) == []
    assert list(files.iter_shard(2, table, 1)) == [(kind, _row(2, kind))]
    with pytest.raises(ValueError, match='shard'):
        list(files.iter_shard(2, table, -1))


def test_iter_shard_hashes_the_bytes_it_decodes_even_without_source_checks(frozen):
    root, plan, table = frozen
    plan['config'].update(platform='systemx', options={'source_checks': False})
    files = FrozenInput(root, plan)
    path, = files.paths(1, table)
    path.write_bytes(_payload(1, item=r'Item|\N'))
    rows = files.iter_shard(1, table, 0)
    assert next(rows) == ('I', _row(1, item=r'Item|\N'))
    with pytest.raises(ValueError, match='checksum'):
        next(rows)


@pytest.mark.parametrize('payload,error', [
    (b'', 'row count'),
    (_payload(2, 'U'), 'physical operations'),
    (_payload(2, row_batch=1), 'afterimage batch'),
    (_payload(2, row_batch=3), 'Future batch'),
    (b'broken|\n', 'table schema'),
    (b'a' * (codec.MAX_LINE_BYTES + 1), 'record exceeds'),
])
def test_iter_shard_rejects_corruption_even_with_matching_hash(frozen, payload, error):
    root, plan, table = frozen
    _bind_payload(root, 2, payload)
    with pytest.raises(ValueError, match=error):
        list(FrozenInput(root, plan).iter_shard(2, table, 0))


@pytest.mark.parametrize('frozen', [{'shipment': True, 'delta_kind': 'U'}], indirect=True)
def test_frozen_shipment_inventory_rejects_physical_updates(frozen):
    root, plan, _ = frozen
    with pytest.raises(ValueError, match='insert-only'):
        FrozenInput(root, plan)


@pytest.mark.parametrize('replacement,error', [('size', ValueError), ('hardlink', ValueError), ('symlink', OSError)])
def test_iter_shard_checks_file_on_open(frozen, replacement, error):
    root, plan, table = frozen
    files = FrozenInput(root, plan)
    path, = files.paths(1, table)
    if replacement == 'size':
        path.write_bytes(b'')
    else:
        original = path.with_suffix('.orig')
        path.rename(original)
        if replacement == 'hardlink':
            path.hardlink_to(original)
        else:
            path.symlink_to(original)
    with pytest.raises(error):
        list(files.iter_shard(1, table, 0))


def test_iter_shard_rechecks_identity_at_eof(frozen):
    root, plan, table = frozen
    files = FrozenInput(root, plan)
    path, = files.paths(1, table)
    rows = files.iter_shard(1, table, 0)
    assert next(rows) == ('I', _row(1))
    replacement = path.with_suffix('.new')
    replacement.write_bytes(path.read_bytes())
    replacement.replace(path)
    with pytest.raises(ValueError, match='ownership'):
        next(rows)


@pytest.mark.parametrize('started', [False, True])
def test_iter_shard_checks_stop_before_start_and_at_eof(frozen, started):
    root, plan, table = frozen
    stopped = Event()

    def check():
        if stopped.is_set():
            raise RuntimeError('stopped')

    files = FrozenInput(root, plan, stop=SimpleNamespace(check=check))
    rows = files.iter_shard(1, table, 0)
    if started:
        assert next(rows) == ('I', _row(1))
    stopped.set()
    with pytest.raises(RuntimeError, match='stopped'):
        next(rows)
