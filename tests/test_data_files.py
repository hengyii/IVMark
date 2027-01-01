# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
"""Pure exporter contracts with real subprocess pipes and a mocked Java artifact."""
from concurrent.futures import Future, ProcessPoolExecutor, TimeoutError as FutureTimeoutError
from hashlib import sha256
import io
import multiprocessing
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import tracemalloc
from types import SimpleNamespace
import pytest
from ivmark import cli
from ivmark.data import java, codec as direct, schema
from ivmark.data.config import DataConfig
from ivmark.data.model import canonical
from ivmark.data import files as exporter

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]
BASE = ['--jar', 'local.jar', '--scale', '1', '--batches', '0', '--output', 'new']

@pytest.mark.parametrize('extra', [['--config', 'config.json'], ['--scale', '2'], ['--scale', '1.0'], ['--batches', '-1'], ['--batches', '129'], ['--batches', 'True'], ['--shards', '0'], ['--shards', '129'], ['--workers', '0'], ['--workers', '129'], ['--example', '0'], ['--example', '101'], ['--example', '12', '--shards', '2'], ['--timeout', '0'], ['--timeout', '86401'], ['--timeout', '1.0'], ['--seed', '9223372036854775808'], ['--seed', '-9223372036854775809'], ['--workers', '+1'], ['--workers', '01'], ['--workers', ' 1'], ['--workers', '１'], ['--force'], ['--resume'], ['--batch', '1'], ['--sf', '1'], ['--table', 'all']])
def test_parser_rejects_before_executor_import(monkeypatch, extra):
    monkeypatch.setattr(cli.importlib, 'import_module', lambda name: pytest.fail('Imported before validation'))
    with pytest.raises(SystemExit) as error:
        cli.main(['data', *BASE, *extra])
    assert error.value.code == 2

@pytest.mark.parametrize('option', ['--seed', '--example'])
def test_config_explicit_defaults_still_conflict(monkeypatch, option):
    monkeypatch.setattr(cli.importlib, 'import_module', lambda name: pytest.fail('Imported before conflict check'))
    with pytest.raises(SystemExit) as error:
        cli.main(['data', '--jar', 'local.jar', '--config', 'config.json', option, '42' if option == '--seed' else '12', '--batches', '0', '--output', 'new'])
    assert error.value.code == 2

@pytest.mark.parametrize('missing', ['--jar', '--scale', '--batches', '--output'])
def test_required_arguments(missing):
    options = BASE.copy()
    index = options.index(missing)
    del options[index:index + 2]
    with pytest.raises(SystemExit) as error:
        cli.command_parser('data').parse_args(options)
    assert error.value.code == 2

def test_parser_defaults_and_extremes():
    args = cli.command_parser('data').parse_args(BASE)
    assert args.seed is None and args.example is None and args.reuse_history is None
    assert (args.shards, args.workers, args.timeout, args.batches) == (1, 1, 86400, 0)
    args = cli.command_parser('data').parse_args([*BASE, '--reuse-history', 'completed export'])
    assert args.reuse_history == Path('completed export')
    args = cli.command_parser('data').parse_args([*BASE, '--scale', '100000', '--seed', '-9223372036854775808', '--batches', '128', '--shards', '128', '--workers', '128'])
    assert (args.scale, args.batches, args.shards, args.workers) == (100000, 128, 128, 128)
_FAKE_JAVA = "\nimport hashlib, json, os, signal, sys\npacket = json.loads(sys.stdin.buffer.read())\noptions = OPTIONS\nmode = options.get('mode', 'good')\nselected = packet['table'] == options.get('fail_table', 's_purchase')\nif options.get('hang_other') and not selected:\n    signal.pause()\nif selected and mode == 'timeout':\n    signal.pause()\nrow = options.get('row', b'1|id|Chinese:\\xe4\\xb8\\xad\\\\p\\\\\\\\N|\\n')\nif 'row_length' in options:\n    row = b'1|id|' + b'x' * options['row_length'] + b'|\\n'\ncount = options.get('rows', 1) if packet['table'] == 'reason' and packet['action'] == 'history' else 0\nif selected and mode in ('partial', 'malformed', 'invalid_utf8', 'oversize'):\n    payload = {'partial': b'1|id|truncated|', 'malformed': b'bad\\n',\n               'invalid_utf8': b'\\xff|\\n', 'oversize': b'x' * (1024 * 1024 + 1)}[mode]\n    os.write(1, payload)\nelse:\n    for _ in range(count):\n        os.write(1, row)\nrequest = json.dumps(packet, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()\nreceipt = {'receipt_version': 'generator-completion-v1', 'complete': True,\n           'model': 'generator-v6', 'data_format': 'generator-dat-v1', 'framing': packet['framing'],\n           'action': packet['action'], 'table': packet['table'], 'batch_id': packet['batch_id'],\n           'shards': packet['shards'], 'shard': packet['shard'],\n           'request_sha256': hashlib.sha256(request).hexdigest(), 'physical_count': count}\nif selected and mode == 'bad_count': receipt['physical_count'] += 1\nif selected and mode == 'bad_binding': receipt['shard'] += 1\ntext = json.dumps(receipt).encode() + b'\\n'\nif selected and mode == 'missing': text = b''\nif selected and mode == 'duplicate': text += text\nif selected and mode == 'stderr_limit': text = b'X' * (1024 * 1024 + 1)\nif selected and mode == 'stderr_truncated': text = text[:-5]\nwhile text:\n    written = os.write(2, text[:65536])\n    text = text[written:]\nsys.exit(7 if selected and mode == 'exit' else 0)\n"

@pytest.fixture
def fake_artifact(monkeypatch, tmp_path):
    artifacts = tmp_path / 'artifacts'
    artifacts.mkdir()
    jar = artifacts / 'local.jar'
    jar.write_bytes(b'mock v6 artifact, not a Java JAR')
    registry = json.loads(schema._SCHEMA_PATH.read_bytes())
    fingerprint = {'jar_sha256': sha256(jar.read_bytes()).hexdigest(),
                   'schema_sha256': sha256(schema._SCHEMA_PATH.read_bytes()).hexdigest(),
                   'generator_version': 'generator-v6', 'schema_version': 'ods_v2.0',
                   'generation_version': 'native-row-v4', **{name + '_class_sha256': 'a' * 64
                   for name in ('generator', 'direct_generator', 'plan', 'row', 'return_selection')}}
    (options, seen, processes, metadata_calls) = ({}, [], [], [])
    original = subprocess.Popen
    output = tmp_path / 'new'

    def inspect(config, jar_path):
        assert str(jar_path) == str(jar)
        return (jar, registry, dict(fingerprint))

    def checked(config, batch, path, expected_fp, timeout):
        assert path == jar and expected_fp == fingerprint and (timeout == args.timeout)
        metadata_calls.append(batch)
        count = options.get('metadata_rows', options.get('rows', 1))
        from test_generator_adapter import metadata
        meta = metadata(config, batch, fingerprint)
        for item in meta['tables']:
            item['history_count'] = item['count'] = count * options.get('shards', 1) if item['table'] == 'reason' else 0
        return (jar, meta, dict(fingerprint))

    def popen(argv, **kwargs):
        assert argv[:4] == ['java', '-XX:ActiveProcessorCount=1', '-cp', str(jar)]
        assert argv[4] == 'com.aliyun.odps.ivmark.engine.DataGenerator'
        assert argv[-2:] == ['--input', '-']
        assert kwargs['shell'] is False
        for name in ('JAVA_TOOL_OPTIONS', 'JDK_JAVA_OPTIONS', '_JAVA_OPTIONS', 'CLASSPATH', 'odps_stage_reducer_id'):
            assert name not in kwargs['env']
        seen.append(argv[5])
        code = _FAKE_JAVA.replace('OPTIONS', repr(dict(options)))
        process = original([sys.executable, '-c', code], **kwargs)
        processes.append(process)
        return process
    monkeypatch.setattr(java, '_inspect', inspect)
    monkeypatch.setattr(exporter, '_checked_metadata', checked)
    monkeypatch.setattr(exporter.subprocess, 'Popen', popen)
    for name in ('local_history', 'local_snapshot'):
        monkeypatch.setattr(java, name, lambda *a: pytest.fail('Whole-table bounded adapter used'))
    for name in ('JAVA_TOOL_OPTIONS', 'JDK_JAVA_OPTIONS', '_JAVA_OPTIONS', 'CLASSPATH', 'odps_stage_reducer_id'):
        monkeypatch.setenv(name, 'must not leak into child')
    args = SimpleNamespace(jar=jar, scale=1, seed=None, example=None, config=None, batches=0, output=output, shards=1, workers=1, timeout=5)
    return SimpleNamespace(args=args, options=options, seen=seen, processes=processes, metadata_calls=metadata_calls, fingerprint=fingerprint, registry=registry)

def _json(path):
    return json.loads(path.read_bytes())

@pytest.mark.parametrize('batches', [0, 3])
def test_export_all_tables_empty_files_and_stage_hashes(fake_artifact, batches):
    case = fake_artifact
    case.args.batches = batches
    assert exporter.run(case.args) == 0
    root = case.args.output
    manifest = _json(root / 'manifest.json')
    assert manifest['status'] == 'COMPLETE'
    assert manifest['planned_dat_files'] == 36 * (batches + 1)
    assert manifest['business_coverage_verified'] is False and manifest['cloud_executed'] is False
    assert case.metadata_calls == list(range(batches + 1))
    assert case.seen == ['history'] * 36 + ['delta'] * (36 * batches)
    assert 'files' not in manifest
    assert len(list(root.rglob('*.dat'))) == 36 * (batches + 1)
    assert not list(root.rglob('*.partial'))
    assert (root / 'schema.json').read_bytes() == schema._SCHEMA_PATH.read_bytes()
    config = _json(root / 'config.json')
    assert config['version'] == 'benchmark-data-v1' and config['seed'] == 42
    assert config['cdc']['groups'] == ['catalog_orders', 'store_orders', 'web_orders']
    assert config['cdc']['profile'] == 'C-etl' and config['cdc']['delta_size'] == 'S3'
    assert config['cdc']['round_granularity'] == 'day' and config['cdc']['lookback_days'] == 7
    for phase_ref in manifest['phases']:
        control = root / phase_ref['control']
        assert sha256(control.read_bytes()).hexdigest() == phase_ref['sha256']
        phase = _json(control)
        assert phase['status'] == 'COMPLETE' and len(phase['files']) == 36
        assert [entry['table'] for entry in phase['files']] == list(case.registry['tables'])
        for entry in phase['files']:
            payload = (root / entry['path']).read_bytes()
            assert sha256(payload).hexdigest() == entry['file_sha256']
            assert len(payload) == entry['data_bytes']
            assert payload.count(b'\n') == entry['physical_count']
            assert entry['receipt']['physical_count'] == entry['physical_count']
            assert entry['receipt']['request_sha256'] == entry['request_sha256']
            assert _json(root / entry['diagnostics']) == entry['receipt']
    for process in case.processes:
        assert process.poll() == 0 and process.stdout.closed and process.stderr.closed

@pytest.mark.parametrize('mode', ['valid', 'missing', 'update', 'prefix'])
def test_shipment_export_checks_metadata_against_physical_deltas(fake_artifact, monkeypatch, mode):
    from test_data_protocol import row

    case = fake_artifact
    args = case.args
    args.batches = 2
    args.config = args.output.parent / 'shipment.json'
    args.config.write_text(canonical({'version': 'benchmark-data-v1', 'scale': 1,
                                     'cdc': {'groups': ['inventory', 'catalog_orders', 'web_orders'],
                                             'inventory_policy': 'shipment-v1', 'intensity': 0}}))
    args.scale = None
    checked = exporter._checked_metadata

    def shipments(cfg, batch, path, fp, timeout):
        path, meta, fp = checked(cfg, batch, path, fp, timeout)
        projection = [0, 1, 0][:batch + 1]
        if mode == 'prefix' and batch == 2:
            projection[1] = 2
        meta['shipment_inventory_counts'] = projection
        inventory = next(entry for entry in meta['tables'] if entry['table'] == 's_inventory')
        inventory['count'] = sum(projection)
        if batch:
            meta['logical_counts']['inventory'] = {'UPSERT': projection[-1]}
        return path, java._validate_metadata(meta, cfg, batch, fp), fp

    monkeypatch.setattr(exporter, '_checked_metadata', shipments)
    if mode in ('valid', 'update'):
        kind = 'U' if mode == 'update' else 'I'
        value = row(kind=kind)
        value['batch_id'] = 1
        payload = direct.encode_row('s_inventory', value, action='delta', kind=kind).encode()
        setup = ("if packet['table'] == 's_inventory' and packet['batch_id'] == 1:\n"
                 f"    row, count = {payload!r}, 1\n")
        monkeypatch.setitem(globals(), '_FAKE_JAVA', _FAKE_JAVA.replace("if selected and mode in ('partial'", setup + "if selected and mode in ('partial'"))
    if mode == 'valid':
        assert exporter.run(args) == 0
        assert exporter.verify_export(args.output)['integrity_verified'] is True
    else:
        error = {'missing': 'delta count', 'update': 'insert-only', 'prefix': 'metadata prefix'}[mode]
        with pytest.raises(ValueError, match=error):
            exporter.run(args)
        if mode == 'prefix':
            assert not args.output.exists()


def test_preflight_every_batch_finishes_before_mkdir(fake_artifact, monkeypatch):
    case = fake_artifact
    case.args.batches = 3
    case.args.workers = 4
    monkeypatch.setattr(exporter, 'ProcessPoolExecutor', lambda **kwargs: pytest.fail('Pool before preflight'))
    checked = exporter._checked_metadata

    def metadata(config, batch, path, fingerprint, timeout):
        assert not case.args.output.exists()
        if batch == 3:
            raise ValueError('Injected late metadata failure')
        return checked(config, batch, path, fingerprint, timeout)
    monkeypatch.setattr(exporter, '_checked_metadata', metadata)
    with pytest.raises(ValueError, match='late metadata'):
        exporter.run(case.args)
    assert not case.args.output.exists() and (not case.processes)

@pytest.mark.parametrize('kind', ['directory', 'file', 'symlink', 'dangling', 'parent_symlink', 'missing', 'source', 'jar'])
def test_output_rejection_before_java(fake_artifact, kind, tmp_path):
    case = fake_artifact
    output = case.args.output
    if kind == 'directory':
        output.mkdir()
    elif kind == 'file':
        output.write_bytes(b'keep')
    elif kind == 'symlink':
        output.symlink_to(tmp_path, target_is_directory=True)
    elif kind == 'dangling':
        output.symlink_to(tmp_path / 'absent')
    elif kind == 'parent_symlink':
        link = tmp_path / 'link'
        link.symlink_to(tmp_path, target_is_directory=True)
        case.args.output = link / 'new'
    elif kind == 'missing':
        case.args.output = tmp_path / 'absent' / 'new'
    elif kind == 'source':
        case.args.output = Path(cli.__file__).resolve().parents[2] / 'must-not-create'
    elif kind == 'jar':
        case.args.output = case.args.jar.parent / 'must-not-create'
    with pytest.raises(ValueError):
        exporter.run(case.args)
    assert not case.seen
    if kind == 'file':
        assert output.read_bytes() == b'keep'

def test_unrelated_generic_lock_does_not_claim_a_run_namespace(fake_artifact, tmp_path):
    lock = tmp_path / '.lock'
    lock.write_text(str(os.getpid()))
    assert exporter.run(fake_artifact.args) == 0
    assert lock.read_text() == str(os.getpid())
    assert json.loads((fake_artifact.args.output / 'manifest.json').read_text())['status'] == 'COMPLETE'

@pytest.mark.parametrize('marker', ['manifest.json', 'session.json', '.namespace.lock', '.control', 'READY'])
def test_existing_run_ancestors_remain_read_only(fake_artifact, tmp_path, marker):
    (tmp_path / marker).write_bytes(b'unparseable existing ownership')
    with pytest.raises(ValueError, match='namespace'):
        exporter.run(fake_artifact.args)
    assert not fake_artifact.args.output.exists() and (not fake_artifact.seen)

@pytest.mark.parametrize('name,value', [('batches', True), ('workers', 1.0), ('shards', 129), ('timeout', 86401), ('scale', None), ('example', 101), ('seed', True)])
def test_library_revalidates_before_output(fake_artifact, name, value):
    setattr(fake_artifact.args, name, value)
    with pytest.raises(ValueError):
        exporter.run(fake_artifact.args)
    assert not fake_artifact.args.output.exists() and (not fake_artifact.seen)

def test_config_freeze_future_schedule_and_jar_match(fake_artifact, tmp_path):
    case = fake_artifact
    raw = {'version': 'benchmark-data-v1', 'scale': 10, 'seed': 73, 'cdc': {'schedule': {'128': {'intensity': 0}}}}
    path = tmp_path / 'config-input.json'
    path.write_text(json.dumps(raw))
    (case.args.config, case.args.scale) = (path, None)
    assert exporter.run(case.args) == 0
    frozen = _json(case.args.output / 'config.json')
    assert frozen['scale'] == 10 and frozen['seed'] == 73
    assert 'jar' not in frozen and '128' in frozen['cdc']['schedule']
    assert raw == _json(path)

@pytest.mark.parametrize('problem', ['jar', 'schedule', 'example_shards', 'default_seed_conflict', 'duplicate_json', 'old_version'])
def test_invalid_config_or_version_is_prewrite(fake_artifact, tmp_path, monkeypatch, problem):
    case = fake_artifact
    raw = {'version': 'benchmark-data-v1', 'scale': 1, 'cdc': {}}
    if problem == 'jar':
        raw['jar'] = str(case.args.jar.parent / 'other.jar')
    if problem == 'schedule':
        raw['cdc']['schedule'] = {'129': {'intensity': 0}}
    if problem == 'example_shards':
        raw['example'] = 12
        case.args.shards = 2
    if problem == 'default_seed_conflict':
        case.args.seed = 42
    path = tmp_path / 'input.json'
    path.write_text(json.dumps(raw) if problem != 'duplicate_json' else '{"type":"generate","type":"generate"}')
    (case.args.config, case.args.scale) = (path, None)
    if problem == 'old_version':
        monkeypatch.setattr(direct, 'VERSION', 'generator-v5')
    with pytest.raises(ValueError):
        exporter.run(case.args)
    assert not case.args.output.exists() and (not case.seen)

@pytest.mark.parametrize('mode', ['partial', 'malformed', 'invalid_utf8', 'oversize', 'missing', 'duplicate', 'bad_count', 'bad_binding', 'exit', 'stderr_limit', 'stderr_truncated', 'timeout'])
def test_failed_task_preserves_evidence_no_resume_or_next_phase(fake_artifact, mode):
    case = fake_artifact
    case.options['mode'] = mode
    case.args.batches = 1
    if mode == 'timeout':
        case.args.timeout = 1
    with pytest.raises(ValueError):
        exporter.run(case.args)
    root = case.args.output
    assert _json(root / 'manifest.json')['status'] == 'FAILED'
    phase = _json(root / '.control/history.json')
    assert phase['status'] == 'FAILED' and phase['files'][0]['status'] == 'FAILED'
    assert 'request_sha256' in phase['files'][0]
    assert not (root / 'batch_0001').exists()
    assert (root / 'history/s_purchase.dat.partial').exists()
    assert not (root / 'history/s_purchase.dat').exists()
    assert case.seen == ['history']
    for process in case.processes:
        assert process.poll() is not None and process.stdout.closed and process.stderr.closed
    if mode == 'stderr_limit':
        assert (root / phase['files'][0]['diagnostics']).stat().st_size == exporter.MAX_STDERR_BYTES
    if mode == 'partial':
        assert (root / 'history/s_purchase.dat.partial').read_bytes() == b'1|id|truncated|'
    old = (root / 'manifest.json').read_bytes()
    with pytest.raises(ValueError, match='new'):
        exporter.run(case.args)
    assert (root / 'manifest.json').read_bytes() == old and case.seen == ['history']

def test_zero_rows_require_success_receipt(fake_artifact):
    case = fake_artifact
    case.options['rows'] = 0
    assert exporter.run(case.args) == 0
    phase = _json(case.args.output / '.control/history.json')
    assert all((entry['physical_count'] == 0 and entry['receipt']['physical_count'] == 0 for entry in phase['files']))
    assert all(((case.args.output / entry['path']).stat().st_size == 0 for entry in phase['files']))

def test_history_count_mismatch_never_publishes_file(fake_artifact):
    case = fake_artifact
    case.options['metadata_rows'] = 2
    with pytest.raises(ValueError, match='History count'):
        exporter.run(case.args)
    assert (case.args.output / 'history/reason.dat.partial').exists()
    assert not (case.args.output / 'history/reason.dat').exists()
    assert _json(case.args.output / 'manifest.json')['status'] == 'FAILED'

def test_worker_count_does_not_change_bytes(fake_artifact):
    case = fake_artifact
    first = case.args.output
    assert exporter.run(case.args) == 0
    case.args.output = first.with_name('new-parallel')
    case.args.workers = 4
    assert exporter.run(case.args) == 0
    for table in case.registry['tables']:
        assert (first / 'history' / (table + '.dat')).read_bytes() == (case.args.output / 'history' / (table + '.dat')).read_bytes()
    serial = _json(first / '.control/history.json')['files']
    parallel = _json(case.args.output / '.control/history.json')['files']
    assert serial == parallel

def test_shard_filenames_and_sum(fake_artifact):
    case = fake_artifact
    case.args.shards = case.options['shards'] = 2
    case.args.workers = 4
    assert exporter.run(case.args) == 0
    root = case.args.output
    assert len(list(root.rglob('*.dat'))) == 72
    phase = _json(root / '.control/history.json')
    assert phase['totals']['reason']['physical_count'] == 2
    for entry in phase['files']:
        assert entry['filename'].endswith('.part-%05d-of-00002.dat' % (entry['shard'] + 1))
        assert entry['receipt']['shards'] == 2 and entry['receipt']['shard'] == entry['shard']

def test_artifact_change_stops_before_publish(fake_artifact, monkeypatch):
    case = fake_artifact
    calls = 0
    original = java._inspect

    def changed(config, jar_path):
        nonlocal calls
        calls += 1
        (path, registry, fingerprint) = original(config, jar_path)
        if calls > 2:
            fingerprint['jar_sha256'] = 'changed'
        return (path, registry, fingerprint)
    monkeypatch.setattr(java, '_inspect', changed)
    with pytest.raises(ValueError, match='changed'):
        exporter.run(case.args)
    assert not list(case.args.output.rglob('*.dat'))
    assert _json(case.args.output / 'manifest.json')['status'] == 'FAILED'

def test_one_failure_stops_bounded_dispatch_and_reaps_hanging_peers(fake_artifact):
    case = fake_artifact
    case.args.workers = 4
    case.args.batches = 1
    case.options.update(mode='exit', hang_other=True)
    with pytest.raises(ValueError):
        exporter.run(case.args)
    assert 1 <= len(case.processes) <= 4
    assert all((p.poll() is not None for p in case.processes))
    assert not (case.args.output / 'batch_0001').exists()
    phase = _json(case.args.output / '.control/history.json')
    assert phase['status'] == 'FAILED' and any((entry['status'] == 'PLANNED' for entry in phase['files']))

@pytest.fixture
def owned(tmp_path):
    root = exporter._Directory(os.open(tmp_path, exporter._DIRECTORY), tmp_path)
    try:
        yield root
    finally:
        root.close()

@pytest.mark.parametrize('symlink', [False, True])
def test_dat_publish_never_replaces_competing_final(owned, tmp_path, symlink):
    with owned.create('table.dat.partial') as stream:
        exporter._write_all(stream, b'valid|\n')
        exporter._sync(stream)
        final = tmp_path / 'table.dat'
        if symlink:
            target = tmp_path / 'target'
            target.write_bytes(b'untouched')
            final.symlink_to(target)
        else:
            final.write_bytes(b'untouched')
        with pytest.raises(FileExistsError):
            owned.publish('table.dat.partial', 'table.dat', stream, 7)
        assert final.read_bytes() == b'untouched'
        assert (tmp_path / 'table.dat.partial').read_bytes() == b'valid|\n'

def test_partial_symlink_or_inode_swap_is_rejected(owned, tmp_path):
    with owned.create('table.dat.partial') as stream:
        exporter._write_all(stream, b'valid|\n')
        (tmp_path / 'table.dat.partial').rename(tmp_path / 'original')
        (tmp_path / 'table.dat.partial').symlink_to(tmp_path / 'original')
        with pytest.raises(ValueError, match='ownership'):
            owned.publish('table.dat.partial', 'table.dat', stream, 7)
        assert not (tmp_path / 'table.dat').exists()

def test_small_control_read_does_not_allocate_the_full_descriptor_limit(owned):
    owned.json('phase.json', {'status': 'COMPLETE'})
    tracemalloc.start()
    try:
        value, digest = exporter._read_json(owned, 'phase.json', limit=32 * 1024 * 1024)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert value == {'status': 'COMPLETE'} and len(digest) == 64
    assert peak < 1024 * 1024


def test_control_updates_are_atomic_and_ownership_checked(owned, tmp_path):
    owned.json('manifest.json', {'status': 'RUNNING'})
    old_inode = (tmp_path / 'manifest.json').stat().st_ino
    owned.json('manifest.json', {'status': 'COMPLETE'})
    assert _json(tmp_path / 'manifest.json')['status'] == 'COMPLETE'
    assert (tmp_path / 'manifest.json').stat().st_ino != old_inode
    (tmp_path / 'manifest.json').write_bytes(b'external same-inode change')
    with pytest.raises(ValueError, match='unknown/changed'):
        owned.json('manifest.json', {'status': 'FAILED'})
    assert (tmp_path / 'manifest.json').read_bytes() == b'external same-inode change'

def test_write_or_fsync_failure_leaves_root_incomplete(fake_artifact, monkeypatch):
    real = exporter._sync
    failed = False

    def fail_once(stream):
        nonlocal failed
        if not failed:
            failed = True
            raise OSError('Injected ENOSPC/fsync failure')
        return real(stream)
    monkeypatch.setattr(exporter, '_sync', fail_once)
    with pytest.raises(ValueError, match='ENOSPC'):
        exporter.run(fake_artifact.args)
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] == 'FAILED'
    assert not list(fake_artifact.args.output.rglob('*.dat'))

def test_writer_close_failure_prevents_publication(fake_artifact, monkeypatch):
    original = exporter._Directory.create

    class CloseFailure:

        def __init__(self, stream):
            self.stream = stream

        def __getattr__(self, name):
            return getattr(self.stream, name)

        def close(self):
            self.stream.close()
            raise OSError('Injected writer close failure')

    def create(self, name):
        stream = original(self, name)
        return CloseFailure(stream) if name.endswith('.dat.partial') else stream
    monkeypatch.setattr(exporter._Directory, 'create', create)
    monkeypatch.setattr(exporter._Directory, 'publish', lambda *a: pytest.fail('Published before writer close succeeded'))
    with pytest.raises(ValueError, match='writer close failure'):
        exporter.run(fake_artifact.args)
    assert not list(fake_artifact.args.output.rglob('*.dat'))
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] == 'FAILED'

def test_stage_directory_inode_swap_cannot_publish(fake_artifact, monkeypatch):
    original = exporter._stream
    changed = False

    def stream(*args, **kwargs):
        nonlocal changed
        result = original(*args, **kwargs)
        if not changed:
            changed = True
            history = fake_artifact.args.output / 'history'
            history.rename(history.with_name('history-original'))
            history.mkdir()
            (history / 'foreign-file').write_bytes(b'do not alter')
        return result
    monkeypatch.setattr(exporter, '_stream', stream)
    with pytest.raises(ValueError, match='ownership/symlink'):
        exporter.run(fake_artifact.args)
    assert (fake_artifact.args.output / 'history/foreign-file').read_bytes() == b'do not alter'
    assert not list(fake_artifact.args.output.rglob('*.dat'))
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] == 'FAILED'

def test_literal_paths_with_spaces_and_shell_characters_are_not_executed(fake_artifact):
    case = fake_artifact
    case.args.output = case.args.output.with_name('new output ; literal')
    assert exporter.run(case.args) == 0
    assert (case.args.output / 'manifest.json').is_file()
    assert not case.args.output.with_name('literal').exists()

def test_manifest_publication_failure_cannot_complete_root(fake_artifact, monkeypatch):
    original = exporter._Directory.json

    def fail(self, name, value):
        if name == 'history.json' and value['status'] == 'COMPLETE':
            raise OSError('Injected stage journal failure')
        return original(self, name, value)
    monkeypatch.setattr(exporter._Directory, 'json', fail)
    with pytest.raises(ValueError, match='journal failure'):
        exporter.run(fake_artifact.args)
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] == 'FAILED'
    assert _json(fake_artifact.args.output / '.control/history.json')['status'] == 'FAILED'

def test_stream_over_128mib_uses_only_bounded_buffers(monkeypatch):
    row = b'x' * 65533 + b'|\n'
    rows = 2200
    config = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})
    packet = direct.request(config, 'history', 0, table='reason', framing='none')
    receipt = direct.completion(packet, rows)
    code = 'import json,os,sys;sys.stdin.buffer.read();row=' + repr(row) + ';\nfor i in range(' + str(rows) + '):\n os.write(1,row)\nos.write(2,' + repr(canonical(receipt).encode()) + ')'
    processes = exporter._Processes()
    process = processes.start([sys.executable, '-c', code], dict(os.environ))

    class Sink:

        def write(self, payload):
            return len(payload)

    def decode(table, line, *, action, framing):
        assert table == 'reason' and action == 'history' and (framing == 'none')
        assert line.endswith('|\n')
        return ('R', {})
    monkeypatch.setattr(direct, 'decode_line', decode)
    tracemalloc.start()
    try:
        result = exporter._stream(process, packet, 'reason', 'history', 0, 30, Sink(), io.BytesIO(), processes)
        (_, peak) = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        processes.reap(process)
    assert result['data_bytes'] > 128 * 1024 * 1024
    assert result['physical_count'] == rows and peak < 6 * 1024 * 1024
    expected = sha256()
    for _ in range(rows):
        expected.update(row)
    assert result['file_sha256'] == expected.hexdigest()

@pytest.mark.parametrize('extra', [0, 1])
def test_encoded_one_mib_record_boundary(fake_artifact, extra):
    case = fake_artifact
    case.options['row_length'] = exporter.MAX_LINE_BYTES - 7 + extra
    if extra:
        with pytest.raises(ValueError, match='1 MiB'):
            exporter.run(case.args)
        assert not (case.args.output / 'history/reason.dat').exists()
        assert _json(case.args.output / 'manifest.json')['status'] == 'FAILED'
    else:
        assert exporter.run(case.args) == 0
        assert (case.args.output / 'history/reason.dat').stat().st_size == exporter.MAX_LINE_BYTES

def test_metadata_uses_explicit_timeout_and_shared_validator(monkeypatch):
    config = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})
    (path, fingerprint) = (Path('/literal/local.jar'), {'schema_sha256': 'schema'})
    seen = []

    def execute(argv, *, input_bytes, metadata, timeout):
        packet = json.loads(input_bytes)
        assert argv[-3:] == ['metadata', '--input', '-']
        assert packet['version'] == 'generator-request-v2' and packet['action'] == 'metadata'
        assert 'framing' not in packet and 'state' not in packet
        assert metadata is True and timeout == 1
        seen.append('transport')
        return ('{"checked":true}', '')

    def validate(raw, checked_config, batch, checked_fp):
        assert checked_config == config and batch == 3 and (checked_fp == fingerprint)
        seen.append('validator')
        return raw
    monkeypatch.setattr(java, '_execute_java', execute)
    monkeypatch.setattr(java, '_validate_metadata', validate)
    monkeypatch.setattr(exporter, '_unchanged', lambda *a: seen.append('fingerprint'))
    assert exporter._checked_metadata(config, 3, path, fingerprint, 1) == (path, {'checked': True}, fingerprint)
    assert seen == ['transport', 'validator', 'fingerprint']

def test_frozen_output_input_mutation_is_detected_before_publish(fake_artifact, monkeypatch):
    original = exporter._stream
    changed = False

    def stream(*args, **kwargs):
        nonlocal changed
        result = original(*args, **kwargs)
        if not changed:
            changed = True
            (fake_artifact.args.output / 'config.json').write_bytes(b'external change')
        return result
    monkeypatch.setattr(exporter, '_stream', stream)
    with pytest.raises(ValueError, match='Frozen config/schema'):
        exporter.run(fake_artifact.args)
    assert not list(fake_artifact.args.output.rglob('*.dat'))
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] != 'COMPLETE'
    assert (fake_artifact.args.output / 'config.json').read_bytes() == b'external change'

def test_interruption_stops_owned_children_and_keeps_incomplete_manifest(fake_artifact, monkeypatch):
    case = fake_artifact
    case.options.update(mode='timeout')
    original_wait = exporter.wait

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt('injected user interrupt')
    monkeypatch.setattr(exporter, 'wait', interrupt)
    with pytest.raises(KeyboardInterrupt):
        exporter.run(case.args)
    assert _json(case.args.output / 'manifest.json')['status'] == 'INTERRUPTED'
    assert all((p.poll() is not None for p in case.processes))
    monkeypatch.setattr(exporter, 'wait', original_wait)

def test_outstanding_futures_never_exceed_workers(fake_artifact, monkeypatch):
    original_executor = exporter.ThreadPoolExecutor
    (active, peak) = (0, 0)
    lock = threading.Lock()

    class CountingExecutor(original_executor):

        def submit(self, *args, **kwargs):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            future = super().submit(*args, **kwargs)

            def complete(done):
                nonlocal active
                with lock:
                    active -= 1
            future.add_done_callback(complete)
            return future
    monkeypatch.setattr(exporter, 'ThreadPoolExecutor', CountingExecutor)
    fake_artifact.args.workers = 3
    assert exporter.run(fake_artifact.args) == 0
    assert 1 <= peak <= 3 and active == 0 and (len(fake_artifact.processes) == 36)

def test_short_writes_are_completed_and_zero_write_rejected():

    class ShortWriter:

        def __init__(self):
            self.output = bytearray()

        def write(self, payload):
            self.output.extend(payload[:1])
            return min(len(payload), 1)
    stream = ShortWriter()
    exporter._write_all(stream, b'literal|\n')
    assert stream.output == b'literal|\n'
    with pytest.raises(OSError, match='Short/zero'):
        exporter._write_all(SimpleNamespace(write=lambda p: 0), b'literal')

def test_utf8_and_escape_boundaries_across_one_byte_reads(fake_artifact, monkeypatch):
    monkeypatch.setattr(exporter, '_READ_BYTES', 1)
    assert exporter.run(fake_artifact.args) == 0
    line = (fake_artifact.args.output / 'history/reason.dat').read_bytes()
    (kind, row) = direct.decode_line('reason', line, action='history', framing='none')
    assert kind == 'R' and row['r_reason_desc'] == 'Chinese:中|\\N'


@pytest.mark.parametrize('shards,workers,batches', [(1, 1, 0), (1, 4, 2), (8, 1, 2), (8, 4, 2)])
def test_files_v2_integrity_has_bounded_nonbusiness_scope(fake_artifact, shards, workers, batches):
    case = fake_artifact
    case.args.shards = case.options['shards'] = shards
    case.args.workers = workers
    case.args.batches = batches
    assert exporter.run(case.args) == 0
    report = exporter.verify_export(case.args.output)
    assert report['integrity_verified'] is True and report['business_verified'] is False
    assert report['full_pk_verified'] is report['full_fk_verified'] is report['jar_reexecuted'] is False
    assert report['files'] == 36 * (batches + 1) * shards
    assert report['records'] == shards
    assert json.loads(canonical(report)) == report
    for shard in range(shards):
        records = list(exporter.iter_file_records(case.args.output / 'history' / exporter._filename('reason', shards, shard), 'reason', 'history'))
        assert records == [('R', {'r_reason_sk': 1, 'r_reason_id': 'id', 'r_reason_desc': 'Chinese:中|\\N'})]


def _rewrite_phase(root, mutate, name='history'):
    phase_path = root / ('.control/' + name + '.json')
    phase = _json(phase_path)
    mutate(phase)
    phase_path.write_text(canonical(phase) + '\n')
    manifest = _json(root / 'manifest.json')
    next(ref for ref in manifest['phases'] if ref['name'] == name)['sha256'] = sha256(phase_path.read_bytes()).hexdigest()
    (root / 'manifest.json').write_text(canonical(manifest) + '\n')


def _set_reuse(case, *, batches=0):
    source = case.args.output
    case.args.output = source.with_name('reused')
    case.args.reuse_history = source
    case.args.batches = batches
    case.seen.clear()
    case.metadata_calls.clear()
    return source


def test_reuse_history_rebinds_cdc_and_generates_through_b5(fake_artifact, monkeypatch):
    from paper.experiments.inputs import FrozenInput
    from test_data_protocol import row

    case = fake_artifact
    case.args.workers = 4
    case.args.shards = case.options['shards'] = 2
    case.args.batches = 1
    assert exporter.run(case.args) == 0
    source = _set_reuse(case, batches=5)
    target = case.args.output
    case.args.config = target.parent / 'variant.json'
    case.args.config.write_text(canonical({'version': 'benchmark-data-v1', 'scale': 1,
                                           'cdc': {'groups': ['inventory', 'catalog_orders', 'web_orders'],
                                                   'profile': 'C-append', 'inventory_policy': 'shipment-v1'}}))
    case.args.scale = None
    original = exporter._checked_metadata

    def shipments(cfg, batch, path, fp, timeout):
        path, meta, fp = original(cfg, batch, path, fp, timeout)
        projection = ([0] * 5 + [1])[:batch + 1]
        meta['plan_cost'] = 'shipment projection'
        meta['shipment_inventory_counts'] = projection
        next(item for item in meta['tables'] if item['table'] == 's_inventory')['count'] = sum(projection)
        if batch:
            meta['logical_counts']['inventory'] = {'UPSERT': projection[-1]}
        return path, java._validate_metadata(meta, cfg, batch, fp), fp

    monkeypatch.setattr(exporter, '_checked_metadata', shipments)
    value = row(kind='I')
    value['batch_id'] = 5
    payload = direct.encode_row('s_inventory', value, action='delta', kind='I').encode()
    setup = ("if packet['table'] == 's_inventory' and packet['batch_id'] == 5 and packet['shard'] == 0:\n"
             f"    row, count = {payload!r}, 1\n")
    monkeypatch.setitem(globals(), '_FAKE_JAVA', _FAKE_JAVA.replace("if selected and mode in ('partial'", setup + "if selected and mode in ('partial'"))
    before = {p.relative_to(source): (p.stat().st_ino, p.read_bytes())
              for p in source.rglob('*') if p.is_file()}
    assert exporter.run(case.args) == 0
    assert case.seen == ['delta'] * (36 * 2 * 5)
    assert case.metadata_calls == list(range(6))
    assert before == {p.relative_to(source): (p.stat().st_ino, p.read_bytes())
                      for p in source.rglob('*') if p.is_file()}
    old = _json(source / 'manifest.json')
    new = _json(target / 'manifest.json')
    assert old['run_id'] != new['run_id'] and old['config_sha256'] != new['config_sha256']
    original_entries = _json(source / '.control/history.json')['files']
    reused_entries = _json(target / '.control/history.json')['files']
    config = DataConfig.from_dict(_json(target / 'config.json'))
    for old_entry, new_entry in zip(original_entries, reused_entries):
        relative = new_entry['path']
        info = (target / relative).stat()
        assert relative == old_entry['path']
        assert info.st_nlink == (source / relative).stat().st_nlink == 1
        assert info.st_ino != (source / relative).stat().st_ino
        assert (target / relative).read_bytes() == (source / relative).read_bytes()
        assert new_entry['file_sha256'] == old_entry['file_sha256']
        packet = direct.request(config, 'history', 0, table=new_entry['table'], shards=2, shard=new_entry['shard'])
        receipt = direct.completion(packet, old_entry['physical_count'])
        assert new_entry['request_sha256'] == receipt['request_sha256'] != old_entry['request_sha256']
        assert new_entry['receipt'] == _json(target / new_entry['diagnostics']) == receipt
    assert (target / 'batch_0005' / exporter._filename('s_inventory', 2, 0)).read_bytes() == payload
    assert exporter.verify_export(target)['records'] == 3
    plan = {'config': {'data': config.to_dict(), 'batches': 5}, 'artifact': case.fingerprint,
            'metadata': [_json(target / ref['control'])['expected']['metadata'] for ref in new['phases']]}
    frozen = FrozenInput(target, plan)
    assert len(list(frozen.iter_shard(0, 'reason', 0))) == 1
    assert len(list(frozen.iter_shard(5, 's_inventory', 0))) == 1


@pytest.mark.parametrize('mismatch,error', [('artifact', 'artifact fingerprint'), ('scale', 'scale'),
                                            ('seed', 'seed'), ('example', 'example'), ('shards', 'shard count'),
                                            ('metadata', 'history reuse metadata'), ('status', 'COMPLETE'),
                                            ('request', 'request hash'), ('hardlink', 'ownership'),
                                            ('missing_delta', 'DAT file coverage')])
def test_reuse_rejects_incompatible_or_incomplete_source(fake_artifact, mismatch, error):
    case = fake_artifact
    case.args.batches = int(mismatch == 'missing_delta')
    assert exporter.run(case.args) == 0
    source = _set_reuse(case)
    if mismatch == 'artifact':
        case.fingerprint['row_class_sha256'] = 'b' * 64
    elif mismatch in ('scale', 'seed', 'example', 'shards'):
        setattr(case.args, mismatch, {'scale': 10, 'seed': 43, 'example': 1, 'shards': 2}[mismatch])
    elif mismatch == 'metadata':
        case.options['metadata_rows'] = 2
    elif mismatch == 'status':
        path = source / 'manifest.json'
        manifest = _json(path)
        manifest['status'] = 'RUNNING'
        path.write_text(canonical(manifest))
    elif mismatch == 'request':
        _rewrite_phase(source, lambda phase: phase['files'][0].update(request_sha256='0' * 64))
    elif mismatch == 'hardlink':
        os.link(source / 'history/reason.dat', source.parent / 'hardlink.dat')
    elif mismatch == 'missing_delta':
        (source / 'batch_0001/reason.dat').unlink()
    with pytest.raises(ValueError, match=error):
        exporter.run(case.args)
    assert not case.args.output.exists()
    assert not case.seen


@pytest.mark.parametrize('damage', ['digest', 'replacement', 'destination_bytes'])
def test_reuse_rejects_changed_history_bytes_or_inode(fake_artifact, monkeypatch, damage):
    case = fake_artifact
    assert exporter.run(case.args) == 0
    source = _set_reuse(case, batches=1)
    input_file = source / 'history/reason.dat'
    history = input_file.read_bytes()
    if damage == 'digest':
        input_file.write_bytes(history.replace(b'id', b'ID', 1))
    else:
        original = exporter._write_all

        def during_copy(stream, data):
            if data == history:
                if damage == 'replacement':
                    # Keep the same bytes/size but swap the source inode during copy.
                    replacement = input_file.with_suffix('.new')
                    replacement.write_bytes(history)
                    replacement.replace(input_file)
                else:
                    data = history.replace(b'id', b'ID', 1)
            return original(stream, data)

        monkeypatch.setattr(exporter, '_write_all', during_copy)
    with pytest.raises(ValueError, match='SHA-256|ownership'):
        exporter.run(case.args)
    assert not case.seen and not (case.args.output / 'batch_0001').exists()
    assert not (case.args.output / 'history/reason.dat').exists()
    assert _json(case.args.output / 'manifest.json')['status'] == 'FAILED'


@pytest.mark.parametrize('damage', ['v1', 'status', 'duplicate_json', 'config', 'schema', 'artifact', 'phase_hash',
                                    'missing_file', 'extra_file', 'partial', 'missing_log', 'receipt', 'log_extra',
                                    'duplicate_entry', 'request', 'count', 'bytes', 'hash', 'iud', 'metadata', 'history',
                                    'path', 'symlink', 'hardlink'])
def test_integrity_rejects_corrupt_or_unbound_exports(fake_artifact, damage):
    root = fake_artifact.args.output
    assert exporter.run(fake_artifact.args) == 0
    manifest_path = root / 'manifest.json'
    manifest = _json(manifest_path)
    if damage in ('v1', 'status', 'artifact'):
        key, value = {'v1': ('manifest_version', 'generator-files-v1'), 'status': ('status', 'RUNNING'),
                      'artifact': ('artifact_sha256', '0' * 64)}[damage]
        manifest[key] = value
        manifest_path.write_text(canonical(manifest))
    elif damage == 'duplicate_json':
        manifest_path.write_text(manifest_path.read_text().replace('{', '{"status":"COMPLETE",', 1))
    elif damage == 'config':
        config = _json(root / 'config.json')
        config['seed'] += 1
        (root / 'config.json').write_text(canonical(config))
    elif damage == 'schema':
        with (root / 'schema.json').open('ab') as stream:
            stream.write(b' ')
    elif damage == 'phase_hash':
        with (root / '.control/history.json').open('ab') as stream:
            stream.write(b' ')
    elif damage in ('missing_file', 'extra_file', 'partial', 'symlink', 'hardlink'):
        path = root / 'history/reason.dat'
        if damage == 'missing_file': path.unlink()
        elif damage == 'extra_file': (root / 'history/extra.dat').write_bytes(b'')
        elif damage == 'partial': (root / 'history/reason.dat.partial').write_bytes(b'')
        elif damage == 'symlink':
            path.unlink()
            path.symlink_to(root / 'history/ship_mode.dat')
        else:
            path.unlink()
            os.link(root / 'history/ship_mode.dat', path)
    elif damage in ('missing_log', 'receipt', 'log_extra'):
        path = root / '.logs/history.reason.dat.stderr'
        if damage == 'missing_log': path.unlink()
        elif damage == 'log_extra': (root / '.logs/extra.stderr').write_bytes(b'')
        else:
            receipt = _json(path)
            receipt['request_sha256'] = '0' * 64
            path.write_text(canonical(receipt))
    else:
        def mutate(phase):
            entry = next(e for e in phase['files'] if e['table'] == 'reason')
            if damage == 'duplicate_entry': phase['files'][0] = phase['files'][1].copy()
            elif damage == 'request': entry['request_sha256'] = '0' * 64
            elif damage == 'count': entry['physical_count'] += 1
            elif damage == 'bytes': entry['data_bytes'] += 1
            elif damage == 'hash': entry['file_sha256'] = '0' * 64
            elif damage == 'iud': entry['physical_operations'] = {'I': 1, 'U': 0, 'D': 0}
            elif damage == 'path': entry['path'] = '../reason.dat'
            elif damage == 'metadata': phase['expected']['metadata']['seed'] += 1
            elif damage == 'history':
                phase['expected']['tables']['reason']['history_count'] += 1
        _rewrite_phase(root, mutate)
    before = {str(p.relative_to(root)): p.read_bytes() for p in root.rglob('*') if p.is_file()}
    with pytest.raises((ValueError, OSError)):
        exporter.verify_export(root)
    after = {str(p.relative_to(root)): p.read_bytes() for p in root.rglob('*') if p.is_file()}
    assert before == after


@pytest.mark.parametrize('payload', [b'01|id|bad|\n', b'1|id|\\q|\n', b'1|id|bad|', b'\xff|id|bad|\n'])
def test_typed_integrity_cannot_be_bypassed_by_rehashing_data(fake_artifact, payload):
    root = fake_artifact.args.output
    assert exporter.run(fake_artifact.args) == 0
    (root / 'history/reason.dat').write_bytes(payload)
    def mutate(phase):
        entry = next(e for e in phase['files'] if e['table'] == 'reason')
        entry['data_bytes'] = len(payload)
        entry['file_sha256'] = sha256(payload).hexdigest()
        phase['totals']['reason']['data_bytes'] = len(payload)
    _rewrite_phase(root, mutate)
    with pytest.raises(ValueError):
        exporter.verify_export(root)


@pytest.mark.parametrize('damage', ['history', 'denominator', 'snapshot'])
def test_integrity_binds_every_batch_to_frozen_history_and_count_arithmetic(fake_artifact, damage):
    case = fake_artifact
    case.args.batches = 1
    assert exporter.run(case.args) == 0
    def mutate(phase):
        meta = phase['expected']['metadata']
        reason = next(item for item in meta['tables'] if item['table'] == 'reason')
        if damage == 'history':
            reason['history_count'] += 1
            phase['expected']['tables']['reason']['history_count'] += 1
            next(e for e in phase['files'] if e['table'] == 'reason')['expected_history_count'] += 1
        elif damage == 'denominator':
            meta['history_business_counts']['store_orders'] += 1
            meta['history_business_counts']['store_returns'] += 1
        else:
            reason['count'] += 1
            phase['expected']['tables']['reason']['snapshot_count'] += 1
        phase['expected']['metadata_sha256'] = sha256(canonical(meta).encode()).hexdigest()
    _rewrite_phase(case.args.output, mutate, 'batch_0001')
    with pytest.raises(ValueError, match='frozen|arithmetic'):
        exporter.verify_export(case.args.output)


def test_integrity_scan_over_128mib_is_streamed_with_real_typed_decode(fake_artifact):
    fake_artifact.options.update(rows=2200, row_length=65528)
    fake_artifact.args.workers = 4
    fake_artifact.args.timeout = 120
    assert exporter.run(fake_artifact.args) == 0
    assert (fake_artifact.args.output / 'history/reason.dat').stat().st_size > 128 * 1024 * 1024
    tracemalloc.start()
    try:
        report = exporter.verify_export(fake_artifact.args.output)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert report['records'] == 2200 and report['bytes'] > 128 * 1024 * 1024
    assert report['integrity_verified'] is True and peak < 12 * 1024 * 1024


def test_integrity_reads_every_file_to_eof_without_whole_dat_reads(fake_artifact, monkeypatch):
    case = fake_artifact
    case.options['rows'] = 4097
    assert exporter.run(case.args) == 0
    original_read = Path.read_bytes
    def read_bytes(path):
        assert path.suffix != '.dat', 'Integrity must not read a whole DAT file'
        return original_read(path)
    monkeypatch.setattr(Path, 'read_bytes', read_bytes)
    original_records = exporter._records
    completed, records = [], []
    def scan(stream, table, action):
        count = 0
        for item in original_records(stream, table, action):
            count += 1
            yield item
        completed.append(table)
        records.append(count)
    monkeypatch.setattr(exporter, '_records', scan)
    report = exporter.verify_export(case.args.output)
    assert completed == list(schema.table_specs())
    assert sum(records) == report['records'] == 4097
    assert report['files'] == 36 and report['integrity_verified'] is True


def test_rehashed_invalid_final_record_is_not_hidden_by_prefix_sampling(fake_artifact, monkeypatch):
    case = fake_artifact
    case.options['rows'] = 4097
    assert exporter.run(case.args) == 0
    payload = b'1|id|good|\n' * 4096 + b'1|id|bad\\q|\n'
    (case.args.output / 'history/reason.dat').write_bytes(payload)
    def mutate(phase):
        entry = next(e for e in phase['files'] if e['table'] == 'reason')
        entry['data_bytes'] = len(payload)
        entry['file_sha256'] = sha256(payload).hexdigest()
        phase['totals']['reason']['data_bytes'] = len(payload)
    _rewrite_phase(case.args.output, mutate)
    original_decode = direct.decode_line
    visited = []
    def decode(table, line, **kwargs):
        if table == 'reason':
            visited.append(line)
        return original_decode(table, line, **kwargs)
    monkeypatch.setattr(direct, 'decode_line', decode)
    with pytest.raises(ValueError, match='escape'):
        exporter.verify_export(case.args.output)
    assert len(visited) == 4097 and visited[-1] == b'1|id|bad\\q|\n'


def test_complete_export_is_not_full_pk_uniqueness(fake_artifact):
    fake_artifact.options['rows'] = 2
    assert exporter.run(fake_artifact.args) == 0
    report = exporter.verify_export(fake_artifact.args.output)
    assert report['records'] == 2 and report['integrity_verified'] is True
    assert report['full_pk_verified'] is report['business_verified'] is False


@pytest.fixture(scope='module')
def validation_pool():
    with ProcessPoolExecutor(max_workers=2, mp_context=multiprocessing.get_context('spawn')) as pool:
        assert pool.submit(os.getpid).result(timeout=10) != os.getpid()
        yield pool


def _validation_line(*, kind='I', batch=2):
    from test_data_codec import row
    value = row('s_purchase_lineitem', batch=batch, op=kind)
    value.update({c['name']: '1.20' for c in schema._spec('s_purchase_lineitem')['columns']
                  if c['type'].startswith('DECIMAL')})
    return direct.encode_row('s_purchase_lineitem', value, action='delta', kind=kind).encode()


def _stream_validation_case(payload, validators, *, table='reason', action='history', batch=0,
                            timeout=10, receipt_count=None, body=None, processes=None):
    config = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1})
    packet = direct.request(config, action, batch, table=table)
    receipt = direct.completion(packet, payload.count(b'\n') if receipt_count is None else receipt_count)
    code = 'import os,sys;sys.stdin.buffer.read();\n'
    code += body if body is not None else 'sys.stdout.buffer.write(' + repr(payload) + ');sys.stdout.buffer.flush()\n'
    code += '\nos.write(2,' + repr((canonical(receipt) + '\n').encode()) + ')'
    processes = processes or exporter._Processes(validators)
    process = processes.start([sys.executable, '-c', code], dict(os.environ))
    data, log = io.BytesIO(), io.BytesIO()
    try:
        result = exporter._stream(process, packet, table, action, batch, timeout, data, log, processes)
        error = None
    except BaseException as exc:
        result, error = None, exc
    finally:
        processes.stop()
        processes.reap(process)
    assert process.poll() is not None
    assert all(stream.closed for stream in (process.stdin, process.stdout, process.stderr))
    return result, data.getvalue(), error


@pytest.mark.parametrize('damage', ['none', 'malformed', 'future', 'afterimage', 'utf8', 'kind', 'decimal'])
def test_validator_spawn_matches_inline_prefix_and_exception(validation_pool, damage):
    first, last = _validation_line(), _validation_line(kind='D', batch=0)
    middle = _validation_line(kind='U')
    if damage == 'malformed': middle = b'bad\n'
    elif damage == 'future': middle = _validation_line(kind='U', batch=3)
    elif damage == 'afterimage': middle = _validation_line(kind='U', batch=1)
    elif damage == 'utf8': middle = b'\xff|\n'
    elif damage == 'kind': middle = b'X' + middle[1:]
    elif damage == 'decimal': middle = middle.replace(b'|1.20|', b'|1.2|', 1)
    lines = (first, middle, last)
    expected = exporter._validate_lines(lines, 's_purchase_lineitem', 'delta', 2)
    actual = validation_pool.submit(exporter._validate_lines, lines, 's_purchase_lineitem', 'delta', 2).result(timeout=10)
    assert actual[:2] == expected[:2]
    if damage == 'none':
        assert actual == (3, {'I': 1, 'U': 1, 'D': 1}, None)
    else:
        assert actual[0] == 1 and actual[1] == {'I': 1, 'U': 0, 'D': 0}
        assert type(actual[2]) is type(expected[2]) and actual[2].args == expected[2].args
        if damage == 'utf8': assert type(actual[2]) is UnicodeDecodeError
    inline = _stream_validation_case(b''.join(lines), None, table='s_purchase_lineitem', action='delta', batch=2)
    spawned = _stream_validation_case(b''.join(lines), validation_pool, table='s_purchase_lineitem', action='delta', batch=2)
    assert inline[:2] == spawned[:2]
    if damage == 'none':
        result, data, error = spawned
        assert error is None and data == b''.join(lines)
        assert result['physical_operations'] == {'I': 1, 'U': 1, 'D': 1}
        assert result['file_sha256'] == sha256(data).hexdigest()
        assert result['receipt']['physical_count'] == result['physical_count'] == 3
        assert result['receipt']['request_sha256'] == result['request_sha256']
    else:
        assert spawned[1] == first
        assert type(spawned[2]) is type(inline[2]) and spawned[2].args == inline[2].args


@pytest.mark.parametrize('damage', ['partial', 'oversize', 'receipt', 'utf8_receipt'])
def test_batch_flush_preserves_prefix_before_transport_rejection(validation_pool, damage):
    first = b'1|id|Chinese:\xe4\xb8\xad\\p\\\\N|\n'
    payload = first + b'truncated' if damage == 'partial' else first
    body = None
    if damage == 'oversize':
        body = 'sys.stdout.buffer.write(' + repr(first) + ' + b"x" * (1024 * 1024 + 1));sys.stdout.buffer.flush()\n'
    elif damage == 'utf8_receipt':
        body = 'sys.stdout.buffer.write(' + repr(first) + ');sys.stdout.buffer.flush();os.write(2,b"\\xff")\n'
    options = dict(body=body, receipt_count=2 if damage == 'receipt' else 1)
    inline = _stream_validation_case(payload, None, **options)
    spawned = _stream_validation_case(payload, validation_pool, **options)
    assert inline[:2] == spawned[:2]
    assert spawned[1] == payload
    assert type(spawned[2]) is type(inline[2]) and spawned[2].args == inline[2].args
    assert isinstance(spawned[2], ValueError)


@pytest.mark.parametrize('shape', ['tiny', 'bytes', 'long'])
def test_validation_batches_bound_rows_bytes_and_preserve_order(validation_pool, monkeypatch, shape):
    batches, submitted = [], []
    class RecordingPool:
        def submit(self, function, lines, table, action, batch):
            assert not submitted or submitted[-1].done()
            assert function is exporter._validate_lines and type(lines) is tuple
            assert all(type(line) is bytes and line.endswith(b'\n') for line in lines)
            batches.append((len(lines), sum(map(len, lines))))
            future = validation_pool.submit(function, lines, table, action, batch)
            submitted.append(future)
            return future
    if shape == 'long':
        rows, width = 2, exporter.MAX_LINE_BYTES - 7
    elif shape == 'bytes':
        rows, width = 40, 4000
    else:
        rows, width = 2500, 0
        monkeypatch.setattr(exporter, '_READ_BYTES', 17)
    row = b'1|id|' + b'x' * width + b'|\n'
    body = 'row=b"1|id|"+b"x"*' + str(width) + '+b"|\\n"\nfor i in range(' + str(rows) + '):\n sys.stdout.buffer.write(row)\nsys.stdout.buffer.flush()\n'
    result, data, error = _stream_validation_case(b'', RecordingPool(), body=body, receipt_count=rows)
    assert error is None and data == row * rows
    assert result['physical_count'] == rows and result['data_bytes'] == len(data)
    assert result['file_sha256'] == sha256(data).hexdigest()
    assert result['receipt']['physical_count'] == rows
    assert len(batches) > 1 and all(future.done() for future in submitted)
    assert all(count <= exporter._VALIDATION_ROWS and
               (size <= exporter._VALIDATION_BYTES or count == 1 and size <= exporter.MAX_LINE_BYTES)
               for count, size in batches)
    if shape == 'tiny': assert max(count for count, _ in batches) == exporter._VALIDATION_ROWS
    if shape == 'long': assert batches == [(1, exporter.MAX_LINE_BYTES)] * rows


@pytest.mark.parametrize('read_bytes', [1, 2, 3, 7, 65536])
@pytest.mark.parametrize('truncated', [False, True])
def test_split_blocks_preserve_utf8_escapes_and_truncated_prefix(validation_pool, monkeypatch, read_bytes, truncated):
    monkeypatch.setattr(exporter, '_READ_BYTES', read_bytes)
    row = b'1|id|Chinese:\xe4\xb8\xad\\p\\\\N|\n'
    payload = row * 3 + (b'\xe4\xb8' if truncated else b'')
    inline = _stream_validation_case(payload, None)
    spawned = _stream_validation_case(payload, validation_pool)
    assert inline[:2] == spawned[:2]
    assert spawned[1] == payload
    if truncated:
        assert type(spawned[2]) is type(inline[2]) is ValueError
        assert spawned[2].args == inline[2].args
        assert 'missing final LF' in str(spawned[2])
    else:
        result, data, error = spawned
        assert error is None and result['physical_count'] == 3
        assert result['file_sha256'] == sha256(data).hexdigest()
        assert result['receipt']['physical_count'] == 3


@pytest.mark.parametrize('failure', ['timeout', 'stop', 'interrupt'])
def test_pending_validation_obeys_deadline_stop_and_cancels(failure):
    future = Future()
    processes = exporter._Processes()
    if failure != 'timeout':
        class InterruptedFuture(Future):
            def result(self, timeout=None):
                assert timeout <= 0.2
                if failure == 'interrupt': raise KeyboardInterrupt('validation interrupted')
                processes.stop()
                raise FutureTimeoutError()
        future = InterruptedFuture()
    class PendingPool:
        def submit(self, function, lines, table, action, batch):
            assert lines == (b'1|id|valid|\n',)
            return future
    processes.validators = PendingPool()
    started = time.monotonic()
    result, data, error = _stream_validation_case(b'1|id|valid|\n', processes.validators,
                                                 processes=processes, timeout=0.3 if failure == 'timeout' else 10)
    assert time.monotonic() - started < 2
    assert result is None and data == b'1|id|valid|\n' and future.cancelled()
    assert isinstance(error, KeyboardInterrupt if failure == 'interrupt' else ValueError)
    assert ('timed out' if failure == 'timeout' else 'stopped' if failure == 'stop' else 'interrupted') in str(error)


@pytest.mark.parametrize('failure', ['submit', 'result'])
@pytest.mark.parametrize('malformed', [False, True])
def test_validation_pool_failure_retains_valid_prefix(failure, malformed):
    first = b'1|id|valid|\n'
    payload = first + (b'bad\n' if malformed else b'')
    failure_error = RuntimeError('validation pool failed')
    class FailedPool:
        def submit(self, function, lines, table, action, batch):
            assert lines == tuple(payload.splitlines(keepends=True))
            if failure == 'submit':
                raise failure_error
            future = Future()
            future.set_exception(failure_error)
            return future
    result, data, error = _stream_validation_case(payload, FailedPool())
    assert result is None and data == first and error is failure_error


def test_aged_validation_batch_flushes_before_eof_and_completes(validation_pool, tmp_path):
    marker = tmp_path / 'validated-prefix'
    first, second = b'1|id|first|\n', b'2|id|second|\n'
    batches = []
    class RecordingPool:
        def submit(self, function, lines, table, action, batch):
            batches.append(lines)
            marker.touch()
            return validation_pool.submit(function, lines, table, action, batch)
    body = 'from pathlib import Path\nimport time\n'
    body += 'sys.stdout.buffer.write(' + repr(first) + ');sys.stdout.buffer.flush()\n'
    body += 'marker=Path(' + repr(str(marker)) + ')\ndeadline=time.monotonic()+5\n'
    body += 'while not marker.exists():\n if time.monotonic()>deadline: raise RuntimeError("prefix not flushed")\n time.sleep(0.01)\n'
    body += 'sys.stdout.buffer.write(' + repr(second) + ');sys.stdout.buffer.flush()\n'
    result, data, error = _stream_validation_case(first + second, RecordingPool(), body=body)
    assert error is None and data == first + second and batches == [(first,), (second,)]
    assert result['physical_count'] == result['receipt']['physical_count'] == 2
    assert result['data_bytes'] == len(data) and result['file_sha256'] == sha256(data).hexdigest()


@pytest.mark.parametrize('mode', ['hang_good', 'hang_bad', 'stderr_good', 'stderr_bad'])
def test_incomplete_batch_retains_prefix_and_rejects_bad_row_without_eof(validation_pool, mode):
    first = b'1|id|valid|\n'
    payload = first + (b'bad\n' if mode.endswith('bad') else b'')
    body = 'sys.stdout.buffer.write(' + repr(payload) + ');sys.stdout.buffer.flush()\n'
    body += 'import time;time.sleep(10)\n' if mode.startswith('hang') else 'os.write(2,b"x"*(1024*1024+1))\n'
    results = [_stream_validation_case(payload, pool, body=body, timeout=1) for pool in (None, validation_pool)]
    for result, data, error in results:
        assert result is None and data == first and isinstance(error, ValueError)
        if mode.endswith('bad'):
            assert 'timed out' not in str(error) and 'stderr exceeds' not in str(error)
        elif mode.startswith('hang'):
            assert 'timed out' in str(error)
        else:
            assert 'stderr exceeds' in str(error)
    assert type(results[0][2]) is type(results[1][2]) and results[0][2].args == results[1][2].args


def test_persistent_data_sync_failure_still_closes_log_and_syncs_evidence_directories(fake_artifact, monkeypatch):
    created, synced = [], []
    original_create, original_sync, original_fsync = exporter._Directory.create, exporter._sync, os.fsync
    def create(directory, name):
        stream = original_create(directory, name)
        if name.endswith(('.dat.partial', '.stderr')):
            created.append((name, stream, directory.fd))
        return stream
    def sync(stream):
        if any(name.endswith('.dat.partial') and output is stream for name, output, _ in created):
            raise OSError('persistent data sync failure')
        return original_sync(stream)
    def fsync(fd):
        synced.append(fd)
        return original_fsync(fd)
    monkeypatch.setattr(exporter._Directory, 'create', create)
    monkeypatch.setattr(exporter, '_sync', sync)
    monkeypatch.setattr(os, 'fsync', fsync)
    with pytest.raises(ValueError, match='persistent data sync failure'):
        exporter.run(fake_artifact.args)
    assert len(created) == 2 and all(stream.closed for _, stream, _ in created)
    assert all(fd in synced for _, _, fd in created)
    assert _json(fake_artifact.args.output / 'manifest.json')['status'] == 'FAILED'


_UNHELD_VALIDATOR = exporter._validate_lines


def _hold_running_validator(lines, table, action, batch):
    if multiprocessing.current_process().name != 'MainProcess':
        Path(os.environ['GENERATOR_RUNNING_VALIDATION_MARKER']).write_text(str(os.getpid()))
        time.sleep(60)
    return _UNHELD_VALIDATOR(lines, table, action, batch)


def test_failure_reaps_a_genuinely_running_validation_worker(fake_artifact, monkeypatch, tmp_path):
    marker = tmp_path / 'running-validator-pid'
    monkeypatch.setenv('GENERATOR_RUNNING_VALIDATION_MARKER', str(marker))
    monkeypatch.setattr(exporter, '_validate_lines', _hold_running_validator)
    case = fake_artifact
    case.args.workers, case.args.timeout = 2, 3
    started = time.monotonic()
    with pytest.raises(ValueError, match='timed out'):
        exporter.run(case.args)
    assert time.monotonic() - started < 12
    assert marker.exists() and not Path('/proc/' + marker.read_text()).exists()
    assert _json(case.args.output / 'manifest.json')['status'] == 'FAILED'
    assert all(process.poll() is not None and process.stdout.closed and process.stderr.closed for process in case.processes)


@pytest.mark.parametrize('mode', ['good', 'malformed', 'timeout'])
def test_run_shared_spawn_pool_cleanup_on_success_and_failure(fake_artifact, monkeypatch, mode):
    case = fake_artifact
    case.args.workers = 2
    case.options['mode'] = mode
    if mode == 'timeout': case.args.timeout = 1
    created, closed, children = [], [], []
    class CheckedPool(ProcessPoolExecutor):
        def __init__(self, **kwargs):
            assert case.metadata_calls == [0] and not case.args.output.exists()
            assert kwargs['max_workers'] == 2 and kwargs['mp_context'].get_start_method() == 'spawn'
            super().__init__(**kwargs)
            created.append(self)
        def shutdown(self, *, wait, cancel_futures):
            assert wait and cancel_futures
            children.extend(self._processes.values())
            super().shutdown(wait=wait, cancel_futures=cancel_futures)
            closed.append(self)
    monkeypatch.setattr(exporter, 'ProcessPoolExecutor', CheckedPool)
    if mode == 'good': assert exporter.run(case.args) == 0
    else:
        with pytest.raises(ValueError): exporter.run(case.args)
    assert len(created) == 1 and closed == created
    assert all(child.exitcode is not None and not child.is_alive() for child in children)
    assert all(p.poll() is not None and p.stdout.closed and p.stderr.closed for p in case.processes)
    assert _json(case.args.output / 'manifest.json')['status'] == ('COMPLETE' if mode == 'good' else 'FAILED')


def test_single_worker_never_creates_validation_pool(fake_artifact, monkeypatch):
    monkeypatch.setattr(exporter, 'ProcessPoolExecutor', lambda **kwargs: pytest.fail('Pool for single worker'))
    assert exporter.run(fake_artifact.args) == 0


@pytest.mark.parametrize('cdc_case', ['shipped-zero-default', 'explicit-nonzero'])
def test_real_files_v2_history_two_deltas_and_independent_snapshots(tmp_path, cdc_case):
    config_path = Path(__file__).resolve().parents[1] / 'examples/data.json'
    if cdc_case == 'explicit-nonzero':
        config_path = tmp_path / 'nonzero-data.json'
        config_path.write_text(canonical({'version': 'benchmark-data-v1', 'scale': 1, 'seed': 73,
                                         'example': 2, 'cdc': {'groups': ['store_orders'],
                                         'profile': 'C-append', 'delta_size': 'explicit',
                                         'delta_sizes': {'explicit': '0.5'}}}) + '\n')
    args = SimpleNamespace(jar=JAR, config=config_path, scale=None, seed=None, example=None, batches=2,
                           output=tmp_path / 'real-export', shards=1, workers=4, timeout=120)
    assert exporter.run(args) == 0
    report = exporter.verify_export(args.output)
    assert report['files'] == 108 and report['integrity_verified'] is True
    from ivmark.data import delta
    from ivmark.data.verify import apply_reference, verify_snapshot
    config = DataConfig.from_dict(_json(args.output / 'config.json'))
    state = {table: [row for _, row in exporter.iter_file_records(args.output / 'history' / (table + '.dat'), table, 'history')]
             for table in schema.table_specs()}
    assert verify_snapshot(state, temporal=True) == []
    state = apply_reference(state, [])
    assert state == java.local_history(config, JAR)
    metadata = java.metadata(config, JAR)
    counts = {g: metadata['history_business_counts'][g] for g in config.groups}
    for batch in (1, 2):
        plan = delta.plan_delta(config, state, counts, batch, JAR)
        from collections import Counter
        actual = Counter((table, kind, canonical(row)) for table in schema.table_specs()
                         for kind, row in exporter.iter_file_records(args.output / ('batch_%04d' % batch) / (table + '.dat'), table, 'delta'))
        expected = Counter((op.table, op.kind, canonical(op.before if op.kind == 'D' else op.after)) for op in plan.operations)
        assert actual == expected
        if cdc_case == 'shipped-zero-default':
            assert not actual and not plan.operations
        else:
            assert actual and plan.operations
            assert plan.logical_counts == {'store_orders': {'I': 1, 'U': 0, 'D': 0}}
        state = apply_reference(state, plan.operations)
        assert state == java.local_snapshot(config, JAR, batch)
        assert verify_snapshot(state, temporal=True) == []
