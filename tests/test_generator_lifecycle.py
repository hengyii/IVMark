# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations
import os
"""Shared lifecycle guarantees on the sole history/direct generation model."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from threading import Barrier, Event
from types import SimpleNamespace
from unittest.mock import Mock
from zipfile import ZipFile
import pytest
from ivmark.data import java, codec as direct, schema
from ivmark.data.config import DataConfig
from ivmark.data.delta import plan_delta
from ivmark.data.model import canonical
from ivmark.data.verify import apply_reference, preflight, verify_snapshot

JAR = Path(os.environ.get("GENERATOR_ADAPTER_JAR", str(Path(__file__).resolve().parents[1] / "generator/target/ivmark-generator-1.0.0-SNAPSHOT-jar-with-dependencies.jar")))
_TEST_JARS = {}

def _data_config(raw, *, jar):
    result = DataConfig.from_dict(raw)
    _TEST_JARS[id(result)] = (result, str(jar))
    return result

def _jar(config):
    return getattr(config, "jar", None) or _TEST_JARS.get(id(config), (config, str(JAR)))[1]

def config(**generation):
    return _data_config({'version': 'benchmark-data-v1', 'scale': 1, 'seed': 42, 'example': 2, **generation, 'cdc': {'groups': ['store_orders'], 'profile': 'C-append', 'delta_size': 'test', 'delta_sizes': {'test': '0.5'}}}, jar=str(JAR))

@pytest.fixture(scope='module')
def artifact():
    cfg = config()
    assert JAR.is_file(), 'New local fat JAR required; no skip, build or fallback'
    (path, meta, fingerprint) = java._checked_artifact(cfg, _jar(cfg))
    yield (cfg, path, meta, fingerprint)
    assert java._inspect(cfg, _jar(cfg))[2] == fingerprint

@pytest.fixture(scope='module')
def history(artifact):
    return java.local_history(artifact[0], _jar(artifact[0]))

def test_real_history_counts_schema_masks_and_fingerprints(artifact, history):
    (cfg, path, meta, fingerprint) = artifact
    assert fingerprint['jar_sha256'] == java._sha(path)
    assert fingerprint['schema_sha256'] == sha256(schema._SCHEMA_PATH.read_bytes()).hexdigest()
    assert fingerprint['generator_version'] == meta['model'] == 'generator-v6'
    assert meta['return_sampling'] == {'algorithm': 'return-tree-certified-v1', 'probability': '1/10', 'persistent_index': False, 'finite_budget_failures': True}
    assert set(history) == set(schema.table_specs()) and len(history) == 36
    assert verify_snapshot(history, temporal=True) == []
    for item in meta['tables']:
        rows = history[item['table']]
        assert len(rows) == item['history_count'] == item['count']
        assert len({schema.row_key(item['table'], row) for row in rows}) == len(rows)
        if item['group'] != 'static' and schema.table_specs()[item['table']]['kind'] == 'head':
            assert len(rows) == cfg.example
    assert len(history['time_dim']) == 86400
    for channel in ('store', 'catalog', 'web'):
        counts = meta['history_business_counts']
        assert counts[channel + '_returns'] == counts[channel + '_orders']
    with ZipFile(path) as archive:
        for name in ('generator', 'direct_generator', 'plan', 'row', 'return_selection'):
            filename = {'generator': 'DataGenerator', 'direct_generator': 'direct/DirectDataGenerator', 'plan': 'direct/DirectGenerationPlan', 'row': 'direct/DirectRowGenerator', 'return_selection': 'direct/ReturnSelection'}[name]
            raw = archive.read(java.JAVA_PREFIX + 'engine/' + filename + '.class')
            assert fingerprint[name + '_class_sha256'] == sha256(raw).hexdigest()
        assert not any((name.endswith(('FullDataStream.class', 'TableDataStream.class', 'ClosedSampleGenerator.class')) for name in archive.namelist()))

def test_real_three_batches_keep_static_sources_and_idempotent_replay(artifact, history):
    (cfg, _, meta, _) = artifact
    counts = {group: meta['history_business_counts'][group] for group in cfg.groups}
    state = deepcopy(history)
    static = {table: rows for (table, rows) in history.items() if schema.table_specs()[table]['group'] == 'static'}
    for batch in range(1, 4):
        before = canonical(state)
        plan = plan_delta(cfg, state, counts, batch, _jar(cfg))
        assert canonical(state) == before
        assert plan.generator == 'generator-v6' and plan.operations
        assert plan.baseline_counts == counts
        assert plan.logical_counts == {group: cfg.budget(group, counts[group], batch).logical_counts for group in cfg.groups}
        merged = preflight(state, plan.operations, temporal=True)
        assert apply_reference(merged, plan.operations) == merged
        partial = apply_reference(state, plan.operations[:len(plan.operations) // 2])
        assert apply_reference(partial, plan.operations) == merged
        assert all((merged[table] == rows for (table, rows) in static.items()))
        assert verify_snapshot(merged, temporal=True) == []
        state = merged

def test_real_iud_two_batches_match_independent_bounded_snapshots(tmp_path):
    from collections import Counter
    from ivmark.data.model import digest
    cfg = DataConfig.from_dict({'version': 'benchmark-data-v1', 'scale': 1, 'seed': 42,
                               'example': 12, 'cdc': {'groups': ['store_orders'],
                               'profile': 'C-etl', 'delta_size': 'half',
                               'delta_sizes': {'half': '0.5'}, 'lookback_days': 90}})
    meta = java.metadata(cfg, JAR)
    state = java.local_history(cfg, JAR)
    counts = {g: meta['history_business_counts'][g] for g in cfg.groups}
    evidence = []
    for batch in (1, 2):
        before = digest(state)
        plan = plan_delta(cfg, state, counts, batch, JAR)
        assert digest(state) == before
        assert plan.logical_counts == {'store_orders': {'I': 4, 'U': 1, 'D': 1}}
        physical = Counter(op.kind for op in plan.operations)
        assert all(physical[kind] > 0 for kind in ('I', 'U', 'D'))
        state = preflight(state, plan.operations, temporal=True)
        expected = java.local_snapshot(cfg, JAR, batch)
        assert state == expected and verify_snapshot(state, temporal=True) == []
        evidence.append({'batch': batch, 'logical_counts': plan.logical_counts,
                         'physical_counts': dict(physical), 'parent_sha256': before,
                         'applied_sha256': digest(state), 'snapshot_sha256': digest(expected),
                         'plan': plan.to_dict()})
    (tmp_path / 'real-iud-evidence.json').write_text(canonical({'config': cfg.to_dict(),
        'jar_sha256': java._sha(JAR), 'history_business_counts': counts, 'batches': evidence}) + '\n')


@pytest.mark.parametrize('location', ['https://example.invalid/input.jar', 'oss://bucket/input.jar', 'missing.jar'])
def test_artifact_never_downloads_or_falls_back(location, monkeypatch):
    monkeypatch.setattr(java.subprocess, 'Popen', lambda *a, **kw: pytest.fail('Invalid artifact started a process'))
    with pytest.raises(java.HistoryError, match='LOCAL_JAR_REQUIRED'):
        java.local_history(config(), location)

@pytest.mark.parametrize('damage', ['duplicate-schema', 'missing-main', 'duplicate-main', 'external-classpath', 'old-generator', 'old-return-tree', 'schema-mismatch'])
def test_real_zip_gates_are_not_masked_by_unrelated_missing_classes(tmp_path, monkeypatch, damage):
    jar = tmp_path / 'fixture.jar'
    registry = schema._SCHEMA_PATH.read_bytes()
    manifest = 'Manifest-Version: 1.0\nMain-Class: com.aliyun.odps.ivmark.engine.DataGenerator\n'
    if damage == 'missing-main':
        manifest = 'Manifest-Version: 1.0\n'
    elif damage == 'duplicate-main':
        manifest += 'Main-Class: com.aliyun.odps.ivmark.engine.DataGenerator\n'
    elif damage == 'external-classpath':
        manifest += 'Class-Path: external.jar\n'
    if damage == 'schema-mismatch':
        raw = json.loads(registry)
        raw['schema_version'] = 'broken'
        registry = json.dumps(raw).encode()
    with ZipFile(jar, 'w') as archive:
        archive.writestr(java.SCHEMA_RESOURCE, registry)
        if damage == 'duplicate-schema':
            with pytest.warns(UserWarning, match='Duplicate name'):
                archive.writestr(java.SCHEMA_RESOURCE, registry)
        archive.writestr('META-INF/MANIFEST.MF', manifest)
        archive.writestr(java.JAVA_PREFIX + 'util/JsonCodec.class', b'fixture')
        for name in ('DataGenerator', 'direct/DirectDataGenerator', 'direct/DirectGenerationPlan', 'direct/DirectRowGenerator', 'direct/ReturnSelection'):
            data = b'generator-v6 generator-request-v2 return-tree-certified-v1'
            if damage == 'old-generator' and name == 'DataGenerator':
                data = b'retired-model'
            if damage == 'old-return-tree' and name == 'direct/ReturnSelection':
                data = b'old-index'
            archive.writestr(java.JAVA_PREFIX + 'engine/' + name + '.class', data)
    monkeypatch.setattr(java.subprocess, 'Popen', lambda *a, **kw: pytest.fail('Invalid ZIP started Java'))
    expected = 'JAR_RESOURCE_INVALID' if damage == 'duplicate-schema' else 'SCHEMA_MISMATCH' if damage == 'schema-mismatch' else 'JAR_OPTIONS_MISMATCH'
    with pytest.raises(java.HistoryError, match=expected) as error:
        java._inspect(config(), str(jar))
    assert error.value.code == error.value.diagnostics['code'] == expected
    assert error.value.diagnostics['status'] == 'REJECTED'
