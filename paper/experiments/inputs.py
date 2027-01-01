# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat

from ivmark.data import codec, schema
from ivmark.data.config import DataConfig
from ivmark.data.files import _filename, _input_file, _input_unchanged, _read_chain, _records
from ivmark.data.model import canonical, shipment_inventory_insert_count
from .journal import _directory_fd, read_json


def _read_file(path, expected_size=None, stop=None, want_data=False):
    with _directory_fd(path.parent) as parent:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                    or (expected_size is not None and before.st_size != expected_size)
                    or (want_data and before.st_size > 32 * 1024 ** 2)):
                raise ValueError('Invalid frozen export file')
            checksum = sha256()
            data = bytearray()
            for block in iter(lambda: stream.read(4 * 1024 ** 2), b''):
                if stop is not None:
                    stop.check()
                checksum.update(block)
                if want_data:
                    data.extend(block)
            after = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
            if (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) != (
                    before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns):
                raise ValueError('Frozen export file changed while being read')
    return checksum.hexdigest(), data


def _document(path):
    fingerprint, data = _read_file(path, want_data=True)

    def object_pairs(pairs):
        value = dict(pairs)
        if len(pairs) != len(value):
            raise ValueError('Duplicate frozen export field')
        return value

    value = json.loads(data, object_pairs_hook=object_pairs)
    if type(value) is not dict:
        raise ValueError('Invalid frozen export document')
    return fingerprint, value


def _nonnegative(n):
    return type(n) is int and n >= 0


class FrozenInput:
    def __init__(self, directory, plan, stop=None):
        self.directory = Path(directory).absolute()
        self.stop = stop
        self.entries = {}
        self._shard_operations = {}
        self.totals = []
        cfg = plan['config']
        config = DataConfig.from_dict(cfg['data'])
        artifact = plan['artifact']
        self.sha256, manifest = _document(self.directory / 'manifest.json')
        expected = {'manifest_version': 'generator-files-v2', 'status': 'COMPLETE',
                    'batches': cfg['batches'], 'artifact_sha256': artifact['jar_sha256'],
                    'schema_sha256': artifact['schema_sha256'], 'artifact_fingerprint': artifact,
                    'config_sha256': sha256(canonical(cfg['data']).encode()).hexdigest(),
                    'request_version': codec.REQUEST_VERSION, 'generator_version': codec.VERSION,
                    'data_format': codec.DATA_FORMAT,
                    **{k: cfg['data'][k] for k in ('scale', 'seed', 'example')}}
        if (any(type(manifest.get(k)) is not type(v) or manifest.get(k) != v for k, v in expected.items())
                or read_json(self.directory / 'config.json') != cfg['data']
                or _read_file(self.directory / 'schema.json')[0] != artifact['schema_sha256']):
            raise ValueError('Export and frozen generator/config are not identical')
        shards = manifest.get('shards')
        if (type(shards) is not int or not 1 <= shards <= 128 or (cfg['data']['example'] and shards != 1)
                or type(manifest.get('run_id')) is not str or not manifest['run_id']):
            raise ValueError('Invalid export identity or sharding')
        self.shards = shards
        self._phase_table_shards = manifest.get('phase_table_shards')
        self.verify_checksums = bool(cfg.get('options', {}).get('source_checks', False))
        tables = schema.table_specs()
        phases = manifest.get('phases')
        if type(phases) is not list or len(phases) != cfg['batches'] + 1:
            raise ValueError('Incomplete export phases')
        expected_total = sum(
            self.table_shards(b, t) for b in range(len(phases)) for t in tables
        )
        if manifest.get('planned_dat_files') != expected_total:
            raise ValueError('Incomplete export phases')
        previous = {}
        shipment_counts = [0]
        for batch, ref in enumerate(phases):
            phase_name = 'history' if batch == 0 else f'batch_{batch:04d}'
            action = 'history' if batch == 0 else 'delta'
            if (ref.get('name') != phase_name or ref.get('status') != 'COMPLETE'
                    or ref.get('control') != f'.control/{phase_name}.json'):
                raise ValueError('Invalid frozen phase reference')
            phase_hash, phase = _document(self.directory / '.control' / (phase_name + '.json'))
            meta = plan['metadata'][batch]
            if (phase_hash != ref.get('sha256') or phase.get('status') != 'COMPLETE'
                    or phase.get('batch_id') != batch or phase.get('action') != action
                    or phase.get('name') != phase_name or phase.get('run_id') != manifest['run_id']
                    or phase.get('config_sha256') != expected['config_sha256']
                    or phase.get('artifact_sha256') != artifact['jar_sha256']
                    or phase.get('expected', {}).get('metadata') != meta):
                raise ValueError('Frozen phase metadata differs from the plan')
            counts = {item['table']: item['count'] for item in meta['tables']}
            history = {item['table']: item['history_count'] for item in meta['tables']}
            expected_file_set = {(table, shard) for table in tables for shard in range(self.table_shards(batch, table))}
            if type(phase.get('files')) is not list or set(counts) != set(tables):
                raise ValueError('Missing frozen table evidence')
            entries = {t: [] for t in tables}
            action_totals = {t: {'physical_count': 0, 'data_bytes': 0,
                                 'physical_operations': dict.fromkeys('IUD', 0)} for t in tables}
            for entry in phase['files']:
                table, shard = entry.get('table'), entry.get('shard')
                if type(shard) is not int or (table, shard) not in expected_file_set:
                    raise ValueError('Missing, duplicate or invalid input shard')
                expected_file_set.remove((table, shard))
                tshards = self.table_shards(batch, table)
                filename = _filename(table, tshards, shard)
                size, records, fingerprint = (entry.get(k) for k in ('data_bytes', 'physical_count', 'file_sha256'))
                ops = entry.get('physical_operations')
                if (entry.get('filename') != filename or entry.get('path') != phase_name + '/' + filename
                        or entry.get('status') != 'COMPLETE' or entry.get('batch_id') != batch
                        or entry.get('action') != action or entry.get('expected_history_count') != history[table]
                        or not _nonnegative(size) or not _nonnegative(records)
                        or type(fingerprint) is not str or not re.fullmatch('[0-9a-f]{64}', fingerprint)
                        or type(ops) is not dict or set(ops) != (set('IUD') if batch else set())
                        or any(not _nonnegative(n) for n in ops.values())
                        or (batch and sum(ops.values()) != records)):
                    raise ValueError('Invalid frozen input receipt')
                packet = codec.request(config, action, batch, table=table, shards=tshards, shard=shard)
                if (sha256(canonical(packet).encode()).hexdigest() != entry.get('request_sha256')
                        or entry.get('receipt') != codec.completion(packet, records)):
                    raise ValueError('Input shard does not bind the generator request')
                local = self.directory / phase_name / filename
                with _directory_fd(local.parent) as parent:
                    info = os.stat(local.name, dir_fd=parent, follow_symlinks=False)
                    if not stat.S_ISREG(info.st_mode) or info.st_size != size or info.st_nlink != 1:
                        raise ValueError('Input shard missing or wrong size')
                entries[table].append((shard, local, size, fingerprint, records))
                self._shard_operations[batch, table, shard] = ops
                total = action_totals[table]
                total['physical_count'] += records
                total['data_bytes'] += size
                for kind, n in ops.items():
                    total['physical_operations'][kind] += n
            if expected_file_set or phase.get('totals') != action_totals:
                raise ValueError('Frozen input coverage/totals differ')
            if config.shipment_inventory and batch:
                inventory_ops = action_totals['s_inventory']['physical_operations']
                shipment_counts.append(shipment_inventory_insert_count(inventory_ops))
                if canonical(meta.get('shipment_inventory_counts')) != canonical(shipment_counts):
                    raise ValueError('Frozen shipment inventory delta counts differ from metadata')
            for table in tables:
                total = action_totals[table]
                ops = total['physical_operations']
                expected_count = previous[table] + ops['I'] - ops['D'] if batch else total['physical_count']
                if counts[table] != expected_count or not batch and history[table] != expected_count:
                    raise ValueError('Physical change counts differ from generator metadata')
                self.entries[batch, table] = tuple(sorted(entries[table]))
            self.totals.append(action_totals)
            previous = counts

    def paths(self, batch, table):
        entries = self.entries[batch, table]
        for _, path, size, expected, _ in entries:
            if self.verify_checksums and _read_file(path, size, self.stop)[0] != expected:
                raise ValueError('Frozen DAT checksum mismatch before staging')
        return tuple(row[1] for row in entries)

    def table_shards(self, batch, table):
        if self._phase_table_shards is not None:
            phase_name = 'history' if batch == 0 else f'batch_{batch:04d}'
            return self._phase_table_shards[phase_name][table]
        return self.shards

    def iter_shard(self, batch, table, shard):
        """Yield decoded DAT rows; callers must exhaust the iterator before committing."""
        if (type(batch) is not int or not 0 <= batch < len(self.totals)
                or type(shard) is not int or not 0 <= shard < self.table_shards(batch, table)):
            raise ValueError('Invalid frozen batch or shard')
        _, path, expected_size, expected_hash, expected_count = self.entries[batch, table][shard]
        expected_ops = self._shard_operations[batch, table, shard]
        if self.stop is not None:
            self.stop.check()

        action = 'delta' if batch else 'history'
        size = count = 0
        digest = sha256()
        ops = dict.fromkeys('IUD', 0) if batch else {}
        chain = _read_chain(path.parent)
        try:
            stream, signature = _input_file(chain[-1], path.name)
            with stream:
                if signature[2] != expected_size:
                    raise ValueError('Frozen DAT size mismatch')
                for line, kind, row in _records(stream, table, action):
                    if self.stop is not None:
                        self.stop.check()
                    if 'batch_id' in row:
                        if row['batch_id'] > batch:
                            raise ValueError('Future batch in frozen DAT')
                        if batch and kind in ('I', 'U') and row['batch_id'] != batch:
                            raise ValueError('Frozen DAT afterimage batch mismatch')
                    size += len(line)
                    if size > expected_size:
                        raise ValueError('Frozen DAT size mismatch')
                    digest.update(line)
                    count += 1
                    if ops:
                        ops[kind] += 1
                    yield kind, row
                _input_unchanged(chain[-1], path.name, stream, signature)
                if self.stop is not None:
                    self.stop.check()
                if size != expected_size:
                    raise ValueError('Frozen DAT size mismatch')
                if digest.hexdigest() != expected_hash:
                    raise ValueError('Frozen DAT checksum mismatch')
                if count != expected_count:
                    raise ValueError('Frozen DAT row count mismatch')
                if ops != expected_ops:
                    raise ValueError('Frozen DAT physical operations mismatch')
        finally:
            for directory in reversed(chain):
                directory.close()

    def count(self, batch, table):
        return self.totals[batch][table]['physical_count']

    def batch_totals(self, batch):
        records = self.totals[batch].values()
        return {'input_rows': sum(r['physical_count'] for r in records),
                'input_bytes': sum(r['data_bytes'] for r in records),
                'physical_operations': {k: sum(r['physical_operations'][k] for r in records) for k in 'IUD'}}
