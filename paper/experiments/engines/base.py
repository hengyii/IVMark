from __future__ import annotations

import csv
from datetime import datetime, timezone
import itertools
import json
import os
from pathlib import Path
import re
import threading
import time

"""Shared primitives and base class for external SQL engines (SystemX, SystemY)."""

from ..common import Stop


def identifier(value):
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,127}', value):
        raise ValueError(f'Invalid identifier: {value!r}')
    return '`' + value + '`'


def literal(value):
    return "'" + str(value).replace('\\', '\\\\').replace("'", "\\'").replace('\n', '\\n') + "'"


def atomic_json(path, data):
    path = Path(path)
    tmp = path.with_name('.' + path.name + '.' + str(threading.get_ident()))
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
    tmp.replace(path)


def load_connection(path):
    """Load the standard IVMark connection JSON ({target, secrets}).

    Credentials remain environment-variable references only; secret values are
    never stored in or printed from this document.
    """
    data = json.loads(Path(path).read_text(encoding='utf-8'))
    if (type(data) is not dict or set(data) != {'target', 'secrets'}
            or type(data['target']) is not dict or type(data['secrets']) is not dict):
        raise ValueError('Connection JSON must contain only "target" and "secrets" objects')
    return data


class UnknownSubmission(RuntimeError):
    pass


class SQLFailed(RuntimeError):
    pass


class ExternalSQLEngine:
    def __init__(self, config, directory, sql_slots, upload_slots, *, output_root=None):
        self.config = config
        self.directory = Path(directory).resolve()
        self.output_root = Path(output_root).resolve() if output_root else self.directory
        if not self.directory.is_relative_to(self.output_root):
            raise ValueError('Scale ledger must be inside the explicit output root')
        self.sql_slots, self.upload_slots = sql_slots, upload_slots
        self.guard = Stop({'timeout_seconds': config['timeout_seconds'],
                           'deadline_utc': config['deadline_utc']})
        self.stop = self.guard.event
        self.local = threading.local()
        self.mutex = threading.RLock()
        self.active = set()
        self.sql_dir, self.job_dir, self.export_dir = (
            self.directory / name for name in ('sql', 'jobs', 'data'))
        for path in (self.sql_dir, self.job_dir, self.export_dir):
            path.mkdir(mode=0o700, exist_ok=True)
        self._read_sequence = max((int(suffix) for path in self.job_dir.glob('*.json')
                                   if (suffix := path.stem.rsplit('_', 1)[-1]).isdecimal()), default=0)
        self._secret_values = [os.environ.get(ref, '') for ref in config['connection']['secrets'].values()]

    def client(self):
        if not hasattr(self.local, 'client'):
            self.local.client = self._open_client()
        return self.local.client

    def check(self):
        if (self.output_root / 'STOP').exists():
            self.stop.set()
        try:
            self.guard.check()
        except Exception as error:
            raise UnknownSubmission('Stopped: no further cloud submissions') from error

    def event_path(self, key):
        if not re.fullmatch(r'[A-Za-z0-9_]{1,240}', key):
            raise ValueError('Invalid job key')
        return self.job_dir / (key + '.json')

    def _redact(self, text):
        for value in self._secret_values:
            if value:
                text = text.replace(value, '<redacted>')
        return re.sub(r'https?://[^\s]+', '<redacted-url>', text)

    def execute(self, key, sql, purpose, rows=False, *, limit=100000):
        path = self.event_path(key)
        with self.sql_slots:
            self.check()
            (self.sql_dir / (key + '.sql')).write_text(sql)
            if path.exists():
                event = json.loads(path.read_text())
                if event.get('sql') != sql:
                    raise UnknownSubmission('SQL changed for existing job key ' + key)
                if event['status'] == 'FAILED':
                    raise SQLFailed(event.get('error', key))
                if event['status'] == 'SUCCESS':
                    if rows and event.get('result_error'):
                        raise ValueError(event['result_error'])
                    return event, event.get('rows', []) if rows else []
                iid = event.get('instance_id')
                if not iid:
                    raise UnknownSubmission('Previous submission has no original ID: ' + key)
            else:
                event = {'key': key, 'purpose': purpose, 'status': 'SUBMITTING', 'sql': sql,
                         'submitted_utc': datetime.now(timezone.utc).isoformat(), 'instance_id': None}
                atomic_json(path, event)

                def remember(iid):
                    event.update(instance_id=iid, status='SUBMITTED')
                    atomic_json(path, event)
                    with self.mutex:
                        self.active.add(iid)

                try:
                    self._submit(sql, remember)
                except Exception as error:
                    event.update(status='SUBMISSION_UNCERTAIN', error=self._redact(str(error)))
                    atomic_json(path, event)
                    self.cancel_active()
                    raise UnknownSubmission(event['error']) from None
                iid = event['instance_id']
                if not iid:
                    self.cancel_active()
                    raise UnknownSubmission('Missing original cloud statement ID')
            with self.mutex:
                self.active.add(iid)
            elapsed = time.time() - datetime.fromisoformat(event['submitted_utc']).timestamp()
            deadline = time.monotonic() + max(0, self.config['timeout_seconds'] - elapsed)
            try:
                self._wait(iid, deadline)
            except SQLFailed as error:
                event.update(status='FAILED', error=self._redact(str(error)),
                             error_code=getattr(error, 'code', None),
                             incremental_rejected=getattr(error, 'incremental_rejected', False))
                atomic_json(path, event)
                with self.mutex:
                    self.active.discard(iid)
                raise
            except Exception as error:
                event.update(status='WAIT_UNCERTAIN', error=self._redact(str(error)))
                atomic_json(path, event)
                self.cancel_active()
                raise UnknownSubmission(event['error']) from None
            event.update(status='SUCCESS', completed_utc=datetime.now(timezone.utc).isoformat(),
                         latency_seconds=time.time() - datetime.fromisoformat(event['submitted_utc']).timestamp(),
                         latency_scope='HOST_SUBMISSION_TO_TERMINAL', cpu_core_minutes=None,
                         memory_gb_minutes=None, cu_equivalent_minutes=None)
            with self.mutex:
                self.active.discard(iid)
            result = []
            if rows:
                try:
                    columns, result = self._results(iid, limit)
                except Exception as error:
                    event['result_error'] = self._redact(str(error))
                    atomic_json(path, event)
                    raise ValueError('Original SQL succeeded but its result is unavailable: ' + event['result_error']) from None
                event.update(columns=columns, rows=result)
            atomic_json(path, event)
            return event, result

    def read_records(self, sql, *, prefix='metadata', limit=256):
        with self.mutex:
            self._read_sequence += 1
            key = prefix + '_' + str(self._read_sequence)
        event, rows = self.execute(key, sql, 'metadata', rows=True, limit=limit)
        return [{name.lower(): value for name, value in zip(event['columns'], row)} for row in rows]

    @staticmethod
    def render_identifier(name):
        return identifier(name)

    def upload(self, name, batch, rows, columns=None):
        if columns is None:
            raise ValueError('Staged uploads require explicit source columns')
        import pyarrow as pa
        import pyarrow.parquet as pq
        types = {'BIGINT': pa.int64(), 'INT': pa.int32(), 'TINYINT': pa.int8(),
                 'STRING': pa.string(), 'DOUBLE': pa.float64(), 'FLOAT': pa.float32(),
                 'BOOLEAN': pa.bool_(), 'DATE': pa.date32(), 'TIMESTAMP': pa.timestamp('us')}
        schema = pa.schema([('_ingest_id', pa.int64()), *[(column, types[kind]) for column, kind in columns]])
        source = iter(rows)
        count, parts = 0, []
        local = self.directory / 'staging' / name / ('b' + str(batch))
        local.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self.upload_slots:
            try:
                for part in itertools.count():
                    self.check()
                    values = list(itertools.islice(source, self.config.get('chunk_rows', 50000)))
                    if not values:
                        break
                    path = local / f'part_{part:06d}.parquet'
                    arrays = [pa.array([(batch << 48) + count + i for i in range(len(values))], type=pa.int64())]
                    for index, (_, kind) in enumerate(columns):
                        arrays.append(pa.array([row[index] for row in values], type=types[kind]))
                    pq.write_table(pa.Table.from_arrays(arrays, schema=schema), path, compression='snappy')
                    key = f'upload_b{batch}_{name}_{part}'
                    remote = self.remote_path(name, batch, path.name)
                    self.transfer_file(key, path, remote)
                    event, copied = self.execute('copy_' + key, self.copy_sql(name, remote),
                                                 'source_append', rows=True, limit=10)
                    if self.copy_rows(event, copied) != len(values):
                        raise UnknownSubmission('COPY receipt does not confirm the uploaded row count')
                    parts.append({'instance_id': event['instance_id'], 'rows': len(values),
                                  'bytes': path.stat().st_size, 'remote': remote})
                    count += len(values)
                    path.unlink()
            except Exception:
                self.stop.set()
                raise
        result = {'table': name, 'batch': batch, 'rows_committed': count, 'parts': parts,
                  'mode': 'PARQUET_COPY_APPEND'}
        atomic_json(self.event_path(f'uploaded_b{batch}_{name}'), result)
        return result

    def state_storage(self, name, event):
        return {'objects': [], 'coverage': 'UNOBSERVED_NATIVE_MAINTENANCE_STATE'}

    def export(self, name, filename, sample=None):
        bound = 100000 if sample is None else sample
        event, rows = self.execute('export_' + filename.removesuffix('.csv'),
                                   f'SELECT * FROM {self.identifier(name)} LIMIT {bound + 1}',
                                   'analytics_export', rows=True, limit=bound + 1)
        if len(rows) > bound:
            raise ValueError('Analytics export exceeds explicit row bound')
        path = self.export_dir / filename
        temporary = path.with_suffix('.tmp')
        with temporary.open('w', newline='') as handle:
            writer = csv.writer(handle)
            writer.writerow(event['columns'])
            writer.writerows([['\\N' if cell is None else cell for cell in row] for row in rows])
        temporary.replace(path)
        return {'file': str(path.relative_to(self.directory)), 'rows_exported': len(rows),
                'bytes': path.stat().st_size, 'columns': event['columns'], 'null_marker': '\\N',
                'sample_limit': sample}

    def cancel_active(self):
        self.stop.set()
        with self.mutex:
            ids = list(self.active)
        cancelled = []
        for iid in ids:
            try:
                self._cancel(iid)
                cancelled.append({'instance_id': iid, 'cancel_requested': True, 'terminated': None})
            except Exception as error:
                cancelled.append({'instance_id': iid, 'error': self._redact(str(error))})
        atomic_json(self.directory / 'cancel_requests.json', cancelled)
