# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import csv
import os
import json
import math
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from urllib.parse import urlsplit


def validate_connection(config):
    """Validate explicit public connection settings without reading credentials."""
    project = config.get('project')
    endpoint = config.get('endpoint')
    if not isinstance(project, str) or project == 'YOUR_PROJECT':
        raise ValueError('Set an explicit project before execution')
    identifier(project)
    if not isinstance(endpoint, str):
        raise ValueError('Set an explicit endpoint before execution')
    url = urlsplit(endpoint)
    if (url.scheme not in ('http', 'https') or not url.hostname
            or 'YOUR_ODPS_ENDPOINT' in endpoint or url.username or url.password
            or url.query or url.fragment):
        raise ValueError('Endpoint must be an explicit HTTP(S) URL without credentials')
    secrets = config.get('secrets')
    if not isinstance(secrets, dict) or set(secrets) != {'access_id_env', 'access_key_env'}:
        raise ValueError('secrets must contain only access_id_env and access_key_env')
    for name in secrets.values():
        if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
            raise ValueError('Credential environment variable names must be nonempty identifiers')
    if len(set(secrets.values())) != 2:
        raise ValueError('Access ID and key must use distinct environment variables')


def environment_credentials(config):
    validate_connection(config)
    names = config['secrets']
    values = tuple(os.environ.get(names[key], '') for key in ('access_id_env', 'access_key_env'))
    if any(not value.strip() for value in values):
        raise ValueError('Both configured credential environment variables must be nonempty')
    return values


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


class UnknownSubmission(RuntimeError):
    pass


class SQLFailed(RuntimeError):
    pass


class ODPSBackend:
    engine = 'odps'
    render_identifier = staticmethod(identifier)

    @staticmethod
    def full_sql(name, query, initial):
        return (f'CREATE TABLE {identifier(name)} AS {query}' if initial
                else f'INSERT OVERWRITE TABLE {identifier(name)} {query}')

    def __init__(self, config, directory, sql_slots, upload_slots, *, output_root=None):
        self.config = config
        self.credentials = environment_credentials(config)  # Memory only, never included in ledgers.
        if config.get('upload_mode') != 'staged_arrow':
            raise ValueError('Only upload_mode=staged_arrow is supported')
        from odps import options
        options.local_timezone = config['hints']['odps.sql.timezone']
        self.directory = Path(directory).resolve()
        self.output_root = Path(output_root).resolve() if output_root is not None else self.directory
        if not self.directory.is_relative_to(self.output_root):
            raise ValueError('Scale ledger must be inside the explicit output root')
        self.sql_slots, self.upload_slots = sql_slots, upload_slots
        self.sql_dir = self.directory / 'sql'
        self.job_dir = self.directory / 'jobs'
        self.export_dir = self.directory / 'data'
        for path in (self.sql_dir, self.job_dir, self.export_dir):
            path.mkdir(mode=0o700, exist_ok=True)
        self.local = threading.local()
        self.stop = threading.Event()
        self.active = {}
        self.mutex = threading.RLock()
        self.started = time.time()
        self.deadline = min(self.started + config['deadline_hours'] * 3600,
                            datetime.fromisoformat(config['deadline_utc']).timestamp()) if config.get('deadline_utc') else self.started + config['deadline_hours'] * 3600

    def client(self):
        if not hasattr(self.local, 'client'):
            from odps import ODPS
            self.local.client = ODPS(*self.credentials, project=self.config['project'],
                                     endpoint=self.config['endpoint'])
        return self.local.client

    def check(self):
        if self.stop.is_set() or (self.output_root / 'STOP').exists() or time.time() >= self.deadline:
            raise UnknownSubmission('Stopped: no further SQL or upload submissions')

    def event_path(self, key):
        if not re.fullmatch(r'[A-Za-z0-9_]+', key):
            raise ValueError('Invalid job key')
        return self.job_dir / (key + '.json')

    def _redact(self, text):
        for value in self.credentials:
            text = text.replace(value, '<redacted>')
        return re.sub(r'(https?://[^\s]*[?&]token=)[^\s]+', r'\1<redacted>', text)

    def _cost(self, instance):
        raw = {}
        cpu, memory = [], []
        for name in instance.get_task_names():
            cost = instance.get_task_cost(name)
            if cost is not None:
                c, m = getattr(cost, 'cpu_cost', None), getattr(cost, 'memory_cost', None)
                raw[name] = {'cpu': c, 'memory': m}
                if isinstance(c, (int, float)) and math.isfinite(c) and c >= 0:
                    cpu.append(c / 100 / 60)
                if isinstance(m, (int, float)) and math.isfinite(m) and m >= 0:
                    memory.append(m / 1024 / 60)
        c = sum(cpu) if cpu else None
        m = sum(memory) if memory else None
        try:
            detail = instance.get_task_detail2('AnonymousSQLTask')
            if isinstance(detail, str):
                detail = json.loads(detail)
            summary = detail.get('mapReduce', {}).get('summary', '')
            raw['summary'] = summary
            found = re.search(r'resource cost:\s*cpu\s+([\d.eE+-]+)\s+Core\s*\*\s*Min,\s*memory\s+([\d.eE+-]+)\s+GB\s*\*\s*Min', summary)
            if found:
                if c is None:
                    c = float(found[1])
                if m is None:
                    m = float(found[2])
        except Exception:
            pass
        return {'cpu_core_minutes': c, 'memory_gb_minutes': m, 'task_cost_raw': raw}

    def _terminal_metrics(self, instance, event):
        try:
            instance.reload()
            start, end = instance.start_time, instance.end_time
            event.update(server_start=str(start) if start else None, server_end=str(end) if end else None,
                         latency_seconds=(end-start).total_seconds() if start and end else None)
        except Exception as error:
            event['timing_error'] = self._redact(str(error))
        try:
            event.update(self._cost(instance))
        except Exception as error:
            event.update(metric_error=self._redact(str(error)), cpu_core_minutes=None, memory_gb_minutes=None)

    def execute(self, key, sql, purpose, rows=False):
        path = self.event_path(key)
        with self.sql_slots:
            self.check()
            sql_path = self.sql_dir / (key + '.sql')
            sql_path.write_text(sql)
            if path.exists():
                previous = json.loads(path.read_text())
                if previous.get('sql') != sql:
                    raise UnknownSubmission('SQL changed for existing job key ' + key)
                if previous['status'] == 'SUCCESS' and not rows:
                    return previous, []
                if previous['status'] == 'FAILED':
                    raise SQLFailed(previous.get('error', key))
                iid = previous.get('instance_id')
                if not iid:
                    raise UnknownSubmission('Previous submission has no original ID: ' + key)
                event = previous
                instance = self.client().get_instance(iid)
                with self.mutex:
                    self.active[iid] = True
            else:
                event = {'key': key, 'purpose': purpose, 'status': 'SUBMITTING', 'sql': sql,
                         'submitted_utc': datetime.now(timezone.utc).isoformat(),
                         'instance_id': None}
                atomic_json(path, event)
                def remember(iid):
                    event.update(instance_id=iid, status='SUBMITTED')
                    atomic_json(path, event)
                    with self.mutex:
                        self.active[iid] = True
                try:
                    instance = self.client().run_sql(sql, hints=self.config['hints'], priority=1,
                                                     on_instance_create=remember)
                    remember(instance.id)
                except Exception as error:
                    event.update(error=self._redact(str(error)))
                    atomic_json(path, event)
                    self.stop.set()
                    raise UnknownSubmission(event['error']) from None
            started = time.monotonic()
            try:
                while not instance.is_terminated():
                    self.check()
                    if time.monotonic() - started >= self.config['timeout_seconds']:
                        raise UnknownSubmission('SQL wait deadline exceeded: ' + instance.id)
                    self.stop.wait(2)
                instance.wait_for_success(timeout=1, blocking=False)
            except Exception as error:
                event.update(error=self._redact(str(error)), wait_seconds=time.monotonic()-started)
                try:
                    terminal_failure = instance.is_terminated() and not instance.is_successful()
                except Exception:
                    terminal_failure = False
                if terminal_failure:
                    event.update(status='FAILED', completed_utc=datetime.now(timezone.utc).isoformat())
                    self._terminal_metrics(instance, event)
                    atomic_json(path, event)
                    with self.mutex:
                        self.active.pop(instance.id, None)
                    raise SQLFailed(event['error']) from None
                event['status'] = 'WAIT_UNCERTAIN'
                atomic_json(path, event)
                self.cancel_active()
                raise UnknownSubmission(event['error']) from None
            event.update(status='SUCCESS', wait_seconds=time.monotonic()-started,
                         completed_utc=datetime.now(timezone.utc).isoformat())
            self._terminal_metrics(instance, event)
            result = []
            if rows:
                with instance.open_reader(tunnel=True, limit=False) as reader:
                    result = [list(row.values) for row in reader]
                event['rows'] = result
            atomic_json(path, event)
            with self.mutex:
                self.active.pop(instance.id, None)
            return event, result

    def create_source(self, name, columns):
        definitions = ', '.join(identifier(c) + ' ' + kind for c, kind in columns)
        sql = (f'CREATE TABLE {identifier(name)} (_ingest_id BIGINT NOT NULL, {definitions}, PRIMARY KEY (_ingest_id)) '
               "TBLPROPERTIES ('transactional'='true','write.bucket.num'='8','acid.data.retain.hours'='72')")
        return self.execute('create_' + name, sql, 'source_ddl')[0]

    def upload(self, name, batch, rows, columns=None):
        if self.config.get('upload_mode') != 'staged_arrow':
            raise ValueError('Only upload_mode=staged_arrow is supported')
        if columns is None:
            raise ValueError('Staged uploads need explicit source columns')
        from .staged_upload import upload_staged
        try:
            return upload_staged(self, name, batch, rows, columns)
        except Exception:
            self.stop.set()
            raise

    def create_mv_sql(self, name, query):
        settings = ''.join(f'set {key}={value};\n' for key, value in self.config['hints'].items())
        return (f'CREATE MATERIALIZED VIEW {identifier(name)} '
                "TBLPROPERTIES ('refresh_mode'='incremental','enable_auto_refresh'='false',"
                f"'refresh_job_settings'={literal(settings)}) AS {query}")

    def create_mv(self, key, name, query):
        event, _ = self.execute(key, self.create_mv_sql(name, query), 'mv_initialize')
        return self.history(key, name, event)

    def refresh(self, key, name):
        event, _ = self.execute(key, f'ALTER MATERIALIZED VIEW {identifier(name)} REBUILD', 'refresh')
        return self.history(key, name, event)

    def history(self, key, name, event):
        fields = ('instance_id','refresh_mode','refresh_mode_reason_code','refresh_mode_reason','state','error_message')
        query = (f"SELECT {', '.join(fields)} FROM Delta_Live_MV_Refresh_History({literal(name)}) "
                 f"WHERE instance_id={literal(event['instance_id'])} ORDER BY refresh_start_time DESC LIMIT 1")
        history = None
        for attempt in range(6):
            if attempt:
                self.check()
                self.stop.wait(min(2 ** attempt, 16))
            observation = 'history__' + key + (f'__{attempt}' if attempt else '')
            _, rows = self.execute(observation, query, 'refresh_history', rows=True)
            history = dict(zip(fields, rows[0])) if rows else None
            if history and history['state'] not in ('WAITING', 'PENDING', 'RUNNING'):
                break
        event['refresh_history'] = history
        if not history or history['state'] in ('WAITING', 'PENDING', 'RUNNING'):
            event['actual_mode'] = 'EVIDENCE_MISSING'
        elif history['state'] != 'TERMINATED' or str(history['error_message'] or '').strip():
            event['actual_mode'] = 'FAILED'
        elif history['refresh_mode'] == 'FULL':
            event['actual_mode'] = 'INITIAL_FULL' if history['refresh_mode_reason_code']=='INITIALIZE_DLMV' else 'FALLBACK_FULL'
        else:
            event['actual_mode'] = history['refresh_mode']
        atomic_json(self.event_path(key), event)
        return event

    def storage(self, name):
        table = self.client().get_table(name)
        table.reload()
        result = {'table': name}
        for attr in ('size', 'physical_size', 'record_num', 'cdc_size'):
            try:
                value = getattr(table, attr)
                result[attr] = value if value is not None and value >= 0 else None
            except Exception as error:
                result[attr] = None
                result[attr + '_error'] = self._redact(str(error))
        if result.get('size') == 0 and (result.get('physical_size') or 0) > 0:
            result['size'] = None
        return result

    def state_storage(self, name, event):
        summary = event.get('task_cost_raw', {}).get('summary', '')
        outputs = summary.split('outputs:\n', 1)[-1].split('------------------------------------------', 1)[0]
        tables = sorted({match[1] for match in re.finditer(r'\b' + re.escape(self.config['project'])
                         + r'\.([A-Za-z0-9_]+):', outputs) if match[1].startswith(name + '_')})
        results = []
        for table in tables:
            try:
                results.append(self.storage(table))
            except Exception as error:
                results.append({'table': table, 'physical_size': None, 'error': self._redact(str(error))})
        return {'objects': results, 'coverage': 'execution outputs only; not guaranteed exhaustive'}

    def export(self, name, filename, sample=None):
        table = self.client().get_table(name)
        path = self.export_dir / filename
        count = 0
        temporary = path.with_name('.' + path.name + '.tmp')
        with table.open_reader() as reader, temporary.open('w', newline='') as handle:
            writer = csv.writer(handle)
            columns = [c.name for c in reader.schema.columns if c.name != '__row_tracking_id']
            writer.writerow(columns)
            for row in reader:
                if sample is not None and count >= sample:
                    break
                writer.writerow(['\\N' if row[name] is None else row[name] for name in columns])
                count += 1
        temporary.replace(path)
        return {'file': str(path.relative_to(self.directory)), 'rows_exported': count,
                'sample_limit': sample, 'bytes': path.stat().st_size, 'columns': columns, 'null_marker': '\\N'}

    def cancel_active(self):
        self.stop.set()
        with self.mutex:
            ids = list(self.active)
        results = []
        for iid in ids:
            try:
                instance = self.client().get_instance(iid)
                terminated = instance.is_terminated()
                if terminated:
                    results.append({'instance_id': iid, 'cancel_requested': False,
                                    'terminated': True, 'successful': instance.is_successful()})
                    with self.mutex:
                        self.active.pop(iid, None)
                else:
                    instance.stop()
                    results.append({'instance_id': iid, 'cancel_requested': True,
                                    'terminated': None})  # A stop request is not a terminal confirmation.
            except Exception as error:
                results.append({'instance_id': iid, 'error': self._redact(str(error))})
        atomic_json(self.directory / 'cancel_requests.json', results)
