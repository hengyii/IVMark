# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Bounded Arrow staging upload; all SQL submission/recovery belongs to the backend."""
from __future__ import annotations

import json
import time
from itertools import chain

import pyarrow as pa
import pyarrow.compute as pac
from odps import types
from odps.config import option_context
from odps.models import TableSchema
from odps.tunnel import TableTunnel
from odps.tunnel.io.types import odps_schema_to_arrow_schema

from .odps_backend import SQLFailed, UnknownSubmission, atomic_json, identifier


BATCH_ROWS = 32768
INGEST_STRIDE = 10**12
TRANSPORT = 'tunnel_arrow_staging'


def _schemas(columns, timezone):
    columns = [(name, str(types.validate_data_type(kind))) for name, kind in columns]
    names = ['_ingest_id'] + [name for name, _ in columns]
    if len({name.lower() for name in names}) != len(names):
        raise ValueError('Duplicate input column or reserved _ingest_id')
    for name in names:
        identifier(name)
    odps_schema = TableSchema.from_lists(names, ['BIGINT'] + [kind for _, kind in columns])
    native = odps_schema_to_arrow_schema(odps_schema)
    # The SDK localizes timezone-free timestamps using a global option. Supply
    # explicit zones instead, without changing options shared by other uploads.
    fields = []
    for column, field in zip(odps_schema.simple_columns, native):
        if column.type in (types.timestamp, types.datetime):
            field = field.with_type(pa.timestamp(field.type.unit, tz=timezone))
        elif column.type == types.timestamp_ntz:
            field = field.with_type(pa.timestamp(field.type.unit, tz='UTC'))
        fields.append(field)
    return columns, native, pa.schema(fields)


def _array(values, field):
    if not isinstance(field.type, pa.TimestampType) or field.type.tz is None:
        return pa.array(values, type=field.type)
    aware = {value.tzinfo is not None and value.utcoffset() is not None
             for value in values if value is not None}
    if len(aware) > 1:
        raise ValueError('Mixed timezone-aware and timezone-free timestamps')
    if aware == {True}:
        return pa.array(values, type=field.type)
    result = pa.array(values, type=pa.timestamp(field.type.unit))
    return pac.assume_timezone(result, timezone=field.type.tz)


def _record_batches(first, rows, batch, schema):
    buffers = [[] for _ in schema]
    count = 0
    for row in chain((first,), rows):
        if len(row) != len(schema) - 1:
            raise ValueError('Input row width does not match columns')
        count += 1
        ingest_id = batch * INGEST_STRIDE + count
        if count >= INGEST_STRIDE or ingest_id > 2**63 - 1:
            raise ValueError('_ingest_id exceeds its batch or BIGINT range')
        buffers[0].append(ingest_id)
        for target, value in zip(buffers[1:], row):
            target.append(value)
        if len(buffers[0]) == BATCH_ROWS:
            yield pa.RecordBatch.from_arrays(
                [_array(values, field) for values, field in zip(buffers, schema)],
                schema=schema), count
            buffers = [[] for _ in schema]
    if buffers[0]:
        yield pa.RecordBatch.from_arrays(
            [_array(values, field) for values, field in zip(buffers, schema)],
            schema=schema), count


def _apply(backend, path, event):
    count = event.get('rows_staged')
    if (not event.get('stage_committed') or not event.get('upload_id')
            or not isinstance(count, int) or count <= 0 or count != event.get('rows_written')):
        raise UnknownSubmission('Missing staging commit receipt: ' + event['key'])
    key = event['apply_key']
    apply_path = backend.event_path(key)
    if event['status'] != 'STAGED' and not apply_path.exists():
        raise UnknownSubmission('Missing original apply ledger: ' + key)
    if event.get('instance_id') and not apply_path.exists():
        raise UnknownSubmission('Missing original apply instance ledger: ' + key)
    projection = ', '.join(identifier(name) for name in ['_ingest_id']
                           + [name for name, _ in event['columns']])
    sql = (f"INSERT INTO {identifier(event['table'])} SELECT {projection} "
           f"FROM {identifier(event['staging_table'])}")
    backend.check()  # A stop before apply must leave a committed STAGED receipt intact.
    event['status'] = 'APPLYING'
    atomic_json(path, event)
    started = time.monotonic()
    try:
        applied, _ = backend.execute(key, sql, 'source_staging_apply')
        iid = applied.get('instance_id')
        if applied.get('status') != 'SUCCESS' or not iid:
            raise UnknownSubmission('Apply has no successful original instance receipt: ' + key)
        if event.get('instance_id') and iid != event['instance_id']:
            raise UnknownSubmission('Original apply instance ID changed: ' + key)
    except Exception as error:
        event.update(status='APPLY_UNCERTAIN', error=backend._redact(str(error)))
        # execute owns this ledger, including SUBMITTING without an ID. Never
        # submit directly or synthesize a replacement ID on recovery.
        if apply_path.exists():
            original = json.loads(apply_path.read_text())
            if not event.get('instance_id'):
                event['instance_id'] = original.get('instance_id')
            event['apply_status'] = original.get('status')
        event['apply_wait_seconds'] = event.get('apply_wait_seconds', 0) + time.monotonic() - started
        atomic_json(path, event)
        if isinstance(error, (UnknownSubmission, SQLFailed)):
            raise
        raise UnknownSubmission(event['error']) from None
    event.update(status='SUCCESS', instance_id=iid, apply_status='SUCCESS', rows_committed=count,
                 apply_latency_seconds=applied.get('latency_seconds'),
                 apply_wait_seconds=event.get('apply_wait_seconds', 0) + time.monotonic() - started)
    event['latency_seconds'] = event['upload_seconds'] + event['apply_wait_seconds']
    for field in ('cpu_core_minutes', 'memory_gb_minutes', 'task_cost_raw'):
        if field in applied:
            event[field] = applied[field]
    event.pop('error', None)
    atomic_json(path, event)
    return event


def upload_staged(backend, name, batch, rows, columns):
    """Upload tuple rows once to name_load_bN, then apply via an owned SQL ID.

    Returns the source upload event, including rows_committed, upload_id and
    instance_id. Legacy successful uploads return untouched. STAGED / APPLYING /
    APPLY_UNCERTAIN recover only the apply SQL; all other incomplete phases fail
    closed. rows is consumed once with at most 32768 rows buffered.
    """
    identifier(name)
    if isinstance(batch, bool) or not isinstance(batch, int) or not 0 <= batch < 2**63 // INGEST_STRIDE:
        raise ValueError('Invalid ingestion batch')
    staging = name + f'_load_b{batch}'
    identifier(staging)
    key = f'upload_{name}_b{batch}'
    path = backend.event_path(key)
    with backend.upload_slots:
        backend.check()
        if path.exists():
            event = json.loads(path.read_text())
            if event['status'] == 'SUCCESS':
                return event  # In particular, never retransmit a successful Upsert.
            columns, _, _ = _schemas(columns, backend.config.get('hints', {}).get('odps.sql.timezone', 'UTC'))
            if (event.get('transport') != TRANSPORT or event.get('table') != name
                    or event.get('batch') != batch or event.get('staging_table') != staging
                    or event.get('columns') != [list(column) for column in columns]
                    or event.get('apply_key') != f'apply_{name}_b{batch}'):
                raise UnknownSubmission('Upload contract changed or legacy upload is uncertain: ' + key)
            if event['status'] in ('STAGED', 'APPLYING', 'APPLY_UNCERTAIN'):
                return _apply(backend, path, event)
            raise UnknownSubmission('Upload not committed with certainty: ' + key)

        columns, native_schema, arrow_schema = _schemas(
            columns, backend.config.get('hints', {}).get('odps.sql.timezone', 'UTC'))
        rows = iter(rows)
        missing = object()
        first = next(rows, missing)
        if first is missing:
            event = dict(key=key, status='SUCCESS', purpose='source_upload', table=name, batch=batch,
                         transport=TRANSPORT, rows_written=0, rows_committed=0, upload_seconds=0,
                         apply_latency_seconds=None, cpu_seconds=0, latency_seconds=0)
            atomic_json(path, event)
            return event
        event = dict(key=key, status='CREATING_STAGING', purpose='source_upload', table=name,
                     batch=batch, staging_table=staging, transport=TRANSPORT,
                     columns=[list(column) for column in columns], upload_id=None, instance_id=None,
                     create_key='create_' + staging, apply_key=f'apply_{name}_b{batch}',
                     rows_written=0, stage_committed=False, upload_seconds=0,
                     apply_latency_seconds=None, cpu_seconds=0,
                     cpu_method='client uploading thread CPU seconds; excludes SDK I/O thread and server SQL',
                     physical_key='batch * 1000000000000 + 1-based row_index')
        atomic_json(path, event)  # Before any staging DDL or UploadSession creation.
        started, cpu_started = time.monotonic(), time.thread_time()

        def progress():
            event.update(upload_seconds=time.monotonic() - started,
                         cpu_seconds=time.thread_time() - cpu_started)
            atomic_json(path, event)

        try:
            definitions = ', '.join(identifier(column) + ' ' + kind for column, kind in columns)
            suffix = ', ' + definitions if definitions else ''
            sql = (f'CREATE TABLE {identifier(staging)} (_ingest_id BIGINT{suffix}) '
                   "TBLPROPERTIES ('transactional'='false')")
            created, _ = backend.execute(event['create_key'], sql, 'source_staging_ddl')
            if created.get('status') != 'SUCCESS' or not created.get('instance_id'):
                raise UnknownSubmission('Staging DDL has no successful instance receipt')
            event.update(status='CREATING_UPLOAD', create_instance_id=created['instance_id'])
            progress()
            backend.check()
            tunnel = TableTunnel(backend.client(), project=backend.config['project'])
            # SDK session creation and commit otherwise retry ambiguous POST
            # failures internally. The option context is thread/context-local.
            with option_context({'retry_times': 0, 'retry_delay': 0}):
                session = tunnel.create_upload_session(staging)
            event.update(upload_id=session.id, status='UPLOADING')
            progress()  # Record original UploadID before opening or writing block 0.
            if not event['upload_id']:
                raise UnknownSubmission('UploadSession has no original ID')
            if odps_schema_to_arrow_schema(session.schema) != native_schema:
                raise UnknownSubmission('UploadSession schema differs from input columns')
            backend.check()
            # SDK 0.12.5.1: explicit block_id uses streaming ArrowWriter. Neither
            # a partial live stream nor its generator is replayable. FlowExceeded
            # therefore fails closed here, rather than retrying writer.write().
            with session.open_arrow_writer(0, compress=True) as writer:
                for record_batch, count in _record_batches(first, rows, batch, arrow_schema):
                    backend.check()
                    writer.write(record_batch)
                    event['rows_written'] = count
                    progress()
            event['status'] = 'COMMITTING'
            progress()
            backend.check()
            # TableUploadSession.commit explicitly permits ONE call only. Do not
            # retry even FlowExceeded: no documented idempotence for this POST.
            with option_context({'retry_times': 0, 'retry_delay': 0}):
                session.commit([0])
            session.reload()
            if session.id != event['upload_id'] or session.status.value != 'CLOSED':
                raise UnknownSubmission('Original UploadSession has no CLOSED commit receipt')
            event.update(status='STAGED', stage_committed=True, rows_staged=event['rows_written'])
            progress()
        except Exception as error:
            event['error'] = backend._redact(str(error))
            progress()  # Preserve phase and original ID, including an uncertain commit.
            raise UnknownSubmission(event['error']) from None
        return _apply(backend, path, event)
