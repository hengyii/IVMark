# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Paper experiments: local configuration preview by default; writing requires --execute."""
from __future__ import annotations

import argparse
from importlib import import_module
import json
import os
from pathlib import Path
import signal
import sys
import time

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    __package__ = "paper.experiments"

from .common import B0ResumeBlocked, Stop, checked_config, digest, exercise, prepare_systemy_b0_resume, prepare_run
from .journal import JournalError, atomic_write, read_json, session_lock, _directory_fd


def collect_systemx_metrics(output, connection):
    from datetime import datetime, timedelta, timezone
    import time
    from . import systemx as sf

    if not output.is_absolute():
        raise ValueError('Expected absolute path to an existing SystemX ledger')
    with session_lock(output, readonly=True):
        plan = read_json(output / 'binding.json')
        report = read_json(output / 'report.json')
        cfg = plan['config']
        if (cfg['platform'] != 'systemx' or connection.get('target') != cfg['target']
                or report['plan_sha256'] != plan['plan_sha256']
                or report['status'] not in {'COMPLETE', 'PARTIAL_COVERAGE', 'STOPPED_OR_FAILED'}):
            raise ValueError('Collection requires a matching terminal SystemX ledger and connection')
        target = sf._target(cfg['target'])
        scope = target['database'] + '.' + target['schema']
        refreshes = {}

        def record(batch, node, side, evidence, command_id):
            table = scope + '.' + sf.identifier(cfg['namespace'] + '_' + node + '_' + side)
            if evidence.get('dynamic_table', table) != table or evidence['state'] != 'SUCCEEDED':
                raise ValueError('Refresh evidence does not identify the bound dynamic table')
            refreshes[(batch, node, side)] = {**evidence, 'dynamic_table': table,
                                              'batch': batch, 'node': node, 'side': side,
                                              'original_statement_id': sf._id(command_id)}

        for batch in report['batches']:
            for node, row in batch['queries'].items():
                for side, evidence in row.get('refresh_evidence', {}).items():
                    record(batch['batch_id'], node, side, evidence, row['publication']['submissions'][side])
        events_path = output / 'platform-events.json'
        if events_path.exists():
            for event in read_json(events_path)['events']:
                if (event.get('operation') != 'manual_refresh'
                        or event.get('plan_sha256') != plan['plan_sha256'] or not event.get('native_refresh')):
                    continue
                side = event.get('refresh_side', event.get('side'))
                if side in {'full', 'inc'}:
                    record(event.get('refresh_batch', event.get('publication_batch')),
                           event.get('refresh_node', event.get('publication_node')), side,
                           event['native_refresh'], event['statement_id'])

        stop = Stop({'timeout_seconds': 60, 'deadline_utc':
                     (datetime.now(timezone.utc) + timedelta(minutes=15)).isoformat()})
        if refreshes:
            client = sf.connect(connection)
            try:
                sf._check_client(client, stop)

                def read(operation, sql, limit):
                    stop.check()
                    iid = None

                    def remember(assigned):
                        nonlocal iid
                        iid = assigned

                    try:
                        client.submit(sql, 60, remember)
                        client.wait(iid, stop, time.monotonic() + 60)
                        return sf._records(*client.result(iid, limit))
                    except sf.SQLFailure:
                        return None
                    except BaseException:
                        if iid:
                            try:
                                client.cancel(iid)
                            except Exception:
                                pass
                        raise

                result = sf.collect_refresh_metrics(list(refreshes.values()), read)
            finally:
                client.transport.close()
        else:
            result = sf.collect_refresh_metrics([], None)
        path = output / 'systemx-refresh-metrics.json'
        if path.exists():
            previous = read_json(path)
            if previous.get('plan_sha256') != plan['plan_sha256']:
                raise ValueError('Existing metrics belong to a different experiment')
            sf.retain_observed_refresh_metrics(result, previous)
        atomic_write(path, {**result, 'plan_sha256': plan['plan_sha256']})
    return {'refreshes': len(refreshes), 'sources': result['sources']}


def collect_systemy_metrics(output, connection):
    from datetime import datetime, timedelta, timezone
    from . import systemy as db

    with session_lock(output, readonly=True):
        plan = read_json(output / 'binding.json')
        report = read_json(output / 'report.json')
        cfg = plan['config']
        signature = plan['plan_sha256']
        if (cfg['platform'] != 'systemy' or connection.get('target') != cfg['target']
                or digest({k: v for k, v in plan.items() if k != 'plan_sha256'}) != signature
                or report['plan_sha256'] != signature
                or report['status'] not in {'COMPLETE', 'PARTIAL_COVERAGE', 'STOPPED_OR_FAILED'}):
            raise ValueError('Collection requires a matching terminal SystemY ledger and connection')
        continued = os.path.lexists(output / db.B1_EVIDENCE)
        if continued and (report.get('continued_from') != db.B1_EVIDENCE
                          or read_json(output / db.B1_EVIDENCE)['plan_sha256'] != signature):
            raise ValueError('B1 metric collection requires a matching continuation report')
        output_file = output / (db.B1_METRICS if continued else 'systemy-refresh-metrics.json')
        previous = read_json(output_file) if output_file.exists() else {'plan_sha256': signature, 'refreshes': []}
        if previous['plan_sha256'] != signature:
            raise ValueError('Existing refresh metrics belong to another run')

        def identity(row):
            return db.update_identity(*(row[k] for k in ('workspace_id', 'pipeline_id', 'update_id')))

        prior = {identity(row): row['billing'] for row in previous['refreshes']}
        refreshes = {}
        events = output / 'platform-events.json'
        if events.exists():
            for event in read_json(events)['events']:
                row = event.get('refresh_terminal')
                node, batch, side = (event.get(k) for k in ('publication_node', 'publication_batch', 'side'))
                if not row or event.get('publication_plan') != signature:
                    continue
                if (node not in plan['selected'] or type(batch) is not int or side not in {'inc', 'full'}
                        or row.get('state') != 'COMPLETED' or row.get('batch') != batch
                        or row.get('statement_id') != event.get('statement_id')
                        or row.get('target') != cfg['namespace'] + '_' + node + '_' + side):
                    raise ValueError('Refresh evidence does not bind the original statement and MV')
                if continued and batch == 0:
                    continue  # Original B0 observations remain exactly as collected.
                key = identity(row)
                if key in refreshes:
                    raise ValueError('Original SystemY update reused')
                refreshes[key] = {**row, 'query': node, 'side': side}
        observed_at = datetime.now(timezone.utc)
        billing_error = None
        if refreshes:
            client = db.connect(connection)
            stop = Stop({'timeout_seconds': 120, 'deadline_utc': (observed_at + timedelta(minutes=20)).isoformat()})

            def read(key, sql, limit):
                statement = stop.admit(lambda: client.submit(sql))
                try:
                    client.wait(statement, stop)
                    return client.result(statement, limit)
                finally:
                    if statement.payload['status']['state'] in {'PENDING', 'RUNNING'}:
                        client.cancel(statement.id)

            try:
                billed = db.collect_update_dbu(read, refreshes.values())
            except Exception as error:
                billing_error, billed = type(error).__name__, {}
            finally:
                client.transport.close()
        else:
            billed = {}
        for key, row in refreshes.items():
            current = billed.get(key, {'dbu': None, 'matched_records': None, 'coverage': 'QUERY_UNAVAILABLE'})
            current = {**current, 'observed_at': observed_at.isoformat()}
            if billing_error and key in prior:
                current = {**prior[key], 'latest_attempt': current}
            row['billing'] = current
        result = {'plan_sha256': signature, 'refreshes': list(refreshes.values()), 'billing_error': billing_error}
        atomic_write(output_file, result)
    return {'refreshes': len(refreshes), 'billing_observed': sum(r['billing']['dbu'] is not None for r in refreshes.values()),
            'billing_error': billing_error}


_R4_OUTPUT = Path(os.environ.get('IVMARK_R4_OUTPUT', 'runs/ivm_sf10_b0copy_r4'))


def _resume_systemy_b0(args, raw, config):
    from . import systemy as db

    output = args.output
    b1 = args.resume_systemy_b1
    postload = args.resume_systemy_b0_postload is not None
    apply_authorization = args.resume_systemy_b0_postload or args.resume_systemy_b0_apply
    if not output.is_absolute() or output.resolve(strict=True) != output:
        raise B0ResumeBlocked('Resume requires the canonical absolute path of the original ledger')
    if (b1 or apply_authorization) and output != _R4_OUTPUT:
        raise B0ResumeBlocked('This one-shot requires the original r4 ledger, not a copy')
    lock_name = '.paper-writer-' + digest({k: config[k] for k in ('platform', 'target', 'namespace')})
    # Require both pre-existing locks. No fresh namespace or replacement ledger is allowed.
    with session_lock(output.parent / lock_name, readonly=True), session_lock(output, readonly=True):
        plan = read_json(output / 'binding.json')
        source_files = prepare_systemy_b0_resume(raw, args.jar, args.input, plan,
                                                    partial_apply=bool(b1 or apply_authorization))
        if output.is_relative_to(source_files.directory.resolve(strict=True)):
            raise B0ResumeBlocked('The experiment ledger must stay outside the frozen export')
        platform = db.SystemYExperiment(None, plan, output, args.jar, source_files=source_files, audit_only=bool(b1))
        source_files.stop = platform.stop
        previous = {sig: signal.signal(sig, lambda *_: platform.stop.request()) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            report_path = output / 'report.json'
            checkpoint = None
            if b1:
                checkpoint = platform.audit_b1_resume(read_json(b1))
                if not args.execute:
                    for batch in range(config['batches'] + 1):
                        for table in platform.workload['input_tables']:
                            source_files.paths(batch, table)
                platform.stop.check()
                if not args.connection:
                    print(json.dumps({'status': 'B1_OFFLINE_CHECK_VERIFIED', 'plan_sha256': plan['plan_sha256'],
                                      'excluded': sorted(checkpoint[1])}))
                    return 0
            elif apply_authorization:
                platform.audit_b0_apply_resume(read_json(report_path), read_json(apply_authorization), postload=postload)
            else:
                platform.audit_b0_resume(read_json(report_path), read_json(args.resume_systemy_b0))
            connection = read_json(args.connection)
            if connection.get('target') != config['target']:
                raise B0ResumeBlocked('External connection target differs from the original frozen target')
            platform.stop.check()
            platform.client = db.connect(connection)
            try:
                if b1 and not args.execute:
                    try:
                        platform._begin_b1_resume(verify_only=True)
                    finally:
                        platform.cancel_originals()
                    print(json.dumps({'status': 'B1_READ_ONLY_CHECK_VERIFIED', 'plan_sha256': plan['plan_sha256'],
                                      'excluded': sorted(checkpoint[1])}))
                    return 0
                if b1:
                    report = exercise(platform, plan, report_path, source_files=source_files, b1_checkpoint=checkpoint)
                else:
                    report = exercise(platform, plan, report_path, source_files=source_files,
                                      resumed_b0=not apply_authorization, resumed_b0_apply=bool(apply_authorization))
            finally:
                platform.client.transport.close()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
    # Refresh billing is a separate explicit operation, not part of original run admission.
    print(json.dumps({'status': report['status'], 'plan_sha256': plan['plan_sha256']}))
    return 0 if report['status'] == 'COMPLETE' else 2


_FRESH_SF10_OUTPUT = Path(os.environ.get('IVMARK_FRESH_SF10_OUTPUT', 'runs/ivm_sf10_fresh8h'))


def _resume_fresh_systemy_b1(args, raw, config):
    from . import systemy as db

    output = args.output
    require = db._fresh_b1_require
    require(output == _FRESH_SF10_OUTPUT and output.resolve(strict=True) == output,
            'requires the canonical original fresh SF10 ledger')
    lock_name = '.paper-writer-' + digest({k: config[k] for k in ('platform', 'target', 'namespace')})
    with session_lock(output.parent / lock_name, readonly=True), session_lock(output, readonly=True):
        original = read_json(output / 'binding.json')
        stop = Stop(config['limits'])
        require(time.time() < stop.deadline, 'original deadline expired')
        require(original.get('plan_sha256') == db.FRESH_B1_PLAN
                and digest({k: v for k, v in original.items() if k != 'plan_sha256'}) == db.FRESH_B1_PLAN,
                'not the original plan')
        current, files = prepare_run(raw, args.jar, args.input)
        current['host_sha256'].update(db.FRESH_B1_HOST)
        require(all(v == original.get(k) for k, v in current.items() if k != 'plan_sha256'),
                'original runner, configuration, export, JAR or workload binding differs')
        db.bind_cdc_upload(current, Path(original['systemy_cdc_upload']['directory']))
        require(current['systemy_cdc_upload'] == original['systemy_cdc_upload'], 'preupload binding differs')
        platform = db.SystemYExperiment(None, original, output, args.jar, source_files=files, audit_only=True)
        files.stop = platform.stop
        previous = {sig: signal.signal(sig, lambda *_: platform.stop.request()) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            checkpoint = platform.audit_fresh_b1()
            if not args.execute:
                print(json.dumps({'status': 'FRESH_B1_OFFLINE_CHECK_VERIFIED', 'plan_sha256': db.FRESH_B1_PLAN,
                                  'reusable_stages': len(platform.prepared), 'remaining_receipts': len(platform._fresh_b1_uploads)}))
                return 0
            connection = read_json(args.connection)
            require(connection.get('target') == config['target'], 'connection target differs from original')
            platform.stop.check()
            platform.client = db.connect(connection)
            try:
                report_path = output / db.FRESH_B1_SCOPE / 'report.json'
                report = exercise(platform, original, report_path, source_files=files, b1_checkpoint=checkpoint)
            finally:
                platform.client.transport.close()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
    print(json.dumps({'status': report['status'], 'plan_sha256': db.FRESH_B1_PLAN, 'report': str(report_path)}))
    return 0 if report['status'] == 'COMPLETE' else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--jar", type=Path)
    parser.add_argument('--collect-refresh-metrics', action='store_true',
                        help='Backfill an inactive SystemX or SystemY ledger using read-only queries')
    parser.add_argument("--input", type=Path, help="Import a DAT export instead of configured native generation")
    parser.add_argument("--execute", action="store_true")
    resumes = parser.add_mutually_exclusive_group()
    resumes.add_argument('--resume-systemy-b0', type=Path, metavar='AUTHORIZATION_JSON',
                         help='Explicitly attach to a verified interrupted frozen-DAT B0 staging ledger')
    resumes.add_argument('--resume-systemy-b0-apply', '--resume', type=Path, metavar='AUTHORIZATION_JSON',
                         help='One-shot recovery of the original SystemY r4 B0 partial apply')
    resumes.add_argument('--resume-systemy-b0-postload', type=Path, metavar='AUTHORIZATION_JSON',
                         help='One-shot continuation of the original SystemY r4 after all B0 loads')
    resumes.add_argument('--resume-systemy-b1', type=Path, metavar='AUTHORIZATION_JSON',
                         help='Audit finalized r4 B0 locally, verify live with --connection, or continue B1/B2 with --execute')
    resumes.add_argument('--resume-systemy-fresh-b1', action='store_true',
                         help='Audit the exact stopped fresh SF10 ledger offline; add --execute and --connection to continue')
    resumes.add_argument('--reuse-systemy-b0-stages', type=Path, metavar='ORIGINAL_LEDGER',
                         help='Copy verified typed B0 Delta snapshots into a fresh SystemY namespace with --input')
    resumes.add_argument('--copy-systemy-b0-sources', type=Path, metavar='ORIGINAL_LEDGER',
                         help='Copy the verified SF10 r4 final B0 sources into a fresh strict IVM run with --input')
    resumes.add_argument('--import-systemx-b0', action='store_true',
                         help='Import and verify a dedicated full SF100 SystemX B0 donor; no controls, workload or CDC')
    resumes.add_argument('--clone-systemx-b0-sources', type=Path, metavar='DONOR_LEDGER',
                         help='Clone a verified SF100 B0 donor into a fresh same-account SystemX experiment')
    resumes.add_argument('--continue-odps', type=Path, metavar='PREV_OUTPUT_DIR',
                         help='Continue a completed ODPS run from B{last+1}; pair with --add-batches N')
    parser.add_argument('--add-batches', type=int, default=0,
                        help='Number of new ODPS batches to run after --continue-odps')
    parser.add_argument('--upload-jar', action='store_true',
                        help='ODPS only: upload or overwrite the JAR resource if missing or SHA256 mismatches')
    parser.add_argument('--systemy-cdc-upload', type=Path, help='Reuse acknowledged frozen DAT uploads with B0 source copy')
    parser.add_argument('--prepare-inputs', action='store_true',
                        help='Flink only: stage and apply bounded Paimon inputs without starting STREAM')
    parser.add_argument('--ordinary-batch-sql', action='store_true', help='Flink only: measure ordinary retail batch SQL')
    parser.add_argument('--flink-warehouse', help='Paimon OSS warehouse for ordinary Flink batch SQL')
    parser.add_argument('--flink-concurrent-models', type=int, default=1)
    parser.add_argument("--connection", type=Path, help="Independent external connection config, never serialized into plan")
    parser.add_argument("--output", type=Path, metavar="RUN_OUTPUT_DIR",
                        help="New output directory for run metadata, receipts, and report.json (not paper/results)")
    args = parser.parse_args(argv)
    if args.flink_concurrent_models < 1 or args.flink_concurrent_models > 1 and not args.ordinary_batch_sql:
        parser.error('--flink-concurrent-models requires a positive count and --ordinary-batch-sql for concurrent runs')
    if args.continue_odps:
        parser.error('--continue-odps is not included in the IVMark artifact release')
    if args.collect_refresh_metrics:
        if not args.connection or not args.output or any((args.config, args.jar, args.input, args.execute, args.prepare_inputs,
                                                          args.ordinary_batch_sql, args.flink_warehouse,
                                                          args.resume_systemy_b0, args.resume_systemy_b0_apply,
                                                          args.resume_systemy_b0_postload, args.resume_systemy_b1,
                                                          args.resume_systemy_fresh_b1,
                                                          args.reuse_systemy_b0_stages, args.copy_systemy_b0_sources,
                                                          args.systemy_cdc_upload, args.import_systemx_b0,
                                                          args.clone_systemx_b0_sources)):
            parser.error('--collect-refresh-metrics requires only --connection and --output')
        engine = read_json(args.output / 'binding.json')['config']['platform']
        collectors = {'systemx': collect_systemx_metrics, 'systemy': collect_systemy_metrics}
        if engine not in collectors:
            parser.error('--collect-refresh-metrics only supports SystemX and SystemY')
        result = collectors[engine](args.output, read_json(args.connection))
        print(json.dumps(result))
        return 2 if result.get('billing_error') else 0
    if not args.config or not args.jar:
        parser.error('--config and --jar are required for benchmark runs and previews')
    raw = read_json(args.config)
    config, _ = checked_config(raw)
    engine = config['platform']
    if args.resume_systemy_fresh_b1:
        if (engine != 'systemy' or not all((args.output, args.input)) or args.execute != bool(args.connection)
                or any((args.prepare_inputs, args.ordinary_batch_sql, args.flink_warehouse, args.systemy_cdc_upload))):
            parser.error('Fresh SF10 B1 requires --output and --input, with both --execute and --connection or neither')
        try:
            return _resume_fresh_systemy_b1(args, raw, config)
        except B0ResumeBlocked as error:
            print(json.dumps({'status': 'FRESH_B1_RESUME_BLOCKED', 'reason': str(error)}), file=sys.stderr)
            return 1
    b1 = args.resume_systemy_b1
    resume = b1 or args.resume_systemy_b0 or args.resume_systemy_b0_apply or args.resume_systemy_b0_postload
    if args.systemy_cdc_upload and not args.copy_systemy_b0_sources:
        parser.error('--systemy-cdc-upload requires --copy-systemy-b0-sources')
    if args.reuse_systemy_b0_stages or args.copy_systemy_b0_sources:
        if (engine != 'systemy' or not all((args.execute, args.connection, args.output, args.input))
                or any((args.prepare_inputs, args.ordinary_batch_sql, args.flink_warehouse))):
            parser.error('SystemY B0 copy/reuse requires --execute, --connection, a new --output and --input; no resume')
    if resume:
        if (engine != 'systemy' or not all((args.output, args.input))
                or ((args.execute or not b1) and not args.connection) or (not b1 and not args.execute)
                or any((args.prepare_inputs, args.ordinary_batch_sql, args.flink_warehouse))):
            parser.error('SystemY resume requires --output and --input; --execute requires --connection (B0 always requires both)')
        try:
            return _resume_systemy_b0(args, raw, config)
        except B0ResumeBlocked as error:
            print(json.dumps({'status': 'B1_RESUME_BLOCKED' if b1 else 'B0_RESUME_BLOCKED',
                              'reason': str(error)}), file=sys.stderr)
            return 1
    if args.import_systemx_b0 or args.clone_systemx_b0_sources:
        if (engine != 'systemx' or not all((args.execute, args.connection, args.output, args.input))
                or any((args.prepare_inputs, args.ordinary_batch_sql, args.flink_warehouse))):
            parser.error('SystemX B0 import/clone requires --execute, --connection, a new --output and --input')
    if args.prepare_inputs and (not args.execute or engine != 'flink'):
        parser.error('--prepare-inputs requires explicit Flink execution')
    if (bool(args.ordinary_batch_sql) != bool(args.flink_warehouse) or
            args.ordinary_batch_sql and (not args.execute or engine != 'flink' or args.prepare_inputs)):
        parser.error('--ordinary-batch-sql requires Flink execution with --flink-warehouse, without --prepare-inputs')
    if not args.execute:
        if args.connection or args.output:
            parser.error('Local preview does not accept --connection or --output')
        plan, _ = prepare_run(raw, args.jar, args.input)
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return 0
    if not args.connection or not args.output:
        parser.error('--execute requires --connection and --output')
    stop = Stop(config['limits'])
    stop.check()
    plan, source_files = prepare_run(raw, args.jar, args.input)
    stop.check()
    if source_files is not None and args.output.absolute().is_relative_to(source_files.directory):
        raise ValueError('The experiment ledger must stay outside the frozen export')
    if not args.output.is_absolute() or not args.output.parent.is_dir() or args.output.exists() or args.output.is_symlink():
        raise ValueError("Private output must be a new absolute directory with an existing parent")
    # Reject unsafe ancestors before SDK construction; creation below is descriptor-relative.
    with _directory_fd(args.output.parent):
        pass
    connection = read_json(args.connection)
    if connection.get("target") != config["target"]:
        raise ValueError("External connection target differs from configured target")
    adapter = import_module('.' + engine, __package__)
    if args.reuse_systemy_b0_stages:
        adapter.bind_b0_stage_reuse(plan, source_files, args.reuse_systemy_b0_stages, args.output, stop)
        stop.check()
    if args.copy_systemy_b0_sources:
        adapter.bind_b0_source_copy(plan, source_files, args.copy_systemy_b0_sources, args.output, stop)
        stop.check()
    if args.systemy_cdc_upload:
        adapter.bind_cdc_upload(plan, args.systemy_cdc_upload)
    if args.import_systemx_b0:
        adapter.bind_b0_import(plan, source_files)
    if args.clone_systemx_b0_sources:
        adapter.bind_b0_clone(plan, source_files, args.clone_systemx_b0_sources, args.output, stop)
    stop.check()
    client = adapter.connect(connection)
    with _directory_fd(args.output.parent) as parent:
        os.mkdir(args.output.name, mode=0o700, dir_fd=parent)
        os.fsync(parent)
    atomic_write(args.output / "binding.json", plan)
    # Host namespace lock is independent of run-directory naming. No empty context.
    # Same parent is required for same-host cooperating experiments; remote claim is
    # authoritative across parents and hosts.
    lock_name = ".paper-writer-" + digest({"platform": config["platform"], "target": config["target"], "namespace": config["namespace"]})
    lock_dir = args.output.parent / lock_name
    failure = None
    with session_lock(lock_dir), session_lock(args.output):
        if engine == 'odps':
            platform = adapter.ODPSExperiment(client, plan, args.output, source_files=source_files)
        else:
            experiment = {'systemy': 'SystemYExperiment', 'systemx': 'SystemXExperiment',
                          'flink': 'FlinkExperiment'}[engine]
            platform = getattr(adapter, experiment)(client, plan, args.output, args.jar, source_files=source_files)
        if source_files is not None:
            source_files.stop = platform.stop
        previous = {}
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, lambda *_: platform.stop.request())
        try:
            platform.stop.check()
            if engine == 'flink':
                path = args.output / 'report.json'
                if args.ordinary_batch_sql:
                    report = platform.run_ordinary_batch_sql(adapter.connect(connection), args.flink_warehouse, path,
                                                             concurrent_models=args.flink_concurrent_models)
                else:
                    report = platform.prepare_sources(path, apply=True) if args.prepare_inputs else platform.run(path)
            elif engine == 'odps':
                with platform.writer():
                    report = exercise(platform, plan, args.output / 'report.json', source_files=source_files)
            elif args.import_systemx_b0:
                report = platform.import_b0_sources()
            else:
                report = exercise(platform, plan, args.output / 'report.json', source_files=source_files)
        except Exception as error:
            if engine not in {'systemx', 'systemy'}:
                raise
            failure = error
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
    if args.import_systemx_b0:
        if failure is not None:
            raise failure
        print(json.dumps({'status': report['status'], 'plan_sha256': plan['plan_sha256']}))
        return 0 if report['status'] == 'B0_IMPORTED_VERIFIED' else 2
    if engine == 'systemx':
        try:
            print(json.dumps({'systemx_metrics': collect_systemx_metrics(args.output, connection)}))
        except Exception as error:
            print(json.dumps({'systemx_metrics': 'BACKFILL_REQUIRED', 'error_type': type(error).__name__}),
                  file=sys.stderr)
    if engine == 'systemy':
        try:
            print(json.dumps({'systemy_metrics': collect_systemy_metrics(args.output, connection)}))
        except Exception as error:
            print(json.dumps({'systemy_metrics': 'BACKFILL_REQUIRED', 'error_type': type(error).__name__}),
                  file=sys.stderr)
    if failure is not None:
        raise failure
    print(json.dumps({"status": report["status"], "plan_sha256": plan["plan_sha256"]}))
    successful = 'SOURCES_PREPARED_NOT_STREAM' if args.prepare_inputs else 'COMPLETE'
    return 0 if report['status'] == successful else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt) as error:
        # SDK exceptions can contain credentials/authorization URLs. Never print them.
        payload = {"status": "FAILED", "error_type": type(error).__name__}
        if isinstance(error, JournalError):
            payload["detail"] = str(error)[:300]
        print(json.dumps(payload, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1)
