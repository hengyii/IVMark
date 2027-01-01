"""Unified CLI entrypoint for TPC-DS experiments across ODPS, SystemX, and SystemY."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re
from threading import BoundedSemaphore

from ..engines.base import atomic_json, load_connection
from ..engines.odps import ODPSEngine
from . import data as tpcds_data
from .platforms import systemy as dbx_platform
from .platforms import odps as odps_platform
from .platforms import systemx as sf_platform


def main(argv=None):
    parser = argparse.ArgumentParser(description='TPC-DS experiments on MaxCompute, SystemX or SystemY')
    parser.add_argument('--connection', type=Path,
                        help='Shared IVMark connection JSON ({target, secrets}); overrides platform flags/env vars')
    parser.add_argument('--engine', choices=('odps', 'systemx', 'systemy'), default='odps')
    parser.add_argument('--phase', choices=('generate', 'load', 'benchmark', 'all', 'backfill'), default='all')
    parser.add_argument('--scale', type=int, choices=(10, 100))
    parser.add_argument('--tools', type=Path)
    parser.add_argument('--data', type=Path)
    parser.add_argument('--resume-systemy', action='store_true', help='Continue a SystemY run using recorded statement IDs')
    group = parser.add_argument_group('SystemX (key-pair auth via named environment references)')
    for field in ('account', 'user', 'role', 'warehouse', 'database', 'schema', 'stage'):
        group.add_argument('--' + field)
    group.add_argument('--private-key-file-env', default='SYSTEMX_PRIVATE_KEY_FILE')
    group.add_argument('--private-key-passphrase-env')
    group.add_argument('--upload-workers', type=int, default=2)
    group.add_argument('--timeout-seconds', type=int, default=3600)
    group.add_argument('--deadline-hours', type=int, default=24)
    parser.add_argument('--shards', type=int, default=8)
    parser.add_argument('--prefix', help='Fresh per-scale identifier prefix, ending in an underscore')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--rounds', type=int, choices=range(1, 20), default=2)
    parser.add_argument('--workers', type=int, default=6)
    parser.add_argument('--cdc-wait', type=int, default=90)
    parser.add_argument('--only', nargs='+', help='Query IDs for a smoke run; default: the complete 103-query workload')
    group = parser.add_argument_group('SystemY (SF10 then SF100, in fresh per-scale schemas)')
    group.add_argument('--host')
    group.add_argument('--http-path')
    group.add_argument('--catalog')
    group.add_argument('--token-env', default='SYSTEMY_TOKEN')
    group.add_argument('--volume', help='Existing UC Volume name in the connection --schema (local DAT input only)')
    for scale in (10, 100):
        group.add_argument(f'--sf{scale}-source', type=Path,
                           help='Pinned Delta manifest: {scale, tables: {table: {relation, id, version, rows}}}')
        group.add_argument(f'--sf{scale}-data', type=Path, help='Frozen local official DSGen .dat directory')
    args = parser.parse_args(argv)
    if min(args.workers, args.shards, args.upload_workers, args.timeout_seconds, args.deadline_hours) < 1 or args.cdc_wait < 0:
        parser.error('Workers, shards and time limits must be positive; CDC wait must be nonnegative')
    conn = None
    if args.connection:
        try:
            conn = load_connection(args.connection)
        except (OSError, ValueError) as error:
            parser.error(str(error))
        target, secrets = conn['target'], conn['secrets']
        if args.engine == 'systemx':
            for field in ('account', 'user', 'role', 'warehouse', 'database', 'schema'):
                if getattr(args, field) is None and target.get(field) is not None:
                    setattr(args, field, target[field])
            if secrets.get('private_key_file_env'):
                args.private_key_file_env = secrets['private_key_file_env']
            if secrets.get('private_key_passphrase_env'):
                args.private_key_passphrase_env = secrets['private_key_passphrase_env']
        elif args.engine == 'systemy':
            for field in ('host', 'http_path', 'catalog', 'schema'):
                if getattr(args, field) is None and target.get(field) is not None:
                    setattr(args, field, target[field])
            if secrets.get('token_env'):
                args.token_env = secrets['token_env']
    if args.engine == 'systemy':
        return dbx_platform.run(args, parser)
    if args.phase == 'backfill' and args.engine != 'systemx':
        parser.error('Backfill is only available for SystemX and SystemY')
    if args.phase != 'backfill' and (args.scale is None or args.tools is None or args.data is None):
        parser.error('This phase requires --scale, --tools and --data')
    if args.phase == 'generate':
        if args.shards == 1:
            tpcds_data.generate(args.tools, args.data, args.scale)
        else:
            def generate_child(child):
                tpcds_data.generate(args.tools, args.data, args.scale, parallel=args.shards, child=child)
            with ThreadPoolExecutor(max_workers=min(args.workers, args.shards)) as pool:
                list(pool.map(generate_child, range(1, args.shards + 1)))
        return 0
    if not args.output or (args.phase != 'backfill'
                           and not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{1,59}_', args.prefix or '')):
        parser.error('Specify --output and, except for backfill, a fresh --prefix ending with an underscore')
    if args.engine == 'systemx':
        return sf_platform.run(args, tpcds_data, parser)
    if conn is not None:
        target, secrets = conn['target'], conn['secrets']
        if not target.get('project') or not target.get('endpoint'):
            parser.error('ODPS connection JSON must define target.project and target.endpoint')
        config = {'project': target['project'], 'endpoint': target['endpoint'],
                  'secrets': secrets, 'upload_mode': 'staged_arrow',
                  'hints': odps_platform.HINTS, 'timeout_seconds': 3600, 'deadline_hours': 24}
    else:
        if not os.environ.get('MC_PROJECT') or not os.environ.get('MC_ENDPOINT'):
            parser.error('Set MC_PROJECT and MC_ENDPOINT or pass --connection for the ODPS connection')
        config = {'project': os.environ['MC_PROJECT'], 'endpoint': os.environ['MC_ENDPOINT'],
                  'secrets': {'access_id_env': 'MC_ACCESS_ID', 'access_key_env': 'MC_ACCESS_KEY'},
                  'upload_mode': 'staged_arrow', 'hints': odps_platform.HINTS, 'timeout_seconds': 3600, 'deadline_hours': 24}
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    source, base = args.prefix + 'src_', args.prefix + 'base_'
    manifest = {'scale': args.scale, 'project': config['project'], 'endpoint': config['endpoint'],
                'prefix': args.prefix, 'tools': str(args.tools.resolve()), 'data': str(args.data.resolve())}
    with (output / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = output / 'run.json'
        if path.exists() and json.loads(path.read_text()) != manifest:
            parser.error('Run manifest does not match the existing output directory')
        atomic_json(path, manifest)
        backend = ODPSEngine(config, output, BoundedSemaphore(args.workers), BoundedSemaphore(args.workers))
        try:
            return odps_platform.run(args, tpcds_data, backend, manifest, source, base)
        except Exception as error:
            print(f'{type(error).__name__}: {backend._redact(str(error))}', flush=True)
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
