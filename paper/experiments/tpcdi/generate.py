#!/usr/bin/env python3
# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Run unmodified official DIGen locally, once per new output directory."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scale', type=int, choices=(10, 100), required=True)
    parser.add_argument('--digen-dir', type=Path, required=True,
                        help='Your legally installed official DIGen directory containing DIGen.jar and pdgf')
    parser.add_argument('--output', type=Path, required=True,
                        help='New absolute private generation directory outside the repository; parent must exist')
    parser.add_argument('--java', help='Explicit Java executable; otherwise java is resolved from PATH')
    parser.add_argument('--accept-license', action='store_true', required=True,
                        help='Explicitly accept the official DIGen/PDGF license before any YES response')
    args = parser.parse_args()
    output = args.output
    if not output.is_absolute():
        parser.error('--output must be an absolute path')
    if output.exists() or output.is_symlink():
        parser.error('output already exists; refusing to overwrite or retry')
    output = output.resolve()
    if output.is_relative_to(REPOSITORY_ROOT):
        parser.error('official generator binaries and runtime output must remain outside the repository')
    if not output.parent.is_dir():
        parser.error('output parent must already exist')
    official = args.digen_dir.resolve()
    if not (official / 'DIGen.jar').is_file() or not (official / 'pdgf').is_dir():
        parser.error('--digen-dir must contain your official DIGen.jar and pdgf installation')
    java = shutil.which(args.java or 'java')
    if java is None:
        parser.error('Java executable not found; install a compatible Java or specify --java')
    output.mkdir(mode=0o700)  # Exclusive creation also prevents concurrent reuse.
    events_path = output / 'generation_events.jsonl'
    with events_path.open('x', encoding='utf-8', buffering=1) as events:
        def event(kind, **fields):
            record = dict(time=timestamp(), event=kind, scale=args.scale,
                          output=str(output), **fields)
            events.write(json.dumps(record, ensure_ascii=False) + '\n')
            print(json.dumps(record, ensure_ascii=False), flush=True)

        event('preparing', pid=os.getpid(), official=str(official), license_accepted=args.accept_license)
        process = None
        try:
            runtime = output / '_digen_runtime'
            runtime.mkdir()
            shutil.copy2(str(official / 'DIGen.jar'), str(runtime / 'DIGen.jar'))
            shutil.copytree(str(official / 'pdgf'), str(runtime / 'pdgf'),
                            ignore=shutil.ignore_patterns('logs', 'output'))
            (runtime / 'pdgf/logs').mkdir(exist_ok=True)
            command = [java, '-jar', str(runtime / 'DIGen.jar'),
                       '-sf', str(args.scale), '-o', str(output), '-jvm', '-Xmx2g -XX:ActiveProcessorCount=1']
            # DIGen resolves PDGF_HOME=pdgf relative to its working directory.
            # Keep stdin open: the official wrapper loops on EOF otherwise.
            pending = b''
            tail = b''
            error_seen = False
            with (output / 'stdout.log').open('xb', buffering=0) as log:
                process = subprocess.Popen(command, cwd=str(runtime),
                                           stdin=subprocess.PIPE,
                                           stdout=subprocess.PIPE,
                                           stderr=subprocess.STDOUT)
                event('started', pid=process.pid, command=command, cwd=str(runtime),
                      stdout=str(output / 'stdout.log'))
                while True:
                    chunk = process.stdout.read1(8192)
                    if not chunk:
                        break
                    log.write(chunk)  # Preserve stdout and stderr verbatim.
                    tail = (tail + chunk)[-8192:]
                    if not error_seen and (b'Exception' in tail or
                                           b'DIGen failed' in tail):
                        error_seen = True
                        event('diagnostic', evidence=tail.decode('utf-8', 'replace'),
                              action='preserve evidence; no automatic retry')
                    if b'DIGen failed with non-zero return code from PDGF.' in tail:
                        # Official DIGen does not exit on child failure: its stdin
                        # forwarding thread stays blocked even after PDGF exits.
                        event('pdgf_failed', evidence=tail.decode('utf-8', 'replace'),
                              action='terminate blocked wrapper; no retry')
                        process.terminate()
                        continue
                    pending += chunk
                    while True:
                        prompts = ((b'press [ENTER] to show them', ''),
                                   (b'and press [ENTER]', 'YES'))
                        matches = [(pending.find(token), token, reply)
                                   for token, reply in prompts if token in pending]
                        if not matches:
                            pending = pending[-8192:]
                            break
                        index, token, reply = min(matches, key=lambda item: item[0])
                        pending = pending[index + len(token):]
                        event('stdin', text=reply)
                        process.stdin.write((reply + '\n').encode('utf-8'))
                        process.stdin.flush()
                exit_code = process.wait()
            process.stdin.close()
            process.stdout.close()
            report = output / 'digen_report.txt'
            batches = {name: (output / name).is_dir()
                       for name in ('Batch1', 'Batch2', 'Batch3')}
            # Metadata only: no hashes, content scans, row counts, or audit runs.
            file_bytes = {str(path.relative_to(output)): path.stat().st_size
                          for path in output.rglob('*')
                          if path.is_file() and '_digen_runtime' not in path.relative_to(output).parts
                          and path != events_path}
            success = exit_code == 0 and report.is_file() and report.stat().st_size > 0 and all(batches.values())
            event('finished', exit_code=exit_code, success=success,
                  report=str(report), report_exists=report.is_file(),
                  batches=batches, file_bytes=file_bytes, diagnostic_seen=error_seen)
            return 0 if success else 1
        except Exception as exc:
            if process is not None and process.poll() is None:
                # Ask PDGF to exit as well as terminating its official wrapper.
                try:
                    process.stdin.write(b'exit\n')
                    process.stdin.flush()
                except (OSError, ValueError):
                    pass
                process.terminate()
                process.wait()
            event('failed', error=str(exc), action='no automatic retry; retain all artifacts')
            return 1


if __name__ == '__main__':
    sys.exit(main())
