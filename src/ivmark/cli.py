# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Local data export, workload inspection and verification."""
from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
import re
import sys

COMMANDS = {"data": "ivmark.data.files", "verify": "ivmark.verify"}


def _integer_option(minimum, maximum):
    def parse(text):
        if not re.fullmatch(r"-?(?:0|[1-9][0-9]*)", text) or len(text) > 21:
            raise argparse.ArgumentTypeError("Expected a strict decimal integer")
        value = int(text)
        if not minimum <= value <= maximum:
            raise argparse.ArgumentTypeError(f"Expected an integer in {minimum}..{maximum}")
        return value
    return parse


class _DataParser(argparse.ArgumentParser):
    def parse_args(self, args=None, namespace=None):
        result = super().parse_args(args, namespace)
        if result.config is not None and (result.seed is not None or result.example is not None):
            self.error("--config cannot be combined with --scale/--seed/--example")
        if result.example is not None and result.shards != 1:
            self.error("--example requires --shards 1")
        return result


class _VerifyParser(argparse.ArgumentParser):
    def parse_args(self, args=None, namespace=None):
        result = super().parse_args(args, namespace)
        if result.workload:
            if result.deep:
                self.error("--deep is only valid with --input")
            if any(getattr(result, name) is None for name in ("jar", "config", "controls", "output")):
                self.error("--workload requires --jar, --config, --controls and --output")
        else:
            if result.config is not None or result.controls is not None or result.batches is not None:
                self.error("--config, --controls and --batches are only valid with --workload")
            if result.deep and (result.jar is None or result.output is None):
                self.error("--deep requires --jar and --output")
            if not result.deep and result.jar is not None:
                self.error("--jar requires --deep or --workload")
        if result.batches is None:
            result.batches = 0
        return result


def command_parser(command):
    parser_type = _DataParser if command == "data" else _VerifyParser if command == "verify" else argparse.ArgumentParser
    parser = parser_type(prog="bench " + command, allow_abbrev=False)
    if command == "data":
        parser.description = "Export all 36 history tables and the first N delta batches as local DAT files"
        parser.add_argument("--jar", type=Path, required=True)
        mode = parser.add_mutually_exclusive_group(required=True)
        mode.add_argument("--config", type=Path, help="Versioned benchmark-data-v1 configuration")
        mode.add_argument("--scale", type=_integer_option(1, 100000),
                          choices=(1, 10, 100, 300, 1000, 3000, 10000, 30000, 100000))
        parser.add_argument("--seed", type=_integer_option(-(1 << 63), (1 << 63) - 1), default=None)
        parser.add_argument("--example", type=_integer_option(1, 100), default=None)
        parser.add_argument("--batches", type=_integer_option(0, 128), required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--reuse-history", type=Path, metavar="EXPORT_ROOT",
                            help="Copy B0 from a complete compatible local DAT export; generate all deltas normally")
        parser.add_argument("--shards", type=_integer_option(1, 128), default=1)
        parser.add_argument("--adaptive-shards", dest="adaptive_shards", action="store_true", default=True,
                            help="Use shards=1 for delta batches and small history tables; keep --shards for large history fact tables (default)")
        parser.add_argument("--uniform-shards", dest="adaptive_shards", action="store_false",
                            help="Legacy mode: use uniform --shards across all tables and phases")
        parser.add_argument("--workers", type=_integer_option(1, 128), default=1)
        parser.add_argument("--timeout", type=_integer_option(1, 86400), default=86400,
                            help="Per Java call, in seconds; not a whole-run limit")
    elif command == "workload":
        parser.description = "Inspect the 72-view SQL workload (+ 2 clock helpers) without connecting or running Java"
        parser.add_argument("--output", type=Path, help="A new JSON description file")
    elif command == "verify":
        parser.description = "Verify local exports or bounded workload behavior; never connect to a cloud engine"
        mode = parser.add_mutually_exclusive_group(required=True)
        mode.add_argument("--input", type=Path, help="A complete local DAT export")
        mode.add_argument("--workload", action="store_true", help="Verify the workload on a bounded local example")
        parser.add_argument("--deep", action="store_true", help="Check bounded source relationships and delta snapshots")
        parser.add_argument("--checksum-only", action="store_true",
                            help="With --input, verify file sizes, SHA-256 digests and receipts without row-by-row parsing")
        parser.add_argument("--jar", type=Path)
        parser.add_argument("--config", type=Path)
        parser.add_argument("--controls", type=Path)
        parser.add_argument("--batches", type=_integer_option(0, 128), default=None)
        parser.add_argument("--output", type=Path, help="A new local verification directory")
    else:
        raise ValueError("Unknown command: " + command)
    return parser


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(description="Local data generation, the SQL workload and verification")
    parser.add_argument("command", choices=["data", "workload", "verify"])
    if not argv or argv[0] in ("-h", "--help"):
        parser.print_help()
        return 0
    command = parser.parse_args(argv[:1]).command
    command_options = command_parser(command)
    args = command_options.parse_args(argv[1:])
    try:
        if command == "workload":
            from ivmark.workload.definition import load_workload
            description = load_workload()
            document = json.dumps(description, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
            if args.output is not None:
                from ivmark.verify import write_description
                write_description(args.output, document)
            else:
                print(document, end="")
            return 0
        module = importlib.import_module(COMMANDS[command])
        result = module.run(args)
        return 0 if result is None else result
    except (ValueError, OSError) as error:
        command_options.error(str(error))
