# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""The core package exposes no platform cleanup operations."""
from importlib.util import find_spec

from ivmark.cli import COMMANDS


def test_retired_prefix_cleanup_module_is_not_installed():
    assert find_spec("ivmark.execution") is None


def test_unified_cli_does_not_dispatch_legacy_cleanup():
    assert not any("cleanup" in command or "cleanup" in target for command, target in COMMANDS.items())
