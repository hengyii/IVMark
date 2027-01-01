# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Expected local configuration, generation and verification failures."""
from __future__ import annotations


class BenchError(ValueError):
    pass


class ConfigError(BenchError):
    pass


class DataGenError(BenchError):
    pass
