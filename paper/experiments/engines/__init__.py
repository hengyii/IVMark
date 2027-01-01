# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Shared SQL engine execution layer for TPC-DS and TPC-DI experiments.

Separate from the top-level IVMark adapters (`odps.py`, `systemx.py`,
`systemy.py`), which it calls for low-level transport helpers.
"""
