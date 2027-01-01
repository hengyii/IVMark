# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""The single formal SQL workload and its derived topology."""
from .definition import load_workload, topological_waves

__all__ = ["load_workload", "topological_waves"]
