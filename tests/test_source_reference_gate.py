# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from types import SimpleNamespace

import pytest

from ivmark.data import schema
from ivmark.workload import verify as validate_pipeline


@pytest.mark.parametrize("scd,versioned,expect_fanout", [(True, False, False), (True, True, True), (False, False, True)])
def test_business_identity_references_do_not_require_a_unique_scd_version(monkeypatch, scd, versioned, expect_fanout):
    target_columns = ("business_id", "source_version") if versioned else ("business_id",)
    specs = {
        "source_rows": {"primary_key": ["id"], "business_key": ["id"], "scd": False,
                        "columns": [{"name": "id", "nullable": False}]},
        "target_rows": {"primary_key": ["business_id", "source_version"], "business_key": ["business_id"],
                        "scd": scd, "columns": [{"name": "business_id", "nullable": False}]},
    }
    foreign_key = {"source_table": "source_rows", "target_table": "target_rows",
                   "columns": target_columns, "target_columns": target_columns, "encoding": "identity"}
    monkeypatch.setattr(validate_pipeline, "table_specs", lambda: specs)
    monkeypatch.setattr(schema, "explicit_foreign_keys", lambda: (foreign_key,))
    monkeypatch.setattr(schema, "temporal_reference_roles", lambda: {})
    monkeypatch.setattr(validate_pipeline, "duplicate_keys", lambda connection, table, columns:
                        table == "target_rows" and tuple(columns) == target_columns)
    connection = SimpleNamespace(execute=lambda statement: SimpleNamespace(fetchone=lambda: [0], fetchall=lambda: []))
    failures = validate_pipeline.source_errors(connection)
    assert ("source_rows_FK_FANOUT_target_rows" in failures) is expect_fanout
