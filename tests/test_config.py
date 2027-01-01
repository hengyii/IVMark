# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Public data configuration only: no platform, session or legacy wrappers."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from ivmark.data.config import DataConfig
from ivmark.data.model import canonical
from ivmark.errors import ConfigError


def test_generate_datagen_config():
    spec = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 100, "seed": 7,
                                "cdc": {"profile": "C-oltp", "delta_size": "S4"}})
    assert (spec.scale, spec.seed, spec.example) == (100, 7, 0)
    assert spec.profile == "C-oltp" and spec.delta_size == "S4"
    assert "jar" not in spec.to_dict()
    assert spec.to_java_config()["generate"]["jar"] == ""


def test_reuse_datagen_rejected(tmp_path):
    with pytest.raises(ConfigError):
        DataConfig.from_dict({"type": "reuse", "reuse": {"dir": str(tmp_path)},
                              "cdc": {"profile": "C-etl", "delta_size": "S3"}})


def test_missing_datagen_rejected():
    with pytest.raises(ConfigError, match="version"):
        DataConfig.from_dict({"scale": 1})


def test_generate_requires_scale():
    with pytest.raises(ConfigError, match="scale"):
        DataConfig.from_dict({"version": "benchmark-data-v1"})


@pytest.mark.parametrize("field", ["engine", "endpoint", "project", "token", "jar", "resource",
                                   "session", "budget", "hints", "mv", "query", "queryset",
                                   "queries_dir", "datagen", "generate", "reuse", "bench"])
def test_public_data_config_rejects_nondata_fields(field):
    with pytest.raises(ConfigError, match="未知字段"):
        DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1, field: {}})


@pytest.mark.parametrize("field", ["engine", "jar", "mv", "budget", "hints", "sample_limit"])
def test_cdc_cannot_hide_platform_or_generation_options(field):
    with pytest.raises(ConfigError, match="未知字段"):
        DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1, "cdc": {field: 1}})


def test_shipped_example_config_is_valid():
    path = Path(__file__).resolve().parents[1] / "examples/data.json"
    config = DataConfig.from_dict(json.loads(path.read_text(encoding="utf-8")))
    assert config.scale == 1 and 1 <= config.example <= 100
    assert config.seed == 42 and config.profile == "C-etl" and config.delta_size == "S3"
    assert config.groups == ("catalog_orders", "store_orders", "web_orders")
    # Zero default CDC is intentional for a bounded example: do not change S3 to
    # make a demonstration nonempty. An independent real test uses explicit CDC.
    for group in config.groups:
        assert config.budget(group, config.example, 1).total == 0
        assert config.budget(group, config.example, 2).total == 0


def test_public_and_java_config_roundtrip_without_legacy_aliases():
    config = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 10, "seed": -7,
                                  "example": 2, "cdc": {"intensity": "0"}})
    public = config.to_dict()
    machine = config.to_java_config()
    assert set(public) == {"version", "scale", "seed", "example", "cdc"}
    assert set(machine) == {"type", "generate", "cdc"}
    assert machine["generate"] == {"data_model": "ods_v1", "scale": 10, "seed": -7,
                                   "sample_limit": 2, "jar": ""}
    assert canonical(DataConfig.from_dict(public).to_java_config()) == canonical(machine)
    assert DataConfig.from_java_config(machine).to_dict() == public


@pytest.mark.parametrize("damage", ["host_jar", "old_model", "extra", "sample_alias"])
def test_java_machine_config_is_not_a_legacy_compatibility_layer(damage):
    machine = DataConfig.from_dict({"version": "benchmark-data-v1", "scale": 1}).to_java_config()
    if damage == "host_jar":
        machine["generate"]["jar"] = "local.jar"
    elif damage == "old_model":
        machine["generate"]["data_model"] = "native"
    elif damage == "extra":
        machine["engine"] = {}
    else:
        machine["generate"]["example"] = machine["generate"].pop("sample_limit")
    with pytest.raises(ConfigError):
        DataConfig.from_java_config(machine)
