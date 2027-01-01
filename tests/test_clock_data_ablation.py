import importlib.util
from pathlib import Path

import pytest


def _load_ablation_module():
    path = Path(__file__).resolve().parents[1] / "paper" / "experiments" / "run_clock_data_ablation.py"
    spec = importlib.util.spec_from_file_location("run_clock_data_ablation", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _base_config():
    return {
        "batches": 2,
        "controls": [
            {"clock": {"observed_start": "2003-01-01", "observed_end": "2003-04-30", "report_as_of": "2003-03-31"}},
            {"clock": {"observed_start": "2003-01-01", "observed_end": "2003-04-30", "report_as_of": "2003-04-01"}},
            {"clock": {"observed_start": "2003-01-01", "observed_end": "2003-04-30", "report_as_of": "2003-04-02"}},
        ],
        "data": {"scale": 100, "cdc": {"delta_size": "S3", "intensity": "1", "profile": "C-etl"}},
    }


def test_data_only_freezes_clock_and_keeps_data():
    mod = _load_ablation_module()
    cfg = mod.build_mode_config(_base_config(), "data-only")
    assert [c["clock"]["report_as_of"] for c in cfg["controls"]] == [
        "2003-03-31", "2003-03-31", "2003-03-31"
    ]
    assert cfg["data"]["cdc"]["intensity"] == "1"
    assert cfg["data"]["cdc"]["profile"] == "C-etl"


def test_clock_only_advances_clock_and_zeroes_data():
    mod = _load_ablation_module()
    cfg = mod.build_mode_config(_base_config(), "clock-only")
    assert [c["clock"]["report_as_of"] for c in cfg["controls"]] == [
        "2003-03-31", "2003-04-07", "2003-04-14"
    ]
    assert cfg["data"]["cdc"]["intensity"] == "0"


def test_combined_advances_clock_and_keeps_data():
    mod = _load_ablation_module()
    cfg = mod.build_mode_config(_base_config(), "combined")
    assert [c["clock"]["report_as_of"] for c in cfg["controls"]] == [
        "2003-03-31", "2003-04-07", "2003-04-14"
    ]
    assert cfg["data"]["cdc"]["intensity"] == "1"
    assert cfg["data"]["cdc"]["profile"] == "C-etl"


def test_write_ablation_configs_creates_all_three(tmp_path):
    mod = _load_ablation_module()
    written = mod.write_ablation_configs(_base_config(), tmp_path, list(mod.MODES))
    assert set(written) == {"data-only", "clock-only", "combined"}
    for path in written.values():
        assert path.is_file()


def test_invalid_mode_rejected():
    mod = _load_ablation_module()
    with pytest.raises(ValueError):
        mod.build_mode_config(_base_config(), "unknown")
