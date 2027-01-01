# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
from types import SimpleNamespace
import json

import pytest

from ivmark import cli
from ivmark import verify


@pytest.mark.parametrize("arguments", [
    ["verify", "--input", "data", "--workload"],
    ["verify", "--input", "data", "--deep"],
    ["verify", "--input", "data", "--deep", "--jar", "generator.jar"],
    ["verify", "--input", "data", "--config", "config.json"],
    ["verify", "--input", "data", "--controls", "controls.json"],
    ["verify", "--input", "data", "--batches", "0"],
    ["verify", "--input", "data", "--jar", "generator.jar"],
    ["verify", "--workload", "--deep"],
    ["verify", "--workload", "--jar", "generator.jar"],
    ["verify", "--workload", "--jar", "generator.jar", "--config", "config.json", "--controls", "controls.json"],
    ["workload", "--engine", "odps"],
    ["data", "--jar", "generator.jar", "--config", "config.json", "--seed", "42", "--batches", "0", "--output", "new"],
    ["data", "--jar", "generator.jar", "--scale", "1", "--example", "12", "--shards", "2", "--batches", "0", "--output", "new"],
])
def test_invalid_modes_fail_before_library_import(monkeypatch, arguments):
    monkeypatch.setattr(cli.importlib, "import_module", lambda _: pytest.fail("Invalid CLI imported implementation"))
    with pytest.raises(SystemExit) as error:
        cli.main(arguments)
    assert error.value.code == 2


def test_integrity_mode_parser_is_local():
    args = cli.command_parser("verify").parse_args(["--input", "export"])
    assert args.input == Path("export")
    assert not args.workload and not args.deep
    assert args.batches == 0
    assert not hasattr(args, "engine")


def test_workload_parser_requires_explicit_local_inputs():
    args = cli.command_parser("verify").parse_args([
        "--workload", "--jar", "generator.jar", "--config", "data.json", "--controls", "controls.json",
        "--batches", "2", "--output", "verification"])
    assert args.workload and args.batches == 2
    assert args.input is None


def test_description_is_exclusive(tmp_path):
    path = tmp_path / "workload.json"
    verify.write_description(path, '{"nodes":[]}\n')
    with pytest.raises(FileExistsError):
        verify.write_description(path, "overwrite")
    assert path.read_text() == '{"nodes":[]}\n'


def test_description_rejects_symlink_ancestry(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "link"
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(OSError):
        verify.write_description(link / "workload.json", "new")
    assert not (target / "workload.json").exists()


@pytest.mark.parametrize("marker", [".git", "manifest.json", ".namespace.lock", ".control", "READY"])
def test_description_rejects_source_or_run_namespace(tmp_path, marker):
    (tmp_path / marker).touch()
    with pytest.raises(ValueError):
        verify.write_description(tmp_path / "workload.json", "new")
    assert not (tmp_path / "workload.json").exists()


def test_generic_lock_does_not_claim_namespace(tmp_path):
    (tmp_path / ".lock").touch()
    verify.write_description(tmp_path / "workload.json", "new")
    assert (tmp_path / "workload.json").read_text() == "new"


def test_report_directory_is_exclusive(tmp_path):
    path = tmp_path / "verification"
    with verify._report_directory(path) as descriptor:
        signature = verify._save(descriptor, {"status": "RUNNING"})
        verify._save(descriptor, {"status": "COMPLETE"}, signature)
    with pytest.raises(FileExistsError):
        with verify._report_directory(path):
            pytest.fail("Existing verification directory reused")
    assert json.loads((path / "report.json").read_text())["status"] == "COMPLETE"


def test_report_refuses_unowned_initial_file(tmp_path):
    path = tmp_path / "verification"
    with verify._report_directory(path) as descriptor:
        (path / "report.json").write_text("user data")
        with pytest.raises(FileExistsError):
            verify._save(descriptor, {"status": "RUNNING"})
    assert (path / "report.json").read_text() == "user data"


def test_report_refuses_changed_owned_file(tmp_path):
    path = tmp_path / "verification"
    with verify._report_directory(path) as descriptor:
        signature = verify._save(descriptor, {"status": "RUNNING"})
        (path / "report.json").write_text("external change")
        with pytest.raises(ValueError, match="ownership"):
            verify._save(descriptor, {"status": "COMPLETE"}, signature)
    assert (path / "report.json").read_text() == "external change"


def test_failed_verification_retains_report(monkeypatch, tmp_path):
    def fail(args):
        raise ValueError("Bad source version")

    monkeypatch.setattr(verify, "_verify", fail)
    path = tmp_path / "verification"
    with pytest.raises(ValueError, match="Bad source version"):
        verify.run(SimpleNamespace(output=path))
    report = json.loads((path / "report.json").read_text())
    assert report["status"] == "FAILED"
    assert report["platform_executed"] is False


def test_successful_verification_retains_local_result(monkeypatch, tmp_path):
    monkeypatch.setattr(verify, "_verify", lambda _: {"integrity_verified": True})
    path = tmp_path / "verification"
    assert verify.run(SimpleNamespace(output=path)) == 0
    report = json.loads((path / "report.json").read_text())
    assert report["status"] == "COMPLETE"
    assert report["result"] == {"integrity_verified": True}
    assert report["platform_executed"] is False


def test_control_json_rejects_duplicates_and_nonfinite_values(tmp_path):
    for value in ('{"seed":42,"seed":43}', '{"value":NaN}'):
        path = tmp_path / "config.json"
        path.write_text(value)
        with pytest.raises(ValueError):
            verify._json(path)
