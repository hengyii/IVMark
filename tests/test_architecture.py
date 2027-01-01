# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Core boundaries, local commands and installed-resource contracts."""
from __future__ import annotations

import ast
import importlib
from importlib.resources import files
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "src/ivmark"
FORBIDDEN = {"scripts", "paper", "web", "service", "flask", "fastapi", "django", "starlette", "uvicorn",
             "tornado", "odps", "systemy", "systemx", "pyflink", "requests", "httpx"}
RETIRED = {"ivmark.engines", "ivmark.execution", "ivmark.metrics", "ivmark.datagen", "ivmark.config"}


def code_files():
    return sorted(path for path in PACKAGE.rglob("*.py") if "__pycache__" not in path.parts)


def imports(path):
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield alias.name, node.lineno
        elif isinstance(node, ast.ImportFrom) and node.module:
            yield node.module, node.lineno


def test_src_scan_is_not_vacuous():
    scanned = {str(path.relative_to(PACKAGE)) for path in code_files()}
    assert {"cli.py", "verify.py", "data/config.py", "data/schema.py", "data/files.py", "data/java.py",
            "data/codec.py", "workload/definition.py", "workload/validation.py"} <= scanned
    assert all(path.split("/")[0] in {"data", "workload", "__init__.py", "__main__.py", "cli.py", "errors.py", "metrics.py", "verify.py"}
               for path in scanned)


def test_core_does_not_import_cli_paper_or_removed_packages():
    violations = []
    for path in code_files():
        for name, line in imports(path):
            if name.split(".")[0] in FORBIDDEN or any(name == prefix or name.startswith(prefix + ".") for prefix in RETIRED):
                violations.append(f"{path}:{line}: {name}")
            if path.name not in {"cli.py", "__main__.py"} and name == "ivmark.cli":
                violations.append(f"{path}:{line}: reverse CLI import")
    assert not violations, "\n".join(violations)


def test_argparse_is_confined_to_entry_layer():
    offenders = [f"{path}:{line}" for path in code_files() for name, line in imports(path)
                 if name == "argparse" and path != PACKAGE / "cli.py"]
    assert not offenders, "\n".join(offenders)


def test_core_has_no_platform_or_framework_directories():
    for name in ("engines", "execution", "metrics", "datagen", "config", "runner", "session"):
        assert not (PACKAGE / name).exists(), name
    assert not (PACKAGE / "refresh_mode.py").exists()


@pytest.mark.parametrize("command", [None, "data", "workload", "verify"])
def test_cli_help_has_no_external_side_effects(monkeypatch, capsys, command):
    import builtins
    cli = importlib.import_module("ivmark.cli")
    original_import = builtins.__import__

    def reject(*args, **kwargs):
        pytest.fail("--help must not import resources, start processes or connect")

    def guarded(name, *args, **kwargs):
        if name.startswith("ivmark"):
            reject()
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(socket.socket, "connect", reject)
    monkeypatch.setattr(subprocess, "Popen", reject)
    monkeypatch.setattr(cli.importlib, "import_module", reject)
    monkeypatch.setattr(builtins, "__import__", guarded)
    if command:
        with pytest.raises(SystemExit) as error:
            cli.main([command, "--help"])
        assert error.value.code == 0
    else:
        assert cli.main(["--help"]) == 0
    assert "--help" in capsys.readouterr().out


@pytest.mark.parametrize("command, options", [
    ("data", ["--jar", "generator.jar", "--scale", "1", "--batches", "0", "--output", "new"]),
    ("verify", ["--input", "data"]),
])
def test_cli_dispatches_parsed_options_and_reports_value_errors(monkeypatch, capsys, command, options):
    cli = importlib.import_module("ivmark.cli")
    seen = []

    def run(args):
        assert not isinstance(args, (list, tuple))
        seen.append(args)
        return 7

    def load(name):
        assert name == cli.COMMANDS[command]
        return SimpleNamespace(run=run)

    monkeypatch.setattr(cli.importlib, "import_module", load)
    assert cli.main([command, *options]) == 7
    assert len(seen) == 1

    def invalid(args):
        raise ValueError("Invalid frozen input")

    monkeypatch.setattr(cli.importlib, "import_module", lambda _: SimpleNamespace(run=invalid))
    with pytest.raises(SystemExit) as error:
        cli.main([command, *options])
    assert error.value.code == 2
    assert "Invalid frozen input" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["generate-files", "workload-plan", "generate-direct", "generate-pool", "plan-odps",
                                      "run-odps", "run-systemy", "validate-local", "validate-batches", "run-odps-cdc",
                                      "dag", "check", "plan", "run", "generate-local", "generate-native"])
def test_retired_cli_names_are_rejected_before_import(monkeypatch, command):
    cli = importlib.import_module("ivmark.cli")
    monkeypatch.setattr(cli.importlib, "import_module", lambda _: pytest.fail("Retired executor imported"))
    with pytest.raises(SystemExit) as error:
        cli.main([command])
    assert error.value.code == 2


def test_workload_inspection_does_not_run_java(monkeypatch, capsys):
    from ivmark.cli import main
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **k: pytest.fail("Workload started Java"))
    assert main(["workload"]) == 0
    description = json.loads(capsys.readouterr().out)
    assert description["query_count"] == 74
    assert len(description["nodes"]) == 74
    assert "required_hints" not in description


def test_readme_documents_current_commands_and_existing_roots():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert re.search(r"python(?:3(?:\.10)?)? -m pytest", readme)
    assert re.search(r"mvn[^\n]*generator", readme)
    for command in ("data", "workload", "verify"):
        assert "-m ivmark " + command in readme
    assert not re.search(r"python[\d.]* -m (?:scripts\.|web\b|cli\b)", readme)
    for directory in ("src/ivmark", "generator", "workloads", "examples", "tests", "paper"):
        assert (ROOT / directory).is_dir(), directory


def test_installed_generation_resources_match_authoritative_source():
    from ivmark.data import java, schema
    source = ROOT / "generator/src/main/resources/ods/schema.json"
    assert schema._SCHEMA_PATH.read_bytes() == source.read_bytes()
    assert not (files("ivmark") / "_schema/lineage.json").is_file()
    assert java.JAVA_PREFIX == "com/aliyun/odps/ivmark/"


def test_installed_workload_is_74_runtime_nodes():
    root = files("ivmark") / "_workloads"
    definition = json.loads((root / "topo.json").read_text())
    assert set(definition) == {"nodes"}
    assert len(definition["nodes"]) == 74
    assert {path.name for path in (root / "queries").iterdir()} == {name + ".osql" for name in definition["nodes"]}
    assert not any((root / name).is_file() for name in ("contract.json", "manifest.json", "mapping.json"))
    assert (root / "topo.json").read_bytes() == (ROOT / "workloads/topo.json").read_bytes()


def test_distribution_dependencies_are_local_only():
    text = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert re.search(r'^ivmark\s*=\s*"ivmark.cli:main"', text, re.M)
    assert 'requires-python = ">=3.10"' in text
    assert sys.version_info[:2] >= (3, 10)
    assert not any(word in text.lower() for word in ("pyodps", "systemy-sql", "systemx-connector", "pyflink"))
