# Copyright (c) 2026, Alibaba Cloud and its affiliates.
# SPDX-License-Identifier: Apache-2.0

"""Package generated resource copies from the authoritative Java schema and SQL files."""
import hashlib
import json
from pathlib import Path

from setuptools import find_namespace_packages, setup
from setuptools.command.build_py import build_py

ROOT = Path(__file__).parent.resolve()
WORKLOAD = ROOT / "workloads"
SCHEMA = ROOT / "generator/src/main/resources/ods"


def resource_files():
    topology = json.loads((WORKLOAD / "topo.json").read_text(encoding="utf-8"))
    names = ["queries/" + name + ".osql" for name in topology["nodes"]]
    actual = {str(path.relative_to(WORKLOAD)) for path in (WORKLOAD / "queries").iterdir()}
    if set(names) != actual or len(names) != 74:
        raise ValueError("Workload must contain precisely the 74 declared SQL nodes (72 views + 2 clock helpers)")
    registry = json.loads((SCHEMA / "schema.json").read_text(encoding="utf-8"))
    if registry["schema_version"] != "ods_v2.0":
        raise ValueError("Build requires the ODS-only generator schema v2.0")
    return ["topo.json", *sorted(names)]


class CheckedBuild(build_py):
    def run(self):
        sources = resource_files()
        super().run()
        base = ROOT / "src/ivmark" if self.editable_mode else Path(self.build_lib) / "ivmark"
        for source, folder, names in ((WORKLOAD, "_workloads", sources),
                                      (SCHEMA, "_schema", ["schema.json"])):
            for name in names:
                content = (source / name).read_bytes()
                installed = base / folder / name
                installed.parent.mkdir(parents=True, exist_ok=True)
                installed.write_bytes(content)
                if hashlib.sha256(installed.read_bytes()).digest() != hashlib.sha256(content).digest():
                    raise ValueError("Packaged resource differs: " + name)
        source_package = ROOT / "src/ivmark"
        expected_python = {path.relative_to(source_package) for path in source_package.rglob("*.py")
                           if "__pycache__" not in path.parts}
        allowed_roots = {"__init__.py", "__main__.py", "cli.py", "errors.py", "metrics.py", "verify.py"}
        if any((len(path.parts) == 1 and path.name not in allowed_roots)
               or (len(path.parts) > 1 and path.parts[0] not in {"data", "workload"})
               for path in expected_python):
            raise ValueError("Core distribution contains retired platform or framework modules")
        built_python = {path.relative_to(base) for path in base.rglob("*.py")
                        if "__pycache__" not in path.parts}
        if built_python != expected_python:
            raise ValueError("Build contains stale or missing Python modules; use a fresh build tree")
        for folder, names in (("_workloads", sources), ("_schema", ["schema.json"])):
            built_resources = {str(path.relative_to(base / folder)) for path in (base / folder).rglob("*")
                               if path.is_file()}
            if built_resources != set(names):
                raise ValueError("Build contains stale or missing resources: " + folder)


setup(
    packages=find_namespace_packages("src", include=["ivmark*"],
        exclude=["*.__pycache__*", "ivmark._schema*", "ivmark._workloads*"]),
    package_dir={"": "src"},
    cmdclass={"build_py": CheckedBuild},
)
