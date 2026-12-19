"""The container test modules only run in ``scripts/mssql_integration.sh`` (no Docker locally), so a name they take from
src that is later renamed or removed would fail only in CI (#258).

This test reads the four modules as source (an AST walk, no container needed) and resolves every name they take from a
module under ``src/`` against the imported module with ``hasattr``: each ``from module import name`` and each
``<alias>.<name>`` access, also inside function bodies, for an ``import x``, ``import a.b as c`` or
``from pkg import module`` binding. A removed name fails here, locally.
"""
from __future__ import annotations

import ast
import importlib
import re
import types
from pathlib import Path

import pytest

# the container modules import src modules that import pyodbc; like them, skip (not error) on a host without libodbc
pytest.importorskip("pyodbc", exc_type=ImportError)

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
TESTS = ROOT / "tests"

CONTAINER_MODULES = (
    "test_o3_writer_mssql.py",
    "test_aria_load_mssql.py",
    "test_migration_mssql.py",
    "test_integration.py",
)

# Names the coded-column work removed or moved to ``sql.o3_probes``; the container modules and the shell script must
# not mention them.
REMOVED_NAMES = ("CODED_FK_LOOKUP_TABLE", "_CODED_FK_SQL", "CODED_SCHEMA_REFUSAL", "check_coded_schema")


def _is_src_module(dotted: str) -> bool:
    """True when ``dotted`` is a module or package under ``src/`` (a file or directory exists for it)."""
    path = SRC.joinpath(*dotted.split("."))
    return path.with_suffix(".py").is_file() or (path / "__init__.py").is_file()


def unresolved_names(source: str, filename: str = "<source>") -> list[str]:
    """
    Names a module's source takes from src that the imported src module does not have.

    Parameters
    ----------
    source: str
        Python source text
    filename: str
        used in the messages

    Returns
    -------
    list[str]
        one sorted ``<filename>:<line>: <name>`` entry per unresolved name; empty when every name resolves
    """
    tree = ast.parse(source, filename)
    bindings: dict[str, types.ModuleType] = {}
    problems: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if not _is_src_module(alias.name):
                    continue
                module = importlib.import_module(alias.name)
                if alias.asname:
                    bindings[alias.asname] = module
                else:  # ``import a.b`` binds ``a``; importing ``a.b`` first makes ``a.b`` an attribute of it
                    top = alias.name.split(".")[0]
                    bindings[top] = importlib.import_module(top)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module and _is_src_module(node.module):
            module = importlib.import_module(node.module)
            for alias in node.names:
                if alias.name == "*":
                    problems.add(f"{filename}:{node.lineno}: star import from {node.module}")
                elif _is_src_module(f"{node.module}.{alias.name}"):
                    bindings[alias.asname or alias.name] = importlib.import_module(f"{node.module}.{alias.name}")
                elif not hasattr(module, alias.name):
                    problems.add(f"{filename}:{node.lineno}: {node.module} has no {alias.name}")

    for node in ast.walk(tree):
        if not isinstance(node, ast.Attribute):
            continue
        chain = [node.attr]
        base = node.value
        while isinstance(base, ast.Attribute):
            chain.append(base.attr)
            base = base.value
        if not isinstance(base, ast.Name) or base.id not in bindings:
            continue
        obj: object = bindings[base.id]
        walked = base.id
        for attr in reversed(chain):
            if not hasattr(obj, attr):
                problems.add(f"{filename}:{node.lineno}: {walked} has no {attr}")
                break
            obj = getattr(obj, attr)
            walked = f"{walked}.{attr}"
            if not isinstance(obj, types.ModuleType):  # past the last module, the rest is an object's own attributes
                break
    return sorted(problems)


class TestTheCheckerCatchesAMissingName:
    """The checker itself: a name that is not there is reported, one that is there is not."""

    def test_a_present_name_passes(self):
        source = "from sql import o3_probes\n\ndef f():\n    return o3_probes.MSG_NOT_VISIBLE\n"
        assert unresolved_names(source) == []

    def test_a_missing_attribute_inside_a_function_body_is_reported(self):
        source = "from sql import o3_probes\n\ndef f():\n    return o3_probes.CODED_FK_LOOKUP_TABLE\n"
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:4: o3_probes has no CODED_FK_LOOKUP_TABLE"]

    def test_a_missing_name_in_a_from_import_is_reported(self):
        source = "from dicom_ingest.cli import CODED_SCHEMA_REFUSAL\n"
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:1: dicom_ingest.cli has no CODED_SCHEMA_REFUSAL"]

    def test_a_missing_attribute_through_an_import_as_alias_is_reported(self):
        source = "import sql.o3_probes as probes\n\nx = probes.gone\n"
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: probes has no gone"]

    def test_a_missing_attribute_through_a_plain_dotted_import_is_reported(self):
        source = "import sql.o3_probes\n\nx = sql.o3_probes.gone\n"
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql.o3_probes has no gone"]

    def test_a_missing_attribute_of_a_writer_class_is_reported_only_as_far_as_the_module(self):
        """Past a class, attributes are not resolved (the check stops at the last module)."""
        source = "from dicom_ingest import o3_writer\n\nx = o3_writer.O3Writer.anything\n"
        assert unresolved_names(source) == []

    def test_names_outside_src_are_ignored(self):
        source = "import os\nimport pytest\nfrom tests.aria_load.sql_script import run_script\n\nos.nothing_here\n"
        assert unresolved_names(source) == []


@pytest.mark.parametrize("module", CONTAINER_MODULES)
def test_every_src_name_a_container_module_uses_resolves(module):
    path = TESTS / module
    assert path.is_file()
    assert unresolved_names(path.read_text(encoding="utf-8"), module) == []


def test_the_container_modules_use_src_names_at_all():
    """Guard against the walk silently finding nothing (a broken binding rule would pass every module above)."""
    for module in CONTAINER_MODULES:
        tree = ast.parse((TESTS / module).read_text(encoding="utf-8"))
        imported = [
            node.module
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module and _is_src_module(node.module)
        ]
        assert imported, module


@pytest.mark.parametrize("module", CONTAINER_MODULES)
def test_a_container_module_names_none_of_the_removed_constants(module):
    text = (TESTS / module).read_text(encoding="utf-8")
    assert [name for name in REMOVED_NAMES if re.search(rf"\b{re.escape(name)}\b", text)] == []


def test_the_integration_script_and_its_heredocs_name_none_of_the_removed_constants():
    """The script takes the coded FK count from the DDL file; it needs no coded-FK probe names (criterion 21)."""
    text = (ROOT / "scripts" / "mssql_integration.sh").read_text(encoding="utf-8")
    assert [name for name in REMOVED_NAMES if re.search(rf"\b{re.escape(name)}\b", text)] == []


def test_the_readme_and_agents_md_name_none_of_the_removed_constants():
    for name in ("README.md", "AGENTS.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert [removed for removed in REMOVED_NAMES if removed in text] == [], name


if __name__ == "__main__":
    pass
