"""The container test modules only run in ``scripts/mssql_integration.sh`` (no Docker locally), so a name they take from
src (or from a ``tests.*`` helper) that is later renamed or removed would fail only in CI (#258).

This test reads the four modules as source (an AST walk, no container needed) and resolves, against the imported
module with ``hasattr``:

- each ``from module import name`` and each ``<alias>.<name>`` access of a module under ``src/``, also inside function
  bodies, for an ``import x``, ``import a.b as c`` or ``from pkg import module`` binding;
- each patch target that names a src module: ``mock.patch("pkg.mod.NAME")`` and
  ``monkeypatch.setattr("pkg.mod.NAME", ...)`` with a src top-level first segment (a target that goes through a class,
  ``pkg.mod.Class.attr``, is resolved as far as ``Class``; a target that is itself a src module, such as
  ``mock.patch("pkg.mod")``, resolves without being imported; module names are compared case-sensitively, and a
  target with an empty segment, ``pkg..mod``, is reported), and ``mock.patch.object(alias, "NAME")`` and
  ``monkeypatch.setattr(alias, "NAME", ...)`` with a module alias (or a dotted module reference) and a literal name;
- each ``from tests.x import name`` of a ``tests.*`` helper module (a missing helper module is reported too).

Limits that remain (a name the walk cannot see is not checked, it is not reported):

- attributes reached through a class or an instance: ``monkeypatch.setattr(SomeClass, "name", ...)``,
  ``mock.patch.object(instance, "name")`` and ``module.Class.attr`` (the check stops at the last module);
- attribute chains through a ``tests.*`` alias (``import tests.x as t`` then ``t.name``): only from-imports of
  ``tests.*`` names are resolved;
- an alias rebound locally: bindings are collected once for the whole file, so a name rebound or shadowed inside a
  function is read as the module it was first bound to;
- a patch target or attribute name that is not a literal string, ``mock.patch.multiple``, ``mock.patch.dict`` and a
  ``target=`` keyword.
"""
from __future__ import annotations

import ast
import functools
import importlib
import os
import re
import sys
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


@functools.cache
def _names_in(directory: Path) -> frozenset[str]:
    """The entry names of ``directory`` as stored (empty when it is not a directory)."""
    return frozenset(os.listdir(directory)) if directory.is_dir() else frozenset()


def _is_module_under(base: Path, dotted: str) -> bool:
    """True when ``dotted`` is a module or package under ``base`` (a file or directory exists for it).

    Every segment must be an identifier, so an empty segment (``sql..x``, ``sql.``) is not a module, and every name is
    compared with the directory listing by exact name: the file system is case-insensitive on Windows, imports are not
    (#268).
    """
    parts = dotted.split(".")
    if not all(part.isidentifier() for part in parts):
        return False
    directory = base
    for part in parts[:-1]:
        if part not in _names_in(directory):
            return False
        directory = directory / part
    last = parts[-1]
    names = _names_in(directory)
    return (f"{last}.py" in names and (directory / f"{last}.py").is_file()) or (
        last in names and "__init__.py" in _names_in(directory / last))


def _is_src_module(dotted: str) -> bool:
    """True when ``dotted`` is a module or package under ``src/`` (a file or directory exists for it)."""
    return _is_module_under(SRC, dotted)


def _is_tests_module(dotted: str) -> bool:
    """True when ``dotted`` (``tests`` or ``tests.x``) is a module or package of the ``tests`` package."""
    return _is_module_under(ROOT, dotted)


def _module_of(node: ast.expr, bindings: dict[str, types.ModuleType]) -> types.ModuleType | None:
    """The src module an expression names (a module alias, or a dotted reference to a submodule), else None."""
    if isinstance(node, ast.Name):
        return bindings.get(node.id)
    if isinstance(node, ast.Attribute):
        base = _module_of(node.value, bindings)
        member = getattr(base, node.attr, None) if base is not None else None
        return member if isinstance(member, types.ModuleType) else None
    return None


def _literal(node: ast.expr | None) -> str | None:
    """The value of a string literal node, else None."""
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _patch_kind(call: ast.Call) -> str | None:
    """``target`` for ``patch(...)`` / ``monkeypatch.setattr(...)`` calls whose first argument may be a dotted string,
    ``object`` for ``patch.object(...)``, ``setattr`` for ``<x>.setattr(...)``; None for any other call."""
    func = call.func
    if isinstance(func, ast.Name) and func.id == "patch":
        return "target"
    if isinstance(func, ast.Attribute):
        if func.attr == "patch":
            return "target"
        if func.attr == "object" and (
            (isinstance(func.value, ast.Name) and func.value.id == "patch")
            or (isinstance(func.value, ast.Attribute) and func.value.attr == "patch")
        ):
            return "object"
        if func.attr == "setattr":
            return "setattr"
    return None


def _patch_problems(call: ast.Call, bindings: dict[str, types.ModuleType], filename: str) -> list[str]:
    """Unresolved names of one patch call (see the module docstring for the forms that are read)."""
    kind = _patch_kind(call)
    if kind is None or not call.args:
        return []
    first = call.args[0]
    where = f"{filename}:{call.lineno}"
    target = _literal(first)
    if kind in ("target", "setattr") and target is not None:
        if _is_src_module(target):  # the whole target is a module: nothing to resolve, and nothing to import
            return []
        parts = target.split(".")
        if len(parts) < 2 or not _is_src_module(parts[0]):
            return []
        if not all(parts):
            return [f"{where}: {target} has an empty segment"]
        depth = max(i for i in range(1, len(parts)) if _is_src_module(".".join(parts[:i])))
        module = importlib.import_module(".".join(parts[:depth]))
        if not hasattr(module, parts[depth]):  # a class is checked, its own attributes are not
            return [f"{where}: {'.'.join(parts[:depth])} has no {parts[depth]}"]
        return []
    if kind in ("object", "setattr") and len(call.args) >= 2:
        name = _literal(call.args[1])
        module = _module_of(first, bindings)
        if module is not None and name is not None and not hasattr(module, name):
            return [f"{where}: {module.__name__} has no {name}"]
    return []


def _tests_import_problems(node: ast.ImportFrom, filename: str) -> list[str]:
    """Unresolved names of one ``from tests.x import ...`` (a missing helper module, a star, a missing name)."""
    where = f"{filename}:{node.lineno}"
    if not node.module or not _is_tests_module(node.module):
        return [f"{where}: {node.module} is not a module of the tests package"]
    module = importlib.import_module(node.module)
    problems = []
    for alias in node.names:
        if alias.name == "*":
            problems.append(f"{where}: star import from {node.module}")
        elif not hasattr(module, alias.name) and not _is_tests_module(f"{node.module}.{alias.name}"):
            problems.append(f"{where}: {node.module} has no {alias.name}")
    return problems


def unresolved_names(source: str, filename: str = "<source>") -> list[str]:
    """
    Names a module's source takes from src (and from ``tests.*`` helpers) that the imported module does not have.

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
        elif (
            isinstance(node, ast.ImportFrom)
            and node.level == 0
            and (node.module == "tests" or (node.module or "").startswith("tests."))
        ):
            problems.update(_tests_import_problems(node, filename))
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
        if isinstance(node, ast.Call):
            problems.update(_patch_problems(node, bindings, filename))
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


class TestPatchTargets:
    """The string and alias forms of ``mock.patch`` and ``monkeypatch.setattr`` name a src attribute too (D6)."""

    def test_a_present_string_target_passes(self):
        source = 'from unittest import mock\n\nmock.patch("sql.o3_probes.MSG_CODED_FK")\n'
        assert unresolved_names(source) == []

    def test_a_missing_string_target_is_reported(self):
        source = 'from unittest import mock\n\nmock.patch("sql.o3_probes.CODED_FK_LOOKUP_TABLE")\n'
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql.o3_probes has no CODED_FK_LOOKUP_TABLE"]

    def test_a_missing_string_target_in_a_decorator_is_reported(self):
        source = 'from unittest.mock import patch\n\n@patch("sql.o3_probes.gone")\ndef test_x(m):\n    pass\n'
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql.o3_probes has no gone"]

    def test_a_monkeypatch_string_target_is_checked(self):
        present = 'def test_x(monkeypatch):\n    monkeypatch.setattr("sql.o3_probes.MSG_CODED_FK", "x")\n'
        missing = 'def test_x(monkeypatch):\n    monkeypatch.setattr("sql.o3_probes.gone", "x")\n'
        assert unresolved_names(present) == []
        assert unresolved_names(missing, "synthetic.py") == ["synthetic.py:2: sql.o3_probes has no gone"]

    def test_a_string_target_through_a_class_is_checked_as_far_as_the_class(self):
        present = 'from unittest import mock\n\nmock.patch("dicom_ingest.o3_writer.O3Writer.anything")\n'
        missing = 'from unittest import mock\n\nmock.patch("dicom_ingest.o3_writer.GoneWriter.anything")\n'
        assert unresolved_names(present) == []
        assert unresolved_names(missing, "synthetic.py") == ["synthetic.py:3: dicom_ingest.o3_writer has no GoneWriter"]

    def test_a_module_only_string_target_resolves_without_importing_it(self, monkeypatch):
        """``mock.patch("sql.o3_probes")`` names a module, not an attribute: nothing to resolve, nothing to import."""
        import sql

        monkeypatch.delitem(sys.modules, "sql.o3_probes", raising=False)
        monkeypatch.delattr(sql, "o3_probes", raising=False)
        assert unresolved_names('from unittest import mock\nmock.patch("sql.o3_probes")\n') == []
        assert "sql.o3_probes" not in sys.modules

    def test_a_missing_name_under_a_module_target_is_still_reported(self):
        source = 'from unittest import mock\n\nmock.patch("sql.o3_probes.GONE")\n'
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql.o3_probes has no GONE"]

    def test_a_missing_module_under_a_src_package_is_still_reported(self):
        source = 'from unittest import mock\n\nmock.patch("sql.no_such_module")\n'
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql has no no_such_module"]

    def test_a_module_target_in_the_wrong_case_is_reported_on_every_platform(self):
        """A file-system check is case-insensitive on Windows; the module names are compared case-sensitively (#268)."""
        source = 'from unittest import mock\n\nmock.patch("sql.O3_probes")\n'
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:3: sql has no O3_probes"]

    @pytest.mark.parametrize("target", ["sql..o3_probes", "sql.o3_probes.", "sql.o3_probes..MSG_CODED_FK"])
    def test_a_target_with_an_empty_segment_is_reported(self, target):
        source = f'from unittest import mock\n\nmock.patch("{target}")\n'
        assert unresolved_names(source, "synthetic.py") == [f"synthetic.py:3: {target} has an empty segment"]

    def test_a_package_in_the_wrong_case_is_not_a_src_module(self):
        assert _is_src_module("sql.o3_probes") and _is_src_module("sql")
        assert not _is_src_module("SQL.o3_probes") and not _is_src_module("sql.O3_probes") and not _is_src_module("SQL")
        assert not _is_src_module("sql..o3_probes") and not _is_src_module("sql.") and not _is_src_module("")

    def test_a_string_target_outside_src_is_ignored(self):
        source = 'from unittest import mock\n\nmock.patch("os.path.gone")\nmock.patch("builtins.open")\n'
        assert unresolved_names(source) == []

    def test_patch_object_on_a_module_alias(self):
        present = "from unittest import mock\nfrom sql import o3_probes\n\nmock.patch.object(o3_probes, 'MSG_CODED_FK')\n"
        missing = "from unittest import mock\nfrom sql import o3_probes\n\nmock.patch.object(o3_probes, 'gone')\n"
        assert unresolved_names(present) == []
        assert unresolved_names(missing, "synthetic.py") == ["synthetic.py:4: sql.o3_probes has no gone"]

    def test_monkeypatch_setattr_on_a_module_alias(self):
        header = "from dicom_ingest import coded_values\n\ndef test_x(monkeypatch):\n"
        present = header + "    monkeypatch.setattr(coded_values, 'DELIVERY_DEVICE_MAP_PATH', 1)\n"
        missing = header + "    monkeypatch.setattr(coded_values, 'GONE_PATH', 1)\n"
        assert unresolved_names(present) == []
        assert unresolved_names(missing, "synthetic.py") == ["synthetic.py:4: dicom_ingest.coded_values has no GONE_PATH"]

    def test_monkeypatch_setattr_on_a_dotted_module_reference(self):
        source = "import sql.o3_probes\n\ndef test_x(monkeypatch):\n    monkeypatch.setattr(sql.o3_probes, 'gone', 1)\n"
        assert unresolved_names(source, "synthetic.py") == ["synthetic.py:4: sql.o3_probes has no gone"]

    def test_a_class_or_a_non_literal_name_is_not_resolved(self):
        source = (
            "from unittest import mock\nfrom dicom_ingest.o3_writer import O3Writer\nfrom sql import o3_probes\n\n"
            "def test_x(monkeypatch, name):\n    monkeypatch.setattr(O3Writer, 'gone', 1)\n"
            "    mock.patch.object(o3_probes, name)\n"
        )
        assert unresolved_names(source) == []


class TestTestsHelperImports:
    """``from tests.x import name`` must resolve against the helper module (D6)."""

    def test_a_present_helper_name_passes(self):
        assert unresolved_names("from tests.mssql_logins import _drop_login\n") == []

    def test_a_missing_helper_name_is_reported(self):
        assert unresolved_names("from tests.mssql_logins import gone\n", "synthetic.py") == [
            "synthetic.py:1: tests.mssql_logins has no gone"]

    def test_a_nested_helper_module_is_resolved(self):
        assert unresolved_names("from tests.aria_load.sql_script import run_script\n") == []
        assert unresolved_names("from tests.aria_load.sql_script import gone\n", "synthetic.py") == [
            "synthetic.py:1: tests.aria_load.sql_script has no gone"]

    def test_a_helper_submodule_import_passes(self):
        assert unresolved_names("from tests.aria_load import sql_script\n") == []

    def test_a_missing_helper_module_is_reported(self):
        assert unresolved_names("from tests.no_such_helper import x\n", "synthetic.py") == [
            "synthetic.py:1: tests.no_such_helper is not a module of the tests package"]

    def test_a_star_import_of_a_helper_is_reported(self):
        assert unresolved_names("from tests.mssql_logins import *\n", "synthetic.py") == [
            "synthetic.py:1: star import from tests.mssql_logins"]

    def test_attribute_chains_through_a_helper_alias_are_a_known_limit(self):
        assert unresolved_names("import tests.mssql_logins as logins\n\nlogins.gone\n") == []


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


def test_drop_login_is_defined_once_in_the_shared_helper_and_imported_by_both_writer_modules():
    defining = [path.relative_to(TESTS).as_posix() for path in sorted(TESTS.rglob("*.py"))
                if re.search(r"^def _drop_login\(", path.read_text(encoding="utf-8"), re.M)]
    assert defining == ["mssql_logins.py"]
    for module in ("test_o3_writer_mssql.py", "test_aria_load_mssql.py"):
        text = (TESTS / module).read_text(encoding="utf-8")
        assert "from tests.mssql_logins import _drop_login" in text, module


def test_the_aria_container_module_reads_the_public_row_schema_accessor():
    """``RowSchema.attribute_of`` is the public accessor; the private ``_attribute_of`` dict is not read."""
    text = (TESTS / "test_aria_load_mssql.py").read_text(encoding="utf-8")
    assert re.search(r"\._attribute_of\b", text) is None
    assert ".attribute_of(" in text


def test_the_integration_script_holds_no_hard_coded_sexatbirth_foreign_key_name():
    """The FK name comes from ``coded_foreign_key_name`` (through Python, with the branch's server type), so a rename of
    the constraint cannot leave the script matching a stale string, in code or in a comment."""
    text = (ROOT / "scripts" / "mssql_integration.sh").read_text(encoding="utf-8")
    assert re.search("fk_patient_sexatbirthid", text, re.I) is None
    assert "coded_foreign_key_name" in text


def test_the_readme_and_agents_md_name_none_of_the_removed_constants():
    for name in ("README.md", "AGENTS.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert [removed for removed in REMOVED_NAMES if removed in text] == [], name


if __name__ == "__main__":
    pass
