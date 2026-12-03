"""#55 task-06/07: src/dvh_core depends only on the standard library, numpy, pydicom and itself, and never logs.

This is the boundary of the planned standalone ``rtdvh`` library: anything else imported here would have to be
shipped with it. Its tests (tests/dvh_core/ and tests/dvh_core_fixtures.py) move with it, so they may add only
pytest and the core test modules.
"""
import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest

import dvh_core

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
CORE = SRC / "dvh_core"
CORE_FILES = sorted(CORE.glob("*.py"))
ALLOWED_THIRD_PARTY = {"numpy", "pydicom"}
BANNED = ["dicom_ingest", "api", "sql", "base", "helpers", "regex", "pyodbc", "dotenv"]
PLANNED_API = {
    "MAX_DOSE_CGY", "ContourSet", "DVHResult", "DVHSkip", "DVHWarning", "DoseAccumulator", "DoseGrid",
    "DoseGridResult", "DosePolicy", "EclipseStructure", "ExportError", "Metric", "MetricParseError", "SkipReason",
    "WarningCode", "accumulator_from_curve", "compute_dvh", "evaluate_metrics", "parse_eclipse_export",
    "parse_metric", "read_contours", "read_dose_grid",
}


CORE_TEST_FILES = sorted((ROOT / "tests" / "dvh_core").glob("*.py")) + [ROOT / "tests" / "dvh_core_fixtures.py"]
CORE_TEST_MODULES = {"tests.dvh_core_fixtures", "tests.dvh_core"}


def _modules(path: Path) -> list[str]:
    """Full module names of every absolute import statement in ``path``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            names.append("." if node.level else node.module)
    return names


def _imports(path: Path) -> list[str]:
    """Top-level package names of every import statement in ``path`` (relative imports as '.')."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [a.name.split(".")[0] for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            names.append("." if node.level else node.module.split(".")[0])
    return names


def test_core_files_exist():
    assert {p.name for p in CORE_FILES} >= {"__init__.py", "constants.py", "dose_grid.py", "contours.py",
                                            "compute.py", "accumulator.py", "metrics.py", "eclipse.py"}


@pytest.mark.parametrize("path", CORE_FILES, ids=lambda p: p.name)
def test_imports_only_stdlib_numpy_pydicom_and_itself(path):
    allowed = set(sys.stdlib_module_names) | ALLOWED_THIRD_PARTY | {"dvh_core", "__future__"}
    bad = [n for n in _imports(path) if n not in allowed]
    assert not bad, f"{path.name} imports {bad}"


@pytest.mark.parametrize("path", CORE_FILES, ids=lambda p: p.name)
def test_never_imports_logging(path):
    assert "logging" not in _imports(path)


def test_importing_the_core_loads_no_py_o3_or_db_module():
    modules = sorted(f"dvh_core.{p.stem}" for p in CORE_FILES if p.stem != "__init__")
    code = (f"import sys; sys.path.insert(0, {str(SRC)!r}); import dvh_core; "
            + "; ".join(f"import {m}" for m in modules)
            + f"; print(__import__('json').dumps(sorted(m for m in sys.modules if m.split('.')[0] in {BANNED!r})))")
    out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)
    assert json.loads(out.stdout) == []


def test_public_api_is_exactly_the_planned_rtdvh_api():
    assert set(dvh_core.__all__) == PLANNED_API
    assert len(dvh_core.__all__) == len(PLANNED_API)
    for name in dvh_core.__all__:
        assert getattr(dvh_core, name) is not None


def test_no_compatibility_shims_left_in_dicom_ingest():
    for stem in ("dose_grid", "metrics", "dvh_compute", "dvh_constants"):
        assert not (SRC / "dicom_ingest" / f"{stem}.py").exists(), stem


def test_core_test_files_exist():
    assert {p.name for p in CORE_TEST_FILES} >= {
        "__init__.py", "dvh_core_fixtures.py", "golden_core.py", "test_dose_grid.py", "test_contours.py",
        "test_compute.py", "test_accumulator.py", "test_metrics.py", "test_eclipse_parser.py", "test_golden_core.py"}


@pytest.mark.parametrize("path", CORE_TEST_FILES, ids=lambda p: p.relative_to(ROOT / "tests").as_posix())
def test_core_tests_import_only_the_core_and_its_fixtures(path):
    allowed = set(sys.stdlib_module_names) | ALLOWED_THIRD_PARTY | {"dvh_core", "__future__", "pytest"}
    bad = []
    for name in _modules(path):
        top = name.split(".")[0]
        if top == "tests":
            if not any(name == m or name.startswith(m + ".") for m in CORE_TEST_MODULES):
                bad.append(name)
        elif name == "." or top not in allowed:
            bad.append(name)
    assert not bad, f"{path.name} imports {bad}"
