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
CORE_FILES = sorted(CORE.rglob("*.py"))
ALLOWED_THIRD_PARTY = {"numpy", "pydicom"}
# Every py_o3 top-level module under src/ except the core (derived, so a new one cannot be missed), plus the
# third-party packages py_o3 uses that the core must not.
SRC_MODULES = sorted({p.stem if p.suffix == ".py" else p.name for p in SRC.iterdir()
                      if (p.suffix == ".py" and p.stem != "__init__") or (p / "__init__.py").is_file()}
                     - {"dvh_core"})
BANNED = SRC_MODULES + ["regex", "pyodbc", "dotenv"]
# Standard-library modules the core must not import: it never logs, touches the network or the file system
# beyond reading, imports dynamically, or emits Python warnings (warnings are returned values). Same list as
# rt_dvh's tests/test_isolation.py BANNED_STDLIB, plus importlib and warnings.
BANNED_STDLIB = {"logging", "socket", "urllib", "http", "requests", "shutil", "tempfile", "importlib", "warnings"}
PLANNED_API = {
    "MAX_DOSE_CGY", "ContourSet", "DVHResult", "DVHSkip", "DVHWarning", "DoseAccumulator", "DoseGrid",
    "DoseGridResult", "DosePolicy", "EclipseStructure", "ExportError", "Metric", "MetricParseError", "SkipReason",
    "WarningCode", "accumulator_from_curve", "compute_dvh", "evaluate_metrics", "parse_eclipse_export",
    "parse_metric", "read_contours", "read_dose_grid",
}


CORE_TEST_FILES = sorted((ROOT / "tests" / "dvh_core").rglob("*.py")) + [ROOT / "tests" / "dvh_core_fixtures.py"]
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


def _core_module(path: Path) -> str:
    """Dotted module name of a file under src/dvh_core (a package ``__init__`` names the package)."""
    parts = path.relative_to(SRC).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def test_core_module_names_cover_subpackages():
    assert _core_module(CORE / "__init__.py") == "dvh_core"
    assert _core_module(CORE / "compute.py") == "dvh_core.compute"
    assert _core_module(CORE / "sub" / "__init__.py") == "dvh_core.sub"
    assert _core_module(CORE / "sub" / "mod.py") == "dvh_core.sub.mod"


def test_banned_list_covers_every_py_o3_top_level_module():
    assert {"dicom_ingest", "api", "sql", "base", "helpers", "etl", "migrations", "cli"} <= set(BANNED)
    assert "dvh_core" not in BANNED


def test_core_files_exist():
    assert {p.name for p in CORE_FILES} >= {"__init__.py", "constants.py", "dose_grid.py", "contours.py",
                                            "compute.py", "accumulator.py", "metrics.py", "eclipse.py"}


def _id(path: Path) -> str:
    return path.relative_to(CORE).as_posix()


@pytest.mark.parametrize("path", CORE_FILES, ids=_id)
def test_imports_only_stdlib_numpy_pydicom_and_itself(path):
    allowed = set(sys.stdlib_module_names) | ALLOWED_THIRD_PARTY | {"dvh_core", "__future__"}
    bad = [n for n in _imports(path) if n not in allowed]
    assert not bad, f"{path.name} imports {bad}"


@pytest.mark.parametrize("path", CORE_FILES, ids=_id)
def test_never_imports_a_banned_stdlib_module(path):
    bad = [n for n in _imports(path) if n in BANNED_STDLIB]
    assert not bad, f"{path.name} imports {bad}"


def _forbidden_after_importing(modules: list[str]) -> list[str]:
    """Modules loaded in a fresh ``python -I`` after importing ``modules`` that the core must not load.

    Checked by name and by file: ``-I`` keeps site-packages on ``sys.path`` (an editable install of py_o3 could
    resolve a src/ module there), so any loaded module whose file lies under src/ outside dvh_core is flagged too.
    """
    code = (f"import sys, json, os; sys.path.insert(0, {str(SRC)!r}); "
            + "; ".join(f"import {m}" for m in modules)
            + f"; src = os.path.normcase({str(SRC)!r}); core = os.path.join(src, 'dvh_core'); "
            + "files = {n: os.path.normcase(os.path.abspath(getattr(m, '__file__', None) or '')) "
            + "for n, m in list(sys.modules.items())}; "
            + f"print(json.dumps(sorted(n for n, f in files.items() if n.split('.')[0] in {BANNED!r} "
            + "or (f.startswith(src + os.sep) and not f.startswith(core + os.sep)))))")
    out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def test_importing_the_core_loads_no_py_o3_or_db_module():
    assert _forbidden_after_importing(sorted({_core_module(p) for p in CORE_FILES})) == []


def test_the_import_check_flags_a_py_o3_module():
    assert "helpers.string_helpers" in _forbidden_after_importing(["dvh_core", "helpers.string_helpers"])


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
