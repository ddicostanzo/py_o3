"""py_o3 uses rt_dvh only through its public API.

Every import of rt_dvh under src/, scripts/ and tests/ must be one of:

- ``import rt_dvh`` (optionally ``as x``);
- ``from rt_dvh import X`` where X is in ``rt_dvh.__all__`` (no star imports);
- ``import rt_dvh.testing.phantoms`` or ``from rt_dvh.testing.phantoms import ...`` (the phantoms are test support;
  tests/dicom_ingest_fixtures.py uses only their public names, ``new_dataset`` and ``save_dataset`` among them).

Any other ``rt_dvh.<submodule>`` import is rejected, as is a name outside ``__all__`` (including private names).
Imports inside functions count. Attribute access such as ``rt_dvh.compute.x`` is out of the AST scan's reach.
src/rt_dvh must not exist, so a ``sys.path`` insert of src/ can never shadow the installed package.
"""
import ast
from pathlib import Path

import pytest
import rt_dvh

ROOT = Path(__file__).resolve().parents[1]
SCAN_DIRS = ("src", "scripts", "tests")
PACKAGE = "rt_dvh"
PHANTOMS = "rt_dvh.testing.phantoms"


def _is_rt_dvh(module: str | None) -> bool:
    return module == PACKAGE or (module or "").startswith(PACKAGE + ".")


def boundary_violations(source: str, public: frozenset[str] | None = None) -> list[str]:
    """Violations of the rt_dvh public-API boundary in ``source``, as ``line N: <statement summary>`` strings."""
    allowed = frozenset(rt_dvh.__all__) if public is None else public
    found = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_rt_dvh(alias.name) and alias.name not in (PACKAGE, PHANTOMS):
                    found.append(f"line {node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            module = node.module
            if node.level:
                # `from .rt_dvh.x import y` or `from . import rt_dvh`: relative forms of an rt_dvh import
                if _is_rt_dvh(module) or (module is None and any(a.name == PACKAGE for a in node.names)):
                    found.append(f"line {node.lineno}: relative import of {PACKAGE}")
            elif module == PHANTOMS:
                continue
            elif module == PACKAGE:
                found += [f"line {node.lineno}: from {PACKAGE} import {a.name}"
                          for a in node.names if a.name not in allowed]
            elif _is_rt_dvh(module):
                found.append(f"line {node.lineno}: from {module} import ...")
    return found


# --- The check goes red on forbidden imports (synthetic snippets) -------------------------------------------------


@pytest.mark.parametrize("snippet", [
    "from rt_dvh.constants import DEFAULT_SAMPLE_MM",
    "from rt_dvh import _private",
    "from rt_dvh import not_in_all",
    "from rt_dvh import *",
    "import rt_dvh.compute",
    "import rt_dvh.compute as c",
    "import rt_dvh.testing",
    "from rt_dvh.testing import phantoms",
    "from rt_dvh.compute import compute_dvh",
    "from .rt_dvh.compute import compute_dvh",
    "from . import rt_dvh",
    "def f():\n    from rt_dvh.constants import DEFAULT_SAMPLE_MM",
    "from rt_dvh import compute_dvh, _private",
])
def test_boundary_check_rejects(snippet):
    assert boundary_violations(snippet), snippet


@pytest.mark.parametrize("snippet", [
    "import rt_dvh",
    "import rt_dvh as dvh",
    "from rt_dvh import compute_dvh",
    "from rt_dvh import compute_dvh as c, DoseGrid",
    "import rt_dvh.testing.phantoms",
    "from rt_dvh.testing.phantoms import _new_dataset, _save",
    "def f():\n    from rt_dvh import parse_metric",
    "import rt_dvh_other",
    "import os\nfrom pathlib import Path",
])
def test_boundary_check_accepts(snippet):
    assert boundary_violations(snippet) == [], snippet


def test_boundary_check_names_the_offending_line():
    assert boundary_violations("import os\n\nfrom rt_dvh import _private") == ["line 3: from rt_dvh import _private"]


def test_boundary_check_uses_the_real_all_by_default():
    assert boundary_violations(f"from rt_dvh import {rt_dvh.__all__[0]}") == []
    assert boundary_violations("from rt_dvh import definitely_not_exported")


def test_boundary_check_accepts_exactly_the_given_public_names():
    assert boundary_violations("from rt_dvh import only_this", frozenset({"only_this"})) == []
    assert boundary_violations("from rt_dvh import compute_dvh", frozenset({"only_this"}))


# --- The repo satisfies it ----------------------------------------------------------------------------------------

SCANNED = sorted(p for d in SCAN_DIRS for p in (ROOT / d).rglob("*.py") if "__pycache__" not in p.parts)


def _rel(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def _imports_rt_dvh(path: Path) -> bool:
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import) and any(_is_rt_dvh(a.name) for a in node.names):
            return True
        if isinstance(node, ast.ImportFrom) and _is_rt_dvh(node.module):
            return True
    return False


@pytest.mark.parametrize("path", SCANNED, ids=_rel)
def test_file_imports_rt_dvh_only_through_its_public_api(path):
    assert boundary_violations(path.read_text(encoding="utf-8")) == [], _rel(path)


def test_the_scan_is_not_vacuous():
    users = {_rel(p) for p in SCANNED if _imports_rt_dvh(p)}
    assert "src/dicom_ingest/dvh.py" in users
    assert "tests/dicom_ingest_fixtures.py" in users
    assert "scripts/compare_eclipse_dvh.py" in users
    assert len(users) >= 8
    assert {d for d in SCAN_DIRS} == {p.relative_to(ROOT).parts[0] for p in SCANNED}


def test_fixtures_import_no_private_phantom_names():
    """tests/dicom_ingest_fixtures.py imports only public names from the phantoms; private names stay rejected from rt_dvh."""
    fixtures = (ROOT / "tests" / "dicom_ingest_fixtures.py").read_text(encoding="utf-8")
    from_phantoms = [a.name for n in ast.walk(ast.parse(fixtures))
                     if isinstance(n, ast.ImportFrom) and n.module == PHANTOMS for a in n.names]
    assert {"new_dataset", "save_dataset"} <= set(from_phantoms)
    assert [name for name in from_phantoms if name.startswith("_")] == []
    assert boundary_violations(fixtures) == []
    assert boundary_violations("from rt_dvh import _new_dataset, _save") != []


def test_src_rt_dvh_does_not_exist():
    assert not (ROOT / "src" / "rt_dvh").exists()
