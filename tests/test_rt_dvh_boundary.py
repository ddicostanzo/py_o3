"""py_o3 uses rt_dvh only through its public API.

The check parses every file under src/, scripts/ and tests/ (``ast``) and enforces these rules.

Imports (also inside functions):

- ``import rt_dvh`` and ``import rt_dvh.testing.phantoms``, each optionally ``as x``, are allowed. Any other
  ``rt_dvh.<submodule>`` import is rejected, as is a relative import of rt_dvh.
- ``from rt_dvh import X`` needs X in ``rt_dvh.__all__``; star imports and private names are rejected.
- ``from rt_dvh.testing.phantoms import X`` needs X in ``rt_dvh.testing.phantoms.__all__`` (the phantoms are test
  support and their public names are pinned by rt_dvh); star imports and private names are rejected.

Attribute access on names bound to rt_dvh in the scanned source (``import rt_dvh`` binds ``rt_dvh``, ``import rt_dvh
as d`` binds ``d``, ``import rt_dvh.testing.phantoms`` binds ``rt_dvh``, ``import rt_dvh.testing.phantoms as ph``
binds ``ph`` as the phantoms module):

- ``rt_dvh.<attr>``: ``attr`` must be a dunder or in ``rt_dvh.__all__``, so ``rt_dvh.compute.x`` is rejected;
- ``rt_dvh.testing.phantoms.<attr>`` and ``ph.<attr>``: ``attr`` must be a dunder or in the phantoms' ``__all__``;
  ``rt_dvh.testing`` and ``rt_dvh.testing.phantoms`` are allowed as the prefix of that chain, nothing else under
  ``rt_dvh.testing``;
- only the first attribute after the bound name (or after the phantoms chain) is checked, so
  ``rt_dvh.compute_dvh.__code__.co_filename`` passes;
- names not bound to rt_dvh are ignored.

Dynamic imports: ``importlib.import_module("...")`` (also ``import importlib as il``, ``from importlib import
import_module [as x]``) and ``__import__("...")`` with a string literal that is ``rt_dvh`` or starts with ``rt_dvh.``
must name ``rt_dvh`` or ``rt_dvh.testing.phantoms``. Literals for other packages are ignored.

Limits (an AST scan cannot see these, and they are not checked):

- a non-literal argument to ``import_module`` or ``__import__``, and a relative ``import_module(".x", package=...)``;
- ``getattr(rt_dvh, "x")``;
- ``import_module`` reached under a name the scan does not track (``f = importlib.import_module``, then ``f(...)``);
- aliasing a bound module to another name (``m = rt_dvh``, then ``m.compute``), and names bound by assignment.

Bindings are collected per file, not per scope. src/rt_dvh must not exist, so a ``sys.path`` insert of src/ can
never shadow the installed package.
"""
import ast
from pathlib import Path

import pytest
import rt_dvh
import rt_dvh.testing.phantoms as phantoms_module

ROOT = Path(__file__).resolve().parents[1]
SCAN_DIRS = ("src", "scripts", "tests")
PACKAGE = "rt_dvh"
PHANTOMS = "rt_dvh.testing.phantoms"


def _is_rt_dvh(module: str | None) -> bool:
    return module == PACKAGE or (module or "").startswith(PACKAGE + ".")


def _is_dunder(name: str) -> bool:
    return len(name) > 4 and name.startswith("__") and name.endswith("__")


def _bound_names(tree: ast.AST) -> tuple[set[str], set[str], set[str], set[str]]:
    """Names bound to rt_dvh, to the phantoms module, to ``importlib`` and to ``import_module`` in ``tree``."""
    package, phantoms, importlib_, import_module = set(), set(), {"importlib"}, {"import_module"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == PHANTOMS and alias.asname:
                    phantoms.add(alias.asname)
                elif _is_rt_dvh(alias.name) and (alias.name in (PACKAGE, PHANTOMS) or not alias.asname):
                    package.add(alias.asname or PACKAGE)
                elif alias.name == "importlib" and alias.asname:
                    importlib_.add(alias.asname)
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module == "importlib":
            import_module.update(a.asname or a.name for a in node.names if a.name == "import_module")
    return package, phantoms, importlib_, import_module


def _literal_target(call: ast.Call) -> str | None:
    """The string literal naming the module in ``call``'s first argument (or ``name=``), if there is one."""
    arg = call.args[0] if call.args else next((k.value for k in call.keywords if k.arg == "name"), None)
    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
        return arg.value
    return None


def boundary_violations(source: str, public: frozenset[str] | None = None,
                        phantoms: frozenset[str] | None = None) -> list[str]:
    """Violations of the rt_dvh public-API boundary in ``source``, as ``line N: <statement summary>`` strings.

    ``public`` and ``phantoms`` override ``rt_dvh.__all__`` and the phantoms' ``__all__`` (for tests of the check).
    """
    allowed = frozenset(rt_dvh.__all__) if public is None else public
    allowed_phantoms = frozenset(phantoms_module.__all__) if phantoms is None else phantoms
    tree = ast.parse(source)
    package, phantom_names, importlib_names, import_module_names = _bound_names(tree)

    def kind(node: ast.expr) -> str | None:
        """``pkg``, ``testing`` or ``phantoms`` for an expression that is rt_dvh, rt_dvh.testing or the phantoms."""
        if isinstance(node, ast.Name):
            return "pkg" if node.id in package else "phantoms" if node.id in phantom_names else None
        if isinstance(node, ast.Attribute):
            inner = kind(node.value)
            if inner == "pkg" and node.attr == "testing":
                return "testing"
            if inner == "testing" and node.attr == "phantoms":
                return "phantoms"
        return None

    def is_dynamic_import(func: ast.expr) -> bool:
        if isinstance(func, ast.Name):
            return func.id == "__import__" or func.id in import_module_names
        return (isinstance(func, ast.Attribute) and func.attr == "import_module"
                and isinstance(func.value, ast.Name) and func.value.id in importlib_names)

    found = []
    for node in ast.walk(tree):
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
            elif module in (PACKAGE, PHANTOMS):
                names = allowed if module == PACKAGE else allowed_phantoms
                found += [f"line {node.lineno}: from {module} import {a.name}"
                          for a in node.names if a.name not in names]
            elif _is_rt_dvh(module):
                found.append(f"line {node.lineno}: from {module} import ...")
        elif isinstance(node, ast.Attribute):
            owner = kind(node.value)
            if owner is None or _is_dunder(node.attr):
                continue
            if owner == "pkg":
                ok = node.attr == "testing" or node.attr in allowed
            elif owner == "testing":
                ok = node.attr == "phantoms"
            else:
                ok = node.attr in allowed_phantoms
            if not ok:
                found.append(f"line {node.lineno}: {ast.unparse(node)}")
        elif isinstance(node, ast.Call) and is_dynamic_import(node.func):
            target = _literal_target(node)
            if _is_rt_dvh(target) and target not in (PACKAGE, PHANTOMS):
                found.append(f"line {node.lineno}: import of {target}")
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
    # phantoms: private names, names outside phantoms.__all__, star imports
    "from rt_dvh.testing.phantoms import _new_dataset",
    "from rt_dvh.testing.phantoms import _new_dataset, _save",
    "from rt_dvh.testing.phantoms import new_dataset, not_a_phantom_name",
    "from rt_dvh.testing.phantoms import *",
    # dynamic imports with a string literal
    "import importlib\nimportlib.import_module('rt_dvh.compute')",
    "import importlib as il\nil.import_module('rt_dvh.compute')",
    "from importlib import import_module\nimport_module('rt_dvh.constants')",
    "from importlib import import_module as im\nim('rt_dvh.compute')",
    "__import__('rt_dvh.compute')",
    "__import__('rt_dvh.testing')",
    "def f():\n    return __import__('rt_dvh.testing.phantoms.x')",
    # attribute access on names bound to rt_dvh
    "import rt_dvh\nrt_dvh.compute.x",
    "import rt_dvh\nrt_dvh._private",
    "import rt_dvh\nrt_dvh.not_in_all",
    "import rt_dvh as d\nd.compute",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms._save",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.not_a_phantom_name",
    "import rt_dvh.testing.phantoms\nrt_dvh.compute",
    "import rt_dvh.testing.phantoms as ph\nph._save",
    "import rt_dvh.testing.phantoms as ph\nph.not_a_phantom_name",
    "import rt_dvh\nimport rt_dvh.testing.phantoms as ph\nx = (rt_dvh.compute_dvh, ph._save)",
])
def test_boundary_check_rejects(snippet):
    assert boundary_violations(snippet), snippet


@pytest.mark.parametrize("snippet", [
    "import rt_dvh",
    "import rt_dvh as dvh",
    "from rt_dvh import compute_dvh",
    "from rt_dvh import compute_dvh as c, DoseGrid",
    "import rt_dvh.testing.phantoms",
    "import rt_dvh.testing.phantoms as ph",
    "from rt_dvh.testing.phantoms import new_dataset, save_dataset as sd",
    "def f():\n    from rt_dvh import parse_metric",
    "import rt_dvh_other",
    "import os\nfrom pathlib import Path",
    # attribute access: public names, dunders, the phantoms chain, only the first attribute
    "import rt_dvh\nrt_dvh.compute_dvh",
    "import rt_dvh\nrt_dvh.__all__",
    "import rt_dvh\nrt_dvh.__version__",
    "import rt_dvh\nrt_dvh.compute_dvh.__code__.co_filename",
    "import rt_dvh as d\nd.compute_dvh(d.__version__)",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.__all__",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.build_rtdose",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.build_rtdose.__code__.co_filename",
    "import rt_dvh.testing.phantoms\nrt_dvh.compute_dvh",
    "import rt_dvh.testing.phantoms as ph\nph.build_rtdose\nph.__all__",
    "import os\nos.path.join\nother.compute\nother._private",
    "import rt_dvh\nx.rt_dvh.compute",
    # dynamic imports: only rt_dvh and the phantoms; non-rt_dvh literals and non-literals are ignored
    "import importlib\nimportlib.import_module('rt_dvh')",
    "import importlib\nimportlib.import_module('rt_dvh.testing.phantoms')",
    "from importlib import import_module\nimport_module('rt_dvh')",
    "__import__('rt_dvh')",
    "__import__('rt_dvh.testing.phantoms')",
    "__import__('hashlib')",
    "import importlib\nimportlib.import_module('rt_dvh_other')",
    "import importlib\nimportlib.import_module(name)",
    "import rt_dvh\ngetattr(rt_dvh, 'compute')",
])
def test_boundary_check_accepts(snippet):
    assert boundary_violations(snippet) == [], snippet


def test_boundary_check_names_the_offending_line():
    assert boundary_violations("import os\n\nfrom rt_dvh import _private") == ["line 3: from rt_dvh import _private"]


def test_boundary_check_uses_the_real_all_by_default():
    assert boundary_violations(f"from rt_dvh import {rt_dvh.__all__[0]}") == []
    assert boundary_violations("from rt_dvh import definitely_not_exported")


def test_boundary_check_names_the_offending_line_for_attributes_and_dynamic_imports():
    assert boundary_violations("import rt_dvh\n\nrt_dvh.compute") == ["line 3: rt_dvh.compute"]
    assert boundary_violations("import os\n__import__('rt_dvh.compute')") == ["line 2: import of rt_dvh.compute"]
    assert boundary_violations("import rt_dvh.testing.phantoms as ph\nph._save") == ["line 2: ph._save"]


def test_boundary_check_uses_the_real_phantoms_all_by_default():
    assert boundary_violations(f"from rt_dvh.testing.phantoms import {phantoms_module.__all__[0]}") == []
    assert boundary_violations("from rt_dvh.testing.phantoms import definitely_not_exported")
    assert boundary_violations("import rt_dvh.testing.phantoms as p\np.definitely_not_exported")


def test_boundary_check_accepts_exactly_the_given_phantom_names():
    only = frozenset({"only_this"})
    assert boundary_violations("from rt_dvh.testing.phantoms import only_this", phantoms=only) == []
    assert boundary_violations("import rt_dvh.testing.phantoms as p\np.only_this", phantoms=only) == []
    assert boundary_violations("import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.only_this", phantoms=only) == []
    assert boundary_violations("from rt_dvh.testing.phantoms import new_dataset", phantoms=only)
    assert boundary_violations("import rt_dvh.testing.phantoms as p\np.new_dataset", phantoms=only)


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
