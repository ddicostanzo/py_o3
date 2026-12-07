"""py_o3 uses rt_dvh only through its public API.

The check parses every file under src/, scripts/ and tests/ (``ast``) and enforces these rules.

Imports (also inside functions):

- ``import rt_dvh`` and ``import rt_dvh.testing.phantoms``, each optionally ``as x``, are allowed. Any other
  ``rt_dvh.<submodule>`` import is rejected, as is a relative import of rt_dvh.
- ``from rt_dvh import X`` needs X in ``rt_dvh.__all__``; star imports and private names are rejected. That includes
  ``from rt_dvh import __version__``: it is rejected because ``__version__`` is not in ``__all__``. Write
  ``rt_dvh.__version__`` instead (the dunder allowlist below covers attribute access only).
- ``from rt_dvh.testing.phantoms import X`` needs X in ``rt_dvh.testing.phantoms.__all__`` (the phantoms are test
  support and their public names are pinned by rt_dvh); star imports and private names are rejected.
- ``from rt_dvh.testing import phantoms [as x]`` is allowed and binds ``phantoms`` (or ``x``) as the phantoms module.
  A statement that imports any other name from ``rt_dvh.testing``, or ``*``, is rejected with one message; a
  ``phantoms`` alias in that statement still binds.

Attribute access on names bound to rt_dvh in the scanned source (``import rt_dvh`` binds ``rt_dvh``, ``import rt_dvh
as d`` binds ``d``, ``import rt_dvh.testing.phantoms`` binds ``rt_dvh``, ``import rt_dvh.testing.phantoms as ph``
binds ``ph`` as the phantoms module, ``from rt_dvh.testing import phantoms`` binds ``phantoms``):

- ``rt_dvh.<attr>``: ``attr`` must be in ``rt_dvh.__all__`` or be one of ``ALLOWED_DUNDERS`` (``__all__``,
  ``__version__``, ``__name__``, ``__doc__``, ``__file__``), so ``rt_dvh.compute.x`` and ``rt_dvh.__dict__`` are
  rejected;
- ``rt_dvh.testing.phantoms.<attr>`` and ``ph.<attr>``: ``attr`` must be in the phantoms' ``__all__`` or in
  ``ALLOWED_DUNDERS``; ``rt_dvh.testing`` and ``rt_dvh.testing.phantoms`` are allowed as the prefix of that chain,
  nothing else under ``rt_dvh.testing``, and only an allowed dunder after ``rt_dvh.testing``;
- only the first attribute after the bound name (or after the phantoms chain) is checked, so
  ``rt_dvh.compute_dvh.__code__.co_filename`` passes;
- names not bound to rt_dvh are ignored.

Dynamic imports. ``importlib.import_module(...)`` (also ``import importlib as il``, ``from importlib import
import_module [as x]``) and ``__import__(...)`` are checked. These spellings count as ``__import__``: the bare name,
``importlib.__import__``, ``builtins.__import__`` and ``__builtins__.__import__`` (also ``import importlib as il``,
``import builtins as b``), and names bound by ``from importlib import __import__ [as x]`` or ``from builtins import
__import__ [as x]``. (``importlib.__import__`` is a different object from ``builtins.__import__``, but it behaves the
same way.)

- A string-literal target that is ``rt_dvh`` or starts with ``rt_dvh.`` must be ``rt_dvh`` or
  ``rt_dvh.testing.phantoms``. Literals for other packages are ignored. The target is read by the explicit-argument
  rule below, so ``__import__(*a, name='rt_dvh.compute')`` is rejected and a starred first argument is never read as
  the target.
- Explicit arguments next to ``*args`` or ``**kwargs``: an argument is read from the call when it is given as an
  explicit keyword (``name=``, ``fromlist=``, ``level=``, ``package=``; Python rejects a second value for it, so it is
  authoritative), or else when it is a positional argument that comes before the first ``*args``. ``**kwargs`` never
  hides a positional argument or an explicit keyword, so ``__import__('rt_dvh', None, None, ['compute'], **kw)`` is
  rejected. An argument at or after the first ``*args`` could be anything and is not read.
- fromlist: for ``__import__``, the ``fromlist=`` keyword or the 4th positional argument. When it is a list or tuple
  literal, each string-constant entry is checked like ``from <target> import <entry>``, but only when the target is
  allowed. Entries that are not string constants (names, bytes, calls, ``*x``) are ignored. A fromlist is complete when
  every entry is a string constant. Target ``rt_dvh``: the entry must be in ``rt_dvh.__all__``. Target
  ``rt_dvh.testing.phantoms``: in the phantoms' ``__all__``. Target ``rt_dvh.testing``: allowed only by a complete,
  non-empty fromlist whose entries are all ``phantoms``; with no fromlist, an empty one, a non-literal one or an
  incomplete one (``['phantoms', x]``) the target is rejected and its entries are not checked, and a complete one with
  another entry reports that entry. A rejected target (``rt_dvh.compute``) gives one message and its fromlist is not
  checked. ``*`` and private names are never in ``__all__``.
- level: the ``level=`` keyword or the 5th positional argument. A literal int level above 0 makes the call a relative
  import (``True`` is an int, so ``level=True`` counts and ``level=False`` does not). It is rejected as ``relative
  import of rt_dvh`` when the target is ``rt_dvh`` or starts with ``rt_dvh.``, or when the target is ``''`` and
  ``rt_dvh`` is among the string entries of the fromlist. That call gets only that one message.
- ``import_module(name, package)`` (``package`` positional or by keyword) with a literal name that starts with ``.``
  and a literal package is resolved with ``importlib.util.resolve_name``; the resolved name is then checked like an
  absolute target. A pair that cannot be resolved (``ImportError``) is ignored.
- ``__import__('rt_dvh.testing', fromlist=['phantoms'])`` is allowed; the return value of a dynamic import is not
  tracked as a binding.
- ``__import__('rt_dvh', *args)`` and ``__import__('rt_dvh', **kw)`` pass: the fromlist and level are then not read.

Limits (an AST scan cannot see these, and they are not checked):

- a non-literal fromlist (except for the ``rt_dvh.testing`` target), level, or ``import_module`` name or package;
- a positional argument at or after the first ``*args`` of a dynamic-import call (``__import__('rt_dvh', *a, None,
  None, ['compute'])``): only an explicit keyword or a positional argument before the ``*args`` is read;
- an argument not given explicitly that ``*args`` or ``**kwargs`` could supply (for example ``level`` inside ``**kw``
  in ``__import__('rt_dvh.testing', fromlist=['phantoms'], **kw)``, which passes);
- the non-string entries of a mixed fromlist (``['compute', x]``): they are ignored, only the string entries are checked;
- the return value of a dynamic import: it is not tracked as a binding, so ``m = __import__("rt_dvh")`` and then
  ``m.compute`` is not seen;
- ``__import__`` or ``import_module`` reached under a name the scan does not track (``f = __import__``,
  ``f = importlib.import_module``, ``getattr(importlib, "__import__")``, ``__builtins__["__import__"]``,
  ``builtins.__dict__["__import__"]``);
- reflection and lookups: ``getattr(rt_dvh, "x")``, ``vars(rt_dvh)``, ``inspect.getmembers(rt_dvh)``,
  ``sys.modules["rt_dvh.compute"]``;
- other loaders: ``runpy.run_module``, ``importlib.util.find_spec``, ``pkgutil``;
- aliasing a bound module to another name (``m = rt_dvh``, then ``m.compute``), and names bound by assignment.

Bindings are collected per file, not per scope. After ``from rt_dvh.testing import phantoms``, an unrelated
``phantoms`` in the same file (a parameter, an assignment) is checked as the phantoms module: a false positive. Use
``import rt_dvh.testing.phantoms as ph`` to avoid it. src/rt_dvh must not exist, so a ``sys.path`` insert of src/ can
never shadow the installed package.
"""
import ast
import importlib.util
from pathlib import Path
from typing import NamedTuple

import pytest
import rt_dvh
import rt_dvh.testing.phantoms as phantoms_module

ROOT = Path(__file__).resolve().parents[1]
SCAN_DIRS = ("src", "scripts", "tests")
PACKAGE = "rt_dvh"
TESTING = "rt_dvh.testing"
PHANTOMS = "rt_dvh.testing.phantoms"
ALLOWED_DUNDERS = frozenset({"__all__", "__version__", "__name__", "__doc__", "__file__"})


def _is_rt_dvh(module: str | None) -> bool:
    return module == PACKAGE or (module or "").startswith(PACKAGE + ".")


def _is_dunder(name: str) -> bool:
    return len(name) > 4 and name.startswith("__") and name.endswith("__")


class _Bound(NamedTuple):
    """Names bound in one file to rt_dvh, the phantoms, ``importlib``, ``builtins``, ``import_module`` and ``__import__``."""

    package: set[str]
    phantoms: set[str]
    importlib: set[str]
    builtins: set[str]
    import_module: set[str]
    dunder_import: set[str]


def _bound_names(tree: ast.AST) -> _Bound:
    """The names ``tree`` binds to rt_dvh, the phantoms module, the dynamic-import helpers and their modules."""
    b = _Bound(set(), set(), {"importlib"}, {"builtins", "__builtins__"}, {"import_module"}, {"__import__"})
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == PHANTOMS and alias.asname:
                    b.phantoms.add(alias.asname)
                elif _is_rt_dvh(alias.name) and (alias.name in (PACKAGE, PHANTOMS) or not alias.asname):
                    b.package.add(alias.asname or PACKAGE)
                elif alias.name == "importlib" and alias.asname:
                    b.importlib.add(alias.asname)
                elif alias.name == "builtins" and alias.asname:
                    b.builtins.add(alias.asname)
        elif isinstance(node, ast.ImportFrom) and not node.level:
            for alias in node.names:
                if node.module == "importlib" and alias.name == "import_module":
                    b.import_module.add(alias.asname or alias.name)
                elif node.module in ("importlib", "builtins") and alias.name == "__import__":
                    b.dunder_import.add(alias.asname or alias.name)
                elif node.module == TESTING and alias.name == "phantoms":
                    b.phantoms.add(alias.asname or alias.name)
    return b


def _dynamic_kind(func: ast.expr, bound: _Bound) -> str | None:
    """``import`` for a call to ``__import__``, ``module`` for a call to ``import_module``, else None."""
    if isinstance(func, ast.Name):
        return "import" if func.id in bound.dunder_import else "module" if func.id in bound.import_module else None
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        if func.attr == "import_module" and func.value.id in bound.importlib:
            return "module"
        if func.attr == "__import__" and func.value.id in bound.importlib | bound.builtins:
            return "import"
    return None


def _str_literal(node: ast.expr | None) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _call_arg(call: ast.Call, index: int, name: str) -> ast.expr | None:
    """The explicit ``name=`` keyword, else positional ``index`` if it comes before any ``*args``, else None.

    An explicit keyword is authoritative (Python rejects a second value for it), so ``**kwargs`` never hides it or a
    positional argument; a positional argument at or after the first ``*args`` could be anything and is not read.
    """
    keyword = next((k.value for k in call.keywords if k.arg == name), None)
    if keyword is not None:
        return keyword
    first_star = next((i for i, a in enumerate(call.args) if isinstance(a, ast.Starred)), len(call.args))
    return call.args[index] if index < first_star else None


def _literal_target(call: ast.Call) -> str | None:
    """The string literal naming the module in ``call``'s first argument (or ``name=``), if there is one."""
    return _str_literal(_call_arg(call, 0, "name"))


def _fromlist(node: ast.expr | None) -> tuple[list[str], bool]:
    """The string-constant entries of a list or tuple literal, and whether every entry is one (complete).

    Other entries (names, bytes, calls, ``*x``) are ignored. A non-literal fromlist has no entries and is incomplete.
    """
    if not isinstance(node, (ast.List, ast.Tuple)):
        return [], False
    entries = [e for e in map(_str_literal, node.elts) if e is not None]
    return entries, len(entries) == len(node.elts)


def _resolve_relative(name: str, package: str | None) -> str | None:
    """The absolute name of ``import_module(name, package)``; None if ``package`` is not a literal or cannot resolve."""
    if package is None:
        return None
    try:
        return importlib.util.resolve_name(name, package)
    except ImportError:
        return None


def _dynamic_import_problems(call: ast.Call, import_call: bool, allowed: frozenset[str],
                             allowed_phantoms: frozenset[str]) -> list[str]:
    """What is wrong with a dynamic import, as summaries (``__import__`` if ``import_call``, else ``import_module``)."""
    target = _literal_target(call)
    if not import_call:
        if target is not None and target.startswith("."):
            target = _resolve_relative(target, _str_literal(_call_arg(call, 1, "package")))
        return [f"import of {target}"] if _is_rt_dvh(target) and target not in (PACKAGE, PHANTOMS) else []
    fromlist, complete = _fromlist(_call_arg(call, 3, "fromlist"))
    level = _call_arg(call, 4, "level")
    if isinstance(level, ast.Constant) and isinstance(level.value, int) and level.value > 0:
        relative = _is_rt_dvh(target) or (target == "" and PACKAGE in fromlist)
        return [f"relative import of {PACKAGE}"] if relative else []
    if target == PACKAGE:
        names = allowed
    elif target == PHANTOMS:
        names = allowed_phantoms
    elif target == TESTING and complete and fromlist:
        names = frozenset({"phantoms"})
    else:
        return [f"import of {target}"] if _is_rt_dvh(target) else []
    return [f"import of {target}, fromlist {entry}" for entry in fromlist if entry not in names]


def boundary_violations(source: str, public: frozenset[str] | None = None,
                        phantoms: frozenset[str] | None = None) -> list[str]:
    """Violations of the rt_dvh public-API boundary in ``source``, as ``line N: <statement summary>`` strings.

    ``public`` and ``phantoms`` override ``rt_dvh.__all__`` and the phantoms' ``__all__`` (for tests of the check).
    """
    allowed = frozenset(rt_dvh.__all__) if public is None else public
    allowed_phantoms = frozenset(phantoms_module.__all__) if phantoms is None else phantoms
    tree = ast.parse(source)
    bound = _bound_names(tree)

    def kind(node: ast.expr) -> str | None:
        """``pkg``, ``testing`` or ``phantoms`` for an expression that is rt_dvh, rt_dvh.testing or the phantoms."""
        if isinstance(node, ast.Name):
            return "pkg" if node.id in bound.package else "phantoms" if node.id in bound.phantoms else None
        if isinstance(node, ast.Attribute):
            inner = kind(node.value)
            if inner == "pkg" and node.attr == "testing":
                return "testing"
            if inner == "testing" and node.attr == "phantoms":
                return "phantoms"
        return None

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
            elif module == TESTING:
                # only `from rt_dvh.testing import phantoms [as x]` is allowed; one message per statement
                if any(a.name != "phantoms" for a in node.names):
                    found.append(f"line {node.lineno}: from {module} import ...")
            elif _is_rt_dvh(module):
                found.append(f"line {node.lineno}: from {module} import ...")
        elif isinstance(node, ast.Attribute):
            owner = kind(node.value)
            if owner is None:
                continue
            if _is_dunder(node.attr):
                ok = node.attr in ALLOWED_DUNDERS
            elif owner == "pkg":
                ok = node.attr == "testing" or node.attr in allowed
            elif owner == "testing":
                ok = node.attr == "phantoms"
            else:
                ok = node.attr in allowed_phantoms
            if not ok:
                found.append(f"line {node.lineno}: {ast.unparse(node)}")
        elif isinstance(node, ast.Call) and (dynamic := _dynamic_kind(node.func, bound)):
            found += [f"line {node.lineno}: {problem}"
                      for problem in _dynamic_import_problems(node, dynamic == "import", allowed, allowed_phantoms)]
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
    # literal fromlist of __import__ (AC1)
    "__import__('rt_dvh', fromlist=['compute'])",
    "__import__('rt_dvh', None, None, ['compute'])",
    "__import__('rt_dvh.testing.phantoms', fromlist=['_save'])",
    "__import__('rt_dvh', fromlist=['*'])",
    "__import__('rt_dvh', fromlist=('compute_dvh', '_private'))",
    # __import__ spellings (AC3 and extras)
    "import importlib\nimportlib.__import__('rt_dvh.compute')",
    "import builtins\nbuiltins.__import__('rt_dvh.compute')",
    "__builtins__.__import__('rt_dvh.compute')",
    "import importlib as il\nil.__import__('rt_dvh.compute')",
    "from importlib import __import__ as imp\nimp('rt_dvh.compute')",
    "from builtins import __import__\n__import__('rt_dvh', fromlist=['compute'])",
    "import importlib\nimportlib.__import__('rt_dvh', fromlist=['compute'])",
    "__import__('rt_dvh.compute', **kw)",
    "import builtins as b\nb.__import__('rt_dvh.compute')",
    "from builtins import __import__ as x\nx('rt_dvh.compute')",
    # relative dynamic imports (AC4)
    "__import__('rt_dvh', globals(), None, [], 1)",
    "__import__('rt_dvh', level=1)",
    "__import__('', globals(), None, ['rt_dvh'], 1)",
    "from importlib import import_module\nimport_module('.compute', 'rt_dvh')",
    "import importlib\nimportlib.import_module('.compute', package='rt_dvh')",
    # dunder allowlist (AC6)
    "import rt_dvh\nrt_dvh.__dict__['compute']",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.__dict__['_save']",
    "import rt_dvh.testing.phantoms as ph\nph.__dict__",
    "import rt_dvh\nrt_dvh.__getattr__",
    "import rt_dvh\nrt_dvh.__spec__",
    "import rt_dvh\nrt_dvh.testing.__dict__",
    # from rt_dvh.testing import ... (AC8)
    "from rt_dvh.testing import phantoms as p\np._save",
    "from rt_dvh.testing import phantoms\nphantoms.__dict__",
    "from rt_dvh.testing import other",
    "from rt_dvh.testing import *",
    "from rt_dvh.testing import phantoms, other",
    "__import__('rt_dvh.testing')",
    "__import__('rt_dvh.testing', fromlist=[])",
    "__import__('rt_dvh.testing', fromlist=['other'])",
    "__import__('rt_dvh.testing', fromlist=names)",
    # from rt_dvh import __version__ (AC9)
    "from rt_dvh import __version__",
    # explicit arguments next to *args/**kwargs, the target by the same rule, a bool level, a mixed fromlist
    "__import__('rt_dvh', fromlist=['compute'], **kw)",
    "__import__('rt_dvh', *a, fromlist=['compute'])",
    "import importlib\nimportlib.import_module('.compute', 'rt_dvh', *a)",
    "__import__('rt_dvh', *a, level=1)",
    "__import__(*a, name='rt_dvh.compute')",
    "__import__('rt_dvh', None, None, ['compute'], **kw)",
    "__import__('rt_dvh', None, None, None, 1, **kw)",
    "__import__('rt_dvh', level=True)",
    "__import__('rt_dvh', fromlist=['compute', x])",
    "__import__('rt_dvh.testing', fromlist=['phantoms', x])",
    "__import__('rt_dvh.testing', fromlist=['other', x])",
    "__import__('', globals(), None, ['rt_dvh', x], 1)",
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
    # literal fromlist, non-literal fromlist and *args are Limits (AC2)
    "__import__('rt_dvh', fromlist=['compute_dvh'])",
    "__import__('rt_dvh.testing.phantoms', fromlist=['new_dataset'])",
    "__import__('rt_dvh', fromlist=names)",
    "__import__('rt_dvh', *args)",
    "__import__('rt_dvh', **kw)",
    "__import__('rt_dvh.testing', fromlist=['phantoms'], **kw)",
    # relative import_module outside rt_dvh, non-literal package (AC5)
    "import importlib\nimportlib.import_module('.phantoms', 'rt_dvh.testing')",
    "import importlib\nimportlib.import_module('.x', 'other_pkg')",
    "import importlib\nimportlib.import_module('.compute', pkg)",
    # the dunder allowlist (AC7)
    "import rt_dvh\nrt_dvh.testing.__name__",
    "import rt_dvh\nrt_dvh.__name__\nrt_dvh.__doc__\nrt_dvh.__file__",
    "import rt_dvh.testing.phantoms as ph\nph.__name__\nph.__doc__\nph.__file__\nph.__version__",
    "import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.__name__",
    # from rt_dvh.testing import phantoms (AC8)
    "from rt_dvh.testing import phantoms",
    "from rt_dvh.testing import phantoms as p\np.new_dataset",
    "__import__('rt_dvh.testing', fromlist=['phantoms'])",
    # an unrelated target through a tracked spelling
    "import importlib\nimportlib.__import__('hashlib')",
    # *args/**kwargs hiding a positional argument stays a Limit; a bool False level; a bytes fromlist entry
    "__import__('rt_dvh', *a, None, None, ['compute'])",
    "__import__('rt_dvh', level=False)",
    "__import__('rt_dvh', fromlist=[b'compute'])",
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


def test_allowed_dunders_are_exactly_the_five():
    assert {"__all__", "__version__", "__name__", "__doc__", "__file__"} == ALLOWED_DUNDERS


@pytest.mark.parametrize("dunder", ["__all__", "__version__", "__name__", "__doc__", "__file__"])
def test_each_allowed_dunder_passes_after_rt_dvh_the_testing_chain_and_the_phantoms(dunder):
    assert boundary_violations(f"import rt_dvh\nrt_dvh.{dunder}") == []
    assert boundary_violations(f"import rt_dvh\nrt_dvh.testing.{dunder}") == []
    assert boundary_violations(f"import rt_dvh.testing.phantoms as ph\nph.{dunder}") == []
    assert boundary_violations(f"import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.{dunder}") == []
    assert boundary_violations(f"from rt_dvh.testing import phantoms\nphantoms.{dunder}") == []


@pytest.mark.parametrize("snippet, expected", [
    ("import os\n__import__('rt_dvh', fromlist=['compute'])", ["line 2: import of rt_dvh, fromlist compute"]),
    ("__import__('rt_dvh', fromlist=['compute', 'also_not_public'])",
     ["line 1: import of rt_dvh, fromlist compute", "line 1: import of rt_dvh, fromlist also_not_public"]),
    ("__import__('rt_dvh.testing', fromlist=['phantoms', 'other'])",
     ["line 1: import of rt_dvh.testing, fromlist other"]),
    ("__import__('rt_dvh.compute', fromlist=['x'])", ["line 1: import of rt_dvh.compute"]),
    ("__import__('rt_dvh.testing')", ["line 1: import of rt_dvh.testing"]),
    ("__import__('', globals(), None, ['rt_dvh'], 1)", ["line 1: relative import of rt_dvh"]),
    ("__import__('rt_dvh', None, None, ['_x'], 1)", ["line 1: relative import of rt_dvh"]),
    ("__import__('rt_dvh', level=1)", ["line 1: relative import of rt_dvh"]),
    ("import importlib\nimportlib.import_module('.compute', 'rt_dvh')", ["line 2: import of rt_dvh.compute"]),
    ("from rt_dvh.testing import phantoms, other", ["line 1: from rt_dvh.testing import ..."]),
    ("from rt_dvh.testing import phantoms as p, other\np._save", ["line 1: from rt_dvh.testing import ...",
                                                                 "line 2: p._save"]),
    ("from rt_dvh.testing import *", ["line 1: from rt_dvh.testing import ..."]),
    ("import rt_dvh\nrt_dvh.__dict__", ["line 2: rt_dvh.__dict__"]),
    # explicit arguments next to *args/**kwargs (**kwargs never hides a positional argument)
    ("__import__('rt_dvh', fromlist=['compute'], **kw)", ["line 1: import of rt_dvh, fromlist compute"]),
    ("__import__('rt_dvh', *a, fromlist=['compute'])", ["line 1: import of rt_dvh, fromlist compute"]),
    ("import importlib\nimportlib.import_module('.compute', 'rt_dvh', *a)", ["line 2: import of rt_dvh.compute"]),
    ("__import__('rt_dvh', *a, level=1)", ["line 1: relative import of rt_dvh"]),
    ("__import__(*a, name='rt_dvh.compute')", ["line 1: import of rt_dvh.compute"]),
    ("__import__('rt_dvh', None, None, ['compute'], **kw)", ["line 1: import of rt_dvh, fromlist compute"]),
    ("__import__('rt_dvh', None, None, None, 1, **kw)", ["line 1: relative import of rt_dvh"]),
    # a bool level counts as an int
    ("__import__('rt_dvh', level=True)", ["line 1: relative import of rt_dvh"]),
    # a mixed fromlist: string entries are checked, other entries are ignored
    ("__import__('rt_dvh', fromlist=['compute', x])", ["line 1: import of rt_dvh, fromlist compute"]),
    ("__import__('rt_dvh.testing', fromlist=['phantoms', x])", ["line 1: import of rt_dvh.testing"]),
    ("__import__('', globals(), None, ['rt_dvh', x], 1)", ["line 1: relative import of rt_dvh"]),
    ("__import__('rt_dvh.testing', fromlist=['other', x])", ["line 1: import of rt_dvh.testing"]),
])
def test_boundary_check_exact_messages(snippet, expected):
    assert boundary_violations(snippet) == expected, snippet


def test_a_phantoms_alias_in_a_rejected_testing_import_still_binds():
    assert boundary_violations("from rt_dvh.testing import other, phantoms as p\np._save") == [
        "line 1: from rt_dvh.testing import ...", "line 2: p._save"]
    assert boundary_violations("from rt_dvh.testing import other, phantoms as p\np.new_dataset") == [
        "line 1: from rt_dvh.testing import ..."]


def test_a_relative_import_module_that_cannot_resolve_is_ignored():
    assert boundary_violations("import importlib\nimportlib.import_module('..x', 'rt_dvh')") == []
    assert boundary_violations("import importlib\nimportlib.import_module('.x', '')") == []
    assert boundary_violations("import importlib\nimportlib.import_module('...compute', 'rt_dvh.testing')") == []


def test_module_docstring_documents_the_rules_and_limits():
    doc = __doc__
    for phrase in ("fromlist", "__builtins__", "vars(", "sys.modules", "runpy", "from rt_dvh import __version__",
                   "false positive", "non-string entries", "explicit keyword"):
        assert phrase in doc, phrase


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
