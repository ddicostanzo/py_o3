# rt_dvh boundary gaps, pin-guard tightening, pin bump to v0.1.6

- Date: 2026-12-07
- Branch: `feat/rt-dvh-boundary-pin` (from `origin/master` 51c08b0)
- Issues: #186, #187
- Status: REVIEWED (model review: round 1 NOT PASS, round 2 PASS with wording fixes applied)

## Background

The #185 review deferred two hardening issues on the tests that guard py_o3's use of rt_dvh:

- #186: `tests/test_rt_dvh_boundary.py` misses dynamic-access forms.
- #187: `tests/test_rt_dvh_pin_docs.py` regexes are not tied to the owner and have no boundary after the version.

rt_dvh v0.1.6 (tag on 50077ee) changed only tests; its library is identical to v0.1.5. The pin bump rides in this PR,
because it touches the same pin-doc surface (user's choice).

## Problem

Both tests are the guard rails that keep py_o3 on rt_dvh's pinned public API and keep the docs naming the pinned tag.
A gap in either lets drift through without a failing test. The users are py_o3 developers (and Claude sessions)
changing code or bumping the pin.

## Constraints

- Safety class: no clinical output changes. The change touches tests and docs only, plus a dependency pin whose library
  code is unchanged apart from `__version__` (v0.1.5 → v0.1.6). The golden DVH tests (also with `DVH_GOLDEN_EXACT=1`) confirm it.
- PHI: none. Snippets are synthetic source strings; no DICOM files, no patient values.
- FHIR: not applicable.
- No rt_dvh changes. Never move a tag.
- Windows: `UV_PROJECT_ENVIRONMENT=$LOCALAPPDATA/py_o3_venv`, `UV_LINK_MODE=copy` exported before every uv command.
  No venv or user-profile path in committed files (`test_repo_hygiene`).
- uv.lock stays at `revision = 2` with a small diff (vault: [[uv-old-binary-downgrades-lockfile-revision]]; local uv
  is 0.7.12 and writes revision 2). `uv run` can re-churn uv.lock and inflate the staged diff
  ([[scope-guard-staged-diff-inflated-by-autostaged-lockfile]]): check `git diff --stat uv.lock` before each commit.
- Files are LF-only.

## Premises (confirmed)

- The scan stays an AST scan of src/, scripts/ and tests/. Anything it cannot see is listed under Limits in the
  module docstring, not chased with runtime hooks.
- Delivery: one PR on master. /dev may auto-merge after a clean review round (user's choice, overriding the
  handoff's "confirm before merge").

## Decisions

### #186 boundary test

1. **`__import__` spellings (user: importlib + builtins; review: `__builtins__`).** These calls are treated as
   `__import__`: the bare `__import__`; `importlib.__import__`, `builtins.__import__` and `__builtins__.__import__`
   (including `import importlib as il` / `import builtins as b` aliases); and names bound by
   `from importlib import __import__ [as x]` or `from builtins import __import__ [as x]`. The docstring notes that
   `importlib.__import__` is a different object from `builtins.__import__` but behaves the same way.
2. **Literal fromlist checked (user: check literals).** For an `__import__` call, the fromlist is the `fromlist=`
   keyword or the 4th positional argument, and the level is `level=` or the 5th. If the call has a `*args` or
   `**kwargs` argument, fromlist and level count as non-literal; a literal first argument is still checked. When the
   fromlist is a list or tuple literal whose elements are all string constants, each entry is checked like
   `from <target> import <entry>`, but only when the target itself is allowed:
   - target `rt_dvh`: each entry must be in `rt_dvh.__all__`;
   - target `rt_dvh.testing.phantoms`: each entry must be in the phantoms' `__all__`;
   - target `rt_dvh.testing`: each entry must be `phantoms` (decision 5);
   - `*` and private names fail (they are never in `__all__`).
   A target that is already rejected (`rt_dvh.compute`) gives its single existing message, and its fromlist is not
   checked. A non-literal fromlist is a Limit, except for the `rt_dvh.testing` target (decision 5).
3. **Relative `__import__` (review).** If the level is a literal integer greater than 0, the call is rejected as a
   relative import of rt_dvh when the target is `rt_dvh` or starts with `rt_dvh.`, or when the target is `''` and the
   literal fromlist contains `rt_dvh` (the dynamic twin of `from . import rt_dvh`). Such a call gets only that one
   message, with no target or fromlist check. A non-literal level is a Limit.
4. **Literal relative `import_module` (user: close it).** `import_module(name, package)` (positional or
   `package=`), with both arguments string literals and a name starting with `.`, is resolved with
   `importlib.util.resolve_name`. The resolved name is checked like an absolute target and, if rejected, reported as
   `line N: import of <resolved>`. A pair that `resolve_name` cannot resolve (it raises `ImportError`, e.g. too many
   dots or an empty package) is ignored; only `ImportError` is caught. A non-literal name or package stays a Limit.
5. **Dunder allowlist (user: allowlist).** The blanket dunder exemption goes. The first attribute after a name bound
   to rt_dvh, after the `rt_dvh.testing` chain, or after the phantoms (by a bound name or the
   `rt_dvh.testing.phantoms` chain) may be a dunder only if it is in
   `ALLOWED_DUNDERS = {"__all__", "__version__", "__name__", "__doc__", "__file__"}`. Every other dunder (`__dict__`,
   `__getattr__`, `__getattribute__`, `__loader__`, `__spec__`, `__path__`, ...) is rejected. Attributes after the
   first are still not checked (`rt_dvh.compute_dvh.__code__.co_filename` passes).
6. **`from rt_dvh.testing import phantoms` (user: allow and bind).** Exactly that from-import, optionally `as x`, is
   allowed and binds `phantoms` (or `x`) as the phantoms module, so `x._save` and `x.__dict__` are rejected. Any other
   name from `rt_dvh.testing`, or a star import, is still rejected. The dynamic twin
   `__import__('rt_dvh.testing', fromlist=[...])` is allowed only when the fromlist is a non-empty literal whose entries
   are all `phantoms`. With no fromlist, an empty one or a non-literal one, an `rt_dvh.testing` target stays rejected.
   The return value of any dynamic import is not tracked as a binding (Limit).
7. **`from rt_dvh import __version__` stays rejected (user: keep, document).** From-imports need a name in `__all__`.
   The docstring says so explicitly and points at `rt_dvh.__version__`. The dunder allowlist covers attribute access
   only.
8. **Docstring.** It describes decisions 1–7. Its Limits list gains:
   - a non-literal fromlist, level, or `import_module` name or package;
   - `*args` / `**kwargs` in a dynamic-import call;
   - the return value of a dynamic import (not tracked as a binding);
   - `__import__` or `import_module` reached under an untracked name (`f = __import__`, `getattr(importlib,
     '__import__')`, `__builtins__['__import__']`, `builtins.__dict__['__import__']`);
   - reflection and lookups: `vars(rt_dvh)`, `inspect.getmembers(rt_dvh)`, `sys.modules[...]`;
   - other loaders: `runpy.run_module`, `importlib.util.find_spec`, `pkgutil`.
   The existing limits stay.
9. **Violation messages.** They keep the `line N: <summary>` shape:
   - a fromlist entry that fails: `line N: import of <target>, fromlist <entry>`, one per failing entry;
   - a rejected target, including `rt_dvh.testing` with a missing, empty or non-literal fromlist:
     `line N: import of <target>` (unchanged);
   - a relative `__import__` (decision 3): `line N: relative import of rt_dvh`;
   - a rejected literal relative `import_module` (decision 4): `line N: import of <resolved target>`.

### #187 pin-docs test

10. **One tag pattern for all four forms (review round 1, decision A).** The version is captured with
    `TAG = v\d+(?:\.\d+){2,}(?:[-+][0-9A-Za-z_]+(?:[.-][0-9A-Za-z_]+)*)?(?![\w+-]|\.\w)`. A suffixed or longer
    tag (`v0.1.5-rc1`, `v0.1.5-rc_1`, `v0.1.5.1`, `v0.1.56`) is captured whole and reported as a mismatch.
    A malformed tail (`v0.1.5.x`, `v0.1.5-`) gives no match at all. On its own it fails as 'names no rt_dvh
    tag'. Next to a valid reference in the same file, it is not detected, and the docstring says so. A trailing
    sentence period is not part of the tag. The pyproject pin regex is unchanged (exactly `vX.Y.Z`).
11. **Owner anchor (issue; user: also for `@`).**
    - blob and tree links match only `github.com/ddicostanzo/rt_dvh/blob/<tag>` and
      `github.com/ddicostanzo/rt_dvh/tree/<tag>`;
    - `rt_dvh@<tag>` matches only when `rt_dvh` is preceded by `github.com/ddicostanzo/`, or is not preceded by a
      word character, `.`, `/` or `-` (start of text included);
    - `rt_dvh tag: <tag>` matches only when `rt_dvh` is not preceded by a word character, `.`, `/` or `-`.
    So `my_rt_dvh@v1.2.3` and `github.com/someone/rt_dvh@v0.0.1` and fork blob/tree links are not references. The
    docstring says so.
12. **Message.** The 'names no rt_dvh tag' problem lists all four forms: `rt_dvh@{pin}`, `rt_dvh tag: {pin}`, a
    `github.com/ddicostanzo/rt_dvh/blob/{pin}/...` link, or a `github.com/ddicostanzo/rt_dvh/tree/{pin}` link.
    `test_fails_when_no_doc_names_a_tag`, which asserts the old text, is updated to the new text.

### Pin bump

13. `pyproject.toml` pins `rt_dvh@v0.1.6`; README `rt_dvh@v0.1.6` and the Limits link `rt_dvh/blob/v0.1.6`; the
    CLAUDE.md `rt_dvh tag: v0.1.6` marker. Run `uv lock`. CLAUDE.md's descriptions of the two tests (the tests/ tree
    comments and the "rt_dvh (DVH library)" section) are updated to match decisions 1–6, 10 and 11.

## Approaches considered

- Chosen: extend the existing AST scan and regexes in place. Smallest diff, and both tests are already the single
  enforcement point.
- Rejected: document every gap as a Limit only. The user chose real checks for fromlist, `__import__` spellings,
  dunders and literal relative `import_module`.
- Rejected: a runtime import hook (`sys.meta_path`) to catch dynamic access. Heavy and order-dependent, and outside
  what an AST guard should do.

## Acceptance criteria

Snippets are Python source strings exactly as written, with `\n` for a newline (no indentation after it).

Boundary (`boundary_violations`):

- AC1 rejects:
  - `__import__('rt_dvh', fromlist=['compute'])`
  - `__import__('rt_dvh', None, None, ['compute'])`
  - `__import__('rt_dvh.testing.phantoms', fromlist=['_save'])`
  - `__import__('rt_dvh', fromlist=['*'])`
  - `__import__('rt_dvh', fromlist=('compute_dvh', '_private'))`
- AC2 accepts:
  - `__import__('rt_dvh', fromlist=['compute_dvh'])`
  - `__import__('rt_dvh.testing.phantoms', fromlist=['new_dataset'])`
  - `__import__('rt_dvh', fromlist=names)` (non-literal fromlist: a Limit)
  - `__import__('rt_dvh', *args)` (a Limit)
- AC3 rejects:
  - `import importlib\nimportlib.__import__('rt_dvh.compute')`
  - `import builtins\nbuiltins.__import__('rt_dvh.compute')`
  - `__builtins__.__import__('rt_dvh.compute')`
  - `import importlib as il\nil.__import__('rt_dvh.compute')`
  - `from importlib import __import__ as imp\nimp('rt_dvh.compute')`
  - `from builtins import __import__\n__import__('rt_dvh', fromlist=['compute'])`
  - `import importlib\nimportlib.__import__('rt_dvh', fromlist=['compute'])`
- AC4 rejects relative dynamic imports:
  - `__import__('rt_dvh', globals(), None, [], 1)`
  - `__import__('rt_dvh', level=1)`
  - `__import__('', globals(), None, ['rt_dvh'], 1)`
  - `from importlib import import_module\nimport_module('.compute', 'rt_dvh')`
  - `import importlib\nimportlib.import_module('.compute', package='rt_dvh')`
- AC5 accepts:
  - `import importlib\nimportlib.import_module('.phantoms', 'rt_dvh.testing')`
  - `import importlib\nimportlib.import_module('.x', 'other_pkg')`
  - `import importlib\nimportlib.import_module('.compute', pkg)` (non-literal package: a Limit)
- AC6 rejects:
  - `import rt_dvh\nrt_dvh.__dict__['compute']`
  - `import rt_dvh.testing.phantoms\nrt_dvh.testing.phantoms.__dict__['_save']`
  - `import rt_dvh.testing.phantoms as ph\nph.__dict__`
  - `import rt_dvh\nrt_dvh.__getattr__`
  - `import rt_dvh\nrt_dvh.__spec__`
  - `import rt_dvh\nrt_dvh.testing.__dict__`
- AC7 accepts each `ALLOWED_DUNDERS` entry after `rt_dvh` (`import rt_dvh\nrt_dvh.<d>`) and after `ph`
  (`import rt_dvh.testing.phantoms as ph\nph.<d>`), and still accepts
  `import rt_dvh\nrt_dvh.compute_dvh.__code__.co_filename`.
- AC8 accepts:
  - `from rt_dvh.testing import phantoms`
  - `from rt_dvh.testing import phantoms as p\np.new_dataset`
  - `__import__('rt_dvh.testing', fromlist=['phantoms'])`
- AC8 rejects:
  - `from rt_dvh.testing import phantoms as p\np._save`
  - `from rt_dvh.testing import phantoms\nphantoms.__dict__`
  - `from rt_dvh.testing import other`
  - `from rt_dvh.testing import *`
  - `__import__('rt_dvh.testing')`
  - `__import__('rt_dvh.testing', fromlist=[])`
  - `__import__('rt_dvh.testing', fromlist=['other'])`
  - `__import__('rt_dvh.testing', fromlist=names)`
- AC9 rejects `from rt_dvh import __version__`; `import rt_dvh\nrt_dvh.__version__` passes.
- AC10 exact messages:
  - `import os\n__import__('rt_dvh', fromlist=['compute'])` → `["line 2: import of rt_dvh, fromlist compute"]`
  - `__import__('rt_dvh.testing', fromlist=['phantoms', 'other'])` → `["line 1: import of rt_dvh.testing, fromlist other"]`
  - `__import__('rt_dvh.compute', fromlist=['x'])` → `["line 1: import of rt_dvh.compute"]`
  - `__import__('', globals(), None, ['rt_dvh'], 1)` → `["line 1: relative import of rt_dvh"]`
  - `__import__('rt_dvh', None, None, ['_x'], 1)` → `["line 1: relative import of rt_dvh"]`
  - `import importlib\nimportlib.import_module('.compute', 'rt_dvh')` → `["line 2: import of rt_dvh.compute"]`
- AC11 every snippet in today's reject and accept lists keeps its verdict, except `from rt_dvh.testing import
  phantoms`, which moves from reject to accept (decision 6).
- AC12 the repo scan (`test_file_imports_rt_dvh_only_through_its_public_api`, `test_the_scan_is_not_vacuous`) passes.
- AC13 the module docstring names the rules of decisions 1–7 and every Limit in decision 8. A test asserts that
  key phrases are present: `fromlist`, `__builtins__`, `vars(`, `sys.modules`, `runpy`, and `from rt_dvh import
  __version__`.

Pin docs (`tag_problems`, pin `v0.1.4`, CLAUDE.md naming `rt_dvh tag: v0.1.4` unless stated):

- AC14 these are not references. With only one of them in README, README reports 'names no rt_dvh tag':
  - `https://github.com/someone/rt_dvh/blob/v0.0.1/README.md`
  - `https://github.com/someone/rt_dvh/tree/v0.0.1`
  - `git+https://github.com/someone/rt_dvh@v0.0.1`
  - `my_rt_dvh@v0.0.1`
  - `x.rt_dvh tag: v0.0.1`
- AC15 each of these in README gives exactly one README problem that contains the full captured tag:
  - `https://github.com/ddicostanzo/rt_dvh/blob/v0.1.4-rc1/README.md`
  - `rt_dvh@v0.1.4-rc1`
  - `rt_dvh@v0.1.4-rc_1`
  - `rt_dvh tag: v0.1.4-rc1`
  - `https://github.com/ddicostanzo/rt_dvh/tree/v0.1.4.1`
  - `rt_dvh@v0.1.45`
- AC16 `rt_dvh@v0.1.4.x` and `rt_dvh@v0.1.4-` in README (alone) do not pass: README reports 'names no rt_dvh tag'.
- AC17 these match the pin and pass:
  - a tag at the end of a sentence: `rt_dvh@v0.1.4.` and `` `rt_dvh@v0.1.4`. ``
  - `git+https://github.com/ddicostanzo/rt_dvh@v0.1.4`
  - `(rt_dvh@v0.1.4)`
- AC18 the 'names no rt_dvh tag' message equals the new text, which names all four forms.
- AC19 `test_docs_name_the_pinned_rt_dvh_tag` passes on the repo after the bump.

Pin bump:

- AC20 `pyproject.toml` pins `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.6`. uv.lock references
  `rev=v0.1.6`, keeps `revision = 2`, and its diff touches only rt-dvh lines.
- AC21 the full suite passes. `tests/test_dvh_golden.py` passes plain and with `DVH_GOLDEN_EXACT=1`. The packaging
  test passes with `PY_O3_PACKAGING_TEST=1`. Ruff passes.
- AC22 no file under src/ changes, and no golden fixture changes.

## Failure handling

The checks are tests: a violation fails the test with the `line N: ...` list (boundary) or the problem list (pin docs).
Nothing is swallowed. If `uv lock` cannot reach GitHub, the run halts; the lock is not edited by hand.

## Delivery

One PR into master. /dev auto-merges after one clean `/code-review` round. Merging closes #186 and #187.
