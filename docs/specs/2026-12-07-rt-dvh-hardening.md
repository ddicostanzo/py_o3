# rt_dvh v0.1.5 public phantoms API and py_o3 boundary hardening

- Date: 2026-12-07
- Branches: rt_dvh `feat/phantoms-public` (target `main`), py_o3 `feat/rt-dvh-hardening` (target `master`)
- Status: REVIEWED

## Background

The #176 review (py_o3 #55 task-11, rt_dvh v0.1.4) deferred eight `hardening` issues: rt_dvh #5-#7 and py_o3
#177-#181. The user picked the py_o3 set first (2026-12-07). The interview widened it into one cross-repo run: #179's
private-helper item is fixed upstream, so rt_dvh ships v0.1.5 and py_o3 pins it in the same run, which also exercises
the pin-bump workflow that #177 is about.

## Problem

- py_o3 tests import rt_dvh's private `_new_dataset` and `_save` from `rt_dvh.testing.phantoms`. Nothing in rt_dvh
  pins them, so a rename there breaks py_o3 at the next pin bump (#179).
- py_o3's boundary test (`tests/test_rt_dvh_boundary.py`) misses `importlib.import_module("rt_dvh.x")`, attribute
  access `rt_dvh.compute.x` and star imports from phantoms (#179).
- The next pin bump is harder than documented. The packaging test hard-codes `0.1.4`, the README bump steps omit the
  CLAUDE.md marker, and README "Limits (#131)" restates rt_dvh internals that no guard checks (#177).
- rt_dvh's README Planes row is wrong (it says "the gap to the previous contour"; the code groups against the first z
  of the plane, `compute.py` / `constants.py` `PLANE_TOL_MM`), and it omits the `sample_mm` floor and the histogram
  bin cap. Found in the spec review.
- Leftovers from the dvh_core removal (#180), and CI never checks golden bytes exactly (#181).
- rt_dvh test robustness (#5 CI env parsing, #6 nested skip check, #7 default-run test cost).

The users are the maintainers (the user and future sessions) bumping the rt_dvh pin. No clinical workflow changes.

## Constraints

- Safety: no numeric change. All golden files in both repos stay byte-identical; `tests/fixtures/dvh_golden/` must
  not appear in either diff, and none is edited by hand.
- PHI: none. Test data stays synthetic (`SYNTHETIC_` identifiers from rt_dvh phantoms). No FHIR surface.
- Both repos are public: no user-profile paths (py_o3 `test_repo_hygiene`) and no real exports.
- rt_dvh tags are never moved. v0.1.5 is a new annotated tag on the merge commit.
- Files are LF-only. Content with backslashes is written with Edit/Write, not heredocs
  ([[bash-tool-heredoc-collapses-backslashes-on-windows]]).
- Windows venvs go on local disk via `UV_PROJECT_ENVIRONMENT`.

## Decisions

- #179 helpers: make them public in rt_dvh (user). Rename `_new_dataset` to `new_dataset` and `_save` to
  `save_dataset`, with NumPy-style docstrings and no private aliases (user: "Rename + pin phantoms"). Every parameter
  of `new_dataset` after `path` is keyword-only (user).
- `rt_dvh.testing.phantoms` gets an `__all__` with exactly the names downstream uses: `RTSTRUCT_CLASS`,
  `RTDOSE_CLASS`, `RTPLAN_CLASS`, `PATIENT_ID`, `PATIENT_NAME`, `BuiltFile`, `ContourSpec`, `RoiSpec`, `new_dataset`,
  `save_dataset`, `plane_centers`, `polygon_contour`, `rect_xy`, `box_contours`, `ring_contours`, `sphere_contours`,
  `build_rtstruct`, `build_rtdose`, `field_dose`. rt_dvh's `tests/test_isolation.py` pins it the same way as
  `PUBLIC_API`.
- rt_dvh README: correct the Planes row to the code's rule and add a Limits section (`sample_mm` >= 0.05 mm, at most
  1e7 histogram bins, and the plane span bound). The CHANGELOG's Numeric changes section records it as a text
  correction with no number changed (user: "Fix rt_dvh README, then link").
- rt_dvh #5-#7 go into v0.1.5 (user).
- rt_dvh PR auto-merges when its review round is clean, then the annotated tag `v0.1.5` is pushed (user).
- py_o3 pins `rt_dvh@v0.1.5`, re-locks (uv.lock revision 2, small diff) and auto-merges when clean (user).
- #179 boundary: close all three blind spots (user), with these rules (user: "Use these rules"):
  - phantoms imports are checked against `phantoms.__all__`, so private names and star imports are rejected;
  - dunder attributes are always allowed;
  - only the first attribute after a name bound by `import rt_dvh [as x]` is checked, against `rt_dvh.__all__`;
  - after `import rt_dvh.testing.phantoms`, the chain `rt_dvh.testing.phantoms.<name>` is allowed when `<name>` is
    in `phantoms.__all__` or a dunder;
  - `importlib.import_module` / `__import__` with a string literal is allowed only for `rt_dvh` and
    `rt_dvh.testing.phantoms`;
  - non-literal arguments and `getattr(rt_dvh, "x")` are documented limits in the test's docstring.
- #177: the packaging test derives the expected version from `pinned_tag(<pyproject text>)`. The README bump steps
  name pyproject, README, the CLAUDE.md marker and `uv lock`. "Limits (#131)" becomes a link to rt_dvh's README at the
  pinned tag, and the pin guard also matches `rt_dvh/blob/vX.Y.Z` and `rt_dvh/tree/vX.Y.Z` (user).
- #178: closed as policy, no test (user). uv.lock pins the SHA for dev and CI, `uv sync --locked` catches lock drift,
  and rt_dvh forbids moving tags.
- #181: an informational exact-bytes step on the ubuntu py3.13 test job with `continue-on-error: true` (user).
  Byte-exactness is machine-dependent on GitHub runners, so the 64-ULP check stays the gate.

Rejected: copying the helpers into py_o3; renaming without pinning phantoms; keeping py_o3's Limits text; a whole-chain
attribute check; a network `git ls-remote` check or a SHA pin for #178; a required exact-bytes CI step; linking rt_dvh's
README at `main`.

## Acceptance criteria

### rt_dvh v0.1.5

1. `rt_dvh.testing.phantoms.__all__` equals the 19-name set above; `tests/test_isolation.py` asserts set equality and
   no duplicates, so adding or removing a name without updating the test fails.
2. Every name in `phantoms.__all__` resolves on the module; `_new_dataset` and `_save` no longer exist.
3. `new_dataset(path, *, sop_class, sop_uid, modality, patient_id, study_uid, series_uid)` and
   `save_dataset(ds, path)` exist; a test shows a positional call past `path` raises `TypeError`. The builders use them
   and phantom output is unchanged: the golden tests pass, also with `DVH_GOLDEN_EXACT=1` locally on Python 3.13.
4. #5: `read_tagged` treats `CI` as set only for `1`, `true` or `yes` (case-insensitive), through one helper that the
   existing missing-git/tag test also uses for its expectation. The test covers `CI` unset, `false`, `0`, `true`, `1`.
5. #6: the skip-shape check walks top-level `result` and nested `compute.result`, and derives the expected count from
   the mapped v0.1.3 data instead of hard-coding 5. Like the other split tests it skips locally without the tag and
   fails in CI.
6. #7: the default-run "never writes" check no longer re-runs the four builders. A module-scoped fixture records the
   corpus mtimes before the reproduction tests and asserts them unchanged after; the `regen_requested()` assert stays.
7. README: the Planes row states the first-z rule; a Limits section states the `sample_mm` floor, the bin cap and the
   plane span bound, with values matching `constants.py`.
8. rt_dvh CLAUDE.md "Hard constraints" mentions the phantoms `__all__` pin.
9. `__version__` is `0.1.5`, CHANGELOG has a 0.1.5 entry whose Numeric changes section says no number changes and
   names the README correction, and README's install line names v0.1.5. `uv run ruff check src tests` and
   `uv run pytest -q` pass, and CI is green.
10. After merge, the annotated tag `v0.1.5` points at the merge commit on `main` and is pushed (process step).

### py_o3

11. pyproject pins `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.5`; uv.lock resolves rt-dvh 0.1.5 at the
    v0.1.5 commit, and the lock diff touches only rt-dvh.
12. `tests/dicom_ingest_fixtures.py` imports `new_dataset` and `save_dataset` and calls `new_dataset` with keywords;
    no py_o3 file imports a private phantoms name.
13. The boundary check rejects (each a test snippet): `from rt_dvh.testing.phantoms import _new_dataset`,
    `from rt_dvh.testing.phantoms import *`, a phantoms name outside `phantoms.__all__`,
    `importlib.import_module("rt_dvh.compute")`, `__import__("rt_dvh.compute")`, `rt_dvh.compute.x` after
    `import rt_dvh`, `d.compute` after `import rt_dvh as d`, and `rt_dvh.testing.phantoms._save` after
    `import rt_dvh.testing.phantoms`. It accepts `rt_dvh.compute_dvh`, `rt_dvh.__all__`, `rt_dvh.__version__`,
    `rt_dvh.compute_dvh.__code__.co_filename`, `rt_dvh.testing.phantoms.__all__`,
    `rt_dvh.testing.phantoms.build_rtdose`, `importlib.import_module("rt_dvh")`, and an attribute on a name not bound
    to rt_dvh. All src/, scripts/ and tests/ files pass.
14. The old private-name accept snippet and `test_the_private_phantom_imports_are_what_makes_phantoms_special` are
    removed or inverted, and the module docstring describes the new rules and remaining limits.
15. The packaging test's name carries no version and asserts `rt_dvh.__version__` equals the pinned tag without its
    leading `v`, reading pyproject through the test's repo root; it passes with `PY_O3_PACKAGING_TEST=1`.
16. The pin guard also matches `rt_dvh/blob/vX.Y.Z` and `rt_dvh/tree/vX.Y.Z`; a red test shows a stale link fails.
17. README "Limits (#131)" is replaced by a link to rt_dvh's README at the pinned tag; the README bump steps name
    pyproject.toml, README, the CLAUDE.md `rt_dvh tag:` marker and `uv lock`. py_o3 CLAUDE.md's boundary and pin-guard
    descriptions match the new rules.
18. #180: `scripts/compare_eclipse_dvh.py` has no `sys.path` insert, no E402 noqa and no unused `Path` import, and
    `--help` exits 0; the duplicate `test_a_type_error_framed_in_rt_dvh_is_an_own_bug` is removed; the edited line in
    `docs/plans/dvh-library/findings.md` is restored to its pre-#176 text.
19. #181: `.github/workflows/ci.yml` adds a step to the test job,
    `if: matrix.os == 'ubuntu-24.04' && matrix.python == '3.13'`, running
    `uv run --locked --extra dev pytest -q tests/test_dvh_golden.py` with `DVH_GOLDEN_EXACT: "1"` and
    `continue-on-error: true`; the other steps and job names are unchanged.
20. All 5 py_o3 golden files are unchanged, the full suite passes after the last commit, ruff is clean, and CI is green.
21. Process: #177 and #179-#181 are closed by the merge; #178 is closed with the policy reasoning; rt_dvh #5-#7 are
    closed by the rt_dvh merge.

## Failure handling

- If rt_dvh v0.1.5's review is not clean, the run halts before tagging; py_o3 is not bumped.
- If a golden file changes in either repo, that is a numeric change: halt, do not regenerate.
- The informational exact step may fail on runner hardware; the result is recorded in the py_o3 PR body and
  findings.md, and is not a merge blocker.

## Delivery

rt_dvh PR, review, merge, tag v0.1.5, then the py_o3 PR (bump, boundary, docs, cleanups, CI), review, merge.
py_o3 #55, #129 and #148 stay open.
