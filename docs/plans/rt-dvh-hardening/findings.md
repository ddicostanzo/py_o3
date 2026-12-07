# Findings: rt_dvh v0.1.5 phantoms API and py_o3 boundary hardening

Shared notes for this run (append only). Spec: `docs/specs/2026-12-07-rt-dvh-hardening.md`. Plan: `plan.json` here.

## Summary

- rt_dvh (worktree `../rt_dvh-phantoms-public`, branch `feat/phantoms-public`): task-01 public, pinned phantoms API
  (`new_dataset` keyword-only after `path`, `save_dataset`, `__all__`); task-02 golden test hardening (#5-#7);
  task-03 README Planes correction + Limits section, v0.1.5 metadata; task-04 PR, review, merge, tag v0.1.5.
- py_o3 (`feat/rt-dvh-hardening`): task-05 pin v0.1.5 and public helpers; task-06 boundary rules; task-07 pin guard
  blob/tree + README link; task-08 #180 cleanups + informational exact-golden CI step; task-09 PR, review, merge.
- No numeric change. Golden JSON is never edited or regenerated in either repo.

## Guardrails

- Verify runs set `UV_PROJECT_ENVIRONMENT` to a local-disk venv (never on the U: share), and that path never appears
  in a committed file (py_o3 `test_repo_hygiene` rejects user-profile paths).
- LF-only. Write content with backslashes via Edit/Write, not heredocs; check for CR after scripted writes.
- Synthetic test data only.

## task-01

- rt_dvh `feat/phantoms-public` commit b43efd2: `_new_dataset` -> `new_dataset(path, *, sop_class, sop_uid, modality,
  patient_id, study_uid, series_uid)`, `_save` -> `save_dataset(ds, path)`, both with NumPy-style docstrings; phantoms
  `__all__` has the 19 names; both builders call `new_dataset` with keywords. No private aliases. Nothing else in the
  rt_dvh worktree referenced the old names.
- Tests (tests/test_isolation.py): `PHANTOMS_API`, `test_phantoms_api_is_pinned` (set equality + length),
  `test_every_phantoms_export_resolves_and_the_private_helpers_are_gone`,
  `test_new_dataset_takes_only_the_path_positionally`. RED seen first (3 failed, 42 passed), GREEN after.
- Verify: ruff clean; `pytest -q` 442 passed; `DVH_GOLDEN_EXACT=1 uv run -p 3.13 pytest tests/test_golden_core.py`
  13 passed. No change under tests/fixtures/dvh_golden/, no uv.lock change.
- Gotcha: the user-level pre-commit hook (phi-guard) flags file-name literals with the DICOM extension even in tests
  with synthetic data (and in docs that quote one). The new test uses extensionless names (`"rd"`), as the other
  rt_dvh tests do. Expect the same in new py_o3 code or notes.
- CLAUDE.md 'Hard constraints' gained a bullet pinning the phantoms `__all__` via `PHANTOMS_API`.

## task-08

- Done (commit on feat/task-08-rt-dvh-hardening): #180 leftovers removed (sys.path insert, E402 noqa, Path import in scripts/compare_eclipse_dvh.py; duplicate test_a_type_error_framed_in_rt_dvh_is_an_own_bug), findings.md line restored to its b3c13fa~1 text, #181 informational byte-exact golden step added to ci.yml.
- Gotcha: the step name `Golden tests, byte-exact (informational, #181)` must be double-quoted in YAML. Unquoted, ` #181)` starts a comment and the name is truncated to `Golden tests, byte-exact (informational,`. The name string itself is unchanged.
- The `test` job has no `name:` on other steps, so the new step is the only named step. No job names changed.
- Full suite: 2886 passed, 60 skipped. ruff clean. uv.lock unchanged.

## review-group-1

- task-01, task-08: no BLOCKING, no WARNING. NOTEs: rt_dvh v0.1.5 metadata belongs to task-03; the rt_dvh merge commit subject must follow `feat: ... (#N); v0.1.5`; the rt_dvh CLAUDE.md phantoms bullet becomes true once task-05/06 land.

## task-02

- rt_dvh `feat/phantoms-public`, tests only (tests/test_golden_split.py, tests/test_golden_core.py); golden JSON and uv.lock untouched.
- #5: `ci_requested()` (CI stripped, lowercased, in 1/true/yes) is used by `read_tagged` and by the missing-git/tag test for its expectation; the test is parametrized over CI unset/false/0/true/1; table test of the helper added. RED first: CI=false and CI=0 failed (4 tests) instead of skipping.
- #6: skip-shape test walks `result` and nested `compute.result`; expected count is the number of `skip_reason` keys in the raw v0.1.3 compute_slot.json via read_tagged (5 top-level + 2 nested = 7). The old top-level-only walk gave 5, so it disagreed with 7.
- #7: `test_default_run_never_writes` removed; module-scoped, non-autouse fixture `corpus_mtimes_unchanged` (st_mtime_ns of every file in GOLDEN_DIR, asserted at teardown, skipped when regen_requested()) is requested only by `test_golden_corpus_is_reproduced_exactly`. The existing `test_regen_flag_is_read_from_the_environment` keeps the regen_requested() False assert. Proven red by a scratch os.utime in the test (teardown ERROR on the last test of the module), reverted.
- Gotcha: a teardown failure surfaces as an ERROR on the last test in the module, not on the reproduction test.
- Gotcha: star-importing from tests.test_golden_split skips underscore-prefixed helpers.
- Verify: ruff clean; pytest -q 456 passed; DVH_GOLDEN_EXACT=1 core+split 40 passed; CI=true split 28 passed.

## review-group-2

- task-02: no BLOCKING. WARNING (deferred): test_golden_core.py:71 mtime fixture re-stats only files present at setup, so a newly created golden file is not detected; re-list GOLDEN_DIR at teardown. NOTE: name the changed files in the assert message.

## task-03

- rt_dvh `feat/phantoms-public`: README Planes row now states the code's rule (new plane when a contour's z is more than `plane_tol_mm` above the plane's first z; no plane spans more than `plane_tol_mm`); new `## Limits` section (anchor #limits) with sample_mm >= 0.05, 1e7 histogram bins, plane span, and the 1000 mm contour extent; `__version__` 0.1.5, README install line @v0.1.5; CHANGELOG 0.1.5 entry with Numeric changes (none; Planes text correction).
- Values verified by reading constants.py (_MIN_SAMPLE_MM, _MAX_HIST_BINS, PLANE_TOL_MM, _MAX_EXTENT_MM), compute.py (_group_planes, compute_dvh checks) and accumulator.py.
- uv.lock records no project version (editable source), so it did not change. No change under tests/fixtures/dvh_golden/.
- Verify: ruff clean; pytest -q 456 passed.

## review-group-3

- task-03: no BLOCKING. Fixed before tagging (docs are immutable at the tag): Limits intro said plane span raises (it is a grouping result), extent row now notes skipped structures, CHANGELOG #7 wording ("opt-in" was wrong). NOTE (not fixed): Histogram row omits the bin_width 1/n cGy and positive max_dose_cgy checks.

## task-04

- rt_dvh PR #8 squash-merged as 21e2215 ("feat: public, pinned phantoms API; README Limits; golden test hardening (#5-#7) (#8); v0.1.5"); annotated tag v0.1.5 -> 21e2215 pushed. CI 6/6 green. Review round: no BLOCKING; spec axis all MET. Deferred filed: rt_dvh #9, #10. rt_dvh #5-#7 closed.

## task-05

- py_o3 `feat/task-05-rt-dvh-hardening`: pin rt_dvh@v0.1.5 (uv.lock: 3 lines, only the rt-dvh entries + requires-dist rev, revision = 2, commit 21e2215); fixtures import `new_dataset` (keyword call) and `save_dataset`; boundary test `test_the_private_phantom_imports_are_what_makes_phantoms_special` inverted to `test_fixtures_import_no_private_phantom_names` (AST: no `_`-prefixed name imported from phantoms, public names present); packaging test renamed `test_installed_venv_has_the_pinned_rt_dvh`, expected version derived from `pinned_tag(pyproject)` minus `v`; README `rt_dvh@` and CLAUDE.md marker -> v0.1.5.
- Left for task-06: the accept snippet `from rt_dvh.testing.phantoms import _new_dataset, _save` in test_boundary_check_accepts (still passes under the current rules, so no conflict), and the boundary module docstring still says private phantom names are allowed (the new rules land in task-06). Only the stale claim that fixtures use `_new_dataset`/`_save` was removed from the docstring.
- RED: collection errors in 6 modules (ImportError `_new_dataset`) and test_rt_dvh_pin_docs failed (README v0.1.4 vs pin v0.1.5).
- Verify (Python 3.13.4, local-disk venv): ruff clean; full suite 2886 passed, 60 skipped; PY_O3_PACKAGING_TEST=1 test_installed_entry_point 10 passed; test_dvh_golden 17 passed, also with DVH_GOLDEN_EXACT=1; no change under tests/fixtures/dvh_golden/.

## review-group-5

- task-05: no BLOCKING. WARNING fixed: findings.md recorded a user-profile venv path (public repo); replaced. Notes for task-06: old private-name accept snippet and docstring rules; p._save via module alias.

## task-06

- py_o3 `feat/task-06-rt-dvh-hardening`: `boundary_violations(source, public=None, phantoms=None)` now checks (a) `from rt_dvh.testing.phantoms import X` against `phantoms.__all__` (star and private names rejected; `phantoms` injectable like `public`), (b) the first attribute after a name bound to rt_dvh (`import rt_dvh [as d]`, `import rt_dvh.testing.phantoms` binds `rt_dvh`, `... as ph` binds the phantoms module; dunders pass; chain `rt_dvh.testing.phantoms.<name>` checked against phantoms.__all__; other `rt_dvh.testing.<x>` rejected), (c) string-literal `importlib.import_module` / `import_module` (from-import and `import importlib as il` forms) / `__import__` targets that are rt_dvh-ish must be `rt_dvh` or `rt_dvh.testing.phantoms`. Messages keep `line N: ...`.
- Bindings are collected per file, not per scope; the `rt_dvh.testing` / `rt_dvh.testing.phantoms` prefix is allowed whenever `rt_dvh` is bound (even by plain `import rt_dvh`), and a bare use of the phantoms module as a value is not flagged. Documented limits in the docstring: non-literal and relative `import_module` args, `getattr(rt_dvh, "x")`, `import_module` under an untracked name (`f = importlib.import_module`), aliasing (`m = rt_dvh`).
- Removed the accept snippet `from rt_dvh.testing.phantoms import _new_dataset, _save` (now a reject); `test_fixtures_import_no_private_phantom_names` kept. The test module imports the phantoms as `import rt_dvh.testing.phantoms as phantoms_module` (the scan flags `from rt_dvh.testing import phantoms`). No repo file under src/, scripts/ or tests/ was flagged by the new rules.
- CLAUDE.md: test_rt_dvh_boundary.py tree entry and the adapter paragraph updated to the new rules.
- RED: 24 new/changed rejects and 3 new helper tests failed against the old check (all accept snippets already passed). GREEN: test_rt_dvh_boundary.py 240 passed.
- Verify (Python 3.13.4, local-disk venv): ruff clean; full suite 2932 passed, 60 skipped; uv.lock unchanged.

## review-group-6

- task-06: no BLOCKING. Deferred: __import__ fromlist entries unchecked and not listed as a limit; importlib.__import__ attribute form untracked; docstring could say `from rt_dvh import __version__` is rejected (dunder rule covers attributes only).

## task-07

- tests/test_rt_dvh_pin_docs.py: DOC_REF_RES gained `rt_dvh/blob/(vX.Y.Z)` and `rt_dvh/tree/(vX.Y.Z)`; module docstring lists the four accepted forms. Four new unit tests (stale blob, stale tree, matching blob and tree, blob link alone names the tag); red before the patterns (4 failed), green after (12 passed in the file).
- README "Limits (#131)" bullets replaced by one sentence linking rt_dvh's README at v0.1.5 (`#limits`); bump steps now name pyproject.toml, README (`rt_dvh@vX.Y.Z` and the Limits link), the CLAUDE.md `rt_dvh tag:` marker, `uv lock` (revision 2).
- CLAUDE.md: test-tree entry, the pin-guard paragraph and bump step (2)/(3) list the blob/tree forms and the revision.
- Verification: ruff clean; full suite 2936 passed, 60 skipped; test_rt_dvh_pin_docs.py and test_repo_hygiene.py pass; uv.lock untouched.
- Note: the spec's `Limits (#131)` mentions remain only in docs/specs and docs/plans, which the pin guard does not scan.

## review-group-7

- task-07: no BLOCKING, no WARNING. NOTEs: blob/tree patterns not owner-anchored and no boundary after the version (v0.1.5-rc1 would match v0.1.5); the "names no rt_dvh tag" message lists only the two old forms.

## verify

- Integration branch: ruff clean; full suite 2936 passed, 60 skipped; DVH_GOLDEN_EXACT=1 golden 17 passed; PY_O3_PACKAGING_TEST=1 10 passed; uv sync --locked OK.
