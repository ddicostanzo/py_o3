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
