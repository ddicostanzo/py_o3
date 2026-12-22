# Findings: 265-deferred-findings

Spec: `docs/specs/2026-12-21-265-deferred-findings.md` (REVIEWED). Plan: `docs/plans/265-deferred-findings/plan.json`.

## Summary

Seven deferred findings from PR #264 (issue #265), in five parallel tasks plus a verification task:

- task-01: `_check_flags` (src/migrations/mssql_script.py): two messages (missing `include_lookup` keeps today's text;
  present but malformed gets `build flags '<flags>' are not canonical (use api.workflow.canonical_build_flags)`),
  empty segments refused, presence on stripped tokens; README pinned.
- task-02: tests/test_dicom_ingest_cli.py: shared-string-code abort pinned (byte-patched schema copy, `Patient_MRN`
  -> `RTTreatedPlanDetailsXRT_DeliveryDevice`); the exc_info test parametrized over the O3Unreachable branch.
- task-03: tests/aria_load/test_maps.py: `_functions_of` returns all FunctionDef/AsyncFunctionDef nodes;
  `_the_function` fails on ambiguity.
- task-04: tests/test_container_test_names.py: module-only patch target resolves without import.
- task-05: tests/test_repo_hygiene.py + tests/test_workflow.py: dict-key flag spelling; scan of tracked files only.
- task-06: full suite, utf8=0 run, lint.

## Pre-execution facts

- Baseline on `d729a13`: 5676 passed, 110 skipped (container and POSIX-only tests), 8m25s.
- Spike (2026-12-22): patching `"StringCode": "Patient_MRN"` (exactly one occurrence) to
  `RTTreatedPlanDetailsXRT_DeliveryDevice` in a copy of `O3_20261106_Fixed.json`, then
  `ingest_cli.main([<empty dir>, "--template", "Default", "--dry-run"])` with `coded_values.O3_SCHEMA_PATH` pointed at
  it and the cache cleared: exit 2, stderr `Error: ingest failed (ValueError)\n`, stdout empty, `discover` not called,
  nothing logged.

## Guardrails

- Venv per task worktree: `UV_PROJECT_ENVIRONMENT=D:/DevCache/venvs/py_o3-265-<task-id>`. Never name user-profile
  paths in tracked files.
- Stage files by name (never `git add -A`); stage new files before a verification run.
- SYNTHETIC_/FAKE_ test data only. Never edit DDL goldens, decisions fixtures or `src/Resources/*.json`.
- Do not pass `include_lookup=True` (or the CLI flag) in new tests: the hygiene scan refuses it outside
  `DEPRECATION_TESTS`.

## task-04

- Files changed: `tests/test_container_test_names.py` only (plus this section).
- `_patch_problems` returns `[]` first for a string target that is itself a src module (`_is_src_module(target)`),
  before the split, import or `hasattr`. The module docstring names the form. Added `import sys` for the self-test.
- Self-tests (in `TestPatchTargets`): the module-only target with `sql.o3_probes` made absent through
  `monkeypatch.delitem(sys.modules, ..., raising=False)` and `monkeypatch.delattr(sql, ..., raising=False)`, asserting
  `[]` and that it is still not in `sys.modules`; `sql.o3_probes.GONE` and `sql.no_such_module` are separate tests
  (message `sql has no no_such_module`).
- TDD: the module-only test failed first (`sql has no o3_probes`), passed after the early return.
- Verify: container-names and hygiene tests ran (59 passed, no skips under `-rs`); ruff clean.
- Gotcha: the module skips without pyodbc; the venv has it, so check `-rs` shows no skip.

## task-03

- Files changed: `tests/aria_load/test_maps.py` (only).
- `_functions_of` now returns a list of every `FunctionDef` / `AsyncFunctionDef` node in `ast.walk` order (it was a
  name-keyed dict, so a second same-name def silently replaced the first). `_returned_literals` accepts both node types.
  `_unlisted_literal_functions` iterates the nodes, so two unlisted same-name defs give `["dup", "dup"]`.
- New `_the_function(functions, name)`: exactly one def or `pytest.fail` (message names the function and the count).
  The two by-name lookups (`test_rules_functions_return_no_literal_that_is_not_listed`, the NOT_CODED
  "really return literals" test) go through it; `test_rules_literals_resolve` and the allowlist-shape test do not look
  functions up by name.
- Seven self-tests added to `TestCodedValuesResolve`; confirmed red (NameError / wrong shape) before the helper change.
- Per the spec decision, the unlisted-function guard does not itself catch a duplicate of a listed name; only the
  lookup helper does.
- Gotcha: `pytest.fail.Exception` is the exception class to use in `pytest.raises` for `pytest.fail`.
- Verified: `tests/aria_load/` + `tests/test_repo_hygiene.py`: 2711 passed, 2 skipped; `ruff check .` clean.

## task-01

Files: src/migrations/mssql_script.py, src/Resources/migrations/README.md, tests/test_migration_script.py.

- `_check_flags`: presence test on stripped tokens of the raw split (missing include_lookup keeps the old text);
  otherwise `build_flags != ",".join(sorted(set(names)))` or an unknown name gives the new text without the
  "include_lookup is required" clause. `names` stays the raw non-empty segments.
- README quotes both messages; a test checks them (whitespace-collapsed, utf-8).
- Gotcha: the repo is LF (`* text=auto eol=lf`, `src/Resources/**` is `-text`); a Python text-mode rewrite on Windows
  writes CRLF and makes the whole-file diff. Rewrote edited files with LF (sed `s/\r$//`) before staging.

## task-02

- Files: `tests/test_dicom_ingest_cli.py` only (no src change). New class `TestSharedStringCode` (dry run with
  `no_db`, write run with `fake_db`); `test_the_message_is_printed_outside_the_except_block` parametrized over
  `create_error`, the connection factory (`fail_from = 1`) and `cursor_error`.
- Decisions: the byte-patched schema copy lives in tmp_path (fixture `shared_code_schema`); the fixture clears
  `coded_values.standard_value_codes`'s cache before and after, and `monkeypatch` restores `O3_SCHEMA_PATH`. The
  packaged file is read only. Only `coded_values` was added to the module's `dicom_ingest` import.
- RED: without the `O3_SCHEMA_PATH` patch both tests fail with "discover ran" (no abort); a wrong expected class name
  (`KeyError`) fails both.
- Gotchas: `tests/test_dicom_coded_values.py` does not exist; the whole `tests/test_dicom_*.py` set passes (528), so
  the cache clearing does not leak.

## task-05

Files: `tests/test_repo_hygiene.py`, `tests/test_workflow.py`.

- `_FLAG_PATTERN` = the CLI option, or `include_lookup`, an optional quote, optional spaces, `:` or `=`, optional spaces,
  `True` (literals built from pieces). No word boundary, so `no_include_lookup=True` still matches as before.
  `test_workflow.py::TestCanonicalBuildFlags::test_subsets` passes `False` in the case that passed `True`.
- `_tracked_test_paths()` (`git ls-files -z -- tests`, `check=True`, env without GIT_DIR / GIT_INDEX_FILE /
  GIT_WORK_TREE, UTF-8 decode, empty entries dropped, `tests/` stripped). `_scan_tests(root, rels)` is pure.
- The git `skipif` is now one module constant, `_GIT_CHECKOUT`, defined above the first class and used by the three
  sibling git tests and the new ones (same condition as before).
- Gotcha: the real scan reads the working-tree content of tracked files only; a new test file is checked after `git add`.
- Verified: `pytest -rs` on test_repo_hygiene.py and test_workflow.py: 67 passed, none skipped; `-X utf8=0` run passes;
  ruff clean.

## task-06

- On `3eb37d2`: no `??` under tests/ or src/; no change to tests/fixtures or src/Resources JSON; `ruff check .` clean;
  `compileall -q src` ok; `pytest -rs`: 5697 passed, 110 skipped (container, POSIX-only, packaging, symlink/FIFO; no
  skip from test_container_test_names or the hygiene git tests); `PYTHONUTF8=0 ... -X utf8=0 -m pytest`: 5697 passed,
  110 skipped.

## review-group-1 (task-01..05; ffdc39b..3eb37d2)

Fresh-context Opus. Every criterion met (read and run); no new test is vacuous. No BLOCKING, no WARNING. NOTEs:
- N1 `tests/test_repo_hygiene.py`: `_FLAG_PATTERN` has no word boundaries (over-matches only; the spec allows it).
- N2 `src/Resources/migrations/README.md`: says "trimming spaces"; `strip()` trims all whitespace.
- N3 `tests/test_container_test_names.py`: `is_file()` is case-insensitive on Windows, so `sql.O3_probes` passes
  locally (Linux CI reports it); an empty-segment target (`sql..o3_probes`) returns `[]`.
- N4 `tests/test_repo_hygiene.py`: the env test sets GIT_DIR and GIT_INDEX_FILE, not GIT_WORK_TREE.
- N5 `tests/aria_load/test_maps.py`: `_the_function` has no return annotation; its message says "in rules.py" for
  synthetic sources too.
- N6 findings.md: no blank line before some task headings (fixed with this section).
- N7 `tests/test_dicom_ingest_cli.py`: the cause is pinned only indirectly (the fixture could assert the resolver
  raises "not unique").

## review-loop-pass-1 (PR #267)

- `/code-review high 267`: no important findings. Spec axis (fresh Opus): every criterion met, no BLOCKING or WARNING.
- Trivial, fixed in `fix(review)`: N2 (README "trimming whitespace"), N4 (env test also sets GIT_WORK_TREE), N5
  (`_the_function` return annotation; message no longer says "in rules.py"). N6 fixed earlier.
- Deferred to #268: N1 (regex word boundaries), N3 (case-insensitive / empty-segment module targets), N7 (assert the
  shared-code refusal in the fixture).
- No BLOCKING fix, so no verification pass. The pre-push gate ran the full suite on the merged head `bf6a0ed`.
