# #265: PR #264 deferred findings

Status: REVIEWED (stress-test rounds 1-2 and the advisor review applied; every judgment call decided by the user,
2026-12-22)

- Date: 2026-12-21. Branch: `feat/265-deferred-findings` (worktree `../py_o3-265-deferred-findings`).
- Issue: #265 ("PR #264: deferred findings", label `hardening`); this PR closes it.
- Source of the findings: `docs/plans/coded-hardening-258-pr2/findings.md`, sections `## review-*`. The previous spec is
  `docs/specs/2026-12-21-coded-hardening-258-pr2.md`.

## Background

PR #264 (#258 PR 2 and #262) merged as `94973a1` after a clean `/code-review` round. That round left seven findings
that block nothing. One is a message that misleads, one is a behaviour that no test pins, and five are gaps in test
helpers. The user chose to clear them in one batch PR first, and to do the #34 (`value_remaps`) re-scope afterwards as
a separate step.

## Problem

1. **`_check_flags` names the wrong cause.** `src/migrations/mssql_script.py` `_check_flags` raises one message for
   every failure: `build flags '<flags>' are not canonical: include_lookup is required (use
   api.workflow.canonical_build_flags)`. A string that holds `include_lookup` but is unsorted, repeated or has an
   unknown name (`include_lookup,bogus`) is still told that `include_lookup` is required, which sends the caller after
   the wrong fix. Separately, it drops empty segments (`names = [n for n in ... if n]`), so `include_lookup,`,
   `,include_lookup` and `include_lookup,,phi_allowed` pass, although `canonical_build_flags` cannot produce them;
   `adopt_build_flags_script("include_lookup,")` would record `'include_lookup,'` as the `BuildFlags` DEFAULT (it fails
   closed later, at the version guard). Found by the spec stress test, pre-existing.
2. **No CLI test pins the ingest abort on a shared string code.** `StandardValueCodes` refuses a model in which a coded
   attribute shares its string code with another attribute (`ValueError`, #264). In ingest-dicom the first resolver use
   is `coded_values.load_delivery_device_map` -> `code_for`, which catches only `UnknownStandardValue`. The plain
   `ValueError` reaches `main`, which prints `Error: ingest failed (ValueError)` and exits 2, dry runs included. Nothing
   pins that.
3. **The "printed outside the except" test covers one path.**
   `tests/test_dicom_ingest_cli.py::TestO3ConnectionFailure::test_the_message_is_printed_outside_the_except_block`
   checks that `sys.exc_info()` is empty when `refusal` runs only for the `create_connection` failure. The
   `except O3Unreachable` branch (the connection factory raising, `cursor()` raising) is not covered.
4. **`_functions_of` collapses names and skips async.** `tests/aria_load/test_maps.py` `_functions_of` returns a dict
   keyed by name, so of two functions with one name only the last is checked, and it skips `ast.AsyncFunctionDef`. A
   literal-returning function can hide behind a same-name one.
5. **`_patch_problems` misreads a module-only target.** In `tests/test_container_test_names.py`, a patch target that
   names only a module (`mock.patch("sql.o3_probes")`) is checked as `hasattr(sql, "o3_probes")`. That fails when the
   submodule has not been imported yet, so a correct target can be reported.
6. **The deprecated-flag regex misses the dict-key spelling.** `tests/test_repo_hygiene.py` `_FLAG_PATTERN` matches the
   CLI option and the keyword `include_lookup=True`, not `{"include_lookup": True}` (`tests/test_workflow.py:411`, in
   `TestCanonicalBuildFlags::test_subsets`).
7. **`_scan_tests` reads untracked files.** It walks `tests/` on disk, so a local scratch file under `tests/` that names
   the flag fails the suite on that machine only.

## Constraints

- Safety class: not applicable. No clinical output, DDL, migration SQL or written value changes. Item 1 changes the text
  of an exception that refuses to generate a script, and refuses one more kind of string (empty segments), which
  `canonical_build_flags` never produces; no canonical string changes outcome.
- PHI: none. No new output. Tests use `SYNTHETIC_` / `FAKE_` data only. The item 2 test asserts that the stderr line
  carries the exception class name only.
- FHIR: not applicable.
- The DDL SHA-256, the DDL goldens and the decisions fixtures do not change.
- The suite must pass under `PYTHONUTF8=0 uv run --extra dev python -X utf8=0 -m pytest` as well as the normal run.

## Premises (confirmed)

- All seven items go in one batch PR (user, after the handoff's first ask).
- Item 2 pins today's behaviour; the generic `ingest failed (ValueError)` line is acceptable (user).
- The #34 re-scope is out of this PR (user).

## Decisions

- **Item 1: two messages** (user). When `include_lookup` is missing, keep today's text exactly: `build flags '<flags>'
  are not canonical: include_lookup is required (use api.workflow.canonical_build_flags)`. When it is present but the
  string is unsorted, repeated, holds an unknown name or has an empty segment: `build flags '<flags>' are not canonical
  (use api.workflow.canonical_build_flags)`. When both apply, the missing-`include_lookup` text wins.
  - **Empty segments are refused** (user, after the stress test): the string must equal `",".join(sorted(set(names)))`
    as well as the existing conditions. The empty string stays a missing-`include_lookup` failure.
  - **Presence is tested on stripped tokens** (user, after the advisor review): `include_lookup` counts as present when
    a token equals it after stripping whitespace, so `clean, include_lookup` gets the "not canonical (use ...)" text.
    It is still refused: the canonical comparison uses the raw string. Only the presence test strips:
    `names = [n for n in build_flags.split(",") if n]` stays raw for the `_FLAG_NAMES` membership test and for the
    join, and the join is compared with the raw `build_flags`.
  - To update: the `_check_flags` docstring ("One message covers both failure kinds"), the `TestCheckFlags` class
    docstring, `TestCheckFlags::test_the_other_failure_kinds_have_the_same_message` (it pins the old text for the
    malformed inputs and is rewritten for the new one), the `Raises` lines of `migration_script`,
    `lookup_refresh_script` and `adopt_build_flags_script`, and the migrations README. The `match="not canonical"`
    tests in `tests/test_migration_script.py` keep passing unchanged.
  - Rejected: one message per failure kind (more pinned strings for no extra help, since the canonical form is one
    call away).
- **Item 2: test only** (user). A CLI test builds the refusal for real: a copy of the packaged schema in `tmp_path` in
  which a plain attribute takes the Delivery Device attribute's string code (`RTTreatedPlanDetailsXRT_DeliveryDevice`),
  with `coded_values.O3_SCHEMA_PATH` pointed at it and a fixture that clears the `standard_value_codes` cache before
  and after. The copy is made with `read_bytes().replace(...)` on the plain attribute's `"StringCode": "..."` bytes
  (asserting exactly one replacement and that the chosen attribute has no standard values), never a JSON round trip:
  the file's literal `\u002B` escapes would decode and the `(+ Other)` cleanup would no longer apply. Written as
  bytes, so `-X utf8=0` is safe. Spiked on 2026-12-22: the first plain attribute's `"StringCode"` bytes occur exactly
  once, and the patched copy makes `StandardValueCodes(O3DataModel(copy, clean=True))` raise `ValueError` ("Attribute
  string code RTTreatedPlanDetailsXRT_DeliveryDevice is not unique in the model"). Nothing before `load_delivery_device_map` reads the schema (`_validate_template`,
  `configure_pydicom`). Rejected: a dedicated abort message (a code change for a state only a broken packaged schema
  can reach).
- **Item 3:** parametrize the test over the three failures: `create_error`, `fail_from = 1` and `cursor_error`.
- **Item 4: fail on ambiguity** (user). `_functions_of` returns a list of `FunctionDef` and `AsyncFunctionDef` nodes in
  `ast.walk` order. `_unlisted_literal_functions` checks every node, so two unlisted same-name defs are both
  reported. A new helper, `_the_function(functions, name)`, returns the one def with that name and fails naming the
  function on zero or two or more; every lookup by name (the `RULES_LITERALS` and `NOT_CODED_FUNCTIONS` tests) goes
  through it, which is where a duplicate of a listed or allowed name is caught (user: lookup helper only, not also in
  the guard).
- **Item 5:** when the whole target is itself a src module, `_patch_problems` reports nothing for it. The module
  docstring says so. The "module not imported" self-test and the `GONE` self-test are separate tests, so the second
  does not re-import a module the first patched out. The absent state is made with
  `monkeypatch.delitem(sys.modules, "sql.o3_probes", raising=False)` and
  `monkeypatch.delattr(sql, "o3_probes", raising=False)` (never a bare `del`). The module skips without pyodbc, so
  verification confirms these tests ran rather than skipped (`-rs`).
- **Item 6: widen the regex, switch the case to `False`** (user). `_FLAG_PATTERN` also matches the dict-key spelling
  (`include_lookup`, an optional closing quote, optional spaces, `:` or `=`, optional spaces, `True`), still built from
  pieces so the file does not match itself. The `test_workflow.py:411` case passes `False`, which still proves the
  argument is ignored. The new self-test strings are built from pieces too, because the scan reads
  `test_repo_hygiene.py` itself. Rejected: allowlisting `test_subsets` in `DEPRECATION_TESTS`.
- **Item 7: tracked files only** (user). Split in two:
  - `_tracked_test_paths()` runs `git ls-files -z -- tests` from the repo root (`check=True`), decodes stdout as
    UTF-8 explicitly (never the locale, which `-X utf8=0` would use), and returns the paths relative to `tests/`
    (prefix stripped), which is what `_flag_violations` and the `DEPRECATION_TESTS` keys expect.
    Empty entries (the trailing NUL of `-z` output) are dropped. The subprocess env drops `GIT_DIR`, `GIT_INDEX_FILE`
    and `GIT_WORK_TREE`, so an outer hook cannot point it at another repository's index.
  - `_scan_tests(root, rels)` is pure: it reads only the listed paths under `root`, skips any path that is not a
    regular file (`(root / rel).is_file()` false), and keeps skipping `__pycache__` and NUL-containing files. The
    existing `tmp_path` self-test passes an explicit list that includes its `__pycache__/a.py` and `sub/blob.bin`, so
    those skip branches stay exercised; no self-test needs a git repository or a git write.
  - The real-repo test calls `_scan_tests(TESTS, _tracked_test_paths())`. It and the `_tracked_test_paths` test carry
    the same `skipif` as the sibling git tests (no `git` on PATH, or no `.git`): outside a checkout the scan is now
    skipped (user); CI always has a checkout.
  - A new test file is checked once it is tracked (vault: [[git-ls-files-tests-miss-new-files-before-git-add]]): it is
    seen after `git add`, and CI sees it once committed. The repo has no commit hook. The `git` call is read-only, so
    a run with `GIT_DIR` / `GIT_INDEX_FILE` exported (vault: [[tests-driving-git-inherit-hook-git-dir]]) changes
    nothing.

## Acceptance criteria

1. `_check_flags` on `"include_lookup,bogus"`, `"phi_allowed,include_lookup"`, `"include_lookup,include_lookup"`,
   `"include_lookup,"`, `",include_lookup"`, `"include_lookup,,phi_allowed"`, `"clean, include_lookup"` and
   `" include_lookup"` raises `ValueError` whose text equals
   `build flags '<flags>' are not canonical (use api.workflow.canonical_build_flags)` and does not contain
   `include_lookup is required`. `adopt_build_flags_script("include_lookup,")` raises the same.
2. `_check_flags` on `""`, `"phi_allowed"`, `"include_patient_hash,phi_allowed"`, `"clean"`, `"phi_allowed,bogus"` and
   `"phi_allowed,"` (missing, alone or with a malformed string) raises with today's exact text, `... are not canonical:
   include_lookup is required (use api.workflow.canonical_build_flags)`.
3. Every output of `canonical_build_flags` (all 8 combinations of its three optional flags) passes;
   `migration_script`, `lookup_refresh_script` and `adopt_build_flags_script` still refuse a string without
   `include_lookup` with the "required" text, and the flag check still runs before the "differ" check.
4. `src/Resources/migrations/README.md` quotes both messages and says which applies when. A test pins it: for the
   samples `"phi_allowed"` and `"include_lookup,bogus"`, `str(err).replace(repr(sample), "'<flags>'")` is contained in
   the README text read with `encoding="utf-8"` and whitespace-collapsed (`" ".join(text.split())`), so a line wrap
   does not break it.
5. A test runs `ingest-dicom` against the shared-code schema, as a dry run and as a write run with the fake database.
   Each exits 2 with stderr exactly `Error: ingest failed (ValueError)`, no `Traceback`, and no string code or value
   name from the exception message in stdout, stderr or the log. `discover` never runs, and the write run opens no
   connection (`fake_db.conns == []`). A fixture clears the `standard_value_codes` cache before and after the test.
6. The "printed outside the except" test runs for `create_connection`, the factory and `cursor()` failures, and
   `sys.exc_info()` is `(None, None, None)` inside `refusal` each time.
7. `_functions_of` returns two nodes for two same-name functions and includes an `async def`. Self-tests on synthetic
   source: `_unlisted_literal_functions` reports an unlisted literal-returning `async def`, and reports both of two
   unlisted literal-returning same-name defs; `_the_function` fails naming the function for two `vital_status` defs
   and for a missing name, and returns the def when there is one. The `RULES_LITERALS` and `NOT_CODED_FUNCTIONS`
   tests look their functions up through `_the_function`.
8. `unresolved_names` reports nothing for `mock.patch("sql.o3_probes")` even when `sql.o3_probes` is absent from
   `sys.modules` and from the `sql` package's attributes, and `sql.o3_probes` is still absent from `sys.modules`
   afterwards (the check imports nothing for it). In separate tests, a missing name under a module
   (`mock.patch("sql.o3_probes.GONE")`) and a module-shaped target that does not exist
   (`mock.patch("sql.no_such_module")`) are still reported.
9. `_FLAG_PATTERN` matches `{"include_lookup": True}`, `{'include_lookup': True}`, `include_lookup = True` and the two
   spellings it matched before; it does not match `include_lookup=False`, `{"include_lookup": False}`, a bare
   `include_lookup` or `no_include_lookup`. `tests/test_workflow.py` passes `False` in that case, and the full scan
   finds no violation.
10. `_scan_tests(root, rels)` reads only the paths in `rels`: a file on disk under `root` that names the flag but is not
    listed is not reported, and a listed path missing on disk is skipped. `_tracked_test_paths()` returns
    tests/-relative POSIX paths that include `test_repo_hygiene.py` and `aria_load/test_maps.py` and no path starting
    with `tests/`; the real-repo scan over them finds no violation.
11. `uv run --extra dev pytest`, the `PYTHONUTF8=0 ... -X utf8=0` run and `uv run --extra dev ruff check .` pass.

## Failure handling

- Item 1: both messages are raised before any script text is built, as today.
- Item 2: the run aborts before discovery and before any connection; the line names the exception class only.
- Item 7: with no `git` or no `.git`, the scan tests skip like the sibling git tests (user); when `git` runs and fails,
  the test fails (`check=True`).

## Delivery and validation

- One PR to `master` through `/dev`, full autonomy (user): PR, one `/code-review` round, auto-merge on a clean review,
  close #265.
- No container test changes, so the `integration` label is not needed.

## Out of scope

- #34 (`value_remaps` re-scope): next, as a separate step.
- Multi-value coded attributes (no issue filed).
- `include_lookup=<variable>` spellings in tests (`tests/test_coded_foreign_keys.py`): those are deprecation tests that
  pass `True` and `False` through a parameter, which the line regex cannot see.
