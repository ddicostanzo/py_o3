# Findings: #258 PR 2 + #262 (coded-column hardening, deferred findings)

- Spec: `docs/specs/2026-12-21-coded-hardening-258-pr2.md` (REVIEWED)
- Plan: `docs/plans/coded-hardening-258-pr2/plan.json` (the contract; review record in `plan-review.md`)
- Base: `4e474a0` (origin/master, rt_dvh v0.9.0)

Subagents read this file before exploring. When a task is done, append short findings under `## <task-id>`, and never
rewrite what is already here.

## Read first: where the plan overrides the spec

**The plan wins over the spec.** Two spec sentences are stale:
- **`tests/mssql_logins.py`.** The spec says it is "the first `tests.*` helper import" in the container modules. It is
  not: `tests.dicom_ingest_fixtures`, `tests.test_dicom_ingest_cli` and `tests.aria_load.sql_script` are already
  imported. task-07 resolves every `from tests.x import name`.
- **D6.** It lists `tests.*` helpers as a limit that remains. Plain from-imports of `tests.*` names are now checked.
  Only attribute chains through a `tests.*` alias remain out of scope.

## Summary

**#258 PR 2 + #262 in one PR.** It changes no generated DDL and no migration fixture.

| Task | What |
|---|---|
| task-01 | `_check_flags` requires `include_lookup` (exact message pinned); the run-time 253 guard (50001) and the pre-COMMIT count check (50002, exact text pinned); `_kept_lookup_fks`; `_membership` without its dead branch; the `_drift` docstring; `SnapshotError` |
| task-02 | `StandardValueCodes` refuses a coded attribute whose `string_code` is shared; O3_ absent from the message; a preflight `MSG_SCHEMA` test |
| task-03 | The ingest-dicom setup `try` is narrowed; `O3Unreachable` is raised outside the `except`; `probe_conn` keys on statement objects |
| task-04 | `REFERENCE_SYSTEM_MARKER`; the fix-tool prefixes pinned by a test; `column_name_for(..., has_values)`; the `named` rename; docstring order |
| task-05 | The `RULES_LITERALS` guard over every function, with `NOT_CODED_FUNCTIONS = {'_fold', 'classify_plan'}`; `RowSchema.attribute_of` |
| task-06 | Container tests: both 253 checks, the `COVERED_ELSEWHERE` map, `JOIN_TOTAL`, the accepted-code control, BIN2; a local test module for the database-free parts |
| task-07 | `tests/mssql_logins.py`; the `_insert` refusal; `attribute_of`; the NumericCode negative; the shell FK name; patch targets and `tests.*` imports in the name checker |
| task-08 | `--include-lookup` dropped from `tests/`; the `DEPRECATION_TESTS` hygiene test |
| task-09 | The migrations README (guards, recovery, required flag), AGENTS.md, README |

## Guardrails

- **Venvs.** One venv per worktree on a local disk: `UV_PROJECT_ENVIRONMENT=<local-disk>/.venvs/py_o3-258pr2-<task-id>`,
  set in the shell only. Create it with `uv venv --python 3.13`, then `uv sync --extra dev`. `export` does not persist
  between bash calls, so set it in each call. Never write the path into a tracked file.
- **DDL.** Before pushing anything that reads generated DDL, run the suite with `PYTHONUTF8=0` and
  `uv run --extra dev python -X utf8=0 -m pytest`.
- **Fixtures.** The 2025 DDL goldens and every migration fixture (real and synthetic) are never edited.
- **Data.** SYNTHETIC_/FAKE_ data only. Every message is fixed text naming no stored value or code.
- **No local Docker.** The container modules must collect locally; pyodbc imports in the venv.
- **Staging.** Stage files by name.
- **Vault.** [[string-agg-concat-over-bin2-columns-throws-collation-conflict]]: collate both sides of a BIN2 comparison.
  The py_o3 note says NumericCodes are reused across versions, so match on StringCode.

## task-01

**Files.** `src/migrations/mssql_script.py`, `src/migrations/diff.py`, `src/migrations/decisions.py`,
`tests/test_migration_script.py`, `tests/test_migration_diff.py`, `tests/test_migration_decisions.py`. No other file.

**Decisions.**
- `_check_flags` has one message for every failure kind (unsorted, repeated, unknown, no `include_lookup`):
  `build flags {x!r} are not canonical: include_lookup is required (use api.workflow.canonical_build_flags)`. It runs
  first in `_Builder.__init__`, so a flag string without `include_lookup` never reaches the "differ" check.
- The two guards share `_LOOKUP_FK_COUNT` (the inline `IF (SELECT COUNT(*) ...)`, no `DECLARE @n`). The limit is read
  through `fk_module.MSSQL_MAX_LOOKUP_FOREIGN_KEYS` at call time (module imported as `fk_module`, not a from-import).
  Both are an `IF` line followed by an indented `THROW` line, as the other guard THROWs are. 50001 sits after the
  catalog guard and before `BEGIN TRANSACTION` (migration and refresh); 50002 opens the last batch, before the version
  INSERT. The refresh script has no 50002 check (it adds no FK).
- `_kept_lookup_fks(snapshot, kept_tables)` indexes `snapshot.tables[name]` directly (validated decisions name only
  tables of the `from` snapshot). `lookup_merge` passes `max(old_fks, len(coded_columns(model)) + kept)`.
- `_membership` raises `MigrationScriptError` ("column C is not coded") when `old.coded` is false; `new` without a
  value list is still refused by `_target_codes`.
- `SnapshotError` and a shared `_check_parallel(column)` in `diff.py`; `value_codes` and `_code_index` call it.
  `check_decisions` adds a problem line per backfill ("backfills entry T.C: column C has 2 value(s) but 1 code(s)"),
  and `draft_decisions` computes the relabels right after `classify_diff` and raises `DecisionsError`.
  `_relabel_lines` and `_backfill_literal` raise `MigrationScriptError` (the cause is the `SnapshotError`).
- `include_lookup=True` is gone from `tests/test_migration_script.py` (`SYN_FLAGS`, `TestRefreshLookup.FLAGS`, the
  chunked-target test). `load_decisions` ignores the argument, so flags and snapshots are unchanged.

**Gotchas.**
- The 50001 and 50002 `IF` lines are identical text; a test that counts the `IF` line across batches finds two. Count
  the `THROW` instead.
- `test_membership_lists_the_target_codes_for_a_coded_source_and_names_for_a_plain_one` is replaced (its plain-source
  half tested the removed branch).
- `test_empty_flags_are_an_empty_default` became `test_the_lookup_only_flags_are_the_default` (`""` is now refused).
- Docstring tests normalise whitespace (`" ".join(doc.split())`) because the docstrings wrap.
- The kept-table test builds its `ValidatedDecisions` by hand: the pair's removed table (`SYNTHETIC_Legacy`, a `drop`
  in the decisions) is flipped to `keep` in a deep-copied decisions dict and gets FAKE_ FKs to the lookup on the `from`
  snapshot via `dataclasses.replace`. The relabel-header SnapshotError test breaks the `from` side: `_Builder.__init__`
  reads the `to` codes first (`_drift` -> `_target_codes`), so a broken `to` column never reaches `_relabel_lines`.

**Results.** `ruff check .`: clean. `tests/test_migration_*.py` (without `test_migration_mssql.py`),
`tests/test_lookup_labels.py`, `tests/test_coded_foreign_keys.py`, `tests/test_docs_commands.py`: pass. Full suite
(`pytest -q`): 5563 passed, 108 skipped (container modules). With the three `src/migrations` files stashed, the three
test modules fail at collection (`SnapshotError` import), which is the RED state. Source was written before the tests
(deviation from test-first, see the report). No DDL change (no generator file touched); no fixture touched.

## task-02

- **Files.** `src/api/standard_value_codes.py`, `tests/test_standard_value_codes.py`, `tests/aria_load/test_preflight.py`.
- **Change.** `StandardValueCodes.__init__` first counts `string_code` over every attribute (coded or plain), then raises
  `ValueError(f"Attribute string code {string_code} is not unique in the model")` for a coded attribute used more than
  once. The old merge-by-string-code logic (`setdefault`, carry-over of earlier codes) is gone: each coded attribute now
  writes its own `_by_name` / `_codes` entry. Two plain attributes sharing a code are not refused (only coded ones are
  keyed). The class docstring has a `Raises` section.
- **Tests.** `TestSharedStringCode` (coded+plain, coded+coded, message text, plain+plain allowed, docstring, packaged
  schema, every `_BUILDABLE` schema clean and raw, imported from `tests.test_attribute_to_column`); the `codes_for`
  unknown-attribute test asserts `"O3_" not in str(exc)`; `TestSchemaStringCodeNotUnique` in `test_preflight.py`
  builds a modified copy of the packaged schema (a plain attribute given a coded attribute's code) and asserts the
  error is exactly `MSG_SCHEMA.format(error_class="ValueError")` and no connection was requested.
- **Gotcha.** The preflight test must not pick `Patient_MRN` or `Patient_AnonPatID` as the plain attribute: the column
  build special-cases them by string code, so renaming one fails with a different `ValueError` (nullability wording)
  and the test would pass without exercising `StandardValueCodes` (it did, before the fix, until I excluded them).
  `StandardValueCodes` is built first in `RowSchema.__init__`, so its error is the one `run_preflight` sees.
- **Results.** `tests/test_standard_value_codes.py`, `tests/test_coded_predicate.py`, `tests/aria_load`,
  `tests/test_dicom_*.py`: 3309 passed, 2 skipped. `ruff check .`: clean.

## task-03

- **Files.** `src/dicom_ingest/cli.py`, `src/dicom_ingest/o3_writer.py`, `tests/test_dicom_o3_writer.py`,
  `tests/test_dicom_ingest_cli.py`.
- **Writer.** New `O3Unreachable(Exception)` (NumPy docstring; `error_class` attribute, `str()` is the class name).
  `schema_refusal` computes the expected SHA first (a `FileNotFoundError` opens no connection), then catches the
  factory/`cursor()` error into a class-name string, rolls back and closes whatever opened, and raises
  `O3Unreachable` after the except (so `__cause__` and `__context__` are None). Probe-step errors are untouched.
- **CLI.** The setup `try` holds only the lazy import and `create_connection`. `O3Writer(...)` is built after it;
  `schema_refusal()` sits in its own `try/except O3Unreachable`. Any other error (SHA file, constructor) reaches
  `main`: `Error: ingest failed (<Class>)`, never MSG_O3. The message is built in the except and printed after it.
- **Tests.** `probe_conn` now answers by equality on `o3_probes.VERSION_SQL/VISIBLE_SQL/CODED_FK_SQL` (the substring
  key constants are gone; `raise_on` takes statement constants). New: `__cause__`/`__context__` None (factory and
  cursor), SHA-before-connection, CLI SHA `FileNotFoundError` and constructor `RuntimeError`.
- **Gotchas.** The four files are CRLF in the working tree (git normalizes); a text-mode Python read/write round-trips
  that, so the diff stays small. The container modules expect no exception from `schema_refusal`, so they need no
  change.
- **Results.** `tests/test_dicom_*.py`, `test_docs_commands.py`, `test_container_test_names.py`, `test_line_endings.py`,
  `test_repo_hygiene.py`: 569 passed. `ruff check .`: clean. Nothing committed.

## task-05

- **Files:** `tests/aria_load/test_maps.py`, `src/aria_load/rows.py`, `tests/aria_load/test_rows.py`.
- **Guard.** `_unlisted_literal_functions(source)` walks every function (same `_returned_literals` collector) and returns
  those in neither `RULES_LITERALS` nor `NOT_CODED_FUNCTIONS`. Today the literal-returning functions in `rules.py` are
  the four listed plus `_fold` and `classify_plan`. `NOT_CODED_REASONS` (name -> one-line reason) defines
  `NOT_CODED_FUNCTIONS = frozenset(NOT_CODED_REASONS)`. Reasons checked against rows.py: `classify_plan` results are
  only compared (`== "ebrt"`, `!= "ebrt"`, `== "radpharm"`, `== "brachy"`) and stored in `RowFacts.plan_class`, which
  `runner.py` only counts in the report; `_fold` is not called from rows.py at all.
- **Self-tests** feed synthetic sources (new function, new literal in a conditional, listed/allowed-only source).
- **Gotcha.** The collector walks nested functions, so an outer function that merely defines a literal-returning inner
  one is flagged too (conservative; the nested self-test asserts `inner` is in the result, not equality).
- **Gotcha.** ruff SIM300 flags `NOT_CODED_FUNCTIONS == {...}` (treats the constant as a literal); written literal-first.
- **`RowSchema.attribute_of(table, column)`.** Public, NumPy docstring, raises `KeyError` for an unknown table, column,
  or a non-attribute (identity/parent) column. `coded_value` uses it. `_attribute_of` stays as the internal dict, so
  `tests/test_aria_load_mssql.py` (task-07) keeps working.
- **Results:** `tests/aria_load` 2685 passed, 2 skipped; ruff clean.

## task-04

- **Files.** `src/base/o3_standard_value.py`, `src/base/o3_attribute.py`, `src/sql/data_model_to_sql/attribute_to_column.py`,
  `tests/test_fix_o3_schema.py`, `tests/test_attribute_to_column.py`, `tests/test_standard_value_lists.py`,
  `tests/test_ddl_golden.py`. `tools/fix_o3_schema.py` untouched.
- **Change.** `REFERENCE_SYSTEM_MARKER = 'Reference System'` in `o3_standard_value.py`, used by `_PLACEHOLDER_MARKERS`
  and by `O3Attribute.__check_reference_system` (imported by name). `column_name_for(string_code, has_values)`; the
  docstring parameter is renamed too. In `test_standard_value_lists.py` both comprehension variables that held the
  naming predicate (`a.get("StandardValuesList")`, `a.standard_values_list`) are now `named`. The `test_ddl_golden.py`
  docstring now has (6) before (6a), reflowed to 120 columns.
- **Tests (new).** `test_fix_tool_prefixes_equal_the_shared_placeholder_markers`;
  `TestColumnNameForSignature`; `TestPlaceholderMarkers` (marker values, an AST scan of `o3_attribute.py` for a
  `Reference System` string constant that is not a multi-line docstring, `__check_reference_system` behaviour);
  `test_module_docstring_lists_item_6_before_6a`.
- **Gotcha.** The literal scan skips strings that contain a newline so docstring prose is not flagged; the check
  method's docstring says "reference system" in lower case anyway.
- **Results.** The seven plan test files plus `test_coded_predicate.py`, `test_o3_2026_ddl.py`, `tests/etl`: 531
  passed, both normally and with `PYTHONUTF8=0 python -X utf8=0 -m pytest`. `ruff check .` clean. RED seen first
  (4 new tests failed before the source change). No generated DDL change.

## review-group-1 (task-01, task-02, task-03, task-05; 139ee32..577265b)

**Verdict: PASS** (no BLOCKING, no WARNING). The full suite gave 5606 passed, 108 skipped; ruff is clean; no DDL change.
Every criterion was checked against behaviour, and the T-SQL shape of both guards was checked against `_version_guard`.

NOTEs (deferred to the review round):
- **N1.** In `test_migration_script.py`, the adopt and refresh non-canonical tests (:1030, :1082) now fail on the missing
  `include_lookup`, so they no longer exercise the unsorted, unknown and repeated checks.
- **N2.** `_check_flags` tells an unsorted string that does hold `include_lookup` that "include_lookup is required".
- **N3.** The ingest CLI `sys.exc_info` test covers only the `create_connection` path, not the `except O3Unreachable`
  branch.
- **N4.** The `_fold` reason omits its use as a grouping key (`rules.py:201`).
- **N5.** `_functions_of` in `test_maps.py`: same-named functions collapse, `AsyncFunctionDef` is skipped, and the
  docstring says "source order" although `ast.walk` is breadth-first.
- **N6.** The 50001/50002 text-difference test compares the test's own constants.
- **N7.** In `o3_writer.schema_refusal`, a `cursor()` that returns None gives an empty class name.

## task-07

- **Files.** `tests/mssql_logins.py` (new), `tests/test_o3_writer_mssql.py`, `tests/test_aria_load_mssql.py`,
  `tests/test_container_test_names.py`, `scripts/mssql_integration.sh`.
- **`_drop_login`.** Defined once in `tests/mssql_logins.py` (name kept, imported as
  `from tests.mssql_logins import _drop_login`); `pyodbc` is imported inside the function, so the module imports on a
  host without libodbc. `import time` is gone from both container modules (only `_drop_login` used it).
- **`_insert`.** A second query reads the NOT NULL columns with an FK to the lookup from `sys.foreign_keys`
  (`OBJECT_ID(?)` for the table and for `o3_probes.LOOKUP_TABLE_NAME`, both bound). A coded column not in `values`
  calls `pytest.fail(INSERT_NEEDS_CODE, pytrace=False)`; `INSERT_NEEDS_CODE` is fixed text naming no column or value.
  The docstring states the limit. No container test reaches the branch (task-07 adds no container test).
- **aria module.** `RowSchema.attribute_of(table, column)`; the NumericCode negative in
  `test_the_preflight_coded_foreign_key_probe_passes_on_the_rebuilt_database`: `_scalar(cur, o3_probes.CODED_FK_SQL,
  parent, lookup, column, "FAKE_NotACol") == 0`, with the real `LOOKUP_KEY_COLUMN` as a positive control (== 1).
- **Shell.** New `fk_name <server>` runs `coded_foreign_key_name("Patient", "SexAtBirthId", <server type>)` through
  `uv run --locked python -` in `$REPO` (the same form as `label_hex`: no PYTHONPATH, the project env imports `api`,
  `helpers`, `sql`), lowercased. `coded_values_round_trip` matches `foreign key constraint "<fk>"` against the
  lowercased server message. No `fk_patient_sexatbirthid` remains in the script, code or comment. The snippet was run
  locally for mssql and psql (both print `fk_patient_sexatbirthid`).
- **Name checker.** `_patch_problems` reads `patch("a.b.NAME")`, `<x>.patch(...)`, `monkeypatch.setattr("a.b.NAME", ..)`,
  `patch.object(alias, "NAME")` and `setattr(alias, "NAME", ..)` (alias = module name or dotted module reference; a
  string target through a class is checked as far as the class). `_tests_import_problems` resolves each
  `from tests.x import name` (a `tests.*` submodule name passes; a missing helper module and a star import are
  reported). The module docstring lists the remaining limits. New tests: `TestPatchTargets`,
  `TestTestsHelperImports`, the script test (`re.search('fk_patient_sexatbirthid', ..., re.I) is None` plus
  `coded_foreign_key_name` present), `test_drop_login_is_defined_once_...`. A mutation check against the real
  container sources (renamed patched name, renamed helper import, renamed `o3_probes` name) is reported at the right line.
- **CI-only.** The `_insert` coded-column query (syntax of the `sys.foreign_keys` join), the `CODED_FK_SQL` negative,
  `_drop_login` from the new module under real logins, and `fk_name` inside the integration script run end to end
  (both servers). The `uv run --locked python -` heredoc form is the one `label_hex` already uses there.
- **Results.** `tests/test_container_test_names.py`, `test_line_endings.py`, `test_repo_hygiene.py`,
  `test_docs_commands.py`: 64 passed. `pytest --collect-only` on the four container modules: 121 collected.
  `ruff check .` clean. `bash -n scripts/mssql_integration.sh` ok.

## task-06

- **Files.** `tests/test_migration_mssql.py` (modified), `tests/test_migration_coverage_local.py` (new). No source file.
- **Pure helpers** (module-level in the container module, tested in the local module): `_Step`/`_step`/`_real_step`/
  `_syn_step`, `_convert_pair`, `_backfill_kind`, `_unseeded_hco_keys`, `COVERED_ELSEWHERE`,
  `_covered_elsewhere_problems`; `_fake_fks_to_reach`, `_fake_fks_before_overflowing_step`, `_fake_lookup_refs_ddl`;
  `_join_total_detail`. DB helpers: `_lookup_fk_count` (sys.foreign_keys), `_add_fake_lookup_fks(database, first, last)`
  (reads the type of `StandardValuesLookup.NumericCode` from `sys.columns`).
- **Decisions.**
  - `COVERED_ELSEWHERE` has three keys: the two unseeded HCO converts and the one HCO backfill (`SiteImgTrtUnitInfoMLCModel`,
    plain NOT NULL). Spec D4's coded NOT NULL backfill has no HCO key, so it is noted in a comment, not mapped. Covers:
    `PlanFractions` (synthetic, varchar(max) -> int), `PerformanceScore.Value` (int -> varchar(max)),
    `DiagStaging.HistologyICDOSystem` (plain NOT NULL backfill; must be in a seeded table with a non-None value).
    Type pairs come from the decisions `type_changes` and are asserted equal to both snapshots (lower case).
  - `FAKE_LookupRefs`: plain table, `FAKE_c<i>` typed `<type>(<n>)` NULL from `sys.columns` (only char types of known
    length are accepted, byte length halved for nchar/nvarchar), no COLLATE, `FAKE_fk_<i>` to `NumericCode`. A start
    index above 1 emits `ALTER TABLE ... ADD`, which is how the 254th FK is added.
  - Counts: the 253 test adds `253 - count` (35 on the 2026 build); the pre-COMMIT test adds `253 - count` (92 on the
    empty 2025 build), with `after` = `len(_coded_attributes(2026))` = 218, so 161+92 = 253 < 310.
  - Guard texts are full literals (`GUARD_LOOKUP_FKS`, `CHECK_LOOKUP_FKS`): the phrase "more than 253 foreign keys
    reference StandardValuesLookup" is in both, so a short expect would match the wrong one. The local module pins them to
    `_lookup_fk_guard()` / `_lookup_fk_recheck()`, and I confirmed both texts appear in a generated real migration script
    (50001 in the guard batch, 50002 in the last batch) and 50001 in the refresh script.
  - `JOIN_TOTAL`: `_assert_codes_join_their_attribute(database, schema, per_table=None)` still returns the int (the
    synthetic test asserts 3); the per-table dict has current and `...History` tables under their own names. The print
    precedes the pinned `== 218`.
  - Accepted-code control: the rejected insert runs first, then `autocommit = False`, the `Male` code (via
    `StandardValueCodes(create_model(2026, clean=False)).code_for("Patient_SexAtBirth", "Male")` = `O3_0010100_00001`),
    rollback in `finally`, then `SELECT COUNT(*) FROM Patient` is 0 on a fresh connection.
  - No `STRING_AGG`/`CONCAT` exists in the touched container tests, so nothing needed collating beyond
    `_curly_label_rows`; the local module asserts the container module has none (and neither spelling of the deprecated
    flag).
- **Only CI can verify.** Creating the 254th incoming FK on the temporal lookup (and the 253 -> MERGE passing); the
  refresh script passing at exactly 253; `? COLLATE Latin1_General_BIN2` on a bound parameter; the sqlcmd output of both
  guard messages in both MODES; an empty 2025 build migrating to the 50002 check with FAKE_ FKs; the accepted `Male`
  insert and the empty `Patient` afterwards; the real script reaching 50002 in the no-`-b` mode (rollback by `XACT_ABORT`, not `NOEXEC`; locally only
  `_without_on_error_exit` was run on the generated real script, and it works); the accepted `Patient` insert relying on
  fillers for every other NOT NULL column of the 2026 build; the value of N for `JOIN_TOTAL` (the orchestrator pins it).
- **Notes.** `_assert_codes_join_their_attribute` gained an optional `per_table` argument (still returns the int). The
  local module builds the deprecated-flag regex from split strings, so task-08's `tests/` scan does not match it.
- **Results.** `tests/test_migration_coverage_local.py`: 33 passed. `pytest --collect-only tests/test_migration_mssql.py`:
  38 tests. `ruff check .`: clean. Full suite: 5640 passed, 110 skipped (container modules).

## review-group-2 (task-04, task-06, task-07; 577265b..cac2c9f)

**Verdict: PASS.** Recomputed from code: 218 and 161 coded columns, F = 35 and F = 92. The guard texts match the
generated scripts exactly. The FAKE_LookupRefs DDL and the FKs to the temporal lookup are valid. The shell `fk_name`
heredoc follows `label_hex`. Every fixture resolves (88 container tests collect). task-04 changes no DDL.
- **W1 (fixed by the orchestrator, `fix(review)`).** The 254 refresh run started from a lookup already in sync, so
  "database unchanged" proved nothing. Fix: one lookup row (the Male code) is deactivated before the 253 run and must be
  reactivated by it, which proves the MERGE ran. It is deactivated again before the 254 runs and must stay inactive.
- **N1.** `_patch_problems`: a string target naming only a module checks `hasattr(parent, sub)`, which an unimported
  submodule could fail.
- **N2.** `_add_fake_lookup_fks(db, 1, 0)` asserts when a build is already at 253; skip it when `added == 0`.
- **N3.** A join mismatch fails before the `JOIN_TOTAL` print (consistent with the criterion).
- **N4.** The `test_migration_coverage_local.py` docstring says "every CI job"; it should say "every CI test job".
- **Only CI can verify:** the MERGE at exactly 253, the 254th incoming FK on the temporal lookup, and
  `? COLLATE Latin1_General_BIN2` on a bound parameter.

## task-09

- **Files.** `src/Resources/migrations/README.md`, `AGENTS.md`. `README.md` is unchanged (see below).
- **Migrations README.** New section "The 253-reference guards (run time)": 50001 (before `BEGIN TRANSACTION`, migration
  and refresh) and 50002 (last batch, migration only) with the exact texts from `_lookup_fk_guard` /
  `_lookup_fk_recheck` in fenced blocks, the `sys.foreign_keys` listing query, and the recovery (drop the non-O3 FKs,
  named otherwise than `fk_<table>_<column>`, or rebuild). `include_lookup` as a required build flag is stated before the
  adopt paragraph, with the `_check_flags` message; migrate step 4 says the command always supplies it. The generation
  time refusal bullet now names the `from` schema count and the `to` count plus kept-table FKs (`lookup_merge`).
- **AGENTS.md.** `tests/mssql_logins.py` listed after the container modules; the coded bullet names the required
  flag, the run-time guards 50001/50002, and the `StandardValueCodes` shared-`string_code` `ValueError` (task-02). The
  rt_dvh marker line and tag references are untouched.
- **README.md.** No sentence became wrong. The ingest message `cannot open the O3 connection (<ClassName>)` is still
  printed for a failed connection or `cursor()`; README never said other faults print it. README does not claim
  `--include-lookup` is rejected: `migrate`, `migration-draft` and the build CLI still accept it as a no-op with a
  warning (the shared parser covers refresh and adopt), so line 155-156 stays true. "253" and `StandardValueCodes`
  sentences are still correct.
- **Results.** `tests/test_docs_commands.py`, `test_rt_dvh_pin_docs.py`, `test_repo_hygiene.py`, `test_line_endings.py`,
  `test_migration_cli.py`: 123 passed. `ruff check .`: clean. Nothing committed.

## task-08

- **Files.** `tests/test_repo_hygiene.py`, `tests/test_psql_history.py`, `tests/test_installed_entry_point.py`,
  `tests/test_migration_fixtures.py`, `tests/test_lookup_labels.py`, `tests/test_migration_cli.py`,
  `tests/test_cli.py`, `tests/test_workflow.py`, `tests/test_coded_foreign_keys.py`,
  `tests/test_standard_list_constraint_names.py`, `tests/fixtures/ddl/README.md`. No golden `.sql` changed.
- **Hygiene test.** `TestDeprecatedFlag` in `test_repo_hygiene.py`: `_scan_tests(root)` reads every file under
  `tests/` (skips `__pycache__` and files with a NUL; other bytes decode as UTF-8 with `replace`), and
  `_flag_violations(rel, text)` maps each regex match in a `.py` file to its innermost def/class with `ast` (span
  starts at the earliest decorator). A match passes when the qualified name or any enclosing class/function key is in
  `DEPRECATION_TESTS` (keys are `test_cli.py::Class::test`, so a class key covers its tests and docstring). A
  module-level match, an unparsable `.py` with a match, and any match in a non-`.py` file fail. The pattern is built
  from split strings (like `test_migration_coverage_local.py`), so the hygiene file does not match itself and needs no
  self-exemption. `test_every_deprecation_test_still_names_the_flag` fails on a stale allowlist entry.
- **Test edits.** The flag was dropped without a behaviour change (it is a no-op). `test_cli.py`: the INSERT test is
  now `test_lookup_insert_commands_are_emitted_by_default`; `TestSchemaVersionLast` and
  `test_every_flag_is_recorded_in_the_version_row` lose the flag (the expected `BuildFlags` still name
  `include_lookup`). `test_migration_cli.py`: `SYNTH_FLAGS`; `TestAdopt` parametrization and its `expected` (no
  `include_lookup=` argument); `TestRefreshLookup` (refusal cases are now `("--adopt-build-flags",)` and
  `("-s", "psql")`, which still refuse). `test_coded_foreign_keys.py`: `include_lookup=False`. The README says "Default
  flags (the lookup is always emitted)" and its four commands drop the flag. `test_migration_script.py`,
  `test_migration_mssql.py` and `test_migration_coverage_local.py` were already clean (task-01, task-06).
- **Gotcha.** The installed-wheel test runs only with `PY_O3_PACKAGING_TEST=1`; it collects (10 tests) and skips
  locally, so its edit is covered by review, not by a run.
- **Results.** RED: with the other edits stashed, the scan test failed. After: the touched modules plus
  `test_ddl_golden.py` and `test_docs_commands.py`: 347 passed, 10 skipped. `ruff check .`: clean. Full suite: 5676 passed, 110 skipped.

## review-group-3 (task-08, task-09; b8d28e1..91c62b1)

**Verdict: PASS.**
- The README guard texts match `mssql_script.py` character for character.
- The hygiene test is not vacuous: it scans 123 files and finds 12 matches, all allowlisted, and a stale entry is caught.
- The flag-free regeneration commands give byte-identical goldens.
- AGENTS.md is accurate.

Findings:
- **W1 (fixed, `fix(review)`).** The recovery step named "the current schema". It now names the schema the database is
  at (the failing step's `from` schema) and says never to drop an FK of a table that schema has. The ragged reflow (N2)
  is fixed with it.
- **N1.** `test_workflow.py:411` passes `{"include_lookup": True}` as a dict key. It is harmless, because the test
  proves the argument is ignored.
- **N3.** `_scan_tests` also reads untracked local files under tests/.

## Final verification (2.6) on the head before push

- **Lint:** `ruff check .` is clean.
- **Suite:** with `PYTHONUTF8=0 python -X utf8=0 -m pytest`, 5676 passed and 110 skipped (the container modules).
- **DDL:** the default build is byte-identical to 4e474a0 for MSSQL (sha256 `ec217f34...`) and PSQL (`f109d531...`).
- **Container tests:** 121 collected at 4e474a0 and 123 at HEAD (+2), so integration should report 86 + 2 = 88 passed,
  none skipped.

## review-loop-pass-1 (PR #264)

- **`/code-review` high:** 1 finding, cr-1 (important). The 253/254 refresh test rebound the lookup code with the
  sqlcmd exit code; the first `integration` run confirmed it (87 passed, 1 failed). Classed BLOCKING and fixed in
  17ca125. Its class is "a local name rebound by a later unpacking": an AST scan of the three container modules found no
  other instance in code this PR added.
- **Integration and spec-axis review (Opus):** 1 BLOCKING (the same cr-1) and 1 WARNING. The WARNING: ingest-dicom
  aborts the run on a shared string code, which the spec said it would not. The spec text is corrected, and a CLI test
  is deferred. Every other plan criterion is met.
- **AC16:** the join total is pinned at 58 from the run's `JOIN_TOTAL:` line.
- **Trivial fixes (f505304):** g1-N4, g1-N5 (docstring), g1-N7, g2-N2, g2-N4.
- **Deferred to #265 (`hardening`):** g1-N2, g1-N3, g1-N5 (duplicate names, async), g2-N1, g3-N1, g3-N3, and the
  ingest abort test.

## review-loop-pass-1-verify

**VERIFIED** (Opus, fixes only):
- cr-1: the lookup code lives in `male`, both helpers bind parameters, and the MERGE's
  `WHEN MATCHED AND (t.ActiveFlag = 0 ...)` makes the 253/254 logic sound;
- no other PR-added rebinding in the three container modules;
- the join-total breakdown matches the log (58), and it is printed before the assert.

Round **CLEAN**.
