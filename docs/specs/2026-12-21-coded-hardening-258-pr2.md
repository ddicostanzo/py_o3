# #258 PR 2 + #262: coded-column hardening, deferred findings

Status: REVIEWED (stress-test rounds 1-2 and the advisor findings applied, 2026-12-21)

- Issues: #258 (PR 2 of 2; the PR closes it) and #262 ("PR #261: deferred findings"; the PR closes it).
- PR 1: #261, squash-merged as `24c8f5e`. Its spec, `docs/specs/2026-12-19-coded-hardening-258-pr1.md`, lists the
  #258 items in its section "Deferred to PR 2".
- The details of each finding are in `docs/plans/coded-hardening-258-pr1/findings.md` (`## review-*`) and in
  `docs/plans/coded-columns-numeric-code/findings.md`.

## Background

#253 made every coded `...Id` column store an O3 NumericCode, with an FK to `StandardValuesLookup(NumericCode)`.
#258 PR 1 split the coded rule into two predicates, `has_standard_values` (naming) and `is_coded` (coding), and moved
the writers' database probes into `sql/o3_probes.py`. The review rounds of #257 and #261 left findings that block
nothing. Most of them are about:
- the migration script generator (`migrations/mssql_script.py`, `migrations/diff.py`);
- the name-to-code resolver (`api/standard_value_codes.py`);
- the tests that pin those pieces.

This PR clears them. None of it changes the DDL a build emits.

## Problem

Each item is a place where a defect can get past the code or the tests without notice:

1. **`_check_flags` accepts a build flag string without `include_lookup`.** Since #253 every build has emitted the
   lookup, and `canonical_build_flags` always includes the flag. A library caller can still pass such flags:
   - `lookup_refresh_script` then fails safe at its version guard;
   - `adopt_build_flags_script` has no version guard, so it writes the wrong flags into `BuildFlags`.
2. **The 253 check misses FKs from kept tables after the step.** SQL Server refuses a MERGE into a table that more than
   253 FKs reference. `_lookup_merge_lines` counts only:
   - the `from` snapshot's FKs to the lookup (this step's MERGE time, kept tables included);
   - the `to` model's coded columns.

   A table removed with the `keep` decision stays in the database with its coded FKs. The count *after* the step is
   the `to` coded columns plus those kept FKs, and nothing checks it. A later step's or a refresh's `from` snapshot
   no longer holds the kept table, so their MERGE count misses its FKs.
3. **A coded->coded column rename (same type) gets drift warnings only.** No abort and no test say this is intended.
   The FK still holds, because the MERGE deactivates codes rather than deleting them. A same-name coded column whose
   list changed behaves the same way.
4. **`_membership` has a branch nothing reaches.** Its plain-source branch (`old.coded` false, allowed set = value
   names) is never called: `_convert` calls `_membership` only when `old.coded == new.coded` and `new.coded`.
5. **`StandardValueCodes.__init__` silently merges attributes that share a `string_code`.** Its lookups are keyed on
   `string_code`. `O3_20240918.json` already shares `HCO_SiteImgTrtUnitInfo_DateLastPMI` between a coded attribute and
   a plain date attribute. The 2025 and 2026 schemas repeat no string code.
6. **No test checks that the unknown-attribute message hides codes.** The unknown-attribute test of `codes_for` does
   not assert that `O3_` is absent from the message.
7. **`value_codes` and `_code_index` raise a bare `ValueError`** (`migrations/diff.py`) on a hand-built `ColumnDef`
   whose `values` and `codes` differ in length. The decisions and script layers raise `DecisionsError` and
   `MigrationScriptError` everywhere else.
8. **ingest-dicom reports any fault in its O3 setup as a connection failure.** One `try` covers:
   - the lazy import;
   - `create_connection`;
   - the `O3Writer` construction;
   - `schema_refusal()`.

   Inside it, a missing packaged schema file or a writer bug prints `cannot open the O3 connection (<Class>)`.
9. **Placeholder wording is copied outside `base.o3_standard_value._PLACEHOLDER_MARKERS`.**
   - `tools/fix_o3_schema.py` `REFERENCE_PREFIXES` uses `startswith` on the raw JSON.
   - `src/base/o3_attribute.py` `__check_reference_system` tests `'Reference System' in sv`.

   Neither decides coded, but both can drift from the shared rule.
10. **`column_name_for` (`sql/data_model_to_sql/attribute_to_column.py`) has a parameter named `has_standard_values`.**
    It shadows the imported predicate of the same name.
11. **Test gaps:**
    - the `RULES_LITERALS` AST guard (`tests/aria_load/test_maps.py`) checks only the four functions it names;
    - `test_ac7_real_values_and_periods` lost its value checks for:
      - the int conversions (`SiteImgTrtUnitInfoYearOfInstallation` varchar(max)->int, `SiteStaffCountID`
        int->varchar(max));
      - a coded NOT NULL backfill on a table with rows (MLCModel);
    - the migrated join total of the real pair is only asserted `> 0`;
    - the 2026 value-name rejection test has no accepted-code control;
    - `_curly_label_rows` compares under the column's `CI_AS` collation;
    - `scripts/mssql_integration.sh` hard-codes `fk_patient_sexatbirthid`;
    - tests still pass the deprecated `--include-lookup` / `include_lookup=True`;
    - `tests/test_aria_load_mssql.py` reads the private `RowSchema._attribute_of`;
    - the `_insert` filler `"FAKE"` (`tests/test_o3_writer_mssql.py`) would break on a NOT NULL coded column;
    - no container test runs the `NumericCode` probe against a missing column;
    - in `tests/test_standard_value_lists.py` a variable named `coded` holds the naming predicate;
    - `_drop_login` is copied in two container modules;
    - `probe_conn` in `tests/test_dicom_o3_writer.py` keys its answers on SQL substrings;
    - `tests/test_container_test_names.py` does not resolve string `mock.patch` targets, and its known limits are not
      written down.
12. **Polish:** the `tests/test_ddl_golden.py` docstring lists "(6a)" before "(6)".

## Users and workflow step

- **Maintainers** generating MSSQL migration and lookup refresh scripts (`py-o3 migrate`), and the DBA running them.
  The new guard stops a script whose MERGE would fail before it changes anything.
- **Operators** of ingest-dicom. A fault that is not about the connection gets an honest message.
- **Developers.** Every other item hardens tests and code structure.

## Constraints

- **The DDL output of every build is unchanged.** `tests/test_ddl_golden.py` and the default build's SHA-256 values at
  `24c8f5e` must still match. The 2025 DDL goldens are never edited.
- **Decisions fixtures change only through `py-o3 migration-draft`.** Any value a draft leaves as TODO is filled by
  hand, and the reason is recorded. No migration fixture (real or synthetic) changes in this PR.
- **The real 0001 decisions file** (`tests/fixtures/migrations/real/`) **is unchanged.**
- **`tools/fix_o3_schema.py` keeps emitting a byte-identical `O3_20261106_Fixed.json`.**
- **HIPAA:** SYNTHETIC_/FAKE_ data only. Every new message is fixed text and names no stored value or code.
- **No local Docker.** Container tests must collect locally; they run in `integration.yml` (the `integration` PR
  label).
- **One venv per worktree,** on a local disk, through `UV_PROJECT_ENVIRONMENT`. No user-profile path in a tracked file.
- **Before pushing anything that reads generated DDL,** run the suite with `PYTHONUTF8=0` and
  `uv run --extra dev python -X utf8=0 -m pytest`.
- **No new dependency.**

## Decisions (made with the user, 2026-12-21)

- **D1. A coded->coded rename keeps drift warnings only,** the same as a same-name coded column. A test pins that the
  rename gets the warning (with the column named as before the rename), and the `_drift` docstring says so. Nothing
  else changes.
- **D2. The 253 limit gets a run-time guard plus a fuller count.**
  - **Run time.** The guard batch of every migration script and of the lookup refresh script counts the FKs that
    reference `StandardValuesLookup` in the database (`sys.foreign_keys`). It `THROW`s 50001 with fixed text when that
    count is above 253. This runs before `BEGIN TRANSACTION` and before any change.
  - **Generation.** A migration step also checks the count after the step: the `to` coded columns plus every FK to the
    lookup on a table this step removes with `keep`. It refuses a step whose resulting count is above 253.
  - **Before `COMMIT`.** The migration script's last batch runs the same database count after the FK adds, before the
    `O3SchemaVersion` INSERT and `COMMIT`. It `THROW`s `_CHECK_ERROR` with fixed text when the count is above 253, so
    the step rolls back. This closes the remaining gap: FKs on tables kept by earlier steps, which generation cannot
    see, plus a larger coded set in this step.
- **D3. `_check_flags` requires `include_lookup`** for all three scripts: migration, refresh and adopt. Flags without
  it raise the same `ValueError`, reworded to say the flag is required.
- **D4. `test_ac7` maps each unseedable shape to the check that covers it; no synthetic extension.** A recheck showed
  that every shape lost from the `HCO_*` tables is already seeded and value-checked on current and history rows:
  - int->varchar(max): real `PerformanceScore.Value` and `DiagStagingHN.LocationOfBiopsyAtDiagnosis`;
  - varchar(max)->int: synthetic `PlanFractions`;
  - plain NOT NULL backfill (`SiteImgTrtUnitInfoMLCModel` is plain in 2026): real `DiagStaging.HistologyICDO*`;
  - coded NOT NULL backfill: real `DiagStaging.IsBaselineId`, on a seeded table.

  `test_ac7` asserts that mapping. For each unseeded `HCO_*` convert or backfill, a named covering column with the same
  type pair (or backfill kind) is in `real.checks` / `real.backfills`, or in the synthetic checks. The real pair's
  join total is pinned to its exact value. The user chose this after the recheck (2026-12-21).
- **D5. The ingest-dicom setup `try` is narrowed.**
  - **`MSG_O3`.** Only these failures print `o3_probes.MSG_O3`:
    - importing the driver;
    - `create_connection`;
    - opening the probe connection or its cursor.
  - **Everything else prints the generic `ingest failed (<Class>)`:**
    - computing the packaged schema's SHA;
    - constructing `O3Writer`;
    - any other fault inside `schema_refusal()`.

  The probe steps already catch their own SQL errors.
- **D6. The container-name checker resolves patch targets** that name a src module:
  - `mock.patch("pkg.mod.NAME")` and `monkeypatch.setattr("pkg.mod.NAME", ...)`, where the first segment is a src
    top-level module;
  - `mock.patch.object(alias, "NAME")` and `monkeypatch.setattr(alias, "NAME", ...)` with a module alias and a literal
    attribute name. This is the form the container modules use today:
    `monkeypatch.setattr(coded_values, "DELIVERY_DEVICE_MAP_PATH", ...)`. Its module docstring lists the limits that remain: class or instance attributes, `tests.*` helpers, and
  aliases rebound locally.
- **D7. The placeholder wording is pinned by tests, not imported.**
  - `tools/fix_o3_schema.py` keeps its tuple, and a test asserts it equals `_PLACEHOLDER_MARKERS`.
  - `o3_standard_value` exports a public `REFERENCE_SYSTEM_MARKER` (the first marker), and `o3_attribute`'s extraction
    uses it.
  - Neither change alters behaviour.
- **D8. `StandardValueCodes` refuses a coded attribute whose `string_code` is shared** by any other attribute, coded or
  plain.
  - It raises `ValueError` with fixed text naming only the string code.
  - `StandardValueCodes(O3_20240918)` therefore raises. That schema is not a writer schema, and DDL builds of it are
    unaffected.
  - A test asserts the packaged schema and every schema in `tests/test_attribute_to_column.py` `_BUILDABLE` construct
    without error. That list excludes `O3_20240918`; `tests/test_standard_value_lists.py` `_BUILDABLE` includes it,
    and is not used for this.
  - **Where the refusal lands.**
    - load-aria: in preflight, as `MSG_SCHEMA` (run abort).
    - ingest-dicom: the user accepted "each plan is refused, the run continues" (no ingest change). Correction found
      in the PR review: the CLI resolves the delivery device codes (`load_delivery_device_map` -> `code_for`) before
      discovery, so the `ValueError` reaches `main` and the whole run aborts with `Error: ingest failed (ValueError)`,
      dry runs included. That fails closed and is stricter than stated; nothing is written either way.
- **D9. Scope.** The scope is every #258 PR 2 item and every #262 item. #34 (value_remaps) and multi-value coded
  attributes are out. The PR 1 deferred item "`is_coded` Returns section" is already done
  (`src/base/o3_standard_value.py`).
- **D10. The deprecated flag goes from all of `tests/`.** `--include-lookup` / `include_lookup=True` is dropped
  everywhere under `tests/`, `tests/fixtures/ddl/README.md`'s regeneration commands included. The flag is a no-op, so
  no golden changes. It stays only in the tests that check the deprecation itself, listed by name in
  `DEPRECATION_TESTS` (an allowlist that a repo-hygiene test checks).
- **D11. `_insert` fails clearly.** The container helper does not fill a NOT NULL column with an FK to
  `StandardValuesLookup` with `"FAKE"`. When the caller has not passed one, it fails with a fixed message telling the
  caller to pass a code. Its docstring states the limit.

## Design

### Migrations (`src/migrations/mssql_script.py`, `src/migrations/diff.py`)

- **`_check_flags`.** As now, plus: `include_lookup` must be among the names. One message covers the two failure kinds
  without naming a value other than the flag string itself, which it already quotes.
  - **Wording.** The message keeps the phrase `not canonical`, which existing tests match.
  - **Order.** `_Builder.__init__` calls `_check_flags` before its "differ" check, so the flag check fires first.
  - **Tests to update in `tests/test_migration_script.py`:**
    - the "differ" test that passes `"phi_allowed"` gets flags that hold `include_lookup`;
    - the adopt tests that pass `"include_patient_hash,phi_allowed"` (with its exact `DEFAULT` text) or `""` get
      canonical flags;
    - a new test asserts that adopt refuses flags without `include_lookup`.
- **The 253 guard (D2).** A shared helper renders the guard lines. `_version_guard` / `_catalog_guard` already form the
  guard batch, and the new lines are appended there in both `migration_script` and `lookup_refresh_script`. The guard
  counts:

  `SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = OBJECT_ID(N'dbo.StandardValuesLookup')`

  It `THROW`s `_GUARD_ERROR` with `N'guard: more than 253 foreign keys reference StandardValuesLookup; SQL Server
  cannot MERGE into it'`.
  - The 253 is rendered from `foreign_keys.MSSQL_MAX_LOOKUP_FOREIGN_KEYS`, read through the module attribute (no
    `from ... import` copy), so a test that monkeypatches the limit patches one place.
  - The guard batch runs before `BEGIN TRANSACTION`. The MERGE runs before the FK drops, so the database count at the
    guard is the count the MERGE sees.
- **The generation-time count (D2).**
  - A small module-level helper, `_kept_lookup_fks(old snapshot, kept tables) -> int`, counts every FK to the lookup on
    a kept table. It can be unit-tested alone.
  - `_Builder.lookup_merge` passes `referencing = max(old_fks, len(coded_columns(model)) + _kept_lookup_fks(...))`.
  - The `referencing` docstring of `_lookup_merge_lines` says it is the larger of the count at MERGE time and the count
    after the step.
  - The message stays `check_lookup_foreign_key_limit`'s.
- **`_membership` (item 4).** The unreachable branch goes. The function documents its precondition (both columns
  coded) and raises `MigrationScriptError` (not `assert`, which `python -O` strips) when it is broken. It always
  compares against `_target_codes(new)`.
- **`_drift` (D1).** Docstring only.
- **`value_codes` / `_code_index` (item 7).**
  - **diff.py.** It gets a small exception class, `SnapshotError(ValueError)`, raised by both helpers on a
    values/codes length mismatch. The message names the column only. `_code_index` checks the lengths explicitly
    instead of relying on `zip(strict=True)`.
  - **Callers translate it:**
    - `decisions.check_decisions` adds a problem line to its problem list;
    - `decisions.draft_decisions` raises `DecisionsError([...])`. Real snapshots always carry codes, so a test reaches
      this path by monkeypatching the snapshot;
    - `mssql_script` raises `MigrationScriptError` (`_backfill_literal` already does; `_relabel_lines` gains it).

  `SnapshotError` subclasses `ValueError`, so existing callers that catch `ValueError` are unaffected.

### `src/api/standard_value_codes.py` (D8, item 6)

- **Construction.** `__init__` first counts the string codes of every attribute in the model. A coded attribute whose
  string code appears more than once raises `ValueError(f"Attribute string code {string_code} is not unique in the
  model")`. The docstring's Raises section names it.
- **The O3_ test.** The unknown-attribute test asserts that `O3_` is absent from the message.

### ingest-dicom (`src/dicom_ingest/cli.py`, `src/dicom_ingest/o3_writer.py`) (D5)

- **The narrowed `try`.**
  - It covers only the lazy import and `create_connection`.
  - `O3Writer(...)` is constructed after it.
  - `schema_refusal()` computes the expected SHA before it opens its connection. It raises a dedicated exception
    (`O3Unreachable`, carrying only the original class name) when the connection factory or `cursor()` fails.
  - `O3Unreachable` is raised outside the `except` that caught the driver error (record the class name, leave the
    block, then raise), so the driver exception is neither `__cause__` nor `__context__`. A writer test pins both as
    `None`.
  - When `cursor()` fails, the connection is still closed first.
- **What the CLI catches.** It catches that exception and the narrowed `try`'s exceptions, and prints `MSG_O3`. For
  `O3Unreachable`, the class name printed is the one it carries (the original driver or connection class), not
  `O3Unreachable`. Every other exception propagates to the existing outer handler: `Error: ingest failed (<reason>)`.
- **Chaining.** As today, the message is built in the `except` and printed after it, so nothing is chained (the
  existing `sys.exc_info()` test pins this).
- **Tests and docstrings that change:**
  - `test_the_connection_factory_failure_propagates` and
    `test_a_cursor_failure_propagates_after_the_connection_is_closed` (`tests/test_dicom_o3_writer.py`) expect
    `O3Unreachable` carrying the original class name. The second still proves the connection is closed.
  - The docstrings of `O3Writer.schema_refusal` and of `TestO3ConnectionFailure` (`tests/test_dicom_ingest_cli.py`)
    are updated.

### Placeholder wording (D7) and naming (item 10)

- **`base/o3_standard_value.py`:**
  - `REFERENCE_SYSTEM_MARKER = 'Reference System'`;
  - `_PLACEHOLDER_MARKERS = (REFERENCE_SYSTEM_MARKER, 'Current ICD standard')`.
- **`o3_attribute.py`.** `__check_reference_system` uses `REFERENCE_SYSTEM_MARKER`.
- **`tests/test_fix_o3_schema.py`.** Asserts `fx.REFERENCE_PREFIXES == o3_standard_value._PLACEHOLDER_MARKERS`.
- **`column_name_for`.** The parameter is renamed (for example `has_values`); every caller is updated.

### Tests

- **`RULES_LITERALS` (item 11).** The guard walks every function in `rules.py` that can return a string literal, with
  the same collector. Each such function must be in `RULES_LITERALS` or in a new `NOT_CODED_FUNCTIONS` allowlist. Each
  allowlist entry has a one-line reason, for example reason strings and labels that never reach a coded column. A new
  literal-returning function in neither fails the test.
- **`test_ac7` mapping (D4).**
  - A table in the test module, `COVERED_ELSEWHERE`, maps each unseeded `HCO_*` convert (from the decisions
    `type_changes`) and backfill to a covering `(table, column)`.
  - `test_ac7` asserts:
    - the keys equal the unseeded set it already computes, plus the `HCO_*` backfills;
    - each covering entry is in `real.checks` / `real.backfills`, or in the synthetic checks, with the same from/to
      type pair or the same backfill kind (coded or plain, NOT NULL).

    The type pairs are read from the decisions file and the snapshots, not typed by hand.
  - The comments that say these columns have no value check are reworded.
  - No fixture changes.
- **The real join total.** `test_real_migrated_database_has_one_coded_foreign_key_per_coded_column` asserts
  `_assert_codes_join_their_attribute(real.database, schema) == N`.
  - N depends on the seeder fills, parent rows, history rows and backfills, so it cannot be derived locally.
  - **Procedure (an orchestrator step after the PR opens, not a subagent task):**
    1. The first push asserts `> 0` and prints N with a per-table breakdown to the integration log.
    2. Read N from that run, pin the literal with a comment giving the breakdown, and push again.
    3. `integration` re-runs on the labelled PR (`synchronize`).

    The merge never happens on the placeholder.
- **Accepted-code control.**
  - `test_a_value_name_in_a_coded_column_is_rejected_on_the_2026_build` also inserts the `Male` code (resolved through
    `StandardValueCodes`) and expects success, rolled back.
  - `_curly_label_rows` compares `StandardValueItemName COLLATE Latin1_General_BIN2 = ? COLLATE Latin1_General_BIN2`.
    Both sides are collated (vault: [[string-agg-concat-over-bin2-columns-throws-collation-conflict]]).
- **`scripts/mssql_integration.sh`.** `coded_values_round_trip` gets the FK name from
  `foreign_keys.coded_foreign_key_name` through Python (a heredoc like the script's others; lowercased for the
  match), not from a literal. The comment that names `fk_patient_sexatbirthid` is reworded.
- **The deprecated flag (D10).**
  - `--include-lookup` / `include_lookup=True` is dropped from every file under `tests/`, including:
    - `test_psql_history.py`, `test_installed_entry_point.py`, `test_migration_fixtures.py`, `test_lookup_labels.py`;
    - `test_migration_script.py`, `test_migration_cli.py`, `test_cli.py`, `test_workflow.py`,
      `test_coded_foreign_keys.py`, `test_standard_list_constraint_names.py`;
    - `fixtures/ddl/README.md`.
  - Only the tests in `DEPRECATION_TESTS` keep it, keyed by `file::Class::test` (or `file::Class` for a class-level
    docstring):
    - `test_cli.py::TestMainIntegration::test_include_lookup_is_a_deprecated_no_op`;
    - `test_cli.py::TestMainIntegration::test_include_lookup_raises_no_python_deprecation_warning`;
    - `test_migration_cli.py::TestIncludeLookupIsDeprecated` (the class: its four tests and its docstring).
  - **The two borderline tests:**
    - `test_cli.py::TestMainIntegration::test_include_lookup_generates_insert_commands` drops the flag and is renamed:
      the lookup INSERTs are emitted by default.
    - `test_coded_foreign_keys.py` `test_canonical_build_flags_always_include_the_lookup` passes
      `include_lookup=False`, which proves the argument is ignored.
  - **Module-level matches go:**
    - the constants in `test_migration_cli.py`, `test_migration_fixtures.py`, `test_migration_script.py` and
      `test_psql_history.py`;
    - the comment in `test_migration_mssql.py`, reworded so the regex does not match it.
  - **The hygiene test** maps each match to its enclosing function or class with `ast`. A function's span starts at its
    earliest decorator.
- **`RowSchema` accessor.** `RowSchema` gets a public `attribute_of(table, column) -> str` (NumPy docstring), and
  `rows.py` and `tests/test_aria_load_mssql.py` use it.
- **`_insert` (D11).**
  - When a NOT NULL column with an FK to `StandardValuesLookup` (read from `sys.foreign_keys`) is not among the
    caller's values, `_insert` fails with a fixed message: pass a code for the column.
  - Other columns keep today's fillers.
  - The docstring states the limit.
- **NumericCode negative.** `test_the_preflight_coded_foreign_key_probe_passes_on_the_rebuilt_database`
  (`tests/test_aria_load_mssql.py`) also asserts that `o3_probes.CODED_FK_SQL` gives 0 for a FAKE_NotACol referenced
  column. It uses `_scalar` from that module, and the argument order follows `CODED_FK_SQL`.
- **Naming.** `coded` -> `named` in `tests/test_standard_value_lists.py`.
- **`_drop_login`.** It moves to a new `tests/mssql_logins.py`, which both container modules import. This is the
  first `tests.*` helper import in the container modules, so `test_container_test_names.py`'s from-import check is
  extended to `tests.*` modules: each `from tests.x import name` must resolve. Attribute chains through a `tests.*`
  alias stay out of scope, as the docstring says.
- **`probe_conn`.** It keys on `o3_probes.VERSION_SQL`, `VISIBLE_SQL` and `CODED_FK_SQL` by identity or equality, not
  by substring.
- **`test_container_test_names.py`.** It resolves string patch targets (D6), with self-tests: a missing patched name
  fails, and a present one passes.
- **Docstring.** The `test_ddl_golden` docstring is reordered to (6), (6a).

### Docs

- **`src/Resources/migrations/README.md`:** the 253 run-time guard, the pre-`COMMIT` count check and their messages,
  and `include_lookup` as a required flag.
- **AGENTS.md:** the project structure lists `tests/mssql_logins.py`, and the coded bullet names the run-time 253
  guard. The rt_dvh marker lines are untouched.
- **README.md:** only where an existing sentence becomes wrong. For example, if it says the ingest connection message
  covers any setup fault.

## Acceptance criteria

### Migrations
1. `_check_flags("phi_allowed")` raises `ValueError`, and so does `_check_flags("")`. `migration_script`,
   `lookup_refresh_script` and `adopt_build_flags_script` all refuse flags without `include_lookup`.
   `_check_flags(canonical_build_flags())` passes.
2. Every generated migration script and refresh script holds the 253 guard in its guard batch, before
   `BEGIN TRANSACTION`. The real-pair, synthetic-pair and refresh script-text tests pin it, and the guard fits the
   existing THROW-shape tests.
3. **Container test of the run-time guard:**
   - it uses a dedicated database, not the module-scoped `real` one;
   - it adds FAKE_ FKs to the lookup until exactly 253 reference it, and the refresh script passes;
   - one more FK, and the script stops at the guard with the fixed guard message, the database unchanged
     (`_run_unchanged`, in both `MODES`).

   **The pre-`COMMIT` count check:**
   - It is pinned in script text (unit).
   - **Container test.** The synthetic step lowers the FK count (2 -> 1), so it can never trip the check. The test
     therefore uses the real pair:
     - a dedicated, empty `O3_20250128_Fixed` build (161 coded FKs), with F FAKE_ FKs added;
     - F is chosen so that 161+F <= 253 before the step and 218+F > 253 after it (F in 36..92);
     - generation still passes (`max(161, 218)` <= 253);
     - no rows are seeded, so the `HCO_*` copy checks pass.

     The step stops with the fixed message and the database unchanged (`_run_unchanged`, both `MODES`).
   - **Rendering.**
     - The message goes through `@msg` (or a `N'guard:`-style literal), so `test_messages_never_carry_a_stored_value`
       still accepts it.
     - The count uses an inline `IF (SELECT COUNT(*) ...) > N`, not `DECLARE @n int`, so `_precheck`'s batch match is
       not disturbed.
     - The guard batch's `SET XACT_ABORT ON` lasts for the session, so the THROW rolls back the step.
4. Unit tests of the count after the step:
   - `_kept_lookup_fks` counts every FK to the lookup on the kept tables of a synthetic snapshot;
   - a `migration_script` test (old snapshot changed with `dataclasses.replace` so a `keep`-removed table carries
     coded FKs, limit or `coded_columns` monkeypatched) raises `MigrationScriptError` when the `to` coded count plus
     those FKs is above the limit, and passes with one fewer.
5. `_membership` has no plain-source branch. Calling it with `old.coded` false raises `MigrationScriptError`, and a
   unit test covers that.
6. A unit test (synthetic snapshots) renames a coded column whose target list drops a code. The script holds the drift
   warning for the column under its old name, and holds no `membership` check for it.
7. `value_codes` and `_code_index` raise `SnapshotError` on a length mismatch.
   - `check_decisions` turns it into a `DecisionsError` problem;
   - `draft_decisions` raises `DecisionsError` (reached by monkeypatching the snapshot);
   - `migration_script` raises `MigrationScriptError`.

   Each path is unit-tested. No message names a code.

### StandardValueCodes
8. A synthetic model in which a coded attribute shares its string code with a plain one raises `ValueError` naming only
   the string code, and so does one with two coded attributes. `StandardValueCodes` constructs for the packaged schema
   and for every schema in `tests/test_attribute_to_column.py` `_BUILDABLE`, clean and raw.
9. The unknown-attribute test of `codes_for` asserts `"O3_" not in str(exc)`.

### ingest-dicom
10. A CLI test makes the packaged schema SHA computation raise `FileNotFoundError`; the output is
    `Error: ingest failed (FileNotFoundError)`, not `MSG_O3`. A second test makes the `O3Writer` constructor raise
    `RuntimeError`, with the same result.
11. The connection paths still print `MSG_O3` with the original class name, and their CLI tests pass:
    - `create_connection` raising;
    - the factory raising inside `schema_refusal`;
    - `cursor()` raising.

    The message is printed outside the `except` (nothing chained), and the two writer unit tests expect
    `O3Unreachable` carrying the original class name.

### Wording and naming
12. `test_fix_o3_schema` pins `REFERENCE_PREFIXES == _PLACEHOLDER_MARKERS`. `o3_attribute.py` holds no
    `'Reference System'` literal. The Fixed JSON test (re-run the tool, compare bytes) still passes.
13. `column_name_for` has no parameter named `has_standard_values`. A test asserts that with `inspect.signature`.

### Tests and scripts
14. **`RULES_LITERALS`:**
    - every literal-returning function in `rules.py` is in `RULES_LITERALS` or `NOT_CODED_FUNCTIONS`;
    - a self-test adds a synthetic function source and the guard flags it.
15. `test_ac7` asserts `COVERED_ELSEWHERE`:
    - its keys equal the unseeded `HCO_*` converts and backfills;
    - each covering column is value-checked, with the same type pair or backfill kind (read from the decisions file
      and snapshots).

    No fixture file changes.
16. The real pair's migrated join total is asserted exactly. The literal comes from an `integration` run, and a
    comment gives its breakdown.
17. The 2026 value-name rejection test also proves a valid code is accepted. `_curly_label_rows` uses BIN2 on both
    sides.
18. `mssql_integration.sh` has no `fk_patient_sexatbirthid` (code or comment). Its FK name comes from
    `coded_foreign_key_name`.
19. **The deprecated flag:**
    - a repo-hygiene test asserts that every file under `tests/` that matches `--include-lookup|include_lookup=True`
      is in `DEPRECATION_TESTS` (by file and test name), apart from that test itself;
    - the installed-wheel test builds without the flag.
20. `tests/test_aria_load_mssql.py` does not read `_attribute_of`, and `RowSchema.attribute_of` has unit tests.
21. `_insert` refuses, with a fixed message, a NOT NULL lookup-FK column the caller did not pass, and its docstring
    states that. No container test hits the branch today: it is reviewed, not run.
22. The NumericCode negative assertion is in
    `test_the_preflight_coded_foreign_key_probe_passes_on_the_rebuilt_database`.
23. **Helpers and keys:**
    - `_drop_login` is defined once, in `tests/mssql_logins.py`;
    - `probe_conn` keys on the `o3_probes` statement objects;
    - the `tests/test_standard_value_lists.py` variable is renamed.
24. **`test_container_test_names.py`:**
    - it resolves string patch targets, with self-tests for a missing and a present name;
    - its docstring lists the remaining limits;
    - the container modules still pass.
25. The `test_ddl_golden` docstring lists (6) before (6a).

### Gates
26. **Local runs:**
    - `uv run --extra dev ruff check .`: clean in the worktree;
    - the full suite with `PYTHONUTF8=0` / `-X utf8=0`: passes;
    - every container module collects.
27. **DDL.** Generate the default build (AGENTS.md flags, MSSQL and PSQL) at `24c8f5e` and at HEAD. Their SHA-256
    values are equal, and `test_ddl_golden` passes.
28. **CI.**
    - Every required check passes.
    - `integration` is not a required check, but the merge waits for it on the head SHA. It passes with every
      container test run and none skipped.
    - The container test count rises from 86 by exactly the number of new container tests.
29. **Docs.** `src/Resources/migrations/README.md` and AGENTS.md describe the guard and the required flag, and
    `test_docs_commands` passes.

## Failure handling

- **The 253 guard** fails closed. Generation refuses with `MigrationScriptError`, and at run time the guard `THROW`s
  before the transaction.
- **A duplicate string code** fails at `StandardValueCodes` construction, and is never written:
  - load-aria aborts in preflight (`MSG_SCHEMA`);
  - ingest-dicom aborts the run before discovery (`Error: ingest failed (ValueError)`); nothing is written.
- **ingest-dicom faults** that are not about the connection reach the existing generic handler. The run aborts, and
  nothing is written.

## Delivery and validation

- One PR from `feat/258-coded-hardening-pr2` to `master`, with the `integration` label.
- `/dev` auto-merges once the required checks, `integration` and the one review round are clean.
- The PR body says "Closes #258" and "Closes #262".

## Deferred (not missing work)

- #34 (value_remaps) needs re-scoping, and stays out.
- A junction table for multi-value coded attributes is out; it needs a new issue.
- Rebuilding the user's O3 database is an ops task, not code.
- `docs/specs/2026-12-02-o3-2026-schema.md` stays historical.
