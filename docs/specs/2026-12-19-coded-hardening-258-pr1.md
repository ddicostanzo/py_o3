# #258 PR 1: placeholder-only lists are not coded; shared O3 probes

- Date: 2026-12-19
- Branch: `feat/258-coded-hardening`
- Issue: #258 (deferred findings of PR #257). This is PR 1 of 2. #258 stays open for PR 2.
- Status: REVIEWED

## Background

PR #257 (#253) made every coded `...Id` column hold the O3 `NumericCode`, with a foreign key to
`StandardValuesLookup(NumericCode)`. Its review round deferred a list of findings to #258. The top one: without
`--clean`, a standard values list that holds only a placeholder entry ("Reference System(s) for Values: ..." or
"Current ICD standard ...") counts as coded. The column becomes `varchar(32)` with a lookup FK, and the only code the FK
accepts is the placeholder's, so real values (for example an ICD code) are refused.

The user decided this item on 2026-12-18: such a column is **not coded, but keeps its `...Id` name and its old type**.
Rejected then: dropping the `Id` suffix (it would need a golden exception) and refusing such builds.

In the 2026-12-19 interview the user split #258 into two PRs. This spec covers PR 1:
- the predicate split;
- the probe and SHA hardening of both writers;
- the matching docs.

PR 2 will cover the migration-script items, the `StandardValueCodes`/`diff` error-type items, and the test and doc
polish.

## Problem

- **Non-clean builds** (`py-o3` without `--clean`) of the raw 2026 schema, the 2025 `_Fixed` schema and the 2025-07
  schema get uncodable coded columns:
  - 2025 `_Fixed`: 1 placeholder-only list (`DiagStaging_PrimaryICDCodesWhenTreatingSecondary`).
  - raw `O3_20261106.json`: 12 lists (for example `DiagStaging_ICDCode`).
  - `O3_20250709.json`: 6 lists.
  - `O3_20250128.json` and `O3_20250119.json`: 6 lists each.

  The packaged default (`O3_20261106_Fixed.json`) has none, so the default build and both writers are not affected
  today.
- **The ingest probe skips the schema SHA.** `ingest-dicom`'s probe (`O3Writer.check_coded_schema`) checks only the
  coded FK. A 2025 database built by this generator passes it. A relabelled code shared by the 2025 and 2026 releases
  would then be accepted and decode to the 2025 label. load-aria already checks the SHA.
- **A permission problem reads as "rebuild".** In both probes, a login with no permission on `StandardValuesLookup`
  gets `OBJECT_ID(...) = NULL`. The abort then says the database predates coded columns and must be rebuilt, which
  misleads the operator.
- **A raw driver error.** ingest-dicom reports an unreachable O3 at the probe as `ingest failed (OperationalError)`,
  where load-aria says `cannot open the O3 connection (<Class>)`.
- **Duplicates.** Both writers repeat the literal `"StandardValuesLookup"` and the probe SQL. A test pins the copies
  equal.

## Users and workflow step

- **The physicist or data engineer** who builds an O3 database (`py-o3 ...`), then loads it with `load-aria` or
  `ingest-dicom`.
- **The failure mode.** Every behaviour change in this PR is loud: a refused build, a refused insert, or a preflight
  abort. None of it changes a stored value or the treatment data a writer stores. It only decides whether a write may
  start, and which message an abort prints.

## Constraints

- **Safety: no clinical output changes.** The default `--clean` build of the packaged schema gives byte-identical DDL
  (218 coded columns, same text). The writers' row values are unchanged.
- **PHI:** none enters or leaves anywhere new.
  - Probe messages are fixed text. They name tables and exception classes, never values.
  - Tests use `SYNTHETIC_`/`FAKE_` data only.
  - The container test creates a database user with a `FAKE_`/`SYNTHETIC_` name.
- **FHIR:** not applicable.
- **2025 DDL goldens are never edited** (`tests/fixtures/ddl/*.sql`). Allowed deltas live in `tests/test_ddl_golden.py`.
- **Probes stay driver-free.** ingest-dicom's dry run must not import pyodbc, so the shared probe module must not either
  (directly or through its imports).
- **Tests mock `O3Attribute` with `MagicMock`** (`tests/test_attribute_to_column.py:20`), with value lists of plain
  strings. A new property read through a mock is a truthy `Mock`. So the predicate is exposed as **functions over the
  attribute's value list**, not as new `O3Attribute` properties.
- **One definition of "coded"**: vault [[two-validators-define-valid-differently-derive-dont-duplicate]]. Every consumer
  calls the shared predicate; none re-derives it.

## Premises (confirmed by the user)

- **Mixed lists are untouched.** A placeholder next to real values stays coded, and its code stays legal; its lookup row
  exists, so the FK accepts it. User: "Leave as is".
- **Lookup rows do not change.** Placeholder rows remain in `StandardValuesLookup`, so the non-clean 2025 goldens still
  match their lookup INSERT block.
- **A non-clean database built before this change is rebuilt.** It has the placeholder-only columns as `varchar(32)`
  with a lookup FK. There is no migration support for the flip (user: "Rebuild only").
  - A later `migrate` step that touches such a column stops at the catalog guard (type differs). The real 0001 step does
    touch the 2025 column (it is renamed).
  - A step that doesn't touch it leaves a stale but harmless FK: lookup rows are only ever deactivated, never deleted.
- **The real migration 0001 changes shape** (verified by simulating `migration-draft` with the new predicate).
  `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId -> PrimaryICDCodesWhenTreatingSecondary` was the only nullable
  coded->plain `copy` toggle. It becomes a plain column rename: draft toggles go from 12 to 11 and column renames from 6
  to 7, with no type change. The user chose to handle this fallout in PR 1 ("Move it to renames"):
  - `tests/fixtures/migrations/expected_draft_20250128_to_20261106.json` is regenerated with `migration-draft`;
  - in `tests/fixtures/migrations/real/0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json` the entry moves from
    `toggles` to `renames.columns` with decision `rename`, keeping its reason;
  - the container test that relied on the column failing closed becomes a positive test, and nullable fail-closed
    coverage stays at unit level.
- **No build-time notice.** The docs state the rule, and the build prints nothing new (user: "Docs only").
- **ingest-dicom checks only the SHA**, not `phi_allowed` (user: "SHA only").

## Approaches considered

- **Predicate home**:
  - **Chosen: in `base/`.** `is_placeholder_value(name)`, `has_standard_values(attribute)` and `is_coded(attribute)`
    are module functions. The `--clean` filter uses the same `is_placeholder_value`, so there is one placeholder
    definition.
  - Rejected: a helper next to `column_name_for`, which would leave two placeholder definitions.
- **Probe sharing**:
  - **Chosen: a new driver-free `src/sql/o3_probes.py`.** It holds the probe SQL, `expected_schema_sha256` and the
    fixed messages, and both writers import it. It sits under the existing `sql` package, so no `only-include` change
    is needed.
  - Rejected: keeping two copies with a pin-equal test.
- **Permission message**:
  - **Chosen:** a separate visibility step with its own message, plus a coded-FK probe that also requires the
    referenced column to be `NumericCode`.
  - Rejected: a reworded single message; a visibility step without the column check.
- **Proof of the permission path**:
  - **Chosen:** one container test per writer, plus a positive control.
  - Rejected: mocked cursors only.

## Design

### Predicate split

- `is_placeholder_value(name: str) -> bool`: True when `'Reference System' in name` or
  `'Current ICD standard' in name`. This is exactly today's `--clean` filter test (case-sensitive substring).
- `has_standard_values(attribute) -> bool`: the value list is not empty. This is the **naming** predicate: the `Id`
  suffix and the String type (`__set_standard_values_data_type`).
- `is_coded(attribute) -> bool`: at least one entry of the value list is not a placeholder. Entries are read with
  `str(value)`, which is `O3StandardValue.value_name` for real entries and works for plain-string mocks. This is the
  **coding** predicate: `varchar(32)`, the lookup FK, the `EqualTo` DEFAULT code, `StandardValueCodes`, and the
  migration snapshot's `coded`.
- Consumers:
  - `AttributeToSQLColumn.column_name`: `has_standard_values`.
  - `AttributeToSQLColumn.is_coded`: `is_coded`.
  - `StandardValueCodes.__init__`: `is_coded`. A placeholder-only attribute is absent, so `is_coded(...)` is False and
    `codes_for`/`code_for` raise `UnknownStandardValue`.
  - `migrations/diff._column_def`: `coded = is_coded(attribute)`. A placeholder-only column keeps `values`/`codes` as
    today, with `coded=False`.
  - `O3Attribute.__clean_standard_values_list`: `is_placeholder_value`.
  - `foreign_keys.coded_columns` and `workflow.coded_foreign_key_constraints` already go through
    `AttributeToSQLColumn.is_coded`.
  - `etl/pipeline/loader.py` keeps `column_name_for(..., len(list) > 0)`, which is the naming predicate. It should call
    `has_standard_values` for clarity.
  - These also call `has_standard_values` by name:
    - `api/data_model.py:172`, the lookup rows; it keeps placeholder rows, so lookup rows don't change;
    - `O3Attribute.__clean_value_data_types` (`o3_attribute.py:97`).
  - `migrations/diff._code_index` (~509-517) reads only `coded` columns. A non-coded column's placeholder codes never
    count as relabels.
  - Docstrings that say the `Id` suffix means coded are rewritten to name the two predicates:
    - `standard_value_codes.py` (class docstring and `is_coded`);
    - `aria_load/rows.py` (~290);
    - `foreign_keys.coded_columns`;
    - `AttributeToSQLColumn.is_coded`, which also gets its NumPy Returns section (a #258 polish item);
    - `column_name_for`.
  - Tests that re-derive "coded" switch to the shared predicate or to `AttributeToSQLColumn.is_coded`:
    - `tests/test_ddl_golden.py` `_narrow_coded_columns` and `_strip_coded_foreign_keys` (~113, ~140);
    - `tests/test_attribute_to_column.py` (~410, the `_BUILDABLE` params);
    - `tests/test_standard_value_codes.py` (~204);
    - `tests/test_coded_foreign_keys.py` (~93).
- **Placeholder-only columns are text, even where a clean build is numeric.** In non-clean builds a placeholder-only
  column keeps the String type: `varchar(max)` on MSSQL, `text` on PSQL. For example
  `DistanceToPatientPrimaryResidenceDriving` is `decimal(19,9)` and `DiagStagingBreast` HER2/G/ODXRS are `int` when
  built clean. The user accepted this ("Accept, document it"), and the README says so.

### Shared probes (`src/sql/o3_probes.py`)

- **Contents:**
  - `expected_schema_sha256(schema_file)`, moved from `aria_load/preflight.py` and re-exported there so existing
    imports keep working;
  - `PACKAGED_SCHEMA_FILE`, defined once. `aria_load.preflight.SCHEMA_FILE` and `dicom_ingest.coded_values.O3_SCHEMA_PATH`
    become aliases of it.
  - the version SQL;
  - the visibility SQL (`OBJECT_ID(?, N'U')`). It is run for `Patient` and for `LOOKUP_TABLE_NAME`, each name bound.
  - the coded-FK SQL;
  - the fixed messages. `aria_load.preflight` re-exports each by name (`MSG_VERSION = o3_probes.MSG_VERSION`, ...), so
    `tests/test_docs_commands.py`, which collects `MSG_*` from `vars(preflight)`, still checks them against the README.
- **The coded-FK SQL also requires `NumericCode` as the referenced column.** It joins `sys.columns` on
  `fkc.referenced_object_id`/`referenced_column_id`, and the name is bound as a parameter.
- **Imports:** only `hashlib`, `pathlib`, and `sql.data_model_to_sql.foreign_keys.LOOKUP_TABLE_NAME` (or a constant
  moved to a driver-free place if that import pulls a driver; it does not today).
- **Step functions, composed by each writer.** Each step runs on an open cursor and returns its failure message or
  None. A step's SQL error is that step's failure; the driver message is never kept.
  - `check_version(cursor, expected_sha, require_phi)`: `MSG_VERSION_READ`, `MSG_VERSION` or, when `require_phi`,
    `MSG_PHI`.
  - `check_visible(cursor)`: checks `Patient`, then `StandardValuesLookup`. Returns `MSG_NOT_VISIBLE` formatted with the
    first table the login cannot see.
  - `check_coded_fk(cursor, column)`.

  load-aria composes them as version (require_phi), `AriaSourceKey` (its own step, unchanged), visible, coded FK, clock.
  Its order today is version, sidecar, coded FK, clock. ingest composes them as version (no phi), visible, coded FK.
- **Messages** (fixed text, shared). The new one:
  - `MSG_NOT_VISIBLE`: "{table} does not exist or the O3 login cannot see it; grant the login SELECT on {table}, or
    rebuild the database from the current DDL". `{table}` is only ever `Patient` or `StandardValuesLookup`, both
    constants.
  - `MSG_CODED_FK` keeps its current text.

  ingest prints each as `Error: <message>. Nothing was written` (as today's `CODED_SCHEMA_REFUSAL`), with exit 2.

### ingest-dicom

- `O3Writer.check_coded_schema()` becomes a check that returns the failure message (None when it passes), with the same
  short connection, rollback and close as today. The name may change; the plan decides.
  - The probe's own SQL error counts as a failure of the step it ran in. The driver message is never printed.
  - Opening the connection is still unguarded inside the writer.
- `dicom_ingest/cli.py` catches a failure anywhere in getting the probe connection and prints the message below. That
  covers the lazy import, `MSSQLConnection.create_connection(...)` and `.connection()`, as load-aria's `_open` wraps
  both create and connect. The message is
  `Error: cannot open the O3 connection (<ExceptionClass>). Nothing was written`, with exit 2. That is the same
  wording as load-aria's `MSG_O3` (shared constant).
- The expected SHA is the packaged `O3_20261106_Fixed.json`'s. That is the file ingest's `coded_values` builds its codes
  from.

## Acceptance criteria

### Predicate

1. `is_placeholder_value`, `has_standard_values` and `is_coded` exist in `src/base/` with NumPy docstrings. Unit tests
   cover:
   - an empty list;
   - a placeholder-only list (either wording);
   - a mixed list;
   - a real-only list;
   - plain-string entries.
2. `AttributeToSQLColumn` for a placeholder-only attribute gives:
   - `column_name` ending in `Id`;
   - `is_coded` False;
   - the `String` type map entry (`varchar(max)` on MSSQL, `text` on PSQL), not `varchar(32)`.

   For a mixed list the column is coded and `varchar(32)`, as today.
3. Generated non-clean 2025 `_Fixed` DDL (MSSQL and PSQL):
   - has `PrimaryICDCodesWhenTreatingSecondaryId varchar(max) NULL` (`text NULL` on PSQL), byte-equal to the golden
     line;
   - has no coded FK on that column;
   - `tests/test_ddl_golden.py` holds no allowance for that column. A test asserts that line matches the golden with no
     delta.
4. Coded column counts (`coded_columns`, MSSQL):
   - raw `O3_20261106.json` non-clean 236 (was 248), equal to its clean count;
   - 2025 `_Fixed` non-clean 161 (was 162), equal to clean;
   - packaged 2026 `_Fixed` 218 with and without `--clean`.

   `tests/test_coded_foreign_keys.py` pins these. More generally, for every schema in `_BUILDABLE`, the non-clean coded
   count equals the clean count. `O3_20250128.json` and `O3_20250119.json` each lose 6.
5. The default build is unchanged (structural pin, user's choice):
   - a test asserts that no value in any list of the packaged `O3_20261106_Fixed.json` is a placeholder, so
     `has_standard_values == is_coded` for every attribute there;
   - the 218 count holds clean and raw.

   During the run the orchestrator also compares the SHA-256 of the default MSSQL and PSQL DDL (AGENTS.md flags) at
   the base commit and at the head, and reports both in the PR body. The hash is not committed.
6. `StandardValueCodes(model)` for a non-clean model:
   - `is_coded` is False for every placeholder-only attribute;
   - `codes_for` and `code_for` raise `UnknownStandardValue` for them;
   - mixed-list attributes are coded and include the placeholder code.
7. Migration snapshot (`migrations/diff`): a placeholder-only column has `coded=False`. Its `values`/`codes` are as
   before. `_code_index` and `find_relabels` ignore non-coded columns: a test with a placeholder-only column whose
   placeholder is relabelled between two snapshots reports no relabel.
8. `O3Attribute` with `clean=True` filters with `is_placeholder_value`. The clean DDL goldens still match.
8a. Migration fallout (real 0001):
    - `py-o3 migration-draft` for 2025 `_Fixed` -> 2026 `_Fixed` with `--phi-allowed` reproduces the regenerated
      `expected_draft` byte for byte (`tests/test_migration_cli.py`). In it the PrimaryICD pair is under
      `renames.columns`, not `toggles`.
    - Every pinned migration count follows: 7 column renames and 11 toggles in the draft, and the real 0001 copy
      toggles go from 11 to 10. The pins are in:
      - `tests/test_migration_decisions.py` (~120);
      - `tests/test_migration_diff.py` (~500, ~507, and the `kinds` counts);
      - `tests/test_migration_script.py`: ~263 (`6 + 11 + 7` becomes `7 + 10 + 7`) and ~1221 (11 becomes 10, and the
        test name);
      - `tests/test_migration_mssql.py` (~718, `len(copies)` becomes 10; `due` at ~732 stays 12, with its comment
        updated).

      The plan re-greps for any other pin.
    - Real 0001 validates (`check_decisions`), with the pair under `renames.columns` and decision `rename`.
    - How 0001 changes (it is a test fixture, not shipped; no hash pins it):
      1. Draft 2025 `_Fixed` -> 2026 `_Fixed` with `--phi-allowed` into a temp file, only to confirm that 0001's entry keys per section match the draft's.
      2. Keep 0001's top-level keys exactly as they are; no `relabels` section is added.
      3. Give the moved pair decision `rename`, keeping its old reason.

      The resulting diff to 0001 is exactly that one entry moving from `toggles` to `renames.columns`. A plan task
      verifies this by diffing the parsed JSON.
    - The generated real migration script renames the column with no type change and no abort pre-check for it.
      `test_copy_toggle_is_a_rename_plus_alter_in_a_later_batch` uses another real copy toggle as its example.
8b. Container (integration.yml): on a 2025 non-clean database, `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId`
    accepts a `SYNTHETIC_` ICD-like text value (no FK refuses it). After the real 0001 migration that value is in
    `PrimaryICDCodesWhenTreatingSecondary`, in the current table and also when it lives only in history. This replaces
    `test_real_copy_toggle_on_a_nullable_source_aborts_on_any_stored_code`. Its seed at `tests/test_migration_mssql.py`
    (~622) follows the rename.
8d. The catalog guard is what stops a database built under #257 (that column `varchar(32)` with a lookup FK) from
    migrating with a stale FK. A unit test asserts that the real 0001 script's guard lists
    `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId` as `varchar(max)` NULL.
8c. A unit test pins nullable coded->plain copy fail-closed behaviour on a hand-built pair: the abort pre-check reads
    both the current and the history table. This may be an existing test, named in the plan if so.
9. The same predicate everywhere: one test asserts, for every attribute of every shipped schema, clean and non-clean,
   that these agree:
   - `AttributeToSQLColumn.is_coded`;
   - membership in `foreign_keys.coded_columns`;
   - `StandardValueCodes.is_coded`;
   - the snapshot's `ColumnDef.coded`.

   The shipped schemas are every schema in `_BUILDABLE` (`tests/test_attribute_to_column.py` ~346), each clean and raw.

### Probes

10. `src/sql/o3_probes.py` exists. Importing it, `dicom_ingest.o3_writer` and `dicom_ingest.cli` in a fresh interpreter
    does not import `pyodbc` (asserted via `sys.modules` in a subprocess).
11. `aria_load/preflight.py` and `dicom_ingest/o3_writer.py`:
    - the constants `CODED_FK_LOOKUP_TABLE` and `_CODED_FK_SQL` are removed from both modules;
    - the probe statements and table names both writers bind are the `o3_probes` objects themselves (identity checks
      with `is`), and the lookup name is `foreign_keys.LOOKUP_TABLE_NAME`;
    - the old pin-equal test is replaced by those identity checks.
12. The coded-FK probe passes only when an FK runs from `Patient.SexAtBirthId` to `StandardValuesLookup.NumericCode`.
    Mocked-cursor tests check the bound parameters: parent table, lookup table, column, and `NumericCode`.
13. Visibility:
    - when the visibility query returns 0 for `StandardValuesLookup`, both writers abort with `MSG_NOT_VISIBLE` naming
      `StandardValuesLookup`, not `MSG_CODED_FK`;
    - when it returns 0 for `Patient`, both writers abort with the message naming `Patient`.

    load-aria exits 2 with the preflight message; ingest exits 2 with `Error: <message>. Nothing was written`.
13a. The ingest test fakes follow:
    - the fake cursor in `tests/test_dicom_ingest_cli.py` (~76-86) answers the version, visibility and coded-FK
      statements;
    - the pinned probe statement (~308) and the `ingest failed (RuntimeError)` pin (~229-231) are updated to the new
      behaviour;
    - the imports of the removed constants in `tests/test_dicom_o3_writer.py` (~35, ~455-468) and
      `tests/test_aria_load_mssql.py` (~477, container-only) move to `o3_probes`.
13b. Container-only fallout (local runs can't catch it):
    - `tests/test_o3_writer_mssql.py` ~192-197 asserts on the new return (None / `MSG_CODED_FK`) instead of
      `is True`/`is False`;
    - every container database the ingest probe touches passes the version and visibility steps (its O3SchemaVersion
      row holds the packaged SHA). `database_without_coded_foreign_keys` still fails at the coded-FK step;
    - `tests/test_migration_mssql.py` no longer asks `_real_book().codes(...)` for the PrimaryICD column;
    - a grep of `tests/test_o3_writer_mssql.py`, `tests/test_aria_load_mssql.py`, `tests/test_migration_mssql.py`,
      `tests/test_integration.py` and the heredocs in `scripts/mssql_integration.sh` finds no renamed or removed
      symbol;
    - a local test imports each of those Python modules and resolves every module-level name it references from src
      (a collect-only run with `pytest --collect-only` on them passes locally).
14. ingest SHA check:
    - a version row with a different SHA aborts with `MSG_VERSION` (exit 2, nothing written, no plan connection
      opened);
    - a missing table, missing row or unreadable table aborts with `MSG_VERSION_READ`;
    - ingest does not require `phi_allowed` (a test with `BuildFlags` without it passes).
15. ingest: a connection failure at the probe prints `Error: cannot open the O3 connection (<Class>). Nothing was
    written` with exit 2. The driver message is not printed (a test leaks a sentinel string through the exception and
    asserts it is absent).
16. load-aria preflight order: version, `AriaSourceKey`, lookup visibility, coded FK, clock. Its messages, other than the
    new one, keep their text.
17. Probe messages never contain a value. The existing leak tests extend to the new steps: a driver error carrying a
    sentinel never reaches the message.

### Docs

18. README:
    - the load-aria preflight table and the ingest refusal list name the new visibility message and the ingest SHA
      check (`tests/test_docs_commands.py` and `tests/test_dicom_ingest_cli.py` README checks pass);
    - the paragraph on the O3 login's read access is updated to say the probe now reports a missing permission
      distinctly;
    - the README states that in a non-clean build an `...Id` column whose list holds only placeholders is not coded (no
      FK) and is text (`varchar(max)`/`text`), even where a clean build gives it a numeric type;
    - the README states that such databases built non-clean before this change are rebuilt.
19. AGENTS.md: the coded-columns bullet says an `Id` suffix no longer implies coded in non-clean builds and names the
    `base/` predicate. Its project-structure entry lists `sql/o3_probes.py`.

### Container tests (integration.yml)

20. For each writer, `tests/test_o3_writer_mssql.py` and `tests/test_aria_load_mssql.py`:
    - create a real SQL login and user, named with a `FAKE_` prefix, following the CREATE LOGIN / `_drop_login` pattern
      at `tests/test_o3_writer_mssql.py` ~206-248 (user's choice);
    - grant it SELECT on `O3SchemaVersion`, and for load-aria `AriaSourceKey`, plus what it needs to see `Patient`, but
      nothing on `StandardValuesLookup`;
    - run the probe over that login and assert `MSG_NOT_VISIBLE` naming `StandardValuesLookup`;
    - positive control: after `GRANT SELECT ON StandardValuesLookup` to the same login, the probe passes;
    - the login is dropped in a `finally`.
21. No change is needed in `scripts/mssql_integration.sh`. It builds 2025 non-clean (~60-65) and takes the coded FK
    count from the DDL file (~154), so it expects 161 on its own. The green integration run confirms it.

### Gates

22. `ruff check .` is clean, apart from the untracked `scripts/clinical_lattice_rerun.py`. The full suite passes with
    `PYTHONUTF8=0` and `python -X utf8=0`. CI and `integration` are green.

## Failure handling

- **SHA mismatch, unreadable `O3SchemaVersion`, invisible lookup, or missing coded FK:** each is a run-level abort
  before any write, with exit 2 and fixed text. Each failure is surfaced, none swallowed.
- **A probe SQL error** maps to the failure of its own step. The driver message is never printed, because it can quote
  a bound value or the connection string.
- **An unreachable O3:** load-aria `MSG_O3`; ingest the same text with the `Error:`/`Nothing was written` frame.

## Delivery and validation

- **Rebased** onto `origin/master` `273f101` (#260, rt_dvh v0.8.0) at spec time; rebase again before the PR if
  `master` moves again.
- **One PR into `master`** with the `integration` label. After a clean `/code-review` round, `/dev` merges it
  automatically (user: "Auto-merge when clean").
- **Merge gate.** No merge until both of these are green on the head SHA:
  - every required CI check;
  - the `integration.yml` run. It is not a required check, but criteria 8b, 13b and 20 are provable only there.

  Re-check both after any review-fix commit.
- **Venvs.** Each worktree uses its own venv under `C:/Users/dico01/.venvs/` (session: `py_o3-258`; task worktrees:
  `py_o3-258-<task-id>`), set in the shell only. Never the shared `py_o3` venv: `uv run` from a worktree re-points its
  editable install and rt_dvh pin.
- **Merging does not close #258.** The PR body says "Refs #258", and #258 stays open for PR 2.
- **No database rebuild is needed** for the default build. Non-clean databases built before this change are rebuilt.

## Deferred to PR 2 (not missing work)

- **`migrations/mssql_script.py`:**
  - `_check_flags` should require `include_lookup`;
  - the 253 count misses the coded FKs of a keep-removed table;
  - a coded->coded rename gets no membership pre-check in `_drift`;
  - `_membership` has an unreachable plain-source branch.
- **`api/standard_value_codes.py`:**
  - refuse two attributes that share a `string_code`;
  - the unknown-attribute test should assert `O3_` is absent from the message.
- **`migrations/diff.py`:** `value_codes`/`_code_index` should raise `DecisionsError`/`MigrationScriptError`.
- **Tests:**
  - the `RULES_LITERALS` AST guard covers only four functions;
  - `test_ac7` coverage, and pin the exact join total;
  - an accepted-code control and `COLLATE Latin1_General_BIN2` in the integration tests;
  - print the FK name from `coded_foreign_key_name` in the shell script;
  - drop the deprecated `--include-lookup` from tests;
  - stop reading `RowSchema._attribute_of`;
  - the `_insert` "FAKE" filler.
- **Polish:**
  - the `is_coded` Returns section;
  - the `test_ddl_golden` docstring (6a)/(6) order.

  If PR 1 rewrites either piece of text anyway, it fixes it in passing.
- `docs/specs/2026-12-02-o3-2026-schema.md` stays historical.
