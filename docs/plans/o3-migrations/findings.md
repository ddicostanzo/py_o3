# Findings: O3 schema migrations (feature B)

Shared notes for every task. Read before exploring; append under `## <task-id>` when done (append only).

## Context
- Spec: `docs/specs/2026-12-03-o3-schema-migrations.md` (the contract; its "Spike results" section is verified
  SQL Server 2022 behavior — do not re-derive it).
- Plan: `docs/plans/o3-migrations/plan.json`; review log `plan-review.md`.
- Integration branch `feat/o3-migrations`; per-task branches `feat/<task-id>-o3-migrations`.
- Unit tests: `uv run --extra dev pytest -q --tb=short`. Container tests: `scripts/mssql_integration.sh` (~3 min,
  Docker); `scripts/` is gitignored, so `git add -f` new or changed files there.
- Pre-commit refuses more than 5 staged files: split commits. It runs ruff on changed files.
- PHI: no MRN, UID, ROI name or path in logs, output or messages; synthetic data uses `SYNTHETIC_`/`FAKE_`.
- Never edit `src/Resources/dvh_templates/` or raw `src/Resources/O3_*.json` downloads.
- A tmp-guard hook blocks deleting temp files outside your own scratch directory; create temp files with
  `mktemp -d` and remove them by literal path.
- Vault notes (read if your task touches them): `~/Documents/AI Vault/Engineering/Patterns/sql-server/`
  `temporal-history-table-test-and-teardown-traps.md`, `same-batch-alter-add-column-invisible-to-later-statement.md`,
  `mssql-server-image-doubles-as-pyodbc-test-client.md`, `on-update-cascade-multiple-cascade-paths-msg-1785.md`,
  `noexec-before-throw-suppresses-the-throw.md`, `try-convert-succeeds-while-changing-the-value.md`.

## Real 2025 -> 2026 pair facts (measured 2026-12-03)
- 6 renames (corrected from 7 by task-02), 5 with identical definitions (the relabel differs in its value list): DVHCurve.CummulativeDVH, PatientInformation.AlchoholDrinksPerWeekId
  (-> HistoryOfTobaccoUseId), ProviderReportedToxicity.ToxictyCodingSystemId, RTCourse.InvolvesReirradiation and
  ReirradiationDosesEvaluated (case-only), RTTreatedPlan.AdaptationOrRevisionOPlanName.
- 12 toggles; 9 change varchar(max) -> int (HCO_* count/time-point columns), 1 decimal -> varchar (coded),
  2 keep varchar(max).
- No NumericCode matches more than one column. 2025 `_Fixed` cannot be built with `--include-lookup` (issue #20).

## task-01
- **Canonical flags:** `canonical_build_flags(*, clean=False, include_lookup=False, include_patient_hash=False,
  phi_allowed=False) -> str` in `src/api/workflow.py` (keyword-only; sorted names, `,`-joined, `""` for none).
  Migration code imports it from `api.workflow`; never build the string by hand.
- **Signature change:** `o3_schema_version_table(schema_file, sql_server_type, build_flags: str)`; `build_flags` is
  required (the canonical string, not booleans). The INSERT is now
  `INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) VALUES ('<file>', '<sha>', '<flags>');`. Single
  quotes in the flags are doubled. Column order: `SchemaFile, SchemaSha256, BuildFlags, AppliedAt`; MSSQL
  `BuildFlags varchar(256) NOT NULL`, PostgreSQL `BuildFlags text NOT NULL`.
- **cli.py** builds the string from `args.clean / include_lookup / include_patient_hash / phi_allowed`.
- **Files changed:** `src/api/workflow.py`, `src/cli.py`, `tests/test_workflow.py`, `tests/test_cli.py`,
  `tests/test_ddl_golden.py` (literal `'include_lookup'` / `'clean,include_lookup'`), `tests/test_o3_writer_mssql.py`
  (fixture passes `"phi_allowed"`, test asserts it), `scripts/mssql_integration.sh` (new `build flags` check per load:
  2025 `include_patient_hash,phi_allowed`, 2026 `include_lookup,include_patient_hash,phi_allowed`).
- **Out-of-plan file:** `tests/test_o3_2026_ddl.py::test_fixed_ddl_identical_with_and_without_clean` compared whole DDL
  with and without `--clean`; the recorded flag now differs (`'clean'` vs `''`), so it asserts that as the only
  difference. Later tasks that touch the version INSERT must keep it consistent.
- **Gotcha:** the goldens in `tests/fixtures/ddl/` are unchanged (they end at the DVHIngestSource FK; the version
  statements are appended by the test from `o3_schema_version_table`).
- **Gotcha:** ruff (pre-commit) flags unsorted imports in touched test files; keep `canonical_build_flags` first in
  `from api.workflow import (...)`.
- Results: unit 1172 passed / 4 skipped; `scripts/mssql_integration.sh` passed (4 DDL loads x BuildFlags check, 4 writer tests).
## task-02
Package `src/migrations/` (`__init__.py`, `diff.py`); tests in `tests/test_migration_diff.py` (58). Data only; no SQL.
- **API** (`from migrations.diff import ...`): `snapshot_schema(path, *, phi_allowed, clean, include_lookup,
  include_patient_hash)` and `snapshot_model(model, *, same flags)` -> `SchemaSnapshot(tables: dict[name, TableSnapshot],
  build_flags: sorted tuple, schema_file)`. `TableSnapshot(name, numeric_code, columns, foreign_keys)`;
  `ColumnDef(name, text, sql_type, family, length, precision, scale, nullable, default, numeric_code, coded, values,
  source)`; `ForeignKey(name, table, referenced_table, text)`. `classify_diff(old, new) -> MigrationDiff`;
  `diff_table_pair(old_table, new_table) -> ColumnDiff` (use it for an accepted table rename);
  `compare_columns(old, new) -> DefinitionDiff`; `parse_sql_type`.
- **Snapshot = generator text.** `ColumnDef.text` is `column_creation_text` verbatim (`INT` for relationship columns, `int`
  for attributes, `[Key]` bracketed when reserved); `name` is unquoted. Columns are the generator's FK columns then
  attribute columns; identity, `HistoryUser` and the period columns are the same everywhere and are left out. Tables are
  keyed by the creator's `table_name` (sanitized string code). `default` is split from nullability (`NOT NULL DEFAULT '='`
  gives `nullable=False, default="'='"`). `length == -1` is `max`. `values` are raw `value_name`s (what the writer
  stores), de-duplicated, schema order. Duplicate table or column names raise `ValueError`.
- **Diff result** (`MigrationDiff`, all tuples, deterministic order): `added_tables`, `removed_tables`,
  `table_rename_candidates(numeric_code, old, new)`; `added_columns`, `removed_columns` (`ColumnRef(table, column)`,
  COMPLETE: candidates and toggles are an overlay, never subtracted); `rename_candidates` and `toggles`
  (`table, numeric_code, old, new` + `comparison: DefinitionDiff`; toggles also `direction` `plain_to_coded` |
  `coded_to_plain`); `type_changes(table, column, old_type, new_type, category)` with category `cross_family` |
  `narrowing` | `widening`; `nullability_changes`; `value_list_changes(added, removed)`; `fk_added`, `fk_removed` over ALL
  tables (including added/removed ones: filter on `ForeignKey.table`). `has_changes` is a convenience.
- **One decision per column:** the flat `type_changes`/`nullability_changes`/`value_list_changes` cover only columns that
  survive under the same name. A rename candidate's or toggle's pair changes live only in its `comparison`
  (`type_category`, `old_type`/`new_type`, `old_nullable`/`new_nullable`, `values_added`/`values_removed`, `.changed`).
  Do not draft a second entry from the flat lists. Columns of added/removed tables are not listed individually.
- **Matching rules:** candidate/toggle pairs are removed x added columns of the SAME surviving table with equal, non-empty
  attribute NumericCode (cross product when several match); equal coded flag -> rename candidate, differing -> toggle,
  never both. A column that keeps its name but flips coded (never seen) is emitted as a toggle with `old == new`.
  Relationship (FK) columns have no NumericCode and never match. Names are case-sensitive. Table candidates match on
  key element NumericCode. Different build flags between the snapshots raise `ValueError`.
- **Type families:** `number` = int types and decimal/numeric (spec pre-check text: "number -> narrower number
  (precision, scale, bigint -> int)"); `int` is precision 10 scale 0. In `number`, widening = neither integer digits nor
  decimal digits shrink (`int` -> `decimal(19,9)` widens, `decimal(19,9)` -> `int` narrows, `decimal(10,4)` ->
  `decimal(12,2)` narrows). `text` and `binary` compare length (`max` = infinity). Other same-family pairs with no known
  order (datetime2 -> date) are reported as `narrowing` so they get a decision. The generator's MSSQL `type_map` has one
  type per O3 type, so JSON can only produce the Integer <-> Decimal in-family change; varchar/precision cases are unit
  tested on hand-built `ColumnDef`s.
- **Real pair (2025-01-28 -> 2026-11-06 `_Fixed`, `phi_allowed=True`):** 19 added / 0 removed tables, no table rename
  candidates, 44 added / 32 removed columns, 6 rename candidates, 12 toggles (9 `varchar(max)` -> `int`, 1 `decimal` ->
  `varchar`, 2 `varchar` -> `varchar`), 7 surviving cross-family type changes (HPVStatus decimal -> varchar,
  LocationOfBiopsyAtDiagnosis, SiteImgTrtUnitInfoYearOfInstallation, SiteStaffCountID, O3Relationship.KeyElementGUID1/2,
  PerformanceScore.Value), 0 narrowings, 0 nullability changes, 19 value-list changes, 19 FKs added / 0 removed.
- **Discrepancy with the measured facts above (unresolved):** the classifier finds 6 rename candidates, not 7, under
  all four flag sets (`phi_allowed` x `clean`), and no NumericCode of a removed column reappears in any other table
  (no cross-table or added-table matches). The list in those facts names 6 as well. Matches total 18 = 6 + 12 toggles
  (with `clean=True`: 6 + 11). The source of "7" is not identified. The relabel (`AlchoholDrinksPerWeekId` ->
  `HistoryOfTobaccoUseId`) is NOT an identical definition: its value list differs (`comparison.values_added/removed`);
  the other 5 are identical.
- **Gaps (not in the criteria, not built):** default-only changes on a surviving column are not classified (the default
  is in `ColumnDef`; the generator emits only `DEFAULT '='`; the real pair has none, including candidate/toggle pairs); a changed FK definition shows as removed + added;
  `include_lookup`/`include_patient_hash` are only recorded in `build_flags`.
- **Gotchas:** `column_name_for` drops only up to the FIRST underscore, so synthetic codes must not contain extra
  underscores (`SYNTHETICT_A`, not `SYNTHETIC_T_A`) or the column is `TA`. `KeyElementTableCreator.columns` is empty until
  `sql_table()` (or the protected `_create_columns()`) runs; the snapshot calls `sql_table()` since pre-commit blocks private-attribute access on other objects. `src/migrations` needs no `pyproject.toml` change (`packages = ["src"]`).

## review-group-1
Wave review (Opus): no BLOCKING. Fixed in 85d3a09: dev-review-1-1 (diff.py `_flags` now derives from
`canonical_build_flags`), 1-3 (bare `varbinary` parses with length 1, SQL Server's default), 1-5 (NumPy docstring).
To file as `hardening` at the review round: 1-2 (`_type_category` returns None for same-size base-type changes such
as varchar(n)<->nvarchar(n); the generator cannot emit these today), 1-4 (default-only changes not classified),
generator emits bare `varbinary` for Image.DICOMIMAGE (a 1-byte column; pre-existing). Notes: 1-6 int->decimal(19,9)
classified as widening (lossless); 1-7 fresh-build test could use `create_tables`.

## task-03
`src/migrations/decisions.py`; tests `tests/test_migration_decisions.py` (67); fixture
`tests/fixtures/migrations/expected_draft_20250128_to_20261106.json` (MSSQL, `phi_allowed` only).
- **API** (`from migrations.decisions import ...`): `draft_decisions(from_path, to_path, *, phi_allowed, clean,
  include_lookup, include_patient_hash) -> dict`; `dumps_decisions(d) -> str` / `write_decisions(d, path)` (insertion key
  order, `indent=2`, `ensure_ascii=False`, trailing `\n`, UTF-8 bytes); `load_decisions(dict | path, schemas_dir, *, flags)
  -> ValidatedDecisions` (checks both files exist, are plain basenames, and match the recorded SHA-256, then validates);
  `check_decisions(decisions, old_snapshot, new_snapshot) -> ValidatedDecisions` (pure, no file I/O; what the tests use);
  `sha256_of(path)` (lowercase hex of the bytes, same as `O3SchemaVersion.SchemaSha256`); `DecisionsError(ValueError)` with
  `.problems: list[str]` (one message per problem, all reported together, each naming the entry as `Table.Col`,
  `Table.Old -> New`, or `table X`). `ValidatedDecisions(decisions, old, new, diff)`: `diff` is the EFFECTIVE diff (accepted
  table renames applied: the pair is in neither table list and its `diff_table_pair` column changes are merged in).
- **JSON shape** is exactly the plan's. Every draft entry has `decision: "TODO"` and `reason: "TODO"` (the curator writes a
  reason). Backfill entries: `value` + `reason` only. `type_changes[].note` is always present: the CONVERT text form for a
  to-text change (`... decimal(19,9) 1 -> '1.000000000'`, `int 1 -> '1'`), else `""`. Removal of a table has `column: null`.
  Toggle entries have no `note`, so the real pair's decimal -> varchar coded toggle carries no text-form hint (the shape
  criterion fixes the fields); its membership pre-check (task-04) is what protects it.
- **What the draft lists:** table rename candidates; column rename candidates; toggles; flat `type_changes` with category
  `cross_family` or `narrowing`; removals = removed columns NOT in any candidate/toggle as old + removed tables not in a table
  candidate; backfills = added NOT NULL columns NOT in any candidate/toggle as new. Real pair: 0 table / 6 column renames, 12
  toggles, 7 type changes (all cross-family, 4 with a text note), 14 removals, 10 backfills (2 pre-filled `Unknown`: both
  `IsBaselineId`; 8 `TODO`).
- **Hand check of the fixture** (done independently of the draft code from `classify_diff` + `ColumnDef.nullable`): 6 renames
  and 12 toggles equal the task-02 candidates; 32 removed columns - 18 paired = 14 removals; of 44 added - 18 paired = 26
  unpaired additions exactly 10 are NOT NULL and these are the 10 backfills, no nullable one listed; the 7 flat type changes
  are all `cross_family` (no widening listed); 0 nullability changes; no entry names any of the 19 added tables; no paired
  column appears in removals or backfills; coded backfill lists checked by eye (`IsBaselineId` has `Unknown`; `ComparisonTypeId`
  `>=,<=,...` and `MarginStatusId` Negative/Positive have no sentinel -> `TODO`).
- **Validation semantics** (task-04/05 may rely on them): a column entry names its table by the NEW table name (matters only
  after a table rename); a rename's `type_changes` entry names the NEW column. Computed per column, not per entry:
  `consumed` = old columns of accepted renames/copies, `produced` = their new columns. Removal required for every removed
  column/table not consumed; backfill required for every added NOT NULL column not produced, plus for a `new_empty` type
  change on a NOT NULL column; entries for consumed/produced columns are stale. `type_changes` entry required for flat
  cross-family/narrowing changes and for an accepted rename whose comparison is cross-family/narrowing; a copy toggle or a
  widening with an entry is stale. A pair still undecided (TODO) does not produce downstream "missing" problems for its
  removal, backfill or type change. The entry's `from_type`/`to_type` must equal the diff's. A backfill on a nullable target
  is stale. Coded backfill membership is exact against `ColumnDef.values`.
- **Decision: "change kind with no DDL mapping"** (the plan names no list): refused kinds are a type-change category outside
  `cross_family|narrowing|widening` and a same-name toggle (old == new; cannot be a `sp_rename`). `DDL_TYPE_CATEGORIES` is the
  module constant to extend. The current classifier produces neither, so tests inject them by monkeypatching `classify_diff`.
- **Open question for the planner (plan gap):** the criteria say nothing about what an accepted table rename implies for its
  columns. Implemented: the pair is classified with `diff_table_pair`, its column changes are validated with the same rules
  under the new table name, and `renames.tables` entries need `rename|not_rename` (not_rename -> removal entry for the old
  table; Patient/DVHCurve rename refused; shared source/target refused). Not handled: child tables' `<Table>Id` FK columns
  show up as removed + added columns needing their own entries; the real pair has no table candidates. The draft cannot list
  the renamed pair's column entries in advance (validation names what to add).
- **Gotchas:** `tests.test_migration_diff` builders (`_attr`, `_ke`) import fine from other tests (`tests` is a package).
  Synthetic codes need one underscore (`SYNTHETICT_A`). `Integer` -> `Decimal` is a widening (not listed), `Decimal` ->
  `Integer` a narrowing.
- Not built (deferred, not in criteria): validating `note`; checking decision files for unknown extra keys.

## review-group-2
Wave review (Opus) of task-03: one BLOCKING, fixed by the orchestrator.
- dev-review-2-1 (BLOCKING, fixed): an accepted table rename A -> B left each child's `AId`/`BId` FK pair as a removal
  plus a NOT NULL backfill, so the only passing curation dropped the parent link. New
  `decisions.implied_fk_renames(old, new, renames)` returns `(child, AId, BId)` for every child that references A
  before and B after; `_effective_diff` strips them for accepted renames, the draft omits them for every table-rename
  candidate, and they are optional while the rename is undecided. task-05 must emit `sp_rename` for each implied pair
  (call `implied_fk_renames` with the accepted table renames).
- Trivial, fixed: 2-4 (a rename's type_changes entry is checked against the pair's comparison), 2-5 (TODO detection
  ignores case and surrounding spaces).
- To file as `hardening`: 2-2 (not_rename of a parent table with a NOT NULL child FK needs a backfill that the FK
  re-add will always reject; fails loudly), 2-3 (plain-column backfill not type-checked; fails loudly at run time),
  2-6 (malformed shapes raise raw AttributeError/TypeError instead of DecisionsError).

## task-04 (orchestrator)
- Real fixture `tests/fixtures/migrations/real/0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json` (flags
  `phi_allowed,include_patient_hash`): 6 renames accepted; 11 toggles `copy` (the 2025 coded lists were single
  `None`/reference-note placeholders, so the columns held plain values), `SiteStaffSubspecialization` `new_empty`
  with the old decimal column kept; 7 type changes `convert`; all 14 removals `keep` (nothing destroyed;
  `DiagStagingHN.MarginStatusId` moved to `DiagStaging` upstream); backfills `=` for `DVHMetric.ComparisonTypeId`,
  `Unknown` for coded IsBaseline columns and plain text columns. `DiagStaging.MarginStatusId` has only
  Negative/Positive, so the fixture uses `Negative` marked FIXTURE ONLY: a real migration would have to invent a
  clinical value (to file as `hardening`: coded NOT NULL addition with no sentinel member).
- Synthetic pair `tests/fixtures/migrations/synthetic/` (flags `include_lookup,include_patient_hash,phi_allowed`):
  key elements `Patient` and `DVHCurve` keep their names because PatientIdentifierHash and DVHIngestSource reference
  them; everything else is `SYNTHETIC_`. Covers table rename `SYNTHETIC_Course -> SYNTHETIC_RTCourse` with child FK
  `SYNTHETIC_Plan.SYNTHETIC_CourseId`, plus the inner column rename `CourseIntent -> RTCourseIntent` (column names
  take the key element's StringCode after its first `_`); table drop `SYNTHETIC_Legacy`; keep `PlanOldNote`
  (NOT NULL, relaxed); drop `PlanObsolete` and `PlanKindId`; toggle `PlanKindId -> PlanKindCount` `new_empty` with
  backfill `0`; `PlanDose` decimal->int convert (narrowing); `PlanFractions` varchar->int convert; `PlanFlagged`
  varchar->bit `new_empty` (renamed aside); `PlanSite` backfill `Unknown`; lookup codes on `PlanStatusId`:
  `_9_1` relabeled Treated->Delivered, `_9_2` removed, `_9_3` added.
- Gap to file as `hardening`: the draft does not list column rename candidates inside a table-rename candidate; the
  validator asks for them once the table rename is accepted.

## review-group-3
Wave review (Opus) of task-04: no BLOCKING. Fixed: 3-1 (tobacco rename reason: 2026 adds e-cigarette members; the
plan criterion's "list is identical" wording is a plan text bug, criteria left frozen), 3-3 (NameOfUnit reason), 3-5
(MRN-shaped check added to the fixture PHI test).
**For task-05 and task-07 (seed constraints, dev-review-3-2):** in the real pair, these columns convert to `int` and
must be seeded with integer text for the happy path (AC6/AC7): the 9 `copy` toggles
`HCO_SiteCapabilities.SiteCapabilitiesTimePointValueId`, `HCO_SiteCount.SiteCountTimePointValueId`/`SiteCountValueId`,
`HCO_SiteImgTrtUnitInfo.SiteImgTrtUnitInfoTimePointValueId`, `HCO_SiteStaff.SiteStaffTimePointValueId`,
`HCO_SiteUnitCount.SiteUnitCountTimePointValueId`/`SiteUnitCountValueId`,
`HCO_SiteUnitUtilizationCount.SiteUnitUtilizationCountTimePointValueId`/`SiteUnitUtilizationCountValueId`, plus the
`convert` of `SiteImgTrtUnitInfoYearOfInstallation`. `O3Relationship.KeyElementGUID1/2` need 36-character GUID text.
`DiagStagingHN.HPVStatus` decimal 1 migrates to `'1.000000000'`. Seeding `'None'` into one of the int targets is a
ready AC10 "cannot convert" case; a stored e-cigarette-free tobacco label stays in-list, while a label 2026 dropped
(the reference note) triggers the drift warning on `PatientInformation.HistoryOfTobaccoUseId`.
To file as `hardening`: 3-4 (coded NOT NULL addition with no sentinel member forces an invented value; draft omits
column renames inside a table-rename candidate), 3-7 (single-`None` placeholder lists classified coded for some
columns and plain for others).

## task-05
`src/migrations/mssql_script.py`; tests `tests/test_migration_script.py` (89). No CLI, no file writes.
- **API** (`from migrations.mssql_script import ...`): `migration_script(validated, build_flags, *, schemas_dir=None) -> str` and
  `adopt_build_flags_script(build_flags) -> str` (both return text: pure ASCII, `\n`, `GO` alone on a line); `MigrationScriptError(ValueError)`
  (a change the script cannot express); constants `PREFIX` (`IF @@TRANCOUNT = 0 SET NOEXEC ON;`) and `HISTORY_USER`. `build_flags` is the
  canonical string (`api.workflow.canonical_build_flags`); it must be canonical and equal `",".join(validated.new.build_flags)` or
  `ValueError` (so task-06 passes the same flags to `load_decisions` and here). **`schemas_dir` is an addition to the brief's
  signature:** it is required (else `MigrationScriptError`) only when the step adds tables (their CREATE TABLE is the generator's
  `KeyElementTableCreator.sql_table()`, byte-equal) or the flags include `include_lookup` (the MERGE rows carry NumericCodes the
  snapshot lacks). The `to` file is re-hashed against `decisions["to"]["sha256"]`.
- **Batches, in order** (every batch after the guard starts with `PREFIX`): header (`:on error exit`, comments) / guard (ends
  `BEGIN TRANSACTION;`, no NOEXEC) / pre-checks + drift warnings / FK drops / table renames (table, history, PK column, implied child FK
  columns) / versioning OFF, then drops (table drop only) / column `sp_rename` (renames, copy toggles, `_pre_` asides) / column DDL
  (ALTER, DROP, ADD) / temporary default drops / new tables / FK adds / MERGE / version INSERT + COMMIT. Empty phases are skipped. Names
  after the table rename use the NEW table name; the guard, pre-checks and FK drops use the OLD table, OLD `<Table>History`, OLD column.
- **Guard:** `sys.tables`/`sys.columns` checks, then `TOP (1) ... ORDER BY O3SchemaVersionId DESC` through `sp_executesql` (a static
  `BuildFlags` reference fails at compile time, before any THROW); expected catalog in a table variable (type, length, precision/scale,
  nullability of every renamed/altered/dropped/kept/aside column, existence plus `<T>History` pairing of every touched table and of
  `StandardValuesLookup` with the flag). Error numbers 50001 guard, 50002 pre-check.
- **Decisions I made:**
  - *Comparisons use `COLLATE Latin1_General_BIN2`* (membership, drift, MERGE "differs", guard names): AAPM spelling fixes are often
    case-only, which the default CI collation would hide. Probed: `'ReIrradiation' = 'Reirradiation'` is false under BIN2, true under CI.
  - *Drift warnings cover current and history* (separate PRINT lines `warning drift: <T>.<c> (current|history): <n> stored value(s) not in the target value list`, only when the count is above 0), for EVERY surviving or renamed
    coded column (list changed or not), per the AC4 wording.
  - *Blank text test* is `LEN(TRIM(CHAR(9)+CHAR(10)+CHAR(13)+CHAR(32) FROM x)) = 0` (vault note on TRIM), not `LTRIM(RTRIM(x)) = ''`;
    probed on VALUES literals: tab-only and mixed whitespace give length 0 and `TRY_CONVERT(int, ...)` NULL or 0.
  - *Pure-ASCII script:* non-printable-ASCII characters in a literal become `N'..' + NCHAR(n)` (real schema has one value with curly
    quotes), so sqlcmd's file encoding cannot change what is compared.
  - *FK rule:* drop (with `DROP CONSTRAINT IF EXISTS`, old names, before any rename) every old FK in `diff.fk_removed` plus every FK whose
    subject or referenced table is changed (renamed, dropped, or any column op); py_o3-owned FKs (`DVHIngestSource` always,
    `PatientIdentifierHash` with `include_patient_hash`) take the same rule, text from the creators' `foreign_key`. Re-add: `fk_added`,
    plus dropped FKs the target keeps. A kept table's FK is left alone unless its parent is changed; re-added unless the parent is
    dropped ("not re-added"). Real pair touches `DVHCurve` (so `fk_DVHIngestSource_DVHCurve` is dropped and re-added) but not
    `Patient`; the Patient case is a unit test on a mutated snapshot.
  - *MERGE* source is a table variable filled by `INSERT ... VALUES` of 100 rows (the 1000-row VALUES cap; the real 2026 target has more
    than 1000 lookup rows). Rows use the same sanitizers as `StandardListTableCreator.insert_commands` (parity test); duplicate
    NumericCodes in the target raise `MigrationScriptError`.
  - *Temporary defaults* are `DF_mig_<n>`; kept only when the fresh build's `ColumnDef.default` equals the literal; when the fresh build
    has a different default it is re-added after the drop. `convert` to `varchar(max)` has no possible failure, so the pre-check
    batch carries a comment line instead of a never-true predicate.
  - *Check names:* `convert-text-to-value`, `convert-text-to-guid`, `convert-round-trip`, `convert-length`, `membership`, `not-null`.
    Messages: `pre-check <name> failed: <Table>.<column> (current|history): <n> row(s)`.
- **Refused (`MigrationScriptError`), not built:** ALTER/DROP/aside of a column that has a DEFAULT constraint (none in either real
  schema pair: only new tables carry the one `'='` default); a kept table that references a renamed table; a NOT NULL addition with no
  backfill (validation already prevents it). Deferred as `hardening`: those two refusals; text -> `decimal(p,s)` rounding is not
  checked (the spec's per-family rule has none; the real pair has no such conversion); a backfill value is not type-checked against
  its column (dev-review-2-3); `' 012'` text -> int is accepted (`TRY_CONVERT` succeeds, as the spec's rule says).
- **Zero-instance criteria:** neither fixture has a NOT NULL pre-check, a membership pre-check, a bounded-length text target, a
  widening ALTER, a rename with a type change, a kept table, or a touched `Patient`; they are covered by unit tests on small hand-built
  pairs (`tests.test_migration_decisions` builders plus `dataclasses.replace` on snapshots). Mutation spot checks (history scope off,
  quote doubling off, oldest row, FK re-add to a dropped parent) each fail tests.
- **Gotchas:** the MERGE contains `UPDATE`, so "no UPDATE/DELETE" tests skip exactly that batch and strip `ON DELETE/UPDATE NO ACTION`;
  sqlcmd prints `Caution: Changing any part of an object name ...` for every `sp_rename` (informational, exit 0); case-only column
  renames (`RTCourse.InvolvesReirradiation`) work with `sp_rename`; `ColumnDef.text` is used verbatim for nullable additions.
- **Container (SQL Server 2022, throwaway script under `mktemp -d`, removed afterwards; pattern of `scripts/mssql_integration.sh`):**
  from-DBs built on the host with `uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o <f> --phi-allowed
  --include-patient-hash` (real; the 2026 target with the same flags for comparison) and `-i tests/fixtures/migrations/synthetic/SYNTHETIC_O3_A.json
  -o <f> --phi-allowed --include-lookup --include-patient-hash` (synthetic; `_B.json` likewise); scripts from `load_decisions` +
  `migration_script(..., schemas_dir=...)`; container `docker run -d --rm --name py-o3-t05-$$ -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD
  mcr.microsoft.com/mssql/server:2022-latest` (random SA password, env only, cleanup trap); every load and apply is
  `docker exec -e SQLCMDPASSWORD <name> /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -b -d <db> -i /tmp/<file>`.
  **Results:** the real 2025 -> 2026 script (about 120 KB, 10 batches) and the synthetic script (13 batches) both exit 0 on the unseeded
  from-DB; catalog (non-history tables, columns, types, lengths, nullability) migrated vs fresh target differs only by the kept columns
  (real: 14 kept removals + the kept old `SiteStaffSubspecialization`; synthetic: `PlanOldNote` and `PlanFlagged_pre_SYNTHETIC_O3_B`);
  synthetic `StandardValuesLookup` ends with the target's active rows, `Retired` (absent) at `ActiveFlag = 0`, `Delivered` relabeled, and 4
  history rows (not the unchanged `Planned`); `O3SchemaVersion` has the two rows with BuildFlags. The adopt script on a 2026 build with
  `BuildFlags` dropped exits 0 and writes the flags on the existing row; re-running it stops at its guard (exit 1).
  **Probes** (synthetic `SYNTHETIC_` rows, not the criterion but worth keeping for task-07): a word, a blank (space + tab) and a history-row
  value in `PlanFractions`, and `1.5` in `PlanDose`, stop the script at the pre-check (exit 1, message table/column/check/count, the seeded
  word absent from the output, database unchanged); an out-of-list `PlanStatusId` prints the drift warning and the migration completes;
  re-running the applied script, wrong flags, no `O3SchemaVersion`, no `BuildFlags`, and a hand-altered `PlanDose` all stop at the guard with
  its message; with `:on error exit` removed and no `-b`, both the guard stop and the pre-check abort leave one version row and no new table.
- **Review round fixes (second commit):** the guard now also expects the renamed table's own `<Old>Id` column under the OLD table name
  (it is `sp_rename`d); the drift warning carries a check name (`drift`); the chunking test also pins the 2026 `@src` rows to
  `insert_commands()`. **Final container re-run on that code** (new `mktemp -d`, removed after): real and synthetic migrations and the adopt
  script exit 0 under `sqlcmd -b`; the adopt re-run exits 1 at its guard; catalog differences are the kept columns only (real 15 =
  14 kept removals + `SiteStaffSubspecialization`, synthetic 2); the 2026 lookup MERGE (1121 rows, 12 INSERT chunks) ran on a 2026 build with
  `--include-lookup`: exit 0, a hand-relabeled code and a hand-added code were reverted/deactivated (history 1 -> 3, i.e. only those two
  rows gained history), untouched codes none. Probes re-run: seeded word -> pre-check abort without the value; out-of-list history value ->
  drift warning, migration completes; re-run and hand-altered column -> guard stop.
- **Not verified on SQL Server:** the membership, NOT NULL, bounded-length and text -> GUID predicates have only unit-test coverage
  (generated text), no row ever hit them; the seeded probes exercised the text -> int and decimal -> int families only. task-07 should seed
  rows for the rest.

## review-group-4
Wave review (Opus) of task-05: two BLOCKING, one class, fixed by the orchestrator: a text conversion SQL Server accepts
while changing the value. Instances: text->int (`'-'`, `'+'` become 0; 4-1), text->bit (`'2'`, `'-1'` become 1; 4-2),
text->decimal rounding (4-4, deferred in task-05, now covered). Fix in `_convert_check`: text->number parses the
trimmed text exactly as `decimal(38,18)` and aborts on NULL or on any difference from the converted result;
text->bit accepts only `0`/`1`/`true`/`false` that SQL Server can convert. Verified on SQL Server 2022 with 20 probe
values (all aborts and passes as expected); the spec's per-family rule is updated to match. Trivial: 4-6 dead
`history=` switch removed.
To file as `hardening`: 4-3 (pre-check reads hold no lock; assumes no concurrent writers), 4-4 remainder (text->date
depends on the session's date language), 4-5 (`DF_mig_<n>` names can clash across steps), 4-7 (drift warnings read
unchecked objects; safe rollback), 4-8 (py_o3-owned FK re-add if Patient/DVHCurve were renamed), 4-9 (untested
refusals), task-05's own refusals (DEFAULT-constrained column changes; kept table referencing a renamed table).

## task-06
`src/migrations/cli.py` (`main(argv)`, argv starts with the subcommand), dispatched from `src/cli.py` for `migration-draft` and
`migrate` like `ingest-dicom` (lazy import); tests `tests/test_migration_cli.py` (25); `src/Resources/migrations/README.md`; CLAUDE.md.
- **Usage for task-07:** `cli.main(["migration-draft", "--from", A, "--to", B, "-o", F, <flags>])`;
  `cli.main(["migrate", "--from", "<basename>", "-o", "<dir>", "--migrations-dir", D, "--schemas-dir", S, <flags>])`;
  `cli.main(["migrate", "--adopt-build-flags", "-o", "<file>", <flags>])`. Flags: `--phi-allowed --clean --include-lookup
  --include-patient-hash`; real fixture needs `--phi-allowed --include-patient-hash` (migrations dir `tests/fixtures/migrations/real`,
  schemas dir default = `src/Resources`); synthetic needs `--include-lookup --include-patient-hash --phi-allowed` with both dirs
  `tests/fixtures/migrations/synthetic`. Output `<dir>/<step stem>.sql`; exit 0 ok / 1 refused (stderr, nothing written).
  Script text is ASCII with `\n` (written with `newline="\n"`).
- **Behavior decisions:** flags are not validated against the step at migrate time (they select the snapshot and are written into
  the script's guard; a wrong set fails at the guard on the database). The whole chain (every `NNNN_*.json`, not only the walked
  part) is checked for unreadable files and broken links before `--from` is looked at. Validation and script generation run for
  all walked steps; all problems are reported together, prefixed with the step file name; files are written only afterwards.
  `--server psql` is refused first (also with `--adopt-build-flags`). `--from` must be a plain basename; `--from` with
  `--adopt-build-flags` is refused; a missing `--migrations-dir` is refused (not treated as empty). `migration-draft` creates the
  parent of `-o` and overwrites an existing file (as `write_decisions` does; a curated file can be clobbered: deferred).

## review-group-5
Wave review (Opus) of task-06: no BLOCKING. Fixed: 5-2 (NumPy docstring on `migrations.cli.main`). Verified by hand:
`py-o3 migrate` on the real fixture is byte-identical to `migration_script()`; package-relative defaults work from any
CWD. To file as `hardening`: 5-1 (a write failure part-way leaves earlier step files), 5-3 (malformed schema raises a
traceback instead of a clean refusal), task-06's own note (`migration-draft` overwrites an existing `-o` file, which
could clobber a curated decisions file), 5-4 (pre-existing: `packages = ["src"]` with `py-o3 = "cli:main"` likely
breaks a non-editable install).

## task-07
`tests/test_migration_mssql.py` (28 tests, env-gated on `PY_O3_IT_MSSQL_HOST` like `test_o3_writer_mssql.py`, so the unit suite skips it);
`scripts/mssql_integration.sh` now runs it in the same client-container pytest run as the writer test (one `pytest.out`, so the
"any skipped test fails the run" check covers both files). No generator change was needed: nothing in `src/migrations/` was touched.
- **Harness:** every database is built from `python src/cli.py ... -o` DDL, loaded with the image's `sqlcmd -b`; every migration script
  comes from `python src/cli.py migrate` (real: `--migrations-dir tests/fixtures/migrations/real`, `--phi-allowed --include-patient-hash`;
  synthetic: both dirs `tests/fixtures/migrations/synthetic`, `--phi-allowed --include-lookup --include-patient-hash`); scripts run with
  sqlcmd (`-b`, or no `-b` plus the `:on error exit` line stripped for the AC9/AC10 second mode). Seeding is pyodbc: `Seeder` fills every
  NOT NULL column with `SYNTHETIC_<column>` text (or 1 / 0 / a fixed date / a GUID) and creates parent rows for NOT NULL FKs from
  `sys.foreign_keys`; `Seed` = a row inserted then UPDATEd plus a row inserted then DELETEd, so each seeded table has 1 current and 2
  history rows. History is never written directly. Databases are dropped at module end (`DROP DATABASE`, no table teardown, so no
  OFF/DELETE/ON). Catalogs are sets of tuples (case-sensitive names; column order, FK/PK/index names, default names are not selected) over
  tables + history pairing, columns (type, length, precision, scale, nullability, identity, generated-always, default text), FKs (columns,
  actions) and indexes (key and included columns).
- **Tests:** AC6 `test_ac6_real_catalog_equals_fresh_build` (catalog equals a fresh 2026 build; the migrated-only extras are exactly the 15
  `keep` columns x current+history, all nullable; the two `O3SchemaVersion` rows carry the canonical flags). AC7 `test_ac7_real_values_and_periods`
  (rename, copy-toggle and convert values in current and history for 25 columns over 16 tables, 10 backfills (every one of the 11 copy toggles, 7 converts, 6 renames and 10 backfills in the decisions file; the test asserts that coverage from the JSON), incl. `DVHMetric.ComparisonTypeId`
  `=`, row counts and `(id, ValidFrom, ValidTo)` of every surviving temporal table unchanged; drift warning printed under the pre-rename
  column name, never a value). AC11 x3 (synthetic catalog; values, `_pre_` aside, bit column empty, backfills `0`/`Unknown` in history,
  periods through the table rename, dropped `SYNTHETIC_Legacy`/`SYNTHETIC_CourseHistory`; an INSERT omitting the kept `PlanOldNote`, rolled
  back). AC8 (active lookup rows == fresh B, `Retired` and both `Kind` codes at `ActiveFlag = 0`, `Delivered` label, history counts: only the
  four changed codes gained a row, unchanged `Planned` did not; the lookup rows are UPDATEd once before migrating so "no new history row" is
  a statement about a row that has history). AC9 x10 (another version, no `O3SchemaVersion`, wrong flags, hand-altered `PlanDose`, re-run of
  an applied script; each in `-b` and in no-`-b`/no-`:on error exit` mode; non-zero exit in `-b` mode; guard message in the output;
  catalog and all-table data unchanged) plus the real-pair re-run. AC10 x8 + drift (word in a current row, word in a history row,
  whitespace-only, fractional `PlanDose`; both modes; message with table, column, check and count; seeded value not in the output;
  database unchanged) and the drift case (count warning, migration completes, value kept). Extra beyond the criteria: a real-pair
  `O3Relationship.KeyElementGUID1` holding a valid GUID plus 4 characters (SQL Server would cut it to 36) aborts at `convert-text-to-guid`.
  AC13 (second 2026 build, extra `FAKE_` version row, `BuildFlags` dropped, adopt script: `O3SchemaVersion` columns and indexes equal a
  fresh build's, both rows carry the flags, re-run stops at its guard with nothing changed).
- **Timings (SQL Server 2022 image cached):** the whole `scripts/mssql_integration.sh` took 47 s; the new file's 28 tests 30 s (real
  fixture setup incl. seeding and migration 4.3 s, synthetic 2.1 s, each AC9/AC10 case about 1 s). Loading a full real DDL takes about 0.5 s.
- **Verified by mutation:** with the `IF @@TRANCOUNT = 0 SET NOEXEC ON;` prefix removed from the generator, the no-`-b` AC9/AC10 cases fail
  ("catalog changed").
- **Gotchas:** drift warnings (and pre-check messages) name the table and column as they are before the migration (`AlchoholDrinksPerWeekId`,
  not `HistoryOfTobaccoUseId`); with every table seeded, one real run prints about 70 drift lines (any filler text is out of list), which
  is expected. `uniqueidentifier` comes back from pyodbc upper case. sqlcmd without `-b` still exits 0 after a THROW, so that mode
  asserts the message and the unchanged database, not the exit code. A `Seed` inserted then deleted must precede its children (children
  attach to the newest current parent row).
- **Deviations to know:** the criterion "every seeded text value carries the SYNTHETIC_ prefix" cannot hold literally: the nine
  `varchar(max)` -> `int` columns (the HCO `*TimePointValueId`/`*CountValueId`/`YearOfInstallation` set) need integer text and
  `O3Relationship.KeyElementGUID1/2` need GUID text, or the happy-path migration would abort at its own pre-check (review-group-3); the
  other text columns are `SYNTHETIC_`. The GUID-truncation test is an addition. The old `HCO_SiteStaff.SiteStaffSubspecialization` values
  (a kept column) are not asserted. `CLAUDE.md`'s command line for `scripts/mssql_integration.sh` still says "loads and writer end to end".
- **Still no SQL Server coverage** (zero-instance in both fixture pairs, unit-tested only): the membership pre-check abort, the NOT NULL
  pre-check, a bounded-length text target, a widening ALTER. To file as `hardening`.

## review-loop-pass-1
One review round over PR #25: wave review of group 6 plus the integration seams, a correctness bug review of the
full diff, and the spec axis against plan.json (all Opus). No reviewer reported a BLOCKING finding. All ACs MET.
- Fixed as blocking-class (treatment-data links): cr-1 / dev-review-2-2. The validator could demand a backfill for a
  new NOT NULL FK column (parent and child both renamed, or a parent `not_rename`), and any value would invent a
  parent link for every existing row. A new NOT NULL FK column on existing rows is now refused as a change kind with
  no safe mapping (test `test_new_not_null_fk_column_is_never_backfilled`).
- Fixed, trivial: cr-3 (a decided drop of `Patient`/`DVHCurve` is refused, like their rename), spec-2 (test oracle
  includes the number-narrowing overflow arm), dev-review-6-3 (sentinel date filler, not DOB-shaped), spec note on the
  binary-collation membership/drift comparison.
- Plan text bugs (criteria left frozen): task-04 "tobacco list is identical" (2026 adds e-cigarette members);
  task-07 "every seeded text value carries SYNTHETIC_" (int/GUID conversion targets must hold numeric/GUID text).
- Deferred to `hardening` issues (filed below in the PR body): cr-2 and every "to file" item above.
- Codex P1 on PR #25 (same as dev-review-4-3, filed as #28): fixed in this PR. The pre-check batch first takes
  `TABLOCKX, HOLDLOCK` on every current table it checks, held to COMMIT, so no concurrent writer can slip a value
  between a pre-check and its ALTER (history rows only change through the current table). Test
  `TestPreCheckLocks`; container suite green. Codex P2 (DF_mig names across steps) deferred: #27.

## review-loop-pass-1-verify
Opus verification of the blocking-class fixes only: cr-1 (2885256) VERIFIED, every scenario refused, fixtures still
validate; Codex P1 locks (a723330) VERIFIED, every aborting-check table locked first, a second session's INSERT
timed out (Msg 1222) while the migration transaction was open. Draft-side noise noted on #29. Run is CLEAN.
