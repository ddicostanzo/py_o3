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
