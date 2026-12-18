# Findings: coded columns store O3 codes (#253)

Spec: issue #253 (plan.json supersedes its TDD sketch where they differ). Triage: docs/triage/lookup-id-columns-store-text.md.
Plan: docs/plans/coded-columns-numeric-code/plan.json. Run 1 = PR A = task-01, task-02 (closes #19, #20).

Environment: the repo is on a network share; numpy fails to load from a venv there. Run everything with
`UV_PROJECT_ENVIRONMENT=<local-disk venv dir>` (local disk), e.g.
`UV_PROJECT_ENVIRONMENT=<local-disk venv dir> uv run --extra dev pytest -q --tb=short`.

Facts:
- 2026 _Fixed: 1350 values, codes unique, no empty codes; '=' for DVHMetric_ComparisonType is O3_0430040_00011.
- 2025 _Fixed: O3_0030070_00015 (DiagStaging_Histology, "Adenosquamous carcinoma") appears twice, identical.
  Distinct codes: 1055 raw, 1053 clean.
- Lookup labels today pass through leave_letters_numbers_spaces_underscores_dashes (table_generator insert_commands,
  mssql_script _lookup_merge_lines); 125 of 1350 2026 labels change, symbols become ''.
- mssql_script._lit already escapes for T-SQL (quotes doubled, non-ASCII via NCHAR, pure ASCII output).
- One 2025 value contains a curly quote (non-ASCII) -> MSSQL renders N'..' + NCHAR(8220) + ...
- Golden 2025 DDL files are never regenerated (tests/fixtures/ddl/README.md); deltas live in tests/test_ddl_golden.py.

## task-01
Files: src/sql/dialect.py, src/sql/dialects/{mssql,psql}_dialect.py (new `string_literal`), src/sql/data_model_to_sql/table_generator.py,
src/migrations/mssql_script.py, tests/test_lookup_labels.py (new), tests/test_ddl_golden.py, tests/test_migration_script.py, tests/test_cli.py.
Decisions:
- `MSSQLDialect.string_literal` holds the former `_lit` body; `mssql_script._lit` now delegates to it (output unchanged).
  PSQL: `'` doubled only; backslashes stay literal (standard_conforming_strings), non-ASCII passes through (DDL file is UTF-8).
- insert_commands and `_lookup_merge_lines` write the raw value name; key-element, attribute and NumericCode keep their sanitizers.
- test_ddl_golden matches golden rows to generated rows by NumericCode (golden rows a set; actual rows a list so the total
  still equals the model's count).
Gotchas:
- PostgreSQL output can now contain non-ASCII, so tests reading the generated file must open it with encoding="utf-8"
  (the Windows default cp1252 raised UnicodeDecodeError): fixed in test_ddl_golden.py and tests/test_cli.py.
- tests/test_migration_script.py row regexes assumed `'label'`; a label with a quote or NCHAR is an expression, so the label
  group is now `(.+)`.
- Labels can contain `(`, `,` and `'`; anything that parses lookup INSERT rows must not split on commas.

## review-group-1 (task-01)

Verdict: PASS (no BLOCKING). Full suite on integration branch: 5033 passed, 93 skipped; ruff clean.
MSSQL string_literal byte-identical to old _lit (200k fuzz inputs).
- WARNING 1: PSQL DDL now contains non-ASCII (U+201C/U+201D in O3_0030070_00026) and assumes a UTF-8 client and
  standard_conforming_strings; fix candidates: SET client_encoding/standard_conforming_strings preamble, or ASCII
  U&'' escapes in PSQLDialect.string_literal.
- WARNING 2: README.md (~901) custom-dialect sentence must name string_literal() (SQLDialect is runtime_checkable).
- NOTE 3: lookup label column varchar(1024): NCHAR outside the DB code page becomes '?'. None in 2025/2026.
- NOTE 4: no NUL/backslash/newline/$( in schemas.
- NOTE 5: next --refresh-lookup rewrites ~125 labels on an existing DB (history rows); document in migrations README.
- NOTE 6: owned_tables._string_literal duplicates quoting; mssql_script builds MSSQLDialect() directly;
  test_ddl_golden lacks explicit `assert golden_rows`.

## task-02
Files (task list): src/sql/data_model_to_sql/table_generator.py, src/migrations/mssql_script.py, tests/test_lookup_labels.py,
tests/test_migration_script.py, tests/test_ddl_golden.py, tests/fixtures/ddl/README.md, scripts/mssql_integration.sh,
tests/test_integration.py.
Files outside the task list: tests/test_migration_cli.py (test_duplicate_numeric_code_schema_is_refused asserted the old
refusal), tests/test_standard_value_lists.py (test_lookup_row_count_equals_model_value_count failed for the 20240918,
20250119 and 20250128_Fixed schemas, each of which lists one value twice), src/Resources/migrations/README.md (stated that
a duplicate NumericCode is refused).
Decisions:
- One helper, `distinct_standard_values` (table_generator), called in the `StandardListTableCreator` constructor, so the
  ValueError surfaces at construction and `.items` is already distinct (lookup and per-list tables alike). Identity =
  (attribute string code, value name) per sanitized NumericCode; first occurrence wins, order kept. The message names the
  code and the two attribute string codes, never a value name.
- `_lookup_merge_lines` has no dedupe of its own: it wraps the ValueError from `create_standard_value_lookup_table` as
  `MigrationScriptError`, so the refresh and migration paths share the DDL rule.
- ddl_golden asserts no repeated code in the generated rows and the distinct-code count (1055 raw, 1053 clean).
- mssql_integration.sh: 2025 _Fixed now builds with --include-lookup (both dialects); want_flags for 2025 is
  include_lookup,include_patient_hash,phi_allowed. The PostgreSQL history lifecycle stays 2026-only. The container
  tests build their own databases and were not changed.
Gotchas:
- A Python script that rewrites a file on Windows writes CRLF; use `newline=""` or the diff shows the whole file.
- A refresh of a 2025 database now succeeds (it used to be refused), so the old CLI test became a success test.
- No buildable schema has a conflicting code; O3_20240918, O3_20250119 and O3_20250128_Fixed each repeat one value verbatim.
- tests/test_migration_fixtures.py still has the comment "2025 _Fixed cannot take --include-lookup (#20)" (stale); left
  as is, outside the task's files.
- The integration run loads the 2025 PostgreSQL DDL with the lookup for the first time, including the one non-ASCII
  label (review-group-1 WARNING 1); if it fails there, that is the cause.

## review-group-2 (task-02)

Verdict: PASS (no BLOCKING). Integration predicted green on both servers (by reading; no docker locally).
- WARNING 1: tests/test_migration_cli.py lost the CLI-level refusal test (exit 1, no file, code on stderr) for a
  conflicting code through `migrate --refresh-lookup`; only function-level coverage remains.
- WARNING 2: tests/test_standard_value_lists.py rewrite loses the exact count; pin len(values) - len(items) to 1 for
  O3_20240918, O3_20250119, O3_20250128_Fixed and 0 for the rest.
- WARNING 3: integration load never reads a label back; PSQL client encoding not pinned (PGCLIENTENCODING=UTF8 in
  psql_, or a round-trip check of O3_0030070_00026).
- NOTES: sanitized-code identity is consistent with Unique(NumericCode); `first is identity` fragile, message says
  "attributes X and X" when only the name differs; stale comment tests/test_migration_fixtures.py:20; extra blank
  line at end of tests/test_integration.py.
Final verify (2.6) on 44088f7: 5052 passed, 93 skipped; ruff clean; compileall clean.

## review-loop-pass-1 (PR #254)

- Spec axis (Opus): every task-01 and task-02 criterion is MET; one WARNING (stale #20 comment) fixed.
- /code-review high: CR-1 PostgreSQL DDL relies on client encoding and standard_conforming_strings (BLOCKING:
  silent label corruption); CR-2 sqlcmd `$(` substitution inside MSSQL literals (latent). Both fixed in afe07a1,
  with class tests. Wave-review test-strength WARNINGs (exact repeat count, CLI refusal test) and README
  custom-dialect sentence fixed in the same commit.
- Deferred: #255.

## review-loop-pass-1-verify

CR-1 VERIFIED: SETs are the first statements of every PSQL DDL; no other PSQL path emits labels; psql sends file
bytes untranslated and the server decodes with client_encoding. CR-2 VERIFIED: 200k fuzz inputs through
string_literal and _lit, never `$(`, always ASCII, round-trips; every MSSQL label path goes through it. Tests fail
without the fixes (17 failures) and the rewritten tests are not weaker. Run CLEAN.

# Run 2 (PR B: task-03..task-10, closes #253)

Branch feat/coded-columns-numeric-code from master b97995c (2026-12-18; #256 rt_dvh v0.7.0 bump landed after PR A).
Each task worktree uses its own local-disk venv via UV_PROJECT_ENVIRONMENT (never written into a tracked file).

Orchestrator notes for run 2:
- The lookup stores `leave_only_letters_numbers_or_underscore(numeric_code)` (table_generator.py, mssql_script.py).
  Codes the resolver hands to writers and DEFAULTs must equal the stored lookup code byte for byte, so they go through
  the same sanitizer (identity for every real O3_\d{7}_\d{5} code and for the synthetic fixture codes).
- Checked before dispatch: the type_changes in real and synthetic 0001 decisions files (from_type/to_type) touch only
  non-coded columns (HPVStatus, LocationOfBiopsyAtDiagnosis, SiteStaffCountID, Value, YearOfInstallation, KeyElementGUID*,
  PlanDose, PlanFractions, PlanFlagged), so varchar(32) on coded columns does not collide with "0001 validates unchanged".
- integration.yml re-runs on `synchronize` once the PR carries the `integration` label.

#255 items folded into run 2 (tick them in #255 once they are in the diff):
- task-08: src/Resources/migrations/README.md notes that the first --refresh-lookup after #254 rewrites about 125 (2026)
  or about 90 (2025) labels to the raw value names, each with a history row.
- task-08: src/migrations/mssql_script.py calls get_dialect(...) instead of constructing MSSQLDialect() directly.
- task-09: tests/test_migration_mssql.py adds a variant migrating a 2025 database built with the lookup.
- task-09: scripts/mssql_integration.sh / tests/test_integration.py read the curly-quote label O3_0030070_00026 back on
  SQL Server and PostgreSQL (round trip).
- task-09: remove the extra blank line at the end of tests/test_integration.py.

## task-03
Files: src/api/standard_value_codes.py (new), tests/test_standard_value_codes.py (new, 37 tests).
Decisions:
- `StandardValueCodes(model)` indexes every attribute with a non-empty standard values list by `O3Attribute.string_code`
  (unique in both the 2026 and 2025 _Fixed models, checked). `is_coded` is exactly `len(standard_values_list) > 0`, the
  predicate `column_name_for` uses for the `Id` suffix.
- Codes pass through `leave_only_letters_numbers_or_underscore` (as the lookup stores them; identity for every real code
  and for the synthetic O3_9000003_9_0 shapes); no O3_\d{7}_\d{5} check.
- `codes_for` returns a tuple of distinct sanitized codes in schema order, built from numeric_code only (never from
  names), so a raw release with ambiguous names still builds and lists. It raises UnknownStandardValue for an unknown or
  uncoded attribute (message: attribute only), rather than returning an empty tuple; callers test `is_coded` first.
- `code_for(attr, None)` returns None even for an unknown attribute; any other name is matched exactly (no strip/case fold).
  Ambiguity = one name with two different sanitized codes in one attribute; the message omits the codes.
- Constructor never raises on ambiguity; only `code_for` does, so one resolver serves the DDL (codes_for) and the writers.
Gotchas:
- 2025 _Fixed (clean=True) still has 'Basaloid squamous cell carcinoma' under two codes in DiagStaging_Histology;
  'Adenosquamous carcinoma' O3_0030070_00015 is listed twice identically and resolves.
- The worktree's tests run only with a local-disk UV_PROJECT_ENVIRONMENT (never written to a tracked file).

## review-group-3 (task-03)

Verdict: PASS (no BLOCKING); all 7 criteria MET; 37 tests pass.
- WARNING 1: StandardValueCodes.__init__ silently merges two attributes sharing a string_code (unique in every _Fixed
  model today, not pinned); fix: raise ValueError on a repeat, or pin uniqueness in a test.
- WARNING 2: code_for(<unknown/uncoded attribute>, None) returns None, so a bad attribute key hides until a value
  arrives; task-06 RowSchema should check is_coded itself (or code_for checks before the None short-circuit).
- NOTE 3: codes_for unknown-attribute test does not assert "O3_" absent from the message.
- NOTE 4: clean=True can empty a list ("Reference System:" entries removed), so is_coded can differ between clean and
  raw models; the writers build their resolver with clean=True like the packaged build.

## task-04
Files: src/sql/data_model_to_sql/attribute_to_column.py, tests/test_attribute_to_column.py, tests/test_ddl_golden.py,
tests/test_o3_2026_ddl.py, tests/test_migration_diff.py, tests/test_migration_script.py. Listed but unchanged:
mssql_dialect.py, psql_dialect.py (string_type_short already right), tests/test_migration_releases.py (no failing pin).
Decisions:
- AttributeToSQLColumn.is_coded (same predicate as column_name_for); column_spec gives coded attributes
  dialect.string_type_short(32), overriding type_map (every coded attribute in buildable schemas is String).
- The EqualTo DEFAULT comes from the attribute's own member list (no model in scope), sanitized like the lookup; a test
  ties it to StandardValueCodes.code_for. ValueError (naming the attribute) when no '='/'EqualTo' member, and when '=' and
  'EqualTo' carry different codes (plan silent on the latter).
- test_ddl_golden: _narrow_coded_columns maps MSSQL golden varchar(max) -> varchar(32) on exactly the model's coded set
  (asserts set equality and that each line was varchar(max)). 2025 goldens need no DEFAULT delta (column is 2026/20250709 only).
- expected_draft_*.json and both 0001 decisions files unchanged and still validate.
Gotchas (task-08 must account for these):
- Real 2025->2026 toggles: DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId and HCO_SiteUnitUtilizationCount...NameOfUnitId
  now widen varchar(32) -> varchar(max) (script emits ALTER COLUMN ... varchar(max) after the rename). Toggle kinds now
  (varchar(32), int) x9, (decimal, varchar(32)) x1, (varchar(32), varchar(max)) x2.
- int -> coded copy now also gets a DATALENGTH(...) > 32 pre-check (THROW 50002 count 2 -> 4); plain varchar(max) -> coded
  is a narrowing with a length check.
- The migration catalog guard expects length 32 for coded from-columns: a database built before this PR fails the guard
  (consistent with the rebuild decision).
- Writers still send labels until task-06/07 land; container tests would fail in between.
- tests/test_migration_script.py contains non-ASCII: open it with encoding="utf-8" in rewrite scripts.
Verify: full suite 5163 passed, 93 skipped; ruff clean; compileall clean.

## task-06
Files: src/aria_load/{rows,preflight,o3_writer}.py (o3_writer docstring only), README.md, tests/aria_load/{aria_fakes,
test_rows,test_maps,test_preflight,test_runner,test_o3_writer}.py, tests/test_docs_commands.py; outside the task list but in
SCOPE: tests/aria_load/test_cli.py (one more preflight-failure case).
Decisions:
- RowSchema builds a StandardValueCodes and records each column's own attribute per (table, column);
  RowSchema.coded_value(table, column, value) checks is_coded itself, passes None and non-coded through, else code_for.
  _make_row is the single conversion point (owned, shared, natural_key read the converted dict). Maps, rules.py and the
  builders keep names.
- TechniqueId, DeliveryDeviceId, DoseUnitId exist on several tables with different attributes and codes: conversion is
  keyed by (table, column).
- Preflight MSG_CODED_FK after the sidecar check: sys.foreign_keys + foreign_key_columns + columns, FK from Patient to
  StandardValuesLookup on the DDL name of Patient_SexAtBirth; all names bound; unqualified names resolve in the login's
  default schema like the AriaSourceKey probe. Any probe error also gives MSG_CODED_FK.
- Completeness test (test_maps TestCodedValuesResolve, clean=True model) covers every coded map output against every
  attribute it can feed, POSITION_MAP, _RADIATION_MODALITY, TARGET_DOSE_UNIT, CGE/Gy literals; an AST guard pins the
  literals four rules.py functions return.
- UnknownStandardValue while building rows -> REFUSAL_INTERNAL ("internal error: UnknownStandardValue"; the plan wrote
  "internal error (UnknownStandardValue)", the actual existing format is the colon form). No new reason.
Gotchas:
- FakeCursor answers by first substring match; the FK query contains OBJECT_ID too, so o3_answers lists the
  sys.foreign_keys needle first.
- Container tests still assert names (tests/test_aria_load_mssql.py ~388, ~529-530; tests/test_o3_writer_mssql.py ~212):
  task-09. The FK probe SQL first runs for real in integration.yml.
Verify: full suite 5142 passed, 93 skipped (task-06 alone); tests/aria_load + docs + hygiene 2680 passed after last edits.

## review-group-4 (task-04, task-06)

Verdict: PASS (no BLOCKING); every criterion of both tasks MET. Merged suite: 5207 passed, 93 skipped; ruff clean.
- NOTE 1: tests/aria_load/test_maps.py RULES_LITERALS AST guard covers four named rules.py functions only; a new
  function returning a name into a coded column is caught at run time (patient refused), not by a test.
- NOTE 2: preflight FK probe does not check the referenced column is NumericCode; first real run is integration.yml.
- NOTE 3: AttributeToSQLColumn.is_coded docstring lacks a NumPy Returns section.
- NOTE 4: UnknownStandardValue messages carry the value name; callers pass only O3 names and the runner logs only the
  class name; keep it that way.
- NOTE 5: ValueError when '=' and 'EqualTo' carry different codes is beyond the plan (reasonable, recorded in task-04).

## task-05
Files: src/api/workflow.py, src/sql/data_model_to_sql/foreign_keys.py, src/cli.py, src/migrations/{cli,diff,mssql_script}.py,
README.md, tests/test_coded_foreign_keys.py (new), tests/{test_workflow,test_cli,test_psql_identifier_length,test_ddl_golden,
test_owned_tables,test_migration_cli,test_migration_script,test_migration_diff}.py; outside the list (in SCOPE):
tests/test_o3_2026_ddl.py (BuildFlags literal now clean,include_lookup / include_lookup). Listed but unchanged:
psql_dialect.py, tests/test_docs_commands.py, tests/test_migration_fixtures.py.
API (later tasks use these):
- foreign_keys.coded_columns(model, sql_type, phi_allowed=False) -> (table, column) pairs, key-element then attribute
  order, predicate AttributeToSQLColumn.is_coded.
- foreign_keys.coded_foreign_key_name(table, column, sql_type): THE single name function, dialect.identifier
  ("fk_<table>_<column>") unquoted (PSQL-shortened). Never rebuild FK names from table+column elsewhere.
- CodedForeignKey, check_lookup_foreign_key_limit(count, sql_type), MSSQL_MAX_LOOKUP_FOREIGN_KEYS = 253,
  LOOKUP_TABLE_NAME, LOOKUP_KEY_COLUMN.
- workflow.coded_foreign_key_constraints(model, sql_type, phi_allowed=False): ON DELETE/UPDATE NO ACTION both dialects;
  runs the 253 check (MSSQL only).
- ddl_commands order: tables, lookup + INSERTs, optional patient hash, relationship FKs, coded FK block, DVHIngestSource
  (+FK), AriaSourceKey, version table. include_lookup=None default; DeprecationWarning only when passed.
Decisions:
- canonical_build_flags and diff._flags always include include_lookup; --include-lookup is a deprecated no-op with a
  stderr warning on py-o3 and every migrations subcommand; "--refresh-lookup needs --include-lookup" refusal removed.
- _check_psql_ddl_names feeds coded FK names (same function) into the per-table list with the relationship FKs.
- test_ddl_golden: _strip_coded_foreign_keys asserts the block is contiguous and its (table, column) set equals the
  model's coded set; 2025 goldens already include the lookup, so no lookup delta.
- Counts: 2026 _Fixed 218 coded (raw 248); 2025 _Fixed 161 clean / 162 raw. Coded FK names > 63 bytes: 9 (2026), 11 (2025);
  they differ MSSQL (full) vs PSQL (hash-shortened). MSSQL FK names unique and <= 128 chars (tested 2025 + 2026).
- _lookup_merge_lines runs the 253 check (migration + refresh share it; MigrationScriptError).
Gotchas:
- migration_script now always needs schemas_dir (MERGE always reads the `to` model); hand-built-snapshot tests stub
  _Builder.lookup_merge in _tidy; _tidy/_small default flags became "include_lookup".
- _check_flags still accepts a flag string without include_lookup (refresh/adopt). decisions.py keeps an include_lookup
  parameter (harmless).
- task-08: the snapshot still holds relationship FKs only, so SQL Server refuses ALTER/DROP COLUMN on a coded column
  with an FK until task-08 adds coded FKs to TableSnapshot.foreign_keys (use coded_foreign_key_name; PSQL catalog names
  compare case-insensitively). The migration's 253 count uses the `to` model only.
- Stale --include-lookup mentions: src/Resources/migrations/README.md (~25, 41, 46), AGENTS.md commands block (task-10);
  tests/test_lookup_labels.py passes include_lookup=True (DeprecationWarning, passes).
- task-09: tests/test_o3_writer_mssql.py 64-75 builds the DB piecewise without lookup/coded FKs, line ~125 expects
  BuildFlags "phi_allowed" (now include_lookup,phi_allowed); tests/test_migration_mssql.py 40-41 (flags, SYN_CANON), ~703,
  ~834, ~862; scripts/mssql_integration.sh still passes --include-lookup (warning only); want_fks adapts. The container
  loads run 218 (2026) / 161 (2025) coded FKs for the first time.
Verify: full suite 5257 passed, 93 skipped; ruff clean; compileall clean.

## review-group-5 (task-05)

Verdict: PASS (no BLOCKING); all 9 criteria MET; merged suite 5260 passed, 93 skipped; ruff clean. Generated DDL checked:
lookup + UNIQUE(NumericCode) precede the FKs; coded column and NumericCode types match (varchar(32) MSSQL, text PSQL);
no lookup FK on PSQL History tables; no hand-built coded FK names in src; refresh MERGE never deletes (FK-safe).
- NOTE 1: mssql_script._check_flags still accepts flags without include_lookup (library callers of
  lookup_refresh_script/adopt); fails safe at run time; CLI always passes canonical flags.
- NOTE 2: --adopt-build-flags records include_lookup even on an old database without the lookup; later migrate/refresh
  are refused by the catalog guard; worth one sentence in the migrations README (task-08).
- NOTE 3: tests/test_lookup_labels.py still passes include_lookup=True (DeprecationWarning).
- NOTE 4: tests/test_ddl_golden.py docstring "(6a)" placed before "(6)".
- NOTE 5: integration.yml red until task-07/task-09 land; merge gate re-checked on the final head.

## task-07
Files: src/dicom_ingest/{coded_values,o3_writer,cli}.py, tests/test_dicom_o3_writer.py, tests/test_dicom_ingest_cli.py, README.md.
DVH goldens untouched (their only DoseUnits match is an RTDOSE reason string, not an O3 coded value).
Decisions:
- coded_values: one attribute constant per coded column (checked against the column's own attribute on its table, e.g.
  RTPlanningStructure.TypeId -> RTPlanningStructure_Type, DVHCurve.DoseUnitsId -> DVHCurve_DoseUnits);
  standard_value_codes() is an lru_cache'd StandardValueCodes over the packaged O3_20261106_Fixed.json, clean=True;
  load_delivery_device_map resolves every output (DeliveryDeviceMapError, fixed message) before any DICOM is read.
- O3Writer.write_plan resolves every code before opening a connection (UnknownStandardValue -> class-name refusal,
  nothing written). O3Writer.check_coded_schema(): one short connection, parameterized sys.foreign_keys probe,
  rollback, close; True only when the FK exists (probe error -> False).
- cli: right after O3 config, check_coded_schema(); False -> CODED_SCHEMA_REFUSAL on stderr, EXIT_ABORT, before the plan loop.
- DECISION (orchestrator accepted): an O3 server that cannot be reached at the probe now aborts the run (exit 2,
  "ingest failed (<Class>)", no report) instead of refusing every plan (exit 1). A run-level schema check that a
  connection failure could skip is not a check. Spec does not promise per-plan refusal for this case. Listed in the PR body.
- _CODED_FK_SQL and O3_SCHEMA_PATH are copies of aria_load.preflight's (that module imports pyodbc, which a dry run
  must not need); tests pin them equal and pin the probed column to the DDL name of Patient_SexAtBirth.
- Test: load-aria RowSchema.coded_value equals ingest code_for for every POSITION_MAP and DELIVERY_DEVICES value
  (SharedValues equality across writers).
Gotchas:
- RED not observed first (implementation written before tests).
- tests/test_dicom_ingest_cli.py fake DB answers the probe; "no connection before a refusal" tests now expect exactly
  one connection (the probe); dry runs still open none.
- task-09: tests/test_o3_writer_mssql.py (~212) asserts names and builds its DB without lookup/coded FKs; add a container
  assertion that check_coded_schema() is True on a rebuilt DB and False without the FK.
- task-10: docs/specs/2026-12-02-dicom-dvh-ingest.md line ~56 (plain value name) and ~41-42 (one connection per plan:
  the probe adds one short connection per real run); AGENTS.md ingest note.
Verify: full suite 5279 passed, 93 skipped; affected files 2857 passed after final edits; ruff clean.

## review-group-6a (task-07)

Verdict: PASS (no BLOCKING, no WARNING); all 7 criteria MET; targeted 206 passed. Exit-2-on-unreachable-probe judged
acceptable (spec section 8 rule holds; README "2 when the run aborted" holds; matches existing create_connection abort);
user confirmed keeping it (2026-12-18). Duplicated _CODED_FK_SQL / O3_SCHEMA_PATH acceptable (pinned by tests).
- NOTE 1: OBJECT_ID('StandardValuesLookup') is NULL when the login lacks any permission on the lookup, so a
  least-privilege writer role gets the misleading "rebuild" abort (load-aria too); task-10: document that the O3 login
  needs read/VIEW DEFINITION on StandardValuesLookup.
- NOTE 2: unreachable O3 at the probe prints generic "ingest failed (OperationalError)"; load-aria says "cannot open the
  O3 connection (<Class>)"; optional parity message.
- NOTE 3: probe runs after DICOM discovery (as the criterion places it); optional to move earlier.
- NOTE 4: RED not observed first.

## task-08
Files: src/migrations/{diff,decisions,mssql_script}.py, tests/test_migration_{diff,decisions,script}.py,
tests/fixtures/migrations/expected_draft_20250128_to_20261106.json (regenerated via migration-draft: +149 lines, the
appended `relabels` section only), src/Resources/migrations/README.md. Listed but unchanged: tests/test_migration_fixtures.py.
Both 0001 decisions files byte-unchanged (sha256 compared) and validate.
PLAN BUG (resolved by the user, 2026-12-18): criterion 6 asked for name<->code translating UPDATEs on coded<->plain copy
toggles, which contradicts the migrations spec premise (2026-12-03: the script never UPDATEs an O3 row or adds history
rows); _count checks run on <T> and <T>History, so an UPDATE leaves the old value in history and the checks abort.
Translation could not help anyway: 10 of the 11 real copy columns are 2025 coded lists holding only a 'None'
placeholder (the 11th has an empty list after clean). The first build carried codes silently into the 2 coded ->
varchar(max) copies (blocking-tier mislabel). User chose fail closed; plan.json criterion 6 amended (f9b831c).
Decisions:
- ColumnDef.codes (last field), index-parallel with values; snapshot dedupes by (name, code); codes spelled as the lookup
  stores them. compare_columns, _membership, drift counts use codes (a name change under one code is not a value-list
  change). New public: value_codes(column, name), Relabel, find_relabels. ValueListChange/DefinitionDiff values_* carry codes.
- Relabels: a code in both snapshots whose (table, column, label) differs. Real 2025->2026: 19 (12 label changes + 7 codes
  moved by the accepted AlchoholDrinksPerWeekId -> HistoryOfTobaccoUseId rename). draft_decisions appends `relabels`
  (code, table, column, from_label, to_label, from_table/from_column when moved), no decision keys; validation ignores
  it; the script header lists them as comments (labels via string_literal: ASCII, no `$(`).
- snapshot_model adds one ForeignKey per coded column built from CodedForeignKey (coded_foreign_key_name).
- MERGE batch runs right after the pre-check batch, before every FK drop, rename, DDL and FK add.
- Backfill names resolve to codes from the target ColumnDef; an ambiguous name is a validation problem. Real 0001:
  DVHMetric.ComparisonTypeId '=' -> DEFAULT 'O3_0430040_00011' WITH VALUES.
- coded<->plain copy: _count(..., "coded-plain-copy", "[col] IS NOT NULL") on current and history, THROW 50002 naming
  table/column/scope only; replaces membership, convert-text-to-number and length checks for these copies; all-NULL
  stays sp_rename + ALTER; no UPDATE. TestCodedPlainCopy covers all 11 real copy toggles (synthetic 0001 has none).
- 253 guard: migration checks max(to coded count, from FKs referencing the lookup), since the MERGE runs before the FK drops.
- #255: migrations README (label rewrite ~125/89 clean/91 raw, --include-lookup deprecated no-op, --adopt-build-flags note,
  relabels, "Coded columns store O3 codes" section); mssql_script uses get_dialect.
Gotchas:
- Real 0001 conversion-count test now expects 2 convert-text-to-number checks (YearOfInstallation only).
- Three `keep` removals are coded columns that keep codes but lose their lookup FK (DiagStaging.PathologyMolecularTestNameId,
  DiagStagingHN.MarginStatusId, ReirradiationEvaluation.StructureNameId).
- task-09 (tests/test_migration_mssql.py): the 11 copy columns must be NULL in current and history seeds; Seeder _filler
  must use real lookup codes for NOT NULL coded columns; replace the AC7 "copy-toggled columns keep their values"
  assertion with an all-NULL pass + seeded-current and seeded-history-only abort cases; --include-lookup at ~40-41, 834,
  848, 862; catalog FK comparison now includes coded FKs; "one FK per coded column" applies to target coded columns
  only; the refresh test deletes 229 lookup rows, which referenced rows now block.
- task-10: migrations spec script order (MERGE now always, after pre-checks), coded-plain-copy abort, code-based value
  lists, relabels, from+to 253 limit; AGENTS.md --refresh-lookup command line.
Verify: full suite 5311 passed, 93 skipped (task-08 branch); targeted migration tests 366 passed after final edit; ruff clean.

## review-group-6b (task-08)

Verdict: PASS (no BLOCKING); amended criteria 1-8 MET; migration tests 370 passed; merged suite (task-07 + task-08):
5332 passed, 93 skipped; ruff clean. Safety sweep found no path that commits a name in a coded column or a code in a plain
column (current or history); probes covered table rename, coded<->plain new_empty, plain->coded backfill.
- WARNING 1 (fixed by the orchestrator in the README): 10 of the 11 real copy sources (the HCO_* ones) are
  varchar(32) NOT NULL, so "all NULL" means the table (current and history) is empty; the real 0001 aborts on any
  database with a row in those 7 HCO tables. Intended under fail closed. task-09 seeds those tables empty for the pass
  case and keeps seeded-current / seeded-history-only abort cases.
- NOTE 2: a `keep`-removed table untouched by later steps keeps its coded FKs but leaves the next step's `from` snapshot,
  so the 253 count misses them (218 vs 253 today).
- NOTE 3: _membership's plain-source branch is unreachable (only called when coded-ness is equal); README phrase removed.
- NOTE 4: coded->coded same-type rename gets no membership pre-check, only drift warnings (pre-existing).
- NOTE 5: a pre-#253 database stamped with the right SHA/flags could pass a future step that touches no coded column;
  rebuild is the decision; say so in the task-10 spec note.
- NOTE 6: value_codes/_code_index raise a bare ValueError on a hand-built ColumnDef without codes (cosmetic).

## task-10
Files: README.md (Coded columns section with the decode join; architecture bullets; pre-#253 rebuild; O3 login needs
SELECT or VIEW DEFINITION on StandardValuesLookup for the coded-FK probes), docs/specs/2026-12-02-dicom-dvh-ingest.md and
docs/specs/2026-12-03-o3-schema-migrations.md (dated 2026-12-18 #253 notes; old step 10 / AC6 text marked superseded,
not deleted), AGENTS.md (no --include-lookup in commands; StandardValueCodes, coded FK API; coded-columns bullet).
rows.py and coded_values.py docstrings already correct (tasks 06/07). docs/specs/2026-12-02-o3-2026-schema.md still
names --include-lookup historically (outside the task list). Orchestrator fix ef57a16: spec line on NOT NULL copy sources.
Verify: full suite 5332 passed, 93 skipped; docs/pin/hygiene/line-ending tests 82 passed; ruff clean.

## task-09
Files: scripts/mssql_integration.sh, tests/test_integration.py, tests/test_aria_load_mssql.py, tests/test_o3_writer_mssql.py,
tests/test_migration_mssql.py. NO DOCKER LOCALLY: the 14 new container tests only collect and skip here; verified by
reading and against generated scripts; first real run is integration.yml.
Decisions:
- Script builds without --include-lookup (VARIANTS = the two schema files); checks lookup-referencing FK count equals
  the file's REFERENCES StandardValuesLookup count on both servers; coded_values_round_trip: code insert succeeds
  (rolled back), 'Male' insert fails on fk_patient_sexatbirthid (lower-cased match), both servers and schemas;
  curly-quote O3_0030070_00026 label compared server-side on hex bytes (UTF-8 PSQL, UTF-16LE MSSQL).
- Writer DB built with ddl_commands; check_coded_schema True on it and False on a copy without the coded FK statements.
- Aria: every coded assertion goes through RowSchema.coded_value; stored coded values match O3_\d{7}_\d{5} and join their
  own attribute's lookup row; direct probe test (1 for SexAtBirthId, 0 for MRN).
- Migration: CodeBook from snapshot_schema; Seeder handles coded FKs apart from parent FKs; AC7 asserts the 6 HCO copy
  tables empty and DiagStaging copy source NULL; two abort tests (nullable DiagStaging source; NOT NULL HCO_SiteCount),
  current then history-only, exact message, DB unchanged; _assert_coded_foreign_keys equals coded_columns +
  coded_foreign_key_name (218 migrated and fresh; 1 synthetic); _assert_codes_join_their_attribute over current and
  history; drift warning moved to DiagStaging.HistologyId (3 codes 2026 dropped).
- #255: test_real_pair_2025_database_built_with_the_lookup_is_refreshed; curly label round trip in shell and pytest;
  trailing blank line removed.
Gotchas / first-run risk list (most likely first):
1. psql_history_lifecycle now runs TRUNCATE StandardValuesLookup CASCADE (a plain TRUNCATE of a referenced table is
   refused before triggers run); expects the o3_history_no_truncate message (any table's) and no rows removed.
2. Migrated DB: join check across 218 columns (current + history) and exact catalog FK equality.
3. Shell: `uv run --locked python -` heredoc output; FK-violation message pattern on both servers; 2025 Patient insert
   supplies DateOfBirth, YearOfBirth, AgeAtDeath.
4. Aria: `stored > 40`, private _attribute_of access. 5. Writer: structure type PTV -> Target, others Organ At Risk.
6. Migration counts (synthetic join count 3; HCO abort scope order). 7. pyodbc nvarchar bind of the curly label.
- AC7 value checks for SiteImgTrtUnitInfoYearOfInstallation and SiteStaffCountID conversions are lost (their tables must
  stay empty); still covered by catalog comparison and script-text tests.
- Three extra container builds; integration.yml timeout is 30 min: watch runtime.
Verify: full suite 5338 passed, 107 skipped; ruff clean; bash -n clean.

## final verification (2.6) and PR
6c3ea63: compileall clean; 5338 passed, 107 skipped; ruff clean. PR #257 opened with the `integration` label.
- Integration 50379867952 on 6c3ea63: green on the first real run (85 container tests, none skipped, ~1m45s; coded fks
  162/162 (2025) and 218/218 (2026) on both servers; curly label 1/1 on all four loads).
- CI on 6c3ea63: Windows test jobs failed (8 tests): generated PSQL DDL now always carries the UTF-8 curly-quote
  lookup label and tests read it with the cp1252 default. Local runs hid it (UTF-8 mode on). Fixed in e699ca5 (explicit
  encoding="utf-8" on every generated DDL/migration-script read in tests); verified locally with `python -X utf8=0`
  (5338 passed). CI and integration green on e699ca5.

## review-group-7 (task-09, task-10)

Verdict: PASS (no BLOCKING); task-09 and task-10 criteria MET (container tests confirmed by the green integration run).
- WARNING 1: AGENTS.md and README architecture bullet say StandardValueCodes serves the ComparisonTypeId DEFAULT / the
  DDL; the DEFAULT is built from the attribute's member list (a test pins it equal to code_for).
- WARNING 2: README migrate section: "cannot be migrated; the catalog guard stops it" overstates; a step touching no
  coded column passes the guard; rebuild regardless.
- WARNING 3: tests/test_migration_mssql.py:631 ToxictyCodingSystemId list has one code, so the rename check cannot tell
  current from history rows by value.
- WARNING 4: test_ac7_real_values_and_periods coverage fell (due 24 -> 12; int-copy and YearOfInstallation/SiteStaffCountID
  value checks gone; MLCModel backfill assert on an empty table); consequence of fail closed; stated in the PR body.
- NOTES: migrated join total only asserted > 0 (pin exact); no accepted-code control in the 2026 value-name rejection
  test; _curly_label_rows compares under CI_AS (shell byte check is strict); test reads private RowSchema._attribute_of;
  writer test _insert filler "FAKE" would hit a future NOT NULL coded column.

## review-integration (PR #257, spec axis + seams, head 66a2eab)

No BLOCKING, no new WARNING. Spec axis: every task-03..10 criterion met (task-08 criterion 6 as amended; ingest exit 2);
extras all documented. Seams: one coded predicate everywhere (2026 clean/raw coded sets equal, 218); one code spelling;
FK names only via coded_foreign_key_name; shared columns pinned equal across writers; probes pinned equal.
- NOTE 1: scripts/mssql_integration.sh coded_values_round_trip hard-codes fk_patient_sexatbirthid; print it from
  coded_foreign_key_name in the existing heredoc.
- NOTE 2: preflight.py and dicom_ingest/o3_writer.py repeat "StandardValuesLookup" instead of foreign_keys.LOOKUP_TABLE_NAME.
- NOTE 3: tests still passing the deprecated --include-lookup: test_psql_history.py:29, test_installed_entry_point.py:79,
  test_migration_fixtures.py:79, test_lookup_labels; the installed-wheel test never builds without the flag.
- NOTE 4: ingest check_coded_schema checks only the FK, not the schema SHA: a 2025 database built by this generator
  passes the probe; most 2026 codes then fail the FK (fail-safe), but relabelled codes shared by both releases would be
  accepted and decode to the 2025 label. Pre-existing (ingest always assumed 2026); load-aria checks the SHA.

## review-loop-pass-1 (PR #257)

- /code-review high: one finding ("important"): without --clean, a standard-values list holding only a "Reference
  System..." / "Current ICD standard..." placeholder counts as coded, so the column gets a lookup FK accepting only the
  placeholder code (non-clean 2025 _Fixed: DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId; raw 2026: 12 columns).
  Classified DEFERRED: the default build (--clean; packaged 2026 _Fixed gives the same 218 coded columns either way)
  and both writers are unaffected; the failure is loud (insert refused), not a mislabel; both fixes change the plan's
  single coded predicate (Id suffix) or add new refusal behaviour.
- Spec axis + integration (Opus): no BLOCKING, no WARNING.
- Trivial fixes in 908e42b: rg7-W1 (DEFAULT source in AGENTS.md/README), rg7-W2 (README rebuild rule), rg7-W3 (comment
  on the one-code rename seed).
- Deferred: #258 (hardening). #255: five folded-in items ticked.
- No BLOCKING fix made, so no verification pass. Round CLEAN.
