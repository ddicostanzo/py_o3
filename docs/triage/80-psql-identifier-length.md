# #80 triage: PostgreSQL identifiers over 63 bytes

Triage 2026-12-04, worktree `py_o3-psql-identifier-length`, base origin/master c306501.

## Feedback loop (Pass 0)

Measurement scripts (not committed) built the PSQL DDL for every buildable schema, raw and `--clean`, on both
paths, then used `pglast.parser.scan` to get each IDENT token's raw (untruncated) length and `pglast.parse_sql` to
classify it. The parse tree already holds names truncated to 63 bytes, so raw lengths must come from the scanner
token offsets, not the tree.

- CLI path (`ddl_commands` with `--include-lookup --include-patient-hash`): 6 schemas x raw/clean. The longest
  IDENT is 59 (2025-01 schemas) or 60 (`fk_ReirradiationEvaluation_DVHMetric_ReirradiationEvaluation`, 2025-07 and
  2026-11). No identifier is over 63 bytes and nothing collides. The 69-character tokens in the CLI DDL are string
  literals (attribute codes in StandardValuesLookup INSERT rows), not identifiers.
- API path (`create_individual_standard_value_tables` + `insert_commands`), 7 schemas (adds O3_20240918):

| schema | clean | SV tables | tables >63 | identity cols >63 | indexes >63 | history >63 | collisions |
|---|---|---|---|---|---|---|---|
| O3_20240918 | raw | 165 | 7 | 9 | 26 | 0 | table + index |
| O3_20240918 | clean | 159 | 6 | 8 | 22 | 0 | none |
| O3_20250119 | raw | 168 | 4 | 6 | 23 | 0 | table + index |
| O3_20250119 | clean | 162 | 3 | 5 | 19 | 0 | none |
| O3_20250128 | raw | 173 | 4 | 6 | 23 | 0 | table + index |
| O3_20250128 | clean | 167 | 3 | 5 | 19 | 0 | none |
| O3_20250128_Fixed | both | 162/161 | 3 | 5 | 19 | 0 | none |
| O3_20250709 | raw | 179 | 4 | 6 | 23 | 0 | table + index |
| O3_20250709 | clean | 173 | 3 | 5 | 19 | 0 | none |
| O3_20261106 | raw | 248 | 4 | 6 | 23 | 0 | table + index |
| O3_20261106 | clean | 236 | 3 | 5 | 19 | 0 | none |
| O3_20261106_Fixed | both | 218 | 3 | 5 | 19 | 0 | none |

The one collision, in every raw schema that has it: tables `InterventionalProcedure_DistanceToPatientPrimaryResidenceDriving`
(64) and `...DrivingUnits` (69) both truncate to `...ResidenceDrivin`; their indexes
`IX_..._Driving_NumericCode` and `IX_..._DrivingUnits_NumericCode` share a 63-byte prefix too. The second CREATE TABLE
fails with "relation already exists". `--clean` drops the `Driving` list, so clean builds do not collide.

MSSQL: the longest identifier on either path is 84 (`IX_InterventionalProcedure_..._NumericCode`); history names
reach 76. Limit 128, unaffected.

## Identifier classes emitted for PSQL

| class | source | over 63 today |
|---|---|---|
| table | `SQLTable.table_prefix` (quote_identifier) | API path only (3 to 7) |
| history table | `PSQLDialect.history_table_name` (#44, already shortened) | none |
| identity column `<T>Id` | `PSQLDialect.identity_column`, raw f-string | API path only (5 to 9; includes 62-byte tables whose `<T>Id` is 64) |
| attribute and FK columns | `render_column` (quote_identifier) | none |
| index `IX_<T>_NumericCode` / lookup index | `PSQLDialect.create_index`, raw f-string | API path only (19 to 26) |
| unique constraint | PSQL `unique_constraint` drops the name; PostgreSQL picks `<t>_numericcode_key` | auto-named, PG truncates and de-duplicates |
| primary key, SERIAL sequence | implicit `<t>_pkey`, `<t>_<t>id_seq` | auto-named, PG truncates and de-duplicates |
| FK constraint `fk_<subj>_<pred>` | `ForeignKeysConstraints` (quote_identifier); `fk_<T>_Patient`, `fk_<T>_DVHCurve` raw | none (max 60) |
| table refs in FK / INSERT INTO / CREATE INDEX ON / LIKE / CREATE TRIGGER ON | mixed: quote_identifier in FKs and table_suffix; raw in INSERT, CREATE INDEX, PatientIdentifierHash and DVHIngestSource FKs | follow the table |
| triggers | fixed `o3_history_*` (per-table namespace) | none |
| functions | fixed `o3_history_*` | none |
| trigger argument | history table name, from `history_table_name` in the same `table_suffix` call | none |

## Root cause

No PSQL emission path bounds identifier length except `history_table_name`. Names derive from attribute string codes
(up to 69 characters) plus prefixes and suffixes (`IX_`, `_NumericCode`, `Id`). PostgreSQL truncates silently, so
names over 63 bytes still work while their 63-byte prefixes differ, and fail only when two share one. No test models
truncation (#45's `_names` says so explicitly).

## Agents

No Explore agent spawned: the measurement answered the hypotheses directly (cap was 1).

## Advisor

No advisor tool in this session.

## Vault

[[generated-index-name-truncation-breaks-constraint-specific-catch]] (efcore): code that matches a constraint by name
must use the name as the database stores it. Relevant to #33 (PSQL migrations): migrations must emit names through the
same shortener, never re-derive `IX_<T>_NumericCode` by hand.
