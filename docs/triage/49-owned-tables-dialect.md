# #49 Owned tables (O3SchemaVersion, DVHIngestSource) behind the dialect layer: triage notes

Base origin/master f8d31e0. Worktree `py_o3-owned-tables-dialect`, branch `fix/49-owned-tables-dialect`.
Master baseline: `uv run --extra dev pytest -q` -> 1671 passed, 34 skipped, 0 failures.

## Pass 0: feedback loop

This is a refactor, so the loop is a byte-identity check on the generated DDL, not a red symptom. The same 16-file
snapshot as #48: `src/cli.py` for 4 buildable schemas (O3_20250128_Fixed, O3_20250709, O3_20261106,
O3_20261106_Fixed) x {mssql, psql} x {no flags, `--clean --phi-allowed --include-lookup --include-patient-hash`}.
Captured on master f8d31e0 into a scratch directory (outside the repo). After the change, regenerate and `diff -r`.
The only allowed hunks are the deliberate changes listed in the issue comment (PSQL `AppliedAt`, and MSSQL
`SchemaFile` if #21's part is folded in), each in the trailing O3SchemaVersion CREATE/INSERT.

Gap in the existing guard: `tests/test_ddl_golden.py` builds the expected O3SchemaVersion text by calling
`o3_schema_version_table` itself, so the goldens do not pin that table. `tests/test_workflow.py::_MSSQL_CREATE` /
`_PSQL_CREATE` are the only exact pins. DVHIngestSource *is* in all four goldens (unedited by policy), so any
change to its text fails `test_ddl_golden.py`.

## Agent 1: migrations and readers (summary)

- Migration is MSSQL-only (`migrations/cli.py` refuses psql). It never emits O3SchemaVersion CREATE; it hard-codes
  its own SQL: a guard (table exists in dbo, BuildFlags column exists, newest row by O3SchemaVersionId, SHA and
  flags compared), the version INSERT (`[dbo].[O3SchemaVersion]`, `_lit` emits `N'..'` only for non-ASCII), and
  `--adopt-build-flags` (hard-coded `varchar(256)`).
- The migration type guard (sys.columns type/length) covers O3 key-element columns only; owned-table columns are
  never type-checked. Nothing orders or filters by `AppliedAt`.
- `_owned_fks` builds DVHIngestSource and PatientIdentifierHash FKs from the generator classes, so it must follow
  wherever those classes move.
- `diff.py` builds `KeyElementTableCreator` per key element; owned tables are excluded by construction.
- No `src/` runtime reader of O3SchemaVersion apart from the migration guard. `o3_writer.py` DELETEs/INSERTs
  DVHIngestSource rows.
- `tests/test_migration_mssql.py` AC13: after adopt, O3SchemaVersion sys.columns must equal a fresh build's. The
  "old" DB is built with current code then has BuildFlags dropped, so only a BuildFlags type change (adopt hard-codes
  `varchar(256)`) can fail it; a SchemaFile change cannot.
- `scripts/mssql_integration.sh` loads DDL into SQL Server and Postgres 16, reads SchemaFile/SchemaSha256/BuildFlags,
  never AppliedAt.

## Agent 2: ownership and in-flight branches (summary)

- DVHIngestSource DDL is emitted unconditionally by the main DDL CLI (after the O3 FKs); `ingest-dicom` emits no
  DDL. `dicom_ingest/o3_writer.py` only DELETEs/INSERTs rows with hard-coded SQL.
- #55: PR #88 merged as 7ae619a (one commit after this worktree's base f8d31e0). It and the other feat/55 branches
  touch none of workflow.py, table_generator.py, cli.py, o3_writer.py, mssql_script.py (`git diff --stat` empty for
  those paths). The DVH library plan keeps o3_writer and the rest of dicom_ingest in py_o3; `dvh_core`/`rtdvh`
  never writes to a DB. So DVHIngestSource's DDL stays in core `sql/`, next to the other owned tables; migrations
  already import it from core (`_owned_fks`).
- #44 (uncommitted on fix/44-psql-history): adds `history_preamble()` to the SQLDialect Protocol and changes
  `PSQLDialect.table_suffix` to emit a `<T>History` table plus triggers. Every CustomTable (lookup, SV lists,
  PatientIdentifierHash, DVHIngestSource) inherits it through `SQLTable.table_suffix`. O3SchemaVersion is excluded
  by #44's acceptance criteria. MSSQL table_suffix (with `dbo.`) unchanged. Both #44 and #49 add members to the
  Protocol and both dialects: textual conflict only, whichever lands second rebases.
- #47 (ColumnSpec): no triage yet; scoped to AttributeToSQLColumn, relationship columns and diff.py's `_COLUMN_RE`.
  It does not mention CustomTable/static_columns. #49 must not introduce a column model.
- `dbo`: `MSSQLDialect.table_suffix` and throughout `migrations/mssql_script.py` (`_t()`, guards, version INSERT,
  adopt script) and their tests. No configurable schema anywhere. SQL Server requires a schema-qualified
  HISTORY_TABLE name, so `dbo.` cannot simply be dropped.

## Pass 2: cross-reference

No contradictions. Key consequences:
1. `create_tables` cannot absorb the owned tables without changing its public contract: it returns
   `{key element name: CREATE}`, used by README's quick start and by tests that execute the dict as DDL; the
   O3SchemaVersion INSERT needs the schema file path, and DVHIngestSource's FK must follow the DVHCurve FKs.
   The composition seam is a new function next to it, not inside it.
2. PSQL `timestamptz` trap: keeping the default `(now() at time zone 'utc')` on a `timestamptz` column would store
   the naive UTC wall time re-read in the session TimeZone, off by the session offset. The default must become
   `CURRENT_TIMESTAMP` (as `PSQLDialect.history_timestamp_columns` already uses).
3. Existing PSQL databases: there is no PSQL migration path and no reader or guard touches AppliedAt, so an existing
   `timestamp` column keeps working and is never detected. Optional manual conversion (must say `AT TIME ZONE 'UTC'`
   or Postgres reinterprets the stored values in the session TimeZone):
   `ALTER TABLE O3SchemaVersion ALTER COLUMN AppliedAt TYPE timestamptz USING AppliedAt AT TIME ZONE 'UTC', ALTER COLUMN AppliedAt SET DEFAULT CURRENT_TIMESTAMP;`
4. #21 SchemaFile: fresh MSSQL builds can switch to `nvarchar(256)` + `N'..'` without breaking AC13 (adopt only adds
   BuildFlags, and both sides of every catalog comparison are built with current code). Existing DBs keep
   `varchar(256)`; the migration guard never type-checks owned columns, so nothing trips. BuildFlags stays
   `varchar(256)` (ASCII flag names; changing it would also require changing the adopt script and AC13).

## Validation

Read workflow.py (owned-table builders and `create_tables`), cli.py (hand composition), table_generator.py
(`SQLTable`, `CustomTable`, `DVHIngestSource`), both dialects and the Protocol, `migrations/mssql_script.py`
(`_owned_fks`, guard, version INSERT, adopt), tests/test_ddl_golden.py, test_workflow.py, test_cli.py,
test_migration_mssql.py AC13. Microsoft's temporal-table docs: HISTORY_TABLE needs a schema-qualified name.

## Vault

vault-find: no direct hit. Adjacent: [[noexec-before-throw-suppresses-the-throw]] (only matters if a future guard is
added to the MSSQL migration scripts). Nothing on timestamp->timestamptz conversion.

## advisor

No advisor tool in this session; step skipped.
