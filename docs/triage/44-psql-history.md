# Triage: PostgreSQL output has no history/audit trail, #44

Worktree: `py_o3-psql-history`, branch `fix/44-psql-history` (from origin/master `1557cf1`).
Related: #33 (PostgreSQL migrations), #80 (PostgreSQL 63-byte identifier truncation).

## Vault

`vault-find` (postgresql history trigger temporal audit):
- `[[append-only-row-trigger-misses-truncate]]`: row triggers never fire on TRUNCATE. SQL Server refuses
  TRUNCATE on a system-versioned table, so full parity needs a statement-level BEFORE TRUNCATE trigger (optional
  cycle below).
- `[[psql-exits-zero-on-a-failed-statement-without-on-error-stop]]`: the integration script already passes
  `-v ON_ERROR_STOP=1`; keep it for the new checks.
- `[[temporal-history-table-test-and-teardown-traps]]` (MSSQL side): context only.

## Pass 0: feedback loop

No Docker on this host, so the loop is DDL-text based (master `1557cf1`, baseline 1642 passed, 32 skipped):

```
uv run python src/cli.py -i src/Resources/O3_20261106_Fixed.json -s psql  -o <scratch>/o3_2026_psql.sql
uv run python src/cli.py -i src/Resources/O3_20261106_Fixed.json -s mssql -o <scratch>/o3_2026_mssql.sql
PSQL : CREATE TABLE 75  HistoryDateTime 74  TRIGGER 0  <T>History tables 0
MSSQL: CREATE TABLE 75  SYSTEM_VERSIONING 74
```

Every table but O3SchemaVersion is temporal on MSSQL; on PostgreSQL the same 74 tables get only
`HistoryDateTime timestamptz DEFAULT CURRENT_TIMESTAMP`, which is set on INSERT, never on UPDATE, and can be
overwritten by the client.

## Agent 1: migrations coupling (#33)

- Snapshot (`src/migrations/diff.py`) is built by running the MSSQL generator (`_DIALECT = MSSQL`); identity,
  HistoryUser and period columns are deliberately excluded. History is never modeled.
- `mssql_script.py` relies on SQL Server propagating ADD/DROP/ALTER COLUMN to `<T>History`; it only touches
  history explicitly for table rename (`sp_rename` both), table drop (`SYSTEM_VERSIONING = OFF`, drop both),
  drift counts, and the guard (`temporal_type = 2`, history named `T + 'History'`).
- `--server psql` is refused first thing in `migrations/cli.py` (also blocks `--adopt-build-flags`). No plan doc
  discusses PostgreSQL history.
- A trigger-based PSQL history means #33 must emit every history-table change itself. A trigger body using
  `INSERT ... SELECT OLD.*` is column-order dependent and breaks once the two tables diverge in order; an
  explicit column list must be regenerated on every column change. A name-based copy
  (`jsonb_populate_record`) is order-independent.
- BuildFlags records clean/include_lookup/include_patient_hash/phi_allowed only; no dialect or history flag.

## Agent 2: DDL, goldens, integration

- `scripts/mssql_integration.sh` starts `postgres:16-alpine`, loads with
  `psql -X -q -A -t -v ON_ERROR_STOP=1 -f`, and checks table count (information_schema vs `grep CREATE TABLE`),
  FK count and the O3SchemaVersion row. No Python PSQL driver; no pytest PSQL test.
- Goldens: `o3_20250128_fixed_psql{,_clean}.sql`, 56 CREATE TABLE / 56 HistoryDateTime each, compared byte for
  byte after listed allowed deltas; README says they stay unedited.
- Hook: `PSQLDialect.table_suffix(table_name)` already gets the table name and is used by both
  `KeyElementTableCreator` and `CustomTable` (lookup, PatientIdentifierHash, DVHIngestSource), so it covers
  every history-bearing table. DDL writers: `src/cli.py` and `src/main.py`.
- Nothing reads or writes HistoryDateTime (writer is MSSQL-only and sets HistoryUser).
- Name lengths over all buildable schemas, raw and clean: longest table `RTTreatedPlanDetailsRadiopharmaceutical`
  (39 bytes) -> `<T>History` 46 bytes. No table name is quoted (no reserved words).
- Existing tests pinning PSQL `table_suffix == ";"`: `tests/test_sql_dialect.py`, `tests/test_table_generator.py`.

## Validation

Read `psql_dialect.py`, `mssql_dialect.py`, `table_generator.py` call sites, `cli.py` assembly, the golden test.
Confirmed: gap is by construction, not a regression; tests pin the current behavior (`table_suffix == ";"`).
Trigger design below is NOT run against PostgreSQL here (no Docker); the integration step must prove it.

## Options

**A. Trigger-based history (recommended).** Mirror MSSQL semantics:
- Two shared functions emitted once at the top of the PSQL DDL:
  `o3_history_stamp()` (BEFORE INSERT OR UPDATE: `NEW.HistoryDateTime := now()`, the GENERATED ALWAYS ROW START
  equivalent; `now()` is transaction start time, like SQL Server's period columns) and
  `o3_history_capture()` (AFTER UPDATE OR DELETE: copy OLD plus `ValidTo = now()` into the table named in
  `TG_ARGV[0]`, name-based via `jsonb_populate_record`, so column order never matters).
- Per table: `CREATE TABLE <T>History (LIKE <T>)`, `ALTER TABLE <T>History ADD COLUMN ValidTo timestamptz NOT NULL`,
  and two triggers with fixed names `o3_history_stamp` / `o3_history_capture` (trigger names are per-table in
  PostgreSQL, so no 63-byte risk). The history table name is passed as the trigger argument, never derived in
  SQL, so #80's shortener can rename it freely.
- Period mapping: MSSQL `ValidFrom`/`ValidTo` = PSQL `HistoryDateTime` (current and history) / `ValidTo`
  (history only). "As of t" = current rows with `HistoryDateTime <= t` union history rows with
  `HistoryDateTime <= t < ValidTo`.
- Scope: dialect (2 methods), cli.py + main.py preamble, golden-test allowed delta, unit tests, integration
  script checks, docs. Roughly 150-250 lines.
- #33: PSQL migration must ADD/RENAME/DROP COLUMN on both `<T>` and `<T>History` (history column nullable or
  backfilled), rename both tables, drop both tables, create history for new tables via the same creator, and
  the guard checks `<T>History` plus both triggers exist. No function regeneration needed (name-based copy).
- #80: only `<T>History` grows (+7 bytes, max 46 today); it must go through the same shortener/collision check.

**B. Document PSQL as having no history.** README/CLAUDE.md note, a test pinning that PSQL output has no
history objects, optionally a CLI stderr notice for `-s psql`. Tiny scope, no golden change; #33 stays
"timestamp column only". Leaves PSQL with no audit trail for a clinical data store, and HistoryDateTime keeps
meaning "insert time" only.

## advisor

No `advisor` tool in this session; plan not advisor-reviewed.
