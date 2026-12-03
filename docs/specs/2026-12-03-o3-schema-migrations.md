# O3 schema migrations (feature B)

- Date: 2026-12-03
- Branch: `feat/o3-migrations`
- Status: REVIEWED (three Opus stress-test rounds; user decisions 2026-12-03)
- Follows: `docs/specs/2026-12-02-o3-2026-schema.md` (feature A, PR #17, #24)

## Background

AAPM publishes a new O3 JSON schema every so often. py_o3 tracks each release (feature A added 2026-11-06 and an
`O3SchemaVersion` table that every generated DDL ends with: file basename, SHA-256, `AppliedAt` UTC). No O3 database
exists yet; the first real build from the 2026 `_Fixed` schema is imminent. Once it holds data, the next AAPM release
must not force a rebuild. The user wants the migration path in place before that first build.

A real diff of the two `_Fixed` releases already in the repo (2025-01-28 → 2026-11-06, MSSQL, generator output) shows
what a release changes: 19 tables added, none removed; dozens of columns added and removed; 7 column definitions
changed, including cross-family types (`decimal`→`varchar` on `DiagStagingHN.HPVStatus`, `varchar`→`int`,
`varchar`→`uniqueidentifier`). Removed/added pairs sharing a NumericCode are spelling renames
(`CummulativeDVH`→`CumulativeDVH`), toggles between a coded `…Id` column and a plain column
(`HCO_SiteCount.SiteCountValueId` → `SiteCountValue`), and one relabel: 2025's
`PatientInformation.AlchoholDrinksPerWeek` (O3_0020280) already carried the value name "History of Tobacco Use" and
the tobacco value list, so `AlchoholDrinksPerWeekId` → `HistoryOfTobaccoUseId` is a real rename of a mislabeled
StringCode. Exact lists are committed as a test fixture (AC1), not restated here.

Coded columns store the plain O3 value name, not a code (`src/dicom_ingest/coded_values.py`). `StandardValuesLookup`
has `UNIQUE(NumericCode)` and an `ActiveFlag`; no data column references it.

Decisions carried from the handoff: Alembic-style ordered migrations per O3 version; build on `O3SchemaVersion` (one
row per applied migration); renames are curated, never inferred from NumericCode, because codes are reused. Changed in
this spec (user, 2026-12-03): a database without `O3SchemaVersion` no longer counts as the 2026 baseline; the guard
fails closed.

## Problem and user

The user (physicist-developer, sole operator) builds and fills the O3 research database by hand. After each AAPM
release (about once or twice a year) they need to bring the existing database to the new schema without losing or
mislabeling stored data, reviewing the change before running it.

## Status quo and cost

No migration path: a new release means rebuilding (losing every ingested DVH, plan and treatment row) or a hand-written
ALTER script per release, with temporal history tables and silent-mislabel risk on toggles and reused codes.

## Constraints

- **Safety and data integrity:** research/registry data, not used to treat. A migration that corrupts or mislabels
  stored DVH or treatment data is blocking-tier, handled like clinical output (premise 1). The failure to prevent is a
  value surviving in the wrong column or with a changed meaning, without any warning.
- **Temporal history is audit data:** a migration must not alter `ValidFrom`/`ValidTo` of any current or history row,
  add history rows, or remove them (except with a decided table drop). The one exception is `StandardValuesLookup`,
  schema reference data whose history may grow when the migration MERGEs it (user, 2026-12-03).
- **PHI:** no new surface. Generated scripts carry DDL, decisions and schema metadata only. Abort messages name table,
  column, check and row count, never a value (premise 2). Every conversion the script performs has a pre-check, so no
  SQL Server conversion error (which would print the value) can be reached.
- **FHIR:** not applicable.
- **Dialect:** SQL Server only (2022, the integration container). PostgreSQL is deferred.
- **Dependencies:** none added.
- Never edit the raw `O3_*.json` downloads or `src/Resources/dvh_templates/`.

## Premises (confirmed by the user)

1. Data integrity in the O3 DB is blocking-tier.
2. No new PHI surface; abort messages carry table, column, check and count only.
3. The schemas of py_o3-owned tables (`DVHIngestSource`, `PatientIdentifierHash`, `O3SchemaVersion`) are outside the
   O3 diff and unchanged by migrations; a migration only inserts its `O3SchemaVersion` row and restores py_o3-owned
   FKs it had to drop. Generation refuses a rename of a table those tables reference (`Patient`, `DVHCurve`). This
   feature itself adds one column to `O3SchemaVersion` (`BuildFlags`, below) while no database exists yet.
4. Updating the DICOM writer or ETL for a new release's columns is separate work.
5. The operator is the user alone, running each script by hand with `sqlcmd -b` after reading it and taking a backup.

## Approaches considered

- **Chosen: model diff inside py_o3.** Diff two `_Fixed` models through the existing generator
  (`KeyElementTableCreator`, `AttributeToSQLColumn`, `ForeignKeysConstraints`), so each target definition is exactly
  what a fresh build emits. No new dependency.
- Rejected: Alembic offline mode (SQLAlchemy models plus two dependencies, no temporal-table support, renames become
  drop + add). Rejected: sqlpackage/DacFx schema compare (external .NET tool, refactorlog renames, no place for curated
  data decisions). Rejected: hand-edited SQL per migration and Python op scripts.

## Design

### Decisions file (the committed migration)

A migration is a curated JSON file `NNNN_<from-stem>_to_<to-stem>.json` in a migrations directory (shipped:
`src/Resources/migrations/`, empty in this feature). It holds:

- `from` / `to`: schema file basenames and their SHA-256.
- `renames`: accepted column renames (`Table.OldColumn` → `NewColumn`) and table renames (`OldTable` → `NewTable`).
- `not_renames`: NumericCode matches rejected as renames (they become a removal plus an addition).
- `toggles`: per coded↔plain column pair, `copy` (same meaning: rename and retype, value preserved) or `new_empty`
  (new column added empty; the old column follows the removals rule).
- `type_changes`: per cross-family type change or in-family narrowing (shorter length, lower decimal precision or
  scale) on a surviving column, `convert` (convert in place) or `new_empty`. A `convert` to text stores SQL Server's
  `CONVERT(varchar, x)` form of the old value (e.g. `decimal(19,9)` 1 becomes `'1.000000000'`); the draft states the
  form in the item so the curator sees it. A type-change `new_empty` renames the old column aside to
  `<Column>_pre_<to-stem>`, makes it nullable (it then counts as a kept column), and adds the new column (with a
  backfill if NOT NULL); nothing is destroyed (user, 2026-12-03).
- `removals`: per removed column or table, `drop` or `keep`. `keep` leaves the column in place and makes it nullable,
  so writes that omit it still succeed.
- `backfills`: per new NOT NULL column on a table that may hold rows, the value for existing rows (current and
  history). For a coded column the value must be a member of the target value list; the draft pre-fills the first
  member matching, case-insensitively and exactly, `Unknown`, then `Not documented`, then `Not specified`, then
  `Other`, with its `reason` set to `"TODO"` so the curator must sign it off; with no match the value is `"TODO"`. A
  plain column always starts `"TODO"`.

Each decision may carry a one-line `reason`; a `"TODO"` reason blocks generation like a `"TODO"` value. Valid
combinations:
- A renamed or `copy`-toggled column needs no backfill even when its target is NOT NULL (its values carry over).
- A `new_empty` toggle, a `new_empty` type change, or a not-renamed addition with a NOT NULL target needs a backfill.
- A widening change within a type family (`varchar(n)`→larger or `max`, `int`→`bigint`, `decimal` precision up) and a
  nullable addition need no decision.

Generated SQL is a derived artifact: `migrate` regenerates it from the two schemas plus the decisions file every time.

### Build flags recorded (`O3SchemaVersion.BuildFlags`)

The build DDL gains a `BuildFlags varchar(256) NOT NULL` column on `O3SchemaVersion`, holding the canonical,
sorted, comma-separated set of flags that change the schema (`clean`, `include_lookup`, `include_patient_hash`,
`phi_allowed`; empty string for none). The build INSERT and each migration's INSERT write it. Golden DDL tests are
updated for the new column (user chose to record flags while no database exists yet, 2026-12-03).

### `py-o3 migration-draft --from A.json --to B.json -o NNNN_….json [build flags]`

Diffs the two models and writes a draft decisions file listing, each `"TODO"` unless pre-filled as above: every
NumericCode match (rename candidate), every toggle, every cross-family type change and in-family narrowing, every
removal, and every backfill the combination rules require. It lists nothing that needs no decision.

Schema files named in a decisions file or by `--from` are looked up in a schemas directory (`--schemas-dir`, default
`src/Resources/`).

### `py-o3 migrate --from <schema basename> -o <dir> [--migrations-dir D] [--schemas-dir S] [--phi-allowed] [--include-lookup] [--include-patient-hash] [--clean]`

Walks the ordered decisions files in the migrations directory (default `src/Resources/migrations/`), starting at the
step whose `from` is the given basename, and writes one `.sql` file per step. Build flags must match those the
database was built with. `--server psql` exits non-zero with "PostgreSQL migrations are not supported yet". When
`--from` is the `to` of the last step (or the only known schema when the directory is empty) it prints that the
database is up to date and writes nothing; a `--from` that is neither a step's `from` nor the last `to` is refused.

Generation refuses (non-zero exit, no file written) when: a decision is `"TODO"`; a change that needs a decision has
none; a decision names a change the diff does not contain; a combination is invalid (e.g. `new_empty` on a NOT NULL
target without a backfill; a coded backfill outside the target list); a schema file's SHA-256 differs from the
decisions file; the chain is broken (a step's `from` is not the previous step's `to`); or the diff contains a change
kind the generator cannot express.

### Generated script (MSSQL)

Everything except the `StandardValuesLookup` MERGE changes the schema by DDL only; the script never UPDATEs an O3
data row, so periods and history rows are left alone. Each data-carrying change maps to DDL: rename → `sp_rename`;
`copy` toggle → `sp_rename` + `ALTER COLUMN` to the new type; `convert` → `ALTER COLUMN`; backfill → `ADD … NOT NULL
CONSTRAINT <tmp> DEFAULT <v> WITH VALUES`, then drop the temporary default from the current table (unless the fresh
build has the same default) and from the history table if versioning was OFF; `keep` → `ALTER COLUMN … NULL`; drop →
`DROP COLUMN`. Turning versioning back ON always names the history table:
`SET (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.<Table>History, DATA_CONSISTENCY_CHECK = ON))` (the new name after
a table rename). OFF, the DDL, and ON always run as separate batches (vault:
`temporal-history-table-test-and-teardown-traps`, `same-batch-alter-add-column-invisible-to-later-statement`).

A container spike, before implementation, settles and records in the plan's findings:
- which of these DDL statements SQL Server accepts on a system-versioned table with versioning ON (and propagates to
  history), and which need versioning OFF with both tables changed alike;
- whether `ADD … NOT NULL DEFAULT … WITH VALUES` with versioning ON fills history rows and leaves periods unchanged;
- the conversions that succeed but change a value: text longer than 36 characters to `uniqueidentifier`,
  whitespace-only text to a number, decimal rounding on lower scale, and the text form of `decimal`/`int`/`float`.

Order:

1. **Header:** `:on error exit` (so the script stops on error even without `-b`) and a comment naming the step, the
   build flags, and "take a backup first".
2. **Guard batch** (a single batch that ends by opening the transaction): `SET XACT_ABORT ON`, then the checks, each
   failure doing `SET NOEXEC ON` before its `THROW`, so a client that continues past errors (SSMS without SQLCMD mode,
   sqlcmd without `-b`) still runs nothing further. Checks:
   - `O3SchemaVersion` exists, and its row with the largest `O3SchemaVersionId` has `SchemaSha256` equal to the step's
     `from` SHA and `BuildFlags` equal to the flags `migrate` was given;
   - every table and column the script renames, alters or drops exists with the type, length and nullability the
     `from` model gives it (catches a wrong `--clean`, wrong flags and hand edits).

   It ends with `BEGIN TRANSACTION`.
3. Every later batch starts with `IF @@TRANCOUNT = 0 SET NOEXEC ON`, so no batch can run outside the transaction
   (the spike confirms this skips the rest of the batch and every later one).
4. **Pre-check batch**, before any change, over current and history tables, `THROW` on any non-zero count:
   - a conversion (`convert`, `copy`) would fail or change the value: non-NULL value whose round trip
     `CONVERT(<old type>, TRY_CONVERT(<new type>, x))` is NULL or differs from `x`; empty or whitespace-only text
     converting to a number or GUID; `DATALENGTH` beyond the target length;
   - a value converted into a coded column (`copy` or `convert` from a different column kind or type) is not in the
     target value list (value lists are inlined into the script from the `to` model, never read from
     `StandardValuesLookup`);
   - a column becoming NOT NULL (without a backfill) holds NULL.

   It also reports, without stopping (`PRINT` of table, column and count, never a value), stored values of surviving
   or renamed coded columns that the target value list no longer contains (AAPM spelling fixes); remapping them is
   deferred.
5. Drop every FK touching a changed column or table, including py_o3-owned ones
   (`fk_PatientIdentifierHash_Patient`, `fk_DVHIngestSource_DVHCurve`).
6. Table changes:
   - **Rename:** the table, its history table, its PK column `<Table>Id`, and every child table's `<Table>Id` FK
     column (each a temporal table of its own).
   - **Drop (decided):** versioning OFF, drop the table and its history table (no ON).
   - **Keep:** left in place; its FKs to removed parents are not re-added.
7. Column changes per table, as mapped above, plus nullable additions and in-family widening.
8. New tables, from the generator's fresh-build DDL.
9. Add FKs: the generator's FKs for the target schema plus the dropped py_o3-owned FKs, `ON UPDATE NO ACTION`.
10. `StandardValuesLookup` (only with `--include-lookup`): MERGE on `NumericCode` against the target's values: update
    KeyElement, Attribute and value where they changed and set `ActiveFlag = 1` on every matched code, insert new
    codes, set `ActiveFlag = 0` on codes the target lacks; `HistoryUser` = `py-o3 migrate`. No data column references
    this table, so relabels are safe; its history grows (the one exception to the temporal constraint).
11. Insert the `to` row (with `BuildFlags`) into `O3SchemaVersion`; `COMMIT`.

Re-running an applied script stops at the guard and changes nothing.

## Acceptance criteria

Unit (no database):

- **AC1** `migration-draft` on the 2025-01-28 → 2026-11-06 `_Fixed` pair (MSSQL, `--phi-allowed`) produces exactly the
  committed expected draft under `tests/fixtures/migrations/` (rename candidates, toggles, cross-family type changes,
  removals, required backfills, each `"TODO"` or a pre-filled sentinel; in-family narrowings too, though this pair has
  none), and lists no added table, nullable addition or in-family widening.
- **AC2** `migrate` refuses, writing no file, for each of: a remaining `"TODO"`; a missing decision; a stale decision;
  each invalid combination named in the design; a schema SHA mismatch; a broken chain; `--server psql`.
- **AC3** The curated 2025 → 2026 fixture decisions file (one reason per decision; the relabel accepted as a rename)
  generates a script that has, in order: `:on error exit`, the guard batch (`XACT_ABORT`, checks, `BEGIN
  TRANSACTION`), the pre-check, the changes, the `O3SchemaVersion` INSERT and `COMMIT`; every batch after the guard
  starts with the `@@TRANCOUNT` guard; any versioning OFF, its DDL and its ON are separate batches; every versioning ON
  names its history table; no `UPDATE` or `DELETE` statement appears except the `StandardValuesLookup` MERGE (FK
  `ON DELETE`/`ON UPDATE` clauses are not statements).
- **AC4** Every conversion in the AC3 script (`ALTER COLUMN` to a different type family, a shorter length or a lower
  precision/scale) has a matching round-trip pre-check on both the current and the history table, every `copy` or
  `convert` into a coded column has an aborting membership pre-check, and every surviving or renamed coded column has
  a warning-only drift count.
- **AC4b** A build's DDL inserts `BuildFlags` equal to the canonical flag string (one test per flag combination used by
  the golden fixtures); golden DDL tests pass with the new column.
- **AC5** With no step starting at `--from`, `migrate` reports up to date and writes nothing.

Container (SQL Server 2022, run by `scripts/mssql_integration.sh`):

- **AC6** Build 2025 `_Fixed` (`--phi-allowed --include-lookup --include-patient-hash`), seed `SYNTHETIC_` rows with
  history (via updates and deletes before migrating), apply the generated 2025 → 2026 script: the catalog equals a
  fresh 2026 build under the same flags, compared as sets with case-sensitive names (tables, columns, types, lengths,
  nullability, defaults, FKs, temporal pairing of every history table; column order and all constraint names masked),
  except the tables and columns the decisions file keeps (including `_pre_` side columns).
- **AC7** After AC6: renamed and `copy`-toggled columns keep their values in current and history rows; `convert`ed
  columns hold the converted form; `_pre_` side columns hold the old values; backfilled columns hold the backfill
  value in current and history rows; for every surviving temporal O3 table other than `StandardValuesLookup`, the
  number of current and history rows and every row's `ValidFrom`/`ValidTo` are unchanged.
- **AC8** After AC6, `StandardValuesLookup`'s active rows equal a fresh 2026 build's rows (NumericCode, KeyElement,
  Attribute, value), and codes absent from 2026 remain with `ActiveFlag = 0`.
- **AC9** Re-running the applied script stops at the guard; catalog and data unchanged. Running it against a
  database at another version, against one without `O3SchemaVersion`, with mismatched build flags, or with one
  touched column hand-altered also stops at the guard with nothing changed. The same holds when the script is run with
  its `:on error exit` line removed and without `-b`.
- **AC10** Seeded values that cannot convert or would change (one in a current row, one in a history row, one
  whitespace-only text→number) stop the script at the pre-check with table, column, check and count in the message
  and no seeded value in the output; the database is unchanged (catalog and data). A seeded out-of-list value in a
  surviving coded column produces the count warning and the migration completes. The pre-check abort case is also run
  with `:on error exit` removed and without `-b`, and the database is still unchanged.
- **AC11** A synthetic schema pair (small fixture JSONs) covering table rename (with a child FK), table drop, a `keep`
  removal, a `drop` removal, a `new_empty` NOT NULL addition with a backfill, a type-change `new_empty`, and an
  in-family narrowing `convert` migrates, meets AC6 and AC7 against its fresh build, and a write omitting the kept
  column still succeeds.
- **AC12** The existing container suite still passes (2025 and 2026 builds, writer end to end).

## Failure handling

- Undecided, stale or invalid decisions, SHA mismatch, broken chain, unsupported dialect or change kind: generation
  refuses, loud, nothing written.
- Wrong version, missing version table, wrong build flags, a touched column not matching the `from` model: script
  stops at the guard before any change, even in a client that continues past errors (`SET NOEXEC ON`).
- Stored coded values the target list no longer contains: counted and reported, migration continues.
- Unconvertible, over-length, out-of-list or NULL-into-NOT-NULL data: pre-check stops the script before any change.
- Any other SQL error: `XACT_ABORT` rolls back the step; `:on error exit` stops sqlcmd; the `@@TRANCOUNT` guard keeps
  any remaining batch from running in autocommit.

## Delivery and validation

The user drafts a decisions file after an AAPM release, curates it, commits it, generates the script, reads it, takes
a backup and runs it with `sqlcmd -b`. No migration ships in this feature (2026-11-06 is the baseline); the
2025 → 2026 decisions file is a test fixture.

## Deferred

- PostgreSQL migrations.
- Remapping stored coded values that a release respelled (`value_remaps`; needs a data UPDATE and a history policy).
- Writer and ETL updates for future releases.
