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

`StandardValuesLookup` has `UNIQUE(NumericCode)` and an `ActiveFlag`. *Updated 2026-12-18 (#253; this spec as
written said coded columns store the name of the value and that no data column references the lookup):* a coded
`...Id` column now stores the value's O3 NumericCode (`varchar(32)`) with a foreign key to
`StandardValuesLookup (NumericCode)`. The notes headed "2026-12-18" below say what changes in the design. A database
built before #253 is rebuilt; there is no data migration.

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
- `not_renames`: NumericCode matches rejected as renames (they become a removal plus an addition). In the file
  format these are rename entries whose decision is `not_rename`; the curator then adds the removal entry and, if the
  new column is NOT NULL, a backfill (validation names what is missing).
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
  plain column always starts `"TODO"`. A coded column whose list has none of those members may instead carry
  `"nullable": true` in place of `value` (with a reason; never both): the column is added NULL, existing current and
  history rows hold NULL, and the migrated database differs from the fresh build on that column's nullability (as a
  `keep` removal does). New writes still supply a value (#26).

Each decision may carry a one-line `reason`; a `"TODO"` reason blocks generation like a `"TODO"` value. Valid
combinations:
- A renamed or `copy`-toggled column needs no backfill even when its target is NOT NULL (its values carry over).
- A `new_empty` toggle, a `new_empty` type change, or a not-renamed addition with a NOT NULL target needs a backfill.
- A widening change within a type family (`varchar(n)`→larger or `max`, `int`→`bigint`, `decimal` precision up) and a
  nullable addition need no decision.

Generated SQL is a derived artifact: `migrate` regenerates it from the two schemas plus the decisions file every time.

**Note 2026-12-18 (#253), coded columns hold codes.** Value lists in the snapshot and in every comparison below are
lists of NumericCodes (spelled as the lookup stores them), not names: a value whose name changes under the same code is
not a value-list change. A decisions file still names values (a backfill value is a name; the script stores its code,
and a name the list gives two codes is a validation problem). `migration-draft` appends a `relabels` section listing
each code present in both schemas whose lookup row differs (code, table, column, old and new label; `from_table` and
`from_column` when the code moved); it needs no decision and validation ignores it, so a hand-decided file without it
stays valid (user decision 2026-12-17: relabels are listed, with no decision).

**Note 2026-12-18 (#253), `copy` toggles between a coded and a plain column fail closed.** The `copy` rule above
(`sp_rename` + `ALTER COLUMN`, value preserved) holds only when there is no value to preserve. A coded column holds a
code and a plain column a value name, and the premise below stands: the script never UPDATEs an O3 data row or adds a
history row, so it cannot translate. The pre-check batch counts the non-NULL values of the source column in the current
and the history table and `THROW`s (`pre-check coded-plain-copy failed`; table, column and scope only) when any
exists. With every value NULL (a NOT NULL source: an empty table, current and history) the copy is the plain rename and
`ALTER COLUMN`; for a populated column the curator
chooses `new_empty` (user decision 2026-12-18; the plan's earlier name/code translation was dropped). This is not a
loss in practice: ten of the eleven real 2025 to 2026 copy columns are coded lists that hold only a `None`
placeholder, and the eleventh has an empty list after cleaning.

### Build flags recorded (`O3SchemaVersion.BuildFlags`)

The build DDL gains a `BuildFlags varchar(256) NOT NULL` column on `O3SchemaVersion`, holding the canonical,
sorted, comma-separated set of flags that change the schema (`clean`, `include_lookup`, `include_patient_hash`,
`phi_allowed`; empty string for none). The build INSERT and each migration's INSERT write it. Golden DDL tests are
updated for the new column (user chose to record flags while no database exists yet, 2026-12-03).

A database built before this feature has `O3SchemaVersion` without `BuildFlags`. `py-o3 migrate --adopt-build-flags
-o <file> [build flags]` writes a one-off script for it (user, 2026-12-03): a guard batch that `THROW`s unless
`O3SchemaVersion` exists without a `BuildFlags` column, then, in one transaction, `ADD BuildFlags varchar(256) NOT
NULL CONSTRAINT <tmp> DEFAULT '<canonical flags>' WITH VALUES` and a drop of the temporary default. `O3SchemaVersion`
is not system-versioned, so no history is involved. The operator passes the flags the database was built with; the
first migration's guard then checks them against its catalog.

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
target without a backfill; a coded backfill outside the target list; a nullable backfill on a column that is not
coded or whose list has an Unknown-like member; an entry with both `value` and `nullable`, or `nullable` not `true`);
a schema file's SHA-256 differs from the
decisions file; the chain is broken (a step's `from` is not the previous step's `to`); or the diff contains a change
kind the generator cannot express.

### Generated script (MSSQL)

Everything except the `StandardValuesLookup` MERGE changes the schema by DDL only; the script never UPDATEs an O3
data row, so periods and history rows are left alone. Each data-carrying change maps to DDL: rename → `sp_rename`;
`copy` toggle → `sp_rename` + `ALTER COLUMN` to the new type; `convert` → `ALTER COLUMN`; backfill → `ADD … NOT NULL
CONSTRAINT <tmp> DEFAULT <v> WITH VALUES`, then drop the temporary default from the current table (unless the fresh
build has the same default) and from the history table if versioning was OFF; nullable backfill → `ADD … NULL` (no
`WITH VALUES`, no temporary default; the fresh build's default, if any, is added as a separate constraint); `keep` → `ALTER COLUMN … NULL`; drop →
`DROP COLUMN`. All of these run with system versioning ON; versioning is turned OFF only to drop a table. Statements
that depend on a column added earlier go in a later batch (vault:
`same-batch-alter-add-column-invisible-to-later-statement`).

**Spike results (SQL Server 2022 container, 2026-12-03, scratch scripts, synthetic data).** With versioning ON:
- `sp_rename` of a column, of a temporal table, of its history table and of the PK column all succeed; column
  renames propagate to the history table and the table/history pairing survives the renames.
- `ALTER COLUMN` to another type (`varchar(max)`→`int`, →`uniqueidentifier`, `decimal(19,9)`→`varchar(max)`), to
  NULL, and `DROP COLUMN` succeed and propagate to the history table.
- `ADD … NOT NULL CONSTRAINT … DEFAULT 'v' WITH VALUES` fills current and history rows with `'v'`; the history
  column is NOT NULL with no default constraint; the temporary default then drops cleanly.
- Every row's `ValidFrom`/`ValidTo` (current and history) is byte-identical before and after all of the above.
- `SYSTEM_VERSIONING` OFF and ON (naming the history table, `DATA_CONSISTENCY_CHECK = ON`) inside one transaction
  across `GO` batches works.
- `decimal(19,9)` 1 converts to text as `'1.000000000'`; `float` 1.5 as `'1.5'`.
- Silent value changes: `TRY_CONVERT(uniqueidentifier, <40 chars>)` returns the first 36 characters;
  `TRY_CONVERT(int, '')` and `TRY_CONVERT(int, '   ')` return 0; `TRY_CONVERT(decimal(9,1), 1.25)` returns 1.3. A
  text round trip is too strict for text→number (`'012'` → 12 → `'12'`), so pre-checks are per type family (below).
- `SET NOEXEC ON` before `THROW` in one batch suppresses the `THROW`: no error, exit 0. A plain `THROW` aborts the
  rest of its batch, so a `BEGIN TRANSACTION` after it never runs, and the `IF @@TRANCOUNT = 0 SET NOEXEC ON` prefix
  then skips every later batch even without `-b` (verified: a later `CREATE TABLE` did not run).
- A mid-run error under `XACT_ABORT` rolls back the whole transaction, including a versioning OFF; with the
  `@@TRANCOUNT` prefix, no later batch ran (verified without `-b`).

Order:

1. **Header:** `:on error exit` (so the script stops on error even without `-b`) and a comment naming the step, the
   build flags, and "take a backup first".
2. **Guard batch** (a single batch that ends by opening the transaction): `SET XACT_ABORT ON`, then the checks, each
   failure a plain `THROW` (never preceded by `SET NOEXEC ON`, which suppresses it). The `THROW` aborts the batch
   before `BEGIN TRANSACTION`, so in a client that continues past errors (SSMS without SQLCMD mode, sqlcmd without
   `-b`) every later batch skips itself via step 3. Checks:
   - `O3SchemaVersion` exists, and its row with the largest `O3SchemaVersionId` has `SchemaSha256` equal to the step's
     `from` SHA and `BuildFlags` equal to the flags `migrate` was given;
   - every table and column the script renames, alters or drops exists with the type, length and nullability the
     `from` model gives it (catches a wrong `--clean`, wrong flags and hand edits).

   It ends with `BEGIN TRANSACTION`.
3. Every later batch starts with `IF @@TRANCOUNT = 0 SET NOEXEC ON`, so no batch can run outside the transaction.
4. **Pre-check batch**, before any change, over current and history tables, `THROW` on any non-zero count:
   - a conversion (`convert`, `copy`) would fail or change the value, by type family of the non-NULL source value:
     text→number: the trimmed text does not parse exactly as `decimal(38,18)` (so `'-'`, `'+'` and blanks abort)
     or converts to a different number (rounding); text→bit: not exactly `0`, `1`, `true` or `false`;
     text→date: `TRY_CONVERT` NULL, or the text is empty or whitespace-only; text→GUID: `TRY_CONVERT` NULL
     or the trimmed text is not 36 characters; number→narrower number (precision, scale, `bigint`→`int`): the value
     converted to the new type and back differs or is NULL; anything→text: `DATALENGTH` of the converted form exceeds
     the target length;
   - a value converted into a coded column (`copy` or `convert` from a different column kind or type) is not in the
     target value list (value lists are inlined into the script from the `to` model, never read from
     `StandardValuesLookup`; membership and drift compare under a binary collation, so a case-only respelling
     counts as out of list). Since #253 the lists hold NumericCodes and a coded column stores codes, so the
     comparison is by code (2026-12-18);
   - a `copy` between a coded and a plain column (either direction) finds any non-NULL source value, current or
     history (2026-12-18, #253; see the fail-closed note above);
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
    KeyElement, Attribute, value and `ActiveFlag = 1` only on matched codes where one of them differs (so unchanged
    rows gain no history), insert new codes, set `ActiveFlag = 0` on active codes the target lacks; `HistoryUser` =
    `py-o3 migrate`. No data column references
    this table, so relabels are safe; its history grows (the one exception to the temporal constraint).
    **Superseded 2026-12-18 (#253):** the MERGE is always emitted (`--include-lookup` is a deprecated no-op, and
    `include_lookup` is always among the recorded build flags) and runs right after the pre-check batch (step 4),
    before any foreign key is dropped or added and before any rename or DDL, so a new coded column's foreign key finds
    its lookup rows. Every coded column references the lookup now, but the MERGE never deletes a row (it deactivates),
    so stored codes keep resolving and a relabel only rewrites the lookup row. Steps 5 to 9 then drop and re-add the
    coded foreign keys with the rest (`coded_foreign_key_name`, `ON DELETE`/`ON UPDATE NO ACTION`), and the `to` build's
    coded foreign keys are among those added. SQL Server cannot `MERGE` into a table that more than 253 foreign keys
    reference, so generation refuses a pair in which the `from` or the `to` schema has more than 253 coded columns (the
    2026-11-06 schema has 218); the MERGE runs while the `from` schema's foreign keys still exist.
11. Insert the `to` row (with `BuildFlags`) into `O3SchemaVersion`; `COMMIT`.

Re-running an applied script stops at the guard and changes nothing.

**Note 2026-12-18 (#253), rebuild, not migrate, for a pre-#253 database.** The guard expects `varchar(32)` on every
coded column of the `from` model, so a database built before #253 (`varchar(max)` names, no lookup foreign keys)
fails the catalog guard of any step that alters, renames or drops a coded column. A step that touches no coded column
could still pass the guard, because the schema SHA and build flags can match, and would then leave names in coded
columns; so the rule is not "the guard will catch it": rebuild such a database from the current DDL, then migrate. The
same holds for a database stamped with `--adopt-build-flags`, which records `include_lookup` even on a database that
has no lookup.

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
  starts with the `@@TRANCOUNT` guard; no `SET NOEXEC ON` precedes a `THROW` in the guard batch; versioning OFF
  appears only for a table drop; no `UPDATE` or `DELETE` statement appears except the `StandardValuesLookup` MERGE (FK
  `ON DELETE`/`ON UPDATE` clauses are not statements).
- **AC4** Every conversion in the AC3 script (`ALTER COLUMN` to a different type family, a shorter length or a lower
  precision/scale) has the matching per-family pre-check on both the current and the history table, every `copy` or
  `convert` into a coded column has an aborting membership pre-check, and every surviving or renamed coded column has
  a warning-only drift count.
- **AC4b** A build's DDL inserts `BuildFlags` equal to the canonical flag string (one test per flag combination used by
  the golden fixtures); golden DDL tests pass with the new column.
- **AC5** With no step starting at `--from`, `migrate` reports up to date and writes nothing.

Container (SQL Server 2022, run by `scripts/mssql_integration.sh`):

- **AC6** Build 2025 `_Fixed` (`--phi-allowed --include-patient-hash`; 2025 `_Fixed` cannot take `--include-lookup`
  because it has a duplicate NumericCode, issue #20), seed `SYNTHETIC_` rows with
  history (via updates and deletes before migrating), apply the generated 2025 → 2026 script: the catalog equals a
  fresh 2026 build under the same flags, compared as sets with case-sensitive names (tables, columns, types, lengths,
  nullability, defaults, FKs, temporal pairing of every history table; column order and all constraint names masked),
  except the tables and columns the decisions file keeps (including `_pre_` side columns) and the nullable-backfill
  columns, which differ only in nullability.
- **AC7** After AC6: renamed and `copy`-toggled columns keep their values in current and history rows; `convert`ed
  columns hold the converted form; `_pre_` side columns hold the old values; backfilled columns hold the backfill
  value in current and history rows (nullable-backfill columns hold NULL in every current and history row); for every surviving temporal O3 table other than `StandardValuesLookup`, the
  number of current and history rows and every row's `ValidFrom`/`ValidTo` are unchanged.
- **AC8** On the AC11 synthetic pair built with `--include-lookup`: after migrating, `StandardValuesLookup`'s active
  rows equal the fresh target build's rows (NumericCode, KeyElement, Attribute, value), codes absent from the target
  remain with `ActiveFlag = 0`, a relabeled code carries the target label, and unchanged codes gained no history row.
- **AC9** Re-running the applied script stops at the guard with the guard's error message in the output and a
  non-zero exit (sqlcmd `-b`); catalog and data unchanged. Running it against a database at another version, against
  one without `O3SchemaVersion`, with mismatched build flags, or with one touched column hand-altered also stops at the
  guard with its message and nothing changed. The same holds (message shown, nothing changed) when the script is run
  with its `:on error exit` line removed and without `-b`.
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
- **AC13** A 2026 database whose `O3SchemaVersion` lacks `BuildFlags` (built, then the column dropped, to stand in for
  a pre-feature build), given the `--adopt-build-flags` script: afterwards `O3SchemaVersion`'s catalog equals a fresh
  build's and every row's `BuildFlags` equals the canonical flags given; re-running the script stops at its guard with
  its message and changes nothing.

**Note 2026-12-18 (#253) on the criteria.** AC6 and AC8 build with the lookup, which is always emitted now (the
2025 `_Fixed` build takes it since #20), and the catalog comparison includes the coded foreign keys, one per coded
column of the target. In AC7 the `copy`-toggled coded/plain columns hold no data before the migration (all NULL, in
current and history rows; a NOT NULL source needs an empty table), and a seeded value in one of them, current or
history only, stops the script at the pre-check with the table, column and scope in the message.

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

The container criteria (AC6–AC12) run only in `scripts/mssql_integration.sh`, not in the profile's unit test command,
so that script is part of every container task's criteria and of the final and pre-merge verification.

The user drafts a decisions file after an AAPM release, curates it, commits it, generates the script, reads it, takes
a backup and runs it with `sqlcmd -b`. No migration ships in this feature (2026-11-06 is the baseline); the
2025 → 2026 decisions file is a test fixture.

## Deferred

- PostgreSQL migrations.
- Remapping stored coded values that a release respelled (`value_remaps`; needs a data UPDATE and a history policy).
  (Since #253 a respelling under the same code needs no remap: the stored code is unchanged and the lookup carries the
  new label; only a code removed from a list stays unresolved by the new list.)
- Translating stored values across a coded/plain `copy` toggle (name to code or back): it needs a data UPDATE, which
  the script never makes (2026-12-18, #253).
- Writer and ETL updates for future releases.
- More O3 schema releases for the `migration-draft` test corpus: the user will provide further JSON schemas; add them
  when they arrive (hardening issue).
