# O3 schema migrations

A migration moves a database built from one O3 schema file to the next. Each step is a curated JSON
**decisions file** in this directory, named `NNNN_<from-stem>_to_<to-stem>.json` (four digits, ordered by
filename). Only files matching `^\d{4}_.+\.json$` are steps; this README and the schema files are ignored. No
migration ships yet: the 2026-11-06 schema is the baseline.

## Workflow

The commands below are written as `py-o3 ...`. From a source checkout run them as `uv run py-o3 ...`; an installed
`py-o3` console script works as written (#7).

Exit codes: `migration-draft` and `migrate` exit 0 on success, including when the database is already up to date,
1 when a step is invalid, a schema cannot be built (#130), or `--refresh-lookup` refuses (#135), and 2 on a usage
error (argparse). A refusal explains itself on stderr and writes no file; an I/O error while writing several step
scripts can leave the earlier ones behind.

1. **Draft.** `py-o3 migration-draft --from <old schema>.json --to <new schema>.json -o NNNN_<from>_to_<to>.json
   [build flags]`. The draft lists only what needs a decision. Each entry is `"TODO"` unless pre-filled. An existing
   output file is never overwritten, because it may hold curated decisions.
2. **Curate.** Replace every `"TODO"` decision and reason. A coded backfill value must be a member of the new
   column's value list, written as the human-readable value name; the script stores the value's NumericCode, because
   a coded column holds the code (#253). A name the list gives two codes is refused. Re-run `migrate` (step 4) as
   often as you like: it names each remaining problem and the entry to add. The draft's `relabels` section needs no
   curation (see "Relabels" below). A column that is single in one schema and multi-valued in the other needs a
   `flips` entry (see "Value tables" below).
3. **Commit** the decisions file here, next to the other steps. A step's `from` must be the previous step's `to`.
4. **Migrate.** `py-o3 migrate --from <basename of the schema the database was built from> -o <dir> [--server mssql]
   [--migrations-dir D] [--schemas-dir S] [--phi-allowed] [--include-patient-hash] [--clean]`.
   The build flags must be the ones the database was built with. Every build includes `StandardValuesLookup` now
   (every coded column has a foreign key to it), so `--include-lookup` is a deprecated no-op that only prints a
   warning, and the flags the command passes always include `include_lookup`. One `<dir>/<decisions file stem>.sql` is written
   per step, in order. Every step is validated first; if any step is invalid, no file is written. When the database
   is already at the last schema, the command says it is up to date and writes nothing. PostgreSQL is not supported
   yet.
5. **Read** each script before running it.
6. **Back up** the database.
7. **Run** each script in order: `sqlcmd -b -C -S <server> -d <database> -i <script>.sql`. `-b` makes sqlcmd exit
   non-zero on an error; a guard batch stops the script if the database is not at the step's `from` schema with the
   same build flags, or if the default schema of your login is not `dbo` (the script creates tables without naming a
   schema). A failed `sp_rename` stops the step too, also without `-b`: it is rolled back and records no schema version.

A step rewrites no stored O3 value (an added NOT NULL column gets its backfill). Besides the DDL it changes data in two places: the `StandardValuesLookup` MERGE, and
`AriaSourceKey` when that table exists. Its `O3Table` names the table of each row `load-aria` wrote, so the rows of a
renamed table are renamed with it (otherwise the next load would insert every row again) and those of a dropped table
are deleted.

A column that stays but whose `DEFAULT` differs between the two schemas gets the `to` schema's `DEFAULT`; stored values do
not change. The old constraint has no fixed name, so the script looks it up when it runs. `O3_20250709` to
`O3_20261106_Fixed` is such a pair: the `=` member of `ReirradiationEvaluation_DVHMetric.DVHMetricComparisonTypeId` has
a new code. A column with a `DEFAULT` whose type or nullability also changes is still refused.

`include_lookup` is a required build flag. The script generators (`migrate`, `--refresh-lookup` and
`--adopt-build-flags`) refuse a flag string that is not canonical, with one of two messages (`<flags>` is the string
you passed). A string without an `include_lookup` entry (after trimming whitespace around each comma-separated
entry) gets
`build flags '<flags>' are not canonical: include_lookup is required (use api.workflow.canonical_build_flags)`. A string
that names `include_lookup` but is unsorted, repeated, unknown, or has an empty or padded entry (`include_lookup,`,
`clean, include_lookup`) gets `build flags '<flags>' are not canonical (use api.workflow.canonical_build_flags)`.
The command line always supplies it; a caller of `migrations.mssql_script` passes `canonical_build_flags(...)`.

A database built before `O3SchemaVersion.BuildFlags` existed needs one extra script first:
`py-o3 migrate --adopt-build-flags -o adopt.sql [build flags]`, with the flags the database was built with.
It records `include_lookup` in the flags even on an old database that has no `StandardValuesLookup` and no coded
foreign keys; a later `migrate` or `--refresh-lookup` then stops at the catalog guard, so rebuild such a database
instead of adopting it.

## Coded columns store O3 codes

A coded `...Id` column holds the value's NumericCode (`varchar(32)`) with a foreign key to
`StandardValuesLookup (NumericCode)`, not the value name (#253). In a non-clean build a list that holds only
placeholders (`Reference System...`, `Current ICD standard...`) is not coded: the column is plain text and has no foreign
key (#258), so a database built non-clean before that is rebuilt, and a step that touches such a column stops at the
catalog guard. Consequences for a migration:

- The snapshot lists one foreign key per coded column, named by `coded_foreign_key_name`
  (`fk_<table>_<column>`). A changed table drops and re-adds them like the relationship foreign keys, which covers
  renames, coded/plain toggles, `new_empty` asides, removals and new tables.
- The `StandardValuesLookup` MERGE runs right after the pre-checks, before any foreign key is dropped or added, so a
  new coded column's foreign key finds its lookup rows. The MERGE never deletes a row (it deactivates).
- Value lists are compared by code. A value whose name changes under the same code is not a value-list change.
  Drift counts and the membership pre-check of a coded column list codes; a decisions file still names values by
  name.
- A `copy` toggle between a coded and a plain column (either direction) never moves a stored value: a coded column
  holds a code and a plain one a value name, and the script does not UPDATE O3 rows (so it adds no history rows and
  needs no translation). Its pre-check batch aborts with `pre-check coded-plain-copy failed` (naming only table,
  column and `current` or `history`) when the source column holds any non-NULL value in the current or the history
  table. When every value is NULL (for a NOT NULL source column: when the table, current and history, is empty) the
  copy is a plain `sp_rename` and `ALTER COLUMN`. For a populated column choose
  `new_empty` (the new column starts empty and the old one follows the `removals` rule); the existing O3 database is
  rebuilt for #253 rather than migrated.
- The migration refuses a pair in which the `from` schema has more than 253 coded columns, or the `to` schema's coded
  columns plus the coded foreign keys of the tables a `keep` decision leaves in place exceed 253: the MERGE runs while
  the `from` schema's coded foreign keys still reference the lookup, and SQL Server cannot MERGE into a table
  referenced by more than 253 foreign keys.

## Value tables (multi-valued attributes)

A coded attribute whose `MoreThanOneValueAllowed` flag allows several values (`is_multi_coded`) is stored in the value
table `<Parent>_<column without the Id suffix>` (`Patient_Race`), not in a column of its parent (#270; the README's
"Value tables for multi-valued attributes" describes the table). The snapshot keeps such an attribute as a column entry
of its parent marked `multi`: nullable, with the old NOT NULL kept as `required` (the writers enforce it), and the value
table's two foreign keys (to the parent, named by `parent_foreign_key_name`, and to the lookup, named by
`coded_foreign_key_name`) are listed with the parent's. Consequences for a migration:

- **Decisions name (table, column)** like every other entry: the parent table and the column the attribute has
  (`Patient`, `RaceId`). The script resolves a multi column to its value table. The `renames`, `toggles` and `removals`
  sections work per (table, column) as before.
- **No type change, nullability change or backfill applies to a multi column** (the column in the `to` schema), and
  the draft emits none (a required multi attribute that is NOT NULL in one schema and multi in both needs no entry;
  the NOT NULL single target of a multi -> single flip does take a backfill, see "Flips"). An added multi column, even a
  required one, creates its value table empty: the writers enforce `required`. A `backfills` entry for a multi column
  is refused as stale (`stale decision: backfills entry T.C: it is a multi column (value-table storage): a backfill
  cannot apply to it`). The value list is compared by code, as for any coded column.
- **Pre-checks read the value table.** Drift counts, the membership check, the removed-code checks and the `TABLOCKX`
  lock list of a multi column read the value table and its history, not the parent.
- **The catalog guard has a row for every value table of the `from` schema** (the table with its history, the
  `<Parent>Id` column and the value column), so a database built before #270, which has none, stops at the guard: rebuild
  it.
- **The 253 counts include the value tables' lookup foreign keys** (the build-time check, guard 50001 and guard 50002
  below read the same list as the DDL).

What each change does:

| Change | DDL emitted |
|---|---|
| Added multi column on an existing table | `CREATE TABLE` of the value table (with history) in the new-tables batch, then both foreign keys in the foreign-key batch. The parent gets no `ADD COLUMN`. |
| Added table | Also its value tables, and both foreign keys of each. |
| Removal `drop` of a multi column | System versioning OFF, then `DROP TABLE` of the value table and its history. |
| Removal `keep` of a multi column | The value table, its history and its parent foreign key stay. Its lookup foreign key is dropped, as a kept column's is, so it is not counted for 253. |
| Removal `drop` of a table | Also drops its value tables (before the table). |
| Removal `keep` of a table | Its value tables stay with both foreign keys; their lookup foreign keys count toward 253 like the kept table's own coded columns. |
| Renamed parent table | `sp_rename` of each value table, its history table, its primary key (`PK_<ValueTable>`, `N'OBJECT'`) and its `<Parent>Id` column, with system versioning ON. Its foreign keys are dropped and re-added under the new names. |
| Renamed multi column | `sp_rename` of the value table, its history table, its primary key and its value column. Its foreign keys are dropped and re-added. |
| Any other change to the parent | None: a value table is not dropped and re-added with a touched parent. |

A value table that a step drops is left under its old name until the drop batch, which runs after the renames.

### Flips

A **flip** is the same column (same table and column name) that is single in one schema and multi in the other. It
needs a decision under the optional `flips` key (a file without the key has none, so older files stay valid and
`version` stays 1). The draft lists each flip with `"decision": "TODO"` and `"reason": "TODO"`, plus `direction`
(`single_to_multi` or `multi_to_single`) and the old and new value lists by code (`from_codes`, `to_codes`; information
only, validation ignores them). `table` is the table's name in the `to` schema. A flip under a table rename candidate
is not in the draft; validation asks for its entry once the rename is decided `rename`, allows it (and the backfill
entry below) while the rename is still `TODO` or invalid, and reports it stale after `not_rename` (`the table rename
A -> B is not_rename, so no column of it survives`).

```json
"flips": [{"table": "T", "column": "CId", "decision": "new_empty|copy|TODO", "reason": "...",
           "direction": "single_to_multi", "from_codes": ["..."], "to_codes": ["..."]}]
```

- **`new_empty`** sets the old storage aside; nothing is destroyed and no value moves. Single -> multi renames the
  column `<Column>_pre_<to-stem>` (`<to-stem>` is the file name of the `to` schema without `.json`) and makes it
  nullable, then creates the value table (empty). Multi -> single renames the value table, its history table and its
  primary key to `<ValueTable>_pre_<to-stem>`, drops its lookup foreign key (as for a kept value table) and re-adds its
  parent foreign key under the set-aside table's name, then adds the single column. The new names let a later step
  create `<ValueTable>` again, because SQL Server constraint names are schema-wide.
- **`copy`** is allowed only when there is nothing to move. A pre-check aborts the script with
  `pre-check flip-copy failed: <table>.<column> (current|history): <n> row(s)` on any non-NULL value (single -> multi)
  or any value row (multi -> single), in the current or the history table. With no data, `copy` emits what `new_empty`
  does except that the old storage is dropped instead of set aside.
- **`TODO`** is refused.

**A multi -> single flip onto a NOT NULL column** (under `phi_allowed` every required attribute is NOT NULL, so check
the flags too) needs a `backfills` entry for the new column, whichever the decision, because the old rows have no value
for it:

- `missing decision: add a backfills entry for T.C (NOT NULL; the multi -> single flip adds the column empty)`

The entry is keyed by the table's name in the `to` schema, so a flip under a renamed parent names the new table. The
draft lists it after the entries for added columns, pre-filled with the first Unknown, Not documented, Not specified or
Other member of a coded column's value list (else `TODO`); the entry is never stale for a flip. Validation applies
every backfill check to it, and the script adds the column as it does a new NOT NULL column, for `new_empty` and `copy`
alike: `ALTER TABLE T ADD C <type> NOT NULL CONSTRAINT DF_mig_<n> DEFAULT '<code>' WITH VALUES` (the code of the named
value; the plain value for a plain column) writes the value into every current and history row of the parent, then the
temporary default is dropped. When the fresh build has the same default, the column is added with an unnamed `DEFAULT`
instead and nothing is dropped; a fresh-build default is always added unnamed, as a fresh build does, so no
`DF_mig_<n>` outlives its step and a later step can use the name again (#284). Under `copy` the pre-check still aborts
on any stored value row, so every parent row is value-less and takes the backfill. `"nullable": true` instead of
`value` follows the rule for added columns (only a coded column whose value list has none of those members): the column
is added NULL, existing rows stay NULL, and the fresh build's DEFAULT is added only when the column has one. With a
`value`, O3 readers see the backfill value in every existing row until the writers reload; under `new_empty` the old
codes stay in `<ValueTable>_pre_<to-stem>`.

A flip under a renamed parent table is handled (the value table is renamed straight to its set-aside name). A flip is
not a rename: see the refusals below.

### Same-name toggles

A column that changes between plain and coded-and-multi keeps its name, so it is a same-name toggle in `toggles`
(`"from"` equal to `"to"`), not a flip. It is accepted only when the multi side is decided `new_empty`; the script then
sets the old storage aside exactly as a flip does. A same-name toggle with no multi side is refused (`change kind
'same-name toggle' has no DDL mapping`), and so is a `copy`.

**A same-name multi -> plain toggle onto a NOT NULL column** (a placeholder-only list, so a `varchar(max)` column that
takes the value as written) needs a `backfills` entry for the column in the same way as a flip does, and the script adds
it as described under "Flips" (`ALTER TABLE T ADD C varchar(max) NOT NULL CONSTRAINT DF_mig_<n> DEFAULT '<value>' WITH
VALUES`; the value table is set aside, its old codes stay in `<ValueTable>_pre_<to-stem>`). The entry is required when
the toggle is decided `new_empty` or has no `toggles` entry at all, and optional (never stale) while the decision is
`TODO` or invalid or `copy`, which has its own message:

- `missing decision: add a backfills entry for T.C (NOT NULL; the multi -> plain toggle adds the column empty)`

A renamed multi -> plain toggle (`CId` -> `C2Id`) adds a new column, so validation asks for its backfill entry with the
added-column message (`NOT NULL; value and reason`). The draft pre-fills the backfill entry for both kinds, after the
flips.

### Refused combinations

At validation (`migrate` exits 1 and writes no file); each message names the entry:

- a flip with no `flips` entry (`missing decision: add a flips entry for T.C (single -> multi; new_empty or copy)`), a
  `TODO` or invalid decision on one, or a `flips` entry for a column that is not a flip (stale);
- a `copy` toggle whose old or new side is multi (`copy toggle T.a -> b is refused: its old|new side is multi
  (value-table storage) and a copy would write data; use new_empty`): a copy would write data, which migrations never do;
- a `backfills` entry for a multi column (stale, above);
- a rename of a column between single and multi storage (`rename T.a -> b is refused: it changes the column between
  single and multi storage, a rename and a flip in one step; decide not_rename, or curate it as two steps`).

When the script is generated (`MigrationScriptError`, no file is written):

- **A value table cannot be set aside unless the `to` schema file name stem holds only letters, digits and underscores**
  (`cannot set aside the value table of <Parent>.<Column>: the to-schema file name stem must hold only letters, digits
  and underscores`), because the set-aside parent foreign key is written unquoted. Every stem under `src/Resources`
  qualifies.
- A set-aside table, history table, primary key or foreign key name over 128 characters (`the set-aside <kind> name for
  <Parent>.<Column> exceeds 128 characters`).
- A kept value table that follows a renamed parent (`the kept <kind> name for <NewParent>.<Column> exceeds 128
  characters (its parent <OldParent> is renamed)`) when its new table, history table, primary key or parent foreign key
  name is over 128 characters. `<kind>` is the first over-long one in that order; the primary key is never first,
  because it is shorter than the history table. A renamed value table that is not kept takes its names from the `to`
  schema, as a fresh build does, and is not checked.
- A rename target (a renamed table and its history table; a renamed, kept or set-aside value table's table, history
  table and primary key) that equals, without case, an object present when the renames start or an object the step
  adds after them (`<target> and <object> would have the same object name '<name>': SQL Server object names are
  schema-wide and compare ignoring case, and the renames run before any table is dropped` for a present object, `...
  and the step adds that object after the renames` for an added one; the message names both objects). The present
  objects are every table and history table of the `from` schema (those the step later drops too), every value table
  with its history table and primary key (a renamed one under its old name), every foreign key the step does not drop
  first, the objects py_o3 owns (`StandardValuesLookup`, `DVHIngestSource`, `PatientIdentifierHash` with their history
  tables, `O3SchemaVersion`, `AriaSourceKey`, their foreign keys and `AK_NumericCode`, `UQ_AriaSourceKey_*`, whatever
  the build flags) and every other target. The added objects are every added table and its history table, every
  created value table with its history table and primary key, every foreign key the script adds (a kept or touched
  table's foreign keys are dropped and re-added under their old names, and are not in the schema diff) and the
  temporary `DF_mig_<n>` defaults. Only a target's own old name is not compared with the present objects, so a
  case-only rename (`Foo` to `FOO`) is accepted. The check is conservative: it does not simulate the order of the renames, so a step
  that renames a table or value table to the old name of another one renamed in the same step is refused (split it
  into two steps). Fix a refused step by renaming the target differently or by splitting the step (rename first, add
  the object in a later step). A target is not compared with leftovers of earlier steps (a `_pre_` table or column),
  which still fail at run time and roll the step back.
- A kept or set-aside value table whose name, history table name, primary key name or parent foreign key name equals an
  object the step adds (an added or renamed table or history table, a created value table, an added foreign key), compared
  without case: SQL Server object names are schema-wide. The 2025 attribute `ReirradiationEvaluation.DVHMetric` against
  the 2026 table `ReirradiationEvaluation_DVHMetric` is the example. Curate the earlier step to `drop` the value table,
  or rename the other object.

**Kept and set-aside value tables keep their parent foreign key.** A value table from a column `keep`, like one that a
flip set aside, still references its parent table, so a later step that drops that parent fails at `DROP TABLE` (Msg
3726), as a kept whole table already does. Drop the kept value table and its history table by hand first (system
versioning off, then `DROP TABLE` for both), or choose `drop` in the earlier step.

## The 253-reference guards (run time)

The generator counts the foreign keys it knows about from the schema files. The database can hold more (a hand-made
foreign key to `StandardValuesLookup (NumericCode)`, or a table the step keeps), so the scripts count again when they
run. Both guards read `sys.foreign_keys` for `StandardValuesLookup` and use a `THROW`, so they stop the script under
`sqlcmd -b` and, through `XACT_ABORT`, leave the database unchanged:

- **50001, before `BEGIN TRANSACTION`** (migration steps and `--refresh-lookup` scripts, after the catalog guard).
  SQL Server cannot MERGE into the lookup above 253 references (Msg 10927), so the step stops before it would try:

  ```
  guard: more than 253 foreign keys reference StandardValuesLookup; SQL Server cannot MERGE into it
  ```

- **50002, in the last batch, before the `O3SchemaVersion` row is inserted** (migration steps only; a refresh adds no
  foreign key). The foreign key adds are done by then; the check stops the step instead of leaving a database that the
  next refresh or migration would refuse at 50001:

  ```
  guard: after this step more than 253 foreign keys reference StandardValuesLookup; the step is rolled back
  ```

When either fires, list the foreign keys that reference the lookup:

```sql
SELECT OBJECT_NAME(fk.parent_object_id) AS referencing_table, fk.name AS foreign_key
FROM sys.foreign_keys AS fk
WHERE fk.referenced_object_id = OBJECT_ID(N'dbo.StandardValuesLookup')
ORDER BY referencing_table, foreign_key;
```

The O3 ones are named `fk_<table>_<column>` (`coded_foreign_key_name`). Two kinds are extra: a foreign key with any
other name, and an O3-named one on a table that the schema the database is at (its newest `O3SchemaVersion` row: the
failing step's `from` schema) does not have, which is a table an earlier step kept. Never drop a foreign key of a
table that schema has. Drop the extra ones you no longer need with `ALTER TABLE ... DROP CONSTRAINT`, then run the
script again; or rebuild the database from the current DDL. Neither message names a table, column or value.

## Relabels

A code present in both schemas whose label or attribute differs is a relabel: the MERGE rewrites the lookup row and
the stored codes stay as they are. `migration-draft` lists every relabel (code, table, column, old and new label; a
code that moved to another column also carries `from_table` and `from_column`) in a `relabels` section at the end of
the draft, and the generated script lists them in its header. They are information only: no decision is needed and
`migrate` ignores the section, so a hand-decided file without it stays valid. A renamed column lists every code of its
value list, with equal labels.

## Refreshing StandardValuesLookup without a schema change

A database built before #40 lacks rows in `StandardValuesLookup` (229 for the 2026-11-06 schema). A migration
step's MERGE fixes that, but a database already on the newest schema has no step to run. For that case:

`py-o3 migrate --refresh-lookup --from <basename of the schema the database was built from> -o refresh.sql
[--phi-allowed] [--include-patient-hash] [--clean] [--schemas-dir S]`

`--from` must name a file in the schemas directory, `-o` is a file, and the build flags must be the ones the
database was built with. The script runs the same MERGE a migration step does: it inserts missing codes,
re-activates and relabels changed ones, and deactivates codes that are not in the schema. Its guard stops it unless
the newest `O3SchemaVersion` row records this schema file's SHA-256 and build flags and `StandardValuesLookup` is
system-versioned with its `StandardValuesLookupHistory`. It writes no `O3SchemaVersion` row, because the schema
version does not change, and running it again changes nothing. Back up first and run it with `sqlcmd -b`, as above.
MSSQL only. Since #254 the lookup stores the raw O3 value names, so the first `--refresh-lookup` (or migration step)
after it rewrites the labels that the old build had stripped of symbols: about 125 labels for the 2026-11-06 schema
and about 90 for the 2025 schemas, each with a `StandardValuesLookupHistory` row. Later runs change nothing. The MERGE carries one row per
NumericCode: a value listed twice verbatim (O3_20250128_Fixed lists `O3_0030070_00015` twice, #20) is merged once; a
NumericCode used by two different values is refused, naming the code.

## Adding the foreign key indexes without a schema change

A database built before the DDL had foreign key indexes gets them from:

`py-o3 migrate --add-indexes --from <basename of the schema the database was built from> -o add_indexes.sql
[--phi-allowed] [--include-patient-hash] [--clean] [--schemas-dir S]`

The options and the version guard are those of `--refresh-lookup`; the guard also stops a login whose default schema is
not `dbo`. The script creates each index only when the table has none of that name, so it can run again, and it writes no
`O3SchemaVersion` row. A migration step creates and drops an index only together with a relationship foreign key the two
schemas do not share, so run this script on an older database before or after its steps.

## Decisions file shape

```json
{
  "version": 1,
  "from": {"file": "<basename>", "sha256": "<hex>"},
  "to": {"file": "<basename>", "sha256": "<hex>"},
  "renames": {
    "tables": [{"from": "A", "to": "B", "decision": "rename|not_rename|TODO", "reason": "..."}],
    "columns": [{"table": "T", "from": "A", "to": "B", "decision": "rename|not_rename|TODO", "reason": "..."}]
  },
  "toggles": [{"table": "T", "from": "AId", "to": "A", "decision": "copy|new_empty|TODO", "reason": "..."}],
  "type_changes": [{"table": "T", "column": "C", "from_type": "...", "to_type": "...",
                    "decision": "convert|new_empty|TODO", "note": "<text form for convert-to-text>", "reason": "..."}],
  "removals": [{"table": "T", "column": "C or null for a table", "decision": "drop|keep|TODO", "reason": "..."}],
  "backfills": [{"table": "T", "column": "C", "value": "...|TODO", "reason": "..."},
                {"table": "T", "column": "C", "nullable": true, "reason": "..."}],
  "flips": [{"table": "T", "column": "C", "decision": "new_empty|copy|TODO", "reason": "..."}]
}
```

Decision values:

- **renames**: `rename` accepts a column or table rename candidate. `not_rename` rejects it. The design's
  `not_renames` list is these entries: there is no separate `not_renames` section, `not_rename` is a decision
  value. After a `not_rename`, add a `removals` entry for the old column (and a `backfills` entry if the new column
  is NOT NULL); validation names what is missing.
- **toggles** (a coded column and a plain column for the same attribute): `copy` keeps the value; `new_empty` adds
  the new column empty and the old column follows the `removals` rule. A multi side allows only `new_empty` (see
  "Value tables").
- **type_changes**: `convert` converts in place; `new_empty` renames the old column aside and adds a new one. A
  conversion to text stores SQL Server's `CONVERT(varchar, x)` form; `note` shows it.
- **removals**: `drop`, or `keep` (the column stays and becomes nullable; a multi column's value table stays). A table
  removal has `"column": null`.
- **backfills**: the value for existing rows of a new NOT NULL column, or of the NOT NULL single column a multi ->
  single flip or a same-name multi -> plain toggle adds (see "Flips"). When a coded column's value list has no
  Unknown, Not documented, Not specified or Other member, do not invent a value: use `"nullable": true` instead of
  `value` (never both). The column is added NULL, existing rows stay NULL, and the migrated database differs from the
  fresh build on that column's nullability. New writes still supply a value. A coded backfill names the value; the
  column stores its code.
- **flips** (optional): a column single in one schema and multi in the other: `new_empty` sets the old storage aside,
  `copy` is allowed only with no data (see "Value tables").
- **relabels** (draft only): the codes whose lookup row changes, listed for information; there is no decision to make
  and a curated file may omit the section.
