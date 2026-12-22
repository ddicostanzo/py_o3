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
   [build flags]`. The draft lists only what needs a decision. Each entry is `"TODO"` unless pre-filled.
2. **Curate.** Replace every `"TODO"` decision and reason. A coded backfill value must be a member of the new
   column's value list, written as the human-readable value name; the script stores the value's NumericCode, because
   a coded column holds the code (#253). A name the list gives two codes is refused. Re-run `migrate` (step 4) as
   often as you like: it names each remaining problem and the entry to add. The draft's `relabels` section needs no
   curation (see "Relabels" below).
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
   same build flags.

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
                {"table": "T", "column": "C", "nullable": true, "reason": "..."}]
}
```

Decision values:

- **renames**: `rename` accepts a column or table rename candidate. `not_rename` rejects it. The design's
  `not_renames` list is these entries: there is no separate `not_renames` section, `not_rename` is a decision
  value. After a `not_rename`, add a `removals` entry for the old column (and a `backfills` entry if the new column
  is NOT NULL); validation names what is missing.
- **toggles** (a coded column and a plain column for the same attribute): `copy` keeps the value; `new_empty` adds
  the new column empty and the old column follows the `removals` rule.
- **type_changes**: `convert` converts in place; `new_empty` renames the old column aside and adds a new one. A
  conversion to text stores SQL Server's `CONVERT(varchar, x)` form; `note` shows it.
- **removals**: `drop`, or `keep` (the column stays and becomes nullable). A table removal has `"column": null`.
- **backfills**: the value for existing rows of a new NOT NULL column. When a coded column's value list has no
  Unknown, Not documented, Not specified or Other member, do not invent a value: use `"nullable": true` instead of
  `value` (never both). The column is added NULL, existing rows stay NULL, and the migrated database differs from the
  fresh build on that column's nullability. New writes still supply a value. A coded backfill names the value; the
  column stores its code.
- **relabels** (draft only): the codes whose lookup row changes, listed for information; there is no decision to make
  and a curated file may omit the section.
