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
   column's value list. Re-run `migrate` (step 4) as often as you like: it names each remaining problem and the
   entry to add.
3. **Commit** the decisions file here, next to the other steps. A step's `from` must be the previous step's `to`.
4. **Migrate.** `py-o3 migrate --from <basename of the schema the database was built from> -o <dir> [--server mssql]
   [--migrations-dir D] [--schemas-dir S] [--phi-allowed] [--include-lookup] [--include-patient-hash] [--clean]`.
   The build flags must be the ones the database was built with. One `<dir>/<decisions file stem>.sql` is written
   per step, in order. Every step is validated first; if any step is invalid, no file is written. When the database
   is already at the last schema, the command says it is up to date and writes nothing. PostgreSQL is not supported
   yet.
5. **Read** each script before running it.
6. **Back up** the database.
7. **Run** each script in order: `sqlcmd -b -C -S <server> -d <database> -i <script>.sql`. `-b` makes sqlcmd exit
   non-zero on an error; a guard batch stops the script if the database is not at the step's `from` schema with the
   same build flags.

A database built before `O3SchemaVersion.BuildFlags` existed needs one extra script first:
`py-o3 migrate --adopt-build-flags -o adopt.sql [build flags]`, with the flags the database was built with.

## Refreshing StandardValuesLookup without a schema change

A database built with `--include-lookup` before #40 lacks rows in `StandardValuesLookup` (229 for the 2026-11-06
schema). A migration step's MERGE fixes that, but a database already on the newest schema has no step to run. For
that case:

`py-o3 migrate --refresh-lookup --from <basename of the schema the database was built from> -o refresh.sql
--include-lookup [--phi-allowed] [--include-patient-hash] [--clean] [--schemas-dir S]`

`--from` must name a file in the schemas directory, `-o` is a file, and the build flags must be the ones the
database was built with. The script runs the same MERGE a migration step does: it inserts missing codes,
re-activates and relabels changed ones, and deactivates codes that are not in the schema. Its guard stops it unless
the newest `O3SchemaVersion` row records this schema file's SHA-256 and build flags and `StandardValuesLookup` is
system-versioned with its `StandardValuesLookupHistory`. It writes no `O3SchemaVersion` row, because the schema
version does not change, and running it again changes nothing. Back up first and run it with `sqlcmd -b`, as above.
MSSQL only. The MERGE carries one row per NumericCode: a value listed twice verbatim (O3_20250128_Fixed lists
`O3_0030070_00015` twice, #20) is merged once; a NumericCode used by two different values is refused, naming the code.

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
  fresh build on that column's nullability. New writes still supply a value.
