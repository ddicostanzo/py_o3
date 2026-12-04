# py_o3

A Python library to parse the [O3 (Ontology for Oncology)](https://aapmbdsc.azurewebsites.net/Home/Downloads) data model from its JSON schema and generate SQL DDL statements for MSSQL and PostgreSQL databases.

## Installation

```bash
uv sync --dev
```

The `py-o3` command is then available through `uv run py-o3 --help`. The wheel installs its modules under generic
top-level names (`api`, `sql`, `helpers`, `migrations`, ...), so install it into its own environment
(`uv tool install .` or pipx), not next to other packages. `py-o3 ingest-dicom` reads `.env` from the current working
directory.

## Usage

### Parse the O3 JSON schema

The current schema is `O3_20261106_Fixed.json` (the 2026-11-06 release after `tools/fix_o3_schema.py`).
The 2025 files stay in `src/Resources` for reference.

```python
from api.data_model import O3DataModel

model = O3DataModel("Resources/O3_20261106_Fixed.json", clean=True)

# Inspect key elements
for name, element in model.key_elements.items():
    print(name, len(element.list_attributes), "attributes")
```

### Generate SQL tables

```python
from api.workflow import create_model, create_tables, create_standard_value_lookup_table, foreign_key_constraints
from helpers.enums import SupportedSQLServers

model = create_model("Resources/O3_20261106_Fixed.json", clean=True)
sql_type = SupportedSQLServers.MSSQL  # or SupportedSQLServers.PSQL

# Generate CREATE TABLE statements for all key elements
tables = create_tables(model, sql_type, phi_allowed=True)

# Generate a standard value lookup table with INSERT commands
lookup = create_standard_value_lookup_table(model, sql_type)
tables["StandardValueLookup"] = lookup.sql_table()
insert_commands = lookup.insert_commands()

# Generate ALTER TABLE foreign key constraints
fk_commands = foreign_key_constraints(model, sql_type)
```

### Write SQL to file

```python
from api.workflow import write_sql_to_text

from api.workflow import history_preamble

# PostgreSQL: the history trigger functions must come before the first table (empty for MSSQL)
write_sql_to_text("output.sql", history_preamble(sql_type) + [v for v in tables.values()], write_mode="w")
write_sql_to_text("output.sql", insert_commands)
write_sql_to_text("output.sql", fk_commands)
```

## Ingest DICOM metadata and DVHs

```bash
uv run py-o3 ingest-dicom <folder> --template "Pelvis - Prostate" [--dry-run] [--report plans.csv] [--json-out dvh.json]
```

Reads the RTPLAN, RTSTRUCT and RTDOSE files in a DICOM_Transport or rt-dataprep folder, pairs them by UID, and
writes plan fields, structure sets, DVH curves, metrics and provenance into the O3 database (connection from the
`O3_*` keys of `.env`), one transaction per plan. Each plan ends with one `plan #<n>: <outcome> (<reason>)` line.
Logs and stdout never contain an MRN, name, UID, path or ROI name.

- `--template` is a file stem from `src/Resources/dvh_templates/` (case-insensitive); it is stored as
  `DVHIngestSource.Template`. An unknown stem, an objective the metric parser rejects, or a bad
  `src/Resources/delivery_device_map.json` aborts (exit 2) before any DICOM is read. The delivery map is read from
  that file only (no flag) and is validated against the O3 Delivery Device list, also with `--dry-run`. Machine
  names (and DICOM patient position codes) match case-insensitively, ignoring surrounding whitespace, so a map
  whose keys differ only that way (`"TrueBeam1"` and `"TRUEBEAM1"`) also aborts.
- `--dry-run` computes everything and never constructs a DB connection. It refuses the same plans as the
  writer's pre-connection checks, for the same reason.
- A structure slot whose contours or DVH fail on the data is skipped (`DVH computation failed (<class>)`) and the
  other slots still compute; when every slot of a plan fails that way, the plan is refused
  (`every DVH slot failed`). The same error classes raised by py_o3's own code are treated as bugs and refuse the
  plan by class name.
- Exit code: 0 when every plan was written or partially written with reasons; 1 when any plan was refused or no
  RTPLAN was found; 2 when the run aborted.

### PHI output files

`--report` and `--json-out` are the only outputs that hold PHI (RTPLAN directories, ROI names). Write them
where PHI is allowed; they are made readable by the owner only, whether new or overwritten: mode 0600 on
POSIX, and on Windows a protected ACL with a single full-control entry for the running user (no inherited
entries), with the running user made the file's owner (an elevated session would otherwise leave a new file
owned by Administrators, who keep implicit rights to read and change the ACL). The owner and the ACL are read
back before anything is written. Both files are opened before the
database connection, so if either cannot be made owner-only (for example on FAT/exFAT, a NAS share
without ACL support, or a CIFS mount that ignores chmod) the run stops with exit 2 before any DB write,
and an existing file is left unchanged.

- `--report`: CSV with columns `plan_ordinal, rtplan_directory, outcome, reason`.
- `--json-out` schema (version 1):

```
{"schema_version": 1, "template": "<file stem>", "dry_run": bool,
 "plans": [{"plan_ordinal": int, "outcome": "written|partial|refused|dry-run written|dry-run partial|dry-run refused",
            "reasons": [str], "dvh_status": "ok|skipped|pending",
            "slots": [{"slot_name": str, "roi_name": str, "roi_number": int, "group_name": str,
                       "objectives": [str], "min_dose": float, "max_dose": float, "mean_dose": float,
                       "stdev_dose": float, "median_dose": float,      # cGy
                       "in_grid_fraction": float, "total_volume_cc": float, "volume_cc": float,
                       "curve": "dose,volume%;...", "metrics": {objective: float | null},
                       "skip_reason": str | null}]}]}
```

A skipped slot has `skip_reason` set and null numbers. When a plan's `dvh_status` is `skipped` (no dose, or a
rejected dose grid), its slots carry no values and `skip_reason` is null. Plans refused by the consistency gate or by an exception have an empty `slots`
list; a plan the writer refuses (patient or plan not matched, DB error) keeps its computed slots.

### One-time DDL step

`DVHIngestSource` is a py_o3-owned table that is not part of O3. The `py-o3 -i ... -o ...` DDL command appends
its `CREATE TABLE` and `ALTER TABLE ... FOREIGN KEY` statements after the O3 foreign keys, followed by the
`O3SchemaVersion` CREATE and INSERT (the schema file's name and SHA-256). An existing deployment applies the two
`DVHIngestSource` statements to its O3 database, once, before the first real run.

### Validation workflow

1. Run `--dry-run --json-out` on a few real plans per site.
2. Compare the JSON against Eclipse DVH exports locally:
   `uv run python scripts/compare_eclipse_dvh.py <export.txt> <dvh.json> --plan N --tolerance-pct X --tolerance-cgy Y`.
   Besides the template objectives (re-computed from the Eclipse curve), it checks the export's own `Mean`, `Median`
   and `Max Dose` lines against the JSON. The export may be UTF-8 or UTF-16 with a byte-order mark.
3. Run without `--dry-run` once the comparison agrees.

## ETL (experimental)

`src/etl/` and `src/etl_main.py` map the Varian/Aria DWH onto O3: they suggest a DWH-to-O3 crosswalk, build a
lineage report, and export extract SQL. Treat it as experimental.

- The ETL is offline-only. It never connects to a database. `ETLRunner.export_sql` writes one
  `<entry_point>_etl.sql` file per entry point: the extract SELECT plus a commented TARGET MAPPING block
  (`-- <table>.[<column>] <- [<source alias>]`, grouped per O3 key-element table). The files contain no INSERT,
  MERGE, UPDATE or DELETE. A test fails if any module under `src/etl/` imports a database driver or calls
  cursor or transaction methods.
- Loading into O3 is out of scope (#43). It would need patient linkage that the PHI gate below rules out: every
  O3 child table has a NOT NULL parent key, and the extract cannot carry the patient identifier needed to find
  it. A live loader would be new design work, starting from patient identity and MRN hashing.
- `Loader.target_map` raises when two crosswalk entries map to the same O3 column. Keep one confirmed entry per
  O3 attribute and entry point.
- py_o3 does not populate `PatientIdentifierHash`; it only generates the table.
- The registry deny list (`fieldPolicyDefaults` in `src/Resources/model_registry.json`, merged with each model's
  `fieldPolicy`) is the only PHI gate. It names the HIPAA Safe Harbor direct patient identifiers and is
  matched case-insensitively against the column, the alias and every identifier in a model select's expression. Treatment and activity dates are
  still emitted, so the output is a limited data set, not de-identified data.
- On its first run `etl_main.py` writes the generated crosswalk to `src/Resources/crosswalk.json`, which is
  gitignored, and stops. Curate it (one confirmed entry per O3 attribute) and re-run to export. Do not commit it.

## Architecture

### Parsing pipeline

1. `O3DataModel.__init__(json_file)` reads the JSON schema file.
2. `__json_to_dictionary()` parses JSON, fixing Unicode escape issues (`\\u002B`).
3. `__create_key_elements()` creates `O3KeyElement` objects from the JSON array.
4. Each `O3KeyElement` creates its `O3Attribute` and `O3Relationship` lists.
5. Each `O3Attribute` creates its `O3StandardValue` list from `StandardValuesList` strings.
6. The optional `clean=True` flag normalizes data types and cleans standard value lists.

### SQL generation

- `KeyElementTableCreator` maps each `O3KeyElement` to a `CREATE TABLE` statement with identity, attribute, foreign key, and history columns.
- `AttributeToSQLColumn` maps O3 attributes to SQL columns using a priority-ordered data type resolution chain.
- `ForeignKeysConstraints` generates `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY` commands from `ChildElement-Of` relationships.
- `StandardListTableCreator` / `LookupTableCreator` create tables for standard value enumerations with batched `INSERT` commands.
- `PatientIdentifierHash` creates an MRN-hash-to-anonymous-ID mapping table.

### SQL dialect support

SQL generation supports both MSSQL and PostgreSQL via the `SQLDialect` protocol (`src/sql/dialect.py`) with concrete implementations in `src/sql/dialects/`. MSSQL uses temporal tables with `SYSTEM_VERSIONING`; PostgreSQL gets the same history from triggers (#44).

On SQL Server, py_o3 targets the `dbo` schema (`MSSQL_SCHEMA` in `src/sql/dialects/mssql_dialect.py`): `CREATE TABLE`
statements are unqualified, while history tables and migration scripts name `dbo` explicitly, so run the DDL under a
login whose default schema is `dbo`.

The tables py_o3 owns that are not part of O3, `DVHIngestSource` and `O3SchemaVersion`, are built in
`src/sql/owned_tables.py` from the same dialect primitives. `api.workflow.ddl_commands(...)` returns the full DDL the
CLI writes (`"".join(...)` is the output file); `create_tables` still returns only the key element tables.

#### PostgreSQL history

Every table that MSSQL makes system-versioned (all but `O3SchemaVersion`) gets, in the PostgreSQL DDL:

- a `HistoryDateTime timestamptz` column, set to `now()` on every INSERT and UPDATE by the `o3_history_stamp`
  trigger (a value the client supplies is overwritten);
- a `<T>History` table, `CREATE TABLE <T>History (LIKE <T>)` plus `ValidTo timestamptz NOT NULL`, with no primary
  key, so one row can have many versions;
- an `o3_history_capture` trigger that, after each UPDATE or DELETE, copies the old row into `<T>History` with
  `ValidTo = now()`. Columns are matched by name, so column order in the two tables never matters;
- an `o3_history_no_truncate` trigger that refuses `TRUNCATE` (row triggers never see it, and SQL Server refuses
  `TRUNCATE` on a temporal table);
- on `<T>History` itself, an `o3_history_read_only` trigger that refuses UPDATE, DELETE and any INSERT not made from
  inside a trigger such as `o3_history_capture`, and the same `o3_history_no_truncate` trigger (#92), as SQL Server
  refuses DML on a history table (error 13559).

The four trigger functions are created once at the top of the DDL (with the Python API, write
`history_preamble(sql_type)` first). `now()` is the transaction start time, as for SQL Server's period columns, so
every row changed in one transaction gets the same time. A transaction that started before the row version it updates
or deletes was written would store a period that ends before it starts; it fails with `serialization_failure`
(retry it), as SQL Server refuses the same case (error 13535). The capture trigger looks the history table up in the
changed table's own schema, never through `search_path`. A `<T>History` name over PostgreSQL's 63-byte limit is
shortened to 47 bytes of `<T>`, `_`, 8 hex digits of its SHA-256 and `History`.

PostgreSQL silently truncates any identifier over 63 bytes, so two long names sharing a 63-byte prefix would collide.
The PSQL DDL shortens every such table, column, index and constraint name the same way: its first 54 bytes, `_`
and 8 hex digits of the SHA-256 of the full name. Nothing the CLI emits is that long; only the Python API's individual
standard value tables (`create_individual_standard_value_tables`), named by attribute string codes of up to 69
characters, get shortened names. The PSQL build raises `ValueError` if any two table, history table or index names, or
two foreign key names on one table, would still be the same identifier in PostgreSQL.

The read-only guard lets an INSERT through only when it comes from inside another trigger (`pg_trigger_depth() > 1`),
which is how `o3_history_capture` writes; a client statement is refused. It guards against mistakes, not against a
role that writes its own trigger to insert history rows (that INSERT also arrives from inside a trigger). It has no
session switch, since any role can
`SET` one. To remove history rows (the counterpart of `SYSTEM_VERSIONING = OFF`, which needs `ALTER`), the table
owner disables the guard inside one transaction, so a failure leaves it on:

```sql
BEGIN;
ALTER TABLE PatientHistory DISABLE TRIGGER o3_history_read_only;
DELETE FROM PatientHistory WHERE ...;
ALTER TABLE PatientHistory ENABLE TRIGGER o3_history_read_only;
COMMIT;
```

`ALTER TABLE ... DISABLE TRIGGER` needs ownership of the table, so keep ownership of the history tables away from
application roles. Those roles still need `SELECT` and `INSERT` on the history tables: `o3_history_capture` is not
`SECURITY DEFINER`, so its INSERT runs with the privileges of the role that changed `<T>`, and without `INSERT` every
UPDATE and DELETE on `<T>` fails. The guard, not the privilege, refuses their direct writes.
`session_replication_role = replica`, which skips all triggers, needs superuser.
Restore data-only dumps with `pg_restore --data-only --disable-triggers`, or the stamp trigger replaces every
restored `HistoryDateTime` with the restore time and the read-only guard refuses every history row.

| MSSQL | PostgreSQL |
|---|---|
| `ValidFrom` | `HistoryDateTime` (current and history tables) |
| `ValidTo` | `ValidTo` (history table only; a current row is open-ended) |
| `FOR SYSTEM_TIME AS OF @t` | the query below |

The rows of `Patient` as of time `t`:

```sql
SELECT PatientId, HistoryDateTime /* , ...columns */ FROM Patient WHERE HistoryDateTime <= :t
UNION ALL
SELECT PatientId, HistoryDateTime /* , ...columns */ FROM PatientHistory WHERE HistoryDateTime <= :t AND :t < ValidTo;
```

PostgreSQL databases built before this change have neither the history tables nor the triggers, and no adopt script
ships: rebuild them from the current DDL. Databases built between #44 and #92 have history tables without the
read-only guard; rebuild them, or run the current `history_preamble()` and, for each history table, the two
`CREATE TRIGGER ... ON <T>History` statements from `table_suffix`. Migration scripts (`migrate`) are MSSQL-only; PostgreSQL migrations (#33)
will have to change `<T>` and `<T>History` together.

A custom `SQLDialect` must implement `history_preamble()` (#44) and `identifier()` (#80): `SQLTable` checks the
protocol with `isinstance`, so an object written against the older protocol is refused (#93).

`O3SchemaVersion.AppliedAt` is `timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP` in PostgreSQL (#49), like every other
PostgreSQL time column; MSSQL keeps `datetime2 ... DEFAULT SYSUTCDATETIME()`. Databases built earlier have a
`timestamp` column holding naive UTC; nothing in py_o3 reads `AppliedAt`, so it keeps working. To convert it
(optional; `AT TIME ZONE 'UTC'` is required, or PostgreSQL reads the stored values in the session TimeZone):

```sql
ALTER TABLE O3SchemaVersion ALTER COLUMN AppliedAt TYPE timestamptz USING AppliedAt AT TIME ZONE 'UTC', ALTER COLUMN AppliedAt SET DEFAULT CURRENT_TIMESTAMP;
```

## Environment setup

Database connectivity (optional) requires a `.env` file with prefixed keys. See `.env.example` for the required format. Keys use the pattern `O3_SERVER`, `O3_DATABASE`, `AURA_SERVER`, etc.

Values are used as python-dotenv returns them, with interpolation turned off: `${VAR}` is kept as written, not
expanded. python-dotenv still treats ` #` in an unquoted value as a comment, so single-quote any value that contains
one. Every required key needs a value; a bare `O3_PASSWORD` line is refused, even under Integrated auth. When the ODBC connection string is built, any value that contains `;`, `{` or `}`, or
starts or ends with whitespace, is wrapped in braces with `}` doubled, so a password such as `a;b}c` works as written.
`*_DRIVER` may be written with or without its braces (`{ODBC Driver 18 for SQL Server}` or
`ODBC Driver 18 for SQL Server`); surrounding whitespace is ignored.

> **Upgrade note (#51):** earlier versions did not escape connection string values. If you worked around that by
> wrapping a server, database, user or password value in braces yourself in `.env`, remove those braces and write the
> value exactly as it is. Hand-written braces are now read as part of the value, so the login would fail.
>
> A value can no longer carry extra ODBC keywords either. A server or database value with an appended `;Keyword=...`
> is now sent as one literal name and the connection fails.

> **Upgrade note (#84):** `.env` values are no longer interpolated. If a value relied on `${VAR}` expansion (for
> example `O3_PASSWORD=${DB_PASSWORD}`), write the value itself in `.env`. A value that contains `$` is now read
> exactly as written.

## Running tests

```bash
uv run pytest           # Run all tests
uv run pytest -v        # Verbose output
uv run pytest tests/test_table_generator.py  # Run a specific test file
```

## Line endings

Schema SHA-256s (decisions files, `O3SchemaVersion.SchemaSha256`, the migration guard), the fix-script pin, the DVH
template pins and the DDL goldens are all computed over raw file bytes. `.gitattributes` therefore marks the schemas,
`src/Resources/`, `tests/fixtures/` and the plan reference files `-text`: Git checks them out exactly as committed on
every OS (some are committed with CRLF on purpose). Every other text file is checked out with LF.

A Windows clone made before `.gitattributes` existed (with `core.autocrlf=true`) still holds CRLF copies of the LF
files and gives SHA-256 mismatches. Fix it once, with no uncommitted changes, from the repository root:

```bash
git status                        # must be clean
git ls-files -z | xargs -0 rm -f  # delete the tracked files from the working tree only
git checkout -- .                 # check them out again under .gitattributes
git status                        # still clean
```

Do **not** run `git add --renormalize .` before re-checking out: on a CRLF working tree it re-adds the LF schemas as
CRLF and changes their SHA-256s. A fresh clone needs none of this. `tests/test_line_endings.py` fails if a pinned
file's working-tree bytes differ from the commit.

## Dependencies

- **Python 3.10+**
- `pyodbc` -- database connectivity (optional, only needed for Aria integration)
- `python-dotenv` -- `.env` file parsing
- `pytest` -- testing (dev dependency)
- `pglast` -- the PostgreSQL parser (libpg_query), used by the tests to parse the generated PostgreSQL DDL (dev
  dependency)

## License

See repository for license details.
