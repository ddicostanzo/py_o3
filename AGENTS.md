# CLAUDE.md - py_o3

## Project Overview
A Python library to parse the O3 (Ontology for Oncology) data model from its JSON schema and generate SQL database structures. The JSON schema is downloaded from the [AAPM BDSC website](https://aapmbdsc.azurewebsites.net/Home/Downloads). Supports both MSSQL and PostgreSQL output.

## Tech Stack
- **Python 3.13+** with **hatchling** build system
- **uv** for package management (`uv.lock` tracked)
- **Dependencies**: `numpy` and `pydicom` (DICOM ingest; also rt_dvh's own dependencies), `rt_dvh` (DVH computation,
  pinned git tag, see "rt_dvh (DVH library)" below), `pyodbc` (DB connectivity), `python-dotenv` (env config from
  `.env` files), `regex` (identifier sanitization)
- **Testing**: `pytest` (dev dependency), tests use `unittest.mock.MagicMock` extensively; `pglast` (dev dependency,
  libpg_query) parses the generated PostgreSQL DDL in `tests/test_psql_history.py`
- Lint: `ruff check .` (configured in `pyproject.toml`; enforced by CI, not by a commit hook; `ruff format` is not adopted)
- CI: `.github/workflows/ci.yml` runs `lint`, a `test` matrix (ubuntu-24.04 + windows-latest x Python 3.13 + 3.14) and
  `package` (builds the wheel, installs it into a clean venv, runs `tests/test_installed_entry_point.py` with
  `PY_O3_PACKAGING_TEST=1`) on every PR and push to master; `.github/workflows/integration.yml`
  (`scripts/mssql_integration.sh`) runs on push to master, workflow_dispatch and PRs labeled `integration`.
  Required checks (branch protection): `lint`, `test (ubuntu-24.04, 3.13)`, `test (ubuntu-24.04, 3.14)`,
  `test (windows-latest, 3.13)`, `test (windows-latest, 3.14)`, `package (ubuntu-24.04)`, `package (windows-latest)`.
  `integration` is not required; adding the `integration` label to a PR re-runs only `integration.yml` (#108)
- Packaging: the wheel installs each `src/` module under its own top-level name (`only-include` + `sources = ["src"]`
  in `pyproject.toml`; `etl_main.py` is not shipped). A new top-level module under `src/` must be added to
  `only-include`, or the installed `py-o3` cannot import it

## Commands
```bash
uv run --extra dev pytest                  # Run all tests (container integration tests skip)
uv run --extra dev pytest tests/<file>.py  # Run specific test file
uv run --extra dev ruff check .           # Lint (CI gate)
scripts/mssql_integration.sh               # SQL Server + PostgreSQL container loads, writer and migration tests end to end
uv run py-o3 -i src/Resources/O3_20261106_Fixed.json -o Sql_Commands/o3.sql --clean --phi-allowed --include-patient-hash  # Generate MSSQL DDL (add -s psql for PostgreSQL); StandardValuesLookup is always emitted, --include-lookup is a deprecated no-op
uv run py-o3 load-aria --dry-run --report dry.json  # Aria DWH -> O3 loader; --dry-run reads the DWH only (AURA_* keys); a write run needs the O3_* keys, a --phi-allowed O3 and a terminal or --yes; test/QA patients are excluded, --exclusions (default ./aria_exclusions.json) overrides
uv run py-o3 migration-draft --from A.json --to B.json -o NNNN_A_to_B.json  # Draft a migration decisions file
uv run py-o3 migrate --from <schema basename> -o <dir>  # MSSQL migration scripts (see src/Resources/migrations/README.md)
uv run py-o3 migrate --adopt-build-flags -o adopt.sql   # One-off script: add O3SchemaVersion.BuildFlags
uv run py-o3 migrate --refresh-lookup --from <schema basename> -o refresh.sql [flags]  # StandardValuesLookup MERGE, same schema version
uv sync --extra dev               # Install all dependencies (dev is an optional-dependencies extra, not a group)
```

Windows: numpy can fail with `DLL load failed while importing _multiarray_umath` when `.venv` is on a network or UNC
share. Point `UV_PROJECT_ENVIRONMENT` at a venv on a local disk.

## Project Structure
```
src/
  api/
    data_model.py              # O3DataModel class — main entry point
    workflow.py                # create_model, create_tables, ddl_commands (the full CLI DDL), history_preamble,
                               #   foreign_key_constraints, coded_foreign_key_constraints, write_sql_to_text;
                               #   value_table_creators, create_value_tables, value_table_parent_foreign_keys (#270)
    standard_value_codes.py    # StandardValueCodes: O3 attribute + value name -> NumericCode (writers);
                               #   UnknownStandardValue
  base/
    o3_element.py              # O3Element — base class for all O3 entities
    o3_key_element.py          # O3KeyElement — top-level ontology element (extends O3Element)
    o3_attribute.py            # O3Attribute — attribute of a key element (extends O3Element)
    o3_relationship.py         # O3Relationship — links between key elements
    o3_standard_value.py       # O3StandardValue — enumerated allowed values for attributes; the predicates
                               #   has_standard_values, is_coded, allows_multiple_values, is_multi_coded
  helpers/
    string_helpers.py          # Regex sanitization functions for SQL identifiers
    same_file.py               # same_file(a, b): two paths, one file (symlink, hard link, inode-0 shares); used by the CLIs
    enums.py                   # SupportedSQLServers, SQLColumnDataTypes, ServerToConnect, SQLAuthentication
    validate_sql_server_type.py # Validation function: check_sql_server_type() (the single server-type check)
  sql/
    column_spec.py             # ColumnSpec (name, sql_type, nullable, default) and render_column(spec, dialect)
    owned_tables.py            # py_o3-owned non-O3 tables: DVHIngestSource, AriaSourceKey (not system-versioned),
                               #   O3SchemaVersion builders
    o3_probes.py               # driver-free shared O3 probes (no pyodbc import): schema version/SHA, Patient and lookup
                               #   visibility, coded FK to NumericCode, the Patient_Race value table (#270, MSG_PRE_270);
                               #   used by load-aria preflight and ingest-dicom
    dialect.py                 # SQLDialect protocol: the members a custom dialect must implement (#93)
    dialects/                  # get_dialect() factory; mssql_dialect.py (MSSQL_SCHEMA = dbo, type map, temporal
                               #   history), psql_dialect.py (type map, history triggers, 63-byte identifier
                               #   shortening, #80). The O3 -> SQL type maps are each dialect's type_map
    connection/
      mssql.py                 # MSSQLConnection — pyodbc connection via environment or .env config
    data_model_to_sql/
      table_generator.py       # SQLTable, KeyElementTableCreator, CustomTable, StandardListTableCreator,
                               #   LookupTableCreator, ValueTableCreator (#270), PatientIdentifierHash
      attribute_to_column.py   # AttributeToSQLColumn — maps O3 attributes to SQL columns
      relationship_to_column.py # ChildRelationshipToColumn — <Predicate>Id INT NOT NULL foreign key column
      foreign_keys.py          # ForeignKeysConstraints — ALTER TABLE FK commands; coded_columns, coded_foreign_key_name
                               #   (the one FK-name function), CodedForeignKey, the 253-reference limit check;
                               #   value_table_name, value_table_parent_column, value_table_primary_key_name,
                               #   parent_foreign_key_name, parent_foreign_key_text (#270, #272)
    aria_integration/
      queried_datatable.py     # Datatable — base class for parameterized SQL queries via pyodbc
      patient.py               # Patient — queries Aria DWH for patient data
      patient_information.py   # PatientInformation — runs patient_information.sql
    queries/Aura/
      patient.sql              # Patient demographics from Aria DWH
      patient_information.sql  # Patient address/details query (parameterized @mrn)
  Resources/
    O3_20261106_Fixed.json     # Current O3 schema (2026-11-06, fixed by tools/fix_o3_schema.py); the default
    O3_20261106_Fixed.md       # What the fix script changed and why
    O3_20261106.json           # O3 schema (Nov 2026, raw download)
    migrations/                # Committed decisions files NNNN_<from>_to_<to>.json (only a README ships)
    O3_20250709.json           # O3 schema (Jul 2025, raw download)
    O3_20250128_Fixed.json     # Fixed O3 schema (Jan 2025)
    O3_20250128.json           # O3 schema (Jan 2025)
    O3_20250119.json           # O3 schema (Jan 2025, earlier)
    O3_20240918.json           # O3 schema (Sep 2024)
    O3_20240221.json, O3_20220908.json, OORO_20220908.json  # older raw downloads; do not build (see #35)
    cpt_code_list_2025.txt     # CPT code reference data
    model_registry.json        # ETL registry; fieldPolicyDefaults is the PHI deny list
    semantic_manifest_*.json   # ETL semantic manifests (Varian DW schema, models)
    dvh_templates/             # ingest --template stems (*.json), plus SOURCE.md, REFERENCES.md, StructureIdVariants.txt
    delivery_device_map.json   # machine id -> O3 Delivery Device; shared by ingest-dicom and load-aria
    aria_maps/                 # load-aria coded maps (race, sex, language, course intent, techniques, dx_site,
                               #   icd_site, machines, facilities, palliative_schedules, rx_technique, ...); each output is
                               #   checked against the O3 standard-value list; patient_class_rules.json (rules v5, terms and
                               #   names for the patient classifier, not a coded map)
  cli.py                       # py-o3 CLI (DDL generation; `ingest-dicom` dispatches to dicom_ingest.cli,
                               #   `migration-draft` and `migrate` to migrations.cli)
  migrations/                  # O3 schema migrations: diff.py (schema snapshots and diff), decisions.py (draft, validate),
                               #   mssql_script.py (MSSQL migration, adopt and lookup refresh scripts), cli.py.
                               #   Value tables (#270): ColumnDef.multi/required, Flip, the optional `flips` decisions key
  etl/                         # EXPERIMENTAL, offline only (#43): Varian/Aria DWH -> O3 crosswalk, lineage, extract SQL.
                               #   registry.py (FieldPolicy.denies: the only PHI gate), mapping/, lineage/, pipeline/.
                               #   Exports extract SQL + commented O3 target mapping; never loads O3 or hashes MRNs. Generated crosswalk.json is gitignored.
                               #   export_sql (#134): entry point names must match [A-Za-z0-9_-]+, every output path
                               #   must resolve inside output_dir, comment values are checked for control characters,
                               #   and one failing entry point no longer stops the others (one RuntimeError at the end).
  etl_main.py                  # ETL demo entry point (experimental; see src/etl/)
  aria_load/                   # `py-o3 load-aria`: Aria DWH -> O3 loader (spec docs/specs/2026-12-04-aria-load.md);
                               #   needs a --phi-allowed O3; MRNs only in --private-report. cli.py (options, header,
                               #   confirmation, exit codes), preflight.py (schema SHA, phi_allowed, AriaSourceKey, maps),
                               #   queries.py + dwh_reader.py (parameterized DWH reads, cohort), models.py (frozen
                               #   records), rules.py (pure mapping rules), maps.py (aria_maps loader, shared device map),
                               #   rows.py (O3Row builders incl. `sets`/`shared_sets`, required-column check),
                               #   o3_writer.py (compare-then-write per patient, value-set replacement, AriaSourceKey
                               #   sidecar, shared columns and sets, refusals), runner.py, report.py,
                               #   run_record.py (--run-record: the shared PHI-free run record, built and written
                               #   atomically; rt-warehouse contract), patient_class.py (classify: real/qa/archived/unsure by rules R0-R15; only real
                               #   loads, #162), exclusions.py (owner-only --exclusions override file)
  dicom_ingest/                # DICOM ingest: discover.py, slots.py, dvh.py (adapter over rt_dvh: skip strings,
                               #   log lines, slot dicts), o3_curve.py (O3 CumulativeDVH string), templates.py,
                               #   o3_writer.py (incl. the XRT Delivery Device value set), coded_values.py,
                               #   run_log.py, models.py, cli.py,
                               #   private_output.py (owner-only PHI outputs: POSIX 0600, Windows ctypes DACL)
tests/                         # One line per group; not every file is listed
  conftest.py                  # Adds src/ to sys.path
  etl/                         # ETL tests (offline-only guard, PHI guard, registry, runner, ...)
  test_dicom_*.py              # DICOM ingest: discovery, slots, DVH adapter, writer (mocked), CLI, run log
  aria_load/                   # load-aria tests: maps, rules, rows, required columns, reader, writer, preflight,
                               #   runner, CLI (mocked cursors; aria_fakes.py is shared); SYNTHETIC_/FAKE_ values only
  contracts/                   # rt-warehouse run-record validator and samples, vendored byte for byte (README names
                               #   the commit and sha256 list); test-only, the --run-record conformance check
  owner_only_commands.py       # icacls/chmod command constants: run by the tests, compared with the README
  test_migration_*.py          # Schema diff, decisions, MSSQL script generation, CLI, release pins
  test_ddl_golden.py           # Generated DDL against tests/fixtures/ddl/ goldens
  test_coded_predicate.py      # has_standard_values / is_coded / is_placeholder_value and their consumers
  test_multi_value.py          # #270 flag rule: allows_multiple_values / is_multi_coded, the 79-attribute count, sentinel
  test_value_tables.py         # #270 DDL: value tables, both FKs, history, name collisions, 253 count, required
  test_migration_value_tables_diff.py    # #270 snapshot (multi, required), flips, decisions refusals, draft
  test_migration_value_tables_script.py  # #270 script: value tables created/kept/dropped/renamed/set aside, flips
  test_dicom_value_sets.py     # #270 ingest-dicom: XRT Delivery Device set replacement, lock, stamp (mocked cursor)
  aria_load/test_value_sets.py # #270 load-aria RowSchema/O3Row sets, set replacement, shared set (MemoryO3)
  test_o3_probes.py            # sql/o3_probes.py: statements, messages, driver-free import
  test_docs_commands.py        # Documented commands must run; README ingest reason table must list every REASON_*;
                               #   README load-aria options, refusal reasons and preflight messages must match the code
  test_installed_entry_point.py # Wheel install test (runs only with PY_O3_PACKAGING_TEST=1; CI `package` job)
  test_integration.py, test_o3_writer_mssql.py, test_aria_load_mssql.py  # Container tests
                               #   (scripts/mssql_integration.sh); skipped by default
  mssql_logins.py              # Shared by the container modules: _drop_login (pyodbc imported inside the function)
  test_container_test_names.py # AST: every name the container test modules use from src resolves locally
  test_gen_dwh_fixture_ddl.py  # tests/fixtures/aria_dwh/dwh_schema.sql matches the schema CSVs and DWH_COLUMNS
  test_line_endings.py, test_repo_hygiene.py    # Raw-byte pins and repository hygiene
  test_rt_dvh_boundary.py      # Public-API boundary (AST): imports, first attribute after a name bound to rt_dvh, and
                               #   literal importlib/__import__ targets use only rt_dvh.__all__ and, for
                               #   rt_dvh.testing.phantoms, phantoms.__all__ (no star or private names). Attribute
                               #   dunders limited to ALLOWED_DUNDERS (__all__, __version__, __name__, __doc__,
                               #   __file__); `from rt_dvh import __version__` is rejected. Tracked __import__
                               #   spellings: bare, importlib./builtins./__builtins__.__import__, from-imports of it.
                               #   Literal fromlist (list/tuple) and relative import_module(name, package) checked;
                               #   explicit arguments next to `*args`/`**kwargs` are checked too;
                               #   `from rt_dvh.testing import phantoms` allowed
  test_rt_dvh_pin_docs.py      # Every rt_dvh tag (rt_dvh@v, "rt_dvh tag:", github.com/ddicostanzo/rt_dvh/blob/v or
                               #   /tree/v) in README.md and CLAUDE.md equals the pin in pyproject.toml. Links are
                               #   owner-anchored (owner and repo match case-insensitively); the tag is captured whole
                               #   (v0.1.5-rc1 and v0.1.56 are mismatches). A malformed reference (a `_` touching it,
                               #   or a malformed tail) is reported
  dvh_golden.py                # Golden DVH corpus builders (float.hex), adapter level; DVH_GOLDEN_REGEN=1 rewrites the
                               #   JSON. Floats compared within 64 ULP (numpy version and CPU SIMD paths differ), rest
                               #   exact (golden_equal in dvh_golden_inputs.py); DVH_GOLDEN_EXACT=1 for byte-exact.
  dvh_golden_inputs.py         # Golden corpus inputs and encoders (need only rt_dvh), plus golden_equal
  eclipse_expected.py          # Expected OAR/PTV metric values of the synthetic Eclipse export fixture
tools/
  fix_o3_schema.py             # Rewrites the raw 2026 schema into O3_20261106_Fixed.json (rule 6: nullable columns
                               #   the Aria DWH cannot fill)
  gen_dwh_fixture_ddl.py       # Builds tests/fixtures/aria_dwh/dwh_schema.sql (the DWH tables load-aria reads)
                               #   from docs/resources/schema_*.csv; seed_synthetic.sql holds SYNTHETIC_ rows
scripts/
  compare_eclipse_dvh.py       # Compares ingest --json-out DVH metrics with an Eclipse DVH text export
  probe_real_exports.py        # PHI-free facts about a real Eclipse export or RTSTRUCT (#148, #129)
  site_keyword_counts.py       # Aggregate-only counts of the load-aria site fallback over a local name list (#157)
  patient_class_counts.py      # Counts of the patient classifier per group and rule over DWH.DimPatient (#162)
  mssql_integration.sh         # SQL Server 2022 + PostgreSQL 16 containers: DDL loads, writer, migration and
                               #   load-aria (synthetic DWH subset) tests
.env.example                   # Template for the O3_* / AURA_* connection keys (see Database Connectivity)
docs/resources/                # schema_{tables,columns,fks}.csv: Aria DWH schema export, no patient data
docs/plans/aria-load/          # load-aria plan, findings and validation_queries*.sql (run r7 before a first real load)
Sql_Commands/                  # Generated SQL output (gitignored)
```

## Architecture & Data Flow

### Parsing Pipeline
1. `O3DataModel.__init__(json_file)` reads the JSON schema file
2. `__json_to_dictionary()` parses JSON, fixing Unicode escape issues (`\\u002B`)
3. `__create_key_elements()` iterates the JSON array, creating `O3KeyElement` objects
4. Each `O3KeyElement` creates its `O3Attribute` list and `O3Relationship` list from nested dicts
5. Each `O3Attribute` creates its `O3StandardValue` list from `StandardValuesList` strings
6. Optional `clean=True` flag triggers data normalization on attributes

### Class Hierarchy
```
O3Element (base: value_name, value_type, string_code, numeric_code, definition, ...)
├── O3KeyElement (key_element_name, is_longitudinal, list_attributes, relationships)
└── O3Attribute (key_element ref, value_data_type, standard_values_list, allow_null_values)

O3Relationship (subject_element, relationship_category, predicate_element, cardinality)
O3StandardValue (key_element ref, attribute ref, value_name, numeric_code)

SQLTable (base: table_name, columns, sql_server_type)
├── KeyElementTableCreator (creates table from O3KeyElement)
└── CustomTable (creates table from static column definitions)
    ├── StandardListTableCreator (standard value list tables + INSERT commands)
    │   └── LookupTableCreator (single combined lookup table)
    ├── ValueTableCreator (value table of one multi-coded attribute, #270)
    └── PatientIdentifierHash (MRN ↔ anonymous ID mapping table)
```

### SQL Generation
- `KeyElementTableCreator` maps each `O3KeyElement` → CREATE TABLE with:
  - Identity column (INT IDENTITY for MSSQL, SERIAL for PSQL)
  - Attribute columns via `AttributeToSQLColumn` (data type mapping chain)
  - Foreign key columns via `ChildRelationshipToColumn` (from "ChildElement-Of" relationships)
  - Both column classes expose `column_spec` (`sql/column_spec.py`); `column_creation_text` is rendered from it and
    the migration snapshot (`migrations/diff.py`) reads the spec, never the DDL text. `ColumnSpec.sql_type` is
    persisted in decisions files, so it must stay byte-exact
  - History columns (MSSQL: temporal tables with SYSTEM_VERSIONING; PSQL: HistoryDateTime plus, via
    `PSQLDialect.table_suffix`, a `<T>History (LIKE <T>)` table with `ValidTo` and the `o3_history_stamp` /
    `o3_history_capture` / `o3_history_no_truncate` triggers, plus `o3_history_read_only` / `o3_history_no_truncate`
    on `<T>History` so only the capture trigger writes there (#92), whose functions `history_preamble()` emits once at
    the top of the DDL; see README "PostgreSQL history", #44)
- `ForeignKeysConstraints` generates ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY commands
- `StandardListTableCreator` / `LookupTableCreator` create tables for standard value enumerations with INSERT commands
- **Coded columns hold O3 codes (#253)**: a coded `...Id` column (its attribute lists at least one non-placeholder
  standard value; `AttributeToSQLColumn.is_coded`) stores the value's `NumericCode` as `varchar(32)` (`text` in PSQL),
  not its name, with an FK to `StandardValuesLookup(NumericCode)` (the lookup stores the raw value names).
  `workflow.coded_foreign_key_constraints` emits the FKs after the relationship FKs, named by
  `foreign_keys.coded_foreign_key_name` (never rebuild that name elsewhere); the lookup is always emitted
  (`--include-lookup` is a deprecated no-op, `include_lookup` is always in `BuildFlags` and a required flag of the
  migration script generators); on MSSQL a build fails above 253 coded columns, and the migration and refresh scripts
  re-count the foreign keys to the lookup at run time (guard 50001 before the MERGE; 50002 before the last COMMIT,
  migration only). `StandardValueCodes` (`api/standard_value_codes.py`) turns a value name into the code under the
  column's own attribute (it raises `ValueError` when a coded attribute shares its `string_code` with another): the
  writers (`load-aria` `RowSchema.coded_value`, `dicom_ingest` `coded_values`) use it (the `ComparisonTypeId` DEFAULT
  comes from the attribute's own list, pinned equal to it by a test), while maps, rules and
  `delivery_device_map.json` keep names. Both writers probe (`sql/o3_probes.py`, shared and driver-free) for the schema
  SHA, for `Patient` and `StandardValuesLookup` being visible, and for the coded FK to `NumericCode`, and abort or
  refuse on an older database, which is rebuilt (no data migration). The probe tells "not visible" (the O3 login needs
  `SELECT` on `Patient` and `StandardValuesLookup`: grant it) from "rebuild"; it also needs `SELECT` on
  `O3SchemaVersion`, whose read failure is `O3SchemaVersion cannot be read or has no row`, and load-aria needs access to
  `AriaSourceKey`. The rule has two predicates in `base/o3_standard_value.py`: `has_standard_values` (the naming
  predicate: a non-empty list gives the `Id` suffix and the String type) and `is_coded` (the coding predicate: the list
  holds a value that `is_placeholder_value` does not match). Every consumer derives from them; none re-tests
  `len(standard_values_list)`. In a non-clean build an `Id` suffix therefore no longer implies coded: a placeholder-only
  list ("Reference System..." / "Current ICD standard...") is text (`varchar(max)` / `text`) with no FK, and a mixed
  list stays coded. `--clean` removes the placeholders with the same `is_placeholder_value`. A non-clean database built
  before this is rebuilt. Migrations compare value lists by code, list relabels, and fail closed on a coded/plain `copy`
  toggle (`src/Resources/migrations/README.md`)
- **Multi-valued coded attributes live in value tables (#270)**: an attribute is multi when its
  `MoreThanOneValueAllowed` flag reads as multi (`allows_multiple_values`, `base/o3_standard_value.py`: trimmed and
  lower-cased, multi = `yes`, `yes, if isplansum = true` and the RegistrationBasis text, single = blank and `no`, any
  other text raises `ValueError` naming key element, attribute and text; every attribute's flag is validated when the
  model is built). A **multi-coded** attribute (`is_multi_coded` = `is_coded` and multi; 79 in 2026 _Fixed, with and
  without `--clean`; a plain multi attribute keeps its column) has no column in its parent: `KeyElementTableCreator`
  leaves it out (`multi_coded_attributes`) and `ValueTableCreator` builds the table `<Parent>_<column without Id>`
  (`foreign_keys.value_table_name`, the one name function; it raises `ValueError` for a column without the `Id`
  suffix), columns `<Parent>Id INT NOT NULL` (`INTEGER` on PostgreSQL, the dialect's integer type; the name from
  `foreign_keys.value_table_parent_column`) and the old column name (`varchar(32)` / `text`, NOT NULL), `HistoryUser`
  and the dialect's history (MSSQL system versioning; PostgreSQL `table_suffix`), PK `PK_<table>` on both ids
  (`foreign_keys.value_table_primary_key_name`, also used by the migration script). Two FKs, both NO ACTION (cascades
  fail with Msg 1785): to the parent's identity (`foreign_keys.parent_foreign_key_name` / `parent_foreign_key_text`)
  and to `StandardValuesLookup(NumericCode)` (`coded_foreign_key_name`). `coded_columns` returns (value table, value
  column) in the attribute's own position, so the 253 check, the PSQL FK-name checks and the migration counts stay on
  one list: the 218 lookup FKs of 2026 _Fixed are 139 on parent columns and 79 on value tables. DDL order: key element
  tables, value tables, lookup, relationship FKs, parent FKs of the value tables, coded FKs. A value table cannot
  enforce "at least one": `AttributeToSQLColumn.required` (the old NOT NULL) is enforced by the writers
  (`required value missing`), and the migration snapshot keeps the entry `nullable` with `required` set. Build-time name
  checks (`workflow._check_value_table_names`, run on every build) fail on any table, history-table or constraint name
  that collides with another in its namespace (case-insensitive), value table or not; on MSSQL two tables differing only
  in case collide too. Writers: load-aria `O3Row.sets` / `shared_sets` and `O3Writer._write_sets`, ingest-dicom
  `_replace_device_sets`: lock the parent row (`UPDLOCK, HOLDLOCK`), read the set, stamp `HistoryUser` and DELETE the
  codes not wanted, then INSERT the missing ones (an equal set writes nothing; removing first lets a collation-equal but
  byte-different stored code be replaced instead of tripping the PK); the XRT Delivery Device set is shared
  (`AriaSourceKey.SharedValues` is a sorted code list). The shared probe (`o3_probes.check_race_value_table`, after the
  coded FK) refuses a database where `Patient.RaceId` is still a column or `Patient_Race.RaceId` has no FK to the lookup
  (`MSG_PRE_270`: rebuild, no data migration) and names a missing `SELECT` on `Patient_Race` (`MSG_NOT_VISIBLE`); a test
  pins that Patient Race is multi-coded in the packaged schema. Migrations: the optional `flips` decisions key (single
  <-> multi, `new_empty` or `copy`), same-name plain <-> multi toggles with `new_empty`, value tables created, kept,
  dropped, renamed or set aside (`<VT>_pre_<to-stem>`) by the script; see `src/Resources/migrations/README.md`. The ETL
  maps a multi attribute to its value table (`Patient_Race.RaceId`)
- `PatientIdentifierHash` creates MRN→AnonPatID mapping table with FK to Patient

### Key Design Patterns
- **Data type normalization chain**: `AttributeToSQLColumn` uses a priority-ordered list of `__set_*` methods; first match wins
- **PHI-aware column generation**: Nullable logic flips based on `phi_allowed` flag (e.g., MRN is NOT NULL when PHI allowed, NULL otherwise)
- **Lazy properties**: `O3DataModel` uses `@property` with private cache (`__standard_value_lists`, etc.)
- **Cached properties**: `O3KeyElement.child_of_relationships` uses `@cached_property`
- **Dual SQL dialect support**: SQL generators get their dialect from `get_dialect(server_type)` (`sql/dialects/`)
  and go through the `SQLDialect` protocol (`sql/dialect.py`) instead of branching on `SupportedSQLServers`

### Attribute Cleaning (`clean=True`)
When enabled, `O3Attribute` performs three cleaning steps:
1. **`__check_reference_system`**: Extracts reference system (e.g., "ICD-10") from standard values list when `ReferenceSystemForValues` is None
2. **`__clean_standard_values_list`**: Removes "Reference System:" and "Current ICD standard" entries from standard values
3. **`__clean_value_data_types`**: Normalizes data types ("Int"→"Integer", "Numeric"→"Decimal", "string"→"String", date inference from value name)

### Database Connectivity
- `MSSQLConnection` reads config from environment variables or a `.env` file, with prefixed keys (e.g., `O3_SERVER`,
  `AURA_DATABASE`). `ingest-dicom` and `load-aria` open O3 (and `load-aria` Aura) through the same
  `create_connection`, so the rules below cover both
- Supports SQL auth (UID/PWD) and Windows Integrated auth
- `ServerToConnect` enum selects O3 or Aura database; `load-aria` opens both (Aura read-only, O3 for the writes)
- Keys per prefix: `DRIVER`, `SERVER`, `DATABASE`, `SCHEMA`, `AUTH` (`SQL` or `INTEGRATED`) are required, plus optional
  `ENCRYPT` (default `yes`) and `TRUSTSERVERCERTIFICATE` (default `no`). `USERID` and `PASSWORD` are required only when
  `AUTH` is `SQL`; under `INTEGRATED` they may be absent, bare or empty and are never used
- Source, per prefix (`O3_`, `AURA_`): when any environment variable starts with the prefix, the environment wins
  entirely and the sources are never mixed (a key only `.env` has is not used); otherwise `.env` is read. The match
  is case-sensitive (Windows upper-cases environment names) and uses the exact prefix, so `PRODO3_SERVER` is
  ignored everywhere. The prefix is stripped by length, not `split('_')`, so `O3_SERVER_OLD` is no longer read as
  `SERVER`; in the environment it still starts with `O3_`, so it selects the environment as the O3 source
- `PY_O3_SETTINGS=environment` makes the environment the only source for each connection the command opens (a dry run
  opens only Aura): that prefix with no variable raises `ConfigError`, `.env` is never read, and any other value raises
  `ConfigError` (it fails closed). The rt-warehouse load role is to set it (rt-warehouse #95), so a stray `.env` cannot pick a server
- Environment values are literal: no quote stripping, no comment handling, no `${VAR}` expansion. An empty required
  variable is refused; an empty optional variable counts as unset (the default applies). `.env` empty-value behaviour
  is unchanged: a bare required key is refused, `KEY=` is a value
- `.env` lookup (for a prefix not in the environment): the working directory's own `.env` first (its parents are not
  searched); when there is none, `find_dotenv()` walks up from the installed `sql/connection/mssql.py` and uses the
  first `.env` found (in a checkout or an in-project `.venv` that reaches the project root and above; in a REPL or
  debugger it walks up from the working directory) (#127, #143)
- Values are read with `interpolate=False` (#84). A missing or empty required key raises `ConfigError` (a `ValueError`)
  naming the key and the source (`environment` or `.env`), never a value (#83); the preflight prints that text, every
  other exception only its class name. Values are ODBC-escaped when the connection string is built (#51)
- The `load-aria` header prints one line per run naming the source of each opened connection (a dry run only Aura),
  e.g. `settings: Aura from environment, O3 from environment`
- `Datatable` base class provides generator-based and batch query execution via pyodbc

### rt_dvh (DVH library)
DVH computation lives in the public library [rt_dvh](https://github.com/ddicostanzo/rt_dvh) (`ddicostanzo/rt_dvh`).
**rt_dvh is the upstream source of truth**; py_o3 holds no copy of that code. `pyproject.toml` pins it as a direct
reference, `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@vX.Y.Z` (with `allow-direct-references = true`), and
`uv.lock` records the commit that tag points at. A direct reference rather than a version range plus `[tool.uv.sources]`,
because uv sources are not in the built wheel and a non-uv install would resolve `rt_dvh` from PyPI.

rt_dvh tag: v0.12.3

- `src/dicom_ingest/dvh.py` is the adapter (skip strings, log lines, slot dicts). py_o3 imports rt_dvh only through its
  public API (`rt_dvh.__all__`, plus `rt_dvh.testing.phantoms.__all__` for test phantoms);
  `tests/test_rt_dvh_boundary.py` enforces that. Of the dunders, attribute access allows only those in
  `ALLOWED_DUNDERS`; `from rt_dvh.testing import phantoms` is allowed. It tracks the `__import__` spellings (bare,
  `importlib.`, `builtins.`, `__builtins__.`, from-imports) and checks literal `fromlist` and relative
  `import_module(name, package)` calls; explicit arguments next to `*args`/`**kwargs` are checked. Its docstring lists
  the rules and the limits (non-literal `import_module` arguments or fromlist, `getattr(rt_dvh, "x")`, aliasing, the
  return value of a dynamic import).
- py_o3's README links rt_dvh's README Limits section at the pinned tag.
- `tests/test_rt_dvh_pin_docs.py` fails when a tag named in README.md or CLAUDE.md differs from the pin. Name the tag
  only as `rt_dvh@vX.Y.Z`, the `rt_dvh tag: vX.Y.Z` marker line above, or an owner-anchored GitHub link
  `github.com/ddicostanzo/rt_dvh/blob/vX.Y.Z/...` or `.../rt_dvh/tree/vX.Y.Z` (the README Limits link is one). The tag
  is captured whole, so `v0.1.5-rc1` or `v0.1.56` is a mismatch, not a prefix match; fork links are not references.
  Owner and repo in links match case-insensitively. A malformed reference (a `_` touching it, or a malformed tail) is
  reported, not skipped.
- The golden corpus is split: rt_dvh keeps a core-only corpus (its API output); `tests/fixtures/dvh_golden/` here is the
  adapter-level corpus (curves, skip text, log lines, CLI dry run).
- **Changing DVH behaviour**: (1) change rt_dvh first and release it (its CHANGELOG, `Numeric changes` section, new tag);
  (2) bump the tag in `pyproject.toml` and in the places named in the pin guard (README.md: `rt_dvh@vX.Y.Z` and the
  Limits link; the marker line above);
  (3) `uv lock` (keep `revision = 5`), and check the diff touches only the rt_dvh entries; (4) run the golden tests,
  `uv run --extra dev pytest tests/test_dvh_golden.py`, then again with `DVH_GOLDEN_EXACT=1`. Golden files here change
  only when the rt_dvh release notes say numbers change, or when py_o3 adds an additive JSON key of its own (for
  example `target_source` on each slot) and the diff is limited to that key; either way through
  `DVH_GOLDEN_REGEN=1`, never by hand.
- Never move or re-point an rt_dvh tag: the wheel resolves `@vX.Y.Z` at install time.
- Installing py_o3 needs git and network access to GitHub.

## Code Style
- **snake_case** for functions, methods, variables, file names
- **PascalCase** for classes (e.g., `O3DataModel`, `SQLTable`)
- **Double underscore** prefix for private methods (`__json_to_dictionary`, `__set_nullable`)
- **Single underscore** prefix for protected methods (`_create_columns`, `_get_data`)
- **Type hints** on parameters and instance variables; uses Python 3.13+ built-in generics (`list[str]`, `dict[str, ...]`)
- **Forward references** as strings (`"O3KeyElement"`)
- **Docstrings**: NumPy-style (`Parameters`, `Returns` sections) for classes and main API; Google-style (`Args`, `Returns`) for simple helpers
- **`if __name__ == "__main__": pass`** guard in most modules
- Tests are mostly grouped in classes (e.g., `TestCleanStandardValuesList`) with descriptive method names; module-level
  test functions are fine where a class adds nothing (e.g., `test_installed_entry_point.py`)
- Test helpers use `_make_*` factory functions with `MagicMock` for parent objects

## Project-specific MCP notes

- **GrepAI index**: py_o3 is **not** in the GrepAI index. `grepai_search` will return results from other indexed projects, not this repo — fall back to Serena or `rg` for py_o3 code.
