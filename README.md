# py_o3

A Python library to parse the [O3 (Ontology for Oncology)](https://aapmbdsc.azurewebsites.net/Home/Downloads) data model from its JSON schema and generate SQL DDL statements for MSSQL and PostgreSQL databases.

## Installation

```bash
uv sync --extra dev
```

`dev` is an optional-dependencies extra (pytest, ruff, pglast), so `uv sync --dev` would not install it.

The `py-o3` command is then available through `uv run py-o3 --help`. The wheel installs its modules under generic
top-level names (`api`, `sql`, `helpers`, `migrations`, ...), so install it into its own environment
(`uv tool install .` or pipx), not next to other packages. Every command that connects to a database reads its settings from the environment or `.env`
as described in [Environment setup](#environment-setup).

On Windows, numpy can fail with `DLL load failed while importing _multiarray_umath` when `.venv` is on a network or
UNC share. Point `UV_PROJECT_ENVIRONMENT` at a venv on a local disk:

```bash
export UV_PROJECT_ENVIRONMENT=C:/Users/<you>/venvs/py_o3   # Git Bash; PowerShell: $env:UV_PROJECT_ENVIRONMENT = "..."
uv sync --extra dev
```

## Usage

### Parse the O3 JSON schema

The current schema is `O3_20261106_Fixed.json` (the 2026-11-06 release after `tools/fix_o3_schema.py`).
The 2025 files stay in `src/Resources` for reference.

The fix script's rule 6 makes 21 attributes nullable (for example `Patient.DateOfBirth`, `RTCourse.Facility`,
`RTTreatedPlan.Modality` and `RTTreatedPlanDetailsXRT.Energy`) because the Aria DWH cannot always fill them and
`load-aria` invents no placeholder. `src/Resources/O3_20261106_Fixed.md` lists each one with its reason.

The Python snippets below run from the repository root, for example with `uv run --extra dev python` (the editable
install puts `src/` on the import path).

```python
from api.data_model import O3DataModel

model = O3DataModel("src/Resources/O3_20261106_Fixed.json", clean=True)

# Inspect key elements
for name, element in model.key_elements.items():
    print(name, len(element.list_attributes), "attributes")
```

### Generate SQL tables

```python
from api.workflow import (
    coded_foreign_key_constraints,
    create_model,
    create_standard_value_lookup_table,
    create_tables,
    foreign_key_constraints,
    value_table_creators,
    value_table_parent_foreign_keys,
)
from helpers.enums import SupportedSQLServers

model = create_model("src/Resources/O3_20261106_Fixed.json", clean=True)
sql_type = SupportedSQLServers.MSSQL  # or SupportedSQLServers.PSQL

# Generate CREATE TABLE statements for all key elements, then one value table per multi-coded attribute (#270),
# after the parent tables they reference
tables = create_tables(model, sql_type, phi_allowed=True)
value_tables = value_table_creators(model, sql_type, phi_allowed=True)
tables.update({creator.table_name: creator.sql_table() for creator in value_tables})

# Generate a standard value lookup table with INSERT commands
lookup = create_standard_value_lookup_table(model, sql_type)
tables["StandardValuesLookup"] = lookup.sql_table()
insert_commands = lookup.insert_commands()

# Generate ALTER TABLE foreign key constraints: the O3 relationships, each value table's FK to its parent, then one
# per coded column (a multi-coded attribute's is on its value table) to StandardValuesLookup (NumericCode); the lookup
# table must exist before the last list runs
fk_commands = (foreign_key_constraints(model, sql_type) + value_table_parent_foreign_keys(value_tables, sql_type)
               + coded_foreign_key_constraints(model, sql_type, phi_allowed=True))
```

These pieces leave out the py_o3-owned tables (`DVHIngestSource`, `AriaSourceKey`, `O3SchemaVersion`). For the full DDL the CLI
writes, use `ddl_commands`:

```python
from api.workflow import ddl_commands

commands = ddl_commands(model, sql_type, "src/Resources/O3_20261106_Fixed.json", clean=True, phi_allowed=True,
                        include_patient_hash=True)
```

`StandardValuesLookup` is always part of the DDL. `ddl_commands(include_lookup=...)` is still accepted but ignored
(it raises a `DeprecationWarning`).

### Write SQL to file

```python
from api.workflow import history_preamble, write_sql_to_text

# PostgreSQL: the history trigger functions must come before the first table (empty for MSSQL)
write_sql_to_text("output.sql", history_preamble(sql_type) + [v for v in tables.values()], write_mode="w")
write_sql_to_text("output.sql", insert_commands)
write_sql_to_text("output.sql", fk_commands)
```

### Foreign key indexes

Neither SQL Server nor PostgreSQL indexes a foreign key column by itself. The DDL adds one index per relationship foreign
key column (`IX_<table>_<column>`; 72 in the 2026-11-06 fixed schema) and one on `DVHIngestSource.DVHCurveId`. The foreign
keys of coded columns to `StandardValuesLookup` get none, and a value table's primary key already starts with the parent
id. For a SQL Server database built before the indexes, `py-o3 migrate --add-indexes` writes a script that adds them; on
PostgreSQL, run the `CREATE INDEX IX_...Id` lines of a new build by hand.

### Coded columns

A coded column is an `...Id` column whose O3 attribute lists at least one standard value that is not a placeholder (see
below; `Patient.SexAtBirthId`; 218 in the 2026-11-06 fixed schema, 139 as a column and 79 in a value table, see
[Value tables](#value-tables-for-multi-valued-attributes)). It holds the value's O3 `NumericCode`, for
example `O3_0010100_00001` for `Male`, not the value name, as `varchar(32)` (`text` in PostgreSQL), with a foreign key
to `StandardValuesLookup (NumericCode)`. The column keeps its `Id` name; the lookup is always part of the DDL (#253). To
read the names, join the lookup:

```sql
SELECT p.PatientId, l.StandardValueItemName AS SexAtBirth
FROM Patient AS p
LEFT JOIN StandardValuesLookup AS l ON l.NumericCode = p.SexAtBirthId;
```

`NumericCode` is unique in the lookup, so the join does not multiply rows, and the foreign key refuses a code the
lookup does not list. A code a later schema drops is deactivated in the lookup (`ActiveFlag = 0`), never deleted, so
stored codes keep resolving. `ingest-dicom` and `load-aria` write the code for the value under each column's own
attribute, and the migration scripts (`migrate`) keep the columns, their foreign keys and the lookup in step. A
database built before this stored value names; there is no data migration for it, so rebuild it from the current DDL.
A coded attribute that allows several values has no column in its parent table: it is stored in a value table (next
section).

An `Id` suffix does not always mean coded in a non-clean build (no `--clean`). There a standard values list can hold only
placeholders (entries naming a reference system or an ICD standard, `Reference System...` or `Current ICD standard...`,
which `--clean` removes). An `...Id` column with such a list is not coded: it has no foreign key to the lookup and holds
text (`varchar(max)` on MSSQL, `text` in PostgreSQL), even where a clean build gives the same attribute a numeric type
(for example `DistanceToPatientPrimaryResidenceDriving`, or the `HER2`, `G` and `ODXRS` columns of
`DiagStagingBreast`). A list with a placeholder next to real values stays coded, and the placeholder's code is one of the
codes its column accepts. The lookup rows do not change. A `--clean` build is unchanged, and so is any build of the
packaged `O3_20261106_Fixed.json`, which has no placeholder-only list. A database built non-clean before this change has
those placeholder-only columns as `varchar(32)` with a lookup foreign key; there is no migration for that, so rebuild it
from the current DDL. A migration step that touches such a column stops at the catalog guard (the 2025 to 2026 step
renames `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId`).

`StandardValueItemName` holds the raw O3 value name. On MSSQL it is `nvarchar(1024)` (#255), so a label outside the
database code page is kept rather than stored as `?`. A database built earlier has `varchar(1024)`. On a CP1252
collation that is lossless for the current schemas, and `migrate --refresh-lookup` works against it. Under another
code page, a label holding a character that code page lacks is stored as `?`. The MERGE then finds it different on
every run and rewrites it each time, with a history row, so rebuild such a database from the current DDL.

### Value tables for multi-valued attributes

O3 gives each attribute a `MoreThanOneValueAllowed` flag. A coded attribute whose flag allows several values is stored
in a **value table**, one row per parent row and code, instead of a column of its parent (#270). The 2026-11-06 fixed
schema has 79 such attributes, with and without `--clean`; the 2025 fixed schema has 56. A patient's races
(`Patient_Race`), a plan's image guidance methods (`RTTreatedPlan_ImageGuidance`) and a staff member's types
(`HCO_SiteStaff_SiteStaffType`) are examples.

- **The rule.** The flag is read trimmed and without case. `Yes`, `Yes, if IsPlanSum = True` and the RegistrationBasis
  text (`No for component reirradiation value type, yes for cumulative reirradiation value types`) are multi; a blank
  flag and `No` are single. Any other text fails the build, naming the key element, the attribute and the text, for
  every attribute. An attribute that is multi but not coded (text, numbers) keeps its single column.
- **Name and columns.** The table is `<ParentTable>_<column without the Id suffix>`, so `Patient.RaceId` becomes
  `Patient_Race`. Its columns are `<ParentTable>Id INT NOT NULL` (`INTEGER` in PostgreSQL), the attribute's old column
  name (`RaceId`, `varchar(32)`, `text` in PostgreSQL, `NOT NULL`; it holds the O3 `NumericCode`, as a coded column
  does), `HistoryUser` and the history columns. The primary key `PK_<ValueTable>` covers both id columns, so a code
  appears once per parent row. There is no identity column.
- **Two foreign keys**, both `NO ACTION`: `fk_<ValueTable>_<ParentTable>` to the parent's identity column, and
  `fk_<ValueTable>_<Column>` to `StandardValuesLookup (NumericCode)`. The lookup still has 218 foreign keys pointing at
  it (139 from parent columns, 79 from value tables), so the 253 limit counts them as before.
- **History.** A value table has history like every table (SQL Server system versioning; on PostgreSQL the
  `<ValueTable>History` table and triggers, see "PostgreSQL history").
- **Required.** A value table cannot enforce "at least one value". A multi attribute whose column would have been
  `NOT NULL` is required, and the writers refuse a row whose set for it is empty (`required value missing`). No table
  either writer fills has a required multi attribute today.

Read a set by joining the value table to its parent and to the lookup. The join returns one row per value (a patient
with two races gives two rows, one with none gives one row with NULLs), unlike the lookup join above:

```sql
SELECT p.PatientId, r.RaceId AS RaceCode, l.StandardValueItemName AS Race
FROM Patient AS p
LEFT JOIN Patient_Race AS r ON r.PatientId = p.PatientId
LEFT JOIN StandardValuesLookup AS l ON l.NumericCode = r.RaceId;
```

**Removed values and history (SQL Server).** To remove a code a writer first updates the row's `HistoryUser` to its own
user (`py-o3 load-aria` or `py-o3 ingest-dicom`), then deletes the row, so the history row records who removed it. SQL
Server gives every statement of a transaction the transaction's begin time, so that history row has `ValidFrom` equal to
`ValidTo`, and every `FOR SYSTEM_TIME` form skips it, `ALL` included. `FOR SYSTEM_TIME ALL` still shows a removed
value's earlier versions; to see who removed it, read `<ValueTable>History` directly:

```sql
SELECT PatientId, RaceId, HistoryUser, ValidFrom, ValidTo
FROM Patient_RaceHistory
ORDER BY PatientId, ValidTo, ValidFrom;
```

**Login grants.** The O3 login needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the value tables the writers use
(`UPDATE` is for the `HistoryUser` stamp before a delete), and `SELECT` on `Patient_Race`, which both writers' preflight
reads. `load-aria` writes seven: `Patient_Race`, `RTTreatedPlan_AdaptationOrRevision`,
`RTTreatedPlanDetailsXRT_Technique`, `RTTreatedPlanDetailsXRT_IMRTLeafMotion`, `RTTreatedPlanDetailsXRT_DeliveryDevice`,
`RTTreatedPlanDetailsBrachytherapy_Technique` and `RTTreatedPlanDetailsBrachytherapy_DeliveryDevice`. `ingest-dicom`
writes only `RTTreatedPlanDetailsXRT_DeliveryDevice`.

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.Patient_Race TO <o3_login>;
-- the same for each of the other six value tables load-aria writes; ingest-dicom needs only
GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.RTTreatedPlanDetailsXRT_DeliveryDevice TO <o3_login>;
GRANT SELECT ON dbo.Patient_Race TO <o3_login>;
```

**Rebuild.** A database built before #270 has these attributes as columns of their parent tables. Both writers refuse it
(`the O3 database was built before multi-valued attributes had value tables ...`, see the preflight table) and it must
be rebuilt from the current DDL and reloaded. There is no move of data from columns to value tables. A migration
(`migrate`) creates, keeps, drops, renames or sets aside value tables, see the migrations README.

## Command line

From a source checkout, run the CLI as `uv run py-o3 ...`; an installed `py-o3` console script takes the same
arguments.

### Generate the DDL

```bash
uv run py-o3 -i src/Resources/O3_20261106_Fixed.json -o Sql_Commands/o3.sql [-s psql] [--clean] [--phi-allowed] [--include-patient-hash]
```

- `-s/--server`: `mssql` (default) or `psql`.
- `--clean`: fix common typos and data type issues while parsing the schema.
- `--phi-allowed`: PHI columns (MRN) are `NOT NULL`; without it they are nullable.
- `--include-patient-hash`: add the `PatientIdentifierHash` table and its foreign key.
- `--include-lookup`: deprecated and ignored (a warning goes to stderr). `StandardValuesLookup` and its `INSERT`
  commands are always built, because every coded column is a foreign key to its `NumericCode`. `migrate` and
  `migration-draft` accept the option the same way.

The build flags are recorded in `O3SchemaVersion.BuildFlags`, next to the schema file's name and SHA-256;
`include_lookup` is always among them. Migration scripts must be generated with the same flags. Exit code: 0 on
success, 1 when the schema cannot be read or the DDL cannot be built or written, or when `-o` is the `-i` file.

A build is refused when a `ChildElement-Of` relationship names a parent that is not a key element: its foreign key would
reference a table that does not exist. The raw 2026-11-06 download (`O3_20261106.json`) is such a schema; build from
`O3_20261106_Fixed.json`. A `ChildElement-Of` row that does not name the key element it is listed under is ignored, with
a warning on stderr.

On SQL Server, a build fails when more than 253 foreign keys would reference `StandardValuesLookup` (SQL Server cannot
`MERGE` into such a table, and `--refresh-lookup` and the migration steps `MERGE`); the 2026-11-06 fixed schema has
218. A value table's lookup foreign key counts as a column's did.

### Migrations (MSSQL)

See [`src/Resources/migrations/README.md`](src/Resources/migrations/README.md) for the full workflow.

- `uv run py-o3 migration-draft --from A.json --to B.json -o NNNN_A_to_B.json`: draft a decisions file for a
  schema pair.
- `uv run py-o3 migrate --from <schema basename> -o <dir> [build flags]`: write one migration script per step.
- `uv run py-o3 migrate --adopt-build-flags -o adopt.sql [build flags]`: one-off script that adds
  `O3SchemaVersion.BuildFlags` to an older database.
- `uv run py-o3 migrate --refresh-lookup --from <schema basename> -o refresh.sql [build flags]`:
  bring `StandardValuesLookup` up to date on a database already at that schema (#135).
- `uv run py-o3 migrate --add-indexes --from <schema basename> -o add_indexes.sql [build flags]`:
  add the foreign key indexes to a database already at that schema and built before the DDL had them.

A migration script keeps the coded columns' foreign keys and the lookup in step with the new schema (see the migrations
README, "Coded columns store O3 codes"). A database built before coded columns stored O3 codes must be rebuilt. The
catalog guard stops any step that touches a coded column; a step that touches none would pass and keep value names.
Value tables are created, kept, dropped, renamed and set aside by the same steps, and a column that is single in one
schema and multi in the other needs a `flips` decision (migrations README, "Value tables"). A database built before
#270 has no value tables: its catalog guard stops, so rebuild it.

`migrate` and `migration-draft` exit 0 on success, including "up to date", 1 on any refusal (an invalid step, a
schema that cannot be built (#130), or a refused `--refresh-lookup` or
`--add-indexes`), and 2 on a usage error (argparse). A refusal
writes no file; an I/O error while writing several step scripts can leave the earlier ones behind.

## Load Aria data into O3

```bash
uv run py-o3 load-aria [--dry-run] [--mrn-file PATH] [--exclusions PATH] [--limit N] [--since YYYY-MM-DD] [--report run.json] [--run-id ID --run-record run-record.json] [--private-report refused.csv] [--patids TEXT] [--yes]
```

Reads patients, courses, treated plans and prescriptions from the Varian Aria data warehouse (the Aura database, schema `DWH`) and
writes them into the O3 database, so that `ingest-dicom` has `Patient` and `RTTreatedPlan` rows to match. The DWH
connection uses the `AURA_*` settings (environment or `.env`) and the O3 connection uses the `O3_*` settings
(environment or `.env`) (see [Environment setup](#environment-setup)). All SQL is parameterized. The loader is
idempotent and deletes no entity row (patient, course, plan, ...). It deletes only obsolete value table rows to make
a stored set equal to Aria's value (see [Value tables](#value-tables-for-multi-valued-attributes) and
[Run order](#run-order)).

Data flow:

1. The cohort is every patient with `FactPatient.MOROIndicator = 'RO'` (not a test patient) and at least one treated
   plan. A treated plan has a delivered record (`RecordStatus` `Treated` or `Pt. Treated`) and a `PlanIntent` that is
   not VERIFICATION, MACHINE_QA or SERVICE. There is no date cutoff. Of those patients only the ones classified as real
   patients are loaded; test, QA, phantom, archived and unsure records are left out (see
   [Excluding test and QA patients](#excluding-test-and-qa-patients)).
2. The DWH is read set-based, in chunks of patients, and grouped by patient in memory.
3. Each patient is mapped to O3 rows with the hand-curated maps in `src/Resources/aria_maps/`. A value with no map
   entry writes NULL (an empty set for a multi-valued attribute) and is counted.
4. Each patient is written in one transaction: `Patient`, `PatientInformation`, then per course `RTCourse`,
   `RTTreatedPlan`, `RTTreatedPlanDetailsXRT` (or `...Brachytherapy`) and `RTTreatedPlanTargetDose`, then for each
   Approved structured prescription of the course `RTPrescription`, `RTPhase` and their target doses (see
   [Prescription and phase](#prescription-and-phase)). Radiopharmaceutical plans (the `Y-90` machine) get no details
   row. Plans without a structured prescription, dose objectives, sessions, fractions, diagnoses and charges are not
   loaded yet.
5. A py_o3-owned table, `AriaSourceKey`, remembers which O3 row came from which Aria serial, so a re-run updates the
   same rows. Only columns whose value changed are updated, so an unchanged row gets no history row.

`RTTreatedPlanDetailsXRT.Energy` is written in the O3 format: photons from 1 MV as `X` plus the whole MV, 2 digits
(`X06`, `X10FFF`; 6.5 MV rounds half up to `X07`), electrons as `E06`,
protons as `P` plus the whole MeV, 3 digits (`P070-226`, or `P150` for one energy), and photons below 1 MV as
`<n>kV` (`120kV`; O3 has no kV form). Several energies are joined with `, `: kV photons, then MV photons, then
electrons, then protons (kV photons ascending on the keV, the others on the rounded energy); a text that repeats
after rounding is kept once. An electron or proton record below 500 keV (0 whole MeV) is dropped; a plan left with no
energy text after a drop gets a NULL energy and one `xrt_energy` `<other>` count in the report. A machine override
wins (Gamma Knife: `Co-60`). `PatientInformation.AgeAtRecord` is filled from the record date and the date of birth
(NULL when either is missing or the record date is before the date of birth), to 4 decimal places as for
`RTCourse.AgeAtRecord`.

The `FFF` suffix is decided per whole MV (the energy rounded half up, so 6000 and 6400 keV are both 6 MV and give one
text). Each delivered photon treatment record of 1 MV or more has a fluence state from its `DimActualAddOnID1` to
`DimActualAddOnID10` slots, read through `DimAddOn` rows with `AddOnType` `PrimaryFluenceMode` (codes compared trimmed and case-insensitively): FFF (`AddOnId` `FFF`),
other (a fluence add-on that is not `FFF`, including a blank id) or none. Per MV: any FFF record gives `X06FFF`, so FFF
wins over a flattened record (a plan that delivered 6 MV both flattened and FFF is `X06FFF` only); otherwise any
other-fluence record gives plain `X06` and vetoes `EnergyMode`; otherwise `EnergyMode` decides. Planned add-ons are not
read. `EnergyMode` names FFF for an MV when the part that has `FFF` names that MV (`6X-FFF`, `6.4X-FFF` and
`6000X-FFF` give `X06FFF`; a number of 1000 or more is read as keV, below 1000 as MV, and it is rounded half up
before the comparison); an FFF part with no energy applies to every photon MV, and the single token `6FFF` is not
matched. The loader needs the `DimAddOn` table and the add-on columns in the DWH; a DWH without them fails with an SQL
error on the first batch.

`RTTreatedPlanDetailsBrachytherapy.Energy` is the canonical isotope of the plan's most frequent
`FactBrachyTreatment.SourceIsotopeName`: `Ir-192`, `I-125`, `Pd-103`, `Co-60` or `Cs-131`. A spelling resolves by its
leading element and mass number first, on the spelling with surrounding whitespace, zero-width spaces and byte order
marks removed: the element symbol or name, a run of separators (any whitespace, no-break and ideographic spaces
included, a zero-width space, a byte order mark, `_`, `.`, `-`, an en or em dash), then the mass (`Ir 192`, `Ir_192`,
`Iridium-192`, `I-125 Model: 2301` and `Pd-103 Model 200` give `Ir-192`, `I-125` and `Pd-103`). A spelling that names
a real isotope outside those five (`Cs-137`, `Ra-226`, `Au-198`, `Sr-90`, `Ru-106`, `Yb-169`, `Se-75`, `I-131`,
`Y-90`, `Am-241`, by symbol or name) is unresolved and never reads the map. Every other spelling, including a known
element with the wrong mass (`Ir-125`, `Co0.A86`), goes to the source-model map
`src/Resources/aria_maps/brachy_sources.json` (a source model, for example `GammaMed Plus HDR`, to its isotope); a
right-mass spelling never reads the map. The map is trusted: the isotope a matching key names is returned, even when
it is another element than the one parsed, so keep keys specific. An unresolved spelling is stored trimmed of
surrounding whitespace, zero-width spaces and byte order marks, leaves `RTTreatedPlan.Modality` NULL and is counted
once per plan as `brachy_sources` `<other>` in the report; a row whose text has no ASCII letter or digit (`-`, `?`) is
skipped. A new source model, or a vendor name such as `Co0.A86` (a known element followed by a number that is not its
mass), is a JSON edit. Modality follows the isotope: `Ir-192` and `Co-60` give HDR (PDR with more than one delivered
pulse); `I-125`, `Pd-103` and `Cs-131` give LDR-PERM for a PERMANENT technique, else LDR-TEMP.

The stereotactic site (SRS versus SBRT) comes from the course's `DimDxSite`, else from its primary diagnosis ICD code,
else from the plan's `VolumeId` keywords. A primary diagnosis whose status is Deleted is ignored, and an Active one
comes first; a course with no primary diagnosis left falls through to the `VolumeId` keywords. The billing charge is
matched by patient and day, not by plan. It is ignored for a plan without an SRS technique when another plan with one was
delivered on every charge day of the plan and the planned dose is known and below 5 Gy per fraction; the plan then gets
its category from the dose per fraction (`docs/plans/aria-load/validation_queries_r10.sql` counts these plans).

The `VolumeId` keywords (`src/Resources/aria_maps/target_site_keywords.json`, a heuristic, #157) split the name into
tokens, in four groups. Brain: `brain`, `cav`, `gtvmet`, `gtvmets`, the lobe and lesion words `frontal`,
`parietal`, `occipital`, `temporal`, `cereb`, `cere`, `cerebell`, `cerebellum` and `avm`, and the sequences
`GTV_met`, `GTV_mets`; `ring`, `opt` and `avoid` rule it out, so `Brain_ring` and `cav_opt` (brain before #220)
are now unknown. Spine: the tokens `spine`, `vb`, `vert`, `vertebra`,
`vertebral` and `sacrum`; a vertebral level (`C1`-`C7`, `T1`-`T12`, `L1`-`L5`, `S1`-`S4`) counts only together with a
context token (`ptv`, `gtv`, `ctv`, `itv`, `sbrt`, `pptv`, `pgtv`), so `PTV_T12` is spine and `T12` alone is not.
Organ words (`breast`, `lung`, ...), the lobes (`lul`, `lll`, `rul`, `rml`, `rll`), `liver`, `seg` and `segment` (liver
segments are named S2-S8), MRI and helper words (`mri`, `flair`, `ring`, `avoid`, ...) and the MRI sequences `T1+C` and
`T2+C` rule the spine match out. Bone: `hip`, `femur`, `rib`, `ribs`, `pelvis`, `pelv`, `iliac`, `ilium`, `ischium`,
`humerus`, `shoulder`, `scapula`, `sternum`, `skull` and `calvarium`, with no context token; the spine vetoes apply
except `post`, `seg` and `segment`, and `base` vetoes it too, so `PTV_rib_LUL`, `PTV_Liver_rib` and `PTV_skull_base`
are not bone. Lung: `lung`, `lungs`
and the lobes `lul`, `lll`, `rul`, `rml`, `rll`; `ring`, `opt` and `avoid` rule it out. The first group that has a
trigger and no veto wins, in the order brain, spine, bone, lung (`PTV_T12_rib` is spine); spine and bone resolve to
bone, lung to other (so a stereotactic lung plan is SBRT), and anything else is an unknown site. Trailing digits on a
context or ruling-out token are ignored (`PTV1` is `ptv`; a token equal to one of the group's own level tokens is
kept); on a trigger token they are not stripped, so `PTV_Rib6` stays unknown.

`DoseCalculationVoxelSize`, `DicomDoseUID`, `DicomStructureSetUID` and `DicomImageSeriesUID` belong to
`ingest-dicom`; the loader never writes them. `AnonPatID` and `PatientIdentifierHash` are not populated.

### Prescription and phase

For every patient the loader loads, each Approved structured Aria prescription of a loaded course (a course with a
treated plan) becomes one `RTPrescription` and one `RTPhase` in that course, plus one `RTPrescriptionTargetDose` and one
`RTPhaseTargetDose` per target anatomy (`DimPrescriptionAnatomy` role 2) that has a `TOTAL DOSE` item. The stage runs in
the same per-patient transaction as the plans; a patient or course without a prescription is written exactly as before.
Plans without a structured prescription are not covered (#226, #227), nor are dose objectives (#161), the link from a
treated plan to its phase, or sessions per day and per week (both stay NULL).

- **Which prescriptions.** A prescription is reached through the course link (`FactPatientPrescription`, one row per
  anatomy or property, de-duplicated), not only through a delivered record: a prescription that no delivered record
  names is loaded too. The placeholder prescription named `NA` is never reached. Only `Status` `Approved` (trimmed, case
  insensitive) is loaded. Every other reached prescription is counted in the report by status
  (`prescriptions not loaded by status`: `Retired`, `Draft`, `ErrorOut`, `Reviewed`, `<null>`, else `<other>`); that is
  a filter, not an entity skip, and it is not listed in `--private-report`.
- **Which course.** The rows hang from the prescription's loaded course. An Approved prescription tied to several loaded
  courses is written once: in the course that holds all of its linked plans when there is one such course, else in the
  course whose first delivered record is earliest (a tie goes to the lowest `ctrCourseSer`). `prescriptions linked from several courses` counts these; it also counts a prescription that is then
  skipped for one of the reasons below.
- **Values.** `Name` is the prescription name, else the first non-blank plan id of the plans linked to it by a
  delivered record (a prescription reached only by the course link has none). `NTxSessions` and `NumberOfFractions` are
  the fraction count. `DateOfRecord` is the date of `ApprovedOn` and `AgeAtRecord` the age at that date. The flags are
  `IsPhasePrescription` 1, `IsPlanPrescription` 0 and `IsCourseCumulativePrescription` 0. `RTPhase.Modality` is the
  modality the plan stage resolves for the linked plans and `RTPhase.Technique` the technique it resolves for the linked
  EBRT plans, each only when every linked plan agrees on a non-NULL value; otherwise the technique comes from
  `src/Resources/aria_maps/rx_technique.json` (by `DimPrescription.Technique`) or is NULL. A label that is on the map's
  allowed list but maps to NULL (`Stereotactic`, `IMPT`, ...) is not counted; a label off the list that leaves the
  column NULL is counted once as `rx_technique` `<other>`.
- **Dose.** The total dose is written in `Gy` for every prescription, protons included, because Aria stores the
  prescription in Gy; a `cGy` item is divided by 100 exactly. The plan stage writes `CGE` for proton plans, so a proton
  plan's `RTTreatedPlanTargetDose` and its prescription's target dose carry different units. This is a known
  difference.
- **Skips.** The reasons are in [Refusal reasons](#refusal-reasons). A skipped prescription writes nothing and is
  counted once per O3 row it would have written (`RTPrescription`, `RTPhase` and each of its target-dose rows); a
  skipped anatomy skips only its two target-dose rows. Each is listed in `--private-report`.
- **A prescription that left Approved.** The loader never deletes. When a prescription loaded as Approved is later
  revised (Retired) or set to ErrorOut, its O3 rows stay, and the new head of the revision chain is inserted as new rows,
  so the course holds both the old and the new phase until the old rows are removed by hand. On a write run each such
  prescription of a committed patient whose `RTPrescription` sidecar row belongs to the same patient is counted as
  `loaded prescriptions no longer approved`, by status, and listed in
  `--private-report` with the reason `prescription no longer approved`, table `RTPrescription`, source table
  `DimPrescription` and its key, so the rows can be found. It is not an entity skip: on a full run these rows are also
  counted as orphans. A dry run does not read O3 and cannot see them. A database error in this lookup refuses the
  patient (`database error: <ClassName>`, counted on `RTPrescription`).
- **Idempotence.** The four tables have no natural key in O3, so a row is found only through its `AriaSourceKey` row,
  else inserted; the loader never adopts an existing row. `RTPrescription` has two parents (the course and the
  patient), and a prescription whose course moved in Aria refuses the patient as `source row moved to another parent`.

### PHI requirement

The target O3 database must be built with `--phi-allowed`. The loader stores the MRN (`DimPatient.PatientId`), date of
birth, date of death, cause of death and postal code. Run it only against a database where PHI is allowed.

Logs, errors, console output and `--report` carry counts, fixed reasons, table and column names and coded labels
from the maps' allowed input lists. Any other value is counted as `<other>`. A label is counted only when the coded
column it feeds ends NULL (a course intent the schedule fallback covers, or a technique a machine override sets, is
not counted). A hospital not on `facilities.json` keeps its name in `RTCourse.Facility`, gets a NULL address and postal
code, and is counted once as `facilities` `<other>`. MRNs appear only in `--private-report` and in the `--mrn-file`
you supply. A database error is reported by its class name, never its message.

### Preflight

Before anything is written the loader stops with exit 2 when any check fails. `--dry-run` skips the O3 checks.

| Check | Message |
|---|---|
| The map files validate | `the Aria map files do not validate: <file>` |
| The patient class rules file (`patient_class_rules.json`) validates (a missing key, a non-list or a non-string entry fails). `<file>` is the file name followed by the fixed problem: the key name, or for an unreadable file or bad JSON the exception class name; never a value | `the patient class rules file does not validate: <file>` |
| The packaged schema file reads | `the packaged O3 schema file cannot be read or parsed (<ClassName>)` |
| The DWH connection opens. `<ClassName>` is the exception class name; for a missing, empty or invalid setting it is the text of the `ConfigError` instead, which names the key and the source, never a value | `cannot open the DWH (Aura) connection (<ClassName>)` |
| The DWH has every table and column the loader reads (schema `DWH`; names compared without case; the first missing column is named, then ` (and N more)`) | `the DWH lacks <Table>.<Column>, which load-aria reads` |
| The DWH schema can be read | `the DWH schema cannot be read (<ClassName>)` |
| The O3 connection opens. `<ClassName>` is the exception class name; for a missing, empty or invalid setting it is the text of the `ConfigError` instead, which names the key and the source, never a value | `cannot open the O3 connection (<ClassName>)` |
| `O3SchemaVersion` has a row | `O3SchemaVersion cannot be read or has no row` |
| The newest `O3SchemaVersion` row has the SHA-256 of `O3_20261106_Fixed.json` | `the O3 database was not built from the packaged O3_20261106_Fixed.json` |
| Its `BuildFlags` contain `phi_allowed` | `the O3 database was not built with --phi-allowed` |
| `AriaSourceKey` exists | `the AriaSourceKey table does not exist in the O3 database` |
| `Patient` and `StandardValuesLookup` exist and the O3 login can see them (checked in that order; the first one it cannot see is named). The race value table `Patient_Race` is checked the same way, after the coded foreign key (below) | `<Table> does not exist or the O3 login cannot see it; grant the login SELECT on <Table>, or rebuild the database from the current DDL` |
| `sys.foreign_keys` has a foreign key from `Patient.SexAtBirthId` to `StandardValuesLookup.NumericCode` (coded columns hold the O3 `NumericCode`; a database built before that has the same schema SHA and build flags but no such key) | `the O3 database was built before coded columns stored O3 codes (Patient.SexAtBirthId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL` |
| #270: `Patient` Race is multi-valued and lives in the value table `Patient_Race`. Three steps, in this order, run after the coded foreign key: `COL_LENGTH` of `Patient.RaceId` is NULL (a database built before #270 still has the column); `Patient_Race` is visible to the login (a missing grant gets the `<Table>` message above, naming `Patient_Race`); `Patient_Race.RaceId` is a foreign key to `StandardValuesLookup.NumericCode`. A SQL error or no row in a step fails it | `the O3 database was built before multi-valued attributes had value tables (Patient.RaceId is still a column of Patient, or Patient_Race.RaceId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL` |

The DWH column check reads `INFORMATION_SCHEMA.COLUMNS` for schema `DWH` once the DWH connection opens, also in a dry
run. It does not resolve synonyms, it compares names without case (a case mismatch on a case-sensitive DWH is not
caught), and `INFORMATION_SCHEMA` lists only the columns the DWH login may read, so an unreadable column is reported
as missing.

Existing O3 databases are scratch: one built before rule 6, without `AriaSourceKey` or before the coded columns stored O3
codes is rebuilt from the current DDL (the coded columns are foreign keys to `StandardValuesLookup`).
The O3 login needs `SELECT` on `O3SchemaVersion`, read access to `Patient` and `StandardValuesLookup` (`SELECT` or
`VIEW DEFINITION`) and access to `AriaSourceKey` (with no permission on it `OBJECT_ID` is NULL and the check reports the
table as missing): the foreign key probe reads the catalog, and for a login with no permission on a table `OBJECT_ID` is
NULL, as it is for a table that does not exist. The visibility check runs first and reports the missing permission as
such, naming the table, so a current database is no longer reported as built before coded columns stored O3 codes.
`ingest-dicom` needs the same on `O3SchemaVersion`, `Patient` and `StandardValuesLookup`. Both also need `SELECT` on
the value table `Patient_Race` (#270): the probe reads it, and a login with no permission on it gets the `<Table>`
message naming `Patient_Race`. A database built before #270, where `Patient` still has the `RaceId` column, is rebuilt
from the current DDL (there is no move of data from columns to value tables).
There is no adopt script for rule 6 or `AriaSourceKey` (`py-o3 migrate` does not create `AriaSourceKey`).

### Options

- `--dry-run`: reads the DWH, maps, applies the required-column check and prints the report. It opens no O3
  connection and writes nothing. Every row counts as would-insert. Because it never reads O3, it cannot predict an
  O3-side refusal such as `PatIDS differs from this run`.
- `--mrn-file PATH`: load only the MRNs in this UTF-8 file, one per line. MRNs not in the cohort are counted, never
  echoed (one MRN on two DWH patient rows counts as found once). An unreadable or empty file exits 2 without printing
  its contents. The file's MRNs are matched in SQL: case follows the DWH collation, and trailing spaces are
  ignored. The override file is matched in Python, NFC-normalized, trimmed and without case, whatever the collation.
- `--exclusions PATH`: an owner-only JSON file of MRNs to exclude and to include (`{"exclude": [...], "include": [...]}`;
  a PHI file). Without it, `./aria_exclusions.json` in the working directory is used when it exists. A file that is
  missing (when named), unreadable, malformed, lists an MRN twice across the lists or is readable by others exits 2
  before the preflight, and before any output file is created. See
  [Excluding test and QA patients](#excluding-test-and-qa-patients).
- `--limit N`: the first N loadable patients (after the test/QA exclusion), ordered by `DimPatientID`. The whole
  cohort is still read and classified, and the exclusion counts cover it.
- `--since YYYY-MM-DD`: best effort. It selects patients with a delivered record on or after DATE minus 7 days, or a
  `HstryDateTime` on or after DATE minus 7 days on their `DimPatient` or treated `DimPlan` rows (`DimCourse` has no
  such column), or on a prescription reached from one of their courses (`DimPrescription.HstryDateTime`). An edit of
  a prescription's anatomy or dose items alone does not change that column and is not detected. Map-file edits and DWH
  load lag are not detected either, so run a periodic full load as well.
- `--report PATH`: the run report as JSON. The folder must exist.
- `--run-id ID`: the run id for the run record (see [Run record](#run-record)). Given together with `--run-record` or not
  at all; one without the other exits 2. `ID` is 1 to 64 ASCII letters, digits, `.`, `_` or `-`, starts with a letter or
  digit, does not end with `.` and is not a Windows device name (`CON`, `PRN`, `AUX`, `NUL`, `COM1` to `COM9`, `LPT1` to
  `LPT9`, also with an extension such as `NUL.txt`). A bad id exits 2 with a fixed message that does not echo it.
- `--run-record PATH`: the run record as JSON, for the conductor (see [Run record](#run-record)). Given together with
  `--run-id`. The folder must exist and the path must not be a folder. It must be a different file from `--report`,
  `--private-report`, `--mrn-file` and the exclusions file (exit 2, `Error: <flag> and <flag> must be different files`).
  These options, the folder check and the package version check all run before the private report is claimed and before
  the preflight.
- `--private-report PATH`: an owner-only CSV (`mrn,reason,table,source_table,source_key,valid_mrn`): one line per refused
  patient (MRN and reason; the other columns empty), then one line per entity skip of a committed patient (MRN, reason,
  O3 table, Aria source table and key), so a skipped row can be found and fixed by hand, then one line per loaded
  prescription that is no longer Approved (see [Prescription and phase](#prescription-and-phase)), then one line per
  excluded patient and per excluded patient already in O3 (see
  [Excluding test and QA patients](#excluding-test-and-qa-patients)). See
  [PHI output files](#phi-output-files) for how the file is protected; the run stops with exit 2 before any write if it
  cannot be. A cell that starts with `=`, `+`, `-`, `@`, a tab or a carriage return gets a leading apostrophe (`'`) so a
  spreadsheet does not run it as a formula; remove it before copying such an MRN into the override file.
- `--patids TEXT`: the `Patient.PatIDS` value, default `Aria`. It is set when a Patient is inserted and never
  overwritten: a patient already in O3 under another `PatIDS` is refused (see [Refusal reasons](#refusal-reasons)). Load
  one O3 from one DWH under one `--patids`.
- `--yes`: skip the confirmation.

`--mrn-file`, `--limit` and `--since` combine as an intersection. A run with none of them is a full run. An invalid
argument exits 2 with a fixed message that does not repeat the argument.

`--report`, `--run-record`, `--private-report`, `--mrn-file` and the exclusions file (the default one too) must name
different files. Two paths are the same file when they
resolve to the same path (a different spelling, or a different case on Windows) or when both exist and are the same file
on disk (a hard link or a symlink). On a share that reports inode 0 for every file, two existing files count as the
same when their device, size, modification and change times all match. The loader checks this before it reads the MRN
file or claims the private report, exits 2 with `Error: <flag> and <flag> must be different files`, and leaves the MRN
file's content and permissions unchanged. Without `--exclusions`, the default file is named
`the default exclusions file (./aria_exclusions.json)` in that message. A path with an embedded NUL character exits 2 with
`Error: <flag> is not a valid file path`.

### Excluding test and QA patients

Radiation oncology test, phantom, physics, teaching, vendor and commissioning records are not flagged in the DWH, and a
real patient can have an archived, merged or superseded second record. Loaded into O3 they would corrupt every query
over it, so `load-aria` classifies each patient of the cohort and loads only the real ones. The cohort query is
unchanged; the classifier (`src/aria_load/patient_class.py`) runs over the rows it returns, in every mode (full,
`--since`, `--mrn-file`, `--limit`). Design: `docs/specs/2026-12-11-aria-load-test-patients.md`.

**What is excluded.** Each patient lands in one group: `real` (loaded), or `qa`, `archived` or `unsure` (not loaded).
The rules R0 to R15 run in order and the first match decides; the rule list, the term lists and the interface account
names are in `src/Resources/aria_maps/patient_class_rules.json` (rules version `v5`, checked at preflight). In short:

- R0, R1: the `NA` placeholder or `DimPatientID` 0, and 20-digit IDs, are `qa` (or `archived`).
- R2a: a `DeletedPatient` record is `archived`, or `qa` when its name is not person-style or its ID holds a QA term.
- R2b: a `PUBLIC` or `ZZPUBLIC` surname is `qa`.
- R2c: a "do not use", archived, merged or duplicate marker in the ID or name is `archived`, or `qa` when a strong
  term (test, phantom, QA, teaching, training, demo, physics, dummy, fake, study, resident) is also there.
- R3, R5: a QA term (test, phantom, QA, teaching, physics, dummy, fake and similar, matched as whole words) in the name
  (R3, valid MRN) or in the ID or name (R5) is `qa`. Common-name terms (weak terms) are ignored for a valid MRN.
- R4: a valid MRN with a person-style name is `real`. R11: a 9-digit legacy ID (not a valid MRN, no leading 0, not all
  digits equal) is `real`. R11 runs before the date-shaped ID test (R13), so a 9-digit ID that is a date plus one digit
  loads; that is deliberate, because moving R13 first would also exclude real legacy IDs that happen to read as a date.
- R6, R7, R15: a valid MRN with odd characters in the name, an ID that wraps a valid MRN, and any other non-MRN ID with a
  person-style name are `archived`.
- R8 to R10, R12 to R14: placeholder-looking IDs, an ID with a date, a name that is not person-style, a short or
  `@` ID last modified by an interface account (`HstryUserName`), a date-shaped or `z`-prefixed ID, and an ID with
  letters but no long digit run are `qa` (R12: `archived`).

A valid MRN is exactly 9 digits, the first `9`, the second `0` to `8`. Valid-MRN protections: weak terms, the
initials-only test (S3) and the repeated-name test (S6) are skipped for a valid MRN, so a real patient with a common
surname is kept. Strong terms are never ignored. Every excluded patient whose ID is a valid MRN is counted in
`excluded_valid_mrn` and marked `valid_mrn` in the private report: read those first. The DWH has no creator and no
activity count, so R11 and R12 are approximations (every cohort patient counts as active; the interface test uses
`HstryUserName`).

**The override file** (`--exclusions PATH`, default `./aria_exclusions.json` in the working directory when it exists;
the name is gitignored):

```json
{"exclude": ["<MRN>", "<MRN>"], "include": ["<MRN>"]}
```

Both keys are optional, no other key is allowed, and every entry is a string. MRNs are normalized as in `--mrn-file`
and match `PatientId` NFC-normalized, trimmed and without case (both sides). `exclude` keeps a patient out that the rules would load; `include`
loads a patient the rules excluded. An override applies only to patients the cohort query selects: an `include` cannot
add a test-flagged or untreated patient. An MRN in both lists is an error. The file holds MRNs, so it is a PHI file.

**The file must be owner-only.** The loader refuses a file that other users can read, or that you do not own, also when
it is the default file: a non-owner-only default file blocks every run that uses it, and an explicit `--exclusions`
path wins over the default file. In `cmd.exe` (the tests run exactly these):

```
icacls aria_exclusions.json /reset
icacls aria_exclusions.json /inheritance:r /grant:r "%USERNAME%:F"
icacls aria_exclusions.json /setowner "%USERNAME%"
```

In PowerShell, where `%USERNAME%` is not expanded:

```
icacls aria_exclusions.json /reset
icacls aria_exclusions.json /inheritance:r /grant:r "${env:USERNAME}:F"
icacls aria_exclusions.json /setowner "${env:USERNAME}"
```

On Linux and macOS:

```
chmod 600 aria_exclusions.json
```

Windows needs both commands: the first removes inherited
permissions and leaves one entry for you, the second makes you the owner (a file created in an elevated shell is owned
by Administrators). The file is opened once and checked and read through that handle; a file that is not regular (a
directory, a pipe) is refused.

**Refusals.** A bad file exits 2 with `Error: <message>`, before the preflight, with nothing read from the DWH and no
`--report` or `--private-report` file created. The messages never carry the path or an MRN:

| Cause | Message |
|---|---|
| Missing (a named file), not a regular file, or cannot be read. A missing default file is ignored | `the exclusions file is missing, not a regular file, or cannot be read` |
| Not UTF-8 JSON of the shape above (also a repeated key, an unknown key or a non-string entry) | `the exclusions file is not valid: it must be a JSON object with the optional keys "exclude" and "include" only, each a list of MRN strings` |
| An MRN is in both lists | `the exclusions file lists the same MRN under both exclude and include` |
| Readable by others, or not owned by you (checked before the content is read) | `the exclusions file is readable by users other than its owner, or is not owned by you; restrict it as the README describes (section on excluding test and QA patients), then run again` |

**Reports.** `--report` gains an `exclusions` object (counts and fixed labels only; `schema_version` stays 1):
`by_group` (`qa`, `archived`, `unsure`), `by_rule` (the rules that exclude: `R0`, `R1`, `R2a`, `R2b`, `R2c`, `R3`, `R5` to
`R10`, `R12` to `R15`, `unsure`), `excluded_valid_mrn` (the same keys, valid-MRN patients only), `overrides` (`exclude`,
`include`, `include_unneeded`, `not_in_cohort`), `loaded_by_rule` (`R4`, `R11`, `include`), `rules_version`, `override_file` (true or false, never the path) and
`already_in_o3` (null, or `patients` and `rows` per table). `by_group` and `by_rule` count the rules' exclusions, also
when the file excludes the same patient; `overrides.exclude` counts file exclusions of patients the rules would load,
`overrides.include` the rule exclusions the file lifted, `include_unneeded` an `include` of a patient the rules load
anyway, and `not_in_cohort` file MRNs that match no cohort row (never echoed). `loaded_by_rule` counts the patients kept for
loading by the rule that made them real (`R4`, or `R11` for a legacy 9-digit ID) or by the file's `include`; check the
`R11` count on a dry run, because R11 takes every cohort patient's treated plan as its clinical activity. The console
summary carries one line of group counts, one of override counts and one of the `loaded_by_rule` counts. `--private-report` has the `valid_mrn` column (`yes` or `no` on the rows
below, empty on the others) and one line per excluded patient, with the reasons `excluded: <group> (<rule>)`,
`excluded: override file`, `excluded: override file (rules: <group> (<rule>))` and `excluded patient already in O3` (see [Refusal reasons](#refusal-reasons)). The last one
lists an excluded patient that an earlier run already wrote; nothing is deleted, and it is counted under
`already_in_o3` after a completed full write run only (null in a dry or partial run).

**Checking the rules against the DWH.** `uv run python scripts/patient_class_counts.py [--rules PATH] [--private-csv PATH] [--batch N]`
reads every `DWH.DimPatient` row through the `AURA_*` keys (one `SELECT`, fetched in batches of `--batch`, default
5000), runs the same classifier and prints counts only, per group and per rule. It assumes activity is true for every
row, so R11 and R12 counts differ from a run over the Aria source database. `--rules` names another rules file;
`--private-csv` writes an owner-only CSV of `DimPatientID`, group and rule (no MRN, no name). Compare its counts with
your own review before the first write load, then run `load-aria --dry-run --report ... --private-report ...` and
review the excluded list, valid-MRN rows first; put misses into the override file.

### Header and confirmation

Before any write the loader prints a header: the target O3 server and database names, the source of the connection settings, the mode (write or dry-run),
whether the run is full or partial, and the cohort line (`cohort: N patient(s) (excluded: R by the rules, F by the
override file)`; counts only). R counts the rule exclusions the file does not lift (also when the file excludes the
patient too), F the file's exclusions of patients the rules would load. Both cover every row the cohort query
returned, so with `--limit` they reach past the N loaded patients and the line ends `, counted before --limit`. A write run then asks `Write to this O3 database? [y/N]`.
The prompt needs both stdin and stdout to be a terminal, so the answer is never given without seeing the header. With
no terminal and no `--yes`, or when the answer is no, the loader exits 2 without writing. A dry run asks nothing.
Progress lines every 500 patients carry counts only.

The settings line names where each opened connection took its settings from (see [Environment setup](#environment-setup)):
`settings: Aura from environment, O3 from environment`, `settings: Aura from .env, O3 from environment` or
`settings: Aura from .env`, for example. A write run names Aura and O3; a dry run opens only Aura, so it names only Aura.
The line carries no setting value, and no one sees it unless the run has a terminal or a log, so check it in the log of
an unattended run (`--yes`) to be sure that the environment, not a stray `.env`, supplied the settings.

### Exit codes

- 0: the run completed. Refusals are counted, not failures.
- 1: a fatal error mid-run. A lost O3 connection (or a failed rollback), a DWH read failure, an interrupt, a failed
  orphan count, an unexpected error outside the DWH read (aggregating the report facts or printing progress), or a
  failed report write. The current patient is rolled back and nothing further is written. The reports are still written
  with the counts so far. Exit 1 also covers a run in which at least one patient was read, none was committed and
  every patient read was refused with `internal error: <ClassName>` or `database error: <ClassName>` (for example an
  O3 login that can read but not insert): the loader prints
  `Error: every patient was refused with an internal or database error` after the summary, in write and dry runs
  alike, and still writes the reports. A run in which any patient was refused for another reason exits 0. A
  `--run-record` file that cannot be written also exits 1 (`Error: cannot write the --run-record file (<ClassName>)`,
  after the summary; the other reports are still written).
- 2: usage, preflight or confirmation failure. Nothing was written, so there is no run record. Usage failures include
  `--run-id` without `--run-record` (or the reverse), a `--run-id` that fails the rule above, a `--run-record` that is
  empty, holds a NUL, names a missing folder or a folder, or is the same file as another path option, and an installed
  `py-o3` version that is missing or not valid for the record (checked only when the two options are given).

### Run record

`--run-id ID --run-record PATH` make the run write a JSON run record that the conductor (rt-warehouse) reads after the
tool exits. The record carries counts and fixed labels only, like `--report`: no MRN, name, UID or free text.

- Contents: `run_record_version` 1; `run_id` (from `--run-id`); `tool` (`name` `py-o3`, `version` the installed package
  version, `commit` `null`); `components` (empty); `command` `load-aria`; `mode` (`write` or `dry-run`); `started_at` and
  `finished_at`; `status` (`completed`, or `aborted` with `aborted_reason`, the fixed abort text of the report);
  `counts` (`cohort_size`, `patients_read`, `patients_committed`, `patients_refused`, `internal_errors`,
  `database_errors`); `reasons`; and `report`, the same dict as the `--report` file.
- Timestamps: UTC, `YYYY-MM-DDTHH:MM:SS.ffffffZ`. `started_at` is the host's clock, read once at the start of the run,
  before the option checks. `finished_at` is `started_at` plus the monotonic time elapsed since, so a clock step during
  a long run cannot put it before `started_at`. The O3 server's clock is not used.
- `reasons`: one `refused` entry per refusal reason and one `skipped` entry per entity-skip reason, each with its count.
  Test and QA exclusions, prescriptions no longer approved and orphans are not reasons: they recur every run and are
  only in `report`.
- When it is written: after the load returns, completed or aborted. An interrupt (Ctrl+C) inside the load is an
  aborted run (`aborted_reason` `interrupted`), so the record says `aborted` and the run exits 1. No record is written
  after a usage, preflight or confirmation failure (exit 2), or after an interrupt or unexpected error before the load
  returns (exit 1), as for `--report`; the conductor stores a non-zero exit without a record as a failure.
- How it is written: to a temporary file in the same folder, then moved into place, so a reader never sees a half
  file; a failed write leaves no temporary file, and the path keeps what it held before (nothing, or an earlier
  file).
- Order of the writes: `--report`, then `--run-record`, then `--private-report`. The record is still written when the
  `--report` write failed. If building or writing the record fails (any exception, not only an I/O error), the loader
  prints `Error: cannot write the --run-record file (<ClassName>)` and the run exits 1; `--report` and
  `--private-report` are still written.
- Without the two options nothing changes: no record, and the same output files, console output and exit codes.

### Run order

Run `load-aria` before `ingest-dicom`: `ingest-dicom` only matches rows that already exist. Never run the two at the
same time; that is unsupported. If a run of each overlaps on the same plan anyway, both take `UPDLOCK, HOLDLOCK` locks
(`load-aria` on the parent row of a value set, `ingest-dicom` on the `RTTreatedPlan` row and on each
`RTTreatedPlanDetailsXRT` row of the plan) and SQL Server can pick one of them as the deadlock victim (error 1205). That fails loud and nothing is half written: the
victim's patient (`load-aria`) or plan (`ingest-dicom`) is rolled back and reported as a database error. Run it again.

`RTTreatedPlan.PatientPositionId` is a shared column, and the Delivery Device of `RTTreatedPlanDetailsXRT` is a shared
set (the value table `RTTreatedPlanDetailsXRT_DeliveryDevice`). The loader writes the column only while it is NULL or
still holds the value the loader last wrote (kept in `AriaSourceKey.SharedValues`). It writes the set only when its own
set is not empty and the stored set is empty or equals the set the loader last wrote (`SharedValues` records it as a
sorted list, `{"DeliveryDeviceId": ["<code>", ...]}`). A value or set that `ingest-dicom` or a person has set is left
alone, the loader never writes NULL into a shared column, and an empty set from the loader never changes the shared set.
Every other column the loader writes is overwritten when the DWH value changes.

The loader owns the sets of `Patient_Race`, `RTTreatedPlan_AdaptationOrRevision`, `RTTreatedPlanDetailsXRT_Technique`,
`RTTreatedPlanDetailsXRT_IMRTLeafMotion`, `RTTreatedPlanDetailsBrachytherapy_Technique` and
`RTTreatedPlanDetailsBrachytherapy_DeliveryDevice`, and makes each equal to the Aria value (a set holds at most one code
today, because Aria gives one value per attribute; loading several is future work). The loader never has a value for
`AdaptationOrRevision`, `IMRTLeafMotion` or the Brachytherapy delivery device, so an empty set is its value and a code
stored there is removed. Per patient, in the patient's transaction, for a row with sets: lock the parent row
(`SELECT ... WITH (UPDLOCK, HOLDLOCK)`), read the stored codes, for each stored code the loader no longer has update
`HistoryUser`, then delete it, then insert the codes the table lacks (the removals come first, so a stored code that
differs only in case or trailing spaces, which the database collation treats as equal, is replaced and does not trip
the primary key). An equal set emits no statement and no history row; a change of a set alone counts the parent row
as `updated`. `ingest-dicom` replaces the Delivery Device set whatever
`load-aria` wrote (see [Ingest DICOM metadata and DVHs](#ingest-dicom-metadata-and-dvhs)).

A coded `...Id` column (a column whose O3 attribute lists a standard value that is not a placeholder) holds the
`NumericCode` of the value, for example `O3_0010100_00001` for `Male` in `SexAtBirthId`, never its name;
`AriaSourceKey.SharedValues` holds the same codes. The maps and rules keep the readable O3 value names and the loader
converts them to codes when it builds a row, for the column's own attribute. A name its attribute does not list refuses
that patient as `internal error: UnknownStandardValue`; it is never written as NULL or as text.

### Refusal reasons

Every reason is fixed text: it never carries a patient value, an identifier or free text. A refused patient is rolled
back and counted under its reason; the rest of the run continues. An entity skip commits the rest of the patient.
`tests/test_docs_commands.py` fails if a reason constant is missing from this table.

| Level | Reason | Meaning |
|---|---|---|
| Patient rolled back | `ambiguous existing row: <Table>` | More than one existing O3 row matches the natural key (MRN, `DicomPlanUID`, course name), or the match is already claimed by another Aria row. |
| Patient rolled back | `plan belongs to another patient` | A plan matched by `DicomPlanUID` sits under a course of a different patient. |
| Patient rolled back | `plan belongs to another course` | A plan matched by `DicomPlanUID` sits under another course of the same patient. The loader does not re-parent a row it did not create. |
| Patient rolled back | `source row moved to another parent: <Table>` | A course or plan the loader wrote earlier now sits under another patient or course in Aria (a merge or a move). The loader does not re-parent rows; fix the O3 rows by hand. |
| Patient rolled back | `PatIDS differs from this run` | The Patient found by MRN (or through its `AriaSourceKey` row) holds a `PatIDS` that is not exactly this run's `--patids` value (case and trailing spaces count; a blank or NULL stored value also refuses). The loader sets `PatIDS` on insert only and never overwrites it. Re-run with the `--patids` the O3 was first loaded with. A dry run never reads O3, so it cannot predict this refusal. |
| Patient rolled back | `required value missing: <Table>.<Column>` | A `NOT NULL` column would be NULL, or a required multi-valued attribute (see [Value tables](#value-tables-for-multi-valued-attributes)) has an empty set (`<Table>` is the parent table and `<Column>` the attribute's column name). Table and column names are not PHI. |
| Patient rolled back | `ambiguous source row` | The DWH returned more than one `DimPrescription` row for one `ctrPrescriptionSer`, one `ctrPrescriptionAnatomySer` under two prescriptions, or one anatomy item serial with differing values. Not expected; guarded so a wrong dose is never written. It covers every reached prescription, whatever its status. No table is counted. |
| Patient rolled back | `database error: <ClassName>` | A database error that is not a lost connection. Only the class name is kept. The lookup of prescriptions that left Approved can raise it too, counted on `RTPrescription`. |
| Patient rolled back | `internal error: <ClassName>` | An unexpected error building or writing the patient's rows. Check the report when this count is not zero. |
| Entity skipped | `details type conflict` | The plan already has a details row of the other type (XRT versus brachytherapy), for example after its class changed between EBRT and brachytherapy in Aria. The loader never deletes, so the skip repeats on every run until the old details row is removed by hand; each one is listed in `--private-report`. |
| Entity skipped | `prescription without fraction count` | The prescription's `NumberOfFractions` is NULL, 0 or negative. `RTPrescription`, `RTPhase` and every target-dose row of the prescription are skipped. |
| Entity skipped | `prescription without approval date` | `ApprovedOn` is NULL, so there is no `DateOfRecord`. Same rows skipped. |
| Entity skipped | `prescription without name` | The prescription has no name and none of its linked plans has a plan id. Same rows skipped. |
| Entity skipped | `anatomy with several total doses` | A target anatomy has more than one distinct total-dose item. Only its `RTPrescriptionTargetDose` and `RTPhaseTargetDose` rows are skipped. |
| Entity skipped | `target without name` | The target anatomy's `AnatomyName` is NULL or blank (O3 `VolumeName` cannot be NULL). Only that anatomy's two target-dose rows are skipped. |
| Entity skipped | `dose item without unit` | The total-dose item's unit, trimmed, is not exactly `Gy` or `cGy` (blank and NULL included). Only that anatomy's two target-dose rows are skipped. |
| Entity skipped | `dose item not numeric` | The total-dose value, trimmed, is not a plain non-negative decimal number (no comma, no exponent, no sign). Only that anatomy's two target-dose rows are skipped. |
| Entity skipped | `dose item out of range` | The total dose in Gy has more than 10 integer digits, so it does not fit O3's `decimal(19,9)` `VolumeDose`. More than 9 decimals is not a skip: the dose is rounded half up to 9 decimals (the DWH holds float residue such as `33.3333333333333`). Only that anatomy's two target-dose rows are skipped. |
| Entity skipped | `dose item implausible` | The total dose is above 200 Gy, usually a cGy value labelled `Gy`. Only that anatomy's two target-dose rows are skipped. Also the planned dose of an EBRT plan below 0 or above 200 Gy: only its `RTTreatedPlanTargetDose` row is skipped. |
| Listed only | `prescription no longer approved` | A prescription loaded as Approved is now Retired, ErrorOut or another status. Not a skip and not a refusal: it is counted in the report and listed in `--private-report` for a manual fix (see [Prescription and phase](#prescription-and-phase)). |
| Listed only | `excluded: <group> (<rule>)` | A rule of the patient classifier excluded the patient (see [Excluding test and QA patients](#excluding-test-and-qa-patients)). Not loaded; counted in the report under `exclusions` and listed in `--private-report`. |
| Listed only | `excluded: override file` | The `--exclusions` file excludes a patient the rules would load. Same handling. |
| Listed only | `excluded: override file (rules: <group> (<rule>))` | The `--exclusions` file excludes a patient that a rule excludes too; the rule is kept for the review. Same handling; counted under the rule in `by_group` and `by_rule`. |
| Listed only | `excluded patient already in O3` | An excluded patient already has `AriaSourceKey` rows. Not an orphan and never deleted; counted under `exclusions.already_in_o3` and listed in `--private-report`. |
| Run stopped (exit 1) | `O3 connection lost (<ClassName>)` | The connection dropped or a rollback failed. |
| Run stopped (exit 1) | `DWH read failed (<ClassName>)` | An unexpected error while reading or assembling a patient's DWH data. A DWH query failure instead reports `DWH query failed: <query> (<ClassName>)`. |
| Run stopped (exit 1) | `run failed (<ClassName>)` | An unexpected error after the read, while aggregating the report facts or printing a progress line. The current patient may already be committed. |

### Report contents

`--report` is JSON: `schema_version`, `mode` (`write` or `dry-run`), `full_run`, `cohort_size`, `unknown_mrns`,
`patients` (read, committed, refused), `internal_errors` and `database_errors` (refused patients whose reason is
`internal error: ...` or `database error: ...`; the console shows each on the `patients:` line when it is not zero),
`tables` (per table: inserted, adopted, updated, unchanged, skipped, refused),
`refusals` (reason to count), `skips` (entity skip reason to count; the console prints an `entity skips` line when
there are any), `unmapped` (map, label, count), `objectives` (set by intent, by schedule, left NULL),
`stereotactic_unknown_site`, `plan_classes`, `dose_category_paths` (`dose_implausible`: the planned dose is below 0 or above 200 Gy, so the plan gets no category from its dose per fraction), `facility_sources`, `orphans`, `exclusions` (see [Excluding test and QA patients](#excluding-test-and-qa-patients)), `aborted` (a fixed
text, or null) and three prescription counts: `prescriptions_not_loaded_by_status` (status label to count),
`prescriptions_linked_from_several_courses` and `loaded_prescriptions_no_longer_approved` (status label to count). The
console prints each of the three only when it is not zero (`prescriptions not loaded by status: Draft 1, Retired 2`,
`prescriptions linked from several courses: N` and
`loaded prescriptions no longer approved (listed in --private-report): Retired 1`). They are added for committed
patients only, so a refused patient adds none; a dry run counts the first two and cannot count the third. A dry run
reads no O3: it counts a row as `inserted` unless the builder skipped it or its parent (`skipped`) or its patient is
refused for a missing required value (`refused`), and never counts `adopted`, `updated` or `unchanged`.

An orphan is an `AriaSourceKey` row that this run did not see: its `LastSeenAt` is before the run start, its patient
was not refused, and it is not the row of an entity this run skipped (a details type conflict, an implausible plan dose or a prescription skip; a prescription that is no
longer Approved is not a skip, so its rows are orphans). A skipped prescription also covers the target-dose rows of
every one of its anatomies, so a row loaded earlier under an anatomy that has since lost its total dose is not an
orphan either; those rows are not counted as skips. Orphans are counted
per table after a completed full write run only (not after an abort, in a dry run or in a partial run). They are never
deleted.

### Mapping notes

- **Plan target dose.** `RTTreatedPlanTargetDose` holds one row per EBRT plan: `VolumeId` as the volume name and
  `PrimaryRefPointPlanned` as the dose, in `Gy` (`CGE` for proton plans). It is the planned dose to the primary
  reference point, not a volume prescription.
- **Delivery device.** `src/Resources/delivery_device_map.json` sets the set of the value table
  `RTTreatedPlanDetailsXRT_DeliveryDevice`, keyed by the treating machine's id. It is the same file `ingest-dicom`
  uses, and it ships seeded with the site's machines (see
  [Ingest DICOM metadata and DVHs](#ingest-dicom-metadata-and-dvhs)). A machine that is not in it gets an empty set.
- **Cause of death.** O3 string columns are `varchar(max)`. Non-ASCII text in `Patient.CauseOfDeath` is sent as
  Unicode but stored lossily, and a re-run does not rewrite it because the comparison uses the stored form.
- **Nullable columns.** Some O3 columns the DWH cannot honestly fill are nullable in `O3_20261106_Fixed.json`
  (rule 6 of `tools/fix_o3_schema.py`, recorded in `src/Resources/O3_20261106_Fixed.md`). No placeholder values are
  invented.
- **Coded values.** Race, sex, language, course intent, technique and the rest come from the JSON maps in
  `src/Resources/aria_maps/`. A unit test checks every map output against the O3 standard-value list of its column.

### Before the first real load

1. Run the validation queries in `docs/plans/aria-load/validation_queries_r7.sql` against the DWH and read the
   results: EnergyMode and isotope spellings, Y-90 delivery types, primary diagnoses, credited charges, prescription
   links and `TreatmentOrientation` spellings. They are aggregate only.
2. Run `uv run py-o3 load-aria --dry-run --report dry.json` and compare the cohort size and counts with the figures in
   `docs/specs/2026-12-04-aria-load.md` section 3.
3. Load a small set into a scratch O3 database rebuilt from the current DDL, for example with `--limit 20`, and run it
   a second time: the second run should report every row as unchanged.

## Ingest DICOM metadata and DVHs

```bash
uv run py-o3 ingest-dicom <folder> --template "Pelvis - Prostate" [--dry-run] [--report plans.csv] [--json-out dvh.json] [--target NAME]
```

Reads the RTPLAN, RTSTRUCT and RTDOSE files in a DICOM_Transport or rt-dataprep folder, pairs them by UID, and
writes plan fields, structure sets, DVH curves, metrics and provenance into the O3 database (connection from the
`O3_*` settings, environment or `.env`), one transaction per plan. Each plan ends with one `plan #<n>: <outcome> (<reason>)` line.
Logs and stdout never contain an MRN, name, UID, path or ROI name.

- `--template` is a file stem from `src/Resources/dvh_templates/` (case-insensitive); it is stored as
  `DVHIngestSource.Template`. An unknown stem, an objective the metric parser rejects, or a bad
  `src/Resources/delivery_device_map.json` aborts (exit 2) before any DICOM is read. The delivery map is read from
  that file only (no flag) and is validated against the O3 Delivery Device list, also with `--dry-run`. It ships
  with this site's Aria machine ids (TrueBeams, STX1 and the Siemens Primus machines -> Linac, `HA_ET_2062` ->
  Ring Linac, Gamma Knife -> Multi-Source); ProBeam, the HDR afterloaders and Y-90 have no O3 device and are left
  out. Edit it when a machine is added or renamed. Machine
  names (and DICOM patient position codes) match case-insensitively, ignoring surrounding whitespace, so a map
  whose keys differ only that way (`"TrueBeam1"` and `"TRUEBEAM1"`) also aborts.
- `--dry-run` computes everything and never constructs a DB connection. It refuses the same plans as the
  writer's pre-connection checks, for the same reason, except one writer-only refusal: a plan with a slot that
  came from `--target` is refused only by the writer (`a DVH slot came from --target (dry run only)`), so a dry
  run with `--target` is not refused.
  The writer also resolves every coded name to its O3 code before it connects (a bug-only refusal, by class name
  `UnknownStandardValue`; a test resolves every shipped map value), which a dry run does not do.
- `--target NAME` (repeatable, `--dry-run` only: without it the run exits 2 before any DICOM is read, and so does
  an empty name) names a target ROI for plans whose RTPLAN dose references give no target slot (for example an
  Eclipse Rx not linked to a structure, `Rx dose reference has no ROI`). It applies per plan, only when the dose
  references produced no target slot for any reason; a plan with an Rx target ignores it (INFO line). Names match
  ROI names ignoring case and surrounding whitespace, and a repeated name counts once. The ROI must be typed PTV,
  CTV or GTV (`RTROIInterpretedType`, which also picks the template's target objectives) and have contours.
  Problems are warnings that give the flag's 1-based command-line position, never the name, e.g.
  `plan #1: --target #2 matched no ROI (no target metrics)`. A name that collides with another slot becomes
  `<ROI name> (target)`. Such slots carry `"target_source": "cli"` in `--json-out` and are never written to the
  database.
- A structure slot whose contours or DVH fail on the data is skipped (`DVH computation failed (<class>)`) and the
  other slots still compute; when every slot of a plan fails that way, the plan is refused
  (`every DVH slot failed`). The same error classes raised by py_o3's own code are treated as bugs and refuse the
  plan by class name.
- Coded columns hold the O3 `NumericCode`, not the value name. The writer stores the code of the value under each
  column's own attribute (for example `O3_0190220_00001` for `Supine` in `RTTreatedPlan.PatientPositionId`; the same
  code `load-aria` writes for the same value, which `AriaSourceKey.SharedValues` compares). The DICOM maps and
  `delivery_device_map.json` stay readable value names; every `delivery_device_map.json` output must resolve to a
  code when the map is loaded (otherwise the run exits 2 before any DICOM is read), and a name that does not resolve
  at write time refuses the plan by its exception class name (`UnknownStandardValue`) before the writer connects.
- The Delivery Device is a set, the value table `RTTreatedPlanDetailsXRT_DeliveryDevice` (see
  [Value tables](#value-tables-for-multi-valued-attributes)). For each `RTTreatedPlanDetailsXRT` row of the plan
  (normally one), in the plan's transaction, the writer locks the row by its identity (`UPDLOCK, HOLDLOCK`), reads the
  set, updates `HistoryUser` to `py-o3 ingest-dicom` and deletes every other code, then inserts the machine's code when
  it is missing (the removals come first, so a stored code that differs only in case or trailing spaces, which the
  database collation treats as equal, is replaced and does not trip the primary key). An equal set is not written. It
  never updates the `RTTreatedPlanDetailsXRT` row itself. A machine that is not in the map warns
  `machine not in delivery device map, EBRT row skipped`, and a plan with no XRT row warns
  `no EBRT row for plan, skipped`. `ingest-dicom` wins over `load-aria` here: `load-aria` leaves a set that
  `ingest-dicom` changed alone (see [Run order](#run-order)).
- A plan is ingested again without rewriting what did not change. The writer locks the plan row
  (`UPDLOCK, HOLDLOCK`), reads what is stored and compares it in three parts: the `RTTreatedPlan` columns it sets, the
  structure set with its structures, and the DVH rows (`DVHCurve`, `DVHIngestSource`, `DVHMetric`). An equal part is
  left alone: same row ids, no history row, and `HistoryUser` still names the last run that changed it. When anything
  in the structure or DVH part differs, all rows of that part are deleted and inserted again. Numbers are compared at
  the 9 decimals of their columns, text exactly, so a name the database code page cannot hold is rewritten on every
  run. The log, the report and the plan status do not say whether a part was rewritten.
- Before the first plan, a real run (not `--dry-run`) probes the O3 database on one short connection, with the same
  checks `load-aria` runs (see its preflight table): the newest `O3SchemaVersion` row has the SHA-256 of
  `O3_20261106_Fixed.json` (`ingest-dicom` does not require `phi_allowed` in its `BuildFlags`), `Patient` and
  `StandardValuesLookup` exist and the O3 login can see them, and `sys.foreign_keys` has a foreign key from
  `Patient.SexAtBirthId` to `StandardValuesLookup.NumericCode` (a database built before coded columns stored O3 codes
  has the same schema SHA but no such key). Then the same three race value table steps as the `load-aria` preflight
  (#270): `Patient.RaceId` does not exist, `Patient_Race` is visible, and `Patient_Race.RaceId` is a foreign key to
  `StandardValuesLookup.NumericCode`. The first check that fails aborts the run, before any plan is computed or
  written: exit 2 and `Error: <message>. Nothing was written` on stderr, where `<message>` is one of these (`<Table>` is
  `Patient`, `StandardValuesLookup` or `Patient_Race`; `<ClassName>` is the exception class of the connection
  failure, never its text):
  - `the O3 database was not built from the packaged O3_20261106_Fixed.json`
  - `O3SchemaVersion cannot be read or has no row`
  - `<Table> does not exist or the O3 login cannot see it; grant the login SELECT on <Table>, or rebuild the database from the current DDL`
  - `the O3 database was built before coded columns stored O3 codes (Patient.SexAtBirthId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL`
  - `the O3 database was built before multi-valued attributes had value tables (Patient.RaceId is still a column of Patient, or Patient_Race.RaceId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL`
  - `cannot open the O3 connection (<ClassName>)`

  This is a run-level abort, not a per-plan reason. A probe statement that fails gives the message of its own check,
  and the O3 login needs read access to `O3SchemaVersion` (read for the schema SHA; without it the run aborts with
  `O3SchemaVersion cannot be read or has no row`), `Patient`, `StandardValuesLookup` and `Patient_Race` (see the
  `load-aria` preflight section).
- Exit code: 0 when every plan was written or partially written with reasons; 1 when any plan was refused, no
  RTPLAN was found or the `--report` file could not be completed; 2 when the run aborted.
- A folder below the input folder that cannot be listed (permissions, a lost share) stops the run with exit 2 before
  anything is ingested, because plans in it would be missed without a trace. A file that cannot be read is only
  counted as unreadable.
- When two files share a SOP Instance UID, the copy that comes first in sorted path order is used and the other is
  counted as a duplicate.

### Plan outcomes and reasons

Every reason is fixed text: it never carries a patient value, UID, path or ROI name.
`tests/test_docs_commands.py` fails if a `REASON_*` constant or a writer refusal is missing from this table.

| Outcome | Reason | Meaning |
|---|---|---|
| Refused at discovery | `PatientID missing or differs across RTPLAN, RTSTRUCT and RTDOSE` | The plan's files do not share one non-empty PatientID. Nothing is computed or written. |
| Refused at discovery | `FrameOfReferenceUID missing or differs between RTSTRUCT and RTDOSE` | An eligible dose is not in the structure set's frame of reference. Nothing is computed or written. |
| Refused before the DB (same in `--dry-run`) | `every DVH slot failed` | The plan has slots and every one raised on its data. |
| Refused before the DB (same in `--dry-run`) | `slot result incomplete` | A slot to write lacks a value its `NOT NULL` column needs. |
| Refused before the DB (writer only, never in `--dry-run`) | `a DVH slot came from --target (dry run only)` | A target slot was named on the command line with `--target` rather than by the Rx. Such slots exist only in a dry run, so the writer refuses the plan before it connects. |
| Refused by the writer | `patient not matched` | Not exactly one O3 `Patient` row has the DICOM PatientID as its `MRN`. |
| Refused by the writer | `plan not matched` | Not exactly one `RTTreatedPlan` row, joined to its `RTCourse`, has the RTPLAN SOP Instance UID as its `DicomPlanUID`. |
| Refused by the writer | `plan belongs to another patient` | The matched plan's `RTCourse` belongs to a different `Patient` row. |
| Refused by the writer | an exception class name | A database or data error; the transaction is rolled back and only the class name is logged. |
| Partial (structures skipped) | `RTPLAN references no RTSTRUCT` | The RTPLAN has no `ReferencedStructureSetSequence` entry. |
| Partial (structures skipped) | `RTPLAN references more than one RTSTRUCT` | The structure set to use is ambiguous. |
| Partial (structures skipped) | `referenced RTSTRUCT not found` | The referenced RTSTRUCT is not in the folder. |
| Partial (structures skipped) | `RTSTRUCT lacks StructureSetROISequence or RTROIObservationsSequence` | The structure set cannot be read. |
| Partial (structures skipped) | `RTSTRUCT has a StructureSetROISequence item without ROINumber` | A malformed ROI item; the structure set is not read. |
| Partial (DVH skipped) | `no RTDOSE found for the plan` | No RTDOSE references the plan. |
| Partial (DVH skipped) | `no eligible RTDOSE (needs summation PLAN and type PHYSICAL or EFFECTIVE)` | RTDOSE files reference the plan, but none is a PLAN sum of type PHYSICAL or EFFECTIVE. |
| Partial (DVH skipped) | `more than one eligible RTDOSE for the plan` | The dose to use is ambiguous. |
| Partial (DVH may still be computed) | `RTDOSE PixelSpacing is not a pair of values` | The dose's `PixelSpacing` is malformed. The dose stays paired and the dose-grid reader decides whether a DVH can be computed. |
| Partial | a dose-grid rejection reason | The dose grid reader rejected the RTDOSE; the DVH is skipped. |
| Partial (summary) | `no structure set read`, `dvh not written`, `no DVH slots to write`, `<n> slot(s) skipped` | Added after the reasons above to say what was left out. |

A skipped slot's own reason (for example `DVH computation failed (<class>)`) is in its `skip_reason` in
`--json-out`, not in the plan's reasons.

### PHI output files

`--report` and `--json-out` are the only outputs that hold PHI (RTPLAN directories, ROI names). Write them
where PHI is allowed; they are made readable by the owner only, whether new or overwritten: mode 0600 on
POSIX, and on Windows a protected ACL with a single full-control entry for the running user (no inherited
entries), with the running user made the file's owner (an elevated session would otherwise leave a new file
owned by Administrators, who keep implicit rights to read and change the ACL). The owner and the ACL are read
back before anything is written. Both files are opened before the
database connection, so if either cannot be made owner-only (for example on FAT/exFAT, a NAS share
without ACL support, or a CIFS mount that ignores chmod) the run stops with exit 2 before any DB write,
and an existing file is left unchanged. The two options must name different files (exit 2).

- `--report`: CSV with columns `plan_ordinal, rtplan_directory, outcome, reason`. An existing file is emptied just
  before the first plan, and each plan's row is written as soon as the plan finishes, so an interrupted run keeps the
  rows so far. If a row cannot be written, the report ends there, the ingest continues and the run exits 1.
- `--json-out` is written once, after the last plan, and holds every plan in memory until then; leave it out for
  large folders.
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
                       "skip_reason": str | null,
                       "target_source": "rx" | "cli" | null}]}]}
```

`target_source` is `"rx"` for a target from the RTPLAN dose references, `"cli"` for one from `--target`, and
null for a template group slot. A skipped slot has `skip_reason` set and null numbers. When a plan's `dvh_status` is `skipped` (no dose, or a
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
   `uv run python scripts/compare_eclipse_dvh.py <export.txt> <dvh.json> --plan N --tolerance-pct X --tolerance-cgy Y [--tolerance-cc Z]`.
   Besides the template objectives (re-computed from the Eclipse curve), it checks the export's own `Mean`, `Median`
   and `Max Dose` lines against the JSON. The export may be UTF-8 or UTF-16 with a byte-order mark.
   Export the DVH with relative volume (%): an absolute-volume (cm³) table is refused. Eclipse prints each
   structure's `Volume` line to 0.1 cc, and the V[cc] values re-computed from its curve use that rounded volume, so
   for small structures (optic apparatus, cochleae, lenses) pass `--tolerance-cc 0.05`, the rounding half-width: the
   larger of it and the percent tolerance is used for structure volumes and V[cc] metrics. Keep it at 0.05. A larger
   floor hides real small-structure differences (on a 0.5 cc optic nerve, 0.15 cc is a 30 % allowance), and a PASS
   under the floor means "consistent with Eclipse's printed precision", not "the same volume".
   If the ingest log says `Rx dose reference has no ROI` (or another reason no target slot was made), re-run
   step 1 with `--target <ROI name>` for each target to compare (for example `--target PTV_High --target
   PTV_Low`). Those slots have `"target_source": "cli"`; the real run (step 3) takes targets only from the Rx.
3. Run without `--dry-run` once the comparison agrees.

To record export-format and contour facts without sharing the files (#148, #129), run
`uv run python scripts/probe_real_exports.py export <export.txt>` and
`uv run python scripts/probe_real_exports.py rtstruct <rtstruct>`. They print the encoding, block labels, table
columns and per-ROI slice statistics, never a patient value, structure name, ROI number, UID or path. Review the
output before sharing it.

To see what the `VolumeId` keyword map does with a local list of plan volume names (one name per line, for example an
export of the `DimPlan.VolumeId` column; UTF-8, or UTF-16 with a byte-order mark; a `.rpt` SQL Server results file is
accepted), run `uv run python scripts/site_keyword_counts.py <names file> [--maps DIR]`. Pass a folder holding an
edited copy of `target_site_keywords.json` as `--maps DIR` to compare two maps. The output is aggregate only: it
prints the lines read, the distinct names, the names per group (brain, spine, bone, lung, unknown) and, for each map
token, how many names it matched and how many it ruled out. It never prints a name, a path or a token that is not in
the map.
`docs/plans/aria-load/validation_queries_r8.sql` (R36) gives the same view from the DWH: the commonest `VolumeId`
tokens of stereotactic plans that reach the keyword fallback, with plan and patient counts and no names.

Eclipse cross-check details (#150):

- DVH table columns are found by name, in any order: `Dose [cGy]` or `Dose [Gy]`, `Ratio of Total Structure Volume [%]`
  and optionally `Relative dose [%]`. Any other column (for example an absolute volume) is refused.
- A missing `Mean`, `Median` or `Max Dose` line, or one given in `[%]`, prints `not compared` for that value.
- UTF-32 exports and UTF-16 exports without a byte-order mark are refused (exit 2).
- The D/V objectives are still self-referential: py_o3 re-computes them from the Eclipse curve with its own metric
  code. Only the Mean, Median and Max lines are independent Eclipse values.
- Exit code: 0 when every compared value passed, 1 when one failed or nothing could be compared, 2 on bad input.

### DVH core

The [rt_dvh](https://github.com/ddicostanzo/rt_dvh) library (public) computes the DVHs: it reads the RTDOSE grid and
RTSTRUCT contours, builds the dose histogram and evaluates metrics. It depends only on the standard library, numpy and
pydicom, never logs, writes files or opens a connection, and its messages carry no patient value, UID or ROI name.
py_o3 pins it as a direct reference in `pyproject.toml`, `rt_dvh@v0.13.3`. `src/dicom_ingest/dvh.py` is the adapter the
ingest uses, and `tests/test_rt_dvh_boundary.py` checks that py_o3 imports rt_dvh only through its public API.

The input limits (minimum `sample_mm`, histogram bin cap, plane span, contour extent) are documented in
[rt_dvh's README, Limits](https://github.com/ddicostanzo/rt_dvh/blob/v0.13.3/README.md#limits).

`rt_dvh` is the source of truth for the DVH code; py_o3 contains no copy of it. To change DVH behaviour: change and
tag `rt_dvh` first, then bump the tag in `pyproject.toml`, in this README (`rt_dvh@vX.Y.Z` and the Limits link above)
and in the `rt_dvh tag:` marker in `CLAUDE.md`, run `uv lock` (the lock stays at revision 2), and run the golden tests
(`tests/test_dvh_golden.py`, also with `DVH_GOLDEN_EXACT=1`). `tests/test_rt_dvh_pin_docs.py` fails when a tag named
here differs from the pin. Installing py_o3 needs git and network access to GitHub, because the pin is a git
reference. See `docs/plans/dvh-library/findings.md` for the history.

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
- `ETLRunner.export_sql` checks its inputs (#134): an entry point name must match `[A-Za-z0-9_-]+`, every output
  path must resolve inside `output_dir`, and values written into SQL comments are refused if they contain a control
  character. One failing entry point no longer stops the others: they are all written, and the failures are raised
  together as one `RuntimeError`.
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
- `KeyElementTableCreator` leaves out the columns of multi-coded attributes (`is_multi_coded`: coded and
  `allows_multiple_values`); `ValueTableCreator` builds each one's value table, `<Parent>_<column without Id>`, with its
  history, and `foreign_keys.value_table_name` and `parent_foreign_key_name` are the one place the names are built.
  `ddl_commands` emits the value tables after the key element tables and their two foreign keys with the others;
  `coded_columns` returns (value table, column) for them.
- `AttributeToSQLColumn` maps O3 attributes to SQL columns using a priority-ordered data type resolution chain.
- `ForeignKeysConstraints` generates `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY` commands from `ChildElement-Of` relationships.
- `StandardListTableCreator` / `LookupTableCreator` create tables for standard value enumerations with batched `INSERT` commands.
- `coded_foreign_key_constraints` (`api.workflow`) adds one foreign key per coded column to `StandardValuesLookup (NumericCode)`;
  `coded_foreign_key_name` (`sql/data_model_to_sql/foreign_keys.py`) is the one place that names them.
  `StandardValueCodes` (`api.standard_value_codes`) resolves a value name to its code for the writers; the
  `ComparisonTypeId` DEFAULT is read from the attribute's own list (a test pins it equal).
- `PatientIdentifierHash` creates an MRN-hash-to-anonymous-ID mapping table.

### SQL dialect support

SQL generation supports both MSSQL and PostgreSQL via the `SQLDialect` protocol (`src/sql/dialect.py`) with concrete implementations in `src/sql/dialects/`. MSSQL uses temporal tables with `SYSTEM_VERSIONING`; PostgreSQL gets the same history from triggers (#44).

On SQL Server, py_o3 targets the `dbo` schema (`MSSQL_SCHEMA` in `src/sql/dialects/mssql_dialect.py`): `CREATE TABLE`
statements are unqualified, while history tables and migration scripts name `dbo` explicitly, so run the DDL under a
login whose default schema is `dbo`.

The tables py_o3 owns that are not part of O3, `DVHIngestSource`, `AriaSourceKey` and `O3SchemaVersion`, are built in
`src/sql/owned_tables.py` from the same dialect primitives. `AriaSourceKey` is the sidecar `load-aria` uses to find the
O3 row for each Aria serial; like `O3SchemaVersion` it is not system-versioned (no history table in either dialect). `api.workflow.ddl_commands(...)` returns the full DDL the
CLI writes (`"".join(...)` is the output file); `create_tables` still returns only the key element tables.

#### PostgreSQL history

Every table that MSSQL makes system-versioned (all but `AriaSourceKey` and `O3SchemaVersion`) gets, in the PostgreSQL DDL:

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

Every build, on both servers, checks the names it emits and raises `ValueError` naming the two colliding names (or
objects) when two share one namespace, whether or not a value table is involved. On SQL Server, tables, history
tables and constraint names (foreign keys, the primary keys of value tables and the named unique constraints) share
one namespace for the whole schema, compared ignoring case, so two tables whose names differ only in case collide.
On PostgreSQL, relation names (tables, history tables, the primary keys of value tables and the named unique-key
indexes) are compared after lower-casing and the 63-byte shortening, and foreign key names are compared per table.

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

The PostgreSQL DDL is UTF-8 and starts with `SET client_encoding = 'UTF8'` and `SET standard_conforming_strings = on`:
lookup labels are the raw O3 value names (#19), and a few are not ASCII.

`O3SchemaVersion.AppliedAt` is `timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP` in PostgreSQL (#49), like every other
PostgreSQL time column; MSSQL keeps `datetime2 ... DEFAULT SYSUTCDATETIME()`. Databases built earlier have a
`timestamp` column holding naive UTC; nothing in py_o3 reads `AppliedAt`, so it keeps working. To convert it
(optional; `AT TIME ZONE 'UTC'` is required, or PostgreSQL reads the stored values in the session TimeZone):

```sql
ALTER TABLE O3SchemaVersion ALTER COLUMN AppliedAt TYPE timestamptz USING AppliedAt AT TIME ZONE 'UTC', ALTER COLUMN AppliedAt SET DEFAULT CURRENT_TIMESTAMP;
```

## Environment setup

Every command that connects to a database (`MSSQLConnection`: `ingest-dicom`, `load-aria` and the Aria queries) needs
connection settings: prefixed keys, set as environment variables or in a `.env` file. `.env.example` is the template.
`ingest-dicom` and `load-aria` read their settings the same way: `ingest-dicom` opens O3 with the `O3_*` settings, from
the environment or `.env` as above. DDL generation, migrations and the ETL export never connect.

**Which source is used.** Each prefix is read from one source: when any environment variable starts with `O3_` (or
`AURA_`), the environment wins entirely for that prefix, and every key of that prefix comes from the environment. The
sources are never mixed for one prefix: a key that only `.env` has is not used, so `O3_ENCRYPT` set only in `.env`
gives the default `yes`. `.env` is read only when a prefix has no variable in the environment, and the two prefixes
are decided separately (`O3_*` from the environment and `AURA_*` from `.env` is allowed). The prefix match is
case-sensitive and exact (Windows upper-cases environment variable names, so there a lower-case name is the same variable as its upper-case form), and a process with both prefixes in the environment never opens a `.env`.

**Environment only.** Set `PY_O3_SETTINGS=environment` (a deployment sets it; the rt-warehouse load role is to set it) to
make the environment the only source for each connection the command opens (a dry run opens only Aura). That
connection's prefix with no variable there is an error that names the prefix, and `.env` is never read, so a stray `.env` cannot pick a server. Any other value is an error with a fixed message that
does not repeat the value, so the switch fails closed.

`.env` is looked up in this order:

1. `.env` in the current working directory. The working directory's parents are not searched.
2. When there is none, python-dotenv's `find_dotenv()`, which walks up from the directory of the installed
   `sql/connection/mssql.py` and uses the first `.env` it finds. In a source checkout that reaches the repository
   root (and every directory above it); for a venv inside the project (uv's default `.venv`) it also reaches the
   project root; for a `uv tool` or pipx install it walks up from that tool's environment. In an interactive
   session or under a debugger, python-dotenv walks up from the working directory instead.

To be sure which file is used, run from the directory that holds `.env`. The lookup applies only to a prefix that is
not in the environment.

Keys, each with an `O3_` prefix (the O3 database) or an `AURA_` prefix (the Aria data warehouse):

| Key | Required | Meaning |
|---|---|---|
| `DRIVER` | yes | ODBC driver name, for example `ODBC Driver 18 for SQL Server` |
| `SERVER` | yes | Server name or address |
| `DATABASE` | yes | Database name |
| `SCHEMA` | yes | Schema name |
| `AUTH` | yes | `SQL` (user and password) or `INTEGRATED` (Windows authentication) |
| `USERID` | with `AUTH=SQL` | Login name; not required under `INTEGRATED` |
| `PASSWORD` | with `AUTH=SQL` | Login password; not required under `INTEGRATED` |
| `ENCRYPT` | no | Default `yes`; any value other than exactly `yes` (case-sensitive) warns; empty in the environment means the default |
| `TRUSTSERVERCERTIFICATE` | no | Default `no`; exactly `yes` (case-sensitive) warns that the certificate is not validated; empty in the environment means the default |

**Values.** Environment values are literal: no quote stripping, no comment handling and no `${VAR}` expansion; the
value is used as it is. `.env` values are used as python-dotenv returns them, with interpolation turned off: `${VAR}`
is kept as written, not expanded. python-dotenv still treats ` #` in an unquoted value as a comment, so single-quote
any value that contains one. When the ODBC connection string is built, any value that contains `;`, `{` or `}`, or
starts or ends with whitespace, is wrapped in braces with `}` doubled, so a password such as `a;b}c` works as written.
`*_DRIVER` may be written with or without its braces (`{ODBC Driver 18 for SQL Server}` or
`ODBC Driver 18 for SQL Server`); surrounding whitespace is ignored.

**Empty values.** Every required key needs a value (`USERID` and `PASSWORD` only with `AUTH=SQL`). An empty required variable (`O3_SERVER=`) is refused, because an
empty string is the only way to leave a variable without a value. An empty optional variable (`O3_ENCRYPT=`,
`O3_TRUSTSERVERCERTIFICATE=`) counts as unset, so the default applies. `.env` is unchanged: a bare `O3_SERVER` line
is refused, and `O3_SERVER=` in `.env` is still a value. (`O3_PASSWORD` is the same, but only with `AUTH=SQL`.) Under `AUTH=INTEGRATED`, `USERID` and `PASSWORD` may be
absent, bare or empty, from either source; the connection string never uses them. A missing, empty or invalid setting
raises a `ConfigError` (a `ValueError`) that names the key and the source (`environment` or `.env`), never a value, and
`load-aria` prints that text in its preflight message.

**Header line.** `load-aria` prints one line in its header that names the source of each connection the run opened,
for example `settings: Aura from environment, O3 from .env`. It carries no value. A dry run opens only Aura.

> **Upgrade note (#51):** earlier versions did not escape connection string values. If you worked around that by
> wrapping a server, database, user or password value in braces yourself in `.env`, remove those braces and write the
> value exactly as it is. Hand-written braces are now read as part of the value, so the login would fail.
>
> A value can no longer carry extra ODBC keywords either. A server or database value with an appended `;Keyword=...`
> is now sent as one literal name and the connection fails.

> **Upgrade note (#84):** `.env` values are no longer interpolated. If a value relied on `${VAR}` expansion (for
> example `O3_PASSWORD=${DB_PASSWORD}`), write the value itself in `.env`. A value that contains `$` is now read
> exactly as written.

> **Upgrade note (rt-warehouse #11):** `.env` keys are now matched by the exact prefix and the prefix is stripped by
> length. `PRODO3_SERVER` (which only contains `O3`) used to be taken as `SERVER` and is now ignored. `O3_SERVER_OLD`
> used to be taken as `SERVER` too; it is now the key `SERVER_OLD`, which nothing reads. Rename any such key, or remove
> it. In the environment, any variable that starts with `O3_` or `AURA_`, `O3_SERVER_OLD` included, makes the
> environment the source for that prefix.
>
> Under `AUTH=INTEGRATED`, `USERID` and `PASSWORD` are no longer required, so a `.env` that carries them still works
> and one that omits them now works too.

## Running tests

```bash
uv run --extra dev pytest           # Run all tests (container tests are skipped)
uv run --extra dev pytest -rs       # Also list the skipped tests and why
uv run --extra dev pytest tests/test_table_generator.py  # Run a specific test file
uv run --extra dev ruff check .     # Lint (a CI gate)
```

The container tests (`tests/test_integration.py`, `tests/test_o3_writer_mssql.py`, the migration tests that need
SQL Server) run only under `scripts/mssql_integration.sh`, which needs Docker.

## Continuous integration

`.github/workflows/ci.yml` runs on every pull request and push to master:

- `lint`: `ruff check .`
- `test`: the test suite on ubuntu-24.04 and windows-latest, Python 3.13 and 3.14
- `package`: builds the wheel, installs it into a clean venv and runs `tests/test_installed_entry_point.py`
  (`PY_O3_PACKAGING_TEST=1`), on ubuntu-24.04 and windows-latest

`.github/workflows/integration.yml` runs `integration` (`scripts/mssql_integration.sh`: SQL Server 2022 and
PostgreSQL 16 containers, DDL loads, writer and migration tests) on push to master, on workflow_dispatch, and on pull
requests labeled `integration`. Adding the label re-runs only that workflow (#108).

Required checks for merging to master: `lint`, the four `test` jobs and the two `package` jobs. `integration` is not
required.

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

- **Python 3.13+**
- `numpy`, `pydicom` -- DICOM ingest and the DVH core
- `pyodbc` -- database connectivity (required: `ingest-dicom` writes through it, and the Aria queries use it)
- `python-dotenv` -- `.env` file parsing
- `regex` -- identifier sanitization
- `pytest` -- testing (dev dependency)
- `ruff` -- lint (dev dependency)
- `pglast` -- the PostgreSQL parser (libpg_query), used by the tests to parse the generated PostgreSQL DDL (dev
  dependency)

## License

MIT, see [`LICENSE`](LICENSE).
