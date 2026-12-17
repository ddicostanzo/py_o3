# Triage: coded `...Id` columns store standard-value text, not lookup ids

User report: in the O3 database, columns named `...Id` (for attributes with an O3 standard-values list)
hold the free-text value (e.g. `Male`), not an id from the lookup list.

## Pass 0: feedback loop

Command (from the worktree, no database, no patient data):

```bash
uv run py-o3 -i src/Resources/O3_20261106_Fixed.json -o <scratch>/o3.sql --clean --phi-allowed \
    --include-lookup --include-patient-hash
grep -E "^[A-Za-z0-9_]+Id " <scratch>/o3.sql | awk '{print $2}' | sort | uniq -c
grep -n -i "REFERENCES.*StandardValuesLookup" <scratch>/o3.sql
```

Output (MSSQL):

```
    148 INT            # identity + relationship FK columns
      2 int
    218 varchar(max)   # attribute columns with a standard-values list, e.g. SexAtBirthId varchar(max) NULL
(no REFERENCES ... StandardValuesLookup)
```

Lookup table as generated:

```
StandardValuesLookupId INT IDENTITY(1, 1) NOT NULL PRIMARY KEY,
KeyElement varchar(256), Attribute varchar(256), StandardValueItemName varchar(1024),
NumericCode varchar(32) NOT NULL ... CONSTRAINT AK_NumericCode Unique(NumericCode)
('Patient', 'Patient_SexAtBirth', 'Male', 'O3_0010100_00001', 'db_creation'),
```

So the symptom reproduces at the DDL level: 218 `...Id` columns are `varchar(max)` with no foreign key to
`StandardValuesLookup`; nothing in the schema forces or even allows an integer lookup id. The loop is red today
for the check "every `...Id` attribute column is an integer FK to the lookup table" (or "holds a NumericCode").

## Agent 1: symptom trace (writers)

Hypothesis: writers deliberately put the O3 standard-value name into the `...Id` columns; nothing resolves to a
lookup id or NumericCode. **Confidence: HIGH.**

- DDL: `column_name_for` (attribute_to_column.py) appends `Id`; `__set_standard_values_data_type` types the column
  String. FKs come only from `child_of_relationships` (workflow.py / foreign_keys.py); no FK to `StandardValuesLookup`
  in any golden. Lookup `NumericCode` is varchar(32), UNIQUE, values like `O3_0010100_00001` (o3_standard_value.py).
- aria_load: rows.py module docstring "coded columns hold the O3 standard value name"; rows.py builders copy map/rule
  output into owned/shared; o3_writer.py INSERT/UPDATE send them unchanged. All `aria_maps/*.json` outputs are value
  names (sex.json "Unknown" -> "Not Disclosed"); checked by name only in tests/aria_load/test_maps.py. rules.py hard-codes
  names. preflight.py never checks the lookup table.
- dicom_ingest: coded_values.py "Coded columns store the plain O3 value name"; o3_writer.py binds names into
  PatientPositionId, DeliveryDeviceId, TypeId, DoseUnitsId, ComparisonTypeId.
- Third writer: src/etl/pipeline/loader.py copies source values as-is (experimental, offline). Migration backfills
  also use names (migrations/decisions.py).
- **Name-based resolution is lossy**: lookup `StandardValueItemName` is sanitized to letters/digits/space/_/-
  (table_generator.py insert_commands, mssql_script.py refresh). `=`, `>=`, `<=`, `>` (ComparisonType) have no matching
  lookup name. NumericCode is the only reliable key.
- Docs: docs/specs/2026-12-02-dicom-dvh-ingest.md:56 "Coded columns. Stored as the plain O3 value name";
  docs/plans/aria-load/findings.md:369 same. Counter-signal: docs/triage/etl-live-mode.md:116 lists "convert ... coded
  values to lookup IDs" as unbuilt live-mode work.
- Lookup table is optional (`--include-lookup`); both MSSQL integration builds omit it; preflight does not require it.
  Refresh MERGE matches on NumericCode, so codes are stable across versions; identity ids are not stable across a rebuild.
- Tests that would change: test_attribute_to_column.py, all four DDL goldens + test_ddl_golden.py, test_o3_2026_ddl.py,
  migration fixtures, tests/aria_load/test_rows.py, test_dicom_o3_writer.py, the three MSSQL integration test files,
  test_maps.py, tests/etl/test_loader.py.

Gaps: origin of the `Id` suffix not traced beyond the 2025 goldens (commit b58a6a8).

## Agent 2: history and O3 spec context

Hypothesis: the `Id` suffix is a leftover of a 2025-03 design (integer FK to one table per value list) dropped five
days later; storing the plain value name was later made an explicit, user-confirmed premise. **Confidence: HIGH.**

- 2b012d6 (2025-03-22) added `+ 'Id'` and changed the standard-values type to `Integer` in the same diff (per-list
  tables `<ValueName>` with `<ValueName>Id INT IDENTITY`; no FK ever emitted to them).
- dbc8360 (2025-03-27, "Updated the Standard Value list to string type.") reverted the type to String, kept the suffix.
- 3e702ea / 0fcc86d (2025-03-28) added the single lookup table; no FK ever wired to it.
- docs/specs/2026-12-02-dicom-dvh-ingest.md:56, under "Premises (confirmed by the user)": "Coded columns. Stored as the
  plain O3 value name". docs/specs/2026-12-03-o3-schema-migrations.md:25: "Coded columns store the plain O3 value
  name, not a code ... no data column references it."
- Issues depending on stored text: #34 (open, remap respelled stored values), #26/PR #37 (backfill must be a list
  member). #19 "Lookup table blanks symbol-only standard values" is CLOSED (2026-12-15) but the sanitizer is unchanged:
  the generated DDL still has `StandardValueItemName = ''` for ComparisonType `=`, `>=`, ... (verified, Pass 0 output).
  #19's last comment: the sanitizer changes 125 of 1350 labels on the 2026 schema; `_lit` already escapes.
- O3 schema: entries like `"Male {O3_0010100_00001; SCTID-...}"`; all 1350 codes match `O3_\d{7}_\d{5}` and are
  unique. Raw ValueDataType of all 218 coded attributes is String/string/blank.
- **78 of 218 coded attributes have `MoreThanOneValueAllowed = Yes`**: a single INT FK column cannot hold them;
  DDL generation ignores that field.
- `StandardValuesLookupId` is an IDENTITY assigned at insert; table opt-in. Ids differ between databases;
  NumericCode is the stable key.
- Migrations: ColumnSpec is regenerated from both schema JSONs by the current generator, so a generator-only type
  change yields no schema diff; existing DBs would fail `_catalog_guard`. The type-change path (ALTER COLUMN +
  TRY_CONVERT) aborts on `'Male'`. No join-and-translate path (deferred to #34). MSSQL only.

## Pass 2: cross-reference

The two agents agree; no contradiction. Root cause of the user's observation:

1. **Behaviour is by design, name is wrong.** Coded columns intentionally hold the O3 value name (user-confirmed
   premise in two specs, enforced by three writers and their tests). The `Id` suffix is a 2025 leftover from the
   abandoned integer-FK design, so the column name promises an id the column never held.
2. **The text does not reliably join to the lookup.** `StandardValuesLookup.StandardValueItemName` is sanitized on
   insert/refresh, so 125 of 1350 labels (incl. every ComparisonType symbol, now blank) differ from the stored text.
   #19 was closed but the code is unchanged. This is the concrete defect behind "the lookup list doesn't line up".
3. Why not caught: tests pin the by-name contract (it is the spec); no test joins a coded column to the lookup table.

Storing `StandardValuesLookupId` (INT IDENTITY) is a poor fit: ids are per-database (opt-in table, identity at insert),
78 attributes allow multiple values, and the existing migration path cannot convert text to int. If a code is wanted,
`NumericCode` (stable, unique, already the refresh MERGE key) is the candidate. This is a design decision for the user.

## User question: did the O3 schema change from integer to string?

No. Raw `ValueDataType` of attributes with a StandardValuesList, per committed schema download (attributes +
longitudinal attributes):

| schema | coded attrs | ValueDataType (top) | values carry `{O3_...}` code | Patient_SexAtBirth ValueExample |
|---|---|---|---|---|
| O3_20220908 | 107 | String 104 | 35 | n/a |
| O3_20240221 | 131 | String 111, Numeric 12, Boolean 5 | 131 | `Female` |
| O3_20250128 (current when 2b012d6/dbc8360 landed) | 173 | String 137, Numeric 12, Int 12, Boolean 5 | 173 | `Female` |
| O3_20250709 | 179 | String 141, ... | 179 | `Female` |
| O3_20261106_Fixed | 218 | String 208, string 9, blank 1 | 218 | `Female` |

Upstream has always typed coded attributes as String with a text ValueExample, and has carried a stable
`O3_NNNNNNN_NNNNN` code per value since 2024-02. The March 2025 integer experiment was a py_o3 choice, reverted
in py_o3 (dbc8360); not driven by a schema change.

## Decision (user, 2026-12-17)

Nothing is deployed, so migration cost is not a constraint; the user asked for the option that is most stable long term.
Chosen: **coded columns store the O3 NumericCode (`O3_0010100_00001`) with a foreign key to
`StandardValuesLookup(NumericCode)`; column names keep the `...Id` suffix.** Rejected: the IDENTITY
`StandardValuesLookupId` (insert-order dependent, so it differs between databases and after a rebuild), a
deterministic BIGINT derived from the code (an invented scheme), renaming to `...Code`.

Facts checked for the plan:
- Same value name under different attributes has different codes (`Male`: Patient_SexAtBirth O3_0010100_00001,
  PatientInformation_GenderIdentity O3_0020040_00004), so resolution is keyed by attribute StringCode + name.
- Test codes (2026 _Fixed): Patient_SexAtBirth Female O3_0010100_00002, Male O3_0010100_00001; Patient_Race White
  O3_0010110_00005; RTTreatedPlan_PatientPosition Supine O3_0190220_00001; DVHCurve_DoseUnits cGy O3_0290030_00001;
  DVHMetric_ComparisonType `=` O3_0430040_00011.
- Writers fill these multi-value-allowed columns, single-valued today: Patient.RaceId, XRT/Brachy DeliveryDeviceId,
  XRT TechniqueId. Multi-value storage stays out of scope.
- #20 (open): 2025 _Fixed lists `Adenosquamous carcinoma {O3_0030070_00015}` twice in the same list (identical
  row), which breaks UNIQUE(NumericCode). A mandatory lookup makes this a blocker for 2025 builds: dedupe identical
  (attribute, name, code) rows; still fail on a code reused with a different name or attribute.
- #19 closed as COMPLETED with no PR; sanitizer unchanged on master (table_generator insert_commands,
  mssql_script `_lookup_merge_lines`). No 2026 value contains `'`, but escaping must still be correct.
- Refresh MERGE deactivates (ActiveFlag = 0), never deletes, so it is FK-safe.
- `--include-lookup` is read by cli.py, workflow.ddl_commands, canonical_build_flags, migrations/cli.py
  (`--refresh-lookup` requires it).

## advisor

Changes the review drove into the plan:
- Checked lookup data on every buildable schema: 2026 _Fixed (clean and raw) has 1350 values, no empty code, no
  duplicate code, no duplicate (attribute, name). 2025 _Fixed has duplicate code O3_0030070_00015 (identical row,
  #20) and ambiguous (attribute, name) pairs (DiagStaging_Histology "Basaloid squamous cell carcinoma",
  HCO_SiteStaff_Type "Radiation Therapist - Radiation Therapy" each twice). The resolver must refuse an ambiguous name;
  the lookup builder must drop identical duplicate rows and fail on a code reused for a different (attribute, name).
- The `DEFAULT '='` column: only `ReirradiationEvaluation_DVHMetric_ComparisonType`
  (`DVHMetricComparisonTypeId ... NOT NULL DEFAULT '='`). The default must become that attribute's own `=` code,
  `O3_0560040_00011`; the build fails if the attribute has no `=` value.
- Column type `string_type_short(32)` (SQL Server cannot index varchar(max) for an FK); the FK list and the coded
  type come from one predicate; the 218 FK names go through the PostgreSQL 63-byte checks.
- One shared resolver, raising on a miss; both writers switch in one change (shared columns PatientPositionId,
  DeliveryDeviceId are compared across writers via AriaSourceKey.SharedValues).
- Migrations: ColumnDef value lists, `_membership` and decision backfills must use codes. `sql_type` is NOT persisted
  in tests/fixtures/migrations/real/0001_*.json (grep: 0 hits); CLAUDE.md's "ColumnSpec.sql_type is persisted in
  decisions files" line is stale and should be corrected.
- Goldens: tests/fixtures/ddl/README.md says the 2025 goldens are never regenerated; the new type/DEFAULT/FK delta is
  added to test_ddl_golden.py's allowed-delta logic, not by editing the goldens.
- A database-free test that every value a writer can emit resolves to a lookup code, because required CI runs no
  container with the lookup; plus `scripts/mssql_integration.sh` with the lookup included as an acceptance line.
- Issue states: multi-value columns hold one code each (junction table is a follow-up); the user's existing O3
  database must be rebuilt and reloaded; #34 largely goes away for coded data.
- No other readers: scripts/, src/etl, src/migrations, docs/plans/aria-load/*.sql do not compare coded columns to names.

## Correction (plan review, 2026-12-17)

The advisor-section claim that `sql_type` is not persisted in decisions files is wrong. `type_changes[].from_type` /
`to_type` persist it (`migrations/decisions.py` draft, validated later), 7 occurrences in the real `0001` fixture.
The AGENTS.md line is correct and stays. Issue #253's "sql_type is not persisted there" sentence is superseded.
