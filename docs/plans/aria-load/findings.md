# aria-load: shared findings

Spec: `docs/specs/2026-12-04-aria-load.md`. Plan: `docs/plans/aria-load/plan.json`. Tasks append under `## <task-id>`
(append only).

## Data for the maps (from validation rounds; aggregate output, no patient data)

### Palliative schedules (R12, non-SRS treated EBRT plans; counts by course intent)

| fx | total Gy | n_palliative | n_curative | n_unknown | n_plans |
|---|---|---|---|---|---|
| 5 | 20.00 | 2549 | 45 | 1487 | 4081 |
| 10 | 30.00 | 1767 | 92 | 1779 | 3638 |
| 1 | 8.00 | 682 | 47 | 328 | 1057 |
| 4 | 14.80 | 401 | 34 | 237 | 672 |
| 9 | 27.00 | 25 | 1 | 44 | 70 |
| 4 | 16.00 | 38 | 3 | 27 | 68 |
| 7 | 21.00 | 24 | 2 | 34 | 60 |
| 10 | 9.00 | 24 | 1 | 23 | 48 |
| 1 | 4.00 | 21 | 2 | 12 | 35 |
| 3 | 21.00 | 25 | 2 | 6 | 33 |

### PatientLanguage values seen in the DWH (validation round 1; value = row count)

English 185042, NULL 35775, ENGLISH 6367, Spanish 3499, Somali 475, Nepali 467, Arabic 434, Haitian 326,
French 254, Russian 123, Portuguese 89, Vietnamese 86, Amharic 86, Korean 60, Twi 59, Gujarati 56, Fulah 53,
Tigrinya 48, Bengali 47, Urdu 46, Hindi 44, Swahili 41, Ukrainian 36, Panjabi 31, Japanese 31, Lao 30,
Central Khmer 28, Pushto 26, SPANISH 26, OTHER 22, Wolof 19, Oromo 17, Akan 17, CHINESE - MANDAR 16, Turkish 15,
Tagalog 13, Thai 13, Telugu 12, Macedonian 12, UNDEFINED 12, ARABIC 11, SOMALI 11, Albanian 10, Polish 10,
SIGN LANGUAGE 8, NEPALI 7, CHINESE - CANTON 7, Kinyarwanda 6, Igbo 6, German 5, Malayalam 5, RUSSIAN 5, Romanian 5,
Marathi 5, Croatian 4, FRENCH 4, Kurdish 4, Hebrew 4, Tamil 4, Lingala 4, Dutch 3, Italian 3, Hungarian 3,
Indonesian 2, SWAHILI 2, ITALIAN 2, Sinhala 2, PORTUGUESE 2, Armenian 2, Georgian 2, TURKISH 2, Bosnian 1,
Yoruba 1, CAMBODIAN 1, TELUGU 1, Serbian 1, Ewe 1, BULGARIAN 1, VIETNAMESE 1, JAPANESE 1, AMHARIC 1, HINDI 1,
Czech 1, WOLOF 1, CREOLE - FRENCH 1, KOREAN 1, URDU 1, CHINESE - TAIWAN 1, Afrikaans 1, AKAN 1, OROMO 1,
TIGRINYA 1, TAGALOG 1, Irish 1, NA 1, GUJARATI 1.

Rule (spec §5.9): case-insensitive. A value equal (case-insensitively) to an O3 LanguageSpokenAtHome standard value
maps to it; `CHINESE - MANDAR` → Mandarin, `CHINESE - CANTON` → Cantonese, `SIGN LANGUAGE` → Sign Language (when
those O3 values exist; otherwise Other); every other value on this list → Other; UNDEFINED, NA, NULL → NULL. A
value not on this list → NULL, reported as `<other>`. This list is also the map's allowed input list for reporting.

### Target-name keywords (#157, heuristic, unvalidated)

Tokens of `DimPlan.VolumeId` split on non-alphanumerics (and `_`), matched case-insensitively. Rule and evidence:
`docs/specs/2026-12-08-aria-load-157-spine-context.md`.
- brain: `brain`, `cav`, `gtvmet`, `gtvmets`, and the adjacent sequences `gtv`+`met` and `gtv`+`mets`.
- spine, always: `spine`, `vb`, `vert`, `vertebra`, `vertebral`, `sacrum`.
- spine, with context: `C1`-`C7`, `T1`-`T12`, `L1`-`L5`, `S1` count only when the name also holds a context token
  (`ptv`, `gtv`, `ctv`, `itv`, `sbrt`, `pptv`, `pgtv`). A level token alone is not spine.
- veto (whole spine group): organ words (`breast`, `bowel`, `bronch`, `bronchus`, `brachial`, `plexus`, `lung`,
  `lungs`, `kidney`, `kidneys`), MRI and helper words (`post`, `gad`, `flair`, `mr`, `mri`, `tri`, `triangle`, `ring`,
  `opt`, `avoid`) and the sequences `t1`+`c`, `t2`+`c`.
- Context and veto tokens are compared with the name token's trailing digits removed (`PTV1` is `ptv`); a level token
  is not stripped. Brain wins over spine. No match, or a vetoed spine match, is unknown.
- Evidence (counts only, no name): a local StructureId export of 212,992 distinct names (all structures, an upper
  bound for plan targets). The old rule matched 8,515 names as spine; the new map matches 5,512 as spine and 1,348 as
  brain (counted with `scripts/site_keyword_counts.py` and the shipped map). Strongest vetoes among names that had a
  spine trigger (the script's `vetoed` column): `ring` 40, `avoid` 24, `t1`+`c` 18, `mri` 13, `breast` 12,
  `flair` 11. The `gtv`+`mets` sequence matched 3. Check a map edit with `scripts/site_keyword_counts.py`; the DWH
  view of the plan tokens is R36 in `validation_queries_r8.sql`.

### Machines (R14; machine ids are equipment names, not PHI)

TrueBeams `TB_SD_2022`, `TB_SD_2023`, `TB_SD_2060`, `TB_SD_2061`, `TB_SD_5315`, `TB_SD_7694`, `TB_HD_1164`,
`TB_HD_2027`, `TB_HD_2040`, `TB_HD_5820`, `TB_HD_6082`, `TB_HD_6283`, `TrueB1`, `TrueB2`, `STX1`; Siemens Primus
`SBRT`, `MXE`, `Mobetron`; Halcyon/Ethos `HA_ET_2062`; `Gamma Knife`; protons `PB360_TR1`, `PB360_TR2`; HDR
afterloaders `H64A067` (GammaMedPlus iX), `H651517` (Bravos); `Y-90`; placeholder `NA`. These are already in
`src/Resources/delivery_device_map.json` (committed before Phase 2).

## Codebase facts for implementers (from plan review)

- O3 attribute `StringCode`s are prefixed with the key element (`Patient_DateOfBirth`,
  `RTTreatedPlanDetailsXRT_Energy`); `ValueName`s are long ("Date of Birth", "Age At Date of Death", "Course Involves
  ReIrradiation"). Rule 6 keys and maps must use the real names from `O3_20261106_Fixed.json`, not the short spec names.
- DDL goldens (`tests/fixtures/ddl/`) are built from the 2025 schema and are never edited (see their README).
  `tests/test_ddl_golden.py` asserts `actual == golden + allowed delta`; new owned tables extend that allowed delta.
- `tests/test_psql_history.py` (lines ~106 and ~265) expects every table except `o3schemaversion` to have history;
  a non-versioned owned table must be added to that exclusion.
- `_check_psql_ddl_names` in `src/api/workflow.py` lists the owned tables for PSQL name-length checks.
- `tests/test_o3_2026_ddl.py` AC5a pins the 2025→2026 changed-column count and nullability; rule 6 changes it.
- Migration tests pinned by rule 6: `tests/test_migration_script.py` (~491, no `ALTER COLUMN [InvolvesReIrradiation]`),
  `tests/test_migration_mssql.py` (~481 backfill list, test_ac7). The regenerated draft drops the
  `RTTreatedPlan.ReasonForAdaptationOrRevision` backfill; the real decisions file must drop it too.
- `test_line_endings::test_pinned_working_tree_bytes_equal_head_blobs` compares the working tree with HEAD for the
  Fixed JSON/MD: the full suite is green only after task-01 commits them.
- `MSSQLConnection` reads only `.env` files, and `scripts/mssql_integration.sh` fails if a `.env` exists under
  `/work`. Integration tests patch `create_connection` per `ServerToConnect` (as `tests/test_o3_writer_mssql.py`
  does) and call the CLI's `main` in-process.
- `test_installed_entry_point::test_wheel_ships_only_the_runtime_modules` asserts the exact top-level module set.
- JSON under `src/Resources/` is `-text` in `.gitattributes`: write new map files with LF and a trailing newline.
- Windows: point `UV_PROJECT_ENVIRONMENT` at a local-disk venv (numpy DLL load fails on the U: share).

## Decisions log (orchestrator)
- task-01: the criterion "no other migration test changes" missed two tests that pin facts rule 6 changes
  directly: `test_migration_decisions.py` (backfill count 10 -> 9) and `test_migration_diff.py`
  (`InvolvesReirradiation` joins the changed rename candidates). Updated to the new exact values; no test loosened.
  Plan oversight, logged here rather than editing the criterion.
- Task worktrees live under `../worktrees-aria-load/` (`../worktrees/` belongs to another project).

## task-01

Fix rule 6: 21 attributes relaxed to `AllowNullValues: "Yes"` in `tools/fix_o3_schema.py` (`NULLABLE_RELAXATIONS`,
`relax_nullability()`, stat key `r6`); `O3_20261106_Fixed.json/.md` regenerated; both migration fixtures regenerated.

Files changed: `tools/fix_o3_schema.py`, `src/Resources/O3_20261106_Fixed.json`, `src/Resources/O3_20261106_Fixed.md`,
`tests/test_fix_o3_schema.py`, `tests/test_o3_2026_ddl.py`, `tests/test_migration_script.py`,
`tests/test_migration_mssql.py`, `tests/test_migration_decisions.py`, `tests/test_migration_diff.py`, and the two
migration fixtures (new `to.sha256` `7698f097...30a0`; ReasonForAdaptationOrRevision backfill removed from both).

Decisions and gotchas:
- `fix_schema()` and `run()` take an optional `relaxations=` (default: the curated list); synthetic unit tests pass `()`.
- Entries are keyed by (key element StringCode, attribute StringCode, ValueName); 0 or 2+ matches raise `ValueError`.
- DDL column names of coded rule-6 attributes carry the `Id` suffix: SexAtBirthId, VitalStatusId, TechniqueId,
  ModalityId, AdaptationOrRevisionId, DoseDeliveryCategoryId, DeliveryDeviceId. Others are plain (DateOfBirth, Energy ...).
- Two migration tests outside the plan's file list also pinned rule-6 facts and were updated (orchestrator-approved):
  `test_migration_decisions.py` (real draft backfill count 10 -> 9) and `test_migration_diff.py`
  (`test_named_rename_candidates`: InvolvesReirradiation is now also a changed rename candidate, NOT NULL -> NULL).
- `test_migration_script.py`: real script now has `ALTER COLUMN [InvolvesReIrradiation] bit NULL`, 8 (was 9) backfill
  `WITH VALUES`, and drops/re-adds `fk_PatientIdentifierHash_Patient` (Patient is now altered).
- `test_migration_mssql.py` (container tests, not run locally): ReasonForAdaptationOrRevision removed from the backfill list.
- `test_line_endings` passes only once the regenerated Fixed files are committed.

## task-02

Files: `src/sql/owned_tables.py` (`aria_source_key_create`, `ARIA_SOURCE_KEY_CONSTRAINTS`), `src/api/workflow.py`
(`ddl_commands` emits it, `_check_psql_relations` gained `plain_indexes`, `_check_psql_ddl_names` lists
AriaSourceKey and its two constraint names), tests in `test_owned_tables.py`, `test_workflow.py`,
`test_ddl_golden.py`, `test_psql_history.py`, plus one collision test in `test_psql_identifier_length.py`.

- Placement in the DDL: after the DVHIngestSource FK and its `"\n"` separator, immediately before the O3SchemaVersion
  CREATE. So the golden delta is `"\n" + aria_source_key_create(server) + create + insert`. Goldens are untouched.
- One line `CREATE TABLE AriaSourceKey (...);\n`, like `schema_version_create`; the two unique constraints are written
  as `CONSTRAINT <name> UNIQUE (cols)` in both dialects (the dialect's `unique_constraint` takes one column and drops
  the name on PSQL, so it is not used).
- PSQL timestamps are plain `timestamp` (naive), per spec 6.2, not the dialect's `timestamptz`; the loader must
  supply naive UTC values for FirstLoadedAt / LastSeenAt. MSSQL: `datetime2`.
- PostgreSQL builds an index relation per unique constraint, so the constraint names go into the relation
  namespace check (`plain_indexes`).
- `HistoryUser` is `string_type_short(64)` NOT NULL (varchar(64) / text), not the dialect's `history_user_column()`.
- Gotcha: `tests/test_psql_history.py` has a `_PLAIN` set of history-less owned tables; add future ones there.

## task-03

Files: `src/aria_load/__init__.py`, `src/aria_load/maps.py`, `src/Resources/aria_maps/*.json` (12 maps),
`tests/aria_load/__init__.py`, `tests/aria_load/test_maps.py`.

- No spec deviation: every spec output exists in the Fixed schema. Checked: Mandarin, Cantonese and Sign Language
  are `PatientInformation_LanguageSpokenAtHome` values; `Indeterminate` is a `Patient_Race` value; `Not Disclosed` is a
  `Patient_SexAtBirth` value; `Hispanic or Latino` is a `Patient_Ethnicity` value; `IORT` is a Technique and a Dose
  Delivery Category value; `RADPHARM` is a Modality value; `Definitive` and `Palliative` are Course Objective values.
- API: `load_maps(directory=None, device_map_path=None) -> AriaMaps`. `CodedMap.lookup / is_known / report_label /
  allowed_inputs`; `MachineMap.override_for`, `FacilityMap.lookup`, `IcdSiteMap.lookup`,
  `TargetSiteKeywords.classify`, `AriaMaps.palliative_schedules` (Decimal totals), `AriaMaps.delivery_devices` (the
  shared map via `load_delivery_device_map`, no second map). `MapError` (a `ValueError`) names the file only.
- Race: `race.json` carries an `ethnicity_entries` side map (Hispanic -> Hispanic or Latino); `AriaMaps.ethnicity` has
  the same allowed inputs as `race`.
- Site classes (`dx_site`, `icd_site`, `target_site_keywords`) are not O3 values: `dx_site` gives brain, bone, other or
  `unknown` (NA, unresolved: try the next source) and a named site off the list gives `other`. `icd_site` matches
  prefixes with case and dots ignored (so `198.3` and `1983` both match; ICD-9 and ICD-10 do not collide in
  practice). `target_site_keywords.classify` returns `brain`, `spine` or None; the caller treats `spine` as bone.
  `GTV_met` and `GTV_mets` are token sequences (`gtv`, `met` / `mets`); `met` alone does not match. A spine level
  token (`C1`-`S1`) needs a context token (`ptv`, `gtv`, ...) and an excluding token vetoes the spine group (#157).
- `UnmappedCounter.record(map, value)` counts a nonblank value whose lookup is NULL, under the map's spelling when the
  value is on its allowed list (e.g. language `UNDEFINED`, sex `Other`, race `Hispanic`), else under `<other>`.
  Explicitly-NULL mappings are therefore counted too (they are NULL outcomes the §5.4 / run report wants to show).
- Packaging: `src/aria_load` is not yet in `only-include` in `pyproject.toml` (the spec's packaging item belongs to the
  CLI task); the installed wheel does not ship it until then. `src/Resources` already ships `aria_maps/`.

## review-1 (wave 1: task-01..03)
- Fixed in f2abcfe: B1 PSQL integration history count (AriaSourceKey is plain); W1 dx_site labels are `Brain` and
  `Nervous System (Misc)` (R16), `Other Sites` -> unknown; W2 rule-6 manifest reasons.
- Deferred (file as `hardening` at PR time): W3 maps.py public API docstrings lack NumPy `Parameters`/`Returns`
  with types; N1 `AriaMaps.ethnicity` accepts every race label as an allowed input though only Hispanic maps, so
  callers must NOT pass ethnicity to `UnmappedCounter.record` (record race only); N3 target keywords `T1`-`T12` /
  `C1`-`C7` also match stage suffixes such as `PTV_T1`, `GTVmet` without separator misses brain (#157).
- Container tests (PSQL/MSSQL DDL loads with AriaSourceKey, test_migration_mssql backfill list) were not run
  locally; run the `integration` label on the PR.

## task-04

Files: `src/aria_load/models.py`, `src/aria_load/rules.py`, `tests/aria_load/test_rules.py`.

### models.py (frozen dataclasses, snake_case DWH names, no behavior)
`PatientRecord`, `CourseRecord`, `PlanRecord`, `TreatmentRecord` (one raw `FactTreatmentHistory` row),
`BrachyRecord`, `BillingDay(service_date, stereotactic_codes: frozenset, has_any_charge)` and
`PatientBundle(patient, courses, plans, treatment_records, brachy_records, billing_days)` with `plans_of(course)`,
`records_of(plan)`, `brachy_of(plan)`. Required fields are the keys (`dim_patient_id`, `ctr_patient_ser`,
`patient_id`, `ctr_course_ser`, `course_id`, `ctr_plan_setup_ser`, `ctr_course_ser`, `plan_setup_id`,
`ctr_plan_setup_ser` on records); everything else defaults to None. Beyond the criterion list: `PlanRecord` also
carries `planned_machine_hospital_name` (the §5.3 plan fallback needs the hospital), `TreatmentRecord` carries both
`dim_actual_machine_id` (grouping key) and `actual_machine_id` (the `MachineId` name that the maps key on).
There is no separate diagnosis record: the primary ICD code and scheme live on `CourseRecord`.

### rules.py (pure, no I/O, no logging)
- Rounding: ROUND_HALF_UP everywhere (ages 4 places, dose per fraction 0.01, schedule dose 0.01, proton ends 0.1).
  Doses may be Decimal, int or float (float via repr).
- Record filters: `is_delivered`, `delivered_records`, `treatment_records` (case-insensitive status / type),
  `first_delivered`. Rules that take `records` take every history row of the plan or course and filter themselves.
- `age_years(on, dob)`, `date_of_death(patient)`, `age_at_death(patient)`.
- `count_sessions(records)`: delivered records (port film and setup included, per §5.3 "delivered records"), gap > 2 h.
- `treating_machine(records) -> TreatingMachine(dim_machine_id, machine_id, hospital_name) | None`: treatment
  records only; placeholder = blank or `NA` (`is_placeholder_machine`); counts by `DimActualMachineID`; tie goes to the
  machine whose first record is earliest.
- `course_facility(records, plans, maps) -> FacilityResult(hospital_name, facility, source)`: source `delivered`
  (earliest delivered record with a real machine, any delivery type), `plan` (first plan by serial with a real planned
  machine and a hospital), `none`. `facility` is None for a hospital not on `facilities.json` (name kept).
- `classify_plan(plan, records, maps) -> "ebrt" | "brachy" | "radpharm"`; `course_objective(intent, ebrt_plans, maps)
  -> ObjectiveResult(value, source: intent | schedule | none)`.
- `plan_modality(plan, records, brachy_records, maps)`, `brachy_energy(brachy_records)`, `xrt_energy(plan, records,
  maps)`, `xrt_technique(plan, records, maps)`, `brachy_technique(plan, maps)`.
- `resolve_site(course, plan, maps) -> SiteResult(site_class, source)`; `dose_delivery_category(plan, course, records,
  billing_days, maps) -> DoseCategoryResult(category, path, site_unknown)`, path in excluded, machine_override,
  stereotactic, site_unknown, fractionation, unclassified. Callers count `site_unknown` for the report.
- `n_fractions_delivered(plan, records)`, `vital_status(patient)`, `has_been_on_clinical_trial(patient) -> 1 | None`.

### Decisions on spec ambiguities
- RADPHARM is tested before Brachy in `classify_plan` (override first, as in the §5.5 modality order), so a Brachy-typed
  plan on Y-90 is RADPHARM: no category, no details row.
- Energy: `FFF` is appended directly (`6XFFF`). `EnergyMode` is split on `, ; / |` into parts; a part names an energy
  with a whole token `6`, `6X`, `6MV` or `6MeV`; an FFF part naming no energy applies to every photon energy; `16X-FFF`
  does not give `6X` FFF. A single proton energy prints as `70 MeV` (orchestrator fix ddae0ac; was `70-70 MeV`).
  Electrons with FFF in EnergyMode get no FFF. Energies <= 0 or NULL are ignored; unknown radiation types are ignored.
- Stereotactic "no billing that day" means no `BillingDay` on the plan's delivered days with `has_any_charge` or a
  stereotactic code. A charge on a non-delivered day is ignored. Gamma Knife is recognised by `MachineId`
  (`Gamma Knife`, case-insensitive); with the shipped `machines.json` the category override (rule 1) fires first, so
  the gamma-knife branches of rule 2 only act if that override is removed.
- Stereotactic with unknown site returns category None with `site_unknown`; it does not fall through to fractionation.
- The fraction window and the dose per fraction both use the planned `NoFractions`, not `NoFractionsTreated`.
- Facility: if the earliest real-machine record's machine has no hospital name, the plan fallback is used (a later
  record is not tried).
- `icd_site` ignores `primary_icd_scheme` (prefix match only, as task-03 documented).

### Gotchas
- `treating_machine` and every machine-dependent rule need the plan's own records only; pass a course's records to
  `course_facility` and `count_sessions` but a plan's records to the rest.
- Only treatment records feed machine, modality, energy, technique and fraction count; delivered records (port film
  included) feed sessions, first-delivered date, facility and the billing days.

## review-2 (task-04)
- No BLOCKING. Fixed: W1 `BillingDay.service_date` is coerced to a date (a datetime silently matched no plan day,
  turning billed SBRT into a fractionation band; test added); N4 a plan with no delivered records is never
  stereotactic; W2 `PlanRecord.ctr_prescription_ser` added now (task-05 reads it; 5.8 uses it); N7 findings text.
- W3 settled by R14: the DWH placeholder machine row has `MachineId` `NA`, which rules treat as placeholder.
- Deferred, need DWH value checks (validation queries in the next aria-load run; file as `hardening`):
  N1 EnergyMode spellings (space-separated lists, `6FFF`); N2 `SourceIsotopeName` spellings (`Iridium-192`?);
  N5 Y-90 records' TreatmentDeliveryType (RADPHARM detection uses treatment records only); N3 DOB after the record
  date gives a negative age; N6 spec wording of the facility fallback (hospital of the planned machine).
- Task-05 implementer: the reader must fill `BillingDay` per calendar day; datetimes are accepted.

## task-05

Files: `src/aria_load/queries.py`, `src/aria_load/dwh_reader.py`, `tests/aria_load/test_dwh_reader.py`. `models.py` is
unchanged (no field was missing).

### Public API
- `queries.DWH_COLUMNS: dict[str, tuple[str, ...]]`: every DWH table -> columns the reader touches (select list, joins,
  filters), 19 tables. A test checks it against the SQL text in both directions (alias.Column references resolved
  through the fixed alias table) and against `docs/resources/schema_columns.csv`. Task-09 generates the fixture
  schema from it.
- `queries.cohort_query(limit, ids, mrns, since_cutoff) -> (sql, params)` and one builder per chunk read:
  `patients_query(n)`, `courses_query(n)`, `plans_query(n)`, `treatment_records_query(n)`, `brachy_records_query(n)`,
  `billing_query(n)`, `machines_query(n)` (n = number of `?` markers in the IN list).
- `dwh_reader.DwhReader(connection, chunk_size=1000)` (connection = anything with `cursor()`; a cursor is opened and
  closed per statement):
  - `select_cohort(*, limit=None, since=None, mrns=None) -> Cohort(dim_patient_ids: tuple[int, ...], unknown_mrn_count)`
  - `read_bundles(dim_patient_ids) -> Iterator[PatientBundle]` (one chunk at a time, in id order)
  - `DwhReadError(RuntimeError)`; `normalize_mrns`, `since_cutoff`, `MAX_CHUNK_SIZE = 2000`, `MAX_PARAMETERS = 2100`.

### Predicates used (exact text lives in `queries.py`)
- Cohort: `DimPatient p` with `ISNULL(IsMOTestPatient, 0) <> 1`, `PatientId` not null / not blank / not `NA`,
  `EXISTS FactPatient fp ON fp.DimPatientID = p.DimPatientID AND fp.MOROIndicator = 'RO'`, and `EXISTS` a course
  (`CourseId <> 'NA'`) with a plan (`PlanSetupId <> 'NA'`) that is a treated plan. `ORDER BY p.DimPatientID`.
  Patient-level tables are joined on `DimPatientID` only; `ctrPatientSer` is selected, never joined.
- Delivered record: `th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')`.
- Treated plan: `ISNULL(PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')`, not placeholder, and
  `EXISTS` a delivered `FactTreatmentHistory` row of the plan. Brachy rows: `pl.TreatmentType = 'Brachy'` plus the treated plan.
- Treatment records read: delivered rows only (port-film and setup included: sessions, first date and facility need them;
  `rules.treatment_records` still filters to TREATMENT / CONTINUATION). Ordered by plan, time, row id.
- Billing: `FactActivityBilling fab LEFT JOIN DimProcedureCode pc`, code = `COALESCE(NULLIF(LTRIM(RTRIM(ProcedureCode)),
  ''), LTRIM(RTRIM(ProcedureBillingCode)))` (fallback only when `ProcedureCode` is blank), one row per
  (`DimPatientID`, `CAST(FromDateOfService AS date)`, stereotactic code or NULL). The reader folds those into one
  `BillingDay` per patient and calendar day with `has_any_charge=True` and the day's stereotactic codes. All days are
  read, not only plan days.
- Machine hospital: `DimMachine.ctrResourceSer -> DimResource.ctrResourceSer`, `DimResourceDepartmentHospital.DimResourceID
  = DimResource.DimResourceID`, `DimHospitalDepartment.DimHospitalDepartmentID`; `MIN(HospitalName)` per machine.
  Read once per distinct machine key (cache across chunks), keyed by `DimMachineID`.
- Planned machine (`PlanRecord.planned_machine_id` / hospital): `MIN(FactTreatmentHistory.DimPlanMachineID)` over the plan's
  delivered rows whose machine is a real one (`MachineId` not blank / `NA`). `PlanRecord.ctr_prescription_ser` =
  `MIN(ctrPrescriptionSer)` over the plan's delivered rows.
- Demographics: gender and race labels via `DimLookup.LookupDescriptionENU` on the RO `FactPatient` row; postal code via
  that row's `DimLocationID`. Course intent via `DimCourse.DimLookupID_TreatmentIntentType`; site via `DimCourse.DimDxSiteID`
  -> `DimDxSite.SiteDescENU`; primary ICD code and scheme from `OUTER APPLY (TOP 1 ... FactCourseDiagnosis cd, IsPrimary = 1
  ORDER BY FactCourseDiagnosisID)`, so a course never fans out.
- `--since DATE`: cutoff = midnight of DATE minus 7 days, passed as a datetime parameter three times: a delivered
  record of a treated plan `>=` cutoff, `DimPatient.HstryDateTime >=`, a treated `DimPlan.HstryDateTime >=`.
- `--limit N`: `SELECT TOP (?) ... ORDER BY DimPatientID`.
- `--mrn-file`: MRNs are stripped, blanks dropped, de-duplicated case-insensitively, and sent as `PatientId IN (?, ...)`
  chunks (never returned). Unknown = distinct requested MRNs minus distinct matched `DimPatientID`s, so it does not depend on
  Python-side string comparison and never needs the MRN back. With `--since` the MRN stage runs without the window (so
  "unknown" means "no cohort patient"), then a second stage filters the ids by the window; `--limit` slices the ascending ids last.

### Decisions on spec ambiguities
- `DimCourse` has no `HstryDateTime` column in `schema_columns.csv`, so the spec's "or `DimCourse` rows" part of
  `--since` cannot be applied. The window uses `DimPatient` and treated `DimPlan` `HstryDateTime` plus delivered dates;
  a new course implies a plan or delivered record in the window anyway. `CourseRecord.hstry_datetime` is left None.
- Placeholder rows are identified by natural id `NA` (`PatientId`, `CourseId`, `PlanSetupId`), the way R14/R21 identify the
  placeholder machine and course. They have no delivered records, so the filters are defense in depth; confirm in the manual
  dry run that the cohort count matches section 3 (about 35.6k patients).
- Fixed spec constants (`'RO'`, `'Brachy'`, statuses, intents, stereotactic codes) are SQL literals; only values that vary
  by input are `?` parameters (the criterion's "no DWH value is formatted into SQL" holds, a test checks it).
- A patient without an RO `DimPatient` row is skipped by `read_bundles`; duplicate RO `FactPatient` rows keep the first.
- Text columns that are blank-only become None (`death_cause`, `postal_code`, labels); non-blank text is untouched.
  Floats from the driver go to `Decimal` through `repr` (as `rules._dec`).
- A driver error becomes `DwhReadError("DWH query failed: <fixed query name> (<ExceptionClassName>)")`, raised outside the
  `except` block (no `__cause__`/`__context__`). Statements over 2,100 parameters raise `ValueError` before running.

### Gotchas
- The SQL is T-SQL (`TOP (?)`, `OUTER APPLY`) and was not run against SQL Server here; task-09's container run is its first execution.
- `ctr_prescription_ser` may be the DWH placeholder prescription's serial (not filtered); the Prescription/Phase stage must
  treat it like the other `NA` rows.
- `FactTreatmentHistory` has no `ctrPlanSetupSer`; records and plans are joined through `DimPlanID -> DimPlan.ctrPlanSetupSer`.
  `DimPlan` has no patient or machine column: the patient comes from `DimCourse.DimPatientID`, the planned machine from the history rows.
- All treatment-record rows of a chunk are in memory at once (about 150 delivered rows per plan); lower `chunk_size` if needed.

## review-3 (task-05)
- No BLOCKING. Fixed: W1 the primary ICD ignores blank and `NA` (placeholder) codes, which had resolved to a
  "known other" site and skipped the target-name source; W2 credited or deleted charges are ignored (a reversed
  stereotactic charge made a plan stereotactic and any voided row blocked the no-billing fallback); N5 parameter
  guard is `>=`.
- Accepted: W4 `DWH_COLUMNS` is hand-written next to the SQL and a test checks both directions (same guarantee
  as building from it); N1 `DimCourse` has no `HstryDateTime`, so `--since` uses patient/plan history and delivery
  dates (spec amended); N4 planned machine is `MIN(DimPlanMachineID)` over real machines.
- Deferred to data checks in `validation_queries_r7.sql` (R24–R29): W1 primary-diagnosis status / multiple
  primaries (R27); W3 prescription placeholder serial (R29; stage 5.8 must exclude it); N2 placeholders by natural
  id `NA` (dry-run counts confirm); N3 how often the no-billing fallback can fire; energy, isotope and Y-90 spellings
  from review-2 (R24–R26); credited stereotactic charges (R28).

## task-06

Files: `src/aria_load/rows.py`, `tests/aria_load/test_rows.py`, `tests/aria_load/test_required_columns.py`.
`models.py`, `rules.py`, `maps.py` are unchanged.

### Public API (`aria_load.rows`)
- `RowSchema(model, *, phi_allowed=True, sql_server_type=MSSQL)`: build once per run from the `O3DataModel`. Reads the
  `ColumnSpec`s from `KeyElementTableCreator(...).columns` after `sql_table()` (the objects that render the DDL).
  `column(table, string_code)` (= `column_name_for`), `parent_column(table, parent_table)` (= `ChildRelationshipToColumn`),
  `identity_column(table)` (first token of the generator's identity text, `<Table>Id`), `specs(table)`,
  `required_columns(table)` (NOT NULL, no DEFAULT, not the parent FK).
- Builders: `build_bundle_rows(bundle, maps, schema, *, patids="Aria") -> tuple[O3Row, ...]` (parents first) and the
  single-row builders `build_patient_row`, `build_patient_information_row`, `build_course_row`, `build_plan_row`,
  `build_plan_details_row` (None for RADPHARM), `build_target_dose_row` (None unless EBRT with VolumeId and dose).
- `required_column_gaps(schema, sources=None) -> [(table, column)]` (static, the 7.2 unit test and `--dry-run`) and
  `missing_required_values(row, schema) -> tuple[column names]` (run time: the writer refuses with
  `required value missing: <Table>.<Column>` for the first one).
- Constants: table names (`PATIENT`, `PATIENT_INFORMATION`, `COURSE`, `PLAN`, `XRT_DETAILS`, `BRACHY_DETAILS`,
  `TARGET_DOSE`), `WRITTEN_TABLES`, `TABLE_COLUMNS` (string codes the loader sets per table, owned vs shared),
  `NON_NULL_SOURCES`, `HISTORY_USER`, `DEFAULT_PATIDS`.

### Row data contract for task-07 (also the `rows.py` module docstring)
`O3Row(table, natural_key, natural_scope, source_table, source_key, patient_source_key, owned, shared, parent,
parent_column, history_user, facts, unmapped)`; `row.ref = RowRef(table, source_key)`.
- `owned`: DDL column name -> value for every loader-owned column of spec 5, NULLs included (a NULL is the loader's
  value, so a changed source becomes an UPDATE to NULL). Nothing else is ever set. Never contains the parent FK, the
  identity, `HistoryUser`, or the ingest-owned plan columns. Includes the always-NULL listed columns
  (`InvolvesReIrradiation`, `AdaptationOrRevisionId`, `ReasonForAdaptationOrRevision`, `IMRTLeafMotionId`, brachy
  `DeliveryDeviceId`).
- `shared`: `RTTreatedPlan.PatientPositionId` and `RTTreatedPlanDetailsXRT.DeliveryDeviceId` only (spec 7.4), disjoint
  from `owned`; `{}` elsewhere. The writer applies the 7.4 rule and stores the written values in `SharedValues`.
- Values are `str` (coded columns hold the O3 value name), `int` (bit columns 0/1), `Decimal` (ages 4 places, dose as
  read), `datetime.date` (all date/datetime2 columns, including `DateOfDeath`) or `None`.
- `parent` / `parent_column`: the writer sets the parent FK column from the resolved O3 id of the row `parent` names
  (`RowRef` = an earlier row's `ref` in the same bundle). Patient has none. Details and target dose rows share the
  plan's serial as `source_key` (the sidecar key includes the O3 table, so they do not collide).
- `natural_key` (column -> value, subset of `owned`) + `natural_scope`: `root` (Patient: MRN alone), `parent` (parent id
  plus `natural_key`: RTCourse Name; PatientInformation and the two details tables have an empty `natural_key`, i.e.
  the parent's only row; target dose VolumeName), `patient_checked` (RTTreatedPlan: DicomPlanUID alone, then check the
  course's patient). A `None` natural key value (blank name, no PlanUID) cannot adopt: sidecar or INSERT only.
- `history_user` = `py-o3 load-aria`: the builders carry it; the writer binds it to `HistoryUser` on INSERT and every
  UPDATE (not in `owned`, not compared). Decision: it stays out of `owned` so "no other column is set" holds and the
  compare step never sees it.
- `facts` (`objective_source` intent|schedule|none, `facility_source` delivered|plan|none, `plan_class`,
  `dose_category_path`, `site_unknown`) and `unmapped` (`(map name, label, count)`) are per row. The runner adds them
  to the report only for a patient it commits. `unmapped` covers sex, race (never `ethnicity`, review-1 N1), language,
  course_intent, xrt_technique, brachy_technique, plus `patient_position` and `delivery_device` as `<other>` (those two
  are not `CodedMap`s; an unmapped device is only counted when the plan has a real treating machine, so ProBeam and
  the HDR afterloaders show up as `delivery_device <other>`, as intended-NULL noise).
- Order of `build_bundle_rows`: Patient, PatientInformation, then per course RTCourse followed per plan by
  RTTreatedPlan, details, target dose. A plan whose course is not in the bundle raises `ValueError` (no value in the
  message).

### Decisions on spec ambiguities
- "Name fallbacks" (criterion): the spec invents no placeholder (spec 2, NOT NULL gaps), so there is no made-up name.
  Names are the DWH text unchanged when it has a non-blank character, else None: RTCourse.Name is nullable (a blank name
  is a NULL natural key), RTTreatedPlan.Name and MRN are NOT NULL, so a blank one reaches `missing_required_values` and
  the writer's refusal. The only real fallback is `PatIDS` (blank or None gives `Aria`).
- Text is stored exactly as read (no strip of MRN or names), so adoption by natural key compares what ingest-dicom
  compares.
- Proton unit: `CGE` when `TreatmentType` is Proton (case-insensitive) or the plan modality is Proton; the criterion says
  "proton plans" without defining them.
- A target dose with `PrimaryRefPointPlanned` 0 is still written (the spec says "present"); only None skips it.
- Course `DateOfRecord` / `AgeAtRecord` / `NSessionsInCourse` use all delivered records of all the course's plans
  (`rules.first_delivered`, `rules.count_sessions`); the objective uses only plans `classify_plan` calls EBRT.
- Facility name is kept when the hospital is not on `facilities.json` (postal code and address NULL), as in task-04.
- A Hispanic race label is counted under `race <Hispanic>` in `unmapped` (race.json maps it to NULL, task-03).
- `Patient.AnonPatID` and `CauseOfDeathAttribution` are not set (not in spec 5.1).
- NOT NULL columns with a DEFAULT are treated as satisfied by the DB (none exist on the written tables today).

### Required-column check (7.2)
`NON_NULL_SOURCES` lists the attributes the builders always fill: Patient MRN, PatIDS; PatientInformation DateOfRecord;
RTCourse DateOfRecord, NSessionsInCourse; RTTreatedPlan Name, NFractionsDelivered and the three Is* flags; target dose
VolumeName, VolumeDose, DoseUnit. `test_required_columns.py` builds the specs from `O3DataModel` (same objects as the
DDL; a test renders them and finds the text in `create_tables`), asserts no gap, and for each of the 19 rule-6
relaxations on written tables reverts it in the JSON (`AllowNullValues` back to No, `O3DataModel.from_dict`) and expects
exactly that `(table, column)` gap. The two RTPhase relaxations are irrelevant to stage 1 and tested as such.

### Gotchas
- O3 string codes are not always the obvious concatenation: `RTTreatedPlan_DicomPlan_UID` (underscore before UID), so the
  DDL column is `DicomPlanUID`. Always resolve through `RowSchema.column`; `rows.py` holds only string codes, and
  `test_rows_py_hard_codes_no_column_name` scans its string literals against every column and identity name.
- Dataclass `O3Row` holds dicts, so it is equal-comparable but not hashable; use `row.ref` (hashable) as a key.
- `RowSchema` defaults to the MSSQL dialect and `phi_allowed=True` (MRN, PatIDS NOT NULL). PostgreSQL identifiers could
  be shortened by the PSQL dialect; the loader only writes MSSQL.

## review-4 (task-06)
- No BLOCKING. Fixed: W1 a test asserts clean and unclean models give identical specs for the written tables
  (the loader targets `--clean` DDL); N1 DDL comparison is by exact column line, not substring.
- Rules for task-07 (writer): N6 a shared column is never written with None (an unmapped orientation or machine
  must not overwrite ingest-dicom's value); `HistoryUser` is resolved from the table's ColumnSpecs, not typed.
- Rule for task-08: build `O3DataModel(..., clean=True)` (the CLI DDL is built `--clean`).
- Deferred (`hardening`): N2 `required_columns` excludes every parent FK and NOT NULL-with-DEFAULT columns;
  N4 unmapped technique/intent are counted even when an override or the schedule fallback filled the column;
  N3 AST scan sees exact literals only.
- Data check: N5 `TreatmentOrientation` spellings (R30 in validation_queries_r7.sql); if they are not DICOM codes,
  every PatientPositionId is NULL.
- For the user (spec-level): N7 proton plans get `RTTreatedPlanDetailsXRT` per spec §5.6 although O3 has
  `RTTreatedPlanDetailsHadrons`; PatientInformation.AgeAtRecord is left NULL per §5.2. N8 no name fallbacks are
  invented (spec §2); blank MRN / plan name refuses the patient.

## task-07

Files: `src/aria_load/o3_writer.py`, `tests/aria_load/test_o3_writer.py` (76 tests, scripted fake connection/cursor that
records SQL + params; no database). `rows.py` is unchanged.

### Writer API for task-08 (`aria_load.o3_writer`)
- `O3Writer(connection, schema, run_start, *, dialect=None)`: `connection` is a DB-API connection with autocommit off
  (`ValueError` if `connection.autocommit is True`); `schema` is the run's `RowSchema`; `run_start` is a **naive UTC**
  datetime (`ValueError` when tz-aware), written as `LastSeenAt` (and `FirstLoadedAt` on insert) of every sidecar row.
  The writer never opens or closes the connection. MSSQL only (`OUTPUT INSERTED`).
- `write_patient(rows) -> PatientResult(committed, reason, refused_table, skips)`: `rows` = `build_bundle_rows(...)`.
  `skips` is `((table, 'details type conflict'), ...)` of a committed patient. Refusal reasons are the exact 7.5 strings:
  `ambiguous existing row: <Table>`, `plan belongs to another patient`, `required value missing: <Table>.<Column>`,
  `database error: <ExceptionClassName>`. Constants: `REFUSAL_*`, `SKIP_DETAILS_CONFLICT` (not `REASON_*`, which `test_docs_commands` scans for the ingest README).
- `writer.counts: dict[table, TableCounts]` (`inserted, adopted, updated, unchanged, skipped, refused`; `TableCounts.add`).
  Merged only for a committed patient; a refused patient adds one `refused` to the table that caused it. Task-08 should
  add `row.facts`/`row.unmapped` to the run report only when `result.committed`.
- `O3ConnectionLost(error_class)`: raised after a rollback when the error is `pyodbc.OperationalError`/`InterfaceError`,
  any `pyodbc.Error` whose SQLSTATE starts with `08`, a `closed connection` message, or `connection.closed is True`.
  `str(exc)` is the class name; raised `from None`. The CLI maps it to exit 1. Any non-pyodbc exception is rolled back and
  re-raised unchanged (a programming error, e.g. the `ValueError` for a parent that is not an earlier row), so the
  caller must not print its message.
- Other constants: `SIDECAR_TABLE`, `SIDECAR_IDENTITY`, `SIDECAR_COLUMNS` (pinned against `aria_source_key_create`).

### Decisions on spec ambiguities
- Counts: `inserted`, `updated`, `unchanged` are exclusive outcomes of a written row; `adopted` is an additional tally
  of rows resolved by natural key (each also lands in `updated` or `unchanged`). `skipped`/`refused` are separate.
- A natural-key candidate already claimed by another sidecar row is never adopted: `Patient` (MRN) and `RTTreatedPlan`
  (UID) refuse with `ambiguous existing row`; a parent-scope row (two courses with the same Name) ignores the claimed
  row and inserts a new one. Without this rule the second row would hit `UQ_AriaSourceKey_O3Row` and the patient would
  be refused as a generic database error on every run.
- A stale sidecar row (its O3 row was deleted) is re-resolved (adopt or insert) and re-pointed with an UPDATE; no new
  sidecar row.
- Details type conflict is checked only when the plan has no row yet in the row's own details table; a sidecar-owned
  details row is updated normally. A child of a skipped row is skipped with the same reason (no child exists today).
- Required-value check runs for the whole patient before the first statement, then rolls back (so every refusal ends in
  `rollback`). `missing_required_values` is the `rows.py` function, unchanged.
- INSERT omits None values (NULL is the default) and never writes a None shared column; UPDATE sets None owned columns
  to NULL. Shared columns (7.4): written only when the current value is NULL or equals `SharedValues[col]`, never with
  None; `SharedValues` stores the value actually written (kept as it was when the write was refused); the column is
  NULL when no shared value was ever written. Malformed SharedValues JSON counts as empty.
- Adopting a plan by UID checks only the course's patient; the plan's `RTCourseId` is not re-pointed at the course row
  of the bundle (the parent FK is never updated).
- `HistoryUser` is not a `ColumnSpec` (the table generator appends it as text), so its name comes from
  `dialect.history_user_column()` (the DDL's own text); the value is `row.history_user`.
- A `pyodbc.Error` that is not connection-level refuses the patient as `database error: <ClassName>` (also when it
  comes from `commit`).

### Gotchas
- Compare normalisation reads the `ColumnSpec.sql_type`: `decimal(p,s)` quantizes at scale `s` (half-even, wide context),
  `date*` compares as dates, `bit`/`int` as `int` (pyodbc returns `bool` for bit), everything else exactly (SQL Server's
  default collation compares `=` case-insensitively in WHERE, but the compare step is exact, so a case-only change updates).
- pyodbc binds `str` as nvarchar, so free text is Unicode on the wire; `varchar(max)` storage can still be lossy.
- `aria_load` is not yet in `pyproject.toml` `only-include` (nor in `test_installed_entry_point`'s module set); whichever
  task adds the CLI (`load-aria`) must add it.
- The adopt query shape: `SELECT t.<id>, s.AriaSourceKeyId [, c.<PatientId>] FROM <T> t [JOIN <Course> c ...] LEFT JOIN
  AriaSourceKey s ON s.O3Table = ? AND s.O3RowId = t.<id> WHERE ...`; string `=` follows the database collation.

## review-5 (task-07)
- Fixed: B1 non-ASCII text in `varchar(max)` columns is compared (and natural keys matched) in its stored form,
  converted once by the server (`SELECT CONVERT(varchar(max), ?)`, cached); before, every run re-UPDATEd those rows and
  added a temporal history row each time. W1 sidecar key parameters are `CAST(? AS varchar(64))` so the unique
  index is used (pyodbc binds str as nvarchar). W2 a plan adopted by UID under another course of the patient
  refuses the patient: `plan belongs to another course` (spec 7.5). W3 a failed rollback raises `O3ConnectionLost`
  and the writer latches: later `write_patient` calls raise without touching the database. N1 Decimal compare
  rounds half away from zero like SQL Server. N2 `cursor()` is inside the handler. N3 empty rows are a no-op.
- For task-08 (runner): non-pyodbc exceptions from `write_patient` are re-raised unchanged; print/log the class
  name only, never the message or traceback (a ValueError message can carry a value). A skipped details row's
  sidecar `LastSeenAt` is not refreshed: exclude skipped rows from the orphan count or report them separately.
- Deferred (`hardening`): N4 shared value equal on adoption is not recorded in SharedValues; N5 a plan whose class
  flips EBRT↔brachy is a details conflict every run, two Aria plans with one PlanUID refuse the patient every run;
  no stateful second-run idempotence test in unit tests (task-09 integration covers it).

## task-08

Files: `src/aria_load/preflight.py`, `runner.py`, `report.py`, `cli.py`; `src/cli.py` (`load-aria` dispatch);
`pyproject.toml` (`src/aria_load` in `only-include`); `tests/aria_load/test_preflight.py`, `test_runner.py`,
`test_cli.py`, `aria_fakes.py` (shared mocked connections, reader and writer); `tests/test_cli.py`;
`tests/test_installed_entry_point.py` (`load-aria --help`, `aria_load` in the top-level set).

### CLI surface for task-09 / task-10
- `py-o3 load-aria [--mrn-file PATH] [--limit N] [--since YYYY-MM-DD] [--dry-run] [--report PATH]
  [--private-report PATH] [--patids TEXT] [--yes]`. `--limit` is an int >= 1, `--since` must match `YYYY-MM-DD`
  exactly; any argparse error prints `Error: invalid arguments (see --help)` (exit 2) without echoing the argument.
- Exit codes: 0 completed (refusals counted), 1 aborted mid-run or unexpected error, 2 usage / preflight / cohort
  selection failure / confirmation not given. Nothing is written on 2.
- Entry points: `aria_load.cli.main(argv)` (argv after `load-aria`); `aria_load.preflight.run_preflight(dry_run=...)`;
  `aria_load.runner.run_load(reader, writer, maps, schema, cohort, dry_run=, full_run=, run_start=, ...)`;
  `aria_load.report.LoadReport` (`to_dict`, `summary_lines`), `write_report`, `write_private_report`.
- Integration tests patch `MSSQLConnection.create_connection` per `ServerToConnect` (it is resolved at call time in
  `preflight`) and call `aria_load.cli.main` in-process, as `test_o3_writer_mssql.py` does. The preflight needs the
  O3 database built from the packaged Fixed schema with `--phi-allowed` and the DDL's `O3SchemaVersion` row
  (`BuildFlags` containing `phi_allowed`), plus `AriaSourceKey`.
- Flow: option checks (`--mrn-file`, `--report` folder) -> `--private-report` claimed via `open_private(truncate=False)`
  -> preflight -> `DwhReader.select_cohort` -> header -> confirmation -> run -> summary -> `--report` / private report.
  The reports are written even when the run aborted (counts so far).
- `--report` JSON: `schema_version`, `mode` (`write` | `dry-run`), `full_run`, `cohort_size`, `unknown_mrns`,
  `patients {read, committed, refused}`, `tables {<Table>: {inserted, adopted, updated, unchanged, skipped,
  refused}}`, `refusals {<fixed reason>: n}`, `unmapped [{map, label, count}]`, `objectives {intent, schedule, none}`,
  `stereotactic_unknown_site`, `plan_classes`, `dose_category_paths`, `facility_sources`, `orphans {<Table>: n} | null`,
  `aborted` (fixed text or null). A dry run counts every row as `inserted` (would-insert).
- `--private-report` is CSV (`mrn,reason`, LF), one line per refused patient.

### Decisions on spec ambiguities
- **Dry run and the clock:** with no O3 connection `run_start` is the local UTC clock (naive); it is unused (no
  writes, no orphan count). Header target line reads `none (dry run: no O3 connection)`; the O3 `.env` keys are not read.
- **Confirmation:** asked only when writing (a dry run writes nothing). A decline, end of input, no TTY without
  `--yes` all exit 2 and write nothing; the header is printed first so the target is visible.
- **Cohort selection failure** (`DwhReadError` before the run) exits 2 (the run never started); `DwhReadError` while
  reading bundles exits 1 (spec: mid-run).
- **Unexpected exception while building rows or writing one patient** (not `O3ConnectionLost`): the patient is
  refused as `internal error: <ExceptionClassName>` and the run continues (exit 0, visible in `refusals`); only the
  class name is kept (review-5). `KeyboardInterrupt` aborts the run (`interrupted`, exit 1). An unexpected error
  outside the loop prints `Error: load-aria failed (<ClassName>)` and exits 1.
- **Facts only for committed patients:** `facts`, `unmapped` of a refused patient are dropped. `plan_class` and
  `dose_category_path` are counted from the `RTTreatedPlan` row only (the details and target dose rows repeat them).
- **Orphans (7.6 + review-5):** after a completed full run on a write run, `SELECT O3Table, PatientSourceKey FROM
  AriaSourceKey WHERE LastSeenAt < ?` (run start) is counted in Python, excluding the `PatientSourceKey` of every
  refused patient and every `(O3Table, PatientSourceKey)` of a skipped details entity (their `LastSeenAt` is not
  refreshed). Not counted after an abort, in a dry run or in a partial run; a failure of the query is fatal
  (`orphan count failed (<ClassName>)`, exit 1). The read transaction is rolled back afterwards. Nothing is deleted.
- **Preflight messages** are fixed text. The one that is not literally constant is the map failure, which appends the
  `MapError` message (it names the file only, per `maps.py`); connection failures append the exception class name.
  `PreflightError` is raised outside any `except` block so no driver error is chained.
- **Version check:** newest row = `ORDER BY O3SchemaVersionId DESC`, SHA compared case-insensitively against
  `hashlib.sha256(Path(SCHEMA_FILE).read_bytes())`; `phi_allowed` must be a whole comma-separated token (not a
  substring). `AriaSourceKey` existence is `OBJECT_ID(N'AriaSourceKey', N'U')` (default schema, like the writer).
- `RowSchema` is built from `O3DataModel(<Fixed json>, clean=True)` (review-4); the clean-mode `UserWarning`s are
  silenced there so stderr stays free of schema chatter.
- `--mrn-file` is read as UTF-8 (BOM allowed); non-blank stripped lines are passed to the reader in file order (the
  reader de-duplicates). Unreadable, undecodable, a directory or no non-blank line exits 2 with
  `Error: --mrn-file cannot be read or has no MRNs`.
- `--report` needs an existing folder (checked before connecting, exit 2). A write failure at the end exits 1.

### Gotchas
- The runner never imports `pyodbc` types itself, but `aria_load.o3_writer`, `preflight` and `cli` import `pyodbc`
  at module level; `py-o3 load-aria --help` therefore needs the `pyodbc` package (a hard dependency) but no ODBC driver.
- The Aura connection is a plain pyodbc connection (autocommit off, read-only use); it stays open for the whole run.
- In a dry run `DryRunWriter` stands in for `O3Writer`; both expose `write_patient` and `counts`.
- Test helper `tests/aria_load/aria_fakes.py` is shared by the three new test files; `test_cli.py` imports the
  `bundle` factory from `test_runner.py`, which imports the row factories from `test_rows.py`.

## review-6 (task-08)
- No BLOCKING. Fixed: W1 confirmation needs stdout as well as stdin to be a terminal (with stdout redirected the user
  answered without seeing the target header); N4 Ctrl-C at the prompt is a decline (exit 2); N3 Ctrl-C during the
  orphan count still writes the reports; N6 empty `--report`/`--private-report`, a folder as `--report`, or the same
  path for both exit 2 before any write; N1 `internal error: <Class>` added to spec 7.5 (README: task-10).
- Deferred (`hardening`): N1 exit 1 when every read patient was refused with `internal error`, and per-table refused
  counts miss those patients; N2 abort label `DWH read failed` also used for print/facts errors; N5 skipped-entity
  orphan exclusion is per (table, patient), slightly undercounting; N7 `clean` not checked in BuildFlags (specs are
  identical either way, review-4 test).

## task-10

Files: `README.md`, `CLAUDE.md`, `tests/test_docs_commands.py`.

- README section "Load Aria data into O3" sits before the ingest-dicom section (load-aria runs first). It follows the
  ingest-dicom model: purpose and data flow, PHI requirement, preflight table (fixed messages), options, header and
  confirmation, exit codes, run order and shared columns, refusal table, report contents and orphans, mapping notes
  (plan target dose, delivery map, lossy cause of death, rule-6 nullable columns, coded maps), and the checks before a
  first real load (`validation_queries_r7.sql`, dry run, scratch load twice). The DDL, PostgreSQL history, rule-6
  and environment sections mention `AriaSourceKey` (not system-versioned), the 21 nullable columns and `load-aria`.
- Refusal table uses the code's strings: `database error: <ClassName>` (the spec table says `database error`) and
  `O3 connection lost (<ClassName>)` for the run-stopped row.
- `tests/test_docs_commands.py` gained three tests: `load-aria --help` runs through `src/cli.py` and lists every
  documented option (README options equal the parser's); `--dry-run` is documented but not run (it needs the DWH);
  the README tables name every `REFUSAL_*`/`SKIP_*`/`REFUSAL_INTERNAL`/`ABORT_O3` text and every preflight `MSG_*`
  (so a new reason fails the test until documented).
- CLAUDE.md: `src/aria_load`, `src/Resources/aria_maps`, `AriaSourceKey`, the load-aria command, `tests/aria_load`,
  `docs/resources`. `tools/gen_dwh_fixture_ddl.py` and `tests/fixtures/aria_dwh` (task-09) are not in this branch and
  are left out; add them when task-09 merges.

## task-09

Files: `tools/gen_dwh_fixture_ddl.py`, `tests/fixtures/aria_dwh/dwh_schema.sql` (generated), `tests/fixtures/aria_dwh/seed_synthetic.sql`,
`tests/test_gen_dwh_fixture_ddl.py`, `tests/aria_load/test_queries_columns.py`, `tests/test_aria_load_mssql.py`,
`scripts/mssql_integration.sh` (header, the new file in the one pytest invocation, messages; behaviour otherwise intact).

### Generator and fixture
- `python tools/gen_dwh_fixture_ddl.py [--check] [--csv P] [--out P]`; API `read_columns`, `generate_ddl(columns, wanted)`,
  `build()`, `sql_type`, `VDT_TYPES`, `FixtureDdlError`. Input: the CSV and `aria_load.queries.DWH_COLUMNS` (imported; no SQL
  parsed). Output is one batch with no `GO` (`IF SCHEMA_ID(N'DWH') IS NULL EXEC(N'CREATE SCHEMA DWH')`, then a CREATE TABLE per
  table), so pyodbc and sqlcmd run it the same way. Columns follow `OrdinalPos`; identity columns are `IDENTITY(1,1)`; the PK is
  emitted only when every key column is wanted; no foreign keys; defaults only as `('x')` / `((0))` literals (anything else, an
  unbalanced paren or an unsafe identifier raises). An unknown `VDT_*` or an unsupported base type raises `FixtureDdlError`
  naming the type.
- `VDT_TYPES` has the 22 aliases the subset uses (strings are `nvarchar`, serials `int`, VDT_FLOAT / VDT_ENERGY `float`, dates
  `datetime`). A test requires the table to equal exactly the aliases `DWH_COLUMNS` uses, so a stale entry fails too.
- `NOT NULL` columns without a seed value would break the load, so `test_queries_columns.py` checks the seed against the fixture:
  columns exist, every NOT NULL column is listed and never NULL, `SET IDENTITY_INSERT` brackets exactly the identity tables,
  ids are unique, every fixture table has rows, only SYNTHETIC_ / FAKE_ strings plus a listed vocabulary (machine ids, site and
  intent labels, statuses, procedure codes) appear, MRN / id / UID / cause / postal-code columns are always SYNTHETIC_ or FAKE_.

### Seed scenarios (`seed_synthetic.sql`, header comment lists them)
A EBRT 30 x 2 Gy VMAT (Active record excluded, a MACHINE_QA plan dated before the real treatment, an untreated plan in a second
course, a placeholder `NA` primary diagnosis); B proton 70-100 MeV on PB360_TR1; C HDR Ir-192 brachy, deceased; D BID course
(4 sessions) whose earliest record is on the placeholder machine `NA`; E stereotactic 3 fx, 77373 on a delivered day, site Lung
-> SBRT, plus a credited 77371 that must be ignored; F stereotactic 3 fx, code only in `ProcedureBillingCode` (blank
`ProcedureCode`), `DxSite` NA -> ICD C71.9 -> brain -> SRS; G palliative 10 x 30 Gy, intent `NA`, `PlanIntent` NULL -> Palliative
by schedule. Never loaded: an MO patient with A's `ctrPatientSer`, an RO patient with `IsMOTestPatient = 1`, the placeholder
patient / course / plan (which has a delivered placeholder record). Placeholder `NA` rows exist in every dimension (id 0).

### Container test (`tests/test_aria_load_mssql.py`)
- Builds two databases on the instance (DWH = fixture + seed run as single batches; O3 = `ddl_commands(..., clean=True,
  phi_allowed=True)` executed statement by statement, skipping the bare `"\n"` separator), patches
  `MSSQLConnection.create_connection` per `ServerToConnect` (O3 and Aura), chdirs to a temp folder with no `.env`, and runs
  `aria_load.cli.main(["--yes", "--report", ...])` in-process twice. It does not use the `o3_20261106_mssql` database that the
  script loads with sqlcmd (the test needs a fresh one it can drop). Both databases are dropped at teardown (best effort).
- Asserts: first-run counts and report (7 patients, per-table inserts 7/7/7/7/6/1/6), the MO / test patients and the QA /
  untreated plans are absent, categories (SBRT, SRS, Conventional, Moderately Hypofractionated, brachy NULL), Palliative
  course, BID sessions, facility, modality / energy / details rows, second run all `unchanged` with zero inserted / updated /
  adopted, sidecar identical (no duplicates on either unique key), history row counts of every temporal table unchanged,
  ingest-dicom (`O3Writer.write_plan` with `PlanFacts` and no structure set) matches the loaded plan by MRN + plan UID
  (PARTIAL with only the structure-set and DVH skips), refuses a plan under the wrong patient, an unloaded QA plan and the
  MO patient, and stdout / report hold no SYNTHETIC_ value. A last test changes one DWH value and checks one UPDATE and
  exactly one new history row, then a clean rerun, so the "no new history rows" check is not vacuous.

### Verified locally vs only in CI
- Locally (no Docker): generator and byte-identical fixture check, fixture == `DWH_COLUMNS`, seed-vs-fixture checks, collected
  and skipped cleanly without the env, `bash -n`, ruff, full suite.
- Beyond the brief: this machine has SQL Server LocalDB (SQL Server 2025 Express, Windows auth). The 14 container tests were run
  against it through a throwaway pytest plugin kept outside the repo (patches the test module's `_config` to
  `(localdb)\MSSQLLocalDB` with `AUTH=INTEGRATED`; `PY_O3_IT_MSSQL_HOST=localdb` unskips): all passed, the fixture DDL and the
  seed loaded, and the reader's T-SQL (`TOP (?)`, `OUTER APPLY`, `MIN(CASE ...)`, `CAST(... AS date)`) ran for the first time and
  worked unchanged. Four mutated expectations (category, objective, session count, proton energy) made three tests fail, as they should.
  The scratch databases were dropped afterwards.
- Only in CI (integration.yml, label `integration`): the SQL Server 2022 container, the Linux msodbcsql18 client, `sa` SQL auth,
  the script's skip check and its real pytest invocation.

### Gotchas
- `ddl_commands` contains a bare `"\n"` command; pyodbc ran it on Windows, the test skips whitespace-only commands to be safe on
  the Linux driver.
- `CREATE SCHEMA` must be alone in its batch, hence `IF SCHEMA_ID ... EXEC(N'CREATE SCHEMA ...')`.
- The `o3` fixture depends on the `runs` fixture, so every check reads state after both load-aria runs whatever the test order;
  the DWH-changing test is last in the file.
- phi-guard flags `date of birth ... <date>` on one line: the seed keeps column lists and values on separate lines.

## review-integration
- No BLOCKING. W1 `tests/test_aria_load_mssql.py` `_run_script` runs each fixture as one batch without draining
  results, so a later statement's error can be dropped (seed partially committed). N1 `patients_query` orders only by
  `DimPatientID`; duplicate RO `FactPatient` rows could pick a different demographics row per run (flip-flop updates).
  N2 rule 6 changes the Fixed schema SHA in place and `py-o3 migrate` never creates `AriaSourceKey`: load-aria needs a
  database rebuilt from the current DDL (README line). N3 review-5 N5 / review-6 N5 cross tasks, counts only.
- CI: integration (SQL Server 2022 container, Linux) ran tests/test_aria_load_mssql.py: 50 passed.

## review-loop-pass-1 (/code-review high + spec axis, PR #164)
- BLOCKING (patient matching / plan linkage), fixed: CR1 a row resolved through `AriaSourceKey` kept its old parent:
  the parent FK is written only on INSERT, so a course merged into another patient (or a plan moved to another
  course) was updated in place under the old parent. Class "parented row resolved without a parent check": every row
  with a `parent_column` resolved by the sidecar now reads its stored parent (`_check_parent`) and a mismatch refuses
  the patient with `source row moved to another parent: <Table>` (spec 7.5, README). One test covers the class
  (`TestParentMoved.test_every_parented_row_resolved_by_sidecar_is_checked`).
- Also fixed (integration N1): `patients_query` orders by `fp.FactPatientID` after `DimPatientID`, so duplicate RO
  FactPatient rows pick the same demographics row every run; `DWH_COLUMNS`, the fixture DDL and the seed carry
  `FactPatientID`.
- Deferred (filed as `hardening`): CR2 XRT Energy format (`6X`) vs the O3 StandardValuesUse (`X06`), spec decision;
  CR3 Patient natural key MRN alone, adoption overwrites PatIDS (spec §5.1 and a test pin this; refusing on a PatIDS
  mismatch would refuse patients loaded under another PatIDS, so it is the user's call); CR4 output paths not checked
  against `--mrn-file`; CR5 rule-6 reason text says SexAtBirth is not inferred; CR6 stale "(empty) map" docstring in
  `dicom_ingest/coded_values.py`; SA1 unmapped facility not counted; SA2 NULL RadiationType with X gives NULL
  modality; SA3 spec §5.7 wording for credited/deleted charges; SA5 spec §9 integration text; integration W1 fixture
  batch errors not drained; integration N2 README line: load-aria needs a database rebuilt from the current DDL.
- Plan text (no action): SA4 task-01 criterion under-counted the migration tests rule 6 changes
  (also `test_migration_script.py` WITH VALUES 9 -> 8 and the PatientIdentifierHash FK drop/re-add); SA6 task-06
  "name fallbacks" vs spec §2, already recorded (review-4 N8).

## R36 outcome: bone and lung site groups (2026-12-08)
Spec: `docs/specs/2026-12-08-aria-load-site-groups.md`. R36 (`validation_queries_r8.sql`) ran on the DWH 2026-12-08;
aggregate distinct-patient counts per token, tokens held by fewer than 10 patients suppressed, counts overlap. No
names are recorded here.
- R36a (stereotactic candidates reaching source 3), brain words the map lacked: `frontal` 48, `front` 42, `fron` 41,
  `parietal` 36, `avm` 34, `occipital` 21, `temporal` 20, `cereb` 18, `cere` 12, `cerebell` 11, `cerebellum` 11.
  Non-spine bone: `hip` 39, `rib` 11, `pelvis` 10. Lung: `lul` 18, `rll` 17, `rul` 17, `lung` 17.
- R36b (candidates whose site is bone): sacral levels `s2` 38, `s3` 27, `s4` 11; `femur` 104, `hip` 102, `rib` 89,
  `ribs` 22, `pelvis` 81, `pelv` 10, `iliac` 71, `ilium` 18, `ischium` 13, `shoulder` 49, `humerus` 48, `sternum` 35,
  `scapula` 32, `skull` 13, `calvarium` 10. Left out as ambiguous: `temp`, `par`, `bed`, `srt` (312 bone patients),
  `bos`.
- Map changes (`target_site_keywords.json`): four fixed groups `brain`, `spine`, `bone`, `lung` in that order (the
  loader enforces names and relative order; `resolve_site` maps brain to brain, spine and bone to bone, lung to
  other). Brain gains the words above except `front` and `fron` (direction words, dropped after the PR #220 code
  review) and the vetoes `ring`, `opt`, `avoid` (so `Brain_ring`, `cav_opt` are now unknown); spine gains the qualified
  tokens `S2`, `S3`, `S4` and the vetoes `lul`, `lll`, `rul`, `rml`, `rll`, `liver`, `seg`, `segment`; bone (new) has
  15 tokens, spine's original vetoes except `post`, the lobes, `liver` and `base`, and the sequences `t1`+`c`,
  `t2`+`c`; lung (new) has 7 tokens and the vetoes `ring`, `opt`, `avoid`.
  A stereotactic lung plan with no other site is now SBRT (was NULL, `stereotactic_unknown_site`).
- Not done: trailing digits on trigger tokens (`PTV_Rib6` stays unknown), per-name before and after counts on a real
  export (run `scripts/site_keyword_counts.py`), a new DWH round.

## R37–R45 outcome: prescriptions (2026-12-09)

Validation round 9 (`validation_queries_r9.sql`), run by the user against the real DWH; aggregate only. Spec:
`docs/specs/2026-12-09-aria-prescription.md` (supersedes §5.8).

- R37: 25,251 real prescriptions, 1 placeholder (`NA`). Blank name 0; `ApprovedOn` NULL 5,932; fractions NULL 0,
  zero 11; with predecessor 4,501; `RelPrescriptionSer` 5; `LinkedPlans` text 19,540 (several plans 1,580);
  creation years 2006–2026.
- R38 (status / record-link courses / course-link courses / agree → n): Approved 0/0 774, 0/1 884, 1/1/agree 17,661;
  Draft 0/0 300, 0/1 316, 1/1 38; ErrorOut 0/0 190, 0/1 573, 1/1 3; Retired 0/0 182, 0/1 4,207, 0/2+ 61, 1/1 56;
  Reviewed 0/0 3, 0/1 3. Record link implies course link and always agrees on the course.
- R39 (year: treated plans / record link / course has rx): 2011 311/23/290, 2012 1,101/25/241, 2013–2021 almost
  none, 2022 5,396/307/319, 2023 5,371/2,889/2,927, 2024 6,272/5,169/5,183, 2025 6,889/5,827/6,281,
  2026 6,791/5,786/6,443.
- R40 (reached rx): role 2 TOTAL DOSE Gy 35,860 anatomies / 23,447 rx, all numeric; DOSE PER FRACTION Gy same; VOLUME
  ID 35,305; ISODOSE PERCENTAGE 251; DEPTH cm 243; TOTAL DOSE and DOSE PER FRACTION with NULL unit 6 each (4 rx).
  Role 1: MINIMUM DVH DOSE % 17,759, item-less 11,502, a few MIN/MAX DOSE %. Role 3: item-less 13,078, MAXIMUM DOSE
  Gy 245, OAR FREE TEXT 133, MAXIMUM MEAN DOSE Gy 22. No cGy anywhere.
- R41a: every role-2 anatomy has one row and one value per item type (TOTAL DOSE 37,661 anatomies). R41b: names per
  anatomy always 1 (37,662); role-2 anatomies per rx 0: 501, 1: 16,892, 2: 4,695, 3: 2,204, 4+: 959.
- R42: property and item types are bare enum codes; no `PropertyValue` is numeric. Not used.
- R43: PhaseType PRIMARY 23,533, BOOST 1,353, NULL 365. Technique IMRT 9,965, Stereotactic 7,045, 3D Conformal
  6,051, IMPT 876, 2D Conformal 392, TBI 244, Conformal 209, Hybrid 3D/IMRT/VMAT 163, Electron field 93,
  Intracavitary 81, NULL 38, HIGH DOSE TREATMENT 20, rare 15, Superficial 14, Interstitial and Intracavitary 14,
  Interstitial 10, MODULATED SCANNING 8, AP:PA 7, tangents 6.
- R44 (rx record-linked to one plan, 16,543): fractions equal 16,462, differ 81. Total dose (single dose item) equal
  11,256, differ 158, plan dose missing 61; several dose items 5,036; no rx dose 32.
- R45: loaded courses with no real rx 30,911; real rx per loaded course 1: 10,842, 2: 3,621, 3: 862, 4: 375, 5+: 276;
  course-linked rx that are a predecessor: Retired 4,324 (no other status).

Decisions (interview 2026-12-09): course link; Approved only (others counted by status); NULL `ApprovedOn` and
0 fractions are entity skips; a unitless dose item skips that target dose; `rx_technique.json` maps Technique only
(IMRT, 3D Conformal/Conformal → 3D, 2D Conformal/AP:PA → 2D, rest NULL); linked plans = record-linked only;
course-level rows only (no plan-to-phase link).

## R24–R35 outcome: round 7 before the first real load (2026-12-10)

Validation round 7 (`validation_queries_r7.sql`), run by the user against the real DWH; aggregate only. No code
change followed: each result was checked against the loader and the real spellings run through its rules.

- R24: `EnergyMode` is slash-joined keV tokens (`6000X / 10000X / ...`, `6000E`, `69000P`); no `FFF` text in the top
  60. Only the last FFF fallback reads it; energies come from `NominalEnergy`.
- R25: isotope spellings `Ir 192` 2,537 plans, `I-125` 233, `Pd-103 Model 200` 53, `I-125 Model: 2301` 1, two
  `GammaMed Plus HDR source 0.9 mm` spellings 1 each. All resolve (Ir-192, I-125, Pd-103, I-125, Ir-192 via the
  `gammamed plus hdr` map key). No pulsed (PDR) plans.
- R26: Y-90 machine: TREATMENT / Linac only, 302 plans. RADPHARM comes from the `machines.json` override.
- R27: primary diagnoses per course 1: 34,764 rows, 2: 5,266, 3: 534, 4: 36 (Active and Deleted). Deleted is
  excluded, Active first, then the lowest `FactCourseDiagnosisID`; about 2.6k courses with two Active primaries take
  that arbitrary tie-break (known limit).
- R28: stereotactic charges credited 607 (ignored), NULL `ObjectStatus` 12 (kept, as `ISNULL(..., '') <> 'Deleted'`).
- R29: delivered-record prescription links: real 20,070 plans, NULL 47,014; no placeholder and no dangling serial
  (agrees with R39). The "plans linked to more than one prescription" part of the comment was never in the SQL.
- R30: `TreatmentOrientation` HFS 56,911, HFP 5,959, FFS 3,748, HFDL 411, FFP 42, FFDL 3, HFDR 3, FFDR 2, NULL 5.
  All DICOM codes; `position_to_o3` maps each (Supine / Prone / Decubitus).
- Follow-up (1000X): `EnergyMode` starting `1000X` is Gamma Knife 718 plans and Y-90 302. Gamma Knife energy is the
  `Co-60` override; RADPHARM plans get no XRT details row.
- R35a: FFF is always `PrimaryFluenceMode` / `FFF`, actual slot 2 (218,538 records) or slot 1 (34); no other
  `PrimaryFluenceMode` id exists, so the "other fluence" state does not occur. The reader scans all ten slots.
- R35b: FFF on the TrueBeam HD/SD machines and STX1 at 6 and 10 MV only; TB_HD_2027, TB_HD_2040 and TB_HD_1164
  deliver 10 MV only as FFF; no 15 MV FFF.
- R35c: plan-energies FFF only 12,481 (12,478 plans), FFF mixed with none 5 (5 plans; FFF wins), none 57,787.
- R35d: photon `NominalEnergy` is whole MV only: 1 (1,019 plans), 6 (40,028), 10 (18,173), 15 (11,025), 18 (4),
  23 (24). Half-up rounding never applies.

- Race labels (RO `FactPatient`, labels held by 10+ rows): White 170,173, Black or African American 31,440, NA
  13,915, Other 13,526, Asian 2,224, Patient does not know 1,552, Black 795, Patient asked, but has not provided
  553, Unknown 277, then fewer than 50 each. Two map gaps: the DWH spells `Patient asked, but has not provided`
  with a comma (the map had it without), and `NA` (the placeholder lookup row) was counted as `<other>`. `race.json`
  now maps both (Indeterminate; NULL counted as `race NA`).

Dry-run smoke test (`--dry-run --limit 200`, the 200 lowest `DimPatientID`, so the oldest patients): 200 read, 200
committed, 0 refused. Courses 275, treated plans 612 (XRT 588, brachy 24), plan target doses 434 (an EBRT plan with
no `VolumeId` or dose gets no row), prescriptions 53, phases 53, prescription and phase target doses 53 each with 3
skipped each (`dose item without unit`: 6 skips). `dose item out of range` and `dose item implausible` 0. Not loaded
by status: Draft 3, ErrorOut 2, Retired 20, Reviewed 2. Course intent NA 136, xUnknown 56 (objectives: intent 74,
schedule 9, none 192). Unmapped: race `<other>` 97 (before the race map fix), xrt_technique Other 54, Mixed 21,
`<other>` 12, delivery_device `<other>` 3. Stereotactic plans with an unknown site 13.

Full dry run (`load-aria --dry-run --report dry.json`): see the full dry run section below.

## #238 outcome: `--since` cohort query on the real DWH (2026-12-10)

Rendered `cohort_query` with the cutoff 2026-05-25 (`--since 2026-06-01`), run by the user in SSMS with
`SET STATISTICS IO, TIME ON`; counts and timings only.

- Before (OR of four EXISTS correlated on each patient), `--limit 200`: elapsed 724.9 s, CPU 5,733.5 s; DimPlan
  49,298 scans / 1,203,979,664 logical reads; FactTreatmentHistory 413,675 / 23,428,308; FactPatient 34,094 scans
  (the TOP walked almost the whole cohort).
- After (one uncorrelated UNION, `DISABLE_OPTIMIZER_ROWGOAL`), `--limit 200`: elapsed 1.33 s, CPU 6.2 s; DimPlan 36
  / 102,484; FactTreatmentHistory 13,252 / 2,328,739; DimPatient 18 / 54,994; other tables under 7.1k reads.
- After, no limit (9,465 patients): elapsed 0.71 s, CPU 4.6 s, the same reads per table as with the limit.
- Same cohort: `load-aria --dry-run --since 2026-06-01 --limit 200` on the fixed code gives the pre-fix summary on
  every table (Patient 200, PatientInformation 200, RTCourse 305, RTTreatedPlan 421, XRT details 417, brachy details
  3, plan target doses 417, RTPrescription 157, RTPhase 157, prescription and phase target doses 216 each; not loaded
  by status Draft 1, ErrorOut 5, Retired 26). Race shows `<other>` 2 instead of `NA` 2 only because this branch
  predates the race map fix (#237).
- Missing-index hint `DimPlan (DimCourseID, HstryDateTime) INCLUDE (PlanSetupId, PlanIntent)` not applied (vendor
  schema); not needed after the rewrite.

## Full dry run on master (2026-12-10)

`load-aria --dry-run --report dry.json` on master `0a0b3c9` (#237 and #240 merged); aggregate only.

- Cohort 35,764: read, committed 35,764, refused 0; database and internal errors 0. Would insert: Patient and
  PatientInformation 35,764, RTCourse 46,930, RTTreatedPlan 67,084 (EBRT 63,958, brachy 2,824, RADPHARM 302), XRT
  details 63,958, brachy details 2,824, plan target doses 63,461, RTPrescription and RTPhase 18,594 each,
  prescription and phase target doses 28,245 each with 158 skipped each.
- Skips: `dose item out of range` 308, `dose item without unit` 6, `dose item implausible` 2. Not loaded by status:
  Draft 355, ErrorOut 576, Retired 4,336, Reviewed 3.
- Unmapped: race `NA` 780 and no race `<other>` (#237 holds on the full cohort); course intent `NA` 15,423,
  `xUnknown` 1,317, `Other` 37, `zProtocol` 24, `zBenign` 18, `zConsult Only` 2; objectives intent 27,537, schedule
  2,572, none 16,821. xrt_technique `Mixed` 7,079, `MODULAT_SCANNING` 1,859, `<other>` 1,134, `TOTAL` 430, `Other`
  115, `HDTSE` 91 (O3 has only IMRT, VMAT, 3D, 2D, IORT). delivery_device `<other>` 1,923, sex `Other` 13, language
  `UNDEFINED` 6, rx_technique `<other>` 3.
- Dose delivery category paths: fractionation 44,687, stereotactic 11,806, unclassified 5,345, excluded 3,126,
  site_unknown 1,294, machine_override 826. Facility sources: delivered 46,643, none 287.

Follow-up queries (user, SSMS; counts and equipment names only):

- Machines on delivered records (plans): the 20 mapped machines, plus `PB360_TR1` 894 and `PB360_TR2` 965 (protons;
  1,859 equals xrt_technique `MODULAT_SCANNING`; O3's EBRT Delivery Device list has no proton value, so NULL as
  designed), `TB_SD_2353` 107 (a TrueBeam missing from R14 and the map), `TB_SD_MODEL` 15 and `TB_HD_MODEL` 1
  (commissioning machines: left NULL, user decision), `H64A067` 1,525 and `H651517` 1,012 (HDR afterloaders; brachy
  device is NULL), `Y-90` 302 (RADPHARM, no XRT row), placeholder `NA` 287.
- TOTAL DOSE items on target anatomies by unit, decimals and integer digits: every unit is `Gy` or NULL (6); 182
  items have 12 to 14 decimals (179 with 2 integer digits): float residue such as `33.3333333333333`. All other
  items have at most 3 decimals.

Decisions (user, 2026-12-10): doses with more than 9 decimals are rounded half up to 9 (the `VolumeDose` scale)
instead of skipped, so `dose item out of range` now means more than 10 integer digits only; `TB_SD_2353` maps to
`Linac`; the `_MODEL` machines stay unmapped. Expected, no change: stereotactic unknown site 1,294 (diagnosis site
`NA`, `Other Sites` or blank, no primary ICD code, and no site keyword in `VolumeId`), facility none 287 (only the
placeholder machine), course intent and xrt_technique NULLs (no O3 value).

Re-run 2026-12-11 on `56aad28` (DWH refreshed overnight): cohort 35,764 -> 35,774; 35,774 committed, 0 refused;
`dose item out of range` 308 -> 0; prescription and phase target doses 28,424 each with 4 skipped each (6 without
unit, 2 implausible); RTPrescription / RTPhase 18,611; delivery_device `<other>` 1,923 -> 1,876 (= protons 1,861 + 15
`_MODEL` commissioning plans, both NULL by decision). Everything else moved only with the 10 new patients.

## R46–R47 outcome: stereotactic charges shared by the plans of one day (2026-12-30)

Validation round 10 (`validation_queries_r10.sql`), run by the user against the real DWH; aggregate only. Non-brachy
treated plans with 1–5 planned fractions and a stereotactic charge on a delivered day.

- R46 (own SRS technique / another SRS plan on a charge day → plans): no/no 1,175, no/yes 256, yes/no 9,922, yes/yes
  2,552.
- R47 (no SRS technique; charge days shared with an SRS plan → under 5 Gy per fraction / 5 Gy or more): all 163 / 80,
  none 203 / 972. The other 13 plans share only some charge days or have no known dose.
- 67% of the plans sharing every charge day are under 5 Gy, against 17% of those sharing none, so most of the 163 take
  their category from the other plan's charge. At 17%, about 20 of them would be real stereotactic plans.

Decision (user, 2026-12-30): ignore the charge for the 163 (#308, spec 5.7); every other plan keeps its category.

### Full dry runs before and after #308 (2026-12-31)

`load-aria --dry-run` on the full cohort, run at the same time on `f87f1e0` (before the rule) and `a90dfbf` (with it);
#309 is the only commit between them. Aggregate only.

- Both runs: cohort 35,730, 66,805 plans, 0 refused, 823 s each.
- Dose delivery category paths, before -> after: stereotactic 11,909 -> 11,760 (-149), site_unknown 1,274 -> 1,260
  (-14), fractionation 44,720 -> 44,883 (+163). Unchanged: unclassified 4,961, excluded 3,109, machine_override 832.
- 163 plans moved, the number R47 predicted, and each now has a category from its dose per fraction. Every other count
  in the two reports is the same (tables, skips, unmapped values).
- Do not compare these with the 2026-12-10 run: test/QA, archived and unsure patients are excluded since #244.

Spot check in Aria (user, 2026-12-31): a sample of the 163, up to 5 plans at 3 to under 5 Gy per fraction and up to 5
below 3 Gy; none looked stereotactic. The rule stays as it is. The sample is small, so a few real ones among the 163
are still possible.
