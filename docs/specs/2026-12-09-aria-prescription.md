# load-aria: Prescription and Phase stage

Date: 2026-12-09. Branch `feat/aria-prescription`. Supersedes §5.8 of `2026-12-04-aria-load.md` and changes its §7.5
skip table (§3.4 below). Evidence: validation round 9 (`docs/plans/aria-load/validation_queries_r9.sql`, R37–R45),
recorded in `docs/plans/aria-load/findings.md` under "R37–R45 outcome". Follow-ups for plans without a structured
prescription: #226 (derive from the plan) and #227 (prescription documents).

## 1. Goal

For every patient the loader already loads, write one `RTPrescription` and one `RTPhase` per Approved structured
Aria prescription of a loaded course, with their target doses: `RTPrescriptionTargetDose` and `RTPhaseTargetDose`.
The stage runs in the same per-patient transaction as stage 1; nothing changes for patients or courses without a
prescription.

## 2. Evidence (aggregate, real DWH, 2026-12-09)

- 25,251 real prescriptions (`PrescriptionName` not `NA`); 1 placeholder. Statuses: Approved 19,319, Retired 4,506,
  ErrorOut 766, Draft 654, Reviewed 6.
- Reach (R38): every prescription named on a delivered record (`FactTreatmentHistory.ctrPrescriptionSer`) is also
  tied to the same course by `FactPatientPrescription`; never the other way round. The course link adds 884 Approved
  prescriptions that no delivered record names. No Approved prescription is course-linked to 2+ courses (61 Retired
  are).
- Structured prescriptions start in 2022–2023 (R39); from 2024 about 85% of treated plans have a record link.
- Revisions (R45): 4,324 of the 4,506 Retired prescriptions are the predecessor of another; no Approved prescription
  is a predecessor. Approved-only therefore takes the head of each revision chain.
- Anatomy (R40, R41): role 2 is the target role. Every role-2 anatomy has exactly one `TOTAL DOSE` item, numeric, unit
  `Gy` (6 items on 4 prescriptions have no unit; `cGy` never occurs) and exactly one `AnatomyName`. 501 prescriptions
  have no role-2 anatomy.
- Fractions (R37): never NULL; 11 are 0. `ApprovedOn` is NULL on 5,932 prescriptions (all statuses).
- Against the plan (R44, prescriptions record-linked to one plan): fractions equal 99.5%; single-target total dose
  equals `PrimaryRefPointPlanned` within 0.01 Gy 98.6%.

## 3. Which prescriptions are loaded

1. **Reach:** the DISTINCT `DimPrescription` rows joined through `FactPatientPrescription.DimPrescriptionID`
   (`FactPatientPrescription` has one row per anatomy or property, so the join is de-duplicated) whose
   `FactPatientPrescription.DimCourseID`, joined to `DimCourse`, is a course of the patient's bundle (a loaded course:
   one with a treated plan). The placeholder (`PrescriptionName` trimmed of spaces, tabs and line breaks,
   case-insensitive, equal to `NA`) is never reached. If the DWH returns more than one `DimPrescription` row for one
   `ctrPrescriptionSer`, or one `ctrPrescriptionAnatomySer` under two prescriptions, the patient is refused as
   `ambiguous source row` (a new §7.5 refusal; not expected, guarded).
2. **Status filter first:** only `Status` = `Approved` (trimmed, case-insensitive) goes further. Every other reached
   prescription is not loaded and is counted in the report under `prescriptions not loaded by status`, by label
   (`Retired`, `Draft`, `ErrorOut`, `Reviewed`, `<null>`, else `<other>`). This is a policy filter, not an entity skip:
   it is not listed in `--private-report` (but see §6).
3. **Course:** the rows hang from the prescription's loaded course. When an Approved prescription is tied to several
   loaded courses and all its linked plans (§4) sit in one of them, that course is used (#230: the phase's modality
   and technique then come from plans of the same course); otherwise the course whose first delivered record is
   earliest is used (tie: lowest `ctrCourseSer`); the rows
   are written once, and the case is counted in the report as `prescriptions linked from several courses` (a count,
   not a skip). This replaces the §7.5 skip `prescription linked from several courses`.
4. **Entity skips** (§7.5; counted and listed in `--private-report`; the rest of the patient is committed). A skip is
   counted per O3 row, as the existing skips are: a skipped prescription counts once for `RTPrescription`, once for
   `RTPhase` and once for each of its target-dose rows.
   - `prescription without fraction count`: `NumberOfFractions` NULL, 0 or negative. Nothing of the prescription is written.
   - `prescription without approval date`: `ApprovedOn` NULL. Same.
   - `prescription without name`: no name by the §5 rule. Same.
   - `anatomy with several total doses`: a role-2 anatomy with more than one distinct `ctrPrescriptionAnatomyItemSer`
     whose item is a total dose. Only that anatomy's two target-dose rows are skipped. (Never seen in R41a; a guard.)
   - `target without name`: the total-dose item's `AnatomyName` is NULL or blank (O3 `VolumeName` is NOT NULL). Only
     that anatomy's two target-dose rows are skipped (PR #229 review: a blank name must not refuse the patient).
   - `dose item without unit`: the total-dose item's unit, trimmed, is not exactly `Gy` or `cGy` (blank and NULL
     included). Only that anatomy's two target-dose rows are skipped.
   - `dose item not numeric`: the total-dose item value, trimmed, is not a plain decimal number (`Decimal` parse; no
     comma decimals, no exponent) or is negative. Only that anatomy's two target-dose rows are skipped.
   - `dose item out of range` (#230): the dose in Gy is not exact in O3's `decimal(19,9)` `VolumeDose`: more than 10
     integer digits, or more than 9 decimals once trailing zeros are dropped. Only that anatomy's two target-dose rows
     are skipped (before, the INSERT failed and the patient was refused as `internal error`).
   - `dose item implausible` (#230): the dose in Gy is above 200 Gy (`rules.DOSE_MAX_GY`), above every EBRT, SRS and
     LDR seed prescription; it catches a cGy value labelled `Gy`. Checked after `dose item out of range`. Only that
     anatomy's two target-dose rows are skipped.

   A total-dose item is a `DimPrescriptionAnatomy` row with `AnatomyRole` = 2 and `ItemType`, trimmed and
   case-insensitive, equal to `TOTAL DOSE`.

## 4. Linked plans

A prescription's **linked plans** are the patient's treated plans with a delivered record (a `FactTreatmentHistory`
row passing the stage-1 delivered filter) whose `ctrPrescriptionSer` is the prescription's, ordered by first
delivered record (tie: lowest `ctrPlanSetupSer`). A prescription reached only by the course link has none. The course
link is not used to pick plans, and the free-text `DimPrescription.LinkedPlans` is not parsed.

## 5. Rows

All four tables use a new natural scope `none`: a row is resolved only through its `AriaSourceKey` sidecar row, else
inserted; the writer never adopts (nothing else writes these tables). `HistoryUser` as in stage 1. No value is
converted for timezone (Aria stores local time without an offset; stage 1 does the same).

**RTPrescription** (source `DimPrescription`, key `ctrPrescriptionSer`; two parents: the course and the patient)
- `RTCourseId`: the course of §3.3. `PatientId`: the patient. The row contract gains a list of parents
  (`(column, RowRef)` pairs) in place of the single `parent` / `parent_column`; the writer fills and checks every
  parent column, so a prescription whose course moved refuses the patient as `source row moved to another parent`.
- `Name` = `PrescriptionName` trimmed, else the first non-blank `PlanSetupId` of the linked plans in §4 order, else
  the skip `prescription without name`.
- `NTxSessions` = `NumberOfFractions`.
- `DateOfRecord` = the date of `ApprovedOn` (a `date`, as every stage-1 date column). `AgeAtRecord` = age at that
  date (`rules.age_years`).
- `IsPhasePrescription` = 1; `IsPlanPrescription` = 0; `IsCourseCumulativePrescription` = 0.
- `NSessionsPerDay`, `NSessionsPerWeek`: NULL (the property codes in R42 are not interpretable yet).

**RTPhase** (source `DimPrescription`, key `ctrPrescriptionSer`; parent: the course)
- `Name`, `DateOfRecord`, `AgeAtRecord`: as the prescription.
- `NumberOfFractions` = `NumberOfFractions`.
- `ModalityId` = the modality the plan stage resolves for each linked plan (`RTTreatedPlan` Modality, the same
  function); the shared value when every linked plan has the same non-NULL modality, else NULL.
- `TechniqueId` = the technique the plan stage resolves for each linked EBRT plan (`RTTreatedPlanDetailsXRT`
  Technique, machine overrides included); the shared value when there is at least one linked EBRT plan and every
  one has the same non-NULL technique. Otherwise `rx_technique.json` by `DimPrescription.Technique`, else NULL.
  Brachy and RADPHARM linked plans take no part in the technique. `rx_technique` is counted as unmapped only when the
  column ends NULL from a label not on the map's allowed list.

**RTPrescriptionTargetDose** and **RTPhaseTargetDose** (source `DimPrescriptionAnatomy`, key
`ctrPrescriptionAnatomySer`; parents: the prescription's `RTPrescription` and `RTPhase` rows respectively)
- One pair per role-2 anatomy of the prescription, unless skipped by §3.4.
- `VolumeName` = `AnatomyName`. `VolumeDose` = the total-dose item value as `Decimal`; a `cGy` value is divided by
  100 (exact at the column's scale). `DoseUnitId` = `Gy`, for protons too (Aria stores the prescription in Gy; the plan
  stage's `CGE` for proton plans is a known difference, documented in the README).
- A role-2 anatomy without a total-dose item writes nothing and is not a skip.
- A NULL or blank `AnatomyName` is the §3.4 skip `target without name`.

**Loader tables:** the four tables join `WRITTEN_TABLES`, `TABLE_COLUMNS`, `NON_NULL_SOURCES` (`RTPrescription`
Name, NTxSessions, DateOfRecord; `RTPhase` Name, DateOfRecord, NumberOfFractions; all three `RTPhaseTargetDose`
columns), the parent tables and the natural scopes. Required-column checks then cover them.

**rx_technique.json** (new, `src/Resources/aria_maps/`, case-insensitive, outputs checked against the O3 RTPhase
Technique list like every other map):

| Aria `DimPrescription.Technique` | O3 |
|---|---|
| IMRT | IMRT |
| 3D Conformal, Conformal | 3D |
| 2D Conformal, AP:PA | 2D |
| Stereotactic, IMPT, TBI, Hybrid 3D/IMRT/VMAT, Electron field, Intracavitary, HIGH DOSE TREATMENT, Superficial, Interstitial and Intracavitary, Interstitial, MODULATED SCANNING, tangents | NULL (on the allowed list, not `<other>`) |

O3's RTPhase Technique has no stereotactic, proton, TBI or total-skin value; the rx label gives no modality.

## 6. Prescriptions that left Approved after a load

A prescription loaded as Approved and later revised (Retired) or set to ErrorOut keeps its O3 rows; the loader never
deletes. On every write run, each reached prescription that is not Approved but has an `RTPrescription` sidecar row
of the same patient (`PatientSourceKey`, #232: a sidecar row of another O3 patient, for example after an Aria patient
merge, is not listed) in `AriaSourceKey` is:
- counted in the report as `loaded prescriptions no longer approved`, by status label;
- listed in `--private-report` with the reason `prescription no longer approved`, the O3 table (`RTPrescription`) and
  the Aria source table and key, for a manual fix. Only for committed patients. It is not an entity skip: those rows
  still count as orphans.
A dry run does not read O3 and cannot count these. On a full run its rows are also counted as orphans by §7.6.

A skipped Approved prescription covers, for the §7.6 orphan count, both target-dose tables of every anatomy serial it
has (any role or item, #232): a target-dose row loaded earlier under an anatomy that has since lost its total-dose
item is then not an orphan. These covered keys are not skips: they add no count and no `--private-report` line. The
README documents that the course then holds both the old and the new phase until fixed by hand.

## 7. `--since`

The `--since` cohort query also selects a patient when a prescription reached through `FactPatientPrescription` from
one of its courses has `DimPrescription.HstryDateTime` at or after the cutoff.

## 8. Report and builder contract

- Builder-decided skips (§3.4) travel as rows marked with a skip reason (an `O3Row` with `skip_reason`): both the
  writer and `DryRunWriter` count them in `skipped`, add `(O3Table, SourceTable, SourceKey)` to `skipped_keys` (so a
  row loaded earlier and skipped now is not an orphan), and pass the skip on to their children.
- Bundle-level facts that come from no row (§3.2 status counts, §3.3 several-courses count) are returned by the
  builder with the rows and added to the report only for committed patients, the same rule as unmapped counts;
  dry runs count them.
- New DWH columns join `queries.DWH_COLUMNS` (the §7.1 preflight check) and `tools/gen_dwh_fixture_ddl.py`.
- Console, logs and `--report` carry no prescription, anatomy or plan name, id or serial (parent spec §8). Status
  labels outside the known list are `<other>`.

## 9. Out of scope

- Plans without a structured prescription: #226, #227.
- Dose objectives from anatomy roles 1 and 3 (`RTPrescriptionDoseObjective`): #161.
- Linking treated plans to their phase.
- `DimPrescriptionProperty` (sessions per day / week).

## 10. Testing

Unit tests (mocked cursors, SYNTHETIC_ values only):
- reach de-duplicates the `FactPatientPrescription` grain; placeholder variants; ambiguous source rows refuse;
- status filter and its counts; several-courses course choice and count, combined with the status filter;
- each §3.4 skip, its per-row counts, identical in dry run and write, listed in `--private-report`, left out of
  orphans (including a target dose loaded earlier and skipped now);
- name fallback order; `DateOfRecord` a date; age;
- modality and technique: mixed or NULL modality, EBRT + brachy mix, machine override, rx map fallback, unmapped
  counting;
- cGy conversion, item type and unit trim/case variants, non-numeric and negative values; proton course stays Gy;
- the two-parent insert and the course-moved refusal; scope `none` never adopts, including a stale sidecar;
- §6: a revision rerun counts and lists the old rows, inserts the new head, and a further run is all unchanged;
- a refused patient adds no status counts;
- `--since` picks up a prescription change;
- a PHI check that console and `--report` show no names or serials.

DWH fixture: `gen_dwh_fixture_ddl.py` covers `DimPrescription`, `DimPrescriptionAnatomy` and `FactPatientPrescription`;
`seed_synthetic.sql` gains Approved, Retired-predecessor, Draft, course-only, zero-fraction, no-`ApprovedOn` and
unitless-dose scenarios. Container test (`tests/test_aria_load_mssql.py`): the four tables are written and a second run
is unchanged. Docs: README load-aria section (skip reasons, report fields, §6 and the Gy note), CLAUDE.md structure
line; `test_docs_commands.py` pins the README skip and refusal tables to the code.
