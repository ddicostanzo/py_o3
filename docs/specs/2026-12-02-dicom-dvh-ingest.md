# DICOM metadata and DVH ingest into the O3 database

- Date: 2026-12-02
- Branch: `feat/dicom-dvh-ingest`
- Status: REVIEWED (two Opus stress-test rounds + advisor; user approved 2026-12-02)

## Background

The O3 database that py_o3 generates is filled from Aria by an ETL. The ETL writes patients, courses, treated plans,
and the plan technique, energy and other EBRT details. The DICOM-only facts are still empty: structure sets,
structures, DVH curves and DVH metrics. They exist only in the RTPLAN, RTSTRUCT and RTDOSE files that
`DICOM_Transport` exports (per-patient folders) or that `rt-dataprep` organizes (`<patient>/plan_<n>/`).

The user ruled out `dicompyler-core`: it hasn't been maintained for over a year, and this is a PHI path the user wants
to own. They asked for an in-house NumPy implementation instead. The DVH metrics come from the DVHMetrics C# app's
templates, one per disease site, which a physicist reviews. Python must reproduce the app's structure-to-group
matching exactly, following the user's "template rules for Python" document.

## Problem and user

After an export, a physicist or data analyst runs one batch per disease site. Afterwards, O3 holds each plan's DICOM
metadata and the template's DVH metrics, and both can be queried by TG-263 name across patients.

## Constraints

- **Safety.** This is research/registry dose data, not used to treat. It is still clinical output (CLAUDE.md "full
  rigor"), and the failures to prevent are a silently wrong DVH value and a plan attached to the wrong patient. Every
  ambiguity refuses loudly instead of guessing.
- **PHI flow.**
  - DICOM files are read only; they are never modified or copied. Data flows into process memory and then into the
    O3 database, which is already a PHI store (it has an MRN column).
  - The one new PHI sink is the optional `--report <path>` CSV (see Failure handling). The user chooses where it goes
    and handles it as PHI.
  - Logs and stdout carry only a per-run plan ordinal, O3 row IDs, the template group, counts and refusal reasons.
    They never carry an MRN, name, DICOM UID, file path or exception message; only the exception class name is shown.
  - pydicom read validation is set to IGNORE and its logger silenced for the whole run (vault:
    `python/pydicom-validates-lazily-on-first-tag-access`).
- **FHIR.** Not applicable.
- **DB writes.** The O3 MSSQL database only, through the existing `MSSQLConnection` (`ServerToConnect.O3`).
  - All SQL is parameterized.
  - Each plan uses one connection held for its single transaction. `MSSQLConnection.connection()` opens a new
    connection on every call, so the writer must hold one. (Updated 2026-12-18, #253: a real run also opens one short
    connection before the first plan for the coded-schema probe, and closes it. An O3 server that cannot be reached
    at the probe aborts the run with exit 2, `ingest failed (<Class>)`, and writes no `--report` or `--json-out`
    file; user decision 2026-12-18.)
  - `HistoryUser` is `'py-o3 ingest-dicom'` on every row written.
- **New dependencies:** `pydicom>=3`, `numpy`, `regex`. The .NET patterns need variable-width lookbehind, which `re`
  cannot compile.

## Premises (confirmed by the user)

- **Input.** A folder from DICOM_Transport or rt-dataprep. Files are paired by UID rather than by folder layout, so
  both work.
- **Patient and plan rows.** Course and Treated Plan rows already exist from the Aria ETL. The patient is found by DICOM
  PatientID = `Patient.MRN`. The plan is the `RTTreatedPlan` row whose `DicomPlanUID` equals the RTPLAN SOP Instance
  UID, and it must reach that patient through `RTTreatedPlan.RTCourseId → RTCourse.PatientId`.
- **Column ownership.** There is one writer per column. The ETL owns every plan and EBRT column except those listed in
  Design step 7.
- **Coded columns.** *Updated 2026-12-18 (#253; until then the column held the value's name, e.g. `Supine`,
  `Target`, `cGy`):* a coded `...Id` column holds the O3 `NumericCode` (`varchar(32)`) of the value, with a foreign
  key to `StandardValuesLookup (NumericCode)`: `Supine` in `RTTreatedPlan.PatientPositionId` is stored as
  `O3_0190220_00001`. The DICOM maps, `delivery_device_map.json` and `coded_values.py` still hold the value names;
  the writer resolves each name to the code of the column's own attribute (`StandardValueCodes`) before it binds
  anything, and a name the attribute does not list refuses the plan by its exception class name, with nothing
  written. A real run first checks that the O3 database has the coded foreign keys (a database built before #253
  aborts the run, exit 2) and, for that check, the O3 login needs read access to `StandardValuesLookup`. The database
  is rebuilt; there is no data migration.
- **Template choice.** One template per run, chosen with a CLI flag, and one template per plan: the last successful
  run wins.
- **ETL coverage.** The ETL fills `DicomPlanUID` and never writes structure sets or structures.

## Approaches considered

- `dicompyler-core`: rejected by the user (stale, and they want to own the PHI-path code).
- NumPy + Numba: rejected. It adds llvmlite and JIT warm-up for a speed-up nobody has measured. It can be revisited if
  profiling demands it.
- TPS DVH from the RTDOSE DVH Sequence: rejected. It depends on export settings.
- **Chosen:** our own NumPy DVH (even-odd scanline rasterization, linear dose interpolation). Committed tests check it
  against analytic phantoms, and it is compared with Eclipse locally.

## Design

New package `src/dicom_ingest/` plus a `py-o3 ingest-dicom` subcommand.

1. **Discover.**
   - Walk the folder and read headers only (`stop_before_pixels`). Keep RTPLAN, RTSTRUCT and RTDOSE.
   - Pair RTPLAN → RTSTRUCT through `ReferencedStructureSetSequence`, and RTDOSE → RTPLAN through
     `ReferencedRTPlanSequence`. Use only RTDOSE with `DoseSummationType == PLAN` and `DoseType` PHYSICAL or
     EFFECTIVE.
   - If two eligible doses reference one plan, the DVH is skipped with a reason.
   - **Consistency gate.** RTPLAN, RTSTRUCT and RTDOSE must share `PatientID`, and the RTSTRUCT and RTDOSE must share
     `FrameOfReferenceUID`. If not, the whole plan is refused.
2. **Templates.**
   - The DVHMetrics `Templates/*.json` (including `Default.json`), `REFERENCES.md` and `StructureIdVariants.txt` are
     vendored unedited under `src/Resources/dvh_templates/`, with `SOURCE.md` recording the source commit. A test pins
     their SHA-256.
   - The loader and matcher follow the user's rules document exactly:
     - version 1; an unknown type or mode is rejected;
     - full match, IGNORECASE, with a 100 ms timeout that fails safe;
     - explicit members first, then rule matches, with earlier groups winning;
     - member order by priority, then explicit membership, then first Include index, then ID (patient count is 1
       within one plan).
   - **One deviation forced by the engine:** `\z` is rewritten to `\Z` before compiling, and validation compiles the
     rewritten pattern. `regex` rejects `\z`, so the hyphen exclude in every group would otherwise be "invalid →
     never matches".
3. **Targets.** The Rx target is the ROI that RTPLAN `DoseReferenceSequence` points to through `ReferencedROINumber`.
   Its `RTROIInterpretedType` (PTV/CTV/GTV) picks the `targets` metric list. A dose reference with no ROI, or whose type
   isn't one of those three, gets no target metrics, and a warning is logged. Several dose references pointing at the
   same ROI give one target, deduplicated by ROI number.
4. **DVH.**
   - **Dose.** Dose = pixel × `DoseGridScaling`, with GY converted to cGy. RELATIVE units are refused.
   - **Grid.** Axis-aligned axial only: `ImageOrientationPatient` = [±1,0,0,0,±1,0]. This covers HFS, HFP, FFS and
     FFP grids; a negative cosine flips the index direction on that axis. Oblique grids are refused.
     - Frames per PS3.3 C.8.8.3.2: a first offset of 0 means relative offsets along row × column from
       `ImagePositionPatient` (toward −z when one axis is flipped); the absolute form is accepted only for orientation
       [1,0,0,0,1,0]; anything else skips the DVH with a reason.
     - Frames are sorted ascending, and the pixel frames are reordered with them.
     - The pixel byte length must satisfy expected ≤ length ≤ expected + 1, where expected = Rows × Columns × frames
       × BitsAllocated/8 (vault: `medical-imaging/pydicom-reads-a-truncated-file-without-raising-or-warning`).
     - A violation skips the DVH with a reason.
   - **Sampling.** On each contour plane, dose is interpolated linearly in z between the bracketing frames, then
     sampled bilinearly on a 0.5 mm in-plane grid limited to the structure's bounding box. Every CLOSED_PLANAR contour
     on the plane is filled with the even-odd scanline rule, which handles holes and islands.
   - **Slab volume.** Each plane is a slab centered on it. Its thickness is half the distance to the next plane above
     plus half the distance to the next plane below. The two end planes use the full gap to their single neighbor. Each half-gap is capped at half the structure's median plane spacing, so a z-gap between separate pieces adds no phantom volume. Planes are grouped by a z tolerance (contours sorted by z start a new plane when the gap to the previous one exceeds 0.05 mm, `PLANE_TOL_MM`; #10, was z rounded to 0.01 mm). A
     single-plane structure uses the dose frame spacing. There are no extra end caps; the Eclipse comparison will
     show whether one is needed.
   - **Grid coverage.** In-grid means within the span of dose voxel centers on every axis, inclusive, with no extrapolation. Samples outside the dose grid are left out of the DVH. Volume and every metric are relative to
     the in-grid part (vault: `healthcare-coding/portpy-dvh-partial-voxel-volumes-calc-box`). The sidecar row (step 6)
     records `InGridFraction` and `TotalVolumeCC`, and a warning is logged when coverage is below 100%.
   - **Streaming.** Samples are never all held in memory. Each plane's weighted samples go into a 0.1 cGy histogram,
     along with running min, max, Σw, Σw·d and Σw·d². This keeps memory flat for the External and Body-PTV groups. The user chose to
     store these values rather than refuse. A structure with no in-grid samples skips its slot with a reason, because
     every curve statistic is NOT NULL and an empty insert would roll back the whole plan.
5. **Metrics.** The grammar is `D<x>%[cGy]`, `D<x>cc[cGy]`, `DMean[cGy]`, `DMedian[cGy]`, `V<d>cGy[%]` and
   `V<d>cGy[cc]`. Any other string is a template load error.
   - Min, max, mean and SD are exact, from the running sums.
   - `V<d>` and `D<x>` come from the 0.1 cGy histogram, so they are accurate to ≤ 0.1 cGy.
   - `V<d>` is the volume with dose ≥ d.
   - `D<x>` is the dose at which the cumulative volume first reaches x% (or x cc), interpolated linearly within the
     bin.
   - `D100%` is the exact minimum, `D0.03cc` is the near-maximum, and `DMedian` is `D50%`.
   - A `Dxcc` with x larger than the in-grid volume writes no row (`Value` is NOT NULL), and a warning is logged.
   - `DVHMetric.Name` is the objective string verbatim, e.g. `D95%[cGy]`. That string is already TG-263-style, as O3
     asks. `Value` is in the bracket's unit.
6. **Curve row** (`DVHCurve`):
   - `CummulativeDVH` follows the O3 definition: cumulative dose-volume pairs separated by semicolons, written as
     `dose,volume%;…`. Dose is in cGy at 1 cGy steps, volume is percent of the in-grid volume to 4 decimals, and the
     list ends at the first point where volume is 0.
   - `Volume` is the in-grid cc. `DoseUnitsId` is `cGy` and `AlphaBeta` is 0, meaning physical dose with no EQD2.
   - `MinDose`, `MaxDose`, `MeanDose` and `STDevDose` are exact, from the running sums. `MedianDose` is `D50%`.
   - **Sidecar row.** Each curve gets one row in a new table, `DVHIngestSource`, which is py_o3-owned and not part of
     O3. It is generated with the existing `CustomTable` class and added to the DDL that `py-o3` emits. Its columns
     are:
     - `DVHIngestSourceId` (identity)
     - `DVHCurveId` (FK to `DVHCurve`)
     - `Template`
     - `ROIName`
     - `ROINumber`
     - `InGridFraction`
     - `TotalVolumeCC`
     - `HistoryUser`
   - A Parquet export is deferred.
7. **Write.** All rows for a plan are built first. Then one transaction runs, and any error rolls it back.
   - **Patient by MRN.** Exactly one row, or the plan is refused.
   - **Plan by `DicomPlanUID`.** Exactly one row, reached through course to that patient; otherwise the plan is
     refused.
   - **Plan columns this tool owns:** `DicomDoseUID`, `DoseCalculationVoxelSize` (the mean dose `PixelSpacing`, in
     mm), with both of those written only when exactly one eligible RTDOSE was paired and its grid accepted, and otherwise left unchanged, and `PatientPositionId`. Position comes from the RTPLAN `PatientSetupSequence` and maps HFS/FFS → Supine,
     HFP/FFP → Prone, and HFDL/HFDR/FFDL/FFDR → Decubitus. Anything else is left unchanged, with a warning.
   - **EBRT row.** `UPDATE` sets `DeliveryDeviceId` from the JSON map of `TreatmentMachineName` to O3 value, only on the
     existing ETL row. If there is no row, or the machine isn't in the map, it is skipped with a warning. This tool
     never inserts an EBRT row. When the map loads, every value in it must be in the O3 Delivery Device list; if not,
     the run aborts.
   - **Structure set and structures.** Written only when the RTSTRUCT was read. The existing structures are deleted
     first, then the set (FK order), then the new ones are inserted:
     - `RTPlanningStructureSet`: `Name` = `StructureSetLabel`, `DICOMRS` = RTSTRUCT SOP Instance UID.
     - One `RTPlanningStructure` per ROI, with `Name` = ROI name. `TypeId` maps PTV/CTV/GTV/ITV → Target, ORGAN/AVOIDANCE → Organ At Risk,
       MARKER/REGISTRATION/ISOCENTER → Image Guidance, and CONTROL/DOSE_REGION → Dose Tuning. Anything else is NULL.
   - **DVH rows.** One template per plan (user decision). When the DVH step succeeded, delete all of the plan's DVH
     rows by `RTTreatedPlanId`, in FK order: `DVHIngestSource` (through the plan's curve IDs), then `DVHMetric`, then
     `DVHCurve`. Then insert the new ones. Re-running a plan with a different template switches it to that template.
     If the DVH was skipped, nothing is deleted.
   - **Slots.** Every grouped structure and every Rx target gets one.
     - Each plan's members fill slots in member order, using only members that are present and **non-empty** (at
       least one contour).
     - The slots are named `<group>`, `<group> #2` and so on, and more than one member logs a multi-match warning.
     - An Rx target's slot is its ROI name.
     - (`RTTreatedPlanId`, `StructureName`) must be unique within a run. If a target ROI name collides with a group
       slot, the target becomes `<ROI name> (Rx)`.
8. **CLI.** `py-o3 ingest-dicom <folder> --template <name> [--dry-run] [--report <path>] [--json-out <path>]`.
   - `--dry-run` computes everything and never opens a DB connection.
   - `--json-out` writes the computed slots and metrics per plan ordinal. It is a PHI file and goes where the user
     chooses.
   - The exit code is 0 when every plan was written or had only parts skipped with a reason, and non-zero when any
     plan was refused.

## Acceptance criteria

- **AC1. Discovery.**
  - UID pairing works on a synthetic DICOM_Transport-style flat folder and on an rt-dataprep `plan_<n>/` tree.
  - Two eligible doses → DVH skipped. A mismatched `PatientID` or `FrameOfReferenceUID` → plan refused.
- **AC2. Templates.** All vendored templates load, and every rewritten pattern compiles. The hash test fails when a
  vendored file changes.
- **AC3. Conformance.**
  - Every `<ID> => <Group>`, `<ID> => -` and `!exclude` case in the vendored `StructureIdVariants.txt` passes.
  - No template has overlaps, and every group owns its own name.
- **AC4. Matcher rules.**
  - A blank rule is inactive.
  - On timeout, an Include counts as no match and an Exclude counts as a match.
  - An invalid pattern never matches and is reported.
  - `\z` → `\Z`: `Parotid-L` and `Lung - Right` stay in their groups, and `Lung-GTV` is excluded.
- **AC5. Uniform dose, 5000 cGy, contour planes at slab centers.**
  - A 30 mm cube with planes at z = 1.5, 4.5, …, 28.5 mm has a volume of 27.0 cc ±1%, and every D metric equals
    5000 cGy ±0.5%.
  - A sphere of radius 20 mm, with planes every 2 mm at slab centers, has a volume of 33.51 cc ±2%.
- **AC6. In-plane x-gradient over the cube.**
  - `DMean` and `DMedian` equal the mid-dose ±0.5%.
  - `D100%` and the maximum are within one 0.5 mm sample of the analytic minimum and maximum.
  - `V<mid>cGy[%]` = 50% ±1%.
- **AC7. z-gradient.** On a dose grid with 3 mm frames and contour planes between frames, `DMean` equals the analytic
  mean ±0.5%. This proves the interpolation between frames.
- **AC8. Hole and partial grid.**
  - A hole contour (even-odd) gives the outer volume minus the inner, ±1%.
  - A cube half outside the dose grid stores `in_grid_fraction` 0.50 ±0.02 and `Volume` equal to the in-grid cc, and
    its % metrics are relative to the in-grid part.
  - A structure fully outside the grid skips its slot with a reason, and the rest of the plan is still written.
- **AC9. Dose grid handling.**
  - Oblique dose, RELATIVE units, a truncated or oversized pixel buffer, and DoseType ERROR each skip the DVH with a
    reason, and none of them raises.
  - The same phantom on a grid flipped in x, y or both (IOP ±1), with frames stored in descending z, gives the same
    metrics as the unflipped grid, ±0.1%.
- **AC10. Metric parser.** Every vendored objective parses, and an unknown string fails at load. `Dxcc` larger than
  the volume writes no row.
- **AC11. Writer, against a mocked cursor.**
  - All SQL is parameterized.
  - Zero patients, more than one patient, a missing plan, or a plan belonging to another patient → refused, with no
    writes.
  - One transaction per plan, and an exception rolls it back.
  - A re-run deletes the plan's sidecar, metric and curve rows, in that order, before it inserts.
  - Structures are deleted before the structure set.
  - A skipped DVH deletes nothing.
  - The EBRT step only `UPDATE`s.
- **AC12. Schema conformance.** Every table and column name the writer uses appears in the DDL that
  `KeyElementTableCreator(MSSQL, phi_allowed=True)` generates from `O3_20250128_Fixed.json`, or in the
  `DVHIngestSource` DDL. Every NOT NULL column of an inserted table gets a value. `CummulativeDVH` parses as
  `dose,volume%` pairs separated by `;`, starts at 100% and is non-increasing.
- **AC13. Slots.**
  - `Rectum` + `Rectum1` → `Rectum` and `Rectum #2`, with a warning.
  - An empty `Rectum` + `Rectum1` → a single slot, `Rectum`, filled by `Rectum1`.
  - A target ROI name that collides with a slot gets the `(Rx)` suffix.
- **AC14. No PHI in logs or stdout.** No log record or stdout line in the suite contains the synthetic MRN, the name,
  any UID or the input path (checked with caplog and capsys). This includes the refusal and exception paths.
- **AC15. Dry run.** `--dry-run` never constructs `MSSQLConnection`, and `--json-out` matches its documented schema.
- **AC16. Eclipse comparison.** `scripts/compare_eclipse_dvh.py` reads an Eclipse DVH text export plus `--json-out`
  output and prints per-metric differences against a tolerance argument. It is tested with a synthetic export, and
  real exports are never committed.

## Failure handling

| Failure | Behavior |
|---|---|
| Unreadable or non-DICOM file | Skipped and counted |
| RTPLAN without RTSTRUCT or RTDOSE | Plan columns written; the missing parts skipped with a reason, existing rows untouched |
| Unusable dose (summation, type, units, orientation, truncated) | DVH skipped with a reason |
| PatientID or FrameOfReference mismatch across files | Plan refused, nothing written |
| Patient or plan not matched, or mismatched | Plan refused, nothing written, non-zero exit |
| DB error mid-plan | Rolled back, plan refused, the run continues |
| Template invalid | The run aborts before any DICOM is read |
| O3 database without the coded foreign keys, or O3 unreachable at the coded-schema probe (2026-12-18, #253) | The run aborts before the first plan, exit 2, nothing written, no report |

In stdout and logs, each case appears as `plan #<n>: <outcome> (<reason>)`. `--report` adds the folder path.

## Delivery and validation

0. The `DVHIngestSource` DDL (generated by `py-o3`) is applied once to the deployed O3 database.
1. The user runs `--dry-run --json-out` on a few real plans per site.
2. They run `scripts/compare_eclipse_dvh.py` against the Eclipse DVH exports locally.
3. The real DB write follows once the comparison agrees.

The tolerance is the user's call, passed as an argument.

## Open questions

- Waiting on the user before vendoring (blocks AC2 and AC3): `StructureIdVariants.txt`, `Default.json`,
  `REFERENCES.md`, and the DVHMetrics commit SHA. The five site templates are in hand.
- The Eclipse comparison tolerance per metric type (a run-time argument, not code).
- The end-cap convention. None is assumed, and the Eclipse comparison decides.
- Whether Eclipse fills `ReferencedROINumber` in `DoseReferenceSequence`. If not, most plans get no target metrics, and
  the first dry run will show it.

## Deferred

- Parquet curve export.
- Plan sums, BEAM-summation doses, brachy and proton plans.
- Non-axial dose grids.
- Numba acceleration.
- PostgreSQL writer.
- Instance-link FK columns (DVH ↔ structure). For now the ROI is carried in `DVHIngestSource`.
