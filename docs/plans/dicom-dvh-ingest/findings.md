# Findings: dicom-dvh-ingest

Spec: `docs/specs/2026-12-02-dicom-dvh-ingest.md` (REVIEWED). Plan: `docs/plans/dicom-dvh-ingest/plan.json`.

Summary: `py-o3 ingest-dicom` reads RTPLAN/RTSTRUCT/RTDOSE from a DICOM_Transport or rt-dataprep folder, pairs
them by UID, matches structures to TG-263 groups with the vendored DVHMetrics templates (`regex` package, `\z`->`\Z`,
fullmatch, IGNORECASE, 100 ms timeout), computes DVHs with an in-house NumPy scanline rasterizer streamed into a
0.1 cGy histogram, and writes plan DICOM fields, structure set/structures, DVH curves (O3 `dose,vol%;` pairs),
DVHIngestSource provenance and DVH metrics into the O3 MSSQL DB, one transaction per plan. Refuse loudly on any
ambiguity. No PHI (MRN, names, UIDs, paths, ROI names, exception messages) in logs or stdout.

Pre-flight facts (orchestrator, 2026-12-02):
- A throwaway prototype of the matcher (regex + `\z`->`\Z` + fullmatch + first-group-wins) passed all 370 fixture
  IDs and all !exclude cases across all 16 vendored templates with 0 failures.
- Baseline: `uv run --extra dev pytest -q --tb=short` has one pre-existing failure,
  tests/test_table_generator.py::TestSQLTableBase::test_unknown_dialect_name_raises (mock lacks spec=SQLDialect);
  task-01 fixes it.
- Generated MSSQL column names (KeyElementTableCreator, phi_allowed=True): RTTreatedPlan(RTTreatedPlanId, RTCourseId,
  DicomPlanUID, DicomDoseUID, DoseCalculationVoxelSize, PatientPositionId ...), RTCourse(RTCourseId, PatientId ...),
  Patient(PatientId, MRN ...), RTTreatedPlanDetailsXRT(RTTreatedPlanId, DeliveryDeviceId ...),
  DVHCurve(RTTreatedPlanId, StructureName, Volume, DoseUnitsId, AlphaBeta, MinDose, MaxDose, MeanDose, STDevDose,
  MedianDose, CummulativeDVH, HistoryUser), DVHMetric(RTTreatedPlanId, StructureName, Name, Value, HistoryUser),
  RTPlanningStructureSet(RTTreatedPlanId, Name, DICOMRS, HistoryUser), RTPlanningStructure(RTPlanningStructureSetId,
  Name, TypeId, PlanningStructureGenerationId, HistoryUser).

Subagents: append under `## <task-id>` (append only): files changed, decisions, gotchas.

## task-01

Files changed: `pyproject.toml`, `uv.lock` (deps `pydicom>=3`, `numpy>=2.2.6`, `regex>=2026.9.29`; resolved pydicom 3.0.2),
`src/dicom_ingest/{__init__,models,run_log}.py`, `tests/test_dicom_ingest_run_log.py`, `tests/test_table_generator.py`
(baseline repair: `MagicMock(spec=SQLDialect)` + import; full suite 429 passed).

API contract (import as `from dicom_ingest.models import ...` / `from dicom_ingest import run_log`):

- `models.PlanStatus(str, Enum)`: `WRITTEN="written"`, `PARTIAL="partial"`, `REFUSED="refused"`.
- `models.RoiFacts(number:int, name:str, interpreted_type:str|None=None)`.
- `models.StructureSetFacts(label:str, uid:str, rois:list[RoiFacts]=[])`.
- `models.PlanFacts(plan_ordinal:int, patient_id:str, rtplan_uid:str, rtdose_uid=None, dose_pixel_spacing:tuple[float,float]|None=None,
  patient_position:str|None=None, machine_name:str|None=None, structure_set:StructureSetFacts|None=None, dvh_status:str="pending",
  skip_reasons:list[str]=[])`. `dvh_status` values: `"pending"` (not attempted), `"ok"`, `"skipped"`.
- `models.SlotResult(slot_name, roi_name, roi_number, group_name, objectives=[], min_dose=None, max_dose=None, mean_dose=None,
  stdev_dose=None, median_dose=None, in_grid_fraction=None, total_volume_cc=None, volume_cc=None, curve=None, metrics={}, skip_reason=None)`.
  `group_name` is the template group, or the Rx type (PTV/CTV/GTV) for an Rx target. `metrics` is objective string -> float|None
  (None = no value, writer skips the row and warns). `volume_cc` is the IN-GRID volume (`DVHCurve.Volume`); `total_volume_cc` is the
  whole contour volume (`DVHIngestSource.TotalVolumeCC`). Doses cGy, volumes cc. A skipped slot has `skip_reason` set, numbers None.
- `models.PlanOutcome(status:PlanStatus, reasons:list[str]=[])`. Folder path for `--report` is not in the models (task-09 may add).
- `run_log.configure_pydicom()`: reading validation IGNORE, `pydicom` logger level > CRITICAL, `warnings.filterwarnings("ignore", module="pydicom")`.
  Process-global, never undone; the CLI calls it once at startup, before any `dcmread`. Tests that call it must restore state
  (see the `pydicom_defaults` fixture in `tests/test_dicom_ingest_run_log.py`).
- `run_log.format_plan_message(ordinal:int, outcome:str|Enum, reason:str) -> "plan #<n>: <outcome> (<reason>)"` (one reason; join several
  with `"; "` yourself, with fixed strings only).
- `run_log.log_plan(logger, ordinal, outcome, reason, level=logging.INFO)`; `run_log.log_plan_exception(logger, ordinal, exc)` logs
  `plan #n: refused (<ExcClassName>)` at ERROR with no traceback; `run_log.exception_reason(exc) -> class name`.
- `run_log.slot_ref(slot_index:int, roi_number:int|None=None) -> "slot #i"` / `"slot #i (ROI n)"`.

Gotchas:

- An Rx target's slot name IS the ROI name (free text), so never log `slot_name`; use `slot_ref` or the template group name.
- Never use `logger.exception` or `exc_info=True` anywhere in the ingest: the traceback text quotes the exception message.
- With IGNORE mode set, the `warnings` filter is belt-and-suspenders (IGNORE alone already stops the invalid-VR warnings in
  pydicom 3.0.2); the `pydicom` logger level matters for log records. Warnings from pydicom are attributed to `pydicom.valuerep`.
- pytest's `recwarn` installs an "always" filter at setup; call `configure_pydicom()` in the test body (not an earlier fixture).
- `uv add` rewrote `uv.lock` heavily (about 790 lines changed); expected, not an error.

## review-group-1
Wave review PASS (no BLOCKING). Orchestrator fixes before group 2:
- PlanFacts gained `rtplan_path`, `rtstruct_path`, `rtdose_path` (task-07 fills them; task-09 reads them; `--report`
  shows only the RTPLAN directory).
- Dose-acceptance contract: task-07 sets `rtdose_uid`/`dose_pixel_spacing`/`rtdose_path` only when exactly one
  eligible RTDOSE is paired; task-09 resets `rtdose_uid` and `dose_pixel_spacing` to None when task-05 rejects the
  grid; task-08 writes DicomDoseUID/DoseCalculationVoxelSize only when both are non-None.
- Trivial: run_log helper docstrings gained Args sections; log_plan_exception uses PlanStatus.REFUSED.
- PHI contract for task-09: catch every per-plan exception (log class name only) and wrap `main` so no traceback
  with a message reaches stderr; `log_plan(reason=...)` must only receive fixed strings.
- Deferred (file as `hardening` issue in review round): add a test that depends on the pydicom warnings filter /
  logger silencing (e.g. bogus SpecificCharacterSet → "Unknown encoding" warnings from pydicom/charset.py).

## task-03

Files changed: `src/dicom_ingest/templates.py`, `tests/test_dicom_templates.py` (112 tests; full suite 541 passed).
Vendored files untouched.

API (import as `from dicom_ingest import templates`):

- `load_shipped_template(name) -> Template` (name case-insensitive; `TemplateError` lists the known names),
  `shipped_template_names() -> list[str]` (16 stems, includes `Default`), `load_template(path)`, `parse_template(name, data)`.
  `TemplateError(ValueError)` messages hold template names/group names/patterns only, never structure IDs.
- `Template(name, groups: tuple[Group], structures: dict[id, tuple[str]], targets: dict["PTV"|"CTV"|"GTV", tuple[str]])`;
  `template.target_objectives("PTV")` returns the objective strings (empty tuple for any other type). Task-04 parses the
  objective strings; `Group.objectives` and `target_objectives` give them verbatim (trimmed).
- `Group(name, rules, members, priority, objectives)`, `Rule(type, mode, text).matches(id)`.
- `resolve_groups(template.groups, structure_ids, patient_counts=None) -> Membership` for task-07 (one structure set =
  cohort of 1, so omit `patient_counts`). Pass every ROI name of the set (a plain `Iterable[str]`).
  `membership.groups` has one `ResolvedGroup(name, members)` per template group in template order (empty groups kept);
  `members` are the IDs in member order, first spelling kept for IDs that differ only in case; the first is the
  representative. `membership.members_of(group_name)`, `membership.group_of(roi_name)` (case-insensitive, None if
  ungrouped), `membership.ungrouped`, `membership.overlaps`. Ownership of an ID does not depend on the other IDs, so
  task-07 can resolve all ROI names, then drop empty structures from each `members` list and keep the order
  (`<group>`, `<group> #2` ...). Overlaps log one warning with group names and a count only.
- `templates.reset_cache()` clears the compiled-pattern cache and warn-once set; `templates.MATCH_TIMEOUT` (0.1 s) is
  read at call time (tests shrink it). `validate_regex(p) -> error text | None`, `rewrite_pattern(p)`.

Decisions:

- The loader also rejects an invalid Regex rule (`TemplateError` naming group and pattern), matching the C# parse and
  the spec's "Template invalid -> run aborts". The matcher still treats an invalid pattern as never matching, warning
  once (logs the template pattern, not any ID) - reachable only via hand-built `Rule`s.
- Rule type/mode names are accepted case-insensitively and trimmed (C# does too), stored in canonical spelling.
- `\z` rewrite only touches an odd-length backslash run before `z` (`\\z` stays: escaped backslash + literal z).
- Member-order last key uses `.upper()` (OrdinalIgnoreCase upper-cases); group/ID comparisons use `.lower()`.
- Compiled `regex` pattern objects are cached by stripped text; `compiled.fullmatch(id.strip(), timeout=...)` with
  IGNORECASE is the same as `regex.fullmatch(pattern, id.strip(), flags=IGNORECASE, timeout=0.1)`.

Gotchas:

- Plan criterion 1 says "17 templates"; the vendored folder has 16 `*.json` (matches SOURCE.md and the C# lists:
  9 conventional incl. Default + 7 stereotactic). Tests assert the 16.
- Installed `regex` 2026.12.2 already accepts `\z` (strict end of string) natively, so the documented rewrite is
  harmless but not strictly needed with this version; kept as specified.
- `regex` short-circuits `(a+)+b` on an ID with no `b` (instant no-match); the timeout tests use `(?:a|aa)+c` against
  60 `a` + `b`, which really backtracks.
- The shipped `Lung - Right` lands in group `Lung_R` and `Parotid-L` in `Parotid_L`; `Lung-GTV` in `Lungs-GTV`
  (not `Lungs`), per the fixture.
- Tests were written after the module in one pass (no observed RED run); all 112 pass, and the failures hit while
  adjusting the tests were test-expectation errors, not module bugs.

## task-02

Files: `tests/dicom_ingest_fixtures.py` (builders), `tests/test_dicom_ingest_fixtures.py` (34 tests; full suite 463 passed).
Import: `from tests.dicom_ingest_fixtures import ...` (tests/ is a package; rootdir is on sys.path). Files are written with
`save_as` (preamble + file meta, Explicit VR LE), so tests read exactly what real input has. No dates are written.
Defaults: PatientID `SYNTHETIC_PATIENT_A`, name `SYNTHETIC^PATIENT^A`, all UIDs from `generate_uid()`.

Builder API (all builders return `BuiltFile(path, sop_instance_uid, study_instance_uid, series_instance_uid,
frame_of_reference_uid, patient_id, referenced_uid)`; `referenced_uid` is the cross-reference UID embedded: plan->struct, dose->plan):

- `build_rtstruct(path, rois, *, patient_id, label="SYNTHETIC_SS", sop_instance_uid, study_instance_uid, series_instance_uid,
  frame_of_reference_uid, include_roi_sequence=True, include_observations=True)`. FrameOfReferenceUID is written to
  `ReferencedFrameOfReferenceSequence[0].FrameOfReferenceUID` AND each `StructureSetROISequence[i].ReferencedFrameOfReferenceUID`
  (no top-level FrameOfReferenceUID: not an RTSTRUCT attribute). `include_roi_sequence=False` drops StructureSetROISequence;
  `include_observations=False` drops RTROIObservationsSequence.
- `RoiSpec(number, name, contours=[], interpreted_type="ORGAN", observation=True)`: `observation=False` skips that ROI in
  RTROIObservationsSequence; empty `contours` gives a ROIContourSequence item with no ContourSequence.
- `ContourSpec(points (N,3) mm, geometric_type="CLOSED_PLANAR", number_of_points=None (override => mismatch), empty_data=False)`.
- Shapes (each returns `list[ContourSpec]`): `box_contours(center, size, plane_spacing=3.0, z_planes=None)` (cube = equal size),
  `ring_contours(center, outer_size, inner_size, plane_spacing, z_planes)` (outer CCW + inner CW per plane),
  `sphere_contours(center, radius, plane_spacing=2.0, z_planes=None, n_points=180)`, `polygon_contour(xy, z, **ContourSpec kw)`
  (arbitrary polygon, single contour), `rect_xy`, `plane_centers(z_min, z_max, spacing)` (slab centers: 0..30 by 3 -> 1.5..28.5).
- `build_rtplan(path, *, patient_id, label, dose_references=(), patient_position="HFS" | list | None, machine_name="SYNTHETIC_LINAC" |
  list | None, referenced_structure_set_uid=None, sop/study/series/frame_of_reference uids)`. `DoseRef(roi_number|None, target_dose_gy=60,
  reference_type="TARGET")`: `roi_number=None` writes COORDINATES with no ReferencedROINumber; else VOLUME + ReferencedROINumber.
  `dose_references` None/empty omits the sequence; `patient_position=None` omits PatientSetupSequence (list => several setups);
  machine name goes to `BeamSequence[i].TreatmentMachineName` (one beam per name; None => no BeamSequence);
  `referenced_structure_set_uid=None` omits ReferencedStructureSetSequence. TreatmentMachineName is SH: keep it <= 16 chars.
- `build_rtdose(path, dose_gy [frames,rows,cols] FILE order, *, pixel_spacing=(row, col), image_position, orientation=(1,0,0,0,1,0),
  frame_offsets=None (written verbatim as GridFrameOffsetVector; default frame_spacing*arange), frame_spacing=2.5, patient_id,
  dose_units="GY", dose_type="PHYSICAL", summation_type="PLAN", bits_allocated=32|16, dose_grid_scaling=None (default max/(2**bits-1)),
  pixel_byte_delta=0, referenced_plan_uid=None, uids...)`. Oblique orientation, odd PixelSpacing, absolute offsets, RELATIVE/ERROR/
  FRACTION values are all just arguments. `referenced_plan_uid=None` omits ReferencedRTPlanSequence.
- `field_dose(field_fn(X,Y,Z)->Gy, x_axis, y_axis, z_axis, *, flip_x=False, flip_y=False, descending=False, offsets="relative"|"absolute")`
  returns a kwargs dict for `build_rtdose(path, **d)`: samples a patient-space field on ascending uniform axes and lays it out with
  the requested flips (cosine -1 + image position at the high end), descending frame storage, and relative (distance along the
  row x column normal; negative with exactly one flipped axis) or absolute (patient z) GridFrameOffsetVector. Mutate the dict
  (`d["pixel_spacing"] = ...`, `d["orientation"] = ...`) for oblique/odd-spacing negatives. Use this for flip/descending
  equivalence tests (task-05/06): all 8 combos are verified to describe the same patient-space field.
- Layouts: `plan_dir(root, layout="transport"|"dataprep", patient_folder="SYNTHETIC_PATIENT_A", plan_number=1)`;
  `build_plan_set(root, *, layout, patient_folder, plan_number, rois=() | None, dose=None | dict, plan_kwargs, struct_kwargs,
  dose_kwargs) -> PlanSet(directory, plan, struct, dose, frame_of_reference_uid, study_instance_uid)`. It writes a consistent trio (shared
  PatientID/Study/FoR; plan->struct and dose->plan references) and the three `*_kwargs` dicts override any builder argument
  (e.g. `dose_kwargs={"patient_id": "SYNTHETIC_OTHER"}`, `plan_kwargs={"referenced_structure_set_uid": generate_uid()}` or `None`).
  `rois=None` => no RTSTRUCT file (plan still references one); `dose=None` => no RTDOSE. `dose` is a kwargs dict (e.g. from
  `field_dose`). Names: transport `RP.<uid>.dcm`/`RS.<uid>.dcm`/`RD.<uid>.dcm` (flat; several plans coexist); dataprep
  `plan_<n>/RP.dcm|RS.dcm|RD.dcm`. Extra files (second dose, duplicate SOP copy via `shutil.copy`) go next to the set using a builder with
  `path=ps.directory / "RD_2.dcm"` (pass `sop_instance_uid=` to duplicate a UID).

Gotchas:

- Odd `pixel_byte_delta` cannot be built: the writer pads an odd-length OW value back to even (-1 byte reads back at full length;
  +1 reads back +2). Use even deltas; the "expected+1" boundary is only reachable for 8-bit data, which the builder does not offer.
- An empty ContourData (`empty_data=True`) reads back as `None` (vault note); NumberOfContourPoints is then 0.
- DICOM SH values are limited to 16 chars; pydicom warns (UserWarning) on write for longer ones.
- The task was written tests+code together; RED-first was not run separately (builders and their tests are one unit).

## task-08

Files: `src/dicom_ingest/o3_writer.py`, `src/dicom_ingest/coded_values.py`, `src/Resources/delivery_device_map.json` (`{}`),
`src/sql/data_model_to_sql/table_generator.py` (+`DVHIngestSource(CustomTable)`), `src/api/workflow.py`
(+`dvh_ingest_source_table(sql_server_type) -> [CREATE, ALTER ... FK]`; `create_tables` unchanged), `tests/test_dicom_o3_writer.py`
(full suite 491 passed).

Writer API (for task-09):
- `from dicom_ingest.o3_writer import O3Writer`; `O3Writer(connection_factory, template_name, machine_map=None)`.
  `connection_factory()` must return a NEW autocommit-off DB-API connection per call (writer calls it once per plan and closes it):
  `MSSQLConnection.create_connection(ServerToConnect.O3).connection` is the factory (do not call it; pass the bound method).
- `write_plan(facts: PlanFacts, slots: list[SlotResult]) -> PlanOutcome`. Never raises. It LOGS the final line itself
  (`plan #n: written|partial|refused (<reasons joined by "; ">)`, ERROR for refused, plus WARNINGs for skipped parts), so the CLI should
  only aggregate outcomes, not re-log them. DVH rows are written only when `facts.dvh_status == "ok"` (anything else deletes nothing and
  makes the plan PARTIAL). Slots with `skip_reason` write nothing (PARTIAL). PARTIAL also when no structure set was read or
  `facts.skip_reasons` is non-empty. Unmapped machine/position and a missing EBRT row only warn (plan can still be WRITTEN).
- A non-skipped slot with any None of volume/min/max/mean/stdev/median/curve/in_grid_fraction/total_volume_cc refuses the plan
  BEFORE connecting (those columns are NOT NULL).
- `coded_values.load_delivery_device_map(path=None) -> dict` raises `DeliveryDeviceMapError` (ValueError) on a bad value: call it at
  CLI startup and abort the run. Also exports `HISTORY_USER`, `POSITION_MAP`, `STRUCTURE_TYPE_MAP`, `DELIVERY_DEVICES`.
- DDL to apply once: `workflow.dvh_ingest_source_table(SupportedSQLServers.MSSQL)` (task-09 can add it to the `generate` command output).

Decisions / gotchas:
- Identity ids come from `INSERT ... OUTPUT INSERTED.<Id> VALUES (...)` + `fetchone()` (SCOPE_IDENTITY is lost across separate
  pyodbc executes). OUTPUT without INTO fails if the table has enabled triggers; the generated DDL has none.
- DoseCalculationVoxelSize = mean of the two PixelSpacing values, passed as a float parameter.
- EBRT "no row" is detected by `cursor.rowcount == 0` after the UPDATE.
- Plan update SET clause is assembled from literal column names only; values are always `?` parameters.
- Schema test tokenizes every executed statement and requires each identifier to be a DDL table/column (or SQL keyword).
- Corrected counts after review: 113 tests in `tests/test_dicom_templates.py`, full suite 542 passed.
- task-07 gotcha: ROI names that differ only in case collapse into one member (first spelling kept), so map members
  back to ROIs case-insensitively. The loader's invalid-regex rejection and case-insensitive type/mode acceptance are
  design additions beyond the plan's loader criterion; the planner may rule on them (rejection is about four lines).

## review-group-2
Wave review PASS (no BLOCKING). Orchestrator fixes:
- Writer: `dvh_status == "ok"` with no writable slots now deletes nothing and reports PARTIAL ("no DVH slots to
  write") instead of wiping existing DVH rows (tested).
- Builder: `field_dose(offsets="absolute")` raises ValueError when either axis is flipped (absolute form is only
  defined for [1,0,0,0,1,0]); layout test now also covers flip_y+descending and all three flips.
Contracts for later tasks:
- task-06/09: convert every numeric that reaches SlotResult/PlanFacts to plain Python float/int (pyodbc rejects
  numpy.float32/int64).
- task-07/09: `skip_reasons` and slot `skip_reason` must be fixed strings (they reach the log and outcome verbatim).
- task-09: the writer logs each plan's final `plan #n:` line itself; aggregate outcomes, don't re-log them.
Deferred (hardening): `position_to_o3` doesn't strip/upper-case (pydicom already strips; harmless); real-DB check of
`OUTPUT INSERTED` on system-versioned tables.

## task-05

Files: `src/dicom_ingest/dose_grid.py`, `tests/test_dicom_dose_grid.py` (48 tests; full suite 693 passed in the task-05 worktree).
RED was run first (module missing -> collection ImportError), then GREEN; two later test fixes were test errors (an in-grid y
coordinate, a docstring that contained the word the source-scan test forbids), not reader bugs.

Reader API (`from dicom_ingest.dose_grid import read_dose_grid, DoseGrid, DoseGridResult`):

- `read_dose_grid(source) -> DoseGridResult(grid, reason)`. `source` is a path or an already-read `pydicom.Dataset`. Never raises:
  exactly one of `grid` / `reason` is set. Reasons are module-level fixed strings (`dose_grid.SUMMATION`, `DOSE_TYPE`, `UNITS`,
  `SCALING`, `ORIENTATION`, `GEOMETRY`, `OFFSETS`, `ABSOLUTE_OFFSETS`, `PIXEL_FORMAT`, `PIXEL_LENGTH`, `UNREADABLE`); safe for
  `PlanFacts.skip_reasons`. Any unexpected parse exception becomes `UNREADABLE` (the message is dropped, it can quote values).
- `DoseGrid.dose_cgy`: float64 `[nz, ny, nx]` in cGy (pixel x DoseGridScaling x 100), already reordered so `x`, `y`, `z` (1-D float64
  arrays, mm) are strictly ascending. `DoseGrid.pixel_spacing`: `(row spacing, column spacing)` as plain Python floats, ready for
  `PlanFacts.dose_pixel_spacing`.
- `DoseGrid.sample(points) -> ndarray`: trilinear dose (cGy) at points `(N, 3)` of patient `(x, y, z)` mm; NaN outside the span of
  voxel centers (inclusive within 1e-6 mm, no extrapolation, matching the spec's in-grid rule). `DoseGrid.contains(points) -> bool mask`.
  Task-06 can use either these or the raw `dose_cgy` + axes. Convert results to Python float before they reach SlotResult.

Decisions:

- Relative form is used when `|GridFrameOffsetVector[0]| <= 1e-6`: `z = IPP[2] + offset * (cx*cy)` (the row x column normal is
  `(0,0,cx*cy)`). Absolute form only for identity orientation with `offset[0] == IPP[2]`; every other case is rejected (a first element
  that is neither 0 nor IPP z is rejected too).
- Orientation must be `[+-1,0,0,0,+-1,0]` within 1e-3; swapped row/column axes (`[0,1,0,1,0,0]`) and `[1,0,0,0,0,1]` are rejected.
- Accepted: `DoseSummationType == PLAN`, `DoseType` PHYSICAL or EFFECTIVE (spec section on pairing), `DoseUnits == GY` only.
- Pixels are read from `ds.PixelData` bytes (never `pixel_array`): 8/16/32 bit, signed or unsigned, byte order from the transfer
  syntax, compressed syntaxes rejected. Length rule `expected <= len <= expected + 1`; the first `expected` bytes are used.
- Duplicate or non-increasing frame positions after sorting are rejected (`OFFSETS`). A multi-frame dose without a
  GridFrameOffsetVector is rejected; a single-frame dose without one is treated as `[0]`. A single-frame grid is accepted and
  `sample` only returns values at exactly that z (task-06 decides whether one plane is usable).
- Multi-valued tags go through `np.asarray(value, dtype=float)` (list, pydicom MultiValue and scalar alike); a test greps the source
  for the class name `MultiValue` to keep it that way.

Gotchas:

- The "expected+1" boundary is tested on an 8-bit 3x3x3 grid (27 bytes, odd): in memory (28 and 29 bytes) and through
  `save_as`, where pydicom's own pad byte yields exactly expected+1. The builder itself still cannot make odd deltas.
- `ruff check src tests` exits non-zero on the baseline (49 pre-existing findings in other files: unused imports, import order);
  the two task-05 files are clean. Not touched because they are outside the task-05 file set.

## task-04

Files: `src/dicom_ingest/metrics.py`, `tests/test_dicom_metrics.py` (138 tests; full suite 783 passed in the worktree). RED run
observed (ModuleNotFoundError) before the module was written.

Accumulator API (`from dicom_ingest.metrics import DoseAccumulator, parse_metric, evaluate_metrics, Metric, MetricParseError`):

- `acc = DoseAccumulator()`; `acc.add(dose_cgy, weight_cc)` per chunk (array-likes, same length; weight = voxel/sample volume in cc).
  Zero-weight samples are ignored; empty chunks are no-ops; NaN/inf, dose < 0 or > `MAX_DOSE_CGY` (100000), weight < 0 or a length
  mismatch raise `ValueError` and leave the accumulator untouched.
- `acc.empty` (no weighted sample yet). Every statistic/metric below raises `ValueError` on an empty accumulator: task-06 must check
  `acc.empty` and skip the slot with its fixed reason BEFORE reading anything.
- Exact stats (plain float): `minimum`, `maximum`, `mean`, `stdev` (population, variance clamped >= 0), `total_volume_cc` (= in-grid
  volume, `SlotResult.volume_cc`), `median` (= D50%); raw sums `sum_w`, `sum_wd`, `sum_wd2`; `histogram_bytes`.
- Histogram: `volume_at_dose_cc(d)`, `volume_at_dose_pct(d)` (dose >= d), `dose_at_volume_pct(x)` (0..100), `dose_at_volume_cc(x)`
  (None when x exceeds the volume), `curve_string()` (-> `SlotResult.curve`).
- Metrics: `parse_metric(text) -> Metric(text, kind, value)` (`Metric.evaluate(acc)`), `evaluate_metrics(objectives, acc) ->
  {objective: float | None}` which is exactly `SlotResult.metrics`; `None` means no row (writer warns). It raises `MetricParseError`
  (ValueError) for an unparseable objective, so parse every objective of the chosen template once at startup (run abort) with
  `parse_metric`. Task-06 still logs the "Dxcc above volume" warning (group name + count only; the accumulator does not log).
- `total_volume_cc` is the in-grid volume; the whole-contour volume and `in_grid_fraction` are task-06's job.

Decisions:

- Mean/SD use sums shifted by the first sample (mathematically the same as sum(w d), sum(w d^2); the raw sums are also kept). The
  textbook form loses ~1e-9 relative precision at 5000 cGy with 1 cGy spread, and a uniform dose now gives SD exactly 0 and a mean
  exactly equal to the dose (no epsilon special case).
- "Identical in one chunk or ten": identical bit for bit when the sums are exact (tested with dyadic values) and equal to
  rtol 1e-12 otherwise (float summation order differs by chunking). Min/max are always identical.
- Bin index = floor(d*10 + 1e-6) so a dose exactly on an edge (3.0, 0.3) lands in the upper bin; effect < 1e-7 cGy.
- `V(d)`: d <= min -> whole volume, d > max -> 0, else exact bin sums above plus linear share of the bin containing d. At integer
  cGy (curve points) that is exact bin sums. `D(x)`: from the top bin down, linear in the bin, then clamped to [min, max] (so a
  uniform dose gives D<x> exactly equal to the dose). x at or above the total volume (rtol 1e-9) returns the exact minimum
  (D100%, Dxcc with x == volume); x == 0 returns the maximum.
- `D<x>%` with x > 100 is a parse error (grammar-conformant but meaningless). Parsing is strict: case-sensitive, no whitespace, ASCII
  digits only, bracket literal required (`D95%` and `D95%[Gy]` are rejected). Numbers must be `digits[.digits]`.
- Curve stops at the first pair that PRINTS `0.0000` (a nonzero tail below 5e-7 % prints as 0 and ends the list); the example
  `0,100.0000;1,100.0000;2,100.0000;3,100.0000;4,0.0000` holds.
- Histogram capacity is bounded by the dose range (`MAX_DOSE_CGY` -> <= 8 MB), not by sample count.

Gotchas:

- `uv run --extra dev ruff check src tests` reports 49 errors in files from earlier tasks/baseline (e.g. tests/test_patient.py F401),
  none in task-04 files; the hook only lints changed files. `ruff check` on the two task-04 files passes.
- Ruff B905: `zip()` needs `strict=`.

## task-07

Files: `src/dicom_ingest/discover.py`, `src/dicom_ingest/slots.py`, `tests/test_dicom_discover.py`, `tests/test_dicom_slots.py`
(77 new tests; worktree suite 723 passed; new files ruff-clean. `ruff check src tests` still reports 49 pre-existing errors
in files outside this task, e.g. `src/etl/*`, old tests, so that command does not exit 0 repo-wide). RED run observed first (ImportError).

API for task-09 (`from dicom_ingest.discover import discover`, `from dicom_ingest.slots import assign_slots`):

- `discover(folder) -> DiscoveryResult(plans: list[DiscoveredPlan], refused: list[RefusedPlan], files_seen, unreadable_files,
  other_files, duplicate_files)`. Raises `NotADirectoryError` (no path in the message) when `folder` is not a directory.
  `DiscoveredPlan(facts: PlanFacts, dose_reference_rois: list[int|None], nonempty_roi_numbers: frozenset[int])`.
  `RefusedPlan(plan_ordinal, reasons)`. Refused plans are NOT PlanFacts, so they cannot reach the writer. Ordinals 1..n are
  shared by both lists (a refused plan consumes one), assigned in sorted RTPLAN path order; the first copy in sorted path order
  wins for a duplicated SOPInstanceUID.
- Discovery itself logs `plan #n: refused (<reasons joined by "; ">)` at ERROR and one INFO summary of counts. It does NOT log skip
  reasons; those are in `facts.skip_reasons` and the writer warns for them. Task-09 should count `refused` toward the exit code and
  not re-log them. Reasons are module constants (`REASON_*`), all fixed strings.
- `PlanFacts` from discovery: `rtdose_*`/`dose_pixel_spacing` only for exactly one eligible paired RTDOSE; `structure_set`/`rtstruct_path`
  None when the RTSTRUCT is missing, ambiguous, or lacks StructureSetROISequence/RTROIObservationsSequence (skip reason set);
  `dvh_status` is `"skipped"` when either the structure set or the single dose is missing, else `"pending"`. `skip_reasons` order:
  structure reason first, then dose reason.
- `assign_slots(template, facts, dose_reference_rois, nonempty_roi_numbers) -> list[SlotResult]`: pass
  `discovered.dose_reference_rois` and `discovered.nonempty_roi_numbers`. Returns slots with slot_name/roi_name/roi_number/group_name
  (group name or Rx type)/objectives set and everything else unset (task-09 fills values or `skip_reason`). Empty list when no structure set.

Decisions (plan gaps the planner may rule on):

- models.py untouched: the three things it has no field for (refusal, dose-reference ROI numbers, ROIs with a contour) live in
  `DiscoveredPlan`/`RefusedPlan` in discover.py.
- Gate fails closed and runs on every part present, before the dose-count skip: PatientID of the plan + paired RTSTRUCT + every ELIGIBLE
  paired RTDOSE must be non-empty and equal; the RTSTRUCT's FoR set (ReferencedFrameOfReferenceSequence plus each
  StructureSetROISequence.ReferencedFrameOfReferenceUID) must equal exactly {the dose's FrameOfReferenceUID}, so a missing FoR on either
  side or an RTSTRUCT with two FoRs refuses. An ineligible dose (BEAM, ERROR, ...) is not gated. The RTPLAN's own FoR is not checked.
- An RTDOSE referencing more than one distinct plan (plan-sum style) is not paired with any of them (plan sums are Deferred); the
  plans then report "no RTDOSE found". An RTPLAN referencing several RTSTRUCTs gets a skip reason, not a guess.
- `patient_position` / `machine_name`: no task owned them, so discovery fills them only when all PatientSetupSequence / BeamSequence items
  agree on one value, else None (the writer warns on unmapped values).
- "Has a contour" = the ROIContourSequence item has at least one ContourSequence item (contour validity is task-04's job).
- Rx target rules: a reference to a missing ROI, an unknown ROI number, a non-PTV/CTV/GTV type (trimmed, case-insensitive) or an ROI with no
  contours warns (plan ordinal + ROI number only) and gets NO slot. Rx slots come after the group slots. Rx name collisions are compared
  ignoring case; if `<ROI name> (Rx)` is also taken the target is skipped with a warning (the spec does not define this; plan gap).
- ROIs whose names differ only by case each get a slot (members map back to every such ROI; ordered by template member order, then
  structure-set order).

Gotchas:

- `dcmread(..., stop_before_pixels=True, specific_tags=[...])` reads top-level tags only so CT series stay cheap, but ROIContourSequence is
  included (needed for "has a contour"), so the RTSTRUCT contour data is parsed once here and again by task-04.
- Any exception from `dcmread`/header extraction (not just InvalidDicomError) only counts the file; nothing from the exception is logged.
- The shipped `Default` template has no groups, so with it only Rx slots exist; `Pelvis - Prostate` groups Rectum, Rectum1, Bladder.
- Tests run `discover` on real files from the task-02 builders in both layouts; a spy on `discover.dcmread` asserts `stop_before_pixels=True`.

## review-group-3
Wave review PASS (no BLOCKING); all declared task-07/05 interpretations accepted. Orchestrator fixes:
- dose_grid rejects non-finite, negative, or > MAX_DOSE_CGY (1000 Gy) dose with fixed reason DOSE_RANGE, so an
  out-of-range dose skips only the DVH (and the dose is not "accepted") instead of raising later in
  DoseAccumulator.add and refusing the whole plan (tests for >max and signed -1 pixel).
- Renamed misleading test to test_gate_still_runs_when_struct_part_unusable.
Contracts for task-06: a single-frame dose is accepted with offsets [0] — sample only planes at that exact z
(contour planes elsewhere are outside the grid). Check `acc.empty` before reading stats.
Deferred (hardening): test for a conflicting duplicate SOP UID (first sorted file wins, only it is gated);
malformed RTSTRUCT/RTDOSE items make the whole file "unreadable" with a misleading downstream reason; RTSTRUCT
referencing two FoRs is refused (watch first real run).

## task-06

Files: `src/dicom_ingest/dvh.py`, `tests/test_dicom_dvh.py` (48 tests; worktree suite 959 passed; both files ruff-clean, compileall 0).
RED run observed first (ImportError on `dicom_ingest.dvh`), then GREEN. Four mutations were checked to fail the suite (x/y swap in
sample points, nearest-frame z instead of interpolation, no half-gap cap, no end-plane doubling).

API for task-09 (`from dicom_ingest import dvh`):

- `dvh.read_roi_contours(rtstruct_ds, roi_number) -> list[np.ndarray (N,3) mm]`: keeps only CLOSED_PLANAR contours with `ContourData`
  present and `len == 3 x NumberOfContourPoints` (N >= 3), finite, z-spread <= 0.01 mm. Everything else is dropped silently (None/empty
  ContourData, truncated data, OPEN_PLANAR/POINT).
- `dvh.compute_slot(contours, grid, objectives, ref="") -> dict`. Success keys are exactly the SlotResult fields `min_dose, max_dose,
  mean_dose, stdev_dose, median_dose, in_grid_fraction, total_volume_cc, volume_cc, curve, metrics` (plain Python float/str; `metrics`
  objective -> float|None). Skip: `{"skip_reason": <fixed string>}`. Apply with `dataclasses.replace(slot, **result)`. Reasons:
  `dvh.NO_CONTOURS` (no usable contours, or contours enclose no 0.5 mm sample), `dvh.OUT_OF_GRID` (zero in-grid samples),
  `dvh.NO_SLAB_THICKNESS` (one contour plane AND a single-frame dose grid). `objectives` must all parse (MetricParseError otherwise).
- Logs at WARNING, prefixed with `ref` (pass `run_log.slot_ref(i, roi_number)`; never an ROI name): coverage below 100%, and "N DVH
  metric(s) have no value" (Dxcc above the in-grid volume). Fully covered structures log nothing.
- Typical call: `compute_slot(dvh.read_roi_contours(ds, slot.roi_number), grid, slot.objectives, slot_ref(i, slot.roi_number))`;
  read the RTSTRUCT once with `dcmread`. A set with `acc.empty` never reaches the stats (skip is returned first).

Decisions:

- Lattice: 0.5 mm cells anchored at the structure bbox minimum, samples at cell centers; weight `0.25 mm^2 x slab / 1000` cc. Planes group by
  `round(mean z x 100)`; dose is sampled at the plane's mean z (not the rounded value), so a single-frame dose only matches planes within 1e-6 mm.
- Rasterizer `_fill_mask`: vectorized (no per-sample loops). Edges become (row, x) crossings via `np.repeat`, `lexsort`, then pairs are filled
  with a `bincount` difference array + `cumsum`. Half-open row rule `ymin <= y < ymax` via integer row ranges, so parity per row is exact.
  Verified equal to an independent brute-force even-odd on a random star + hole + island.
- Slab: half-gaps `min(gap, median gap)/2`; interior planes get below + above; end planes double their single half-gap (= full gap, capped).
  A single plane uses the median spacing of the dose z axis; one plane on a one-frame dose is a skip (`NO_SLAB_THICKNESS`), the plan does not say.
- In-grid decided by integer excluded-sample count (so full coverage is exactly 1.0 and logs nothing); `volume_cc` is the accumulator's volume.
- A non-planar CLOSED_PLANAR contour (z spread > 0.01 mm) is rejected at read time (a design choice, fail-safe).

PLAN CONTRADICTION (one criterion not met as written): the off-center check field `100 + 10x + 20y + 30z` cGy over the box (5..25, -40..-10,
15..55) is -200 cGy at the (5,-40,15) corner (and -320 at the grid margin). RTDOSE pixels the builder writes are unsigned (it clips negatives
to 0, observed: grid min 0.0) and task-05/04 reject negative dose, so the phantom cannot be built. Implemented as a labeled stopgap: the same
gradients plus a constant +1000 cGy, box 20x30x40 centered at (15,-25,35), plane spacing 4 mm (10 planes, extent exactly 40). Measured: DMean
1800.0 vs analytic 1800 (tolerance used 0.5% of the original 800 = 4 cGy). The planner should rule: change the field offset in the plan.
Also: "Dmin/Dmax at the correct corners +-1%" cannot hold literally: extremes occur at the first/last sample centers (0.25 mm in x,y; half a slab
= 2 mm in z at plane z = 17 / 53), i.e. 67.5 cGy inside the corner at the min end (7.5 from x,y plus 60 from z); the test pins min/max to the analytic sample-lattice extremes
(867.5 / 2732.5, +-1 cGy) and asserts they lie strictly inside the corner values.

Measured (all within tolerance, none loosened):

- AC5 cube: volume 27.000 cc (error 1e-14 %), every D metric within 4e-9 % of 5000; sphere r=20: 33.520 cc (+0.03% vs 33.51; limit 2%).
- AC6: DMean 5000.00000, DMedian 5024.9 (0.498%; limit 0.5%, STRUCTURAL: the lattice is symmetric about 5000 so the median is the upper center
  sample 5025 minus the 0.1 cGy bin; it passes by 0.1 cGy of margin), D100% 3524.9999 (analytic 3500, one sample = 50 cGy), max 6475.0, V5000[%] 50.000.
- AC7 (frames at 0.5+3k, planes 1 mm above a frame, 100 cGy/mm): DMean 3499.9999998 vs 3500 (nearest-frame would be 2.9% off).
- AC8: ring 24.000 cc (exact), half-in-grid fraction 0.5000, volume 13.5 cc, total 27.0 cc, V%-metrics relative to in-grid; fully outside -> `OUT_OF_GRID`.
- AC9: 7 flip/descending combinations vs unflipped (asymmetric off-center box, linear field in x,y,z): worst relative metric difference 0.0
  (the criterion is 0.1%); unflipped DMean 3979.99999999 vs analytic 3980.
- Memory: 400 x 300 x 200 mm box, 67 planes, 800 x 600 samples per plane: tracemalloc peak 90.7 MB (limit 500 MB), 12.4 s with tracemalloc on
  (the test therefore costs about 12 s).

Gotchas:

- A uniform 5000 cGy dose is quantized by the 32-bit pixel scaling to just under 5000, so `V5000cGy[%]` reads 0; tests use V4000 for "everything".
- The dose grid must extend one voxel beyond the structure on every axis or `in_grid_fraction` drops below 1.0 (voxel-center span rule); every test
  asserts `in_grid_fraction == 1.0` for the full-coverage phantoms.
- A structure smaller than about one 0.5 mm sample yields `NO_CONTOURS` (no samples), not a tiny DVH.
- Tests import with `from dicom_ingest import dvh` (conftest puts `src/` on the path); running `python` scripts needs `PYTHONPATH=src:.`.

## review-group-4 (task-06)
Wave review FAIL → 2 BLOCKING, fixed by the orchestrator:
- B1 (test gap, class "symmetric phantom cannot see mirrors"): the off-center box and the AC9 flip phantom are
  symmetric about their own centers, so lattice/plane mirrors passed. Added
  TestOffCenterAsymmetric.test_tapered_triangle_detects_mirrors (triangle prism shrinking in z, analytic
  area-weighted centroid mean). Verified with the reviewer's mutation harness: all 7 mutations (xy swap, x/y/z
  mirror about grid center, lattice x/y mirror in bbox, plane-z mirror) fail it; unmutated passes.
  Second plan bug recorded: a box phantom can never satisfy "any axis swap or mirror fails".
- B2 (silent wrong DVH): read_roi_contours dropped invalid CLOSED_PLANAR contours silently (cube with one bad
  contour → 24.3 cc vs 27.0, no log). Now logs one warning per ROI: "ROI <n>: <k> closed planar contour(s)
  unusable and not rasterized" (ROI number + count only); tested with caplog, plus a no-warning test.
- Trivial: sub-sample structures get their own fixed reason NO_SAMPLES instead of reusing NO_CONTOURS.
Accepted: non-planar rejection, single plane on single-frame dose → NO_SLAB_THICKNESS, +1000 cGy offset.
Deferred (hardening): plane grouping by fixed 0.01 mm bins (round) not a tolerance — 10.004/10.006 split.
Note for Eclipse comparison: metrics relative to in-grid volume (PortPy counts out-of-box as 0 Gy).

## task-09

Files: `src/dicom_ingest/cli.py` (new), `src/cli.py` (dispatch + DDL append), `tests/test_dicom_ingest_cli.py` (16 tests; full suite 977 passed,
ruff clean on the three .py files, compileall 0), `README.md`, `CLAUDE.md`. RED was the collection ImportError (module missing), then GREEN.

Behavior:
- `src/cli.py main(argv)`: `argv[0] == "ingest-dicom"` -> lazy `dicom_ingest.cli.main(argv[1:])`; otherwise unchanged. The DDL path now appends
  `workflow.dvh_ingest_source_table(sql_type)` (CREATE then FK) after the O3 FK commands (always, both dialects).
- Order in `_run`: `configure_pydicom` -> load template + parse every group/target objective (`parse_metric`) -> `load_delivery_device_map()` (no path)
  -> folder is_dir -> (real mode) `MSSQLConnection.create_connection(ServerToConnect.O3)`, `O3Writer(conn.connection, template.name, map)` -> `discover`.
  `template.name` is the canonical file stem (stored as `DVHIngestSource.Template`).
- Per plan `_compute`: `assign_slots`; the RTDOSE is read with `read_dose_grid` whenever `facts.rtdose_path` is set (even if the RTSTRUCT is missing), so a
  rejected grid always resets `rtdose_uid`/`dose_pixel_spacing` to None, appends the fixed reason to `skip_reasons`, and sets `dvh_status="skipped"`.
  With an accepted grid and `dvh_status == "pending"`: `dcmread(rtstruct_path)` once, `read_roi_contours` + `compute_slot` per slot (`slot_ref(i, roi)`,
  1-based), `dataclasses.replace(slot, **result)`, then `dvh_status="ok"`. Any exception in a plan -> `log_plan_exception` (class name) and REFUSED; the run continues.
- Dry run: no writer; logs `plan #n: dry-run <written|partial> (<reasons or ok>)`; PARTIAL when `skip_reasons` or skipped slots exist. Real mode: the writer logs the line.
- Exit codes: 0 all written/partial; 1 any refused (gate, exception, writer) or zero RTPLANs; 2 abort (template, objective, delivery map, folder, unexpected error;
  `main` prints only `Error: ingest failed (<ClassName>)`). Template/map errors print their own message (template content, not DICOM data).
- `MSSQLConnection` is imported lazily inside real mode (pyodbc needs libodbc, absent on this box, so a top-level import broke test collection). Tests patch
  `sys.modules["sql.connection.mssql"]`; the dry-run sentinel raises if `create_connection` is ever called.
- `logging.basicConfig(INFO, "%(levelname)s %(message)s")` is called in `main` so the plan lines reach stderr.
- `--report` / `--json-out` files are created mode 0600. Report columns: `plan_ordinal, rtplan_directory, outcome, reason` (outcome `dry-run written|partial`
  in dry runs). A gate-refused plan has no path in `RefusedPlan`, so `--report` re-scans headers (`_rtplan_dirs`) mirroring discovery's numbering (sorted paths,
  first SOP UID wins across the three RT modalities) to fill its directory; it only runs when `--report` is given and something was refused. If discover's
  numbering changes, update `_rtplan_dirs` (a test checks the refused row's directory).

json-out schema (version 1; also in README): `{schema_version, template, dry_run, plans: [{plan_ordinal, outcome, reasons, dvh_status, slots: [dataclasses.asdict(SlotResult)]}]}`;
slot keys: `slot_name, roi_name, roi_number, group_name, objectives, min_dose, max_dose, mean_dose, stdev_dose, median_dose, in_grid_fraction, total_volume_cc, volume_cc,
curve, metrics, skip_reason`. Refused plans have `slots: []`, `dvh_status: "skipped"` for gate refusals.

Gotchas:
- Real-mode PHI test fakes need `fetchall` for the patient/plan SELECTs and `OUTPUT INSERTED` rows from `fetchone` (see the fake in the test file).
- `uv run` creates `.venv` in the worktree; not tracked.
Deferred (hardening): `--report` path for gate-refused plans depends on duplicating discovery's numbering (cleaner: add `rtplan_path` to `RefusedPlan`);
no `--template` file-path form; no per-slot exception isolation (one bad slot refuses the plan).

## review-group-5 (task-09)
Wave review FAIL → 3 BLOCKING, fixed by the orchestrator:
- B1 (plan bug, pre-existing since 141bb89): `py-o3` console script cannot start (`cli:main` + `packages=["src"]`
  → ModuleNotFoundError). README now documents `uv run python src/cli.py ingest-dicom ...`; packaging fix deferred
  as a hardening issue (pyproject outside this PR's scope; also breaks existing `py-o3 -i/-o`).
- B2 (PHI): argparse echoed user arguments (patient paths) to stderr. `_QuietArgumentParser.error` prints a fixed
  message, exit 2 (tested; fails on old code).
- B3 (report names wrong plan): `_rtplan_dirs` re-scan diverged from discovery numbering when an RTPLAN fails header
  extraction. `RefusedPlan` now carries `rtplan_path`; `_rtplan_dirs` deleted (regression test fails on old code).
- Trivial: writer slot numbers start at 1 like the CLI; README documents slot values when `dvh_status` is skipped.
Deferred (hardening): PHI output files written only after all plans (an unwritable --report path after DB commits
→ exit 2 "aborted" though data was written); per-slot exception isolation (one unexpected DVH exception refuses
the whole plan; fails safe); dry-run labels "written" where the writer would say PARTIAL for ok+no slots.

## task-10

Files: `scripts/compare_eclipse_dvh.py`, `tests/test_compare_eclipse_dvh.py` (59 tests), `tests/fixtures/SYNTHETIC_eclipse_dvh_export.txt`
(full suite 1038 passed; both .py files ruff-clean; compileall 0). RED observed first (collection error, script missing), then GREEN.

Usage: `uv run python scripts/compare_eclipse_dvh.py <export.txt> <json_out.json> --plan <plan_ordinal> --tolerance-pct X --tolerance-cgy Y`
(both tolerances and `--plan` are required). Exit 0 all compared metrics pass; 1 any fail or nothing compared; 2 bad input (fixed-text message on stderr,
no traceback, argparse errors quiet like the ingest CLI). Reads two files, writes nothing.

Behavior and decisions (items marked GAP are interpretations the plan does not settle; the planner may rule):
- Export layout: everything before the first `Structure:` line is ignored (never printed). Per block: `Volume [cm...]: <v>` key line is REQUIRED (cc metrics
  and the volume scale need it); the table header must be a whole line `[Relative dose [%]  ]Dose [cGy|Gy]  Ratio of Total Structure Volume [%]`, the dose
  column is taken by header position (Relative dose is never read as dose), Gy is multiplied by 100. Anything else (absolute `[cm3]` volumes, other units,
  extra columns, non-cumulative rising volume, non-increasing dose, volume outside 0..100) is rejected with a message naming the structure only.
  A duplicate structure name in the export is exit 2.
- Metrics reuse `dicom_ingest.metrics`: the curve is fed to a real `DoseAccumulator` (volume dropping between two rows is spread evenly over that dose interval in
  samples <= 0.1 cGy, a nonzero last row is a tail at its dose), then `parse_metric(obj).evaluate(acc)` gives every metric with the ingest's own edge rules.
  Piecewise-linear cumulative curve assumed. Small bias: D100% reads the center of the first 0.1 cGy sample (0.05 cGy above the row dose).
- GAP (tolerances): D metrics, DMean, DMedian: absolute cGy vs `--tolerance-cgy`; `V..[%]`: percentage points vs `--tolerance-pct`; `V..[cc]`: the cc difference
  must be within `--tolerance-pct` percent of the structure volume. The tolerance applied is printed on every line. Difference printed is json minus Eclipse.
- GAP (relative to covered volume): metrics are relative to the volume the curve covers (`Volume x first ratio`), like the ingest's in-grid volume; a structure with
  Dose Cover < 100 therefore compares like the ingest (tested).
- GAP (never pass on nothing): a plan whose `dvh_status` is not `ok` is exit 2; zero compared metrics (all slots skipped or unmatched) is exit 1 with "no metrics compared".
- Matching: exact ROI name (no case folding, no guessing), iterating slots (a group slot and an Rx slot with the same ROI are both compared). Unmatched json slots and
  unmatched export structures are listed and not compared (they do not change the exit code). Slots with `skip_reason` are listed as "not compared".
  A json value of None versus an Eclipse value (or the reverse) is a FAIL; both None prints n/a and passes (Dxcc above the volume).
- Only the slot's `objectives`/`metrics` are compared; min/max/mean/median/stdev fields of the slot are not (Eclipse min/max are bin-limited).

Gotchas:
- `scripts/` is matched by `.gitignore:300` (`[Ss]cripts`), so `git status` does not show the new script: it needs `git add -f scripts/compare_eclipse_dvh.py` (or a
  `!scripts/` negation in .gitignore, outside this task's file set).
- The script inserts `src/` into `sys.path` itself (`# noqa: E402`); tests load it with importlib and also run it as a subprocess.
- Test fixture curves are hand-derived piecewise-linear (PTV symmetric-ish, OAR deliberately asymmetric so D95/D5 and V-at-off-center-dose detect mirroring).

## review-group-6 (task-10)
Wave review PASS (no BLOCKING; a deliberately wrong export failed all metrics end-to-end). Orchestrator fixes:
- Plan gap: the spec leaves the end-cap/slab convention to the Eclipse comparison, but the script never compared
  volume. It now compares each matched structure's json total_volume_cc with the export's Volume line
  (--tolerance-pct of the Eclipse volume), once per ROI (tested).
- Trivial: cc tolerance wording says "covered volume"; the summary line counts unmatched/skipped slots.
Deferred (hardening): compare json mean/median/max dose with Eclipse's independently computed block values (both
metric sides share metrics.py definitions); one unusable export block aborts the whole comparison; header regex
assumes Relative-dose column before Dose (verify on a real export); UTF-16 exports give a misleading message.

## review-loop-pass-1
/code-review bug review + spec-axis/integration review (Opus). BLOCKING: 2 (PHI) — PHI output files kept a
pre-existing mode (now fchmod 0600); unknown-template error echoed --template (no longer). TRIVIAL fixed:
writer skip warning carries the reason; contour-drop warning carries plan/slot ref; README refused-plan json-out
semantics and the comparison command. DEFERRED → hardening issues #7–#13.

## review-loop-pass-1-verify
Opus verification of dd983ec only: both fixes VERIFIED (original scenarios reproduced and closed; each new test
fails without its fix; 1041 passed). Run CLEAN.
