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
