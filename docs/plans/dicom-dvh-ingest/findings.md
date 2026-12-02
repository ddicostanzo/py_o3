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
