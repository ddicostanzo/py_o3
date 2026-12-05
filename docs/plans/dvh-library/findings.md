# Findings: DVH library extraction (#55), Phase A

Shared notes for tasks 01-07 (append only). Plan: `plan.json` / `plan.md` in this folder.

## task-01

- Corpus builder `tests/dvh_golden.py`, test `tests/test_dvh_golden.py`, goldens `tests/fixtures/dvh_golden/*.json`
  (5 files, about 620 KB). Generated at baseline 98b0c0d with `DVH_GOLDEN_REGEN=1`; written with `newline="\n"`.
- The test compares the parsed JSON case by case (`==` on float.hex strings), so CRLF checkouts (`core.autocrlf=true`)
  do not matter.
- numpy scalars are encoded with an `np.<type>:` prefix, so a refactor that leaks numpy types into `compute_slot`
  results also fails the golden test.
- Doses are kept low (mostly under 1000 cGy) so curve strings stay short; two cases use up to 7600 cGy for the
  template objectives.
- Eclipse errors are recorded as the script's stdout/stderr/exit code (not `str(ExportError)`), because task-06
  moves structure names out of the exception text while the script output must stay the same.
- Sensitivity check (scratch run, not committed): `dvh.SAMPLE_MM = 0.5000001` changes 23 of 29 compute_slot cases
  and 2 of 5 CLI fields. Perturbing `metrics._BIN_EPS` by 10 % changes nothing (it only affects doses within 1e-6 bin
  of an edge), which is expected.
- Suite: 644 passed, 1 failed (baseline 638 + 6 new; the failure is the known Windows owner_only test).

## review-task-01 (PR #67)

- No BLOCKING findings. Applied before merge, all on baseline src (the earlier golden values are unchanged;
  only cases were added):
  - The test now compares the canonical JSON text (key order kept, no sort), so a reordered dict or a bool that
    turned into 0/1 fails. Per-case diffs are still reported.
  - The CLI case patches `logging.basicConfig` and wraps `warnings.catch_warnings()`, so it neither depends on
    pytest's log handlers (passes with `-p no:logging`) nor leaks the pydicom warnings filter.
  - Added cases: MetricParseError text, the `ref=""` warning label, short (<3 point) contours passed straight to
    compute_slot, missing ImageOrientationPatient, accepted i16 / i8 / big-endian u16 pixels, and the remaining
    Eclipse script inputs (ratio-in-cm3 header, bad or missing json-out, missing export, a row echoing a header
    value).

## task-02

- `dicom_ingest/dvh_constants.py` holds MAX_DOSE_CGY, DEFAULT_SAMPLE_MM, DEFAULT_BIN_WIDTH_CGY, PLANE_DECIMALS,
  PLANAR_TOL_MM, GRID_EPS_MM. `DosePolicy` (frozen; values upper-cased in `__post_init__`) and
  `DEFAULT_DOSE_POLICY` live in `dose_grid.py`; `read_dose_grid(source, *, policy=...)`. Reason strings unchanged.
- `metrics.MAX_DOSE_CGY` is the same object as `dvh_constants.MAX_DOSE_CGY` (re-exported by import).

## task-03

- `DoseAccumulator(bin_width_cgy=0.1, max_dose_cgy=MAX_DOSE_CGY)`: `_bins_per_cgy` is a Python int (10 by default),
  so `floor(d * 10 + 1e-6)` and `/ 10` are the same expressions as before. 1/width must be an integer within 1e-9
  (relative); widths above 1 cGy are therefore rejected.
- `compute_slot(..., *, sample_mm=0.5)`; module constant `dvh.SAMPLE_MM` removed. Goldens unchanged.

## task-04

- `o3_curve.cumulative_dvh_string(acc)` uses only `acc.empty` and `acc.volume_at_dose_pct`.
- Collect-only, test_dicom_metrics.py + test_dicom_o3_curve.py: 161 ids before, 161 after. The 6
  `test_dicom_metrics.py::TestCurve::*` ids map 1:1 to `test_dicom_o3_curve.py::TestCurve::*`; no other id changed.
- The two curve assertions that stayed in test_dicom_metrics.py were rewritten without the O3 format: chunk
  equality compares `volume_at_dose_pct` at every 1 cGy dose (the curve's sample points, exact floats instead of
  4-decimal text), and the empty-accumulator check uses `volume_at_dose_pct(0.0)`.

## review-tasks-02-04 (PR #76)

- No BLOCKING findings from the reviewer. Two items touch clinical output, so they were fixed before merge (an
  API restriction, not a numeric change; goldens untouched):
  - `DosePolicy.max_dose_cgy` must be finite, above 0 and at most `MAX_DOSE_CGY`. A NaN cap would switch the
    DOSE_RANGE check off, and a higher cap lets grids through that the default accumulator then rejects.
  - `DosePolicy.units` must be exactly `("GY",)`: the reader always scales Gy to cGy, so "CGY" would give doses
    100x too high. The field stays, for the planned rtdvh API.
  - A bare string for a value list raises TypeError (it would have become a tuple of characters).
- Deferred to https://github.com/ddicostanzo/py_o3/issues/77: lower bounds for `bin_width_cgy` and `sample_mm` (memory only).
- `dvh.NO_SAMPLES` ("structure encloses no 0.5 mm sample") is fixed O3 text and stays byte-identical, even when a
  caller passes a non-default `sample_mm`.

## task-05

- `dicom_ingest/dvh_compute.py`: `SkipReason`, `WarningCode` (str Enums), `DVHWarning(code, count, fraction)` with
  a fixed-text `message` (counts and percentages only), `ContourSet(contours, dropped, warnings)`, `DVHResult`,
  `DVHSkip`, `read_contours(..., *, planar_tol_mm)`, `compute_dvh(..., *, sample_mm, bin_width_cgy, max_dose_cgy)`.
  `_contour_points`, `_fill_mask` and `_slab_thickness` moved with it; the rasterizer/thickness tests in
  test_dicom_dvh.py now reference `dvh_compute._fill_mask` / `_slab_thickness` (no other test change).
- `dvh.py` is the adapter: it logs `"%s: %s" % (label, warning.message)`, so every log message is the same text
  as before (caplog tests unchanged and green; golden `log` entries unchanged).
- Known behaviour difference, unreachable from the CLI: when a structure is partly outside the grid AND an
  objective fails to parse, the old `compute_slot` logged the coverage warning before raising MetricParseError.
  Now it raises without logging. The CLI parses every template objective before any DVH (`_validate_template`),
  so this cannot happen in a run.
- `compute_slot` returns a copy of the metrics dict (the DVHResult is frozen but its dict is not).

## review-task-05 (PR #78)

- No BLOCKING findings. Deferred: #79 (log record `msg`/`args` shape). Fixed in task-06 because the code moves
  there anyway: `planar_tol_mm` validation, `DVHWarning` field checks per code, the `DVHSkip.warnings` docstring,
  and the exact old order "coverage warning logged, then MetricParseError". `compute_dvh` attaches the warnings
  found so far to the MetricParseError and the adapter logs them before re-raising.

## task-06

- `git mv` of dicom_ingest/{dvh_constants,dose_grid,dvh_compute,metrics}.py to dvh_core/{constants,dose_grid,
  compute,metrics}.py. `metrics.py` is split: `DoseAccumulator` goes to `accumulator.py`, and the grammar stays in
  `metrics.py`. `ContourSet`/`read_contours`/`_contour_points` go to `contours.py`. `compute_dvh` takes a
  ContourSet by duck typing (`getattr(contours, "contours", contours)`), because contours.py imports the warning
  types from compute.py.
- `dvh_core/eclipse.py`: `parse_eclipse_export`, `EclipseStructure`, `ExportError(message, structure)`,
  `accumulator_from_curve`. `str(ExportError)` is fixed text with no structure name. The script builds
  `structure '<name>': <message>` itself, so its stdout/stderr/exit codes are unchanged (golden `eclipse_parser`
  script runs and test_compare_eclipse_dvh.py pass). The script no longer defines a parser.
- `dvh_core.__all__` is the planned rtdvh API plus `DoseGridResult` and `MAX_DOSE_CGY` (both named in the plan's
  signatures). `compute_dvh(plane_tol_mm=...)` from the plan's API is task-08 (#10), not Phase A.
- No shims are left in dicom_ingest. `tests/test_dvh_core_isolation.py` checks this, along with the import
  allow-list (AST), no logging, the `python -I` subprocess `sys.modules` check, and `__all__`.
- ruff known-first-party gains `dvh_core`. CLAUDE.md project structure updated.
- Full suite: 1672 passed, 32 skipped, 0 failed. Goldens untouched.

## task-07

- `tests/dvh_core_fixtures.py` holds the RTSTRUCT/RTDOSE phantom builders (`RTPLAN_CLASS` too, because
  `build_rtstruct`/`build_rtdose` reference a plan). `tests/dicom_ingest_fixtures.py` re-exports them and keeps
  RTPLAN, plan sets and folder layouts, so no other test changed its imports.
- Core tests live in `tests/dvh_core/`: `test_dose_grid.py` (git mv), `test_accumulator.py` + `test_metrics.py`
  (split of test_dicom_metrics.py), `test_compute.py` (test_dicom_dvh_compute.py plus the rasterizer, slab, gradient,
  flip, coverage, off-center and memory tests of test_dicom_dvh.py, rewritten to assert on `DVHResult` fields and
  returned warnings), `test_contours.py` (read_contours validity), `test_eclipse_parser.py` (parser and curve-metric
  tests; `test_compare_eclipse_dvh.py` keeps the script tests and imports PTV/OAR expectations from it).
  `test_every_vendored_objective_parses` moved to `test_dicom_templates.py`.
- `test_dicom_dvh.py` keeps the adapter tests: slot dict keys and curve, fixed skip strings, labelled log lines,
  `read_roi_contours`, `sample_mm` forwarding and the parse-error log order. Where a test checked both
  (coverage warning, Dxcc warning, skip reason), the adapter keeps the original and the core gets a counterpart.
- Golden split: `tests/dvh_core/golden_core.py` is the single source of the golden inputs (compute phantoms as a
  generator, dose-grid builder, accumulator sample sets, Eclipse parse). `tests/dvh_golden.py` builds the adapter
  and CLI output from it, and the five golden files reproduce byte-for-byte (no regeneration).
  `tests/dvh_core/test_golden_core.py` checks the core API against the same JSON: dose_grid exactly, accumulator
  minus `curve`, eclipse `parsed`, and every compute_slot case through `compute_dvh`/`read_contours`. That covers
  result fields as float.hex, `SkipReason`, warning messages (log lines minus the `WARNING <label>: ` prefix) and
  parse errors. Template objectives come from the golden JSON, so the core test never reads the templates.
- `test_dvh_core_isolation.py` now also checks every file in tests/dvh_core/ plus tests/dvh_core_fixtures.py. They
  may import only the stdlib, numpy, pydicom, pytest, dvh_core, tests.dvh_core_fixtures and tests.dvh_core.*.
  Verified by injecting `tests.dicom_ingest_fixtures`, `dicom_ingest.dvh` and `api` imports; each one fails.
- Collect-only mapping (1704 ids before, 1725 after; 0 lost). Moved ids keep `Class::test[params]`:
  test_dicom_dose_grid -> dvh_core/test_dose_grid (66); test_dicom_metrics -> dvh_core/test_accumulator (44),
  dvh_core/test_metrics (110), test_dicom_templates (1, now a module-level function); test_dicom_dvh_compute ->
  dvh_core/test_compute (27); test_dicom_dvh -> dvh_core/test_compute (34), dvh_core/test_contours (4);
  test_compare_eclipse_dvh -> dvh_core/test_eclipse_parser (36). New: 5 core counterparts in
  test_compute::TestHolesAndCoverage (one named `test_full_coverage_returns_no_warning`), 1 in test_contours, 4 in
  test_golden_core, 11 isolation ids.
- Full suite: 1693 passed, 32 skipped, 0 failed. `git diff origin/master -- tests/fixtures/dvh_golden` is empty.

## task-08

- `round(z*100)` binning replaced by `_group_planes` in `dvh_core/compute.py`: contours sorted by mean z (stable),
  a new plane starts when the gap to the previous contour's z exceeds `plane_tol_mm` (keyword of `compute_dvh`,
  default `PLANE_TOL_MM = 0.05` in `constants.py`; `PLANE_DECIMALS` removed). Within a plane the contours keep input
  order, so the per-plane mean z and fill are bit-identical to the old bins whenever the old bins were right.
- Single-frame grids: `DoseGrid.contains/sample` take a keyword `z_tol_mm` (default `GRID_EPS_MM`; widened to all z ends in review-loop-pass-1) that widens only
  a single-element z axis; `compute_dvh` passes `plane_tol_mm`. Multi-frame z ends keep `GRID_EPS_MM` (tested).
  Gotcha: `compute_dvh` now calls `grid.contains/sample(pts, z_tol_mm=...)`, so a duck-typed grid must accept the
  keyword; the one test double (`tests/test_dicom_dvh.py::_CountingGrid`) now forwards `**kw`.
- Goldens: all pre-existing entries byte-identical (checked before adding cases: 368 core/golden tests green with
  only the src change). `DVH_GOLDEN_REGEN=1` then added exactly two `compute_slot.json` entries at the end:
  `planes_straddling_0p01_mm_bin` (10.004/10.006 mm, slot #26) and `single_frame_plane_within_tolerance` (frame at
  z=0, planes 0.004 and 3.0 mm, 50% in-grid, slot #27). The file diff is 44 inserted lines, 0 deleted.

## task-09

- `dicom_ingest/cli._compute_one` wraps `read_roi_contours` + `compute_slot` per slot. Any exception except
  `MetricParseError` becomes `skip_reason = "DVH computation failed (<ClassName>)"` and a WARNING
  `plan #N slot #i (ROI n): ...`; the writer then reports it like any skipped slot (PARTIAL, "1 slot(s) skipped").
  `MetricParseError` still refuses the plan.
- `TestPhi::test_full_suite_paths_are_phi_free` injected its ValueError through `read_roi_contours`; that is now
  slot-level, so its assertion changed from `refused (ValueError)` to `DVH computation failed (ValueError)` (exit
  code unchanged: plan 3 is still refused). Plan-level exception PHI-freedom stays covered by the DB-error test.

## review-loop-pass-1

- One review round on PR #96 (opus): nothing blocking as filed, but finding 2 changes dose coverage, so it was fixed
  as BLOCKING. Class: "the z tolerance is not applied at the grid's z ends". Merging can move a plane to its mean z
  just beyond the last frame of a multi-frame grid (10.0 + 10.006 -> 10.003), which would have dropped the whole
  plane. Every instance: `DoseGrid._locate` now applies `z_tol_mm` at the z ends of any grid, clamped to the end
  frame (no extrapolation), and `_z_tol` never goes below `GRID_EPS_MM`. That also covers finding 3:
  `plane_tol_mm=0` was stricter than the old 1e-6 on single-frame grids. The tests
  `test_merged_plane_at_the_last_frame_stays_in_the_grid`, `test_z_tolerance_clamps_to_the_end_frames_of_a_multi_frame_grid`
  and `test_zero_z_tolerance_is_never_tighter_than_grid_eps` were RED before the fix. The goldens are still
  byte-identical.
- CLI goldens (`cli_dry_run.json`) untouched by task-09 (no failing slot in the corpus); test_dvh_golden green.
- Deferred and filed: #97 (no upper bound on chaining), #98 (CLI follow-ups: double warning, programming errors
  shown as skips, a read_roi_contours test, a TestPhi monkeypatch).

## rt_dvh library (task-10) and the vendored copy

- The library lives in the private repo `ddicostanzo/rt_dvh` (MIT), tag `v0.1.0`, ported from `src/dvh_core`
  at 7f70ce5. CI covers ubuntu and windows on Python 3.10 and 3.13 plus a lowest-direct-dependencies job.
- Until `rt_dvh` is public, py_o3 keeps `src/dvh_core` vendored and does not depend on `rt_dvh` (py_o3 is public;
  a private git dependency would need credentials for every install and CI run). Task-11 waits for that.
- **`src/dvh_core` is the source of truth.** Any change to it must be mirrored into `rt_dvh` (same commit
  content, renamed imports `dvh_core` -> `rt_dvh`) and released with a new tag; note the py_o3 commit in the
  `rt_dvh` CHANGELOG.
- Later tags (rt_dvh's CHANGELOG is the full record): `v0.1.1` mirrors #131 (450f0bb), `v0.1.2` mirrors #150
  (1df6030) and `v0.1.3` mirrors #170 (edd5fe3). `v0.1.3` was current on 2026-12-05 before task-11 (see the entry below; the current tag is the pin in `pyproject.toml`).
- Golden floats: byte-exact comparison is machine-dependent even with the same numpy (CPU-specific SIMD paths;
  the first `rt_dvh` CI run differed on GitHub runners with numpy 2.5.5). `rt_dvh` compares floats within 64 ULP
  by default and byte-exact only with `DVH_GOLDEN_EXACT=1`; py_o3 adopts the same rule in #104.

## 2026-12-05: task-11 done, py_o3 depends on rt_dvh v0.1.4

- py_o3 now depends on rt_dvh v0.1.4 through a PEP 508 direct reference in `[project].dependencies`,
  `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.4`, with `[tool.hatch.metadata] allow-direct-references = true`.
  `src/dvh_core`, `tests/dvh_core`, `tests/dvh_core_fixtures.py` and `tests/test_dvh_core_isolation.py` are deleted.
- This **superseded the planned `[tool.uv.sources]` design** (version range plus a uv source, "Consumption by py_o3" in
  plan.md). Reason: uv sources are not written into the wheel, so a non-uv install (`pip install`, `uv pip install` of the
  wheel) would see only `rt_dvh>=0.1,<0.2` and resolve it from PyPI, which fails or installs a squatted package. The direct
  reference puts the git URL in the wheel metadata. Spec: `docs/specs/2026-12-05-rt-dvh-dependency.md`.
- rt_dvh is now the **upstream source of truth** (it went public on 2026-12-05). The "private" and "vendored copy,
  mirrored by hand" arrangement described in the previous section no longer applies. Workflow: change rt_dvh, tag it,
  bump the pin in `pyproject.toml`, `uv lock`, run the golden tests (also with `DVH_GOLDEN_EXACT=1`). Tags are never moved.
- Golden corpus split: rt_dvh v0.1.4 holds a core-only corpus (proven value-neutral against v0.1.3 by its split check);
  py_o3 keeps the adapter-level corpus in `tests/fixtures/dvh_golden/` (5 files, unchanged by this task).
- Current tag: see `rt_dvh tag:` in CLAUDE.md. `tests/test_rt_dvh_pin_docs.py` keeps README.md and CLAUDE.md in step with
  the pin.
