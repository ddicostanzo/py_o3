# Plan: extract the DVH core into a standalone library (#55)

- Date: 2026-12-03
- Branch: `feat/55-dvh-library` (from origin/master 98b0c0d)
- Status: DRAFT, awaiting user decisions (section 6)
- Task list: `docs/plans/dvh-library/plan.json` (11 tasks, TDD, file lists and criteria per task)
- Related: #10 (plane grouping, per-slot isolation), #12 (Eclipse comparison hardening, independent cross-check)

## 1. Baseline

`UV_PROJECT_ENVIRONMENT=<C: path> uv run --extra dev pytest -q tests/test_dicom_*.py tests/test_compare_eclipse_dvh.py`
at 98b0c0d: **638 passed, 1 failed** in 100 s. The failure is
`test_dicom_ingest_cli.py::TestAbort::test_phi_outputs_are_owner_only_even_when_overwriting`: it checks POSIX mode bits
(0600), which Windows does not apply. It is pre-existing and not DVH-related. Every task's criterion "suite green" means
"this one known failure and nothing else".

The line numbers in #55 (`dvh.py:222, 247, 323-389, 379, 383`) do not match `dvh.py` at 98b0c0d (203 lines). This
plan uses symbol names instead. The coupling #55 describes is still accurate:

| Blocker | Where today |
|---|---|
| untyped result dict | `dvh.compute_slot` returns `SlotResult` kwargs or `{"skip_reason": ...}` |
| core logs with a `ref` label | `read_roi_contours` (dropped contours), `compute_slot` (partial grid coverage, metrics without a value) |
| hard-coded parameters | `dvh.SAMPLE_MM = 0.5`, `metrics.BIN_WIDTH_CGY = 0.1` / `_BINS_PER_CGY = 10`, `dose_grid._parse` summation/dose-type/units checks |
| constant flows the wrong way | `dose_grid` imports `MAX_DOSE_CGY` from `metrics` |
| O3 format inside the core | `DoseAccumulator.curve_string` (O3 `CumulativeDVH`) |
| tests coupled to O3 | `test_dicom_metrics.py` imports `templates`; generic builders live in `tests/dicom_ingest_fixtures.py` next to RTPLAN/plan-set builders |
| parser in a script | `parse_export`, `Structure`, `ExportError`, `curve_accumulator` in `scripts/compare_eclipse_dvh.py` |

## 2. How byte-identity is proven (Phase A)

1. **Golden corpus first (task-01).** Before any `src/` change, a seeded, synthetic corpus is run through the baseline
   code and committed as `tests/fixtures/dvh_golden/*.json`. It covers `compute_slot` (box, ring, sphere, partial
   grid, single plane on single- and multi-frame grids, flipped axes, uneven plane spacing, sliver, fully outside,
   unusable contours, Dxcc above volume, every shipped-template objective), every `read_dose_grid` reason and
   accepted pixel/offset variant, seeded accumulator runs, the Eclipse parser fixtures, and a full
   `ingest-dicom --dry-run --json-out` document (paths stripped). Every float is stored as `float.hex()`; skip
   reasons, curve strings and WARNING log text are stored verbatim.
2. **Exact compare, never self-healing.** The test compares strings exactly. It only rewrites with
   `DVH_GOLDEN_REGEN=1`. A scratch run with a perturbed constant must make it fail (sensitivity check, in findings).
3. **Golden files are frozen through Phase A.** Criterion on tasks 02-07: `git diff 98b0c0d.. -- tests/fixtures/dvh_golden`
   shows only task-01's additions. Task-08 (#10) may *add* entries; every existing entry must stay byte-identical.
4. **Existing tests run unmodified where they test behaviour.** caplog tests in `test_dicom_dvh.py` stay as adapter
   tests: same messages, same logger `dicom_ingest.dvh`.
5. **No lost tests.** Test-split tasks record a `pytest --collect-only -q` id mapping before and after.
6. **Phase B** runs the same core goldens in rtdvh and the adapter/CLI goldens in py_o3 against the pinned tag.

Parameterisation keeps the default code path performing the same float operations in the same order. For example,
`bins_per_cgy` stays an `int` computed once, so `floor(d * 10 + 1e-6)` is unchanged, and the per-sample weight stays
`sample_mm * sample_mm * t / 1000`.

## 3. Phase A: refactor inside py_o3 (tasks 01-07)

| Task | What | Effort |
|---|---|---|
| 01 | Golden corpus and exact-compare test | M |
| 02 | `dvh_constants.py` (MAX_DOSE_CGY, DEFAULT_SAMPLE_MM, DEFAULT_BIN_WIDTH_CGY, PLANE_DECIMALS, PLANAR_TOL_MM, GRID_EPS_MM); `DosePolicy` frozen dataclass; `read_dose_grid(source, *, policy=DEFAULT_DOSE_POLICY)` | S |
| 03 | `DoseAccumulator(bin_width_cgy=0.1, max_dose_cgy=MAX_DOSE_CGY)` (1/bin width must be an integer); `sample_mm` keyword | S |
| 04 | `curve_string` becomes `dicom_ingest/o3_curve.cumulative_dvh_string(acc)`, built only on the public `volume_at_dose_pct` | S |
| 05 | Pure `compute_dvh -> DVHResult \| DVHSkip` and `read_contours -> ContourSet` with returned `DVHWarning`s; `dvh.py` becomes the adapter that keeps `compute_slot`/`read_roi_contours` signatures, maps `SkipReason` to the existing skip strings and logs the existing messages with `ref` | M |
| 06 | `git mv` into `src/dvh_core/` (constants, dose_grid, contours, compute, accumulator, metrics, eclipse); script imports the parser; isolation test (AST: stdlib/numpy/pydicom/dvh_core only, no `logging`; subprocess `sys.modules` check that dicom_ingest/api/sql/base/helpers/regex/pyodbc/dotenv are not loaded) | M |
| 07 | `tests/dvh_core_fixtures.py` (contour shapes, build_rtstruct, build_rtdose, field_dose) re-imported by `dicom_ingest_fixtures.py`; core tests to `tests/dvh_core/`, rewritten from caplog to returned warnings; templates objective test to `test_dicom_templates.py`; isolation test extended to core tests | M |

After task-06, `dvh_core/__init__.py` exports exactly the planned rtdvh API, so Phase B is a package rename.

What stays in py_o3: templates, slots, o3_writer, coded_values, run_log, discover, models, cli, `dvh.py` (adapter:
ref labels, logging, O3 skip strings, `SlotResult` mapping), `o3_curve.py`, and the comparison script's CLI and
report formatting.

## 4. Phase B: the standalone package (tasks 10-11)

**Layout** (`rtdvh/`): `pyproject.toml`, `uv.lock`, `LICENSE`, `README.md`, `CHANGELOG.md`,
`.github/workflows/ci.yml`, `src/rtdvh/{__init__,constants,dose_grid,contours,compute,accumulator,metrics,eclipse}.py`,
`src/rtdvh/py.typed`, `src/rtdvh/testing/phantoms.py` (synthetic RTSTRUCT/RTDOSE builders, pydicom only),
`tests/` (ported tests plus `fixtures/golden/`).

**pyproject:** hatchling, `requires-python = ">=3.10"`, dependencies `numpy>=2.0`, `pydicom>=3.0` only, dev extra
`pytest`, `ruff`; dynamic version from `src/rtdvh/__init__.py`; ruff config copied from py_o3.

**Public API** (`rtdvh.__all__`, pinned by a test):

```python
read_dose_grid(source: str | os.PathLike | pydicom.Dataset, *, policy: DosePolicy = DosePolicy()) -> DoseGridResult
DosePolicy(summation_types=("PLAN",), dose_types=("PHYSICAL", "EFFECTIVE"), units=("GY",), max_dose_cgy=MAX_DOSE_CGY)
DoseGrid(dose_cgy, x, y, z, pixel_spacing).contains(points) / .sample(points)
read_contours(rtstruct: pydicom.Dataset, roi_number: int, *, planar_tol_mm: float = 0.01) -> ContourSet  # contours, dropped, warnings
compute_dvh(contours, grid, objectives=(), *, sample_mm=0.5, bin_width_cgy=0.1,
            max_dose_cgy=MAX_DOSE_CGY, plane_tol_mm=0.05) -> DVHResult | DVHSkip
DVHResult(min_dose_cgy, max_dose_cgy, mean_dose_cgy, stdev_dose_cgy, median_dose_cgy, in_grid_fraction,
          total_volume_cc, in_grid_volume_cc, metrics, accumulator, warnings)
DVHSkip(reason: SkipReason, warnings); DVHWarning(code: WarningCode, count | fraction)
DoseAccumulator(bin_width_cgy=0.1, max_dose_cgy=MAX_DOSE_CGY)  # add, dose_at_volume_cc/pct, volume_at_dose_cc/pct, stats
Metric, MetricParseError, parse_metric(text), evaluate_metrics(objectives, acc)
parse_eclipse_export(text) -> list[EclipseStructure]; accumulator_from_curve(structure); ExportError
```

The library never logs, writes files or uses the network. Error and warning text is fixed and carries no ROI
name, UID or patient value. Structure names stay on exception attributes, never in `str()`.

**Tests:** the tests from `tests/dvh_core/**` with only the import renamed, the core golden JSON copied verbatim, an
isolation test, an `__all__` test, and a wheel-install smoke test. **CI:** GitHub Actions, ruff and pytest on
ubuntu and windows with Python 3.10 and 3.13, one `--resolution lowest-direct` job, and `uv build` on tags.
**Versioning:** SemVer at 0.x until #12 validation is done. Tags are `vX.Y.Z`. Any golden change is at least a minor
bump and is listed under "Numeric changes" in the CHANGELOG.

**Consumption by py_o3 (task-11):** `dependencies += ["rtdvh>=0.1,<0.2"]` plus
`[tool.uv.sources] rtdvh = { git = "https://github.com/<owner>/rtdvh", tag = "v0.1.0" }`. `uv.lock` pins the commit,
and a bump is `uv lock --upgrade-package rtdvh`. For co-development, temporarily switch to a path source and never
commit that. Then delete `src/dvh_core`, `tests/dvh_core`, `tests/dvh_core_fixtures.py` and the isolation test;
`dicom_ingest_fixtures` imports from `rtdvh.testing.phantoms`; a boundary test allows only `rtdvh.__all__` names. The
adapter/CLI golden test stays in py_o3 and must pass byte-identically.

Alternatives considered: a **path dependency** breaks every other clone and any future CI. **PyPI now** freezes a
pre-validation API publicly. A **PEP 508 direct URL** in `dependencies` also works with pip but is less convenient
with uv sources.

## 5. Where #10 lands

**Between Phase A and Phase B, in `src/dvh_core` (task-08). Per-slot isolation in the CLI is task-09 and runs in
parallel.** Reasons:
- It changes numbers, so it must not share a PR with the byte-identical extraction. Doing it after task-07 keeps
  every Phase A golden frozen.
- Doing it before the cut means rtdvh 0.1.0 does not ship and port tests for the known-wrong `round(z*100)` binning.
  The core tests already live in `tests/dvh_core/`, so the fix lands where it will be ported.
- Existing fixture planes are 2 mm or more apart, so every existing golden entry should stay byte-identical. Only the
  new edge cases add entries, which shows the change is narrow.
- The single-frame comment on #10 (dose sampled only within 1e-6 mm of the single frame) uses the same tolerance keyword.

#12 hardening (Eclipse parser robustness, comparing against Eclipse's own mean/median/max, a test-only
dicompyler-core cross-check, real-export validation, the end-cap convention) lands **in rtdvh before 1.0** (follow-ups
in plan.json). The comparison script's CLI stays in py_o3.

## 6. Open decisions for the user

| # | Decision | Recommendation |
|---|---|---|
| D1 | Library name | **`rtdvh`**: short, descriptive, and free on PyPI as of 2026-12-03 (`pydvh` is taken). Import name `rtdvh`. |
| D2 | GitHub owner and visibility | **`ddicostanzo/rtdvh`, public**, like py_o3. Then the uv git dependency needs no credentials and Actions minutes are free. Private means every clone and CI needs a token. |
| D3 | License | **MIT**, same as py_o3 (the code is py_o3's MIT code). dicompyler-core, if used, stays a test-only extra and does not affect this. |
| D4 | Where the repo lives on disk | **`U:\CodeRepository\Dominic\rtdvh`**, next to py_o3, with `UV_PROJECT_ENVIRONMENT` on C: (UNC venvs cannot load numpy's DLL). Documented in its CLAUDE.md/README. |
| D5 | Publish to PyPI | **Not now.** Use a git tag dependency through 0.x. Publish 1.0 after #12 validation if others should be able to `pip install` it; publishing to TestPyPI first is optional. |
| D6 | How py_o3 consumes it | **uv git source pinned to a tag** (section 4). |
| D7 | Ship phantom builders as `rtdvh.testing` | **Yes**, so py_o3 tests reuse them instead of keeping a copy. |
| D8 | Timing of #10 | **Task-08, between the phases** (section 5). |

Task-10 (creating the repo) needs D1-D5 answered, and the user creates the GitHub repo or explicitly approves
creating it.

## 7. Effort and risks

Effort: 01 M, 02 S, 03 S, 04 S, 05 M, 06 M, 07 M, 08 M, 09 S, 10 L, 11 M. That is roughly 4 S, 6 M and 1 L.

Risks:
- **Float drift across platforms or numpy versions.** The goldens are exact on the dev machine with py_o3's locked
  numpy. rtdvh's Linux and lowest-direct CI jobs may differ in the last bits (`np.dot` and `cumsum` order). Mitigation:
  exact compare on the locked Windows job. If other jobs diverge, use a documented ≤4-ULP compare on those jobs only,
  never in py_o3.
- **py_o3 has no CI.** Its golden and isolation tests are enforced only locally and through review. rtdvh gets CI.
- **The 5-staged-file pre-commit limit** turns tasks 06, 07 and 11 into many commits. `scripts/` is gitignored and
  needs `git add -f`.
- **Two repos to coordinate.** A change that needs both requires a tag and then a py_o3 bump. Keep the adapter thin and
  the `__all__` boundary test strict.
- **PHI.** The Eclipse parser currently puts structure names in exception text. In the library, names move to
  attributes and the script prints them as it does today, so its output is unchanged.
- **dicompyler-core** may not support pydicom 3. Check before adopting it (test-only).
- **Stale line references in #55.** Use symbols, not line numbers.
