"""#55 task-05: the pure DVH API (typed results, returned warnings, no logging)."""
from __future__ import annotations

import ast
import dataclasses
from pathlib import Path

import numpy as np
import pytest
from pydicom import dcmread

from dvh_core import compute as dvh_compute
from dvh_core import contours as dvh_contours
from dvh_core.accumulator import DoseAccumulator
from dvh_core.compute import DVHResult, DVHSkip, DVHWarning, SkipReason, WarningCode, compute_dvh
from dvh_core.contours import ContourSet, read_contours
from dvh_core.dose_grid import read_dose_grid
from dvh_core.metrics import MetricParseError
from tests.dicom_ingest_fixtures import (
    RoiSpec,
    box_contours,
    build_rtdose,
    build_rtstruct,
    field_dose,
    polygon_contour,
    rect_xy,
)

RESULT_FIELDS = ["min_dose_cgy", "max_dose_cgy", "mean_dose_cgy", "stdev_dose_cgy", "median_dose_cgy",
                 "in_grid_fraction", "total_volume_cc", "in_grid_volume_cc", "metrics", "accumulator", "warnings"]


def _axis(lo, hi, step):
    return np.arange(lo, hi + step / 2, step)


def _uniform(tmp_path, xs, ys, zs, cgy=5000.0, name="rd"):
    build_rtdose(tmp_path / name, **field_dose(lambda X, Y, Z: np.full_like(X, cgy / 100.0), xs, ys, zs))
    return read_dose_grid(tmp_path / name).grid


@pytest.fixture
def grid(tmp_path):
    return _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))


@pytest.fixture
def cube():
    return [c.points for c in box_contours((0, 0, 15), (30, 30, 30), 3.0)]


class TestTypes:
    def test_result_is_a_frozen_dataclass_with_the_planned_fields(self, grid, cube):
        res = compute_dvh(cube, grid, ["D95%[cGy]", "D100cc[cGy]"])
        assert isinstance(res, DVHResult)
        assert [f.name for f in dataclasses.fields(DVHResult)] == RESULT_FIELDS
        with pytest.raises(dataclasses.FrozenInstanceError):
            res.mean_dose_cgy = 1.0  # type: ignore[misc]

    def test_numbers_are_plain_floats(self, grid, cube):
        res = compute_dvh(cube, grid, ["D95%[cGy]", "V4000cGy[cc]", "D100cc[cGy]"])
        for name in RESULT_FIELDS[:8]:
            assert type(getattr(res, name)) is float, name
        assert res.metrics["D100cc[cGy]"] is None
        assert all(type(v) is float for k, v in res.metrics.items() if k != "D100cc[cGy]")
        assert isinstance(res.accumulator, DoseAccumulator)
        assert res.in_grid_volume_cc == pytest.approx(27.0, rel=0.01)

    def test_enums_are_str_enums(self):
        assert issubclass(SkipReason, str) and issubclass(WarningCode, str)
        assert {r.name for r in SkipReason} == {"NO_CONTOURS", "OUT_OF_GRID", "NO_SAMPLES", "NO_SLAB_THICKNESS"}
        assert {c.name for c in WarningCode} == {"CONTOURS_DROPPED", "PARTIAL_GRID_COVERAGE", "METRICS_WITHOUT_VALUE"}

    def test_accepts_a_contour_set(self, tmp_path, grid):
        build_rtstruct(tmp_path / "rs", [RoiSpec(3, "SYNTHETIC_ROI", box_contours((0, 0, 15), (30, 30, 30)))])
        cs = read_contours(dcmread(tmp_path / "rs"), 3)
        assert compute_dvh(cs, grid).in_grid_volume_cc == compute_dvh(list(cs.contours), grid).in_grid_volume_cc


class TestSkips:
    def test_no_contours(self, grid):
        assert compute_dvh([], grid) == DVHSkip(SkipReason.NO_CONTOURS, ())

    def test_out_of_grid(self, grid):
        far = [c.points for c in box_contours((200, 0, 15), (30, 30, 30))]
        assert compute_dvh(far, grid, ["DMean[cGy]"]).reason is SkipReason.OUT_OF_GRID

    def test_no_samples(self, grid):
        sliver = np.column_stack([rect_xy((0, 0), (10, 0.0)), np.full(4, 5.0)])
        assert compute_dvh([sliver, sliver + [0, 0, 3]], grid).reason is SkipReason.NO_SAMPLES

    def test_no_slab_thickness(self, tmp_path):
        g = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
        one = [box_contours((0, 0, 4.5), (10, 10, 3), z_planes=[4.5])[0].points]
        assert compute_dvh(one, g).reason is SkipReason.NO_SLAB_THICKNESS


class TestWarnings:
    def test_partial_grid_coverage_is_returned_not_logged(self, tmp_path, cube, caplog):
        g = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = compute_dvh(cube, g, ["D95%[cGy]"])
        (w,) = res.warnings
        assert w.code is WarningCode.PARTIAL_GRID_COVERAGE
        assert w.fraction == pytest.approx(0.5, abs=0.02) and w.count is None
        assert w.fraction == res.in_grid_fraction
        assert w.message == "dose grid covers 50.0% of the structure volume; DVH is for the in-grid part"
        assert not caplog.records

    def test_metrics_without_value(self, grid, cube):
        res = compute_dvh(cube, grid, ["D100cc[cGy]", "D50cc[cGy]", "D95%[cGy]"])
        assert res.warnings == (DVHWarning(WarningCode.METRICS_WITHOUT_VALUE, count=2),)
        assert res.warnings[0].message == "2 DVH metric(s) have no value (volume too small for a Dxcc)"

    def test_full_coverage_has_no_warnings(self, grid, cube):
        assert compute_dvh(cube, grid, ["D95%[cGy]"]).warnings == ()

    def test_dropped_contours(self, tmp_path):
        sq = rect_xy((0, 0), (10, 10))
        build_rtstruct(tmp_path / "rs", [RoiSpec(1, "SYNTHETIC_ROI", [polygon_contour(sq, 5.0),
                                                                     polygon_contour(sq, 6.0, number_of_points=7),
                                                                     polygon_contour(sq, 7.0, empty_data=True)])])
        cs = read_contours(dcmread(tmp_path / "rs"), 1)
        assert isinstance(cs, ContourSet)
        assert len(cs.contours) == 1 and cs.dropped == 2
        assert cs.warnings == (DVHWarning(WarningCode.CONTOURS_DROPPED, count=2),)
        assert cs.warnings[0].message == "2 closed planar contour(s) unusable and not rasterized"

    def test_valid_contours_have_no_warnings(self, tmp_path):
        build_rtstruct(tmp_path / "rs", [RoiSpec(1, "SYNTHETIC_ROI", box_contours((0, 0, 15), (10, 10, 6)))])
        cs = read_contours(dcmread(tmp_path / "rs"), 1)
        assert cs.dropped == 0 and cs.warnings == ()

    def test_warning_text_carries_no_names(self, tmp_path, cube):
        g = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        for w in compute_dvh(cube, g, ["D100cc[cGy]"]).warnings:
            assert "SYNTHETIC" not in w.message and "slot" not in w.message and "ROI" not in w.message


class TestParameters:
    def test_bin_width_reaches_the_accumulator(self, grid, cube):
        assert compute_dvh(cube, grid, bin_width_cgy=1.0).accumulator.bin_width_cgy == 1.0

    def test_max_dose_reaches_the_accumulator(self, grid, cube):
        with pytest.raises(ValueError):
            compute_dvh(cube, grid, max_dose_cgy=1000.0)  # the grid holds 5000 cGy

    def test_sample_mm_is_validated(self, grid, cube):
        with pytest.raises(ValueError):
            compute_dvh(cube, grid, sample_mm=0.0)


class TestPurity:
    def test_module_never_imports_logging(self):
        for module in (dvh_compute, dvh_contours):
            tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
            names = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
            names |= {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
            assert "logging" not in names, module.__name__


class TestValidation:
    """PR #78 review follow-ups."""

    @pytest.mark.parametrize("tol", [-0.01, float("nan"), float("inf")])
    def test_planar_tolerance_must_be_finite_and_non_negative(self, tmp_path, tol):
        build_rtstruct(tmp_path / "rs", [RoiSpec(1, "SYNTHETIC_ROI", box_contours((0, 0, 15), (10, 10, 6)))])
        with pytest.raises(ValueError):
            read_contours(dcmread(tmp_path / "rs"), 1, planar_tol_mm=tol)

    @pytest.mark.parametrize("kw", [
        {"code": WarningCode.CONTOURS_DROPPED},
        {"code": WarningCode.METRICS_WITHOUT_VALUE, "count": -1},
        {"code": WarningCode.METRICS_WITHOUT_VALUE, "count": 1, "fraction": 0.5},
        {"code": WarningCode.PARTIAL_GRID_COVERAGE},
        {"code": WarningCode.PARTIAL_GRID_COVERAGE, "fraction": 0.5, "count": 1},
    ])
    def test_warning_fields_must_match_the_code(self, kw):
        with pytest.raises(ValueError):
            DVHWarning(**kw)

    def test_parse_error_carries_the_warnings_found_before_it(self, tmp_path, cube):
        g = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        with pytest.raises(MetricParseError) as info:
            compute_dvh(cube, g, ["DMean[cGy]", "DMax[cGy]"])
        (w,) = info.value.warnings
        assert w.code is WarningCode.PARTIAL_GRID_COVERAGE
