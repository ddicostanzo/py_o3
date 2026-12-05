"""dvh_core.compute_dvh: typed results, returned warnings, rasterizer, slab volumes and phantom accuracy.

Phantoms come from tests/dvh_core_fixtures.py, go through the real dose reader and the accumulator, and
are compared with closed-form values. The phantom classes moved here from tests/test_dicom_dvh.py (#55
task-07) and assert on ``DVHResult`` and its returned warnings instead of the adapter's slot dict and log.
"""
from __future__ import annotations

import ast
import dataclasses
import time
import tracemalloc
from pathlib import Path
from types import SimpleNamespace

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
from tests.dvh_core_fixtures import (
    RoiSpec,
    box_contours,
    build_rtdose,
    build_rtstruct,
    field_dose,
    plane_centers,
    polygon_contour,
    rect_xy,
    ring_contours,
    sphere_contours,
)

D_METRICS = ["D100%[cGy]", "D95%[cGy]", "D50%[cGy]", "D5%[cGy]", "D1cc[cGy]", "D0.03cc[cGy]", "DMean[cGy]", "DMedian[cGy]"]
RESULT_FIELDS = ["min_dose_cgy", "max_dose_cgy", "mean_dose_cgy", "stdev_dose_cgy", "median_dose_cgy",
                 "in_grid_fraction", "total_volume_cc", "in_grid_volume_cc", "metrics", "accumulator", "warnings"]


def _axis(lo, hi, step):
    return np.arange(lo, hi + step / 2, step)


def _grid(tmp_path, field, xs, ys, zs, name="rd", **flips):
    build_rtdose(tmp_path / name, **field_dose(field, xs, ys, zs, **flips))
    res = read_dose_grid(tmp_path / name)
    assert res.grid is not None, res.reason
    return res.grid


def _uniform(tmp_path, xs, ys, zs, cgy=5000.0, **flips):
    return _grid(tmp_path, lambda X, Y, Z: np.full_like(X, cgy / 100.0), xs, ys, zs, **flips)


def _polys(specs):
    return [c.points for c in specs]


def _run(contours, grid, objectives=()):
    return compute_dvh(contours, grid, list(objectives))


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

    @pytest.mark.parametrize("sample_mm", [1e-6, 0.01, 0.0499])
    def test_sample_mm_has_a_lower_bound(self, grid, cube, sample_mm):
        # #77: nx * ny is unbounded otherwise
        with pytest.raises(ValueError, match="sample_mm"):
            compute_dvh(cube, grid, sample_mm=sample_mm)

    def test_sample_mm_at_the_lower_bound_is_accepted(self, grid, cube):
        assert isinstance(compute_dvh(cube, grid, sample_mm=0.05), DVHResult)

    @pytest.mark.parametrize("contours", [SimpleNamespace(contours="not a list"), 5, "abc", {"PTV": np.zeros((3, 3))}])
    def test_contours_that_are_not_a_contour_set_or_sequence_raise_a_type_error(self, grid, contours):
        # #89: no duck-typed ``.contours`` attribute; the error names the parameter. #129: a mapping would
        # otherwise iterate its keys
        with pytest.raises(TypeError, match="contours"):
            compute_dvh(contours, grid)

    @pytest.mark.parametrize("kw", [{"bin_width_cgy": 0.3}, {"bin_width_cgy": 1e-6}, {"max_dose_cgy": -1.0},
                                    {"max_dose_cgy": float("nan")}])
    def test_histogram_parameters_are_checked_before_any_skip(self, grid, kw):
        # #129: they used to be checked only after the NO_CONTOURS / NO_SLAB_THICKNESS early returns
        with pytest.raises(ValueError):
            compute_dvh([], grid, **kw)

    def test_corrupt_coordinate_cannot_allocate_an_unbounded_raster(self, grid, cube):
        # #128: one point at x = 1e7 mm would need 2e7 x 60 samples at the default 0.5 mm
        bad = cube[0].copy()
        bad[1, 0] = 1e7
        with pytest.raises(ValueError, match="span more than"):
            compute_dvh([bad, *cube[1:]], grid)

    @pytest.mark.parametrize("sample_mm", [0.05, 0.5])
    def test_extent_limit_is_in_mm_and_inclusive(self, grid, sample_mm):
        # the bound does not depend on sample_mm, so a large real structure sampled finely is never refused;
        # a 1000 mm wide, 0.2 mm tall slab is exactly at the limit and computes (or skips), never raises
        at = [c.points for c in box_contours((0, 0, 15), (1000.0, 0.2, 30), 3.0)]
        assert isinstance(compute_dvh(at, grid, sample_mm=sample_mm), (DVHResult, DVHSkip))
        over = [c.points for c in box_contours((0, 0, 15), (1000.002, 0.2, 30), 3.0)]
        with pytest.raises(ValueError, match="span more than 1000 mm"):
            compute_dvh(over, grid, sample_mm=sample_mm)

    def test_non_finite_coordinates_raise_a_value_error(self, grid, cube):
        bad = cube[0].copy()
        bad[1, 0] = np.inf
        with pytest.raises(ValueError, match="finite"):
            compute_dvh([bad, *cube[1:]], grid)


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


# --------------------------------------------------------------------------------------------
# Moved from tests/test_dicom_dvh.py (#55 task-07)
# --------------------------------------------------------------------------------------------

def _brute_force_mask(polys, x0, y0, nx, ny, d=0.5):
    """Independent even-odd fill: per sample, count the edges crossed by a ray towards +x."""
    mask = np.zeros((ny, nx), dtype=bool)
    for r in range(ny):
        py = y0 + (r + 0.5) * d
        for c in range(nx):
            px = x0 + (c + 0.5) * d
            inside = False
            for poly in polys:
                for (xa, ya), (xb, yb) in zip(poly, np.roll(poly, -1, axis=0), strict=True):
                    if (ya <= py) != (yb <= py):
                        xi = xa + (py - ya) * (xb - xa) / (yb - ya)
                        if xi > px:
                            inside = not inside
            mask[r, c] = inside
    return mask


class TestFillMask:
    def test_matches_brute_force_on_star_with_hole_and_island(self):
        rng = np.random.default_rng(7)
        t = np.sort(rng.uniform(0, 2 * np.pi, 23))
        star = np.column_stack([9 * np.cos(t) * (0.6 + 0.4 * rng.random(23)), 9 * np.sin(t) * (0.6 + 0.4 * rng.random(23))])
        hole = rect_xy((0.3, 0.2), (3.1, 2.3), ccw=False)
        island = rect_xy((-3.3, 3.1), (1.37, 1.21))
        polys = [star + 0.013, hole, island]
        x0, y0, nx, ny = -10.0, -10.0, 40, 40
        assert np.array_equal(dvh_compute._fill_mask(polys, x0, y0, nx, ny), _brute_force_mask(polys, x0, y0, nx, ny))

    def test_vertex_on_sample_row_is_not_double_counted(self):
        # diamond whose top/bottom/left/right vertices sit exactly on sample-row centers
        diamond = np.array([[0.0, -5.25], [5.25, 0.25], [0.0, 5.75], [-5.25, 0.25]])
        x0, y0, nx, ny = -6.0, -6.0, 24, 24
        mask = dvh_compute._fill_mask([diamond], x0, y0, nx, ny)
        assert np.array_equal(mask, _brute_force_mask([diamond], x0, y0, nx, ny))
        area = 0.5 * 10.5 * 11.0
        assert abs(mask.sum() * 0.25 - area) / area < 0.06  # boundary error ~ perimeter x 0.25 mm; the exact check is above

    def test_horizontal_edges_and_repeated_closing_vertex(self):
        sq = rect_xy((0, 0), (4, 4))
        closed = np.vstack([sq, sq[:1]])  # first point repeated at the end
        a = dvh_compute._fill_mask([closed], -3.0, -3.0, 12, 12)
        b = dvh_compute._fill_mask([sq], -3.0, -3.0, 12, 12)
        assert np.array_equal(a, b) and a.sum() == 64

    def test_polygon_outside_window_is_clipped(self):
        sq = rect_xy((100, 100), (4, 4))
        assert dvh_compute._fill_mask([sq], -3.0, -3.0, 12, 12).sum() == 0
        big = rect_xy((0, 0), (100, 100))
        assert dvh_compute._fill_mask([big], -3.0, -3.0, 12, 12).all()


class TestThickness:
    def test_uniform_planes_end_planes_use_full_gap(self):
        t = dvh_compute._slab_thickness(np.array([1.5, 4.5, 7.5, 10.5]), frame_spacing=2.0)
        assert np.allclose(t, [3, 3, 3, 3])

    def test_two_planes(self):
        assert np.allclose(dvh_compute._slab_thickness(np.array([0.0, 4.0]), 2.0), [4, 4])

    def test_half_gaps_capped_at_half_median_spacing(self):
        # gaps 2 and 6, median 4: half-gaps 1 and 2; end planes double their single half-gap
        assert np.allclose(dvh_compute._slab_thickness(np.array([0.0, 2.0, 8.0]), 2.0), [2, 3, 4])

    def test_single_plane_uses_frame_spacing(self):
        assert np.allclose(dvh_compute._slab_thickness(np.array([5.0]), 2.5), [2.5])

    def test_single_plane_without_frame_spacing_is_undefined(self):
        assert dvh_compute._slab_thickness(np.array([5.0]), None) is None


class TestUniform:
    def test_cube_volume_and_every_d_metric(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        cube = box_contours((0, 0, 15), (30, 30, 30), 3.0)
        assert [c.points[0, 2] for c in cube] == pytest.approx([1.5 + 3 * i for i in range(10)])
        res = _run(_polys(cube), grid, D_METRICS)
        assert not isinstance(res, DVHSkip)
        assert res.in_grid_volume_cc == pytest.approx(27.0, rel=0.01)
        assert res.total_volume_cc == pytest.approx(27.0, rel=0.01)
        assert res.in_grid_fraction == 1.0
        for obj in D_METRICS:
            assert res.metrics[obj] == pytest.approx(5000.0, rel=0.005), obj
        for key in ("min_dose_cgy", "max_dose_cgy", "mean_dose_cgy", "median_dose_cgy"):
            assert getattr(res, key) == pytest.approx(5000.0, rel=0.005)
        assert res.stdev_dose_cgy == pytest.approx(0.0, abs=1.0)

    def test_sphere_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-22, 22, 2), _axis(-22, 22, 2), _axis(-22, 22, 2))
        sphere = sphere_contours((0, 0, 0), 20.0, plane_spacing=2.0)
        res = _run(_polys(sphere), grid, ["DMean[cGy]"])
        assert res.in_grid_volume_cc == pytest.approx(33.51, rel=0.02)
        assert res.in_grid_fraction == 1.0


class TestGradients:
    def test_x_gradient_over_cube(self, tmp_path):
        # 5000 + 100 x cGy over x in [-15, 15]: 3500 .. 6500, mid-dose 5000
        grid = _grid(tmp_path, lambda X, Y, Z: (5000 + 100 * X) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid,
                   ["DMean[cGy]", "DMedian[cGy]", "D100%[cGy]", "V5000cGy[%]"])
        m = res.metrics
        assert res.in_grid_fraction == 1.0
        assert m["DMean[cGy]"] == pytest.approx(5000, rel=0.005)
        assert m["DMedian[cGy]"] == pytest.approx(5000, rel=0.005)
        assert m["V5000cGy[%]"] == pytest.approx(50.0, abs=1.0)
        assert abs(m["D100%[cGy]"] - 3500) <= 100 * 0.5  # within one 0.5 mm sample
        assert abs(res.max_dose_cgy - 6500) <= 100 * 0.5
        assert res.min_dose_cgy == m["D100%[cGy]"]

    def test_z_gradient_needs_interpolation_between_frames(self, tmp_path):
        # frames at 0.5 + 3k; every plane (1.5, 4.5, ...) sits 1 mm above a frame, so a
        # nearest-frame sampler would read 100 cGy/mm * 1 mm = 100 cGy too low (~2.9%)
        zs = 0.5 + 3 * np.arange(-1, 11)
        grid = _grid(tmp_path, lambda X, Y, Z: (2000 + 100 * Z) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), zs)
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]"])
        assert res.in_grid_fraction == 1.0
        assert res.metrics["DMean[cGy]"] == pytest.approx(3500, rel=0.005)
        assert res.metrics["DMean[cGy]"] == pytest.approx(3500, abs=1.0)  # linear field: interpolation is exact

    def test_in_plane_bilinear_between_voxels(self, tmp_path):
        # 10 mm voxels: samples between voxel centers must still follow the linear field
        grid = _grid(tmp_path, lambda X, Y, Z: (1000 + 10 * X + 20 * Y) / 100, _axis(-30, 30, 10), _axis(-30, 30, 10), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((3, -2, 15), (24, 18, 30))), grid, ["DMean[cGy]"])
        assert res.metrics["DMean[cGy]"] == pytest.approx(1000 + 30 - 40, abs=1.0)


class TestSlabs:
    def test_two_cubes_separated_by_a_gap_add_no_phantom_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 93, 3))
        two = box_contours((0, 0, 15), (30, 30, 30)) + box_contours((0, 0, 75), (30, 30, 30))
        assert two[10].points[0, 2] == pytest.approx(61.5)
        assert _run(_polys(two), grid).in_grid_volume_cc == pytest.approx(54.0, rel=0.01)

    def test_half_gap_cap_with_uneven_planes(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 13, 1))
        sq = rect_xy((0, 0), (20, 20))
        res = _run([np.column_stack([sq, np.full(4, z)]) for z in (0.0, 2.0, 8.0)], grid)
        assert res.in_grid_volume_cc == pytest.approx(400 * (2 + 3 + 4) / 1000, rel=0.005)

    def test_single_plane_uses_dose_frame_spacing(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run([box_contours((0, 0, 15), (20, 20, 3), z_planes=[15.0])[0].points], grid)
        assert res.in_grid_volume_cc == pytest.approx(20 * 20 * 3 / 1000, rel=0.01)

    def test_planes_within_0p01_mm_are_one_plane(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        big = polygon_contour(rect_xy((0, 0), (20, 20)), 10.001).points
        small = polygon_contour(rect_xy((14, 0), (5, 20)), 10.004).points
        top = polygon_contour(rect_xy((0, 0), (20, 20)), 13.0).points
        bottom = polygon_contour(rect_xy((0, 0), (20, 20)), 7.0).points
        res = _run([bottom, big, small, top], grid)
        assert res.in_grid_volume_cc == pytest.approx((400 * 3 + 500 * 3 + 400 * 3) / 1000, rel=0.005)


class TestPlaneTolerance:
    """#10: planes are grouped by a z tolerance, not by fixed 0.01 mm bins."""

    GRID = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))

    @staticmethod
    def _stack(z_mid, z_other):
        big = polygon_contour(rect_xy((0, 0), (20, 20)), z_mid).points
        small = polygon_contour(rect_xy((14, 0), (5, 20)), z_other).points
        top = polygon_contour(rect_xy((0, 0), (20, 20)), 13.0).points
        bottom = polygon_contour(rect_xy((0, 0), (20, 20)), 7.0).points
        return [bottom, big, small, top]

    def test_planes_straddling_a_0p01_mm_bin_are_one_plane(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        res = _run(self._stack(10.004, 10.006), grid)  # round(z*100) put these in two bins with sliver slabs
        assert res.in_grid_volume_cc == pytest.approx((400 * 3 + 500 * 3 + 400 * 3) / 1000, rel=0.005)

    def test_tolerance_keyword_groups_planes_0p04_mm_apart(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        one = compute_dvh(self._stack(10.0, 10.04), grid, plane_tol_mm=0.05)
        two = compute_dvh(self._stack(10.0, 10.04), grid, plane_tol_mm=0.01)
        assert one.in_grid_volume_cc == pytest.approx((400 * 3 + 500 * 3 + 400 * 3) / 1000, rel=0.005)
        assert two.in_grid_volume_cc != pytest.approx(one.in_grid_volume_cc, rel=0.005)

    def test_plane_span_is_bounded_by_the_tolerance(self):
        # #97: a chain of 0.04 mm gaps must not merge into one plane spanning 0.16 mm
        sq = rect_xy((0, 0), (10, 10))
        planes = dvh_compute._group_planes([np.column_stack([sq, np.full(4, z)]) for z in
                                            (0, 0.04, 0.08, 0.12, 0.16)], 0.05)
        assert len(planes) > 1
        for plane in planes:
            zs = [c[:, 2].mean() for c in plane]
            assert max(zs) - min(zs) <= 0.05

    def test_planes_3_mm_apart_never_group(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        sq = rect_xy((0, 0), (20, 20))
        res = compute_dvh([np.column_stack([sq, np.full(4, z)]) for z in (7.0, 10.0, 13.0)], grid)
        assert res.in_grid_volume_cc == pytest.approx(400 * 9 / 1000, rel=0.005)

    def test_default_is_the_constant(self):
        from dvh_core.constants import PLANE_TOL_MM

        assert PLANE_TOL_MM == 0.05
        sig = dvh_compute.compute_dvh.__kwdefaults__
        assert sig["plane_tol_mm"] == PLANE_TOL_MM

    @pytest.mark.parametrize("tol", [-0.01, float("nan"), float("inf")])
    def test_tolerance_must_be_finite_and_non_negative(self, grid, cube, tol):
        with pytest.raises(ValueError):
            compute_dvh(cube, grid, plane_tol_mm=tol)

    def test_single_frame_grid_samples_a_plane_within_the_tolerance(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [0.0])
        sq = rect_xy((0, 0), (20, 20))
        res = compute_dvh([np.column_stack([sq, np.full(4, z)]) for z in (0.004, 3.0)], grid)
        assert isinstance(res, DVHResult)
        assert res.in_grid_volume_cc == pytest.approx(400 * 3 / 1000, rel=0.005)
        assert res.mean_dose_cgy == pytest.approx(5000.0)

    def test_merged_plane_at_the_last_frame_stays_in_the_grid(self, tmp_path):
        # review #96: 10.0 and 10.006 merge to z = 10.003, just beyond the last frame (10.0); it must not drop out
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-2, 10, 3))
        sq = rect_xy((0, 0), (20, 20))
        planes = [np.column_stack([sq, np.full(4, z)]) for z in (4.0, 7.0)]
        res = compute_dvh([*planes, np.column_stack([sq, np.full(4, 10.0)]),
                           np.column_stack([rect_xy((0, 0), (4, 4)), np.full(4, 10.006)])], grid)
        assert res.in_grid_fraction == 1.0 and not res.warnings

    def test_single_frame_grid_rejects_a_plane_outside_the_tolerance(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [0.0])
        sq = rect_xy((0, 0), (20, 20))
        res = compute_dvh([np.column_stack([sq, np.full(4, z)]) for z in (0.2, 3.0)], grid)
        assert res == DVHSkip(SkipReason.OUT_OF_GRID)


class TestHolesAndCoverage:
    GRID = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))

    def test_hole_gives_outer_minus_inner(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        ring = ring_contours((0, 0, 15), (30, 30, 30), (10, 10, 30), 3.0)
        res = _run(_polys(ring), grid)
        assert res.in_grid_volume_cc == pytest.approx(27.0 - 3.0, rel=0.01)

    def test_island_inside_hole_adds_back(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        planes = plane_centers(0, 30, 3)
        nested = (ring_contours((0, 0, 15), (30, 30, 30), (20, 20, 30), 3.0, planes)
                  + box_contours((0, 0, 15), (8, 8, 30), z_planes=planes))
        assert _run(_polys(nested), grid).in_grid_volume_cc == pytest.approx(27.0 - 12.0 + 1.92, rel=0.01)

    def test_separate_islands_on_one_plane(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        planes = plane_centers(0, 30, 3)
        two = box_contours((-8, 0, 15), (10, 10, 30), z_planes=planes) + box_contours((8, 0, 15), (10, 10, 30), z_planes=planes)
        assert _run(_polys(two), grid).in_grid_volume_cc == pytest.approx(6.0, rel=0.01)

    def test_half_outside_grid(self, tmp_path):
        # last voxel center on the cube's midplane x = 0
        grid = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["V4000cGy[%]", "V4000cGy[cc]", "D95%[cGy]"])
        assert res.in_grid_fraction == pytest.approx(0.50, abs=0.02)
        assert res.total_volume_cc == pytest.approx(27.0, rel=0.01)
        assert res.in_grid_volume_cc == pytest.approx(13.5, rel=0.02)
        assert res.metrics["V4000cGy[%]"] == pytest.approx(100.0)  # relative to the in-grid part
        assert res.metrics["V4000cGy[cc]"] == pytest.approx(res.in_grid_volume_cc)
        (w,) = res.warnings
        assert w.code is WarningCode.PARTIAL_GRID_COVERAGE and "50" in w.message

    def test_full_coverage_returns_no_warning(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["D95%[cGy]"])
        assert res.in_grid_fraction == 1.0
        assert res.warnings == ()

    def test_fully_outside_grid_is_a_skip_reason(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        res = _run(_polys(box_contours((200, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]"])
        assert res == DVHSkip(SkipReason.OUT_OF_GRID, ())

    def test_planes_above_the_grid_only_count_in_total_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 15, 3))  # z covers -3..15
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid)
        assert res.in_grid_fraction == pytest.approx(0.5, abs=0.02)

    def test_single_frame_dose_samples_only_its_own_plane(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid)
        assert res.in_grid_fraction == pytest.approx(0.1, abs=0.001)
        assert res.in_grid_volume_cc == pytest.approx(2.7, rel=0.01)

    def test_single_plane_single_frame_has_no_slab_thickness(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
        res = _run([box_contours((0, 0, 4.5), (10, 10, 3), z_planes=[4.5])[0].points], grid)
        assert res == DVHSkip(SkipReason.NO_SLAB_THICKNESS, ())

    def test_dxcc_above_volume_gives_none_and_warns_without_names(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["D100cc[cGy]", "D95%[cGy]"])
        assert res.metrics["D100cc[cGy]"] is None
        assert res.metrics["D95%[cGy]"] == pytest.approx(5000, rel=0.005)
        assert res.warnings == (DVHWarning(WarningCode.METRICS_WITHOUT_VALUE, count=1),)
        assert "D100cc" not in res.warnings[0].message


class TestFlips:
    OBJ = ["DMean[cGy]", "DMedian[cGy]", "D95%[cGy]", "D5%[cGy]", "D100%[cGy]", "V3900cGy[%]", "V3900cGy[cc]"]

    @staticmethod
    def _field(X, Y, Z):
        return (3000 + 40 * X + 25 * Y + 60 * Z) / 100

    def _result(self, tmp_path, **flips):
        grid = _grid(tmp_path, self._field, _axis(-8, 20, 2), _axis(-16, 8, 2), _axis(0, 28, 2), **flips)
        box = box_contours((6, -4, 14), (20, 16, 20), plane_spacing=4.0)
        return _run(_polys(box), grid, self.OBJ)

    def test_unflipped_matches_analytic_mean(self, tmp_path):
        res = self._result(tmp_path)
        assert res.in_grid_fraction == 1.0
        assert res.metrics["DMean[cGy]"] == pytest.approx(3000 + 40 * 6 + 25 * -4 + 60 * 14, rel=0.005)

    @pytest.mark.parametrize("flip_x,flip_y,descending", [
        (True, False, False), (False, True, False), (True, True, False),
        (False, False, True), (True, False, True), (False, True, True), (True, True, True),
    ])
    def test_flipped_grid_gives_same_metrics(self, tmp_path, flip_x, flip_y, descending):
        ref = self._result(tmp_path)
        got = self._result(tmp_path, flip_x=flip_x, flip_y=flip_y, descending=descending)
        for obj in self.OBJ:
            assert got.metrics[obj] == pytest.approx(ref.metrics[obj], rel=0.001), obj
        for key in ("in_grid_volume_cc", "min_dose_cgy", "max_dose_cgy", "mean_dose_cgy", "median_dose_cgy",
                    "stdev_dose_cgy", "in_grid_fraction"):
            assert getattr(got, key) == pytest.approx(getattr(ref, key), rel=0.001, abs=1e-9), key


class TestOffCenterAsymmetric:
    # The plan's field 100 + 10x + 20y + 30z cGy is negative over most of this box (-200 cGy at
    # the (5, -40, 15) corner) and RTDOSE pixels are unsigned, so it cannot be written to a dose
    # file. Stopgap (a deviation, see findings): the same gradients plus a constant +1000 cGy.
    # A box is symmetric about its own center, so it cannot detect a mirror of the sample lattice
    # or of the sampled plane; test_tapered_triangle_detects_mirrors covers that.
    OFFSET = 1000.0

    @classmethod
    def field_cgy(cls, x, y, z):
        return cls.OFFSET + 100 + 10 * x + 20 * y + 30 * z

    def test_mean_and_extremes(self, tmp_path):
        grid = _grid(tmp_path, lambda X, Y, Z: self.field_cgy(X, Y, Z) / 100, _axis(3, 27, 1), _axis(-42, -8, 1), _axis(13, 57, 1))
        assert grid.dose_cgy.min() > 0
        box = box_contours((15, -25, 35), (20, 30, 40), plane_spacing=4.0)
        res = _run(_polys(box), grid, ["DMean[cGy]", "D100%[cGy]"])
        assert res.in_grid_fraction == 1.0
        # analytic, independent of the rasterizer: the field is linear and the sample lattice and planes are
        # symmetric about the box center, so the mean is the field at the center
        mean = self.field_cgy(15, -25, 35)
        assert res.metrics["DMean[cGy]"] == pytest.approx(mean, abs=0.005 * 800)  # original criterion: 0.5% of 800 cGy
        assert res.mean_dose_cgy == pytest.approx(mean, rel=0.005)
        # extremes occur at the first/last sample centers: 0.25 mm inside the box in x and y, on the outer planes in z
        zs = np.array(plane_centers(15, 55, 4.0))
        lo = self.field_cgy(5.25, -39.75, zs[0])
        hi = self.field_cgy(24.75, -10.25, zs[-1])
        assert res.min_dose_cgy == pytest.approx(lo, abs=1.0)
        assert res.max_dose_cgy == pytest.approx(hi, abs=1.0)
        # corners of the box itself, +-1% of the original field's Dmax (18 cGy): the lattice sits half a slab
        # (2 mm = 60 cGy) inside in z, so only the x/y/z ordering is checked against the corner values
        assert res.min_dose_cgy > self.field_cgy(5, -40, 15)
        assert res.max_dose_cgy < self.field_cgy(25, -10, 55)


    def test_tapered_triangle_detects_mirrors(self, tmp_path):
        # right-triangle cross-section that shrinks with z: asymmetric in x, y and z, so any axis swap or
        # mirror of the lattice, the sampler or the plane z moves the dose-weighted centroid
        grid = _grid(tmp_path, lambda X, Y, Z: self.field_cgy(X, Y, Z) / 100, _axis(1, 29, 1), _axis(-44, -6, 1), _axis(11, 61, 1))
        contours, num, den = [], 0.0, 0.0
        for z in plane_centers(15, 55, 4.0):
            s = 1 - (z - 15) / 80
            tri = np.array([[5, -40], [5 + 20 * s, -40], [5, -40 + 30 * s]])
            contours.append(np.column_stack([tri, np.full(3, z)]))
            area = 300 * s * s  # 0.5 * 20s * 30s; analytic, independent of the rasterizer
            num += area * self.field_cgy(5 + 20 * s / 3, -40 + 10 * s, z)  # linear field: mean = value at centroid
            den += area
        res = _run(contours, grid, ["DMean[cGy]"])
        assert res.in_grid_fraction == 1.0
        assert res.mean_dose_cgy == pytest.approx(num / den, rel=0.005)


def test_large_box_streams_with_bounded_memory(tmp_path):
    grid = _uniform(tmp_path, _axis(-210, 210, 10), _axis(-160, 160, 10), _axis(-10, 210, 10))
    box = box_contours((0, 0, 100), (400, 300, 200), plane_spacing=3.0)
    assert len(box) == 67
    contours = _polys(box)
    tracemalloc.start()
    t0 = time.perf_counter()
    try:
        res = _run(contours, grid, ["DMean[cGy]", "D95%[cGy]"])
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    print(f"peak {peak / 1e6:.1f} MB in {time.perf_counter() - t0:.1f} s")
    assert peak < 500e6
    assert res.in_grid_fraction == 1.0
    assert res.in_grid_volume_cc == pytest.approx(400 * 300 * 201 / 1000, rel=0.01)  # 67 planes x 3 mm
    assert res.metrics["DMean[cGy]"] == pytest.approx(5000, rel=0.001)
