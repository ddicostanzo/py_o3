"""Task-06: DVH computation (scanline rasterizer, z interpolation, slab volumes, grid coverage).

Phantoms come from the task-02 builders, go through the real dose reader (task-05) and the
accumulator (task-04), and are compared with closed-form values.
"""
from __future__ import annotations

import logging
import time
import tracemalloc

import numpy as np
import pytest
from pydicom import dcmread

from dicom_ingest import dvh
from dvh_core import compute as dvh_compute
from dvh_core.dose_grid import read_dose_grid
from tests.dicom_ingest_fixtures import (
    ContourSpec,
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
FIELD_KEYS = {"min_dose", "max_dose", "mean_dose", "stdev_dose", "median_dose", "in_grid_fraction",
              "total_volume_cc", "volume_cc", "curve", "metrics"}


def _axis(lo, hi, step):
    return np.arange(lo, hi + step / 2, step)


def _grid(tmp_path, field, xs, ys, zs, name="dose.dcm", **flips):
    build_rtdose(tmp_path / name, **field_dose(field, xs, ys, zs, **flips))
    res = read_dose_grid(tmp_path / name)
    assert res.grid is not None, res.reason
    return res.grid


def _uniform(tmp_path, xs, ys, zs, cgy=5000.0, **flips):
    return _grid(tmp_path, lambda X, Y, Z: np.full_like(X, cgy / 100.0), xs, ys, zs, **flips)


def _polys(specs):
    return [c.points for c in specs]


def _run(contours, grid, objectives=(), ref="slot #1"):
    return dvh.compute_slot(contours, grid, list(objectives), ref)


def _rel(a, b):
    return abs(a - b) / abs(b)


# --------------------------------------------------------------------------------------------
# Rasterizer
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


# --------------------------------------------------------------------------------------------
# Slab thickness
# --------------------------------------------------------------------------------------------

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


# --------------------------------------------------------------------------------------------
# AC5: uniform dose, volume
# --------------------------------------------------------------------------------------------

class TestUniform:
    def test_cube_volume_and_every_d_metric(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        cube = box_contours((0, 0, 15), (30, 30, 30), 3.0)
        assert [c.points[0, 2] for c in cube] == pytest.approx([1.5 + 3 * i for i in range(10)])
        res = _run(_polys(cube), grid, D_METRICS)
        assert "skip_reason" not in res
        assert res["volume_cc"] == pytest.approx(27.0, rel=0.01)
        assert res["total_volume_cc"] == pytest.approx(27.0, rel=0.01)
        assert res["in_grid_fraction"] == 1.0
        for obj in D_METRICS:
            assert res["metrics"][obj] == pytest.approx(5000.0, rel=0.005), obj
        for key in ("min_dose", "max_dose", "mean_dose", "median_dose"):
            assert res[key] == pytest.approx(5000.0, rel=0.005)
        assert res["stdev_dose"] == pytest.approx(0.0, abs=1.0)

    def test_sphere_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-22, 22, 2), _axis(-22, 22, 2), _axis(-22, 22, 2))
        sphere = sphere_contours((0, 0, 0), 20.0, plane_spacing=2.0)
        res = _run(_polys(sphere), grid, ["DMean[cGy]"])
        assert res["volume_cc"] == pytest.approx(33.51, rel=0.02)
        assert res["in_grid_fraction"] == 1.0

    def test_through_rtstruct_file_roundtrip(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        build_rtstruct(tmp_path / "rs.dcm", [RoiSpec(3, "SYNTHETIC_ROI", box_contours((0, 0, 15), (30, 30, 30)))])
        contours = dvh.read_roi_contours(dcmread(tmp_path / "rs.dcm"), 3)
        assert len(contours) == 10
        assert _run(contours, grid)["volume_cc"] == pytest.approx(27.0, rel=0.01)

    def test_result_has_plain_python_numbers_and_a_curve(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["D95%[cGy]", "V4000cGy[%]", "V4000cGy[cc]"])
        assert set(res) == FIELD_KEYS
        for key in FIELD_KEYS - {"curve", "metrics"}:
            assert type(res[key]) is float, key
        assert all(type(v) is float for v in res["metrics"].values())
        assert isinstance(res["curve"], str) and res["curve"].startswith("0,100.0000;")
        assert res["metrics"]["V4000cGy[%]"] == pytest.approx(100.0)
        assert res["metrics"]["V4000cGy[cc]"] == pytest.approx(res["volume_cc"])


# --------------------------------------------------------------------------------------------
# AC6, AC7: gradients
# --------------------------------------------------------------------------------------------

class TestGradients:
    def test_x_gradient_over_cube(self, tmp_path):
        # 5000 + 100 x cGy over x in [-15, 15]: 3500 .. 6500, mid-dose 5000
        grid = _grid(tmp_path, lambda X, Y, Z: (5000 + 100 * X) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid,
                   ["DMean[cGy]", "DMedian[cGy]", "D100%[cGy]", "V5000cGy[%]"])
        m = res["metrics"]
        assert res["in_grid_fraction"] == 1.0
        assert m["DMean[cGy]"] == pytest.approx(5000, rel=0.005)
        assert m["DMedian[cGy]"] == pytest.approx(5000, rel=0.005)
        assert m["V5000cGy[%]"] == pytest.approx(50.0, abs=1.0)
        assert abs(m["D100%[cGy]"] - 3500) <= 100 * 0.5  # within one 0.5 mm sample
        assert abs(res["max_dose"] - 6500) <= 100 * 0.5
        assert res["min_dose"] == m["D100%[cGy]"]

    def test_z_gradient_needs_interpolation_between_frames(self, tmp_path):
        # frames at 0.5 + 3k; every plane (1.5, 4.5, ...) sits 1 mm above a frame, so a
        # nearest-frame sampler would read 100 cGy/mm * 1 mm = 100 cGy too low (~2.9%)
        zs = 0.5 + 3 * np.arange(-1, 11)
        grid = _grid(tmp_path, lambda X, Y, Z: (2000 + 100 * Z) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), zs)
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]"])
        assert res["in_grid_fraction"] == 1.0
        assert res["metrics"]["DMean[cGy]"] == pytest.approx(3500, rel=0.005)
        assert res["metrics"]["DMean[cGy]"] == pytest.approx(3500, abs=1.0)  # linear field: interpolation is exact

    def test_in_plane_bilinear_between_voxels(self, tmp_path):
        # 10 mm voxels: samples between voxel centers must still follow the linear field
        grid = _grid(tmp_path, lambda X, Y, Z: (1000 + 10 * X + 20 * Y) / 100, _axis(-30, 30, 10), _axis(-30, 30, 10), _axis(-3, 33, 3))
        res = _run(_polys(box_contours((3, -2, 15), (24, 18, 30))), grid, ["DMean[cGy]"])
        assert res["metrics"]["DMean[cGy]"] == pytest.approx(1000 + 30 - 40, abs=1.0)


# --------------------------------------------------------------------------------------------
# AC8: holes, islands, coverage
# --------------------------------------------------------------------------------------------

class TestHolesAndCoverage:
    GRID = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))

    def test_hole_gives_outer_minus_inner(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        ring = ring_contours((0, 0, 15), (30, 30, 30), (10, 10, 30), 3.0)
        res = _run(_polys(ring), grid)
        assert res["volume_cc"] == pytest.approx(27.0 - 3.0, rel=0.01)

    def test_island_inside_hole_adds_back(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        planes = plane_centers(0, 30, 3)
        nested = (ring_contours((0, 0, 15), (30, 30, 30), (20, 20, 30), 3.0, planes)
                  + box_contours((0, 0, 15), (8, 8, 30), z_planes=planes))
        assert _run(_polys(nested), grid)["volume_cc"] == pytest.approx(27.0 - 12.0 + 1.92, rel=0.01)

    def test_separate_islands_on_one_plane(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        planes = plane_centers(0, 30, 3)
        two = box_contours((-8, 0, 15), (10, 10, 30), z_planes=planes) + box_contours((8, 0, 15), (10, 10, 30), z_planes=planes)
        assert _run(_polys(two), grid)["volume_cc"] == pytest.approx(6.0, rel=0.01)

    def test_half_outside_grid(self, tmp_path, caplog):
        # last voxel center on the cube's midplane x = 0
        grid = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        with caplog.at_level(logging.WARNING, logger="dicom_ingest.dvh"):
            res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["V4000cGy[%]", "V4000cGy[cc]", "D95%[cGy]"], ref="slot #4")
        assert res["in_grid_fraction"] == pytest.approx(0.50, abs=0.02)
        assert res["total_volume_cc"] == pytest.approx(27.0, rel=0.01)
        assert res["volume_cc"] == pytest.approx(13.5, rel=0.02)
        assert res["metrics"]["V4000cGy[%]"] == pytest.approx(100.0)  # relative to the in-grid part
        assert res["metrics"]["V4000cGy[cc]"] == pytest.approx(res["volume_cc"])
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1 and warnings[0].startswith("slot #4") and "50" in warnings[0]

    def test_full_coverage_logs_nothing(self, tmp_path, caplog):
        grid = _uniform(tmp_path, *self.GRID)
        with caplog.at_level(logging.DEBUG, logger="dicom_ingest.dvh"):
            res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["D95%[cGy]"])
        assert res["in_grid_fraction"] == 1.0
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    def test_fully_outside_grid_is_a_skip_reason(self, tmp_path):
        grid = _uniform(tmp_path, *self.GRID)
        res = _run(_polys(box_contours((200, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]"])
        assert res == {"skip_reason": dvh.OUT_OF_GRID}

    def test_planes_above_the_grid_only_count_in_total_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 15, 3))  # z covers -3..15
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid)
        assert res["in_grid_fraction"] == pytest.approx(0.5, abs=0.02)

    def test_single_frame_dose_samples_only_its_own_plane(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
        res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid)
        assert res["in_grid_fraction"] == pytest.approx(0.1, abs=0.001)
        assert res["volume_cc"] == pytest.approx(2.7, rel=0.01)

    def test_single_plane_single_frame_has_no_slab_thickness(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
        res = _run([box_contours((0, 0, 4.5), (10, 10, 3), z_planes=[4.5])[0].points], grid)
        assert res == {"skip_reason": dvh.NO_SLAB_THICKNESS}

    def test_dxcc_above_volume_gives_none_and_warns_without_names(self, tmp_path, caplog):
        grid = _uniform(tmp_path, *self.GRID)
        with caplog.at_level(logging.WARNING, logger="dicom_ingest.dvh"):
            res = _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["D100cc[cGy]", "D95%[cGy]"], ref="slot #2")
        assert res["metrics"]["D100cc[cGy]"] is None
        assert res["metrics"]["D95%[cGy]"] == pytest.approx(5000, rel=0.005)
        msgs = [r.getMessage() for r in caplog.records]
        assert len(msgs) == 1 and msgs[0].startswith("slot #2") and "D100cc" not in msgs[0]


# --------------------------------------------------------------------------------------------
# Slab volumes, plane grouping
# --------------------------------------------------------------------------------------------

class TestSlabs:
    def test_two_cubes_separated_by_a_gap_add_no_phantom_volume(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 93, 3))
        two = box_contours((0, 0, 15), (30, 30, 30)) + box_contours((0, 0, 75), (30, 30, 30))
        assert two[10].points[0, 2] == pytest.approx(61.5)
        assert _run(_polys(two), grid)["volume_cc"] == pytest.approx(54.0, rel=0.01)

    def test_half_gap_cap_with_uneven_planes(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 13, 1))
        sq = rect_xy((0, 0), (20, 20))
        res = _run([np.column_stack([sq, np.full(4, z)]) for z in (0.0, 2.0, 8.0)], grid)
        assert res["volume_cc"] == pytest.approx(400 * (2 + 3 + 4) / 1000, rel=0.005)

    def test_single_plane_uses_dose_frame_spacing(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        res = _run([box_contours((0, 0, 15), (20, 20, 3), z_planes=[15.0])[0].points], grid)
        assert res["volume_cc"] == pytest.approx(20 * 20 * 3 / 1000, rel=0.01)

    def test_planes_within_0p01_mm_are_one_plane(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        big = polygon_contour(rect_xy((0, 0), (20, 20)), 10.001).points
        small = polygon_contour(rect_xy((14, 0), (5, 20)), 10.004).points
        top = polygon_contour(rect_xy((0, 0), (20, 20)), 13.0).points
        bottom = polygon_contour(rect_xy((0, 0), (20, 20)), 7.0).points
        res = _run([bottom, big, small, top], grid)
        assert res["volume_cc"] == pytest.approx((400 * 3 + 500 * 3 + 400 * 3) / 1000, rel=0.005)


# --------------------------------------------------------------------------------------------
# AC9: flipped grids
# --------------------------------------------------------------------------------------------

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
        assert res["in_grid_fraction"] == 1.0
        assert res["metrics"]["DMean[cGy]"] == pytest.approx(3000 + 40 * 6 + 25 * -4 + 60 * 14, rel=0.005)

    @pytest.mark.parametrize("flip_x,flip_y,descending", [
        (True, False, False), (False, True, False), (True, True, False),
        (False, False, True), (True, False, True), (False, True, True), (True, True, True),
    ])
    def test_flipped_grid_gives_same_metrics(self, tmp_path, flip_x, flip_y, descending):
        ref = self._result(tmp_path)
        got = self._result(tmp_path, flip_x=flip_x, flip_y=flip_y, descending=descending)
        for obj in self.OBJ:
            assert got["metrics"][obj] == pytest.approx(ref["metrics"][obj], rel=0.001), obj
        for key in ("volume_cc", "min_dose", "max_dose", "mean_dose", "median_dose", "stdev_dose", "in_grid_fraction"):
            assert got[key] == pytest.approx(ref[key], rel=0.001, abs=1e-9), key


# --------------------------------------------------------------------------------------------
# Off-center asymmetric box
# --------------------------------------------------------------------------------------------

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
        assert res["in_grid_fraction"] == 1.0
        # analytic, independent of the rasterizer: the field is linear and the sample lattice and planes are
        # symmetric about the box center, so the mean is the field at the center
        mean = self.field_cgy(15, -25, 35)
        assert res["metrics"]["DMean[cGy]"] == pytest.approx(mean, abs=0.005 * 800)  # original criterion: 0.5% of 800 cGy
        assert res["mean_dose"] == pytest.approx(mean, rel=0.005)
        # extremes occur at the first/last sample centers: 0.25 mm inside the box in x and y, on the outer planes in z
        zs = np.array(plane_centers(15, 55, 4.0))
        lo = self.field_cgy(5.25, -39.75, zs[0])
        hi = self.field_cgy(24.75, -10.25, zs[-1])
        assert res["min_dose"] == pytest.approx(lo, abs=1.0)
        assert res["max_dose"] == pytest.approx(hi, abs=1.0)
        # corners of the box itself, +-1% of the original field's Dmax (18 cGy): the lattice sits half a slab
        # (2 mm = 60 cGy) inside in z, so only the x/y/z ordering is checked against the corner values
        assert res["min_dose"] > self.field_cgy(5, -40, 15)
        assert res["max_dose"] < self.field_cgy(25, -10, 55)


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
        assert res["in_grid_fraction"] == 1.0
        assert res["mean_dose"] == pytest.approx(num / den, rel=0.005)


# --------------------------------------------------------------------------------------------
# Contour validity (RTSTRUCT read)
# --------------------------------------------------------------------------------------------

def _read(tmp_path, contours, number=1):
    build_rtstruct(tmp_path / "rs.dcm", [RoiSpec(number, "SYNTHETIC_ROI", contours)])
    return dvh.read_roi_contours(dcmread(tmp_path / "rs.dcm"), number)


class TestContourValidity:
    SQ = rect_xy((0, 0), (10, 10))

    def test_point_count_mismatch_is_not_rasterized(self, tmp_path, caplog):
        good = polygon_contour(self.SQ, 5.0)
        for n in (3, 5, 0):
            caplog.clear()
            caplog.set_level(logging.WARNING, logger="dicom_ingest.dvh")
            bad = polygon_contour(self.SQ, 6.0, number_of_points=n)
            got = _read(tmp_path, [good, bad])
            assert len(got) == 1 and got[0][0, 2] == 5.0
            # the dropped slab is reported by ROI number and count only, never by name
            assert [r.getMessage() for r in caplog.records] == ["ROI 1: 1 closed planar contour(s) unusable and not rasterized"]

    def test_valid_contours_log_nothing(self, tmp_path, caplog):
        caplog.set_level(logging.WARNING, logger="dicom_ingest.dvh")
        _read(tmp_path, [polygon_contour(self.SQ, 5.0), polygon_contour(self.SQ, 6.0)])
        assert not caplog.records

    def test_empty_contour_data_is_not_rasterized(self, tmp_path):
        assert _read(tmp_path, [polygon_contour(self.SQ, 5.0, empty_data=True)]) == []

    def test_only_closed_planar_is_used(self, tmp_path):
        pts = np.column_stack([self.SQ, np.full(4, 5.0)])
        specs = [ContourSpec(pts, geometric_type="OPEN_PLANAR"), ContourSpec(pts[:1], geometric_type="POINT"),
                 ContourSpec(pts[:2]), ContourSpec(pts)]
        assert len(_read(tmp_path, specs)) == 1  # two points cannot enclose anything

    def test_non_planar_contour_is_rejected(self, tmp_path):
        pts = np.column_stack([self.SQ, [5.0, 5.0, 5.0, 8.0]])
        assert _read(tmp_path, [ContourSpec(pts)]) == []

    def test_roi_without_contours_or_missing_roi(self, tmp_path):
        assert _read(tmp_path, []) == []
        assert dvh.read_roi_contours(dcmread(tmp_path / "rs.dcm"), 99) == []

    def test_structure_with_no_valid_contours_is_a_skip_reason(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        bad = _read(tmp_path, [polygon_contour(self.SQ, 5.0, number_of_points=7), polygon_contour(self.SQ, 6.0, empty_data=True)])
        assert _run(bad, grid, ["DMean[cGy]"]) == {"skip_reason": dvh.NO_CONTOURS}
        assert _run([], grid) == {"skip_reason": dvh.NO_CONTOURS}

    def test_degenerate_structure_with_no_samples_is_a_skip_reason(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        sliver = np.column_stack([rect_xy((0, 0), (10, 0.0)), np.full(4, 5.0)])
        assert _run([sliver, sliver + [0, 0, 3]], grid) == {"skip_reason": dvh.NO_SAMPLES}

    def test_skip_reasons_are_fixed_strings_without_names(self):
        for reason in (dvh.NO_CONTOURS, dvh.NO_SAMPLES, dvh.OUT_OF_GRID, dvh.NO_SLAB_THICKNESS):
            assert isinstance(reason, str) and reason and "SYNTHETIC" not in reason


# --------------------------------------------------------------------------------------------
# Memory
# --------------------------------------------------------------------------------------------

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
    assert res["in_grid_fraction"] == 1.0
    assert res["volume_cc"] == pytest.approx(400 * 300 * 201 / 1000, rel=0.01)  # 67 planes x 3 mm
    assert res["metrics"]["DMean[cGy]"] == pytest.approx(5000, rel=0.001)


# --------------------------------------------------------------------------------------------
# #55 task-03: sample spacing parameter
# --------------------------------------------------------------------------------------------

class _CountingGrid:
    """Wraps a DoseGrid and counts the sample points tested for coverage."""

    def __init__(self, grid):
        self._grid = grid
        self.z = grid.z
        self.points = 0

    def contains(self, pts):
        self.points += len(pts)
        return self._grid.contains(pts)

    def sample(self, pts):
        return self._grid.sample(pts)


class TestSampleSpacing:
    def test_one_mm_spacing_gives_same_volume_with_a_quarter_of_the_samples(self, tmp_path):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        box = _polys(box_contours((0, 0, 15), (20, 20, 30), 3.0))
        fine, coarse = _CountingGrid(grid), _CountingGrid(grid)
        a = dvh.compute_slot(box, fine, ["DMean[cGy]"], "slot #1")
        b = dvh.compute_slot(box, coarse, ["DMean[cGy]"], "slot #1", sample_mm=1.0)
        assert b["volume_cc"] == pytest.approx(a["volume_cc"], rel=0.01)
        assert b["volume_cc"] == pytest.approx(12.0, rel=0.01)
        assert fine.points == 4 * coarse.points

    def test_default_equals_explicit_half_millimetre(self, tmp_path):
        grid = _grid(tmp_path, lambda X, Y, Z: (5000 + 100 * X) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        box = _polys(box_contours((0, 0, 15), (30, 30, 30)))
        assert dvh.compute_slot(box, grid, ["D95%[cGy]"]) == dvh.compute_slot(box, grid, ["D95%[cGy]"], sample_mm=0.5)

    @pytest.mark.parametrize("sample_mm", [0.0, -0.5, float("nan"), float("inf")])
    def test_invalid_spacing_raises(self, tmp_path, sample_mm):
        grid = _uniform(tmp_path, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
        with pytest.raises(ValueError):
            dvh.compute_slot(_polys(box_contours((0, 0, 15), (20, 20, 30))), grid, [], sample_mm=sample_mm)


def test_coverage_warning_is_logged_before_a_metric_parse_error(tmp_path, caplog):
    # the pre-#55 compute_slot logged the coverage warning, then raised on the bad objective (PR #78 review)
    from dvh_core.metrics import MetricParseError

    grid = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    with caplog.at_level(logging.WARNING, logger="dicom_ingest.dvh"), pytest.raises(MetricParseError):
        _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]", "DMax[cGy]"], ref="slot #3")
    assert [r.getMessage() for r in caplog.records] == [
        "slot #3: dose grid covers 50.0% of the structure volume; DVH is for the in-grid part"]
