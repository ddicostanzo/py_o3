"""DVH adapter (dicom_ingest.dvh): slot dict, O3 curve, fixed skip strings and labelled log lines.

The DVH computation itself (rasterizer, slabs, gradients, flips, coverage) is tested through the core API in
rt_dvh's own tests/test_compute.py and tests/test_contours.py (#55 task-07).
"""
from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pytest
from pydicom import dcmread
from rt_dvh import read_dose_grid

from dicom_ingest import dvh
from tests.dicom_ingest_fixtures import (
    RoiSpec,
    box_contours,
    build_rtdose,
    build_rtstruct,
    field_dose,
    polygon_contour,
    rect_xy,
)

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


# --------------------------------------------------------------------------------------------
# AC5: uniform dose, volume
# --------------------------------------------------------------------------------------------

class TestUniform:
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
# AC8: holes, islands, coverage
# --------------------------------------------------------------------------------------------

class TestHolesAndCoverage:
    GRID = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))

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
# #55 task-03: sample spacing parameter
# --------------------------------------------------------------------------------------------

class _CountingGrid:
    """Wraps a DoseGrid and records the distinct in-plane (x, y) points tested for coverage.

    rt_dvh 0.2.0 tests coverage per plane and per blended gap (z sampling and shape interpolation), so the number of
    ``contains`` calls depends on the sub-slab layout; the distinct (x, y) lattice is what ``sample_mm`` sets. Other
    attributes are forwarded, because rt_dvh's sampler reads the grid's axes and dose directly.
    """

    def __init__(self, grid):
        self._grid = grid
        self.xy = set()

    def __getattr__(self, name):
        return getattr(self._grid, name)

    @property
    def points(self):
        return len(self.xy)

    def contains(self, pts, **kw):
        self.xy.update(map(tuple, np.round(np.asarray(pts)[:, :2], 6).tolist()))
        return self._grid.contains(pts, **kw)

    def sample(self, pts, **kw):
        return self._grid.sample(pts, **kw)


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
    from rt_dvh import MetricParseError

    grid = _uniform(tmp_path, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    with caplog.at_level(logging.WARNING, logger="dicom_ingest.dvh"), pytest.raises(MetricParseError):
        _run(_polys(box_contours((0, 0, 15), (30, 30, 30))), grid, ["DMean[cGy]", "DMax[cGy]"], ref="slot #3")
    assert [r.getMessage() for r in caplog.records] == [
        "slot #3: dose grid covers 50.0% of the structure volume; DVH is for the in-grid part"]


def test_no_compatibility_shims_left_in_dicom_ingest():
    """#55: the DVH core lives in rt_dvh; no dicom_ingest shim module for it may come back
    (moved from the deleted tests/test_dvh_core_isolation.py)."""
    src = Path(__file__).resolve().parents[1] / "src"
    for stem in ("dose_grid", "metrics", "dvh_compute", "dvh_constants"):
        assert not (src / "dicom_ingest" / f"{stem}.py").exists(), stem
