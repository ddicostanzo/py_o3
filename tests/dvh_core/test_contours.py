"""dvh_core.read_contours: usable CLOSED_PLANAR contours and the returned dropped-contour warning (#55 task-07).

Moved from the contour-validity tests of tests/test_dicom_dvh.py; the adapter's log-line checks stay there.
"""
from __future__ import annotations

import numpy as np
from pydicom import dcmread

from dvh_core.compute import DVHWarning, WarningCode
from dvh_core.contours import read_contours
from tests.dvh_core_fixtures import ContourSpec, RoiSpec, build_rtstruct, polygon_contour, rect_xy


def _read(tmp_path, contours, number=1):
    build_rtstruct(tmp_path / "rs", [RoiSpec(number, "SYNTHETIC_ROI", contours)])
    return read_contours(dcmread(tmp_path / "rs"), number)


class TestContourValidity:
    SQ = rect_xy((0, 0), (10, 10))

    def test_point_count_mismatch_is_not_rasterized(self, tmp_path):
        good = polygon_contour(self.SQ, 5.0)
        for n in (3, 5, 0):
            bad = polygon_contour(self.SQ, 6.0, number_of_points=n)
            cs = _read(tmp_path, [good, bad])
            assert len(cs.contours) == 1 and cs.contours[0][0, 2] == 5.0 and cs.dropped == 1
            # the dropped slab is reported as a count only, never by name
            assert cs.warnings == (DVHWarning(WarningCode.CONTOURS_DROPPED, count=1),)
            assert cs.warnings[0].message == "1 closed planar contour(s) unusable and not rasterized"

    def test_empty_contour_data_is_not_rasterized(self, tmp_path):
        assert _read(tmp_path, [polygon_contour(self.SQ, 5.0, empty_data=True)]).contours == ()

    def test_only_closed_planar_is_used(self, tmp_path):
        pts = np.column_stack([self.SQ, np.full(4, 5.0)])
        specs = [ContourSpec(pts, geometric_type="OPEN_PLANAR"), ContourSpec(pts[:1], geometric_type="POINT"),
                 ContourSpec(pts[:2]), ContourSpec(pts)]
        assert len(_read(tmp_path, specs).contours) == 1  # two points cannot enclose anything

    def test_non_planar_contour_is_rejected(self, tmp_path):
        pts = np.column_stack([self.SQ, [5.0, 5.0, 5.0, 8.0]])
        assert _read(tmp_path, [ContourSpec(pts)]).contours == ()

    def test_roi_without_contours_or_missing_roi(self, tmp_path):
        assert _read(tmp_path, []).contours == ()
        assert read_contours(dcmread(tmp_path / "rs"), 99).contours == ()
