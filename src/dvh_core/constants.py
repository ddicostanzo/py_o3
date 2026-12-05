"""Shared constants of the DVH core (dose grid reader, rasterizer and dose histogram).

Defined once here so the constants flow one way: ``dose_grid``, ``compute``, ``contours`` and ``accumulator`` import
from this module and never from each other for a constant.
"""
from __future__ import annotations

MAX_DOSE_CGY = 100_000.0  # 1000 Gy; bounds the histogram so one corrupt voxel cannot allocate gigabytes
DEFAULT_SAMPLE_MM = 0.5  # in-plane sample spacing of the contour rasterizer (mm)
DEFAULT_BIN_WIDTH_CGY = 0.1  # dose histogram bin width (cGy)
PLANE_TOL_MM = 0.05  # contours (sorted by z) within this of the first contour of their plane are one plane (mm);
#                     also how far a plane may lie from the frame of a single-frame dose grid
PLANAR_TOL_MM = 0.01  # a CLOSED_PLANAR contour must lie within this z spread (mm)
GRID_EPS_MM = 1e-6  # tolerance for dose grid edges and frame offset comparisons (mm)
_MAX_HIST_BINS = 10_000_000  # largest dose histogram (bins per cGy x max dose); the defaults need 1e6
_MIN_SAMPLE_MM = 0.05  # smallest in-plane sample spacing compute_dvh accepts (mm); bounds samples per mm of extent
_MAX_EXTENT_MM = 1000.0  # largest in-plane contour extent compute_dvh accepts (mm, per axis); no patient structure
#                          spans 1 m, so this only rejects corrupt coordinates, whatever the sample_mm


if __name__ == "__main__":
    pass
