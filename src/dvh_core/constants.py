"""Shared constants of the DVH core (dose grid reader, rasterizer and dose histogram).

Defined once here so the constants flow one way: ``dose_grid``, ``compute``, ``contours`` and ``accumulator`` import
from this module and never from each other for a constant.
"""
from __future__ import annotations

MAX_DOSE_CGY = 100_000.0  # 1000 Gy; bounds the histogram so one corrupt voxel cannot allocate gigabytes
DEFAULT_SAMPLE_MM = 0.5  # in-plane sample spacing of the contour rasterizer (mm)
DEFAULT_BIN_WIDTH_CGY = 0.1  # dose histogram bin width (cGy)
PLANE_TOL_MM = 0.05  # contours whose z gap to the previous contour (sorted by z) is within this are one plane (mm);
#                     also how far a plane may lie from the frame of a single-frame dose grid
PLANAR_TOL_MM = 0.01  # a CLOSED_PLANAR contour must lie within this z spread (mm)
GRID_EPS_MM = 1e-6  # tolerance for dose grid edges and frame offset comparisons (mm)


if __name__ == "__main__":
    pass
