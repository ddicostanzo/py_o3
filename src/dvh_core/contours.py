"""RTSTRUCT contour reader: usable CLOSED_PLANAR contours of one ROI as ``(N, 3)`` float arrays in mm.

``read_contours(rtstruct, roi_number)`` -> ``ContourSet``. Nothing here logs: dropped contours are counted and
reported as a ``DVHWarning`` (count only, never the ROI name).
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from dvh_core.compute import DVHWarning, WarningCode
from dvh_core.constants import PLANAR_TOL_MM


@dataclass(frozen=True)
class ContourSet:
    """Usable contours of one ROI.

    Parameters
    ----------
    contours : tuple of numpy.ndarray
        ``(N, 3)`` float arrays in mm, one per usable CLOSED_PLANAR contour, in file order.
    dropped : int
        CLOSED_PLANAR contours that were unusable and are not rasterized.
    warnings : tuple of DVHWarning
        ``CONTOURS_DROPPED`` when ``dropped`` is not 0.
    """

    contours: tuple[np.ndarray, ...]
    dropped: int
    warnings: tuple[DVHWarning, ...] = ()


def read_contours(rtstruct, roi_number: int, *, planar_tol_mm: float = PLANAR_TOL_MM) -> ContourSet:
    """Usable contours of one ROI of an RTSTRUCT dataset.

    Skipped: any geometric type other than CLOSED_PLANAR, fewer than 3 points, ContourData that is missing, empty or
    non-numeric or whose length is not 3 x NumberOfContourPoints, non-finite values, and contours spread over more
    than ``planar_tol_mm`` in z. Skipped CLOSED_PLANAR contours are counted in ``dropped``.

    Parameters
    ----------
    rtstruct : pydicom.Dataset
        RTSTRUCT dataset.
    roi_number : int
        ReferencedROINumber of the ROI.
    planar_tol_mm : float, optional
        Largest z spread (mm) of a planar contour (keyword only, default 0.01; finite and >= 0).

    Returns
    -------
    ContourSet

    Raises
    ------
    ValueError
        When ``planar_tol_mm`` is negative or not finite.
    """
    if not (math.isfinite(planar_tol_mm) and planar_tol_mm >= 0):
        raise ValueError("planar_tol_mm must be finite and >= 0")
    out: list[np.ndarray] = []
    dropped = 0
    for roi in getattr(rtstruct, "ROIContourSequence", None) or []:
        if getattr(roi, "ReferencedROINumber", None) != roi_number:
            continue
        for item in getattr(roi, "ContourSequence", None) or []:
            pts = _contour_points(item, planar_tol_mm)
            if pts is not None:
                out.append(pts)
            elif str(getattr(item, "ContourGeometricType", "")).strip().upper() == "CLOSED_PLANAR":
                dropped += 1
    warnings = (DVHWarning(WarningCode.CONTOURS_DROPPED, count=dropped),) if dropped else ()
    return ContourSet(tuple(out), dropped, warnings)


def _contour_points(item, planar_tol_mm: float = PLANAR_TOL_MM) -> np.ndarray | None:
    if str(getattr(item, "ContourGeometricType", "")).strip().upper() != "CLOSED_PLANAR":
        return None
    data = getattr(item, "ContourData", None)
    n = getattr(item, "NumberOfContourPoints", None)
    if data is None or n is None:
        return None
    try:
        flat = np.asarray(data, dtype=float).ravel()
        n = int(n)
    except (TypeError, ValueError):
        return None
    if n < 3 or flat.size != 3 * n or not np.all(np.isfinite(flat)):
        return None
    pts = flat.reshape(n, 3)
    if np.ptp(pts[:, 2]) > planar_tol_mm:
        return None
    return pts


if __name__ == "__main__":
    pass
