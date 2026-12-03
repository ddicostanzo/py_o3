"""Pure DVH computation: scanline rasterization of RTSTRUCT contours, dose sampling and slab volumes.

- ``read_contours(rtstruct, roi_number)`` -> ``ContourSet`` (usable CLOSED_PLANAR contours, dropped count, warnings).
- ``compute_dvh(contours, grid, objectives)`` -> ``DVHResult`` or ``DVHSkip``.

Each plane is filled on a ``sample_mm`` (default 0.5 mm) in-plane lattice (sample points at cell centers, anchored at
the structure bounding-box minimum). A sample stands for ``sample_mm^2 x slab thickness``. Dose comes from
``DoseGrid.sample`` (trilinear: bilinear in plane, linear in z between frames). Planes stream one at a time into a
``DoseAccumulator``, so memory is bounded by one plane's samples.

Nothing here logs: warnings are returned as ``DVHWarning`` values whose text holds counts and fractions only, never
an ROI name, label or DICOM value. ``dicom_ingest.dvh`` is the adapter that logs them.
"""
from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import Enum

import numpy as np

from dicom_ingest.dose_grid import DoseGrid
from dicom_ingest.dvh_constants import (
    DEFAULT_BIN_WIDTH_CGY,
    DEFAULT_SAMPLE_MM,
    MAX_DOSE_CGY,
    PLANAR_TOL_MM,
    PLANE_DECIMALS,
)
from dicom_ingest.metrics import DoseAccumulator, evaluate_metrics


class SkipReason(str, Enum):
    """Why no DVH could be computed for a structure."""

    NO_CONTOURS = "no_contours"
    OUT_OF_GRID = "out_of_grid"
    NO_SAMPLES = "no_samples"
    NO_SLAB_THICKNESS = "no_slab_thickness"


class WarningCode(str, Enum):
    """Kinds of ``DVHWarning``."""

    CONTOURS_DROPPED = "contours_dropped"
    PARTIAL_GRID_COVERAGE = "partial_grid_coverage"
    METRICS_WITHOUT_VALUE = "metrics_without_value"


@dataclass(frozen=True)
class DVHWarning:
    """A condition the caller should report.

    Parameters
    ----------
    code : WarningCode
        Kind of warning.
    count : int or None
        Number of dropped contours (``CONTOURS_DROPPED``) or metrics without a value (``METRICS_WITHOUT_VALUE``).
    fraction : float or None
        In-grid fraction of the structure volume (``PARTIAL_GRID_COVERAGE``).
    """

    code: WarningCode
    count: int | None = None
    fraction: float | None = None

    @property
    def message(self) -> str:
        """Fixed text with the count or percentage only (no names, labels or DICOM values)."""
        if self.code is WarningCode.CONTOURS_DROPPED:
            return f"{self.count:d} closed planar contour(s) unusable and not rasterized"
        if self.code is WarningCode.PARTIAL_GRID_COVERAGE:
            return f"dose grid covers {100.0 * self.fraction:.1f}% of the structure volume; DVH is for the in-grid part"
        return f"{self.count:d} DVH metric(s) have no value (volume too small for a Dxcc)"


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


@dataclass(frozen=True)
class DVHResult:
    """DVH statistics of one structure. Doses in cGy, volumes in cc, every number a plain Python float.

    Parameters
    ----------
    min_dose_cgy, max_dose_cgy, mean_dose_cgy, stdev_dose_cgy, median_dose_cgy : float
        Exact weighted statistics of the in-grid samples (median is D50%).
    in_grid_fraction : float
        Fraction of the contour volume inside the dose grid (exactly 1.0 when no sample is outside).
    total_volume_cc : float
        Contour volume, including any part outside the grid.
    in_grid_volume_cc : float
        Volume inside the grid; every metric is relative to it.
    metrics : dict
        Objective string -> value, None when it has no value (Dxcc above the volume).
    accumulator : DoseAccumulator
        The filled accumulator, for further queries.
    warnings : tuple of DVHWarning
        ``PARTIAL_GRID_COVERAGE`` and/or ``METRICS_WITHOUT_VALUE``, in that order.
    """

    min_dose_cgy: float
    max_dose_cgy: float
    mean_dose_cgy: float
    stdev_dose_cgy: float
    median_dose_cgy: float
    in_grid_fraction: float
    total_volume_cc: float
    in_grid_volume_cc: float
    metrics: dict[str, float | None]
    accumulator: DoseAccumulator
    warnings: tuple[DVHWarning, ...] = ()


@dataclass(frozen=True)
class DVHSkip:
    """No DVH for this structure.

    Parameters
    ----------
    reason : SkipReason
        Why.
    warnings : tuple of DVHWarning
        Warnings raised before the skip (currently always empty).
    """

    reason: SkipReason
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
        Largest z spread (mm) of a planar contour (keyword only, default 0.01).

    Returns
    -------
    ContourSet
    """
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


def _fill_mask(polys: list[np.ndarray], x0: float, y0: float, nx: int, ny: int, d: float = DEFAULT_SAMPLE_MM) -> np.ndarray:
    """Even-odd fill of every polygon (``(N, 2)`` arrays) onto an ``ny x nx`` lattice of cell centers.

    Row ``r`` is at ``y0 + (r + 0.5) d``. An edge crosses a row when ``ymin <= y < ymax`` (half-open, so a
    vertex on a row is counted once); crossings are sorted per row and filled in pairs. Fully vectorized.
    """
    p = np.concatenate([np.asarray(q, dtype=float) for q in polys])
    q = np.concatenate([np.roll(np.asarray(v, dtype=float), -1, axis=0) for v in polys])
    flip = p[:, 1] > q[:, 1]
    lo, hi = np.where(flip[:, None], q, p), np.where(flip[:, None], p, q)  # lo has the smaller y
    keep = hi[:, 1] > lo[:, 1]  # drops horizontal edges (and the repeated closing vertex)
    lo, hi = lo[keep], hi[keep]
    r0 = np.maximum(np.ceil((lo[:, 1] - y0) / d - 0.5), 0).astype(np.int64)
    r1 = np.minimum(np.ceil((hi[:, 1] - y0) / d - 0.5) - 1, ny - 1).astype(np.int64)  # inclusive
    n_rows = np.maximum(r1 - r0 + 1, 0)
    mask = np.zeros((ny, nx), dtype=bool)
    if n_rows.sum() == 0:
        return mask
    edge = np.repeat(np.arange(len(lo)), n_rows)
    row = r0[edge] + np.arange(n_rows.sum()) - np.repeat(np.cumsum(n_rows) - n_rows, n_rows)
    yr = y0 + (row + 0.5) * d
    x = lo[edge, 0] + (yr - lo[edge, 1]) * (hi[edge, 0] - lo[edge, 0]) / (hi[edge, 1] - lo[edge, 1])
    order = np.lexsort((x, row))
    x, row = x[order], row[order]
    # every row holds an even number of crossings (set by the integer row ranges, not by x), so
    # starts/ends alternate globally
    c = np.clip(np.ceil((x - x0) / d - 0.5), 0, nx).astype(np.int64)
    base = row[0::2] * (nx + 1)
    size = ny * (nx + 1)
    toggle = np.bincount(base + c[0::2], minlength=size) - np.bincount(base + c[1::2], minlength=size)
    return np.cumsum(toggle.reshape(ny, nx + 1), axis=1)[:, :nx] > 0


def _slab_thickness(zs: np.ndarray, frame_spacing: float | None) -> np.ndarray | None:
    """Slab thickness (mm) for ascending plane positions ``zs``.

    Half the gap above plus half the gap below; each half-gap is capped at half the median plane
    spacing; an end plane takes its single neighbor's half-gap on both sides (the full gap, capped).
    A single plane uses ``frame_spacing`` (None when that is unknown).
    """
    if len(zs) == 1:
        return None if frame_spacing is None else np.array([float(frame_spacing)])
    gaps = np.diff(zs)
    half = np.minimum(gaps, np.median(gaps)) / 2
    t = np.zeros(len(zs))
    t[:-1] += half
    t[1:] += half
    t[0] += half[0]
    t[-1] += half[-1]
    return t


def compute_dvh(
    contours: ContourSet | Sequence[np.ndarray],
    grid: DoseGrid,
    objectives: Iterable[str] = (),
    *,
    sample_mm: float = DEFAULT_SAMPLE_MM,
    bin_width_cgy: float = DEFAULT_BIN_WIDTH_CGY,
    max_dose_cgy: float = MAX_DOSE_CGY,
) -> DVHResult | DVHSkip:
    """Compute one structure's DVH against ``grid``.

    Parameters
    ----------
    contours : ContourSet or sequence of numpy.ndarray
        ``(N, 3)`` arrays in mm, normally from ``read_contours``; arrays with fewer than 3 points are ignored.
    grid : DoseGrid
        Accepted dose grid.
    objectives : iterable of str, optional
        Metric strings; every one must parse (``MetricParseError`` otherwise, raised only when a DVH is computed).
    sample_mm : float, optional
        In-plane sample spacing in mm (keyword only; positive and finite).
    bin_width_cgy : float, optional
        Histogram bin width in cGy (``DoseAccumulator``).
    max_dose_cgy : float, optional
        Largest accepted dose in cGy (``DoseAccumulator``).

    Returns
    -------
    DVHResult or DVHSkip

    Raises
    ------
    ValueError
        On an invalid parameter, or a sampled dose above ``max_dose_cgy``.
    """
    if not (math.isfinite(sample_mm) and sample_mm > 0):
        raise ValueError("sample_mm must be positive and finite")
    if isinstance(contours, ContourSet):
        contours = contours.contours
    contours = [np.asarray(c, dtype=float) for c in contours if len(c) >= 3]
    if not contours:
        return DVHSkip(SkipReason.NO_CONTOURS)

    planes: dict[int, list[np.ndarray]] = defaultdict(list)
    for c in contours:
        planes[round(float(c[:, 2].mean()) * 10 ** PLANE_DECIMALS)].append(c)
    keys = sorted(planes)
    zs = np.array([np.mean([c[:, 2].mean() for c in planes[k]]) for k in keys])
    frame_spacing = float(np.median(np.diff(grid.z))) if len(grid.z) > 1 else None
    thickness = _slab_thickness(zs, frame_spacing)
    if thickness is None:
        return DVHSkip(SkipReason.NO_SLAB_THICKNESS)

    allxy = np.concatenate([c[:, :2] for c in contours])
    x0, y0 = allxy.min(axis=0)
    nx = max(1, math.ceil((allxy[:, 0].max() - x0) / sample_mm - 1e-9))
    ny = max(1, math.ceil((allxy[:, 1].max() - y0) / sample_mm - 1e-9))

    acc = DoseAccumulator(bin_width_cgy=bin_width_cgy, max_dose_cgy=max_dose_cgy)
    total_cc = in_cc = 0.0
    excluded = 0
    for key, z, t in zip(keys, zs, thickness, strict=True):
        rows, cols = np.nonzero(_fill_mask([c[:, :2] for c in planes[key]], x0, y0, nx, ny, sample_mm))
        if rows.size == 0:
            continue
        w = sample_mm * sample_mm * float(t) / 1000.0  # cc per sample
        pts = np.column_stack([x0 + (cols + 0.5) * sample_mm, y0 + (rows + 0.5) * sample_mm, np.full(rows.size, z)])
        inside = grid.contains(pts)
        n_in = int(inside.sum())
        excluded += rows.size - n_in
        total_cc += rows.size * w
        in_cc += n_in * w
        if n_in:
            acc.add(grid.sample(pts[inside]), np.full(n_in, w))
    if total_cc == 0:  # contours enclose no lattice sample (slivers, tiny structures)
        return DVHSkip(SkipReason.NO_SAMPLES)
    if acc.empty:
        return DVHSkip(SkipReason.OUT_OF_GRID)

    fraction = 1.0 if excluded == 0 else in_cc / total_cc  # integer count decides "below 100%", not float noise
    warnings: list[DVHWarning] = []
    if excluded:
        warnings.append(DVHWarning(WarningCode.PARTIAL_GRID_COVERAGE, fraction=float(fraction)))
    metrics = {k: (None if v is None else float(v)) for k, v in evaluate_metrics(objectives, acc).items()}
    if (missing := sum(v is None for v in metrics.values())):
        warnings.append(DVHWarning(WarningCode.METRICS_WITHOUT_VALUE, count=missing))
    return DVHResult(
        min_dose_cgy=float(acc.minimum), max_dose_cgy=float(acc.maximum), mean_dose_cgy=float(acc.mean),
        stdev_dose_cgy=float(acc.stdev), median_dose_cgy=float(acc.median), in_grid_fraction=float(fraction),
        total_volume_cc=float(total_cc), in_grid_volume_cc=float(acc.total_volume_cc), metrics=metrics,
        accumulator=acc, warnings=tuple(warnings),
    )


if __name__ == "__main__":
    pass
