"""DVH computation: scanline rasterization of contours, dose sampling and slab volumes.

``compute_dvh(contours, grid, objectives)`` -> ``DVHResult`` or ``DVHSkip``.

Each plane is filled on a ``sample_mm`` (default 0.5 mm) in-plane lattice (sample points at cell centers, anchored at
the structure bounding-box minimum). A sample stands for ``sample_mm^2 x slab thickness``. Dose comes from
``DoseGrid.sample`` (trilinear: bilinear in plane, linear in z between frames). Planes stream one at a time into a
``DoseAccumulator``, so memory is bounded by one plane's samples.

Nothing here logs: warnings are returned as ``DVHWarning`` values whose text holds counts and fractions only, never
an ROI name, label or DICOM value.
"""
from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum

import numpy as np

from dvh_core.accumulator import DoseAccumulator
from dvh_core.constants import (
    _MAX_EXTENT_MM,
    _MIN_SAMPLE_MM,
    DEFAULT_BIN_WIDTH_CGY,
    DEFAULT_SAMPLE_MM,
    MAX_DOSE_CGY,
    PLANE_TOL_MM,
)
from dvh_core.dose_grid import DoseGrid
from dvh_core.metrics import MetricParseError, evaluate_metrics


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

    def __post_init__(self) -> None:
        if self.code is WarningCode.PARTIAL_GRID_COVERAGE:
            if self.fraction is None or self.count is not None:
                raise ValueError("PARTIAL_GRID_COVERAGE needs fraction (and no count)")
        elif self.count is None or self.count < 0 or self.fraction is not None:
            raise ValueError(f"{self.code.name} needs a count >= 0 (and no fraction)")

    @property
    def message(self) -> str:
        """Fixed text with the count or percentage only (no names, labels or DICOM values)."""
        if self.code is WarningCode.CONTOURS_DROPPED:
            return f"{self.count:d} closed planar contour(s) unusable and not rasterized"
        if self.code is WarningCode.PARTIAL_GRID_COVERAGE:
            return f"dose grid covers {100.0 * self.fraction:.1f}% of the structure volume; DVH is for the in-grid part"
        return f"{self.count:d} DVH metric(s) have no value (volume too small for a Dxcc)"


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
        Conditions found before the structure was skipped (same codes as ``DVHResult.warnings``).
    """

    reason: SkipReason
    warnings: tuple[DVHWarning, ...] = ()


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


def _group_planes(contours: list[np.ndarray], tol_mm: float) -> list[list[np.ndarray]]:
    """Group contours into planes, in ascending z.

    Contours are sorted by mean z; a new plane starts when a contour's z is more than ``tol_mm`` above the z of the
    first contour of the current plane, so no plane spans more than ``tol_mm`` (a chain of small gaps does not merge
    into one plane). Within a plane the contours keep their input order.
    """
    zs = [float(c[:, 2].mean()) for c in contours]
    order = sorted(range(len(contours)), key=zs.__getitem__)
    groups: list[list[int]] = [[order[0]]]
    for i in order[1:]:
        if zs[i] - zs[groups[-1][0]] > tol_mm:
            groups.append([])
        groups[-1].append(i)
    return [[contours[i] for i in sorted(g)] for g in groups]


def compute_dvh(
    contours: Sequence[np.ndarray],
    grid: DoseGrid,
    objectives: Iterable[str] = (),
    *,
    sample_mm: float = DEFAULT_SAMPLE_MM,
    plane_tol_mm: float = PLANE_TOL_MM,
    bin_width_cgy: float = DEFAULT_BIN_WIDTH_CGY,
    max_dose_cgy: float = MAX_DOSE_CGY,
) -> DVHResult | DVHSkip:
    """Compute one structure's DVH against ``grid``.

    Parameters
    ----------
    contours : ContourSet or sequence of numpy.ndarray
        ``(N, 3)`` arrays in mm, normally a ``ContourSet`` from ``read_contours`` (its ``contours`` are used);
        arrays with fewer than 3 points are ignored.
    grid : DoseGrid
        Accepted dose grid.
    objectives : iterable of str, optional
        Metric strings; every one must parse (``MetricParseError`` otherwise, raised only when a DVH is computed).
    sample_mm : float, optional
        In-plane sample spacing in mm (keyword only; finite and at least 0.05 mm, so at most 20 samples per mm of extent).
    plane_tol_mm : float, optional
        Plane grouping tolerance in mm (keyword only; finite and non-negative; default ``PLANE_TOL_MM``, 0.05 mm).
        Contours sorted by z start a new plane when their z is more than this above the first z of the current
        plane, so no plane spans more than this. The same
        tolerance decides how far a plane may lie beyond the first or last dose frame (the only frame of a
        single-frame grid) and still be sampled, at that frame's dose (merging moves a plane to its mean z).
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
        On an invalid parameter (checked before any contour is read), contours spanning more than
        ``_MAX_EXTENT_MM`` (1000 mm) in x or y or with non-finite coordinates, or a sampled dose above
        ``max_dose_cgy``.
    TypeError
        When ``contours`` is neither a ``ContourSet`` nor a non-mapping iterable of arrays.
    MetricParseError
        When an objective does not parse. Its ``warnings`` attribute holds the warnings found before the metrics
        were evaluated (a partial grid coverage), so a caller can still report them.
    """
    if not (math.isfinite(sample_mm) and sample_mm >= _MIN_SAMPLE_MM):
        raise ValueError(f"sample_mm must be finite and at least {_MIN_SAMPLE_MM} mm")
    if not (math.isfinite(plane_tol_mm) and plane_tol_mm >= 0):
        raise ValueError("plane_tol_mm must be finite and non-negative")
    acc = DoseAccumulator(bin_width_cgy=bin_width_cgy, max_dose_cgy=max_dose_cgy)  # validates both up front
    from dvh_core.contours import ContourSet  # imported here: contours.py imports this module

    if isinstance(contours, ContourSet):
        contours = contours.contours
    elif isinstance(contours, (str, bytes, Mapping)) or not isinstance(contours, Iterable):
        raise TypeError("contours must be a ContourSet or a sequence of (N, 3) arrays")
    contours = [np.asarray(c, dtype=float) for c in contours if len(c) >= 3]
    if not contours:
        return DVHSkip(SkipReason.NO_CONTOURS)

    planes = _group_planes(contours, plane_tol_mm)
    zs = np.array([np.mean([c[:, 2].mean() for c in plane]) for plane in planes])
    frame_spacing = float(np.median(np.diff(grid.z))) if len(grid.z) > 1 else None
    thickness = _slab_thickness(zs, frame_spacing)
    if thickness is None:
        return DVHSkip(SkipReason.NO_SLAB_THICKNESS)

    allxy = np.concatenate([c[:, :2] for c in contours])
    x0, y0 = allxy.min(axis=0)
    extent = allxy.max(axis=0) - (x0, y0)
    if not np.all(np.isfinite(extent)):
        raise ValueError("contour coordinates must be finite")
    if extent.max() > _MAX_EXTENT_MM:  # a corrupt coordinate would otherwise size the raster without limit
        raise ValueError(f"contours span more than {_MAX_EXTENT_MM:g} mm in x or y")
    nx = max(1, math.ceil(extent[0] / sample_mm - 1e-9))
    ny = max(1, math.ceil(extent[1] / sample_mm - 1e-9))
    total_cc = in_cc = 0.0
    excluded = 0
    for plane, z, t in zip(planes, zs, thickness, strict=True):
        rows, cols = np.nonzero(_fill_mask([c[:, :2] for c in plane], x0, y0, nx, ny, sample_mm))
        if rows.size == 0:
            continue
        w = sample_mm * sample_mm * float(t) / 1000.0  # cc per sample
        pts = np.column_stack([x0 + (cols + 0.5) * sample_mm, y0 + (rows + 0.5) * sample_mm, np.full(rows.size, z)])
        inside = grid.contains(pts, z_tol_mm=plane_tol_mm)
        n_in = int(inside.sum())
        excluded += rows.size - n_in
        total_cc += rows.size * w
        in_cc += n_in * w
        if n_in:
            acc.add(grid.sample(pts[inside], z_tol_mm=plane_tol_mm), np.full(n_in, w))
    if total_cc == 0:  # contours enclose no lattice sample (slivers, tiny structures)
        return DVHSkip(SkipReason.NO_SAMPLES)
    if acc.empty:
        return DVHSkip(SkipReason.OUT_OF_GRID)

    fraction = 1.0 if excluded == 0 else in_cc / total_cc  # integer count decides "below 100%", not float noise
    warnings: list[DVHWarning] = []
    if excluded:
        warnings.append(DVHWarning(WarningCode.PARTIAL_GRID_COVERAGE, fraction=float(fraction)))
    try:
        values = evaluate_metrics(objectives, acc)
    except MetricParseError as exc:
        exc.warnings = tuple(warnings)
        raise
    metrics = {k: (None if v is None else float(v)) for k, v in values.items()}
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
